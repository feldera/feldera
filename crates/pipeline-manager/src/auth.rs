//! Support HTTP bearer and API-key authorization to the pipeline manager API.
//! This implementation supports multiple OIDC/OAuth2 providers including AWS Cognito,
//! Google Identity, and Okta.

//! This file implements an actix-web middleware to validate JWT bearer tokens
//! and API keys.
//!
//! 1) JWT tokens:
//!
//! The expected workflow is for users to login via a browser to receive a JWT
//! access token. Clients then issue pipeline manager APIs using an HTTP
//! authorization header for bearer tokens (Authorization: Bearer &lt; token
//! &gt;). With
//! a bearer token, users may generate API keys that can be used for
//! programmatic access (see below).
//!
//! Bearer token validation follows standard OIDC/OAuth2 protocols including
//! signing algorithm verification, expiry (exp) validation, client_id and issuer
//! (iss) validation, signature verification, and tamper detection. For signature
//! verification, we fetch the provider's JWK keys from their well-known URL
//! and cache them locally. We don't yet refresh JWK keys automatically, but
//! a restart of the pipeline manager will refresh the cache.
//!
//! To support bearer token workflows, we require environment variables specific
//! to each provider. All providers require FELDERA_AUTH_CLIENT_ID and FELDERA_AUTH_ISSUER.
//! Some providers may require additional configuration (see provider-specific
//! functions below).
//!
//! 2) API-keys:
//!
//! For programmatic access, a user authenticated via a Bearer token may
//! generate API keys. See the `API keys` endpoints in the pipeline manager's
//! OpenAPI spec (or look at the endpoints in `api/api_keys`).
//! These API keys can then be used in the REST API similar to how JWT tokens
//! are used above, but with the bearer token being "apikey:1234..." to
//! authorize access. Every principal (login JWT, API key, or OIDC trust)
//! resolves to a single RBAC [`Role`] (`read < write < admin < owner`); the
//! RBAC middleware (`crate::api::rbac`) enforces the minimum role per route.
//! API keys carry only `read` or `write`; `admin` and `owner` come solely from
//! signature-verified principals.
//!
//! API keys are randomly generated 128 character sequences that are never
//! stored in the pipeline manager or in the database. It is the responsibility
//! of the end-user or client to securely save them and consume them in their
//! programs via environment variables or secret stores as appropriate. On the
//! pipeline manager side, we store a hash of the API key in the database along
//! with the permissions.

use std::{
    collections::{HashMap, HashSet},
    env,
    sync::Arc,
    time::Duration,
};

use actix_web::HttpMessage;
use actix_web::body::MessageBody;
use actix_web::http::header::{self, HeaderMap, HeaderName, HeaderValue};
use actix_web::middleware::Next;
use actix_web::{
    dev::{ServiceRequest, ServiceResponse},
    error::{ErrorBadRequest, ErrorUnauthorized},
    web::Data,
};
use actix_web_httpauth::extractors::{
    AuthenticationError,
    bearer::{BearerAuth, Config},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::{Algorithm, DecodingKey, TokenData, Validation, decode, decode_header};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{debug, error, info, warn};
use url::Url;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::api::error::ApiError;
use crate::api::main::ServerState;
use crate::config::{ApiServerConfig, BasePath};
use crate::db::error::DBError;
use crate::db::storage::Storage;
use crate::db::storage_postgres::StoragePostgres;
use crate::db::types::role::Role;
use crate::db::types::tenant::TenantId;
use crate::db::types::user::{MembershipOrigin, UserMembership};
use crate::oidc::fetch::{
    OidcClients, OidcDestination, fetch_issuer_jwks, fetch_jwks_uri_from_discovery, is_transient,
    retry_until,
};
use crate::oidc::userinfo::{
    PROFILE_REFRESH_TTL_SECONDS, deserialize_bool_or_string, fetch_user_profile,
    resolve_userinfo_endpoint,
};

/// The authenticated principal behind a request, resolved by `auth_validator`
/// and stored in request extensions. The RBAC middleware reads `role`; handlers
/// read the acting tenant (also stored as a bare `TenantId` for compatibility
/// with existing `ReqData<TenantId>` extractors).
#[derive(Clone, Debug)]
pub(crate) struct AuthenticatedPrincipal {
    /// The tenant the request operates in: the one the principal's claims
    /// resolve to, or the one a `Feldera-Tenant` header selected among those it
    /// is authorized for.
    pub acting_tenant: TenantId,
    /// The principal's effective role in the acting tenant.
    pub role: Role,
    /// Human-readable identity for audit logging (email, sub, or `apikey:<name>`).
    pub label: String,
}

impl AuthenticatedPrincipal {
    /// Insert the principal and the acting tenant into request extensions.
    fn install(self, req: &ServiceRequest) {
        req.extensions_mut().insert(self.acting_tenant);
        req.extensions_mut().insert(self);
    }

    #[cfg(test)]
    pub(crate) fn for_test(role: Role) -> Self {
        Self {
            acting_tenant: DEFAULT_TENANT_ID,
            role,
            label: "test".to_string(),
        }
    }
}

/// Identity of a human login, installed by `bearer_auth` as a request
/// extension so the session endpoint can look up the user's memberships.
/// Absent for API keys, federated workloads, and no-auth mode.
#[derive(Clone, Debug)]
pub(crate) struct LoginIdentity {
    pub provider: String,
    pub subject: String,
}

/// Marker extension: the login carried no resolvable acting tenant. Only the
/// session endpoint sees such a request; every other route was refused. The
/// session handler answers with the caller's memberships and no acting-tenant
/// fields, so a client can pick a tenant.
#[derive(Clone, Copy, Debug)]
pub(crate) struct UnresolvedActingTenant;

/// Whether this request may be answered without a resolved acting tenant.
///
/// The path is compared root-relative, so the exemption holds for a deployment
/// mounted on a subpath: `/feldera/v0/config/session` matches. Comparing the
/// raw path would strand such a login, since the picker's own endpoint would be
/// the one request it could not make.
fn is_session_request(req: &ServiceRequest) -> bool {
    if req.method() != actix_web::http::Method::GET {
        return false;
    }
    BasePath::root_relative(req) == "/v0/config/session"
}

/// Returns true if the given OIDC identity is configured as a platform owner.
/// Matches an `owners` entry against the email, the bare subject, or the
/// provider-qualified `"<issuer> <subject>"` form. Callers must pass `email`
/// only when the provider verified it (`email_verified == true`), so an
/// unverified, user-settable email cannot confer `owner`.
fn is_configured_owner(
    owners: &[String],
    provider: &str,
    subject: &str,
    email: Option<&str>,
) -> bool {
    if owners.is_empty() {
        return false;
    }
    let qualified = format!("{provider} {subject}");
    owners
        .iter()
        .map(|o| o.trim())
        // Skip empty entries: a trailing/double comma in FELDERA_OWNERS yields
        // "", which must not match a token with an empty/absent email or subject.
        .filter(|o| !o.is_empty())
        .any(|o| o == qualified || o == subject || email.map(|e| e == o).unwrap_or(false))
}

// Used when no auth is configured, so we tag the request with the default
// principal and passthrough. A single local node has one tenant, so the dev
// principal is `admin` of it; cross-tenant `owner` is meaningless here.
pub(crate) fn tag_with_default_tenant_id(req: ServiceRequest) -> ServiceRequest {
    AuthenticatedPrincipal {
        acting_tenant: DEFAULT_TENANT_ID,
        role: Role::Admin,
        label: "default".to_string(),
    }
    .install(&req);
    req
}

/// WebSocket subprotocol prefixes carrying authentication, base64url-encoded
/// (no padding). Browsers cannot set the `Authorization` or `Feldera-Tenant`
/// headers on a WebSocket handshake — the `WebSocket` constructor only accepts
/// a URL and a list of subprotocols — so the web console passes the bearer
/// token and the selected tenant as subprotocols instead. See
/// [`promote_websocket_subprotocol_auth`].
const WS_BEARER_PROTOCOL_PREFIX: &str = "feldera-bearer.";
const WS_TENANT_PROTOCOL_PREFIX: &str = "feldera-tenant.";

/// Decode the first `Sec-WebSocket-Protocol` entry that begins with `prefix`,
/// treating the remainder as a base64url (no-padding) string. Returns `None`
/// if the header is absent, no entry matches, or decoding fails.
fn decode_ws_subprotocol(headers: &HeaderMap, prefix: &str) -> Option<String> {
    let raw = headers.get("Sec-WebSocket-Protocol")?.to_str().ok()?;
    let encoded = raw
        .split(',')
        .map(str::trim)
        .find_map(|protocol| protocol.strip_prefix(prefix))?;
    let bytes = URL_SAFE_NO_PAD.decode(encoded).ok()?;
    String::from_utf8(bytes).ok()
}

/// Promote a bearer token (and optional tenant) carried in WebSocket
/// subprotocols to the standard `Authorization` / `Feldera-Tenant` headers, so
/// the regular bearer-auth path ([`auth_validator`]) handles WebSocket
/// handshakes without modification.
///
/// This runs ahead of the bearer-auth middleware. It is a no-op when an
/// `Authorization` header is already present (ordinary HTTP requests) or when
/// no `feldera-bearer.` subprotocol is offered, so it cannot weaken auth: the
/// promoted token still goes through full validation downstream.
pub(crate) async fn promote_websocket_subprotocol_auth(
    mut req: ServiceRequest,
    next: Next<impl MessageBody>,
) -> Result<ServiceResponse<impl MessageBody>, actix_web::Error> {
    if !req.headers().contains_key(header::AUTHORIZATION)
        && let Some(token) = decode_ws_subprotocol(req.headers(), WS_BEARER_PROTOCOL_PREFIX)
        && let Ok(authorization) = HeaderValue::from_str(&format!("Bearer {token}"))
    {
        req.headers_mut()
            .insert(header::AUTHORIZATION, authorization);
        if let Some(tenant) = decode_ws_subprotocol(req.headers(), WS_TENANT_PROTOCOL_PREFIX)
            && let Ok(tenant) = HeaderValue::from_str(&tenant)
        {
            req.headers_mut()
                .insert(HeaderName::from_static(TENANT_HEADER), tenant);
        }
    }
    next.call(req).await
}

/// Creates a JSON error response for authentication failures
fn create_authz_json_error(message: &str) -> actix_web::Error {
    let error_response = serde_json::json!({
        "message": message,
        "error_code": "AuthenticationFailed"
    });
    ErrorUnauthorized(error_response.to_string())
}

/// Authorization using a bearer token. Expects to find either a typical
/// OAuth2/OIDC JWT token or an API key. JWT tokens are expected to be available
/// as is, whereas API keys are prefix with the string "apikey:".
///
/// A JWT may come from either:
///   1. The configured OIDC login provider (existing browser-driven flow).
///   2. A foreign issuer authorized by an OIDC trust relationship — the
///      workload-identity-federation path.
///
/// We dispatch on the `iss` claim, peeked unverified, then sign-verify in
/// the corresponding handler.
pub(crate) async fn auth_validator(
    req: ServiceRequest,
    credentials: BearerAuth,
) -> Result<ServiceRequest, (actix_web::error::Error, ServiceRequest)> {
    // Reject ambiguous or malformed selectors before any auth path can treat
    // one as an absent header and silently choose a different tenant.
    if let Err(error) = tenant_selector(req.headers()) {
        return Err((error, req));
    }
    let token = credentials.token();
    if token.starts_with(API_KEY_PREFIX) {
        return api_key_auth(req, token).await;
    }
    let configuration = req.app_data::<AuthConfiguration>().unwrap();
    match peek_unverified_iss(token) {
        Some(iss) if iss == configuration.provider.issuer() => bearer_auth(req, token).await,
        Some(_) => oidc_trust_auth(req, token).await,
        None => {
            let config = req.app_data::<Config>().cloned().unwrap_or_default();
            Err((
                AuthenticationError::from(config)
                    .with_error_description("Malformed JWT: missing iss claim")
                    .into(),
                req,
            ))
        }
    }
}

/// A tenant selector is one non-empty header value. All credential types use
/// this parser, including credentials promoted from WebSocket subprotocols.
fn tenant_selector(headers: &HeaderMap) -> Result<Option<&str>, actix_web::Error> {
    let invalid = || {
        ErrorBadRequest(
            "Invalid Feldera-Tenant header: send exactly one non-empty tenant name or UUID, or omit the header",
        )
    };
    let mut values = headers.get_all(TENANT_HEADER);
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(invalid());
    }
    let selector = value.to_str().map_err(|_| invalid())?;
    if selector.trim().is_empty() {
        return Err(invalid());
    }
    Ok(Some(selector))
}

/// Decode the JWT payload without verifying the signature and return the
/// `iss` claim, if present. Used only to route the token to the right
/// verification path; the chosen handler performs full signature checks.
fn peek_unverified_iss(token: &str) -> Option<String> {
    use base64::Engine;
    let mut parts = token.split('.');
    let _header = parts.next()?;
    let payload_b64 = parts.next()?;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64.as_bytes())
        .ok()?;
    let v: serde_json::Value = serde_json::from_slice(&payload).ok()?;
    v.get("iss")?.as_str().map(String::from)
}

/// Extract audiences from an `aud` claim that may be a string or an array.
fn audiences_from_claim(aud: Option<&serde_json::Value>) -> Vec<String> {
    match aud {
        Some(serde_json::Value::String(s)) => vec![s.clone()],
        Some(serde_json::Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str().map(String::from))
            .collect(),
        _ => vec![],
    }
}

const FEDERATED_TOKEN_REJECTED: &str = "Federated token rejected: the token is invalid or \
     expired, or no OIDC trust relationship matches it. Retry after a few seconds. If the \
     error continues, make sure that the token is current and that a trust relationship \
     matches its issuer, subject and audience";

/// The time of every federated rejection. A request also waits for a JWKS fetch
/// only this long, so the fetch does not show in the response time. Any client
/// can already hold a connection for 5 s, the actix request timeout, so this
/// adds no new load.
const FEDERATED_REJECTION_FLOOR: Duration = Duration::from_secs(2);

/// Verify a JWT against the issuer named in its `iss` claim, then resolve
/// the request to a tenant via a registered trust relationship.
async fn oidc_trust_auth(
    req: ServiceRequest,
    token: &str,
) -> Result<ServiceRequest, (actix_web::error::Error, ServiceRequest)> {
    let unauthorized = |msg: String, req: ServiceRequest| {
        let config = req.app_data::<Config>().cloned().unwrap_or_default();
        Err((
            AuthenticationError::from(config)
                .with_error_description(msg)
                .into(),
            req,
        ))
    };

    // A database that cannot answer says nothing about the caller's
    // credentials. Reporting it as 401 sends users to re-authenticate during an
    // outage, and hides the outage from whoever is looking at status codes, so
    // the error keeps the status it already carries.
    let unavailable = |e: DBError, req: ServiceRequest| Err((e.into(), req));

    let header = match decode_header(token) {
        Ok(h) => h,
        Err(e) => {
            debug!("Federated token: bad header: {:?}", e);
            return unauthorized("Malformed JWT header".to_string(), req);
        }
    };
    if header.alg != Algorithm::RS256 {
        return unauthorized(format!("Unsupported JWT algorithm {:?}", header.alg), req);
    }
    let Some(kid) = header.kid else {
        return unauthorized("JWT header missing kid".to_string(), req);
    };
    let Some(iss) = peek_unverified_iss(token) else {
        return unauthorized("JWT missing iss".to_string(), req);
    };

    let state = req.app_data::<Data<ServerState>>().unwrap().clone();

    // All rejections after this point use the same reply and the same minimum
    // time. Thus a caller cannot find out if a tenant trusts `iss`.
    let started = tokio::time::Instant::now();
    let rejected = async |req: ServiceRequest| {
        tokio::time::sleep_until(started + FEDERATED_REJECTION_FLOOR).await;
        unauthorized(FEDERATED_TOKEN_REJECTED.to_string(), req)
    };

    // SSRF/DoS gate: only fetch discovery/JWKS for an issuer that at least one
    // trust names, whether configured at launch or registered in a tenant. The
    // two sources earn different destination policies, because the operator
    // picked one and a tenant administrator picked the other.
    // The query runs for all issuers. Thus a database outage gives the same
    // error for an operator issuer and for an unknown issuer.
    let tenant_trusted = match state.db.lock().await.is_trusted_issuer(&iss).await {
        Ok(trusted) => trusted,
        Err(e) => {
            error!("Trusted-issuer check failed for '{iss}': {e}");
            return unavailable(e, req);
        }
    };
    let destination = if state.config.owner_trusts.names_issuer(&iss) {
        Some(OidcDestination::OperatorConfigured)
    } else if tenant_trusted {
        Some(OidcDestination::TenantRegistered(
            state.config.tenant_issuer_policy(),
        ))
    } else {
        None
    };
    let Some(destination) = destination else {
        debug!("Federated token from unregistered issuer '{iss}' rejected");
        return rejected(req).await;
    };

    let fetch = || {
        let (iss, clients) = (iss.clone(), state.oidc_clients.clone());
        async move { fetch_issuer_jwks(&iss, destination, &clients).await }
    };
    let cooldown = ISSUER_REFRESH_COOLDOWN;
    // The fetch continues in its own task and fills the cache, so a login that
    // times out here can try again.
    let lookup = resolve_issuer_jwk(&state.issuer_jwk_cache, &iss, &kid, fetch, cooldown);
    let jwk = match tokio::time::timeout_at(started + FEDERATED_REJECTION_FLOOR, lookup).await {
        Ok(Ok(k)) => k,
        Err(_) => {
            warn!("Federated JWKS fetch for issuer '{iss}' did not complete in time");
            // A slow refresh keeps the earlier keys, as a failed refresh does.
            let usable = state.issuer_jwk_cache.lock().await.usable(&iss, &kid);
            match usable {
                Some(k) => k,
                None => return rejected(req).await,
            }
        }
        Ok(Err(e)) => {
            // The detail stays in the log. The caller chose this fetch's
            // destination, so echoing the outcome would report whether an
            // internal address answered.
            // Debug escapes the client-chosen `kid` in the message.
            error!("Federated JWKS fetch for issuer '{iss}' failed: {e:?}");
            return rejected(req).await;
        }
    };

    // Verify signature + exp + nbf. Issuer/audience are checked against the
    // trust relationship below, not by the JWT validator itself.
    let mut validation = Validation::new(Algorithm::RS256);
    validation.validate_exp = true;
    validation.validate_nbf = true;
    validation.validate_aud = false;
    validation.set_required_spec_claims(&["exp"]);
    let token_data = match decode::<OidcClaim>(token, &jwk, &validation) {
        Ok(td) => td,
        Err(e) => {
            info!(
                "Federated token for issuer '{iss}' failed verification: {:?}",
                e.kind()
            );
            return rejected(req).await;
        }
    };
    if token_data.claims.iss != iss {
        return rejected(req).await;
    }

    let audiences = audiences_from_claim(token_data.claims.aud.as_ref());
    let owner_trust = state
        .config
        .owner_trusts
        .admits(&iss, &token_data.claims.sub, &audiences);
    let matches = {
        let db = state.db.lock().await;
        db.match_oidc_trust(&iss, &token_data.claims.sub, &audiences)
            .await
    };
    let matches = match matches {
        Ok(m) => m,
        Err(e) => {
            error!("Federated trust lookup failed: {e}");
            return unavailable(e, req);
        }
    };
    if matches.is_empty() && !owner_trust {
        let ip = req
            .peer_addr()
            .map(|a| a.ip().to_string())
            .unwrap_or_else(|| "<unknown IP>".to_string());
        error!(
            "Federated JWT rejected: no trust relationship matches iss='{iss}' sub='{}' from {ip}",
            token_data.claims.sub
        );
        return rejected(req).await;
    }

    let label = format!("oidc:{}", token_data.claims.sub);
    let db_err =
        |e: DBError, req: ServiceRequest| Err((crate::error::ManagerError::from(e).into(), req));

    // An owner belongs to no tenant of its own, so it acts wherever the
    // Feldera-Tenant header points, and in the default tenant without one, as a
    // configured owner does. That is what lets an owner call the platform-wide
    // tenant routes on a deployment that has no tenants yet. Owner wins over any
    // tenant-scoped match.
    if owner_trust {
        let acting = {
            let db = state.db.lock().await;
            resolve_owner_acting_tenant(&db, req.headers(), DEFAULT_TENANT_ID).await
        };
        let acting = match acting {
            Ok(t) => t,
            Err(e) => return Err((e, req)),
        };
        AuthenticatedPrincipal {
            acting_tenant: acting,
            role: Role::Owner,
            label,
        }
        .install(&req);
        return Ok(req);
    }

    // Tenant-scoped matches. A `Feldera-Tenant` header is always honoured or
    // refused, never ignored: a caller that names a tenant its token is not
    // trusted in has to be told so. Serving it another tenant's data because
    // that happened to be its only match would let it act on a tenant it never
    // asked for, believing it acted on the one it did.
    let tenant_matches: Vec<(TenantId, Role)> = matches;
    let selector = match tenant_selector(req.headers()) {
        Ok(selector) => selector.map(str::to_string),
        Err(e) => return Err((e, req)),
    };
    let (acting_tenant, role) = match selector {
        Some(selector) => {
            let selected = {
                let db = state.db.lock().await;
                db.resolve_tenant_selector(&selector).await
            };
            // Unknown tenant name/UUID surfaces as 404; a known tenant the token
            // is not trusted in is 403.
            let selected = match selected {
                Ok(t) => t,
                Err(e) => return db_err(e, req),
            };
            match tenant_matches.iter().find(|(t, _)| *t == selected).copied() {
                Some(pair) => pair,
                None => return db_err(DBError::OidcTenantNotTrusted { tenant: selector }, req),
            }
        }
        // Without a selector a single match is unambiguous; several are not.
        None if tenant_matches.len() == 1 => tenant_matches[0],
        None => return db_err(DBError::AmbiguousOidcTenant, req),
    };
    AuthenticatedPrincipal {
        acting_tenant,
        role,
        label,
    }
    .install(&req);
    Ok(req)
}

/// Resolve the tenant an `owner` acts in. Every principal type selects its
/// acting tenant with the `Feldera-Tenant` header, but each validates the
/// selection against its own authorization set: a human login against the
/// `tenants` claim, a federated token against the trusts that matched it. An
/// owner's set is every tenant, so this path resolves the selector without such
/// a filter, which is why it is gated on `role == Owner` by the callers.
///
/// The selector is looked up strictly by UUID or name and never creates a
/// tenant; a miss is a 404, so a typo cannot cross into the wrong tenant.
/// Without the header the owner acts in the tenant its own claims resolved to.
async fn resolve_owner_acting_tenant(
    db: &StoragePostgres,
    headers: &actix_web::http::header::HeaderMap,
    home: TenantId,
) -> Result<TenantId, actix_web::Error> {
    match tenant_selector(headers)? {
        Some(selector) => db
            .resolve_tenant_selector(selector)
            .await
            // DBError::UnknownTenantName maps to HTTP 404 through ResponseError.
            .map_err(|e| crate::error::ManagerError::from(e).into()),
        None => Ok(home),
    }
}

/// The owner's home tenant: named by its claims, the default tenant when they
/// name none or, with provisioning off, when the named tenant does not exist.
/// A login with provisioning off must not create tenants, an owner's included.
async fn owner_home_tenant(
    state: &ServerState,
    token_data: &TokenData<OidcClaim>,
    provider: &str,
) -> Result<TenantId, DBError> {
    // The Feldera-Tenant header selects the acting tenant for an owner, so
    // the home resolution deliberately reads the claims with no headers.
    let empty = actix_web::http::header::HeaderMap::new();
    let Ok(name) = token_data.tenant_name(&state.config, &empty) else {
        return Ok(DEFAULT_TENANT_ID);
    };
    let db = state.db.lock().await;
    if state.config.provision_on_login {
        db.get_or_create_tenant_id(Uuid::now_v7(), name, provider.to_string())
            .await
    } else {
        // By name alone: the name came from the claims, and one that parses
        // as a UUID must not be reinterpreted as a tenant id.
        Ok(db
            .find_tenant_id_by_name(&name)
            .await?
            .unwrap_or(DEFAULT_TENANT_ID))
    }
}

/// Provision what the tenancy strategy implies for this login, when
/// `provision_on_login` allows it. The deliberately selected claim entry is
/// fully provisioned (get-or-create, enroll, `first_user_role` on creation);
/// every other listed entry enrolls into an existing tenant only, so a
/// mangled claim entry cannot mint a tenant with the logger-in as its admin.
/// With provisioning off, only the user's identity row is refreshed (email),
/// so member lists stay readable; tenant creation and enrollment stop.
async fn provision_login(
    state: &ServerState,
    token_data: &TokenData<OidcClaim>,
    selector: Option<&str>,
    provider: &str,
    subject: &str,
    email: Option<&str>,
) -> Result<(), DBError> {
    if !state.config.provision_on_login {
        let db = state.db.lock().await;
        db.get_or_create_user(Uuid::now_v7(), provider, subject, email)
            .await?;
        return Ok(());
    }
    let Some(listed) = token_data.authorized_tenants() else {
        // The token names no tenant: derive one or, with both derivations
        // off, provision nothing. That is no error: the user may hold
        // API-granted memberships, and a user without any is denied by the
        // acting-tenant selection, not here.
        let Some(name) = derived_tenant_name(&state.config, provider, subject) else {
            return Ok(());
        };
        let db = state.db.lock().await;
        db.resolve_login(
            Uuid::now_v7(),
            Uuid::now_v7(),
            name,
            provider.to_string(),
            subject.to_string(),
            email.map(str::to_string),
            state.config.default_role,
            state.config.first_user_role,
            MembershipOrigin::Derived,
        )
        .await?;
        return Ok(());
    };
    let candidate = match selector {
        Some(sel) => listed.iter().find(|n| n.as_str() == sel).cloned(),
        None if listed.len() == 1 => Some(listed[0].clone()),
        None => None,
    };
    let db = state.db.lock().await;
    if let Some(name) = &candidate {
        db.resolve_login(
            Uuid::now_v7(),
            Uuid::now_v7(),
            name.clone(),
            provider.to_string(),
            subject.to_string(),
            email.map(str::to_string),
            state.config.default_role,
            state.config.first_user_role,
            MembershipOrigin::Claim,
        )
        .await?;
    }
    let others: Vec<String> = listed
        .iter()
        .filter(|n| Some(*n) != candidate.as_ref())
        .cloned()
        .collect();
    if !others.is_empty() {
        db.enroll_in_existing_tenants(
            Uuid::now_v7(),
            provider,
            subject,
            email,
            &others,
            state.config.default_role,
            MembershipOrigin::Claim,
        )
        .await?;
    }
    Ok(())
}

/// Ask the identity provider what it holds for this login, when that is due:
/// after one of `auth_time` or [`PROFILE_REFRESH_TTL_SECONDS`] expires. See
/// [`crate::oidc::userinfo`] for the reasoning.
///
/// Display data only, so fetch detached.
async fn refresh_profile_if_due(
    state: &Data<ServerState>,
    token_data: &TokenData<OidcClaim>,
    provider: &str,
    subject: &str,
    token: &str,
) {
    let auth_time = token_data.claims.auth_time;
    let due = state
        .user_profiles
        .lock()
        .await
        .claim_refresh(provider, subject, auth_time);
    if !due {
        return;
    }
    let state = state.clone();
    let issuer = token_data.claims.iss.clone();
    let provider = provider.to_string();
    let subject = subject.to_string();
    let token = token.to_string();
    tokio::spawn(async move {
        if let Err(e) =
            refresh_user_profile(&state, &issuer, &provider, &subject, &token, auth_time).await
        {
            // The recorded attempt holds off the next try, so a provider
            // without a UserInfo endpoint says this once a day, not per login.
            debug!("Profile refresh for '{subject}' at '{issuer}' did not complete: {e}");
        }
    });
}

/// Read this identity's profile from the provider and store it. The issuer is
/// the configured login provider, which the operator named, so its fetches are
/// [`OidcDestination::OperatorConfigured`] like its JWKS fetches.
async fn refresh_user_profile(
    state: &ServerState,
    issuer: &str,
    provider: &str,
    subject: &str,
    token: &str,
    auth_time: Option<i64>,
) -> anyhow::Result<()> {
    let claimed = state
        .db
        .lock()
        .await
        .claim_profile_refresh(
            Uuid::now_v7(),
            provider,
            subject,
            auth_time,
            PROFILE_REFRESH_TTL_SECONDS as i64,
        )
        .await?;
    if !claimed {
        return Ok(());
    }
    let destination = OidcDestination::OperatorConfigured;
    let endpoint = resolve_userinfo_endpoint(
        &state.user_profiles,
        issuer,
        destination,
        &state.oidc_clients,
    )
    .await?;
    let profile =
        fetch_user_profile(&endpoint, subject, token, destination, &state.oidc_clients).await?;
    state
        .db
        .lock()
        .await
        .store_user_profile(provider, subject, &profile)
        .await?;
    Ok(())
}

/// Pick the acting tenant from the user's memberships: a selector must name a
/// tenant the user is a member of, and without one a sole membership is
/// unambiguous. One neutral answer covers an unknown tenant and a tenant the
/// user is no member of, because distinguishing them would let any
/// authenticated user probe which tenants exist. Only the miss folds in; an
/// infrastructure error must surface as one, not as an authorization denial.
async fn select_acting_tenant(
    state: &ServerState,
    selector: Option<&str>,
    memberships: &[UserMembership],
) -> Result<(TenantId, Role), DBError> {
    let Some(sel) = selector else {
        return match memberships {
            [only] => Ok((only.tenant_id, only.role)),
            [] => Err(DBError::NoTenantMemberships),
            _ => Err(DBError::AmbiguousTenantMembership),
        };
    };
    let tenant = match state.db.lock().await.get_tenant(sel).await {
        Ok(tenant) => Some(tenant),
        Err(DBError::UnknownTenantName { .. }) => None,
        Err(e) => return Err(e),
    };
    tenant
        .and_then(|tenant| memberships.iter().find(|m| m.tenant_id == tenant.id))
        .map(|m| (m.tenant_id, m.role))
        .ok_or(DBError::NotATenantMember {
            tenant: sel.to_string(),
        })
}

async fn bearer_auth(
    req: ServiceRequest,
    token: &str,
) -> Result<ServiceRequest, (actix_web::error::Error, ServiceRequest)> {
    // Validate bearer token
    let configuration = req.app_data::<AuthConfiguration>().unwrap();
    // Unified token decoding works for all providers (AWS Cognito, Okta, etc.)
    // Provider-specific validations happen automatically based on optional fields
    // TODO: Implement Google Identity flow where Access Token is not a JWT but an opaque token
    // intended to be decoded with `https://www.googleapis.com/oauth2/v3/tokeninfo?access_token=...`
    let token_data = decode_token_with_validation(token, &req, configuration).await;
    match token_data {
        Ok(token_data) => {
            // Validate groups authorization (for providers that support groups).
            // Clone the (Arc-backed) handle so `req` can be moved on error paths.
            let state = req.app_data::<Data<ServerState>>().unwrap().clone();
            if let Err(AuthError::InsufficientGroups) =
                validate_groups_authorization(&token_data, &state.config)
            {
                return Err((
                    create_authz_json_error("User does not belong to required groups for access."),
                    req,
                ));
            }

            let provider = token_data.provider();
            let subject = token_data.claims.sub.clone();
            let email = token_data.claims.email.clone();
            let label = email.clone().unwrap_or_else(|| subject.clone());
            // Human logins carry their identity to the session endpoint,
            // which reports the user's memberships to drive tenant selection.
            req.extensions_mut().insert(LoginIdentity {
                provider: provider.clone(),
                subject: subject.clone(),
            });
            // Owners take an early return below, and a token need not carry an
            // email claim at all, so this sits ahead of both. It deliberately
            // does not feed owner matching: that must not turn on whether a
            // background fetch has landed yet.
            refresh_profile_if_due(&state, &token_data, &provider, &subject, token).await;
            // Only a provider-verified email may match an owner entry; an
            // unverified, user-settable email must never confer `owner`.
            let verified_email = if token_data.claims.email_verified {
                email.as_deref()
            } else {
                None
            };
            // Either configured way of being an owner counts here. A trust is
            // usually written for a foreign issuer, but one naming the login
            // provider is a reasonable thing to write, and silently ignoring it
            // would be a trap.
            let is_owner =
                is_configured_owner(&state.config.owners, &provider, &subject, verified_email)
                    || state.config.owner_trusts.admits(
                        &provider,
                        &subject,
                        &audiences_from_claim(token_data.claims.aud.as_ref()),
                    );

            if is_owner {
                let home = match owner_home_tenant(&state, &token_data, &provider).await {
                    Ok(home) => home,
                    Err(e) => {
                        return Err((
                            create_authz_json_error(&format!(
                                "Database error while fetching tenant: {e}"
                            )),
                            req,
                        ));
                    }
                };
                let acting = {
                    let db = state.db.lock().await;
                    resolve_owner_acting_tenant(&db, req.headers(), home).await
                };
                let acting_tenant = match acting {
                    Ok(t) => t,
                    Err(e) => return Err((e, req)),
                };
                AuthenticatedPrincipal {
                    acting_tenant,
                    role: Role::Owner,
                    label,
                }
                .install(&req);
                return Ok(req);
            }

            // Non-owner: the membership table is the authorization authority;
            // the tenancy strategy only provisions (see `provision_login`).
            let selector = match tenant_selector(req.headers()) {
                Ok(selector) => selector.map(str::to_string),
                Err(e) => return Err((e, req)),
            };

            if let Err(e) = provision_login(
                &state,
                &token_data,
                selector.as_deref(),
                &provider,
                &subject,
                email.as_deref(),
            )
            .await
            {
                error!("Could not resolve login, with error {e}");
                return Err((
                    create_authz_json_error(&format!("Database error while resolving login: {e}")),
                    req,
                ));
            }

            let memberships = {
                let db = state.db.lock().await;
                match db.list_user_memberships(&provider, &subject).await {
                    Ok((memberships, _)) => memberships,
                    Err(e) => {
                        return Err((crate::error::ManagerError::from(e).into(), req));
                    }
                }
            };

            let (acting_tenant, role) =
                match select_acting_tenant(&state, selector.as_deref(), &memberships).await {
                    Ok(pair) => pair,
                    Err(DBError::AmbiguousTenantMembership | DBError::NoTenantMemberships)
                        if is_session_request(&req) =>
                    {
                        // The session endpoint answers a login with no
                        // resolvable acting tenant (none, or several without a
                        // selector), so the console can drive its tenant
                        // picker. The sentinel principal reaches only this
                        // endpoint, which never reads its acting tenant when
                        // the marker is present.
                        req.extensions_mut().insert(UnresolvedActingTenant);
                        AuthenticatedPrincipal {
                            acting_tenant: DEFAULT_TENANT_ID,
                            role: Role::Read,
                            label,
                        }
                        .install(&req);
                        return Ok(req);
                    }
                    Err(e) => return Err((crate::error::ManagerError::from(e).into(), req)),
                };
            AuthenticatedPrincipal {
                acting_tenant,
                role,
                label,
            }
            .install(&req);
            Ok(req)
        }
        Err(error) if error.is_transient() => {
            // A provider that does not answer says nothing about the token. A
            // 401 would tell the user to log in again during a provider outage,
            // and a client would not try the request again.
            error!("The login provider's signing keys are unavailable: {error:?}");
            let issuer = configuration.provider.issuer().to_string();
            Err((
                crate::error::ManagerError::from(ApiError::AuthProviderUnavailable { issuer })
                    .into(),
                req,
            ))
        }
        Err(error) => {
            let descr = match error {
                AuthError::JwkFetch(e) => {
                    error!("JwkFetch: {:?}", e);
                    "Authentication failed - unable to fetch JWT keys".to_owned()
                }
                AuthError::JwkShape(e) => {
                    error!("JwkShapeError: {:?}", e);
                    "Authentication failed - JWT key format error".to_owned()
                }
                _ => error.to_string(),
            };
            let config = req.app_data::<Config>().cloned().unwrap_or_default();
            Err((
                AuthenticationError::from(config)
                    .with_error_description(descr)
                    .into(),
                req,
            ))
        }
    }
}

async fn api_key_auth(
    req: ServiceRequest,
    api_key_str: &str,
) -> Result<ServiceRequest, (actix_web::error::Error, ServiceRequest)> {
    // Check for an API-key
    let ad = req.app_data::<Data<ServerState>>();
    let validate = {
        let db = &ad.unwrap().db.lock().await;
        db.validate_api_key(api_key_str).await
    };
    match validate {
        Ok((tenant_id, role)) => {
            let selector = match tenant_selector(req.headers()) {
                Ok(selector) => selector,
                Err(e) => return Err((e, req)),
            };
            if let Some(selector) = selector {
                let selected = ad
                    .unwrap()
                    .db
                    .lock()
                    .await
                    .resolve_tenant_selector(selector)
                    .await;
                match selected {
                    Ok(selected) if selected == tenant_id => {}
                    Ok(_) | Err(DBError::UnknownTenantName { .. }) => {
                        let error = DBError::NotATenantMember {
                            tenant: selector.to_string(),
                        };
                        return Err((crate::error::ManagerError::from(error).into(), req));
                    }
                    Err(e) => return Err((crate::error::ManagerError::from(e).into(), req)),
                }
            }
            AuthenticatedPrincipal {
                acting_tenant: tenant_id,
                role,
                label: "apikey".to_string(),
            }
            .install(&req);
            Ok(req)
        }
        Err(error) => {
            match error {
                DBError::InvalidApiKey => {
                    let ip = req
                        .peer_addr()
                        .map(|addr| addr.ip().to_string())
                        .unwrap_or_else(|| "<unknown IP>".to_owned());
                    error!(
                        "authentication attempt using invalid API key from ip: '{}'",
                        ip
                    );
                }
                e => error!("failed to validate API key: {}", e),
            };

            Err((create_authz_json_error("Unauthorized API key"), req))
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
/// Represents information about the tenant, extracted
/// from an OAuth claim when using auth or
/// a default user when not using auth
pub(crate) struct TenantRecord {
    /// This ID is for server-side use only. Do not propagate
    /// this to the client.
    pub id: TenantId,

    /// Corresponds to the sub or subscriber from a claim
    pub tenant: String,

    /// The OIDC issuer this tenant was first provisioned under.
    pub initial_provider: String,
}

const DEFAULT_TENANT_ID: TenantId = TenantId(Uuid::nil());

impl TenantRecord {
    pub fn default() -> Self {
        Self {
            id: DEFAULT_TENANT_ID,
            tenant: "default".to_string(),
            initial_provider: "default".to_string(),
        }
    }
}

/// Extension trait for `TokenData<OidcClaim>` to provide unified claim handling
trait OidcClaimExt {
    /// Get the list of authorized tenants for this claim.
    /// Returns None if tenants should be resolved via other means (issuer/sub).
    fn authorized_tenants(&self) -> Option<Vec<String>>;

    /// Resolve tenant name based on claim, headers, and configuration.
    ///
    /// For multi-tenant claims (tenants array), requires Feldera-Tenant header to select one.
    /// For single-tenant claims, uses fallback logic: tenant > issuer > sub
    fn tenant_name(
        &self,
        config: &crate::config::ApiServerConfig,
        headers: &actix_web::http::header::HeaderMap,
    ) -> Result<String, AuthError>;

    /// Get the provider (issuer) from the claim
    fn provider(&self) -> String;
}

impl OidcClaimExt for TokenData<OidcClaim> {
    fn authorized_tenants(&self) -> Option<Vec<String>> {
        // Priority: tenants array > single tenant claim.
        //
        // Empty and whitespace-only entries are dropped: IdP claim templates
        // emit "" when a group mapping evaluates empty, and that must mean
        // "no claim" (fall through to derivation), not a shared tenant
        // literally named the empty string.
        let listed = if let Some(ref tenants) = self.claims.tenants {
            tenants.clone()
        } else {
            self.claims.tenant.iter().cloned().collect()
        };
        let non_empty: Vec<String> = listed
            .into_iter()
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .collect();
        (!non_empty.is_empty()).then_some(non_empty)
    }

    fn tenant_name(
        &self,
        config: &crate::config::ApiServerConfig,
        headers: &actix_web::http::header::HeaderMap,
    ) -> Result<String, AuthError> {
        let issuer = &self.claims.iss;
        let sub = &self.claims.sub;

        // Check if we have explicit tenant authorization in the claim.
        // `authorized_tenants` never returns an empty list: a claim with no
        // usable entries is `None` and falls through to derivation.
        if let Some(authorized) = self.authorized_tenants() {
            let selected = headers
                .get(TENANT_HEADER)
                .and_then(|h| h.to_str().ok())
                .filter(|s| !s.is_empty());
            // A selector is always checked against the claim, never ignored.
            // Honouring it only when the claim lists several tenants would
            // silently place a caller in its one authorized tenant while it
            // believes it named another.
            return match selected {
                Some(selected) if authorized.iter().any(|t| t == selected) => {
                    Ok(selected.to_string())
                }
                Some(selected) => Err(AuthError::UnauthorizedTenant(selected.to_string())),
                None if authorized.len() == 1 => Ok(authorized[0].clone()),
                None => Err(AuthError::MissingTenantHeader),
            };
        }

        // Fallback when the token claims no tenant at all: derive one.
        let Some(derived) = derived_tenant_name(config, issuer, sub) else {
            return Err(AuthError::NoTenantFound);
        };

        // A derived tenant is the single tenant this token is authorized for, so
        // a selector naming a different one is refused. Ignoring it here would
        // reintroduce, for tokens that claim no tenant, exactly the silent
        // substitution the claimed-tenant path above rejects.
        match headers
            .get(TENANT_HEADER)
            .and_then(|h| h.to_str().ok())
            .filter(|s| !s.is_empty())
        {
            Some(selected) if selected == derived => Ok(derived),
            Some(selected) => Err(AuthError::UnauthorizedTenant(selected.to_string())),
            None => Ok(derived),
        }
    }

    fn provider(&self) -> String {
        self.claims.iss.clone()
    }
}

/// The tenant name the strategy derives for a token that claims none.
/// Priority: issuer domain (if enabled) over the `sub` claim (if enabled);
/// `None` when both derivations are off.
fn derived_tenant_name(
    config: &crate::config::ApiServerConfig,
    issuer: &str,
    sub: &str,
) -> Option<String> {
    config
        .issuer_tenant
        .then(|| extract_tenant_from_issuer(issuer))
        .flatten()
        .or_else(|| {
            config.individual_tenant.then(|| {
                debug!("Using sub claim for tenant resolution: {}", sub);
                sub.to_string()
            })
        })
}

/// Validates that the user belongs to at least one required group (for
/// providers that support groups). Passes when no groups are configured.
fn validate_groups_authorization(
    token: &TokenData<OidcClaim>,
    config: &ApiServerConfig,
) -> Result<(), AuthError> {
    // If no groups are configured, allow access
    if config.authorized_groups.is_empty() {
        return Ok(());
    }

    // Check if user has any of the required groups
    if let Some(user_groups) = &token.claims.groups {
        let has_required_group = user_groups
            .iter()
            .any(|user_group| config.authorized_groups.contains(user_group));

        if has_required_group {
            Ok(())
        } else {
            Err(AuthError::InsufficientGroups)
        }
    } else {
        // User has no groups but groups are required
        Err(AuthError::InsufficientGroups)
    }
}

/// Extract a tenant identifier from an OIDC issuer URL: the full hostname, used
/// to avoid tenant-name collisions across providers. Examples:
/// - `https://acme-corp.okta.com/oauth2/default` → `Some("acme-corp.okta.com")`
/// - `https://accounts.google.com` → `Some("accounts.google.com")`
fn extract_tenant_from_issuer(issuer: &str) -> Option<String> {
    Url::parse(issuer)
        .ok()
        .and_then(|url| url.host_str().map(|host| host.to_string()))
        .filter(|host| !host.is_empty())
}

#[derive(Clone, Serialize, ToSchema)]
pub(crate) struct ProviderAwsCognito {
    pub issuer: String,
    pub login_url: String,
    pub logout_url: String,
    #[serde(skip)]
    pub(crate) jwk_uri: String,
}

#[derive(Clone, Serialize, ToSchema)]
pub(crate) struct ProviderGenericOidc {
    pub issuer: String,
    pub client_id: String,
    pub extra_oidc_scopes: Vec<String>,
    #[serde(skip)]
    pub(crate) jwk_uri: String,
}

/// Resolve the RSA decoding key for `(issuer, kid)` from the JWKS cache, calling
/// `fetch` on a miss. Serves both the login provider and federated issuers.
///
/// An unverified token chooses the `kid`, so a miss must not cost a fetch per
/// request. Refreshes for one issuer serialize on a gate, and each finished
/// refresh, success or failure, starts a `cooldown` that rejects further misses
/// without a fetch. A key rollover resolves on its first miss after the cooldown.
///
/// Keys older than [`JWK_FRESH_FOR`] are refreshed on use, but while a refresh
/// fails or cools down they stay in use for up to [`JWK_STALE_LIMIT`]. Else one
/// failed fetch would reject every token of the issuer for the whole cooldown.
///
/// A miss in the cooldown of a refresh that the issuer did not answer gives
/// [`AuthError::IssuerUnreachable`], the same transient error as the refresh.
///
/// The refresh runs in its own task, without the cache lock. A slow issuer then
/// delays only the misses for that issuer, and a request dropped mid-fetch
/// cannot leave the refresh half done.
async fn resolve_issuer_jwk<F>(
    jwk_cache: &Arc<tokio::sync::Mutex<IssuerJwkCache>>,
    issuer: &str,
    kid: &str,
    fetch: impl FnOnce() -> F,
    cooldown: Duration,
) -> Result<DecodingKey, AuthError>
where
    F: Future<Output = Result<HashMap<String, DecodingKey>, AuthError>> + Send + 'static,
{
    let not_found = || AuthError::JwkShape(format!("kid '{kid}' not in the JWKS of '{issuer}'"));
    if let Some(key) = jwk_cache.lock().await.fresh(issuer, kid) {
        return Ok(key);
    }

    let gate = jwk_cache.lock().await.refresh_gate(issuer);
    let refreshing = gate.lock_owned().await;
    {
        let cache = jwk_cache.lock().await;
        // A refresh may have completed while this request waited on the gate.
        if let Some(key) = cache.fresh(issuer, kid) {
            return Ok(key);
        }
        if cache.cooling_down(issuer) {
            return cache.usable(issuer, kid).ok_or_else(|| {
                if cache.unreachable.contains(issuer) {
                    return AuthError::IssuerUnreachable;
                }
                AuthError::JwkShape(format!(
                    "kid '{kid}' not in the cached JWKS of '{issuer}', which was refreshed \
                     or failed to refresh less than {cooldown:?} ago"
                ))
            });
        }
    }

    let fetch = fetch();
    let task_cache = jwk_cache.clone();
    let task_issuer = issuer.to_string();
    let refresh = tokio::spawn(async move {
        // Held until the keys and the cooldown are in place.
        let _refreshing = refreshing;
        let keys = fetch.await;
        let mut cache = task_cache.lock().await;
        cache.start_cooldown(&task_issuer, cooldown);
        if keys.as_ref().is_err_and(AuthError::is_transient) {
            cache.unreachable.insert(task_issuer.clone());
        } else {
            cache.unreachable.remove(&task_issuer);
        }
        cache.insert(&task_issuer, keys?);
        Ok::<(), AuthError>(())
    });
    let refreshed = refresh
        .await
        .map_err(|e| AuthError::JwkShape(format!("JWKS refresh task failed: {e}")))?;
    // After a successful refresh, only the keys it fetched are usable.
    match (jwk_cache.lock().await.usable(issuer, kid), refreshed) {
        (Some(key), Ok(())) => Ok(key),
        (Some(key), Err(e)) => {
            warn!("JWKS refresh for issuer '{issuer}' failed, keeping its cached keys: {e:?}");
            Ok(key)
        }
        (None, Err(e)) => Err(e),
        (None, Ok(())) => Err(not_found()),
    }
}

/// The `jwks_uri` of the login provider `issuer`, with the retries of
/// [`generic_oidc_auth_config`].
async fn discover_login_jwks_uri(
    issuer: &str,
    clients: &OidcClients,
    give_up_at: tokio::time::Instant,
) -> Result<String, String> {
    retry_until(
        "OIDC discovery of the login provider",
        give_up_at,
        is_transient,
        || fetch_jwks_uri_from_discovery(issuer, OidcDestination::OperatorConfigured, clients),
    )
    .await
    // Debug, because the Display of a reqwest error leaves out the cause.
    .map_err(|e| {
        format!(
            "cannot read the OIDC discovery document of the login provider \
             '{issuer}' (FELDERA_AUTH_ISSUER): {e:?}"
        )
    })
}

/// Put the login provider's signing keys in the cache before the first login
/// needs them, with retries until `give_up_at`. A later fetch failure then
/// keeps these keys in use (see [`resolve_issuer_jwk`]) instead of failing the
/// login. Not fatal: without the keys, the first login fetches them.
pub(crate) async fn prefetch_login_jwks(
    state: &ServerState,
    provider: &AuthProvider,
    give_up_at: tokio::time::Instant,
) {
    let keys = retry_until(
        "Fetch of the login provider's signing keys",
        give_up_at,
        AuthError::is_transient,
        || fetch_jwk_keys(provider, &state.oidc_clients),
    )
    .await;
    match keys {
        Ok(keys) => {
            let mut cache = state.issuer_jwk_cache.lock().await;
            cache.insert(provider.issuer(), keys);
        }
        Err(e) => warn!(
            "Cannot fetch the login provider's signing keys at startup, \
             the first login will fetch them: {e:?}"
        ),
    }
}

#[derive(Clone, Serialize, ToSchema)]
pub(crate) enum AuthProvider {
    AwsCognito(ProviderAwsCognito), // The argument is the URL to use for fetching JWKs
    GenericOidc(ProviderGenericOidc),
}

impl AuthProvider {
    /// The configured login provider's issuer URL.
    /// Used to distinguish login JWTs from workload-federation JWTs.
    pub fn issuer(&self) -> &str {
        match self {
            AuthProvider::AwsCognito(p) => &p.issuer,
            AuthProvider::GenericOidc(p) => &p.issuer,
        }
    }
}

/// Shared login JWT checks. Generic OIDC requires an audience; Cognito access
/// tokens bind to the client through `client_id`, checked after decoding.
fn login_validation(issuer: &str, audience: Option<&str>) -> Validation {
    let mut validation = Validation::new(Algorithm::RS256);
    validation.set_issuer(&[issuer]);
    validation.set_required_spec_claims(&["exp", "iss", "sub"]);
    validation.validate_nbf = true;
    if let Some(audience) = audience {
        validation.set_audience(&[audience]);
        // set_audience checks a present claim but does not require one.
        validation.required_spec_claims.insert("aud".to_string());
    }
    validation
}

pub(crate) fn aws_auth_config() -> AuthConfiguration {
    let client_id = env::var("FELDERA_AUTH_CLIENT_ID")
        .expect("Missing environment variable FELDERA_AUTH_CLIENT_ID");
    let iss =
        env::var("FELDERA_AUTH_ISSUER").expect("Missing environment variable FELDERA_AUTH_ISSUER");
    let jwk_uri = format!("{}/.well-known/jwks.json", iss);
    // We do not validate with set_audience because it is optional,
    // and AWS Cognito doesn't consistently claim it in JWT (e.g. via Hosted UI
    // auth)
    let validation = login_validation(&iss, None);
    AuthConfiguration {
        provider: AuthProvider::AwsCognito(ProviderAwsCognito {
            issuer: iss,
            login_url: env::var("AWS_COGNITO_LOGIN_URL")
                .expect("Missing environment variable AWS_COGNITO_LOGIN_URL"),
            logout_url: env::var("AWS_COGNITO_LOGOUT_URL")
                .expect("Missing environment variable AWS_COGNITO_LOGOUT_URL"),
            jwk_uri,
        }),
        validation,
        client_id,
    }
}

/// Build the login configuration of a generic OIDC provider from its discovery
/// document. Repeats a fetch that the provider did not answer until
/// `give_up_at`, so a short provider or network outage does not stop the API
/// server at startup.
pub(crate) async fn generic_oidc_auth_config(
    api_config: &crate::config::ApiServerConfig,
    clients: &OidcClients,
    give_up_at: tokio::time::Instant,
) -> Result<AuthConfiguration, Box<dyn std::error::Error>> {
    let client_id = env::var("FELDERA_AUTH_CLIENT_ID")
        .expect("Missing environment variable FELDERA_AUTH_CLIENT_ID");
    let iss =
        env::var("FELDERA_AUTH_ISSUER").expect("Missing environment variable FELDERA_AUTH_ISSUER");

    // Use OIDC discovery to fetch jwks_uri. The operator set this issuer, so it
    // may name a provider on the deployment's own network.
    let jwk_uri = discover_login_jwks_uri(&iss, clients, give_up_at).await?;

    let validation = login_validation(&iss, Some(&api_config.auth_audience));

    // Add 'groups' scope if authorized_groups is configured
    let extra_oidc_scopes = if !api_config.authorized_groups.is_empty() {
        vec!["groups".to_string()]
    } else {
        vec![]
    };

    Ok(AuthConfiguration {
        provider: AuthProvider::GenericOidc(ProviderGenericOidc {
            issuer: iss.clone(),
            client_id: client_id.clone(),
            extra_oidc_scopes,
            jwk_uri,
        }),
        validation,
        client_id,
    })
}

#[derive(Clone)]
// Expected issuer and client_id for each authentication request
pub(crate) struct AuthConfiguration {
    pub provider: AuthProvider,
    pub validation: Validation,
    pub client_id: String,
}

/// Unified OIDC claim structure that works with all OIDC providers (AWS Cognito, Okta, Google, etc.)
#[derive(Clone, Debug, Serialize, Deserialize)]
struct OidcClaim {
    /// The audience for the token (can be string or array of strings)
    /// Using serde_json::Value to handle both cases, let jsonwebtoken lib handle validation
    aud: Option<serde_json::Value>,

    /// The client ID that authenticated (may be in aud or separate field)
    /// AWS Cognito uses this as a required field
    client_id: Option<String>,

    /// The expiration time in Unix time format
    exp: i64,

    /// The issued-at-time in Unix time format
    iat: i64,

    /// The identity provider that issued the token
    iss: String,

    /// A UUID or "subject" for the authenticated user
    sub: String,

    /// Unique identifier for the JWT
    jti: Option<String>,

    /// OAuth 2.0 scopes (can be string or array)
    scope: Option<String>,

    /// Purpose of the token (access, id, refresh)
    /// AWS Cognito requires this to be "access" for access tokens
    token_use: Option<String>,

    /// The username (provider-specific)
    /// AWS Cognito includes this field
    username: Option<String>,

    /// Email address (if available)
    email: Option<String>,

    /// Whether the identity provider verified the email address. Owner matching
    /// on `email` requires this to be `true`: an unverified, user-settable email
    /// must never confer the platform-wide `owner` role.
    #[serde(default, deserialize_with = "deserialize_bool_or_string")]
    email_verified: bool,

    /// When the user last authenticated, in Unix time. Standard OIDC (Core 1.0
    /// §2), and unchanged by token refresh, so a newer value marks a genuine
    /// new login rather than a renewed token. Drives how often Feldera asks the
    /// provider for the user's profile (see [`crate::oidc::userinfo`]).
    auth_time: Option<i64>,

    /// Tenant identifier for single-tenant deployments
    /// TODO: Deprecated, remove when no one no longer uses it
    tenant: Option<String>,

    /// Tenant identifiers for multi-tenant access
    /// Can be either an array of strings or a comma-separated string
    /// When present, user can access any of these tenants
    #[serde(default, deserialize_with = "deserialize_list")]
    tenants: Option<Vec<String>>,

    /// User groups for authorization (Okta and some other providers)
    groups: Option<Vec<String>>,

    /// Additional claims for provider-specific data
    #[serde(flatten)]
    additional_claims: serde_json::Map<String, serde_json::Value>,
}

/// Deserialize tenants claim which can be either:
/// - An array of strings: ["tenant1", "tenant2"]
/// - A comma-separated string: "tenant1,tenant2"
fn deserialize_list<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize;

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum TenantsValue {
        Array(Vec<String>),
        String(String),
    }

    let value = Option::<TenantsValue>::deserialize(deserializer)?;
    Ok(value.map(|v| match v {
        TenantsValue::Array(arr) => arr,
        TenantsValue::String(s) => s.split(',').map(|t| t.trim().to_string()).collect(),
    }))
}

#[derive(Debug)]
pub(crate) enum AuthError {
    JwtDecoding(jsonwebtoken::errors::Error),
    JwkFetch(reqwest::Error),
    /// The issuer did not answer the last key fetch, and the refresh cooldown
    /// stops a new fetch.
    IssuerUnreachable,
    JwkShape(String),
    NoTenantFound,
    InsufficientGroups,
    MissingTenantHeader,
    UnauthorizedTenant(String),
}

impl std::fmt::Display for AuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuthError::JwtDecoding(err) => err.fmt(f),
            AuthError::JwkFetch(err) => err.fmt(f),
            AuthError::IssuerUnreachable => {
                f.write_str("The issuer did not answer the last fetch of its signing keys.")
            }
            AuthError::JwkShape(err) => err.fmt(f),
            AuthError::NoTenantFound => f.write_str("You are not authorized to access any Feldera tenant. Contact your administrator if you need access to Feldera."),
            AuthError::InsufficientGroups => f.write_str("User does not belong to required groups for access."),
            AuthError::MissingTenantHeader => f.write_str("Feldera-Tenant header is required when access token contains multiple tenants."),
            AuthError::UnauthorizedTenant(tenant) => write!(f, "You are not authorized to access tenant '{}'. Check your access token's tenants claim.", tenant),
        }
    }
}

impl AuthError {
    /// True if the keys are missing because the issuer did not answer, so the
    /// error says nothing about the token.
    fn is_transient(&self) -> bool {
        match self {
            AuthError::JwkFetch(e) => is_transient(e),
            AuthError::IssuerUnreachable => true,
            _ => false,
        }
    }
}

impl From<reqwest::Error> for AuthError {
    fn from(value: reqwest::Error) -> Self {
        Self::JwkFetch(value)
    }
}

impl From<jsonwebtoken::errors::Error> for AuthError {
    fn from(value: jsonwebtoken::errors::Error) -> Self {
        Self::JwtDecoding(value)
    }
}

impl From<jsonwebtoken::errors::ErrorKind> for AuthError {
    fn from(value: jsonwebtoken::errors::ErrorKind) -> Self {
        Self::JwtDecoding(value.into())
    }
}

/// Generic OIDC token validation that can be used by all providers
/// Follows standard JWT validation practices
/// JWT claims: <https://datatracker.ietf.org/doc/html/rfc7519#section-4>
async fn decode_oidc_token(
    token: &str,
    req: &ServiceRequest,
    configuration: &AuthConfiguration,
) -> Result<TokenData<OidcClaim>, AuthError> {
    let header = decode_header(token);
    match header {
        Ok(header) => {
            match header.alg {
                // Most OIDC providers use RS256
                Algorithm::RS256 => {
                    if header.kid.is_none() {
                        debug!("JWT header missing 'kid' field");
                        return Err(jsonwebtoken::errors::ErrorKind::InvalidToken.into());
                    }

                    let kid = header.kid.unwrap();

                    let state = req.app_data::<Data<ServerState>>().unwrap();
                    let provider = &configuration.provider;
                    let fetch = || {
                        let (provider, clients) = (provider.clone(), state.oidc_clients.clone());
                        async move { fetch_jwk_keys(&provider, &clients).await }
                    };
                    let jwk = resolve_issuer_jwk(
                        &state.issuer_jwk_cache,
                        provider.issuer(),
                        &kid,
                        fetch,
                        LOGIN_REFRESH_COOLDOWN,
                    )
                    .await?;

                    let token_data = decode::<OidcClaim>(token, &jwk, &configuration.validation);
                    match token_data {
                        Ok(data) => Ok(data),
                        Err(jwt_error) => {
                            debug!("JWT token validation failed: {:?}", jwt_error.kind());
                            Err(jwt_error.into())
                        }
                    }
                }
                _ => {
                    debug!("Unsupported JWT algorithm: {:?}", header.alg);
                    Err(jsonwebtoken::errors::ErrorKind::InvalidAlgorithm.into())
                }
            }
        }
        Err(e) => {
            debug!("Failed to decode JWT header: {:?} - {}", e.kind(), e);
            Err(e.into())
        }
    }
}

/// Decode and validate OIDC token with provider-specific validations
async fn decode_token_with_validation(
    token: &str,
    req: &ServiceRequest,
    configuration: &AuthConfiguration,
) -> Result<TokenData<OidcClaim>, AuthError> {
    let token_data = decode_oidc_token(token, req, configuration).await?;

    // Cognito requires both claims; other providers may omit them.
    let is_cognito = matches!(configuration.provider, AuthProvider::AwsCognito(_));
    if token_data
        .claims
        .client_id
        .as_deref()
        .map_or(is_cognito, |client_id| client_id != configuration.client_id)
    {
        return Err(jsonwebtoken::errors::ErrorKind::InvalidAudience.into());
    }

    if token_data
        .claims
        .token_use
        .as_deref()
        .map_or(is_cognito, |token_use| token_use != "access")
    {
        return Err(jsonwebtoken::errors::ErrorKind::InvalidToken.into());
    }

    Ok(token_data)
}

/// JWKS cache keyed by (issuer, kid), shared by the login provider and the
/// federated issuers discovered from registered trust relationships.
///
/// Lock order is always gate before cache. Take an issuer's gate first, then
/// the lock around this struct, and release that lock before awaiting anything.
/// Holding this struct's lock while awaiting a gate is the reverse order and
/// deadlocks against any request already in [`resolve_issuer_jwk`], which is
/// why that function reads the gate out of a temporary rather than holding the
/// cache across the two.
pub struct IssuerJwkCache {
    /// Each issuer's keys from its last successful refresh.
    issuers: HashMap<String, IssuerKeys>,
    /// When each issuer's refresh cooldown ends.
    cooldown_until: HashMap<String, tokio::time::Instant>,
    /// The issuers that did not answer their last refresh.
    unreachable: HashSet<String>,
    /// One gate per issuer, so concurrent misses cost a single fetch. Never
    /// replaced, so a refresh in flight always holds the issuer's only gate.
    refresh_gates: HashMap<String, Arc<tokio::sync::Mutex<()>>>,
}

/// An issuer's keys, keyed by `kid`, and when they were fetched.
struct IssuerKeys {
    fetched_at: tokio::time::Instant,
    keys: HashMap<String, DecodingKey>,
}

/// How long fetched keys are fresh. A request after that refreshes them.
const JWK_FRESH_FOR: Duration = Duration::from_secs(120);

/// How long keys stay in use while their refreshes fail. Bounds how long a key
/// that the issuer removed stays valid while the issuer is unreachable.
const JWK_STALE_LIMIT: Duration = Duration::from_secs(60 * 60);

/// Minimum gap between JWKS refreshes for a federated issuer. A tenant runs
/// that issuer, so it is long: each refresh costs a discovery and a JWKS fetch.
const ISSUER_REFRESH_COOLDOWN: Duration = Duration::from_secs(30);

/// Minimum gap between JWKS refreshes for the login provider. Short, so a new
/// signing key or a failed fetch blocks logins for at most this long.
const LOGIN_REFRESH_COOLDOWN: Duration = Duration::from_secs(1);

impl IssuerJwkCache {
    pub(crate) fn new() -> Self {
        Self {
            issuers: HashMap::new(),
            cooldown_until: HashMap::new(),
            unreachable: HashSet::new(),
            refresh_gates: HashMap::new(),
        }
    }

    /// The cached key for `(issuer, kid)` if its keys are younger than
    /// `max_age`. No I/O, so the caller holds the lock only briefly (see
    /// [`resolve_issuer_jwk`]).
    fn cached(&self, issuer: &str, kid: &str, max_age: Duration) -> Option<DecodingKey> {
        let entry = self.issuers.get(issuer)?;
        if entry.fetched_at.elapsed() >= max_age {
            return None;
        }
        entry.keys.get(kid).cloned()
    }

    /// The key for `(issuer, kid)` if it needs no refresh.
    fn fresh(&self, issuer: &str, kid: &str) -> Option<DecodingKey> {
        self.cached(issuer, kid, JWK_FRESH_FOR)
    }

    /// The key for `(issuer, kid)` if it may still be used, fresh or not.
    fn usable(&self, issuer: &str, kid: &str) -> Option<DecodingKey> {
        self.cached(issuer, kid, JWK_STALE_LIMIT)
    }

    /// Replace the keys of `issuer` with freshly fetched ones, keyed by `kid`.
    /// Drops every issuer's keys past [`JWK_STALE_LIMIT`], else keys never
    /// asked for again would stay forever.
    fn insert(&mut self, issuer: &str, keys: HashMap<String, DecodingKey>) {
        self.issuers
            .retain(|_, entry| entry.fetched_at.elapsed() < JWK_STALE_LIMIT);
        let fetched_at = tokio::time::Instant::now();
        self.issuers
            .insert(issuer.to_string(), IssuerKeys { fetched_at, keys });
    }

    /// Whether `issuer` is within a refresh cooldown.
    fn cooling_down(&self, issuer: &str) -> bool {
        self.cooldown_until
            .get(issuer)
            .is_some_and(|until| tokio::time::Instant::now() < *until)
    }

    /// Start a cooldown of `duration` for `issuer`.
    fn start_cooldown(&mut self, issuer: &str, duration: Duration) {
        self.cooldown_until
            .insert(issuer.to_string(), tokio::time::Instant::now() + duration);
    }

    /// The gate that serializes refreshes for `issuer`.
    fn refresh_gate(&mut self, issuer: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.refresh_gates
            .entry(issuer.to_string())
            .or_default()
            .clone()
    }
}

async fn fetch_jwk_keys(
    provider: &AuthProvider,
    clients: &OidcClients,
) -> Result<HashMap<String, DecodingKey>, AuthError> {
    match &provider {
        AuthProvider::AwsCognito(provider) => fetch_jwk_oidc_keys(&provider.jwk_uri, clients).await,
        AuthProvider::GenericOidc(provider) => {
            fetch_jwk_oidc_keys(&provider.jwk_uri, clients).await
        }
    }
}

// We don't want to fetch keys on every authentication attempt, so cache the
// results. TODO: implement periodic refresh
//
// This shares the federated path's client so both reach an issuer the same way.
// A default `awc` client cannot: it picks one root source at compile time, and
// `rustls-0_23-webpki-roots` wins over `rustls-0_23-native-roots` whenever both
// are enabled, which happens as soon as the manager is built alongside a crate
// that asks for the former. The login provider then silently loses every root
// outside the public web PKI, including this deployment's own CA.
async fn fetch_jwk_oidc_keys(
    url: &str,
    clients: &OidcClients,
) -> Result<HashMap<String, DecodingKey>, AuthError> {
    let client = clients.for_destination(OidcDestination::OperatorConfigured);

    // An error status is a failed fetch, not a key set with a wrong shape.
    let response = client
        .get(url)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|e| {
            debug!("JWK fetch request failed: {:?}", e);
            AuthError::JwkFetch(e)
        })?;

    let keys_as_json = response.json::<Value>().await.map_err(|e| {
        debug!("Failed to read JWK response: {}", e);
        AuthError::JwkShape(e.to_string())
    })?;

    parse_rsa_jwks(&keys_as_json)
}

/// Parse a JWK set into RSA decoding keys, keyed by `kid`. Keeps only keys
/// declared for RS256 signature verification (`alg=RS256`, `use=sig`). Shared by
/// the login-provider (awc) and federated (reqwest) fetch paths.
pub(crate) fn parse_rsa_jwks(value: &Value) -> Result<HashMap<String, DecodingKey>, AuthError> {
    let filtered = value
        .get("keys")
        .ok_or_else(|| {
            debug!("JWK response missing 'keys' field");
            AuthError::JwkShape("Missing keys field".to_owned())
        })?
        .as_array()
        .ok_or_else(|| {
            debug!("JWK 'keys' field is not an array");
            AuthError::JwkShape("keys field was not an array".to_owned())
        })?
        .iter()
        .filter_map(|val| check_key_as_str("alg", "RS256", val))
        .filter_map(|val| check_key_as_str("use", "sig", val));

    let mut ret = HashMap::new();
    for json_value in filtered {
        let kid = validate_field_is_str("kid", json_value).ok_or_else(|| {
            debug!("JWK entry missing 'kid' field");
            AuthError::JwkShape("Could not extract 'kid' field".to_owned())
        })?;
        let n = validate_field_is_str("n", json_value).ok_or_else(|| {
            debug!("JWK entry missing 'n' field");
            AuthError::JwkShape("Could not extract 'n' field".to_owned())
        })?;
        let e = validate_field_is_str("e", json_value).ok_or_else(|| {
            debug!("JWK entry missing 'e' field");
            AuthError::JwkShape("Could not extract 'e' field".to_owned())
        })?;
        let decoding_key = DecodingKey::from_rsa_components(n, e).map_err(|e| {
            debug!("Failed to create decoding key: {}", e);
            AuthError::JwkShape(format!("Invalid JWK decoding key: {}", e))
        })?;
        ret.insert(kid.to_owned(), decoding_key);
    }
    Ok(ret)
}

fn check_key_as_str<'a>(key: &str, check: &str, json: &'a Value) -> Option<&'a Value> {
    if let Some(value) = validate_field_is_str(key, json)
        && value == check
    {
        return Some(json);
    }
    debug!(
        "Skipping JWK key because it did not match the required shape {} {}",
        key, json
    );
    None
}

fn validate_field_is_str<'a>(key: &str, json: &'a Value) -> Option<&'a str> {
    let value = json.get(key);
    if let Some(value) = value
        && let Some(value) = value.as_str()
    {
        return Some(value);
    }
    None
}

const API_KEY_LENGTH: usize = 128;
pub const API_KEY_PREFIX: &str = "apikey:";

/// HTTP header name for tenant selection in multi-tenant deployments
pub const TENANT_HEADER: &str = "feldera-tenant";

/// Generates a random 128 character API key, use aws-lc for FIPS compliance.
pub fn generate_api_key() -> String {
    const ALPHABET: &[u8; 62] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let key_end = API_KEY_PREFIX.len() + API_KEY_LENGTH;
    let mut key = String::with_capacity(key_end);
    key.push_str(API_KEY_PREFIX); // the prefix is part of the public API.
    // The low six bits of a byte index the alphabet and the two values past its
    // end are dropped, so every character is equally likely. One fill covers
    // the key with a wide margin; the second guards the improbable shortfall.
    let mut random_bytes = [0u8; 2 * API_KEY_LENGTH];
    for _ in 0..2 {
        aws_lc_rs::rand::fill(&mut random_bytes)
            .expect("the cryptographic module could not produce random bytes");
        let characters = random_bytes
            .iter()
            .filter_map(|byte| ALPHABET.get(usize::from(byte & 0x3f)))
            .map(|&c| char::from(c));
        key.extend(characters.take(key_end - key.len()));
        if key.len() == key_end {
            break;
        }
    }
    assert_eq!(key.len(), key_end, "too few usable random bytes");
    key
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use actix_http::{HttpMessage, StatusCode};
    use actix_web::{
        App, HttpRequest, HttpResponse,
        body::{BoxBody, EitherBody},
        dev::ServiceResponse,
        http::{self},
        test, web,
    };
    use actix_web_httpauth::middleware::HttpAuthentication;
    use base64::Engine;
    use chrono::Utc;
    use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation, encode};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::{Mutex, RwLock, oneshot};
    use uuid::Uuid;

    use super::{AuthError, AuthenticatedPrincipal};
    use crate::db::types::role::{MintableKeyRole, Role};
    use crate::oidc::fetch::OidcClients;
    use crate::{
        api::main::ServerState,
        auth::{self, AuthConfiguration, AuthProvider, OidcClaim},
        config::{ApiServerConfig, BasePath},
        db::storage::Storage,
        ensure_default_crypto_provider,
    };
    use crate::{auth::fetch_jwk_oidc_keys, config::CommonConfig};
    use rsa::pkcs1::{EncodeRsaPrivateKey, LineEnding};
    use rsa::pkcs8::EncodePublicKey;
    use rsa::{RsaPrivateKey, RsaPublicKey};

    /// The session endpoint is the one route a login with no resolvable acting
    /// tenant may reach, so the console can drive its tenant picker. The
    /// exemption compares the path root-relative and therefore survives a
    /// subpath deployment; comparing `req.path()` raw would strand such a login
    /// at the very endpoint meant to unstick it. Removing the `BasePath` strip
    /// in `is_session_request` flips the `/feldera` case to false.
    // `#[actix_web::test]` (not `#[test]`) because `use actix_web::test`
    // shadows the built-in test attribute in this module; the body is pure.
    #[actix_web::test]
    async fn session_request_is_recognized_under_a_base_path() {
        let session_request = |base_path: &str, uri: &str| {
            auth::is_session_request(
                &test::TestRequest::get()
                    .uri(uri)
                    .app_data(BasePath(base_path.to_string()))
                    .to_srv_request(),
            )
        };

        assert!(session_request("", "/v0/config/session"));
        assert!(session_request("/feldera", "/feldera/v0/config/session"));
        // No other endpoint is exempt, prefixed or not, and neither is a write
        // to the session path.
        assert!(!session_request("", "/v0/pipelines"));
        assert!(!session_request("/feldera", "/feldera/v0/pipelines"));
        assert!(!auth::is_session_request(
            &test::TestRequest::post()
                .uri("/feldera/v0/config/session")
                .app_data(BasePath("/feldera".to_string()))
                .to_srv_request()
        ));
    }

    async fn setup(claim: OidcClaim) -> (String, DecodingKey) {
        let rsa = RsaPrivateKey::new(&mut rand::thread_rng(), 2048).unwrap();
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some("rsa01".to_owned());

        let token_encoded = encode(
            &header,
            &claim,
            &EncodingKey::from_rsa_pem(rsa.to_pkcs1_pem(LineEnding::LF).unwrap().as_bytes())
                .unwrap(),
        )
        .unwrap();
        let decoding_key = DecodingKey::from_rsa_pem(
            RsaPublicKey::from(&rsa)
                .to_public_key_pem(LineEnding::LF)
                .unwrap()
                .as_bytes(),
        )
        .unwrap();
        let token = token_encoded.as_str();
        (token.to_owned(), decoding_key)
    }

    fn validation(aud: &str, iss: &str) -> Validation {
        let mut validation = super::login_validation(iss, None);
        validation.set_audience(&[aud]);
        validation
    }

    fn default_manager_test_config() -> ApiServerConfig {
        ApiServerConfig {
            auth_provider: crate::config::AuthProviderType::AwsCognito,
            dev_mode: false,
            dump_openapi: false,
            allowed_origins: None,
            demos_dir: vec![],
            telemetry: "".to_owned(),
            conceptualhq: "".to_owned(),
            product_fruits: "".to_owned(),
            support_data_collection_frequency: 15,
            support_data_retention: 3,
            authorized_groups: vec![],
            individual_tenant: true,
            issuer_tenant: false,
            auth_audience: "feldera-api".to_string(),
            owners: vec![],
            owner_trusts: crate::config::OwnerTrusts::default(),
            allow_internal_tenant_trust_issuers: false,
            default_role: Role::Read,
            first_user_role: Role::Admin,
            provision_on_login: true,
            http_base_path: String::new(),
            enable_pipeline_resize: false,
            enable_storage_classes_allowlist: false,
            storage_classes: vec![],
            enable_volume_attributes_classes_allowlist: false,
            volume_attributes_classes: vec![],
            upper_limit_storage_megabyte: None,
            upper_limit_memory_megabyte: None,
            enable_storage_autoscaling: None,
            max_json_body_bytes: 64 * 1024 * 1024,
        }
    }

    fn default_claim() -> OidcClaim {
        OidcClaim {
            aud: None,
            client_id: Some("some-client".to_owned()),
            exp: Utc::now().timestamp() + 1000,
            iat: Utc::now().timestamp() + 1000,
            iss: "some-iss".to_owned(),
            sub: "some-sub".to_owned(),
            jti: Some("some-jti".to_owned()),
            scope: Some("".to_owned()),
            token_use: Some("access".to_owned()),
            username: Some("some-user".to_owned()),
            email: None,
            email_verified: false,
            auth_time: None,
            tenant: None,
            tenants: None,
            groups: None,
            additional_claims: serde_json::Map::new(),
        }
    }

    /// Empty and whitespace claim entries mean "no claim": they fall through
    /// to derivation instead of naming a tenant literally called "".
    #[tokio::test]
    async fn empty_claim_entries_are_ignored() {
        use super::OidcClaimExt;
        use jsonwebtoken::TokenData;

        let config = default_manager_test_config();
        let headers = actix_web::http::header::HeaderMap::new();
        let name_for = |tenant: Option<&str>, tenants: Option<Vec<&str>>| {
            let mut claim = default_claim();
            claim.tenant = tenant.map(str::to_string);
            claim.tenants = tenants.map(|ts| ts.into_iter().map(str::to_string).collect());
            TokenData {
                header: Header::new(Algorithm::RS256),
                claims: claim,
            }
            .tenant_name(&config, &headers)
        };

        // individual_tenant is on, so a token with no usable claim derives
        // its personal tenant from the sub.
        assert_eq!(name_for(None, None).unwrap(), "some-sub");
        assert_eq!(name_for(Some(""), None).unwrap(), "some-sub");
        assert_eq!(name_for(None, Some(vec![""])).unwrap(), "some-sub");
        assert_eq!(name_for(None, Some(vec!["  ", ""])).unwrap(), "some-sub");
        // Usable entries survive, trimmed, with empties dropped around them.
        assert_eq!(name_for(None, Some(vec![" acme "])).unwrap(), "acme");
        assert_eq!(name_for(None, Some(vec!["", "acme"])).unwrap(), "acme");
    }

    async fn run_test(
        req: actix_http::Request,
        decoding_key: Option<DecodingKey>,
        api_key: Option<String>,
        validation: Validation,
    ) -> ServiceResponse<EitherBody<BoxBody>> {
        let (app, _, _db) = login_app(
            decoding_key,
            api_key,
            validation,
            "some-url",
            default_manager_test_config(),
        )
        .await;
        test::call_service(&app, req).await
    }

    /// The auth middleware over one route, with the login provider's JWKS at
    /// `jwk_uri`, and its server state. The last value keeps the test database
    /// alive.
    async fn login_app(
        decoding_key: Option<DecodingKey>,
        api_key: Option<String>,
        validation: Validation,
        jwk_uri: &str,
        manager_config: ApiServerConfig,
    ) -> (
        impl actix_web::dev::Service<
            actix_http::Request,
            Response = ServiceResponse<EitherBody<BoxBody>>,
            Error = actix_web::Error,
        >,
        actix_web::web::Data<ServerState>,
        impl Sized,
    ) {
        let client_id = validation
            .aud
            .as_ref()
            .unwrap()
            .iter()
            .next()
            .unwrap()
            .clone();
        let config = AuthConfiguration {
            provider: AuthProvider::AwsCognito(auth::ProviderAwsCognito {
                issuer: "some-iss".to_string(),
                jwk_uri: jwk_uri.to_string(),
                login_url: "some".to_string(),
                logout_url: "some".to_string(),
            }),
            validation,
            client_id,
        };
        let closure = auth::auth_validator;
        let auth_middleware = HttpAuthentication::with_fn(closure);

        let common_config = CommonConfig {
            bind_address: "127.0.0.1".to_string(),
            api_host: "127.0.0.1".to_string(),
            api_port: 0,
            compiler_host: "127.0.0.1".to_string(),
            compiler_port: 8085,
            sql_compilation_timeout_secs: 120,
            runner_host: "127.0.0.1".to_string(),
            runner_port: 8089,
            platform_version: "v0".to_string(),
            http_workers: 1,
            unstable_features: None,
            fips: false,
            enable_https: false,
            https_tls_cert_path: None,
            https_tls_key_path: None,
            private_ca_cert_path: None,
            https_client_cert_path: None,
            https_client_key_path: None,
            require_client_certificates: false,
            pipeline_monitor_events_retention: 720,
            disable_cluster_monitor_resources: false,
            allow_rust_udfs: true,
        };

        let (conn, db_guard) = crate::db::test::setup_pg().await;
        if let Some(api_key) = api_key {
            let tenant_id = conn
                .get_or_create_tenant_id(
                    Uuid::now_v7(),
                    "some-name".to_string(),
                    "some-provider".to_string(),
                )
                .await
                .unwrap();
            conn.store_api_key_hash(
                tenant_id,
                Uuid::now_v7(),
                "foo",
                &api_key,
                MintableKeyRole::Write,
            )
            .await
            .unwrap();
        }
        let db = Arc::new(Mutex::new(conn));
        let state = actix_web::web::Data::new(
            ServerState::new(
                common_config,
                manager_config,
                db,
                Arc::new(RwLock::new(None)),
            )
            .await
            .unwrap(),
        );
        if let Some(decoding_key) = decoding_key {
            state.issuer_jwk_cache.lock().await.insert(
                "some-iss",
                HashMap::from([("rsa01".to_owned(), decoding_key)]),
            );
        }
        let app = App::new()
            .app_data(state.clone())
            .app_data(config)
            .wrap(auth_middleware)
            .route(
                "/",
                web::get().to(|req: HttpRequest| async move {
                    {
                        // After auth, a principal must be installed with at least
                        // the read role (login creates the tenant => admin; the
                        // test API key carries write).
                        let ext = req.extensions();
                        let principal = ext.get::<AuthenticatedPrincipal>().unwrap();
                        assert!(principal.role.satisfies(Role::Read));
                    }
                    HttpResponse::build(StatusCode::OK).await
                }),
            );
        (test::init_service(app).await, state, db_guard)
    }

    #[actix_web::test]
    async fn invalid_url() {
        ensure_default_crypto_provider();
        // Fail URL parsing without depending on whether localhost serves HTTP.
        let url = "http://[invalid".to_owned();
        let res = fetch_jwk_oidc_keys(&url, &OidcClients::new(&[]).unwrap()).await;
        assert!(matches!(res.err().unwrap(), AuthError::JwkFetch(_)));
    }

    #[tokio::test]
    async fn owner_matching_ignores_empty_entries() {
        use super::is_configured_owner;
        let owners = vec!["owner@example.com".to_string(), "iss sub2".to_string()];
        // Matches by email and by provider-qualified "<issuer> <subject>".
        assert!(is_configured_owner(
            &owners,
            "iss",
            "x",
            Some("owner@example.com")
        ));
        assert!(is_configured_owner(&owners, "iss", "sub2", None));
        assert!(!is_configured_owner(
            &owners,
            "iss",
            "nobody",
            Some("no@x.com")
        ));
        // A blank entry (trailing/double comma in FELDERA_OWNERS) must never
        // match a token with an empty/absent email or subject.
        let with_blank = vec!["a".to_string(), "".to_string(), "b".to_string()];
        assert!(!is_configured_owner(&with_blank, "iss", "", Some("")));
        assert!(!is_configured_owner(&with_blank, "iss", "", None));
    }

    /// A provider that spells `email_verified` as a string still confers owner
    /// on an `owners` entry naming that email, and `auth_time` reaches the
    /// profile refresh.
    #[tokio::test]
    async fn a_string_email_verified_still_counts_as_verified() {
        let parse = |json: &str| serde_json::from_str::<OidcClaim>(json).unwrap();
        let base = r#""exp":1,"iat":1,"iss":"i","sub":"s""#;

        let cognito = parse(&format!(r#"{{{base},"email_verified":"true"}}"#));
        assert!(cognito.email_verified);
        assert!(parse(&format!(r#"{{{base},"email_verified":true}}"#)).email_verified);
        assert!(!parse(&format!(r#"{{{base},"email_verified":"false"}}"#)).email_verified);
        // Absent, or a shape neither spelling covers, reads as unverified
        // rather than failing the whole token.
        assert!(!parse(&format!("{{{base}}}")).email_verified);
        assert!(!parse(&format!(r#"{{{base},"email_verified":"maybe"}}"#)).email_verified);

        assert_eq!(
            parse(&format!(r#"{{{base},"auth_time":1737000000}}"#)).auth_time,
            Some(1737000000)
        );
        assert_eq!(parse(&format!("{{{base}}}")).auth_time, None);
    }

    #[tokio::test]
    async fn valid_token() {
        let claim = default_claim();
        let validation = validation("some-client", "some-iss");
        let (token, decoding_key) = setup(claim).await;
        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((http::header::AUTHORIZATION, format!("Bearer {}", token)))
            .to_request();
        let res = run_test(req, Some(decoding_key), None, validation).await;
        assert_eq!(200, res.status());
    }

    /// A JWKS endpoint at the returned URL. It signals the first request, and
    /// answers each with `body` only after the release fires.
    async fn held_jwks_server(
        body: &'static str,
    ) -> (String, oneshot::Receiver<()>, oneshot::Sender<()>) {
        use futures_util::FutureExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/jwks", listener.local_addr().unwrap());
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let release = release_rx.shared();
        tokio::spawn(async move {
            let mut started = Some(started_tx);
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                if let Some(started) = started.take() {
                    let _ = started.send(());
                }
                let release = release.clone();
                tokio::spawn(async move {
                    let _ = socket.read(&mut [0; 4096]).await;
                    let _ = release.await;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        (url, started_rx, release_tx)
    }

    /// An unverified token picks the `kid`. On the login path, its JWKS fetch
    /// must not block a valid login whose key is cached.
    #[tokio::test]
    async fn an_unknown_login_kid_does_not_block_a_valid_login() {
        let (jwk_uri, fetching, release) = held_jwks_server(r#"{"keys":[]}"#).await;
        let (token, decoding_key) = setup(default_claim()).await;
        let validation = validation("some-client", "some-iss");
        let (app, _, _db) = login_app(
            Some(decoding_key),
            None,
            validation,
            &jwk_uri,
            default_manager_test_config(),
        )
        .await;

        let call = |token: String| {
            let req = test::TestRequest::get()
                .uri("/")
                .insert_header((http::header::AUTHORIZATION, format!("Bearer {token}")))
                .to_request();
            test::call_service(&app, req)
        };
        // Same claims, unsigned, with a `kid` the provider never issued.
        let unknown_kid = |kid: &str| {
            let header = format!(r#"{{"alg":"RS256","kid":"{kid}"}}"#);
            let claims = token.split('.').nth(1).unwrap();
            format!("{}.{claims}.AAAA", super::URL_SAFE_NO_PAD.encode(header))
        };

        let unknown_done = AtomicUsize::new(0);
        let unknown_call = |kid: &str| {
            let call = call(unknown_kid(kid));
            async {
                let res = call.await;
                unknown_done.fetch_add(1, Ordering::SeqCst);
                res
            }
        };
        // Bounds a broken build to a failure instead of a hang.
        let guard = Duration::from_secs(60);
        let (unknown, (valid, unknown_done_first)) = tokio::join!(unknown_call("unknown"), async {
            // The JWKS server holds its answer until this login is done, so
            // the unknown-kid request finishes first only if the login waited
            // for its fetch to time out.
            tokio::time::timeout(guard, fetching)
                .await
                .unwrap()
                .unwrap();
            let valid = tokio::time::timeout(guard, call(token.clone()))
                .await
                .unwrap();
            let unknown_done_first = unknown_done.load(Ordering::SeqCst);
            release.send(()).unwrap();
            (valid, unknown_done_first)
        },);

        assert_eq!(200, valid.status());
        assert_eq!(
            0, unknown_done_first,
            "a valid login waited behind a JWKS fetch"
        );
        assert_eq!(401, unknown.status());
    }

    /// A failed login JWKS fetch starts the one second login cooldown, so a
    /// provider outage costs at most one fetch a second.
    #[tokio::test]
    async fn a_failed_login_jwks_fetch_starts_a_one_second_cooldown() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let jwks = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&jwks)
            .await;
        let jwk_uri = format!("{}/jwks", jwks.uri());
        let validation = validation("some-client", "some-iss");
        let (app, state, _db) = login_app(
            None,
            None,
            validation,
            &jwk_uri,
            default_manager_test_config(),
        )
        .await;
        let (token, _) = setup(default_claim()).await;
        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((http::header::AUTHORIZATION, format!("Bearer {token}")))
            .to_request();

        let before = tokio::time::Instant::now();
        assert_eq!(503, test::call_service(&app, req).await.status());
        // Bounds instead of a timed retry, so a stalled machine cannot change
        // the result.
        let second = Duration::from_secs(1);
        let until = state.issuer_jwk_cache.lock().await.cooldown_until["some-iss"];
        assert!(before + second <= until && until <= tokio::time::Instant::now() + second);
    }

    /// The status, the `Retry-After` header and the error code of a login
    /// with a correctly signed token, when the provider gives `jwks_answer` to
    /// each fetch of its keys. The second login comes in the cooldown of the
    /// fetch that the first one started.
    async fn logins_with_jwks_answer(
        jwks_answer: wiremock::ResponseTemplate,
    ) -> [(StatusCode, Option<String>, Option<String>); 2] {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer};

        let jwks = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(jwks_answer)
            .expect(1)
            .mount(&jwks)
            .await;
        let jwk_uri = format!("{}/jwks", jwks.uri());
        let (app, state, _db) = login_app(
            None,
            None,
            validation("some-client", "some-iss"),
            &jwk_uri,
            default_manager_test_config(),
        )
        .await;
        let (token, _) = setup(default_claim()).await;
        let login = async || {
            let req = test::TestRequest::get()
                .uri("/")
                .insert_header((http::header::AUTHORIZATION, format!("Bearer {token}")))
                .to_request();
            let res = test::call_service(&app, req).await;
            let retry_after = res.headers().get(http::header::RETRY_AFTER);
            let retry_after = retry_after.map(|v| v.to_str().unwrap().to_string());
            let status = res.status();
            let body: serde_json::Value =
                serde_json::from_slice(&test::read_body(res).await).unwrap_or_default();
            let error_code = body["error_code"].as_str().map(String::from);
            (status, retry_after, error_code)
        };

        let first = login().await;
        // The login cooldown is one second. Make it longer, so that a stalled
        // machine cannot move the second login out of it.
        let mut cache = state.issuer_jwk_cache.lock().await;
        cache.start_cooldown("some-iss", Duration::from_secs(600));
        drop(cache);
        [first, login().await]
    }

    /// A provider that cannot serve its keys says nothing about the token. The
    /// login gets a 503 that a client can try again, not a 401, also in the
    /// cooldown that stops a new fetch.
    #[tokio::test]
    async fn a_login_gets_503_while_the_provider_is_unavailable() {
        let unavailable = (
            StatusCode::SERVICE_UNAVAILABLE,
            Some(crate::error::SERVICE_UNAVAILABLE_RETRY_AFTER_SECONDS.to_string()),
            Some("AuthProviderUnavailable".to_string()),
        );
        let logins = logins_with_jwks_answer(wiremock::ResponseTemplate::new(503)).await;
        assert_eq!([unavailable.clone(), unavailable], logins);
    }

    /// A provider that answers, but not with usable keys, stays a 401. Another
    /// attempt does not help.
    #[tokio::test]
    async fn a_login_gets_401_when_the_provider_answers_without_keys() {
        use wiremock::ResponseTemplate;

        for answer in [
            ResponseTemplate::new(404),
            ResponseTemplate::new(200).set_body_string("not JSON"),
        ] {
            for (status, retry_after, _) in logins_with_jwks_answer(answer).await {
                assert_eq!((StatusCode::UNAUTHORIZED, None), (status, retry_after));
            }
        }
    }

    /// An RSA key, the JWKS document that publishes it as `rsa01`, and a login
    /// token that it signed.
    fn jwks_and_token() -> (serde_json::Value, String) {
        use rsa::traits::PublicKeyParts;

        let rsa = RsaPrivateKey::new(&mut rand::thread_rng(), 2048).unwrap();
        let b64 = |bytes: Vec<u8>| super::URL_SAFE_NO_PAD.encode(bytes);
        let jwks = serde_json::json!({ "keys": [{
            "kty": "RSA", "alg": "RS256", "use": "sig", "kid": "rsa01",
            "n": b64(rsa.n().to_bytes_be()), "e": b64(rsa.e().to_bytes_be()),
        }] });
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some("rsa01".to_string());
        let pem = rsa.to_pkcs1_pem(LineEnding::LF).unwrap();
        let key = EncodingKey::from_rsa_pem(pem.as_bytes()).unwrap();
        (jwks, encode(&header, &default_claim(), &key).unwrap())
    }

    /// The keys that startup fetched serve a login while the provider is down.
    /// Without the fetch at startup, that login is the first to ask for the
    /// keys, and it fails.
    #[tokio::test]
    async fn keys_fetched_at_startup_serve_a_login_during_a_provider_outage() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let (jwks, token) = jwks_and_token();
        let provider = MockServer::start().await;
        // The provider serves its keys once, to startup. After that it is down.
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(ResponseTemplate::new(200).set_body_json(jwks))
            .up_to_n_times(1)
            .expect(1)
            .mount(&provider)
            .await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(ResponseTemplate::new(503))
            .expect(0)
            .mount(&provider)
            .await;
        let jwk_uri = format!("{}/jwks", provider.uri());
        let (app, state, _db) = login_app(
            None,
            None,
            validation("some-client", "some-iss"),
            &jwk_uri,
            default_manager_test_config(),
        )
        .await;

        let login_provider = AuthProvider::AwsCognito(auth::ProviderAwsCognito {
            issuer: "some-iss".to_string(),
            jwk_uri: jwk_uri.clone(),
            login_url: "some".to_string(),
            logout_url: "some".to_string(),
        });
        let now = tokio::time::Instant::now();
        auth::prefetch_login_jwks(&state, &login_provider, now).await;

        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((http::header::AUTHORIZATION, format!("Bearer {token}")))
            .to_request();
        assert_eq!(200, test::call_service(&app, req).await.status());
    }

    /// Startup reads the discovery document again after the provider fails to
    /// serve it once.
    #[tokio::test]
    async fn startup_discovery_repeats_after_a_provider_error() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        ensure_default_crypto_provider();
        let provider = MockServer::start().await;
        let discovery =
            || Mock::given(method("GET")).and(path("/.well-known/openid-configuration"));
        discovery()
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .expect(1)
            .mount(&provider)
            .await;
        discovery()
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "jwks_uri": "keys" })),
            )
            .expect(1)
            .mount(&provider)
            .await;

        let give_up_at = tokio::time::Instant::now() + Duration::from_secs(60);
        let clients = OidcClients::new(&[]).unwrap();
        let jwks_uri = auth::discover_login_jwks_uri(&provider.uri(), &clients, give_up_at).await;
        assert_eq!(Ok("keys".to_string()), jwks_uri);
    }

    /// A provider without a discovery document is a wrong configuration.
    /// Startup fails at once, and the error names the setting to correct.
    #[tokio::test]
    async fn startup_discovery_fails_at_once_for_a_wrong_issuer() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        ensure_default_crypto_provider();
        let provider = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(404))
            .expect(1)
            .mount(&provider)
            .await;

        let give_up_at = tokio::time::Instant::now() + Duration::from_secs(60);
        let clients = OidcClients::new(&[]).unwrap();
        let error = auth::discover_login_jwks_uri(&provider.uri(), &clients, give_up_at)
            .await
            .unwrap_err();
        assert!(error.contains("FELDERA_AUTH_ISSUER"), "{error}");
        assert!(error.contains(&provider.uri()), "{error}");
    }

    #[tokio::test]
    async fn cognito_requires_client_and_access_token_use() {
        for missing in ["client_id", "token_use"] {
            let mut claim = default_claim();
            match missing {
                "client_id" => claim.client_id = None,
                "token_use" => claim.token_use = None,
                _ => unreachable!(),
            }
            let (token, decoding_key) = setup(claim).await;
            let req = test::TestRequest::get()
                .uri("/")
                .insert_header((http::header::AUTHORIZATION, format!("Bearer {token}")))
                .to_request();
            let res = run_test(
                req,
                Some(decoding_key),
                None,
                validation("some-client", "some-iss"),
            )
            .await;
            assert_eq!(res.status(), 401, "accepted token without {missing}");
        }
    }

    #[tokio::test]
    async fn login_validation_requires_audience_and_enforces_nbf() {
        for audience in [None, Some("some-client")] {
            for nbf in [None, Some(serde_json::json!(Utc::now().timestamp() + 3600))] {
                let mut claim = default_claim();
                claim.aud = audience.map(|aud| serde_json::json!(aud));
                if let Some(nbf) = &nbf {
                    claim
                        .additional_claims
                        .insert("nbf".to_string(), nbf.clone());
                }
                let (token, key) = setup(claim).await;
                let result = jsonwebtoken::decode::<OidcClaim>(
                    &token,
                    &key,
                    &super::login_validation("some-iss", Some("some-client")),
                );
                assert_eq!(result.is_ok(), audience.is_some() && nbf.is_none());
            }
        }
    }

    #[tokio::test]
    async fn tenant_selector_rejects_ambiguous_or_malformed_headers() {
        use actix_web::http::header::{HeaderMap, HeaderName, HeaderValue};
        let name = HeaderName::from_static("feldera-tenant");
        let mut headers = HeaderMap::new();
        assert_eq!(super::tenant_selector(&headers).unwrap(), None);
        for valid in ["tenant-x", "00000000-0000-0000-0000-000000000000"] {
            headers.insert(name.clone(), HeaderValue::from_str(valid).unwrap());
            assert_eq!(super::tenant_selector(&headers).unwrap(), Some(valid));
        }
        for invalid in [b"".as_slice(), b"   ", b"\xff"] {
            headers.insert(name.clone(), HeaderValue::from_bytes(invalid).unwrap());
            assert!(super::tenant_selector(&headers).is_err());
        }
        headers.insert(name.clone(), HeaderValue::from_static("tenant-x"));
        headers.append(name, HeaderValue::from_static("tenant-y"));
        assert!(super::tenant_selector(&headers).is_err());
    }

    #[tokio::test]
    async fn expired_token() {
        let mut claim = default_claim();
        claim.exp = Utc::now().timestamp() - 10000;
        let validation = validation("some-client", "some-iss");
        let (token, decoding_key) = setup(claim).await;
        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((http::header::AUTHORIZATION, format!("Bearer {}", token)))
            .to_request();
        let res = run_test(req, Some(decoding_key), None, validation).await;
        assert_eq!(401, res.status());
        assert_eq!(
            "Bearer error_description=\"ExpiredSignature\"",
            res.headers().get("www-authenticate").unwrap()
        );
    }

    #[tokio::test]
    async fn non_access_use_token() {
        let mut claim = default_claim();
        claim.token_use = Some("sig".to_owned());
        let validation = validation("some-client", "some-iss");
        let (token, decoding_key) = setup(claim).await;
        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((http::header::AUTHORIZATION, format!("Bearer {}", token)))
            .to_request();
        let res = run_test(req, Some(decoding_key), None, validation).await;
        assert_eq!(401, res.status());
        assert_eq!(
            "Bearer error_description=\"InvalidToken\"",
            res.headers().get("www-authenticate").unwrap()
        );
    }

    #[tokio::test]
    async fn different_key() {
        let claim = default_claim();
        let validation = validation("some-client", "some-iss");
        let (token, _) = setup(claim.clone()).await;
        let (_, decoding_key) = setup(claim).await; // force a key change
        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((http::header::AUTHORIZATION, format!("Bearer {}", token)))
            .to_request();
        let res = run_test(req, Some(decoding_key), None, validation).await;
        assert_eq!(401, res.status());
        assert_eq!(
            "Bearer error_description=\"InvalidSignature\"",
            res.headers().get("www-authenticate").unwrap()
        );
    }

    #[tokio::test]
    async fn different_client() {
        let claim = default_claim();
        let validation = validation("some-other-client", "some-iss");
        let (token, decoding_key) = setup(claim).await;
        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((http::header::AUTHORIZATION, format!("Bearer {}", token)))
            .to_request();
        let res = run_test(req, Some(decoding_key), None, validation).await;
        assert_eq!(401, res.status());
        assert_eq!(
            "Bearer error_description=\"InvalidAudience\"",
            res.headers().get("www-authenticate").unwrap()
        );
    }

    #[tokio::test]
    async fn different_iss() {
        let claim = default_claim();
        let validation = validation("some-client", "some-other-iss");
        let (token, decoding_key) = setup(claim).await;
        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((http::header::AUTHORIZATION, format!("Bearer {}", token)))
            .to_request();
        let res = run_test(req, Some(decoding_key), None, validation).await;
        assert_eq!(401, res.status());
        assert_eq!(
            "Bearer error_description=\"InvalidIssuer\"",
            res.headers().get("www-authenticate").unwrap()
        );
    }

    #[tokio::test]
    async fn modified_token() {
        let claim = default_claim();
        let validation = validation("some-client", "some-other-iss");
        let (token, decoding_key) = setup(claim).await;

        // Modify the claim
        let base64_parts: Vec<&str> = token.split('.').collect();
        let claim_base64 = base64::engine::general_purpose::STANDARD_NO_PAD
            .decode(base64_parts.get(1).unwrap())
            .unwrap();
        let claim_str = std::str::from_utf8(&claim_base64).unwrap();
        let claim_str_modified = claim_str.replace("some-user", "some-other-user");
        let modified_base64_claim =
            base64::engine::general_purpose::STANDARD_NO_PAD.encode(claim_str_modified);
        let new_token = token.replace(base64_parts.get(1).unwrap(), modified_base64_claim.as_str());
        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((http::header::AUTHORIZATION, format!("Bearer {}", new_token)))
            .to_request();
        let res = run_test(req, Some(decoding_key), None, validation).await;
        assert_eq!(401, res.status());
        assert_eq!(
            "Bearer error_description=\"InvalidSignature\"",
            res.headers().get("www-authenticate").unwrap()
        );
    }

    /// A caller cannot find out if a tenant trusts the issuer of a token. All
    /// rejections give the same reply and take the minimum time. This includes
    /// tokens with a valid signature, because anyone can get such a token from
    /// a public issuer, for example GitHub Actions.
    #[tokio::test]
    async fn federated_rejections_do_not_reveal_trusted_issuers() {
        const TRUSTED: &str = "https://trusted.example.com";
        const SLOW: &str = "https://slow.example.com";
        const OPERATOR: &str = "https://operator.example.com";
        let pem = |rsa: &RsaPrivateKey| {
            EncodingKey::from_rsa_pem(rsa.to_pkcs1_pem(LineEnding::LF).unwrap().as_bytes()).unwrap()
        };
        let issuer_rsa = RsaPrivateKey::new(&mut rand::thread_rng(), 2048).unwrap();
        let issuer_key = pem(&issuer_rsa);
        let forged_key = pem(&RsaPrivateKey::new(&mut rand::thread_rng(), 2048).unwrap());
        let public_key = DecodingKey::from_rsa_pem(
            RsaPublicKey::from(&issuer_rsa)
                .to_public_key_pem(LineEnding::LF)
                .unwrap()
                .as_bytes(),
        )
        .unwrap();

        let mut config = default_manager_test_config();
        config.owner_trusts = crate::config::OwnerTrusts(vec![crate::config::OwnerTrust {
            issuer: OPERATOR.to_string(),
            subject: "repo:x".to_string(),
            audience: None,
        }]);
        let (app, state, _db) = login_app(
            None,
            None,
            validation("some-client", "some-iss"),
            "some-url",
            config,
        )
        .await;
        {
            let db = state.db.lock().await;
            let tenant = db
                .get_or_create_tenant_id(Uuid::now_v7(), "t".to_string(), "p".to_string())
                .await
                .unwrap();
            for (name, issuer) in [("ci", TRUSTED), ("slow", SLOW)] {
                db.create_oidc_trust(
                    tenant,
                    Uuid::now_v7(),
                    name,
                    None,
                    issuer,
                    "repo:x",
                    None,
                    Role::Write,
                    crate::oidc::destination::TenantIssuerPolicy::PublicHttpsOnly,
                )
                .await
                .unwrap();
            }
        }
        {
            // The cooldown stops a JWKS fetch for an unknown kid.
            let mut cache = state.issuer_jwk_cache.lock().await;
            for issuer in [TRUSTED, OPERATOR] {
                let keys = HashMap::from([("rsa01".to_owned(), public_key.clone())]);
                cache.insert(issuer, keys);
                cache.start_cooldown(issuer, Duration::from_secs(600));
            }
        }
        // A held refresh gate makes a JWKS fetch for SLOW wait forever.
        let gate = state.issuer_jwk_cache.lock().await.refresh_gate(SLOW);
        let _slow_fetch = gate.lock().await;
        let token = |iss: &str, kid: &str, key: &EncodingKey, exp: i64| {
            let mut claim = default_claim();
            claim.iss = iss.to_string();
            claim.exp = exp;
            let mut header = Header::new(Algorithm::RS256);
            header.kid = Some(kid.to_string());
            encode(&header, &claim, key).unwrap()
        };
        let reply = async |token: String| {
            let req = test::TestRequest::get()
                .uri("/")
                .insert_header((http::header::AUTHORIZATION, format!("Bearer {token}")))
                .to_request();
            let sent = std::time::Instant::now();
            let res = test::call_service(&app, req).await;
            assert_eq!(401, res.status());
            assert!(sent.elapsed() >= super::FEDERATED_REJECTION_FLOOR);
            let header = res.headers().get("www-authenticate").cloned().unwrap();
            (header, test::read_body(res).await)
        };
        let valid = Utc::now().timestamp() + 1000;

        let cases = [
            (
                "untrusted issuer",
                token("https://other.example.com", "rsa01", &forged_key, valid),
            ),
            ("unknown kid", token(TRUSTED, "unknown", &forged_key, valid)),
            (
                "forged signature",
                token(TRUSTED, "rsa01", &forged_key, valid),
            ),
            // The subject of default_claim does not match "repo:x".
            (
                "subject unmatched",
                token(TRUSTED, "rsa01", &issuer_key, valid),
            ),
            (
                "expired",
                token(TRUSTED, "rsa01", &issuer_key, valid - 10_000),
            ),
            (
                "operator issuer",
                token(OPERATOR, "rsa01", &forged_key, valid),
            ),
            ("slow issuer", token(SLOW, "rsa01", &forged_key, valid)),
        ];
        // Concurrent, so the test sleeps the minimum time once.
        let reply = &reply;
        let replies = futures_util::future::join_all(
            cases.map(|(case, token)| async move { (case, reply(token).await) }),
        );
        let replies = tokio::time::timeout(10 * super::FEDERATED_REJECTION_FLOOR, replies)
            .await
            .expect("a rejection must not wait for a JWKS fetch");
        assert_eq!(
            format!(
                "Bearer error_description=\"{}\"",
                super::FEDERATED_TOKEN_REJECTED
            ),
            replies[0].1.0
        );
        for (case, reply) in &replies {
            assert_eq!(&replies[0].1, reply, "{case}");
        }

        // A matching token from a tenant trust does not wait for the minimum time.
        let mut claim = default_claim();
        claim.iss = TRUSTED.to_string();
        claim.sub = "repo:x".to_string();
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some("rsa01".to_string());
        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((
                http::header::AUTHORIZATION,
                format!("Bearer {}", encode(&header, &claim, &issuer_key).unwrap()),
            ))
            .to_request();
        let sent = std::time::Instant::now();
        assert_eq!(200, test::call_service(&app, req).await.status());
        assert!(sent.elapsed() < super::FEDERATED_REJECTION_FLOOR);

        // A database outage gives the same reply for an operator issuer.
        state.db.lock().await.pool.close();
        let mut outage = vec![];
        for iss in ["https://other.example.com", OPERATOR] {
            let req = test::TestRequest::get()
                .uri("/")
                .insert_header((
                    http::header::AUTHORIZATION,
                    format!("Bearer {}", token(iss, "rsa01", &forged_key, valid)),
                ))
                .to_request();
            let res = test::call_service(&app, req).await;
            outage.push((res.status(), test::read_body(res).await));
        }
        assert_eq!(outage[0], outage[1]);
        assert!(outage[0].0.is_server_error());
    }

    /// A login whose key fetch takes longer than the minimum time is rejected,
    /// but the fetch fills the cache, so the next login succeeds without delay.
    /// A slow refresh of old keys does not reject a login.
    #[tokio::test]
    async fn federated_login_after_slow_key_fetch_succeeds_on_retry() {
        use rsa::traits::PublicKeyParts;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let rsa = RsaPrivateKey::new(&mut rand::thread_rng(), 2048).unwrap();
        let b64 = |bytes: Vec<u8>| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
        let issuer = MockServer::start().await;
        let floor = super::FEDERATED_REJECTION_FLOOR;
        Mock::given(method("GET"))
            .and(path("/.well-known/openid-configuration"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(
                        serde_json::json!({ "jwks_uri": format!("{}/jwks", issuer.uri()) }),
                    )
                    .set_delay(floor + Duration::from_secs(1)),
            )
            .mount(&issuer)
            .await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "keys": [{
                "kty": "RSA", "alg": "RS256", "use": "sig", "kid": "rsa01",
                "n": b64(rsa.n().to_bytes_be()), "e": b64(rsa.e().to_bytes_be()),
            }] })),
            )
            .mount(&issuer)
            .await;

        let mut config = default_manager_test_config();
        config.owner_trusts = crate::config::OwnerTrusts(vec![crate::config::OwnerTrust {
            issuer: issuer.uri(),
            subject: "some-sub".to_string(),
            audience: None,
        }]);
        let (app, state, _db) = login_app(
            None,
            None,
            validation("some-client", "some-iss"),
            "some-url",
            config,
        )
        .await;
        let mut claim = default_claim();
        claim.iss = issuer.uri();
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some("rsa01".to_string());
        let pem = rsa.to_pkcs1_pem(LineEnding::LF).unwrap();
        let token = encode(
            &header,
            &claim,
            &EncodingKey::from_rsa_pem(pem.as_bytes()).unwrap(),
        )
        .unwrap();
        let login = async || {
            let req = test::TestRequest::get()
                .uri("/")
                .insert_header((http::header::AUTHORIZATION, format!("Bearer {token}")))
                .to_request();
            let sent = std::time::Instant::now();
            let status = test::call_service(&app, req).await.status();
            (status, sent.elapsed())
        };

        let (status, _) = login().await;
        assert_eq!(401, status, "the key fetch is slower than the minimum time");
        // The fetch holds the issuer's refresh gate until the cache is filled.
        let gate = state
            .issuer_jwk_cache
            .lock()
            .await
            .refresh_gate(&issuer.uri());
        drop(gate.lock().await);
        let (status, elapsed) = login().await;
        assert_eq!(200, status);
        assert!(
            elapsed < floor,
            "a successful login does not wait: {elapsed:?}"
        );

        // When the keys are old and the refresh is slow, the old keys are used.
        {
            let mut cache = state.issuer_jwk_cache.lock().await;
            cache.issuers.get_mut(&issuer.uri()).unwrap().fetched_at -= super::JWK_FRESH_FOR;
            cache.cooldown_until.clear();
        }
        let (status, elapsed) = login().await;
        assert_eq!(200, status);
        assert!(elapsed >= floor, "the refresh was started: {elapsed:?}");
    }

    #[tokio::test]
    async fn valid_api_key() {
        let validation = validation("some-client", "some-iss");
        let api_key = auth::generate_api_key();
        let req = test::TestRequest::get()
            .uri("/")
            .insert_header((
                http::header::AUTHORIZATION,
                format!("Bearer {}", api_key.clone()),
            ))
            .to_request();
        let res = run_test(req, None, Some(api_key), validation).await;
        assert_eq!(200, res.status());
    }

    #[tokio::test]
    async fn test_extract_tenant_from_issuer() {
        use super::extract_tenant_from_issuer;

        let test_cases = vec![
            // Standard Okta domains
            (
                "https://acme-corp.okta.com/oauth2/default",
                Some("acme-corp.okta.com"),
            ),
            (
                "https://dev-123456.okta.com/oauth2/default",
                Some("dev-123456.okta.com"),
            ),
            (
                "https://my-company.okta.com/oauth2/custom",
                Some("my-company.okta.com"),
            ),
            // AWS Cognito domains
            (
                "https://cognito-idp.us-west-2.amazonaws.com/us-west-2_ABCDEFGH",
                Some("cognito-idp.us-west-2.amazonaws.com"),
            ),
            (
                "https://my-pool.auth.us-east-1.amazoncognito.com/",
                Some("my-pool.auth.us-east-1.amazoncognito.com"),
            ),
            // Google Identity domains
            ("https://accounts.google.com", Some("accounts.google.com")),
            (
                "https://oauth2.googleapis.com/token",
                Some("oauth2.googleapis.com"),
            ),
            // Custom domains
            (
                "https://auth.company.com/oauth2/v1",
                Some("auth.company.com"),
            ),
            (
                "https://login.enterprise.org/oidc",
                Some("login.enterprise.org"),
            ),
            // Domain with hyphen and numbers
            (
                "https://tenant-123.auth-provider.com/v2/token",
                Some("tenant-123.auth-provider.com"),
            ),
            (
                "https://dev-env-staging.example.com/auth",
                Some("dev-env-staging.example.com"),
            ),
            // Edge cases that should return None
            ("", None),
            ("invalid-url", None),
            ("http://", None),
            ("https://", None),
            // URLs without protocol
            ("domain.com/path", None),
            ("//domain.com/path", None),
            // IP addresses (should extract full IP as tenant)
            ("https://192.168.1.100/auth", Some("192.168.1.100")),
            ("http://127.0.0.1:8080/token", Some("127.0.0.1")),
            // Localhost
            ("http://localhost:3000/auth", Some("localhost")),
            ("https://localhost/oauth2/default", Some("localhost")),
            // Single word domains
            ("https://auth/token", Some("auth")),
            ("http://provider/oauth", Some("provider")),
            // Domains with ports (port should not be included in hostname)
            (
                "https://tenant.example.com:8443/auth",
                Some("tenant.example.com"),
            ),
            (
                "http://dev-server.local:3000/oauth2",
                Some("dev-server.local"),
            ),
            // Very long subdomain
            (
                "https://very-long-tenant-name-with-many-hyphens.auth.example.com/oauth2",
                Some("very-long-tenant-name-with-many-hyphens.auth.example.com"),
            ),
        ];

        for (input, expected) in test_cases {
            let result = extract_tenant_from_issuer(input);
            assert_eq!(
                result,
                expected.map(|s| s.to_string()),
                "Failed for input: {}",
                input
            );
        }
    }

    /// A tenant-registered issuer may not reach an internal service, even when
    /// its hostname resolves to one.
    #[tokio::test]
    async fn public_only_resolver_refuses_a_loopback_hostname() {
        use reqwest::dns::Resolve;
        use std::str::FromStr;

        let refused = crate::oidc::fetch::PublicAddrsOnly
            .resolve(reqwest::dns::Name::from_str("localhost").unwrap())
            .await;
        assert!(
            refused.is_err(),
            "'localhost' resolves to loopback and must be refused"
        );

        let permitted = crate::oidc::fetch::PublicAddrsOnly
            .resolve(reqwest::dns::Name::from_str("one.one.one.one").unwrap())
            .await;
        // Skipped rather than failed when the test host has no DNS.
        if let Ok(addrs) = permitted {
            assert!(
                addrs.count() > 0,
                "a public hostname must keep at least one address"
            );
        }
    }

    const COOLDOWN: Duration = Duration::from_secs(1);

    fn one_key() -> HashMap<String, DecodingKey> {
        HashMap::from([("real".to_string(), DecodingKey::from_secret(b"k"))])
    }

    /// Resolve `kid` for issuer "iss", counting fetches. The fetch succeeds
    /// with [`one_key`] when `ok`, else fails.
    async fn resolve_counting(
        cache: &Arc<Mutex<super::IssuerJwkCache>>,
        fetches: &Arc<AtomicUsize>,
        kid: &str,
        ok: bool,
    ) -> Result<DecodingKey, AuthError> {
        let fetches = fetches.clone();
        let fetch = move || async move {
            fetches.fetch_add(1, Ordering::SeqCst);
            if ok {
                Ok(one_key())
            } else {
                Err(AuthError::JwkShape("issuer down".to_string()))
            }
        };
        super::resolve_issuer_jwk(cache, "iss", kid, fetch, COOLDOWN).await
    }

    /// A finished refresh, success or failure, starts the cooldown, and a miss
    /// within it costs no fetch.
    #[tokio::test(start_paused = true)]
    async fn a_finished_refresh_starts_the_cooldown() {
        let cache = Arc::new(Mutex::new(super::IssuerJwkCache::new()));
        let fetches = Arc::new(AtomicUsize::new(0));
        let count = || fetches.load(Ordering::SeqCst);
        let tick = Duration::from_millis(1);

        // After a failure.
        assert!(
            resolve_counting(&cache, &fetches, "real", false)
                .await
                .is_err()
        );
        tokio::time::advance(COOLDOWN - tick).await;
        assert!(
            resolve_counting(&cache, &fetches, "real", true)
                .await
                .is_err()
        );
        assert_eq!(1, count());
        tokio::time::advance(tick).await;
        assert!(
            resolve_counting(&cache, &fetches, "real", true)
                .await
                .is_ok()
        );
        assert_eq!(2, count());

        // After a success, also for a kid it did not return.
        tokio::time::advance(COOLDOWN - tick).await;
        assert!(
            resolve_counting(&cache, &fetches, "unknown", true)
                .await
                .is_err()
        );
        assert_eq!(2, count());
        tokio::time::advance(tick).await;
        assert!(
            resolve_counting(&cache, &fetches, "unknown", true)
                .await
                .is_err()
        );
        assert_eq!(3, count());

        // The cooldown is per issuer, and a cached kid never fetches.
        assert!(!cache.lock().await.cooling_down("other"));
        assert!(
            resolve_counting(&cache, &fetches, "real", true)
                .await
                .is_ok()
        );
        assert_eq!(3, count());
    }

    /// An issuer counts as unreachable only until it answers again.
    #[tokio::test(start_paused = true)]
    async fn an_answer_from_the_issuer_ends_the_unreachable_state() {
        let cache = Arc::new(Mutex::new(super::IssuerJwkCache::new()));
        let resolve = async |keys: Result<(), AuthError>, kid: &'static str| {
            let fetch = move || async move { keys.map(|()| one_key()) };
            super::resolve_issuer_jwk(&cache, "iss", kid, fetch, COOLDOWN)
                .await
                .map(|_| ())
                .map_err(|error| error.is_transient())
        };
        let transient = Err(true);
        let permanent = Err(false);

        // The outage, also during its cooldown.
        let outage = || Err(AuthError::IssuerUnreachable);
        assert_eq!(transient, resolve(outage(), "real").await);
        assert_eq!(transient, resolve(Ok(()), "real").await);

        // The issuer answers: an unknown kid is a permanent error again.
        tokio::time::advance(COOLDOWN).await;
        assert_eq!(Ok(()), resolve(Ok(()), "real").await);
        assert_eq!(permanent, resolve(Ok(()), "unknown").await);

        // A permanent failure after the outage is not an outage.
        tokio::time::advance(COOLDOWN).await;
        let bad_answer = Err(AuthError::JwkShape("no keys".to_string()));
        assert_eq!(permanent, resolve(bad_answer, "unknown").await);
        assert_eq!(permanent, resolve(Ok(()), "unknown").await);
    }

    /// Misses that queue behind a refresh find the keys it fetched, rather
    /// than the cooldown it started.
    #[tokio::test]
    async fn concurrent_misses_share_one_refresh() {
        let cache = Arc::new(Mutex::new(super::IssuerJwkCache::new()));
        let fetches = Arc::new(AtomicUsize::new(0));
        let (first, second) = tokio::join!(
            resolve_counting(&cache, &fetches, "real", true),
            resolve_counting(&cache, &fetches, "real", true),
        );
        assert!(first.is_ok() && second.is_ok());
        assert_eq!(1, fetches.load(Ordering::SeqCst));
    }

    /// A client can drop its request mid-fetch. The refresh must still finish,
    /// or the cooldown would stay armed with no keys fetched.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_request_still_finishes_its_refresh() {
        let cache = Arc::new(Mutex::new(super::IssuerJwkCache::new()));
        let (started_tx, started) = oneshot::channel();
        let (release, released) = oneshot::channel::<()>();
        let fetch = move || async move {
            started_tx.send(()).unwrap();
            released.await.unwrap();
            Ok(one_key())
        };

        let request = super::resolve_issuer_jwk(&cache, "iss", "real", fetch, COOLDOWN);
        tokio::select! {
            _ = request => panic!("the fetch has not been released yet"),
            // Dropping `request` here is the client resetting the connection.
            _ = started => {}
        }
        release.send(()).unwrap();
        // The refresh holds the issuer's gate until it is done.
        let gate = cache.lock().await.refresh_gate("iss");
        let _done = gate.lock().await;

        let cache = cache.lock().await;
        assert!(cache.fresh("iss", "real").is_some());
        assert!(cache.cooling_down("iss"));
    }

    /// Keys past the stale limit go on the next refresh of any issuer, so keys
    /// nobody asks for again do not stay forever.
    #[tokio::test(start_paused = true)]
    async fn a_refresh_drops_expired_keys() {
        let mut cache = super::IssuerJwkCache::new();
        cache.insert("a", one_key());
        tokio::time::advance(super::JWK_STALE_LIMIT).await;
        cache.insert("b", one_key());
        assert_eq!(vec!["b"], cache.issuers.keys().collect::<Vec<_>>());
    }

    /// A failed refresh keeps the cached keys in use, through the cooldown it
    /// starts, until they pass the stale limit.  Regression test for #7048,
    /// where one failed fetch rejected every CI token for the cooldown.
    #[tokio::test(start_paused = true)]
    async fn a_failed_refresh_keeps_the_cached_keys() {
        let cache = Arc::new(Mutex::new(super::IssuerJwkCache::new()));
        let fetches = Arc::new(AtomicUsize::new(0));
        let count = || fetches.load(Ordering::SeqCst);
        assert!(
            resolve_counting(&cache, &fetches, "real", true)
                .await
                .is_ok()
        );

        // Past freshness, the failed refresh and the cooldown keep the key.
        tokio::time::advance(super::JWK_FRESH_FOR).await;
        assert!(
            resolve_counting(&cache, &fetches, "real", false)
                .await
                .is_ok()
        );
        assert_eq!(2, count());
        assert!(
            resolve_counting(&cache, &fetches, "real", false)
                .await
                .is_ok()
        );
        assert_eq!(2, count());

        // Only the fetched keys are kept, not the kids a token asks for.
        assert!(
            resolve_counting(&cache, &fetches, "unknown", false)
                .await
                .is_err()
        );

        // Past the stale limit, the key is gone.
        tokio::time::advance(super::JWK_STALE_LIMIT).await;
        assert!(
            resolve_counting(&cache, &fetches, "real", false)
                .await
                .is_err()
        );
        assert_eq!(3, count());
    }

    /// A successful refresh replaces the issuer's keys, so a key that the
    /// issuer removed is not used again.
    #[tokio::test(start_paused = true)]
    async fn a_refresh_drops_keys_the_issuer_removed() {
        let cache = Arc::new(Mutex::new(super::IssuerJwkCache::new()));
        let fetches = Arc::new(AtomicUsize::new(0));
        assert!(
            resolve_counting(&cache, &fetches, "real", true)
                .await
                .is_ok()
        );

        tokio::time::advance(super::JWK_FRESH_FOR).await;
        let rotated = || async {
            Ok(HashMap::from([(
                "new".to_string(),
                DecodingKey::from_secret(b"n"),
            )]))
        };
        let result = super::resolve_issuer_jwk(&cache, "iss", "real", rotated, COOLDOWN).await;
        assert!(result.is_err());
        let cache = cache.lock().await;
        assert!(cache.usable("iss", "real").is_none());
        assert!(cache.fresh("iss", "new").is_some());
    }

    /// Concurrent requests with a stale key share one failed fetch, and the
    /// request that waited on the gate still gets the cached key. This is the
    /// case of #7048: many CI workers at once while the issuer is unreachable.
    #[tokio::test(start_paused = true)]
    async fn concurrent_stale_hits_survive_a_failed_refresh() {
        let cache = Arc::new(Mutex::new(super::IssuerJwkCache::new()));
        let fetches = Arc::new(AtomicUsize::new(0));
        let count = || fetches.load(Ordering::SeqCst);
        assert!(
            resolve_counting(&cache, &fetches, "real", true)
                .await
                .is_ok()
        );

        tokio::time::advance(super::JWK_FRESH_FOR).await;
        let (first, second) = tokio::join!(
            resolve_counting(&cache, &fetches, "real", false),
            resolve_counting(&cache, &fetches, "real", false),
        );
        assert!(first.is_ok() && second.is_ok());
        assert_eq!(2, count());

        // Just inside the stale limit, after the cooldown: a failed fetch,
        // and the key is still usable.
        let tick = Duration::from_millis(1);
        tokio::time::advance(super::JWK_STALE_LIMIT - super::JWK_FRESH_FOR - tick).await;
        assert!(
            resolve_counting(&cache, &fetches, "real", false)
                .await
                .is_ok()
        );
        assert_eq!(3, count());

        // At the stale limit, within that fetch's cooldown: no fetch, no key.
        tokio::time::advance(tick).await;
        assert!(
            resolve_counting(&cache, &fetches, "real", false)
                .await
                .is_err()
        );
        assert_eq!(3, count());
    }

    /// Concurrent misses for one issuer share a gate, so they cost one fetch.
    #[tokio::test]
    async fn a_refresh_gate_is_shared_per_issuer() {
        let mut cache = super::IssuerJwkCache::new();
        let first = cache.refresh_gate("https://idp.example.com");
        let second = cache.refresh_gate("https://idp.example.com");
        let other = cache.refresh_gate("https://other.example.com");

        assert!(Arc::ptr_eq(&first, &second));
        assert!(!Arc::ptr_eq(&first, &other));
    }

    #[tokio::test]
    async fn generated_api_keys_are_alphanumeric_and_unique() {
        let key = super::generate_api_key();
        let secret = key.strip_prefix(super::API_KEY_PREFIX).unwrap();
        assert_eq!(secret.len(), 128);
        assert!(secret.chars().all(|c| c.is_ascii_alphanumeric()));
        assert_ne!(key, super::generate_api_key());
    }
}
