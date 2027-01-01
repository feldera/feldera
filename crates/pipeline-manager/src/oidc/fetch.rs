//! Fetching an issuer's keys, and where those fetches may go.
//!
//! Federated authentication reaches the issuer named in a token before it can
//! verify the token's signature, so the fetch happens on behalf of whoever
//! presented it.

use crate::auth::{AuthError, parse_rsa_jwks};
use crate::oidc::destination::{TenantIssuerPolicy, is_public_ip, validate_tenant_oidc_url};
use jsonwebtoken::DecodingKey;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;

#[derive(Deserialize)]
pub(crate) struct OidcDiscoveryDocument {
    pub jwks_uri: String,
    /// Absent for providers that publish no UserInfo endpoint. Optional in the
    /// discovery metadata (OpenID Connect Discovery 1.0 §3).
    #[serde(default)]
    pub userinfo_endpoint: Option<String>,
}

/// Timeout for OIDC discovery / JWKS HTTP requests.
pub(crate) const OIDC_FETCH_TIMEOUT: Duration = Duration::from_secs(10);

/// How long the API server repeats a failed fetch from the login provider at
/// startup. An attempt that starts in the window can end one fetch timeout
/// later, and the server does not answer its health check before that. Thus
/// the window must stay well below the time a deployment gives the server to
/// become healthy, which is 50 s in the CI workflows.
pub(crate) const STARTUP_RETRY_WINDOW: Duration = Duration::from_secs(20);

/// The wait before the second attempt of [`retry_until`]. Each later wait is
/// twice the one before, up to [`MAX_RETRY_BACKOFF`].
const FIRST_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(5);

/// Who chose the issuer, which decides where its fetches may go.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum OidcDestination {
    /// The operator named this issuer at deploy time, as the login provider or
    /// in an owner trust, so it may sit on a private network.
    OperatorConfigured,
    /// A tenant administrator registered this issuer through the API. It must
    /// be https, and must resolve to a public address unless the operator
    /// permitted internal ones.
    TenantRegistered(TenantIssuerPolicy),
}

/// A [`reqwest`] resolver that drops every address outside [`is_public_ip`].
#[derive(Debug)]
pub(crate) struct PublicAddrsOnly;

impl reqwest::dns::Resolve for PublicAddrsOnly {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        Box::pin(async move {
            // The port is irrelevant to resolution; reqwest substitutes the
            // real one on the addresses this returns.
            let permitted: Vec<SocketAddr> = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(|addr| is_public_ip(addr.ip()))
                .collect();
            if permitted.is_empty() {
                return Err(format!(
                    "'{}' resolves to no address permitted by the OIDC destination policy",
                    name.as_str()
                )
                .into());
            }
            Ok(Box::new(permitted.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// HTTP client for OIDC discovery / JWKS fetches: a `fetch_timeout` and no
/// redirect following, to bound the blast radius of a slow or redirecting
/// issuer endpoint. A tenant-registered issuer additionally resolves through
/// [`PublicAddrsOnly`], so it cannot name an internal service.
pub(crate) fn oidc_http_client(
    destination: OidcDestination,
    extra_roots: &[reqwest::Certificate],
    fetch_timeout: Duration,
) -> Result<reqwest::Client, reqwest::Error> {
    let mut builder = reqwest::Client::builder()
        // rustls with the platform's roots, so which certificates an issuer may
        // present is decided the same way on every platform. The default
        // backend is whatever the target ships, and on macOS that store cannot
        // be pointed elsewhere.
        .use_rustls_tls()
        .timeout(fetch_timeout)
        .redirect(reqwest::redirect::Policy::none());
    // An issuer may sit behind the deployment's own CA, which the web PKI does
    // not know. These add to the platform's roots rather than replacing them,
    // so a public provider still verifies.
    for root in extra_roots {
        builder = builder.add_root_certificate(root.clone());
    }
    match destination {
        OidcDestination::TenantRegistered(TenantIssuerPolicy::PublicHttpsOnly) => {
            builder.dns_resolver(Arc::new(PublicAddrsOnly)).build()
        }
        _ => builder.build(),
    }
}

/// The clients OIDC fetches use, built once per process.
///
/// [`oidc_http_client`] costs tens of milliseconds per call, because
/// `use_rustls_tls()` loads and parses the platform's root certificate store
/// each time. Building one per fetch put that on the authentication path twice
/// per JWKS resolution. Only two clients differ, by whether the destination
/// policy restricts DNS, so hold both. Reuse also keeps the connection pool,
/// so a repeat fetch to the same issuer skips the TLS handshake.
#[derive(Clone)]
pub(crate) struct OidcClients {
    /// Resolves any address: either the operator named this issuer, or the
    /// installation permits internal ones.
    unrestricted: reqwest::Client,
    /// Drops every address outside [`is_public_ip`].
    public_addrs_only: reqwest::Client,
}

impl OidcClients {
    pub(crate) fn new(
        extra_roots: &[reqwest::Certificate],
        fetch_timeout: Duration,
    ) -> Result<Self, reqwest::Error> {
        Ok(Self {
            unrestricted: oidc_http_client(
                OidcDestination::OperatorConfigured,
                extra_roots,
                fetch_timeout,
            )?,
            public_addrs_only: oidc_http_client(
                OidcDestination::TenantRegistered(TenantIssuerPolicy::PublicHttpsOnly),
                extra_roots,
                fetch_timeout,
            )?,
        })
    }

    /// Clients that wait for a slow test server.
    #[cfg(test)]
    pub(crate) fn test_clients() -> Self {
        Self::new(&[], crate::test_server::test_timeout()).unwrap()
    }

    pub(crate) fn for_destination(&self, destination: OidcDestination) -> &reqwest::Client {
        match destination {
            OidcDestination::TenantRegistered(TenantIssuerPolicy::PublicHttpsOnly) => {
                &self.public_addrs_only
            }
            _ => &self.unrestricted,
        }
    }
}

/// True if the same request can succeed later: the issuer did not answer, or
/// it answered that it cannot serve the request now.
pub(crate) fn is_transient(error: &reqwest::Error) -> bool {
    match error.status() {
        Some(status) => {
            status.is_server_error()
                || status == reqwest::StatusCode::TOO_MANY_REQUESTS
                || status == reqwest::StatusCode::REQUEST_TIMEOUT
        }
        None => error.is_timeout() || error.is_request() || error.is_body(),
    }
}

/// Call `attempt` until it succeeds, until it fails with an error that is not
/// `transient`, or until the wait before the next call would end after
/// `give_up_at`. Returns the result of the last call.
pub(crate) async fn retry_until<T, E, F>(
    what: &str,
    give_up_at: tokio::time::Instant,
    transient: impl Fn(&E) -> bool,
    mut attempt: impl FnMut() -> F,
) -> Result<T, E>
where
    E: std::fmt::Debug,
    F: Future<Output = Result<T, E>>,
{
    let mut backoff = FIRST_RETRY_BACKOFF;
    loop {
        let error = match attempt().await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if !transient(&error) || tokio::time::Instant::now() + backoff > give_up_at {
            return Err(error);
        }
        warn!("{what} failed, next attempt in {backoff:?}: {error:?}");
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_RETRY_BACKOFF);
    }
}

/// Fetch an issuer's OIDC discovery document.
pub(crate) async fn fetch_discovery_document(
    issuer: &str,
    destination: OidcDestination,
    clients: &OidcClients,
) -> Result<OidcDiscoveryDocument, reqwest::Error> {
    let discovery_url = format!(
        "{}/.well-known/openid-configuration",
        issuer.trim_end_matches('/')
    );
    clients
        .for_destination(destination)
        .get(&discovery_url)
        .send()
        .await?
        // Else an error page is reported as a document that does not parse,
        // and a caller cannot tell an outage from a wrong issuer URL.
        .error_for_status()?
        .json()
        .await
}

/// Fetch OIDC discovery document and extract `jwks_uri`.
pub(crate) async fn fetch_jwks_uri_from_discovery(
    issuer: &str,
    destination: OidcDestination,
    clients: &OidcClients,
) -> Result<String, reqwest::Error> {
    Ok(fetch_discovery_document(issuer, destination, clients)
        .await?
        .jwks_uri)
}

/// Fetch and parse the RSA JWKS for a federated `issuer` (discovery then keys),
/// using the hardened OIDC client. Called on the auth path only after the
/// issuer is confirmed trusted.
///
/// The discovery document names the second destination, so for a
/// tenant-registered issuer that destination is held to the same policy as the
/// issuer itself. Same-origin would be stricter, but it rejects providers that
/// legitimately split the two hosts, Google among them.
pub(crate) async fn fetch_issuer_jwks(
    issuer: &str,
    destination: OidcDestination,
    clients: &OidcClients,
) -> Result<HashMap<String, DecodingKey>, AuthError> {
    let jwks_uri = fetch_jwks_uri_from_discovery(issuer, destination, clients)
        .await
        .map_err(|e| AuthError::JwkShape(format!("OIDC discovery failed: {e}")))?;
    if let OidcDestination::TenantRegistered(policy) = destination {
        validate_tenant_oidc_url(&jwks_uri, policy).map_err(|e| {
            AuthError::JwkShape(format!(
                "issuer's jwks_uri is not a permitted destination: {e}"
            ))
        })?;
    }
    let keys_json: Value = clients
        .for_destination(destination)
        .get(&jwks_uri)
        .send()
        .await
        .map_err(|e| AuthError::JwkShape(format!("JWKS request failed: {e}")))?
        .json()
        .await
        .map_err(|e| AuthError::JwkShape(format!("JWKS parse failed: {e}")))?;
    parse_rsa_jwks(&keys_json)
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use super::*;
    use crate::oidc::destination::TenantIssuerPolicy;
    use feldera_test::{completes, paused_now};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// Run [`retry_until`] over an attempt that fails its first `failures`
    /// calls. Returns the result, the number of calls and the time they took.
    async fn retry(
        failures: usize,
        transient: bool,
    ) -> (Result<(), &'static str>, usize, Duration) {
        let calls = AtomicUsize::new(0);
        let started = paused_now();
        let retries = retry_until(
            "test fetch",
            started + STARTUP_RETRY_WINDOW,
            |_: &&str| transient,
            || {
                let call = calls.fetch_add(1, Ordering::SeqCst);
                async move { if call < failures { Err("down") } else { Ok(()) } }
            },
        );
        // The time is paused, so this bound makes retries that do not stop a
        // failure and not a hang.
        let result = completes("the last call", retries).await;
        (result, calls.into_inner(), paused_now() - started)
    }

    #[tokio::test(start_paused = true)]
    async fn retry_until_repeats_a_transient_failure() {
        // Waits of 1 s and 2 s come before the third call.
        assert_eq!((Ok(()), 3, Duration::from_secs(3)), retry(2, true).await);
    }

    #[tokio::test(start_paused = true)]
    async fn retry_until_does_not_repeat_a_permanent_failure() {
        assert_eq!((Err("down"), 1, Duration::ZERO), retry(1, false).await);
    }

    /// No call starts after the window: the calls are at 0, 1, 3, 7, 12 and
    /// 17 s, and the wait of 5 s after the last one would end at 22 s.
    #[tokio::test(start_paused = true)]
    async fn retry_until_stops_at_the_end_of_the_window() {
        let (result, calls, elapsed) = retry(usize::MAX, true).await;
        assert_eq!(
            (Err("down"), 6, Duration::from_secs(17)),
            (result, calls, elapsed)
        );
        assert!(elapsed <= STARTUP_RETRY_WINDOW);
    }

    /// An issuer that does not answer, or that answers with a server error, is
    /// worth another attempt. An issuer that answers with a wrong document or
    /// that does not have the document is not.
    #[tokio::test]
    async fn only_an_issuer_outage_is_transient() {
        crate::ensure_default_crypto_provider();
        let clients = OidcClients::test_clients();
        let discovery_error = async |issuer: &str| {
            fetch_discovery_document(issuer, OidcDestination::OperatorConfigured, &clients)
                .await
                .err()
                .map(|e| is_transient(&e))
        };

        let answers = [
            (ResponseTemplate::new(503), Some(true)),
            (ResponseTemplate::new(429), Some(true)),
            (ResponseTemplate::new(404), Some(false)),
            (
                ResponseTemplate::new(200).set_body_string("not JSON"),
                Some(false),
            ),
            (
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "jwks_uri": "x" })),
                None,
            ),
        ];
        for (answer, transient) in answers {
            let issuer = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/.well-known/openid-configuration"))
                .respond_with(answer)
                .mount(&issuer)
                .await;
            assert_eq!(transient, discovery_error(&issuer.uri()).await);
        }

        // A port with no listener refuses the connection.
        assert_eq!(Some(true), discovery_error("http://127.0.0.1:1").await);
    }

    /// Holding the clients must not lose the destination policy: the one a
    /// tenant-registered issuer gets still refuses to resolve a loopback host,
    /// and the operator-configured one still reaches it.
    #[tokio::test]
    async fn a_held_client_keeps_its_destination_policy() {
        crate::ensure_default_crypto_provider();
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/probe"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        // The mock server binds an address; ask for it by name so the resolver,
        // not the URL validator, is what decides.
        let url = format!("http://localhost:{}/probe", server.address().port());
        let clients = OidcClients::test_clients();

        assert!(
            clients
                .for_destination(OidcDestination::OperatorConfigured)
                .get(&url)
                .send()
                .await
                .is_ok()
        );
        let restricted = clients
            .for_destination(OidcDestination::TenantRegistered(
                TenantIssuerPolicy::PublicHttpsOnly,
            ))
            .get(&url)
            .send()
            .await;
        assert!(restricted.is_err(), "loopback must not resolve");

        // An installation that permits internal issuers shares the unrestricted
        // client, so it reaches the same address.
        assert!(
            clients
                .for_destination(OidcDestination::TenantRegistered(
                    TenantIssuerPolicy::AllowInternal
                ))
                .get(&url)
                .send()
                .await
                .is_ok()
        );
    }
}
