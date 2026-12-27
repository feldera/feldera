// Configuration API to retrieve the current authentication configuration and list of demos
use actix_web::{
    HttpMessage, HttpRequest, HttpResponse, get,
    web::{Data as WebData, ReqData},
};
use feldera_cloud1_client::license::DisplaySchedule;
use jiff::Timestamp;
use serde::Serialize;
use utoipa::ToSchema;

use crate::api::main::ServerState;
use crate::auth::{AuthenticatedPrincipal, LoginIdentity, UnresolvedActingTenant};
use crate::db::storage::Storage;
use crate::db::types::role::Role;
use crate::db::types::tenant::TenantId;
use crate::db::types::user::UserMembership;
use crate::error::ManagerError;
use crate::license::{LicenseCheck, LicenseValidity};
use crate::unstable_features;

#[derive(Serialize, ToSchema)]
pub(crate) struct UpdateInformation {
    /// Latest version corresponding to the edition
    pub latest_version: String,
    /// Whether the current version matches the latest version
    pub is_latest_version: bool,
    /// URL that navigates the user to instructions on how to update their deployment's version
    pub instructions_url: String,
    /// Suggested frequency of reminding the user about updating
    pub remind_schedule: DisplaySchedule,
}

/// Information about the build of the platform.
#[derive(Serialize, ToSchema)]
pub(crate) struct BuildInformation {
    /// Timestamp of the build.
    build_timestamp: &'static str,
    /// CPU of build machine.
    build_cpu: &'static str,
    /// OS of build machine.
    build_os: &'static str,
    /// Dependencies used during the build.
    cargo_dependencies: &'static str,
    /// Features enabled during the build.
    cargo_features: &'static str,
    /// Whether the build is optimized for performance.
    cargo_debug: &'static str,
    /// Optimization level of the build.
    cargo_opt_level: &'static str,
    /// Target triple of the build.
    cargo_target_triple: &'static str,
    /// Rust version of the build used.
    rustc_version: &'static str,
}

impl BuildInformation {
    fn from_env() -> Self {
        Self {
            build_timestamp: env!("VERGEN_BUILD_TIMESTAMP"),
            build_cpu: env!("VERGEN_SYSINFO_CPU_BRAND"),
            build_os: env!("VERGEN_SYSINFO_OS_VERSION"),
            cargo_dependencies: env!("VERGEN_CARGO_DEPENDENCIES"),
            cargo_features: env!("VERGEN_CARGO_FEATURES"),
            cargo_debug: env!("VERGEN_CARGO_DEBUG"),
            cargo_opt_level: env!("VERGEN_CARGO_OPT_LEVEL"),
            cargo_target_triple: env!("VERGEN_CARGO_TARGET_TRIPLE"),
            rustc_version: env!("VERGEN_RUSTC_SEMVER"),
        }
    }
}

#[derive(Serialize, ToSchema)]
pub(crate) struct Configuration {
    /// PostHog telemetry key. Empty when disabled.
    pub posthog: String,
    /// ConceptualHQ analytics key. Empty when disabled.
    pub conceptualhq: String,
    /// Product Fruits workspace code for in-app onboarding. Empty when disabled.
    pub product_fruits: String,
    /// Feldera edition: "Open source", "Enterprise" or "EnterpriseDev"
    pub edition: String,
    /// The version corresponding to the type of `edition`.
    /// Format is `x.y.z`.
    pub version: String,
    /// Specific revision corresponding to the edition `version` (e.g., git commit hash).
    pub revision: String,
    /// Specific revision corresponding to the default runtime version of the platform (e.g., git commit hash).
    pub runtime_revision: String,
    /// List of unstable features that are enabled.
    pub unstable_features: Option<String>,
    /// URL that navigates to the changelog of the current version
    pub changelog_url: String,
    /// Information about the checked Enterprise license
    pub license_validity: Option<LicenseValidity>,
    /// Information about whether a new version is available for the corresponding edition
    pub update_info: Option<UpdateInformation>,
    /// Information about the build environment
    pub build_info: BuildInformation,
    /// Build source: "ci" for GitHub Actions builds, "source" for local builds
    pub build_source: String,
    /// Whether pipelines may have Rust UDFs (`udf_rust` and `udf_toml`).
    pub allow_rust_udfs: bool,
}

impl Configuration {
    pub(crate) async fn gather(state: &ServerState) -> Self {
        let version = env!("CARGO_PKG_VERSION").to_string();
        let mut revision = env!("FELDERA_PLATFORM_VERSION_SUFFIX");
        if revision.is_empty() {
            // For local builds that don't set FELDERA_PLATFORM_VERSION_SUFFIX,
            // we use the git SHA as the revision.
            revision = env!("VERGEN_GIT_SHA");
        }
        let runtime_revision = env!("VERGEN_GIT_SHA");
        let license_check = LicenseCheck::validate(state).await.unwrap_or_default();

        Configuration {
            posthog: state.config.telemetry.clone(),
            conceptualhq: state.config.conceptualhq.clone(),
            product_fruits: state.config.product_fruits.clone(),
            edition: crate::edition().to_string(),
            version: version.clone(),
            revision: revision.to_string(),
            runtime_revision: runtime_revision.to_string(),
            unstable_features: unstable_features()
                .map(|features| features.iter().cloned().collect::<Vec<&str>>().join(",")),
            changelog_url: if cfg!(feature = "feldera-enterprise") {
                "https://docs.feldera.com/changelog/".to_string()
            } else {
                format!("https://github.com/feldera/feldera/releases/tag/v{version}")
            },
            license_validity: license_check.map(|v| v.check_outcome),
            update_info: None,
            build_info: BuildInformation::from_env(),
            build_source: env!("FELDERA_BUILD_ORIGIN").to_string(),
            allow_rust_udfs: state.common_config.allow_rust_udfs,
        }
    }
}

/// Get Platform Config
///
/// Retrieve configuration of the Feldera Platform.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    responses(
        (status = OK
            , description = "The response body contains basic configuration information about this host."
            , content_type = "application/json"
            , body = Configuration),
        (status = INTERNAL_SERVER_ERROR
            , description = "Request failed."
            , body = ErrorResponse),
    ),
    tag = "Platform"
)]
#[get("/config")]
pub(crate) async fn get_config(
    state: WebData<ServerState>,
    _client: WebData<awc::Client>,
    _tenant_id: ReqData<TenantId>,
) -> Result<HttpResponse, ManagerError> {
    let config = Configuration::gather(&state).await;
    Ok(HttpResponse::Ok().json(config))
}

/// Get Auth Config
///
/// Retrieve the authentication provider configuration.
#[utoipa::path(
    path="/config/authentication",
    responses(
        (status = OK
            , description = "The response body contains Authentication Provider configuration, \
                             or is empty if no auth is configured."
            , content_type = "application/json"
            , body = AuthProvider),
        (status = INTERNAL_SERVER_ERROR
            , description = "Request failed."
            , body = ErrorResponse),
    ),
    tag = "Platform"
)]
// Mounted inside `web::scope("/config")` in `main::public_scope`, so the macro path is scope-relative.
#[get("/authentication")]
pub(crate) async fn get_config_authentication(
    state: WebData<ServerState>,
    req: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    if state.config.auth_provider == crate::config::AuthProviderType::None {
        return Ok(HttpResponse::Ok().json(EmptyResponse {}));
    }
    let auth_config = req.app_data::<crate::auth::AuthConfiguration>().unwrap();
    Ok(HttpResponse::Ok().json(&auth_config.provider))
}

/// List Demos
///
/// Retrieve the list of demos available in the WebConsole.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    responses(
        (status = OK
            , description = "List of demos"
            , content_type = "application/json"
            , body = Vec<Demo>),
        (status = INTERNAL_SERVER_ERROR
            , description = "Failed to read demos from the demos directories"
            , body = ErrorResponse),
    ),
    tag = "Platform",
)]
#[get("/config/demos")]
pub(crate) async fn get_config_demos(
    state: WebData<ServerState>,
) -> Result<HttpResponse, ManagerError> {
    Ok(HttpResponse::Ok().json(&state.demos))
}

#[derive(Serialize, ToSchema)]
pub(crate) struct SessionInfo {
    /// Acting tenant id. `null` when the login resolved no acting tenant: the
    /// user belongs to several tenants, or none, and sent no `Feldera-Tenant`
    /// header. Pick a tenant from `memberships` and repeat requests with the
    /// header.
    pub tenant_id: Option<TenantId>,
    /// Acting tenant name; `null` exactly when `tenant_id` is.
    pub tenant_name: Option<String>,
    /// The caller's effective role in the acting tenant; `null` exactly when
    /// `tenant_id` is. The web console uses this to gate the admin UI (no role
    /// claim lives in the JWT). A platform owner reports `owner` here.
    pub role: Option<Role>,
    /// The tenants this user may act in, from the membership table. Empty for
    /// principals that are not human logins (API keys, federated workloads,
    /// no-auth mode) and for platform owners without explicit memberships,
    /// who act in any tenant regardless.
    pub memberships: Vec<UserMembership>,
    /// When the user got the first tenant membership, usually at the first
    /// login. The web console uses it to report a signup. Is `null` for
    /// principals that are not human logins, for users without memberships, and
    /// for users with a membership from before the manager recorded this time.
    #[serde(with = "feldera_datetime::rfc3339::option")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub user_created_at: Option<Timestamp>,
}

impl SessionInfo {
    pub(crate) async fn gather(
        state: &ServerState,
        tenant_id: TenantId,
        role: Role,
        memberships: Vec<UserMembership>,
        user_created_at: Option<Timestamp>,
    ) -> Result<Self, ManagerError> {
        let tenant_name = state.db.get_tenant_name(tenant_id).await?;
        Ok(SessionInfo {
            tenant_id: Some(tenant_id),
            tenant_name: Some(tenant_name),
            role: Some(role),
            memberships,
            user_created_at,
        })
    }
}

/// Get Session
///
/// Retrieve login session information for your current user session.
///
/// This is the one route that answers a login without a resolved acting
/// tenant: when the user belongs to several tenants (or none) and no
/// `Feldera-Tenant` header selects one, the acting-tenant fields are `null`
/// and `memberships` lists the tenants to pick from.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    responses(
        (status = OK
            , description = "The response body contains current session information including tenant details."
            , content_type = "application/json"
            , body = SessionInfo),
        (status = INTERNAL_SERVER_ERROR
            , description = "Request failed."
            , body = ErrorResponse),
    ),
    tag = "Platform"
)]
#[get("/config/session")]
pub(crate) async fn get_config_session(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    principal: ReqData<AuthenticatedPrincipal>,
    req: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let identity = req.extensions().get::<LoginIdentity>().cloned();
    // An owner login creates no membership, so an owner has no signup time
    // until an admin adds the owner to a tenant.
    let (memberships, user_created_at) = match &identity {
        Some(identity) => {
            state
                .db
                .list_user_memberships(&identity.provider, &identity.subject)
                .await?
        }
        None => (vec![], None),
    };
    let session_info = if req.extensions().get::<UnresolvedActingTenant>().is_some() {
        SessionInfo {
            tenant_id: None,
            tenant_name: None,
            role: None,
            memberships,
            user_created_at,
        }
    } else {
        SessionInfo::gather(
            &state,
            *tenant_id,
            principal.role,
            memberships,
            user_created_at,
        )
        .await?
    };
    Ok(HttpResponse::Ok().json(session_info))
}

/// The platform owners configured at deploy time.
#[derive(Serialize, ToSchema)]
pub(crate) struct ConfiguredOwners {
    /// Identities granted `owner`, as configured through
    /// `authorization.owners` / `FELDERA_OWNERS`. Each entry is a
    /// provider-verified email, a bare OIDC subject, or an issuer and subject
    /// separated by a space.
    pub owners: Vec<String>,
    /// Workload identities granted `owner`, as configured through
    /// `authorization.ownerTrusts` / `FELDERA_OWNER_TRUSTS`.
    pub owner_trusts: Vec<ConfiguredOwnerTrust>,
}

/// A workload identity granted `owner` by configuration.
#[derive(Serialize, ToSchema)]
pub(crate) struct ConfiguredOwnerTrust {
    pub issuer: String,
    pub subject: String,
    pub audience: Option<String>,
}

/// Get Configured Owners
///
/// List the identities that hold the platform-wide `owner` role.
///
/// Owner comes from deploy-time configuration and cannot be granted through the
/// API, so this list is read-only: changing it means changing the deployment.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    responses(
        (status = OK, description = "Configured owners retrieved", body = ConfiguredOwners),
        (status = FORBIDDEN, description = "Caller's role is below the required role", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse)
    ),
    tag = "Platform"
)]
#[get("/config/owners")]
pub(crate) async fn get_config_owners(
    state: WebData<ServerState>,
) -> Result<HttpResponse, ManagerError> {
    let config = &state.config;
    Ok(HttpResponse::Ok().json(&ConfiguredOwners {
        owners: config.owners.clone(),
        owner_trusts: config
            .owner_trusts
            .0
            .iter()
            .map(|trust| ConfiguredOwnerTrust {
                issuer: trust.issuer.clone(),
                subject: trust.subject.clone(),
                audience: trust.audience.clone(),
            })
            .collect(),
    }))
}

#[derive(Serialize, ToSchema)]
pub(crate) struct EmptyResponse {}
