use crate::api::support_data_collector::SupportBundleData;
use crate::db::error::DBError;
use crate::db::types::api_key::ApiKeyDescr;
use crate::db::types::deployment::DynamicConfig;
use crate::db::types::monitor::{
    ClusterMonitorEvent, ClusterMonitorEventId, ExtendedClusterMonitorEvent,
    ExtendedPipelineMonitorEvent, NewClusterMonitorEvent, PipelineMonitorEvent,
    PipelineMonitorEventId,
};
use crate::db::types::oidc_trust::OidcTrustDescr;
use crate::db::types::pipeline::{
    ExtendedPipelineDescr, ExtendedPipelineDescrMonitoring, PatchClientMetadata, PipelineDescr,
    PipelineId,
};
use crate::db::types::program::{
    PipelineProgramArtifacts, RustCompilationInfo, SqlCompilationInfo,
};
use crate::db::types::role::{MintableKeyRole, Role};
use crate::db::types::tenant::TenantId;
use crate::db::types::user::{
    MembershipOrigin, TenantInfo, TenantMember, UserId, UserMembership, UserProfile,
};
use crate::db::types::version::Version;
use crate::oidc::destination::TenantIssuerPolicy;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use feldera_types::error::ErrorResponse;
use feldera_types::runtime_status::{BootstrapConfig, RuntimeDesiredStatus, RuntimeStatus};
use uuid::Uuid;

#[derive(Debug, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum ExtendedPipelineDescrRunner {
    Monitoring(ExtendedPipelineDescrMonitoring),
    /// The program information lacks its large fields until the pipeline is `Provisioning`.
    Complete(ExtendedPipelineDescr),
}

impl ExtendedPipelineDescrRunner {
    /// The complete descriptor can be directly limited to become
    /// the descriptor with only fields relevant to monitoring.
    pub fn only_monitoring(&self) -> ExtendedPipelineDescrMonitoring {
        match self {
            ExtendedPipelineDescrRunner::Monitoring(pipeline) => pipeline.clone(),
            ExtendedPipelineDescrRunner::Complete(pipeline) => ExtendedPipelineDescrMonitoring {
                staged_program: pipeline
                    .staged_program
                    .as_ref()
                    .map(|staged| staged.status()),
                id: pipeline.id,
                name: pipeline.name.clone(),
                description: pipeline.description.clone(),
                tags: pipeline.tags.clone(),
                created_at: pipeline.created_at,
                version: pipeline.version,
                platform_version: pipeline.platform_version.clone(),
                runtime_config: pipeline.runtime_config.clone(),
                program_config: pipeline.program_config.clone(),
                program_version: pipeline.program_version,
                program_status: pipeline.program_status,
                program_status_since: pipeline.program_status_since,
                deployment_error: pipeline.deployment_error.clone(),
                deployment_config: pipeline.deployment_config.clone(),
                deployment_location: pipeline.deployment_location.clone(),
                refresh_version: pipeline.refresh_version,
                storage_status: pipeline.storage_status,
                storage_status_details: pipeline.storage_status_details.clone(),
                deployment_id: pipeline.deployment_id,
                deployment_initial: pipeline.deployment_initial,
                deployment_resources_status: pipeline.deployment_resources_status,
                deployment_resources_status_since: pipeline.deployment_resources_status_since,
                deployment_resources_desired_status: pipeline.deployment_resources_desired_status,
                deployment_resources_desired_status_since: pipeline
                    .deployment_resources_desired_status_since,
                deployment_runtime_status: pipeline.deployment_runtime_status,
                deployment_runtime_status_details: pipeline
                    .deployment_runtime_status_details
                    .clone(),
                deployment_runtime_status_since: pipeline.deployment_runtime_status_since,
                deployment_runtime_desired_status: pipeline.deployment_runtime_desired_status,
                bootstrap_policy: pipeline.bootstrap_policy,
                deployment_runtime_desired_status_since: pipeline
                    .deployment_runtime_desired_status_since,
            },
        }
    }
}

/// The [`Storage`] trait has all methods the API uses to interact with storage.
/// The implementation of these methods varies depending on the backing storage.
/// Although we have only one supported storage back-end (Postgres), we use a trait
/// to define the interface such that we can mock the storage layer in tests.
#[async_trait]
pub(crate) trait Storage {
    /// Checks whether the database can be connected to.
    async fn check_connection(&self) -> Result<(), DBError>;

    /// Retrieves the tenant identifier for a given tenant (name, provider).
    /// If there does not yet exist a tenant named (name, provider), it is created.
    async fn get_or_create_tenant_id(
        &self,
        new_id: Uuid, // Used only if the tenant does not yet exist
        name: String,
        provider: String,
    ) -> Result<TenantId, DBError>;

    /// Retrieves the tenant name for a given tenant ID.
    async fn get_tenant_name(&self, tenant_id: TenantId) -> Result<String, DBError>;

    /// Strict resolution of a `Feldera-Tenant` selector (a tenant UUID or name)
    /// for an owner acting cross-tenant. Never creates a tenant; errors on
    /// miss. See
    /// [`crate::db::operations::tenant::resolve_tenant_selector`].
    async fn resolve_tenant_selector(&self, selector: &str) -> Result<TenantId, DBError>;

    /// Retrieves a single tenant by selector (a tenant UUID or name). Errors
    /// with `UnknownTenantName` on miss.
    /// See [`crate::db::operations::tenant::get_tenant`].
    async fn get_tenant(&self, selector: &str) -> Result<TenantInfo, DBError>;

    /// Looks a tenant up by name alone, `None` on miss; a name that parses as
    /// a UUID is still a name. For callers that hold a known tenant name, not
    /// a user-supplied selector.
    async fn find_tenant_id_by_name(&self, name: &str) -> Result<Option<TenantId>, DBError>;

    /// Retrieves the tenant with this name, creating it if absent. The second
    /// component is `true` if this call created the tenant.
    /// See [`crate::db::operations::tenant::get_or_create_tenant`].
    async fn get_or_create_tenant(
        &self,
        new_id: Uuid, // Used only if the tenant does not yet exist
        name: &str,
        provider: &str,
    ) -> Result<(TenantInfo, bool), DBError>;

    /// Renames a tenant, failing with `DuplicateName` if the name is already
    /// taken, unless `displace_existing` lets it take the name from the tenant
    /// holding it. Returns the displaced tenant, if any.
    /// See [`crate::db::operations::tenant::rename_tenant`].
    async fn rename_tenant(
        &self,
        tenant_id: TenantId,
        new_name: &str,
        displace_existing: bool,
    ) -> Result<Option<TenantInfo>, DBError>;

    /// Deletes a tenant, failing with `TenantNotEmpty` unless it holds no
    /// pipelines, API keys or OIDC trust relationships.
    /// See [`crate::db::operations::tenant::delete_tenant`].
    async fn delete_tenant(&self, tenant_id: TenantId) -> Result<(), DBError>;

    /// Lists all tenants in the installation.
    async fn list_tenants(&self) -> Result<Vec<TenantInfo>, DBError>;

    /// Resolves a login to its acting tenant and effective role, ensuring the
    /// user and membership records exist. Owners skip this: their role comes
    /// from configuration rather than a membership, so `auth` resolves them
    /// before reaching here. See
    /// [`crate::db::operations::user::resolve_login`].
    #[allow(clippy::too_many_arguments)]
    async fn resolve_login(
        &self,
        new_tenant_id: Uuid,
        new_user_id: Uuid,
        tenant_name: String,
        provider: String,
        subject: String,
        email: Option<String>,
        default_role: Role,
        first_user_role: Role,
        origin: MembershipOrigin,
    ) -> Result<(TenantId, UserId, Role), DBError>;

    /// Lists the tenants a user may act in, with the user's role in each, and
    /// when the user got the first tenant membership.
    /// See [`crate::db::operations::user::list_user_memberships`].
    async fn list_user_memberships(
        &self,
        provider: &str,
        subject: &str,
    ) -> Result<(Vec<UserMembership>, Option<DateTime<Utc>>), DBError>;

    /// Enrolls a user into the listed tenants where the tenant exists and the
    /// user is not yet a member; never creates tenants or changes existing
    /// memberships. See
    /// [`crate::db::operations::user::enroll_in_existing_tenants`].
    #[allow(clippy::too_many_arguments)]
    async fn enroll_in_existing_tenants(
        &self,
        new_user_id: Uuid,
        provider: &str,
        subject: &str,
        email: Option<&str>,
        names: &[String],
        role: Role,
        origin: MembershipOrigin,
    ) -> Result<(), DBError>;

    /// Ensures a user record exists for an OIDC `(provider, subject)` and
    /// refreshes its stored email. The login path with provisioning off calls
    /// this instead of [`Storage::resolve_login`].
    async fn get_or_create_user(
        &self,
        new_id: Uuid,
        provider: &str,
        subject: &str,
        email: Option<&str>,
    ) -> Result<UserId, DBError>;

    /// Claims the right to refresh an identity's profile from its provider,
    /// reporting whether this caller won it. See
    /// [`crate::db::operations::user::claim_profile_refresh`].
    async fn claim_profile_refresh(
        &self,
        new_id: Uuid,
        provider: &str,
        subject: &str,
        auth_time: Option<i64>,
        ttl_seconds: i64,
    ) -> Result<bool, DBError>;

    /// Stores what the identity provider reports about an identity.
    /// See [`crate::db::operations::user::store_user_profile`].
    async fn store_user_profile(
        &self,
        provider: &str,
        subject: &str,
        profile: &UserProfile,
    ) -> Result<(), DBError>;

    /// Lists the members of a tenant with their roles.
    async fn list_tenant_members(&self, tenant_id: TenantId) -> Result<Vec<TenantMember>, DBError>;

    /// Assigns or updates a member's role within a tenant. `origin` records
    /// provenance on a fresh row; an existing row keeps its recorded origin.
    async fn upsert_member_role(
        &self,
        tenant_id: TenantId,
        user_id: UserId,
        role: Role,
        origin: MembershipOrigin,
    ) -> Result<(), DBError>;

    /// Pre-provisions a tenant member by identity `(provider, subject)`: ensures
    /// the user record exists and assigns the role, so an admin can grant access
    /// before the user's first login. Returns the user id.
    #[allow(clippy::too_many_arguments)]
    async fn preprovision_member(
        &self,
        new_user_id: Uuid,
        tenant_id: TenantId,
        provider: &str,
        subject: &str,
        email: Option<&str>,
        role: Role,
    ) -> Result<UserId, DBError>;

    /// Removes a user from a tenant.
    async fn remove_member(&self, tenant_id: TenantId, user_id: UserId) -> Result<(), DBError>;

    /// Retrieves the list of all API keys.
    async fn list_api_keys(&self, tenant_id: TenantId) -> Result<Vec<ApiKeyDescr>, DBError>;

    /// Retrieves an API key by name.
    async fn get_api_key(&self, tenant_id: TenantId, name: &str) -> Result<ApiKeyDescr, DBError>;

    /// Deletes an API key by name.
    async fn delete_api_key(&self, tenant_id: TenantId, name: &str) -> Result<(), DBError>;

    /// Persists a SHA-256 hash of an API key in the database. The role is a
    /// [`MintableKeyRole`] (read/write only), so `admin`/`owner` cannot be
    /// persisted as a static key by construction.
    async fn store_api_key_hash(
        &self,
        tenant_id: TenantId,
        id: Uuid,
        name: &str,
        key: &str,
        role: MintableKeyRole,
    ) -> Result<(), DBError>;

    /// Validates an API key against the database by comparing its SHA-256 hash
    /// against the stored value.
    async fn validate_api_key(&self, key: &str) -> Result<(TenantId, Role), DBError>;

    /// Lists OIDC trust relationships in a scope: `Some(tenant)` for that
    /// tenant's trusts, `None` for the platform-wide owner trusts.
    async fn list_oidc_trust(&self, tenant_id: TenantId) -> Result<Vec<OidcTrustDescr>, DBError>;

    /// Retrieves a trust relationship by name within a scope (see `list_oidc_trust`).
    async fn get_oidc_trust(
        &self,
        tenant_id: TenantId,
        name: &str,
    ) -> Result<OidcTrustDescr, DBError>;

    /// Deletes a trust relationship by name within a scope (see `list_oidc_trust`).
    async fn delete_oidc_trust(&self, tenant_id: TenantId, name: &str) -> Result<(), DBError>;

    /// Persists a new trust relationship. `tenant_id` is `None` for a
    /// platform-wide owner trust, `Some` for a tenant-scoped one.
    ///
    /// `issuer_policy` is deploy-time configuration, like the roles
    /// `resolve_login` takes: it decides whether this issuer may name an
    /// address inside the manager's network.
    #[allow(clippy::too_many_arguments)]
    async fn create_oidc_trust(
        &self,
        tenant_id: TenantId,
        id: Uuid,
        name: &str,
        description: Option<&str>,
        issuer: &str,
        subject: &str,
        audience: Option<&str>,
        role: Role,
        issuer_policy: TenantIssuerPolicy,
    ) -> Result<(), DBError>;

    /// Whether at least one trust relationship names this issuer. Called before
    /// any OIDC discovery/JWKS fetch so an unregistered issuer never triggers an
    /// outbound request (SSRF/DoS gate).
    async fn is_trusted_issuer(&self, issuer: &str) -> Result<bool, DBError>;

    /// Every tenant that trusts a federated token, with the token's role in each
    /// (see [`crate::db::operations::oidc_trust::match_oidc_trust`]). Empty when
    /// no trust matches; more than one entry means the caller must pick a tenant
    /// via the `Feldera-Tenant` header.
    async fn match_oidc_trust(
        &self,
        issuer: &str,
        subject: &str,
        audiences: &[String],
    ) -> Result<Vec<(TenantId, Role)>, DBError>;

    /// Retrieves a list of pipelines as extended descriptors. The program information of each
    /// lacks the generated Rust, the dataflow graph and the circuit IR.
    async fn list_pipelines_without_large_program_fields(
        &self,
        tenant_id: TenantId,
    ) -> Result<Vec<ExtendedPipelineDescr>, DBError>;

    /// Retrieves a list of pipelines as extended descriptors with only fields relevant to monitoring.
    async fn list_pipelines_for_monitoring(
        &self,
        tenant_id: TenantId,
    ) -> Result<Vec<ExtendedPipelineDescrMonitoring>, DBError>;

    /// Retrieves a pipeline as extended descriptor.
    async fn get_pipeline(
        &self,
        tenant_id: TenantId,
        name: &str,
    ) -> Result<ExtendedPipelineDescr, DBError>;

    /// Retrieves a pipeline as extended descriptor. Its program information lacks the
    /// generated Rust, the dataflow graph and the circuit IR.
    async fn get_pipeline_without_large_program_fields(
        &self,
        tenant_id: TenantId,
        name: &str,
    ) -> Result<ExtendedPipelineDescr, DBError>;

    /// Retrieves a pipeline as extended descriptor with only fields relevant to monitoring.
    async fn get_pipeline_for_monitoring(
        &self,
        tenant_id: TenantId,
        name: &str,
    ) -> Result<ExtendedPipelineDescrMonitoring, DBError>;

    /// Retrieves using its identifier a pipeline as extended descriptor.
    #[allow(dead_code)] // It is used by various tests
    async fn get_pipeline_by_id(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
    ) -> Result<ExtendedPipelineDescr, DBError>;

    /// Retrieves using its identifier a pipeline as extended descriptor with only fields relevant to monitoring.
    async fn get_pipeline_by_id_for_monitoring(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
    ) -> Result<ExtendedPipelineDescrMonitoring, DBError>;

    /// Retrieves a pipeline as extended descriptor using its identifier.
    /// Depending on the deployment status, program status, platform version,
    /// and whether provisioning was called, the result is either the complete
    /// descriptor, or the smaller descriptor with only fields relevant to monitoring.
    async fn get_pipeline_by_id_for_runner(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        platform_version: &str,
        provision_called: bool,
    ) -> Result<ExtendedPipelineDescrRunner, DBError>;

    /// Creates a new pipeline.
    async fn new_pipeline(
        &self,
        tenant_id: TenantId,
        new_id: Uuid,
        platform_version: &str,
        pipeline: PipelineDescr,
    ) -> Result<ExtendedPipelineDescr, DBError>;

    /// Creates a new pipeline if one with that name does not exist yet.
    /// If it already exists, update the existing one.
    /// The boolean returned is true iff the pipeline was newly created.
    /// Refuses a `deployment_config` that differs from the stored one.
    #[allow(clippy::too_many_arguments)]
    async fn new_or_update_pipeline(
        &self,
        tenant_id: TenantId,
        new_id: Uuid, // Only used if the pipeline happens to not exist
        original_name: &str,
        platform_version: &str,
        bump_platform_version: bool,
        pipeline: PipelineDescr,
        deployment_config: Option<&serde_json::Value>,
    ) -> Result<(bool, ExtendedPipelineDescr), DBError>;

    /// Testing only: update the platform_version field of a pipeline.
    ///
    /// Used to simulate pipelines compiled by a previous version of the platform.
    async fn testing_force_update_platform_version(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
        platform_version: &str,
    ) -> Result<(), DBError>;

    /// Applies `patch` to the deployment config of a running pipeline, and returns the updated
    /// pipeline.
    async fn patch_pipeline_deployment(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
        patch: &DynamicConfig,
    ) -> Result<ExtendedPipelineDescr, DBError>;

    /// Updates an existing pipeline.
    ///
    /// # Arguments
    ///
    /// * `platform_version` - the currently running Feldera platform version. If `bump_platform_version` is true,
    ///    pipeline's platform_version will be set to this value.
    /// * `bump_platform_version` - if true, the platform_version of the pipeline will be updated to the
    ///    provided `platform_version`. In addition, the platform_version will be updated unconditionally
    ///    if the program code or program settings are getting updated by this request.
    /// * Other arguments correspond to fields that can be updated. If an argument is `None`, the corresponding
    ///   field is not updated.
    #[allow(clippy::too_many_arguments)]
    async fn update_pipeline(
        &self,
        tenant_id: TenantId,
        original_name: &str,
        name: &Option<String>,
        client_metadata: &PatchClientMetadata,
        platform_version: &str,
        bump_platform_version: bool,
        runtime_config: &Option<serde_json::Value>,
        program_code: &Option<String>,
        udf_rust: &Option<String>,
        udf_toml: &Option<String>,
        program_config: &Option<serde_json::Value>,
    ) -> Result<ExtendedPipelineDescr, DBError>;

    /// Stages a program that replaces the active program at the next start, in all deployment
    /// statuses. A `None` field keeps the staged value, or the active value if no program is
    /// staged.
    #[allow(clippy::too_many_arguments)]
    async fn stage_program(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
        platform_version: &str,
        program_code: &Option<String>,
        udf_rust: &Option<String>,
        udf_toml: &Option<String>,
        program_config: &Option<serde_json::Value>,
    ) -> Result<ExtendedPipelineDescr, DBError>;

    /// Discards the staged program.
    async fn discard_staged_program(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<ExtendedPipelineDescr, DBError>;

    /// Makes the compiled staged program with this version the active program and sets the
    /// desired status to `Provisioned`, in one transaction.
    async fn apply_staged_program_and_start(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
        staged_program_version: Version,
        initial: RuntimeDesiredStatus,
        bootstrap_config: BootstrapConfig,
        dismiss_error: bool,
    ) -> Result<PipelineId, DBError>;

    /// Deletes an existing pipeline.
    async fn delete_pipeline(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<PipelineId, DBError>;

    /// Transitions program status to `Pending`.
    async fn transit_program_status_to_pending(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
    ) -> Result<(), DBError>;

    /// Transitions program status to `CompilingSql`.
    async fn transit_program_status_to_compiling_sql(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
    ) -> Result<(), DBError>;

    /// Transitions program status to `SqlCompiled`.
    async fn transit_program_status_to_sql_compiled(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        sql_compilation: &SqlCompilationInfo,
        program_info: &serde_json::Value,
    ) -> Result<(), DBError>;

    /// Transitions program status to `CompilingRust`.
    async fn transit_program_status_to_compiling_rust(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
    ) -> Result<(), DBError>;

    /// Transitions program status to `Success`.
    #[allow(clippy::too_many_arguments)]
    async fn transit_program_status_to_success(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        rust_compilation: &RustCompilationInfo,
        program_binary_source_checksum: &str,
        program_binary_integrity_checksum: &str,
        program_info_integrity_checksum: &str,
    ) -> Result<(), DBError>;

    /// Transitions program status from `CompilingSql` to `Success` for a Gen-2
    /// program without Rust UDFs, which the SQL compiler completes without Rust
    /// compilation. It carries the SQL log and program info (neither is stored yet at
    /// `CompilingSql`), delivers no pipeline binary (both binary checksums stay
    /// cleared), and stores no Rust log.
    async fn transit_program_status_to_success_no_binary(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        sql_compilation: &SqlCompilationInfo,
        program_info: &serde_json::Value,
        program_info_integrity_checksum: &str,
    ) -> Result<(), DBError>;

    /// Transitions program status to `SqlError`.
    async fn transit_program_status_to_sql_error(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        sql_compilation: &SqlCompilationInfo,
    ) -> Result<(), DBError>;

    /// Transitions program status to `RustError`.
    async fn transit_program_status_to_rust_error(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        rust_compilation: &RustCompilationInfo,
    ) -> Result<(), DBError>;

    /// Transitions program status to `SystemError`.
    async fn transit_program_status_to_system_error(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        program_version_guard: Version,
        system_error: &str,
    ) -> Result<(), DBError>;

    /// Dismisses the `deployment_error`.
    async fn dismiss_deployment_error(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<(), DBError>;

    /// Sets deployment desired status to `Provisioned`.
    async fn set_deployment_resources_desired_status_provisioned(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
        initial: RuntimeDesiredStatus,
        bootstrap_config: BootstrapConfig,
        dismiss_error: bool,
    ) -> Result<PipelineId, DBError>;

    /// Sets deployment desired status to `Stopped` if it is not in currently `Provisioned`.
    /// Returns `true` for the boolean if it was set to stopped.
    #[allow(dead_code)] // Only used by non-forceful stop in Enterprise edition
    async fn set_deployment_resources_desired_status_stopped_if_not_provisioned(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<(bool, PipelineId), DBError>;

    /// Sets deployment desired status to `Stopped`.
    async fn set_deployment_resources_desired_status_stopped(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<PipelineId, DBError>;

    /// Transitions resources status to `Provisioning`.
    async fn transit_deployment_resources_status_to_provisioning(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_id: Uuid,
        deployment_config: serde_json::Value,
    ) -> Result<(), DBError>;

    /// Remains resources status `Provisioning`.
    async fn remain_deployment_resources_status_provisioning(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_resources_status_details: serde_json::Value,
    ) -> Result<(), DBError>;

    /// Transitions resources status to `Provisioned`.
    #[allow(clippy::too_many_arguments)]
    async fn transit_deployment_resources_status_to_provisioned(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_location: &str,
        deployment_resources_status_details: serde_json::Value,
        deployment_runtime_status: RuntimeStatus,
        deployment_runtime_status_details: serde_json::Value,
        deployment_runtime_desired_status: RuntimeDesiredStatus,
    ) -> Result<(), DBError>;

    /// Remains resources status `Provisioned`.
    #[allow(clippy::too_many_arguments)]
    async fn remain_deployment_resources_status_provisioned(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_resources_status_details: serde_json::Value,
        deployment_runtime_status: RuntimeStatus,
        deployment_runtime_status_details: serde_json::Value,
        deployment_runtime_desired_status: RuntimeDesiredStatus,
        storage_status_details: Option<serde_json::Value>,
    ) -> Result<(), DBError>;

    /// Transitions resources status to `Stopping`.
    async fn transit_deployment_resources_status_to_stopping(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_error: Option<ErrorResponse>,
        storage_status_details: Option<serde_json::Value>,
    ) -> Result<(), DBError>;

    /// Remains resources status `Stopping`.
    async fn remain_deployment_resources_status_stopping(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_resources_status_details: serde_json::Value,
    ) -> Result<(), DBError>;

    /// Transitions resources status to `Stopped`.
    async fn transit_deployment_resources_status_to_stopped(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
    ) -> Result<(), DBError>;

    /// Remain resources status `Stopped`, but set a new error.
    async fn remain_deployment_resources_status_stopped(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
        version_guard: Version,
        deployment_error: ErrorResponse,
    ) -> Result<(), DBError>;

    /// Transitions storage status to `Clearing`.
    async fn transit_storage_status_to_clearing_if_not_cleared(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<PipelineId, DBError>;

    /// Transitions storage status to `Cleared`.
    async fn transit_storage_status_to_cleared(
        &self,
        tenant_id: TenantId,
        pipeline_id: PipelineId,
    ) -> Result<(), DBError>;

    /// Increments notify counter such that any LISTEN mechanism is appraised.
    async fn increment_notify_counter(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<(), DBError>;

    /// Retrieves a list of all pipeline ids across all tenants.
    async fn list_pipeline_ids_across_all_tenants(
        &self,
    ) -> Result<Vec<(TenantId, PipelineId)>, DBError>;

    /// Retrieves a list of all pipelines across all tenants.
    /// The descriptors only have the fields relevant to monitoring.
    #[allow(dead_code)]
    async fn list_pipelines_across_all_tenants_for_monitoring(
        &self,
    ) -> Result<Vec<(TenantId, ExtendedPipelineDescrMonitoring)>, DBError>;

    /// Determines what to do with pipelines that are `Pending` and `CompilingSql`.
    ///
    /// If the platform version is the current one, only `CompilingSql` is reset to `Pending`
    /// such that the SQL compiler can pick it up again.
    ///
    /// If the platform version is not the current one, its `platform_version` will be updated and
    /// the `program_status` will be set back to `Pending` (if not already) such that the SQL
    /// compiler can pick it up again.
    /// Only the owner worker (by modulo) resets `CompilingSql` pipelines to `Pending`
    /// This ensures that only the assigned worker for a pipeline can reset its status.
    async fn clear_ongoing_sql_compilation_for_worker(
        &self,
        platform_version: &str,
        worker_id: usize,
        total_workers: usize,
    ) -> Result<(), DBError>;

    /// Retrieves the pipeline which is stopped, whose program status has been Pending
    /// for the longest, and is of the current platform version. Returns `None` if none is found.
    /// If there is none, returns a staged program with that status, in the form of the active
    /// program.
    async fn get_next_sql_compilation(
        &self,
        platform_version: &str,
        worker_id: usize,
        total_workers: usize,
    ) -> Result<Option<(TenantId, ExtendedPipelineDescr)>, DBError>;

    /// Determines what to do with pipelines that are `SqlCompiled` and `CompilingRust`.
    ///
    /// If the platform version is the current one, only `CompilingRust` is reset to `SqlCompiled`
    /// such that the Rust compiler can pick it up again.
    ///
    /// If the platform version is not the current one, its `platform_version` will be updated and
    /// the `program_status` will be set back to `Pending` such that the Rust compiler can pick it
    /// up again.
    /// Only the owner worker (by modulo) resets stuck `CompilingRust` pipelines to `SqlCompiled`.
    /// This ensures that only the assigned worker for a pipeline can reset its status.
    async fn clear_ongoing_rust_compilation_for_worker(
        &self,
        platform_version: &str,
        worker_id: usize,
        total_workers: usize,
    ) -> Result<(), DBError>;

    /// Retrieves the pipeline which is stopped, whose program status has been SqlCompiled
    /// for the longest, and is of the current platform version. Returns `None` if none is found.
    /// If there is none, returns a staged program with that status, in the form of the active
    /// program.
    async fn get_next_rust_compilation(
        &self,
        platform_version: &str,
        worker_id: usize,
        total_workers: usize,
    ) -> Result<Option<(TenantId, ExtendedPipelineDescr)>, DBError>;

    /// Counts pipelines with outstanding compilation work: stopped pipelines
    /// whose program status is `Pending`, `CompilingSql`, `SqlCompiled`, or
    /// `CompilingRust`, and pipelines whose staged program has such a status.
    /// The predicate must stay the union of the four worker
    /// queries; the full invariant is documented at
    /// `operations::pipeline::count_pipelines_needing_compilation`.
    async fn count_pipelines_needing_compilation(&self) -> Result<u64, DBError>;

    /// Retrieves every pipeline program that is fully compiled or currently compiling, across
    /// all tenants, with the checksums naming its artifacts. Feeds artifact cleanup.
    async fn list_pipeline_programs_across_all_tenants(
        &self,
    ) -> Result<Vec<PipelineProgramArtifacts>, DBError>;

    async fn get_support_bundle_data(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
        how_many: u64,
    ) -> Result<(ExtendedPipelineDescrMonitoring, Vec<SupportBundleData>), DBError>;

    async fn list_cluster_monitor_events(&self) -> Result<Vec<ClusterMonitorEvent>, DBError>;

    async fn get_cluster_monitor_event_short(
        &self,
        event_id: ClusterMonitorEventId,
    ) -> Result<ClusterMonitorEvent, DBError>;

    async fn get_cluster_monitor_event_extended(
        &self,
        event_id: ClusterMonitorEventId,
    ) -> Result<ExtendedClusterMonitorEvent, DBError>;

    async fn get_latest_cluster_monitor_event_short(&self) -> Result<ClusterMonitorEvent, DBError>;

    async fn get_latest_cluster_monitor_event_extended(
        &self,
    ) -> Result<ExtendedClusterMonitorEvent, DBError>;

    async fn new_cluster_monitor_event(
        &self,
        new_id: Uuid,
        event_descr: NewClusterMonitorEvent,
    ) -> Result<(), DBError>;

    async fn delete_cluster_monitor_events_beyond_retention(
        &self,
        retention_hours: u16,
        retention_num: u16,
    ) -> Result<(u64, u64), DBError>;

    async fn list_pipeline_monitor_events_short(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
    ) -> Result<Vec<PipelineMonitorEvent>, DBError>;

    async fn list_pipeline_monitor_events_extended(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
    ) -> Result<Vec<ExtendedPipelineMonitorEvent>, DBError>;

    async fn get_pipeline_monitor_event_short(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
        event_id: PipelineMonitorEventId,
    ) -> Result<PipelineMonitorEvent, DBError>;

    async fn get_pipeline_monitor_event_extended(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
        event_id: PipelineMonitorEventId,
    ) -> Result<ExtendedPipelineMonitorEvent, DBError>;

    async fn get_latest_pipeline_monitor_event_short(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
    ) -> Result<PipelineMonitorEvent, DBError>;

    async fn get_latest_pipeline_monitor_event_extended(
        &self,
        tenant_id: TenantId,
        pipeline_name: String,
    ) -> Result<ExtendedPipelineMonitorEvent, DBError>;

    async fn delete_pipeline_monitor_events_exceeding_retention(
        &self,
        retention_num: u32,
    ) -> Result<u64, DBError>;
}
