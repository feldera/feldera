use crate::cluster_monitor::{MONITOR_RETENTION_HOURS, MONITOR_RETENTION_NUM};
use crate::db::types::monitor::{ClusterMonitorEventId, PipelineMonitorEventId};
use crate::db::types::pipeline::PipelineId;
use crate::db::types::program::ProgramStatus;
use crate::db::types::resources_status::{ResourcesDesiredStatus, ResourcesStatus};
use crate::db::types::role::{InvalidRole, Role};
use crate::db::types::storage::StorageStatus;
use crate::db::types::tenant::TenantId;
use crate::db::types::user::InvalidMembershipOrigin;
use crate::db::types::utils::ValidationError;
use crate::db::types::version::Version;
use crate::error::source_error;
use actix_web::{HttpResponse, ResponseError, body::BoxBody, http::StatusCode};
use deadpool_postgres::PoolError;
use feldera_types::error::DetailedError;
use feldera_types::error::ErrorResponse;
use refinery::Error as RefineryError;
use serde::{Serialize, Serializer, ser::SerializeStruct};
use std::{backtrace::Backtrace, borrow::Cow, error::Error as StdError, fmt, fmt::Display};
use tokio_postgres::error::{Error as PgError, SqlState};

#[derive(Debug, Serialize)]
#[serde(untagged)]
#[non_exhaustive]
pub enum DBError {
    #[serde(serialize_with = "serialize_pg_error")]
    PostgresError {
        error: Box<PgError>,
        backtrace: Backtrace,
    },
    #[serde(serialize_with = "serialize_pgpool_error")]
    PostgresPoolError {
        error: Box<PoolError>,
        backtrace: Backtrace,
    },
    #[serde(serialize_with = "serialize_refinery_error")]
    PostgresMigrationError {
        error: Box<RefineryError>,
        backtrace: Backtrace,
    },
    #[cfg(feature = "postgresql_embedded")]
    #[serde(serialize_with = "serialize_pgembed_error")]
    PgEmbedError {
        error: Box<postgresql_embedded::Error>,
        backtrace: Backtrace,
    },
    #[serde(serialize_with = "serialize_invalid_program_status")]
    InvalidProgramStatus {
        status: String,
        backtrace: Backtrace,
    },
    #[serde(serialize_with = "serialize_invalid_storage_status")]
    InvalidStorageStatus {
        status: String,
        backtrace: Backtrace,
    },
    InvalidJsonData {
        data: String,
        error: String,
    },
    InvalidRuntimeConfig {
        value: serde_json::Value,
        error: ValidationError,
    },
    InvalidProgramConfig {
        value: serde_json::Value,
        error: ValidationError,
    },
    InvalidProgramInfo {
        value: serde_json::Value,
        error: ValidationError,
    },
    InvalidDeploymentConfig {
        value: serde_json::Value,
        error: ValidationError,
    },
    InvalidStorageStatusDetails {
        value: serde_json::Value,
        error: ValidationError,
    },
    InvalidProgramError {
        value: serde_json::Value,
        error: String,
    },
    EditRestrictedToClearedStorage {
        not_allowed: Vec<String>,
    },
    InvalidErrorResponse {
        value: serde_json::Value,
        error: String,
    },
    FailedToSerializeRuntimeConfig {
        error: String,
    },
    FailedToSerializeProgramConfig {
        error: String,
    },
    FailedToSerializeProgramError {
        error: String,
    },
    FailedToSerializeErrorResponse {
        error: String,
    },
    #[serde(serialize_with = "serialize_unique_key_violation")]
    UniqueKeyViolation {
        constraint: &'static str,
        backtrace: Backtrace,
    },
    #[serde(serialize_with = "serialize_duplicate_key")]
    DuplicateKey {
        backtrace: Backtrace,
    },
    // General errors
    MissingMigrations {
        expected: i32,
        actual: i32,
    },
    DuplicateName, // When a database unique name constraint is violated
    EmptyName,
    TooLongName {
        name: String,
        length: usize,
        maximum: usize,
    },
    NameDoesNotMatchPattern {
        name: String,
        pattern: String,
        pattern_description: String,
    },
    InvalidTag {
        tag: String,
        reason: String,
    },
    TooManyTags {
        count: usize,
        maximum: usize,
    },
    TooLongDescription {
        length: usize,
        maximum: usize,
    },
    // Tenant-related errors
    UnknownTenant {
        tenant_id: TenantId,
    },
    UnknownTenantName {
        name: String,
    },
    TenantNotEmpty {
        tenant_id: TenantId,
        pipelines: i64,
        api_keys: i64,
        oidc_trusts: i64,
    },
    // API key-related errors
    UnknownApiKey {
        name: String,
    },
    InvalidApiKey,
    // OIDC trust relationship errors
    UnknownOidcTrust {
        name: String,
    },
    EmptyOidcTrustField {
        field: String,
    },
    InvalidOidcIssuerUrl {
        issuer: String,
        reason: String,
    },
    AmbiguousOidcTenant,
    OidcTenantNotTrusted {
        tenant: String,
    },
    /// A login whose user belongs to several tenants sent no selector.
    AmbiguousTenantMembership,
    /// A login named a tenant it holds no membership in, or one that does not
    /// exist; one variant for both, so the login path is no existence oracle.
    NotATenantMember {
        tenant: String,
    },
    /// A login whose user belongs to no tenant at all.
    NoTenantMemberships,
    InvalidOidcToken {
        reason: String,
    },
    UnauthorizedOidcToken,
    // RBAC errors
    InsufficientPermissions {
        required: Role,
        actual: Role,
    },
    RoleExceedsCreator {
        requested: Role,
        creator: Role,
    },
    OwnerAdminNotMintableAsApiKey,
    OwnerRoleNotAssignable,
    InvalidRoleString {
        value: String,
    },
    InvalidMembershipOriginString {
        value: String,
    },
    UnknownUser {
        user_id: String,
    },
    // Pipeline-related errors
    UnknownPipeline {
        pipeline_id: PipelineId,
    },
    UnknownPipelineName {
        pipeline_name: String,
    },
    UpdateRestrictedToStopped,
    DeploymentRestrictedToRunning,
    InvalidDeploymentPatch {
        reason: String,
    },
    ProgramStatusUpdateRestrictedToStopped,
    StagedProgramExists,
    StagedProgramNotFound,
    StagedProgramVersionMismatch {
        requested_version: Version,
        staged_version: Version,
    },
    StagedProgramNotReady {
        program_status: ProgramStatus,
    },
    StagedProgramApplyRestrictedToStopped,
    DeleteRestrictedToFullyStopped,
    DeleteRestrictedToClearedStorage,
    CannotRenameNonExistingPipeline,
    OutdatedProgramVersion {
        outdated_version: Version,
        latest_version: Version,
    },
    OutdatedPipelineVersion {
        outdated_version: Version,
        latest_version: Version,
    },
    StartFailedDueToFailedCompilation {
        compiler_error: String,
    },
    TransitionRequiresCompiledProgram {
        current: ResourcesStatus,
        transition_to: ResourcesStatus,
    },
    InvalidProgramStatusTransition {
        current_status: ProgramStatus,
        new_status: ProgramStatus,
    },
    InvalidResourcesStatusTransition {
        storage_status: StorageStatus,
        current_status: ResourcesStatus,
        new_status: ResourcesStatus,
    },
    InvalidResourcesStatusRemain {
        current_status: ResourcesStatus,
        new_status: ResourcesStatus,
    },
    InvalidResourcesStatusNotRemain {
        current_status: ResourcesStatus,
        new_status: ResourcesStatus,
    },
    InvalidStorageStatusTransition {
        current_status: StorageStatus,
        new_status: StorageStatus,
    },
    StorageStatusImmutableUnlessStopped {
        resources_status: ResourcesStatus,
        resources_desired_status: ResourcesDesiredStatus,
        current_status: StorageStatus,
        new_status: StorageStatus,
    },
    IllegalPipelineAction {
        status: ResourcesStatus,
        current_desired_status: ResourcesDesiredStatus,
        new_desired_status: ResourcesDesiredStatus,
        hint: String,
    },
    TlsConnection {
        hint: String,
        error: Option<String>,
    },
    PauseWhileNotProvisioned,
    ResumeWhileNotProvisioned,
    InvalidResourcesStatus {
        value: String,
    },
    InvalidResourcesDesiredStatus {
        value: String,
    },
    InvalidRuntimeStatus {
        value: String,
    },
    InvalidRuntimeDesiredStatus {
        value: String,
    },
    InvalidBootstrap {
        value: String,
    },
    NoRuntimeStatusWhileProvisioned,
    PreconditionViolation {
        precondition: String,
    },
    CannotStartWithUndismissedError,
    CannotStartWhileClearingStorage,
    CannotStartWithCompilationError,
    DismissErrorRestrictedToFullyStopped,
    InitialImmutableUnlessStopped,
    BootstrapPolicyImmutableUnlessStopped,
    InitialStandbyNotAllowed,
    InvalidMonitorStatus {
        value: String,
    },
    UnknownClusterMonitorEvent {
        event_id: ClusterMonitorEventId,
    },
    NoClusterMonitorEventsAvailable,
    UnnecessaryResourcesStatusTransition {
        current_status: ResourcesStatus,
        new_status: ResourcesStatus,
        current_desired_status: ResourcesDesiredStatus,
    },
    UnknownPipelineMonitorEvent {
        event_id: PipelineMonitorEventId,
    },
    NoPipelineMonitorEventsAvailable,
    LockTookTooLong,
    DeadlockDetected,
}

impl DBError {
    pub fn invalid_program_status(status: String) -> Self {
        Self::InvalidProgramStatus {
            status,
            backtrace: Backtrace::capture(),
        }
    }
    pub fn invalid_storage_status(status: String) -> Self {
        Self::InvalidStorageStatus {
            status,
            backtrace: Backtrace::capture(),
        }
    }
    pub fn unique_key_violation(constraint: &'static str) -> Self {
        Self::UniqueKeyViolation {
            constraint,
            backtrace: Backtrace::capture(),
        }
    }
    pub fn duplicate_key() -> Self {
        Self::DuplicateKey {
            backtrace: Backtrace::capture(),
        }
    }
}

/// Renders `error` with the innermost error that caused it.
///
/// The half of a Postgres failure that identifies it sits in that innermost
/// error: `tokio_postgres::Error` displays the category the failure falls into
/// ("db error", "error connecting to server") and leaves what the server said to
/// its source. Reporting the outer error alone therefore says that something went
/// wrong and nothing about what.
///
/// Only those two ends of the chain are needed, as every wrapper in between
/// displays its own source: refinery names the migration and then quotes the
/// error it got, and the pool error quotes the connection error it got.
fn message_with_cause(error: &dyn StdError) -> String {
    let message = error.to_string();
    let cause = source_error(error).to_string();
    if message.ends_with(&cause) {
        message
    } else {
        format!("{message}: {cause}")
    }
}

fn serialize_pg_error<S>(
    error: &PgError,
    backtrace: &Backtrace,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("PgError", 2)?;
    ser.serialize_field("error", &message_with_cause(error))?;
    ser.serialize_field("backtrace", &backtrace.to_string())?;
    ser.end()
}

fn serialize_pgpool_error<S>(
    error: &PoolError,
    backtrace: &Backtrace,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("PgPoolError", 2)?;
    ser.serialize_field("error", &message_with_cause(error))?;
    ser.serialize_field("backtrace", &backtrace.to_string())?;
    ser.end()
}

fn serialize_refinery_error<S>(
    error: &RefineryError,
    backtrace: &Backtrace,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("RefineryError", 2)?;
    ser.serialize_field("error", &message_with_cause(error))?;
    ser.serialize_field("backtrace", &backtrace.to_string())?;
    ser.end()
}

#[cfg(feature = "postgresql_embedded")]
fn serialize_pgembed_error<S>(
    error: &postgresql_embedded::Error,
    backtrace: &Backtrace,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("PgEmbedError", 2)?;
    ser.serialize_field("error", &error.to_string())?;
    ser.serialize_field("backtrace", &backtrace.to_string())?;
    ser.end()
}

fn serialize_invalid_program_status<S>(
    status: &String,
    backtrace: &Backtrace,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("InvalidProgramStatus", 2)?;
    ser.serialize_field("status", status)?;
    ser.serialize_field("backtrace", &backtrace.to_string())?;
    ser.end()
}

fn serialize_invalid_storage_status<S>(
    status: &String,
    backtrace: &Backtrace,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("InvalidStorageStatus", 2)?;
    ser.serialize_field("status", &status.to_string())?;
    ser.serialize_field("backtrace", &backtrace.to_string())?;
    ser.end()
}

fn serialize_unique_key_violation<S>(
    constraint: &&str,
    backtrace: &Backtrace,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("UniqueKeyViolation", 2)?;
    ser.serialize_field("constraint", constraint)?;
    ser.serialize_field("backtrace", &backtrace.to_string())?;
    ser.end()
}

fn serialize_duplicate_key<S>(backtrace: &Backtrace, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("DuplicateKey", 1)?;
    ser.serialize_field("backtrace", &backtrace.to_string())?;
    ser.end()
}

impl From<PgError> for DBError {
    fn from(error: PgError) -> Self {
        if let Some(error) = error.as_db_error() {
            if matches!(error.code(), &SqlState::LOCK_NOT_AVAILABLE) {
                return DBError::LockTookTooLong;
            } else if matches!(error.code(), &SqlState::T_R_DEADLOCK_DETECTED) {
                return DBError::DeadlockDetected;
            }
        }
        Self::PostgresError {
            error: Box::new(error),
            backtrace: Backtrace::capture(),
        }
    }
}

impl From<PoolError> for DBError {
    fn from(error: PoolError) -> Self {
        Self::PostgresPoolError {
            error: Box::new(error),
            backtrace: Backtrace::capture(),
        }
    }
}

/// Lets a read path parse a stored role with `Role::from_str(..)?` instead of
/// hand-mapping the error at every call site.
impl From<InvalidRole> for DBError {
    fn from(error: InvalidRole) -> Self {
        Self::InvalidRoleString { value: error.0 }
    }
}

impl From<InvalidMembershipOrigin> for DBError {
    fn from(error: InvalidMembershipOrigin) -> Self {
        Self::InvalidMembershipOriginString { value: error.0 }
    }
}

impl From<RefineryError> for DBError {
    fn from(error: RefineryError) -> Self {
        Self::PostgresMigrationError {
            error: Box::new(error),
            backtrace: Backtrace::capture(),
        }
    }
}

#[cfg(feature = "postgresql_embedded")]
impl From<postgresql_embedded::Error> for DBError {
    fn from(error: postgresql_embedded::Error) -> Self {
        Self::PgEmbedError {
            error: Box::new(error),
            backtrace: Backtrace::capture(),
        }
    }
}

impl Display for DBError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DBError::PostgresError { error, .. } => {
                write!(
                    f,
                    "Unexpected Postgres error: '{}'",
                    message_with_cause(&**error)
                )
            }
            DBError::PostgresPoolError { error, .. } => {
                write!(
                    f,
                    "Postgres connection pool error: '{}'",
                    message_with_cause(&**error)
                )
            }
            DBError::PostgresMigrationError { error, .. } => {
                write!(
                    f,
                    "DB schema migration error: '{}'",
                    message_with_cause(&**error)
                )
            }
            #[cfg(feature = "postgresql_embedded")]
            DBError::PgEmbedError { error, .. } => {
                write!(f, "PG-embed error: '{error}'")
            }
            DBError::InvalidProgramStatus { status, .. } => {
                write!(f, "String '{status}' is not a valid program status")
            }
            DBError::InvalidStorageStatus { status, .. } => {
                write!(f, "String '{status}' is not a valid storage status")
            }
            DBError::InvalidJsonData { data, error, .. } => {
                write!(
                    f,
                    "String data:\n{data}\n\n... is not valid JSON due to: {error}"
                )
            }
            DBError::InvalidRuntimeConfig { value, error } => {
                write!(
                    f,
                    "JSON for 'runtime_config' field:\n{value:#}\n\n... is not valid due to: {error}"
                )
            }
            DBError::InvalidProgramConfig { value, error } => {
                write!(
                    f,
                    "JSON for 'program_config' field:\n{value:#}\n\n... is not valid due to: {error}"
                )
            }
            DBError::InvalidProgramInfo { value, error } => {
                write!(
                    f,
                    "JSON for 'program_info' field:\n{value:#}\n\n... is not valid due to: {error}"
                )
            }
            DBError::InvalidDeploymentConfig { value, error } => {
                write!(
                    f,
                    "JSON for 'deployment_config' field:\n{value:#}\n\n... is not valid due to: {error}"
                )
            }
            DBError::InvalidStorageStatusDetails { value, error } => {
                write!(
                    f,
                    "JSON for 'storage_status_details' field:\n{value:#}\n\n... is not valid due to: {error}"
                )
            }
            DBError::InvalidProgramError { value, error } => {
                write!(
                    f,
                    "JSON for 'program_error' field:\n{value:#}\n\n... is not valid due to: {error}"
                )
            }
            DBError::EditRestrictedToClearedStorage { not_allowed } => {
                write!(
                    f,
                    "The following pipeline edits are not allowed while storage is not cleared: {}",
                    not_allowed.join(", ")
                )
            }
            DBError::InvalidErrorResponse { value, error } => {
                write!(
                    f,
                    "JSON for 'deployment_error' field:\n{value:#}\n\n... is not valid due to: {error}"
                )
            }
            DBError::FailedToSerializeRuntimeConfig { error } => {
                write!(
                    f,
                    "Unable to serialize runtime configuration for 'runtime_config' field as JSON due to: {error}"
                )
            }
            DBError::FailedToSerializeProgramConfig { error } => {
                write!(
                    f,
                    "Unable to serialize program configuration for 'program_config' field as JSON due to: {error}"
                )
            }
            DBError::FailedToSerializeProgramError { error } => {
                write!(
                    f,
                    "Unable to serialize program error for 'program_error' field as JSON due to: {error}"
                )
            }
            DBError::FailedToSerializeErrorResponse { error } => {
                write!(
                    f,
                    "Unable to serialize error response for 'deployment_error' field as JSON due to: {error}"
                )
            }
            DBError::UniqueKeyViolation { constraint, .. } => {
                write!(f, "Unique key violation for '{constraint}'")
            }
            DBError::DuplicateKey { .. } => {
                write!(f, "A key with the same hash already exists")
            }
            DBError::MissingMigrations { expected, actual } => {
                write!(
                    f,
                    "Expected database migrations to be applied up to {expected}, but database only has applied migrations up to {actual}"
                )
            }
            DBError::DuplicateName => {
                write!(f, "An entity with this name already exists")
            }
            DBError::EmptyName => {
                write!(f, "Name cannot be be empty")
            }
            DBError::TooLongName {
                name,
                length,
                maximum,
            } => {
                write!(
                    f,
                    "Name '{name}' is longer ({length}) than maximum allowed ({maximum})"
                )
            }
            DBError::NameDoesNotMatchPattern {
                name,
                pattern,
                pattern_description,
            } => {
                write!(
                    f,
                    "Name '{name}' should {pattern_description} (pattern: '{pattern}')"
                )
            }
            DBError::InvalidTag { tag, reason } => {
                write!(f, "Tag '{tag}' is invalid: {reason}")
            }
            DBError::TooManyTags { count, maximum } => {
                write!(
                    f,
                    "Pipeline has more tags ({count}) than the maximum allowed ({maximum})"
                )
            }
            DBError::TooLongDescription { length, maximum } => {
                write!(
                    f,
                    "Description is longer ({length}) than maximum allowed ({maximum})"
                )
            }
            DBError::UnknownTenant { tenant_id } => {
                write!(f, "Unknown tenant id '{tenant_id}'")
            }
            DBError::UnknownTenantName { name } => {
                write!(f, "Unknown tenant '{name}'")
            }
            DBError::TenantNotEmpty {
                tenant_id,
                pipelines,
                api_keys,
                oidc_trusts,
            } => {
                write!(
                    f,
                    "Tenant '{tenant_id}' still holds {pipelines} pipeline(s), {api_keys} API key(s) \
                     and {oidc_trusts} OIDC trust relationship(s); delete those first"
                )
            }
            DBError::UnknownApiKey { name } => {
                write!(f, "Unknown API key '{name}'")
            }
            DBError::InvalidApiKey => {
                write!(f, "Invalid API key")
            }
            DBError::InsufficientPermissions { required, actual } => {
                write!(
                    f,
                    "Insufficient permissions: this action requires the '{required}' role, but the caller has '{actual}'"
                )
            }
            DBError::RoleExceedsCreator { requested, creator } => {
                write!(
                    f,
                    "Cannot grant the '{requested}' role: it exceeds the creator's own '{creator}' role"
                )
            }
            DBError::OwnerAdminNotMintableAsApiKey => {
                write!(
                    f,
                    "The 'owner' and 'admin' roles cannot be issued as an API key; use an OIDC trust relationship or interactive login"
                )
            }
            DBError::OwnerRoleNotAssignable => {
                write!(
                    f,
                    "The 'owner' role is platform-wide: it is set at deploy time and cannot be granted through the API"
                )
            }
            DBError::InvalidRoleString { value } => {
                write!(f, "Invalid role string '{value}' encountered")
            }
            DBError::InvalidMembershipOriginString { value } => {
                write!(f, "Invalid membership origin string '{value}' encountered")
            }
            DBError::UnknownUser { user_id } => {
                write!(f, "Unknown user '{user_id}'")
            }
            DBError::UnknownOidcTrust { name } => {
                write!(f, "Unknown OIDC trust relationship '{name}'")
            }
            DBError::EmptyOidcTrustField { field } => {
                write!(
                    f,
                    "OIDC trust relationship field '{field}' must not be empty"
                )
            }
            DBError::InvalidOidcIssuerUrl { issuer, reason } => {
                write!(
                    f,
                    "OIDC trust issuer '{issuer}' is not a permitted destination: {reason}"
                )
            }
            DBError::AmbiguousOidcTenant => {
                write!(
                    f,
                    "Token matches trust relationships in multiple tenants; \
                     set the Feldera-Tenant header to select one"
                )
            }
            DBError::OidcTenantNotTrusted { tenant } => {
                write!(f, "Token is not trusted in tenant '{tenant}'")
            }
            DBError::AmbiguousTenantMembership => {
                write!(
                    f,
                    "This user belongs to several tenants; set the Feldera-Tenant \
                     header to select one"
                )
            }
            DBError::NotATenantMember { tenant } => {
                write!(f, "Not a member of tenant '{tenant}', or no such tenant")
            }
            DBError::NoTenantMemberships => {
                write!(
                    f,
                    "This user has no tenant memberships. A tenant admin grants \
                     access through the tenant's member management"
                )
            }
            DBError::InvalidOidcToken { reason } => {
                write!(f, "Invalid OIDC token: {reason}")
            }
            DBError::UnauthorizedOidcToken => {
                write!(f, "No OIDC trust relationship matches this token")
            }
            DBError::UnknownPipeline { pipeline_id } => {
                write!(f, "Unknown pipeline id '{pipeline_id}'")
            }
            DBError::UnknownPipelineName { pipeline_name } => {
                write!(f, "Unknown pipeline name '{pipeline_name}'")
            }
            DBError::UpdateRestrictedToStopped => {
                write!(
                    f,
                    "Pipeline can only be updated while stopped. Stop it first by invoking '/stop'."
                )
            }
            DBError::DeploymentRestrictedToRunning => {
                write!(
                    f,
                    "Pipeline 'deployment_config' can only be changed while it is running. Start it with '/start', or change 'runtime_config.resources' while it is stopped."
                )
            }
            DBError::InvalidDeploymentPatch { reason } => {
                write!(f, "Invalid deployment patch: {reason}")
            }
            DBError::ProgramStatusUpdateRestrictedToStopped => {
                write!(f, "Program status can only be updated while stopped.")
            }
            DBError::StagedProgramExists => {
                write!(
                    f,
                    "The pipeline has a staged program, so you cannot change its program directly. Use 'PATCH /v0/pipelines/<name>/staged' to change the staged program, or 'DELETE /v0/pipelines/<name>/staged' to discard it."
                )
            }
            DBError::StagedProgramNotFound => {
                write!(
                    f,
                    "The pipeline has no staged program. Use 'PATCH /v0/pipelines/<name>/staged' to stage a program."
                )
            }
            DBError::StagedProgramVersionMismatch {
                requested_version,
                staged_version,
            } => {
                write!(
                    f,
                    "The staged program has version {staged_version}, but the request names version {requested_version}. The staged program changed after you read it. Get the pipeline again and use the version of its staged program."
                )
            }
            DBError::StagedProgramNotReady { program_status } => {
                write!(
                    f,
                    "The staged program has compilation status {program_status}. Only a staged program with status success can become active. Wait until the compilation finishes. If it failed, correct the program and stage it again."
                )
            }
            DBError::StagedProgramApplyRestrictedToStopped => {
                write!(
                    f,
                    "The staged program can become active only when the pipeline is stopped. If you invoked '/stop', wait until the pipeline is stopped and start it again. Otherwise, stop it first by invoking '/stop'."
                )
            }
            DBError::DeleteRestrictedToFullyStopped => {
                write!(
                    f,
                    "Cannot delete a pipeline which is not fully stopped. Stop the pipeline first fully by invoking the '/stop' endpoint."
                )
            }
            DBError::CannotRenameNonExistingPipeline => {
                write!(
                    f,
                    "The pipeline name in the request body does not match the one provided in the URL path. This is not allowed when no pipeline with the name provided in the URL path exists."
                )
            }
            DBError::OutdatedProgramVersion {
                outdated_version,
                latest_version,
            } => {
                write!(
                    f,
                    "Program version ({outdated_version}) is outdated by latest ({latest_version})"
                )
            }
            DBError::OutdatedPipelineVersion {
                outdated_version,
                latest_version,
            } => {
                write!(
                    f,
                    "Pipeline version ({outdated_version}) is outdated by latest ({latest_version})"
                )
            }
            DBError::StartFailedDueToFailedCompilation { .. } => {
                write!(
                    f,
                    "Not possible to start the pipeline because the program failed to compile"
                )
            }
            DBError::TransitionRequiresCompiledProgram {
                current,
                transition_to,
            } => {
                write!(
                    f,
                    "Transition from '{current:?}' to '{transition_to:?}' requires a successfully compiled program"
                )
            }
            DBError::InvalidProgramStatusTransition {
                current_status,
                new_status,
            } => {
                write!(
                    f,
                    "Cannot transition from program status '{current_status}' to '{new_status}'"
                )
            }
            DBError::InvalidResourcesStatusTransition {
                storage_status,
                current_status,
                new_status,
            } => {
                write!(
                    f,
                    "Cannot transition from deployment resources status '{current_status}' (storage status: '{storage_status}') to '{new_status}'"
                )
            }
            DBError::InvalidResourcesStatusRemain {
                current_status,
                new_status,
            } => {
                write!(
                    f,
                    "Invalid remain as current status '{current_status}' is not equal to '{new_status}'"
                )
            }
            DBError::InvalidResourcesStatusNotRemain {
                current_status,
                new_status,
            } => {
                write!(
                    f,
                    "Invalid not remain as current status '{current_status}' is equal to '{new_status}'"
                )
            }
            DBError::InvalidStorageStatusTransition {
                current_status,
                new_status,
            } => {
                write!(
                    f,
                    "Cannot transition from storage status '{current_status}' to '{new_status}'"
                )
            }
            DBError::StorageStatusImmutableUnlessStopped {
                resources_status,
                resources_desired_status,
                current_status,
                new_status,
            } => {
                write!(
                    f,
                    "Cannot transition storage status from '{current_status}' to '{new_status}' with resources status '{resources_status}' and desired status '{resources_desired_status}'. \
                    Storage status cannot be changed unless the pipeline is fully stopped."
                )
            }
            DBError::IllegalPipelineAction {
                status,
                current_desired_status,
                new_desired_status,
                hint,
            } => {
                write!(
                    f,
                    "Deployment resources status (current: '{status:?}', desired: '{current_desired_status:?}') cannot have desired changed to '{new_desired_status:?}'. {hint}"
                )
            }
            DBError::PauseWhileNotProvisioned => {
                write!(
                    f,
                    "You can only call /pause when the pipeline is not Stopped, Provisioning or Stopping."
                )
            }
            DBError::ResumeWhileNotProvisioned => {
                write!(
                    f,
                    "You can only call /resume when the pipeline is not Stopped, Provisioning or Stopping."
                )
            }
            DBError::InvalidResourcesStatus { value } => {
                write!(f, "Invalid resources status: '{value}'")
            }
            DBError::InvalidResourcesDesiredStatus { value } => {
                write!(f, "Invalid resources desired status: '{value}'")
            }
            DBError::InvalidRuntimeStatus { value } => {
                write!(f, "Invalid runtime status: '{value}'")
            }
            DBError::InvalidRuntimeDesiredStatus { value } => {
                write!(f, "Invalid runtime desired status: '{value}'")
            }
            DBError::InvalidBootstrap { value } => {
                write!(f, "Invalid bootstrap configuration: '{value}'")
            }
            DBError::NoRuntimeStatusWhileProvisioned => {
                write!(
                    f,
                    "Runtime status is not set while the resources status is Provisioned"
                )
            }
            DBError::PreconditionViolation { precondition } => {
                write!(f, "Operation precondition not met: '{precondition}'")
            }
            DBError::TlsConnection { hint, .. } => {
                write!(f, "Unable to setup TLS connection to the database: {hint}")
            }
            DBError::DeleteRestrictedToClearedStorage => {
                write!(
                    f,
                    "Cannot delete pipeline unless its storage is cleared. Clear storage first using `/clear`."
                )
            }
            DBError::CannotStartWithUndismissedError => {
                write!(
                    f,
                    "Cannot process `/start?dismiss_error=false` if the `deployment_error` is set. \
                    You can dismiss the error by calling `/start?dismiss_error=true`, or alternatively \
                    first call `/dismiss_error`, after which `/start?dismiss_error=false` is again possible."
                )
            }
            DBError::CannotStartWhileClearingStorage => {
                write!(
                    f,
                    "Cannot process `/start` if the `storage_status` is `Clearing`. \
                    Wait for the storage to become cleared before trying again."
                )
            }
            DBError::CannotStartWithCompilationError => {
                write!(
                    f,
                    "Cannot process `/start` if the `program_status` is `SqlError`, `RustError` or `SystemError`. \
                    Make changes to fix the error, which will trigger recompilation."
                )
            }
            DBError::DismissErrorRestrictedToFullyStopped => {
                write!(
                    f,
                    "The pipeline must have both status `Stopped` and desired status `Stopped` to dismiss the `deployment_error` if it is set."
                )
            }
            DBError::InitialImmutableUnlessStopped => {
                write!(
                    f,
                    "Initial desired runtime status cannot be changed unless the pipeline is desired to become Stopped."
                )
            }
            DBError::BootstrapPolicyImmutableUnlessStopped => {
                write!(
                    f,
                    "Bootstrap policy cannot be changed unless the pipeline is desired to become Stopped."
                )
            }
            DBError::InitialStandbyNotAllowed => {
                write!(
                    f,
                    "Initial desired runtime status can only be set to Standby if: \
                    (1) `runtime_config.storage.backend.name` is set to `file`, and \
                    (2) `runtime_config.storage.backend.config.sync` is configured."
                )
            }
            DBError::InvalidMonitorStatus { value } => {
                write!(f, "Invalid monitor status: '{value}'")
            }
            DBError::UnknownClusterMonitorEvent { event_id } => {
                write!(
                    f,
                    "Cluster monitor event with identifier '{event_id}' does not exist -- it might have been deleted as monitor events are only retained for {}h and at most {}",
                    MONITOR_RETENTION_HOURS, MONITOR_RETENTION_NUM
                )
            }
            DBError::NoClusterMonitorEventsAvailable => {
                write!(f, "There are not yet any cluster monitor events recorded")
            }
            DBError::UnnecessaryResourcesStatusTransition {
                current_status,
                new_status,
                current_desired_status,
            } => {
                write!(
                    f,
                    "Unnecessary to transition from deployment resources status '{current_status}' to '{new_status}' given desired status is '{current_desired_status}'"
                )
            }
            DBError::UnknownPipelineMonitorEvent { event_id } => {
                write!(
                    f,
                    "Pipeline monitor event with identifier '{event_id}' does not exist -- it might have been deleted as only a limited number of events are retained"
                )
            }
            DBError::NoPipelineMonitorEventsAvailable => {
                write!(f, "There are not yet any pipeline monitor events recorded")
            }
            DBError::LockTookTooLong => {
                write!(
                    f,
                    "The lock required for this operation took too long to acquire. Try this operation again later."
                )
            }
            DBError::DeadlockDetected => {
                write!(
                    f,
                    "A deadlock was detected while performing the operation. Try this operation again later. Please also file a bug report, as this error should not happen."
                )
            }
        }
    }
}

impl DetailedError for DBError {
    fn error_code(&self) -> Cow<'static, str> {
        match self {
            Self::PostgresError { .. } => Cow::from("PostgresError"),
            Self::PostgresPoolError { .. } => Cow::from("PostgresPoolError"),
            Self::PostgresMigrationError { .. } => Cow::from("PostgresMigrationError"),
            #[cfg(feature = "postgresql_embedded")]
            Self::PgEmbedError { .. } => Cow::from("PgEmbedError"),
            Self::InvalidProgramStatus { .. } => Cow::from("InvalidProgramStatus"),
            Self::InvalidStorageStatus { .. } => Cow::from("InvalidStorageStatus"),
            Self::InvalidJsonData { .. } => Cow::from("InvalidJsonData"),
            Self::InvalidRuntimeConfig { .. } => Cow::from("InvalidRuntimeConfig"),
            Self::InvalidProgramConfig { .. } => Cow::from("InvalidProgramConfig"),
            Self::InvalidProgramInfo { .. } => Cow::from("InvalidProgramInfo"),
            Self::InvalidDeploymentConfig { .. } => Cow::from("InvalidDeploymentConfig"),
            Self::InvalidStorageStatusDetails { .. } => Cow::from("InvalidStorageStatusDetails"),
            Self::InvalidProgramError { .. } => Cow::from("InvalidProgramError"),
            Self::EditRestrictedToClearedStorage { .. } => {
                Cow::from("EditRestrictedToClearedStorage")
            }
            Self::InvalidErrorResponse { .. } => Cow::from("InvalidErrorResponse"),
            Self::FailedToSerializeRuntimeConfig { .. } => {
                Cow::from("FailedToSerializeRuntimeConfig")
            }
            Self::FailedToSerializeProgramConfig { .. } => {
                Cow::from("FailedToSerializeProgramConfig")
            }
            Self::FailedToSerializeProgramError { .. } => {
                Cow::from("FailedToSerializeProgramError")
            }
            Self::FailedToSerializeErrorResponse { .. } => {
                Cow::from("FailedToSerializeErrorResponse")
            }
            Self::UniqueKeyViolation { .. } => Cow::from("UniqueKeyViolation"),
            Self::DuplicateKey { .. } => Cow::from("DuplicateKey"),
            Self::MissingMigrations { .. } => Cow::from("MissingMigrations"),
            Self::DuplicateName => Cow::from("DuplicateName"),
            Self::EmptyName => Cow::from("EmptyName"),
            Self::TooLongName { .. } => Cow::from("TooLongName"),
            Self::NameDoesNotMatchPattern { .. } => Cow::from("NameDoesNotMatchPattern"),
            Self::InvalidTag { .. } => Cow::from("InvalidTag"),
            Self::TooManyTags { .. } => Cow::from("TooManyTags"),
            Self::TooLongDescription { .. } => Cow::from("TooLongDescription"),
            Self::UnknownTenant { .. } => Cow::from("UnknownTenant"),
            Self::UnknownTenantName { .. } => Cow::from("UnknownTenantName"),
            Self::TenantNotEmpty { .. } => Cow::from("TenantNotEmpty"),
            Self::UnknownApiKey { .. } => Cow::from("UnknownApiKey"),
            Self::InvalidApiKey => Cow::from("InvalidApiKey"),
            Self::InsufficientPermissions { .. } => Cow::from("InsufficientPermissions"),
            Self::RoleExceedsCreator { .. } => Cow::from("RoleExceedsCreator"),
            Self::OwnerAdminNotMintableAsApiKey => Cow::from("OwnerAdminNotMintableAsApiKey"),
            Self::OwnerRoleNotAssignable => Cow::from("OwnerRoleNotAssignable"),
            Self::InvalidRoleString { .. } => Cow::from("InvalidRoleString"),
            Self::InvalidMembershipOriginString { .. } => {
                Cow::from("InvalidMembershipOriginString")
            }
            Self::UnknownUser { .. } => Cow::from("UnknownUser"),
            Self::UnknownOidcTrust { .. } => Cow::from("UnknownOidcTrust"),
            Self::EmptyOidcTrustField { .. } => Cow::from("EmptyOidcTrustField"),
            Self::InvalidOidcIssuerUrl { .. } => Cow::from("InvalidOidcIssuerUrl"),
            Self::AmbiguousOidcTenant => Cow::from("AmbiguousOidcTenant"),
            Self::OidcTenantNotTrusted { .. } => Cow::from("OidcTenantNotTrusted"),
            Self::AmbiguousTenantMembership => Cow::from("AmbiguousTenantMembership"),
            Self::NotATenantMember { .. } => Cow::from("NotATenantMember"),
            Self::NoTenantMemberships => Cow::from("NoTenantMemberships"),
            Self::InvalidOidcToken { .. } => Cow::from("InvalidOidcToken"),
            Self::UnauthorizedOidcToken => Cow::from("UnauthorizedOidcToken"),
            Self::UnknownPipeline { .. } => Cow::from("UnknownPipeline"),
            Self::UnknownPipelineName { .. } => Cow::from("UnknownPipelineName"),
            Self::UpdateRestrictedToStopped { .. } => Cow::from("UpdateRestrictedToStopped"),
            Self::DeploymentRestrictedToRunning => Cow::from("DeploymentRestrictedToRunning"),
            Self::InvalidDeploymentPatch { .. } => Cow::from("InvalidDeploymentPatch"),
            Self::ProgramStatusUpdateRestrictedToStopped { .. } => {
                Cow::from("ProgramStatusUpdateRestrictedToStopped")
            }
            Self::StagedProgramExists => Cow::from("StagedProgramExists"),
            Self::StagedProgramNotFound => Cow::from("StagedProgramNotFound"),
            Self::StagedProgramVersionMismatch { .. } => Cow::from("StagedProgramVersionMismatch"),
            Self::StagedProgramNotReady { .. } => Cow::from("StagedProgramNotReady"),
            Self::StagedProgramApplyRestrictedToStopped => {
                Cow::from("StagedProgramApplyRestrictedToStopped")
            }
            Self::DeleteRestrictedToFullyStopped { .. } => {
                Cow::from("DeleteRestrictedToFullyStopped")
            }
            Self::CannotRenameNonExistingPipeline { .. } => {
                Cow::from("CannotRenameNonExistingPipeline")
            }
            Self::OutdatedProgramVersion { .. } => Cow::from("OutdatedProgramVersion"),
            Self::OutdatedPipelineVersion { .. } => Cow::from("OutdatedPipelineVersion"),
            Self::StartFailedDueToFailedCompilation { .. } => {
                Cow::from("StartFailedDueToFailedCompilation")
            }
            Self::TransitionRequiresCompiledProgram { .. } => {
                Cow::from("TransitionRequiresCompiledProgram")
            }
            Self::InvalidProgramStatusTransition { .. } => {
                Cow::from("InvalidProgramStatusTransition")
            }
            Self::InvalidResourcesStatusTransition { .. } => {
                Cow::from("InvalidResourcesStatusTransition")
            }
            Self::InvalidResourcesStatusRemain { .. } => Cow::from("InvalidResourcesStatusRemain"),
            Self::InvalidResourcesStatusNotRemain { .. } => {
                Cow::from("InvalidResourcesStatusNotRemain")
            }
            Self::InvalidStorageStatusTransition { .. } => {
                Cow::from("InvalidStorageStatusTransition")
            }
            Self::StorageStatusImmutableUnlessStopped { .. } => {
                Cow::from("StorageStatusImmutableUnlessStopped")
            }
            Self::IllegalPipelineAction { .. } => Cow::from("IllegalPipelineAction"),
            Self::TlsConnection { .. } => Cow::from("TlsConnection"),
            Self::DeleteRestrictedToClearedStorage => Cow::from("DeleteRestrictedToClearedStorage"),
            Self::PauseWhileNotProvisioned => Cow::from("PauseWhileNotProvisioned"),
            Self::InvalidResourcesStatus { .. } => Cow::from("InvalidResourcesStatus"),
            Self::InvalidResourcesDesiredStatus { .. } => {
                Cow::from("InvalidResourcesDesiredStatus")
            }
            Self::InvalidRuntimeStatus { .. } => Cow::from("InvalidRuntimeStatus"),
            Self::InvalidRuntimeDesiredStatus { .. } => Cow::from("InvalidRuntimeDesiredStatus"),
            Self::InvalidBootstrap { .. } => Cow::from("InvalidBootstrap"),
            Self::NoRuntimeStatusWhileProvisioned => Cow::from("NoRuntimeStatusWhileProvisioned"),
            Self::PreconditionViolation { .. } => Cow::from("PreconditionViolation"),
            Self::ResumeWhileNotProvisioned => Cow::from("ResumeWhileNotProvisioned"),
            Self::CannotStartWithUndismissedError => Cow::from("CannotStartWithUndismissedError"),
            Self::CannotStartWhileClearingStorage => Cow::from("CannotStartWhileClearingStorage"),
            Self::CannotStartWithCompilationError => Cow::from("CannotStartWithCompilationError"),
            Self::DismissErrorRestrictedToFullyStopped => {
                Cow::from("DismissErrorRestrictedToFullyStopped")
            }
            Self::InitialImmutableUnlessStopped => Cow::from("InitialImmutableUnlessStopped"),
            Self::BootstrapPolicyImmutableUnlessStopped => {
                Cow::from("BootstrapPolicyImmutableUnlessStopped")
            }
            Self::InitialStandbyNotAllowed => Cow::from("InitialStandbyNotAllowed"),
            Self::InvalidMonitorStatus { .. } => Cow::from("InvalidMonitorStatus"),
            Self::UnknownClusterMonitorEvent { .. } => Cow::from("UnknownClusterMonitorEvent"),
            Self::NoClusterMonitorEventsAvailable => Cow::from("NoClusterMonitorEventsAvailable"),
            Self::UnnecessaryResourcesStatusTransition { .. } => {
                Cow::from("UnnecessaryResourcesStatusTransition")
            }
            Self::UnknownPipelineMonitorEvent { .. } => Cow::from("UnknownPipelineMonitorEvent"),
            Self::NoPipelineMonitorEventsAvailable => Cow::from("NoPipelineMonitorEventsAvailable"),
            Self::LockTookTooLong => Cow::from("LockTookTooLong"),
            Self::DeadlockDetected => Cow::from("DeadlockDetected"),
        }
    }

    /// A stored JSON column that does not parse is printed in full by
    /// [`Display`]. The `deployment_error` column holds the error of a pipeline,
    /// which can quote values of the data, so the log does not get the column.
    fn log_message(&self) -> String {
        match self {
            // The text of the JSON error can quote the column too.
            DBError::InvalidJsonData { .. } => "String data is not valid JSON (the data and the \
                 error text are not in the log: they can hold pipeline data)"
                .to_string(),
            DBError::InvalidErrorResponse { .. } => "JSON for 'deployment_error' field is not \
                 valid (the field and the error text are not in the log: they can hold pipeline \
                 data)"
                .to_string(),
            _ => self.to_string(),
        }
    }
}

impl StdError for DBError {}

impl ResponseError for DBError {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::PostgresError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::PostgresPoolError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::PostgresMigrationError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            #[cfg(feature = "postgresql_embedded")]
            Self::PgEmbedError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidProgramStatus { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidStorageStatus { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidJsonData { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidRuntimeConfig { .. } => StatusCode::BAD_REQUEST,
            Self::InvalidProgramConfig { .. } => StatusCode::BAD_REQUEST,
            Self::InvalidProgramInfo { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidDeploymentConfig { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidStorageStatusDetails { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidProgramError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::EditRestrictedToClearedStorage { .. } => StatusCode::BAD_REQUEST,
            Self::InvalidErrorResponse { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::FailedToSerializeRuntimeConfig { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::FailedToSerializeProgramConfig { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::FailedToSerializeProgramError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::FailedToSerializeErrorResponse { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::UniqueKeyViolation { .. } => StatusCode::INTERNAL_SERVER_ERROR, // UUID conflict
            Self::DuplicateKey { .. } => StatusCode::INTERNAL_SERVER_ERROR, // This error should never bubble up till here
            Self::MissingMigrations { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::DuplicateName => StatusCode::CONFLICT,
            Self::EmptyName => StatusCode::BAD_REQUEST,
            Self::TooLongName { .. } => StatusCode::BAD_REQUEST,
            Self::NameDoesNotMatchPattern { .. } => StatusCode::BAD_REQUEST,
            Self::InvalidTag { .. } => StatusCode::BAD_REQUEST,
            Self::TooManyTags { .. } => StatusCode::BAD_REQUEST,
            Self::TooLongDescription { .. } => StatusCode::BAD_REQUEST,
            Self::UnknownTenant { .. } => StatusCode::NOT_FOUND,
            Self::UnknownTenantName { .. } => StatusCode::NOT_FOUND,
            Self::TenantNotEmpty { .. } => StatusCode::CONFLICT,
            Self::UnknownApiKey { .. } => StatusCode::NOT_FOUND,
            Self::InvalidApiKey => StatusCode::UNAUTHORIZED,
            Self::InsufficientPermissions { .. } => StatusCode::FORBIDDEN,
            Self::RoleExceedsCreator { .. } => StatusCode::FORBIDDEN,
            Self::OwnerAdminNotMintableAsApiKey => StatusCode::FORBIDDEN,
            Self::OwnerRoleNotAssignable => StatusCode::FORBIDDEN,
            Self::InvalidRoleString { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidMembershipOriginString { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::UnknownUser { .. } => StatusCode::NOT_FOUND,
            Self::UnknownOidcTrust { .. } => StatusCode::NOT_FOUND,
            Self::EmptyOidcTrustField { .. } => StatusCode::BAD_REQUEST,
            Self::InvalidOidcIssuerUrl { .. } => StatusCode::BAD_REQUEST,
            Self::AmbiguousOidcTenant => StatusCode::BAD_REQUEST,
            Self::OidcTenantNotTrusted { .. } => StatusCode::FORBIDDEN,
            Self::AmbiguousTenantMembership => StatusCode::BAD_REQUEST,
            Self::NotATenantMember { .. } => StatusCode::FORBIDDEN,
            Self::NoTenantMemberships => StatusCode::FORBIDDEN,
            Self::InvalidOidcToken { .. } => StatusCode::UNAUTHORIZED,
            Self::UnauthorizedOidcToken => StatusCode::UNAUTHORIZED,
            Self::UnknownPipeline { .. } => StatusCode::NOT_FOUND,
            Self::UnknownPipelineName { .. } => StatusCode::NOT_FOUND,
            Self::UpdateRestrictedToStopped { .. } => StatusCode::BAD_REQUEST,
            Self::DeploymentRestrictedToRunning => StatusCode::BAD_REQUEST,
            Self::InvalidDeploymentPatch { .. } => StatusCode::BAD_REQUEST,
            Self::ProgramStatusUpdateRestrictedToStopped { .. } => StatusCode::BAD_REQUEST,
            Self::StagedProgramExists => StatusCode::BAD_REQUEST,
            Self::StagedProgramNotFound => StatusCode::NOT_FOUND,
            Self::StagedProgramVersionMismatch { .. } => StatusCode::CONFLICT,
            Self::StagedProgramNotReady { .. } => StatusCode::BAD_REQUEST,
            Self::StagedProgramApplyRestrictedToStopped => StatusCode::BAD_REQUEST,
            Self::DeleteRestrictedToFullyStopped { .. } => StatusCode::BAD_REQUEST,
            Self::CannotRenameNonExistingPipeline { .. } => StatusCode::BAD_REQUEST,
            Self::OutdatedProgramVersion { .. } => StatusCode::CONFLICT,
            Self::OutdatedPipelineVersion { .. } => StatusCode::CONFLICT,
            Self::StartFailedDueToFailedCompilation { .. } => StatusCode::BAD_REQUEST,
            Self::TransitionRequiresCompiledProgram { .. } => StatusCode::INTERNAL_SERVER_ERROR, // Runner error
            Self::InvalidProgramStatusTransition { .. } => StatusCode::INTERNAL_SERVER_ERROR, // Compiler error
            Self::InvalidResourcesStatusTransition { .. } => StatusCode::INTERNAL_SERVER_ERROR, // Runner error
            Self::InvalidResourcesStatusRemain { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidResourcesStatusNotRemain { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::StorageStatusImmutableUnlessStopped { .. } => StatusCode::BAD_REQUEST,
            Self::IllegalPipelineAction { .. } => StatusCode::BAD_REQUEST, // User trying to set a deployment desired status which cannot be performed currently
            Self::TlsConnection { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::DeleteRestrictedToClearedStorage => StatusCode::BAD_REQUEST,
            Self::InvalidStorageStatusTransition { .. } => StatusCode::BAD_REQUEST,
            Self::PauseWhileNotProvisioned => StatusCode::BAD_REQUEST,
            Self::ResumeWhileNotProvisioned => StatusCode::BAD_REQUEST,
            Self::InvalidResourcesStatus { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidResourcesDesiredStatus { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidRuntimeStatus { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidRuntimeDesiredStatus { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InvalidBootstrap { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::NoRuntimeStatusWhileProvisioned => StatusCode::INTERNAL_SERVER_ERROR,
            Self::PreconditionViolation { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::CannotStartWithUndismissedError => StatusCode::BAD_REQUEST,
            Self::CannotStartWhileClearingStorage => StatusCode::BAD_REQUEST,
            Self::CannotStartWithCompilationError => StatusCode::BAD_REQUEST,
            Self::DismissErrorRestrictedToFullyStopped => StatusCode::BAD_REQUEST,
            Self::InitialImmutableUnlessStopped => StatusCode::BAD_REQUEST,
            Self::BootstrapPolicyImmutableUnlessStopped => StatusCode::BAD_REQUEST,
            Self::InitialStandbyNotAllowed => StatusCode::BAD_REQUEST,
            Self::InvalidMonitorStatus { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::UnknownClusterMonitorEvent { .. } => StatusCode::NOT_FOUND,
            Self::NoClusterMonitorEventsAvailable => StatusCode::NOT_FOUND,
            Self::UnnecessaryResourcesStatusTransition { .. } => StatusCode::BAD_REQUEST,
            Self::UnknownPipelineMonitorEvent { .. } => StatusCode::NOT_FOUND,
            Self::NoPipelineMonitorEventsAvailable => StatusCode::NOT_FOUND,
            Self::LockTookTooLong => StatusCode::SERVICE_UNAVAILABLE,
            Self::DeadlockDetected => StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    fn error_response(&self) -> HttpResponse<BoxBody> {
        crate::error::json_error_response(self)
    }
}

impl From<DBError> for ErrorResponse {
    fn from(val: DBError) -> Self {
        ErrorResponse::from_error_nolog(&val)
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use crate::db::error::{DBError, message_with_cause};
    use crate::error::ManagerError;
    use std::error::Error as StdError;
    use std::fmt;

    /// Error with a `Display` and a source, both of which the test dictates.
    #[derive(Debug)]
    struct Layer {
        message: String,
        cause: Option<Box<Layer>>,
    }

    impl Layer {
        fn new(message: &str, cause: Option<Layer>) -> Self {
            Self {
                message: message.to_string(),
                cause: cause.map(Box::new),
            }
        }
    }

    impl fmt::Display for Layer {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(&self.message)
        }
    }

    impl StdError for Layer {
        fn source(&self) -> Option<&(dyn StdError + 'static)> {
            self.cause.as_deref().map(|cause| cause as &dyn StdError)
        }
    }

    #[test]
    fn the_innermost_cause_is_reported() {
        // The shape a refused connection arrives in: each wrapper displays the
        // error it got, except the innermost one, which nobody displays.
        let innermost = Layer::new("FATAL: unsupported startup parameter", None);
        let middle = Layer::new("db error", Some(innermost));
        let outer = Layer::new(
            "Error occurred while creating a new object: db error",
            Some(middle),
        );
        assert_eq!(
            message_with_cause(&outer),
            "Error occurred while creating a new object: db error: \
             FATAL: unsupported startup parameter"
        );
    }

    #[test]
    fn a_cause_already_displayed_is_reported_once() {
        // A wrapper whose innermost cause is the error it already displays.
        let cause = Layer::new("db error", None);
        let outer = Layer::new(
            "Error occurred while creating a new object: db error",
            Some(cause),
        );
        assert_eq!(
            message_with_cause(&outer),
            "Error occurred while creating a new object: db error"
        );
    }

    #[test]
    fn an_error_without_causes_is_unchanged() {
        assert_eq!(message_with_cause(&Layer::new("alone", None)), "alone");
    }

    #[test]
    fn invalid_bootstrap_error_serialization() {
        for db_error in [
            DBError::InvalidResourcesStatus {
                value: "abc".to_string(),
            },
            DBError::InvalidResourcesDesiredStatus {
                value: "abc".to_string(),
            },
            DBError::InvalidRuntimeStatus {
                value: "abc".to_string(),
            },
            DBError::InvalidRuntimeDesiredStatus {
                value: "abc".to_string(),
            },
            DBError::InvalidBootstrap {
                value: "abc".to_string(),
            },
            DBError::PreconditionViolation {
                precondition: "abc".to_string(),
            },
            DBError::InvalidMonitorStatus {
                value: "abc".to_string(),
            },
        ] {
            serde_json::to_string_pretty(&ManagerError::DBError { db_error }).unwrap();
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod log_message_test {
    use super::DBError;
    use feldera_types::error::DetailedError;

    /// The stored error of a pipeline can quote values of the data. A stored
    /// value that does not parse is not in the log text.
    #[test]
    fn a_stored_deployment_error_is_not_in_the_log() {
        let error = DBError::InvalidErrorResponse {
            value: serde_json::json!({"message": "Cannot convert 'record-2136' to INTEGER"}),
            error: "missing field `error_code`".to_string(),
        };
        assert!(error.to_string().contains("record-2136"));
        let text = error.log_message();
        assert!(!text.contains("record-2136"), "{text}");
        assert!(text.contains("deployment_error"), "{text}");

        let error = DBError::InvalidJsonData {
            data: "{\"k\": \"record-2136\"".to_string(),
            error: "EOF while parsing".to_string(),
        };
        assert!(!error.log_message().contains("record-2136"));
    }
}
