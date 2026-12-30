use crate::api::error::ApiError;
use crate::api::examples;
use crate::api::main::ServerState;
#[cfg(not(feature = "feldera-enterprise"))]
use crate::common_error::CommonError;
use crate::compiler::{ProgramValidationRequest, ValidateProgramResponse};
use crate::config::CommonConfig;
use crate::db::error::DBError;
use crate::db::operations::pipeline_parsing::LARGE_PROGRAM_INFO_FIELDS;
use crate::db::storage::Storage;
use crate::db::types::combined_status::{CombinedDesiredStatus, CombinedStatus, combine_since};
use crate::db::types::deployment::{
    DynamicConfig, check_unchanged_deployment_config, deployment_config_view,
    parse_deployment_config_patch,
};
use crate::db::types::pipeline::{
    ClientMetadata, ExtendedPipelineDescr, ExtendedPipelineDescrMonitoring, PatchClientMetadata,
    PipelineDescr, PipelineId, StagedProgram, StagedProgramStatus,
};
use crate::db::types::program::{
    ProgramConfig, ProgramError, ProgramInfo, ProgramStatus, RuntimeSelector, has_rust_udfs,
};
use crate::db::types::resources_status::{ResourcesDesiredStatus, ResourcesStatus};
use crate::db::types::storage::StorageStatus;
use crate::db::types::tenant::TenantId;
use crate::db::types::utils::ValidationError;
use crate::db::types::version::Version;
use crate::error::ManagerError;
use crate::has_unstable_feature;
use crate::runner::pipeline_logs::LogsQuery;
#[cfg(feature = "feldera-enterprise")]
use actix_web::http::Method;
use actix_web::{
    HttpResponse, delete, get,
    http::header::{CacheControl, CacheDirective},
    patch, post, put,
    web::{self, Data as WebData, ReqData},
};
use feldera_types::adapter_stats::PipelineStatsErrorsResponse;
use feldera_types::config::{
    InputEndpointConfig, OutputEndpointConfig, PipelineConfigProgramInfo, ResourceConfig,
    RuntimeConfig,
};
#[allow(unused_imports)] // Used by the OpenAPI annotation.
use feldera_types::deployment::PipelineDeployment;
use feldera_types::error::ErrorResponse;
use feldera_types::pipeline_diff::{PipelineDiff, compute_pipeline_diff};
use feldera_types::program_schema::ProgramSchema;
use feldera_types::runtime_status::{
    BootstrapConfig, BootstrapPolicy, ConnectorStats, RuntimeDesiredStatus, RuntimeStatus,
    RuntimeStatusDetails, StorageStatusDetails,
};
use futures_util::future::join_all;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::time::Duration;
use tracing::{debug, error, info};
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

pub mod pipeline_events;

/// Program information is the result of the SQL compilation.
#[derive(Deserialize, Serialize, ToSchema, Eq, PartialEq, Debug, Clone)]
pub struct PartialProgramInfo {
    /// Schema of the compiled SQL.
    pub schema: ProgramSchema,

    /// Generated user defined function (UDF) stubs Rust code: stubs.rs
    pub udf_stubs: String,

    /// Input connectors derived from the schema.
    pub input_connectors: BTreeMap<Cow<'static, str>, InputEndpointConfig>,

    /// Output connectors derived from the schema.
    pub output_connectors: BTreeMap<Cow<'static, str>, OutputEndpointConfig>,
}

/// Removes the fields of `program_info` that are too large to return on every read
/// of a pipeline: the generated Rust, the dataflow graph, and the circuit IR. Each
/// runs to several MiB, and a pipeline is read often enough that carrying them costs
/// real bandwidth and CPU.
///
/// Dropping them here does not withhold them from the pipeline: the runner fetches
/// the program info artifact from the compiler and takes the circuit IR from there,
/// and the dataflow graph is served on demand by `/pipelines/{name}/dataflow_graph`.
fn remove_large_fields_from_program_info(
    mut program_info: Option<serde_json::Value>,
) -> Option<serde_json::Value> {
    if let Some(serde_json::Value::Object(m)) = &mut program_info {
        for field in LARGE_PROGRAM_INFO_FIELDS {
            let _ = m.shift_remove(field);
        }
    }
    program_info
}

/// A program that replaces the active program at the next start. It compiles while the pipeline
/// continues to run the active program. The code, configuration and error fields are present
/// only if the request selects all pipeline fields.
#[derive(Serialize, ToSchema, Eq, PartialEq, Debug, Clone)]
pub struct StagedProgramInfo {
    pub platform_version: String,
    /// Give this version as `staged_program_version` to `/start` to make this program active.
    pub program_version: Version,
    pub program_status: ProgramStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub program_status_since: Timestamp,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub program_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub udf_rust: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub udf_toml: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<ProgramConfig>)]
    pub program_config: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub program_error: Option<ProgramError>,
}

impl StagedProgramInfo {
    fn all(staged: &StagedProgram) -> Self {
        StagedProgramInfo {
            program_code: Some(staged.program_code.clone()),
            udf_rust: Some(staged.udf_rust.clone()),
            udf_toml: Some(staged.udf_toml.clone()),
            program_config: Some(staged.program_config.clone()),
            program_error: Some(staged.program_error.clone()),
            ..Self::status(&staged.status())
        }
    }

    fn status(staged: &StagedProgramStatus) -> Self {
        StagedProgramInfo {
            platform_version: staged.platform_version.clone(),
            program_version: staged.program_version,
            program_status: staged.program_status,
            program_status_since: staged.program_status_since,
            program_code: None,
            udf_rust: None,
            udf_toml: None,
            program_config: None,
            program_error: None,
        }
    }
}

/// Pipeline information.
/// It both includes fields which are user-provided and system-generated.
#[derive(Serialize, ToSchema, PartialEq, Debug, Clone)]
pub struct PipelineInfo {
    pub id: PipelineId,
    pub name: String,
    /// Client-generated data (description, tags, ...). Each field is always
    /// present on the wire: an unset description is `""` and unset tags `[]`.
    #[serde(flatten)]
    pub client_metadata: ClientMetadata,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub created_at: Timestamp,
    pub version: Version,
    pub platform_version: String,
    pub runtime_config: RuntimeConfig,
    /// The CPU, memory, storage, and volume attributes class of the pipeline's current or last
    /// deployment, or `null` before its first start. Can differ from `runtime_config` after a `PATCH` of
    /// `deployment_config`.
    pub deployment_config: Option<DynamicConfig>,
    pub program_code: String,
    pub udf_rust: String,
    pub udf_toml: String,
    pub program_config: ProgramConfig,
    pub program_version: Version,
    pub program_status: ProgramStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub program_status_since: Timestamp,
    pub program_error: ProgramError,
    pub program_info: Option<PartialProgramInfo>,
    pub deployment_error: Option<ErrorResponse>,
    pub refresh_version: Version,
    pub storage_status: StorageStatus,
    pub storage_status_details: Option<StorageStatusDetails>,
    pub deployment_id: Option<Uuid>,
    pub deployment_initial: Option<RuntimeDesiredStatus>,
    pub deployment_status: CombinedStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub deployment_status_since: Timestamp,
    pub deployment_desired_status: CombinedDesiredStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub deployment_desired_status_since: Timestamp,
    pub deployment_resources_status: ResourcesStatus,
    pub deployment_resources_status_details: Option<serde_json::Value>,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub deployment_resources_status_since: Timestamp,
    pub deployment_resources_desired_status: ResourcesDesiredStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub deployment_resources_desired_status_since: Timestamp,
    pub deployment_runtime_status: Option<RuntimeStatus>,
    pub deployment_runtime_status_details: Option<RuntimeStatusDetails>,
    #[serde(with = "feldera_datetime::rfc3339::option")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub deployment_runtime_status_since: Option<Timestamp>,
    pub deployment_runtime_desired_status: Option<RuntimeDesiredStatus>,
    #[serde(with = "feldera_datetime::rfc3339::option")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub deployment_runtime_desired_status_since: Option<Timestamp>,
    /// The staged program that replaces the active program at the next start. It is absent if no
    /// program is staged.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub staged_program: Option<StagedProgramInfo>,
}

/// Pipeline information (internal).
///
/// This is the struct that is actually serialized when a response body type
/// is [`PipelineInfo`] according to the OpenAPI specification.
/// The difference are the types of `runtime_config`, `program_config`,
/// `program_info`, `storage_status_details` and `deployment_runtime_status_details` fields,
/// which are JSON values rather than their actual ones.
/// This ensures that even when a backward incompatible change occurred for
/// any of these fields, the API still works (i.e., able to serialize them in
/// order to return pipeline(s)).
#[derive(Serialize, Eq, PartialEq, Debug, Clone)]
pub struct PipelineInfoInternal {
    pub id: PipelineId,
    pub name: String,
    #[serde(flatten)]
    pub client_metadata: ClientMetadata,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub created_at: Timestamp,
    pub version: Version,
    pub platform_version: String,
    pub runtime_config: serde_json::Value,
    pub deployment_config: Option<serde_json::Value>,
    pub program_code: String,
    pub udf_rust: String,
    pub udf_toml: String,
    pub program_config: serde_json::Value,
    pub program_version: Version,
    pub program_status: ProgramStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub program_status_since: Timestamp,
    pub program_error: ProgramError,
    pub program_info: Option<serde_json::Value>,
    pub deployment_error: Option<ErrorResponse>,
    pub refresh_version: Version,
    pub storage_status: StorageStatus,
    pub storage_status_details: Option<serde_json::Value>,
    pub deployment_id: Option<Uuid>,
    pub deployment_initial: Option<RuntimeDesiredStatus>,
    pub deployment_status: CombinedStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub deployment_status_since: Timestamp,
    pub deployment_desired_status: CombinedDesiredStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub deployment_desired_status_since: Timestamp,
    pub deployment_resources_status: ResourcesStatus,
    pub deployment_resources_status_details: Option<serde_json::Value>,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub deployment_resources_status_since: Timestamp,
    pub deployment_resources_desired_status: ResourcesDesiredStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub deployment_resources_desired_status_since: Timestamp,
    pub deployment_runtime_status: Option<RuntimeStatus>,
    pub deployment_runtime_status_details: Option<serde_json::Value>,
    #[serde(with = "feldera_datetime::rfc3339::option")]
    pub deployment_runtime_status_since: Option<Timestamp>,
    pub deployment_runtime_desired_status: Option<RuntimeDesiredStatus>,
    #[serde(with = "feldera_datetime::rfc3339::option")]
    pub deployment_runtime_desired_status_since: Option<Timestamp>,
    /// The staged program that replaces the active program at the next start. It is absent if no
    /// program is staged.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub staged_program: Option<StagedProgramInfo>,
}

impl PipelineInfoInternal {
    pub(crate) fn new(extended_pipeline: ExtendedPipelineDescr) -> Self {
        let client_metadata = extended_pipeline.client_metadata();
        PipelineInfoInternal {
            id: extended_pipeline.id,
            name: extended_pipeline.name,
            client_metadata,
            created_at: extended_pipeline.created_at,
            version: extended_pipeline.version,
            platform_version: extended_pipeline.platform_version,
            runtime_config: extended_pipeline.runtime_config,
            deployment_config: extended_pipeline
                .deployment_config
                .as_ref()
                .map(deployment_config_view),
            program_code: extended_pipeline.program_code,
            udf_rust: extended_pipeline.udf_rust,
            udf_toml: extended_pipeline.udf_toml,
            program_config: extended_pipeline.program_config,
            program_version: extended_pipeline.program_version,
            program_status: extended_pipeline.program_status,
            program_status_since: extended_pipeline.program_status_since,
            program_error: extended_pipeline.program_error,
            program_info: remove_large_fields_from_program_info(extended_pipeline.program_info),
            deployment_error: extended_pipeline.deployment_error,
            refresh_version: extended_pipeline.refresh_version,
            storage_status: extended_pipeline.storage_status,
            storage_status_details: extended_pipeline.storage_status_details,
            deployment_id: extended_pipeline.deployment_id,
            deployment_initial: extended_pipeline.deployment_initial,
            deployment_status: CombinedStatus::new(
                extended_pipeline.deployment_resources_status,
                extended_pipeline.deployment_runtime_status,
            ),
            deployment_status_since: combine_since(
                extended_pipeline.deployment_resources_status_since,
                extended_pipeline.deployment_runtime_status_since,
            ),
            deployment_desired_status: CombinedDesiredStatus::new(
                extended_pipeline.deployment_resources_desired_status,
                extended_pipeline.deployment_initial,
                extended_pipeline.deployment_runtime_desired_status,
            ),
            deployment_desired_status_since: combine_since(
                extended_pipeline.deployment_resources_desired_status_since,
                extended_pipeline.deployment_runtime_desired_status_since,
            ),
            deployment_resources_status: extended_pipeline.deployment_resources_status,
            deployment_resources_status_details: extended_pipeline
                .deployment_resources_status_details,
            deployment_resources_status_since: extended_pipeline.deployment_resources_status_since,
            deployment_resources_desired_status: extended_pipeline
                .deployment_resources_desired_status,
            deployment_resources_desired_status_since: extended_pipeline
                .deployment_resources_desired_status_since,
            deployment_runtime_status: extended_pipeline.deployment_runtime_status,
            deployment_runtime_status_details: backward_compatible_runtime_status_details(
                extended_pipeline.deployment_runtime_status_details,
            ),
            deployment_runtime_status_since: extended_pipeline.deployment_runtime_status_since,
            deployment_runtime_desired_status: extended_pipeline.deployment_runtime_desired_status,
            deployment_runtime_desired_status_since: extended_pipeline
                .deployment_runtime_desired_status_since,
            staged_program: extended_pipeline
                .staged_program
                .as_ref()
                .map(StagedProgramInfo::all),
        }
    }
}

/// Pipeline information which has a selected subset of optional fields.
/// It both includes fields which are user-provided and system-generated.
/// If an optional field is not selected (i.e., is `None`), it will not be serialized.
#[derive(Serialize, ToSchema, PartialEq, Debug, Clone)]
pub struct PipelineSelectedInfo {
    pub id: PipelineId,
    pub name: String,
    /// Client-generated data (description, tags, ...). Each field is always
    /// present on the wire: an unset description is `""` and unset tags `[]`.
    #[serde(flatten)]
    pub client_metadata: ClientMetadata,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub created_at: Timestamp,
    pub version: Version,
    pub platform_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime_config: Option<RuntimeConfig>,
    /// The CPU, memory, storage, and volume attributes class of the pipeline's current or last
    /// deployment, or `null` before its first start. Can differ from `runtime_config` after a `PATCH` of
    /// `deployment_config`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployment_config: Option<Option<DynamicConfig>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub program_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub udf_rust: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub udf_toml: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub program_config: Option<ProgramConfig>,
    pub program_version: Version,
    pub program_status: ProgramStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub program_status_since: Timestamp,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub program_error: Option<ProgramError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub program_info: Option<Option<PartialProgramInfo>>,
    pub deployment_error: Option<ErrorResponse>,
    pub refresh_version: Version,
    pub storage_status: StorageStatus,
    pub storage_status_details: Option<StorageStatusDetails>,
    pub deployment_id: Option<Uuid>,
    pub deployment_initial: Option<RuntimeDesiredStatus>,
    pub deployment_status: CombinedStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub deployment_status_since: Timestamp,
    pub deployment_desired_status: CombinedDesiredStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub deployment_desired_status_since: Timestamp,
    pub deployment_resources_status: ResourcesStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployment_resources_status_details: Option<Option<serde_json::Value>>,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub deployment_resources_status_since: Timestamp,
    pub deployment_resources_desired_status: ResourcesDesiredStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub deployment_resources_desired_status_since: Timestamp,
    pub deployment_runtime_status: Option<RuntimeStatus>,
    pub deployment_runtime_status_details: Option<RuntimeStatusDetails>,
    #[serde(with = "feldera_datetime::rfc3339::option")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub deployment_runtime_status_since: Option<Timestamp>,
    pub deployment_runtime_desired_status: Option<RuntimeDesiredStatus>,
    #[serde(with = "feldera_datetime::rfc3339::option")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub deployment_runtime_desired_status_since: Option<Timestamp>,
    /// The staged program that replaces the active program at the next start. It is absent if no
    /// program is staged.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub staged_program: Option<StagedProgramInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connectors: Option<ConnectorStats>,
}

/// Pipeline information which has a selected subset of optional fields (internal).
///
/// This is the struct that is actually serialized when a response body type
/// is [`PipelineSelectedInfo`] according to the OpenAPI specification.
/// This distinction is to have the API work even if there were backward
/// incompatible changes in the complex struct fields, for more information see:
/// [`PipelineInfoInternal`].
#[derive(Serialize, Eq, PartialEq, Debug, Clone)]
pub struct PipelineSelectedInfoInternal {
    pub id: PipelineId,
    pub name: String,
    #[serde(flatten)]
    pub client_metadata: ClientMetadata,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub created_at: Timestamp,
    pub version: Version,
    pub platform_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime_config: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployment_config: Option<Option<serde_json::Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub program_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub udf_rust: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub udf_toml: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub program_config: Option<serde_json::Value>,
    pub program_version: Version,
    pub program_status: ProgramStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub program_status_since: Timestamp,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub program_error: Option<ProgramError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub program_info: Option<Option<serde_json::Value>>,
    pub deployment_error: Option<ErrorResponse>,
    pub refresh_version: Version,
    pub storage_status: StorageStatus,
    pub storage_status_details: Option<serde_json::Value>,
    pub deployment_id: Option<Uuid>,
    pub deployment_initial: Option<RuntimeDesiredStatus>,
    pub deployment_status: CombinedStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub deployment_status_since: Timestamp,
    pub deployment_desired_status: CombinedDesiredStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub deployment_desired_status_since: Timestamp,
    pub deployment_resources_status: ResourcesStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployment_resources_status_details: Option<Option<serde_json::Value>>,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub deployment_resources_status_since: Timestamp,
    pub deployment_resources_desired_status: ResourcesDesiredStatus,
    #[serde(with = "feldera_datetime::rfc3339")]
    pub deployment_resources_desired_status_since: Timestamp,
    pub deployment_runtime_status: Option<RuntimeStatus>,
    pub deployment_runtime_status_details: Option<serde_json::Value>,
    #[serde(with = "feldera_datetime::rfc3339::option")]
    pub deployment_runtime_status_since: Option<Timestamp>,
    pub deployment_runtime_desired_status: Option<RuntimeDesiredStatus>,
    #[serde(with = "feldera_datetime::rfc3339::option")]
    pub deployment_runtime_desired_status_since: Option<Timestamp>,
    /// The staged program that replaces the active program at the next start. It is absent if no
    /// program is staged.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub staged_program: Option<StagedProgramInfo>,
    #[serde(flatten, default)]
    pub bootstrap_config: BootstrapConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connectors: Option<ConnectorStats>,
}

impl PipelineSelectedInfoInternal {
    pub(crate) fn new_all(extended_pipeline: ExtendedPipelineDescr) -> Self {
        let client_metadata = extended_pipeline.client_metadata();
        PipelineSelectedInfoInternal {
            id: extended_pipeline.id,
            name: extended_pipeline.name,
            client_metadata,
            created_at: extended_pipeline.created_at,
            version: extended_pipeline.version,
            platform_version: extended_pipeline.platform_version,
            runtime_config: Some(extended_pipeline.runtime_config),
            deployment_config: Some(
                extended_pipeline
                    .deployment_config
                    .as_ref()
                    .map(deployment_config_view),
            ),
            program_code: Some(extended_pipeline.program_code),
            udf_rust: Some(extended_pipeline.udf_rust),
            udf_toml: Some(extended_pipeline.udf_toml),
            program_config: Some(extended_pipeline.program_config),
            program_version: extended_pipeline.program_version,
            program_status: extended_pipeline.program_status,
            program_status_since: extended_pipeline.program_status_since,
            program_error: Some(extended_pipeline.program_error),
            program_info: Some(remove_large_fields_from_program_info(
                extended_pipeline.program_info,
            )),
            deployment_error: extended_pipeline.deployment_error,
            refresh_version: extended_pipeline.refresh_version,
            storage_status: extended_pipeline.storage_status,
            storage_status_details: extended_pipeline.storage_status_details,
            deployment_id: extended_pipeline.deployment_id,
            deployment_initial: extended_pipeline.deployment_initial,
            deployment_status: CombinedStatus::new(
                extended_pipeline.deployment_resources_status,
                extended_pipeline.deployment_runtime_status,
            ),
            deployment_status_since: combine_since(
                extended_pipeline.deployment_resources_status_since,
                extended_pipeline.deployment_runtime_status_since,
            ),
            deployment_desired_status: CombinedDesiredStatus::new(
                extended_pipeline.deployment_resources_desired_status,
                extended_pipeline.deployment_initial,
                extended_pipeline.deployment_runtime_desired_status,
            ),
            deployment_desired_status_since: combine_since(
                extended_pipeline.deployment_resources_desired_status_since,
                extended_pipeline.deployment_runtime_desired_status_since,
            ),
            deployment_resources_status: extended_pipeline.deployment_resources_status,
            deployment_resources_status_details: Some(
                extended_pipeline.deployment_resources_status_details,
            ),
            deployment_resources_status_since: extended_pipeline.deployment_resources_status_since,
            deployment_resources_desired_status: extended_pipeline
                .deployment_resources_desired_status,
            deployment_resources_desired_status_since: extended_pipeline
                .deployment_resources_desired_status_since,
            deployment_runtime_status: extended_pipeline.deployment_runtime_status,
            deployment_runtime_status_details: backward_compatible_runtime_status_details(
                extended_pipeline.deployment_runtime_status_details,
            ),
            deployment_runtime_status_since: extended_pipeline.deployment_runtime_status_since,
            deployment_runtime_desired_status: extended_pipeline.deployment_runtime_desired_status,
            deployment_runtime_desired_status_since: extended_pipeline
                .deployment_runtime_desired_status_since,
            staged_program: extended_pipeline
                .staged_program
                .as_ref()
                .map(StagedProgramInfo::all),
            bootstrap_config: extended_pipeline.bootstrap_policy.unwrap_or_default(),
            connectors: None,
        }
    }

    pub(crate) fn new_status(extended_pipeline: ExtendedPipelineDescrMonitoring) -> Self {
        let client_metadata = extended_pipeline.client_metadata();
        PipelineSelectedInfoInternal {
            id: extended_pipeline.id,
            name: extended_pipeline.name,
            client_metadata,
            created_at: extended_pipeline.created_at,
            version: extended_pipeline.version,
            platform_version: extended_pipeline.platform_version,
            runtime_config: None,
            deployment_config: None,
            program_code: None,
            udf_rust: None,
            udf_toml: None,
            program_config: Some(extended_pipeline.program_config),
            program_version: extended_pipeline.program_version,
            program_status: extended_pipeline.program_status,
            program_status_since: extended_pipeline.program_status_since,
            program_error: None,
            program_info: None,
            deployment_error: extended_pipeline.deployment_error,
            refresh_version: extended_pipeline.refresh_version,
            storage_status: extended_pipeline.storage_status,
            storage_status_details: extended_pipeline.storage_status_details,
            deployment_id: extended_pipeline.deployment_id,
            deployment_initial: extended_pipeline.deployment_initial,
            deployment_status: CombinedStatus::new(
                extended_pipeline.deployment_resources_status,
                extended_pipeline.deployment_runtime_status,
            ),
            deployment_status_since: combine_since(
                extended_pipeline.deployment_resources_status_since,
                extended_pipeline.deployment_runtime_status_since,
            ),
            deployment_desired_status: CombinedDesiredStatus::new(
                extended_pipeline.deployment_resources_desired_status,
                extended_pipeline.deployment_initial,
                extended_pipeline.deployment_runtime_desired_status,
            ),
            deployment_desired_status_since: combine_since(
                extended_pipeline.deployment_resources_desired_status_since,
                extended_pipeline.deployment_runtime_desired_status_since,
            ),
            deployment_resources_status: extended_pipeline.deployment_resources_status,
            deployment_resources_status_details: None,
            deployment_resources_status_since: extended_pipeline.deployment_resources_status_since,
            deployment_resources_desired_status: extended_pipeline
                .deployment_resources_desired_status,
            deployment_resources_desired_status_since: extended_pipeline
                .deployment_resources_desired_status_since,
            deployment_runtime_status: extended_pipeline.deployment_runtime_status,
            deployment_runtime_status_details: backward_compatible_runtime_status_details(
                extended_pipeline.deployment_runtime_status_details,
            ),
            deployment_runtime_status_since: extended_pipeline.deployment_runtime_status_since,
            deployment_runtime_desired_status: extended_pipeline.deployment_runtime_desired_status,
            deployment_runtime_desired_status_since: extended_pipeline
                .deployment_runtime_desired_status_since,
            staged_program: extended_pipeline
                .staged_program
                .as_ref()
                .map(StagedProgramInfo::status),
            bootstrap_config: extended_pipeline.bootstrap_policy.unwrap_or_default(),
            connectors: None,
        }
    }

    pub(crate) fn new_status_with_connectors(
        extended_pipeline: ExtendedPipelineDescrMonitoring,
        connectors: Option<ConnectorStats>,
    ) -> Self {
        let mut result = Self::new_status(extended_pipeline);
        result.connectors = connectors;
        result
    }
}

#[derive(Deserialize, Serialize, ToSchema, Eq, PartialEq, Debug, Clone)]
#[serde(rename_all = "snake_case")]
pub enum PipelineFieldSelector {
    /// Select all fields of a pipeline.
    ///
    /// The selection includes the following fields:
    /// - `id`
    /// - `name`
    /// - `description`
    /// - `tags`
    /// - `created_at`
    /// - `version`
    /// - `platform_version`
    /// - `runtime_config`
    /// - `deployment_config`
    /// - `program_code`
    /// - `udf_rust`
    /// - `udf_toml`
    /// - `program_config`
    /// - `program_version`
    /// - `program_status`
    /// - `program_status_since`
    /// - `program_error`
    /// - `program_info`
    /// - `deployment_error`
    /// - `refresh_version`
    /// - `storage_status`
    /// - `storage_status_details`
    /// - `deployment_id`
    /// - `deployment_initial`
    /// - `deployment_status`
    /// - `deployment_status_since`
    /// - `deployment_desired_status`
    /// - `deployment_desired_status_since`
    /// - `deployment_resources_status`
    /// - `deployment_resources_status_since`
    /// - `deployment_resources_desired_status`
    /// - `deployment_resources_desired_status_since`
    /// - `deployment_runtime_status`
    /// - `deployment_runtime_status_details`
    /// - `deployment_runtime_status_since`
    /// - `deployment_runtime_desired_status`
    /// - `deployment_runtime_desired_status_since`
    /// - `bootstrap_policy`
    /// - `silent_bootstrap`
    /// - `concurrent_bootstrap`
    /// - `staged_program` (only if a program is staged)
    All,
    /// Select only the fields required to know the status of a pipeline.
    ///
    /// The selection includes the following fields:
    /// - `id`
    /// - `name`
    /// - `description`
    /// - `tags`
    /// - `created_at`
    /// - `version`
    /// - `platform_version`
    /// - `program_config`
    /// - `program_version`
    /// - `program_status`
    /// - `program_status_since`
    /// - `deployment_error`
    /// - `refresh_version`
    /// - `storage_status`
    /// - `storage_status_details`
    /// - `deployment_id`
    /// - `deployment_initial`
    /// - `deployment_status`
    /// - `deployment_status_since`
    /// - `deployment_desired_status`
    /// - `deployment_desired_status_since`
    /// - `deployment_resources_status`
    /// - `deployment_resources_status_since`
    /// - `deployment_resources_desired_status`
    /// - `deployment_resources_desired_status_since`
    /// - `deployment_runtime_status`
    /// - `deployment_runtime_status_details`
    /// - `deployment_runtime_status_since`
    /// - `deployment_runtime_desired_status`
    /// - `deployment_runtime_desired_status_since`
    /// - `bootstrap_policy`
    /// - `silent_bootstrap`
    /// - `concurrent_bootstrap`
    /// - `staged_program`, without its code, configuration and errors (only if a program is staged)
    Status,
    /// Select the fields included in `Status` plus aggregated connector error statistics.
    ///
    /// In addition to all fields from `Status`, this selector includes:
    /// - `connectors`: Aggregated error statistics across all input and output connectors
    ///   - `num_errors`: Sum of `num_transport_errors`, `num_parse_errors`, and `num_encode_errors`
    ///
    /// If a pipeline is unavailable, the `connectors` field will be null.
    StatusWithConnectors,
}

/// Default for the `selector` query parameter when GET a pipeline or a list of pipelines.
fn default_pipeline_field_selector() -> PipelineFieldSelector {
    PipelineFieldSelector::All
}

/// Query parameters to GET a pipeline or a list of pipelines.
#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct GetPipelineParameters {
    /// The `selector` parameter limits which fields are returned for a pipeline.
    /// Limiting which fields is particularly handy for instance when frequently
    /// monitoring over low bandwidth connections while being only interested
    /// in pipeline status.
    #[serde(default = "default_pipeline_field_selector")]
    selector: PipelineFieldSelector,
}

/// Create a new pipeline (POST), or fully update an existing pipeline (PUT).
/// Fields which are optional and not provided will be set to their empty type value
/// (for strings: an empty string `""`, for objects: an empty dictionary `{}`).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PostPutPipeline {
    pub name: String,
    /// Client-generated data (description, tags, ...).
    /// Each annotation is accepted as an optional top-level field.
    #[serde(flatten)]
    pub client_metadata: ClientMetadata,
    pub runtime_config: Option<RuntimeConfig>,
    /// Must be absent, `null`, or equal to the stored value, so a pipeline read with `GET` can be
    /// written back. Change it with `PATCH` while the pipeline is running.
    pub deployment_config: Option<DynamicConfig>,
    pub program_code: String,
    pub udf_rust: Option<String>,
    pub udf_toml: Option<String>,
    pub program_config: Option<ProgramConfig>,
}

/// Create a new pipeline (POST), or fully update an existing pipeline (PUT) (internal).
/// Fields which are optional and not provided will be set to their default value.
///
/// This is the struct that is actually serialized when a request body type
/// is [`PostPutPipeline`] according to the OpenAPI specification.
/// This preserves the original JSON for the `runtime_config` and `program_config` fields.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PostPutPipelineInternal {
    pub name: String,
    #[serde(flatten)]
    pub client_metadata: ClientMetadata,
    pub runtime_config: Option<serde_json::Value>,
    pub deployment_config: Option<serde_json::Value>,
    pub program_code: String,
    pub udf_rust: Option<String>,
    pub udf_toml: Option<String>,
    pub program_config: Option<serde_json::Value>,
}

impl From<PostPutPipelineInternal> for PipelineDescr {
    /// Fills in any missing optional field with its empty type value
    /// (for strings: an empty string `""`, for objects: an empty dictionary `{}`).
    fn from(value: PostPutPipelineInternal) -> Self {
        let ClientMetadata { description, tags } = value.client_metadata;
        PipelineDescr {
            name: value.name,
            description,
            tags,
            runtime_config: value.runtime_config.unwrap_or(json!({})),
            program_code: value.program_code,
            udf_rust: value.udf_rust.unwrap_or("".to_string()),
            udf_toml: value.udf_toml.unwrap_or("".to_string()),
            program_config: value.program_config.unwrap_or(json!({})),
        }
    }
}

/// Partially update the pipeline (PATCH).
///
/// Note that the patching only applies to the main fields, not subfields.
/// For instance, it is not possible to update only the number of workers;
/// it is required to again pass the whole runtime configuration with the
/// change.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PatchPipeline {
    pub name: Option<String>,
    /// Client-generated data (description, tags, ...).
    /// Each field is patched independently: a present value overwrites the
    /// stored one, and a missing field leaves it untouched. Unlike the other
    /// fields, these can be patched at any time (including while the pipeline
    /// is running), because they have no effect on the deployed pipeline.
    #[serde(flatten)]
    pub client_metadata: PatchClientMetadata,
    pub runtime_config: Option<RuntimeConfig>,
    /// Changes the CPU, memory, storage, and volume attributes class of a running pipeline in
    /// place (experimental). Cannot be combined with other fields. Storage can only grow. The
    /// change lasts across restarts until storage is cleared or the same resource is changed in
    /// `runtime_config`.
    pub deployment_config: Option<DynamicConfig>,
    pub program_code: Option<String>,
    pub udf_rust: Option<String>,
    pub udf_toml: Option<String>,
    pub program_config: Option<ProgramConfig>,
}

/// Partially update the pipeline (PATCH) (internal).
///
/// This is the struct that is actually serialized when a request body type
/// is [`PatchPipeline`] according to the OpenAPI specification.
/// This preserves the original JSON for the `runtime_config` and `program_config` fields.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PatchPipelineInternal {
    pub name: Option<String>,
    #[serde(flatten)]
    pub client_metadata: PatchClientMetadata,
    pub runtime_config: Option<serde_json::Value>,
    pub deployment_config: Option<serde_json::Value>,
    pub program_code: Option<String>,
    pub udf_rust: Option<String>,
    pub udf_toml: Option<String>,
    pub program_config: Option<serde_json::Value>,
}

/// Refuses a request that stages or applies a program if the unstable feature is not enabled.
fn check_staged_program_enabled(action: &str) -> Result<(), ManagerError> {
    if !has_unstable_feature("staged_program") {
        Err(ApiError::UnsupportedPipelineAction {
            action: action.to_string(),
            reason: "staged programs are an unstable feature. Enable it with the unstable feature 'staged_program' (FELDERA_UNSTABLE_FEATURES).".to_string(),
        })?;
    }
    Ok(())
}

/// Refuses a pipeline write with Rust UDFs when the instance does not allow them.
fn check_rust_udfs_allowed(
    common_config: &CommonConfig,
    udf_rust: &Option<String>,
    udf_toml: &Option<String>,
) -> Result<(), ManagerError> {
    let udf_rust = udf_rust.as_deref().unwrap_or_default();
    let udf_toml = udf_toml.as_deref().unwrap_or_default();
    if !common_config.allow_rust_udfs && has_rust_udfs(udf_rust, udf_toml) {
        return Err(ApiError::RustUdfsNotAllowed.into());
    }
    Ok(())
}

/// Default for the `initial` query parameter when POST a pipeline start.
fn default_pipeline_start_desired() -> String {
    "running".to_string()
}

/// Default for the `dismiss_error` query parameter when POST a pipeline start.
fn default_pipeline_start_dismiss_error() -> bool {
    true
}

/// Query parameters to POST a pipeline start.
#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct PostStartPipelineParameters {
    /// The `initial` parameter determines whether to after provisioning the pipeline make it
    /// become `standby`, `paused` or `running` (only valid values).
    #[serde(default = "default_pipeline_start_desired")]
    initial: String,
    /// Bootstrap policy.
    #[serde(default)]
    bootstrap_policy: BootstrapPolicy,
    /// Bootstrap the pipeline with output connectors disabled.
    #[serde(default)]
    silent_bootstrap: bool,
    /// Bootstrap new and modified views concurrently, keeping the pre-existing
    /// views live while the new ones backfill in the background.
    #[serde(default)]
    concurrent_bootstrap: bool,
    #[serde(default = "default_pipeline_start_dismiss_error")]
    dismiss_error: bool,
    /// Makes the staged program with this version the active program before the start
    /// (unstable feature `staged_program`). The pipeline must be stopped, and the staged
    /// program must have compilation status `success`. If the staged program has a different
    /// version, it changed after you read it, and the start fails.
    #[serde(default)]
    staged_program_version: Option<i64>,
}

/// Default for the `force` query parameter when POST a pipeline stop.
fn default_pipeline_stop_force() -> bool {
    false
}

/// Query parameters to POST a pipeline stop.
#[derive(Debug, Deserialize, IntoParams, ToSchema)]
pub struct PostStopPipelineParameters {
    /// The `force` parameter determines whether to immediately deprovision the pipeline compute
    /// resources (`force=true`) or first attempt to atomically checkpoint before doing so
    /// (`force=false`, which is the default).
    #[serde(default = "default_pipeline_stop_force")]
    force: bool,
}

/// Converts old runtime status details to the new strongly typed one.
fn backward_compatible_runtime_status_details(
    details: Option<serde_json::Value>,
) -> Option<serde_json::Value> {
    details.map(|details| match details {
        serde_json::Value::Null => RuntimeStatusDetails::default().serialize_guaranteed(),
        serde_json::Value::Bool(b) => {
            RuntimeStatusDetails::new_only_reason(&format!("Boolean: {b}")).serialize_guaranteed()
        }
        serde_json::Value::Number(n) => {
            RuntimeStatusDetails::new_only_reason(&format!("Number: {n}")).serialize_guaranteed()
        }
        serde_json::Value::String(s) => {
            RuntimeStatusDetails::new_only_reason(&s).serialize_guaranteed()
        }
        serde_json::Value::Array(a) => {
            RuntimeStatusDetails::new_only_reason(&format!("Array: {a:?}")).serialize_guaranteed()
        }
        serde_json::Value::Object(obj) => {
            if obj.get("program_diff").is_some() {
                // Backward compatibility: the entire runtime status details is actually the approval
                // diff, as such it must be restructured.
                RuntimeStatusDetails {
                    approval_diff: Some(serde_json::Value::Object(obj)),
                    ..Default::default()
                }
                .serialize_guaranteed()
            } else {
                serde_json::Value::Object(obj)
            }
        }
    })
}

/// List Pipelines
///
/// Retrieve the list of pipelines.
/// Configure which fields are included using the `selector` query parameter.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(GetPipelineParameters),
    responses(
        (status = OK
            , description = "List of pipelines retrieved successfully"
            , body = [PipelineSelectedInfo]
            , example = json!(examples::list_pipeline_selected_info())),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline CRUD"
)]
#[get("/pipelines")]
pub(crate) async fn list_pipelines(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    query: web::Query<GetPipelineParameters>,
) -> Result<HttpResponse, DBError> {
    let returned_pipelines: Vec<PipelineSelectedInfoInternal> = match &query.selector {
        PipelineFieldSelector::All => {
            let pipelines = state
                .db
                .list_pipelines_without_large_program_fields(*tenant_id)
                .await?;
            pipelines
                .into_iter()
                .map(PipelineSelectedInfoInternal::new_all)
                .collect()
        }
        PipelineFieldSelector::Status => {
            let pipelines = state.db.list_pipelines_for_monitoring(*tenant_id).await?;
            pipelines
                .into_iter()
                .map(PipelineSelectedInfoInternal::new_status)
                .collect()
        }
        PipelineFieldSelector::StatusWithConnectors => {
            let pipelines = state.db.list_pipelines_for_monitoring(*tenant_id).await?;

            // Fetch connector stats for all pipelines in parallel
            let stats_futures: Vec<_> = pipelines
                .iter()
                .map(|pipeline| {
                    let state = state.clone();
                    let tenant_id = *tenant_id;
                    let pipeline_name = pipeline.name.clone();
                    async move {
                        fetch_connector_error_stats(&state, tenant_id, &pipeline_name, pipeline)
                            .await
                    }
                })
                .collect();

            let connector_stats = join_all(stats_futures).await;

            pipelines
                .into_iter()
                .zip(connector_stats.into_iter())
                .map(|(pipeline, stats)| {
                    PipelineSelectedInfoInternal::new_status_with_connectors(pipeline, stats)
                })
                .collect()
        }
    };
    Ok(HttpResponse::Ok()
        .insert_header(CacheControl(vec![CacheDirective::NoCache]))
        .json(returned_pipelines))
}

/// Aggregate Connector Stats
///
/// Fetch and aggregate connector error statistics for a pipeline.
///
/// Returns `None` if the pipeline is unavailable, if there's an error fetching stats,
/// or if the endpoint returns 404 (not implemented on older pipeline versions).
///
/// This endpoint is only used by the web-console so it is not published on openapi
/// and subject to breakage.
async fn fetch_connector_error_stats(
    state: &WebData<ServerState>,
    tenant_id: TenantId,
    pipeline_name: &str,
    pipeline: &ExtendedPipelineDescrMonitoring,
) -> Option<ConnectorStats> {
    // First attempt to retrieve the connector statistics from the runtime status details if they
    // are available there. The fetching afterward is added for backward compatibility. Once the
    // runtime status details changes are sufficiently long present and the user base has migrated
    // past it, then the HTTP fetching can be removed.
    let details = backward_compatible_runtime_status_details(
        pipeline.deployment_runtime_status_details.clone(),
    );
    if let Some(value) = details
        && let Ok(details) = serde_json::from_value::<RuntimeStatusDetails>(value)
        && let Some(connector_stats) = details.connector_stats
    {
        return Some(connector_stats);
    };

    // Only forward the request if the pipeline is in a valid runtime status
    match pipeline.deployment_runtime_status {
        Some(RuntimeStatus::Bootstrapping)
        | Some(RuntimeStatus::ConcurrentBootstrapping)
        | Some(RuntimeStatus::Synchronizing)
        | Some(RuntimeStatus::Replaying)
        | Some(RuntimeStatus::Running)
        | Some(RuntimeStatus::Paused) => {
            // Pipeline is in a valid state, proceed with the request
        }
        _ => {
            // Pipeline is not in a valid state to fetch connector stats
            return None;
        }
    }

    // Use the existing method to forward the request to the pipeline
    let client = awc::Client::default();
    let response = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            &client,
            tenant_id,
            pipeline_name,
            actix_web::http::Method::GET,
            "stats/errors",
            "",
            Some(std::time::Duration::from_millis(500)),
            None,
        )
        .await
        .ok()?;

    // Check status code - quietly ignore 404 (endpoint not available on older pipelines)
    if response.status() == actix_web::http::StatusCode::NOT_FOUND {
        debug!(
            pipeline = %pipeline_name,
            pipeline_id = "N/A",
            "Pipeline does not support /stats/errors endpoint (404), skipping error stats"
        );
        return None;
    }

    // Parse the response body
    let body = response.into_body();
    let bytes = actix_web::body::to_bytes(body).await.ok()?;
    let stats_response: PipelineStatsErrorsResponse = match serde_json::from_slice(&bytes) {
        Ok(response) => response,
        Err(e) => {
            error!(
                pipeline = %pipeline_name,
                pipeline_id = "N/A",
                "Failed to deserialize pipeline stats response: {e}"
            );
            return None;
        }
    };

    // Extract and aggregate error counts
    let mut total_errors = 0u64;

    // Aggregate input connector errors
    for endpoint in stats_response.inputs {
        total_errors = total_errors
            .saturating_add(endpoint.metrics.num_transport_errors)
            .saturating_add(endpoint.metrics.num_parse_errors);
    }

    // Aggregate output connector errors
    for endpoint in stats_response.outputs {
        total_errors = total_errors
            .saturating_add(endpoint.metrics.num_encode_errors)
            .saturating_add(endpoint.metrics.num_transport_errors);
    }

    Some(ConnectorStats {
        num_errors: total_errors,
        ..ConnectorStats::default()
    })
}

/// Get Pipeline
///
/// Retrieve a pipeline.
/// Configure which fields are included using the `selector` query parameter.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        GetPipelineParameters,
    ),
    responses(
        (status = OK
            , description = "Pipeline retrieved successfully"
            , body = PipelineSelectedInfo
            , example = json!(examples::pipeline_1_selected_info())),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline CRUD"
)]
#[get("/pipelines/{pipeline_name}")]
pub(crate) async fn get_pipeline(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    query: web::Query<GetPipelineParameters>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let returned_pipeline = match &query.selector {
        PipelineFieldSelector::All => {
            let pipeline = state
                .db
                .get_pipeline_without_large_program_fields(*tenant_id, &pipeline_name)
                .await?;
            PipelineSelectedInfoInternal::new_all(pipeline)
        }
        PipelineFieldSelector::Status => {
            let pipeline = state
                .db
                .get_pipeline_for_monitoring(*tenant_id, &pipeline_name)
                .await?;
            PipelineSelectedInfoInternal::new_status(pipeline)
        }
        PipelineFieldSelector::StatusWithConnectors => {
            let pipeline = state
                .db
                .get_pipeline_for_monitoring(*tenant_id, &pipeline_name)
                .await?;
            let connector_stats =
                fetch_connector_error_stats(&state, *tenant_id, &pipeline_name, &pipeline).await;
            PipelineSelectedInfoInternal::new_status_with_connectors(pipeline, connector_stats)
        }
    };
    Ok(HttpResponse::Ok()
        .insert_header(CacheControl(vec![CacheDirective::NoCache]))
        .json(&returned_pipeline))
}

/// Create Pipeline
///
/// Create a new pipeline with the provided configuration.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    request_body(
        content = PostPutPipeline, example = json!(examples::pipeline_post_put())
    ),
    responses(
        (status = CREATED
            , description = "Pipeline successfully created"
            , body = PipelineInfo
            , example = json!(examples::pipeline_1_info())),
        (status = CONFLICT
            , description = "Cannot create pipeline as the name already exists"
            , body = ErrorResponse
            , example = json!(examples::error_duplicate_name())),
        (status = BAD_REQUEST
            , body = ErrorResponse
            , examples(
                ("Name does not match pattern" = (value = json!(examples::error_pipeline_name_does_not_match_pattern())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline CRUD"
)]
#[post("/pipelines")]
pub(crate) async fn post_pipeline(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    body: web::Json<PostPutPipelineInternal>,
) -> Result<HttpResponse, ManagerError> {
    let body = body.into_inner();
    check_rust_udfs_allowed(&state.common_config, &body.udf_rust, &body.udf_toml)?;
    if let Some(deployment_config) = &body.deployment_config {
        check_unchanged_deployment_config(None, deployment_config)?;
    }
    check_runtime_config_limits(&state, body.runtime_config.as_ref())?;
    let pipeline_descr: PipelineDescr = body.into();
    let pipeline = state
        .db
        .new_pipeline(
            *tenant_id,
            Uuid::now_v7(),
            &state.common_config.platform_version,
            pipeline_descr,
        )
        .await?;
    let returned_pipeline = PipelineInfoInternal::new(pipeline);

    info!(
        pipeline = %returned_pipeline.name,
        pipeline_id = %returned_pipeline.id,
        tenant = %tenant_id.0,
        "Created pipeline"
    );
    Ok(HttpResponse::Created()
        .insert_header(CacheControl(vec![CacheDirective::NoCache]))
        .json(returned_pipeline))
}

/// Upsert Pipeline
///
/// Fully update a pipeline if it already exists, otherwise create a new pipeline.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    request_body(
        content = PostPutPipeline, example = json!(examples::pipeline_post_put())
    ),
    responses(
        (status = CREATED
            , description = "Pipeline successfully created"
            , body = PipelineInfo
            , example = json!(examples::pipeline_1_info())),
        (status = OK
            , description = "Pipeline successfully updated"
            , body = PipelineInfo
            , example = json!(examples::pipeline_1_info())),
        (status = CONFLICT
            , description = "Cannot rename pipeline as the new name already exists"
            , body = ErrorResponse
            , example = json!(examples::error_duplicate_name())),
        (status = BAD_REQUEST
            , body = ErrorResponse
            , examples(
                ("Name does not match pattern" = (value = json!(examples::error_pipeline_name_does_not_match_pattern()))),
                ("Cannot update non-stopped pipeline" = (value = json!(examples::error_update_restricted_to_stopped()))),
                ("Changed deployment config" = (value = json!(examples::error_invalid_deployment_patch())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline CRUD"
)]
#[put("/pipelines/{pipeline_name}")]
pub(crate) async fn put_pipeline(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    body: web::Json<PostPutPipelineInternal>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let mut body = body.into_inner();
    check_rust_udfs_allowed(&state.common_config, &body.udf_rust, &body.udf_toml)?;
    check_runtime_config_limits(&state, body.runtime_config.as_ref())?;
    let deployment_config = body.deployment_config.take();
    let pipeline_descr: PipelineDescr = body.into();
    let (is_new, pipeline) = state
        .db
        .new_or_update_pipeline(
            *tenant_id,
            Uuid::now_v7(),
            &pipeline_name,
            &state.common_config.platform_version,
            true,
            pipeline_descr,
            deployment_config.as_ref(),
        )
        .await?;
    let returned_pipeline = PipelineInfoInternal::new(pipeline);

    if is_new {
        info!(
            pipeline = %returned_pipeline.name,
            pipeline_id = %returned_pipeline.id,
            tenant = %tenant_id.0,
            "Created pipeline"
        );
        Ok(HttpResponse::Created()
            .insert_header(CacheControl(vec![CacheDirective::NoCache]))
            .json(returned_pipeline))
    } else {
        info!(
            pipeline = %returned_pipeline.name,
            pipeline_id = %returned_pipeline.id,
            tenant = %tenant_id.0,
            version = %returned_pipeline.version,
            "Fully updated pipeline"
        );
        Ok(HttpResponse::Ok()
            .insert_header(CacheControl(vec![CacheDirective::NoCache]))
            .json(returned_pipeline))
    }
}

/// Patch Pipeline
///
/// Partially update a pipeline.
///
/// A `deployment_config` changes the CPU, memory, storage, and volume attributes class of a
/// running pipeline in place (experimental, enabled by `--enable-pipeline-resize`). It cannot be
/// combined with other fields.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    request_body(
        content = PatchPipeline, example = json!(examples::patch_pipeline())
    ),
    responses(
        (status = OK
            , description = "Pipeline successfully updated"
            , body = PipelineInfo
            , example = json!(examples::pipeline_1_info())),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = CONFLICT
            , description = "Cannot rename pipeline as the name already exists"
            , body = ErrorResponse
            , example = json!(examples::error_duplicate_name())),
        (status = BAD_REQUEST
            , body = ErrorResponse
            , examples(
                ("Name does not match pattern" = (value = json!(examples::error_pipeline_name_does_not_match_pattern()))),
                ("Cannot update non-stopped pipeline" = (value = json!(examples::error_update_restricted_to_stopped()))),
                ("Cannot resize non-running pipeline" = (value = json!(examples::error_deployment_restricted_to_running()))),
                ("Invalid deployment config patch" = (value = json!(examples::error_invalid_deployment_patch())))
            )
        ),
        (status = METHOD_NOT_ALLOWED
            , description = "The runner of this installation cannot resize a running pipeline in place"
            , body = ErrorResponse
            , example = json!(examples::error_unsupported_pipeline_action())),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline CRUD"
)]
#[patch("/pipelines/{pipeline_name}")]
pub(crate) async fn patch_pipeline(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    body: web::Json<PatchPipelineInternal>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    check_rust_udfs_allowed(&state.common_config, &body.udf_rust, &body.udf_toml)?;
    if let Some(deployment_config) = body.deployment_config.as_ref().filter(|v| !v.is_null()) {
        return patch_deployment_config(
            state,
            *tenant_id,
            &pipeline_name,
            &body,
            deployment_config,
        )
        .await;
    }
    check_runtime_config_limits(&state, body.runtime_config.as_ref())?;
    let pipeline = state
        .db
        .update_pipeline(
            *tenant_id,
            &pipeline_name,
            &body.name,
            &body.client_metadata,
            &state.common_config.platform_version,
            false,
            &body.runtime_config,
            &body.program_code,
            &body.udf_rust,
            &body.udf_toml,
            &body.program_config,
        )
        .await?;
    let returned_pipeline = PipelineInfoInternal::new(pipeline);

    info!(
        pipeline = %returned_pipeline.name,
        pipeline_id = %returned_pipeline.id,
        tenant = %tenant_id.0,
        version = %returned_pipeline.version,
        "Partially updated pipeline to version {}",
        returned_pipeline.version
    );
    Ok(HttpResponse::Ok()
        .insert_header(CacheControl(vec![CacheDirective::NoCache]))
        .json(returned_pipeline))
}

/// The program fields of a staged program (PATCH). A missing field keeps the staged value, or
/// the active value if no program is staged.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PatchStagedProgram {
    pub program_code: Option<String>,
    pub udf_rust: Option<String>,
    pub udf_toml: Option<String>,
    #[schema(value_type = Option<ProgramConfig>)]
    pub program_config: Option<serde_json::Value>,
}

/// Stage Program
///
/// Stage a program that replaces the active program at the next start. The staged program
/// compiles while the pipeline continues to run the active program. Thus a restart with
/// `/start?staged_program_version=N` does not wait for the compilation.
///
/// This is an unstable feature. Enable it with the unstable feature `staged_program`.
///
/// A missing field keeps the staged value, or the active value if no program is staged.
/// If the result is equal to the active program and its platform version, the endpoint discards
/// the staged program. Stage the active program to compile it for a new platform version.
/// While a program is staged, a `PATCH` of the program fields of the pipeline fails.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    request_body = PatchStagedProgram,
    responses(
        (status = OK
            , description = "Program is staged"
            , body = PipelineInfo),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "Invalid program configuration, or Rust UDFs are not allowed"
            , body = ErrorResponse),
        (status = METHOD_NOT_ALLOWED
            , description = "The unstable feature `staged_program` is not enabled"
            , body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline CRUD"
)]
#[patch("/pipelines/{pipeline_name}/staged")]
pub(crate) async fn patch_staged_program(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    body: web::Json<PatchStagedProgram>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    check_staged_program_enabled("PATCH /staged")?;
    check_rust_udfs_allowed(&state.common_config, &body.udf_rust, &body.udf_toml)?;
    let pipeline = state
        .db
        .stage_program(
            *tenant_id,
            &pipeline_name,
            &state.common_config.platform_version,
            &body.program_code,
            &body.udf_rust,
            &body.udf_toml,
            &body.program_config,
        )
        .await?;
    info!(
        pipeline = %pipeline_name,
        pipeline_id = %pipeline.id,
        tenant = %tenant_id.0,
        "Staged program version {:?}",
        pipeline.staged_program.as_ref().map(|staged| staged.program_version)
    );
    Ok(HttpResponse::Ok()
        .insert_header(CacheControl(vec![CacheDirective::NoCache]))
        .json(PipelineInfoInternal::new(pipeline)))
}

/// Discard Staged Program
///
/// Discard the staged program. The active program does not change.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Staged program is discarded"
            , body = PipelineInfo),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist, or it has no staged program"
            , body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline CRUD"
)]
#[delete("/pipelines/{pipeline_name}/staged")]
pub(crate) async fn delete_staged_program(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let pipeline = state
        .db
        .discard_staged_program(*tenant_id, &pipeline_name)
        .await?;
    info!(
        pipeline = %pipeline_name,
        pipeline_id = %pipeline.id,
        tenant = %tenant_id.0,
        "Discarded staged program"
    );
    Ok(HttpResponse::Ok()
        .insert_header(CacheControl(vec![CacheDirective::NoCache]))
        .json(PipelineInfoInternal::new(pipeline)))
}

/// Compute Staged Program Diff
///
/// Compute the diff between the active program and the staged program, without modifying or
/// restarting the pipeline. A start with the staged program from a checkpoint computes the same
/// diff.
///
/// The diff uses the stored output of the SQL compiler. It is available as soon as the SQL of the
/// staged program compiles, and it does not run the compiler.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Diff successfully computed"
            , body = PipelineDiff),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist, it has no staged program, or the SQL of the active or the staged program is not compiled"
            , body = ErrorResponse),
        (status = BAD_REQUEST
            , description = "The change cannot be bootstrapped"
            , body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[get("/pipelines/{pipeline_name}/staged/diff")]
pub(crate) async fn get_staged_program_diff(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let pipeline = state.db.get_pipeline(*tenant_id, &pipeline_name).await?;
    let Some(staged) = &pipeline.staged_program else {
        return Err(DBError::StagedProgramNotFound.into());
    };
    // The compiler stores the program info when the SQL compiles, and a change to the program
    // clears it. A missing value thus means that the SQL is not compiled.
    let Some(active_info) = &pipeline.program_info else {
        return Err(ApiError::ProgramNotCompiled { pipeline_name }.into());
    };
    let Some(staged_info) = &staged.program_info else {
        return Err(ApiError::StagedProgramNotCompiled {
            pipeline_name,
            program_status: staged.program_status.to_string(),
        }
        .into());
    };
    let active_subset = diffable_program_info(active_info, "active", &pipeline_name)?;
    let staged_subset = diffable_program_info(staged_info, "staged", &pipeline_name)?;
    let diff = compute_pipeline_diff(&active_subset, &staged_subset).map_err(|e| {
        ApiError::BootstrapNotAllowed {
            error: e.to_string(),
        }
    })?;
    Ok(HttpResponse::Ok()
        .insert_header(CacheControl(vec![CacheDirective::NoCache]))
        .json(diff))
}

/// Parses a stored program info into the part that `compute_pipeline_diff` compares.
/// `which` names the program in the error message.
fn diffable_program_info(
    program_info: &serde_json::Value,
    which: &str,
    pipeline_name: &str,
) -> Result<PipelineConfigProgramInfo, ManagerError> {
    let program_info: ProgramInfo =
        serde_json::from_value(program_info.clone()).map_err(|e| ApiError::InvalidProgramInfo {
            error: format!("failed to parse the {which} program info: {e}"),
        })?;
    if program_info.dataflow.is_none() {
        return Err(ApiError::ProgramInfoMissesDataflow {
            pipeline_name: pipeline_name.to_string(),
        }
        .into());
    }
    Ok(program_info.into_pipeline_config_program_info())
}

/// Refuses a `runtime_config` that the runner refuses at start, so that it fails now instead of
/// at the next start. Only new values are checked: stored ones still load.
fn check_runtime_config_limits(
    state: &ServerState,
    runtime_config: Option<&serde_json::Value>,
) -> Result<(), DBError> {
    let Some(value) = runtime_config else {
        return Ok(());
    };
    // An invalid `runtime_config` is refused later, with its own error.
    let Ok(runtime_config) = serde_json::from_value::<RuntimeConfig>(value.clone()) else {
        return Ok(());
    };
    let refused = |error| DBError::InvalidRuntimeConfig {
        value: value.clone(),
        error,
    };
    state
        .config
        .check_storage(&runtime_config.resources)
        .and_then(|()| {
            state
                .config
                .check_storage_autoscaling(&runtime_config.resources)
        })
        .map_err(|error| refused(ValidationError::UnsupportedStorage(error)))?;
    state
        .config
        .check_memory(&runtime_config.resources)
        .map_err(|error| refused(ValidationError::UnsupportedMemory(error)))
}

/// Handles a `PATCH` of `deployment_config`, which resizes a running pipeline.
async fn patch_deployment_config(
    state: WebData<ServerState>,
    tenant_id: TenantId,
    pipeline_name: &str,
    body: &PatchPipelineInternal,
    deployment_config: &serde_json::Value,
) -> Result<HttpResponse, ManagerError> {
    if !state.config.enable_pipeline_resize {
        Err(ApiError::UnsupportedPipelineAction {
            action: "PATCH deployment_config".to_string(),
            reason: "the runner of this installation cannot resize a running pipeline in place"
                .to_string(),
        })?;
    }
    let combined = body.name.is_some()
        || !body.client_metadata.contains_only_nones()
        || body.runtime_config.is_some()
        || body.program_code.is_some()
        || body.udf_rust.is_some()
        || body.udf_toml.is_some()
        || body.program_config.is_some();
    if combined {
        Err(DBError::InvalidDeploymentPatch {
            reason: "`deployment_config` cannot be combined with other fields".to_string(),
        })?;
    }
    let patch = parse_deployment_config_patch(deployment_config)?;
    // Only the patched storage and memory are checked, as in `check_runtime_config_limits`.
    let resources = &patch.resources;
    let patched = ResourceConfig {
        storage_min: resources.storage_min,
        storage_max: resources.storage_max,
        volume_attributes_class: resources.volume_attributes_class.clone(),
        memory_min: resources.memory_min,
        memory_max: resources.memory_max,
        ..Default::default()
    };
    state
        .config
        .check_storage(&patched)
        .and_then(|()| state.config.check_memory(&patched))
        .map_err(|reason| DBError::InvalidDeploymentPatch { reason })?;
    let pipeline = state
        .db
        .patch_pipeline_deployment(tenant_id, pipeline_name, &patch)
        .await?;
    info!(
        pipeline = %pipeline.name,
        pipeline_id = %pipeline.id,
        tenant = %tenant_id.0,
        "Pipeline deployment config patched with {deployment_config}"
    );
    Ok(HttpResponse::Ok()
        .insert_header(CacheControl(vec![CacheDirective::NoCache]))
        .json(PipelineInfoInternal::new(pipeline)))
}

/// Recompile Pipeline
///
/// Recompile a pipeline with the Feldera runtime version included in the
/// currently installed Feldera platform.
///
/// Use this endpoint after upgrading Feldera to rebuild pipelines that were
/// compiled with older platform versions. In most cases, recompilation is not
/// required; pipelines compiled with older versions will continue to run on the
/// upgraded platform.
///
/// Situations where recompilation may be necessary:
/// - To benefit from the latest bug fixes and performance optimizations.
/// - When backward-incompatible changes are introduced in Feldera. In this case,
///   attempting to start a pipeline compiled with an unsupported version will
///   result in an error.
///
/// If the pipeline is already compiled with the current platform version,
/// this operation is a no-op.
///
/// Note that recompiling the pipeline with a new platform version may change its
/// query plan. If the modified pipeline is started from an existing checkpoint,
/// it may require bootstrapping parts of its state from scratch.  See Feldera
/// documentation for details on the bootstrapping process.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Pipeline successfully updated"
            , body = PipelineInfo
            , example = json!(examples::pipeline_1_info())),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , body = ErrorResponse
            , examples(
                ("Name does not match pattern" = (value = json!(examples::error_pipeline_name_does_not_match_pattern()))),
                ("Cannot update non-stopped pipeline" = (value = json!(examples::error_update_restricted_to_stopped())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/update_runtime")]
pub(crate) async fn post_update_runtime(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let pipeline = state
        .db
        .update_pipeline(
            *tenant_id,
            &pipeline_name,
            &None,
            &PatchClientMetadata::default(),
            &state.common_config.platform_version,
            true, // bump platform version.
            &None,
            &None,
            &None,
            &None,
            &None,
        )
        .await?;
    let returned_pipeline = PipelineInfoInternal::new(pipeline);

    info!(
        pipeline = %returned_pipeline.name,
        pipeline_id = %returned_pipeline.id,
        tenant = %tenant_id.0,
        platform_version = %returned_pipeline.platform_version,
        "Updated pipeline platform_version to {}",
        returned_pipeline.platform_version
    );
    Ok(HttpResponse::Ok()
        .insert_header(CacheControl(vec![CacheDirective::NoCache]))
        .json(returned_pipeline))
}

/// Request body for the pipeline diff endpoint.
#[derive(Debug, Deserialize, ToSchema)]
pub struct PipelineDiffRequest {
    /// New SQL program code to compare against. If omitted, the pipeline's
    /// current program code is used.
    #[serde(default)]
    pub program_code: Option<String>,

    /// Runtime version to compile the new program with: a version tag
    /// (`vX.Y.Z`) or a 40-character git SHA. If omitted, the platform's default
    /// runtime is used.
    #[serde(default)]
    pub runtime_version: Option<String>,
}

/// Validate a program on the compiler service and return its raw response.
///
/// Only transport-level failures produce an error (`CompilerUnavailable`); SQL
/// and system errors are carried in the returned [`ValidateProgramResponse`], so
/// each caller can decide how to surface them. `ir` requests the program IR
/// (needed for computing a diff, unnecessary for plain validation).
async fn call_compiler_validate(
    common_config: &CommonConfig,
    program_config: serde_json::Value,
    program_code: String,
    ir: bool,
) -> Result<ValidateProgramResponse, ApiError> {
    let url = common_config.compiler_url("validate_program");
    let client = common_config.reqwest_client().await;
    let response = client
        .post(&url)
        .timeout(Duration::from_secs(
            common_config.sql_compilation_timeout_secs,
        ))
        .json(&ProgramValidationRequest {
            program_config,
            program_code,
            ir,
        })
        .send()
        .await
        .map_err(|e| {
            if e.is_timeout() {
                ApiError::CompilerTimeout {
                    timeout_secs: common_config.sql_compilation_timeout_secs,
                }
            } else {
                ApiError::CompilerUnavailable {
                    reason: format!("failed to reach the compiler service: {e}"),
                }
            }
        })?;
    if !response.status().is_success() {
        return Err(ApiError::CompilerUnavailable {
            reason: format!("compiler service returned status {}", response.status()),
        });
    }
    response
        .json::<ValidateProgramResponse>()
        .await
        .map_err(|e| ApiError::CompilerUnavailable {
            reason: format!("invalid response from the compiler service: {e}"),
        })
}

/// Compute Program Diff
///
/// Compute the diff between the pipeline's current program and a proposed new
/// version, without modifying or restarting the pipeline.
///
/// The diff lists the tables, views, and connectors that would be added,
/// removed, or modified. It is the same diff shown when approving changes during
/// bootstrapping, letting you preview the effect of a change before applying it.
///
/// The baseline is the pipeline's currently configured program compiled with its
/// runtime, not necessarily the program in the latest checkpoint (which may have
/// been produced by a different program or runtime version).
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    request_body(
        content = PipelineDiffRequest,
        description = "The proposed new SQL program and/or runtime version (both optional)"
    ),
    responses(
        (status = OK
            , description = "Diff successfully computed"
            , body = PipelineDiff),
        (status = NOT_FOUND
            , description = "Pipeline does not exist or its current program has not been compiled"
            , body = ErrorResponse),
        (status = BAD_REQUEST
            , description = "The new program failed to compile or the change cannot be bootstrapped"
            , body = ErrorResponse),
        (status = SERVICE_UNAVAILABLE
            , description = "The compiler service is unavailable"
            , body = ErrorResponse),
        (status = GATEWAY_TIMEOUT
            , description = "The compiler did not respond within the configured timeout"
            , body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/diff")]
pub(crate) async fn post_pipeline_diff(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    body: web::Json<PipelineDiffRequest>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let request = body.into_inner();

    // Load the pipeline together with its compiled program info.
    let pipeline = state.db.get_pipeline(*tenant_id, &pipeline_name).await?;

    // The current program must be successfully compiled and carry a dataflow IR.
    if pipeline.program_status != ProgramStatus::Success {
        return Err(ApiError::ProgramNotCompiled { pipeline_name }.into());
    }
    let Some(program_info_value) = &pipeline.program_info else {
        return Err(ApiError::ProgramNotCompiled { pipeline_name }.into());
    };
    let old_subset = diffable_program_info(program_info_value, "current", &pipeline_name)?;

    // Determine the new SQL program and runtime version.
    let new_program_code = request
        .program_code
        .unwrap_or_else(|| pipeline.program_code.clone());
    let runtime_version = match request.runtime_version {
        None => None,
        Some(selector) => Some(
            RuntimeSelector::try_from(selector)
                .map_err(|error| ApiError::InvalidRuntimeVersion { error })?,
        ),
    };
    let program_config = ProgramConfig {
        profile: None,
        cache: false,
        runtime_version,
        use_platform_compiler: false,
    };
    let program_config = serde_json::to_value(&program_config).map_err(|e| {
        ApiError::NewProgramCompilationFailed {
            error: format!("failed to serialize program configuration: {e}"),
        }
    })?;

    // Validate the new program on the compiler service, requesting the IR
    // (`ir = true`) because the diff is computed from it.
    let new_program_info_value =
        match call_compiler_validate(&state.common_config, program_config, new_program_code, true)
            .await?
        {
            ValidateProgramResponse::Success { program_info } => program_info,
            ValidateProgramResponse::SqlError { info } => {
                return Err(ApiError::InvalidNewProgramSql {
                    error: serde_json::to_string_pretty(&info.messages).unwrap_or_default(),
                }
                .into());
            }
            ValidateProgramResponse::SystemError { error } => {
                return Err(ApiError::NewProgramCompilationFailed { error }.into());
            }
        };
    let new_program_info: ProgramInfo =
        serde_json::from_value(new_program_info_value).map_err(|e| {
            ApiError::InvalidProgramInfo {
                error: format!("failed to parse the new program info: {e}"),
            }
        })?;
    let new_subset = new_program_info.into_pipeline_config_program_info();

    // Compute the diff between the current and the proposed program.
    let diff: PipelineDiff = compute_pipeline_diff(&old_subset, &new_subset).map_err(|e| {
        ApiError::BootstrapNotAllowed {
            error: e.to_string(),
        }
    })?;

    info!(
        pipeline = %pipeline_name,
        tenant = %tenant_id.0,
        "Computed pipeline diff"
    );
    Ok(HttpResponse::Ok()
        .insert_header(CacheControl(vec![CacheDirective::NoCache]))
        .json(diff))
}

/// Request body for the program validation endpoint.
#[derive(Debug, Deserialize, ToSchema)]
pub struct ValidateProgramRequest {
    /// SQL program code to validate.
    pub program_code: String,

    /// Runtime version to compile with: a version tag (`vX.Y.Z`) or a
    /// 40-character git SHA. If omitted, the platform's default runtime is used.
    #[serde(default)]
    pub runtime_version: Option<String>,

    /// Return the program IR (dataflow) in the response. `false` by default;
    /// most callers only need to know whether the program is valid.
    #[serde(default)]
    pub ir: bool,
}

/// Validate Program
///
/// Validate a SQL program by compiling it, without creating a pipeline or
/// building the pipeline binary. Reports SQL errors and warnings and the derived
/// schema and connectors. Set `ir` to also return the program IR (dataflow).
///
/// Note that this endpoint returns HTTP 200, regardless of whether validation
/// succeeds or fails. The validation result, including any compiler warnings and errors,
/// is encoded in the `ValidateProgramResponse` response body.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    request_body(
        content = ValidateProgramRequest,
        description = "The SQL program to validate, an optional runtime version, and whether to return the IR"
    ),
    responses(
        (status = OK
            , description = "Validation completed; the body reports success, SQL errors, or a system error"
            , body = ValidateProgramResponse),
        (status = BAD_REQUEST
            , description = "The requested runtime version is invalid"
            , body = ErrorResponse),
        (status = SERVICE_UNAVAILABLE
            , description = "The compiler service is unavailable"
            , body = ErrorResponse),
        (status = GATEWAY_TIMEOUT
            , description = "The compiler did not respond within the configured timeout"
            , body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/validate_program")]
pub(crate) async fn post_validate_program(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    body: web::Json<ValidateProgramRequest>,
) -> Result<HttpResponse, ManagerError> {
    let request = body.into_inner();

    let runtime_version = match request.runtime_version {
        None => None,
        Some(selector) => Some(
            RuntimeSelector::try_from(selector)
                .map_err(|error| ApiError::InvalidRuntimeVersion { error })?,
        ),
    };
    let program_config = ProgramConfig {
        profile: None,
        cache: false,
        runtime_version,
        use_platform_compiler: false,
    };
    let program_config = serde_json::to_value(&program_config).map_err(|e| {
        ApiError::NewProgramCompilationFailed {
            error: format!("failed to serialize program configuration: {e}"),
        }
    })?;

    let response = call_compiler_validate(
        &state.common_config,
        program_config,
        request.program_code,
        request.ir,
    )
    .await?;

    info!(tenant = %tenant_id.0, "Validated program");
    Ok(HttpResponse::Ok()
        .insert_header(CacheControl(vec![CacheDirective::NoCache]))
        .json(response))
}

/// Delete Pipeline
///
/// Delete an existing pipeline by name.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Pipeline successfully deleted"),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "Pipeline must be fully stopped and cleared to be deleted"
            , body = ErrorResponse
            , example = json!(examples::error_delete_restricted_to_fully_stopped())),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline CRUD"
)]
#[delete("/pipelines/{pipeline_name}")]
pub(crate) async fn delete_pipeline(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let pipeline_id = state.db.delete_pipeline(*tenant_id, &pipeline_name).await?;

    info!(
        pipeline = %pipeline_name,
        pipeline_id = %pipeline_id,
        tenant = %tenant_id.0,
        "Deleted pipeline"
    );
    Ok(HttpResponse::Ok().finish())
}

/// Start Pipeline
///
/// Start the pipeline asynchronously by updating the desired status.
///
/// The endpoint returns immediately after setting the desired status.
/// The procedure to get to the desired status is performed asynchronously.
/// Progress should be monitored by polling the pipeline `GET` endpoints.
///
/// Note the following:
/// - A stopped pipeline can be started through calling `/start?initial=running`,
///   `/start?initial=paused`, or `/start?initial=standby`.
/// - If the pipeline is already (being) started (provisioned), it will still return success
/// - It is not possible to call `/start` when the pipeline has already had `/stop` called and is
///   in the process of suspending or stopping.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        PostStartPipelineParameters
    ),
    responses(
        (status = ACCEPTED
            , description = "Action is accepted and is being performed"),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist, or `staged_program_version` is given and no program is staged"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "Action could not be performed"
            , body = ErrorResponse
            , example = json!(examples::error_illegal_pipeline_action())),
        (status = METHOD_NOT_ALLOWED
            , description = "`staged_program_version` is given and the unstable feature `staged_program` is not enabled"
            , body = ErrorResponse),
        (status = CONFLICT
            , description = "The staged program has a different version than `staged_program_version`"
            , body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/start")]
pub(crate) async fn post_pipeline_start(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    query: web::Query<PostStartPipelineParameters>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let PostStartPipelineParameters {
        initial,
        bootstrap_policy,
        silent_bootstrap,
        concurrent_bootstrap,
        dismiss_error,
        staged_program_version,
    } = query.into_inner();
    if staged_program_version.is_some() {
        check_staged_program_enabled("/start?staged_program_version")?;
    }

    let bootstrap_config = BootstrapConfig {
        bootstrap_policy: Some(bootstrap_policy),
        silent_bootstrap,
        concurrent_bootstrap,
    };
    bootstrap_config
        .validate()
        .map_err(|reason| ApiError::InvalidBootstrapConfig { reason })?;

    let initial_status = match initial.as_str() {
        "standby" => RuntimeDesiredStatus::Standby,
        "paused" => RuntimeDesiredStatus::Paused,
        "running" => RuntimeDesiredStatus::Running,
        _ => Err(ManagerError::from(ApiError::UnsupportedPipelineAction {
            action: format!("/start?initial={initial}"),
            reason: format!("unknown initial runtime desired status: {initial}"),
        }))?,
    };
    let db = &state.db;
    let pipeline_id = match staged_program_version {
        None => {
            db.set_deployment_resources_desired_status_provisioned(
                *tenant_id,
                &pipeline_name,
                initial_status,
                bootstrap_config,
                dismiss_error,
            )
            .await?
        }
        Some(staged_program_version) => {
            db.apply_staged_program_and_start(
                *tenant_id,
                &pipeline_name,
                Version(staged_program_version),
                initial_status,
                bootstrap_config,
                dismiss_error,
            )
            .await?
        }
    };

    info!(
        pipeline_id = %pipeline_id,
        pipeline = %pipeline_name,
        tenant = %tenant_id.0,
        "Accepted action: going to start pipeline as {}",
        initial
    );
    Ok(HttpResponse::Accepted().json(json!("Pipeline is starting")))
}

/// Stop Pipeline
///
/// Stop the pipeline asynchronously by updating the desired state.
///
/// There are two variants:
/// - `/stop?force=false` (default): the pipeline will first atomically checkpoint before
///   deprovisioning the compute resources. When resuming, the pipeline will start from this
//    checkpoint.
/// - `/stop?force=true`: the compute resources will be immediately deprovisioned. When resuming,
///   it will pick up the latest checkpoint made by the periodic checkpointer or by a prior
///   `/checkpoint` call.
///
/// The endpoint returns immediately after setting the desired state to `Suspended` for
/// `?force=false` or `Stopped` for `?force=true`. In the former case, once the pipeline has
/// successfully passes the `Suspending` state, the desired state will become `Stopped` as well.
/// The procedure to get to the desired state is performed asynchronously. Progress should be
/// monitored by polling the pipeline `GET` endpoints.
///
/// Note the following:
/// - The suspending that is done with `/stop?force=false` is not guaranteed to succeed:
///   - If an error is returned during the suspension, the pipeline will be forcefully stopped with
///     that error set
///   - Otherwise, it will keep trying to suspend, in which case it is possible to cancel suspending
///     by calling `/stop?force=true`
/// - `/stop?force=true` cannot be cancelled: the pipeline must first reach `Stopped` before another
///    action can be done
/// - A pipeline which is in the process of suspending or stopping can only be forcefully stopped
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        PostStopPipelineParameters
    ),
    responses(
        (status = ACCEPTED
            , description = "Action is accepted and is being performed"),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "Action could not be performed"
            , body = ErrorResponse
            , example = json!(examples::error_illegal_pipeline_action())),
        (status = SERVICE_UNAVAILABLE
            , description = "Action can not be performed (maybe because the pipeline is already suspended)"
            , body = ErrorResponse
        ),
        (status = METHOD_NOT_ALLOWED
            , description = "Action is not supported"
            , body = ErrorResponse
            , examples(
                ("Unsupported action" = (value = json!(examples::error_unsupported_pipeline_action()))),
            )
        ),
        (status = NOT_IMPLEMENTED
            , description = "Action is not implemented because it is only available in the Enterprise edition"
            , body = ErrorResponse
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/stop")]
pub(crate) async fn post_pipeline_stop(
    state: WebData<ServerState>,
    _client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    query: web::Query<PostStopPipelineParameters>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    if query.force {
        let pipeline_id = state
            .db
            .set_deployment_resources_desired_status_stopped(*tenant_id, &pipeline_name)
            .await?;
        info!(
            pipeline_id = %pipeline_id,
            pipeline = %pipeline_name,
            tenant = %tenant_id.0,
            "Accepted action: going to forcefully stop pipeline"
        );
        Ok(HttpResponse::Accepted().json(json!("Pipeline is forcefully stopping")))
    } else {
        #[cfg(not(feature = "feldera-enterprise"))]
        {
            Err(ManagerError::from(CommonError::EnterpriseFeature {
                feature: "stop?force=false".to_string(),
            }))?
        }
        #[cfg(feature = "feldera-enterprise")]
        {
            let (was_set, pipeline_id) = state
                .db
                .set_deployment_resources_desired_status_stopped_if_not_provisioned(
                    *tenant_id,
                    &pipeline_name,
                )
                .await?;
            if was_set {
                info!(
                    pipeline_id = %pipeline_id,
                    pipeline = %pipeline_name,
                    tenant = %tenant_id.0,
                    "Accepted action: going to forcefully stop pipeline because it is not provisioned"
                );
                Ok(HttpResponse::Accepted().json(json!("Pipeline is forcefully stopping")))
            } else {
                let response = state
                    .runner
                    .forward_http_request_to_pipeline_by_name(
                        _client.as_ref(),
                        *tenant_id,
                        &pipeline_name,
                        Method::POST,
                        "suspend",
                        "",
                        Some(Duration::from_secs(120)),
                        None,
                    )
                    .await;
                state
                    .db
                    .increment_notify_counter(*tenant_id, &pipeline_name)
                    .await?;
                if response
                    .as_ref()
                    .is_ok_and(|v| v.status() == actix_web::http::StatusCode::ACCEPTED)
                {
                    info!(
                        pipeline = %pipeline_name,
                        pipeline_id = %pipeline_id,
                        tenant = %tenant_id.0,
                        "Accepted action: going to non-forcefully stop pipeline"
                    );
                }
                response
            }
        }
    }
}

/// Dismiss Pipeline Deployment Error
///
/// Clears the `deployment_error` field of the pipeline, such that a subsequent call to
/// `/start?dismiss_error=false` succeeds. It will return an error if the pipeline is not fully
/// stopped (i.e., both current and desired status must be `Stopped`) AND a deployment error
/// is present.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name")
    ),
    responses(
        (status = OK
            , description = "Deployment error has been dismissed"),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "Action could not be performed"
            , body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/dismiss_error")]
pub(crate) async fn post_pipeline_dismiss_error(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    state
        .db
        .dismiss_deployment_error(*tenant_id, &pipeline_name)
        .await?;
    Ok(HttpResponse::Ok().json(json!("Pipeline deployment error has been dismissed")))
}

/// Clear Storage
///
/// Clears the pipeline storage asynchronously.
///
/// IMPORTANT: Clearing means disassociating the storage from the pipeline.
///            Depending on the storage type this can include its deletion.
///
/// It sets the storage state to `Clearing`, after which the clearing process is
/// performed asynchronously. Progress should be monitored by polling the pipeline
/// using the `GET` endpoints. An `/clear` cannot be cancelled.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name")
    ),
    responses(
        (status = ACCEPTED
            , description = "Action is accepted and is being performed"),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "Action could not be performed"
            , body = ErrorResponse
            , examples(
                ("Illegal action" = (value = json!(examples::error_illegal_pipeline_storage_action()))),
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/clear")]
pub(crate) async fn post_pipeline_clear(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let pipeline_id = state
        .db
        .transit_storage_status_to_clearing_if_not_cleared(*tenant_id, &pipeline_name)
        .await?;

    info!(
        pipeline_id = %pipeline_id,
        pipeline = %pipeline_name,
        tenant = %tenant_id.0,
        "Accepted storage action: going to clear storage of pipeline"
    );
    Ok(HttpResponse::Accepted().json(json!("Pipeline storage is being cleared")))
}

/// Stream Pipeline Logs
///
/// Retrieve logs of a pipeline as a stream.
///
/// Error lines can contain record values, for example the input of a parse error.
///
/// The logs stream catches up to the extent of the internally configured per-pipeline
/// circular logs buffer (limited to a certain byte size and number of lines, whichever
/// is reached first). After the catch-up, new lines are pushed whenever they become
/// available.
///
/// Pass `follow=false` to receive only the retained buffer: the response then ends instead
/// of waiting for new lines. It cannot be combined with `cursor`.
///
/// It is possible for the logs stream to end prematurely due to the API server temporarily losing
/// connection to the runner. In this case, it is needed to issue again a new request to this
/// endpoint.
///
/// The logs stream will end when the pipeline is deleted, or if the runner restarts. Note that in
/// both cases the logs will be cleared.
///
/// ## Resuming a stream
///
/// Supplying the `cursor` parameter asks for only the lines the caller is missing, rather
/// than the whole retained buffer. This matters on an unstable connection, where replaying
/// the buffer on every reconnect can consume the entire link and leave the caller unable to
/// reach the live tail.
///
/// A caller that supplies `cursor` is answered with three response headers:
///
/// ```text
/// feldera-logs-epoch: 0199c3f1-2d0a-7e84-b711-6f2c9a1d4e08
/// feldera-logs-seq: 41272
/// feldera-logs-gap: 0
/// ```
///
/// - `feldera-logs-epoch` identifies this lifetime of the logs buffer. Pass it back unchanged.
/// - `feldera-logs-seq` is the sequence number of the line preceding the response's first
///   log line.
/// - `feldera-logs-gap` counts lines that were discarded between the requested cursor and
///   the sequence number above, and which the caller will therefore never receive. Zero
///   means the resume is exact.
///
/// The body is log lines and nothing else, one per sequence number, so the caller's current
/// position is `feldera-logs-seq` plus the number of lines it has received. To reconnect,
/// pass `cursor=<epoch>:<position>`.
///
/// A 503 means the position could not be resolved. Retry it with the same cursor.
///
/// A pipeline's logs buffer is created when the runner first sees the pipeline and
/// discarded when the runner restarts or the pipeline is deleted, which is also when the
/// logs are cleared. Stopping and starting a pipeline leaves the buffer alone: the epoch
/// stays the same and the numbering continues across runs.
///
/// A cursor carrying an epoch from a buffer that no longer exists is not an error: it is
/// answered with a full catch-up and a gap naming what was lost, so a caller can never be
/// locked out of its logs by an old cursor.
///
/// Callers that supply `cursor` receive no informational lines in the body, which is what
/// makes the one-line-per-sequence-number correspondence exact. Callers that omit it get
/// the body they have always received, and no position headers.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("cursor" = Option<String>, Query, description = "Resume the stream after this position, \
            formatted as `<epoch>:<sequence>` and derived from a previous response's \
            `feldera-logs-epoch` and `feldera-logs-seq` headers. Omit for the whole retained \
            buffer with no position headers. Pass empty to start from the beginning of the \
            buffer and be told the position."),
        ("follow" = Option<bool>, Query, description = "Set to `false` to end the response \
            after the retained buffer instead of streaming new lines. Default: `true`. \
            Cannot be combined with `cursor`."),
        ("no_user_data" = Option<bool>, Query, description = "Set to true to remove the pipeline log lines with the target `feldera_user_data`. \
            Use `follow=false` for this snapshot. For a runtime without known support, the snapshot contains only manager lines. The default is false."),
    ),
    responses(
        (status = OK
            , description = "Pipeline logs retrieved successfully"
            , headers(("feldera-no-user-data" = bool, description = "The runner sends true when it filters the snapshot."))
            , content_type = "text/plain"
            , body = Vec<u8>),
        (status = BAD_REQUEST
            , description = "Invalid log query. Check the cursor and snapshot options."
            , body = ErrorResponse),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Runner response timeout" = (value = json!(examples::error_runner_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[get("/pipelines/{pipeline_name}/logs")]
pub(crate) async fn get_pipeline_logs(
    client: WebData<awc::Client>,
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    query: web::Query<LogsQuery>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    // Validated here rather than forwarded verbatim, so a malformed cursor is answered
    // without a runner round-trip and the runner's URL is built from a parsed value.
    let mode = query.request_mode()?;
    state
        .runner
        .http_streaming_logs_from_pipeline_by_name(&client, *tenant_id, &pipeline_name, mode)
        .await
}

/// Get Pipeline Deployment
///
/// Desired versus current CPU, memory, and storage per host, and the state of each change.
/// The pipeline's `deployment_status` is the lifecycle Feldera wants; this endpoint is what
/// exists in the runner's platform (for example Kubernetes) now.
///
/// `state` values follow Kubernetes
/// [kstatus](https://github.com/kubernetes-sigs/cli-utils/blob/master/pkg/kstatus/README.md):
/// `Current`, `InProgress`, `Failed`, `Terminating`, `NotFound`, and `Unknown`. `status.state`
/// summarizes `status.hosts`. Runners that do not observe their resources return the spec only.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Pipeline deployment retrieved successfully"
            , body = PipelineDeployment),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Runner response timeout" = (value = json!(examples::error_runner_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[get("/pipelines/{pipeline_name}/deployment")]
pub(crate) async fn get_pipeline_deployment(
    client: WebData<awc::Client>,
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    state
        .runner
        .get_deployment_from_pipeline(&client, *tenant_id, &path.into_inner())
        .await
}

#[derive(Debug, Serialize, Deserialize, ToSchema, IntoParams)]
pub struct PostPipelineTesting {
    #[serde(default)]
    pub set_platform_version: Option<String>,
}

/// Test Endpoint
///
/// This endpoint is used as part of the test harness. Only available if the `testing`
/// unstable feature is enabled. Do not use in production.
///
/// Deliberately excluded from the public OpenAPI spec (not in `ApiDoc`'s `paths()`): it is a
/// test-only hook, not a supported API. The route stays registered so the test harness can call it.
#[post("/pipelines/{pipeline_name}/testing")]
pub(crate) async fn post_pipeline_testing(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    query: web::Query<PostPipelineTesting>,
) -> Result<HttpResponse, ManagerError> {
    if !has_unstable_feature("testing") {
        Err(ApiError::UnsupportedPipelineAction {
            action: "/testing".to_string(),
            reason: "/testing endpoint is disabled. Set FELDERA_UNSTABLE_FEATURES=\"testing\" to enable.".to_string()
        })?;
    };

    let pipeline_name = path.into_inner();

    if let Some(platform_version) = &query.set_platform_version {
        state
            .db
            .testing_force_update_platform_version(*tenant_id, &pipeline_name, platform_version)
            .await?;
    }

    Ok(HttpResponse::Ok().finish())
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use crate::api::endpoints::pipeline_management::{
        backward_compatible_runtime_status_details, check_rust_udfs_allowed,
        remove_large_fields_from_program_info,
    };
    use crate::config::CommonConfig;
    use feldera_types::runtime_status::{ConnectorStats, RuntimeStatusDetails};
    use serde_json::json;

    /// `deployment_config` can only be changed by `PATCH`, alone, when resizing is enabled. `POST`
    /// and `PUT` accept it only unchanged, so a pipeline read with `GET` can be written back.
    #[actix_web::test]
    async fn deployment_config_requests() {
        use crate::api::main::ServerState;
        use crate::db::test::setup_pg;
        use crate::db::types::tenant::TenantId;
        use actix_web::{App, HttpMessage, test, web};
        use std::sync::Arc;

        use uuid::Uuid;

        crate::ensure_default_crypto_provider();
        let (db, _temp) = setup_pg().await;
        let db = Arc::new(db);
        let resize = json!({"resources": {"cpu_cores_min": 1.0}});
        let unset = json!({"resources": {
            "cpu_cores_min": null, "cpu_cores_max": null,
            "memory_min": null, "memory_max": null,
        }});
        let put = |deployment_config: serde_json::Value| json!({"name": "p", "program_code": "", "deployment_config": deployment_config});
        let cases = [
            // (resizing enabled, method, uri, body, expected status, expected error code)
            (
                false,
                "PATCH",
                "/pipelines/missing",
                json!({"deployment_config": resize}),
                405,
                Some("UnsupportedPipelineAction"),
            ),
            (
                true,
                "PATCH",
                "/pipelines/missing",
                json!({"deployment_config": resize}),
                404,
                Some("UnknownPipelineName"),
            ),
            (
                true,
                "PATCH",
                "/pipelines/missing",
                json!({"deployment_config": resize, "description": "d"}),
                400,
                Some("InvalidDeploymentPatch"),
            ),
            (
                true,
                "PATCH",
                "/pipelines/missing",
                json!({"deployment_config": resize, "runtime_config": {}}),
                400,
                Some("InvalidDeploymentPatch"),
            ),
            (
                true,
                "POST",
                "/pipelines",
                put(resize.clone()),
                400,
                Some("InvalidDeploymentPatch"),
            ),
            (
                true,
                "PUT",
                "/pipelines/p",
                put(resize.clone()),
                400,
                Some("InvalidDeploymentPatch"),
            ),
            (true, "PUT", "/pipelines/p", put(json!(null)), 201, None),
            // Written back as read: never started, so `deployment_config` is unset.
            (true, "PUT", "/pipelines/p", put(unset.clone()), 200, None),
            (
                true,
                "PUT",
                "/pipelines/p",
                put(resize.clone()),
                400,
                Some("InvalidDeploymentPatch"),
            ),
            // A null `deployment_config` is a regular PATCH.
            (
                true,
                "PATCH",
                "/pipelines/p",
                json!({"deployment_config": null, "description": "d"}),
                200,
                None,
            ),
        ];
        for (enabled, method, uri, body, expected_status, expected_code) in cases {
            let mut state = ServerState::test_state(db.clone()).await;
            state.config.enable_pipeline_resize = enabled;
            let app = test::init_service(
                App::new()
                    .app_data(web::Data::new(state))
                    .service(super::patch_pipeline)
                    .service(super::put_pipeline)
                    .service(super::post_pipeline),
            )
            .await;
            let req = test::TestRequest::default()
                .method(method.parse().unwrap())
                .uri(uri)
                .set_json(&body)
                .to_request();
            req.extensions_mut().insert(TenantId(Uuid::nil()));
            let resp = test::call_service(&app, req).await;
            let status = resp.status();
            let response: serde_json::Value = test::read_body_json(resp).await;
            assert_eq!(status, expected_status, "{method} {uri} {body}: {response}");
            if let Some(code) = expected_code {
                assert_eq!(response["error_code"], code, "{method} {uri} {body}");
            } else {
                assert_eq!(
                    response["deployment_config"],
                    json!(null),
                    "{method} {uri} {body}"
                );
            }
        }
    }

    /// With the unstable feature `staged_program` off (as in the tests), staging and applying
    /// fail, and a start without a staged version works as before. A discard stays possible.
    #[actix_web::test]
    async fn staged_program_requests_need_the_unstable_feature() {
        use crate::api::main::ServerState;
        use crate::db::test::setup_pg;
        use crate::db::types::tenant::TenantId;
        use actix_web::{App, HttpMessage, test, web};
        use std::sync::Arc;

        use uuid::Uuid;

        crate::ensure_default_crypto_provider();
        assert!(!crate::has_unstable_feature("staged_program"));
        let (db, _temp) = setup_pg().await;
        let db = Arc::new(db);
        let cases = [
            // (method, uri, body, expected status, expected error code)
            (
                "PUT",
                "/pipelines/p",
                json!({"name": "p", "program_code": ""}),
                201,
                None,
            ),
            (
                "PATCH",
                "/pipelines/p/staged",
                json!({"program_code": "x"}),
                405,
                Some("UnsupportedPipelineAction"),
            ),
            (
                "POST",
                "/pipelines/p/start?staged_program_version=2",
                json!(null),
                405,
                Some("UnsupportedPipelineAction"),
            ),
            (
                "DELETE",
                "/pipelines/p/staged",
                json!(null),
                404,
                Some("StagedProgramNotFound"),
            ),
            // A start without a staged version works as before.
            ("POST", "/pipelines/p/start", json!(null), 202, None),
        ];
        for (method, uri, body, expected_status, expected_code) in cases {
            let state = ServerState::test_state(db.clone()).await;
            let app = test::init_service(
                App::new()
                    .app_data(web::Data::new(state))
                    .service(super::put_pipeline)
                    .service(super::patch_staged_program)
                    .service(super::delete_staged_program)
                    .service(super::post_pipeline_start),
            )
            .await;
            let req = test::TestRequest::default()
                .method(method.parse().unwrap())
                .uri(uri)
                .set_json(&body)
                .to_request();
            req.extensions_mut().insert(TenantId(Uuid::nil()));
            let resp = test::call_service(&app, req).await;
            let status = resp.status();
            let response: serde_json::Value = test::read_body_json(resp).await;
            assert_eq!(status, expected_status, "{method} {uri}: {response}");
            if let Some(code) = expected_code {
                assert_eq!(response["error_code"], code, "{method} {uri}");
            }
        }
    }

    /// `POST`, `PUT`, and `PATCH` refuse a `runtime_config` that the runner refuses at start, and a
    /// `PATCH` of `deployment_config` refuses such a resize. A stored `runtime_config` still loads,
    /// and other fields can still be edited.
    #[actix_web::test]
    async fn runtime_config_limit_requests() {
        use crate::api::main::ServerState;
        use crate::db::test::setup_pg;
        use crate::db::types::tenant::TenantId;
        use actix_web::{App, HttpMessage, test, web};
        use std::sync::Arc;

        use uuid::Uuid;

        crate::ensure_default_crypto_provider();
        let (db, _temp) = setup_pg().await;
        let db = Arc::new(db);
        let pipeline = |name: &str, resources: serde_json::Value| json!({"name": name, "program_code": "", "runtime_config": {"resources": resources}});
        let patch =
            |resources: serde_json::Value| json!({"runtime_config": {"resources": resources}});
        let resize =
            |resources: serde_json::Value| json!({"deployment_config": {"resources": resources}});
        let cases = [
            // (limits set, method, uri, body, expected status)
            // Stored before the limits were set.
            (
                false,
                "POST",
                "/pipelines",
                pipeline("old", json!({"storage_class": "io2"})),
                201,
            ),
            (true, "GET", "/pipelines/old", json!(null), 200),
            (
                true,
                "PATCH",
                "/pipelines/old",
                json!({"description": "d"}),
                200,
            ),
            (
                true,
                "POST",
                "/pipelines",
                pipeline("p", json!({"storage_class": "gp3"})),
                201,
            ),
            (
                true,
                "POST",
                "/pipelines",
                pipeline("q", json!({"storage_class": "io2"})),
                400,
            ),
            (
                true,
                "PUT",
                "/pipelines/p",
                pipeline("p", json!({"volume_attributes_class": "fast"})),
                200,
            ),
            (
                true,
                "PUT",
                "/pipelines/p",
                pipeline("p", json!({"volume_attributes_class": "iops-4000"})),
                400,
            ),
            (
                true,
                "PUT",
                "/pipelines/r",
                pipeline("r", json!({"storage_max": "2G"})),
                400,
            ),
            (
                true,
                "PATCH",
                "/pipelines/p",
                patch(json!({"storage_max": "1G"})),
                200,
            ),
            (
                true,
                "PATCH",
                "/pipelines/p",
                patch(json!({"storage_max": "2G"})),
                400,
            ),
            (
                true,
                "PATCH",
                "/pipelines/p",
                patch(json!({"storage_min": "1G", "storage_max": "500M"})),
                400,
            ),
            (
                true,
                "PATCH",
                "/pipelines/old",
                patch(json!({"storage_class": "io2"})),
                400,
            ),
            (
                true,
                "POST",
                "/pipelines",
                pipeline("m", json!({"memory_max": "2G"})),
                400,
            ),
            // At the limit.
            (
                true,
                "PUT",
                "/pipelines/p",
                pipeline("p", json!({"memory_max": "1000M"})),
                200,
            ),
            (
                true,
                "PATCH",
                "/pipelines/p",
                patch(json!({"memory_max": "1001M"})),
                400,
            ),
            // The deprecated spelling is checked too.
            (
                true,
                "PATCH",
                "/pipelines/p",
                patch(json!({"memory_mb_max": 2000})),
                400,
            ),
            // On all installations.
            (
                false,
                "PATCH",
                "/pipelines/p",
                patch(json!({"memory_min": "2G", "memory_max": "1G"})),
                400,
            ),
            (
                true,
                "POST",
                "/pipelines",
                pipeline("a", json!({"storage_min": "500M", "storage_max": "1G"})),
                400,
            ),
            // Unset, storage autoscaling is not checked.
            (
                false,
                "POST",
                "/pipelines",
                pipeline("a", json!({"storage_min": "500M", "storage_max": "1G"})),
                201,
            ),
            // A resize is checked before the pipeline is looked up.
            (
                false,
                "PATCH",
                "/pipelines/missing",
                resize(json!({"storage_max": "2G"})),
                404,
            ),
            (
                true,
                "PATCH",
                "/pipelines/missing",
                resize(json!({"storage_max": "2G"})),
                400,
            ),
            (
                true,
                "PATCH",
                "/pipelines/missing",
                resize(json!({"volume_attributes_class": "iops-4000"})),
                400,
            ),
            (
                true,
                "PATCH",
                "/pipelines/missing",
                resize(json!({"memory_max": "2G"})),
                400,
            ),
            (
                true,
                "PATCH",
                "/pipelines/missing",
                resize(json!({"volume_attributes_class": "fast", "memory_max": "500M"})),
                404,
            ),
        ];
        for (limits, method, uri, body, expected_status) in cases {
            let mut state = ServerState::test_state(db.clone()).await;
            state.config.enable_pipeline_resize = true;
            if limits {
                state.config.upper_limit_memory_megabyte = Some(1000.0);
                state.config.enable_storage_autoscaling = Some(false);
                state.config.upper_limit_storage_megabyte = Some(1000.0);
                state.config.enable_storage_classes_allowlist = true;
                state.config.storage_classes = vec!["gp3".to_string()];
                state.config.enable_volume_attributes_classes_allowlist = true;
                state.config.volume_attributes_classes = vec!["fast".to_string()];
            }
            let app = test::init_service(
                App::new()
                    .app_data(web::Data::new(state))
                    .service(super::get_pipeline)
                    .service(super::patch_pipeline)
                    .service(super::put_pipeline)
                    .service(super::post_pipeline),
            )
            .await;
            let mut req = test::TestRequest::default()
                .method(method.parse().unwrap())
                .uri(uri);
            if !body.is_null() {
                req = req.set_json(&body);
            }
            let req = req.to_request();
            req.extensions_mut().insert(TenantId(Uuid::nil()));
            let resp = test::call_service(&app, req).await;
            let status = resp.status();
            let response: serde_json::Value = test::read_body_json(resp).await;
            assert_eq!(status, expected_status, "{method} {uri} {body}: {response}");
            if expected_status == 400 {
                let message = response["message"].as_str().unwrap();
                let (code, prefixes): (_, &[&str]) = match body.get("deployment_config") {
                    Some(_) => (
                        "InvalidDeploymentPatch",
                        &["Invalid deployment patch: resources."],
                    ),
                    None => (
                        "InvalidRuntimeConfig",
                        &[
                            "unsupported storage: resources.",
                            "unsupported memory: resources.",
                        ],
                    ),
                };
                assert_eq!(response["error_code"], code, "{response}");
                assert!(
                    prefixes.iter().any(|prefix| message.contains(prefix)),
                    "{message}"
                );
            }
        }
    }

    /// The API never returns the large program info fields. The circuit IR in
    /// particular reaches the pipeline through the program info artifact, so
    /// returning it here would be payload no client reads.
    #[test]
    fn large_program_info_fields_are_not_returned() {
        let program_info = json!({
            "schema": { "inputs": [], "outputs": [] },
            "main_rust": "fn main() {}",
            "udf_stubs": "",
            "dataflow": { "mir": {} },
            "circuit_ir": { "allOperators": [{ "operation": "Map" }] },
            "input_connectors": {},
            "output_connectors": {},
        });
        let returned = remove_large_fields_from_program_info(Some(program_info)).unwrap();
        let returned = returned.as_object().unwrap();

        for dropped in ["main_rust", "dataflow", "circuit_ir"] {
            assert!(
                !returned.contains_key(dropped),
                "'{dropped}' must not be returned by the API"
            );
        }
        // The fields clients do read survive.
        for kept in [
            "schema",
            "udf_stubs",
            "input_connectors",
            "output_connectors",
        ] {
            assert!(
                returned.contains_key(kept),
                "'{kept}' must still be returned"
            );
        }
    }

    #[test]
    fn test_backward_compatible_runtime_status_details() {
        for (input, expected) in [
            (None, None),
            (Some(json!(null)), Some(json!({}))),
            (
                Some(json!(false)),
                Some(json!({"reason": "Boolean: false"})),
            ),
            (Some(json!(123)), Some(json!({"reason": "Number: 123"}))),
            (Some(json!("abc")), Some(json!({"reason": "abc"}))),
            (
                Some(json!([1, 2, 3])),
                Some(json!({"reason": "Array: [Number(1), Number(2), Number(3)]"})),
            ),
            (Some(json!({"abc": "def"})), Some(json!({"abc": "def"}))),
            (
                Some(json!({"program_diff": "xyz"})),
                Some(json!({"approval_diff": { "program_diff": "xyz" }})),
            ),
            (
                Some(RuntimeStatusDetails::default().serialize_guaranteed()),
                Some(json!({})),
            ),
            (
                Some(RuntimeStatusDetails::new_only_reason("abc").serialize_guaranteed()),
                Some(json!({"reason": "abc"})),
            ),
            (
                Some(
                    RuntimeStatusDetails {
                        reason: Some("abc".to_string()),
                        connector_stats: Some(ConnectorStats {
                            num_errors: 123,
                            ..ConnectorStats::default()
                        }),
                        approval_diff: Some(json!({"a": "b"})),
                        memory_max: None,
                    }
                    .serialize_guaranteed(),
                ),
                Some(json!({
                    "reason": "abc",
                    "connector_stats": {
                        "num_errors": 123
                    },
                    "approval_diff": {
                        "a": "b"
                    }
                })),
            ),
        ] {
            assert_eq!(backward_compatible_runtime_status_details(input), expected);
        }
    }

    /// A pipeline write with Rust UDFs is refused only when the instance does not allow them.
    #[test]
    fn rust_udfs_need_permission() {
        let udf_rust = Some("pub fn f() {}".to_string());
        let udf_toml = Some("openssl-sys = \"0.9\"".to_string());
        let mut config = CommonConfig::test_config();
        assert!(check_rust_udfs_allowed(&config, &udf_rust, &udf_toml).is_ok());

        config.allow_rust_udfs = false;
        let error = check_rust_udfs_allowed(&config, &udf_rust, &None).unwrap_err();
        assert!(
            error.to_string().contains("Rust UDFs are not allowed"),
            "{error}"
        );
        assert!(check_rust_udfs_allowed(&config, &None, &udf_toml).is_err());
        assert!(check_rust_udfs_allowed(&config, &Some(String::new()), &None).is_ok());
        assert!(check_rust_udfs_allowed(&config, &None, &None).is_ok());
    }
}
