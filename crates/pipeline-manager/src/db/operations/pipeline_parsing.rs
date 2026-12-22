use crate::db::error::DBError;
use crate::db::types::monitor::{
    ExtendedPipelineMonitorEvent, PipelineMonitorEvent, PipelineMonitorEventId,
};
use crate::db::types::pipeline::{
    ClientMetadata, ExtendedPipelineDescr, ExtendedPipelineDescrEventInfo,
    ExtendedPipelineDescrMonitoring, PipelineId, StagedProgram, StagedProgramStatus,
    parse_string_as_bootstrap_config, parse_string_as_runtime_desired_status,
    parse_string_as_runtime_status,
};
use crate::db::types::program::{ProgramError, ProgramStatus};
use crate::db::types::resources_status::{ResourcesDesiredStatus, ResourcesStatus};
use crate::db::types::storage::StorageStatus;
use crate::db::types::utils::{
    validate_deployment_config, validate_program_config, validate_runtime_config,
    validate_storage_status_details,
};
use crate::db::types::version::Version;
use crate::diagnostic_redaction::{
    redact_connection_credentials, redact_connection_credentials_in_json,
};
use chrono::{DateTime, Utc};
use feldera_types::error::{ErrorResponse, debug_detail};
use feldera_types::runtime_status::{BootstrapConfig, RuntimeDesiredStatus, RuntimeStatus};
use tokio_postgres::Row;
use tracing::{debug, error};
use uuid::Uuid;

/// Every pipeline table column, in the order expected when parsing a row into a
/// complete [`ExtendedPipelineDescr`] (used by detailed single-pipeline reads).
pub const PIPELINE_COLUMNS_ALL: &str =
    "p.id, p.name, p.client_metadata, p.created_at, p.version, p.platform_version, p.runtime_config,
     p.program_code, p.udf_rust, p.udf_toml, p.program_config, p.program_version, p.program_status,
     p.program_status_since, p.program_error, p.program_info,
     p.program_binary_source_checksum, p.program_binary_integrity_checksum, p.program_info_integrity_checksum,
     p.deployment_error, p.deployment_config, p.deployment_location, p.refresh_version,
     p.storage_status, p.storage_status_details, p.deployment_id, p.deployment_initial,
     p.deployment_resources_status, p.deployment_resources_status_details, p.deployment_resources_status_since,
     p.deployment_resources_desired_status, p.deployment_resources_desired_status_since,
     p.deployment_runtime_status, p.deployment_runtime_status_details, p.deployment_runtime_status_since,
     p.deployment_runtime_desired_status, p.deployment_runtime_desired_status_since, p.bootstrap_policy,
     p.staged_program_code, p.staged_udf_rust, p.staged_udf_toml, p.staged_program_config,
     p.staged_platform_version, p.staged_program_version, p.staged_program_status,
     p.staged_program_status_since, p.staged_program_error, p.staged_program_info,
     p.staged_program_binary_source_checksum, p.staged_program_binary_integrity_checksum,
     p.staged_program_info_integrity_checksum, p.max_program_version
     ";

/// Subset of pipeline columns needed to parse a row into an
/// [`ExtendedPipelineDescrMonitoring`]. It drops the heavy program-source and
/// deployment-config fields that monitoring does not need.
pub const PIPELINE_COLUMNS_MONITORING: &str =
    "p.id, p.name, p.client_metadata, p.created_at, p.version, p.platform_version, p.runtime_config,
     p.program_config, p.program_version, p.program_status, p.program_status_since,
     p.deployment_error, p.deployment_config, p.deployment_location, p.refresh_version,
     p.storage_status, p.storage_status_details, p.deployment_id, p.deployment_initial,
     p.deployment_resources_status, p.deployment_resources_status_since,
     p.deployment_resources_desired_status, p.deployment_resources_desired_status_since,
     p.deployment_runtime_status, p.deployment_runtime_status_details, p.deployment_runtime_status_since,
     p.deployment_runtime_desired_status, p.deployment_runtime_desired_status_since, p.bootstrap_policy,
     p.staged_platform_version, p.staged_program_version, p.staged_program_status,
     p.staged_program_status_since
     ";

/// The columns that decide a program status transition, for [`parse_pipeline_row_program_status`].
pub const PIPELINE_COLUMNS_PROGRAM_STATUS: &str =
    "p.program_version, p.program_status, p.program_error, p.refresh_version,
     p.deployment_resources_status,
     p.staged_platform_version, p.staged_program_version, p.staged_program_status,
     p.staged_program_status_since, p.staged_program_error
     ";

/// Minimal subset of pipeline columns used to parse a row into an
/// [`ExtendedPipelineDescrEventInfo`]: only the status fields recorded with a
/// pipeline monitor event.
pub const PIPELINE_COLUMNS_EVENT_INFO: &str = "p.id,
     p.program_status,
     p.storage_status,
     p.storage_status_details,
     p.deployment_error,
     p.deployment_resources_status,
     p.deployment_resources_status_details,
     p.deployment_resources_desired_status,
     p.deployment_runtime_status,
     p.deployment_runtime_status_details,
     p.deployment_runtime_desired_status
     ";

/// How much of the program information a full read of a pipeline row keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProgramInfoFields {
    /// Every field.
    All,
    /// Every field except the generated Rust, the dataflow graph and the circuit IR, which
    /// are skipped in the JSON text and never held in memory.
    WithoutLargeFields,
}

/// The fields of the program information that [`ProgramInfoFields::WithoutLargeFields`] leaves out.
pub const LARGE_PROGRAM_INFO_FIELDS: [&str; 3] = ["main_rust", "dataflow", "circuit_ir"];

#[rustfmt::skip]
pub fn parse_pipeline_row_all(
    row: &Row,
    program_info_fields: ProgramInfoFields,
) -> Result<ExtendedPipelineDescr, DBError> {
    // Destructuring is deliberate: adding a `ClientMetadata` field fails to
    // compile here until it is read out into the descriptor.
    let ClientMetadata { description, tags } = parse_from_row_client_metadata(row);
    Ok(ExtendedPipelineDescr {
        id: parse_from_row_id(row),
        name: parse_from_row_name(row),
        description,
        tags,
        created_at: parse_from_row_created_at(row),
        version: parse_from_row_version(row),
        platform_version: parse_from_row_platform_version(row),
        runtime_config: parse_from_row_runtime_config(row)?,
        program_code: parse_from_row_program_code(row),
        udf_rust: parse_from_row_udf_rust(row),
        udf_toml: parse_from_row_udf_toml(row),
        program_config: parse_from_row_program_config(row)?,
        program_version: parse_from_row_program_version(row),
        program_status: parse_from_row_program_status(row)?,
        program_status_since: parse_from_row_program_status_since(row),
        program_error: parse_from_row_program_error(row),
        program_info: parse_from_row_program_info(row, "program_info", program_info_fields)?,
        program_binary_source_checksum: parse_from_row_program_binary_source_checksum(row),
        program_binary_integrity_checksum: parse_from_row_program_binary_integrity_checksum(row),
        program_info_integrity_checksum: parse_from_row_program_info_integrity_checksum(row),
        deployment_error: parse_from_row_deployment_error(row)?,
        deployment_config: parse_from_row_deployment_config(row)?,
        deployment_location: parse_from_row_deployment_location(row),
        refresh_version: parse_from_row_refresh_version(row),
        storage_status: parse_from_row_storage_status(row)?,
        storage_status_details: parse_from_row_storage_status_details(row)?,
        deployment_id: parse_from_row_deployment_id(row),
        deployment_initial: parse_from_row_deployment_initial(row)?,
        bootstrap_policy: parse_from_row_bootstrap_config(row)?,
        deployment_resources_status: parse_from_row_deployment_resources_status(row)?,
        deployment_resources_status_since: parse_from_row_deployment_resources_status_since(row),
        deployment_resources_status_details: parse_from_row_deployment_resources_status_details(row)?,
        deployment_resources_desired_status: parse_from_row_deployment_resources_desired_status(row)?,
        deployment_resources_desired_status_since: parse_from_row_deployment_resources_desired_status_since(row),
        deployment_runtime_status: parse_from_row_deployment_runtime_status(row)?,
        deployment_runtime_status_details: parse_from_row_deployment_runtime_status_details(row)?,
        deployment_runtime_status_since: parse_from_row_deployment_runtime_status_since(row),
        deployment_runtime_desired_status: parse_from_row_deployment_runtime_desired_status(row)?,
        deployment_runtime_desired_status_since: parse_from_row_deployment_runtime_desired_status_since(row),
        staged_program: parse_from_row_staged_program(row, program_info_fields)?,
        max_program_version: Version(row.get("max_program_version")),
    })
}

#[rustfmt::skip]
pub fn parse_pipeline_row_monitoring(row: &Row) -> Result<ExtendedPipelineDescrMonitoring, DBError> {
    // Destructuring is deliberate: adding a `ClientMetadata` field fails to
    // compile here until it is read out into the descriptor.
    let ClientMetadata { description, tags } = parse_from_row_client_metadata(row);
    Ok(ExtendedPipelineDescrMonitoring {
        id: parse_from_row_id(row),
        name: parse_from_row_name(row),
        description,
        tags,
        created_at: parse_from_row_created_at(row),
        version: parse_from_row_version(row),
        platform_version: parse_from_row_platform_version(row),
        runtime_config: parse_from_row_runtime_config(row)?,
        program_config: parse_from_row_program_config(row)?,
        program_version: parse_from_row_program_version(row),
        program_status: parse_from_row_program_status(row)?,
        program_status_since: parse_from_row_program_status_since(row),
        deployment_error: parse_from_row_deployment_error(row)?,
        deployment_config: parse_from_row_deployment_config(row)?,
        deployment_location: parse_from_row_deployment_location(row),
        refresh_version: parse_from_row_refresh_version(row),
        storage_status: parse_from_row_storage_status(row)?,
        storage_status_details: parse_from_row_storage_status_details(row)?,
        deployment_id: parse_from_row_deployment_id(row),
        deployment_initial: parse_from_row_deployment_initial(row)?,
        bootstrap_policy: parse_from_row_bootstrap_config(row)?,
        deployment_resources_status: parse_from_row_deployment_resources_status(row)?,
        deployment_resources_status_since: parse_from_row_deployment_resources_status_since(row),
        deployment_resources_desired_status: parse_from_row_deployment_resources_desired_status(row)?,
        deployment_resources_desired_status_since: parse_from_row_deployment_resources_desired_status_since(row),
        deployment_runtime_status: parse_from_row_deployment_runtime_status(row)?,
        deployment_runtime_status_details: parse_from_row_deployment_runtime_status_details(row)?,
        deployment_runtime_status_since: parse_from_row_deployment_runtime_status_since(row),
        deployment_runtime_desired_status: parse_from_row_deployment_runtime_desired_status(row)?,
        deployment_runtime_desired_status_since: parse_from_row_deployment_runtime_desired_status_since(row),
        staged_program: parse_from_row_staged_program_status(row)?,
    })
}

/// The state of the active or the staged program that a program status transition starts from.
pub struct ProgramStatusDescr {
    /// The program is the staged one.
    pub is_staged: bool,
    pub program_version: Version,
    pub program_status: ProgramStatus,
    pub program_error: ProgramError,
    pub refresh_version: Version,
    pub deployment_resources_status: ResourcesStatus,
}

/// Parses the state of the program with version `program_version`: the staged program if it has
/// that version, and the active program otherwise.
pub fn parse_pipeline_row_program_status(
    row: &Row,
    program_version: Version,
) -> Result<ProgramStatusDescr, DBError> {
    let staged = parse_from_row_staged_program_status(row)?
        .filter(|staged| staged.program_version == program_version);
    let is_staged = staged.is_some();
    let (program_version, program_status, program_error) = match staged {
        Some(staged) => (
            staged.program_version,
            staged.program_status,
            deserialize_program_error_with_default(&row.get::<_, String>("staged_program_error")),
        ),
        None => (
            parse_from_row_program_version(row),
            parse_from_row_program_status(row)?,
            parse_from_row_program_error(row),
        ),
    };
    Ok(ProgramStatusDescr {
        is_staged,
        program_version,
        program_status,
        program_error,
        refresh_version: parse_from_row_refresh_version(row),
        deployment_resources_status: parse_from_row_deployment_resources_status(row)?,
    })
}

#[rustfmt::skip]
pub fn parse_pipeline_row_event_info(row: &Row) -> Result<ExtendedPipelineDescrEventInfo, DBError> {
    Ok(ExtendedPipelineDescrEventInfo {
        id: parse_from_row_id(row),
        program_status: parse_from_row_program_status(row)?,
        storage_status: parse_from_row_storage_status(row)?,
        storage_status_details: parse_from_row_storage_status_details(row)?,
        deployment_error: parse_from_row_deployment_error(row)?,
        deployment_resources_status: parse_from_row_deployment_resources_status(row)?,
        deployment_resources_status_details: parse_from_row_deployment_resources_status_details(row)?,
        deployment_resources_desired_status: parse_from_row_deployment_resources_desired_status(row)?,
        deployment_runtime_status: parse_from_row_deployment_runtime_status(row)?,
        deployment_runtime_status_details: parse_from_row_deployment_runtime_status_details(row)?,
        deployment_runtime_desired_status: parse_from_row_deployment_runtime_desired_status(row)?,
    })
}

/// All pipeline monitor event columns.
pub const PIPELINE_EVENT_COLUMNS_ALL: &str =
    "e.event_id, e.recorded_at,
     e.deployment_resources_status, e.deployment_resources_status_details, e.deployment_resources_desired_status,
     e.deployment_runtime_status, e.deployment_runtime_status_details, e.deployment_runtime_desired_status,
     e.deployment_error IS NOT NULL AS deployment_has_error, e.deployment_error,
     e.program_status,
     e.storage_status, e.storage_status_details";

/// Only the status pipeline monitor event columns.
pub const PIPELINE_EVENT_COLUMNS_SHORT: &str = "e.event_id, e.recorded_at,
    e.deployment_resources_status, e.deployment_resources_desired_status,
    e.deployment_runtime_status, e.deployment_runtime_desired_status,
    e.deployment_error IS NOT NULL AS deployment_has_error,
    e.program_status,
    e.storage_status";

pub fn parse_pipeline_event_row_extended(
    row: &Row,
) -> Result<ExtendedPipelineMonitorEvent, DBError> {
    Ok(ExtendedPipelineMonitorEvent {
        event_id: parse_from_row_event_id(row),
        recorded_at: parse_from_row_recorded_at(row),
        deployment_resources_status: parse_from_row_deployment_resources_status(row)?,
        deployment_resources_status_details: parse_from_row_deployment_resources_status_details(
            row,
        )?,
        deployment_resources_desired_status: parse_from_row_deployment_resources_desired_status(
            row,
        )?,
        deployment_runtime_status: parse_from_row_deployment_runtime_status(row)?,
        deployment_runtime_status_details: parse_from_row_deployment_runtime_status_details(row)?,
        deployment_runtime_desired_status: parse_from_row_deployment_runtime_desired_status(row)?,
        deployment_has_error: parse_from_row_deployment_has_error(row),
        deployment_error: parse_from_row_deployment_error(row)?,
        program_status: parse_from_row_program_status(row)?,
        storage_status: parse_from_row_storage_status(row)?,
        storage_status_details: parse_from_row_storage_status_details(row)?,
    })
}

pub fn parse_pipeline_event_row_short(row: &Row) -> Result<PipelineMonitorEvent, DBError> {
    Ok(PipelineMonitorEvent {
        event_id: parse_from_row_event_id(row),
        recorded_at: parse_from_row_recorded_at(row),
        deployment_resources_status: parse_from_row_deployment_resources_status(row)?,
        deployment_resources_desired_status: parse_from_row_deployment_resources_desired_status(
            row,
        )?,
        deployment_runtime_status: parse_from_row_deployment_runtime_status(row)?,
        deployment_runtime_desired_status: parse_from_row_deployment_runtime_desired_status(row)?,
        deployment_has_error: parse_from_row_deployment_has_error(row),
        program_status: parse_from_row_program_status(row)?,
        storage_status: parse_from_row_storage_status(row)?,
    })
}

fn parse_from_row_id(row: &Row) -> PipelineId {
    PipelineId(row.get("id"))
}

fn parse_from_row_name(row: &Row) -> String {
    row.get("name")
}

fn parse_from_row_client_metadata(row: &Row) -> ClientMetadata {
    ClientMetadata::from_db_string(row.get::<_, &str>("client_metadata"))
}

fn parse_from_row_created_at(row: &Row) -> DateTime<Utc> {
    row.get("created_at")
}

fn parse_from_row_version(row: &Row) -> Version {
    Version(row.get("version"))
}

fn parse_from_row_platform_version(row: &Row) -> String {
    row.get("platform_version")
}

fn parse_from_row_runtime_config(row: &Row) -> Result<serde_json::Value, DBError> {
    // Runtime configuration: RuntimeConfig
    let runtime_config = deserialize_json_value(row.get("runtime_config"))?;
    let _ = validate_runtime_config(&runtime_config, true); // Prints to log if validation failed
    Ok(runtime_config)
}

fn parse_from_row_program_code(row: &Row) -> String {
    row.get("program_code")
}

fn parse_from_row_udf_rust(row: &Row) -> String {
    row.get("udf_rust")
}

fn parse_from_row_udf_toml(row: &Row) -> String {
    row.get("udf_toml")
}

fn parse_from_row_program_config(row: &Row) -> Result<serde_json::Value, DBError> {
    // Program configuration: ProgramConfig
    let program_config = deserialize_json_value(row.get("program_config"))?;
    let _ = validate_program_config(&program_config, true); // Prints to log if validation failed
    Ok(program_config)
}

fn parse_from_row_program_version(row: &Row) -> Version {
    Version(row.get("program_version"))
}

fn parse_from_row_program_status(row: &Row) -> Result<ProgramStatus, DBError> {
    row.get::<_, String>("program_status").try_into()
}

fn parse_from_row_program_status_since(row: &Row) -> DateTime<Utc> {
    row.get("program_status_since")
}

/// Deserializes the string of JSON as an [`ProgramError`] with a default if deserialization fails.
fn parse_from_row_program_error(row: &Row) -> ProgramError {
    deserialize_program_error_with_default(&row.get::<_, String>("program_error"))
}

/// Reads a program information column. The value is not checked against `ProgramInfo`:
/// each caller that needs the typed form deserializes it, and reports the error, itself.
fn parse_from_row_program_info(
    row: &Row,
    column: &str,
    fields: ProgramInfoFields,
) -> Result<Option<serde_json::Value>, DBError> {
    let Some(text) = row.get::<_, Option<&str>>(column) else {
        return Ok(None);
    };
    match fields {
        ProgramInfoFields::All => deserialize_json_value(text).map(Some),
        ProgramInfoFields::WithoutLargeFields => {
            feldera_types::deep_json::from_str::<WithoutLargeProgramInfoFields>(text)
                .map(|value| Some(value.0))
                .map_err(|e| DBError::InvalidJsonData {
                    data: text.chars().take(200).collect(),
                    error: format!("unable to deserialize the program info as JSON due to: {e}"),
                })
        }
    }
}

/// A JSON value read without the entries of [`LARGE_PROGRAM_INFO_FIELDS`] of its top-level object.
struct WithoutLargeProgramInfoFields(serde_json::Value);

impl<'de> serde::Deserialize<'de> for WithoutLargeProgramInfoFields {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct TopLevel;

        impl<'de> serde::de::Visitor<'de> for TopLevel {
            type Value = serde_json::Value;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut object = serde_json::Map::new();
                while let Some(key) = map.next_key::<String>()? {
                    if LARGE_PROGRAM_INFO_FIELDS.contains(&key.as_str()) {
                        map.next_value::<serde::de::IgnoredAny>()?;
                    } else {
                        object.insert(key, map.next_value()?);
                    }
                }
                Ok(serde_json::Value::Object(object))
            }
        }

        deserializer.deserialize_map(TopLevel).map(Self)
    }
}

fn parse_from_row_program_binary_source_checksum(row: &Row) -> Option<String> {
    row.get("program_binary_source_checksum")
}

fn parse_from_row_program_binary_integrity_checksum(row: &Row) -> Option<String> {
    row.get("program_binary_integrity_checksum")
}

fn parse_from_row_program_info_integrity_checksum(row: &Row) -> Option<String> {
    row.get("program_info_integrity_checksum")
}

/// Status of the staged program, if one is staged.
fn parse_from_row_staged_program_status(row: &Row) -> Result<Option<StagedProgramStatus>, DBError> {
    let Some(program_version) = row.get::<_, Option<i64>>("staged_program_version") else {
        return Ok(None);
    };
    Ok(Some(StagedProgramStatus {
        platform_version: row.get("staged_platform_version"),
        program_version: Version(program_version),
        program_status: row.get::<_, String>("staged_program_status").try_into()?,
        program_status_since: row.get("staged_program_status_since"),
    }))
}

/// The staged program, if one is staged.
fn parse_from_row_staged_program(
    row: &Row,
    program_info_fields: ProgramInfoFields,
) -> Result<Option<StagedProgram>, DBError> {
    let Some(status) = parse_from_row_staged_program_status(row)? else {
        return Ok(None);
    };
    let program_info =
        parse_from_row_program_info(row, "staged_program_info", program_info_fields)?;
    Ok(Some(StagedProgram {
        program_code: row.get("staged_program_code"),
        udf_rust: row.get("staged_udf_rust"),
        udf_toml: row.get("staged_udf_toml"),
        program_config: deserialize_json_value(row.get("staged_program_config"))?,
        platform_version: status.platform_version,
        program_version: status.program_version,
        program_status: status.program_status,
        program_status_since: status.program_status_since,
        program_error: deserialize_program_error_with_default(
            &row.get::<_, String>("staged_program_error"),
        ),
        program_info,
        program_binary_source_checksum: row.get("staged_program_binary_source_checksum"),
        program_binary_integrity_checksum: row.get("staged_program_binary_integrity_checksum"),
        program_info_integrity_checksum: row.get("staged_program_info_integrity_checksum"),
    }))
}

fn parse_from_row_deployment_error(row: &Row) -> Result<Option<ErrorResponse>, DBError> {
    // Deployment error: ErrorResponse
    let deployment_error = match row.get::<_, Option<String>>("deployment_error") {
        None => None,
        Some(s) => Some(deserialize_error_response(&s)?),
    };
    Ok(deployment_error)
}

fn parse_from_row_deployment_config(row: &Row) -> Result<Option<serde_json::Value>, DBError> {
    // Deployment configuration: PipelineConfig
    let deployment_config = match row.get::<_, Option<String>>("deployment_config") {
        None => None,
        Some(s) => Some(deserialize_json_value(&s)?),
    };
    if let Some(value) = &deployment_config {
        let _ = validate_deployment_config(value); // Prints to log if validation failed
    }
    Ok(deployment_config)
}

fn parse_from_row_deployment_location(row: &Row) -> Option<String> {
    row.get("deployment_location")
}

fn parse_from_row_refresh_version(row: &Row) -> Version {
    Version(row.get("refresh_version"))
}

fn parse_from_row_storage_status(row: &Row) -> Result<StorageStatus, DBError> {
    row.get::<_, String>("storage_status").try_into()
}

fn parse_from_row_storage_status_details(row: &Row) -> Result<Option<serde_json::Value>, DBError> {
    // Storage status details: StorageStatusDetails
    let storage_status_details = match row.get::<_, Option<String>>("storage_status_details") {
        None => None,
        Some(s) => Some(deserialize_diagnostic_json(&s)?),
    };
    if let Some(value) = &storage_status_details {
        let _ = validate_storage_status_details(value); // Prints to log if validation failed
    }
    Ok(storage_status_details)
}

fn parse_from_row_deployment_id(row: &Row) -> Option<Uuid> {
    row.get("deployment_id")
}

fn parse_from_row_deployment_initial(row: &Row) -> Result<Option<RuntimeDesiredStatus>, DBError> {
    Ok(match row.get::<_, Option<String>>("deployment_initial") {
        None => None,
        Some(s) => Some(parse_string_as_runtime_desired_status(s)?),
    })
}

fn parse_from_row_deployment_resources_status(row: &Row) -> Result<ResourcesStatus, DBError> {
    row.get::<_, String>("deployment_resources_status")
        .try_into()
}

fn parse_from_row_deployment_resources_status_details(
    row: &Row,
) -> Result<Option<serde_json::Value>, DBError> {
    // Deployment resources status details
    Ok(
        match row.get::<_, Option<String>>("deployment_resources_status_details") {
            None => None,
            Some(s) => Some(deserialize_diagnostic_json(&s)?),
        },
    )
}

fn parse_from_row_deployment_resources_status_since(row: &Row) -> DateTime<Utc> {
    row.get("deployment_resources_status_since")
}

fn parse_from_row_deployment_resources_desired_status(
    row: &Row,
) -> Result<ResourcesDesiredStatus, DBError> {
    row.get::<_, String>("deployment_resources_desired_status")
        .try_into()
}

fn parse_from_row_deployment_resources_desired_status_since(row: &Row) -> DateTime<Utc> {
    row.get("deployment_resources_desired_status_since")
}

fn parse_from_row_deployment_runtime_status(row: &Row) -> Result<Option<RuntimeStatus>, DBError> {
    Ok(
        match row.get::<_, Option<String>>("deployment_runtime_status") {
            None => None,
            Some(s) => Some(parse_string_as_runtime_status(s)?),
        },
    )
}

fn parse_from_row_deployment_runtime_status_details(
    row: &Row,
) -> Result<Option<serde_json::Value>, DBError> {
    Ok(
        match row.get::<_, Option<String>>("deployment_runtime_status_details") {
            None => None,
            Some(s) => Some(deserialize_diagnostic_json(&s)?),
        },
    )
}

fn parse_from_row_deployment_runtime_status_since(row: &Row) -> Option<DateTime<Utc>> {
    row.get::<_, Option<DateTime<Utc>>>("deployment_runtime_status_since")
}

fn parse_from_row_deployment_runtime_desired_status(
    row: &Row,
) -> Result<Option<RuntimeDesiredStatus>, DBError> {
    Ok(
        match row.get::<_, Option<String>>("deployment_runtime_desired_status") {
            None => None,
            Some(s) => Some(parse_string_as_runtime_desired_status(s)?),
        },
    )
}

fn parse_from_row_deployment_runtime_desired_status_since(row: &Row) -> Option<DateTime<Utc>> {
    row.get("deployment_runtime_desired_status_since")
}

fn parse_from_row_bootstrap_config(row: &Row) -> Result<Option<BootstrapConfig>, DBError> {
    Ok(match row.get::<_, Option<String>>("bootstrap_policy") {
        None => None,
        Some(s) => Some(parse_string_as_bootstrap_config(s)?),
    })
}

fn parse_from_row_event_id(row: &Row) -> PipelineMonitorEventId {
    PipelineMonitorEventId(row.get("event_id"))
}

fn parse_from_row_recorded_at(row: &Row) -> DateTime<Utc> {
    row.get::<_, DateTime<Utc>>("recorded_at")
}

fn parse_from_row_deployment_has_error(row: &Row) -> bool {
    row.get::<_, bool>("deployment_has_error")
}

/// A stored diagnostic as JSON, with URL passwords replaced: a row written
/// before the secret fix, or by a pipeline on an older runtime, can hold one.
fn deserialize_diagnostic_json(s: &str) -> Result<serde_json::Value, DBError> {
    let mut value = deserialize_json_value(s)?;
    redact_connection_credentials_in_json(&mut value);
    Ok(value)
}

/// Parses string as a JSON value of any nesting depth: the program info holds the circuit IR.
fn deserialize_json_value(s: &str) -> Result<serde_json::Value, DBError> {
    feldera_types::deep_json::from_str::<serde_json::Value>(s).map_err(|e| {
        DBError::InvalidJsonData {
            data: s.to_string(),
            error: format!("unable to deserialize data string as JSON due to: {e}"),
        }
    })
}

/// Serializes the [`ProgramError`] as a string of JSON.
pub fn serialize_program_error(program_error: &ProgramError) -> Result<String, DBError> {
    serde_json::to_string(program_error).map_err(|e| DBError::FailedToSerializeProgramError {
        error: e.to_string(),
    })
}

/// Serializes the [`ErrorResponse`] as a string of JSON.
///
/// A URL password in the message or the details is stored as `[REDACTED]`:
/// a pipeline on a runtime from before the secret fix still reports one.
pub(crate) fn serialize_error_response(error_response: &ErrorResponse) -> Result<String, DBError> {
    let mut details = error_response.details.clone();
    redact_connection_credentials_in_json(&mut details);
    let error_response = ErrorResponse {
        message: redact_connection_credentials(&error_response.message).into_owned(),
        error_code: error_response.error_code.clone(),
        details,
    };
    serde_json::to_string(&error_response).map_err(|e| DBError::FailedToSerializeErrorResponse {
        error: e.to_string(),
    })
}

/// Deserializes the string of JSON as an [`ErrorResponse`].
pub fn deserialize_error_response(s: &str) -> Result<ErrorResponse, DBError> {
    let json_value = deserialize_diagnostic_json(s)?;
    let error_response: ErrorResponse =
        serde_json::from_value(json_value.clone()).map_err(|e| DBError::InvalidErrorResponse {
            value: json_value,
            error: e.to_string(),
        })?;
    Ok(error_response)
}

/// Deserializes the string of JSON as an [`ProgramError`].
fn deserialize_program_error(s: &str) -> Result<ProgramError, DBError> {
    let json_value = deserialize_json_value(s)?;
    let program_error: ProgramError =
        serde_json::from_value(json_value.clone()).map_err(|e| DBError::InvalidProgramError {
            value: json_value,
            error: e.to_string(),
        })?;
    Ok(program_error)
}

/// Deserializes the string of JSON as an [`ProgramError`] with a default if deserialization fails.
/// TODO: can be removed once no longer needed as fallback
fn deserialize_program_error_with_default(s: &str) -> ProgramError {
    deserialize_program_error(s).unwrap_or_else(|e| {
        // The compiler messages can quote the SQL program: debug level only.
        error!(
            "Backward incompatibility detected: a stored program error is not valid \
             (the text and the error are in the log at the debug level)"
        );
        debug!(
            "The stored program error is not valid: {}",
            debug_detail(&format!("{e}; text: {s}"))
        );
        ProgramError {
            sql_compilation: None,
            rust_compilation: None,
            system_error: None,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::WithoutLargeProgramInfoFields;
    use super::deserialize_diagnostic_json;
    use super::{
        PIPELINE_COLUMNS_ALL, PIPELINE_COLUMNS_EVENT_INFO, PIPELINE_COLUMNS_MONITORING,
        PIPELINE_EVENT_COLUMNS_ALL, PIPELINE_EVENT_COLUMNS_SHORT, deserialize_error_response,
        deserialize_json_value, deserialize_program_error, deserialize_program_error_with_default,
        serialize_error_response, serialize_program_error,
    };
    use crate::db::error::DBError;
    use crate::db::types::monitor::{
        ExtendedPipelineMonitorEvent, PipelineMonitorEvent, PipelineMonitorEventId,
    };
    use crate::db::types::pipeline::{
        ExtendedPipelineDescr, ExtendedPipelineDescrEventInfo, ExtendedPipelineDescrMonitoring,
        PipelineId,
    };
    use crate::db::types::program::{
        ConnectorGenerationError, ProgramError, ProgramStatus, RustCompilationInfo,
        SqlCompilationInfo, SqlCompilerMessage,
    };
    use crate::db::types::resources_status::{ResourcesDesiredStatus, ResourcesStatus};
    use crate::db::types::storage::StorageStatus;
    use crate::db::types::version::Version;
    use feldera_types::error::ErrorResponse;
    use feldera_types::program_schema::SourcePosition;
    use itertools::Itertools;
    use serde_json::json;
    use std::borrow::Cow;
    use std::collections::BTreeSet;
    use uuid::Uuid;

    /// Expands a selected column into the descriptor fields it populates.
    ///
    /// The `client_metadata` column is a single JSON column holding both
    /// `description` and `tags`, so it maps to those two descriptor fields.
    /// Every other column maps to a field of the same name. This lets a column
    /// set be compared directly against the serialized descriptor field names.
    fn column_to_descriptor_fields(column: String) -> Vec<String> {
        match column.as_str() {
            "client_metadata" => vec!["description".to_string(), "tags".to_string()],
            // The `staged_*` columns together populate the one `staged_program` field.
            c if c.starts_with("staged_") => vec!["staged_program".to_string()],
            _ => vec![column],
        }
    }

    /// Splits the provided columns string into individual descriptor fields.
    fn split_columns(s: &str) -> Vec<String> {
        s.split(",")
            .map(|s| s.split(".").collect_vec()[1].trim().to_string())
            .flat_map(column_to_descriptor_fields)
            .unique()
            .collect()
    }

    #[test]
    fn fields_consistency() {
        // Check that only the necessary fields are retrieved, and that the coverage of the fields
        // meets expectations (e.g., monitoring fields is a subset of all fields).

        // All columns
        let mut vec_columns_all: Vec<String> = split_columns(PIPELINE_COLUMNS_ALL);
        vec_columns_all.sort();
        let set_columns_all = BTreeSet::from_iter(vec_columns_all.iter());

        // Monitoring columns
        let mut vec_columns_monitoring: Vec<String> = split_columns(PIPELINE_COLUMNS_MONITORING);
        vec_columns_monitoring.sort();
        let set_columns_monitoring = BTreeSet::from_iter(vec_columns_monitoring.iter());

        // Event info columns
        let mut vec_columns_event_info: Vec<String> = split_columns(PIPELINE_COLUMNS_EVENT_INFO);
        vec_columns_event_info.sort();
        let set_columns_event_info = BTreeSet::from_iter(vec_columns_event_info.iter());

        // Monitoring is subset of all columns
        for col in &set_columns_monitoring {
            assert!(
                set_columns_all.contains(col),
                "{col} is missing in {set_columns_all:?}"
            );
        }

        // Event info is subset of all columns
        for col in &set_columns_event_info {
            assert!(
                set_columns_all.contains(col),
                "{col} is missing in {set_columns_all:?}"
            );
        }

        // Descriptor that should be the result of all fields
        let all_descr = serde_json::to_value(ExtendedPipelineDescr {
            max_program_version: Version(0),
            staged_program: None,
            id: PipelineId(Uuid::from_u128(1)),
            name: "".to_string(),
            description: Default::default(),
            tags: Default::default(),
            created_at: Default::default(),
            version: Version(1),
            platform_version: "".to_string(),
            runtime_config: Default::default(),
            program_code: "".to_string(),
            udf_rust: "".to_string(),
            udf_toml: "".to_string(),
            program_config: Default::default(),
            program_version: Version(2),
            program_status: ProgramStatus::Pending,
            program_status_since: Default::default(),
            program_error: ProgramError {
                sql_compilation: None,
                rust_compilation: None,
                system_error: None,
            },
            program_info: None,
            program_binary_source_checksum: None,
            program_binary_integrity_checksum: None,
            program_info_integrity_checksum: None,
            deployment_error: None,
            deployment_config: None,
            deployment_location: None,
            refresh_version: Version(3),
            storage_status: StorageStatus::Cleared,
            storage_status_details: None,
            deployment_id: None,
            deployment_initial: None,
            bootstrap_policy: None,
            deployment_resources_status: ResourcesStatus::Stopped,
            deployment_resources_status_since: Default::default(),
            deployment_resources_status_details: None,
            deployment_resources_desired_status: ResourcesDesiredStatus::Stopped,
            deployment_resources_desired_status_since: Default::default(),
            deployment_runtime_status: None,
            deployment_runtime_status_details: None,
            deployment_runtime_status_since: None,
            deployment_runtime_desired_status: None,
            deployment_runtime_desired_status_since: None,
        })
        .unwrap();
        let mut all_obj_keys = all_descr
            .as_object()
            .unwrap()
            .keys()
            .map(|s| s.to_string())
            .collect_vec();
        all_obj_keys.sort();
        assert_eq!(all_obj_keys, vec_columns_all);

        // Descriptor that should be the result of monitoring fields
        let monitoring_descr = serde_json::to_value(ExtendedPipelineDescrMonitoring {
            staged_program: None,
            id: PipelineId(Uuid::from_u128(1)),
            name: "".to_string(),
            description: Default::default(),
            tags: Default::default(),
            created_at: Default::default(),
            version: Version(1),
            platform_version: "".to_string(),
            runtime_config: Default::default(),
            program_config: Default::default(),
            program_version: Version(2),
            program_status: ProgramStatus::Pending,
            program_status_since: Default::default(),
            deployment_error: None,
            deployment_config: None,
            deployment_location: None,
            refresh_version: Version(3),
            storage_status: StorageStatus::Cleared,
            storage_status_details: None,
            deployment_id: None,
            deployment_initial: None,
            deployment_resources_status: ResourcesStatus::Stopped,
            deployment_resources_status_since: Default::default(),
            deployment_resources_desired_status: ResourcesDesiredStatus::Stopped,
            deployment_resources_desired_status_since: Default::default(),
            deployment_runtime_status: None,
            deployment_runtime_status_details: None,
            deployment_runtime_status_since: None,
            deployment_runtime_desired_status: None,
            bootstrap_policy: None,
            deployment_runtime_desired_status_since: None,
        })
        .unwrap();
        let mut monitoring_obj_keys = monitoring_descr
            .as_object()
            .unwrap()
            .keys()
            .map(|s| s.to_string())
            .collect_vec();
        monitoring_obj_keys.sort();
        assert_eq!(monitoring_obj_keys, vec_columns_monitoring);

        // Descriptor that should be the result of event info fields
        let event_info_descr = serde_json::to_value(ExtendedPipelineDescrEventInfo {
            id: PipelineId(Uuid::from_u128(1)),
            program_status: ProgramStatus::Pending,
            storage_status: StorageStatus::Cleared,
            storage_status_details: None,
            deployment_error: None,
            deployment_resources_status: ResourcesStatus::Stopped,
            deployment_resources_status_details: None,
            deployment_resources_desired_status: ResourcesDesiredStatus::Stopped,
            deployment_runtime_status: None,
            deployment_runtime_status_details: None,
            deployment_runtime_desired_status: None,
        })
        .unwrap();
        let mut event_info_obj_keys = event_info_descr
            .as_object()
            .unwrap()
            .keys()
            .map(|s| s.to_string())
            .collect_vec();
        event_info_obj_keys.sort();
        assert_eq!(event_info_obj_keys, vec_columns_event_info);
    }

    #[test]
    fn fields_consistency_event() {
        // Check that only the necessary fields are retrieved, and that the coverage of the fields
        // meets expectations (e.g., short fields is a subset of all fields).

        // All columns
        let mut vec_columns_all: Vec<String> = split_columns(PIPELINE_EVENT_COLUMNS_ALL);
        vec_columns_all = vec_columns_all
            .iter_mut()
            .map(|v| {
                if v == "deployment_error IS NOT NULL AS deployment_has_error" {
                    "deployment_has_error".to_string()
                } else {
                    v.to_string()
                }
            })
            .collect();
        vec_columns_all.sort();
        let set_columns_all = BTreeSet::from_iter(vec_columns_all.iter());

        // Monitoring columns
        let mut vec_columns_short: Vec<String> = split_columns(PIPELINE_EVENT_COLUMNS_SHORT);
        vec_columns_short = vec_columns_short
            .iter_mut()
            .map(|v| {
                if v == "deployment_error IS NOT NULL AS deployment_has_error" {
                    "deployment_has_error".to_string()
                } else {
                    v.to_string()
                }
            })
            .collect();
        vec_columns_short.sort();
        let set_columns_short = BTreeSet::from_iter(vec_columns_short.iter());

        // Short is subset of all columns
        for col in &set_columns_short {
            assert!(
                set_columns_all.contains(col),
                "{col} is missing in {set_columns_short:?}"
            );
        }

        // Descriptor that should be the result of all fields
        let all_descr = serde_json::to_value(ExtendedPipelineMonitorEvent {
            event_id: PipelineMonitorEventId(Uuid::from_u128(1)),
            recorded_at: Default::default(),
            deployment_resources_status: ResourcesStatus::Stopped,
            deployment_resources_status_details: None,
            deployment_resources_desired_status: ResourcesDesiredStatus::Stopped,
            deployment_runtime_status: None,
            deployment_runtime_status_details: None,
            deployment_runtime_desired_status: None,
            deployment_has_error: false,
            deployment_error: None,
            program_status: ProgramStatus::Pending,
            storage_status: StorageStatus::Cleared,
            storage_status_details: None,
        })
        .unwrap();
        let mut all_obj_keys = all_descr
            .as_object()
            .unwrap()
            .keys()
            .map(|s| s.to_string())
            .collect_vec();
        all_obj_keys.sort();
        assert_eq!(all_obj_keys, vec_columns_all);

        // Descriptor that should be the result of the short fields
        let short_descr = serde_json::to_value(PipelineMonitorEvent {
            event_id: PipelineMonitorEventId(Uuid::from_u128(1)),
            recorded_at: Default::default(),
            deployment_resources_status: ResourcesStatus::Stopped,
            deployment_resources_desired_status: ResourcesDesiredStatus::Stopped,
            deployment_runtime_status: None,
            deployment_runtime_desired_status: None,
            deployment_has_error: false,
            program_status: ProgramStatus::Pending,
            storage_status: StorageStatus::Cleared,
        })
        .unwrap();
        let mut short_obj_keys = short_descr
            .as_object()
            .unwrap()
            .keys()
            .map(|s| s.to_string())
            .collect_vec();
        short_obj_keys.sort();
        assert_eq!(short_obj_keys, vec_columns_short);
    }

    #[test]
    fn json_value_deserialization() {
        // Valid
        for (s, expected) in [
            ("\"\"", json!("")),
            ("\"a\"", json!("a")),
            ("123", json!(123)),
            ("{}", json!({})),
            ("[1, 2, 3]", json!([1, 2, 3])),
            ("[1, { \"a\": 2 }, 3]", json!([1, { "a": 2 }, 3])),
            ("{\"a\": 1, \"b\": \"c\"}", json!({ "a": 1, "b": "c"})),
        ] {
            match deserialize_json_value(s) {
                Ok(value) => {
                    assert_eq!(
                        value, expected,
                        "Deserializing '{s}': resulting JSON does not match"
                    );
                }
                Err(e) => {
                    panic!("Deserializing '{s}': unable to deserialize as JSON: {e}");
                }
            }
        }

        // Invalid
        for s in [
            "",
            "\"a", // String not terminated
            "a: 1",
            "a: b",
            "a: \n- b\n- c",
        ] {
            assert!(matches!(
                deserialize_json_value(s).unwrap_err(),
                DBError::InvalidJsonData { data: _, error: _ }
            ));
        }
    }

    #[test]
    fn error_response_de_serialization() {
        // ErrorResponse -> JSON string -> ErrorResponse is the same as original
        let error_response = ErrorResponse {
            message: "Example error response message".to_string(),
            error_code: Cow::from("Abc".to_string()),
            details: json!({}),
        };
        let data = serialize_error_response(&error_response).unwrap();
        assert_eq!(error_response, deserialize_error_response(&data).unwrap());

        // Valid JSON for ErrorResponse
        assert_eq!(
            deserialize_error_response(
                "{\"message\": \"a\", \"error_code\": \"b\", \"details\": { \"c\": 1 } }"
            )
            .unwrap(),
            ErrorResponse {
                message: "a".to_string(),
                error_code: Cow::from("b".to_string()),
                details: json!({ "c": 1 }),
            }
        );

        // Invalid JSON for ErrorResponse (misses mandatory fields)
        assert!(matches!(
            deserialize_error_response("{}"),
            Err(DBError::InvalidErrorResponse { value: _, error: _ })
        ));
    }

    /// A deployment error from a pipeline on an unfixed runtime can carry a
    /// connection URI with its password; the stored copy must not.
    #[test]
    fn error_response_is_stored_without_url_passwords() {
        let uri = "postgres://feldera:stored-secret-2136@db.internal:5432/app";
        let error_response = ErrorResponse {
            message: format!("Failed to connect to {uri}"),
            error_code: Cow::from("InitializationError"),
            details: json!({"error": format!("Failed to connect to {uri}")}),
        };
        let stored = serialize_error_response(&error_response).unwrap();
        assert!(!stored.contains("stored-secret-2136"), "{stored}");
        // A row written before the fix is read without the password too.
        let old_row = format!(
            r#"{{"message": "Failed to connect to {uri}", "error_code": "InitializationError", "details": {{}}}}"#
        );
        assert_eq!(
            deserialize_error_response(&old_row).unwrap().message,
            "Failed to connect to postgres://feldera:[REDACTED]@db.internal:5432/app"
        );
        assert_eq!(
            deserialize_diagnostic_json(&format!(r#"{{"reason": "status body: {uri}"}}"#)).unwrap(),
            json!({"reason": "status body: postgres://feldera:[REDACTED]@db.internal:5432/app"})
        );
        assert_eq!(
            deserialize_error_response(&stored).unwrap(),
            ErrorResponse {
                message: "Failed to connect to postgres://feldera:[REDACTED]@db.internal:5432/app"
                    .to_string(),
                error_code: Cow::from("InitializationError"),
                details: json!({
                    "error": "Failed to connect to postgres://feldera:[REDACTED]@db.internal:5432/app"
                }),
            }
        );
    }

    #[test]
    fn connection_syntax_regressions_are_scrubbed_on_read_and_write() {
        for uri in [
            "postgres://u@host/db?%70assword=db-secret-2136",
            "postgres://u:db-secret-2136 with space@host/db",
            r"host=host password='head\'db-secret-2136' dbname=db",
            "host=host password='head\ndb-secret-2136' dbname=db",
        ] {
            let original = ErrorResponse {
                message: format!("Failed to connect to {uri}"),
                error_code: Cow::from("InitializationError"),
                details: json!({"error": uri}),
            };
            let old_row = serde_json::to_string(&original).unwrap();
            let stored = serialize_error_response(&original).unwrap();
            assert!(!stored.contains("db-secret-2136"), "{stored}");
            for row in [&old_row, &stored] {
                let error = deserialize_error_response(row).unwrap();
                assert_eq!(error.error_code, "InitializationError");
                assert!(
                    !serde_json::to_string(&error)
                        .unwrap()
                        .contains("db-secret-2136")
                );
            }
            let details =
                deserialize_diagnostic_json(&serde_json::to_string(&original.details).unwrap())
                    .unwrap();
            assert!(!details.to_string().contains("db-secret-2136"));
        }
    }

    #[test]
    fn program_error_de_serialization() {
        // ProgramError -> JSON string -> ProgramError is the same as original
        let program_error = ProgramError {
            sql_compilation: Some(SqlCompilationInfo {
                exit_code: 123,
                messages: vec![SqlCompilerMessage::new_from_connector_generation_error(
                    ConnectorGenerationError::InvalidPropertyValue {
                        position: SourcePosition {
                            start_line_number: 4,
                            start_column: 5,
                            end_line_number: 6,
                            end_column: 7,
                        },
                        relation: "relation-example".to_string(),
                        key: "key-example".to_string(),
                        value: "value-example".to_string(),
                        reason: Box::new("reason-example".to_string()),
                    },
                )],
            }),
            rust_compilation: Some(RustCompilationInfo::from_process_output_streams(
                89,
                "stdout-example".to_string(),
                "stderr-example".to_string(),
            )),
            system_error: Some("system-error-example".to_string()),
        };
        let data = serialize_program_error(&program_error).unwrap();
        assert_eq!(program_error, deserialize_program_error(&data).unwrap());

        // Valid JSON for ProgramError
        assert_eq!(
            deserialize_program_error("{}").unwrap(),
            ProgramError {
                sql_compilation: None,
                rust_compilation: None,
                system_error: None,
            }
        );
        assert_eq!(
            deserialize_program_error(
                "{ \"sql_compilation\": { \"exit_code\": 0, \"messages\": [] } }"
            )
            .unwrap(),
            ProgramError {
                sql_compilation: Some(SqlCompilationInfo {
                    exit_code: 0,
                    messages: vec![],
                }),
                rust_compilation: None,
                system_error: None,
            }
        );
        assert_eq!(
            deserialize_program_error(
                "{ \"sql_compilation\": { \"exit_code\": 12, \"messages\": [] } }"
            )
            .unwrap(),
            ProgramError {
                sql_compilation: Some(SqlCompilationInfo {
                    exit_code: 12,
                    messages: vec![],
                }),
                rust_compilation: None,
                system_error: None,
            }
        );
        // Older rust_compilation JSON omitted `messages`.
        assert_eq!(
            deserialize_program_error(
                "{ \"sql_compilation\": { \"exit_code\": 0, \"messages\": [] }, \"rust_compilation\": { \"exit_code\": 0, \"stdout\": \"\", \"stderr\": \"\" } }"
            )
            .unwrap(),
            ProgramError {
                sql_compilation: Some(SqlCompilationInfo {
                    exit_code: 0,
                    messages: vec![],
                }),
                rust_compilation: Some(RustCompilationInfo::from_process_output_streams(
                    0,
                    "".to_string(),
                    "".to_string(),
                )),
                system_error: None,
            }
        );
        assert_eq!(
            deserialize_program_error(
                "{ \"sql_compilation\": { \"exit_code\": 2, \"messages\": [] }, \"rust_compilation\": { \"exit_code\": 3, \"stdout\": \"a\", \"stderr\": \"b\" } }"
            )
            .unwrap(),
            ProgramError {
                sql_compilation: Some(SqlCompilationInfo {
                    exit_code: 2,
                    messages: vec![],
                }),
                rust_compilation: Some(RustCompilationInfo::from_process_output_streams(
                    3,
                    "a".to_string(),
                    "b".to_string(),
                )),
                system_error: None,
            }
        );
        assert_eq!(
            deserialize_program_error("{ \"system_error\": \"example\" }").unwrap(),
            ProgramError {
                sql_compilation: None,
                rust_compilation: None,
                system_error: Some("example".to_string()),
            }
        );
        assert_eq!(
            deserialize_program_error("{ \"system_error\": \"c\" }").unwrap(),
            ProgramError {
                sql_compilation: None,
                rust_compilation: None,
                system_error: Some("c".to_string()),
            }
        );
        assert_eq!(
            deserialize_program_error(
                "{ \"sql_compilation\": { \"exit_code\": 0, \"messages\": [] }, \"system_error\": \"example\" }"
            )
            .unwrap(),
            ProgramError {
                sql_compilation: Some(SqlCompilationInfo {
                    exit_code: 0,
                    messages: vec![],
                }),
                rust_compilation: None,
                system_error: Some("example".to_string()),
            }
        );
        assert_eq!(
            deserialize_program_error(
                "{ \"sql_compilation\": { \"exit_code\": 123, \"messages\": [] }, \"system_error\": \"abc\" }"
            )
            .unwrap(),
            ProgramError {
                sql_compilation: Some(SqlCompilationInfo {
                    exit_code: 123,
                    messages: vec![],
                }),
                rust_compilation: None,
                system_error: Some("abc".to_string()),
            }
        );

        // Invalid JSON for ProgramError
        assert!(matches!(
            deserialize_program_error(""),
            Err(DBError::InvalidJsonData { data: _, error: _ })
        ));
        assert!(matches!(
            deserialize_program_error("invalid"),
            Err(DBError::InvalidJsonData { data: _, error: _ })
        ));
        assert!(matches!(
            deserialize_program_error("{\"system_error\": 123}"),
            Err(DBError::InvalidProgramError { value: _, error: _ })
        ));

        // Should pass for the deserialization with default
        let default_program_error = ProgramError {
            sql_compilation: None,
            rust_compilation: None,
            system_error: None,
        };
        assert_eq!(
            deserialize_program_error_with_default(""),
            default_program_error
        );
        assert_eq!(
            deserialize_program_error_with_default("invalid"),
            default_program_error
        );
        assert_eq!(
            deserialize_program_error_with_default("{\"system_error\": 123}"),
            default_program_error
        );
    }

    /// A read without the large program fields skips a circuit IR of any nesting depth and
    /// keeps the other fields.
    #[test]
    fn large_program_fields_of_any_depth_are_skipped() {
        let depth = 10_000;
        let text = format!(
            r#"{{"schema":{{"inputs":[]}},"circuit_ir":{}{},"main_rust":"x","udf_stubs":"y"}}"#,
            "[".repeat(depth),
            "]".repeat(depth)
        );
        let value = feldera_types::deep_json::from_str::<WithoutLargeProgramInfoFields>(&text)
            .unwrap()
            .0;
        assert_eq!(
            value,
            serde_json::json!({"schema": {"inputs": []}, "udf_stubs": "y"})
        );
    }
}
