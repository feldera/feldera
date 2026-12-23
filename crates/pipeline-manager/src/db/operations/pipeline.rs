use crate::api::support_data_collector::SupportBundleData;
use crate::db::error::DBError;
use crate::db::operations::pipeline_monitor::new_pipeline_monitor_event;
use crate::db::operations::pipeline_parsing::{
    PIPELINE_COLUMNS_ALL, PIPELINE_COLUMNS_EVENT_INFO, PIPELINE_COLUMNS_MONITORING,
    PIPELINE_COLUMNS_PROGRAM_STATUS, ProgramInfoFields, parse_pipeline_row_all,
    parse_pipeline_row_event_info, parse_pipeline_row_monitoring,
    parse_pipeline_row_program_status, serialize_error_response, serialize_program_error,
};
use crate::db::operations::utils::{
    maybe_tenant_id_foreign_key_constraint_err, maybe_unique_violation,
};
use crate::db::types::deployment::merge_deployment_config_on_edit;
use crate::db::types::pipeline::{
    ExtendedPipelineDescr, ExtendedPipelineDescrEventInfo, ExtendedPipelineDescrMonitoring,
    PatchClientMetadata, PipelineDescr, PipelineId, bootstrap_config_to_string,
    runtime_desired_status_to_string, runtime_status_to_string,
};
use crate::db::types::program::{
    PipelineProgramArtifacts, ProgramError, ProgramStatus, RustCompilationInfo, SqlCompilationInfo,
    validate_program_status_transition,
};
use crate::db::types::resources_status::{
    ResourcesDesiredStatus, ResourcesStatus, validate_resources_desired_status_transition,
    validate_resources_status_transition,
};
use crate::db::types::storage::{StorageStatus, validate_storage_status_transition};
use crate::db::types::tenant::TenantId;
use crate::db::types::utils::{
    validate_deployment_config, validate_pipeline_name, validate_program_config,
    validate_program_info, validate_runtime_config, validate_storage_status_details,
};
use crate::db::types::version::Version;
use deadpool_postgres::{GenericClient, Transaction};
use feldera_types::config::FtConfig;
use feldera_types::config::ResourceConfig;
use feldera_types::error::ErrorResponse;
use feldera_types::error::{DetailedError, debug_detail};
use feldera_types::runtime_status::{BootstrapConfig, RuntimeDesiredStatus, RuntimeStatus};
use feldera_types::size::ConfigSize;
use rmp_serde::{from_slice, to_vec};
use serde_json::json;
use tokio_postgres::Row;
use tracing::{debug, warn};
use uuid::Uuid;

/// Reports whether a storage size of `resources` differs between two runtime
/// configurations.
///
/// The comparison is on meaning rather than on text, because one setting
/// carries two spellings: `storage_mb_max: 1000` and `storage_max: "1G"` are
/// one value, and rewriting the deprecated spelling as the current one must
/// not be refused as a storage change. Values that do not deserialize fall
/// back to comparing the raw JSON of `key`, which is what the caller did
/// before.
fn storage_size_differs(
    new: Option<&serde_json::Value>,
    current: Option<&serde_json::Value>,
    size: fn(&ResourceConfig) -> Option<ConfigSize>,
    key: &str,
) -> bool {
    fn parse(value: Option<&serde_json::Value>) -> Option<ResourceConfig> {
        match value {
            None => Some(ResourceConfig::default()),
            Some(value) => serde_json::from_value(value.clone()).ok(),
        }
    }
    match (parse(new), parse(current)) {
        (Some(new), Some(current)) => size(&new) != size(&current),
        _ => new.map(|v| v.get(key)) != current.map(|v| v.get(key)),
    }
}

/// Reports whether two `fault_tolerance` values describe different pipelines.
///
/// The comparison is on meaning rather than on text, because one setting
/// carries two spellings: `checkpoint_interval_secs` and the duration field
/// that supersedes it. A user who rewrites the deprecated spelling as the
/// current one changes nothing about the pipeline, so the edit must not be
/// refused as a fault tolerance change. Values that do not deserialize fall
/// back to comparing the raw JSON, which is what the caller did before.
fn fault_tolerance_differs(
    new: Option<&serde_json::Value>,
    current: Option<&serde_json::Value>,
) -> bool {
    fn parse(value: Option<&serde_json::Value>) -> Option<FtConfig> {
        match value {
            None => Some(FtConfig::default()),
            Some(value) => serde_json::from_value(value.clone()).ok(),
        }
    }

    match (parse(new), parse(current)) {
        (Some(new), Some(current)) => {
            new.model != current.model || new.checkpoint_interval() != current.checkpoint_interval()
        }
        _ => new != current,
    }
}

/// This expression converts the first 8 bytes of the pipeline UUID to a BIGINT,
/// and takes its absolute value. It is used to determine which compiler server
/// worker the pipeline is assigned to.
const PIPELINE_ID_SQL_HASH_FUNCTION_CALL: &str =
    "abs(('x' || substr(replace(p.id::text, '-', ''), 1, 16))::bit(64)::bigint)";

/// Retrieves the complete descriptor of every pipeline of the tenant, with the given
/// part of each program information.
pub(crate) async fn list_pipelines(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    program_info_fields: ProgramInfoFields,
) -> Result<Vec<ExtendedPipelineDescr>, DBError> {
    let stmt = txn
        .prepare_cached(&format!(
            "SELECT {PIPELINE_COLUMNS_ALL}
             FROM pipeline AS p
             WHERE p.tenant_id = $1
             ORDER BY p.id ASC"
        ))
        .await?;
    let rows: Vec<Row> = txn.query(&stmt, &[&tenant_id.0]).await?;
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push(parse_pipeline_row_all(&row, program_info_fields)?);
    }
    Ok(result)
}

pub(crate) async fn list_pipelines_for_monitoring(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
) -> Result<Vec<ExtendedPipelineDescrMonitoring>, DBError> {
    let stmt = txn
        .prepare_cached(&format!(
            "SELECT {PIPELINE_COLUMNS_MONITORING}
             FROM pipeline AS p
             WHERE p.tenant_id = $1
             ORDER BY p.id ASC"
        ))
        .await?;
    let rows: Vec<Row> = txn.query(&stmt, &[&tenant_id.0]).await?;
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push(parse_pipeline_row_monitoring(&row)?);
    }
    Ok(result)
}

/// Retrieve pipeline complete descriptor by its name.
///
/// Set `row_lock` to `true` when using the retrieved row in the decision logic in the
/// rest of the transaction (for example, whether/how to update its fields). It will
/// acquire a FOR UPDATE lock on the retrieved row in that case.
pub(crate) async fn get_pipeline(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    name: &str,
    row_lock: bool,
) -> Result<ExtendedPipelineDescr, DBError> {
    get_pipeline_with(txn, tenant_id, name, row_lock, ProgramInfoFields::All).await
}

/// Retrieves the complete descriptor of a pipeline by its name, with the given part of its
/// program information.
pub(crate) async fn get_pipeline_with(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    name: &str,
    row_lock: bool,
    program_info_fields: ProgramInfoFields,
) -> Result<ExtendedPipelineDescr, DBError> {
    let stmt = txn
        .prepare_cached(&format!(
            "SELECT {PIPELINE_COLUMNS_ALL}
             FROM pipeline AS p
             WHERE p.tenant_id = $1 AND p.name = $2
             {}
            ",
            if row_lock { "FOR UPDATE" } else { "" }
        ))
        .await?;
    let row = txn.query_opt(&stmt, &[&tenant_id.0, &name]).await?.ok_or(
        DBError::UnknownPipelineName {
            pipeline_name: name.to_string(),
        },
    )?;
    parse_pipeline_row_all(&row, program_info_fields)
}

/// Retrieve the JSON text of the `program_info` of a pipeline by its name, without parsing it.
pub(crate) async fn get_pipeline_program_info_text(
    client: &impl GenericClient,
    tenant_id: TenantId,
    name: &str,
) -> Result<Option<String>, DBError> {
    let stmt = client
        .prepare_cached(
            "SELECT p.program_info
             FROM pipeline AS p
             WHERE p.tenant_id = $1 AND p.name = $2",
        )
        .await?;
    let row = client
        .query_opt(&stmt, &[&tenant_id.0, &name])
        .await?
        .ok_or(DBError::UnknownPipelineName {
            pipeline_name: name.to_string(),
        })?;
    Ok(row.get("program_info"))
}

/// Retrieve pipeline monitoring descriptor (only contains status-related fields) by its name.
///
/// Set `row_lock` to `true` when using the retrieved row in the decision logic in the
/// rest of the transaction (for example, whether/how to update its fields). It will
/// acquire a FOR UPDATE lock on the retrieved row in that case.
pub(crate) async fn get_pipeline_for_monitoring(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    name: &str,
    row_lock: bool,
) -> Result<ExtendedPipelineDescrMonitoring, DBError> {
    let stmt = txn
        .prepare_cached(&format!(
            "SELECT {PIPELINE_COLUMNS_MONITORING}
             FROM pipeline AS p
             WHERE p.tenant_id = $1 AND p.name = $2
             {}
            ",
            if row_lock { "FOR UPDATE" } else { "" }
        ))
        .await?;
    let row = txn.query_opt(&stmt, &[&tenant_id.0, &name]).await?.ok_or(
        DBError::UnknownPipelineName {
            pipeline_name: name.to_string(),
        },
    )?;
    parse_pipeline_row_monitoring(&row)
}

/// Retrieve pipeline by its identifier; internal helper that allows specifying which `fields`
/// to retrieve.
///
/// Set `row_lock` to `true` when using the retrieved row in the decision logic in the
/// rest of the transaction (for example, whether/how to update its fields). It will
/// acquire a FOR UPDATE lock on the retrieved row in that case.
async fn internal_get_pipeline_by_id(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    fields: &'static str,
    row_lock: bool,
) -> Result<Row, DBError> {
    let stmt = txn
        .prepare_cached(&format!(
            "SELECT {fields}
             FROM pipeline AS p
             WHERE p.tenant_id = $1 AND p.id = $2
             {}
            ",
            if row_lock { "FOR UPDATE" } else { "" }
        ))
        .await?;
    txn.query_opt(&stmt, &[&tenant_id.0, &pipeline_id.0])
        .await?
        .ok_or(DBError::UnknownPipeline { pipeline_id })
}

/// Retrieve pipeline complete descriptor by its identifier.
///
/// Set `row_lock` to `true` when using the retrieved row in the decision logic in the
/// rest of the transaction (for example, whether/how to update its fields). It will
/// acquire a FOR UPDATE lock on the retrieved row in that case.
pub async fn get_pipeline_by_id(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    row_lock: bool,
) -> Result<ExtendedPipelineDescr, DBError> {
    get_pipeline_by_id_with(
        txn,
        tenant_id,
        pipeline_id,
        row_lock,
        ProgramInfoFields::All,
    )
    .await
}

/// Retrieves the complete descriptor of a pipeline by its identifier, with the given part of
/// its program information.
pub async fn get_pipeline_by_id_with(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    row_lock: bool,
    program_info_fields: ProgramInfoFields,
) -> Result<ExtendedPipelineDescr, DBError> {
    let row =
        internal_get_pipeline_by_id(txn, tenant_id, pipeline_id, PIPELINE_COLUMNS_ALL, row_lock)
            .await?;
    parse_pipeline_row_all(&row, program_info_fields)
}

/// Retrieve pipeline monitoring descriptor (only contains status-related fields) by its identifier.
///
/// Set `row_lock` to `true` when using the retrieved row in the decision logic in the
/// rest of the transaction (for example, whether/how to update its fields). It will
/// acquire a FOR UPDATE lock on the retrieved row in that case.
pub async fn get_pipeline_by_id_for_monitoring(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    row_lock: bool,
) -> Result<ExtendedPipelineDescrMonitoring, DBError> {
    let row = internal_get_pipeline_by_id(
        txn,
        tenant_id,
        pipeline_id,
        PIPELINE_COLUMNS_MONITORING,
        row_lock,
    )
    .await?;
    parse_pipeline_row_monitoring(&row)
}

/// Retrieve pipeline descriptor by its identifier, getting only the fields needed to construct
/// an event.
///
/// Set `row_lock` to `true` when using the retrieved row in the decision logic in the
/// rest of the transaction (for example, whether/how to update its fields). It will
/// acquire a FOR UPDATE lock on the retrieved row in that case.
pub async fn get_pipeline_by_id_for_event_info(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    row_lock: bool,
) -> Result<ExtendedPipelineDescrEventInfo, DBError> {
    let row = internal_get_pipeline_by_id(
        txn,
        tenant_id,
        pipeline_id,
        PIPELINE_COLUMNS_EVENT_INFO,
        row_lock,
    )
    .await?;
    parse_pipeline_row_event_info(&row)
}

pub(crate) async fn new_pipeline(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    new_id: Uuid,
    platform_version: &str,
    pipeline: PipelineDescr,
) -> Result<(PipelineId, Version), DBError> {
    validate_pipeline_name(&pipeline.name)?;
    let client_metadata = pipeline.client_metadata();
    client_metadata.validate()?;
    // Validate runtime configuration JSON when deserializing it
    // and reserialize it to have it contain current default values
    let runtime_config =
        validate_runtime_config(&pipeline.runtime_config, false).map_err(|error| {
            DBError::InvalidRuntimeConfig {
                value: pipeline.runtime_config.clone(),
                error,
            }
        })?;
    let runtime_config = serde_json::to_value(&runtime_config).map_err(|e| {
        DBError::FailedToSerializeRuntimeConfig {
            error: e.to_string(),
        }
    })?;

    // Validate program configuration JSON when deserializing it
    // and reserialize it to have it contain current default values
    let program_config =
        validate_program_config(&pipeline.program_config, false).map_err(|error| {
            DBError::InvalidProgramConfig {
                value: pipeline.program_config.clone(),
                error,
            }
        })?;
    let program_config = serde_json::to_value(&program_config).map_err(|e| {
        DBError::FailedToSerializeProgramConfig {
            error: e.to_string(),
        }
    })?;

    let stmt = txn

        .prepare_cached(
            "INSERT INTO pipeline (id, tenant_id, name, client_metadata, created_at, version, platform_version, runtime_config,
                                   program_code, udf_rust, udf_toml, program_config, program_version, program_status,
                                   program_status_since, program_error, program_info,
                                   program_binary_source_checksum, program_binary_integrity_checksum,
                                   deployment_error, deployment_config, deployment_location, uses_json, refresh_version, storage_status, storage_status_details,
                                   deployment_id, deployment_initial,
                                   deployment_resources_status, deployment_resources_status_since,
                                   deployment_resources_desired_status, deployment_resources_desired_status_since,
                                   deployment_runtime_status, deployment_runtime_status_since,
                                   deployment_runtime_desired_status, deployment_runtime_desired_status_since
                                   )
            VALUES ($1, $2, $3, $4, now(), $5, $6, $7,
                    $8, $9, $10, $11, $12, $13,
                    now(), $14, NULL,
                    NULL, NULL,
                    NULL, NULL, NULL, TRUE, $15, $16, NULL,
                    NULL, NULL,
                    $17, now(),
                    $18, now(),
                    NULL, NULL,
                    NULL, NULL)",
        )
        .await?;
    txn.execute(
        &stmt,
        &[
            &new_id,                             // $1: id
            &tenant_id.0,                        // $2: tenant_id
            &pipeline.name,                      // $3: name
            &client_metadata.to_db_string(),     // $4: client_metadata
            &Version(1).0,                       // $5: version
            &platform_version.to_string(),       // $6: platform_version
            &runtime_config.to_string(),         // $7: runtime_config
            &pipeline.program_code,              // $8: program_code
            &pipeline.udf_rust,                  // $9: udf_rust
            &pipeline.udf_toml,                  // $10: udf_toml
            &program_config.to_string(),         // $11: program_config
            &Version(1).0,                       // $12: program_version
            &ProgramStatus::Pending.to_string(), // $13: program_status
            // $14: program_error
            &serialize_program_error(&ProgramError {
                sql_compilation: None,
                rust_compilation: None,
                system_error: None,
            })?,
            &Version(1).0,                                // $15: refresh_version
            &StorageStatus::Cleared.to_string(),          // $16: storage_status
            &ResourcesStatus::Stopped.to_string(),        // $17: deployment_resources_status
            &ResourcesDesiredStatus::Stopped.to_string(), // $18: deployment_resources_desired_status
        ],
    )
    .await
    .map_err(maybe_unique_violation)
    .map_err(|e| maybe_tenant_id_foreign_key_constraint_err(e, tenant_id))?;
    new_pipeline_monitor_event(txn, tenant_id, PipelineId(new_id), Uuid::now_v7()).await?;
    Ok((PipelineId(new_id), Version(1)))
}

/// Bundle of patchable pipeline fields, i.e. the contents of a `PATCH` request
/// body. `update_pipeline` destructures this struct exhaustively so adding a
/// new patchable field forces the call sites and the classifier
/// (`core_changed` etc.) to be revisited or fail to compile.
pub(crate) struct PipelineFieldUpdates<'a> {
    pub name: &'a Option<String>,
    /// Client-metadata patch to merge into the stored value: each `Some` field
    /// overwrites it; each `None` field leaves it unchanged. A `POST`/`PUT`
    /// replace is expressed as a patch in which every field is `Some` (built
    /// from the complete descriptor), so an empty string or empty list is
    /// always a value in its own right, never a request to unset.
    pub client_metadata: &'a PatchClientMetadata,
    pub runtime_config: &'a Option<serde_json::Value>,
    pub program_code: &'a Option<String>,
    pub udf_rust: &'a Option<String>,
    pub udf_toml: &'a Option<String>,
    pub program_config: &'a Option<serde_json::Value>,
}

/// Modify pipeline.
///
/// # Arguments
///
/// * `is_compiler_update` - if true, indicates that the update is being performed by the compiler server.
/// * `platform_version` - the currently running Feldera platform version. If `bump_platform_version` is true,
///   pipeline's platform_version will be set to this value.
/// * `bump_platform_version` - if true, the platform_version of the pipeline will be updated to the
///   provided `platform_version`. In addition, the platform_version will be updated unconditionally
///   if the program code or program settings are getting updated by this request.
/// * `updates` - patchable fields. Each `Some` value is applied; `None` leaves the corresponding
///   field unchanged.
pub(crate) async fn update_pipeline(
    txn: &Transaction<'_>,
    is_compiler_update: bool,
    tenant_id: TenantId,
    original_name: &str,
    updates: &PipelineFieldUpdates<'_>,
    platform_version: &str,
    mut bump_platform_version: bool,
) -> Result<Version, DBError> {
    // Dereference in the pattern so each binding has the original reference
    // type (e.g. `name: &Option<String>`) rather than `&&Option<String>`.
    let &PipelineFieldUpdates {
        name,
        client_metadata,
        runtime_config,
        program_code,
        udf_rust,
        udf_toml,
        program_config,
    } = updates;
    if let Some(name) = name {
        validate_pipeline_name(name)?;
    }

    // Validate runtime configuration JSON when deserializing it
    // and reserialize it to have it contain current default values
    let runtime_config = match runtime_config {
        None => None,
        Some(runtime_config) => {
            let runtime_config =
                validate_runtime_config(runtime_config, false).map_err(|error| {
                    DBError::InvalidRuntimeConfig {
                        value: runtime_config.clone(),
                        error,
                    }
                })?;
            Some(serde_json::to_value(&runtime_config).map_err(|e| {
                DBError::FailedToSerializeRuntimeConfig {
                    error: e.to_string(),
                }
            })?)
        }
    };

    // Validate program configuration JSON when deserializing it
    // and reserialize it to have it contain current default values
    let program_config = match program_config {
        None => None,
        Some(program_config) => {
            let program_config =
                validate_program_config(program_config, false).map_err(|error| {
                    DBError::InvalidProgramConfig {
                        value: program_config.clone(),
                        error,
                    }
                })?;
            Some(serde_json::to_value(&program_config).map_err(|e| {
                DBError::FailedToSerializeProgramConfig {
                    error: e.to_string(),
                }
            })?)
        }
    };

    // Fetch current pipeline to decide how to update.
    // This will also return an error if the pipeline does not exist.
    let current = get_pipeline(txn, tenant_id, original_name, true).await?;

    // Build the current client metadata and merge the patch into it to get the
    // new value. `current.client_metadata()` uses an exhaustive `ClientMetadata`
    // literal, so adding a client-metadata field cannot be omitted from this
    // change detection: it is automatically covered by the struct comparison
    // below. Client metadata never appears in `core_changed`, so such a field
    // also can never wrongly bump the version.
    let current_client_metadata = current.client_metadata();
    let mut new_client_metadata = current_client_metadata.clone();
    new_client_metadata.apply_patch(client_metadata);
    let client_metadata_changed = new_client_metadata != current_client_metadata;
    // Validate only the fields the client is actually changing, so values
    // stored before a constraint existed (e.g. a long migrated description)
    // stay readable and patchable until they are themselves modified.
    new_client_metadata.validate_changes(&current_client_metadata)?;

    // Determine whether any "core" (version-bumping) field will actually
    // change. A `Some(v)` value with `v == current` is *not* a change.
    let core_changed = name.as_ref().is_some_and(|v| *v != current.name)
        || (bump_platform_version && platform_version != current.platform_version.as_str())
        || runtime_config
            .as_ref()
            .is_some_and(|v| *v != current.runtime_config)
        || program_code
            .as_ref()
            .is_some_and(|v| *v != current.program_code)
        || udf_rust.as_ref().is_some_and(|v| *v != current.udf_rust)
        || udf_toml.as_ref().is_some_and(|v| *v != current.udf_toml)
        || program_config
            .as_ref()
            .is_some_and(|v| *v != current.program_config);

    // Pipeline update is allowed if either:
    // - Current status is `Stopped` AND desired status is `Stopped`
    // - Current status is `Stopped` AND desired status is `Provisioned` AND it is the
    //   compiler doing the update to bump platform version (the early start mechanism)
    // - The update touches only `client_metadata`. Client metadata
    //   (description, tags, ...) is client-generated data
    //   with no deployment semantics, so it can be patched at any time.
    if core_changed
        && !matches!(
            (
                is_compiler_update,
                current.deployment_resources_status,
                current.deployment_resources_desired_status
            ),
            (_, ResourcesStatus::Stopped, ResourcesDesiredStatus::Stopped)
                | (
                    true,
                    ResourcesStatus::Stopped,
                    ResourcesDesiredStatus::Provisioned
                ),
        )
    {
        return Err(DBError::UpdateRestrictedToStopped);
    }

    // If it is a compiler update, then the only thing it must change is the platform_version
    assert!(
        !is_compiler_update
            || (bump_platform_version
                && name.is_none()
                && client_metadata.contains_only_nones()
                && runtime_config.is_none()
                && program_code.is_none()
                && udf_rust.is_none()
                && udf_toml.is_none()
                && program_config.is_none())
    );

    // No-op patch: nothing changed anywhere.
    if !core_changed && !client_metadata_changed {
        return Ok(current.version);
    }

    // Client-metadata-only fast path. Client metadata (description, tags, ...)
    // is client-generated data with no deployment semantics, so patching it
    // must not disturb anything watching the pipeline's state:
    //
    // - `version` is *not* incremented. The runner automaton uses it as a guard
    //   on every resources-status transition (see `pipeline_automata.rs`); only
    //   `TransitionToProvisioning` retries on `OutdatedPipelineVersion`, every
    //   other transition surfaces it as a hard error. Bumping `version` here
    //   would crash mid-flight transitions whenever a metadata patch landed
    //   concurrently.
    // - `refresh_version` is *not* incremented. It is the client-visible
    //   "material change happened" counter; client-metadata edits are not
    //   material.
    //
    // Note that this UPDATE still fires the row-level `pipeline_notify` trigger,
    // which issues a Postgres `NOTIFY` on the `pipeline` channel
    // just like any other write to the row. We do not try to suppress
    // it: the woken runner simply re-reads the pipeline, sees that neither
    // `version` nor `refresh_version` changed, and goes back to sleep.
    // (The `pipeline_monitor_event` table is a separate audit log
    // and plays no part in this wake-up.)
    //
    // Consequently this branch issues a narrow `UPDATE pipeline SET
    // client_metadata` (no version columns touched) and returns
    // `current.version` unchanged.
    if !core_changed {
        let stmt = txn
            .prepare_cached(
                "UPDATE pipeline
                     SET client_metadata = $1
                     WHERE tenant_id = $2 AND name = $3",
            )
            .await?;
        let rows_affected = txn
            .execute(
                &stmt,
                &[
                    &new_client_metadata.to_db_string(),
                    &tenant_id.0,
                    &original_name,
                ],
            )
            .await
            .map_err(maybe_unique_violation)?;
        assert_eq!(rows_affected, 1); // The row must exist as it has been retrieved above
        return Ok(current.version);
    }

    // Certain edits are restricted to cleared storage
    if current.storage_status != StorageStatus::Cleared {
        let mut not_allowed = vec![];
        if name.as_ref().is_some_and(|v| *v != current.name) {
            not_allowed.push("`name`")
        }
        // `platform_version` can be updated.
        // `client_metadata` (description, tags, ...) is client-generated
        // and strongly-typed at the API level; it is written below alongside any core changes.
        // Some fields of `runtime_config` are not allowed to be updated
        if let Some(runtime_config) = &runtime_config {
            if runtime_config.get("workers") != current.runtime_config.get("workers") {
                not_allowed.push("`runtime_config.workers`");
            }
            let one = json!(1);
            if runtime_config.get("hosts").unwrap_or(&one)
                != current.runtime_config.get("hosts").unwrap_or(&one)
            {
                not_allowed.push("`runtime_config.hosts`");
            }
            if fault_tolerance_differs(
                runtime_config.get("fault_tolerance"),
                current.runtime_config.get("fault_tolerance"),
            ) {
                not_allowed.push("`runtime_config.fault_tolerance`");
            }
            if storage_size_differs(
                runtime_config.get("resources"),
                current.runtime_config.get("resources"),
                |resources| resources.storage_max,
                "storage_max",
            ) {
                not_allowed.push("`runtime_config.resources.storage_max`");
            }
            if storage_size_differs(
                runtime_config.get("resources"),
                current.runtime_config.get("resources"),
                |resources| resources.storage_min,
                "storage_min",
            ) {
                not_allowed.push("`runtime_config.resources.storage_min`");
            }
            if runtime_config.get("resources").map(|v| v.get("namespace"))
                != current
                    .runtime_config
                    .get("resources")
                    .map(|v| v.get("namespace"))
            {
                not_allowed.push("`runtime_config.resources.namespace`");
            }
            if runtime_config
                .get("resources")
                .map(|v| v.get("storage_class"))
                != current
                    .runtime_config
                    .get("resources")
                    .map(|v| v.get("storage_class"))
            {
                not_allowed.push("`runtime_config.resources.storage_class`");
            }
            // The clock timezone offset is baked into checkpointed state;
            // absent and `null` both mean "no offset".
            if runtime_config
                .get("clock_timezone_offset")
                .filter(|v| !v.is_null())
                != current
                    .runtime_config
                    .get("clock_timezone_offset")
                    .filter(|v| !v.is_null())
            {
                not_allowed.push("`runtime_config.clock_timezone_offset`");
            }
        }

        if !not_allowed.is_empty() {
            return Err(DBError::EditRestrictedToClearedStorage {
                not_allowed: not_allowed.iter_mut().map(|s| s.to_string()).collect(),
            });
        }
    }

    let program_edited = program_code
        .as_ref()
        .is_some_and(|v| *v != current.program_code)
        || udf_rust.as_ref().is_some_and(|v| *v != current.udf_rust)
        || udf_toml.as_ref().is_some_and(|v| *v != current.udf_toml)
        || program_config
            .as_ref()
            .is_some_and(|v| *v != current.program_config);

    // A user cannot change two programs at the same time. A platform version bump can still
    // change the active program.
    if program_edited && current.staged_program.is_some() {
        return Err(DBError::StagedProgramExists);
    }

    // If the program changed, make the following changes:
    // - increment program version
    // - update platform_version to the current version,
    // - unset the schema
    // - reset the status back to pending.
    let program_changed = (bump_platform_version
        && platform_version != current.platform_version.as_str())
        || program_edited;

    if program_changed {
        bump_platform_version = true;
    }

    // Otherwise, one of the fields is non-null and different, and as such it should be updated
    let stmt = txn
        .prepare_cached(
            "UPDATE pipeline
                 SET name = COALESCE($1, name),
                     client_metadata = $2,
                     platform_version = COALESCE($3, platform_version),
                     runtime_config = COALESCE($4, runtime_config),
                     program_code = COALESCE($5, program_code),
                     udf_rust = COALESCE($6, udf_rust),
                     udf_toml = COALESCE($7, udf_toml),
                     program_config = COALESCE($8, program_config),
                     version = version + 1,
                     refresh_version = refresh_version + 1
                 WHERE tenant_id = $9 AND name = $10",
        )
        .await?;
    let rows_affected = txn
        .execute(
            &stmt,
            &[
                &name,
                &new_client_metadata.to_db_string(),
                &if bump_platform_version {
                    Some(platform_version.to_string())
                } else {
                    None
                },
                &runtime_config.as_ref().map(|v| v.to_string()),
                &program_code,
                &udf_rust,
                &udf_toml,
                &program_config.as_ref().map(|v| v.to_string()),
                &tenant_id.0,
                &original_name,
            ],
        )
        .await
        .map_err(maybe_unique_violation)?;
    assert_eq!(rows_affected, 1); // The row must exist as it has been retrieved before

    if program_changed {
        let stmt = txn
            .prepare_cached(
                "UPDATE pipeline
                 SET program_version = $1,
                     max_program_version = $1,
                     program_info = NULL,
                     program_status = $2,
                     program_status_since = now(),
                     program_error = $3,
                     program_binary_source_checksum = NULL,
                     program_binary_integrity_checksum = NULL,
                     program_info_integrity_checksum = NULL
                 WHERE tenant_id = $4 AND name = $5",
            )
            .await?;
        let rows_affected = txn
            .execute(
                &stmt,
                &[
                    // Above all versions that this pipeline used, also staged ones.
                    &current.next_program_version().0,
                    &ProgramStatus::Pending.to_string(),
                    &serialize_program_error(&ProgramError {
                        sql_compilation: None,
                        rust_compilation: None,
                        system_error: None,
                    })?,
                    &tenant_id.0,
                    &name.clone().unwrap_or(original_name.to_string()), // The name has at this point has potentially been changed from the original name to a new name
                ],
            )
            .await?;
        assert_eq!(rows_affected, 1); // The row must exist as it has been retrieved before
    }

    // A CPU, memory, or volume attributes class edit replaces a change by `PATCH`, which
    // otherwise lasts across restarts.
    if let Some(runtime_config) = &runtime_config
        && let Some(deployment_config) = &current.deployment_config
        && let Some(edited) = merge_deployment_config_on_edit(
            deployment_config,
            &current.runtime_config,
            runtime_config,
        )
    {
        let stmt = txn
            .prepare_cached("UPDATE pipeline SET deployment_config = $1 WHERE id = $2")
            .await?;
        txn.execute(&stmt, &[&edited.to_string(), &current.id.0])
            .await?;
    }

    // A staged program from an older platform version must not move the pipeline back to it.
    if program_changed
        && current
            .staged_program
            .as_ref()
            .is_some_and(|staged| staged.platform_version != platform_version)
    {
        let updates = StagedProgramUpdates {
            program_code: &None,
            udf_rust: &None,
            udf_toml: &None,
            program_config: &None,
        };
        let name = name.as_deref().unwrap_or(original_name);
        stage_program(txn, tenant_id, name, &updates, platform_version).await?;
    }

    new_pipeline_monitor_event(txn, tenant_id, current.id, Uuid::now_v7()).await?;
    Ok(Version(current.version.0 + 1))
}

pub(crate) async fn delete_pipeline(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    name: &str,
) -> Result<PipelineId, DBError> {
    let current = get_pipeline_for_monitoring(txn, tenant_id, name, true).await?;

    // Pipeline deletion is only possible if it is fully stopped
    if current.deployment_resources_status != ResourcesStatus::Stopped
        || current.deployment_resources_desired_status != ResourcesDesiredStatus::Stopped
    {
        return Err(DBError::DeleteRestrictedToFullyStopped);
    }
    if current.storage_status != StorageStatus::Cleared {
        return Err(DBError::DeleteRestrictedToClearedStorage);
    }

    let stmt = txn
        .prepare_cached("DELETE FROM pipeline WHERE tenant_id = $1 AND name = $2")
        .await?;
    let res = txn.execute(&stmt, &[&tenant_id.0, &name]).await?;
    if res > 0 {
        Ok(current.id)
    } else {
        Err(DBError::UnknownPipelineName {
            pipeline_name: name.to_string(),
        })
    }
}

/// What a program status transition does to the stored program information.
#[derive(Clone, Copy)]
enum ProgramInfoUpdate<'a> {
    /// Leaves the column as it is, without a read or a write of its text.
    Keep,
    /// Sets the column to `NULL`.
    Clear,
    Set(&'a serde_json::Value),
}

impl ProgramInfoUpdate<'_> {
    /// The JSON text to store, if there is any.
    fn text(&self) -> Option<String> {
        match self {
            ProgramInfoUpdate::Set(program_info) => Some(program_info.to_string()),
            ProgramInfoUpdate::Keep | ProgramInfoUpdate::Clear => None,
        }
    }
}

/// Sets pipeline program status.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn set_program_status(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    program_version_guard: Version,
    new_program_status: &ProgramStatus,
    new_program_error_sql_compilation: &Option<SqlCompilationInfo>,
    new_program_error_rust_compilation: &Option<RustCompilationInfo>,
    new_program_error_system_error: &Option<String>,
    new_program_info: Option<&serde_json::Value>,
    new_program_binary_source_checksum: &Option<String>,
    new_program_binary_integrity_checksum: &Option<String>,
    new_program_info_integrity_checksum: &Option<String>,
) -> Result<(), DBError> {
    // The program information can hold a large IR, so it is not read here.
    let row = internal_get_pipeline_by_id(
        txn,
        tenant_id,
        pipeline_id,
        PIPELINE_COLUMNS_PROGRAM_STATUS,
        true,
    )
    .await?;
    // The version guard selects the active or the staged program. Their versions are different.
    let current = parse_pipeline_row_program_status(&row, program_version_guard)?;

    // Only if the program whose status is being transitioned is the same one can it be updated
    if current.program_version != program_version_guard {
        return Err(DBError::OutdatedProgramVersion {
            outdated_version: program_version_guard,
            latest_version: current.program_version,
        });
    }

    // Check that the transition from the current status to the new status is permitted
    validate_program_status_transition(current.program_status, *new_program_status)?;

    // Pipeline program status update is only possible if it is stopped.
    // The desired status does not necessarily have to be stopped,
    // in order to accommodate the compilation during early start.
    // A staged program compiles in all deployment statuses.
    if !current.is_staged && current.deployment_resources_status != ResourcesStatus::Stopped {
        return Err(DBError::ProgramStatusUpdateRestrictedToStopped);
    }

    // Determine new values depending on where to transition to
    // Note that None becomes NULL as there is no coalescing in the query.
    let (
        final_program_error_sql_compilation,
        final_program_error_rust_compilation,
        final_program_error_system_error,
        final_program_info,
        final_program_binary_source_checksum,
        final_program_binary_integrity_checksum,
        final_program_info_integrity_checksum,
        increment_refresh_version,
    ) = match &new_program_status {
        ProgramStatus::Pending => {
            assert!(
                new_program_error_sql_compilation.is_none()
                    && new_program_error_rust_compilation.is_none()
                    && new_program_error_system_error.is_none()
                    && new_program_info.is_none()
                    && new_program_binary_source_checksum.is_none()
                    && new_program_binary_integrity_checksum.is_none()
                    && new_program_info_integrity_checksum.is_none()
            );
            (
                None,
                None,
                None,
                ProgramInfoUpdate::Clear,
                None,
                None,
                None,
                true,
            )
        }
        ProgramStatus::CompilingSql => {
            assert!(
                new_program_error_sql_compilation.is_none()
                    && new_program_error_rust_compilation.is_none()
                    && new_program_error_system_error.is_none()
                    && new_program_info.is_none()
                    && new_program_binary_source_checksum.is_none()
                    && new_program_binary_integrity_checksum.is_none()
                    && new_program_info_integrity_checksum.is_none()
            );
            (
                None,
                None,
                None,
                ProgramInfoUpdate::Clear,
                None,
                None,
                None,
                false,
            )
        }
        ProgramStatus::SqlCompiled => {
            // A restarted Rust compiler resets its unfinished programs: their SQL result stays.
            let is_reset = current.program_status == ProgramStatus::CompilingRust
                && new_program_info.is_none();
            assert!(
                new_program_error_sql_compilation.is_none() == is_reset
                    && new_program_error_rust_compilation.is_none()
                    && new_program_error_system_error.is_none()
                    && new_program_info.is_none() == is_reset
                    && new_program_binary_source_checksum.is_none()
                    && new_program_binary_integrity_checksum.is_none()
                    && new_program_info_integrity_checksum.is_none()
            );
            (
                new_program_error_sql_compilation
                    .clone()
                    .or(current.program_error.sql_compilation),
                None,
                None,
                new_program_info.map_or(ProgramInfoUpdate::Keep, ProgramInfoUpdate::Set),
                None,
                None,
                None,
                true,
            )
        }
        ProgramStatus::CompilingRust => {
            assert!(
                new_program_error_sql_compilation.is_none()
                    && new_program_error_rust_compilation.is_none()
                    && new_program_error_system_error.is_none()
                    && new_program_info.is_none()
                    && new_program_binary_source_checksum.is_none()
                    && new_program_binary_integrity_checksum.is_none()
                    && new_program_info_integrity_checksum.is_none()
            );
            (
                current.program_error.sql_compilation,
                None,
                None,
                ProgramInfoUpdate::Keep,
                None,
                None,
                None,
                false,
            )
        }
        ProgramStatus::Success => {
            // Two shapes reach Success. A pipeline arrives from CompilingRust, where its
            // program info and SQL log are already stored, and delivers a binary plus a
            // Rust log; for a Gen-2 pipeline with Rust UDFs, the binary checksums describe
            // its UDF library. A Gen-2 pipeline without Rust UDFs arrives
            // straight from CompilingSql, so it carries its program info and SQL log here
            // and delivers no binary and no Rust log. The Rust log is therefore present
            // exactly when a binary was built, and a half-delivered binary is a bug.
            assert!(
                new_program_error_system_error.is_none()
                    && new_program_info_integrity_checksum.is_some()
                    && (new_program_binary_source_checksum.is_some()
                        == new_program_binary_integrity_checksum.is_some())
                    && (new_program_error_rust_compilation.is_some()
                        == new_program_binary_source_checksum.is_some())
            );
            (
                new_program_error_sql_compilation
                    .clone()
                    .or(current.program_error.sql_compilation),
                new_program_error_rust_compilation.clone(),
                None,
                new_program_info.map_or(ProgramInfoUpdate::Keep, ProgramInfoUpdate::Set),
                new_program_binary_source_checksum.clone(),
                new_program_binary_integrity_checksum.clone(),
                new_program_info_integrity_checksum.clone(),
                true,
            )
        }
        ProgramStatus::SqlError => {
            assert!(
                new_program_error_sql_compilation.is_some()
                    && new_program_error_rust_compilation.is_none()
                    && new_program_error_system_error.is_none()
                    && new_program_info.is_none()
                    && new_program_binary_source_checksum.is_none()
                    && new_program_binary_integrity_checksum.is_none()
                    && new_program_info_integrity_checksum.is_none()
            );
            (
                new_program_error_sql_compilation.clone(),
                None,
                None,
                ProgramInfoUpdate::Clear,
                None,
                None,
                None,
                true,
            )
        }
        ProgramStatus::RustError => {
            assert!(
                new_program_error_sql_compilation.is_none()
                    && new_program_error_rust_compilation.is_some()
                    && new_program_error_system_error.is_none()
                    && new_program_info.is_none()
                    && new_program_binary_source_checksum.is_none()
                    && new_program_binary_integrity_checksum.is_none()
                    && new_program_info_integrity_checksum.is_none()
            );
            (
                current.program_error.sql_compilation,
                new_program_error_rust_compilation.clone(),
                None,
                ProgramInfoUpdate::Keep,
                None,
                None,
                None,
                true,
            )
        }
        ProgramStatus::SystemError => {
            assert!(
                new_program_error_sql_compilation.is_none()
                    && new_program_error_rust_compilation.is_none()
                    && new_program_error_system_error.is_some()
                    && new_program_info.is_none()
                    && new_program_binary_source_checksum.is_none()
                    && new_program_binary_integrity_checksum.is_none()
                    && new_program_info_integrity_checksum.is_none()
            );
            (
                current.program_error.sql_compilation,
                current.program_error.rust_compilation,
                new_program_error_system_error.clone(),
                ProgramInfoUpdate::Keep,
                None,
                None,
                None,
                true,
            )
        }
    };

    // Final program error
    let final_program_error = ProgramError {
        sql_compilation: final_program_error_sql_compilation,
        rust_compilation: final_program_error_rust_compilation,
        system_error: final_program_error_system_error,
    };

    // Validate that the new program information is valid
    if let ProgramInfoUpdate::Set(program_info) = final_program_info {
        validate_program_info(program_info).map_err(|error| DBError::InvalidProgramInfo {
            value: program_info.clone(),
            error,
        })?;
    }

    // Final refresh version
    let final_refresh_version = if increment_refresh_version {
        Version(current.refresh_version.0 + 1)
    } else {
        current.refresh_version
    };

    // Perform query
    let stmt = txn
        .prepare_cached(if current.is_staged {
            "UPDATE pipeline
             SET staged_program_status = $1,
                 staged_program_status_since = now(),
                 staged_program_error = $2,
                 staged_program_info = CASE WHEN $10 THEN staged_program_info ELSE $3 END,
                 staged_program_binary_source_checksum = $4,
                 staged_program_binary_integrity_checksum = $5,
                 staged_program_info_integrity_checksum = $6,
                 refresh_version = $7
             WHERE tenant_id = $8 AND id = $9"
        } else {
            "UPDATE pipeline
             SET program_status = $1,
                 program_status_since = now(),
                 program_error = $2,
                 program_info = CASE WHEN $10 THEN program_info ELSE $3 END,
                 program_binary_source_checksum = $4,
                 program_binary_integrity_checksum = $5,
                 program_info_integrity_checksum = $6,
                 refresh_version = $7
             WHERE tenant_id = $8 AND id = $9"
        })
        .await?;
    let rows_affected = txn
        .execute(
            &stmt,
            &[
                &new_program_status.to_string(),                 // $1: program_status
                &serialize_program_error(&final_program_error)?, // $2: program_error
                &final_program_info.text(),                      // $3: program_info
                &final_program_binary_source_checksum, // $4: program_binary_source_checksum
                &final_program_binary_integrity_checksum, // $5: program_binary_integrity_checksum
                &final_program_info_integrity_checksum, // $6: program_info_integrity_checksum
                &final_refresh_version.0,              // $7: refresh_version
                &tenant_id.0,                          // $8: tenant_id
                &pipeline_id.0,                        // $9: id
                &matches!(final_program_info, ProgramInfoUpdate::Keep), // $10: keep program_info
            ],
        )
        .await?;
    if rows_affected > 0 {
        new_pipeline_monitor_event(txn, tenant_id, pipeline_id, Uuid::now_v7()).await?;
        Ok(())
    } else {
        Err(DBError::UnknownPipeline { pipeline_id })
    }
}

/// Checks a certain precondition for the input parameters of the database operation.
fn check_precondition(condition: bool, info: &str) -> Result<(), DBError> {
    if condition {
        Ok(())
    } else {
        Err(DBError::PreconditionViolation {
            precondition: info.to_string(),
        })
    }
}

/// The program fields that a staging request changes. A `None` field keeps the staged value,
/// or the active value if no program is staged.
pub(crate) struct StagedProgramUpdates<'a> {
    pub program_code: &'a Option<String>,
    pub udf_rust: &'a Option<String>,
    pub udf_toml: &'a Option<String>,
    pub program_config: &'a Option<serde_json::Value>,
}

/// Stages a program next to the active program, in all deployment statuses.
///
/// If the result is equal to the active program and its platform version, this function discards
/// the staged program.
/// If the result is equal to the staged program of this platform version, nothing changes.
/// Otherwise, the staged
/// program gets a new version and compiles again. Only `refresh_version` changes, so the
/// runner does not react.
pub(crate) async fn stage_program(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_name: &str,
    updates: &StagedProgramUpdates<'_>,
    platform_version: &str,
) -> Result<(), DBError> {
    let program_config = match updates.program_config {
        None => None,
        Some(program_config) => {
            let validated = validate_program_config(program_config, false).map_err(|error| {
                DBError::InvalidProgramConfig {
                    value: program_config.clone(),
                    error,
                }
            })?;
            Some(serde_json::to_value(&validated).map_err(|e| {
                DBError::FailedToSerializeProgramConfig {
                    error: e.to_string(),
                }
            })?)
        }
    };

    let current = get_pipeline(txn, tenant_id, pipeline_name, true).await?;
    let (code, udf_rust, udf_toml, config) = match &current.staged_program {
        Some(staged) => (
            &staged.program_code,
            &staged.udf_rust,
            &staged.udf_toml,
            &staged.program_config,
        ),
        None => (
            &current.program_code,
            &current.udf_rust,
            &current.udf_toml,
            &current.program_config,
        ),
    };
    let code = updates.program_code.as_ref().unwrap_or(code);
    let udf_rust = updates.udf_rust.as_ref().unwrap_or(udf_rust);
    let udf_toml = updates.udf_toml.as_ref().unwrap_or(udf_toml);
    let config = program_config.as_ref().unwrap_or(config);

    // At another platform version, the same program compiles ahead of a runtime upgrade.
    let equals_active = *code == current.program_code
        && *udf_rust == current.udf_rust
        && *udf_toml == current.udf_toml
        && *config == current.program_config
        && current.platform_version == platform_version;
    if equals_active {
        if current.staged_program.is_some() {
            discard_staged_program(txn, tenant_id, pipeline_name).await?;
        }
        return Ok(());
    }
    if let Some(staged) = &current.staged_program
        && *code == staged.program_code
        && *udf_rust == staged.udf_rust
        && *udf_toml == staged.udf_toml
        && *config == staged.program_config
        && staged.platform_version == platform_version
    {
        return Ok(());
    }

    let stmt = txn
        .prepare_cached(
            "UPDATE pipeline
             SET staged_program_code = $1,
                 staged_udf_rust = $2,
                 staged_udf_toml = $3,
                 staged_program_config = $4,
                 staged_platform_version = $5,
                 staged_program_version = $6,
                 max_program_version = $6,
                 staged_program_status = $7,
                 staged_program_status_since = now(),
                 staged_program_error = $8,
                 staged_program_info = NULL,
                 staged_program_binary_source_checksum = NULL,
                 staged_program_binary_integrity_checksum = NULL,
                 staged_program_info_integrity_checksum = NULL,
                 refresh_version = refresh_version + 1
             WHERE tenant_id = $9 AND id = $10",
        )
        .await?;
    let rows_affected = txn
        .execute(
            &stmt,
            &[
                code,
                udf_rust,
                udf_toml,
                &config.to_string(),
                &platform_version,
                &current.next_program_version().0,
                &ProgramStatus::Pending.to_string(),
                &serialize_program_error(&ProgramError {
                    sql_compilation: None,
                    rust_compilation: None,
                    system_error: None,
                })?,
                &tenant_id.0,
                &current.id.0,
            ],
        )
        .await?;
    assert_eq!(rows_affected, 1); // The row must exist as it has been retrieved above
    Ok(())
}

/// Discards the staged program. A compilation of it that is in progress becomes outdated.
pub(crate) async fn discard_staged_program(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_name: &str,
) -> Result<(), DBError> {
    let current = get_pipeline(txn, tenant_id, pipeline_name, true).await?;
    if current.staged_program.is_none() {
        return Err(DBError::StagedProgramNotFound);
    }
    let stmt = txn
        .prepare_cached(
            "UPDATE pipeline
             SET staged_program_code = NULL,
                 staged_udf_rust = NULL,
                 staged_udf_toml = NULL,
                 staged_program_config = NULL,
                 staged_platform_version = NULL,
                 staged_program_version = NULL,
                 staged_program_status = NULL,
                 staged_program_status_since = NULL,
                 staged_program_error = NULL,
                 staged_program_info = NULL,
                 staged_program_binary_source_checksum = NULL,
                 staged_program_binary_integrity_checksum = NULL,
                 staged_program_info_integrity_checksum = NULL,
                 refresh_version = refresh_version + 1
             WHERE tenant_id = $1 AND id = $2",
        )
        .await?;
    let rows_affected = txn.execute(&stmt, &[&tenant_id.0, &current.id.0]).await?;
    assert_eq!(rows_affected, 1); // The row must exist as it has been retrieved above
    Ok(())
}

/// Makes the compiled staged program with version `staged_program_version` the active program.
/// The pipeline and its desired status must be stopped, as for a program edit.
pub(crate) async fn apply_staged_program(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_name: &str,
    staged_program_version: Version,
) -> Result<(), DBError> {
    let current = get_pipeline(txn, tenant_id, pipeline_name, true).await?;
    let Some(staged) = &current.staged_program else {
        // A retry of a request that succeeded: the program is already active.
        if current.program_version == staged_program_version {
            return Ok(());
        }
        return Err(DBError::StagedProgramNotFound);
    };
    if staged.program_version != staged_program_version {
        return Err(DBError::StagedProgramVersionMismatch {
            requested_version: staged_program_version,
            staged_version: staged.program_version,
        });
    }
    if staged.program_status != ProgramStatus::Success {
        return Err(DBError::StagedProgramNotReady {
            program_status: staged.program_status,
        });
    }
    if current.deployment_resources_status != ResourcesStatus::Stopped
        || current.deployment_resources_desired_status != ResourcesDesiredStatus::Stopped
    {
        return Err(DBError::StagedProgramApplyRestrictedToStopped);
    }

    // Postgres reads all SET values from the old row. Thus the staged values move to the
    // active columns before the staged columns become NULL.
    let stmt = txn
        .prepare_cached(
            "UPDATE pipeline
             SET program_code = staged_program_code,
                 udf_rust = staged_udf_rust,
                 udf_toml = staged_udf_toml,
                 program_config = staged_program_config,
                 platform_version = staged_platform_version,
                 program_version = staged_program_version,
                 program_status = staged_program_status,
                 program_status_since = staged_program_status_since,
                 program_error = staged_program_error,
                 program_info = staged_program_info,
                 program_binary_source_checksum = staged_program_binary_source_checksum,
                 program_binary_integrity_checksum = staged_program_binary_integrity_checksum,
                 program_info_integrity_checksum = staged_program_info_integrity_checksum,
                 staged_program_code = NULL,
                 staged_udf_rust = NULL,
                 staged_udf_toml = NULL,
                 staged_program_config = NULL,
                 staged_platform_version = NULL,
                 staged_program_version = NULL,
                 staged_program_status = NULL,
                 staged_program_status_since = NULL,
                 staged_program_error = NULL,
                 staged_program_info = NULL,
                 staged_program_binary_source_checksum = NULL,
                 staged_program_binary_integrity_checksum = NULL,
                 staged_program_info_integrity_checksum = NULL,
                 version = version + 1,
                 refresh_version = refresh_version + 1
             WHERE tenant_id = $1 AND id = $2",
        )
        .await?;
    let rows_affected = txn.execute(&stmt, &[&tenant_id.0, &current.id.0]).await?;
    assert_eq!(rows_affected, 1); // The row must exist as it has been retrieved above
    new_pipeline_monitor_event(txn, tenant_id, current.id, Uuid::now_v7()).await?;
    Ok(())
}

/// Dismisses the deployment error.
pub(crate) async fn dismiss_deployment_error(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_name: &str,
) -> Result<(), DBError> {
    let current = get_pipeline_for_monitoring(txn, tenant_id, pipeline_name, true).await?;

    // If an error has to be cleared, then it is only possible if it is fully stopped
    if (current.deployment_resources_status != ResourcesStatus::Stopped
        || current.deployment_resources_desired_status != ResourcesDesiredStatus::Stopped)
        && current.deployment_error.is_some()
    {
        return Err(DBError::DismissErrorRestrictedToFullyStopped);
    }

    let stmt = txn
        .prepare_cached(
            "UPDATE pipeline
             SET deployment_error = NULL
             WHERE tenant_id = $1 AND id = $2",
        )
        .await?;
    let modified_rows = txn.execute(&stmt, &[&tenant_id.0, &current.id.0]).await?;
    if modified_rows > 0 {
        new_pipeline_monitor_event(txn, tenant_id, current.id, Uuid::now_v7()).await?;
        Ok(())
    } else {
        Err(DBError::UnknownPipeline {
            pipeline_id: current.id,
        })
    }
}

/// Sets pipeline desired resources status.
pub(crate) async fn set_deployment_resources_desired_status(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_name: &str,
    new_desired_status: ResourcesDesiredStatus,
    initial_runtime_desired_status: Option<RuntimeDesiredStatus>,
    bootstrap_config: Option<BootstrapConfig>,
    dismiss_error: bool,
) -> Result<PipelineId, DBError> {
    let current = get_pipeline_for_monitoring(txn, tenant_id, pipeline_name, true).await?;

    // Deployment error will be automatically dismissed if this is wanted
    let final_deployment_error = if dismiss_error {
        None
    } else {
        current.deployment_error
    };

    // Check that the desired status can be set
    validate_resources_desired_status_transition(
        current.storage_status,
        current.deployment_resources_status,
        current.deployment_resources_desired_status,
        current.program_status,
        final_deployment_error.clone(),
        new_desired_status,
    )?;

    // DESIRED PROVISIONED INFORMATION
    // Fields that give information about provisioned when setting it as desired.
    // - Stopped: current value unless currently still stopped, in which case it becomes NULL.
    //            This happens when the user calls /start followed immediately by /stop before the
    //            runner notices. Otherwise, another (not desired) status transition will set it
    //            to NULL.
    // - Provisioned: new value
    let (final_deployment_initial, final_bootstrap_config) = match new_desired_status {
        ResourcesDesiredStatus::Stopped => {
            check_precondition(
                initial_runtime_desired_status.is_none(),
                "initial_runtime_desired_status should be None when becoming desired Stopped",
            )?;
            check_precondition(
                bootstrap_config.is_none(),
                "bootstrap_config should be None when becoming desired Stopped",
            )?;
            if current.deployment_resources_status == ResourcesStatus::Stopped {
                (None, None)
            } else {
                (current.deployment_initial, current.bootstrap_policy)
            }
        }
        ResourcesDesiredStatus::Provisioned => {
            check_precondition(
                initial_runtime_desired_status.is_some(),
                "initial_runtime_desired_status should be Some when becoming desired Provisioned",
            )?;
            check_precondition(
                bootstrap_config.is_some(),
                "bootstrap_config should be Some when becoming desired Provisioned",
            )?;
            (initial_runtime_desired_status, bootstrap_config)
        }
    };

    // If the current initial desired runtime status is already set, it cannot be changed
    if let Some(current_initial) = current.deployment_initial
        && let Some(new_initial) = final_deployment_initial
        && current_initial != new_initial
    {
        return Err(DBError::InitialImmutableUnlessStopped);
    }

    // If the current bootstrap policy is already set, it cannot be changed
    if let Some(current_bootstrap_config) = current.bootstrap_policy
        && let Some(new_bootstrap_config) = final_bootstrap_config
        && current_bootstrap_config != new_bootstrap_config
    {
        return Err(DBError::BootstrapPolicyImmutableUnlessStopped);
    }

    // Desired status cannot be set to standby if no file backend is configured
    let is_file_backend = current
        .runtime_config
        .get("storage")
        .and_then(|v| v.get("backend"))
        .and_then(|v| v.get("name"))
        .map(|v| v.as_str() == Some("file"))
        .unwrap_or(false);
    let is_sync_configured = current
        .runtime_config
        .get("storage")
        .and_then(|v| v.get("backend"))
        .and_then(|v| v.get("config"))
        .and_then(|v| v.get("sync"))
        .map(|v| !v.is_null())
        .unwrap_or(false);
    if final_deployment_initial == Some(RuntimeDesiredStatus::Standby)
        && (!is_file_backend || !is_sync_configured)
    {
        return Err(DBError::InitialStandbyNotAllowed);
    }

    let stmt = txn
        .prepare_cached(
            "UPDATE pipeline
             SET deployment_resources_desired_status = $1,
                 deployment_resources_desired_status_since = CASE WHEN deployment_resources_desired_status = $1::VARCHAR THEN deployment_resources_desired_status_since ELSE NOW() END,
                 deployment_initial = $2,
                 bootstrap_policy = $3,
                 deployment_error = $4
             WHERE tenant_id = $5 AND id = $6",
        )
        .await?;
    let modified_rows = txn
        .execute(
            &stmt,
            &[
                &new_desired_status.to_string(),
                &final_deployment_initial.map(runtime_desired_status_to_string),
                &final_bootstrap_config.map(bootstrap_config_to_string),
                &match final_deployment_error {
                    None => None,
                    Some(v) => Some(serialize_error_response(&v)?),
                },
                &tenant_id.0,
                &current.id.0,
            ],
        )
        .await?;
    if modified_rows > 0 {
        new_pipeline_monitor_event(txn, tenant_id, current.id, Uuid::now_v7()).await?;
        Ok(current.id)
    } else {
        Err(DBError::UnknownPipeline {
            pipeline_id: current.id,
        })
    }
}

/// Checks the version guard and that the resources status transition is valid.
/// Returns the current pipeline row in the database.
async fn check_version_guard_and_transition_deployment_resources_status(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    version_guard: Version,
    new_deployment_resources_status: ResourcesStatus,
    remain: bool,
) -> Result<ExtendedPipelineDescrMonitoring, DBError> {
    let current = get_pipeline_by_id_for_monitoring(txn, tenant_id, pipeline_id, true).await?;

    // Use the version guard to check that the deployment is the intended one
    if current.version != version_guard {
        return Err(DBError::OutdatedPipelineVersion {
            outdated_version: version_guard,
            latest_version: current.version,
        });
    }

    // Check transition is permitted by the state machine for resources status
    validate_resources_status_transition(
        current.storage_status,
        current.deployment_resources_status,
        new_deployment_resources_status,
    )?;

    // If the resources status should remain the same or not
    if remain && current.deployment_resources_status != new_deployment_resources_status {
        return Err(DBError::InvalidResourcesStatusRemain {
            current_status: current.deployment_resources_status,
            new_status: new_deployment_resources_status,
        });
    }
    if !remain && current.deployment_resources_status == new_deployment_resources_status {
        return Err(DBError::InvalidResourcesStatusNotRemain {
            current_status: current.deployment_resources_status,
            new_status: new_deployment_resources_status,
        });
    }

    // Generally, the pipeline must be successfully compiled to be able to transition resources
    // status. However, the runner before transitioning from Stopped to Provisioning does a final
    // check to make sure the compilation artifacts exists. If not all exist, compilation is
    // triggered again.
    //
    // As such either (a) the pipeline is successfully compiled, or (b) the resources status
    // transition is Stopped -> Stopped.
    if !matches!(
        (
            current.deployment_resources_status,
            new_deployment_resources_status
        ),
        (ResourcesStatus::Stopped, ResourcesStatus::Stopped)
    ) && current.program_status != ProgramStatus::Success
    {
        return Err(DBError::TransitionRequiresCompiledProgram {
            current: current.deployment_resources_status,
            transition_to: new_deployment_resources_status,
        });
    }

    Ok(current)
}

pub(crate) async fn set_deployment_resources_status_stopped(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    version_guard: Version,
) -> Result<(), DBError> {
    check_version_guard_and_transition_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        version_guard,
        ResourcesStatus::Stopped,
        false,
    )
    .await?;
    let current = get_pipeline_by_id_for_monitoring(txn, tenant_id, pipeline_id, true).await?;

    set_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        ResourcesStatus::Stopped,
        None,
        None,
        None,
        None,
        current.deployment_error,
        None,
        current.deployment_config,
        None,
        None,
        None,
        None,
    )
    .await
}

pub(crate) async fn remain_deployment_resources_status_stopped(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    version_guard: Version,
    deployment_error: ErrorResponse,
) -> Result<(), DBError> {
    check_version_guard_and_transition_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        version_guard,
        ResourcesStatus::Stopped,
        true,
    )
    .await?;
    let current = get_pipeline_by_id_for_monitoring(txn, tenant_id, pipeline_id, true).await?;

    set_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        ResourcesStatus::Stopped,
        None,
        None,
        None,
        None,
        Some(deployment_error),
        None,
        current.deployment_config,
        None,
        None,
        None,
        None,
    )
    .await
}

pub(crate) async fn set_deployment_resources_status_provisioning(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    version_guard: Version,
    new_deployment_id: Uuid,
    new_deployment_config: serde_json::Value,
) -> Result<(), DBError> {
    check_version_guard_and_transition_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        version_guard,
        ResourcesStatus::Provisioning,
        false,
    )
    .await?;
    validate_deployment_config(&new_deployment_config).map_err(|error| {
        DBError::InvalidDeploymentConfig {
            value: new_deployment_config.clone(),
            error,
        }
    })?;
    let current = get_pipeline_by_id_for_monitoring(txn, tenant_id, pipeline_id, true).await?;

    set_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        ResourcesStatus::Provisioning,
        None, // This will become Some again by the `remains_` function
        None,
        None,
        None,
        None,
        Some(new_deployment_id),
        Some(new_deployment_config),
        None,
        None,
        current.deployment_initial,
        current.bootstrap_policy,
    )
    .await
}

pub(crate) async fn remain_deployment_resources_status_provisioning(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    version_guard: Version,
    new_deployment_resources_status_details: serde_json::Value,
) -> Result<(), DBError> {
    check_version_guard_and_transition_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        version_guard,
        ResourcesStatus::Provisioning,
        true,
    )
    .await?;

    remain_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        Some(new_deployment_resources_status_details),
        None,
        None,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn set_deployment_resources_status_provisioned(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    version_guard: Version,
    new_deployment_location: String,
    new_deployment_resources_status_details: serde_json::Value,
    new_deployment_runtime_status: RuntimeStatus,
    new_deployment_runtime_status_details: serde_json::Value,
    new_deployment_runtime_desired_status: RuntimeDesiredStatus,
) -> Result<(), DBError> {
    check_version_guard_and_transition_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        version_guard,
        ResourcesStatus::Provisioned,
        false,
    )
    .await?;
    let current = get_pipeline_by_id_for_monitoring(txn, tenant_id, pipeline_id, true).await?;

    set_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        ResourcesStatus::Provisioned,
        Some(new_deployment_resources_status_details),
        Some(new_deployment_runtime_status),
        Some(new_deployment_runtime_status_details),
        Some(new_deployment_runtime_desired_status),
        None,
        current.deployment_id,
        current.deployment_config,
        Some(new_deployment_location),
        None,
        current.deployment_initial,
        current.bootstrap_policy,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn remain_deployment_resources_status_provisioned(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    version_guard: Version,
    new_deployment_resources_status_details: serde_json::Value,
    new_deployment_runtime_status: RuntimeStatus,
    new_deployment_runtime_status_details: serde_json::Value,
    new_deployment_runtime_desired_status: RuntimeDesiredStatus,
    new_storage_status_details: Option<serde_json::Value>,
) -> Result<(), DBError> {
    check_version_guard_and_transition_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        version_guard,
        ResourcesStatus::Provisioned,
        true,
    )
    .await?;

    remain_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        Some(new_deployment_resources_status_details),
        Some(new_deployment_runtime_status),
        Some(new_deployment_runtime_status_details),
        Some(new_deployment_runtime_desired_status),
        new_storage_status_details,
    )
    .await
}

pub(crate) async fn set_deployment_resources_status_stopping(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    version_guard: Version,
    new_deployment_error: Option<ErrorResponse>,
    new_storage_status_details: Option<serde_json::Value>,
) -> Result<(), DBError> {
    check_version_guard_and_transition_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        version_guard,
        ResourcesStatus::Stopping,
        false,
    )
    .await?;
    let current = get_pipeline_by_id_for_monitoring(txn, tenant_id, pipeline_id, true).await?;

    set_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        ResourcesStatus::Stopping,
        None, // If stopping fails, this will become Some again by the `remains_` function
        None,
        None,
        None,
        new_deployment_error,
        current.deployment_id,
        current.deployment_config,
        None,
        new_storage_status_details,
        None,
        None,
    )
    .await
}

pub(crate) async fn remain_deployment_resources_status_stopping(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    version_guard: Version,
    new_deployment_resources_status_details: serde_json::Value,
) -> Result<(), DBError> {
    check_version_guard_and_transition_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        version_guard,
        ResourcesStatus::Stopping,
        true,
    )
    .await?;

    remain_deployment_resources_status(
        txn,
        tenant_id,
        pipeline_id,
        Some(new_deployment_resources_status_details),
        None,
        None,
        None,
        None,
    )
    .await
}

/// Does not change the deployment resources status, but does update a subset of the fields that can
/// be updated while the status stays the same.
///
/// **Important:** only `new_storage_status_details` is coalesced. All other arguments are NOT
/// coalesced, meaning that if they are `None`, then the field will become NULL.
#[allow(clippy::too_many_arguments)]
async fn set_deployment_resources_status(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    final_deployment_resources_status: ResourcesStatus,
    final_deployment_resources_status_details: Option<serde_json::Value>,
    final_deployment_runtime_status: Option<RuntimeStatus>,
    final_deployment_runtime_status_details: Option<serde_json::Value>,
    final_deployment_runtime_desired_status: Option<RuntimeDesiredStatus>,
    final_deployment_error: Option<ErrorResponse>,
    final_deployment_id: Option<Uuid>,
    final_deployment_config: Option<serde_json::Value>,
    final_deployment_location: Option<String>,
    new_storage_status_details: Option<serde_json::Value>,
    final_deployment_initial: Option<RuntimeDesiredStatus>,
    final_bootstrap_config: Option<BootstrapConfig>,
) -> Result<(), DBError> {
    // Validate that the new storage status details is valid
    if let Some(storage_status_details) = &new_storage_status_details {
        let _ = validate_storage_status_details(storage_status_details).map_err(|error| {
            DBError::InvalidStorageStatusDetails {
                value: storage_status_details.clone(),
                error,
            }
        })?;
    }

    // Execute query
    let stmt = txn
        .prepare_cached(
            "UPDATE pipeline
                 SET deployment_error = $1,
                     deployment_config = $2,
                     deployment_location = $3,
                     storage_status_details = COALESCE($4::VARCHAR, storage_status_details),
                     deployment_id = $5,
                     deployment_initial = $6,
                     bootstrap_policy = $7,
                     deployment_resources_status = $8,
                     deployment_resources_status_details = $9::VARCHAR,
                     deployment_resources_status_since = CASE WHEN deployment_resources_status = $8::VARCHAR THEN deployment_resources_status_since ELSE NOW() END,
                     deployment_runtime_status = $10::VARCHAR,
                     deployment_runtime_status_details = $11::VARCHAR,
                     deployment_runtime_status_since = CASE WHEN $10::VARCHAR IS NULL THEN NULL ELSE (CASE WHEN deployment_runtime_status = $10::VARCHAR THEN deployment_runtime_status_since ELSE NOW() END) END,
                     deployment_runtime_desired_status = $12::VARCHAR,
                     deployment_runtime_desired_status_since = CASE WHEN $12::VARCHAR IS NULL THEN NULL ELSE (CASE WHEN deployment_runtime_desired_status = $12::VARCHAR THEN deployment_runtime_desired_status_since ELSE NOW() END) END,
                     refresh_version = refresh_version + 1
                 WHERE tenant_id = $13 AND id = $14",
        )
        .await?;
    let rows_affected = txn
        .execute(
            &stmt,
            &[
                &match final_deployment_error {
                    None => None,
                    Some(v) => Some(serialize_error_response(&v)?),
                }, // $1: deployment_error
                &final_deployment_config.map(|v| v.to_string()), // $2: deployment_config
                &final_deployment_location,                      // $3: deployment_location
                &new_storage_status_details.map(|v| v.to_string()), // $4: storage_status_details
                &final_deployment_id,                            // $5: deployment_id
                &final_deployment_initial.map(runtime_desired_status_to_string), // $6: deployment_initial
                &final_bootstrap_config.map(bootstrap_config_to_string), // $7: bootstrap_config
                &final_deployment_resources_status.to_string(), // $8: deployment_resources_status,
                &final_deployment_resources_status_details.map(|v| v.to_string()), // $9: deployment_resources_status_details,
                &final_deployment_runtime_status.map(runtime_status_to_string), // $10: deployment_runtime_status,
                &final_deployment_runtime_status_details.map(|v| v.to_string()), // $11: deployment_runtime_status_details,
                &final_deployment_runtime_desired_status.map(runtime_desired_status_to_string), // $12: deployment_runtime_desired_status,
                &tenant_id.0,   // $13: tenant_id
                &pipeline_id.0, // $14: id
            ],
        )
        .await?;
    if rows_affected > 0 {
        new_pipeline_monitor_event(txn, tenant_id, pipeline_id, Uuid::now_v7()).await?;
        Ok(())
    } else {
        Err(DBError::UnknownPipeline { pipeline_id })
    }
}

/// Does not change the deployment resources status, but does update a subset of the fields that can
/// be updated while the status stays the same.
///
/// **Important:** the arguments are coalesced, meaning that if they are `None`, then the existing
/// value remains (rather than setting it to NULL).
#[allow(clippy::too_many_arguments)]
async fn remain_deployment_resources_status(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    new_deployment_resources_status_details: Option<serde_json::Value>,
    new_deployment_runtime_status: Option<RuntimeStatus>,
    new_deployment_runtime_status_details: Option<serde_json::Value>,
    new_deployment_runtime_desired_status: Option<RuntimeDesiredStatus>,
    new_storage_status_details: Option<serde_json::Value>,
) -> Result<(), DBError> {
    // Validate that the new storage status details is valid
    if let Some(storage_status_details) = &new_storage_status_details {
        let _ = validate_storage_status_details(storage_status_details).map_err(|error| {
            DBError::InvalidStorageStatusDetails {
                value: storage_status_details.clone(),
                error,
            }
        })?;
    }

    let stmt = txn
        .prepare_cached(
            "UPDATE pipeline
                 SET deployment_resources_status_details = COALESCE($1::VARCHAR, deployment_resources_status_details),
                     deployment_runtime_status = COALESCE($2::VARCHAR, deployment_runtime_status),
                     deployment_runtime_status_details = COALESCE($3::VARCHAR, deployment_runtime_status_details),
                     deployment_runtime_status_since = CASE WHEN $2::VARCHAR IS NULL THEN deployment_runtime_status_since ELSE (CASE WHEN deployment_runtime_status = $2::VARCHAR THEN deployment_runtime_status_since ELSE NOW() END) END,
                     deployment_runtime_desired_status = COALESCE($4::VARCHAR, deployment_runtime_desired_status),
                     deployment_runtime_desired_status_since = CASE WHEN $4::VARCHAR IS NULL THEN deployment_runtime_desired_status_since ELSE (CASE WHEN deployment_runtime_desired_status = $4::VARCHAR THEN deployment_runtime_desired_status_since ELSE NOW() END) END,
                     storage_status_details = COALESCE($5::VARCHAR, storage_status_details),
                     refresh_version = refresh_version + 1
                 WHERE tenant_id = $6 AND id = $7",
        )
        .await?;
    let rows_affected = txn
        .execute(
            &stmt,
            &[
                &new_deployment_resources_status_details
                    .as_ref()
                    .map(|v| v.to_string()), // $1: deployment_resources_status_details,
                &new_deployment_runtime_status.map(runtime_status_to_string), // $2: deployment_runtime_status,
                &new_deployment_runtime_status_details
                    .as_ref()
                    .map(|v| v.to_string()), // $3: deployment_runtime_status_details,
                &new_deployment_runtime_desired_status.map(runtime_desired_status_to_string), // $4: deployment_runtime_desired_status,
                &new_storage_status_details.map(|v| v.to_string()), // $5: storage_status_details
                &tenant_id.0,                                       // $6: tenant_id
                &pipeline_id.0,                                     // $7: id
            ],
        )
        .await?;
    if rows_affected > 0 {
        new_pipeline_monitor_event(txn, tenant_id, pipeline_id, Uuid::now_v7()).await?;
        Ok(())
    } else {
        Err(DBError::UnknownPipeline { pipeline_id })
    }
}

/// Sets pipeline storage status.
pub(crate) async fn set_storage_status(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    new_storage_status: StorageStatus,
) -> Result<(), DBError> {
    let current = get_pipeline_by_id_for_monitoring(txn, tenant_id, pipeline_id, true).await?;

    // Check that the transition is permitted
    validate_storage_status_transition(
        current.deployment_resources_status,
        current.deployment_resources_desired_status,
        current.storage_status,
        new_storage_status,
    )?;

    // If the storage is (getting) cleared, its details are no longer relevant
    let storage_status_details = if new_storage_status == StorageStatus::Clearing
        || new_storage_status == StorageStatus::Cleared
    {
        None
    } else {
        current.storage_status_details
    };

    // Execute query
    let stmt = txn
        .prepare_cached(
            "UPDATE pipeline
                 SET storage_status = $1,
                     storage_status_details = $2
                 WHERE tenant_id = $3 AND id = $4",
        )
        .await?;
    let rows_affected = txn
        .execute(
            &stmt,
            &[
                &new_storage_status.to_string(),
                &storage_status_details.map(|v| v.to_string()),
                &tenant_id.0,
                &pipeline_id.0,
            ],
        )
        .await?;
    if rows_affected > 0 {
        new_pipeline_monitor_event(txn, tenant_id, pipeline_id, Uuid::now_v7()).await?;
        Ok(())
    } else {
        Err(DBError::UnknownPipeline { pipeline_id })
    }
}

/// Increments notify counter such that any LISTEN mechanism is appraised.
pub(crate) async fn increment_notify_counter(
    txn: &Transaction<'_>,
    tenant_id: TenantId,
    pipeline_name: &str,
) -> Result<(), DBError> {
    let stmt = txn
        .prepare_cached(
            "UPDATE pipeline
                 SET notify_counter = notify_counter + 1
                 WHERE tenant_id = $1 AND name = $2",
        )
        .await?;
    let rows_affected = txn.execute(&stmt, &[&tenant_id.0, &pipeline_name]).await?;
    if rows_affected > 0 {
        Ok(())
    } else {
        Err(DBError::UnknownPipelineName {
            pipeline_name: pipeline_name.to_string(),
        })
    }
}

/// Lists pipeline ids across all tenants.
pub(crate) async fn list_pipeline_ids_across_all_tenants(
    txn: &Transaction<'_>,
) -> Result<Vec<(TenantId, PipelineId)>, DBError> {
    let stmt = txn
        .prepare_cached(
            "SELECT p.tenant_id, p.id
             FROM pipeline AS p
             ORDER BY p.id ASC
            ",
        )
        .await?;
    let rows: Vec<Row> = txn.query(&stmt, &[]).await?;
    let mut pipelines = Vec::with_capacity(rows.len());
    for row in rows {
        let tenant_id = TenantId(row.get(0));
        let pipeline_id = PipelineId(row.get(1));
        pipelines.push((tenant_id, pipeline_id));
    }
    Ok(pipelines)
}

/// Retrieves a list of all pipelines across all tenants.
/// The descriptors only have the fields relevant to monitoring.
pub(crate) async fn list_pipelines_across_all_tenants_for_monitoring(
    txn: &Transaction<'_>,
) -> Result<Vec<(TenantId, ExtendedPipelineDescrMonitoring)>, DBError> {
    let stmt = txn
        .prepare_cached(&format!(
            "SELECT p.tenant_id, {PIPELINE_COLUMNS_MONITORING}
             FROM pipeline AS p
             ORDER BY p.id ASC
            "
        ))
        .await?;
    let rows: Vec<Row> = txn.query(&stmt, &[]).await?;
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push((
            TenantId(row.get("tenant_id")),
            parse_pipeline_row_monitoring(&row)?,
        ));
    }
    Ok(result)
}

/// Retrieves a list of pipelines across all tenants that belong to the worker ID which are
/// `Stopped` and are either:
/// - of the same platform version and are `CompilingSql`
/// - of a different platform version and are either `Pending` or `CompilingSql`
///
/// The SQL compiler worker will use the result of this to reset the compilation of those
/// pipelines in the database, before picking up its next job.
pub(crate) async fn list_pipelines_across_all_tenants_needing_sql_compilation_clear(
    txn: &Transaction<'_>,
    platform_version: &str,
    worker_id: usize,
    total_workers: usize,
) -> Result<Vec<(TenantId, ExtendedPipelineDescrMonitoring)>, DBError> {
    // Predicate changes must be mirrored in count_pipelines_needing_compilation.
    let stmt = txn
        .prepare_cached(&format!(
            "SELECT p.tenant_id, {PIPELINE_COLUMNS_MONITORING}
             FROM pipeline AS p
             WHERE p.deployment_resources_status = 'stopped'
                   AND (
                      (p.platform_version = $1 AND p.program_status = 'compiling_sql')
                      OR
                      (p.platform_version != $1 AND (p.program_status = 'pending' OR p.program_status = 'compiling_sql'))
                   )
                   AND ({PIPELINE_ID_SQL_HASH_FUNCTION_CALL} % $2) = $3
             ORDER BY p.id ASC
             FOR UPDATE
            "
        ))
        .await?;
    let rows: Vec<Row> = txn
        .query(
            &stmt,
            &[
                &platform_version.to_string(),
                &(total_workers as i64),
                &(worker_id as i64),
            ],
        )
        .await?;
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push((
            TenantId(row.get("tenant_id")),
            parse_pipeline_row_monitoring(&row)?,
        ));
    }
    Ok(result)
}

/// Retrieves a list of pipelines across all tenants that belong to the worker ID which are
/// `Stopped` and are either:
/// - of the same platform version and are `CompilingRust`
/// - of a different platform version and are either `SqlCompiled` or `CompilingRust`
///
/// The Rust compiler worker will use the result of this to reset the compilation of those
/// pipelines in the database, before picking up its next job.
pub(crate) async fn list_pipelines_across_all_tenants_needing_rust_compilation_clear(
    txn: &Transaction<'_>,
    platform_version: &str,
    worker_id: usize,
    total_workers: usize,
) -> Result<Vec<(TenantId, ExtendedPipelineDescrMonitoring)>, DBError> {
    // Predicate changes must be mirrored in count_pipelines_needing_compilation.
    let stmt = txn
        .prepare_cached(&format!(
            "SELECT p.tenant_id, {PIPELINE_COLUMNS_MONITORING}
             FROM pipeline AS p
             WHERE p.deployment_resources_status = 'stopped'
                   AND (
                      (p.platform_version = $1 AND p.program_status = 'compiling_rust')
                      OR
                      (p.platform_version != $1 AND (p.program_status = 'sql_compiled' OR p.program_status = 'compiling_rust'))
                   )
                   AND ({PIPELINE_ID_SQL_HASH_FUNCTION_CALL} % $2) = $3
             ORDER BY p.id ASC
             FOR UPDATE
            "
        ))
        .await?;
    let rows: Vec<Row> = txn
        .query(
            &stmt,
            &[
                &platform_version.to_string(),
                &(total_workers as i64),
                &(worker_id as i64),
            ],
        )
        .await?;
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push((
            TenantId(row.get("tenant_id")),
            parse_pipeline_row_monitoring(&row)?,
        ));
    }
    Ok(result)
}

/// Retrieves the pipeline which is stopped, whose program status has been Pending
/// for the longest, and is of the current platform version. Returns `None` if none is found.
pub(crate) async fn get_next_sql_compilation(
    txn: &Transaction<'_>,
    platform_version: &str,
    worker_id: usize,
    total_workers: usize,
) -> Result<Option<(TenantId, ExtendedPipelineDescr)>, DBError> {
    // Predicate changes must be mirrored in count_pipelines_needing_compilation.
    let stmt = txn
        .prepare_cached(&format!(
            "SELECT p.tenant_id, {PIPELINE_COLUMNS_ALL}
             FROM pipeline AS p
             WHERE p.deployment_resources_status = 'stopped'
                   AND p.program_status = 'pending'
                   AND p.platform_version = $1
                   AND ({PIPELINE_ID_SQL_HASH_FUNCTION_CALL} % $2) = $3
             ORDER BY p.program_status_since ASC, p.id ASC
             LIMIT 1
            "
        ))
        .await?;
    let row = txn
        .query_opt(
            &stmt,
            &[
                &platform_version.to_string(), // $1: platform_version
                &(total_workers as i64),       // $2: total_workers
                &(worker_id as i64),           // $3: worker_id
            ],
        )
        .await?;
    let staged =
        get_next_staged_compilation(txn, "pending", platform_version, worker_id, total_workers)
            .await?;
    longest_waiting(row, staged)
}

/// Retrieves the pipeline which is stopped, whose program status has been SqlCompiled
/// for the longest, and is of the current platform version. Returns `None` if none is found.
pub(crate) async fn get_next_rust_compilation(
    txn: &Transaction<'_>,
    platform_version: &str,
    worker_id: usize,
    total_workers: usize,
) -> Result<Option<(TenantId, ExtendedPipelineDescr)>, DBError> {
    // Predicate changes must be mirrored in count_pipelines_needing_compilation.
    let stmt = txn
        .prepare_cached(&format!(
            "SELECT p.tenant_id, {PIPELINE_COLUMNS_ALL}
             FROM pipeline AS p
             WHERE p.deployment_resources_status = 'stopped'
                   AND p.program_status = 'sql_compiled'
                   AND p.platform_version = $1
                   AND ({PIPELINE_ID_SQL_HASH_FUNCTION_CALL} % $2) = $3
             ORDER BY p.program_status_since ASC, p.id ASC
             LIMIT 1
            "
        ))
        .await?;
    let row = txn
        .query_opt(
            &stmt,
            &[
                &platform_version.to_string(), // $1: platform_version
                &(total_workers as i64),       // $2: total_workers
                &(worker_id as i64),           // $3: worker_id
            ],
        )
        .await?;
    let staged = get_next_staged_compilation(
        txn,
        "sql_compiled",
        platform_version,
        worker_id,
        total_workers,
    )
    .await?;
    longest_waiting(row, staged)
}

/// The active or the staged program that waited longest, the active one on a tie. Thus neither
/// slot can wait without limit.
fn longest_waiting(
    active: Option<Row>,
    staged: Option<(TenantId, ExtendedPipelineDescr)>,
) -> Result<Option<(TenantId, ExtendedPipelineDescr)>, DBError> {
    let active = match active {
        None => None,
        Some(row) => Some((
            TenantId(row.get("tenant_id")),
            parse_pipeline_row_all(&row, ProgramInfoFields::All)?,
        )),
    };
    Ok(match (active, staged) {
        (Some(active), Some(staged))
            if (staged.1.program_status_since, staged.1.id)
                < (active.1.program_status_since, active.1.id) =>
        {
            Some(staged)
        }
        (active, staged) => active.or(staged),
    })
}

/// Retrieves the staged program with `program_status` and the current platform version that
/// waited longest on the shard of this worker, in the form of the active program. A staged
/// program compiles in all deployment statuses.
async fn get_next_staged_compilation(
    txn: &Transaction<'_>,
    program_status: &str,
    platform_version: &str,
    worker_id: usize,
    total_workers: usize,
) -> Result<Option<(TenantId, ExtendedPipelineDescr)>, DBError> {
    // Predicate changes must be mirrored in count_pipelines_needing_compilation.
    let stmt = txn
        .prepare_cached(&format!(
            "SELECT p.tenant_id, {PIPELINE_COLUMNS_ALL}
             FROM pipeline AS p
             WHERE p.staged_program_status = '{program_status}'
                   AND p.staged_platform_version = $1
                   AND ({PIPELINE_ID_SQL_HASH_FUNCTION_CALL} % $2) = $3
             ORDER BY p.staged_program_status_since ASC, p.id ASC
             LIMIT 1
            "
        ))
        .await?;
    let row = txn
        .query_opt(
            &stmt,
            &[
                &platform_version.to_string(), // $1: platform_version
                &(total_workers as i64),       // $2: total_workers
                &(worker_id as i64),           // $3: worker_id
            ],
        )
        .await?;
    match row {
        None => Ok(None),
        Some(row) => Ok(Some((
            TenantId(row.get("tenant_id")),
            parse_pipeline_row_all(&row, ProgramInfoFields::All)?
                .with_staged_program_active()
                .expect("the query selects only a pipeline that has a staged program"),
        ))),
    }
}

/// Resets the staged programs on the shard of this worker that a compiler did not finish, as
/// for active programs. At the current platform version, the interrupted step goes back into
/// the queue. At another platform version, the program compiles again with a new version.
/// The SQL worker (`is_sql`) resets `CompilingSql`. The Rust worker resets `CompilingRust`.
pub(crate) async fn reset_staged_compilations_for_worker(
    txn: &Transaction<'_>,
    is_sql: bool,
    platform_version: &str,
    worker_id: usize,
    total_workers: usize,
) -> Result<(), DBError> {
    let (compiling, requeued, other_platform) = if is_sql {
        ("compiling_sql", "pending", "('pending', 'compiling_sql')")
    } else {
        (
            "compiling_rust",
            "sql_compiled",
            "('sql_compiled', 'compiling_rust')",
        )
    };
    // Predicate changes must be mirrored in count_pipelines_needing_compilation.
    let requeue = txn
        .prepare_cached(&format!(
            "UPDATE pipeline AS p
             SET staged_program_status = '{requeued}',
                 staged_program_status_since = now(),
                 refresh_version = refresh_version + 1
             WHERE p.staged_platform_version = $1
                   AND p.staged_program_status = '{compiling}'
                   AND ({PIPELINE_ID_SQL_HASH_FUNCTION_CALL} % $2) = $3"
        ))
        .await?;
    let restage = txn
        .prepare_cached(&format!(
            "UPDATE pipeline AS p
             SET staged_platform_version = $1,
                 staged_program_version = GREATEST(p.program_version, p.staged_program_version, p.max_program_version) + 1,
                 max_program_version = GREATEST(p.program_version, p.staged_program_version, p.max_program_version) + 1,
                 staged_program_status = 'pending',
                 staged_program_status_since = now(),
                 staged_program_error = $4,
                 staged_program_info = NULL,
                 staged_program_binary_source_checksum = NULL,
                 staged_program_binary_integrity_checksum = NULL,
                 staged_program_info_integrity_checksum = NULL,
                 refresh_version = refresh_version + 1
             WHERE p.staged_platform_version != $1
                   AND p.staged_program_status IN {other_platform}
                   AND ({PIPELINE_ID_SQL_HASH_FUNCTION_CALL} % $2) = $3"
        ))
        .await?;
    let shard: [&(dyn tokio_postgres::types::ToSql + Sync); 3] = [
        &platform_version,
        &(total_workers as i64),
        &(worker_id as i64),
    ];
    txn.execute(&requeue, &shard).await?;
    let no_error = serialize_program_error(&ProgramError {
        sql_compilation: None,
        rust_compilation: None,
        system_error: None,
    })?;
    txn.execute(&restage, &[shard[0], shard[1], shard[2], &no_error])
        .await?;
    Ok(())
}

/// Counts pipelines with outstanding compilation work.
///
/// The predicate must remain the union of the predicates of the four worker
/// queries above (the two `_needing_*_compilation_clear` lists and the two
/// `get_next_*_compilation` pickers) across all shards and platform versions:
/// the count is greater than zero if and only if some compiler worker would
/// act. It drives compiler autoscaling in the enterprise runner.
pub(crate) async fn count_pipelines_needing_compilation(
    txn: &Transaction<'_>,
) -> Result<u64, DBError> {
    let stmt = txn
        .prepare_cached(
            "SELECT COUNT(*)
             FROM pipeline AS p
             WHERE (p.deployment_resources_status = 'stopped'
                    AND p.program_status IN ('pending', 'compiling_sql', 'sql_compiled', 'compiling_rust'))
                   OR p.staged_program_status IN ('pending', 'compiling_sql', 'sql_compiled', 'compiling_rust')
            ",
        )
        .await?;
    let row = txn.query_one(&stmt, &[]).await?;
    let count: i64 = row.get(0);
    Ok(count as u64)
}

/// Retrieves every pipeline program whose artifacts must be retained, across all tenants:
/// those fully compiled, and those still compiling. A staged program has its own entry.
///
/// Both compiling statuses are included because each one covers a window in which an
/// artifact is already on disk while the checksum naming it is not yet in the row.
/// `CompilingRust` covers the binary and program info a legacy program delivers, and the
/// UDF library and program info a Gen-2 program with Rust UDFs delivers; `CompilingSql`
/// covers the program info a Gen-2 program without them delivers. Either is written before
/// the row moves to `Success`.
pub(crate) async fn list_pipeline_programs_across_all_tenants(
    txn: &Transaction<'_>,
) -> Result<Vec<PipelineProgramArtifacts>, DBError> {
    let stmt = txn
        .prepare_cached(
            "SELECT p.id, p.program_version, p.program_binary_source_checksum, p.program_binary_integrity_checksum, p.program_info_integrity_checksum, p.program_config, p.program_status
             FROM pipeline AS p
             WHERE p.program_status = 'success' OR p.program_status = 'compiling_rust' OR p.program_status = 'compiling_sql'
             UNION ALL
             SELECT p.id, p.staged_program_version, p.staged_program_binary_source_checksum, p.staged_program_binary_integrity_checksum, p.staged_program_info_integrity_checksum, p.staged_program_config, p.staged_program_status
             FROM pipeline AS p
             WHERE p.staged_program_status IN ('success', 'compiling_rust', 'compiling_sql')
             ORDER BY 1 ASC, 2 ASC
            ",
        )
        .await?;
    let rows = txn.query(&stmt, &[]).await?;
    rows.iter()
        .map(|row| {
            Ok(PipelineProgramArtifacts {
                pipeline_id: PipelineId(row.get(0)),
                program_version: Version(row.get(1)),
                program_status: row.get::<_, String>(6).try_into()?,
                program_binary_source_checksum: row.get::<_, Option<String>>(2),
                program_binary_integrity_checksum: row.get::<_, Option<String>>(3),
                program_info_integrity_checksum: row.get::<_, Option<String>>(4),
                // Derived from the parsed configuration rather than a SQL comparison against the
                // literal `gen2`, so what selects the engine stays defined in one place.
                // `program_config` is a VARCHAR holding JSON text, as the other readers of this
                // column treat it.
                is_gen2: serde_json::from_str::<serde_json::Value>(row.get::<_, &str>(5))
                    .ok()
                    .and_then(|config| validate_program_config(&config, true).ok())
                    .map(|config| config.runtime_version().is_gen2())
                    .unwrap_or(false),
            })
        })
        .collect()
}

/// Store a support data collection entry
pub(crate) async fn store_support_data_collection(
    txn: &Transaction<'_>,
    pipeline_id: PipelineId,
    tenant_id: TenantId,
    support_bundle: &SupportBundleData,
) -> Result<(), DBError> {
    let query = r#"
        INSERT INTO support_data_collections
        (pipeline_id, tenant_id, collected_at, support_bundle_data)
        VALUES ($1, $2, $3, $4)
    "#;

    // Serialize the support bundle data using MessagePack
    let serialized_data = to_vec(support_bundle).map_err(|e| DBError::InvalidJsonData {
        data: "support_bundle_data".to_string(),
        error: format!("Failed to serialize support bundle data: {}", e),
    })?;

    let stmt = txn.prepare_cached(query).await?;
    txn.execute(
        &stmt,
        &[
            &pipeline_id.0,
            &tenant_id.0,
            &support_bundle.time.naive_utc(),
            &serialized_data,
        ],
    )
    .await?;

    Ok(())
}

/// Clean up old support data collections for a pipeline.
///
/// Returns the number of deleted collections.
pub(crate) async fn cleanup_old_support_data_collections(
    txn: &Transaction<'_>,
    pipeline_id: PipelineId,
    retention_count: i64,
) -> Result<u64, DBError> {
    let query = r#"
        DELETE FROM support_data_collections
        WHERE pipeline_id = $1
        AND id NOT IN (
            SELECT id FROM support_data_collections
            WHERE pipeline_id = $1
            ORDER BY collected_at DESC
            LIMIT $2
        )
    "#;

    let stmt = txn.prepare_cached(query).await?;
    let r = txn
        .execute(&stmt, &[&pipeline_id.0, &retention_count])
        .await?;

    Ok(r)
}

/// Get support bundle data for a pipeline.
pub(crate) async fn get_support_bundle_data(
    txn: &Transaction<'_>,
    pipeline_id: PipelineId,
    limit: u64,
) -> Result<Vec<SupportBundleData>, DBError> {
    let query = r#"
        SELECT support_bundle_data
        FROM support_data_collections
        WHERE pipeline_id = $1
        ORDER BY collected_at DESC
        LIMIT $2
    "#;

    let limit = limit as i64;
    let rows = txn.query(query, &[&pipeline_id.0, &limit]).await?;

    let mut bundles = Vec::new();
    for row in rows {
        let data: Vec<u8> = row.get("support_bundle_data");
        let bundle = from_slice(&data).map_err(|e| DBError::InvalidJsonData {
            data: "<support_bundle_binary_data>".to_string(),
            error: format!("Failed to deserialize bundle data: {}", e),
        });
        match bundle {
            Ok(bundle) => bundles.push(bundle),
            Err(e) => {
                // A decode error can quote a field of the bundle, such as its logs.
                warn!(
                    pipeline_id = %pipeline_id,
                    pipeline = "N/A",
                    "Skipped support bundle data: {}",
                    e.log_message()
                );
                debug!(
                    pipeline_id = %pipeline_id,
                    "Skipped support bundle data: {}",
                    debug_detail(&e.to_string())
                );
            }
        }
    }

    Ok(bundles)
}

#[cfg(test)]
mod tests {
    use super::fault_tolerance_differs;
    use serde_json::json;

    /// Rewriting the deprecated `checkpoint_interval_secs` as the duration
    /// field that replaces it describes the same pipeline, so the edit must not
    /// be refused as a fault tolerance change.
    #[test]
    fn rewriting_a_deprecated_checkpoint_interval_is_not_a_change() {
        let deprecated = json!({"model": "at_least_once", "checkpoint_interval_secs": 60});
        let current = json!({"model": "at_least_once", "checkpoint_interval": "60s"});
        assert!(!fault_tolerance_differs(Some(&current), Some(&deprecated)));
        assert!(!fault_tolerance_differs(Some(&deprecated), Some(&current)));
    }

    /// A different interval, a different model, or disabling the periodic
    /// checkpoint are all real changes.
    #[test]
    fn a_different_setting_is_a_change() {
        let base = json!({"model": "at_least_once", "checkpoint_interval": "60s"});
        for other in [
            json!({"model": "at_least_once", "checkpoint_interval": "90s"}),
            json!({"model": "exactly_once", "checkpoint_interval": "60s"}),
            json!({"model": "at_least_once", "checkpoint_interval": null}),
            json!({"model": null, "checkpoint_interval": "60s"}),
        ] {
            assert!(
                fault_tolerance_differs(Some(&base), Some(&other)),
                "{other} should differ from {base}"
            );
        }
    }

    /// An absent section means the default, so adding the default explicitly is
    /// not a change either.
    #[test]
    fn an_absent_section_equals_the_default() {
        let default = serde_json::to_value(feldera_types::config::FtConfig::default()).unwrap();
        assert!(!fault_tolerance_differs(None, Some(&default)));
        assert!(!fault_tolerance_differs(None, None));
    }

    /// A value that does not deserialize falls back to comparing the text, so a
    /// malformed section is never waved through as unchanged.
    #[test]
    fn unparsable_values_fall_back_to_comparing_the_text() {
        let malformed = json!("not an object");
        let other = json!("also not an object");
        assert!(fault_tolerance_differs(Some(&malformed), Some(&other)));
        assert!(!fault_tolerance_differs(Some(&malformed), Some(&malformed)));
    }
}
