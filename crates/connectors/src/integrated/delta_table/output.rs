use crate::catalog::{ArrowRowSink, SerBatchReader, SerKeyRange};
use crate::controller::output_leader::{OutputPart, OutputPartRole};
use crate::controller::{ControllerInner, EndpointId};
use crate::format::parquet::{ArrowSchemaOptions, relation_to_arrow_fields};
use crate::integrated::change_log::{ChangeLog, FillError};
use crate::integrated::delta_table::merge::compact::Compactor;
use crate::integrated::delta_table::merge::flush::MergeWriter;
use crate::integrated::delta_table::merge::metrics::MergeMetrics;
use crate::integrated::delta_table::merge::startup;
use crate::integrated::delta_table::merge::transient;
use crate::integrated::delta_table::merge::{PostCommitHook, checkpoint_due, checkpoint_written};
use crate::integrated::delta_table::{WriteError, register_storage_handlers, table_error_text};
use crate::transport::Step;
use crate::{
    ControllerError, Encoder, OutputConsumer, OutputEndpoint, OutputEndpointCallbacks, RecordFormat,
};
use anyhow::{Result as AnyResult, anyhow, bail};
use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
    SchemaRef as ArrowSchemaRef,
};
use delta_kernel::engine::arrow_conversion::TryFromArrow;
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::table_properties::DataSkippingNumIndexedCols;
use deltalake::kernel::transaction::{CommitBuilder, CommitProperties, TableReference};
use deltalake::kernel::{
    Action, Add, ArrayType, DataType, MapType, StructField, StructType, Transaction,
};
use deltalake::logstore::ObjectStoreRef;
use feldera_storage::tokio::TOKIO;
use jiff::Timestamp;

use super::bounded_upload::bound_uploads;
use deltalake::datafile::{DeltaWriterProperties, WriterStatsConfig};
use deltalake::operations::create::CreateBuilder;
use deltalake::operations::write::writer::{ArrowWriterOptions, DeltaWriter, WriterConfig};
use deltalake::protocol::{DeltaOperation, SaveMode};
use deltalake::{DeltaTable, DeltaTableError};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::transport::OutputBatchType;
use feldera_types::display_url::url_without_credentials;
use feldera_types::error::debug_detail;
use feldera_types::program_schema::{ColumnType, SqlType};
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::serde_with_context::serde_config::{
    BinaryFormat, DecimalFormat, UuidFormat, VariantFormat,
};
use feldera_types::serde_with_context::{DateFormat, SqlSerdeConfig, TimeFormat, TimestampFormat};
use feldera_types::transport::delta_table::DeltaTableWriteMode;
use feldera_types::transport::delta_table::DeltaVariantEncoding;
use feldera_types::{
    adapter_stats::{ConnectorHealth, ConnectorHealthStatus},
    program_schema::Relation,
    transport::delta_table::DeltaTableWriterConfig,
};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use std::cmp::min;
use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Instant;
use tokio::time::{Duration, sleep};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, info, info_span, warn};

/// Arrow serde config for writing Delta tables.
pub fn delta_output_serde_config(variant_encoding: DeltaVariantEncoding) -> SqlSerdeConfig {
    SqlSerdeConfig {
        timestamp_format: TimestampFormat::MicrosSinceEpoch,
        timestamp_tz_format: TimestampFormat::MicrosSinceEpoch,
        time_format: TimeFormat::NanosSigned,
        date_format: DateFormat::String("%Y-%m-%d"),
        decimal_format: DecimalFormat::String,
        variant_format: match variant_encoding {
            DeltaVariantEncoding::Variant => VariantFormat::ParquetVariant,
            DeltaVariantEncoding::JsonString => VariantFormat::JsonString,
        },
        binary_format: BinaryFormat::Array,
        uuid_format: UuidFormat::String,
        positional_fields: false,
        absent_columns: None,
    }
}

/// Restore the Delta `variant` type wherever the SQL schema says `VARIANT`.
///
/// `try_from_arrow` sees a Parquet variant as the struct of two binary buffers
/// it is encoded as, and maps it to a Delta struct. Walking the SQL type
/// alongside the Delta type puts the variants back, including the ones nested
/// in a `ROW`, an `ARRAY` or a `MAP`, whose data is written as a variant
/// either way.
pub(crate) fn delta_variant_types(
    sql_type: &ColumnType,
    delta_type: DataType,
) -> AnyResult<DataType> {
    Ok(match sql_type.typ {
        SqlType::Variant => DataType::unshredded_variant(),
        SqlType::Struct => {
            let (DataType::Struct(fields), Some(sql_fields)) =
                (&delta_type, sql_type.fields.as_ref())
            else {
                return Ok(delta_type);
            };
            let mut nested = Vec::with_capacity(sql_fields.len());
            for field in fields.fields() {
                let Some(sql_field) = sql_fields.iter().find(|f| &f.name.name() == field.name())
                else {
                    nested.push(field.clone());
                    continue;
                };
                // Rewriting the type must keep the field's metadata, which
                // carries its column mapping id.
                nested.push(
                    StructField::new(
                        field.name(),
                        delta_variant_types(&sql_field.columntype, field.data_type().clone())?,
                        field.is_nullable(),
                    )
                    .with_metadata(field.metadata().clone()),
                );
            }
            DataType::Struct(Box::new(StructType::try_new(nested)?))
        }
        SqlType::Array => {
            let (DataType::Array(array), Some(component)) =
                (&delta_type, sql_type.component.as_ref())
            else {
                return Ok(delta_type);
            };
            DataType::Array(Box::new(ArrayType::new(
                delta_variant_types(component, array.element_type().clone())?,
                array.contains_null(),
            )))
        }
        SqlType::Map => {
            let (DataType::Map(map), Some(key), Some(value)) =
                (&delta_type, sql_type.key.as_ref(), sql_type.value.as_ref())
            else {
                return Ok(delta_type);
            };
            DataType::Map(Box::new(MapType::new(
                delta_variant_types(key, map.key_type().clone())?,
                delta_variant_types(value, map.value_type().clone())?,
                map.value_contains_null(),
            )))
        }
        _ => delta_type,
    })
}

/// Fail when an existing table stores a `VARIANT` column in the other encoding.
///
/// Appending to a table created before the connector wrote Delta `variant`
/// columns is the likeliest upgrade failure, and nothing else catches it: the
/// writer validates each batch against the schema it computed itself, and the
/// commit does not check schemas at all, so the connector would write variant
/// buffers into a column the table declares a `string`. The table stays
/// readable by nobody, and the damage surfaces in someone else's query.
pub(crate) fn check_variant_encoding(
    table: &DeltaTable,
    computed: &[StructField],
    encoding: DeltaVariantEncoding,
) -> AnyResult<()> {
    let Ok(snapshot) = table.snapshot() else {
        // A table the connector just created matches by construction.
        return Ok(());
    };
    let existing = snapshot.schema();

    for field in computed {
        let Some(current) = existing.field(field.name()) else {
            continue;
        };
        let wanted = matches!(field.data_type(), DataType::Variant(_));
        let found = matches!(current.data_type(), DataType::Variant(_));
        if wanted == found {
            continue;
        }

        let (is, set) = if found {
            ("the Delta `variant` type", "variant")
        } else {
            ("a `string`", "json_string")
        };
        return Err(anyhow!(
            "column '{}' of the existing Delta table stores VARIANT as {is}, but the connector \
             is configured to write it as {}. Set 'variant_encoding' to '{set}', or write to a \
             new table.",
            field.name(),
            match encoding {
                DeltaVariantEncoding::Variant => "the Delta `variant` type",
                DeltaVariantEncoding::JsonString => "a `string`",
            },
        ));
    }
    Ok(())
}

/// Refuse a column-mapped table: we write logical names, so readers would see NULL.
fn check_column_mapping(table: &DeltaTable) -> AnyResult<()> {
    let snapshot = table.snapshot()?;
    match snapshot.snapshot().table_properties().column_mapping_mode {
        None | Some(ColumnMappingMode::None) => Ok(()),
        Some(mode) => Err(anyhow!(
            "the existing Delta table sets 'delta.columnMapping.mode' to '{}', which this \
             connector cannot write: the rows would be stored under column names no reader \
             resolves, and would read back as NULL. Write to a table without column mapping.",
            format!("{mode:?}").to_lowercase()
        )),
    }
}

/// Refuse `checkpointProtection`, as delta-rs did at every commit before 3039c2c5: our log cleanup ignores it.
pub(super) fn check_checkpoint_protection(table: &DeltaTable) -> AnyResult<()> {
    let protocol = table.snapshot()?.protocol().clone();
    if protocol
        .writer_features()
        .into_iter()
        .flatten()
        .any(|f| f.to_string() == "checkpointProtection")
    {
        bail!(
            "the existing Delta table enables the 'checkpointProtection' writer feature, which \
             this connector does not support: its log cleanup could delete checkpoints that \
             the feature protects. Write to a table without this feature."
        );
    }
    Ok(())
}

struct DeltaTableWriterInner {
    redactor: Arc<SecretRedactor>,
    endpoint_id: EndpointId,
    endpoint_name: String,
    config: DeltaTableWriterConfig,
    /// The view's columns, which the cursors append rows of.
    row_schema: Arc<ArrowSchema>,
    /// The table's columns: the view's, and in cdc mode `__feldera_op` and `__feldera_ts`.
    arrow_schema: Arc<ArrowSchema>,
    struct_fields: Vec<StructField>,
    key_schema: Option<Relation>,
    value_schema: Relation,
    controller: Weak<ControllerInner>,
    /// Running count of records written by all worker threads in the current batch.
    /// Updated atomically by parallel tokio tasks during `flush_chunk`.
    /// Reset to 0 at the start of each batch.
    ///
    /// Shared with the controller's `OutputEndpointMetrics` via `Arc`, so
    /// progress is visible to the metrics snapshot without any extra
    /// synchronisation.
    records_written: Arc<AtomicU64>,
    is_index: bool,
    /// `ControllerInner::shutdown_token`, which ends an in-flight write
    /// instead of letting it outlive the pipeline.  See
    /// [encode_and_write_range].
    shutdown: CancellationToken,
    /// Every health reported, for tests.
    #[cfg(any(test, feature = "testing"))]
    health_log: std::sync::Mutex<Vec<ConnectorHealth>>,
}

impl DeltaTableWriterInner {
    fn set_health(&self, health: ConnectorHealth) {
        #[cfg(any(test, feature = "testing"))]
        {
            self.health_log.lock().unwrap().push(health.clone());
        }
        if let Some(controller) = self.controller.upgrade() {
            controller.update_output_connector_health(self.endpoint_id, health);
        }
    }

    /// Unhealthy with `message`, while the connector retries.
    fn retry_health(&self, message: &str) -> ConnectorHealth {
        ConnectorHealth::unhealthy(message)
    }
}

pub struct DeltaTableWriter {
    inner: Arc<DeltaTableWriterInner>,
    object_store: ObjectStoreRef,
    task: WriterTask,
    threads: usize,
    pending_actions: Vec<Add>,
    num_rows: usize,
    /// Present in merge mode, which applies and commits a batch in `encode` rather than
    /// writing files there and committing in `batch_end`.
    merge: Option<Arc<MergeWriter>>,
    merge_metrics: Option<Arc<MergeMetrics>>,
    /// Present when `auto_compact` asks the connector to compact the table itself.
    compactor: Option<Compactor>,
    /// Uniqueness violations handed to the controller, for the test that pins how often a
    /// retried batch reports them. Tests build the endpoint with no controller to report to.
    #[cfg(any(test, feature = "testing"))]
    merge_violations: u64,
    /// Gives `__feldera_ts`.
    clock: fn() -> Timestamp,
    /// A merge batch failed for good, or its post-commit hook failed. Its commit may still
    /// have landed, so the next flush must read the table again before it looks anything up.
    merge_reload: bool,
    /// This host's part of a distributed connector.  The part writes its files in `encode`, as
    /// usual, but the leader commits every part's files of a transaction at once, in
    /// `steps_processed`, so that each transaction is one commit.
    part: Option<OutputPart>,
    /// The first error of this part in `encode` since `steps_processed` last reported.  The
    /// report then says that the part failed, so that the leader commits none of the step.
    part_error: Option<String>,
}

/// Limit on the number of records buffered in memory in the encoder.
const CHUNK_SIZE: usize = 100_000;

/// Size at which the writer closes the current Parquet file and starts a new one.
///
/// delta-rs rolls over only when the writer is given a target size; without one it
/// writes a single object per key range until the batch ends. Object stores cap a
/// multipart upload at 10000 parts, so an unbounded file fails outright once it
/// grows past that, and a table written as a handful of huge files is slow for
/// readers to scan. 100 MiB is the size delta-rs itself used before the target
/// became optional.
pub(super) const TARGET_FILE_SIZE: NonZeroU64 = NonZeroU64::new(100 * 1024 * 1024).unwrap();

/// Bounds row groups so the writer waits on uploads instead of buffering whole files.
const MAX_ROW_GROUP_BYTES: usize = 16 * 1024 * 1024;

/// The config of every data-file writer this connector runs, so all of them bound memory.
pub(super) fn bounded_writer_config(
    schema: ArrowSchemaRef,
    partition_columns: Vec<String>,
    target_file_size: NonZeroU64,
    num_indexed_cols: DataSkippingNumIndexedCols,
    stats_columns: Option<Vec<String>>,
) -> WriterConfig {
    // delta-rs defaults plus the row group bound.
    let writer_properties = WriterProperties::builder()
        .set_created_by(format!("delta-rs version {}", deltalake::crate_version()))
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_bytes(Some(MAX_ROW_GROUP_BYTES))
        .build();
    // Serial encoding: delta-rs's parallel writer buffered whole files and lost backpressure
    // from a slow store; e1ae584e bounds its row groups, but it is not re-measured.
    let arrow_options = ArrowWriterOptions::new().with_enable_parallel_encoding(false);
    // delta-rs checks the file size once per slice; 8192-row slices overshoot by tens of MiB.
    const WRITE_BATCH_ROWS: usize = 1024;
    WriterConfig::new(
        schema,
        partition_columns,
        DeltaWriterProperties::default()
            .with_parquet_properties(writer_properties)
            .with_arrow_options(arrow_options)
            .with_target_file_size(Some(target_file_size))
            .with_write_batch_size(WRITE_BATCH_ROWS)
            .with_stats_config(WriterStatsConfig::new(num_indexed_cols, stats_columns)),
    )
}

impl DeltaTableWriter {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        endpoint_id: EndpointId,
        endpoint_name: &str,
        config: &DeltaTableWriterConfig,
        key_schema: &Option<Relation>,
        value_schema: &Relation,
        controller: Weak<ControllerInner>,
        shutdown: CancellationToken,
        continue_previous_state: bool,
        is_index: bool,
        output_buffered: bool,
        part: Option<OutputPart>,
        redactor: Arc<SecretRedactor>,
    ) -> Result<Self, ControllerError> {
        config.validate().map_err(|e| {
            ControllerError::invalid_transport_configuration(
                endpoint_name,
                ConnectorDiagnostic::from_anyhow(anyhow!(e), &redactor).message(),
            )
        })?;
        if part.is_some() && config.is_merge() {
            return Err(ControllerError::invalid_transport_configuration(
                endpoint_name,
                ConnectorDiagnostic::fixed(
                    "a distributed connector does not support 'update_mode: merge'",
                )
                .message(),
            ));
        }

        if let Some(advice) = unbuffered_merge_advice(config, output_buffered) {
            warn!("delta_table {endpoint_name}: {advice}");
        }

        let threads = config.threads.unwrap_or(1);

        if threads > 1 && !is_index {
            return Err(ControllerError::invalid_transport_configuration(
                endpoint_name,
                ConnectorDiagnostic::fixed(
                    "Parallel writes (threads > 1) require the view to have a unique key to \
                 ensure correct ordering of inserts and deletes. Please specify the `index` \
                 property in the connector configuration. For more details, see: \
                 https://docs.feldera.com/connectors/unique_keys",
                )
                .message(),
            ));
        }

        register_storage_handlers();

        // Merge mode keeps the table in sync with the view, so it holds exactly the view's
        // columns; cdc mode appends a change log, tagging each row with the operation.
        let parquet_variant = config.variant_encoding == DeltaVariantEncoding::Variant;
        let mut arrow_fields = relation_to_arrow_fields(
            &value_schema.fields,
            ArrowSchemaOptions::new(true).with_parquet_variant(parquet_variant),
        );
        let row_schema = Arc::new(ArrowSchema::new(arrow_fields.clone()));
        if !config.is_merge() {
            arrow_fields.push(ArrowField::new("__feldera_op", ArrowDataType::Utf8, true));
            arrow_fields.push(ArrowField::new("__feldera_ts", ArrowDataType::Int64, true));
        }

        let arrow_schema = Arc::new(ArrowSchema::new(arrow_fields));

        let mut struct_fields: Vec<_> = vec![];

        // A Parquet variant is `struct<metadata, value>` in Arrow, which says
        // nothing about being a variant, so the SQL schema has to put the
        // variants back afterwards, at every depth.
        let sql_types: HashMap<String, &ColumnType> = value_schema
            .fields
            .iter()
            .map(|f| (f.name.name(), &f.columntype))
            .collect();

        let report = |error| anyhow::Error::new(ConnectorDiagnostic::from_anyhow(error, &redactor));
        for f in arrow_schema.fields.iter() {
            let mut data_type = DataType::try_from_arrow(f.data_type()).map_err(|e| {
                ControllerError::output_transport_error(
                    endpoint_name,
                    true,
                    report(anyhow!(
                        "error converting arrow field '{f}' to a Delta Lake field: {e}"
                    )),
                )
            })?;
            if parquet_variant && let Some(sql_type) = sql_types.get(f.name()) {
                data_type = delta_variant_types(sql_type, data_type).map_err(|e| {
                    ControllerError::output_transport_error(
                        endpoint_name,
                        true,
                        report(anyhow!(
                            "error declaring the Delta type of column '{}': {e}",
                            f.name()
                        )),
                    )
                })?;
            }
            struct_fields.push(StructField::new(f.name(), data_type, f.is_nullable()));
        }

        let inner = Arc::new(DeltaTableWriterInner {
            endpoint_id,
            endpoint_name: endpoint_name.to_string(),
            config: config.clone(),
            redactor: redactor.clone(),
            row_schema,
            arrow_schema,
            struct_fields,
            key_schema: key_schema.clone(),
            value_schema: value_schema.clone(),
            controller,
            records_written: Arc::new(AtomicU64::new(0)),
            is_index,
            shutdown,
            #[cfg(any(test, feature = "testing"))]
            health_log: Default::default(),
        });

        // Register the progress counter with the controller's metrics.
        // add_output() has already been called, so the metrics slot exists.
        if let Some(controller) = inner.controller.upgrade() {
            controller
                .status
                .register_batch_progress_counter(&inner.endpoint_id, inner.records_written.clone());
        }

        // Create or open the delta table.
        // Panic safety: block_on() panics if called from a tokio async context.
        // new() is called from sync controller code (connect_output), so this is fine.
        // Only the leader of a distributed connector creates the table.
        let may_create = part
            .as_ref()
            .is_none_or(|part| matches!(part.role, OutputPartRole::Leader(_)));
        let task = TOKIO
            .block_on(WriterTask::create(
                inner.clone(),
                continue_previous_state,
                may_create,
            ))
            .map_err(|e| {
                ControllerError::output_transport_error(
                    endpoint_name,
                    true,
                    report(anyhow!(
                        "{}",
                        table_error_text(
                            "error creating or opening delta table",
                            &config.uri,
                            &e.to_string()
                        )
                    )),
                )
            })?;

        // Merge mode only: every range of a flush writes through this one store, so the cap
        // bounds the whole connector. cdc keeps main's per-file upload concurrency.
        let object_store = if config.is_merge() {
            bound_uploads(task.delta_table.object_store())
        } else {
            task.delta_table.object_store()
        };

        let merge = if config.is_merge() {
            Some(build_merge_writer(&inner, &task.delta_table).map_err(|e| {
                ControllerError::invalid_transport_configuration(
                    endpoint_name,
                    ConnectorDiagnostic::from_anyhow(e, &redactor).message(),
                )
            })?)
        } else {
            None
        };

        // Registered here rather than in the endpoint constructor: `add_output` has already
        // run, so the metrics slot exists, and registering before it does drops them.
        let merge_metrics = merge.is_some().then(MergeMetrics::new);
        let compactor = merge_metrics
            .clone()
            .and_then(|metrics| Compactor::new(config, endpoint_name, metrics));
        if let (Some(metrics), Some(controller)) = (&merge_metrics, inner.controller.upgrade()) {
            if compactor.is_some() {
                metrics.maintains_the_table();
            }
            controller
                .status
                .set_output_custom_metrics(inner.endpoint_id, metrics.clone());
        }

        Ok(Self {
            inner,
            object_store,
            task,
            threads,
            pending_actions: Vec::new(),
            num_rows: 0,
            merge: merge.map(Arc::new),
            merge_metrics,
            compactor,
            #[cfg(any(test, feature = "testing"))]
            merge_violations: 0,
            clock: Timestamp::now,
            merge_reload: false,
            part,
            part_error: None,
        })
    }
}

/// What to tell an operator running merge mode without output buffering, if anything.
///
/// Not a configuration error: it works, and costs a whole lookup pass per step of the
/// circuit rather than per batch. Returned rather than logged so the rule can be tested.
fn unbuffered_merge_advice(
    config: &DeltaTableWriterConfig,
    output_buffered: bool,
) -> Option<String> {
    (config.is_merge() && !output_buffered).then(|| {
        "'update_mode: merge' locates the rows to supersede once per flush, so without \
         output buffering it pays that cost for every step of the circuit. Set \
         'enable_output_buffer' on the connector, with 'max_output_buffer_time_millis', to \
         flush on a cadence instead. See \
         https://docs.feldera.com/connectors#configuring-the-output-buffer"
            .to_string()
    })
}

/// Check the target table and build the merge-mode writer.
fn build_merge_writer(inner: &DeltaTableWriterInner, table: &DeltaTable) -> AnyResult<MergeWriter> {
    let setup = startup::prepare(table, &inner.key_schema, &inner.struct_fields)?;

    MergeWriter::new(
        setup,
        inner
            .key_schema
            .as_ref()
            .expect("startup::prepare rejects a missing key schema"),
        inner.arrow_schema.clone(),
        inner.config.lookup_chunk_size.as_usize(),
        inner.config.max_concurrent_probes,
        inner.value_schema.name.clone(),
    )
}

struct WriterTask {
    inner: Arc<DeltaTableWriterInner>,
    delta_table: DeltaTable,
    /// Application id recorded in a `txn` (SetTransaction) action of every
    /// commit this writer makes.  Unique per writer instance.
    app_id: String,
    /// Application transaction version of the next batch to commit.  Every
    /// attempt of one batch carries the same version, so a retry can tell
    /// from the table's latest snapshot that an earlier attempt landed.
    next_txn_version: i64,
    /// The transaction version of the last commit attempt.  Only a retry of
    /// that version can find its batch already in the table.
    last_attempted_txn: Option<i64>,
    /// Set when a post-commit hook fails at a version whose checkpoint was
    /// due, cleared when a later checkpoint is written: why the connector
    /// reports itself unhealthy.
    checkpoint_owed: Option<String>,
    /// Set for a part of a distributed connector that is not the leader, until it opens the
    /// table that the leader creates (see [Self::open_leaders_table]).  Until then,
    /// `delta_table` is not loaded, but its object store works.
    unopened: bool,
}

/// Retry the future `op` with exponential backoff of up to 10 seconds until it
/// succeeds, `config.max_retries` is reached, or the pipeline goes down.
///
/// `warn!` and set health status to unhealthy on each failure, clear the health
/// status on success.
///
/// The shutdown check is not optional.  Every caller runs on the controller's
/// output thread, a DBSP aux thread that `RuntimeHandle::kill` joins, and the
/// loop is unbounded when `max_retries` is `None`, which is the documented
/// default.  A retry that outlives the shutdown hangs the teardown.
macro_rules! retry {
    ($self:ident, $description:expr, $op:expr) => {{
        let mut retry_count = 0;

        // Owned, so that awaiting it does not borrow `$self` alongside `$op`.
        let shutdown = $self.inner.shutdown.clone();

        let attempts = async {
            let mut backoff = Duration::from_secs(1);
            let max_backoff = Duration::from_secs(10);

            loop {
                match $op.await {
                    Ok(result) => {
                        $self.inner.set_health(ConnectorHealth::healthy());
                        if retry_count > 0 {
                            info!(
                                "delta_table {}: {description} succeeded after {retry_count} attempts",
                                &$self.inner.endpoint_name,
                                description = $description
                            );
                        }
                        return Ok(result);
                    }
                    Err(e)
                        if $self.inner.config.max_retries.is_none()
                            || retry_count < $self.inner.config.max_retries.unwrap() =>
                    {
                        retry_count += 1;
                        let message = format!(
                            "{description} failed after {retry_count} attempts (retrying in {backoff:?}): {e:?}",
                            description = $description
                        );

                        $self.inner.set_health($self.inner.retry_health(&message));
                        // The error text can quote a data file path, so it goes to `debug`.
                        warn!(
                            "delta_table {}: {description} failed after {retry_count} attempts (retrying in {backoff:?}); the error text is in the log at the debug level",
                            &$self.inner.endpoint_name,
                            description = $description
                        );
                        debug!(
                            target: feldera_types::constants::USER_DATA_LOG_TARGET,
                            "delta_table {}: {}",
                            &$self.inner.endpoint_name,
                            debug_detail(&$self.inner.redactor.redact(&message))
                        );

                        sleep(backoff).await;
                        backoff = std::cmp::min(backoff * 2, max_backoff);
                    }
                    Err(e) => {
                        retry_count += 1;

                        let message = format!(
                            "{description} failed after {retry_count} attempts: {e:?}",
                            description = $description
                        );

                        return Err(anyhow!(message));
                    }
                }
            }
        };

        // One shutdown consult for the whole loop; see `encode_and_write_range`
        // for why that is enough, and why it beats one per await.
        shutdown
            .run_until_cancelled(attempts)
            .await
            .unwrap_or_else(|| Err(shutdown_aborted($description, retry_count)))
    }};
}

impl WriterTask {
    fn current_version(&self) -> String {
        if let Some(version) = self.delta_table.version() {
            version.to_string()
        } else {
            "none".to_string()
        }
    }

    /// Creates or opens the table.  With `may_create` false, only opens it, waiting until it
    /// exists: the parts of a distributed connector that are not its leader wait for the leader
    /// to create the table, because two concurrent creates can both succeed, each with its own
    /// table id.
    async fn create(
        inner: Arc<DeltaTableWriterInner>,
        continue_previous_state: bool,
        may_create: bool,
    ) -> AnyResult<Self> {
        let storage_options = inner.config.object_store_config.clone();

        if !may_create {
            // Opening the table waits until the leader has created it, so do not wait for it
            // here, while the pipeline initializes: the leader's host may not be running yet (see
            // [Self::open_leaders_table]).  The table's object store works before it is loaded.
            let url = deltalake::table::builder::ensure_table_uri(&inner.config.uri)?;
            let delta_table = deltalake::DeltaTableBuilder::from_url(url)?
                .with_storage_options(storage_options)
                .build()?;
            let mut task = Self::new(inner, delta_table);
            task.unopened = true;
            return Ok(task);
        }

        // On restart (resuming from a checkpoint), open the existing table
        // without truncating or error-checking.  This prevents data loss when
        // the pipeline auto-restarts with `truncate` mode, and avoids spurious
        // errors with `error_if_exists` mode.
        let save_mode = match inner.config.mode {
            // I expected `SaveMode::Append` to be the correct setting, but
            // that always returns an error.
            DeltaTableWriteMode::Append => SaveMode::Ignore,
            DeltaTableWriteMode::Truncate => {
                if continue_previous_state {
                    SaveMode::Ignore
                } else {
                    SaveMode::Overwrite
                }
            }
            DeltaTableWriteMode::ErrorIfExists => {
                if continue_previous_state {
                    SaveMode::Ignore
                } else {
                    SaveMode::ErrorIfExists
                }
            }
        };

        info!(
            "delta_table {}: {} delta table '{}' in '{save_mode:?}' mode",
            &inner.endpoint_name,
            if continue_previous_state {
                "reopening"
            } else {
                "opening or creating"
            },
            inner.config.display_uri(),
        );

        // Overwrite replaces the protocol and removes every file, so check the table it replaces.
        if save_mode == SaveMode::Overwrite {
            let url = deltalake::table::builder::ensure_table_uri(&inner.config.uri)?;
            let existing = open_with_retry(
                &inner.endpoint_name,
                &inner.config.uri,
                inner.config.max_retries,
                &inner.shutdown,
                |e| permanent_open_error(e, save_mode),
                || async {
                    match deltalake::DeltaTableBuilder::from_url(url.clone())?
                        .with_storage_options(storage_options.clone())
                        .load()
                        .await
                    {
                        Ok(table) => Ok(Some(table)),
                        Err(DeltaTableError::NotATable(_)) => Ok(None),
                        Err(e) => Err(e),
                    }
                },
            )
            .await?;
            if let Some(existing) = existing {
                check_checkpoint_protection(&existing)?;
            }
        }

        let delta_table = open_with_retry(
            &inner.endpoint_name,
            &inner.config.uri,
            inner.config.max_retries,
            &inner.shutdown,
            |e| permanent_open_error(e, save_mode),
            || {
                let checkpoint_interval = match inner.config.checkpoint_interval {
                    Some(0) => None,
                    Some(interval) => Some(interval.to_string()),
                    None => Some("10".to_string()),
                };
                CreateBuilder::new()
                    .with_location(inner.config.uri.clone())
                    .with_save_mode(save_mode)
                    .with_storage_options(storage_options.clone())
                    .with_columns(inner.struct_fields.clone())
                    .with_configuration_property(
                        deltalake::TableProperty::CheckpointInterval,
                        checkpoint_interval,
                    )
                    .with_configuration_property(
                        deltalake::TableProperty::LogRetentionDuration,
                        inner.config.log_retention_duration.clone(),
                    )
                    .with_configuration_property(
                        deltalake::TableProperty::EnableExpiredLogCleanup,
                        inner
                            .config
                            .enable_expired_log_cleanup
                            .map(|b| b.to_string()),
                    )
                    // A table merge mode creates must allow deletion vectors. delta-rs
                    // applies creation properties only when it really creates the table, so
                    // an existing one without the property fails the startup check instead,
                    // which names the ALTER TABLE to run.
                    .with_configuration_property(
                        deltalake::TableProperty::EnableDeletionVectors,
                        inner.config.is_merge().then_some("true"),
                    )
                    .into_future()
            },
        )
        .await?;
        Self::opened(inner, delta_table)
    }

    /// Checks `delta_table`, which [Self::create] created or opened, and returns its writer.
    /// Opens the table that this part's leader creates, waiting until it exists, if this part
    /// has not opened it yet.
    ///
    /// A part calls this before it writes its first data files, not at initialization.  A
    /// connector must not wait for another host while the pipeline initializes, because the
    /// coordinator can hold the other hosts back until this host has initialized its input
    /// connectors.  The pipeline runs its first step only after the coordinator has activated
    /// every host, so by then the leader has created the table.
    async fn open_leaders_table(&mut self) -> AnyResult<()> {
        if !self.unopened {
            return Ok(());
        }
        let inner = &self.inner;
        let url = deltalake::table::builder::ensure_table_uri(&inner.config.uri)?;
        let storage_options = inner.config.object_store_config.clone();
        // The path of a table can hold partition values: the URI goes to `debug` only.
        info!(
            "delta_table {}: opening the delta table (URI withheld, see the debug level), which the connector's leader creates",
            &inner.endpoint_name,
        );
        debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "delta_table {}: table URI '{}'",
            &inner.endpoint_name,
            debug_detail(&url_without_credentials(&inner.config.uri)),
        );
        // The leader creates the table soon, so a small `max_retries` must not make this part
        // give up before the table exists.
        let max_retries = inner
            .config
            .max_retries
            .unwrap_or(DEFAULT_OPEN_RETRIES)
            .max(DEFAULT_OPEN_RETRIES);
        let delta_table = open_with_retry(
            &inner.endpoint_name,
            &inner.config.uri,
            Some(max_retries),
            &inner.shutdown,
            |e| match e {
                DeltaTableError::InvalidTableLocation(_) => {
                    Some(format!("{e}. Check the connector's `uri`."))
                }
                _ => None,
            },
            || {
                let url = url.clone();
                let storage_options = storage_options.clone();
                async move {
                    deltalake::DeltaTableBuilder::from_url(url)?
                        .with_storage_options(storage_options)
                        .load()
                        .await
                }
            },
        )
        .await?;
        Self::check_opened(inner, &delta_table)?;
        self.delta_table = delta_table;
        self.unopened = false;
        Ok(())
    }

    fn opened(inner: Arc<DeltaTableWriterInner>, delta_table: DeltaTable) -> AnyResult<Self> {
        Self::check_opened(&inner, &delta_table)?;
        Ok(Self::new(inner, delta_table))
    }

    /// Checks that this writer can write to `delta_table`, which is open, and warns about its
    /// properties that differ from the connector's configuration.
    fn check_opened(inner: &DeltaTableWriterInner, delta_table: &DeltaTable) -> AnyResult<()> {
        // `SaveMode::Ignore` keeps an existing table's schema and throws away
        // the one computed here, and nothing downstream compares the two, so a
        // mismatched VARIANT column would be written as the wrong encoding
        // with no error at all.
        check_variant_encoding(
            delta_table,
            &inner.struct_fields,
            inner.config.variant_encoding,
        )?;
        check_column_mapping(delta_table)?;
        check_checkpoint_protection(delta_table)?;

        info!(
            "delta_table {}: opened delta table '{}' (current table version {})",
            &inner.endpoint_name,
            inner.config.display_uri(),
            if let Some(version) = delta_table.version() {
                version.to_string()
            } else {
                "none".to_string()
            }
        );

        // `checkpoint_interval`, `log_retention_duration`, and `enable_expired_log_cleanup` are
        // only honoured by delta-rs when the table is freshly created / in truncate mode.  When we open an existing
        // table (e.g. `mode = append` against an existing table, or any resume from a pipeline
        // checkpoint) the values supplied in the connector config are ignored and the
        // table keeps whatever properties it was created with.  Compare the user's intent against
        // what actually landed in the table metadata and warn on any discrepancy.
        warn_about_table_property_discrepancies(inner, delta_table);
        Ok(())
    }

    fn new(inner: Arc<DeltaTableWriterInner>, delta_table: DeltaTable) -> Self {
        let app_id = format!(
            "feldera-delta-output-{}-{}",
            inner.endpoint_name,
            uuid::Uuid::new_v4()
        );

        Self {
            inner,
            delta_table,
            app_id,
            next_txn_version: 0,
            last_attempted_txn: None,
            checkpoint_owed: None,
            unopened: false,
        }
    }

    /// The application transaction version this writer last committed, as
    /// recorded in the table's current snapshot.
    async fn committed_txn_version(&self) -> AnyResult<Option<i64>> {
        let Some(state) = self.delta_table.state.as_ref() else {
            return Ok(None);
        };
        let log_store = self.delta_table.log_store();
        state
            .transaction_version(log_store.as_ref(), &self.app_id)
            .await
            .map_err(|e| {
                anyhow!(
                    "reading application transaction version (current version: {}): {e:?}",
                    self.current_version()
                )
            })
    }

    async fn commit(&mut self, actions: &[Add], txn_version: i64) -> AnyResult<()> {
        // The snapshot version for the next commit is computed as the current version + 1.
        // We need to update the current version manually, since it doesn't happen automatically.
        self.delta_table
            .update_incremental(None)
            .await
            .map_err(|e| {
                anyhow!(format!(
                    "updating Delta table version before commit (current version: {}): {e:?}",
                    self.current_version()
                ))
            })?;
        check_checkpoint_protection(&self.delta_table)?;

        // An earlier attempt of this batch may have landed even though it
        // reported an error: the log PUT succeeded and then the post-commit
        // hook (checkpoint) failed, or the PUT's response was lost.  The
        // batch's `txn` action tells: committing it again would add the same
        // files twice, with `dataChange = true`.
        //
        // Reading the `txn` replays the log, so skip it on a first attempt,
        // which cannot have landed yet.
        let is_retry = self.last_attempted_txn == Some(txn_version);
        self.last_attempted_txn = Some(txn_version);
        if is_retry
            && let Some(committed) = self.committed_txn_version().await?
            && committed >= txn_version
        {
            info!(
                "delta_table {}: transaction {txn_version} already committed (table version {}), not committing it again",
                &self.inner.endpoint_name,
                self.current_version()
            );
            return Ok(());
        }

        // `CommitBuilder::default()` leaves `post_commit_hook` unset, so delta-rs skips the
        // post-commit hook entirely and never writes `_last_checkpoint` / `*.checkpoint.parquet`,
        // regardless of `delta.checkpointInterval`. Use default commit properties so checkpoint
        // creation runs when `(version + 1) % checkpoint_interval == 0`.
        let prepared = CommitBuilder::from(
            CommitProperties::default()
                // `lastUpdated` lets `delta.setTransactionRetentionDuration` expire
                // the entries of old writers; without it they are kept forever.
                .with_application_transaction(Transaction::new_with_last_update(
                    &self.app_id,
                    txn_version,
                    Some(Timestamp::now().as_millisecond()),
                )),
        )
        .with_actions(
            actions
                .iter()
                .map(|add| Action::Add(add.clone()))
                .collect::<Vec<_>>(),
        )
        .build(
            self.delta_table
                .state
                .as_ref()
                .map(|state| state as &dyn TableReference),
            self.delta_table.log_store(),
            DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: None,
                predicate: None,
            },
        )
        .into_prepared_commit_future()
        .await
        .map_err(|e| {
            anyhow!(format!(
                "error preparing Delta table commit (current version: {}): {e:?}",
                self.current_version()
            ))
        })?;

        let post_commit = prepared.await.map_err(|e| {
            anyhow!(format!(
                "error committing changes to the Delta table (current version: {}): {e:?}",
                self.current_version()
            ))
        })?;

        // From here on the commit is in the log.  A failure of the post-commit
        // hook (reload, checkpoint, log cleanup) must not be reported as a
        // failed commit, or the retry would commit the same files again.  The
        // next commit's `update_incremental` catches up with the table.
        let version = post_commit.version;
        match post_commit.await {
            Ok(finalized) => {
                self.delta_table.state = Some(finalized.snapshot);
                let due = checkpoint_due(&self.delta_table, version);
                if finalized.metrics.new_checkpoint_created
                    || (due && checkpoint_written(&self.delta_table, version).await)
                {
                    self.checkpoint_owed = None;
                } else if due {
                    // delta-rs only logs a failed checkpoint, so a due one that is missing failed.
                    let message = checkpoint_failure_message(
                        version,
                        "delta-rs does not give the cause to the connector",
                    );
                    warn!("delta_table {}: {message}", &self.inner.endpoint_name);
                    self.checkpoint_owed = Some(message);
                } else {
                    self.write_owed_checkpoint().await;
                }
            }
            Err(e) if checkpoint_due(&self.delta_table, version) => {
                let cause = format!("{e:?}");
                // The error text can quote a data file path, so it goes to `debug`.
                warn!(
                    "delta_table {}: {}",
                    &self.inner.endpoint_name,
                    checkpoint_failure_message(
                        version,
                        "the error text is in the log at the debug level"
                    )
                );
                debug!(
                    target: feldera_types::constants::USER_DATA_LOG_TARGET,
                    "delta_table {}: post-commit hook error at table version {version}: {}",
                    &self.inner.endpoint_name,
                    debug_detail(&self.inner.redactor.redact(&cause))
                );
                self.checkpoint_owed = Some(checkpoint_failure_message(version, &cause));
            }
            // A short read or cleanup error: the next commit reloads the table, and
            // the next cleanup removes what this one left.
            Err(e) => {
                warn!(
                    "delta_table {}: committed table version {version}, but its post-commit hook failed (no checkpoint was due: reloading or cleaning up the log failed); the error text is in the log at the debug level",
                    &self.inner.endpoint_name,
                );
                debug!(
                    target: feldera_types::constants::USER_DATA_LOG_TARGET,
                    "delta_table {}: post-commit hook error at table version {version}: {}",
                    &self.inner.endpoint_name,
                    debug_detail(&self.inner.redactor.redact(&format!("{e:?}")))
                );
            }
        }

        Ok(())
    }

    /// Write the checkpoint that a failed post-commit hook left owed, at the
    /// current table version.  A failure leaves it owed for the next commit.
    async fn write_owed_checkpoint(&mut self) {
        if self.checkpoint_owed.is_none() {
            return;
        }
        match deltalake::checkpoints::create_checkpoint(&self.delta_table).await {
            Ok(()) => {
                info!(
                    "delta_table {}: wrote the owed checkpoint at table version {}",
                    &self.inner.endpoint_name,
                    self.current_version()
                );
                self.checkpoint_owed = None;
            }
            Err(e) => {
                warn!(
                    "delta_table {}: error writing the owed checkpoint at table version {}; the error text is in the log at the debug level",
                    &self.inner.endpoint_name,
                    self.current_version(),
                );
                debug!(
                    target: feldera_types::constants::USER_DATA_LOG_TARGET,
                    "delta_table {}: owed checkpoint error: {}",
                    &self.inner.endpoint_name,
                    debug_detail(&self.inner.redactor.redact(&format!("{e:?}")))
                );
            }
        }
    }

    async fn commit_with_retry(&mut self, actions: &[Add]) -> AnyResult<()> {
        let txn_version = self.next_txn_version;
        // Advance even if every attempt fails: one of them may still have
        // landed, and the next batch must not be mistaken for this one.
        self.next_txn_version += 1;
        retry!(
            self,
            "committing Delta table transaction",
            self.commit(actions, txn_version)
        )
    }

    /// The health to report when the connector does not retry: after a batch that commits, and
    /// after a batch that failed for good, which is an error.  The connector is unhealthy while
    /// a checkpoint keeps failing: the log grows and expired entries are never cleaned up.
    fn health(&self) -> ConnectorHealth {
        match self.checkpoint_owed.as_ref() {
            Some(message) => ConnectorHealth::unhealthy(message),
            None => ConnectorHealth::healthy(),
        }
    }
}

/// The health message for a commit whose post-commit hook failed to write a due checkpoint.
fn checkpoint_failure_message(version: u64, cause: &str) -> String {
    format!(
        "committed table version {version}, but its post-commit hook failed (checkpoint not \
         written): {cause}. The commit is in the table. Check that the connector can write to \
         the table's _delta_log directory; it tries again after each commit."
    )
}

/// How many times opening the table is retried when `max_retries` is not set.
///
/// Bounded, unlike the other operations: the open runs while the pipeline initializes, when
/// connector health is not visible and nothing cancels the shutdown token yet, so only this
/// bound ends a retry loop that cannot succeed.  The backoff below adds up to about 75 s,
/// but each attempt can also wait for its timeout, so a store that never answers holds the
/// open for about 40 minutes.
const DEFAULT_OPEN_RETRIES: u32 = 10;

/// The message of delta-rs's `CreateError::TableAlreadyExists`.  The type is private, so
/// only its message identifies it;
/// `an_existing_table_with_error_if_exists_fails_at_once` pins it.
const TABLE_ALREADY_EXISTS: &str = "A Delta Lake table already exists at that location.";

/// The error to fail the open with at once, for an error that no retry can change.
///
/// Only local, typed errors qualify.  An object store error is retried whatever it says,
/// because its type is often lost and a rejected request can be temporary.
fn permanent_open_error(e: &DeltaTableError, save_mode: SaveMode) -> Option<String> {
    match e {
        DeltaTableError::InvalidTableLocation(_) => {
            Some(format!("{e}. Check the connector's `uri`."))
        }
        DeltaTableError::GenericError { source }
            if save_mode == SaveMode::ErrorIfExists
                && source.to_string() == TABLE_ALREADY_EXISTS =>
        {
            Some(
                "a Delta table already exists at this location, and `mode` is \
                 `error_if_exists`. Remove the table, choose another `uri`, or set `mode` to \
                 `append` or `truncate`."
                    .to_string(),
            )
        }
        _ => None,
    }
}

/// Create or open the table with `open`, retrying every error but those `permanent` names.
///
/// Errors are not classified by text: a timeout, a dropped connection, and a rejected
/// request can all be temporary, and delta-rs can flatten the error chain into a string.
/// A permanent error, such as wrong credentials, fails after the retries.
async fn open_with_retry<T, P, F, Fut>(
    endpoint_name: &str,
    uri: &str,
    max_retries: Option<u32>,
    shutdown: &CancellationToken,
    permanent: P,
    mut open: F,
) -> AnyResult<T>
where
    P: Fn(&DeltaTableError) -> Option<String>,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, DeltaTableError>>,
{
    let max_retries = max_retries.unwrap_or(DEFAULT_OPEN_RETRIES);
    let mut retry_count = 0;

    let attempts = async {
        // We've seen the table builder get stuck forever in S3 authentication for some
        // configurations (see https://github.com/delta-io/delta-rs/issues/3768), so each
        // attempt has a timeout.
        let mut operation_timeout = Duration::from_secs(60);
        let mut backoff = Duration::from_secs(1);

        loop {
            let error = match tokio::time::timeout(operation_timeout, open()).await {
                Ok(Ok(table)) => return Ok(table),
                Ok(Err(e)) => match permanent(&e) {
                    Some(error) => return Err(anyhow!(error)),
                    None => format!("{e:?}"),
                },
                Err(_timeout) => {
                    let error = format!("timed out after {operation_timeout:?}");
                    if operation_timeout < Duration::from_secs(240) {
                        operation_timeout *= 2;
                    }
                    error
                }
            };
            retry_count += 1;
            if retry_count > max_retries {
                return Err(anyhow!("failed after {retry_count} attempts: {error}"));
            }
            // The error text can quote a data file path, so it goes to `debug`.
            // The URI and the error text can hold a data path, so they go to `debug`.
            warn!(
                "delta_table {endpoint_name}: error creating or opening the delta table after {retry_count} attempts (retrying in {backoff:?}); the table URI and the error text are in the log at the debug level",
            );
            debug!(
                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                "delta_table {endpoint_name}: {}",
                debug_detail(&table_error_text(
                    "error creating or opening delta table",
                    uri,
                    &error
                )),
            );
            sleep(backoff).await;
            backoff = min(backoff * 2, Duration::from_secs(10));
        }
    };

    shutdown
        .run_until_cancelled(attempts)
        .await
        .unwrap_or_else(|| Err(shutdown_aborted("opening the Delta table", retry_count)))
}

/// The error an operation reports when a shutdown cuts it short.
fn shutdown_aborted(operation: &str, retry_count: u32) -> anyhow::Error {
    anyhow!("{operation} aborted after {retry_count} attempts: the pipeline is shutting down")
}

/// Encode a key range and stream-write it to a `DeltaWriter`, retrying transient failures.
///
/// On retry, a fresh cursor is created from `range` and a new `DeltaWriter`
/// is created. Any Parquet files written by a failed attempt become orphans that
/// Delta `VACUUM` will clean up.
///
/// Only transient I/O errors are retried; deterministic errors (e.g., non-unique keys,
/// serialization failures) are returned immediately.
async fn encode_and_write_range(
    range: Box<dyn SerKeyRange>,
    inner: Arc<DeltaTableWriterInner>,
    object_store: ObjectStoreRef,
    micros: i64,
) -> AnyResult<(Vec<Add>, usize)> {
    // This function has its own retry loop instead of using the `retry!` macro because:
    // Multiple ranges run in parallel; the `retry!` macro clears the connector
    // health status on success, which would be incorrect here; a single range
    // succeeding must not mask failures in other ranges.
    let mut retry_count: u32 = 0;
    let attempts = async {
        let mut backoff = Duration::from_secs(1);
        let max_backoff = Duration::from_secs(10);

        loop {
            // A shutdown part-way through drops this future at its next await
            // point, abandoning the Parquet files the attempt had already put in
            // the object store.  A failed attempt leaves the same orphans, and
            // Delta `VACUUM` collects them.
            match write_once(range.as_ref(), &inner, &object_store, micros).await {
                Ok((ref actions, rows)) => {
                    if retry_count > 0 {
                        info!(
                            "delta_table {}: Delta table write succeeded after {retry_count} retries ({rows} rows, {} files)",
                            inner.endpoint_name,
                            actions.len(),
                        );
                    }
                    return Ok((actions.clone(), rows));
                }
                Err(WriteError::Deterministic(e)) => {
                    return Err(e);
                }
                Err(WriteError::Transient(e))
                    if inner.config.max_retries.is_none()
                        || retry_count < inner.config.max_retries.unwrap() =>
                {
                    retry_count += 1;
                    let message = format!(
                        "Delta table write failed (attempt {retry_count}, retrying in {backoff:?}): {e:?}"
                    );
                    inner.set_health(inner.retry_health(&message));
                    // The error text can quote a data file path, so it goes to `debug`.
                    warn!(
                        "delta_table {}: Delta table write failed (attempt {retry_count}, retrying in {backoff:?}); the error text is in the log at the debug level",
                        inner.endpoint_name
                    );
                    debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "delta_table {}: {}",
                        inner.endpoint_name,
                        debug_detail(&inner.redactor.redact(&message))
                    );

                    sleep(backoff).await;
                    backoff = std::cmp::min(backoff * 2, max_backoff);
                }
                Err(WriteError::Transient(e)) => {
                    return Err(anyhow!(
                        "Delta table write failed after {retry_count} retries: {e}"
                    ));
                }
            }
        }
    };

    // One shutdown consult for the whole loop.  `run_until_cancelled` answers
    // `None` without polling an already-cancelled token's future, so no attempt
    // begins after the shutdown, and dropping the loop makes every await inside
    // it an abort point without naming any of them here.  A new await in the
    // body therefore cannot reintroduce the hang.
    inner
        .shutdown
        .run_until_cancelled(attempts)
        .await
        .unwrap_or_else(|| Err(shutdown_aborted("Delta table write", retry_count)))
}

/// Encodes and writes the range once, undoing its contribution to the shared
/// progress counter unless it succeeds.
///
/// [AttemptProgress] owns the row count so that the rollback also happens when
/// this future is dropped mid-write, which is how a shutdown ends it.  The
/// caller cannot do the rollback itself: the count lives in a borrow this
/// future holds, and the caller only ever sees the future, not inside it.
async fn write_once(
    range: &dyn SerKeyRange,
    inner: &DeltaTableWriterInner,
    object_store: &ObjectStoreRef,
    micros: i64,
) -> Result<(Vec<Add>, usize), WriteError> {
    let mut progress = AttemptProgress {
        inner,
        rows_written: 0,
        succeeded: false,
    };
    let result = stream_encode_and_write(
        range,
        inner,
        object_store.clone(),
        micros,
        &mut progress.rows_written,
    )
    .await;
    progress.succeeded = result.is_ok();
    result
}

/// The rows one write attempt added to the shared progress counter, rolled
/// back on drop unless the attempt succeeded.
struct AttemptProgress<'a> {
    inner: &'a DeltaTableWriterInner,
    rows_written: u64,
    succeeded: bool,
}

impl Drop for AttemptProgress<'_> {
    fn drop(&mut self) {
        if !self.succeeded {
            rollback_progress(self.inner, self.rows_written);
        }
    }
}

/// Subtract a failed attempt's contribution from the shared progress counter.
///
/// This subtracts exactly what the failed attempt added (its `total_rows`), so
/// it does not interfere with other ranges.
fn rollback_progress(inner: &DeltaTableWriterInner, written: u64) {
    if written == 0 {
        return;
    }
    inner.records_written.fetch_sub(written, Ordering::Relaxed);
}

/// Warn when user-supplied table-creation properties (`checkpoint_interval`,
/// `log_retention_duration`, `enable_expired_log_cleanup`) do not match what is actually in the
/// table's configuration.  The most common cause is that the table already existed when the
/// pipeline started (so delta-rs kept the original properties and ignored ours), but it could
/// be due to other external modifications to the table. We just want to surface any discrepancies.
/// We pass the properties to delta-rs as strings, so we read them back as strings to avoid any
/// conversion ambiguity.
fn warn_about_table_property_discrepancies(
    inner: &DeltaTableWriterInner,
    delta_table: &DeltaTable,
) {
    let snapshot = match delta_table.snapshot() {
        Ok(s) => s,
        Err(_) => return,
    };
    let actual = snapshot.metadata().configuration();

    let mut discrepancies: Vec<String> = Vec::new();

    let mut check = |key: &str, requested: &str| {
        let effective = actual.get(key).map(|s| s.as_str()).unwrap_or("<unset>");
        if effective != requested {
            discrepancies.push(format!(
                "{key}: configured {requested:?}, in table {effective:?}"
            ));
        }
    };

    if let Some(interval) = inner.config.checkpoint_interval {
        check("delta.checkpointInterval", &interval.to_string());
    }
    if let Some(duration) = inner.config.log_retention_duration.as_deref() {
        check("delta.logRetentionDuration", duration);
    }
    if let Some(enabled) = inner.config.enable_expired_log_cleanup {
        check("delta.enableExpiredLogCleanup", &enabled.to_string());
    }

    if !discrepancies.is_empty() {
        warn!(
            "delta_table {}: table at '{}' has properties that conflict with the connector configuration. \
            This usually indicates the table was created with different settings or modified externally. \
            Conflicting connector properties not applied: {}",
            &inner.endpoint_name,
            inner.config.display_uri(),
            discrepancies.join("; "),
        );
    }
}

/// Build a `RecordBatch` from `rows` and their operations `ops` (deterministic), write it
/// via `writer` (transient I/O), and report progress.
///
/// `rows_written` accumulates the number of records successfully written to the
/// object store across all chunks in this attempt. The caller uses it both as
/// the return value (on success) and for rollback (on failure).
async fn flush_chunk(
    rows: &mut dyn ArrowRowSink,
    ops: &mut Vec<&'static str>,
    micros: i64,
    writer: &mut DeltaWriter,
    inner: &DeltaTableWriterInner,
    rows_written: &mut u64,
) -> Result<(), WriteError> {
    let batch = rows
        .finish()
        .and_then(|rows| with_change_columns(rows, ops, micros, &inner.arrow_schema))
        .map_err(|e| WriteError::Deterministic(anyhow!("error generating arrow arrays: {e}")))?;
    ops.clear();
    let num_rows = batch.num_rows();
    writer
        .write(&batch)
        .await
        .map_err(|e| WriteError::Transient(anyhow!("error writing {num_rows} records: {e:?}")))?;
    let n = num_rows as u64;
    *rows_written += n;
    inner.records_written.fetch_add(n, Ordering::Relaxed);
    Ok(())
}

/// Returns `rows` with the change log columns of cdc mode: `__feldera_op`, the operation of
/// each row in `ops`, and `__feldera_ts`, the time of the batch in microseconds since the
/// UNIX epoch, so that it has the columns of `schema`.
fn with_change_columns(
    rows: RecordBatch,
    ops: &[&str],
    micros: i64,
    schema: &ArrowSchemaRef,
) -> AnyResult<RecordBatch> {
    let mut columns = rows.columns().to_vec();
    columns.push(Arc::new(StringArray::from(ops.to_vec())));
    columns.push(Arc::new(Int64Array::from(vec![micros; ops.len()])));
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

/// Single-attempt streaming encode + write for one key range.
///
/// Encodes records from the cursor in chunks of `CHUNK_SIZE` and writes each chunk
/// to the `DeltaWriter` immediately, avoiding buffering all `RecordBatch`es in memory.
///
/// `rows_written` accumulates how many records this attempt added to the shared
/// `records_written` counter, so the caller can roll back on failure.
///
/// Returns [`WriteError::Deterministic`] for data-dependent failures (serialization,
/// validation) and [`WriteError::Transient`] for I/O failures (object store writes).
async fn stream_encode_and_write(
    range: &dyn SerKeyRange,
    inner: &DeltaTableWriterInner,
    object_store: ObjectStoreRef,
    micros: i64,
    rows_written: &mut u64,
) -> Result<(Vec<Add>, usize), WriteError> {
    let num_indexed_cols = min(32, inner.arrow_schema.fields.len() as u64);
    let writer_config = bounded_writer_config(
        inner.arrow_schema.clone(),
        vec![],
        TARGET_FILE_SIZE,
        DataSkippingNumIndexedCols::NumColumns(num_indexed_cols),
        None,
    );
    let mut writer = DeltaWriter::new(object_store, writer_config);
    let cursor = range.cursor().map_err(WriteError::Transient)?;
    let mut rows = cursor
        .arrow_sink(inner.row_schema.clone())
        .map_err(WriteError::Deterministic)?;
    let mut change_log = ChangeLog::new(
        cursor,
        &inner.value_schema.name,
        inner.key_schema.as_ref(),
        inner.is_index,
    );
    let mut report_violation = |e| {
        if let Some(controller) = inner.controller.upgrade() {
            controller.output_transport_error(
                inner.endpoint_id,
                &inner.endpoint_name,
                false,
                crate::util::redact_non_unique_key_error(e, &inner.redactor),
                Some("delta_uniqueness_violation"),
            );
        }
    };
    let mut ops = Vec::new();

    loop {
        let more = change_log
            .fill(rows.as_mut(), &mut ops, CHUNK_SIZE, &mut report_violation)
            .map_err(|e| match e {
                FillError::Rows(e) => WriteError::Deterministic(e),
                FillError::Read(e) => WriteError::Transient(e),
            })?;
        if !ops.is_empty() {
            flush_chunk(
                rows.as_mut(),
                &mut ops,
                micros,
                &mut writer,
                inner,
                rows_written,
            )
            .await?;
        }
        if !more {
            break;
        }
    }

    let actions = writer
        .close()
        .await
        .map_err(|e| WriteError::Transient(anyhow!("error closing writer: {e:?}")))?;
    Ok((actions, *rows_written as usize))
}

impl OutputConsumer for DeltaTableWriter {
    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn batch_start(&mut self, _step: Step, _batch_type: OutputBatchType) {
        // A distributed part keeps the files of every batch until `steps_processed` reports
        // them, because a batch with no step count does not commit.
        if self.part.is_none() {
            self.pending_actions.clear();
            self.num_rows = 0;
        }
        self.inner.records_written.store(0, Ordering::Relaxed);
    }

    fn push_buffer(&mut self, _buffer: &[u8], _num_records: usize) {
        unreachable!()
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
        _num_records: usize,
    ) {
        unreachable!()
    }

    fn batch_end(&mut self) {
        // A distributed part keeps its files for the leader, in `steps_processed`.
        if self.part.is_some() {
            return;
        }

        // Merge mode applied and committed the batch in `encode`, and reported it there.
        // Its progress count still ends here, so an idle endpoint does not read as busy.
        if self.merge.is_some() || self.pending_actions.is_empty() {
            self.inner.records_written.store(0, Ordering::Relaxed);
            return;
        }

        let _span = info_span!(
            "delta_output",
            endpoint = &*self.inner.endpoint_name,
            table = %self.inner.config.display_uri(),
        )
        .entered();

        let num_bytes: usize = self.pending_actions.iter().map(|a| a.size as usize).sum();
        let num_rows = self.num_rows;
        let actions = std::mem::take(&mut self.pending_actions);
        self.num_rows = 0;

        // Panic safety: block_on() panics if called from a tokio async context.
        // batch_end() is called from the dedicated output thread (output_thread_func).
        if let Err(e) = TOKIO.block_on(self.task.commit_with_retry(&actions)) {
            self.inner.records_written.store(0, Ordering::Relaxed);
            // A commit that the shutdown cut short is a teardown, not an
            // endpoint fault, and the batch is discarded either way.  The
            // Parquet files it wrote are orphans that `VACUUM` collects.
            if self.inner.shutdown.is_cancelled() {
                // The error text can quote a data file path, so it goes to `debug`.
                info!(
                    "delta_table {}: the shutdown stopped the commit of the batch; the batch is discarded",
                    &self.inner.endpoint_name,
                );
                debug!(
                    target: feldera_types::constants::USER_DATA_LOG_TARGET,
                    "delta_table {}: {}",
                    &self.inner.endpoint_name,
                    debug_detail(&self.inner.redactor.redact(&e.to_string()))
                );
                return;
            }
            // The connector no longer retries the batch.  The loss is an error, and not in
            // the health.
            self.inner.set_health(self.task.health());
            if let Some(controller) = self.inner.controller.upgrade() {
                controller.output_transport_error(
                    self.inner.endpoint_id,
                    &self.inner.endpoint_name,
                    false,
                    anyhow::Error::new(ConnectorDiagnostic::from_anyhow(e, &self.inner.redactor)),
                    Some("delta_batch_end"),
                )
            };
            return;
        }

        self.inner.records_written.store(0, Ordering::Relaxed);
        self.inner.set_health(self.task.health());
        if let Some(controller) = self.inner.controller.upgrade() {
            controller
                .status
                .output_buffer(self.inner.endpoint_id, num_bytes, num_rows);
        }
    }

    fn steps_processed(&mut self, count: Step) {
        let Some(part) = self.part.clone() else {
            return;
        };

        let _span = info_span!(
            "delta_output",
            endpoint = &*self.inner.endpoint_name,
            table = %self.inner.config.display_uri(),
        )
        .entered();

        let num_bytes: usize = self.pending_actions.iter().map(|a| a.size as usize).sum();
        let num_rows = std::mem::take(&mut self.num_rows);
        let actions = std::mem::take(&mut self.pending_actions);
        let health = self.task.health();
        // A part that failed to write some of its output reports the failure instead of its
        // files, which are orphans that `VACUUM` collects.
        let result = match self.part_error.take() {
            Some(error) => Ok(Err(error)),
            None => serde_json::to_value(&actions).map(Ok),
        }
        .map_err(anyhow::Error::from)
        .and_then(|payload| {
            let mut on_wait = |waited: Duration, reported: &[usize]| {
                self.inner
                    .set_health(waiting_health(&health, waited, count, reported));
            };
            let mut commit = |payloads: Vec<serde_json::Value>| {
                let mut all = Vec::new();
                for payload in payloads {
                    let adds = serde_json::from_value::<Vec<Add>>(payload)?;
                    for add in &adds {
                        check_part_file(&add.path)?;
                    }
                    all.extend(adds);
                }
                if all.is_empty() {
                    return Ok(());
                }
                // Panic safety: block_on() panics if called from a tokio async context.
                // steps_processed() is called from the dedicated output thread.
                TOKIO.block_on(self.task.commit_with_retry(&all))
            };
            part.commit(
                count,
                payload,
                &self.inner.shutdown,
                &mut on_wait,
                |payloads| {
                    commit(payloads).map_err(|e| {
                        anyhow::Error::new(ConnectorDiagnostic::from_anyhow(
                            e,
                            &self.inner.redactor,
                        ))
                    })
                },
            )
        });
        self.inner.records_written.store(0, Ordering::Relaxed);
        match result {
            Ok(()) => {
                self.inner.set_health(self.task.health());
                if num_rows > 0
                    && let Some(controller) = self.inner.controller.upgrade()
                {
                    controller
                        .status
                        .output_buffer(self.inner.endpoint_id, num_bytes, num_rows);
                }
            }
            // The Parquet files of an uncommitted transaction are orphans that `VACUUM`
            // collects.
            Err(e) if self.inner.shutdown.is_cancelled() => {
                // The error text can quote a data file path, so it goes to `debug`.
                info!(
                    "delta_table {}: the shutdown stopped the commit of the transaction; the transaction is discarded",
                    &self.inner.endpoint_name,
                );
                debug!(
                    target: feldera_types::constants::USER_DATA_LOG_TARGET,
                    "delta_table {}: {}",
                    &self.inner.endpoint_name,
                    debug_detail(&self.inner.redactor.redact(&format!("{e:#}")))
                );
            }
            Err(e) => {
                // The connector no longer retries the transaction.  The loss is an error, and
                // not in the health.
                self.inner.set_health(self.task.health());
                if let Some(controller) = self.inner.controller.upgrade() {
                    controller.output_transport_error(
                        self.inner.endpoint_id,
                        &self.inner.endpoint_name,
                        false,
                        anyhow::Error::new(ConnectorDiagnostic::from_anyhow(
                            e,
                            &self.inner.redactor,
                        )),
                        Some("delta_commit"),
                    )
                }
            }
        }
    }
}

/// How long the leader of a distributed connector can wait for the other parts to report a step
/// before the connector reports itself unhealthy.  The parts report a step only once they have
/// written all of it, so a large step can take minutes on a healthy connector.
const UNHEALTHY_WAIT: Duration = Duration::from_secs(10 * 60);

/// The health of a distributed connector whose leader has `waited` for the other parts to report
/// step `step`, which the hosts in `reported` have.  It stays healthy, with a description of
/// the wait, until [UNHEALTHY_WAIT].  A connector that `health` says is unhealthy stays so, with
/// the wait after its own description.
fn waiting_health(
    health: &ConnectorHealth,
    waited: Duration,
    step: Step,
    reported: &[usize],
) -> ConnectorHealth {
    let description = format!(
        "waited {waited:?} for the other parts of this connector to report step {step}; the hosts that reported are {reported:?}"
    );
    if matches!(health.status, ConnectorHealthStatus::Unhealthy) {
        let unhealthy = health.description.as_deref().unwrap_or_default();
        ConnectorHealth::unhealthy(&format!("{unhealthy}; {description}"))
    } else if waited >= UNHEALTHY_WAIT {
        ConnectorHealth::unhealthy(&description)
    } else {
        ConnectorHealth {
            description: Some(description),
            ..ConnectorHealth::healthy()
        }
    }
}

/// Returns an error unless `path`, the path of a data file that a part of a distributed
/// connector reports to its leader, names a file inside the table.
///
/// The leader adds the file to the table as given, so a report must not be able to add a file
/// outside of the table, such as `/etc/passwd` or `s3://other-bucket/file`.  Delta Lake paths are
/// relative and percent-encoded, and readers decode them, so this checks the decoded path: it
/// must be relative, with every segment a name, not empty, `.`, or `..`.  It must not contain
/// `\`, which some readers treat as a separator, or start with a URL scheme or a drive, such as
/// `s3:` or `c:`.  A segment may otherwise contain `:`, as a partition value can.
fn check_part_file(path: &str) -> AnyResult<()> {
    /// Whether `path` starts with a URL scheme followed by `:`, which includes a drive letter.
    fn has_scheme(path: &str) -> bool {
        path.split_once(':').is_some_and(|(scheme, _)| {
            scheme.starts_with(|c: char| c.is_ascii_alphabetic())
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        })
    }

    let inside = urlencoding::decode(path).is_ok_and(|path| {
        !path.contains('\\')
            && !has_scheme(&path)
            && path
                .split('/')
                .all(|segment| !matches!(segment, "" | "." | ".."))
    });
    if !inside {
        bail!("a part of the connector reported a data file outside of the table: {path:?}");
    }
    Ok(())
}

/// Stop `merge` skipping the lookup for inserts, logging why the first time.
fn forfeit_ownership(merge: &MergeWriter, endpoint_name: &str, reason: &str) {
    if merge.forfeit_ownership() {
        warn!("delta_table {endpoint_name}: {reason}; from now on every insert is looked up");
    }
}

impl DeltaTableWriter {
    /// Apply and commit one batch in merge mode, retrying transient failures.
    ///
    /// The whole flush happens here rather than committing in `batch_end` as cdc mode does,
    /// because a retry re-runs the row lookup and that needs the batch, which lives only for
    /// the duration of this call.
    fn encode_merge(&mut self, batch: Arc<dyn SerBatchReader>) -> AnyResult<()> {
        let result = self.merge_with_retries(batch);
        if result.is_err() {
            // The controller drops a failed batch, so its changes never reach the table.
            self.merge_reload = true;
            let merge = self.merge.as_ref().expect("caller checked for merge mode");
            forfeit_ownership(
                merge,
                &self.inner.endpoint_name,
                "a batch could not be applied",
            );
        }
        result
    }

    fn merge_with_retries(&mut self, batch: Arc<dyn SerBatchReader>) -> AnyResult<()> {
        // Destructured so the merge writer and the table can be borrowed at once.
        let Self {
            inner,
            object_store,
            task,
            merge,
            merge_metrics,
            compactor,
            threads,
            #[cfg(any(test, feature = "testing"))]
            merge_violations,
            merge_reload,
            ..
        } = self;
        let merge = merge.as_ref().expect("caller checked for merge mode");
        let metrics_sink = merge_metrics
            .as_ref()
            .expect("merge mode registers its metrics");

        let span = info_span!(
            "delta_output_merge",
            endpoint = &*inner.endpoint_name,
            table = %inner.config.display_uri(),
        );
        let format =
            RecordFormat::Parquet(delta_output_serde_config(inner.config.variant_encoding));
        // Run beside this flush, the step the last commit started would race it.
        if let Some(compactor) = compactor.as_mut()
            && compactor.wait_for_step()
        {
            *merge_reload = true;
        }

        let mut retry_count: u32 = 0;
        let mut backoff = Duration::from_secs(1);
        let max_backoff = Duration::from_secs(10);

        loop {
            let retrying = retry_count > 0;
            // A retry rewrites the same rows, so its progress restarts rather than adds.
            inner.records_written.store(0, Ordering::Relaxed);
            let mut report_violation = |e: anyhow::Error| {
                // The key is skipped, so the table keeps its old row: a later insert of that
                // key must find it.
                forfeit_ownership(merge, &inner.endpoint_name, "a key was skipped");
                // First attempt only: a retry walks the same batch and would report the
                // same keys again, once per attempt, for as long as the commit fails.
                if retrying {
                    return;
                }
                #[cfg(any(test, feature = "testing"))]
                {
                    *merge_violations += 1;
                }
                if let Some(controller) = inner.controller.upgrade() {
                    controller.output_transport_error(
                        inner.endpoint_id,
                        &inner.endpoint_name,
                        false,
                        crate::util::redact_non_unique_key_error(e, &inner.redactor),
                        Some("delta_uniqueness_violation"),
                    );
                }
            };

            // Panic safety: block_on() panics if called from a tokio async context.
            // encode() is called from the dedicated output thread (output_thread_func).
            let started = Instant::now();
            // Cancellable as a whole, as the cdc write is: a flush over many files or a slow
            // store would otherwise hold the teardown. A dropped flush is a crash mid-flush.
            let result = TOKIO.block_on(
                inner.shutdown.run_until_cancelled(
                    async {
                        // A failed attempt may have committed anyway: a lookup in the old snapshot
                        // misses its rows and appends them twice, so a failed reload fails the retry.
                        if retrying || *merge_reload {
                            task.delta_table
                                .update_incremental(None)
                                .await
                                .map_err(|e| {
                                    transient(format!("reloading the Delta table: {e}"))
                                })?;
                            // A reload can bring in an ALTER TABLE, but the writer's schema and key
                            // encoder are fixed at startup, so recheck what startup required.
                            check_column_mapping(&task.delta_table)
                                .and_then(|()| check_checkpoint_protection(&task.delta_table))
                                .and_then(|()| {
                                    merge.check_table(&task.delta_table, &inner.struct_fields)
                                })
                                .map_err(|e| {
                                    WriteError::Deterministic(anyhow!(
                                        "the Delta table changed while the pipeline was running, \
                                     and merge mode can no longer write to it: {e:#}\n\
                                     Undo the change, or adapt the view to it, then restart \
                                     the pipeline."
                                    ))
                                })?;
                        }
                        merge
                            .flush(
                                &mut task.delta_table,
                                object_store.clone(),
                                batch.clone(),
                                format.clone(),
                                *threads,
                                retrying,
                                &mut report_violation,
                                inner.records_written.clone(),
                            )
                            .await
                    }
                    .instrument(span.clone()),
                ),
            );
            // Recorded whatever the outcome: a flush that fails slowly is the interesting one.
            metrics_sink.record_flush_latency(started.elapsed());
            let Some(result) = result else {
                inner.records_written.store(0, Ordering::Relaxed);
                return Err(shutdown_aborted(
                    "merging a batch into the Delta table",
                    retry_count,
                ));
            };

            match result {
                Ok(metrics) => {
                    *merge_reload = false;
                    match metrics.post_commit {
                        PostCommitHook::Ran {
                            checkpoint_written: true,
                        } => task.checkpoint_owed = None,
                        PostCommitHook::Ran {
                            checkpoint_written: false,
                        } => {
                            TOKIO.block_on(
                                inner
                                    .shutdown
                                    .run_until_cancelled(task.write_owed_checkpoint()),
                            );
                        }
                        PostCommitHook::Failed {
                            version,
                            checkpoint_due,
                        } => {
                            // The table can still hold the snapshot from before the commit.
                            *merge_reload = true;
                            if checkpoint_due {
                                task.checkpoint_owed = Some(checkpoint_failure_message(
                                    version,
                                    "if delta-rs gave the cause, it is in the log at the \
                                     debug level",
                                ));
                            }
                        }
                    }
                    metrics_sink.record(&metrics);
                    metrics_sink.record_tombstone_ratio(
                        metrics.table_live_rows,
                        metrics.table_superseded_rows,
                        &inner.endpoint_name,
                        &inner.config.display_uri(),
                    );
                    inner.set_health(task.health());
                    if let Some(controller) = inner.controller.upgrade() {
                        // Both sides, matching what cdc mode reports: it writes a row per
                        // delete, so counting only appends would make a delete-only flush
                        // look idle.
                        controller.status.output_buffer(
                            inner.endpoint_id,
                            metrics.bytes_written as usize,
                            (metrics.rows_appended + metrics.dv.rows_tombstoned) as usize,
                        );
                    }
                    // Not waited for, so the batch is acknowledged now.  Skipped while the
                    // table may be stale: the next flush reloads it first.
                    if !*merge_reload && let Some(compactor) = compactor.as_mut() {
                        compactor.after_commit(&task.delta_table, &inner.shutdown);
                    }

                    debug!(
                        "delta_table {}: merged batch ({} rows appended, {} rows tombstoned in \
                         {} file(s), {} keys probed in {} pass(es), {} not found)",
                        inner.endpoint_name,
                        metrics.rows_appended,
                        metrics.dv.rows_tombstoned,
                        metrics.dv.files_touched + metrics.dv.files_dropped,
                        metrics.keys_probed,
                        metrics.lookup_passes,
                        metrics.probe.keys_not_found,
                    );
                    return Ok(());
                }
                // Retrying replays the same rows against the same schema, so it can only
                // burn the pipeline's time.  Without this the default `max_retries: None`
                // makes one bad batch retry for ever.
                Err(WriteError::Deterministic(e)) => {
                    inner.records_written.store(0, Ordering::Relaxed);
                    return Err(anyhow!(
                        "merging a batch into the Delta table failed and cannot succeed on \
                         retry: {e:#}"
                    ));
                }
                Err(WriteError::Transient(e))
                    if inner.config.max_retries.is_none()
                        || retry_count < inner.config.max_retries.unwrap() =>
                {
                    retry_count += 1;
                    let message = format!(
                        "merging a batch into the Delta table failed (attempt {retry_count}, \
                         retrying in {backoff:?}): {e:?}"
                    );
                    inner.set_health(inner.retry_health(&message));
                    // The error text can quote a data file path or a key, so it goes to
                    // `debug`.
                    warn!(
                        "delta_table {}: merging a batch into the Delta table failed (attempt \
                         {retry_count}, retrying in {backoff:?}); the error text is in the log at \
                         the debug level",
                        inner.endpoint_name
                    );
                    debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "delta_table {}: {}",
                        inner.endpoint_name,
                        debug_detail(&inner.redactor.redact(&message))
                    );
                    let shutdown = inner.shutdown.clone();
                    // Constructed inside the runtime, which `sleep` requires.
                    let slept = TOKIO
                        .block_on(shutdown.run_until_cancelled(async { sleep(backoff).await }));
                    // The loop is unbounded by default, and it runs on a thread the runtime
                    // joins on teardown, so it has to stop when the pipeline does.
                    if slept.is_none() {
                        inner.records_written.store(0, Ordering::Relaxed);
                        return Err(shutdown_aborted(
                            "merging a batch into the Delta table",
                            retry_count,
                        ));
                    }
                    backoff = min(backoff * 2, max_backoff);
                }
                // Named rather than a catch-all, so `{e:#}` reaches anyhow's chain instead
                // of stopping at `WriteError`'s own `Display`.
                Err(WriteError::Transient(e)) => {
                    inner.records_written.store(0, Ordering::Relaxed);
                    return Err(anyhow!(
                        "merging a batch into the Delta table failed after {retry_count} \
                         retries: {e:#}"
                    ));
                }
            }
        }
    }
}

impl DeltaTableWriter {
    /// Writes `batch` in append mode, as [Encoder::encode] does.
    fn encode_append(&mut self, batch: Arc<dyn SerBatchReader>) -> AnyResult<()> {
        // Panic safety: block_on() panics if called from a tokio async context.
        // encode() is called from the dedicated output thread (output_thread_func).
        if let Err(e) = TOKIO.block_on(self.task.open_leaders_table()) {
            let e = anyhow!(
                "error opening delta table '{}': {e:#}",
                url_without_credentials(&self.inner.config.uri)
            );
            // This part tries to open the table again for its next batch.  Meanwhile, its report
            // fails each step on every part (see `part_error`).  The caller reports the error.
            return Err(e);
        }

        let ranges = batch.split(
            self.threads,
            RecordFormat::Parquet(delta_output_serde_config(
                self.inner.config.variant_encoding,
            )),
        )?;
        if ranges.is_empty() {
            return Ok(());
        }

        let micros = (self.clock)().as_microsecond();

        let span = info_span!(
            "delta_output",
            endpoint = &*self.inner.endpoint_name,
            table = %self.inner.config.display_uri(),
        );

        // Panic safety: block_on() panics if called from a tokio async context.
        // encode() is called from the dedicated output thread (output_thread_func).
        let results = TOKIO.block_on(async {
            let mut handles = Vec::with_capacity(ranges.len());
            for range in ranges {
                let inner = self.inner.clone();
                let object_store = self.object_store.clone();
                handles.push(tokio::spawn(
                    encode_and_write_range(range, inner, object_store, micros)
                        .instrument(span.clone()),
                ));
            }
            let mut results = Vec::with_capacity(handles.len());
            for handle in handles {
                results.push(
                    handle
                        .await
                        .unwrap_or_else(|e| Err(anyhow!("write task panicked: {e}"))),
                );
            }
            results
        });

        let mut errors = Vec::new();
        let mut succeeded_ranges = 0usize;
        for result in results {
            match result {
                Ok((mut actions, rows)) => {
                    self.pending_actions.append(&mut actions);
                    self.num_rows += rows;
                    succeeded_ranges += 1;
                }
                Err(e) => errors.push(e),
            }
        }
        if !errors.is_empty() {
            if succeeded_ranges > 0 {
                warn!(
                    "delta_table {}: {} range(s) succeeded but {} failed; \
                     dropping {} file action(s) from this commit (orphaned files will be cleaned up by VACUUM)",
                    self.inner.endpoint_name,
                    succeeded_ranges,
                    errors.len(),
                    self.pending_actions.len(),
                );
            }
            self.pending_actions.clear();
            self.num_rows = 0;
            // Failed ranges already rolled back their own contributions, but
            // successful ranges' records are still counted. Since we're dropping
            // all actions, reset to 0.
            self.inner.records_written.store(0, Ordering::Relaxed);
            let msg = errors
                .iter()
                .map(|e| format!("{e:#}"))
                .collect::<Vec<_>>()
                .join("; ");

            bail!("{} write task(s) failed: {msg}", errors.len());
        }

        Ok(())
    }
}

impl Encoder for DeltaTableWriter {
    fn consumer(&mut self) -> &mut dyn OutputConsumer {
        self
    }

    fn encode(&mut self, batch: Arc<dyn SerBatchReader>) -> AnyResult<()> {
        let redactor = self.inner.redactor.clone();
        let report = |e| anyhow::Error::new(ConnectorDiagnostic::from_anyhow(e, &redactor));
        let result = if self.merge.is_some() {
            self.encode_merge(batch).map_err(report)
        } else {
            self.encode_append(batch).map_err(report)
        };
        if let Err(error) = &result {
            if self.part.is_some() {
                // `batch_end` reports it, and sets the health.
                self.part_error.get_or_insert_with(|| error.to_string());
            } else if !self.inner.shutdown.is_cancelled() {
                // The connector no longer retries the batch.  The caller reports the loss as
                // an error, which is not in the health.
                self.inner.set_health(self.task.health());
            }
        }
        result
    }
}

impl OutputEndpoint for DeltaTableWriter {
    fn connect(&mut self, _callbacks: Arc<dyn OutputEndpointCallbacks>) -> AnyResult<()> {
        todo!()
    }

    fn max_buffer_size_bytes(&self) -> usize {
        todo!()
    }

    fn batch_start(&mut self, _step: Step, _batch_type: OutputBatchType) -> AnyResult<()> {
        unreachable!()
    }

    fn push_buffer(&mut self, _buffer: &[u8]) -> AnyResult<()> {
        unreachable!()
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> AnyResult<()> {
        unreachable!()
    }

    fn batch_end(&mut self) -> AnyResult<()> {
        // flush/commit anything
        unreachable!()
    }

    fn is_fault_tolerant(&self) -> bool {
        // TODO: make this connector fault tolerant.  Delta tables already allow atomic
        // updates, we just need to record the step-to-table-snapshot mapping somewhere.
        false
    }
}

/// Tests of the writer that reach no engine. The `delta_output` connector suite covers the
/// writer with an engine.
#[cfg(any(test, feature = "testing"))]
#[deny(clippy::disallowed_methods)]
pub mod parallel {
    use super::{DeltaTableWriter, RecordFormat};
    use crate::{
        catalog::SerBatchReader,
        controller::EndpointId,
        format::Encoder,
        test::{delta, engine_test, published_schema, read, relations},
    };
    use arrow::{
        array::AsArray,
        datatypes::{Float64Type, Int64Type},
        json::ReaderBuilder,
    };
    use async_trait::async_trait;
    use deltalake::logstore::{
        ObjectStoreRef,
        object_store::{
            CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
            ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
            Result as ObjectStoreResult, UploadPart, path::Path as ObjectPath,
        },
    };
    use feldera_adapterlib::{
        test::{ConnectorTestEngine, Updates, ZSet, recv, wait},
        transport::OutputBatchType,
    };
    use feldera_storage::tokio::TOKIO;
    use feldera_types::{
        program_schema::{ColumnType, Field, Relation, SqlIdentifier},
        transport::delta_table::{
            DeltaTableUpdateMode, DeltaTableWriteMode, DeltaTableWriterConfig, DeltaVariantEncoding,
        },
    };
    use futures::stream::BoxStream;
    use serde_json::{Value, json};
    use std::{
        collections::BTreeMap,
        os::unix::fs::PermissionsExt,
        path::Path,
        sync::{
            Arc, Weak,
            atomic::{AtomicU64, AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;

    /// The output constructor reports an invalid log_retention_duration with its endpoint reference.
    #[test]
    fn delta_table_output_redacts_retention_duration() {
        let value = "invalid-retention-literal";
        let reference = "${secret:kubernetes:delta_table/retention_duration}";
        let transport = json!({"name": "delta_table_output", "config": {"uri": "memory://test", "log_retention_duration": value}});
        assert_eq!(
            crate::integrated::tests::output_open_error(transport, reference, value),
            format!(
                r#"invalid controller configuration: invalid transport configuration for endpoint 'test_output': invalid 'log_retention_duration' value '{reference}': expected the value to start with lowercase "interval" (e.g. "interval 30 days")"#
            )
        );
    }

    /// The index of [`value_relation`] on `bigint`.
    pub fn key_relation() -> Relation {
        key_relation_on("bigint")
    }

    /// The view that each case writes: a column of every type that a Delta table holds.
    pub fn value_relation() -> Relation {
        let mut relation = Relation::new(
            "delta_output".into(),
            vec![
                Field::new("bigint".into(), ColumnType::bigint(false)),
                Field::new("binary".into(), ColumnType::varbinary(false)),
                Field::new("boolean".into(), ColumnType::boolean(false)),
                Field::new("date".into(), ColumnType::date(false)),
                Field::new("decimal_10_3".into(), ColumnType::decimal(10, 3, false)),
                Field::new("double".into(), ColumnType::double(false)),
                Field::new("float".into(), ColumnType::real(false)),
                Field::new("int".into(), ColumnType::int(false)),
                Field::new("smallint".into(), ColumnType::smallint(false)),
                Field::new("string".into(), ColumnType::varchar(false)),
                Field::new("unused".into(), ColumnType::varchar(true)).with_unused(true),
                Field::new("timestamp_ntz".into(), ColumnType::timestamp(false)),
                Field::new("timestamp_tz".into(), ColumnType::timestamp_tz(false)),
                Field::new("tinyint".into(), ColumnType::tinyint(false)),
                Field::new(
                    "string_array".into(),
                    ColumnType::array(false, ColumnType::varchar(false)),
                ),
                Field::new(
                    "struct1".into(),
                    ColumnType::structure(false, &relations::basic_columns()),
                ),
                Field::new(
                    "struct_array".into(),
                    ColumnType::array(
                        false,
                        ColumnType::structure(false, &relations::basic_columns()),
                    ),
                ),
                Field::new(
                    "string_string_map".into(),
                    ColumnType::map(
                        false,
                        ColumnType::varchar(false),
                        ColumnType::varchar(false),
                    ),
                ),
                Field::new(
                    "string_struct_map".into(),
                    ColumnType::map(
                        false,
                        ColumnType::varchar(false),
                        ColumnType::structure(false, &relations::basic_columns()),
                    ),
                ),
                Field::new("variant".into(), ColumnType::variant(false)),
                Field::new("uuid".into(), ColumnType::uuid(false)),
            ],
            false,
            BTreeMap::new(),
        );
        relation.materialized = true;
        relation
    }

    /// The columns that the connector adds to each row in cdc mode.
    fn cdc_relation() -> Relation {
        Relation::new(
            "delta_output_cdc".into(),
            vec![
                Field::new("__feldera_op".into(), ColumnType::varchar(false)),
                Field::new("__feldera_ts".into(), ColumnType::bigint(false)),
            ],
            false,
            BTreeMap::new(),
        )
    }

    /// A row that the connector wrote in cdc mode.
    struct OutputRecord {
        /// The row of [`value_relation`].
        data: Updates,
        __feldera_op: String,
        __feldera_ts: i64,
    }

    impl OutputRecord {
        fn to_data_record(&self) -> Updates {
            self.data.clone()
        }
    }

    /// Returns the `bigint` column of `rows`, in order.
    fn bigints(rows: &Updates) -> Vec<i64> {
        let index = rows.rows().schema().index_of("bigint").unwrap();
        rows.rows()
            .column(index)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec()
    }

    /// Returns the `bigint` column of `row`.
    fn bigint(row: &Value) -> i64 {
        row["bigint"].as_i64().unwrap()
    }

    /// Returns `rows`, rows of [`value_relation`] in the default JSON flavor, each inserted once.
    fn values_updates(rows: &[Value]) -> Updates {
        weighted_updates(rows.iter().map(|row| (row.clone(), 1)).collect())
    }

    /// Returns `rows`, rows of [`value_relation`] in the default JSON flavor, each with its weight.
    fn weighted_updates(rows: Vec<(Value, i64)>) -> Updates {
        let relation = value_relation();
        let rows: Vec<(i64, String)> = rows
            .into_iter()
            .map(|(row, weight)| {
                (
                    weight,
                    read::arrow_form(&relation, row).unwrap().to_string(),
                )
            })
            .collect();
        let rows: Vec<(i64, &str)> = rows
            .iter()
            .map(|(weight, row)| (*weight, row.as_str()))
            .collect();
        Updates::from_json(published_schema(&relation), &rows).unwrap()
    }

    /// Returns the consolidated rows of `rows`.
    fn values_zset(rows: &[Value]) -> ZSet {
        values_updates(rows).zset().unwrap()
    }

    /// Returns the consolidated rows of `updates`.
    fn updates_zset(updates: impl IntoIterator<Item = Updates>) -> ZSet {
        let mut zset = ZSet::empty(published_schema(&value_relation())).unwrap();
        for updates in updates {
            zset.add(&updates.zset().unwrap()).unwrap();
        }
        zset
    }

    pub(super) fn make_endpoint(
        threads: usize,
        table_uri: &str,
        indexed: bool,
    ) -> DeltaTableWriter {
        make_endpoint_ex(
            threads,
            table_uri,
            indexed,
            DeltaTableWriteMode::Truncate,
            false,
        )
    }

    fn make_endpoint_ex(
        threads: usize,
        table_uri: &str,
        indexed: bool,
        mode: DeltaTableWriteMode,
        continue_previous_state: bool,
    ) -> DeltaTableWriter {
        make_endpoint_with_retries(
            threads,
            table_uri,
            indexed,
            mode,
            continue_previous_state,
            Some(0),
        )
    }

    fn make_endpoint_with_retries(
        threads: usize,
        table_uri: &str,
        indexed: bool,
        mode: DeltaTableWriteMode,
        continue_previous_state: bool,
        max_retries: Option<u32>,
    ) -> DeltaTableWriter {
        try_make_endpoint(
            threads,
            table_uri,
            indexed,
            mode,
            continue_previous_state,
            max_retries,
        )
        .expect("failed to create endpoint")
    }

    pub(super) fn try_make_endpoint(
        threads: usize,
        table_uri: &str,
        indexed: bool,
        mode: DeltaTableWriteMode,
        continue_previous_state: bool,
        max_retries: Option<u32>,
    ) -> Result<DeltaTableWriter, crate::ControllerError> {
        let key_schema = if indexed { Some(key_relation()) } else { None };
        DeltaTableWriter::new(
            EndpointId::default(),
            "test_endpoint",
            &DeltaTableWriterConfig {
                variant_encoding: Default::default(),
                uri: table_uri.to_string(),
                mode,
                max_retries,
                threads: Some(threads),
                auto_compact: false,

                object_store_config: Default::default(),
                checkpoint_interval: None,
                log_retention_duration: None,
                update_mode: Default::default(),
                lookup_chunk_size: feldera_types::size::ConfigSize::from_mib(1),
                max_concurrent_probes: 4,
                enable_expired_log_cleanup: None,
            },
            &key_schema,
            &value_relation(),
            Weak::new(),
            CancellationToken::new(),
            continue_previous_state,
            indexed,
            true,
            None,
            Default::default(),
        )
    }

    pub(super) fn make_merge_endpoint(
        table_uri: &str,
        mode: DeltaTableWriteMode,
    ) -> DeltaTableWriter {
        make_merge_endpoint_ex(table_uri, mode, 1 << 20, 0, key_relation())
    }

    fn make_merge_endpoint_ex(
        table_uri: &str,
        mode: DeltaTableWriteMode,
        lookup_chunk_bytes: usize,
        max_retries: u32,
        key_schema: Relation,
    ) -> DeltaTableWriter {
        DeltaTableWriter::new(
            EndpointId::default(),
            "test_merge_endpoint",
            &DeltaTableWriterConfig {
                uri: table_uri.to_string(),
                mode,
                variant_encoding: DeltaVariantEncoding::default(),
                update_mode: DeltaTableUpdateMode::Merge,
                max_retries: Some(max_retries),
                threads: Some(1),
                auto_compact: false,

                object_store_config: Default::default(),
                checkpoint_interval: None,
                log_retention_duration: None,
                lookup_chunk_size: feldera_types::size::ConfigSize::from_bytes(
                    lookup_chunk_bytes as u64,
                ),
                max_concurrent_probes: 4,
                enable_expired_log_cleanup: None,
            },
            &Some(key_schema),
            &value_relation(),
            Weak::new(),
            CancellationToken::new(),
            false,
            true,
            true,
            None,
            Default::default(),
        )
        .expect("failed to create merge endpoint")
    }

    /// A follower shows its failed step until the leader accepts a later one, also one with no
    /// rows: the leader keeps the error in its own health until it commits.
    #[test]
    fn a_follower_shows_a_failed_step_until_the_leader_accepts_one() {
        use crate::controller::{
            output_leader::{OutputPart, OutputPartRole},
            peer_client::{PeerClient, tests::status_server},
        };

        // The leader fails step 1 and accepts every later step.
        let (url, _) = TOKIO.block_on(status_server(vec![409]));
        let dir = TempDir::new().unwrap();
        let uri = dir.path().join("table");
        let uri = uri.to_str().unwrap();
        let mut follower = DeltaTableWriter::new(
            EndpointId::default(),
            "test_endpoint",
            &serde_json::from_value(json!({"uri": uri, "mode": "append"})).unwrap(),
            &None,
            &value_relation(),
            Weak::new(),
            CancellationToken::new(),
            false,
            false,
            false,
            Some(OutputPart {
                endpoint: "test_endpoint".into(),
                host: 0,
                leader_host: 1,
                role: OutputPartRole::Follower(PeerClient::new(&vec![url; 2], None, None).unwrap()),
            }),
            Arc::default(),
        )
        .unwrap();

        follower.consumer().steps_processed(1);
        // The lost step is an error, not a change of health.
        assert_loss_not_in_health(&follower);

        follower.consumer().steps_processed(2);
        assert_eq!(last_health(&follower), Ok(()));
    }

    /// A part of a distributed connector that is not the leader initializes at once, although
    /// the table does not exist yet, because its leader may not be running yet.  It opens the
    /// table once the leader has created it.
    #[test]
    fn follower_part_opens_the_table_after_initialization() {
        use crate::controller::{
            output_leader::{OutputPart, OutputPartRole},
            peer_client::PeerClient,
        };

        let dir = TempDir::new().unwrap();
        let uri = dir.path().join("table");
        let uri = uri.to_str().unwrap();
        let part = OutputPart {
            endpoint: "test_endpoint".into(),
            host: 0,
            leader_host: 1,
            role: OutputPartRole::Follower(
                PeerClient::new(&vec!["http://127.0.0.1:1/".to_string(); 2], None, None).unwrap(),
            ),
        };
        let mut follower = DeltaTableWriter::new(
            EndpointId::default(),
            "test_endpoint",
            &DeltaTableWriterConfig {
                uri: uri.to_string(),
                ..serde_json::from_value(json!({"uri": uri, "mode": "append"})).unwrap()
            },
            &None,
            &value_relation(),
            Weak::new(),
            CancellationToken::new(),
            false,
            false,
            false,
            Some(part),
            Default::default(),
        )
        .expect("the follower should initialize without the table");
        assert!(follower.task.unopened);

        // The leader creates the table.
        make_endpoint(1, uri, false);
        TOKIO.block_on(follower.task.open_leaders_table()).unwrap();
        assert!(!follower.task.unopened);
        assert_eq!(follower.task.delta_table.version(), Some(0));
    }

    /// A part that fails to write some of its output for a step makes the leader commit none of
    /// the step, although the part wrote its other batches and the other part wrote its share.
    /// A reader then sees all of a transaction's output or none of it, as with one host.
    #[engine_test]
    pub fn a_failed_part_commits_none_of_the_step(engine: &dyn ConnectorTestEngine) {
        use crate::controller::output_leader::{CommitLeader, OutputPart, OutputPartRole};
        use feldera_types::adapter_stats::ConnectorHealthStatus;

        let dir = TempDir::new().unwrap();
        let uri = dir.path().join("table");
        let uri = uri.to_str().unwrap();
        let leader = Arc::new(CommitLeader::new(2, 0).with_wait_warning(Duration::from_millis(1)));
        let redactor = Arc::new(feldera_types::secret_redaction::SecretRedactor::new());
        let reference = "${secret:kubernetes:delta_table/path}";
        redactor.register(reference, uri);
        let mut endpoint = DeltaTableWriter::new(
            EndpointId::default(),
            "test_endpoint",
            &serde_json::from_value(json!({"uri": uri, "mode": "append", "max_retries": 0}))
                .unwrap(),
            &None,
            &value_relation(),
            Weak::new(),
            CancellationToken::new(),
            false,
            false,
            false,
            Some(OutputPart {
                endpoint: "test_endpoint".into(),
                host: 0,
                leader_host: 0,
                role: OutputPartRole::Leader(leader.clone()),
            }),
            redactor,
        )
        .unwrap();
        let version = endpoint.task.delta_table.version().unwrap();
        let records = make_records(8);
        let follower_reports = |step| {
            let leader = leader.clone();
            std::thread::spawn(move || TOKIO.block_on(leader.report(1, step, Ok(json!([])))))
        };

        // In step 1, this part fails to write one batch, because its store refuses every file,
        // and then writes another.
        let follower = follower_reports(1);
        let not_a_directory = dir.path().join("not_a_directory");
        std::fs::write(&not_a_directory, b"").unwrap();
        let store = std::mem::replace(
            &mut endpoint.object_store,
            Arc::new(
                deltalake::logstore::object_store::local::LocalFileSystem::new_with_prefix(
                    &not_a_directory,
                )
                .unwrap(),
            ),
        );
        encode_failing_batch(
            &mut endpoint,
            &build_non_indexed_batch(engine, &records[0..4], 1),
        );
        endpoint.object_store = store;
        encode_batch(
            &mut endpoint,
            &build_non_indexed_batch(engine, &records[4..8], 1),
        );
        endpoint.consumer().steps_processed(1);
        assert!(follower.join().unwrap().is_err());
        assert_eq!(endpoint.task.delta_table.version(), Some(version));
        // The lost step is an error, not a change of health.
        assert_loss_not_in_health(&endpoint);

        // Step 2 has no output on either part, so it commits nothing.  The leader reports its
        // wait for the other part, which reports once the wait shows.
        let inner = endpoint.inner.clone();
        let follower = {
            let leader = leader.clone();
            std::thread::spawn(move || {
                let mut waiting = None;
                let _ = wait("the health status that names the wait", || {
                    let health = inner.health_log.lock().unwrap().last().cloned();
                    let waited = health.as_ref().is_some_and(|health| {
                        health
                            .description
                            .as_deref()
                            .is_some_and(|d| d.contains("waited"))
                    });
                    waiting = health.filter(|_| waited);
                    waited
                });
                // Reports also without a wait, so that the leader does not wait forever.
                let report = TOKIO.block_on(leader.report(1, 2, Ok(json!([]))));
                (waiting, report)
            })
        };
        endpoint.consumer().steps_processed(2);
        let (waiting, report) = follower.join().unwrap();
        assert_eq!(report, Ok(()));
        // A short wait is healthy; see `a_long_step_is_healthy_until_the_wait_gets_long`.
        let waiting = waiting.expect("the leader did not report its wait");
        assert!(
            matches!(waiting.status, ConnectorHealthStatus::Healthy),
            "{waiting:?}"
        );
        assert_loss_not_in_health(&endpoint);

        // Step 3 succeeds on both parts, so it commits.
        let follower = follower_reports(3);
        encode_batch(
            &mut endpoint,
            &build_non_indexed_batch(engine, &records[4..8], 1),
        );
        endpoint.consumer().steps_processed(3);
        assert_eq!(follower.join().unwrap(), Ok(()));
        assert_eq!(endpoint.task.delta_table.version(), Some(version + 1));
        assert_eq!(last_health(&endpoint), Ok(()));

        // The follower receives the leader's error when its payload contains an invalid action.
        let payload = json!([uri]);
        let follower = std::thread::spawn(move || TOKIO.block_on(leader.report(1, 4, Ok(payload))));
        endpoint.consumer().steps_processed(4);
        let error = follower.join().unwrap().unwrap_err();
        assert!(error.contains(reference), "{error}");
        assert!(!error.contains(uri), "{error}");
    }

    /// A leader that waits for the other parts to report a large step reports the wait, but the
    /// connector stays healthy until the wait gets long.
    #[test]
    fn a_long_step_is_healthy_until_the_wait_gets_long() {
        use feldera_types::adapter_stats::{ConnectorHealth, ConnectorHealthStatus};

        let healthy = |waited| {
            matches!(
                super::waiting_health(&ConnectorHealth::healthy(), waited, 4, &[1]).status,
                ConnectorHealthStatus::Healthy
            )
        };
        assert!(healthy(Duration::from_secs(60)));
        assert!(healthy(Duration::from_secs(9 * 60)));
        assert!(!healthy(Duration::from_secs(10 * 60)));
        assert!(
            super::waiting_health(
                &ConnectorHealth::healthy(),
                Duration::from_secs(60),
                4,
                &[1]
            )
            .description
            .unwrap()
            .contains("step 4")
        );
    }

    /// An unhealthy connector stays unhealthy while its leader waits, with its own error first.
    #[test]
    fn a_wait_keeps_an_unhealthy_connector_unhealthy() {
        use feldera_types::adapter_stats::{ConnectorHealth, ConnectorHealthStatus};

        let health = super::waiting_health(
            &ConnectorHealth::unhealthy("a checkpoint is owed"),
            Duration::from_secs(60),
            4,
            &[1],
        );
        assert!(
            matches!(health.status, ConnectorHealthStatus::Unhealthy),
            "{health:?}"
        );
        let description = health.description.unwrap();
        assert!(
            description.starts_with("a checkpoint is owed; waited 60s"),
            "{description}"
        );
    }

    /// Only merge mode caps part uploads. A shared cap halved cdc throughput against a store
    /// with 150 ms part latency, so cdc keeps main's per-file concurrency.
    #[test]
    fn only_merge_mode_caps_part_uploads() {
        let dir = TempDir::new().unwrap();
        let cdc = make_endpoint(4, dir.path().to_str().unwrap(), true);
        assert!(!cdc.object_store.to_string().starts_with("BoundedUpload"));

        let dir = TempDir::new().unwrap();
        let merge = make_merge_endpoint(dir.path().to_str().unwrap(), DeltaTableWriteMode::Append);
        assert!(merge.object_store.to_string().starts_with("BoundedUpload"));
    }

    /// Rows the table currently holds, as any reader would see them.
    ///
    /// Through DataFusion, so deletion vectors are applied. Reading the parquet files directly
    /// as the cdc tests do would show every superseded row still present.
    fn read_merge_output(table_uri: &str) -> Updates {
        delta::table_rows(&value_relation(), table_uri).unwrap()
    }

    /// Assert the table holds exactly the model's rows.
    fn assert_matches_model(table_uri: &str, model: &BTreeMap<i64, Value>, step: &str) {
        let actual = read_merge_output(table_uri);
        let expected: Vec<Value> = model.values().cloned().collect();

        assert_eq!(
            actual.len(),
            expected.len(),
            "after {step}: table has {} row(s), the view has {}",
            actual.len(),
            expected.len()
        );
        assert_eq!(
            actual.zset().unwrap(),
            values_zset(&expected),
            "after {step}: table diverged from the view"
        );
    }

    /// A merge flush bigger than `TARGET_FILE_SIZE` must land in more than one Parquet file.
    ///
    /// Merge mode builds its own writer config, so it needs the target size cdc mode sets:
    /// without one, a flush writes a single object, which an object store rejects once the
    /// multipart upload passes 10000 parts.
    #[engine_test]
    pub fn merge_batch_larger_than_target_file_size_rolls_over(engine: &dyn ConnectorTestEngine) {
        const PAYLOAD_LEN: usize = 8 * 1024;
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();

        let target = super::TARGET_FILE_SIZE.get() as usize;
        let rows = (target * 5 / 4).div_ceil(PAYLOAD_LEN);
        let records: Vec<Value> = (0..rows)
            .map(|i| {
                let mut row = make_record(i);
                row["string"] = json!(incompressible_string(i as u64, PAYLOAD_LEN));
                row
            })
            .collect();

        let mut endpoint = make_merge_endpoint(&uri, DeltaTableWriteMode::Append);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records));

        let files = delta::parquet_files(Path::new(&uri));
        assert!(
            files.len() > 1,
            "{rows} rows of {PAYLOAD_LEN} bytes each exceed the {target} byte target \
         but landed in {} file(s)",
            files.len()
        );
        assert_eq!(read_merge_output(&uri).len(), rows);
    }

    /// Merge mode must leave the table equal to the view after every commit.
    ///
    /// Walks every transition a key can make -- absent to present, updated, deleted, deleted
    /// again, reinserted -- then mixes them in one batch, where a per-key branch that works in
    /// isolation tends to break.
    #[engine_test]
    pub fn merge_tracks_the_view(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint = make_merge_endpoint(uri, DeltaTableWriteMode::Append);
        let mut model: BTreeMap<i64, Value> = BTreeMap::new();

        let records = make_records(12);
        let updated: Vec<Value> = (100..112).map(make_record).collect();

        // An empty batch must not change the table.
        encode_batch(&mut endpoint, &build_insert_batch(engine, &[]));
        assert_matches_model(uri, &model, "an empty batch");

        // Inserts.
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[0..6]));
        for r in &records[0..6] {
            model.insert(bigint(r), r.clone());
        }
        assert_matches_model(uri, &model, "six inserts");

        // Updates: the old row is superseded, not duplicated. `updated[i]` carries the same
        // key as `records[i]` only if the key is the record index, so rebuild it here.
        let updates: Vec<(Value, Value)> = (0..3)
            .map(|i| {
                let mut new = updated[i].clone();
                new["bigint"] = records[i]["bigint"].clone();
                (records[i].clone(), new)
            })
            .collect();
        encode_batch(&mut endpoint, &build_upsert_batch(engine, &updates));
        for (_, new) in &updates {
            model.insert(bigint(new), new.clone());
        }
        assert_matches_model(uri, &model, "three updates");

        // Deletes.
        encode_batch(&mut endpoint, &build_delete_batch(engine, &records[4..6]));
        for r in &records[4..6] {
            model.remove(&bigint(r));
        }
        assert_matches_model(uri, &model, "two deletes");

        // Deleting a key the table does not hold is a no-op, not an error.
        encode_batch(&mut endpoint, &build_delete_batch(engine, &records[8..10]));
        assert_matches_model(uri, &model, "deleting absent keys");

        // Reinserting a deleted key must leave one live row, not two.
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[4..5]));
        model.insert(bigint(&records[4]), records[4].clone());
        assert_matches_model(uri, &model, "reinserting a deleted key");

        // One batch mixing all three operations.
        let mut mixed = Vec::new();
        let mut new_third = updated[3].clone();
        new_third["bigint"] = records[3]["bigint"].clone();
        mixed.push((records[3].clone(), new_third.clone()));
        encode_batch(&mut endpoint, &build_upsert_batch(engine, &mixed));
        model.insert(bigint(&new_third), new_third);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[6..8]));
        for r in &records[6..8] {
            model.insert(bigint(r), r.clone());
        }
        assert_matches_model(uri, &model, "a mixed batch");

        // Everything deleted: no live rows, and the table should hold no data files either.
        let live: Vec<Value> = model.values().cloned().collect();
        encode_batch(&mut endpoint, &build_delete_batch(engine, &live));
        model.clear();
        assert_matches_model(uri, &model, "deleting every row");
    }

    /// A connector that opens a table it did not fill must still supersede what is in it.
    ///
    /// The insert shortcut is only sound when the table started empty. Here a second connector
    /// opens a populated table and is fed an *insert* for a key already in it; the old row
    /// must be tombstoned anyway. This is also what a pipeline restart looks like.
    #[engine_test]
    pub fn merge_supersedes_a_row_left_by_an_earlier_run(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let records = make_records(4);

        {
            let mut first = make_merge_endpoint(uri, DeltaTableWriteMode::Append);
            encode_batch(&mut first, &build_insert_batch(engine, &records));
        }

        // A second connector on the same table sees data it did not write.
        let mut second = make_merge_endpoint(uri, DeltaTableWriteMode::Append);
        let mut replacement = make_record(500);
        replacement["bigint"] = records[1]["bigint"].clone();
        encode_batch(
            &mut second,
            &build_insert_batch(engine, &[replacement.clone()]),
        );

        let mut model: BTreeMap<i64, Value> =
            records.iter().map(|r| (bigint(r), r.clone())).collect();
        model.insert(bigint(&replacement), replacement);
        assert_matches_model(uri, &model, "an insert onto a row from an earlier run");
    }

    /// A key set larger than `lookup_chunk_size` is split into several lookup passes, and
    /// the result must not depend on how many.
    ///
    /// The budget below is small enough that a few keys cross it, so the flush runs the
    /// multi-pass path that a default-sized budget never reaches.
    #[engine_test]
    pub fn merge_is_unaffected_by_chunking(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let records = make_records(40);

        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1, 0, key_relation());
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records));

        // Update half the rows in one batch, so the removal side spans many chunks.
        let updates: Vec<(Value, Value)> = (0..20)
            .map(|i| {
                let mut new = make_record(1000 + i);
                new["bigint"] = records[i]["bigint"].clone();
                (records[i].clone(), new)
            })
            .collect();
        encode_batch(&mut endpoint, &build_upsert_batch(engine, &updates));

        let mut model: BTreeMap<i64, Value> =
            records.iter().map(|r| (bigint(r), r.clone())).collect();
        for (_, new) in &updates {
            model.insert(bigint(new), new.clone());
        }
        assert_matches_model(uri, &model, "20 updates across many lookup chunks");
    }

    /// Deletion vector objects at the table root.
    fn vector_files(table_uri: &str) -> Vec<String> {
        std::fs::read_dir(table_uri)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("deletion_vector_"))
            .collect()
    }

    /// Value of one of the connector's exported metrics.
    fn merge_metric(endpoint: &DeltaTableWriter, name: &str) -> f64 {
        use feldera_adapterlib::metrics::ConnectorMetrics;

        endpoint
            .merge_metrics
            .as_ref()
            .expect("not a merge-mode endpoint")
            .metrics()
            .into_iter()
            .find(|(n, ..)| *n == name)
            .unwrap_or_else(|| panic!("no metric named {name}"))
            .3
    }

    /// An insert-only flush onto a table that started empty must not read the table at all.
    /// That shortcut is what makes a bootstrap affordable.
    #[engine_test]
    pub fn merge_skips_the_lookup_for_inserts_into_an_empty_table(
        engine: &dyn ConnectorTestEngine,
    ) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint = make_merge_endpoint(uri, DeltaTableWriteMode::Append);

        encode_batch(
            &mut endpoint,
            &build_insert_batch(engine, &make_records(50)),
        );

        assert_eq!(
            merge_metric(
                &endpoint,
                "output_connector_delta_merge_rows_appended_total"
            ),
            50.0
        );
        assert_eq!(
            merge_metric(&endpoint, "output_connector_delta_merge_keys_probed_total"),
            0.0,
            "an insert-only flush onto an empty table looked rows up anyway"
        );
        assert_eq!(
            merge_metric(
                &endpoint,
                "output_connector_delta_merge_probe_files_scanned_total"
            ),
            0.0
        );
    }

    /// The lookup must skip files whose key range cannot hold any changed key, or the cost of
    /// a flush grows with the table rather than with the change.
    ///
    /// Five flushes leave five files with disjoint key ranges; a sixth updating two keys from
    /// one of them must open that file and skip the other four.
    #[engine_test]
    pub fn merge_prunes_files_outside_the_changed_key_range(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint = make_merge_endpoint(uri, DeltaTableWriteMode::Append);

        // Disjoint key ranges, one file each. `make_record(i)` keys on `i`.
        for range in 0..5 {
            let batch: Vec<Value> = (range * 100..range * 100 + 20).map(make_record).collect();
            encode_batch(&mut endpoint, &build_insert_batch(engine, &batch));
        }
        let scanned_before = merge_metric(
            &endpoint,
            "output_connector_delta_merge_probe_files_scanned_total",
        );

        // Update two keys that live in the third file only.
        let updates: Vec<(Value, Value)> = [205i64, 206]
            .iter()
            .map(|key| {
                let old = make_record(*key as usize);
                let mut new = make_record(9000 + *key as usize);
                new["bigint"] = json!(*key);
                (old, new)
            })
            .collect();
        encode_batch(&mut endpoint, &build_upsert_batch(engine, &updates));

        let scanned = merge_metric(
            &endpoint,
            "output_connector_delta_merge_probe_files_scanned_total",
        ) - scanned_before;
        let pruned = merge_metric(
            &endpoint,
            "output_connector_delta_merge_probe_files_pruned_total",
        );
        assert_eq!(scanned, 1.0, "opened {scanned} files, expected 1");
        assert_eq!(pruned, 4.0, "pruned {pruned} files, expected 4");

        // And the answer is still right, which is what makes the skipping meaningful.
        let mut model: BTreeMap<i64, Value> = BTreeMap::new();
        for range in 0..5 {
            for i in range * 100..range * 100 + 20 {
                let record = make_record(i);
                model.insert(bigint(&record), record);
            }
        }
        for (_, new) in &updates {
            model.insert(bigint(new), new.clone());
        }
        assert_matches_model(uri, &model, "an update confined to one file");
    }

    /// A flush must converge after a compaction replaced the files it was addressing.
    ///
    /// The one concurrency claim merge mode makes to administrators: OPTIMIZE is safe to run
    /// against a table a pipeline is writing. The commit conflicts and the flush redoes the
    /// lookup against the new files. Without the reload it would conflict for ever, so this
    /// fails rather than merely running slow.
    #[engine_test]
    pub fn merge_converges_after_a_concurrent_compaction(engine: &dyn ConnectorTestEngine) {
        use deltalake::open_table;
        use feldera_storage::tokio::TOKIO;

        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1 << 20, 2, key_relation());

        let records = make_records(8);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[0..4]));
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[4..8]));

        // Compact behind the endpoint's back. Its in-memory snapshot still names the two
        // files this replaces, which is exactly the state the retry has to recover from.
        let url = url::Url::from_file_path(uri).unwrap();
        let compacted = TOKIO.block_on(async move {
            let table = open_table(url).await.unwrap();
            table
                .optimize()
                .with_target_size(std::num::NonZeroU64::new(64 << 20).unwrap())
                .await
                .unwrap()
                .1
        });
        assert!(
            compacted.num_files_removed >= 2,
            "the fixture did not compact anything: {compacted:?}"
        );

        let updates: Vec<(Value, Value)> = (0..2)
            .map(|i| {
                let mut new = make_record(500 + i);
                new["bigint"] = records[i]["bigint"].clone();
                (records[i].clone(), new)
            })
            .collect();
        encode_batch(&mut endpoint, &build_upsert_batch(engine, &updates));

        let mut model: BTreeMap<i64, Value> =
            records.iter().map(|r| (bigint(r), r.clone())).collect();
        for (_, new) in &updates {
            model.insert(bigint(new), new.clone());
        }
        assert_matches_model(uri, &model, "an update after a concurrent compaction");
    }

    /// A merge flush whose checkpoint fails keeps its commit, reports the connector
    /// unhealthy, and reloads the table before the next flush.  The next flush writes the
    /// owed checkpoint, though none is due at its version, and the connector is healthy again.
    #[engine_test]
    pub fn merge_checkpoint_failure_is_reported(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint = make_merge_endpoint(uri, DeltaTableWriteMode::Append);

        // Make the next version the only one with a checkpoint due, and make it fail.
        let url = url::Url::from_file_path(uri).unwrap();
        let next = TOKIO.block_on(async move {
            let table = deltalake::open_table(url).await.unwrap();
            let next = table.version().unwrap() + 2;
            table
                .set_tbl_properties()
                .with_properties(std::collections::HashMap::from([(
                    "delta.checkpointInterval".to_string(),
                    (next + 1).to_string(),
                )]))
                .await
                .unwrap();
            next
        });
        endpoint.merge_reload = true;
        let log_dir = dir.path().join("_delta_log");
        std::fs::create_dir_all(log_dir.join(format!("{next:020}.checkpoint.parquet"))).unwrap();

        let records = make_records(20);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[..10]));
        assert_eq!(endpoint.task.delta_table.version(), Some(next));
        assert!(
            endpoint
                .task
                .checkpoint_owed
                .as_deref()
                .is_some_and(|m| m.contains("post-commit hook failed")),
            "{:?}",
            endpoint.task.checkpoint_owed
        );
        assert!(
            endpoint.merge_reload,
            "the next flush must reload the table"
        );

        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[10..]));
        assert_eq!(endpoint.task.checkpoint_owed, None);
        assert!(!endpoint.merge_reload);
        assert!(
            log_dir
                .join(format!("{:020}.checkpoint.parquet", next + 1))
                .is_file(),
            "the owed checkpoint was not written"
        );
    }

    /// Auto compaction must never make a flush lose its batch, here with `max_retries: 0`.
    #[engine_test]
    pub fn auto_compaction_never_races_a_flush(engine: &dyn ConnectorTestEngine) {
        use crate::integrated::delta_table::merge::compact::Compactor;
        use futures::StreamExt;

        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1 << 20, 0, key_relation());
        let records = make_records(20_000);
        for chunk in records.chunks(5_000) {
            encode_batch(&mut endpoint, &build_insert_batch(engine, chunk));
        }

        // The inserts are the large files; each update flush adds a small one.
        let url = url::Url::from_file_path(uri).unwrap();
        TOKIO.block_on(async move {
            let table = deltalake::open_table(url).await.unwrap();
            let smallest = table
                .snapshot()
                .unwrap()
                .log_data()
                .into_iter()
                .map(|f| f.size())
                .min()
                .unwrap();
            table
                .set_tbl_properties()
                .with_properties(std::collections::HashMap::from([(
                    deltalake::TableProperty::TargetFileSize
                        .as_ref()
                        .to_string(),
                    smallest.to_string(),
                )]))
                .await
                .unwrap();
        });
        // A property change is a metadata change the next flush must read first.
        endpoint.merge_reload = true;
        let mut config = endpoint.inner.config.clone();
        config.auto_compact = true;
        endpoint.compactor = Compactor::new(
            &config,
            "test_merge_endpoint",
            endpoint.merge_metrics.clone().unwrap(),
        );

        let mut model: BTreeMap<i64, Value> =
            records.iter().map(|r| (bigint(r), r.clone())).collect();
        let mut seed: u64 = 42;
        for round in 0..24 {
            // Keys from the whole table, a fixed sequence, so a flush changes rows in the small
            // files compaction packs, as real updates do.
            let mut keys = std::collections::BTreeSet::new();
            while keys.len() < 500 {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                keys.insert((seed >> 33) as usize % records.len());
            }
            let updates: Vec<(Value, Value)> = keys
                .into_iter()
                .enumerate()
                .map(|(i, k)| {
                    let old = model[&bigint(&records[k])].clone();
                    let mut new = make_record(100_000 + round * 500 + i);
                    new["bigint"] = old["bigint"].clone();
                    (old, new)
                })
                .collect();
            // `encode_batch` unwraps: with no retries, a lost race fails here.
            encode_batch(&mut endpoint, &build_upsert_batch(engine, &updates));
            for (_, new) in updates {
                model.insert(bigint(&new), new);
            }
        }
        endpoint.compactor.as_mut().unwrap().wait_for_step();

        let url = url::Url::from_file_path(uri).unwrap();
        let optimizes = TOKIO.block_on(async move {
            let table = deltalake::open_table(url).await.unwrap();
            table
                .history(None)
                .filter(|c| {
                    std::future::ready(
                        c.as_ref()
                            .is_ok_and(|c| c.operation.as_deref() == Some("OPTIMIZE")),
                    )
                })
                .count()
                .await
        });
        assert!(
            optimizes > 0,
            "no compaction committed: it lost to the flushes, or never ran"
        );
        assert_matches_model(uri, &model, "flushes with auto compaction");
    }

    /// A batch is acknowledged before its step ends, and the next flush commits after the step.
    #[engine_test]
    pub fn the_next_flush_waits_for_the_compaction_step(engine: &dyn ConnectorTestEngine) {
        use crate::integrated::delta_table::merge::compact::Compactor;
        use crate::integrated::delta_table::merge::test::{FlakyStore, table_over};
        use feldera_adapterlib::metrics::ConnectorMetrics;
        use futures::StreamExt;

        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let mut endpoint = make_merge_endpoint_ex(
            &uri,
            DeltaTableWriteMode::Append,
            1 << 20,
            0,
            key_relation(),
        );
        let records = make_records(40);
        for chunk in records[..30].chunks(10) {
            encode_batch(&mut endpoint, &build_insert_batch(engine, chunk));
        }

        // Each file is a third of the target, so with the next one they fill it and the next
        // commit starts a pack.
        let store = FlakyStore::new(0, 0);
        endpoint.task.delta_table = TOKIO.block_on(async {
            let table = table_over(store.clone(), &dir).await;
            let size: i64 = table
                .snapshot()
                .unwrap()
                .log_data()
                .into_iter()
                .map(|f| f.size())
                .sum();
            table
                .set_tbl_properties()
                .with_properties(std::collections::HashMap::from([(
                    deltalake::TableProperty::TargetFileSize
                        .as_ref()
                        .to_string(),
                    size.to_string(),
                )]))
                .await
                .unwrap()
        });
        let mut config = endpoint.inner.config.clone();
        config.auto_compact = true;
        endpoint.compactor = Compactor::new(
            &config,
            "test_merge_endpoint",
            endpoint.merge_metrics.clone().unwrap(),
        );

        store.hang_data_reads();
        // The engine stays on this thread, so each batch is built before its flush starts.
        let flush = |mut endpoint: DeltaTableWriter, records: &[Value]| {
            let batch = build_insert_batch(engine, records);
            let (returned, endpoint_back) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                encode_batch(&mut endpoint, &batch);
                returned.send(endpoint).unwrap();
            });
            endpoint_back
        };
        let endpoint = recv(
            "the batch that started the compaction step",
            &flush(endpoint, &records[30..35]),
        );
        wait("a compaction step to start", || store.hung_reads() > 0).unwrap();

        let step_awaited = endpoint.compactor.as_ref().unwrap().step_awaited.clone();
        let endpoint_back = flush(endpoint, &records[35..]);
        wait("the flush to wait for the compaction step", || {
            step_awaited.load(Ordering::Relaxed)
        })
        .unwrap();
        store.release_data_reads();
        let mut endpoint = recv("the flush after the compaction step", &endpoint_back);
        endpoint.compactor.as_mut().unwrap().wait_for_step();

        let url = url::Url::from_file_path(&uri).unwrap();
        let operations: Vec<String> = TOKIO.block_on(async move {
            let table = deltalake::open_table(url).await.unwrap();
            let mut history: Vec<_> = table.history(None).collect().await;
            // Oldest first.
            history.reverse();
            history
                .into_iter()
                .map(|c| c.unwrap().operation.unwrap_or_default())
                .collect()
        });
        let first_pack = operations.iter().position(|op| op == "OPTIMIZE");
        let last_flush = operations.iter().rposition(|op| op != "OPTIMIZE");
        assert!(
            first_pack.is_some_and(|pack| Some(pack) < last_flush),
            "the flush committed before the step it had to wait for: {operations:?}"
        );
        let waited = endpoint
            .merge_metrics
            .as_ref()
            .unwrap()
            .metrics()
            .into_iter()
            .find(|(name, ..)| {
                *name == "output_connector_delta_merge_compaction_wait_microseconds_total"
            })
            .unwrap()
            .3;
        assert!(waited > 0.0, "the wait was not recorded");
        let model: BTreeMap<i64, Value> = records.iter().map(|r| (bigint(r), r.clone())).collect();
        assert_matches_model(&uri, &model, "a flush after a compaction step");
    }

    /// A duplicate key must be reported once per batch, not once per attempt.
    ///
    /// The retry walks the same batch, so a conflicting commit would otherwise repeat every
    /// violation on every attempt -- without a `max_retries` limit, for ever.
    #[engine_test]
    pub fn a_uniqueness_violation_is_reported_once_across_retries(
        engine: &dyn ConnectorTestEngine,
    ) {
        use deltalake::open_table;
        use feldera_storage::tokio::TOKIO;

        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        // One retry allowed, so a conflict produces exactly two attempts.
        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1 << 20, 1, key_relation());

        let records = make_records(8);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[0..4]));
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[4..8]));

        // Compact behind the endpoint's back so its next commit conflicts and retries.
        let url = url::Url::from_file_path(uri).unwrap();
        TOKIO.block_on(async move {
            let table = open_table(url).await.unwrap();
            table
                .optimize()
                .with_target_size(std::num::NonZeroU64::new(64 << 20).unwrap())
                .await
                .unwrap();
        });

        // One real update (to force the conflicting commit) plus one key inserted twice.
        let mut new = make_record(500);
        new["bigint"] = records[0]["bigint"].clone();
        let batch = keyed_batch(
            engine,
            "bigint",
            vec![
                (records[0].clone(), -1),
                (new.clone(), 1),
                (records[5].clone(), 2),
            ],
        );

        encode_batch(&mut endpoint, &batch);
        assert_eq!(
            endpoint.merge_violations, 1,
            "the retry reported the same duplicate key again"
        );
    }

    /// A failed commit must leave its deletion vector object alone.
    ///
    /// An error can also mean the commit landed and only its response was lost, in which case
    /// the object is one the live version references and deleting it breaks every reader.
    /// Forced here with a conflict, the one commit failure a test can produce on demand.
    #[engine_test]
    pub fn a_failed_commit_keeps_its_deletion_vector_file(engine: &dyn ConnectorTestEngine) {
        use deltalake::open_table;
        use feldera_storage::tokio::TOKIO;

        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        // No retries, so the conflicting attempt is the last one.
        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1 << 20, 0, key_relation());

        let records = make_records(8);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[0..4]));
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[4..8]));

        // Compact behind the endpoint's back so its next commit conflicts.
        let url = url::Url::from_file_path(uri).unwrap();
        TOKIO.block_on(async move {
            let table = open_table(url).await.unwrap();
            table
                .optimize()
                .with_target_size(std::num::NonZeroU64::new(64 << 20).unwrap())
                .await
                .unwrap();
        });

        let mut new = make_record(500);
        new["bigint"] = records[0]["bigint"].clone();
        let batch = build_upsert_batch(engine, &[(records[0].clone(), new)]);
        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        assert!(
            endpoint.encode(batch).is_err(),
            "the fixture did not produce a conflicting commit"
        );

        assert_eq!(
            vector_files(uri).len(),
            1,
            "the failed commit deleted its deletion vector file"
        );
    }

    /// A retry must not append rows that a failed attempt already committed.
    ///
    /// The commit lands, but reading the log afterwards fails, so the attempt reports an error.
    /// The reload before the retry fails too. A retry on the old snapshot would miss the
    /// committed rows and append every one of them again.
    #[engine_test]
    pub fn a_retry_after_a_commit_that_landed_does_not_duplicate(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint = make_merge_endpoint_ex(
            uri,
            DeltaTableWriteMode::Append,
            1 << 20,
            10,
            key_relation(),
        );
        let records = make_records(8);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[0..4]));

        let store = Arc::new(LogOutageStore::new(1, None));
        reopen_over(&mut endpoint, uri, store.clone());

        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[4..8]));
        assert!(
            store.injected.load(Ordering::Relaxed) >= OUTAGE_READS,
            "the store did not fail the reads after the commit"
        );
        let model: BTreeMap<i64, Value> = records.iter().map(|r| (bigint(r), r.clone())).collect();
        assert_matches_model(uri, &model, "a retry after a commit that landed");
    }

    /// Endpoint whose table reads and writes its log through `store`.
    fn reopen_over(endpoint: &mut DeltaTableWriter, uri: &str, store: Arc<LogOutageStore>) {
        use feldera_storage::tokio::TOKIO;
        let url = deltalake::table::builder::ensure_table_uri(uri).unwrap();
        endpoint.task.delta_table = TOKIO.block_on(async {
            deltalake::DeltaTableBuilder::from_url(url.clone())
                .unwrap()
                .with_storage_backend(store, url)
                .load()
                .await
                .unwrap()
        });
    }

    /// Hand `batch` to the endpoint, expecting the encoder to fail it.
    fn encode_failing_batch(endpoint: &mut DeltaTableWriter, batch: &Arc<dyn SerBatchReader>) {
        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        assert!(
            endpoint.encode(batch.clone()).is_err(),
            "the fixture did not fail the batch"
        );
        endpoint.consumer().batch_end();
    }

    /// The batch after a commit whose reload failed must see what that commit wrote.
    ///
    /// The commit landed, but reading the log afterwards failed. The batch still succeeds, as
    /// its commit is in the table, and leaves the table to reload. An update of a key it
    /// inserted must find that row, not add a second one.
    #[engine_test]
    pub fn a_batch_after_a_commit_whose_reload_failed_does_not_duplicate(
        engine: &dyn ConnectorTestEngine,
    ) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1 << 20, 0, key_relation());
        let records = make_records(8);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[0..4]));

        let store = Arc::new(LogOutageStore::new(1, None));
        reopen_over(&mut endpoint, uri, store.clone());
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[4..8]));
        assert!(
            store.injected.load(Ordering::Relaxed) > 0,
            "the store did not fail the reads after the commit"
        );
        assert!(
            endpoint.merge_reload,
            "the next flush must reload the table"
        );
        store.failures_left.store(0, Ordering::Relaxed);

        let mut new = make_record(500);
        new["bigint"] = records[5]["bigint"].clone();
        encode_batch(
            &mut endpoint,
            &build_upsert_batch(engine, &[(records[5].clone(), new.clone())]),
        );

        let mut model: BTreeMap<i64, Value> =
            records.iter().map(|r| (bigint(r), r.clone())).collect();
        model.insert(bigint(&new), new);
        assert_matches_model(uri, &model, "an update after a failed batch that committed");
    }

    /// A dropped delete leaves its row live, so a later insert of that key must find it.
    ///
    /// The table started empty, so inserts skip the lookup. The delete conflicts with a
    /// compaction and no retry is allowed, which drops the batch.
    #[engine_test]
    pub fn the_insert_shortcut_does_not_survive_a_dropped_batch(engine: &dyn ConnectorTestEngine) {
        use deltalake::open_table;
        use feldera_storage::tokio::TOKIO;

        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1 << 20, 0, key_relation());
        let records = make_records(8);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[0..4]));
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[4..8]));

        let url = url::Url::from_file_path(uri).unwrap();
        TOKIO.block_on(async move {
            open_table(url)
                .await
                .unwrap()
                .optimize()
                .with_target_size(std::num::NonZeroU64::new(64 << 20).unwrap())
                .await
                .unwrap();
        });
        encode_failing_batch(&mut endpoint, &build_delete_batch(engine, &records[0..1]));

        let mut new = make_record(500);
        new["bigint"] = records[0]["bigint"].clone();
        encode_batch(
            &mut endpoint,
            &build_insert_batch(engine, std::slice::from_ref(&new)),
        );

        let rows = read_merge_output(uri);
        assert_eq!(
            bigints(&rows)
                .into_iter()
                .filter(|key| *key == bigint(&new))
                .count(),
            1,
            "the key has two live rows: {rows:?}"
        );
    }

    /// A key skipped for a uniqueness violation keeps its old row, so a later insert of that
    /// key must find it.
    #[engine_test]
    pub fn the_insert_shortcut_does_not_survive_a_skipped_key(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1 << 20, 0, key_relation());
        let old = make_record(0);
        encode_batch(
            &mut endpoint,
            &build_insert_batch(engine, std::slice::from_ref(&old)),
        );

        let with_key = |i: usize| {
            let mut record = make_record(i);
            record["bigint"] = old["bigint"].clone();
            record
        };
        let batch = |rows: Vec<(Value, i64)>| keyed_batch(engine, "bigint", rows);
        // Two new values for one key, then both gone: each step is a violation the connector
        // skips, so the table keeps `old`.
        encode_batch(
            &mut endpoint,
            &batch(vec![(old.clone(), -1), (with_key(1), 1), (with_key(2), 1)]),
        );
        encode_batch(
            &mut endpoint,
            &batch(vec![(with_key(1), -1), (with_key(2), -1)]),
        );
        assert_eq!(endpoint.merge_violations, 2);

        let new = with_key(3);
        encode_batch(&mut endpoint, &batch(vec![(new.clone(), 1)]));

        let rows = read_merge_output(uri);
        assert_eq!(
            rows.zset().unwrap(),
            values_zset(&[new]),
            "the skipped key's old row is still live"
        );
    }

    /// OPTIMIZE must drop the rows the connector's vectors mark deleted, not resurrect them.
    ///
    /// We tell administrators to run OPTIMIZE, and a compaction that rewrote a file while
    /// ignoring its vector would bring every superseded row back. Nothing in the connector
    /// could detect that afterwards.
    #[engine_test]
    pub fn compaction_drops_the_rows_a_vector_marks_deleted(engine: &dyn ConnectorTestEngine) {
        use deltalake::open_table;
        use feldera_storage::tokio::TOKIO;

        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint = make_merge_endpoint(uri, DeltaTableWriteMode::Append);

        // Five rows in one file, then supersede two of them. Superseding a strict subset is
        // what leaves a vector behind: superseding all five would drop the file whole.
        let records = make_records(5);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records));

        let updates: Vec<(Value, Value)> = (0..2)
            .map(|i| {
                let mut new = make_record(900 + i);
                new["bigint"] = records[i]["bigint"].clone();
                (records[i].clone(), new)
            })
            .collect();
        encode_batch(&mut endpoint, &build_upsert_batch(engine, &updates));

        let mut model: BTreeMap<i64, Value> =
            records.iter().map(|r| (bigint(r), r.clone())).collect();
        for (_, new) in &updates {
            model.insert(bigint(new), new.clone());
        }
        assert_matches_model(uri, &model, "before compaction");

        // Without this the test would pass on a table that has no vector to respect.
        assert_eq!(
            vector_files(uri).len(),
            1,
            "the fixture wrote no deletion vector"
        );

        let url = url::Url::from_file_path(uri).unwrap();
        let compacted = TOKIO.block_on(async move {
            let table = open_table(url).await.unwrap();
            table
                .optimize()
                .with_target_size(std::num::NonZeroU64::new(64 << 20).unwrap())
                .await
                .unwrap()
                .1
        });
        assert!(
            compacted.num_files_removed >= 2,
            "the fixture did not compact anything: {compacted:?}"
        );

        assert_matches_model(uri, &model, "after compaction");
    }

    /// Reclaiming storage must rewrite every column type unchanged.
    ///
    /// The rewrite reads the live rows back through DataFusion and casts them to the table's
    /// schema, so a lossy cast would alter values with no row missing for its count check
    /// to notice. [`value_relation`] holds every type the connector writes.
    #[engine_test]
    pub fn reclaim_rewrites_every_column_type_unchanged(engine: &dyn ConnectorTestEngine) {
        use crate::integrated::delta_table::merge::rewrite::reclaim_superseded_rows;
        use deltalake::open_table;
        use feldera_storage::tokio::TOKIO;

        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint = make_merge_endpoint(uri, DeltaTableWriteMode::Append);

        // Supersede three of five rows: past the half that makes a file worth rewriting.
        let records = make_records(5);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records));
        let updates: Vec<(Value, Value)> = (0..3)
            .map(|i| {
                let mut new = make_record(900 + i);
                new["bigint"] = records[i]["bigint"].clone();
                (records[i].clone(), new)
            })
            .collect();
        encode_batch(&mut endpoint, &build_upsert_batch(engine, &updates));

        let mut model: BTreeMap<i64, Value> =
            records.iter().map(|r| (bigint(r), r.clone())).collect();
        for (_, new) in &updates {
            model.insert(bigint(new), new.clone());
        }

        let url = url::Url::from_file_path(uri).unwrap();
        let reclaimed = TOKIO.block_on(async move {
            let mut table = open_table(url).await.unwrap();
            reclaim_superseded_rows(&mut table, usize::MAX)
                .await
                .unwrap()
        });
        assert_eq!(
            reclaimed.files_rewritten, 1,
            "the fixture left nothing to reclaim"
        );
        assert_matches_model(uri, &model, "reclaiming the superseded rows");
    }

    /// No data file is ever rewritten, which is the point of the design. A file may leave the
    /// table once every row in it is tombstoned, but no file's contents move to a new path.
    #[engine_test]
    pub fn merge_never_rewrites_a_data_file(engine: &dyn ConnectorTestEngine) {
        use deltalake::open_table;
        use feldera_storage::tokio::TOKIO;

        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint = make_merge_endpoint(uri, DeltaTableWriteMode::Append);
        let records = make_records(8);

        let paths = |uri: &str| -> Vec<String> {
            let url = url::Url::from_file_path(uri).unwrap();
            TOKIO.block_on(async move {
                let table = open_table(url).await.unwrap();
                let mut paths: Vec<String> = table
                    .snapshot()
                    .unwrap()
                    .log_data()
                    .into_iter()
                    .map(|f| f.path().to_string())
                    .collect();
                paths.sort();
                paths
            })
        };

        encode_batch(&mut endpoint, &build_insert_batch(engine, &records[0..4]));
        let after_insert = paths(uri);
        assert_eq!(after_insert.len(), 1);

        // Update every row in that file. Its path must survive, carrying a vector.
        let updates: Vec<(Value, Value)> = (0..3)
            .map(|i| {
                let mut new = make_record(200 + i);
                new["bigint"] = records[i]["bigint"].clone();
                (records[i].clone(), new)
            })
            .collect();
        encode_batch(&mut endpoint, &build_upsert_batch(engine, &updates));

        let after_update = paths(uri);
        assert!(
            after_update.contains(&after_insert[0]),
            "the original data file was rewritten: {after_insert:?} -> {after_update:?}"
        );
    }

    /// A key relation naming one column of the test schema.
    ///
    /// The column type comes from the view, so the test cannot drift from what the view
    /// actually declares.
    pub fn key_relation_on(column: &str) -> Relation {
        let field = value_relation()
            .fields
            .into_iter()
            .find(|f| f.name.name() == column)
            .unwrap_or_else(|| panic!("no column '{column}' in the test schema"));
        Relation {
            name: SqlIdentifier::new(format!("delta_output_key_{column}"), false),
            fields: vec![field],
            materialized: false,
            properties: BTreeMap::new(),
            primary_key: None,
        }
    }

    /// One batch of `(row, weight)` pairs, keyed on `column`.
    fn keyed_batch(
        engine: &dyn ConnectorTestEngine,
        column: &str,
        rows: Vec<(Value, i64)>,
    ) -> Arc<dyn SerBatchReader> {
        let updates = weighted_updates(rows);
        engine
            .indexed_output_batch(
                &key_relation_on(column),
                &value_relation(),
                updates.rows(),
                updates.weights(),
            )
            .unwrap()
    }

    /// One batch of `row` with weight 1, keyed on `column`, with the values exactly as `row` holds
    /// them: unlike [`keyed_batch`], it keeps the sign of a zero.
    fn exact_keyed_batch(
        engine: &dyn ConnectorTestEngine,
        column: &str,
        row: &Value,
    ) -> Arc<dyn SerBatchReader> {
        let relation = value_relation();
        let row = read::arrow_form(&relation, row.clone())
            .unwrap()
            .to_string();
        let rows = ReaderBuilder::new(published_schema(&relation))
            .with_strict_mode(true)
            .build(row.as_bytes())
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        engine
            .indexed_output_batch(&key_relation_on(column), &relation, &rows, &[1])
            .unwrap()
    }

    /// Returns the values of the DOUBLE column `column` in the Delta table at `table_uri`, exactly
    /// as the table holds them.
    fn table_doubles(table_uri: &str, column: &str) -> Vec<f64> {
        delta::table_batches(table_uri)
            .unwrap()
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name(column)
                    .unwrap()
                    .as_primitive::<Float64Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    /// Assert the table holds exactly `expected`, as a reader applying deletion vectors sees it.
    fn assert_table_rows(table_uri: &str, expected: &[Value], step: &str) {
        let actual = read_merge_output(table_uri);
        assert_eq!(
            actual.len(),
            expected.len(),
            "after {step}: table has {} row(s), the view has {}",
            actual.len(),
            expected.len()
        );
        assert_eq!(
            actual.zset().unwrap(),
            values_zset(expected),
            "after {step}: table diverged from the view"
        );
    }

    /// Drive one key type through insert, update and delete, and check that the table still
    /// equals the view.
    ///
    /// An update copies the key column from the old row to the new one, which is what makes it
    /// an update instead of a second insert.
    fn merge_key_type_case(engine: &dyn ConnectorTestEngine, column: &str) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint = make_merge_endpoint_ex(
            uri,
            DeltaTableWriteMode::Append,
            1 << 20,
            0,
            key_relation_on(column),
        );

        // Small indices keep every column of `make_record` distinct, so whichever column
        // the test keys on is unique across the batch.
        let records = make_records(12);
        encode_batch(
            &mut endpoint,
            &keyed_batch(
                engine,
                column,
                records.iter().map(|r| (r.clone(), 1i64)).collect(),
            ),
        );
        assert_table_rows(uri, &records, &format!("12 inserts keyed on '{column}'"));

        // Update the first four: same key, every other column different. A connector that
        // did not find the old rows would leave 16 rows here instead of 12.
        let updates: Vec<(Value, Value)> = (0..4)
            .map(|i| {
                let mut new = make_record(500 + i);
                new[column] = records[i][column].clone();
                (records[i].clone(), new)
            })
            .collect();
        let mut rows = Vec::new();
        for (old, new) in &updates {
            rows.push((old.clone(), -1i64));
            rows.push((new.clone(), 1i64));
        }
        encode_batch(&mut endpoint, &keyed_batch(engine, column, rows));

        let mut expected: Vec<Value> = updates.iter().map(|(_, new)| new.clone()).collect();
        expected.extend_from_slice(&records[4..]);
        assert_table_rows(uri, &expected, &format!("4 updates keyed on '{column}'"));

        // Delete two rows the table really holds.
        encode_batch(
            &mut endpoint,
            &keyed_batch(
                engine,
                column,
                records[10..12].iter().map(|r| (r.clone(), -1i64)).collect(),
            ),
        );
        expected.retain(|r| bigint(r) != bigint(&records[10]) && bigint(r) != bigint(&records[11]));
        assert_table_rows(uri, &expected, &format!("2 deletes keyed on '{column}'"));
    }

    /// Merge mode without output buffering pays a lookup per step of the circuit, so it is
    /// worth a word at startup. Only merge mode, and only when buffering is off.
    #[test]
    fn unbuffered_merge_is_worth_a_word() {
        let of = |mode: &str| -> DeltaTableWriterConfig {
            serde_json::from_value(serde_json::json!({"uri": "/tmp/t", "update_mode": mode}))
                .unwrap()
        };
        let config = of("merge");
        assert!(super::unbuffered_merge_advice(&config, false).is_some());
        assert!(super::unbuffered_merge_advice(&config, true).is_none());

        assert!(
            super::unbuffered_merge_advice(&of("cdc"), false).is_none(),
            "cdc mode appends without reading the table, so buffering is only a file-size \
             question and the existing documentation covers it"
        );
    }

    /// `-0.0` and `0.0` are one key to Feldera, so they must locate one row.
    ///
    /// The row encoding orders floats by their bits, so without normalizing them the second
    /// run looks up a key the table does not hold and leaves two live rows for it.
    ///
    /// Shaped as a second run over an existing table because that is what reproduces against
    /// a live pipeline: within one run the view's index keeps whichever sign it saw first, so
    /// the connector is handed a key that already matches what it wrote.
    #[engine_test(requires(NegativeZeroKeys))]
    pub fn merge_treats_signed_zeroes_as_one_key(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();

        let row_of = |i: usize, d: f64| {
            let mut r = make_record(i);
            r["double"] = json!(d);
            r
        };

        let stored = row_of(1, -0.0);
        let mut first = make_merge_endpoint_ex(
            uri,
            DeltaTableWriteMode::Append,
            1 << 20,
            0,
            key_relation_on("double"),
        );
        encode_batch(&mut first, &exact_keyed_batch(engine, "double", &stored));
        assert_table_rows(uri, &[stored], "a first run writing -0.0");
        let doubles = table_doubles(uri, "double");
        assert!(
            doubles.len() == 1 && doubles[0] == 0.0 && doubles[0].is_sign_negative(),
            "the first run stored {doubles:?}, not -0.0"
        );

        // A second run adopts the table and knows only +0.0 for that key.
        let updated = row_of(2, 0.0);
        let mut second = make_merge_endpoint_ex(
            uri,
            DeltaTableWriteMode::Append,
            1 << 20,
            0,
            key_relation_on("double"),
        );
        encode_batch(
            &mut second,
            &keyed_batch(engine, "double", vec![(updated.clone(), 1i64)]),
        );
        assert_table_rows(uri, &[updated], "a second run inserting +0.0");
    }

    /// A null key must still find its row. Statistics leave nulls out, so a chunk holding one
    /// turns pruning off; a flush that pruned anyway would leave two live rows for that key.
    #[engine_test]
    pub fn merge_supersedes_a_row_whose_key_is_null(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint = make_merge_endpoint_ex(
            uri,
            DeltaTableWriteMode::Append,
            1 << 20,
            0,
            key_relation_on("unused"),
        );
        // `make_record` nulls `unused` on every third index, so index 3 is the null key and
        // the others are distinct. One null key per batch: two would not be a unique key.
        let records: Vec<Value> = [1, 2, 3, 4].into_iter().map(make_record).collect();
        encode_batch(
            &mut endpoint,
            &keyed_batch(
                engine,
                "unused",
                records.iter().map(|r| (r.clone(), 1i64)).collect(),
            ),
        );
        assert_table_rows(uri, &records, "4 inserts, one keyed on null");

        // Supersede the null-keyed row, in a later flush so the lookup has to find it on disk.
        let null_keyed = &records[2];
        let mut replacement = make_record(500);
        replacement["unused"] = Value::Null;
        encode_batch(
            &mut endpoint,
            &keyed_batch(
                engine,
                "unused",
                vec![(null_keyed.clone(), -1i64), (replacement.clone(), 1i64)],
            ),
        );

        let mut expected = vec![records[0].clone(), records[1].clone(), records[3].clone()];
        expected.push(replacement);
        assert_table_rows(uri, &expected, "the null-keyed row superseded");
    }

    fn build_insert_batch(
        engine: &dyn ConnectorTestEngine,
        records: &[Value],
    ) -> Arc<dyn SerBatchReader> {
        keyed_batch(
            engine,
            "bigint",
            records.iter().map(|r| (r.clone(), 1i64)).collect(),
        )
    }

    fn build_delete_batch(
        engine: &dyn ConnectorTestEngine,
        records: &[Value],
    ) -> Arc<dyn SerBatchReader> {
        keyed_batch(
            engine,
            "bigint",
            records.iter().map(|r| (r.clone(), -1i64)).collect(),
        )
    }

    fn build_upsert_batch(
        engine: &dyn ConnectorTestEngine,
        updates: &[(Value, Value)],
    ) -> Arc<dyn SerBatchReader> {
        let mut rows = Vec::new();
        for (old, new) in updates {
            assert_eq!(bigint(old), bigint(new));
            rows.push((old.clone(), -1i64));
            rows.push((new.clone(), 1i64));
        }
        keyed_batch(engine, "bigint", rows)
    }

    fn build_non_indexed_batch(
        engine: &dyn ConnectorTestEngine,
        records: &[Value],
        weight: i64,
    ) -> Arc<dyn SerBatchReader> {
        let updates = weighted_updates(records.iter().map(|r| (r.clone(), weight)).collect());
        engine
            .output_batch(&value_relation(), updates.rows(), updates.weights())
            .unwrap()
    }

    fn encode_batch(endpoint: &mut DeltaTableWriter, batch: &Arc<dyn SerBatchReader>) {
        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        endpoint.encode(batch.clone()).unwrap();
        endpoint.consumer().batch_end();
    }

    /// Returns the rows of every Parquet file of the table, with the columns the connector adds
    /// in cdc mode.
    fn read_output(table_uri: &str) -> Vec<OutputRecord> {
        let parquet_files = delta::parquet_files(Path::new(table_uri));
        output_records(&parquet_files)
    }

    /// Returns the rows of the Parquet files at `paths`, with the columns the connector adds in
    /// cdc mode.
    fn output_records(paths: &[std::path::PathBuf]) -> Vec<OutputRecord> {
        let data = delta::file_rows(&value_relation(), paths).unwrap();
        let cdc = delta::file_rows(&cdc_relation(), paths).unwrap();
        let ops = cdc.rows().column(0).as_string::<i32>();
        let timestamps = cdc.rows().column(1).as_primitive::<Int64Type>();
        (0..data.len())
            .map(|index| OutputRecord {
                data: data.take(&[index as u32], vec![1]).unwrap(),
                __feldera_op: ops.value(index).to_string(),
                __feldera_ts: timestamps.value(index),
            })
            .collect()
    }

    /// Read only the files referenced by the current delta table snapshot,
    /// ignoring orphaned parquet files left behind by `SaveMode::Overwrite`.
    fn read_delta_output(table_uri: &str) -> Vec<OutputRecord> {
        use deltalake::open_table;

        let url = url::Url::from_file_path(table_uri).unwrap();
        let table = TOKIO.block_on(async move { open_table(url).await.unwrap() });
        let base = Path::new(table_uri);
        let paths: Vec<std::path::PathBuf> = table
            .get_file_uris()
            .unwrap()
            .map(|uri| base.join(&*uri))
            .collect();
        output_records(&paths)
    }

    /// Returns row `i` of [`value_relation`], in the default JSON flavor: each column a value that
    /// `i` decides.
    fn make_record(i: usize) -> Value {
        let date = feldera_datetime::Date::from_epoch_days((i % 100_000) as i64).unwrap();
        let timestamp =
            feldera_datetime::DateTime::from_epoch_millis(1704070800000 + i as i64 * 1000).unwrap();
        json!({
            "bigint": i as i64,
            "binary": [i as u8, (i >> 8) as u8],
            "boolean": i.is_multiple_of(2),
            "date": date.format("%Y-%m-%d").to_string(),
            "decimal_10_3": format!("{}.000", i % 1_000_000),
            "double": (i as f64).trunc(),
            "float": (i as f32).trunc(),
            "int": i as i32,
            "smallint": (i % 32000) as i16,
            "string": format!("record_{i}"),
            "unused": if i.is_multiple_of(3) { None } else { Some(format!("unused_{i}")) },
            "timestamp_ntz": timestamp.format("%F %T%.f").to_string(),
            "timestamp_tz": timestamp.format_utc("%F %T%.f%:z").to_string(),
            "tinyint": (i % 120) as i8,
            "string_array": [format!("arr_{i}")],
            "struct1": {"id": i, "b": i.is_multiple_of(2), "i": i, "s": format!("s_{i}")},
            "struct_array": [{"id": i, "b": false, "i": null, "s": format!("sa_{i}")}],
            "string_string_map": {format!("key_{i}"): format!("val_{i}")},
            "string_struct_map": {
                format!("sk_{i}"): {"id": i, "b": true, "i": i as i64 * 2, "s": format!("sm_{i}")}
            },
            "variant": {"foo": i.to_string()},
            "uuid": uuid::Uuid::from_bytes([i as u8; 16]).to_string(),
        })
    }

    fn make_records(n: usize) -> Vec<Value> {
        (0..n).map(make_record).collect()
    }

    fn insert_test(engine: &dyn ConnectorTestEngine, threads: usize) {
        const ENCODED_AT: i64 = 1_700_000_000_123_456;
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let records = make_records(100);
        let batch = build_insert_batch(engine, &records);
        let mut endpoint = make_endpoint(threads, &table_uri, true);

        endpoint.clock = || jiff::Timestamp::from_microsecond(ENCODED_AT).unwrap();
        encode_batch(&mut endpoint, &batch);

        let output = read_output(&table_uri);
        assert_eq!(output.len(), 100);
        for rec in &output {
            assert_eq!(rec.__feldera_op, "i");
            // The time at which the writer encoded the batch.
            assert_eq!(rec.__feldera_ts, ENCODED_AT);
        }
        // Verify data fields match
        let output_data = updates_zset(output.iter().map(|r| r.to_data_record()));
        assert_eq!(output_data, values_zset(&records));
    }

    #[engine_test]
    pub fn insert_single_thread(engine: &dyn ConnectorTestEngine) {
        insert_test(engine, 1);
    }

    /// A shutdown aborts the write rather than letting it retry on.
    ///
    /// `encode` runs on the controller's output thread, which is a DBSP aux
    /// thread that `RuntimeHandle::kill` joins, and the retry loop in
    /// `encode_and_write_range` is unbounded unless `max_retries` says
    /// otherwise.  A write that outlives the shutdown hangs the teardown.
    #[engine_test]
    pub fn shutdown_aborts_the_write(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let batch = build_insert_batch(engine, &make_records(100));
        let mut endpoint = make_endpoint(1, &table_uri, true);

        endpoint.inner.shutdown.cancel();

        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        let error = endpoint
            .encode(batch.clone())
            .expect_err("a shutdown must abort the write");
        assert!(
            error.to_string().contains("shutting down"),
            "unexpected error: {error}"
        );

        // Aborting before the first attempt writes nothing at all.  An abort
        // part-way leaves orphan Parquet files instead, which `VACUUM` takes.
        assert!(
            read_output(&table_uri).is_empty(),
            "the aborted write must not have written any rows"
        );
        assert!(endpoint.inner.health_log.lock().unwrap().is_empty());
    }

    /// A retry of a batch that already landed, as after a commit whose
    /// response was lost, must not commit the batch again.
    #[test]
    fn retry_of_a_landed_commit_is_skipped() {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let mut endpoint = make_endpoint(1, &table_uri, false);

        let table_version = || {
            feldera_storage::tokio::TOKIO.block_on(async {
                deltalake::open_table(url::Url::from_file_path(&table_uri).unwrap())
                    .await
                    .unwrap()
                    .version()
                    .unwrap()
            })
        };
        let created = table_version();

        feldera_storage::tokio::TOKIO.block_on(async {
            endpoint.task.commit(&[], 0).await.unwrap();
            // The retry finds transaction 0 in the table and commits nothing.
            endpoint.task.commit(&[], 0).await.unwrap();
            endpoint.task.commit(&[], 1).await.unwrap();
        });

        assert_eq!(table_version(), created + 2, "a batch was committed twice");
    }

    /// Set `delta.checkpointInterval` so that the version after the next one is
    /// due, and return that version.
    #[cfg(test)]
    fn checkpoint_due_after_next_commit(table_uri: &str) -> u64 {
        feldera_storage::tokio::TOKIO.block_on(async {
            let table = deltalake::open_table(url::Url::from_file_path(table_uri).unwrap())
                .await
                .unwrap();
            // The property change is one version, the next commit the one after.
            let due = table.version().unwrap() + 2;
            table
                .set_tbl_properties()
                .with_properties(std::collections::HashMap::from([(
                    "delta.checkpointInterval".to_string(),
                    (due + 1).to_string(),
                )]))
                .await
                .unwrap();
            due
        })
    }

    /// A due checkpoint that fails is owed: the connector is unhealthy until the
    /// next commit writes it, though no checkpoint is due at that version.
    #[test]
    fn an_owed_checkpoint_is_written_by_the_next_commit() {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let mut endpoint = make_endpoint(1, &table_uri, false);
        let due = checkpoint_due_after_next_commit(&table_uri);
        let log_dir = table_dir.path().join("_delta_log");
        std::fs::create_dir_all(log_dir.join(format!("{due:020}.checkpoint.parquet"))).unwrap();

        feldera_storage::tokio::TOKIO.block_on(async {
            endpoint.task.commit(&[], 0).await.unwrap();
            assert!(
                matches!(
                    endpoint.task.health().status,
                    feldera_types::adapter_stats::ConnectorHealthStatus::Unhealthy
                ),
                "{:?}",
                endpoint.task.health()
            );
            endpoint.task.commit(&[], 1).await.unwrap();
        });
        assert!(
            log_dir
                .join(format!("{:020}.checkpoint.parquet", due + 1))
                .is_file(),
            "the owed checkpoint was not written"
        );
        assert!(matches!(
            endpoint.task.health().status,
            feldera_types::adapter_stats::ConnectorHealthStatus::Healthy
        ));
    }

    /// A due checkpoint that was written keeps the connector healthy when only the log
    /// cleanup after it fails: delta-rs then reports no checkpoint.
    #[test]
    fn a_failed_log_cleanup_after_a_written_checkpoint_is_healthy() {
        use crate::integrated::delta_table::merge::test::FlakyStore;

        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let mut endpoint = make_endpoint(1, &table_uri, false);
        feldera_storage::tokio::TOKIO.block_on(async {
            deltalake::open_table(url::Url::from_file_path(&table_uri).unwrap())
                .await
                .unwrap()
                .set_tbl_properties()
                .with_properties(std::collections::HashMap::from([
                    (
                        "delta.logRetentionDuration".to_string(),
                        "interval 0 seconds".to_string(),
                    ),
                    (
                        "delta.enableExpiredLogCleanup".to_string(),
                        "true".to_string(),
                    ),
                ]))
                .await
                .unwrap();
        });
        let due = checkpoint_due_after_next_commit(&table_uri);
        let store = FlakyStore::new(0, 0);
        let url = deltalake::table::builder::ensure_table_uri(&table_uri).unwrap();
        endpoint.task.delta_table = feldera_storage::tokio::TOKIO.block_on(async {
            deltalake::DeltaTableBuilder::from_url(url.clone())
                .unwrap()
                .with_storage_backend(store.clone(), url)
                .load()
                .await
                .unwrap()
        });
        store.fail_deletes.store(1, Ordering::Relaxed);

        feldera_storage::tokio::TOKIO
            .block_on(endpoint.task.commit(&[], 0))
            .unwrap();

        assert_eq!(endpoint.task.delta_table.version(), Some(due));
        assert_eq!(
            store.injected.load(Ordering::Relaxed),
            1,
            "the log cleanup did not run into the injected failure"
        );
        assert_eq!(endpoint.task.checkpoint_owed, None);
        assert!(matches!(
            endpoint.task.health().status,
            feldera_types::adapter_stats::ConnectorHealthStatus::Healthy
        ));
    }

    /// A post-commit hook that fails where no checkpoint is due, here on the
    /// read of the new version, leaves the connector healthy.
    #[test]
    fn a_hook_failure_with_no_checkpoint_due_is_healthy() {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let mut endpoint = make_endpoint(1, &table_uri, false);
        let store = Arc::new(LogOutageStore::new(1, None));
        reopen_over(&mut endpoint, &table_uri, store.clone());

        let version = endpoint.task.delta_table.version().unwrap();
        assert!(!super::checkpoint_due(
            &endpoint.task.delta_table,
            version + 1
        ));
        feldera_storage::tokio::TOKIO
            .block_on(endpoint.task.commit(&[], 0))
            .unwrap();
        assert!(
            store.injected.load(Ordering::Relaxed) > 0,
            "the store did not fail the reads after the commit"
        );
        assert!(
            matches!(
                endpoint.task.health().status,
                feldera_types::adapter_stats::ConnectorHealthStatus::Healthy
            ),
            "{:?}",
            endpoint.task.health()
        );
    }

    /// A commit whose log PUT landed but whose response was lost is not
    /// committed again by `commit_with_retry`: the retry finds its `txn`.
    #[cfg(test)]
    fn lost_commit_response_is_not_recommitted(lost: LostResponse) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let mut endpoint = make_endpoint_with_retries(
            1,
            &table_uri,
            false,
            DeltaTableWriteMode::Truncate,
            false,
            Some(3),
        );
        let store = Arc::new(LogOutageStore::new(0, Some(lost)));
        reopen_over(&mut endpoint, &table_uri, store.clone());
        let before = endpoint.task.delta_table.version().unwrap();

        feldera_storage::tokio::TOKIO
            .block_on(endpoint.task.commit_with_retry(&[]))
            .unwrap();

        assert!(
            store.lose_response.lock().unwrap().is_none(),
            "no response was lost"
        );
        let after = feldera_storage::tokio::TOKIO.block_on(async {
            deltalake::open_table(url::Url::from_file_path(&table_uri).unwrap())
                .await
                .unwrap()
                .version()
                .unwrap()
        });
        assert_eq!(after, before + 1, "the batch was committed twice");
    }

    /// The PUT fails after it wrote the commit, and the connector retries.
    #[test]
    fn a_lost_commit_response_is_not_recommitted() {
        lost_commit_response_is_not_recommitted(LostResponse::Error);
    }

    /// The PUT reports that the version exists, as when object_store retried a
    /// PUT that had landed.  delta-rs then finds its own commit and reports a
    /// concurrent transaction, and the connector retries.
    #[test]
    fn a_commit_retried_by_the_store_is_not_recommitted() {
        lost_commit_response_is_not_recommitted(LostResponse::AlreadyExists);
    }

    /// Set table properties from outside the pipeline, as an `ALTER TABLE` would.
    fn alter_table(uri: &str, property: &str, value: &str) {
        feldera_storage::tokio::TOKIO.block_on(async {
            deltalake::open_table(url::Url::from_file_path(uri).unwrap())
                .await
                .unwrap()
                .set_tbl_properties()
                .with_properties(std::collections::HashMap::from([(
                    property.to_string(),
                    value.to_string(),
                )]))
                .await
                .unwrap();
        });
    }

    /// An `ALTER TABLE` that breaks a startup requirement stops merge mode, rather than its
    /// retry reloading the table and committing past the change.
    #[engine_test]
    pub fn merge_stops_when_the_table_no_longer_fits(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1 << 20, 3, key_relation());
        encode_batch(&mut endpoint, &build_insert_batch(engine, &make_records(4)));

        alter_table(uri, "delta.enableChangeDataFeed", "true");

        endpoint.consumer().batch_start(1, OutputBatchType::Delta);
        let error = endpoint
            .encode(build_insert_batch(engine, &[make_record(10)]))
            .expect_err("a table with a change data feed must stop merge mode");
        assert!(
            format!("{error:#}").contains("changed while the pipeline was running"),
            "unexpected error: {error:#}"
        );
    }

    /// Another writer that enables `checkpointProtection` stops merge mode at its next flush.
    #[engine_test]
    pub fn merge_stops_when_checkpoint_protection_is_enabled(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1 << 20, 3, key_relation());
        encode_batch(&mut endpoint, &build_insert_batch(engine, &make_records(4)));

        protect_checkpoints(uri);

        endpoint.consumer().batch_start(1, OutputBatchType::Delta);
        let error = endpoint
            .encode(build_insert_batch(engine, &[make_record(10)]))
            .expect_err("checkpointProtection must stop merge mode");
        let error = format!("{error:#}");
        assert!(
            error.contains("changed while the pipeline was running"),
            "{error}"
        );
        assert!(error.contains(CHECKPOINT_PROTECTION_REFUSAL), "{error}");
    }

    /// A change merge mode does not depend on must not stop it.
    #[engine_test]
    pub fn merge_survives_an_unrelated_table_change(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1 << 20, 3, key_relation());
        encode_batch(&mut endpoint, &build_insert_batch(engine, &make_records(4)));

        alter_table(uri, "delta.logRetentionDuration", "interval 7 days");

        encode_batch(
            &mut endpoint,
            &build_insert_batch(engine, &[make_record(10)]),
        );
        assert_eq!(read_merge_output(uri).len(), 5);
    }

    /// A shutdown aborts a merge flush, as it does a cdc write, rather than letting it run on.
    #[engine_test]
    pub fn shutdown_aborts_the_merge_flush(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut endpoint = make_merge_endpoint(uri, DeltaTableWriteMode::Append);

        endpoint.inner.shutdown.cancel();

        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        let error = endpoint
            .encode(build_insert_batch(engine, &make_records(10)))
            .expect_err("a shutdown must abort the flush");
        assert!(
            error.to_string().contains("shutting down"),
            "unexpected error: {error}"
        );
        assert!(
            read_merge_output(uri).is_empty(),
            "the aborted flush must not have committed any rows"
        );
        assert!(endpoint.inner.health_log.lock().unwrap().is_empty());
    }

    /// A shutdown during the retry backoff ends the write instead of retrying
    /// for ever.
    ///
    /// `max_retries: None` is the documented default and an unbounded loop, so
    /// `encode` cannot return here on its own: the table directory is
    /// read-only, every attempt fails, and only the shutdown ends it.
    #[engine_test]
    pub fn a_shutdown_ends_an_unbounded_retry_loop(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let batch = build_insert_batch(engine, &make_records(10));
        let mut endpoint = make_endpoint_with_retries(
            1,
            &table_uri,
            true,
            DeltaTableWriteMode::Truncate,
            false,
            None,
        );

        // Read-only from here on, so the first attempt fails and every retry
        // after it fails the same way.
        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();

        // Encode on a thread of its own, so that a regression fails this test
        // rather than hanging the whole run.
        let inner = endpoint.inner.clone();
        let (done, encode_returned) = std::sync::mpsc::channel();
        let encoder = std::thread::spawn(move || {
            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            let result = endpoint.encode(batch);
            let _ = done.send((result.err(), records_written(&endpoint)));
        });

        // The backoff is where a shutdown finds the write in production.
        wait_for_backoff(&inner);
        inner.shutdown.cancel();

        let (error, progress) = recv("the end of the retry loop", &encode_returned);
        encoder.join().unwrap();

        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();

        let error = error.expect("an aborted write must report an error");
        assert!(
            error.to_string().contains("shutting down"),
            "unexpected error: {error}"
        );
        assert_eq!(
            progress, 0,
            "an aborted write must leave no progress behind"
        );
    }

    /// A shutdown ends the commit's retry loop too, not just the write's.
    ///
    /// `batch_end` drives `commit_with_retry` with `TOKIO.block_on` on the
    /// controller's output thread, and that loop is unbounded when
    /// `max_retries` is `None`.  Data that reached the object store but no
    /// `_delta_log` entry hangs the teardown exactly like a failed write.
    #[engine_test]
    pub fn a_shutdown_ends_an_unbounded_commit_loop(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let batch = build_insert_batch(engine, &make_records(10));
        let mut endpoint = make_endpoint_with_retries(
            1,
            &table_uri,
            true,
            DeltaTableWriteMode::Truncate,
            false,
            None,
        );

        // Only the log directory is read-only, so the Parquet files still
        // land and `encode` succeeds; just the commit cannot record them.
        let log_dir = table_dir.path().join("_delta_log");
        let versions_before = count_log_versions(&log_dir);
        std::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

        // Commit on a thread of its own, so that a regression fails this test
        // rather than hanging the whole run.
        let inner = endpoint.inner.clone();
        let (written, write_returned) = std::sync::mpsc::channel();
        let (done, batch_ended) = std::sync::mpsc::channel();
        let committer = std::thread::spawn(move || {
            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            endpoint
                .encode(batch)
                .expect("the write itself must succeed");
            let _ = written.send(());
            endpoint.consumer().batch_end();
            let _ = done.send(());
        });

        // Cancel only once the write is in: a shutdown during `encode` aborts
        // the write itself, and this test is about the commit.
        recv("the write", &write_returned);
        wait_for_backoff(&inner);
        inner.shutdown.cancel();

        recv("the end of the commit loop", &batch_ended);
        committer.join().unwrap();

        std::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            count_log_versions(&log_dir),
            versions_before,
            "an aborted commit must not add a version to the Delta log"
        );
    }

    /// Waits until an attempt has failed, after which the writer only waits to try again.
    fn wait_for_backoff(inner: &super::DeltaTableWriterInner) {
        use feldera_types::adapter_stats::ConnectorHealthStatus::Unhealthy;
        wait("an attempt to fail", || {
            let health_log = inner.health_log.lock().unwrap();
            health_log
                .iter()
                .any(|health| matches!(health.status, Unhealthy))
        })
        .unwrap();
    }

    /// How many versions the Delta log records.
    fn count_log_versions(log_dir: &Path) -> usize {
        std::fs::read_dir(log_dir)
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|ext| ext == "json")
            })
            .count()
    }

    /// [AttemptProgress] takes an attempt's rows back out of the shared
    /// progress counter unless the attempt succeeded.
    ///
    /// This is the whole reason the struct exists: a shutdown drops the write
    /// future mid-flight, and the row count lives inside that future, where no
    /// caller can reach it to roll it back.
    #[test]
    fn a_dropped_attempt_rolls_its_rows_back() {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let endpoint = make_endpoint(1, &table_uri, true);
        let inner = &*endpoint.inner;

        // An attempt that never reports success, which is what a dropped
        // write leaves behind.
        {
            let mut progress = super::AttemptProgress {
                inner,
                rows_written: 0,
                succeeded: false,
            };
            inner.records_written.fetch_add(7, Ordering::Relaxed);
            progress.rows_written = 7;
        }
        assert_eq!(records_written(&endpoint), 0);

        // A successful attempt keeps its rows.
        {
            let mut progress = super::AttemptProgress {
                inner,
                rows_written: 0,
                succeeded: false,
            };
            inner.records_written.fetch_add(7, Ordering::Relaxed);
            progress.rows_written = 7;
            progress.succeeded = true;
        }
        assert_eq!(records_written(&endpoint), 7);
    }

    #[engine_test]
    pub fn insert_multi_thread(engine: &dyn ConnectorTestEngine) {
        insert_test(engine, 4);
    }

    /// Give `field` and every field nested inside it a physical name, the way
    /// a writer that turns column mapping on rewrites the schema.
    #[cfg(test)]
    fn annotate_column_mapping(field: &mut serde_json::Value, next_id: &mut i64) {
        *next_id += 1;
        field["metadata"]["delta.columnMapping.id"] = serde_json::json!(*next_id);
        field["metadata"]["delta.columnMapping.physicalName"] =
            serde_json::json!(format!("col-{next_id}"));
        annotate_nested(&mut field["type"], next_id);
    }

    /// Walk a Delta type, annotating the fields of every struct under it.
    #[cfg(test)]
    fn annotate_nested(data_type: &mut serde_json::Value, next_id: &mut i64) {
        let Some(kind) = data_type.get("type").and_then(|t| t.as_str()) else {
            return;
        };
        match kind {
            "struct" => {
                for field in data_type["fields"].as_array_mut().unwrap() {
                    annotate_column_mapping(field, next_id);
                }
            }
            "array" => annotate_nested(&mut data_type["elementType"], next_id),
            "map" => {
                annotate_nested(&mut data_type["keyType"], next_id);
                annotate_nested(&mut data_type["valueType"], next_id);
            }
            _ => {}
        }
    }

    /// Rewrite version 0 of `table_uri` so the table declares
    /// `delta.columnMapping.mode = 'name'`, giving every column, nested ones
    /// included, a physical name of its own, the way a table written with
    /// column mapping on looks.
    #[cfg(test)]
    fn enable_column_mapping(table_uri: &str) {
        let log = Path::new(table_uri)
            .join("_delta_log")
            .join("00000000000000000000.json");
        let mut out = Vec::new();
        for line in std::fs::read_to_string(&log).unwrap().lines() {
            let mut action: serde_json::Value = serde_json::from_str(line).unwrap();
            if let Some(protocol) = action.get_mut("protocol") {
                // The connector creates a table-features protocol (3/7), so
                // column mapping is declared as a feature rather than by
                // raising the version.
                for features in ["readerFeatures", "writerFeatures"] {
                    let list = protocol[features]
                        .as_array_mut()
                        .expect("the created table declares feature lists");
                    list.push(serde_json::json!("columnMapping"));
                }
            }
            if let Some(metadata) = action.get_mut("metaData") {
                metadata["configuration"]["delta.columnMapping.mode"] = serde_json::json!("name");
                let mut schema: serde_json::Value =
                    serde_json::from_str(metadata["schemaString"].as_str().unwrap()).unwrap();
                let mut next_id = 0i64;
                for field in schema["fields"].as_array_mut().unwrap() {
                    annotate_column_mapping(field, &mut next_id);
                }
                metadata["configuration"]["delta.columnMapping.maxColumnId"] =
                    serde_json::json!(next_id);
                metadata["schemaString"] = serde_json::json!(schema.to_string());
            }
            out.push(serde_json::to_string(&action).unwrap());
        }
        std::fs::write(&log, out.join("\n") + "\n").unwrap();
    }

    /// Appending to a column-mapped table must fail, not write rows that read back as NULL.
    /// delta-rs refused the table before 2.0; `check_column_mapping` does now.
    #[test]
    fn appending_to_a_column_mapped_table_is_refused() {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        // Let the connector create the table, then turn column mapping on.
        drop(make_endpoint(1, &table_uri, true));
        enable_column_mapping(&table_uri);

        let error = try_make_endpoint(
            1,
            &table_uri,
            true,
            DeltaTableWriteMode::Append,
            false,
            Some(0),
        )
        .err()
        .expect("appending to a column-mapped table must fail");
        let error = error.to_string();
        assert!(
            error.contains("columnMapping"),
            "the error must name column mapping, got: {error}"
        );
    }

    /// The start of the refusal that `check_checkpoint_protection` reports.
    const CHECKPOINT_PROTECTION_REFUSAL: &str =
        "the existing Delta table enables the 'checkpointProtection' writer feature";

    /// Commit a protocol action that adds `checkpointProtection` to the table, as another
    /// writer would, and return the table's version after it.
    fn protect_checkpoints(table_uri: &str) -> u64 {
        let log_dir = Path::new(table_uri).join("_delta_log");
        let next = std::fs::read_dir(&log_dir)
            .unwrap()
            .filter(|e| e.as_ref().unwrap().path().extension() == Some("json".as_ref()))
            .count();
        let first = std::fs::read_to_string(log_dir.join("00000000000000000000.json")).unwrap();
        let mut protocol = first
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .find(|action| action.get("protocol").is_some())
            .unwrap();
        protocol["protocol"]["writerFeatures"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!("checkpointProtection"));
        std::fs::write(
            log_dir.join(format!("{next:020}.json")),
            serde_json::to_string(&protocol).unwrap() + "\n",
        )
        .unwrap();
        next as u64
    }

    #[cfg(test)]
    fn table_version(table_uri: &str) -> u64 {
        feldera_storage::tokio::TOKIO.block_on(async {
            deltalake::open_table(url::Url::from_file_path(table_uri).unwrap())
                .await
                .unwrap()
                .version()
                .unwrap() as u64
        })
    }

    /// Opening a `checkpointProtection` table fails in every mode, as every commit did before
    /// delta-rs 3039c2c5, and `truncate` fails before it removes anything.
    #[test]
    fn opening_a_checkpoint_protected_table_is_refused() {
        for mode in [DeltaTableWriteMode::Append, DeltaTableWriteMode::Truncate] {
            let table_dir = TempDir::new().unwrap();
            let table_uri = table_dir.path().display().to_string();
            drop(make_endpoint(1, &table_uri, true));
            let protected = protect_checkpoints(&table_uri);

            let error = try_make_endpoint(1, &table_uri, true, mode.clone(), false, Some(0))
                .err()
                .unwrap_or_else(|| panic!("{mode:?} must refuse a checkpoint-protected table"))
                .to_string();
            assert!(
                error.contains(CHECKPOINT_PROTECTION_REFUSAL),
                "{mode:?}: {error}"
            );
            assert_eq!(
                table_version(&table_uri),
                protected,
                "{mode:?} changed the table"
            );
        }
    }

    /// A commit fails once another writer enables `checkpointProtection` while the pipeline runs.
    #[test]
    fn commit_after_checkpoint_protection_is_enabled_is_refused() {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let mut endpoint = make_endpoint(1, &table_uri, false);
        let protected = protect_checkpoints(&table_uri);

        let error = feldera_storage::tokio::TOKIO
            .block_on(endpoint.task.commit(&[], 0))
            .expect_err("a commit to a checkpoint-protected table must fail")
            .to_string();
        assert!(error.contains(CHECKPOINT_PROTECTION_REFUSAL), "{error}");
        assert_eq!(table_version(&table_uri), protected);
    }

    /// The names of the files in the table's log: any commit or checkpoint adds one.
    #[cfg(test)]
    fn log_files(table_uri: &str) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(Path::new(table_uri).join("_delta_log"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    /// Commit the protocol and metadata that make the table catalog-managed, as another
    /// writer would.
    #[cfg(test)]
    fn make_catalog_managed(table_uri: &str) {
        let log_dir = Path::new(table_uri).join("_delta_log");
        let next = log_files(table_uri)
            .iter()
            .filter(|name| name.ends_with(".json"))
            .count();
        let first: Vec<serde_json::Value> =
            std::fs::read_to_string(log_dir.join("00000000000000000000.json"))
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
        let action = |name: &str| {
            first
                .iter()
                .find(|a| a.get(name).is_some())
                .unwrap()
                .clone()
        };
        let (mut protocol, mut metadata) = (action("protocol"), action("metaData"));

        let with = |features: &serde_json::Value, more: &[&str]| {
            let mut all = features.as_array().cloned().unwrap_or_default();
            all.extend(more.iter().map(|feature| serde_json::json!(feature)));
            serde_json::Value::Array(all)
        };
        let p = &mut protocol["protocol"];
        p["minReaderVersion"] = 3.into();
        p["minWriterVersion"] = 7.into();
        p["readerFeatures"] = with(&p["readerFeatures"], &["catalogManaged"]);
        p["writerFeatures"] = with(
            &p["writerFeatures"],
            &["catalogManaged", "inCommitTimestamp"],
        );
        let timestamp: i64 = 1_700_000_000_000;
        let config = &mut metadata["metaData"]["configuration"];
        config["delta.enableInCommitTimestamps"] = "true".into();
        config["delta.inCommitTimestampEnablementVersion"] = next.to_string().into();
        config["delta.inCommitTimestampEnablementTimestamp"] = timestamp.to_string().into();
        let info = serde_json::json!({"commitInfo": {"inCommitTimestamp": timestamp, "operation": "SET TBLPROPERTIES"}});
        std::fs::write(
            log_dir.join(format!("{next:020}.json")),
            [info, protocol, metadata].map(|a| a.to_string()).join("\n") + "\n",
        )
        .unwrap();
    }

    /// A catalog-managed table takes commits only through its catalog.  Opened by its storage
    /// path, every mode must fail before it writes to the log; delta-rs lists `catalogManaged`
    /// as a writer feature it supports since 821443c7.
    #[test]
    fn opening_a_catalog_managed_table_by_its_storage_path_is_refused() {
        use crate::integrated::delta_table::merge::test::create_catalog_managed_table;

        for mode in [DeltaTableWriteMode::Append, DeltaTableWriteMode::Truncate] {
            let table_dir = TempDir::new().unwrap();
            let table_uri = table_dir.path().display().to_string();
            feldera_storage::tokio::TOKIO.block_on(create_catalog_managed_table(table_dir.path()));
            let log = log_files(&table_uri);

            let error = try_make_endpoint(1, &table_uri, true, mode.clone(), false, Some(0))
                .err()
                .unwrap_or_else(|| panic!("{mode:?} must refuse a catalog-managed table"))
                .to_string();
            assert!(error.contains("catalog-managed"), "{mode:?}: {error}");
            assert_eq!(log_files(&table_uri), log, "{mode:?} changed the table");
        }
    }

    /// A commit fails once another writer makes the table catalog-managed while the pipeline
    /// runs: a commit written straight to the log would bypass the catalog.
    #[test]
    fn commit_after_the_table_becomes_catalog_managed_is_refused() {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let mut endpoint = make_endpoint(1, &table_uri, false);
        make_catalog_managed(&table_uri);
        let log = log_files(&table_uri);

        let error = feldera_storage::tokio::TOKIO
            .block_on(endpoint.task.commit(&[], 0))
            .expect_err("a commit to a catalog-managed table must fail")
            .to_string();
        assert!(error.contains("catalog-managed"), "{error}");
        assert_eq!(
            log_files(&table_uri),
            log,
            "the commit bypassed the catalog"
        );
    }

    /// delta-rs now writes to an `inCommitTimestamp` table; each commit must carry a
    /// timestamp that does not go back.
    #[test]
    fn commit_to_an_in_commit_timestamp_table_keeps_timestamps_ordered() {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let mut endpoint = make_endpoint(1, &table_uri, false);
        let log_dir = Path::new(&table_uri).join("_delta_log");
        let actions = |version: u64| -> Vec<serde_json::Value> {
            std::fs::read_to_string(log_dir.join(format!("{version:020}.json")))
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect()
        };
        let first = actions(0);
        let mut protocol = first
            .iter()
            .find(|a| a.get("protocol").is_some())
            .unwrap()
            .clone();
        let mut metadata = first
            .iter()
            .find(|a| a.get("metaData").is_some())
            .unwrap()
            .clone();
        let writer = protocol["protocol"]["writerFeatures"]
            .as_array_mut()
            .unwrap();
        writer.push(serde_json::json!("inCommitTimestamp"));
        let enabled_at = table_version(&table_uri) + 1;
        let enabled_ts: i64 = 1_700_000_000_000;
        let config = &mut metadata["metaData"]["configuration"];
        config["delta.enableInCommitTimestamps"] = "true".into();
        config["delta.inCommitTimestampEnablementVersion"] = enabled_at.to_string().into();
        config["delta.inCommitTimestampEnablementTimestamp"] = enabled_ts.to_string().into();
        let info = serde_json::json!({"commitInfo": {"inCommitTimestamp": enabled_ts, "operation": "SET TBLPROPERTIES"}});
        std::fs::write(
            log_dir.join(format!("{enabled_at:020}.json")),
            [info, protocol, metadata].map(|a| a.to_string()).join("\n") + "\n",
        )
        .unwrap();

        feldera_storage::tokio::TOKIO
            .block_on(endpoint.task.commit(&[], 0))
            .unwrap();

        let version = table_version(&table_uri);
        assert_eq!(version, enabled_at + 1);
        let info = actions(version)
            .into_iter()
            .find_map(|a| a.get("commitInfo").cloned())
            .unwrap();
        let ts = info["inCommitTimestamp"]
            .as_i64()
            .expect("commit has an inCommitTimestamp");
        assert!(ts > enabled_ts, "{ts} <= {enabled_ts}");
    }

    /// The merge reclaim pass stops at a table that enables `checkpointProtection`.
    #[test]
    fn reclaim_refuses_a_checkpoint_protected_table() {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        drop(make_endpoint(1, &table_uri, true));
        let protected = protect_checkpoints(&table_uri);

        let error = feldera_storage::tokio::TOKIO
            .block_on(async {
                let mut table =
                    deltalake::open_table(url::Url::from_file_path(&table_uri).unwrap())
                        .await
                        .unwrap();
                super::super::merge::rewrite::reclaim_superseded_rows(&mut table, 1).await
            })
            .expect_err("reclaim must refuse a checkpoint-protected table")
            .to_string();
        assert!(error.contains(CHECKPOINT_PROTECTION_REFUSAL), "{error}");
        assert_eq!(table_version(&table_uri), protected);
    }

    /// A batch bigger than `TARGET_FILE_SIZE` must land in more than one Parquet
    /// file. delta-rs rolls over only when the writer config carries a target
    /// size; without one it writes a single object per key range, which an object
    /// store rejects once the multipart upload passes 10000 parts.
    ///
    /// It pins `WRITE_BATCH_ROWS` too: at delta-rs's 8192-row default these
    /// 16000 rows are two slices, and the size first passes the target after
    /// the last one, so they still land in one file.
    #[engine_test]
    pub fn batch_larger_than_target_file_size_rolls_over(engine: &dyn ConnectorTestEngine) {
        const PAYLOAD_LEN: usize = 8 * 1024;
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let target = super::TARGET_FILE_SIZE.get() as usize;
        let rows = (target * 5 / 4).div_ceil(PAYLOAD_LEN);
        let records: Vec<Value> = (0..rows)
            .map(|i| {
                let mut row = make_record(i);
                row["string"] = json!(incompressible_string(i as u64, PAYLOAD_LEN));
                row
            })
            .collect();

        let mut endpoint = make_endpoint(1, &table_uri, true);
        encode_batch(&mut endpoint, &build_insert_batch(engine, &records));

        let files = delta::parquet_files(Path::new(&table_uri));
        assert!(
            files.len() > 1,
            "{rows} rows of {PAYLOAD_LEN} bytes each exceed the {target} byte target \
         but landed in {} file(s)",
            files.len()
        );
        // Read through the delta log, so a rolled-over file that never made it
        // into the commit shows up as missing rows instead of being picked up
        // off disk.
        assert_eq!(read_delta_output(&table_uri).len(), rows);
    }

    /// A slow object store must stall the encoder, not grow memory by the size of the output.
    #[engine_test]
    pub fn a_stalled_object_store_stops_the_encoder(engine: &dyn ConnectorTestEngine) {
        const PAYLOAD_LEN: usize = 8 * 1024;
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let target = super::TARGET_FILE_SIZE.get() as usize;
        let rows = (target * 5 / 4).div_ceil(PAYLOAD_LEN);
        let records: Vec<Value> = (0..rows)
            .map(|i| {
                let mut row = make_record(i);
                row["string"] = json!(incompressible_string(i as u64, PAYLOAD_LEN));
                row
            })
            .collect();
        let batch = build_insert_batch(engine, &records);

        let mut endpoint = make_endpoint(1, &table_uri, true);
        let (open, gate) = tokio::sync::watch::channel(false);
        let stalled_parts = Arc::new(AtomicUsize::new(0));
        let store = Arc::new(GatedStore {
            inner: endpoint.object_store.clone(),
            gate,
            stalled_parts: stalled_parts.clone(),
        });
        let inner = endpoint.inner.clone();
        let encoded_while_stalled = Arc::new(AtomicU64::new(u64::MAX));
        // The only thread of this runtime parks once the encoder has nothing left to do but
        // wait. delta-rs keeps at most 10 parts of a file in flight.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .on_thread_park({
                let (inner, encoded) = (inner.clone(), encoded_while_stalled.clone());
                move || {
                    if stalled_parts.load(Ordering::Relaxed) >= 10 && !*open.borrow() {
                        encoded.store(
                            inner.records_written.load(Ordering::Relaxed),
                            Ordering::Relaxed,
                        );
                        open.send_replace(true);
                    }
                }
            })
            .build()
            .unwrap();
        let mut ranges = batch
            .split(
                1,
                RecordFormat::Parquet(super::delta_output_serde_config(
                    inner.config.variant_encoding,
                )),
            )
            .unwrap();
        let range = ranges.pop().unwrap();
        let (files, _) = runtime
            .block_on(super::encode_and_write_range(range, inner, store, 0))
            .unwrap();

        let encoded = encoded_while_stalled.load(Ordering::Relaxed);
        assert!(
            encoded < rows as u64,
            "encoded {encoded} of {rows} rows while the object store accepted nothing"
        );
        TOKIO.block_on(endpoint.task.commit(&files, 0)).unwrap();
        assert_eq!(read_delta_output(&table_uri).len(), rows);
    }

    /// Holds every multipart part until the gate opens.
    #[derive(Debug)]
    struct GatedStore {
        inner: ObjectStoreRef,
        gate: tokio::sync::watch::Receiver<bool>,
        stalled_parts: Arc<AtomicUsize>,
    }

    impl std::fmt::Display for GatedStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "GatedStore({})", self.inner)
        }
    }

    #[derive(Debug)]
    struct GatedUpload {
        inner: Box<dyn MultipartUpload>,
        gate: tokio::sync::watch::Receiver<bool>,
        stalled_parts: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl MultipartUpload for GatedUpload {
        fn put_part(&mut self, data: PutPayload) -> UploadPart {
            self.stalled_parts.fetch_add(1, Ordering::Relaxed);
            let mut gate = self.gate.clone();
            let put = self.inner.put_part(data);
            Box::pin(async move {
                let _ = gate.wait_for(|open| *open).await;
                put.await
            })
        }

        async fn complete(&mut self) -> ObjectStoreResult<PutResult> {
            self.inner.complete().await
        }

        async fn abort(&mut self) -> ObjectStoreResult<()> {
            self.inner.abort().await
        }
    }

    /// Log reads the store fails after the armed commit: the read that follows the commit,
    /// and the reload before the retry.
    const OUTAGE_READS: usize = 2;

    /// How the store loses the response of a commit PUT that landed.
    // Only the unit tests construct it; the engine suites build this module without them.
    #[cfg_attr(not(test), allow(dead_code))]
    #[derive(Debug, Clone, Copy)]
    enum LostResponse {
        /// The PUT fails.
        Error,
        /// The PUT reports that the version exists, as a store-level retry of it would.
        AlreadyExists,
    }

    /// Fails the next [`OUTAGE_READS`] log reads after one commit lands.  With
    /// `lose_response`, also loses the response of the first commit PUT.
    #[derive(Debug)]
    struct LogOutageStore {
        inner: ObjectStoreRef,
        armed: AtomicUsize,
        failures_left: AtomicUsize,
        injected: AtomicUsize,
        lose_response: std::sync::Mutex<Option<LostResponse>>,
    }

    impl LogOutageStore {
        /// A store over the local file system, armed for `armed` commits.
        fn new(armed: usize, lose_response: Option<LostResponse>) -> Self {
            Self {
                inner: Arc::new(deltalake::logstore::object_store::local::LocalFileSystem::new()),
                armed: AtomicUsize::new(armed),
                failures_left: AtomicUsize::new(0),
                injected: AtomicUsize::new(0),
                lose_response: std::sync::Mutex::new(lose_response),
            }
        }

        fn fail(&self, location: Option<&ObjectPath>) -> bool {
            let in_log = location.is_some_and(|l| l.as_ref().contains("_delta_log"));
            let claimed = in_log
                && self
                    .failures_left
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                    .is_ok();
            if claimed {
                self.injected.fetch_add(1, Ordering::Relaxed);
            }
            claimed
        }

        fn outage() -> deltalake::logstore::object_store::Error {
            deltalake::logstore::object_store::Error::Generic {
                store: "outage",
                source: "injected outage".into(),
            }
        }
    }

    impl std::fmt::Display for LogOutageStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "LogOutageStore({})", self.inner)
        }
    }

    #[async_trait]
    impl ObjectStore for LogOutageStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjectStoreResult<PutResult> {
            let result = self.inner.put_opts(location, payload, opts).await;
            let is_commit =
                location.as_ref().contains("_delta_log/") && location.as_ref().ends_with(".json");
            if result.is_ok()
                && is_commit
                && self
                    .armed
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                    .is_ok()
            {
                self.failures_left.store(OUTAGE_READS, Ordering::Relaxed);
            }
            if result.is_ok()
                && is_commit
                && let Some(lost) = self.lose_response.lock().unwrap().take()
            {
                return Err(match lost {
                    LostResponse::Error => Self::outage(),
                    LostResponse::AlreadyExists => {
                        deltalake::logstore::object_store::Error::AlreadyExists {
                            path: location.to_string(),
                            source: "injected lost response".into(),
                        }
                    }
                });
            }
            result
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> ObjectStoreResult<GetResult> {
            if self.fail(Some(location)) {
                return Err(Self::outage());
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, ObjectStoreResult<ObjectPath>>,
        ) -> BoxStream<'static, ObjectStoreResult<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            if self.fail(prefix) {
                return Box::pin(futures::stream::once(async { Err(Self::outage()) }));
            }
            self.inner.list(prefix)
        }

        fn list_with_offset(
            &self,
            prefix: Option<&ObjectPath>,
            offset: &ObjectPath,
        ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            if self.fail(prefix) {
                return Box::pin(futures::stream::once(async { Err(Self::outage()) }));
            }
            self.inner.list_with_offset(prefix, offset)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> ObjectStoreResult<ListResult> {
            if self.fail(prefix) {
                return Err(Self::outage());
            }
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> ObjectStoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[async_trait]
    impl ObjectStore for GatedStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjectStoreResult<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            Ok(Box::new(GatedUpload {
                inner: self.inner.put_multipart_opts(location, opts).await?,
                gate: self.gate.clone(),
                stalled_parts: self.stalled_parts.clone(),
            }))
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> ObjectStoreResult<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, ObjectStoreResult<ObjectPath>>,
        ) -> BoxStream<'static, ObjectStoreResult<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> ObjectStoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> ObjectStoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// Deterministic printable ASCII that Snappy cannot shrink and that Parquet
    /// cannot dictionary-encode away, so the written file size tracks `len`.
    fn incompressible_string(seed: u64, len: usize) -> String {
        let mut state = seed | 1;
        let mut bytes = Vec::with_capacity(len + 8);
        while bytes.len() < len {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            bytes.extend((state >> 8).to_le_bytes().map(|b| b' ' + b % 95));
        }
        bytes.truncate(len);
        String::from_utf8(bytes).unwrap()
    }

    fn upsert_test(engine: &dyn ConnectorTestEngine, threads: usize) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let records = make_records(50);
        let insert_batch = build_insert_batch(engine, &records);
        let mut endpoint = make_endpoint(threads, &table_uri, true);

        encode_batch(&mut endpoint, &insert_batch);

        // Upsert: update records 0..10
        let updates: Vec<_> = (0..10)
            .map(|i| {
                let old = records[i].clone();
                let new = {
                    let mut row = old.clone();
                    row["boolean"] = json!(!old["boolean"].as_bool().unwrap());
                    row["int"] = json!(old["int"].as_i64().unwrap() + 1000);
                    row["string"] = json!(format!("updated_{}", bigint(&old)));
                    row
                };
                (old, new)
            })
            .collect();
        let upsert_batch = build_upsert_batch(engine, &updates);
        encode_batch(&mut endpoint, &upsert_batch);

        let output = read_output(&table_uri);
        // First batch: 50 inserts, second batch: 10 upserts
        let inserts: Vec<_> = output.iter().filter(|r| r.__feldera_op == "i").collect();
        let upserts: Vec<_> = output.iter().filter(|r| r.__feldera_op == "u").collect();
        assert_eq!(inserts.len(), 50);
        assert_eq!(upserts.len(), 10);
        // An upsert writes the new row of its key, not the row it replaces.
        let new_rows: Vec<Value> = updates.iter().map(|(_, new)| new.clone()).collect();
        assert_eq!(
            updates_zset(upserts.iter().map(|r| r.to_data_record())),
            values_zset(&new_rows)
        );
    }

    #[engine_test]
    pub fn upsert_single_thread(engine: &dyn ConnectorTestEngine) {
        upsert_test(engine, 1);
    }

    #[engine_test]
    pub fn upsert_multi_thread(engine: &dyn ConnectorTestEngine) {
        upsert_test(engine, 4);
    }

    fn delete_test(engine: &dyn ConnectorTestEngine, threads: usize) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let records = make_records(50);
        let insert_batch = build_insert_batch(engine, &records);
        let mut endpoint = make_endpoint(threads, &table_uri, true);

        encode_batch(&mut endpoint, &insert_batch);

        // Delete records 0..10
        let to_delete: Vec<_> = records[0..10].to_vec();
        let delete_batch = build_delete_batch(engine, &to_delete);
        encode_batch(&mut endpoint, &delete_batch);

        let output = read_output(&table_uri);
        let inserts: Vec<_> = output.iter().filter(|r| r.__feldera_op == "i").collect();
        let deletes: Vec<_> = output.iter().filter(|r| r.__feldera_op == "d").collect();
        assert_eq!(inserts.len(), 50);
        assert_eq!(deletes.len(), 10);
    }

    #[engine_test]
    pub fn delete_single_thread(engine: &dyn ConnectorTestEngine) {
        delete_test(engine, 1);
    }

    #[engine_test]
    pub fn delete_multi_thread(engine: &dyn ConnectorTestEngine) {
        delete_test(engine, 4);
    }

    fn non_indexed_insert_test(engine: &dyn ConnectorTestEngine, threads: usize) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let records = make_records(100);
        let batch = build_non_indexed_batch(engine, &records, 1);
        let mut endpoint = make_endpoint(threads, &table_uri, false);

        encode_batch(&mut endpoint, &batch);

        let output = read_output(&table_uri);
        assert_eq!(output.len(), 100);
        for rec in &output {
            assert_eq!(rec.__feldera_op, "i");
        }
        let output_data = updates_zset(output.iter().map(|r| r.to_data_record()));
        assert_eq!(output_data, values_zset(&records));
    }

    #[engine_test]
    pub fn non_indexed_insert_single_thread(engine: &dyn ConnectorTestEngine) {
        non_indexed_insert_test(engine, 1);
    }

    #[test]
    fn test_non_indexed_rejects_multi_thread() {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let key_schema = None;
        let result = DeltaTableWriter::new(
            EndpointId::default(),
            "test_endpoint",
            &DeltaTableWriterConfig {
                variant_encoding: Default::default(),
                uri: table_uri,
                mode: DeltaTableWriteMode::Truncate,
                max_retries: Some(0),
                threads: Some(4),
                auto_compact: false,

                object_store_config: Default::default(),
                checkpoint_interval: None,
                log_retention_duration: None,
                update_mode: Default::default(),
                lookup_chunk_size: feldera_types::size::ConfigSize::from_mib(1),
                max_concurrent_probes: 4,
                enable_expired_log_cleanup: None,
            },
            &key_schema,
            &value_relation(),
            Weak::new(),
            CancellationToken::new(),
            false,
            false,
            true,
            None,
            Default::default(),
        );
        assert!(
            result.is_err(),
            "threads > 1 without key_schema should be rejected"
        );
    }

    fn empty_batch_test(engine: &dyn ConnectorTestEngine, threads: usize) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let batch = build_insert_batch(engine, &[]);
        let mut endpoint = make_endpoint(threads, &table_uri, true);

        // Should not crash on empty batch.
        encode_batch(&mut endpoint, &batch);

        let output = read_output(&table_uri);
        assert_eq!(output.len(), 0);
    }

    #[engine_test]
    pub fn empty_batch_single_thread(engine: &dyn ConnectorTestEngine) {
        empty_batch_test(engine, 1);
    }

    #[engine_test]
    pub fn empty_batch_multi_thread(engine: &dyn ConnectorTestEngine) {
        empty_batch_test(engine, 4);
    }

    fn multiple_batches_test(engine: &dyn ConnectorTestEngine, threads: usize) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let mut endpoint = make_endpoint(threads, &table_uri, true);

        // Batch 1: insert 50 records
        let records = make_records(50);
        let insert_batch = build_insert_batch(engine, &records);
        encode_batch(&mut endpoint, &insert_batch);

        // Batch 2: insert 50 more records (ids 50..100)
        let more_records: Vec<Value> = (50..100).map(make_record).collect();
        let insert_batch2 = build_insert_batch(engine, &more_records);
        encode_batch(&mut endpoint, &insert_batch2);

        // Batch 3: upsert records 0..5
        let updates: Vec<_> = (0..5)
            .map(|i| {
                let old = records[i].clone();
                let new = {
                    let mut row = old.clone();
                    row["boolean"] = json!(!old["boolean"].as_bool().unwrap());
                    row["int"] = json!(old["int"].as_i64().unwrap() + 1000);
                    row["string"] = json!(format!("updated_{}", bigint(&old)));
                    row
                };
                (old, new)
            })
            .collect();
        let upsert_batch = build_upsert_batch(engine, &updates);
        encode_batch(&mut endpoint, &upsert_batch);

        // Batch 4: delete records 90..100
        let to_delete: Vec<_> = more_records[40..50].to_vec();
        let delete_batch = build_delete_batch(engine, &to_delete);
        encode_batch(&mut endpoint, &delete_batch);

        let output = read_output(&table_uri);
        let inserts = output.iter().filter(|r| r.__feldera_op == "i").count();
        let upserts = output.iter().filter(|r| r.__feldera_op == "u").count();
        let deletes = output.iter().filter(|r| r.__feldera_op == "d").count();

        assert_eq!(inserts, 100); // 50 + 50
        assert_eq!(upserts, 5);
        assert_eq!(deletes, 10);
    }

    #[engine_test]
    pub fn multiple_batches_single_thread(engine: &dyn ConnectorTestEngine) {
        multiple_batches_test(engine, 1);
    }

    #[engine_test]
    pub fn multiple_batches_multi_thread(engine: &dyn ConnectorTestEngine) {
        multiple_batches_test(engine, 4);
    }

    /// Replacing the opened table directory with a file makes the writer report its path.
    #[engine_test]
    pub fn delta_table_output_redacts_failed_write_path(engine: &dyn ConnectorTestEngine) {
        let dir = TempDir::new().unwrap();
        let table = dir.path().join("private-delta-table");
        let uri = table.to_str().unwrap();
        let mut endpoint = make_endpoint(1, uri, true);
        let reference = "${secret:kubernetes:delta/output_path}";
        endpoint.inner.redactor.register(reference, uri);
        std::fs::remove_dir_all(&table).unwrap();
        std::fs::write(&table, b"").unwrap();

        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        let batch = build_insert_batch(engine, &make_records(1));
        let text = endpoint.encode(batch).unwrap_err().to_string();
        assert!(text.contains("write task(s) failed"), "{text}");
        assert!(text.contains(reference) && !text.contains(uri), "{text}");
    }

    /// Write to a read-only directory should fail with no retries.
    #[engine_test]
    pub fn write_failure_readonly_dir(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        // Create the endpoint first (needs writable dir to create the table).
        let records = make_records(10);
        let batch = build_insert_batch(engine, &records);
        let mut endpoint = make_endpoint(1, &table_uri, true);

        // Make directory read-only to trigger write failure.
        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();

        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        let result = endpoint.encode(batch);

        // Restore permissions before asserting (so TempDir cleanup succeeds).
        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();

        assert!(result.is_err(), "write to read-only dir should fail");
    }

    /// The healths reported from the `from`th on: `Err(description)` when unhealthy.
    fn healths_since(endpoint: &DeltaTableWriter, from: usize) -> Vec<Result<(), String>> {
        use feldera_types::adapter_stats::ConnectorHealthStatus;
        endpoint.inner.health_log.lock().unwrap()[from..]
            .iter()
            .map(|health| match health.status {
                ConnectorHealthStatus::Healthy => Ok(()),
                ConnectorHealthStatus::Unhealthy => {
                    Err(health.description.clone().unwrap_or_default())
                }
            })
            .collect()
    }

    /// Last reported health: `Err(description)` when unhealthy.
    fn last_health(endpoint: &DeltaTableWriter) -> Result<(), String> {
        healths_since(endpoint, 0).pop().unwrap()
    }

    /// Asserts that no reported health describes a batch that the connector gave up: the loss
    /// is an error, and health is for retries that lose nothing.
    fn assert_loss_not_in_health(endpoint: &DeltaTableWriter) {
        let healths = healths_since(endpoint, 0);
        assert!(
            healths
                .iter()
                .all(|health| health.as_ref().err().is_none_or(|d| !d.contains("gave up"))),
            "{healths:?}"
        );
    }

    /// Encodes `batch`, which fails again, and checks that its retries make the connector
    /// unhealthy, and that the connector is healthy when it gives the batch up.
    fn assert_retry_is_unhealthy(endpoint: &mut DeltaTableWriter, batch: &Arc<dyn SerBatchReader>) {
        let reported = endpoint.inner.health_log.lock().unwrap().len();
        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        let _ = endpoint.encode(batch.clone());
        endpoint.consumer().batch_end();
        let healths = healths_since(endpoint, reported);
        assert!(
            healths.first().is_some_and(Result::is_err) && healths.last() == Some(&Ok(())),
            "{healths:?}"
        );
        assert_loss_not_in_health(endpoint);
    }

    /// After `max_retries`, the write fails.  That is an error, not a change of health, and the
    /// next commit is healthy.
    #[engine_test]
    pub fn retry_exhaustion(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let records = make_records(10);
        let batch = build_insert_batch(engine, &records);

        // Create endpoint with max_retries=1.
        let key_schema = Some(key_relation());
        let mut endpoint = DeltaTableWriter::new(
            EndpointId::default(),
            "test_endpoint",
            &DeltaTableWriterConfig {
                variant_encoding: Default::default(),
                uri: table_uri.clone(),
                mode: DeltaTableWriteMode::Truncate,
                max_retries: Some(1),
                threads: Some(1),
                auto_compact: false,

                object_store_config: Default::default(),
                checkpoint_interval: None,
                log_retention_duration: None,
                update_mode: Default::default(),
                lookup_chunk_size: feldera_types::size::ConfigSize::from_mib(1),
                max_concurrent_probes: 4,
                enable_expired_log_cleanup: None,
            },
            &key_schema,
            &value_relation(),
            Weak::new(),
            CancellationToken::new(),
            false,
            true,
            true,
            None,
            Default::default(),
        )
        .expect("failed to create endpoint");

        // Make directory read-only to trigger write failure.
        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();

        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        let result = endpoint.encode(batch.clone());

        result.expect_err("should fail after exhausting retries");
        assert_loss_not_in_health(&endpoint);
        endpoint.consumer().batch_end();

        assert_retry_is_unhealthy(&mut endpoint, &batch);
        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();

        encode_batch(&mut endpoint, &batch);
        assert_eq!(read_output(&table_uri).len(), records.len());
        assert_eq!(last_health(&endpoint), Ok(()));
    }

    /// After `max_retries`, the commit fails.  That is an error, not a change of health, and the
    /// next commit is healthy.
    #[engine_test]
    pub fn commit_retry_exhaustion(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let records = make_records(10);
        let batch = build_insert_batch(engine, &records);
        let mut endpoint = make_endpoint_with_retries(
            1,
            &table_uri,
            true,
            DeltaTableWriteMode::Truncate,
            false,
            Some(1),
        );

        // Only the log is read-only, so the write succeeds and the commit fails.
        let version = endpoint.task.delta_table.version().unwrap();
        let log_dir = table_dir.path().join("_delta_log");
        std::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        endpoint.encode(batch.clone()).unwrap();
        endpoint.consumer().batch_end();

        assert_loss_not_in_health(&endpoint);
        assert_eq!(endpoint.task.delta_table.version(), Some(version));

        assert_retry_is_unhealthy(&mut endpoint, &batch);
        std::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

        encode_batch(&mut endpoint, &batch);
        assert_eq!(endpoint.task.delta_table.version(), Some(version + 1));
        assert_eq!(last_health(&endpoint), Ok(()));
    }

    /// After `max_retries`, a merge fails.  That is an error, not a change of health, and the
    /// next merge that commits is healthy.
    #[engine_test]
    pub fn merge_retry_exhaustion(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let uri = table_dir.path().to_str().unwrap();
        let records = make_records(10);
        let batch = build_insert_batch(engine, &records);
        let mut endpoint =
            make_merge_endpoint_ex(uri, DeltaTableWriteMode::Append, 1 << 20, 1, key_relation());

        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        let result = endpoint.encode(batch.clone());

        result.expect_err("should fail after exhausting retries");
        assert_loss_not_in_health(&endpoint);
        endpoint.consumer().batch_end();

        assert_retry_is_unhealthy(&mut endpoint, &batch);
        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();

        // Deletes of keys that the table does not have commit nothing.
        let version = endpoint.task.delta_table.version();
        encode_batch(&mut endpoint, &build_delete_batch(engine, &records));
        assert_eq!(endpoint.task.delta_table.version(), version);

        encode_batch(&mut endpoint, &batch);
        assert_eq!(read_merge_output(uri).len(), records.len());
        assert_eq!(last_health(&endpoint), Ok(()));
    }

    /// `log_retention_duration` and `enable_expired_log_cleanup` should land on the created
    /// Delta table's metadata when set, and be absent when not set.
    #[test]
    fn test_log_retention_table_properties() {
        use deltalake::open_table;
        use feldera_storage::tokio::TOKIO;
        use std::time::Duration;

        // Case 1: neither option set — neither property should appear in the table metadata.
        // `TempDir` is kept in scope until end of test; its `Drop` removes the directory once
        // both `_endpoint` and the `open_table` future have finished using it.
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let _endpoint = make_endpoint(1, &table_uri, true);

        let url = url::Url::from_file_path(&table_uri).unwrap();
        let table = TOKIO.block_on(async move { open_table(url).await.unwrap() });
        let config = table.snapshot().unwrap().table_config();
        assert!(
            config.log_retention_duration.is_none(),
            "logRetentionDuration should not be set when option is unset"
        );
        assert!(
            config.enable_expired_log_cleanup.is_none(),
            "enableExpiredLogCleanup should not be set when option is unset"
        );

        // Case 2: both options set — both properties should be reflected in the table metadata.
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let _endpoint = DeltaTableWriter::new(
            EndpointId::default(),
            "test_endpoint",
            &DeltaTableWriterConfig {
                variant_encoding: Default::default(),
                uri: table_uri.clone(),
                mode: DeltaTableWriteMode::Truncate,
                max_retries: Some(0),
                threads: Some(1),
                auto_compact: false,

                object_store_config: Default::default(),
                checkpoint_interval: None,
                log_retention_duration: Some("interval 7 days".to_string()),
                update_mode: Default::default(),
                lookup_chunk_size: feldera_types::size::ConfigSize::from_mib(1),
                max_concurrent_probes: 4,
                enable_expired_log_cleanup: Some(false),
            },
            &Some(key_relation()),
            &value_relation(),
            Weak::new(),
            CancellationToken::new(),
            false,
            true,
            true,
            None,
            Default::default(),
        )
        .expect("failed to create endpoint");

        let url = url::Url::from_file_path(&table_uri).unwrap();
        let table = TOKIO.block_on(async move { open_table(url).await.unwrap() });
        let config = table.snapshot().unwrap().table_config();
        assert_eq!(
            config.log_retention_duration,
            Some(Duration::from_secs(7 * 24 * 60 * 60)),
            "logRetentionDuration should match the configured interval",
        );
        assert_eq!(
            config.enable_expired_log_cleanup,
            Some(false),
            "enableExpiredLogCleanup should be set to false",
        );
    }

    /// Verify that threads=0 is rejected in config validation.
    #[test]
    fn test_threads_zero_rejected() {
        let config = DeltaTableWriterConfig {
            variant_encoding: Default::default(),
            uri: "/tmp/test".to_string(),
            mode: DeltaTableWriteMode::Truncate,
            max_retries: Some(0),
            threads: Some(0),
            auto_compact: false,

            object_store_config: Default::default(),
            checkpoint_interval: None,
            log_retention_duration: None,
            update_mode: Default::default(),
            lookup_chunk_size: feldera_types::size::ConfigSize::from_mib(1),
            max_concurrent_probes: 4,
            enable_expired_log_cleanup: None,
        };
        assert!(config.validate().is_err());
    }

    pub(super) fn records_written(endpoint: &DeltaTableWriter) -> u64 {
        endpoint.inner.records_written.load(Ordering::Relaxed)
    }

    /// Merge mode must report progress the way cdc does, or a long flush looks idle.
    ///
    /// Both sides count: a flush that only supersedes rows appends nothing, and reporting
    /// just the appends would show no progress at all while it works.
    #[engine_test]
    pub fn merge_reports_the_rows_it_writes(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();
        let mut endpoint = make_merge_endpoint(&table_uri, DeltaTableWriteMode::Append);

        let records = make_records(10);
        assert_eq!(records_written(&endpoint), 0);
        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        endpoint
            .encode(build_insert_batch(engine, &records))
            .unwrap();
        assert_eq!(records_written(&endpoint), 10, "ten rows appended");
        endpoint.consumer().batch_end();
        assert_eq!(records_written(&endpoint), 0);

        // Deleting supersedes the row in the table without appending one.
        endpoint.consumer().batch_start(1, OutputBatchType::Delta);
        endpoint
            .encode(build_delete_batch(engine, &records[..4]))
            .unwrap();
        assert_eq!(
            records_written(&endpoint),
            4,
            "a delete-only flush must report the rows it tombstoned"
        );
        endpoint.consumer().batch_end();
        assert_eq!(records_written(&endpoint), 0);
    }

    #[engine_test]
    pub fn progress_counter_single_thread(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let records = make_records(100);
        let batch = build_insert_batch(engine, &records);
        let mut endpoint = make_endpoint(1, &table_uri, true);

        assert_eq!(records_written(&endpoint), 0);
        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        endpoint.encode(batch.clone()).unwrap();
        assert_eq!(records_written(&endpoint), 100);
        endpoint.consumer().batch_end();
        assert_eq!(records_written(&endpoint), 0);
    }

    #[engine_test]
    pub fn progress_counter_multi_thread(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let records = make_records(100);
        let batch = build_insert_batch(engine, &records);
        let mut endpoint = make_endpoint(4, &table_uri, true);

        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        endpoint.encode(batch.clone()).unwrap();
        assert_eq!(records_written(&endpoint), 100);
        endpoint.consumer().batch_end();
        assert_eq!(records_written(&endpoint), 0);
    }

    #[engine_test]
    pub fn progress_counter_empty_batch(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let batch = build_insert_batch(engine, &[]);
        let mut endpoint = make_endpoint(1, &table_uri, true);

        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        endpoint.encode(batch.clone()).unwrap();
        assert_eq!(records_written(&endpoint), 0);
        endpoint.consumer().batch_end();
        assert_eq!(records_written(&endpoint), 0);
    }

    #[engine_test]
    pub fn progress_counter_multiple_batches(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let mut endpoint = make_endpoint(1, &table_uri, true);

        // Batch 1: 50 records.
        let records1 = make_records(50);
        let batch1 = build_insert_batch(engine, &records1);
        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        endpoint.encode(batch1.clone()).unwrap();
        assert_eq!(records_written(&endpoint), 50);
        endpoint.consumer().batch_end();
        assert_eq!(records_written(&endpoint), 0);

        // Batch 2: 30 records (ids 50..80).
        let records2: Vec<_> = (50..80).map(make_record).collect();
        let batch2 = build_insert_batch(engine, &records2);
        endpoint.consumer().batch_start(1, OutputBatchType::Delta);
        endpoint.encode(batch2.clone()).unwrap();
        assert_eq!(records_written(&endpoint), 30);
        endpoint.consumer().batch_end();
        assert_eq!(records_written(&endpoint), 0);
    }

    #[engine_test]
    pub fn progress_counter_resets_on_batch_start(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let records = make_records(50);
        let batch = build_insert_batch(engine, &records);
        let mut endpoint = make_endpoint(1, &table_uri, true);

        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        endpoint.encode(batch.clone()).unwrap();
        assert_eq!(records_written(&endpoint), 50);

        // batch_start without batch_end resets the counter.
        endpoint.consumer().batch_start(1, OutputBatchType::Delta);
        assert_eq!(records_written(&endpoint), 0);
    }

    #[engine_test]
    pub fn progress_counter_resets_on_write_failure(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let records = make_records(10);
        let batch = build_insert_batch(engine, &records);
        let mut endpoint = make_endpoint(1, &table_uri, true);

        // Make directory read-only to trigger write failure.
        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();

        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        let result = endpoint.encode(batch);

        // Restore permissions before asserting.
        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();

        assert!(result.is_err());
        // encode() resets progress to 0 on failure.
        assert_eq!(records_written(&endpoint), 0);
    }

    #[engine_test]
    pub fn progress_counter_resets_after_retries(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        let records = make_records(10);
        let batch = build_insert_batch(engine, &records);

        let key_schema = Some(key_relation());
        let mut endpoint = DeltaTableWriter::new(
            EndpointId::default(),
            "test_endpoint",
            &DeltaTableWriterConfig {
                variant_encoding: Default::default(),
                uri: table_uri.clone(),
                mode: DeltaTableWriteMode::Truncate,
                max_retries: Some(1),
                threads: Some(1),
                auto_compact: false,

                object_store_config: Default::default(),
                checkpoint_interval: None,
                log_retention_duration: None,
                update_mode: Default::default(),
                lookup_chunk_size: feldera_types::size::ConfigSize::from_mib(1),
                max_concurrent_probes: 4,
                enable_expired_log_cleanup: None,
            },
            &key_schema,
            &value_relation(),
            Weak::new(),
            CancellationToken::new(),
            false,
            true,
            true,
            None,
            Default::default(),
        )
        .expect("failed to create endpoint");

        // Make directory read-only to trigger write failure with retries.
        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();

        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        let result = endpoint.encode(batch);

        // Restore permissions.
        std::fs::set_permissions(table_dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();

        assert!(result.is_err(), "should fail after exhausting retries");
        // encode() resets progress to 0 after all ranges fail.
        assert_eq!(records_written(&endpoint), 0);
    }

    #[engine_test]
    pub fn progress_large_batch_increments(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        // Use > CHUNK_SIZE records to trigger multiple flush_chunk calls.
        let num = super::CHUNK_SIZE + 500;
        let records = make_records(num);
        let batch = build_insert_batch(engine, &records);
        let mut endpoint = make_endpoint(1, &table_uri, true);

        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        endpoint.encode(batch.clone()).unwrap();
        assert_eq!(records_written(&endpoint), num as u64);

        // Verify data was written correctly.
        endpoint.consumer().batch_end();
        assert_eq!(records_written(&endpoint), 0);
        let output = read_output(&table_uri);
        assert_eq!(output.len(), num);
    }

    /// Simulate a pipeline restart: drop the first endpoint, create a new one
    /// on the same table with `continue_previous_state=true`. Data written before the
    /// restart must survive.
    #[engine_test]
    pub fn truncate_preserves_data_across_restart(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        // First start: write 50 records.
        let records = make_records(50);
        let batch = build_insert_batch(engine, &records);
        {
            let mut endpoint =
                make_endpoint_ex(1, &table_uri, true, DeltaTableWriteMode::Truncate, false);
            encode_batch(&mut endpoint, &batch);
        }

        assert_eq!(read_delta_output(&table_uri).len(), 50);

        // Restart: create a new endpoint with continue_previous_state=true.
        let more_records: Vec<Value> = (50..80).map(make_record).collect();
        let batch2 = build_insert_batch(engine, &more_records);
        {
            let mut endpoint =
                make_endpoint_ex(1, &table_uri, true, DeltaTableWriteMode::Truncate, true);
            encode_batch(&mut endpoint, &batch2);
        }

        // All 80 records (50 original + 30 new) must be present in the
        // delta log.  read_delta_output reads through the log, so orphaned
        // parquet files left by SaveMode::Overwrite are not counted.
        let output = read_delta_output(&table_uri);
        assert_eq!(output.len(), 80);
    }

    /// First-start truncation still clears pre-existing data.
    #[engine_test]
    pub fn truncate_clears_data_on_first_start(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        // Seed the table via a first endpoint (simulates pre-existing data).
        let records = make_records(50);
        let batch = build_insert_batch(engine, &records);
        {
            let mut endpoint =
                make_endpoint_ex(1, &table_uri, true, DeltaTableWriteMode::Truncate, false);
            encode_batch(&mut endpoint, &batch);
        }
        assert_eq!(read_output(&table_uri).len(), 50);

        // New pipeline start (continue_previous_state=false) with truncate: old data is wiped.
        let new_records: Vec<Value> = (100..110).map(make_record).collect();
        let batch2 = build_insert_batch(engine, &new_records);
        {
            let mut endpoint =
                make_endpoint_ex(1, &table_uri, true, DeltaTableWriteMode::Truncate, false);
            encode_batch(&mut endpoint, &batch2);
        }

        // Only the 10 new records should be present in the delta table snapshot.
        // (Orphaned parquet files from the truncated table may still exist on
        // disk, so we read through the delta log rather than scanning all files.)
        let output = read_delta_output(&table_uri);
        assert_eq!(output.len(), 10);
    }

    /// `error_if_exists` mode must not fail on restart.
    #[engine_test]
    pub fn error_if_exists_succeeds_on_restart(engine: &dyn ConnectorTestEngine) {
        let table_dir = TempDir::new().unwrap();
        let table_uri = table_dir.path().display().to_string();

        // First start: create table.
        {
            let mut endpoint = make_endpoint_ex(
                1,
                &table_uri,
                true,
                DeltaTableWriteMode::ErrorIfExists,
                false,
            );
            let batch = build_insert_batch(engine, &make_records(10));
            encode_batch(&mut endpoint, &batch);
        }

        // Restart: should open the existing table without error.
        let endpoint = make_endpoint_ex(
            1,
            &table_uri,
            true,
            DeltaTableWriteMode::ErrorIfExists,
            true,
        );
        drop(endpoint);
    }

    /// Merge mode keyed on `int`.
    #[engine_test]
    pub fn merge_keyed_on_int(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "int");
    }

    /// Merge mode keyed on `string`.
    #[engine_test]
    pub fn merge_keyed_on_string(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "string");
    }

    /// Merge mode keyed on `binary`.
    #[engine_test]
    pub fn merge_keyed_on_binary(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "binary");
    }

    /// Merge mode keyed on `timestamp_ntz`.
    #[engine_test]
    pub fn merge_keyed_on_timestamp(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "timestamp_ntz");
    }

    /// Merge mode keyed on `decimal_10_3`.
    #[engine_test]
    pub fn merge_keyed_on_decimal(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "decimal_10_3");
    }

    /// Merge mode keyed on `uuid`.
    #[engine_test]
    pub fn merge_keyed_on_uuid(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "uuid");
    }

    /// Merge mode keyed on `date`.
    #[engine_test]
    pub fn merge_keyed_on_date(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "date");
    }

    /// Merge mode keyed on `struct1`.
    #[engine_test]
    pub fn merge_keyed_on_row(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "struct1");
    }

    /// Merge mode keyed on `double`.
    #[engine_test]
    pub fn merge_keyed_on_double(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "double");
    }

    /// Merge mode keyed on `float`.
    #[engine_test]
    pub fn merge_keyed_on_float(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "float");
    }

    /// Merge mode keyed on `tinyint`.
    #[engine_test]
    pub fn merge_keyed_on_tinyint(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "tinyint");
    }

    /// Merge mode keyed on `smallint`.
    #[engine_test]
    pub fn merge_keyed_on_smallint(engine: &dyn ConnectorTestEngine) {
        merge_key_type_case(engine, "smallint");
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod part_file_tests {
    use super::check_part_file;

    /// A part may report only files inside the table.
    #[test]
    fn part_files_stay_in_the_table() {
        for path in [
            "part-00000-1.snappy.parquet",
            "year=2026/part-00000-1.snappy.parquet",
            "a%20b.parquet",
            "ts=2026-01-01%2010%3A00%3A00/part-00000-1.snappy.parquet",
        ] {
            check_part_file(path).unwrap();
        }
        for path in [
            "",
            "/etc/passwd",
            "../outside.parquet",
            "year=2026/../../outside.parquet",
            "%2e%2e/outside.parquet",
            "..\\outside.parquet",
            "s3://other-bucket/file.parquet",
            "file:///etc/passwd",
            "//host/file.parquet",
            "./part-00000-1.snappy.parquet",
            "year=2026//part-00000-1.snappy.parquet",
            "x/..%2f..%2foutside.parquet",
            "x/%2e%2e%2f%2e%2e%2foutside.parquet",
            "%2fetc/passwd",
            "x%5c..%5c..%5coutside.parquet",
            "s3%3a//other-bucket/file.parquet",
            "c:%5cwindows%5cfile.parquet",
        ] {
            assert!(check_part_file(path).is_err(), "{path:?}");
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod open_retry_tests {
    use super::{DEFAULT_OPEN_RETRIES, open_with_retry, permanent_open_error};
    use deltalake::DeltaTableError;
    use deltalake::kernel::{DataType, StructField};
    use deltalake::operations::create::CreateBuilder;
    use deltalake::protocol::SaveMode;
    use std::future::pending;
    use std::time::Duration;
    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;

    fn error(text: &str) -> DeltaTableError {
        DeltaTableError::Generic(text.to_string())
    }

    /// Every error is retried, including ones that look permanent, such as the 403 seen in
    /// Antithesis while a network fault cut S3 off.
    #[tokio::test(start_paused = true)]
    async fn every_error_is_retried() {
        let mut errors = vec![
            error("Server returned non-2xx status code: 403 Forbidden: InvalidAccessKeyId"),
            error("Generic S3 error: HTTP error: request or response body error"),
        ];
        let mut attempts = 0;
        let table = open_with_retry(
            "output",
            "s3://bucket/table",
            None,
            &CancellationToken::new(),
            |_| None,
            || {
                attempts += 1;
                let result = errors.pop().map_or(Ok(42), Err);
                async move { result }
            },
        )
        .await
        .unwrap();
        assert_eq!((table, attempts), (42, 3));
    }

    #[tokio::test(start_paused = true)]
    async fn an_attempt_that_hangs_is_retried() {
        let mut attempts = 0;
        let table = open_with_retry(
            "output",
            "s3://bucket/table",
            None,
            &CancellationToken::new(),
            |_| None,
            || {
                attempts += 1;
                let hang = attempts == 1;
                async move {
                    if hang {
                        pending::<()>().await;
                    }
                    Ok::<_, DeltaTableError>(42)
                }
            },
        )
        .await
        .unwrap();
        assert_eq!((table, attempts), (42, 2));
    }

    /// Without `max_retries`, the open still fails eventually, so that the pipeline reports
    /// the error instead of initializing forever.
    #[tokio::test(start_paused = true)]
    async fn retries_are_bounded_by_default() {
        let mut attempts = 0;
        let e = open_with_retry::<(), _, _, _>(
            "output",
            "s3://bucket/table",
            None,
            &CancellationToken::new(),
            |_| None,
            || {
                attempts += 1;
                async { Err(error("wrong credentials")) }
            },
        )
        .await
        .unwrap_err();
        assert_eq!(attempts, DEFAULT_OPEN_RETRIES + 1);
        assert!(e.to_string().contains("wrong credentials"), "{e}");
    }

    #[tokio::test(start_paused = true)]
    async fn max_retries_bounds_the_retries() {
        let mut attempts = 0;
        open_with_retry::<(), _, _, _>(
            "output",
            "s3://bucket/table",
            Some(0),
            &CancellationToken::new(),
            |_| None,
            || {
                attempts += 1;
                async { Err(error("wrong credentials")) }
            },
        )
        .await
        .unwrap_err();
        assert_eq!(attempts, 1);
    }

    /// The error text can quote a data file path, so it goes to `debug` only.
    #[tokio::test(start_paused = true)]
    async fn a_retry_logs_the_error_text_at_debug_only() {
        let log = crate::test::log_capture::Log::default();
        let _guard = log.set_default();
        open_with_retry::<(), _, _, _>(
            "output",
            "s3://bucket/table",
            Some(1),
            &CancellationToken::new(),
            |_| None,
            || async { Err(error("cannot read year=2026/customer=42/part-0.parquet")) },
        )
        .await
        .unwrap_err();
        let (info, debug) = (log.info_and_above(), log.debug());
        // The URI can hold partition values too: `debug` only.
        assert!(info.contains("output: error creating or opening"), "{info}");
        assert!(!info.contains("s3://bucket/table"), "{info}");
        assert!(!info.contains("customer=42"), "{info}");
        assert!(debug.contains("s3://bucket/table"), "{debug}");
        assert!(debug.contains("customer=42"), "{debug}");
    }

    /// A large `max_retries` keeps the backoff at its cap, rather than overflowing it.
    #[tokio::test(start_paused = true)]
    async fn many_retries_keep_the_backoff_capped() {
        let start = feldera_adapterlib::test::paused_now();
        let mut attempts = 0;
        open_with_retry::<(), _, _, _>(
            "output",
            "s3://bucket/table",
            Some(70),
            &CancellationToken::new(),
            |_| None,
            || {
                attempts += 1;
                async { Err(error("wrong credentials")) }
            },
        )
        .await
        .unwrap_err();
        assert_eq!(attempts, 71);
        // 1 + 2 + 4 + 8 s, then 66 retries at the 10 s cap.
        assert_eq!(
            feldera_adapterlib::test::paused_now() - start,
            Duration::from_secs(15 + 66 * 10)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_permanent_error_is_not_retried() {
        let mut attempts = 0;
        let e = open_with_retry::<(), _, _, _>(
            "output",
            "s3://bucket/table",
            None,
            &CancellationToken::new(),
            |_| Some("cannot work".to_string()),
            || {
                attempts += 1;
                async { Err(error("wrong configuration")) }
            },
        )
        .await
        .unwrap_err();
        assert_eq!(attempts, 1);
        assert_eq!(e.to_string(), "cannot work");
    }

    /// `mode = error_if_exists` on an existing table fails at once.  This also pins the
    /// delta-rs message that [`TABLE_ALREADY_EXISTS`] matches.
    #[tokio::test]
    async fn an_existing_table_with_error_if_exists_fails_at_once() {
        let dir = TempDir::new().unwrap();
        let uri = dir.path().display().to_string();
        let create = |save_mode| {
            CreateBuilder::new()
                .with_location(uri.clone())
                .with_save_mode(save_mode)
                .with_columns(vec![StructField::new("id", DataType::LONG, true)])
                .into_future()
        };
        create(SaveMode::ErrorIfExists).await.unwrap();
        let already_exists = create(SaveMode::ErrorIfExists).await.map(drop).unwrap_err();

        // Each attempt is ready at once, so none can run into its timeout.
        let mut results = vec![Ok(()), Err(already_exists)];
        let e = open_with_retry(
            "output",
            &uri,
            None,
            &CancellationToken::new(),
            |e| permanent_open_error(e, SaveMode::ErrorIfExists),
            || std::future::ready(results.pop().unwrap()),
        )
        .await
        .expect_err("the error was retried");
        assert!(e.to_string().contains("error_if_exists"), "{e}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_shutdown_stops_the_retries() {
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        let e = open_with_retry::<(), _, _, _>(
            "output",
            "s3://bucket/table",
            None,
            &shutdown,
            |_| None,
            || async { Err(error("wrong credentials")) },
        )
        .await
        .unwrap_err();
        assert!(e.to_string().contains("shutting down"), "{e}");
    }
}
