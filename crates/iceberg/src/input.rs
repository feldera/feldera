use crate::catalog::{apply_fileio_defaults, storage_factory, CatalogConfig};
use crate::groups::{chunk_ranges, SnapshotGroups, SnapshotGroupsProvider, SnapshotPosition};
use crate::iceberg_input_serde_config;
use crate::share::{IcebergShareTableProvider, ShareReporter};
use anyhow::{anyhow, bail, Error as AnyError, Result as AnyResult};
use atomic::Atomic;
use bytemuck::NoUninit;
use datafusion::arrow::array::{AsArray, BooleanArray};
use datafusion::arrow::compute::{cast, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Int64Type, Schema as ArrowSchema};
use datafusion::catalog::TableProvider;
use datafusion::common::arrow::array::RecordBatch;
use datafusion::common::DataFusionError;
use datafusion::prelude::{DataFrame, SQLOptions, SessionConfig, SessionContext};
use feldera_adapterlib::diagnostic::{redact_controller_error, ConnectorDiagnostic};
use feldera_adapterlib::{
    catalog::{ArrowStream, InputCollectionHandle},
    errors::journal::ControllerError,
    format::{InputBuffer, ParseError, StagedInputBuffer},
    metrics::{ConnectorMetrics, ValueType},
    transport::{
        parse_resume_info, require_resume_features, DistributedInput, InputConsumer, InputEndpoint,
        InputQueue, InputQueueEntry, InputReader, InputReaderCommand, IntegratedInputEndpoint,
        Resume, Watermark,
    },
    utils::arrow_layout::order_columns,
    utils::arrow_timestamps::{check_timestamp_columns, timestamps_to_micros},
    utils::backoff::calculate_backoff_delay,
    utils::datafusion::{
        array_to_string, columns_referenced_by_expression, create_session_context_with,
        execute_query_collect, execute_singleton_query, quote_sql_identifier, timestamp_order_key,
        timestamp_to_sql_expression, validate_sql_expression, validate_timestamp_column,
        ColumnNameSet,
    },
    utils::job_queue::JobQueue,
    PipelineState,
};
use feldera_datetime::{DateTime, OffsetDateTime};
use feldera_storage::tokio::TOKIO;
use feldera_types::adapter_stats::ConnectorHealth;
use feldera_types::coordination::InputFloor;
use feldera_types::error::debug_detail;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::{
    config::{FtModel, PipelineConfig},
    program_schema::{Field, Relation},
    size::ConfigSize,
    transport::iceberg::{
        IcebergCatalogType, IcebergIngestMode, IcebergReaderConfig, IcebergTransactionMode,
    },
};
use futures_util::{stream, StreamExt, TryStreamExt};
use iceberg::{
    arrow::{ArrowReaderBuilder, ArrowReaderOptions},
    delete_vector::DeleteVector,
    io::{FileIO, FileIOBuilder, FileRead as _},
    metadata_columns::{RESERVED_FIELD_ID_FILE, RESERVED_FIELD_ID_POS},
    scan::{FileScanTask, FileScanTaskDeleteFile, FileScanTaskStream},
    spec::{
        DataContentType, DataFile, DataFileFormat, Manifest, ManifestContentType, ManifestEntryRef,
        ManifestFile, ManifestList, ManifestStatus, NameMapping, Operation,
        SchemaRef as IcebergSchemaRef, SnapshotRef, Struct, TableMetadata,
    },
    table::{StaticTable, Table as IcebergTable},
    Runtime, TableIdent,
};
use iceberg_datafusion::{IcebergDataFusionConfig, IcebergTableProvider};
use jiff::Timestamp;
use log::{debug, info, trace, warn};
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    hash::{DefaultHasher, Hash, Hasher},
    ops::Range,
    sync::Arc,
    thread,
};
use tokio::{
    select,
    sync::{
        mpsc,
        watch::{channel, Receiver, Sender},
    },
    time::sleep,
};
use url::Url;

/// SQL columns named by the connector's own `snapshot_filter` expression,
/// case-folded for matching. These are kept even when marked unused, so the
/// expression is guaranteed to resolve them (mirrors the Delta connector; for
/// the snapshot queries issued here a `where` clause could also reference
/// unprojected columns).
///
/// The filter is validated before columns are computed, so it parses here; a
/// parse error is therefore unreachable and contributes no columns rather
/// than failing the connector a second time.
fn config_referenced_columns(config: &IcebergReaderConfig) -> ColumnNameSet {
    let mut columns = BTreeSet::new();
    if let Some(filter) = &config.snapshot_filter {
        columns.extend(columns_referenced_by_expression(filter).unwrap_or_default());
    }
    ColumnNameSet::from_names(columns)
}

/// True if a column's *shape* allows omitting it: no user-visible result
/// depends on it (`unused`), and omitting it lets us substitute NULL or its
/// default value (it is nullable or has a default).
///
/// This is the shape-only rule; [`can_skip_column`] adds the
/// filter-reference check before a column is actually skipped.
fn is_unused_and_omittable(field: &Field) -> bool {
    field.unused && (field.columntype.nullable || field.default.is_some())
}

/// True if a column may actually be skipped: its shape permits omitting it
/// ([`is_unused_and_omittable`]) *and* the `snapshot_filter` expression does
/// not reference it.
fn can_skip_column(field: &Field, config_referenced: &ColumnNameSet) -> bool {
    is_unused_and_omittable(field) && !config_referenced.contains(&field.name.name())
}

/// SQL columns the connector reads, matched case-insensitively against
/// Iceberg column names. When the SQL table declaration sets the
/// `skip_unused_columns` property, skippable unused columns are removed.
fn used_sql_columns(schema: &Relation, config: &IcebergReaderConfig) -> ColumnNameSet {
    let skip = schema.skip_unused_columns();
    let config_referenced = config_referenced_columns(config);
    ColumnNameSet::from_names(
        schema
            .fields
            .iter()
            .filter(|f| !skip || !can_skip_column(f, &config_referenced))
            .map(|f| f.name.name()),
    )
}

/// Compute the subset of columns in the Iceberg table snapshot schema that
/// occur in the SQL table declaration (minus columns removed by
/// [`used_sql_columns`]), preserving the table schema's column order.
///
/// Snapshot queries select this subset instead of `*`, so the connector never
/// reads table columns the pipeline does not ingest. Besides being wasteful,
/// reading such columns can fail when their Arrow type is not supported by
/// the Feldera deserializer.
///
/// Iceberg schemas carry no case-sensitivity information, so column names are
/// matched in lowercased form (see [`ColumnNameSet`]).
fn used_columns(
    table_schema: &ArrowSchema,
    schema: &Relation,
    config: &IcebergReaderConfig,
) -> Vec<String> {
    let used = used_sql_columns(schema, config);
    table_schema
        .fields()
        .iter()
        .filter(|f| used.contains(f.name()))
        .map(|f| f.name().to_string())
        .collect()
}

/// Checks the TIMESTAMP columns that the connector reads, see
/// [`check_timestamp_columns`]. The connector does not read an unused column
/// that `skip_unused_columns` skips, so its type in the table does not matter.
fn check_used_timestamp_columns(
    table_schema: &ArrowSchema,
    schema: &Relation,
    config: &IcebergReaderConfig,
) -> Result<(), String> {
    let used = used_sql_columns(schema, config);
    let fields: Vec<Field> = schema
        .fields
        .iter()
        .filter(|f| used.contains(&f.name.name()))
        .cloned()
        .collect();
    check_timestamp_columns(&fields, table_schema)
}

/// Quoted, comma-separated column list for `select {} from snapshot` queries.
fn used_column_list(columns: &[String]) -> String {
    columns
        .iter()
        .map(quote_sql_identifier)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Current phase of an Iceberg table input connector.
#[derive(Copy, Clone, NoUninit)]
#[repr(u8)]
enum IcebergPhase {
    LoadingSnapshot = 0,
    Follow = 1,
    Completed = 2,
}

/// Prometheus-style metrics exported by the Iceberg input connector.
struct IcebergMetrics {
    /// Current phase of the connector (see [`IcebergPhase`]).
    phase: Atomic<IcebergPhase>,
    /// Unix epoch seconds when this run finished reading the snapshot; 0 if
    /// it has not, including after a resume past the snapshot.
    snapshot_completed_ts: AtomicU64,
    /// Total records this run loaded from the snapshot.
    snapshot_records_total: AtomicU64,
    /// Number of Feldera snapshot transactions started by this connector.
    snapshot_transaction_starts: AtomicU64,
    /// Sequence number of the ingested Iceberg snapshot;
    /// [`SEQUENCE_METRIC_UNSET`] until the snapshot has been read.
    last_ingested_sequence_number: AtomicU64,
    /// Number of Iceberg snapshots ingested in follow mode.
    follow_snapshots_total: AtomicU64,
    /// Total records ingested in follow mode (inserts plus deletes).
    follow_records_total: AtomicU64,
    /// Number of Feldera follow transactions started by this connector.
    follow_transaction_starts: AtomicU64,
    /// Sequence number the in-flight `catchup` transaction is catching up to;
    /// [`SEQUENCE_METRIC_UNSET`] when no catchup window is open.
    catchup_target_sequence_number: AtomicU64,
}

/// Sentinel stored in the sequence-number gauges before a value is available.
const SEQUENCE_METRIC_UNSET: u64 = u64::MAX;

impl IcebergMetrics {
    fn new() -> Self {
        Self {
            phase: Atomic::new(IcebergPhase::LoadingSnapshot),
            snapshot_completed_ts: AtomicU64::new(0),
            snapshot_records_total: AtomicU64::new(0),
            snapshot_transaction_starts: AtomicU64::new(0),
            last_ingested_sequence_number: AtomicU64::new(SEQUENCE_METRIC_UNSET),
            follow_snapshots_total: AtomicU64::new(0),
            follow_records_total: AtomicU64::new(0),
            follow_transaction_starts: AtomicU64::new(0),
            catchup_target_sequence_number: AtomicU64::new(SEQUENCE_METRIC_UNSET),
        }
    }

    fn set_catchup_target_sequence_number(&self, sequence_number: i64) {
        debug_assert!(
            sequence_number >= 0,
            "Iceberg sequence number must be non-negative"
        );
        self.catchup_target_sequence_number
            .store(sequence_number as u64, Ordering::Relaxed);
    }

    fn clear_catchup_target_sequence_number(&self) {
        self.catchup_target_sequence_number
            .store(SEQUENCE_METRIC_UNSET, Ordering::Relaxed);
    }

    fn catchup_target_sequence_number_metric(&self) -> f64 {
        match self.catchup_target_sequence_number.load(Ordering::Relaxed) {
            SEQUENCE_METRIC_UNSET => -1.0,
            sequence_number => sequence_number as f64,
        }
    }

    fn set_phase(&self, phase: IcebergPhase) {
        self.phase.store(phase, Ordering::Relaxed);
    }

    fn set_last_ingested_sequence_number(&self, sequence_number: i64) {
        debug_assert!(
            sequence_number >= 0,
            "Iceberg sequence number must be non-negative"
        );
        self.last_ingested_sequence_number
            .store(sequence_number as u64, Ordering::Relaxed);
    }

    fn last_ingested_sequence_number_metric(&self) -> f64 {
        match self.last_ingested_sequence_number.load(Ordering::Relaxed) {
            SEQUENCE_METRIC_UNSET => -1.0,
            sequence_number => sequence_number as f64,
        }
    }
}

impl ConnectorMetrics for IcebergMetrics {
    fn metrics(&self) -> Vec<(&'static str, &'static str, ValueType, f64)> {
        vec![
            (
                "input_connector_iceberg_phase",
                "Current phase: 0=loading_snapshot, 1=follow, 2=completed.",
                ValueType::Gauge,
                self.phase.load(Ordering::Relaxed) as u8 as f64,
            ),
            (
                "input_connector_iceberg_snapshot_completed_seconds",
                "Unix epoch seconds when this run finished reading the snapshot (0 if it has not, including after a resume past the snapshot).",
                ValueType::Gauge,
                self.snapshot_completed_ts.load(Ordering::Relaxed) as f64,
            ),
            (
                "input_connector_iceberg_snapshot_records_total",
                "Total records this run loaded from the snapshot (0 after a resume past the snapshot).",
                ValueType::Counter,
                self.snapshot_records_total.load(Ordering::Relaxed) as f64,
            ),
            (
                "input_connector_iceberg_snapshot_transaction_starts",
                "Number of Feldera snapshot transactions started by this connector.",
                ValueType::Counter,
                self.snapshot_transaction_starts.load(Ordering::Relaxed) as f64,
            ),
            (
                "input_connector_iceberg_last_ingested_sequence_number",
                "Sequence number of the Iceberg snapshot ingested by this connector (-1 if none yet).",
                ValueType::Gauge,
                self.last_ingested_sequence_number_metric(),
            ),
            (
                "input_connector_iceberg_follow_snapshots_total",
                "Number of Iceberg snapshots ingested in follow mode.",
                ValueType::Counter,
                self.follow_snapshots_total.load(Ordering::Relaxed) as f64,
            ),
            (
                "input_connector_iceberg_follow_records_total",
                "Total records ingested in follow mode (inserts plus deletes).",
                ValueType::Counter,
                self.follow_records_total.load(Ordering::Relaxed) as f64,
            ),
            (
                "input_connector_iceberg_follow_transaction_starts",
                "Number of Feldera follow transactions started by this connector.",
                ValueType::Counter,
                self.follow_transaction_starts.load(Ordering::Relaxed) as f64,
            ),
            (
                "input_connector_iceberg_catchup_target_sequence_number",
                "Sequence number the in-flight catchup transaction is catching up to (-1 if no catchup window is open).",
                ValueType::Gauge,
                self.catchup_target_sequence_number_metric(),
            ),
        ]
    }
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Whether a failed table open is a transient throttling error worth retrying,
/// as opposed to a permanent one.
///
/// iceberg-rust wraps the AWS SDK error as `ErrorKind::Unexpected` and exposes
/// the rate-limit code only in the message text, so match on that text.
fn is_retryable_open_error(message: &str) -> bool {
    // Lower-cased rate-limit codes/messages across catalogs (Glue, REST, S3
    // Tables). Full codes, not stems, so prose like "not throttled" won't match.
    const SIGNALS: [&str; 6] = [
        "throttlingexception",           // Glue / DynamoDB throttling
        "rate exceeded",                 // Glue throttling message
        "slowdown",                      // S3 "SlowDown"
        "too many requests",             // HTTP 429 (REST catalog)
        "requestlimitexceeded",          // generic AWS rate limit
        "provisionedthroughputexceeded", // DynamoDB-backed catalog
    ];
    let message = message.to_lowercase();
    SIGNALS.iter().any(|signal| message.contains(signal))
}

/// Whether a failed read can never succeed on a retry: an unsupported feature
/// (e.g. a VARIANT column), invalid data, or a missing file. Iceberg files never
/// change, so the last two stay that way. Checks the error types in the source
/// chain, never the text, which holds file paths. `typed_io` is false when an
/// I/O error can look like invalid data.
fn is_permanent_read_error(error: &AnyError, typed_io: bool) -> bool {
    use iceberg::ErrorKind::{DataInvalid, FeatureUnsupported};
    let permanent = |kind| kind == FeatureUnsupported || (typed_io && kind == DataInvalid);
    error.chain().any(|cause| {
        if let Some(e) = cause.downcast_ref::<iceberg::Error>() {
            permanent(e.kind())
        } else if let Some(e) = cause.downcast_ref::<opendal::Error>() {
            e.kind() == opendal::ErrorKind::NotFound
        } else if let Some(DataFusionError::Context(label, _)) = cause.downcast_ref() {
            // iceberg-datafusion keeps only the kind of an Iceberg error, as this label.
            [FeatureUnsupported, DataInvalid]
                .into_iter()
                .any(|kind| permanent(kind) && *label == format!("IcebergError({kind})"))
        } else {
            false
        }
    })
}

/// Whether a table at `metadata_location` is on the local disk, not an object store.
fn is_local_location(metadata_location: &str) -> bool {
    Url::parse(metadata_location).map_or(true, |url| url.scheme() == "file")
}

/// A DataFusion error, with the debug text that the snapshot path reports.
fn datafusion_read_error(error: DataFusionError) -> AnyError {
    let message = format!("{error:?}");
    AnyError::new(error).context(message)
}

/// `error` with `context`. The message is `context: error`, as before, and the
/// typed error stays in the chain for [`is_permanent_read_error`].
fn read_error<E>(error: E, context: impl std::fmt::Display) -> AnyError
where
    E: std::error::Error + Send + Sync + 'static,
{
    let message = format!("{context}: {error}");
    AnyError::new(error).context(message)
}

enum SnapshotDescr {
    /// Open the latest snapshot (default)
    Latest,
    /// Open specific snapshot id.
    SnapshotId(i64),
    /// Open
    Timestamp(DateTime),
}

/// Resume info persisted in each checkpoint for the Iceberg input connector.
///
/// The same JSON shape serves as both resume metadata and per-checkpoint
/// watermark metadata. Modeled on the Delta connector's `DeltaResumeInfo`:
/// `snapshot_id` plays the role Delta's table `version` does, pinning the
/// connector to one immutable snapshot across restarts, and is where a future
/// follow mode will record its position.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone)]
struct IcebergResumeInfo {
    /// Id of the pinned Iceberg snapshot. `None` before the snapshot is
    /// resolved.
    snapshot_id: Option<i64>,

    /// Exclusive upper bound of event timestamps already ingested from the
    /// pinned snapshot. Set only during an ordered read (`timestamp_column`);
    /// the connector resumes reading from this timestamp.
    ///
    /// Stored as the raw `cast(<ts> as string)` string;
    /// `timestamp_to_sql_expression` wraps it back into a SQL expression on
    /// resume.
    snapshot_timestamp: Option<String>,

    /// True once the pinned snapshot has been fully read.
    eoi: bool,

    /// True if the connector has read its initial snapshot, if any, and
    /// follows the table after `snapshot_id`, or from the table's first
    /// snapshot if `snapshot_id` is `None`.  On resume, it continues to follow
    /// the table without reading a snapshot.
    ///
    /// Without this, the state after following snapshot `snapshot_id` would
    /// look the same as a pinned snapshot that the connector has not read.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    following: bool,

    /// True if a distributed connector had requested the transaction for its
    /// share of the snapshot, which every host joins (see
    /// [`IcebergInputEndpointInner::start_distributed_snapshot_transaction`]).
    ///
    /// A host saves this state only if that transaction committed without its
    /// share, for example because the host failed.  The other hosts may then
    /// have finished their shares, and they will not join a new such
    /// transaction, so on resume this host reads its share in a transaction of
    /// its own.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    snapshot_started: bool,

    /// Last task that an unordered snapshot on one host read. A resume reads the tasks after it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_last_task: Option<SnapshotPosition>,

    /// Label of the snapshot transaction still open at `snapshot_last_task`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_transaction: Option<String>,
}

impl IcebergResumeInfo {
    /// Checkpoint taken before the connector started ingesting.
    fn initial() -> Self {
        Self {
            snapshot_id: None,
            snapshot_timestamp: None,
            eoi: false,
            following: false,
            snapshot_started: false,
            snapshot_last_task: None,
            snapshot_transaction: None,
        }
    }

    /// Checkpoint taken after fully ingesting snapshot `snapshot_id`.
    fn eoi(snapshot_id: Option<i64>) -> Self {
        Self {
            snapshot_id,
            snapshot_timestamp: None,
            eoi: true,
            following: false,
            snapshot_started: false,
            snapshot_last_task: None,
            snapshot_transaction: None,
        }
    }

    /// Checkpoint taken mid-way through an ordered snapshot read: `timestamp` is
    /// the exclusive upper bound of ingested event times in snapshot
    /// `snapshot_id`.
    fn snapshot_progress(snapshot_id: i64, timestamp: &str) -> Self {
        Self {
            snapshot_id: Some(snapshot_id),
            snapshot_timestamp: Some(timestamp.to_string()),
            eoi: false,
            following: false,
            snapshot_started: false,
            snapshot_last_task: None,
            snapshot_transaction: None,
        }
    }

    /// Resume point after fully ingesting follow snapshot `snapshot_id`: resume
    /// by following the table after it. `eoi` is false; follow mode never ends.
    fn follow(snapshot_id: i64) -> Self {
        Self {
            snapshot_id: Some(snapshot_id),
            snapshot_timestamp: None,
            eoi: false,
            following: true,
            snapshot_started: false,
            snapshot_last_task: None,
            snapshot_transaction: None,
        }
    }

    /// Resume point for a connector that follows a table that had no snapshot
    /// when it started: resume by following the table from its first snapshot.
    fn follow_from_start() -> Self {
        Self {
            snapshot_id: None,
            snapshot_timestamp: None,
            eoi: false,
            following: true,
            snapshot_started: false,
            snapshot_last_task: None,
            snapshot_transaction: None,
        }
    }

    /// Resume point after a snapshot group that ends at `last_task`.
    fn snapshot_group(
        snapshot_id: i64,
        last_task: SnapshotPosition,
        transaction: Option<String>,
    ) -> Self {
        Self {
            snapshot_id: Some(snapshot_id),
            snapshot_timestamp: None,
            eoi: false,
            following: false,
            snapshot_started: false,
            snapshot_last_task: Some(last_task),
            snapshot_transaction: transaction,
        }
    }

    fn to_resume(&self) -> Resume {
        let mut seek = serde_json::to_value(self).unwrap();
        // An older runtime ignores the position and reads the whole snapshot again.
        if self.snapshot_last_task.is_some() {
            require_resume_features(&mut seek, &[SNAPSHOT_GROUPS_FEATURE]);
        }
        Resume::Seek { seek }
    }
}

const SNAPSHOT_GROUPS_FEATURE: &str = "iceberg_snapshot_groups";

const SNAPSHOT_GROUP_TABLE: &str = "snapshot_group";

const DEFAULT_SNAPSHOT_CHUNK_SIZE: ConfigSize = ConfigSize::from_gib(10);

/// Auxiliary data attached to input-queue entries so the connector can align
/// checkpoints with snapshot read boundaries.
#[derive(Debug, Clone)]
enum QueueEntry {
    /// Resume info describing the connector state after this entry is flushed.
    /// `Some` marks a checkpointable boundary (a committed range, or eoi); `None`
    /// rides along with data buffers that carry no independent resume point.
    ResumeInfo(Option<IcebergResumeInfo>),

    /// Pushed after a failed read, before retrying or declaring a fatal error,
    /// so the connector stays checkpointable between retries. Any in-progress
    /// transaction is committed (not rolled back), so a snapshot retry, or a
    /// restart from this point, may re-emit rows (at-least-once).  A
    /// distributed snapshot's transaction stays open instead.
    Rollback,

    /// Keeps the resume info of the entry before it.
    Keep,
}

/// How often follow mode polls the catalog for new snapshots.
const FOLLOW_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// A manifest entry's file, with the partition-spec id that `DataFile` lacks.
/// The reader needs it to fill in identity-partition columns.
#[derive(Debug)]
struct EntryFile {
    data_file: DataFile,
    partition_spec_id: i32,
    /// The data sequence number of the manifest entry.
    sequence_number: Option<i64>,
}

/// The files one snapshot added and removed, from its own manifest entries.
#[derive(Default)]
struct SnapshotFiles {
    added: Vec<EntryFile>,
    removed: Vec<EntryFile>,
    added_dvs: Vec<EntryFile>,
    removed_dvs: Vec<EntryFile>,
}

impl SnapshotFiles {
    /// The data files whose vector this snapshot removes on its own: it neither
    /// removes the data file nor adds a new vector for it.
    fn lone_removed_dv_files(&self) -> HashSet<String> {
        let removed: HashSet<&str> = self
            .removed
            .iter()
            .map(|f| f.data_file.file_path())
            .collect();
        let replaced: HashSet<String> = self
            .added_dvs
            .iter()
            .filter_map(|dv| dv.data_file.referenced_data_file())
            .collect();
        self.removed_dvs
            .iter()
            .filter_map(|dv| dv.data_file.referenced_data_file())
            .filter(|path| !removed.contains(path.as_str()) && !replaced.contains(path))
            .collect()
    }

    /// Forgets each vector removed on its own whose data file is not `live`:
    /// it changes no rows, because its data file is gone.
    fn drop_dangling_dvs(&mut self, lone: &HashSet<String>, live: &HashSet<String>) {
        self.removed_dvs.retain(|dv| {
            dv.data_file
                .referenced_data_file()
                .is_none_or(|path| !lone.contains(&path) || live.contains(&path))
        });
    }
}

/// Whether `manifest` can hold a live data file that a vector with sequence
/// number `dv_sequence_number` applies to: one no newer than the vector.
fn may_hold_files_for(manifest: &ManifestFile, dv_sequence_number: i64) -> bool {
    manifest.content == ManifestContentType::Data
        && (manifest.has_added_files() || manifest.has_existing_files())
        && manifest.min_sequence_number <= dv_sequence_number
}

/// The paths in `data_files` that a live entry of `entries` names.
fn live_paths(entries: &[ManifestEntryRef], data_files: &HashSet<String>) -> HashSet<String> {
    entries
        .iter()
        .filter(|entry| entry.is_alive())
        .map(|entry| entry.data_file().file_path())
        .filter(|path| data_files.contains(*path))
        .map(str::to_string)
        .collect()
}

/// A kept data file with a new deletion vector. Its newly deleted rows are
/// `added` minus `replaced`.
#[derive(Debug)]
struct NewDeletes {
    data_file_path: String,
    added: EntryFile,
    replaced: Option<EntryFile>,
}

/// A snapshot's files with each deletion vector matched to its data file.
struct PairedFiles {
    removed: Vec<FileRead>,
    added: Vec<FileRead>,
    new_deletes: Vec<NewDeletes>,
}

/// A data-file read: all its rows, or only the rows at `selected_positions`.
struct FileRead {
    path: String,
    file_format: DataFileFormat,
    file_size_in_bytes: u64,
    record_count: Option<u64>,
    partition: Struct,
    partition_spec_id: i32,
    deletion_vector: Option<FileScanTaskDeleteFile>,
    selected_positions: Option<Arc<RoaringTreemap>>,
}

/// Deletes that are live in a snapshot, from [`IcebergInputEndpointInner::live_deletes`].
#[derive(Default)]
struct LiveDeletes {
    deletion_vectors: Vec<EntryFile>,
    v2_delete_file: Option<DataFile>,
}

/// What later snapshots need from one delete manifest. Manifests never change,
/// so the follow loop keeps this by manifest path.
#[derive(Default)]
struct DeleteManifestSummary {
    /// Hashes of the data files that its live deletion vectors name.
    dv_file_hashes: HashSet<u64>,
    v2_delete_file: Option<DataFile>,
}

/// Delete manifests that the follow loop already read.
#[derive(Default)]
struct DeleteManifests {
    summaries: HashMap<String, DeleteManifestSummary>,
    checked_for_v2_deletes: bool,
}

fn path_hash(path: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    path.hash(&mut hasher);
    hasher.finish()
}

/// The live delete manifests to read: new ones, and those whose summary may name
/// a file in `data_files`. Forgets the summaries of manifests no longer live, and
/// returns a V2 delete file that a skipped manifest holds.
fn delete_manifests_to_read<'a>(
    manifests: &'a [ManifestFile],
    data_files: &HashSet<&str>,
    summaries: &mut HashMap<String, DeleteManifestSummary>,
) -> (Vec<&'a ManifestFile>, Option<DataFile>) {
    let live: Vec<&ManifestFile> = manifests
        .iter()
        .filter(|manifest| {
            manifest.content == ManifestContentType::Deletes
                && (manifest.has_added_files() || manifest.has_existing_files())
        })
        .collect();
    let live_paths: HashSet<&str> = live.iter().map(|m| m.manifest_path.as_str()).collect();
    summaries.retain(|path, _| live_paths.contains(path.as_str()));

    let hashes: Vec<u64> = data_files.iter().map(|path| path_hash(path)).collect();
    let mut to_read = Vec::new();
    let mut v2_delete_file = None;
    for manifest in live {
        match summaries.get(&manifest.manifest_path) {
            // A hash match can be a collision, so the read compares paths.
            Some(summary) if !hashes.iter().any(|h| summary.dv_file_hashes.contains(h)) => {
                if v2_delete_file.is_none() {
                    v2_delete_file = summary.v2_delete_file.clone();
                }
            }
            _ => to_read.push(manifest),
        }
    }
    (to_read, v2_delete_file)
}

/// One snapshot's changes: rows to delete and rows to insert.
struct SnapshotDelta {
    deletes: Vec<FileRead>,
    inserts: Vec<FileRead>,
}

impl FileRead {
    /// A read of all rows of `file` that `deletion_vector` does not delete.
    fn whole(file: EntryFile, deletion_vector: Option<EntryFile>) -> AnyResult<Self> {
        Ok(Self {
            path: file.data_file.file_path().to_string(),
            file_format: file.data_file.file_format(),
            file_size_in_bytes: file.data_file.file_size_in_bytes(),
            record_count: Some(file.data_file.record_count()),
            partition: file.data_file.partition().clone(),
            partition_spec_id: file.partition_spec_id,
            deletion_vector: deletion_vector
                .as_ref()
                .map(deletion_vector_task)
                .transpose()?,
            selected_positions: None,
        })
    }
}

/// The reader's view of a deletion vector.
fn deletion_vector_task(dv: &EntryFile) -> AnyResult<FileScanTaskDeleteFile> {
    let file = &dv.data_file;
    let offset = |value: Option<i64>| {
        value.map(u64::try_from).transpose().map_err(|_| {
            anyhow!(
                "deletion vector '{}' has no valid content offset and size",
                file.file_path()
            )
        })
    };
    Ok(FileScanTaskDeleteFile::builder()
        .with_file_path(file.file_path().to_string())
        .with_file_size_in_bytes(file.file_size_in_bytes())
        .with_file_type(DataContentType::PositionDeletes)
        .with_file_format(DataFileFormat::Puffin)
        .with_partition_spec_id(dv.partition_spec_id)
        .with_referenced_data_file(file.referenced_data_file())
        .with_content_offset(offset(file.content_offset())?)
        .with_content_size_in_bytes(offset(file.content_size_in_bytes())?)
        .with_record_count(Some(file.record_count()))
        .with_key_metadata(file.key_metadata().map(Box::from))
        .build()?)
}

impl SnapshotDelta {
    fn is_empty(&self) -> bool {
        self.deletes.is_empty() && self.inserts.is_empty()
    }
}

/// Whether `file` is a V3 deletion vector, not a V2 delete file.
fn is_deletion_vector(file: &DataFile) -> bool {
    file.content_type() == DataContentType::PositionDeletes
        && file.file_format() == DataFileFormat::Puffin
}

/// Match each deletion vector of a snapshot to its data file. The spec allows
/// one vector per data file, and the snapshot that replaces a vector must
/// remove the old one. A removed data file's vector is the one the snapshot
/// removes, or else a live one from `live_dvs`: before Iceberg 1.10, writers
/// left it in the table.
fn pair_deletion_vectors(
    snapshot_id: i64,
    files: SnapshotFiles,
    live_dvs: Vec<EntryFile>,
) -> AnyResult<PairedFiles> {
    let referenced = |dv: &EntryFile| {
        dv.data_file.referenced_data_file().ok_or_else(|| {
            anyhow!(
                "deletion vector '{}' names no data file",
                dv.data_file.file_path()
            )
        })
    };
    let mut added_dvs = HashMap::new();
    for dv in files.added_dvs {
        let path = referenced(&dv)?;
        if added_dvs.insert(path.clone(), dv).is_some() {
            bail!("snapshot {snapshot_id} adds two deletion vectors for data file '{path}'");
        }
    }
    let mut removed_dvs = HashMap::new();
    for dv in files.removed_dvs {
        let path = referenced(&dv)?;
        if removed_dvs.insert(path.clone(), dv).is_some() {
            bail!("snapshot {snapshot_id} removes two deletion vectors for data file '{path}'");
        }
    }
    let mut live_dvs_by_file = HashMap::new();
    for dv in live_dvs {
        let path = referenced(&dv)?;
        if live_dvs_by_file.insert(path.clone(), dv).is_some() {
            bail!("snapshot {snapshot_id} has two deletion vectors for data file '{path}'");
        }
    }

    let removed: Vec<FileRead> = files
        .removed
        .into_iter()
        .map(|file| {
            let path = file.data_file.file_path();
            if added_dvs.contains_key(path) {
                bail!("snapshot {snapshot_id} removes data file '{path}' and adds a deletion vector for it");
            }
            let deletion_vector = removed_dvs
                .remove(path)
                .or_else(|| live_dvs_by_file.remove(path));
            if let Some(dv) = &deletion_vector {
                check_sequence_numbers(dv, &file)?;
            }
            FileRead::whole(file, deletion_vector)
        })
        .collect::<AnyResult<_>>()?;
    let added = files
        .added
        .into_iter()
        .map(|file| {
            let deletion_vector = added_dvs.remove(file.data_file.file_path());
            FileRead::whole(file, deletion_vector)
        })
        .collect::<AnyResult<_>>()?;
    let new_deletes = added_dvs
        .into_iter()
        .map(|(data_file_path, added)| NewDeletes {
            replaced: removed_dvs.remove(&data_file_path),
            data_file_path,
            added,
        })
        .collect();

    // Removing the vector of a live file would bring deleted rows back. The
    // caller drops removed vectors whose data file is gone.
    if let Some(path) = removed_dvs.keys().next() {
        bail!("snapshot {snapshot_id} removes the deletion vector of data file '{path}' without replacing it, and the data file stays in the table");
    }

    Ok(PairedFiles {
        removed,
        added,
        new_deletes,
    })
}

/// Fails if `dv`, which names `file`, is older than it, as Iceberg Java's
/// reader does: a vector applies only to files no newer than itself.
fn check_sequence_numbers(dv: &EntryFile, file: &EntryFile) -> AnyResult<()> {
    if let (Some(dv_seq), Some(file_seq)) = (dv.sequence_number, file.sequence_number) {
        if dv_seq < file_seq {
            bail!(
                "deletion vector '{}' (sequence number {dv_seq}) is older than its data file '{}' (sequence number {file_seq})",
                dv.data_file.file_path(),
                file.data_file.file_path()
            );
        }
    }
    Ok(())
}

/// The byte range of a deletion vector's blob in its Puffin file.
fn deletion_vector_range(dv: &DataFile) -> AnyResult<std::ops::Range<u64>> {
    let path = dv.file_path();
    if dv.key_metadata().is_some() {
        bail!("deletion vector '{path}' is encrypted; encrypted tables are not supported");
    }
    let range = dv
        .content_offset()
        .zip(dv.content_size_in_bytes())
        .and_then(|(offset, size)| {
            let start = u64::try_from(offset).ok()?;
            Some(start..start + u64::try_from(size).ok()?)
        });
    range.ok_or_else(|| {
        spec_error(anyhow!(
            "deletion vector '{path}' has no valid content offset and size"
        ))
    })
}

/// The positions in `new` that `old` did not delete, or `None` if none.
fn newly_deleted(
    data_file_path: &str,
    mut new: RoaringTreemap,
    old: Option<RoaringTreemap>,
) -> AnyResult<Option<RoaringTreemap>> {
    if let Some(old) = old {
        if !old.is_subset(&new) {
            bail!("the new deletion vector of data file '{data_file_path}' does not keep all rows its old one deleted");
        }
        new -= old;
    }
    Ok((!new.is_empty()).then_some(new))
}

/// Decode a deletion vector's blob and check it against its manifest entry.
fn decode_deletion_vector(dv: &DataFile, blob: &[u8]) -> AnyResult<RoaringTreemap> {
    let path = dv.file_path();
    let dv_positions = DeleteVector::deserialize(blob)
        .map_err(|e| anyhow!("error decoding deletion vector '{path}': {e}"))?;
    let positions = RoaringTreemap::from_sorted_iter(dv_positions.iter())?;
    if positions.len() != dv.record_count() {
        bail!(
            "deletion vector '{path}' holds {} positions, but its manifest entry says {}",
            positions.len(),
            dv.record_count()
        );
    }
    Ok(positions)
}

const V2_DELETE_FIX: &str = "To follow this table, configure the writer to use copy-on-write or deletion vectors (format version 3), rewrite the table to remove its V2 delete files (a rewrite can leave delete files that apply to no row: Spark `rewrite_data_files` removes them with the option `remove-dangling-deletes`), and start the connector without a checkpoint, in `snapshot_and_follow` mode.";

/// Adds the next step to an error about deletion vectors that break the spec.
fn spec_error(e: AnyError) -> AnyError {
    anyhow!("{e}; the table breaks the Iceberg spec, so follow mode cannot read it. Fix the writer and rewrite the table, then start the connector without a checkpoint, in `snapshot_and_follow` mode.")
}

/// The error for a delete file that follow mode does not support yet.
fn v2_delete_file_error(file: &DataFile) -> AnyError {
    let path = file.file_path();
    if file.content_type() == DataContentType::EqualityDeletes {
        anyhow!("the Iceberg table has an equality delete file ('{path}'); follow mode does not support equality deletes yet. {V2_DELETE_FIX}")
    } else {
        anyhow!("the Iceberg table has a V2 position delete file ('{path}'); follow mode does not support V2 position deletes yet, only V3 deletion vectors. {V2_DELETE_FIX}")
    }
}

/// The data file of a non-empty `batch`, from its `_file` column at `column`.
fn batch_file(batch: &RecordBatch, column: usize) -> AnyResult<String> {
    // `_file` is a run-end encoded constant, so cast one value only.
    let file = cast(&batch.column(column).slice(0, 1), &DataType::Utf8)?;
    Ok(file.as_string::<i32>().value(0).to_string())
}

/// Keep the rows of `batch` whose last column, `_pos`, is in `positions`.
fn select_positions(batch: &RecordBatch, positions: &RoaringTreemap) -> AnyResult<RecordBatch> {
    let pos = batch
        .column(batch.num_columns() - 1)
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(|| anyhow!("the '_pos' column is not Int64"))?;
    let keep: BooleanArray = pos
        .values()
        .iter()
        .map(|&pos| Some(positions.contains(pos as u64)))
        .collect();
    Ok(filter_record_batch(batch, &keep)?)
}

/// A batch and, for a follow read, the data file that it comes from.
type FileBatch = (RecordBatch, Option<String>);

/// The rows of `batch` after the first `queued` rows of its file, which earlier
/// attempts queued. A file reads in the same order every time, and `read`
/// counts this attempt's rows of the file so far.
fn skip_queued(batch: RecordBatch, read: &mut u64, queued: u64) -> RecordBatch {
    let start = *read;
    *read += batch.num_rows() as u64;
    let skip = queued.saturating_sub(start).min(batch.num_rows() as u64) as usize;
    batch.slice(skip, batch.num_rows() - skip)
}

/// Snapshots committed after `after_id`, oldest first, found by walking the
/// parent chain back from the current snapshot. `None` returns the whole
/// ancestry. Errors if `after_id` is not an ancestor (it was expired or the
/// table was rolled back), since the connector can no longer follow it.
fn snapshots_after(
    metadata: &TableMetadata,
    after_id: Option<i64>,
) -> Result<Vec<SnapshotRef>, AnyError> {
    let mut chain = Vec::new();
    let mut current = metadata.current_snapshot().cloned();
    while let Some(snapshot) = current {
        if Some(snapshot.snapshot_id()) == after_id {
            chain.reverse();
            return Ok(chain);
        }
        let parent = snapshot.parent_snapshot_id();
        chain.push(snapshot);
        current = parent.and_then(|id| metadata.snapshot_by_id(id).cloned());
    }

    match after_id {
        // No pinned snapshot: the whole ancestry is new.
        None => {
            chain.reverse();
            Ok(chain)
        }
        Some(after_id) => bail!(
            "pinned Iceberg snapshot {after_id} is no longer part of the table's current history; it may have been expired or the table may have been rolled back. Restart the connector to re-read from the current snapshot."
        ),
    }
}

/// Whether a snapshot only rewrites files without changing table contents
/// (compaction / manifest rewrite, `operation = replace`). Follow mode skips
/// such snapshots: diffing them would produce insert/delete churn that cancels.
fn is_noop_operation(snapshot: &SnapshotRef) -> bool {
    snapshot.summary().operation == Operation::Replace
}

/// Parse the table's default name mapping (property
/// `schema.name-mapping.default`), used by the reader to resolve field ids for
/// Parquet files that store column names but not field ids.
fn table_name_mapping(table: &IcebergTable) -> Result<Option<Arc<NameMapping>>, AnyError> {
    table
        .metadata()
        .table_properties()
        .default_name_mapping()
        .map(|mapping| mapping.map(Arc::new))
        .map_err(|e| anyhow!("error parsing the table's default name mapping: {e}"))
}

/// Integrated input connector that reads from an Iceberg table.
pub struct IcebergInputEndpoint {
    inner: Arc<IcebergInputEndpointInner>,
}

impl IcebergInputEndpoint {
    pub fn new(
        endpoint_name: &str,
        config: &IcebergReaderConfig,
        pipeline_config: &PipelineConfig,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        consumer: Box<dyn InputConsumer>,
        distributed: Option<DistributedInput>,
        redactor: Arc<SecretRedactor>,
    ) -> Self {
        let mut config = config.clone();
        apply_fileio_defaults(&mut config.fileio_config);
        Self {
            inner: Arc::new(IcebergInputEndpointInner::new(
                endpoint_name,
                config,
                pipeline_config,
                runtime_env,
                consumer,
                distributed,
                redactor,
            )),
        }
    }
}

impl InputEndpoint for IcebergInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        // The connector reads an immutable, pinned table snapshot and records a
        // seekable resume point (the ingested timestamp upper bound) at each
        // lateness range, so a restart re-reads at most the range in flight.
        // Records are never deduplicated, hence at-least-once, not exactly-once.
        Some(FtModel::AtLeastOnce)
    }

    fn resume_features(&self) -> &'static [&'static str] {
        &[SNAPSHOT_GROUPS_FEATURE]
    }
}

impl IntegratedInputEndpoint for IcebergInputEndpoint {
    fn open(
        self: Box<Self>,
        input_handle: &InputCollectionHandle,
        resume_info: Option<JsonValue>,
    ) -> AnyResult<Box<dyn InputReader>> {
        Ok(Box::new(
            IcebergInputReader::new(&self.inner, input_handle, resume_info)
                .map_err(|e| redact_controller_error(e, &self.inner.redactor))?,
        ))
    }
}

/// Returns an error if a distributed connector cannot honor `config`.
fn validate_distributed(config: &IcebergReaderConfig) -> AnyResult<()> {
    // A distributed connector divides the snapshot's files among the hosts,
    // which read their parts in timestamp order together, through the
    // coordinator.  Each range of timestamps would need a transaction that
    // every host joins, which is not supported yet.
    if config.timestamp_column.is_some() && config.transaction_mode != IcebergTransactionMode::None
    {
        bail!(
            "a distributed Iceberg connector with 'timestamp_column' requires 'transaction_mode' to be 'none'"
        );
    }
    // Only the home host follows the table, and it starts as soon as it has
    // read its own part of the snapshot.  The changes that it reads could then
    // reach the pipeline before the rows that they change, which other hosts
    // are still reading, unless the snapshot's transaction across the hosts
    // holds them back.
    if matches!(config.mode, IcebergIngestMode::SnapshotAndFollow)
        && config.transaction_mode == IcebergTransactionMode::None
    {
        bail!(
            "a distributed Iceberg connector in 'snapshot_and_follow' mode requires a 'transaction_mode' other than 'none', so that the host that follows the table does not read changes to rows before the other hosts read those rows from the snapshot"
        );
    }
    Ok(())
}

struct IcebergInputReader {
    sender: Sender<PipelineState>,
    inner: Arc<IcebergInputEndpointInner>,
}

impl IcebergInputReader {
    fn new(
        endpoint: &Arc<IcebergInputEndpointInner>,
        input_handle: &InputCollectionHandle,
        resume_info: Option<JsonValue>,
    ) -> AnyResult<Self> {
        // TODO: perform validation as part of config deserialization.
        endpoint
            .config
            .validate_catalog_config()
            .map_err(|e| anyhow!(e))?;

        if endpoint.config.num_parsers == Some(0) {
            bail!("invalid Iceberg connector configuration: 'num_parsers' must be greater than 0");
        }

        if endpoint.config.follow() && endpoint.config.catalog_type.is_none() {
            bail!(
                "'{}' mode requires an Iceberg catalog: set the 'catalog_type' property. The 'metadata_location' property points at a fixed table snapshot and cannot observe new commits.",
                endpoint.config.mode
            );
        }

        if endpoint.distributed.is_some() {
            validate_distributed(&endpoint.config)?;
        }

        if endpoint.config.end_snapshot_id.is_some() && !endpoint.config.follow() {
            bail!(
                "the 'end_snapshot_id' property is only valid in 'follow' or 'snapshot_and_follow' mode, not '{}' mode",
                endpoint.config.mode
            );
        }

        // Register metrics here rather than at endpoint construction: the
        // controller inserts this endpoint's status entry after constructing the
        // endpoint but before calling `open` (which builds this reader), and
        // `set_custom_metrics` is dropped if the status entry does not yet exist.
        endpoint
            .consumer
            .set_custom_metrics(Arc::clone(&endpoint.metrics) as Arc<dyn ConnectorMetrics>);

        // Seed resume state from the checkpoint, if any.
        let resume_info = match resume_info {
            Some(resume_info) => {
                let resume_info = parse_resume_info::<IcebergResumeInfo>(&resume_info)?;
                match &resume_info {
                    IcebergResumeInfo { eoi: true, .. } => info!(
                        "iceberg {}: resuming in the end-of-input state; nothing left to read",
                        endpoint.endpoint_name
                    ),
                    IcebergResumeInfo {
                        following: true,
                        snapshot_id,
                        ..
                    } => match snapshot_id {
                        Some(snapshot_id) => info!(
                            "iceberg {}: resuming by following the table after snapshot {snapshot_id}",
                            endpoint.endpoint_name
                        ),
                        None => info!(
                            "iceberg {}: resuming by following the table from its first snapshot",
                            endpoint.endpoint_name
                        ),
                    },
                    IcebergResumeInfo {
                        snapshot_id: Some(snapshot_id),
                        snapshot_timestamp: Some(ts),
                        ..
                    } => {
                        // The timestamp is a value of the timestamp column, so it goes to
                        // `debug`.
                        info!(
                            "iceberg {}: resuming the initial snapshot {snapshot_id} from a saved timestamp (timestamp withheld, see the debug level)",
                            endpoint.endpoint_name
                        );
                        debug!(
                            target: feldera_types::constants::USER_DATA_LOG_TARGET,
                            "iceberg {}: the saved snapshot timestamp is {}",
                            endpoint.endpoint_name,
                            debug_detail(ts)
                        );
                    }
                    IcebergResumeInfo {
                        snapshot_id: Some(snapshot_id),
                        snapshot_last_task: Some(last),
                        ..
                    } => {
                        // A data file path can hold partition values, so it goes to `debug`.
                        info!(
                            "iceberg {}: resuming the initial snapshot {snapshot_id} after a saved data file task (file withheld, see the debug level)",
                            endpoint.endpoint_name
                        );
                        debug!(
                            target: feldera_types::constants::USER_DATA_LOG_TARGET,
                            "iceberg {}: the saved data file task is at byte {} of {}",
                            endpoint.endpoint_name,
                            last.start,
                            debug_detail(&last.path)
                        );
                    }
                    IcebergResumeInfo {
                        snapshot_id: Some(snapshot_id),
                        ..
                    } => info!(
                        "iceberg {}: resuming with pinned snapshot {snapshot_id}",
                        endpoint.endpoint_name
                    ),
                    IcebergResumeInfo {
                        snapshot_id: None, ..
                    } => info!(
                        "iceberg {}: resuming from a clean state",
                        endpoint.endpoint_name
                    ),
                }
                Some(resume_info)
            }
            None => None,
        };

        let eoi = resume_info.as_ref().is_some_and(|r| r.eoi);

        // Prime the resume state so the worker resumes from the checkpointed
        // position and the next checkpoint reports at least the resumed status.
        if let Some(resume_info) = &resume_info {
            *endpoint.last_resume_status.lock().unwrap() = Some(resume_info.clone());
            *endpoint.last_checkpointable_status.lock().unwrap() = resume_info.clone();
            if let Some(label) = &resume_info.snapshot_transaction {
                endpoint.continue_snapshot_transaction(label);
            }

            // Seed the queue so the connector's completed frontier is
            // initialized from the resumed position. (The completion timestamp
            // is approximate; the frontier is not itself checkpointed.) Use
            // the status, because it names no transaction that this run did not continue.
            let status = endpoint.last_resume_status.lock().unwrap().clone();
            endpoint.queue.push_with_aux(
                (None, Vec::new()),
                Timestamp::now(),
                QueueEntry::ResumeInfo(status),
            );
        }

        let (sender, receiver) = channel(PipelineState::Paused);

        if eoi {
            endpoint.metrics.set_phase(IcebergPhase::Completed);
            endpoint.consumer.eoi();
            return Ok(Self {
                sender,
                inner: endpoint.clone(),
            });
        }

        let endpoint_clone = endpoint.clone();

        // Used to communicate the status of connector initialization.
        let (init_status_sender, mut init_status_receiver) =
            mpsc::channel::<Result<(), ControllerError>>(1);

        let input_stream = input_handle
            .handle
            .configure_arrow_deserializer(iceberg_input_serde_config())?;
        let schema = input_handle.schema.clone();

        thread::Builder::new()
            .name("iceberg-input-tokio-wrapper".to_string())
            .spawn(move || {
                let worker = endpoint_clone.clone().worker_task(
                    input_stream,
                    schema,
                    receiver,
                    init_status_sender,
                );
                if catch_unwind(AssertUnwindSafe(|| TOKIO.block_on(worker))).is_err() {
                    endpoint_clone.report_panic();
                }
            })
            .expect("failed to spawn iceberg-input tokio wrapper thread");

        init_status_receiver.blocking_recv().ok_or_else(|| {
            anyhow!("worker thread terminated unexpectedly during initialization")
        })??;

        Ok(Self {
            sender,
            inner: endpoint.clone(),
        })
    }
}

impl InputReader for IcebergInputReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn startup_choice(&self) -> Option<JsonValue> {
        self.inner.startup_choice.lock().unwrap().clone()
    }

    fn set_input_floor(&self, floor: InputFloor) {
        self.inner.queue.set_input_floor(floor);
    }

    fn request(&self, command: InputReaderCommand) {
        match command {
            InputReaderCommand::Replay { .. } => panic!(
                "replay command is not supported by the Iceberg input connector, which only offers at-least-once fault tolerance; this is a bug, please report it to developers"
            ),
            InputReaderCommand::Extend => {
                let _ = self.sender.send_replace(PipelineState::Running);
            }
            InputReaderCommand::Pause => {
                let _ = self.sender.send_replace(PipelineState::Paused);
            }
            InputReaderCommand::Queue {
                checkpoint_requested,
            } => self.queue(checkpoint_requested),
            InputReaderCommand::Disconnect => {
                let _ = self.sender.send_replace(PipelineState::Terminated);
            }
        }
    }

    fn is_closed(&self) -> bool {
        // This reports the reader as closed once its worker exits, which also
        // happens after the end of input.  [InputReader::is_closed] does not
        // allow that, but here it does no harm: [Self::request] answers
        // [InputReaderCommand::Queue] itself, without the worker, so the
        // controller never finds the reader closed without an answer, and so
        // never removes it.
        self.inner.queue.is_empty() && self.sender.is_closed()
    }
}

impl IcebergInputReader {
    /// See [`IcebergInputEndpointInner::queue`].
    fn queue(&self, checkpoint_requested: bool) {
        self.inner.queue(checkpoint_requested);
    }
}

impl Drop for IcebergInputReader {
    fn drop(&mut self) {
        self.disconnect();
    }
}

struct IcebergInputEndpointInner {
    endpoint_name: String,
    config: IcebergReaderConfig,
    /// The columns of the SQL table, set when the worker task starts.
    sql_fields: OnceLock<Arc<Vec<Field>>>,
    consumer: Box<dyn InputConsumer>,
    datafusion: SessionContext,
    queue: Arc<InputQueue<QueueEntry, StagedInputBuffer>>,
    /// Monotonic counter used to label snapshot transactions for observability.
    transaction_index: AtomicUsize,
    metrics: Arc<IcebergMetrics>,

    /// Resume point reported at the most recent checkpoint. Seeded from the
    /// checkpoint on resume and advanced as the connector consumes snapshot read
    /// boundaries. `None` means the connector cannot resume (report a barrier).
    last_resume_status: Mutex<Option<IcebergResumeInfo>>,

    /// Most recent resume point that is safe to check point at. Used to answer a
    /// checkpoint that stopped on a [`QueueEntry::Rollback`] boundary.
    last_checkpointable_status: Mutex<IcebergResumeInfo>,

    /// In-flight `catchup` transaction, shared so a mid-window `Rollback` in the
    /// retry path can abandon it and continue under a fresh label.
    catchup_state: Mutex<CatchupFollowState>,

    /// For a distributed connector, this host's part of the input and the
    /// snapshot that host 0 chose.
    distributed: Option<DistributedInput>,
    redactor: Arc<SecretRedactor>,

    /// On host 0 of a distributed connector, the ID of the snapshot that it
    /// reads, for the other hosts to read too (see
    /// [`InputReader::startup_choice`]).  JSON `null` for a table without a
    /// snapshot.
    startup_choice: Mutex<Option<JsonValue>>,

    /// The label of the snapshot transaction that
    /// [`Self::start_distributed_snapshot_transaction`] requested, until the
    /// snapshot query takes it.
    started_snapshot_transaction: Mutex<Option<Option<Option<String>>>>,

    /// Transaction label that `snapshot_transaction_starts` already counts. Groups count a label once.
    counted_snapshot_transaction: Mutex<Option<String>>,

    /// Set after `open` succeeds. A panic before that makes `open` fail.
    opened: AtomicBool,
}

#[derive(Default)]
struct CatchupFollowState {
    /// Snapshot id the window commits at: the last snapshot in the poll batch.
    target_snapshot_id: Option<i64>,
    /// Window transaction (queue's `start_transaction` type). `None` until the
    /// window's first rows, or after a `Rollback` committed the previous one.
    transaction: Option<Option<String>>,
}

/// Reads at least the old `available_parallelism` files at once, split across scan partitions.
fn snapshot_read_concurrency(cfg: SessionConfig) -> SessionConfig {
    let parallelism = std::thread::available_parallelism().map_or(1, |n| n.get());
    let per_partition = parallelism.div_ceil(cfg.target_partitions().max(1));
    cfg.with_option_extension(IcebergDataFusionConfig::default())
        .set_usize(
            "iceberg.execution.data_file_concurrency_limit",
            per_partition,
        )
}

impl IcebergInputEndpointInner {
    fn new(
        endpoint_name: &str,
        config: IcebergReaderConfig,
        pipeline_config: &PipelineConfig,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        consumer: Box<dyn InputConsumer>,
        distributed: Option<DistributedInput>,
        redactor: Arc<SecretRedactor>,
    ) -> Self {
        // A distributed connector that reads its snapshot in timestamp order
        // on more than one host orders its input with the other hosts.
        let mut queue = InputQueue::new(consumer.clone());
        if config.timestamp_column.is_some()
            && distributed
                .as_ref()
                .is_some_and(|distributed| distributed.shard.n_hosts() > 1)
        {
            queue = queue.synchronized();
        }
        let queue = Arc::new(queue);
        // Share the pipeline-wide `RuntimeEnv` so that scans against the
        // iceberg table spill to the bounded memory pool and on-disk scratch
        // dir alongside every other datafusion user in the pipeline.
        let datafusion =
            create_session_context_with(pipeline_config, runtime_env, snapshot_read_concurrency);

        // Note: metrics are registered with the consumer in `IcebergInputReader::new`
        // (the `open` path), not here. The controller inserts this endpoint's status
        // entry only after constructing the endpoint but before `open`, and
        // `set_custom_metrics` is silently dropped if the status entry does not yet
        // exist.
        let metrics = Arc::new(IcebergMetrics::new());

        Self {
            endpoint_name: endpoint_name.to_string(),
            config,
            sql_fields: OnceLock::new(),
            consumer,
            datafusion,
            queue,
            transaction_index: AtomicUsize::new(0),
            metrics,
            last_resume_status: Mutex::new(Some(IcebergResumeInfo::initial())),
            last_checkpointable_status: Mutex::new(IcebergResumeInfo::initial()),
            catchup_state: Mutex::new(CatchupFollowState::default()),
            distributed,
            redactor,
            startup_choice: Mutex::new(None),
            started_snapshot_transaction: Mutex::new(None),
            counted_snapshot_transaction: Mutex::new(None),
            opened: AtomicBool::new(false),
        }
    }

    /// Fails the connector after the worker panics.
    fn report_panic(&self) {
        if !self.opened.load(Ordering::Acquire) {
            return;
        }
        // A queued entry can open a transaction after the fatal error. This commit ends it.
        // Queued rows of the failed read carry no resume info, so they keep the barrier.
        self.queue.push_entry(
            InputQueueEntry::new_with_aux(Utc::now(), QueueEntry::Keep)
                .with_commit_transaction(true),
            Vec::new(),
        );
        let message = "the Iceberg reader stopped after a panic. The pipeline log shows where the panic occurred";
        self.consumer.report_diagnostic(
            true,
            ConnectorDiagnostic::from_anyhow(anyhow!(message), &self.redactor),
            None,
        );
    }

    /// The columns of the SQL table. The worker task sets them when it starts.
    fn sql_fields(&self) -> Arc<Vec<Field>> {
        self.sql_fields
            .get()
            .cloned()
            .expect("the worker task sets the SQL columns before it reads a batch")
    }

    /// Returns true if this host follows the table after the snapshot.
    ///
    /// The table's snapshots form a single sequence, so only one host of a
    /// distributed connector follows them: the home host.  The other hosts
    /// stop after their part of the snapshot.
    fn follows(&self) -> bool {
        self.config.follow()
            && self
                .distributed
                .as_ref()
                .is_none_or(|distributed| distributed.shard.is_home())
    }

    /// On a host other than host 0 of a distributed connector, returns
    /// `Some` with the ID of the snapshot that host 0 chose, which this host
    /// must read too, or `Some(None)` if the table had no snapshot.  Returns
    /// `None` on host 0 and for a connector that is not distributed.
    ///
    /// Only a host that has no snapshot to resume from may call this: a host
    /// that resumes uses its own snapshot, and host 0 may then have chosen
    /// none.
    fn chosen_snapshot_id(&self) -> Result<Option<Option<i64>>, ControllerError> {
        let Some(distributed) = &self.distributed else {
            return Ok(None);
        };
        if distributed.shard.is_leader() {
            return Ok(None);
        }
        let Some(choice) = &distributed.choice else {
            return Err(ControllerError::invalid_transport_configuration(
                &self.endpoint_name,
                "the coordinator did not provide the snapshot that host 0 chose for this distributed connector",
            ));
        };
        serde_json::from_value::<Option<i64>>(choice.clone())
            .map(Some)
            .map_err(|e| {
                ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    &format!(
                        "invalid snapshot ID {choice} from host 0 for this distributed connector: {e}"
                    ),
                )
            })
    }

    /// Flushes queued records to the circuit.
    ///
    /// Stops at each snapshot group position, so the pipeline sees each one.
    /// With `checkpoint_requested`, it also stops at any position or rollback.
    fn queue(&self, checkpoint_requested: bool) {
        let stop_at = |entry: &QueueEntry| match entry {
            QueueEntry::ResumeInfo(Some(position)) => {
                checkpoint_requested || position.snapshot_last_task.is_some()
            }
            QueueEntry::ResumeInfo(None) => false,
            QueueEntry::Rollback => checkpoint_requested,
            QueueEntry::Keep => false,
        };

        let (total, _, consumed_aux) = self.queue.flush_with_aux_until(&stop_at);

        // The resume point is that of the last checkpointable boundary consumed;
        // if none was consumed, keep the previously reported status.
        let resume_status = match consumed_aux
            .iter()
            .rev()
            .find(|(_ts, entry)| !matches!(entry, QueueEntry::Keep))
        {
            None => self.last_resume_status.lock().unwrap().clone(),
            Some((_ts, QueueEntry::ResumeInfo(resume_info))) => resume_info.clone(),
            Some((_ts, QueueEntry::Rollback)) => {
                Some(self.last_checkpointable_status.lock().unwrap().clone())
            }
            Some((_ts, QueueEntry::Keep)) => unreachable!(),
        };

        self.last_resume_status
            .lock()
            .unwrap()
            .clone_from(&resume_status);
        if let Some(resume_status) = &resume_status {
            self.last_checkpointable_status
                .lock()
                .unwrap()
                .clone_from(resume_status);
        }

        let resume = match resume_status {
            None => Resume::Barrier,
            Some(resume_info) => resume_info.to_resume(),
        };

        // Resume info and watermark metadata share the `IcebergResumeInfo` format.
        self.consumer.extended(
            total,
            Some(resume),
            consumed_aux
                .into_iter()
                .filter_map(|(timestamp, aux)| match aux {
                    QueueEntry::ResumeInfo(resume_info) => Some(Watermark::new(
                        timestamp,
                        resume_info.map(|m| serde_json::to_value(m).unwrap()),
                    )),
                    QueueEntry::Rollback | QueueEntry::Keep => None,
                })
                .collect(),
        );
    }

    /// Returns true if this host has not started its share of the snapshot, so
    /// that it reads it in the transaction that every host joins: it does not
    /// follow the table yet, and it has not requested that transaction (see
    /// [`IcebergResumeInfo::snapshot_started`]).  This holds whether or not a
    /// checkpoint pinned the snapshot, because a checkpoint can be taken while
    /// the connector waits to run.
    fn snapshot_unstarted(&self) -> bool {
        self.last_resume_status
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|status| {
                !status.following
                    && !status.eoi
                    && !status.snapshot_started
                    && status.snapshot_timestamp.is_none()
                    && status.snapshot_last_task.is_none()
            })
    }

    /// For a distributed connector that reads its snapshot in a transaction,
    /// waits until the connector runs, through `receiver`, and then requests
    /// the transaction, before this host reads.  A paused connector does not
    /// request it, because the transaction would stay open, holding back
    /// output and checkpoints, until the connector reads its part.
    ///
    /// Otherwise, a host requests the transaction only when it reads its first
    /// records, and a host whose part of the snapshot has no files never
    /// requests it.  The request marks the transaction as one that every host
    /// requests, so the coordinator commits it only after every host has
    /// committed its part of the snapshot.  The snapshot query reuses the
    /// label (see [`Self::snapshot_transaction_label`]), and the snapshot's
    /// final queue entry commits the transaction as usual.
    ///
    /// `unstarted` must be true only if this host has not started its share
    /// of the snapshot (see [`Self::snapshot_unstarted`]).  A host that
    /// resumes after it started its share might be the only host that reads
    /// the snapshot again, so it uses an ordinary transaction.
    async fn start_distributed_snapshot_transaction(
        &self,
        unstarted: bool,
        receiver: &mut Receiver<PipelineState>,
    ) {
        if self.distributed.is_none() || !self.config.snapshot() || !unstarted {
            return;
        }
        wait_running(receiver).await;
        let Some(label) = self.allocate_snapshot_transaction() else {
            return;
        };
        // A checkpoint taken after the transaction commits without this
        // host's share records that this host started it.  Both copies of the
        // status get the flag: a flush that consumes nothing, because the
        // queue holds this request until the host joins the transaction,
        // copies the last status over the checkpointable one.
        let mark_started = |status: &mut IcebergResumeInfo| {
            if !status.following && !status.eoi {
                status.snapshot_started = true;
            }
        };
        mark_started(&mut self.last_checkpointable_status.lock().unwrap());
        if let Some(status) = self.last_resume_status.lock().unwrap().as_mut() {
            mark_started(status);
        }
        // Every host makes this request, so the coordinator keeps the
        // transaction open until every host has committed its part.  During a
        // snapshot, every queue entry's resume info is `None`.
        self.queue.push_entry(
            InputQueueEntry::new_with_aux(Timestamp::now(), QueueEntry::ResumeInfo(None))
                .with_start_transaction_on_all_hosts(label.clone()),
            Vec::new(),
        );
        *self.started_snapshot_transaction.lock().unwrap() = Some(Some(label));
    }

    /// Continues the snapshot transaction `label` if the engine resumed it.
    /// If not, the rest of the snapshot uses a new transaction.
    fn continue_snapshot_transaction(&self, label: &str) {
        let continues = self.config.transaction_mode != IcebergTransactionMode::None
            && self.distributed.is_none()
            && self.queue.resume_transaction(Some(label));
        if !continues {
            info!(
                "iceberg {}: the engine did not resume snapshot transaction '{label}'. The rest of the snapshot uses a new transaction.",
                self.endpoint_name
            );
            self.last_checkpointable_status
                .lock()
                .unwrap()
                .snapshot_transaction = None;
            if let Some(status) = self.last_resume_status.lock().unwrap().as_mut() {
                status.snapshot_transaction = None;
            }
            return;
        }
        info!(
            "iceberg {}: continuing the snapshot transaction '{label}'",
            self.endpoint_name
        );
        // Keep new labels distinct from `label`.
        if let Some(index) = label
            .rsplit_once('-')
            .and_then(|(_, index)| index.parse::<usize>().ok())
        {
            self.transaction_index
                .fetch_max(index + 1, Ordering::AcqRel);
        }
        *self.started_snapshot_transaction.lock().unwrap() = Some(Some(Some(label.to_string())));
        // The run that started it counted it.
        *self.counted_snapshot_transaction.lock().unwrap() = Some(label.to_string());
    }

    /// Returns the label of the transaction for a snapshot query: the one that
    /// [`Self::start_distributed_snapshot_transaction`] requested, if any, or a
    /// new one.
    fn snapshot_transaction_label(&self) -> Option<Option<String>> {
        self.started_snapshot_transaction
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| self.allocate_snapshot_transaction())
    }

    /// Allocate a transaction for the next snapshot chunk.
    ///
    /// Returns `None` when `transaction_mode` is `none`, meaning the chunk is not
    /// wrapped in a Feldera transaction. Otherwise returns `Some(Some(label))`,
    /// where the label identifies the transaction in logs and metrics.
    /// `snapshot`, `catchup`, and `always` all transact the initial snapshot the
    /// same way; they differ only in the follow phase.
    fn allocate_snapshot_transaction(&self) -> Option<Option<String>> {
        match self.config.transaction_mode {
            IcebergTransactionMode::None => None,
            IcebergTransactionMode::Snapshot
            | IcebergTransactionMode::Catchup
            | IcebergTransactionMode::Always => {
                let index = self.transaction_index.fetch_add(1, Ordering::AcqRel);
                Some(Some(format!("snapshot-{index}")))
            }
        }
    }

    fn table_ident(&self) -> Option<Result<TableIdent, ControllerError>> {
        self.config.table_name.as_ref().map(|table_name| {
            TableIdent::from_strs(table_name.split('.')).map_err(|e| {
                ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    &format!("'table_name' property specifies an invalid Iceberg table name: {e}"),
                )
            })
        })
    }

    fn snapshot_descr(&self) -> Result<SnapshotDescr, ControllerError> {
        match &self.config {
            IcebergReaderConfig {
                snapshot_id: Some(_),
                datetime: Some(_),
                ..
            } => Err(ControllerError::invalid_transport_configuration(
                &self.endpoint_name,
                "at most one of 'snapshot_id' and 'datetime' options can be specified",
            )),
            IcebergReaderConfig {
                snapshot_id: None,
                datetime: None,
                ..
            } => Ok(SnapshotDescr::Latest),
            IcebergReaderConfig {
                snapshot_id: Some(snapshot_id),
                datetime: None,
                ..
            } => Ok(SnapshotDescr::SnapshotId(*snapshot_id)),
            IcebergReaderConfig {
                snapshot_id: None,
                datetime: Some(datetime),
                ..
            } => {
                let ts = OffsetDateTime::parse_rfc3339(datetime)
                    .map_err(|e| {
                        ControllerError::invalid_transport_configuration(
                            &self.endpoint_name,
                            &format!(
                        "invalid 'datetime' format (expected ISO-8601/RFC-3339 timestamp): {e}"
                    ),
                        )
                    })?
                    .utc();
                Ok(SnapshotDescr::Timestamp(ts))
            }
        }
    }

    async fn worker_task(
        self: Arc<Self>,
        input_stream: Box<dyn ArrowStream>,
        schema: Relation,
        receiver: Receiver<PipelineState>,
        init_status_sender: mpsc::Sender<Result<(), ControllerError>>,
    ) {
        let mut receiver_clone = receiver.clone();
        select! {
            _ = Self::worker_task_inner(self.clone(), input_stream, schema, receiver, init_status_sender) => {
                debug!("iceberg {}: worker task terminated",
                    self.endpoint_name,
                );
            }
            _ = receiver_clone.wait_for(|state| state == &PipelineState::Terminated) => {
                debug!("iceberg {}: received termination command; worker task canceled",
                    self.endpoint_name,
                );
            }
        }
    }

    /// Reads the snapshot with `select <used_columns> where <filter>`, in one
    /// query or in groups (see [`Self::snapshot_groups`]).
    async fn read_unordered_snapshot(
        &self,
        table: &IcebergTable,
        snapshot_id: Option<i64>,
        used_columns: &[String],
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> bool {
        let column_names = used_column_list(used_columns);
        let query = |table: &str| {
            let query = format!("select {column_names} from {table}");
            match &self.config.snapshot_filter {
                Some(filter) => format!("{query} where {filter}"),
                None => query,
            }
        };

        // The alias keeps `snapshot.`-qualified filters valid.
        let group_query = query(&format!("{SNAPSHOT_GROUP_TABLE} as snapshot"));
        let groups = match self
            .snapshot_groups(table, snapshot_id, &group_query, receiver)
            .await
        {
            Ok(groups) => groups,
            Err(e) => {
                let _ = self.datafusion.deregister_table(SNAPSHOT_GROUP_TABLE);
                let message = format!("error reading the initial snapshot: {e}");
                self.consumer
                    .update_connector_health(ConnectorHealth::unhealthy(&message));
                self.consumer.report_diagnostic(
                    true,
                    ConnectorDiagnostic::from_anyhow(anyhow!(message), &self.redactor),
                    Some("iceberg-read"),
                );
                return false;
            }
        };
        if let Some((groups, ranges)) = groups {
            let read = self
                .read_snapshot_groups(
                    snapshot_id.unwrap(),
                    &groups,
                    ranges,
                    &group_query,
                    input_stream,
                    receiver,
                )
                .await;
            // Release the planned tasks.
            let _ = self.datafusion.deregister_table(SNAPSHOT_GROUP_TABLE);
            return read;
        }

        let snapshot_query = query("snapshot");
        // The filter can hold SQL literals with values of the data: `debug` only.
        info!(
            "iceberg {}: reading the initial snapshot{}",
            self.endpoint_name,
            if self.config.snapshot_filter.is_some() {
                " with the snapshot filter (filter withheld, see the debug level)"
            } else {
                ""
            },
        );
        debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "iceberg {}: snapshot query: {}",
            self.endpoint_name,
            debug_detail(&snapshot_query),
        );
        let read = self
            .execute_snapshot_query(
                &snapshot_query,
                "initial snapshot",
                self.snapshot_transaction_label(),
                input_stream,
                receiver,
            )
            .await;
        if read {
            info!(
                "iceberg {}: finished reading initial snapshot",
                self.endpoint_name,
            );
        }
        read
    }

    fn resume_last_task(&self) -> Option<SnapshotPosition> {
        self.last_resume_status
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|status| status.snapshot_last_task.clone())
    }

    /// Fails on a group position, because the hosts did not read the snapshot in groups.
    fn check_share_resume(&self) -> AnyResult<()> {
        if let Some(after) = self.resume_last_task() {
            bail!(
                "a distributed connector cannot resume the initial snapshot from a position that one host wrote (after '{}'). Run the pipeline on one host to resume from it.",
                after.path
            );
        }
        Ok(())
    }

    /// Minimum group size in bytes. It is `u64::MAX` in a transaction that the
    /// engine cannot resume, because a restart cannot use a group position there.
    fn snapshot_group_bytes(&self) -> u64 {
        if self.config.transaction_mode != IcebergTransactionMode::None
            && !self.consumer.resumes_open_transactions()
        {
            return u64::MAX;
        }
        self.config
            .snapshot_chunk_size
            .unwrap_or(DEFAULT_SNAPSHOT_CHUNK_SIZE)
            .as_bytes()
    }

    /// Plans the unread tasks as [`SNAPSHOT_GROUP_TABLE`] and returns their groups,
    /// or `None` to read the snapshot in one query.
    async fn snapshot_groups(
        &self,
        table: &IcebergTable,
        snapshot_id: Option<i64>,
        group_query: &str,
        receiver: &mut Receiver<PipelineState>,
    ) -> AnyResult<Option<(Arc<SnapshotGroups>, Vec<Range<usize>>)>> {
        let after = self.resume_last_task();
        if self.distributed.is_some() {
            self.check_share_resume()?;
            return Ok(None);
        }
        let Some(snapshot_id) = snapshot_id else {
            return Ok(None);
        };
        let group_bytes = self.snapshot_group_bytes();
        if after.is_none() {
            // Skip planning when the snapshot summary shows it fits one group.
            let total_bytes = table
                .metadata()
                .snapshot_by_id(snapshot_id)
                .and_then(|snapshot| {
                    snapshot
                        .summary()
                        .additional_properties
                        .get("total-files-size")?
                        .parse::<u64>()
                        .ok()
                });
            if group_bytes == u64::MAX || total_bytes.is_some_and(|total| total < group_bytes) {
                return Ok(None);
            }
        }

        let schema = self.datafusion.table_provider("snapshot").await?.schema();
        let groups = Arc::new(SnapshotGroups::new(
            table.clone(),
            snapshot_id,
            schema,
            after.clone(),
        ));
        self.datafusion.deregister_table(SNAPSHOT_GROUP_TABLE)?;
        self.datafusion.register_table(
            SNAPSHOT_GROUP_TABLE,
            Arc::new(SnapshotGroupsProvider(groups.clone())),
        )?;

        let options = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false);
        let df = self
            .datafusion
            .sql_with_options(group_query, options)
            .await
            .map_err(|e| anyhow!("error compiling query '{group_query}': {e}"))?;
        // Planning reads all manifests. A paused pipeline must not read them.
        wait_running(receiver).await;
        // Physical planning calls `scan`, which plans the tasks but reads no data.
        self.retry(|| async {
            df.clone().create_physical_plan().await?;
            Ok(())
        })
        .await
        .map_err(|e| anyhow!("error planning the Iceberg snapshot files: {e}"))?;

        let sizes = groups.task_sizes().unwrap_or_default();
        // At least one task per scan partition.
        let min_tasks = self.datafusion.copied_config().target_partitions();
        // Use this plan even for one group, so the files are planned only once.
        Ok(Some((groups, chunk_ranges(&sizes, group_bytes, min_tasks))))
    }

    /// Reads the groups in order. Queues a position after each group except the last.
    async fn read_snapshot_groups(
        &self,
        snapshot_id: i64,
        groups: &SnapshotGroups,
        ranges: Vec<Range<usize>>,
        group_query: &str,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> bool {
        let n_tasks = ranges.last().map_or(0, |range| range.end);
        // The filter can hold SQL literals with values of the data: `debug` only.
        info!(
            "iceberg {}: reading {n_tasks} data file tasks of the initial snapshot in {} groups{}",
            self.endpoint_name,
            ranges.len(),
            if self.config.snapshot_filter.is_some() {
                " with the snapshot filter (filter withheld, see the debug level)"
            } else {
                ""
            },
        );
        debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "iceberg {}: snapshot group query: {}",
            self.endpoint_name,
            debug_detail(group_query),
        );

        let transaction = self.snapshot_transaction_label();
        for range in ranges {
            groups.set_group(range.clone());
            let read = self
                .execute_snapshot_query(
                    group_query,
                    &format!(
                        "initial snapshot (tasks {} to {} of {n_tasks})",
                        range.start + 1,
                        range.end
                    ),
                    transaction.clone(),
                    input_stream,
                    receiver,
                )
                .await;
            if !read {
                return false;
            }
            groups.finish_group();

            // The caller queues end of input after the last group.
            if range.end < n_tasks {
                let last_task = groups.last_position(&range).unwrap();
                self.queue.push_entry(
                    InputQueueEntry::new_with_aux(
                        Timestamp::now(),
                        QueueEntry::ResumeInfo(Some(IcebergResumeInfo::snapshot_group(
                            snapshot_id,
                            last_task,
                            transaction.clone().flatten(),
                        ))),
                    ),
                    Vec::new(),
                );
            }
        }
        info!(
            "iceberg {}: finished reading initial snapshot",
            self.endpoint_name,
        );
        true
    }

    async fn read_ordered_snapshot(
        &self,
        used_columns: &[String],
        snapshot_id: Option<i64>,
        input_stream: &mut dyn ArrowStream,
        schema: &Relation,
        receiver: &mut Receiver<PipelineState>,
    ) -> bool {
        self.read_ordered_snapshot_inner(used_columns, snapshot_id, input_stream, schema, receiver)
            .await
            .unwrap_or_else(|e| {
                self.consumer.report_diagnostic(
                    true,
                    ConnectorDiagnostic::from_anyhow(e, &self.redactor),
                    None,
                );
                false
            })
    }

    async fn read_ordered_snapshot_inner(
        &self,
        used_columns: &[String],
        snapshot_id: Option<i64>,
        input_stream: &mut dyn ArrowStream,
        schema: &Relation,
        receiver: &mut Receiver<PipelineState>,
    ) -> Result<bool, AnyError> {
        let timestamp_column = self.config.timestamp_column.as_ref().unwrap();

        let timestamp_field = schema.field(timestamp_column).unwrap();

        // The following unwraps are safe, as validated in `validate_timestamp_column`.
        let lateness = timestamp_field.lateness.as_ref().unwrap();

        // Query the table for min and max values of the timestamp column that satisfy the filter.
        let bounds_query = format!(
            "select * from (select cast(min({timestamp_column}) as string) as start_ts, cast(max({timestamp_column}) as string) as end_ts from snapshot {}) where start_ts is not null",
            if let Some(filter) = &self.config.snapshot_filter {
                format!("where {filter}")
            } else {
                String::new()
            }
        );

        let bounds = execute_query_collect(&self.datafusion, &bounds_query).await?;

        info!(
            "iceberg {}: querying the table for min and max timestamp values",
            self.endpoint_name,
        );

        if bounds.len() != 1 || bounds[0].num_rows() != 1 {
            info!(
                "iceberg {}: initial snapshot is empty; the Iceberg table contains no records{}",
                self.endpoint_name,
                if self.config.snapshot_filter.is_some() {
                    " that satisfy the snapshot filter (filter withheld)"
                } else {
                    ""
                }
            );
            return Ok(true);
        }

        if bounds[0].num_columns() != 2 {
            // Should never happen.
            return Err(anyhow!(
                "internal error: query '{bounds_query}' returned a result with {} columns; expected 2 columns",
                bounds[0].num_columns()
            ));
        }

        // When resuming a partially ingested snapshot, start from the
        // checkpointed timestamp upper bound instead of the table minimum, so
        // ranges already ingested are not read again.
        let resume_timestamp = match &*self.last_resume_status.lock().unwrap() {
            Some(IcebergResumeInfo {
                snapshot_timestamp: Some(timestamp),
                ..
            }) => Some(timestamp.clone()),
            _ => None,
        };

        let min_raw = match &resume_timestamp {
            Some(timestamp) => timestamp.clone(),
            None => array_to_string(bounds[0].column(0)).ok_or_else(|| {
                anyhow!(
                    "internal error: cannot retrieve the first column in the output of query '{bounds_query}' as a string"
                )
            })?,
        };

        let max_raw = array_to_string(bounds[0].column(1)).ok_or_else(|| {
            anyhow!(
                "internal error: cannot retrieve the second column in the output of query '{bounds_query}' as a string"
            )
        })?;

        let resumed = if resume_timestamp.is_some() {
            " (resumed from a checkpoint)"
        } else {
            ""
        };
        // The bounds are values of the timestamp column, so they go to `debug`.
        info!(
            "iceberg {}: reading table snapshot in ranges of '{timestamp_column}' (bounds withheld, see the debug level){resumed}",
            self.endpoint_name,
        );
        debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "iceberg {}: {}",
            self.endpoint_name,
            debug_detail(&format!(
                "the snapshot range is '{min_raw} <= {timestamp_column} <= {max_raw}'"
            ))
        );

        let max = timestamp_to_sql_expression(&timestamp_field.columntype, &max_raw);

        let column_names = used_column_list(used_columns);

        // `start` is the wrapped SQL expression fed into range queries; the raw
        // string version is what we record as the resume point.
        let mut start = timestamp_to_sql_expression(&timestamp_field.columntype, &min_raw);
        let mut start_raw = min_raw.clone();

        loop {
            // Evaluate SQL expression for the new end of the interval.
            let end_raw = execute_singleton_query(
                &self.datafusion,
                &format!("select cast(({start} + {lateness}) as string)"),
            )
            .await?;
            let end = timestamp_to_sql_expression(&timestamp_field.columntype, &end_raw);

            // Query the table for the range.
            let mut range_query = format!(
                "select {column_names} from snapshot where {timestamp_column} >= {start} and {timestamp_column} < {end}"
            );
            if let Some(filter) = &self.config.snapshot_filter {
                range_query = format!("{range_query} and {filter}");
            }

            let done = execute_singleton_query(
                &self.datafusion,
                &format!("select cast({end} > {max} as string)"),
            )
            .await?
                == "true";

            // A synchronized connector tags the range's records with the
            // range's start (see `InputQueue::read_synchronized_range`).  The
            // range is no wider than the column's `LATENESS`, as the
            // synchronization requires.
            let read = async {
                let read = self
                    .execute_snapshot_query(
                        &range_query,
                        "range",
                        self.snapshot_transaction_label(),
                        input_stream,
                        receiver,
                    )
                    .await;
                if !read {
                    return false;
                }
                // Commit the range's transaction and record a checkpointable
                // resume point: every record with timestamp < `end_raw` has been
                // ingested, so a resumed read starts from `end_raw`. Recording
                // the raw (unwrapped) timestamp lets the resume path wrap it
                // exactly once.
                //
                // Queue it as part of the range, so that a synchronized
                // connector admits it with the range's records.
                self.push_snapshot_boundary(snapshot_id, &end_raw);
                true
            };
            let read = if self.queue.input_floor().is_some() {
                let lower = timestamp_order_key(timestamp_field, &start_raw)?;
                self.queue.read_synchronized_range(lower, read).await
            } else {
                read.await
            };
            if !read {
                return Ok(false);
            }

            start = end.clone();
            start_raw = end_raw.clone();

            if done {
                break;
            }
        }

        Ok(true)
    }

    /// Push an aux-only queue entry that commits the current snapshot
    /// transaction (if any) and records a checkpointable resume point: the
    /// connector has ingested every record with an event timestamp earlier than
    /// `timestamp` from snapshot `snapshot_id`.
    fn push_snapshot_boundary(&self, snapshot_id: Option<i64>, timestamp: &str) {
        let resume_info = snapshot_id.map(|id| IcebergResumeInfo::snapshot_progress(id, timestamp));
        self.queue.push_entry(
            InputQueueEntry::new_with_aux(Timestamp::now(), QueueEntry::ResumeInfo(resume_info))
                .with_commit_transaction(true),
            Vec::new(),
        );
    }

    /// Allocate and count a follow transaction, or `None` when the mode does not
    /// transact the follow phase. Typed as the queue's `start_transaction` param.
    fn new_follow_transaction_label(&self) -> Option<Option<String>> {
        if matches!(
            self.config.transaction_mode,
            IcebergTransactionMode::Always | IcebergTransactionMode::Catchup
        ) {
            self.metrics
                .follow_transaction_starts
                .fetch_add(1, Ordering::Relaxed);
            let index = self.transaction_index.fetch_add(1, Ordering::AcqRel);
            Some(Some(format!("follow-{index}")))
        } else {
            None
        }
    }

    /// Transaction for a followed snapshot's rows: `always` gets a fresh one per
    /// snapshot, `catchup` shares the window's, `none`/`snapshot` get none.
    fn follow_data_transaction(&self) -> Option<Option<String>> {
        if self.config.transaction_mode == IcebergTransactionMode::Catchup {
            self.catchup_transaction()
        } else {
            self.new_follow_transaction_label()
        }
    }

    /// Open a catchup window that commits at snapshot `target_snapshot_id`, the
    /// last snapshot in the poll batch. Keyed on id, not sequence number: V1
    /// tables number every snapshot 0, so `>= target` would commit immediately.
    fn begin_catchup_window(&self, target_snapshot_id: i64, target_sequence_number: i64) {
        let mut state = self.catchup_state.lock().unwrap();
        state.target_snapshot_id = Some(target_snapshot_id);
        state.transaction = None;
        self.metrics
            .set_catchup_target_sequence_number(target_sequence_number);
    }

    /// Snapshot id the current catchup window commits at, if a window is open.
    fn catchup_target_snapshot_id(&self) -> Option<i64> {
        self.catchup_state.lock().unwrap().target_snapshot_id
    }

    /// Transaction of the current catchup window, allocating (and counting) a
    /// new one when the window has none yet or its previous transaction was
    /// committed by a `Rollback`.
    fn catchup_transaction(&self) -> Option<Option<String>> {
        let mut state = self.catchup_state.lock().unwrap();
        if state.transaction.is_none() {
            state.transaction = self.new_follow_transaction_label();
        }
        state.transaction.clone()
    }

    /// Drop the current catchup transaction label after a `Rollback` committed
    /// it, so the window continues under a fresh label.
    fn abandon_catchup_transaction(&self) {
        self.catchup_state.lock().unwrap().transaction = None;
    }

    /// Close the catchup window and clear the target metric.
    fn reset_catchup_window(&self) {
        *self.catchup_state.lock().unwrap() = CatchupFollowState::default();
        self.metrics.clear_catchup_target_sequence_number();
    }

    /// If `snapshot_id` is the configured `end_snapshot_id`, commit, record
    /// end-of-input, and signal the controller. Returns whether the connector
    /// has reached its end bound and should stop following.
    fn finish_at_end_snapshot(&self, snapshot_id: i64) -> bool {
        if self.config.end_snapshot_id != Some(snapshot_id) {
            return false;
        }
        self.queue.push_entry(
            InputQueueEntry::new_with_aux(
                Timestamp::now(),
                QueueEntry::ResumeInfo(Some(IcebergResumeInfo::eoi(Some(snapshot_id)))),
            )
            .with_commit_transaction(true),
            Vec::new(),
        );
        self.metrics.set_phase(IcebergPhase::Completed);
        self.consumer.eoi();
        info!(
            "iceberg {}: reached snapshot {snapshot_id} configured as 'end_snapshot_id'; stopping the connector",
            self.endpoint_name
        );
        true
    }

    /// Commit the current follow transaction (if any) and record a
    /// checkpointable resume point after fully ingesting follow snapshot
    /// `snapshot_id`. A restart resumes by following the table after it.
    fn push_follow_boundary(&self, snapshot_id: i64) {
        self.queue.push_entry(
            InputQueueEntry::new_with_aux(
                Timestamp::now(),
                QueueEntry::ResumeInfo(Some(IcebergResumeInfo::follow(snapshot_id))),
            )
            .with_commit_transaction(true),
            Vec::new(),
        );
    }

    /// Iceberg field ids for `used_columns`, in the same order, for projecting
    /// the Arrow reader. Columns absent from `schema` are skipped.
    fn project_field_ids(schema: &IcebergSchemaRef, used_columns: &[String]) -> Vec<i32> {
        let name_to_id: std::collections::HashMap<&str, i32> = schema
            .as_struct()
            .fields()
            .iter()
            .map(|field| (field.name.as_str(), field.id))
            .collect();
        used_columns
            .iter()
            .filter_map(|name| name_to_id.get(name.as_str()).copied())
            .collect()
    }

    /// Compute the data-file changelog of `snapshot` relative to its parent by
    /// diffing manifests. Reads the manifests this snapshot added. A snapshot
    /// that removes a data file without its deletion vector also looks in the
    /// live delete manifests for a vector left in the table; the first such
    /// look also rejects V2 position and equality delete files.
    async fn snapshot_delta(
        &self,
        table: &IcebergTable,
        snapshot: &SnapshotRef,
        delete_manifests: &mut DeleteManifests,
    ) -> Result<SnapshotDelta, AnyError> {
        let snapshot_id = snapshot.snapshot_id();
        let (mut files, manifest_list) = self.snapshot_files(table, snapshot).await?;

        let removed_dv_files: HashSet<String> = files
            .removed_dvs
            .iter()
            .filter_map(|dv| dv.data_file.referenced_data_file())
            .collect();
        let removed_files: HashSet<&str> = files
            .removed
            .iter()
            .map(|file| file.data_file.file_path())
            .collect();

        // A data file removed without its vector may still have one, because
        // writers before Iceberg 1.10 left it in the table.
        let unpaired_removed: HashSet<&str> = removed_files
            .iter()
            .copied()
            .filter(|path| !removed_dv_files.contains(*path))
            .collect();

        // An old V2 delete file may have deleted rows we would delete again.
        // `snapshot_files` rejects new ones, so one check is enough.
        let needs_prior_deletes = !files.removed.is_empty() || !files.added_dvs.is_empty();
        let find_v2 = needs_prior_deletes && !delete_manifests.checked_for_v2_deletes;
        let LiveDeletes {
            deletion_vectors: live_dvs,
            v2_delete_file,
        } = self
            .live_deletes(
                table,
                &manifest_list,
                &unpaired_removed,
                find_v2,
                &mut delete_manifests.summaries,
            )
            .await?;
        if let Some(file) = v2_delete_file {
            return Err(v2_delete_file_error(&file));
        }
        if find_v2 {
            delete_manifests.checked_for_v2_deletes = true;
        }

        // Iceberg drops a leftover vector without its data file in a later commit.
        let lone = files.lone_removed_dv_files();
        if !lone.is_empty() {
            // An unknown sequence number reads every data manifest.
            let newest_dv = files
                .removed_dvs
                .iter()
                .filter(|dv| {
                    dv.data_file
                        .referenced_data_file()
                        .is_some_and(|path| lone.contains(&path))
                })
                .map(|dv| dv.sequence_number.unwrap_or(i64::MAX))
                .max()
                .unwrap_or(i64::MAX);
            let live = self
                .live_data_files(table, &manifest_list, &lone, newest_dv)
                .await?;
            files.drop_dangling_dvs(&lone, &live);
        }

        let PairedFiles {
            removed: mut deletes,
            added: inserts,
            new_deletes,
        } = pair_deletion_vectors(snapshot_id, files, live_dvs).map_err(spec_error)?;

        // One DELETE can touch thousands of files, so read them concurrently.
        let new_deletes: Vec<Option<FileRead>> = stream::iter(new_deletes)
            .map(|new_deletes| self.new_deletes_read(table.file_io(), new_deletes))
            .buffer_unordered(self.config.read_concurrency())
            .try_collect()
            .await?;
        deletes.extend(new_deletes.into_iter().flatten());

        Ok(SnapshotDelta { deletes, inserts })
    }

    /// The data files and deletion vectors `snapshot` added or removed, and its
    /// manifest list.
    async fn snapshot_files(
        &self,
        table: &IcebergTable,
        snapshot: &SnapshotRef,
    ) -> Result<(SnapshotFiles, ManifestList), AnyError> {
        let snapshot_id = snapshot.snapshot_id();
        let manifest_list = self.read_manifest_list(table, snapshot).await?;

        let mut files = SnapshotFiles::default();
        for manifest_file in manifest_list.entries() {
            // Only manifests this snapshot wrote carry its ADDED/DELETED
            // entries; the rest are inherited unchanged. Skipping them keeps the
            // diff proportional to the change.
            if manifest_file.added_snapshot_id != snapshot_id {
                continue;
            }

            let manifest = self.read_manifest(table, manifest_file).await?;

            for entry in manifest.entries() {
                // Skip entries carried into this manifest from earlier snapshots
                // (status EXISTING, attributed to a different snapshot id).
                if entry.snapshot_id() != Some(snapshot_id) {
                    continue;
                }

                let is_data = entry.content_type() == DataContentType::Data;
                if !is_data && !is_deletion_vector(entry.data_file()) {
                    return Err(v2_delete_file_error(entry.data_file()));
                }

                let file = EntryFile {
                    data_file: entry.data_file().clone(),
                    partition_spec_id: manifest_file.partition_spec_id,
                    sequence_number: entry.sequence_number(),
                };
                let list = match (entry.status(), is_data) {
                    (ManifestStatus::Added, true) => &mut files.added,
                    (ManifestStatus::Deleted, true) => &mut files.removed,
                    (ManifestStatus::Added, false) => &mut files.added_dvs,
                    (ManifestStatus::Deleted, false) => &mut files.removed_dvs,
                    (ManifestStatus::Existing, _) => continue,
                };
                list.push(file);
            }
        }

        Ok((files, manifest_list))
    }

    /// The live deletion vectors that name a file in `data_files`, and a live
    /// V2 delete file if `find_v2`. Reads only the delete manifests that are
    /// not in `summaries` or whose summary names a file in `data_files`.
    async fn live_deletes(
        &self,
        table: &IcebergTable,
        manifest_list: &ManifestList,
        data_files: &HashSet<&str>,
        find_v2: bool,
        summaries: &mut HashMap<String, DeleteManifestSummary>,
    ) -> Result<LiveDeletes, AnyError> {
        let mut live = LiveDeletes::default();
        if data_files.is_empty() && !find_v2 {
            return Ok(live);
        }
        let (to_read, cached_v2_delete_file) =
            delete_manifests_to_read(manifest_list.entries(), data_files, summaries);
        if find_v2 {
            live.v2_delete_file = cached_v2_delete_file;
        }

        // A large table has many delete manifests, so read them concurrently.
        let mut manifests = stream::iter(to_read)
            .map(|manifest_file| async move {
                let manifest = self.read_manifest(table, manifest_file).await?;
                Ok::<_, AnyError>((manifest_file, manifest))
            })
            .buffer_unordered(self.config.read_concurrency());
        while let Some((manifest_file, manifest)) = manifests.try_next().await? {
            let mut summary = DeleteManifestSummary::default();
            for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
                let file = entry.data_file();
                if !is_deletion_vector(file) {
                    summary.v2_delete_file.get_or_insert_with(|| file.clone());
                    continue;
                }
                let Some(path) = file.referenced_data_file() else {
                    continue;
                };
                summary.dv_file_hashes.insert(path_hash(&path));
                if data_files.contains(path.as_str()) {
                    live.deletion_vectors.push(EntryFile {
                        data_file: file.clone(),
                        partition_spec_id: manifest_file.partition_spec_id,
                        sequence_number: entry.sequence_number(),
                    });
                }
            }
            if find_v2 && live.v2_delete_file.is_none() {
                live.v2_delete_file = summary.v2_delete_file.clone();
            }
            summaries.insert(manifest_file.manifest_path.clone(), summary);
        }
        Ok(live)
    }

    /// The paths in `data_files` that are live data files of `manifest_list`,
    /// where each file has a vector no newer than `newest_dv`.
    async fn live_data_files(
        &self,
        table: &IcebergTable,
        manifest_list: &ManifestList,
        data_files: &HashSet<String>,
        newest_dv: i64,
    ) -> Result<HashSet<String>, AnyError> {
        let manifests = manifest_list
            .entries()
            .iter()
            .filter(|manifest_file| may_hold_files_for(manifest_file, newest_dv));
        let mut manifests = stream::iter(manifests)
            .map(|manifest_file| self.read_manifest(table, manifest_file))
            .buffer_unordered(self.config.read_concurrency());
        let mut live = HashSet::new();
        while let Some(manifest) = manifests.try_next().await? {
            live.extend(live_paths(manifest.entries(), data_files));
        }
        Ok(live)
    }

    /// Whether a failed read of this table can never succeed on a retry.
    fn is_permanent(&self, error: &AnyError) -> bool {
        // iceberg-rust's local reader reports every I/O error as invalid data.
        let local = self
            .config
            .metadata_location
            .as_deref()
            .is_some_and(is_local_location);
        is_permanent_read_error(error, !local)
    }

    /// Runs `read` with the retry policy of data-file reads.
    async fn retry<T, F, Fut>(&self, read: F) -> AnyResult<T>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = AnyResult<T>>,
    {
        let mut retry_count = 0;
        loop {
            // The follow loop reports healthy again once the snapshot is read.
            let e = match read().await {
                Ok(value) => return Ok(value),
                Err(e) => e,
            };
            retry_count += 1;
            let message = format!("{e} (attempt {retry_count})");
            self.consumer
                .update_connector_health(ConnectorHealth::unhealthy(&message));
            if retry_count > self.config.max_retries() || self.is_permanent(&e) {
                return Err(anyhow!(message));
            }
            let backoff_delay = calculate_backoff_delay(retry_count - 1);
            // The error text can quote a data file path, so it goes to `debug`.
            warn!(
                "iceberg {}: error reading the table (attempt {retry_count}); retrying in {backoff_delay:?}. The error text is in the log at the debug level",
                self.endpoint_name
            );
            debug!(
                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                "iceberg {}: {}",
                self.endpoint_name,
                debug_detail(&self.redactor.redact(&message))
            );
            sleep(backoff_delay).await;
        }
    }

    async fn read_manifest_list(
        &self,
        table: &IcebergTable,
        snapshot: &SnapshotRef,
    ) -> AnyResult<ManifestList> {
        let snapshot_id = snapshot.snapshot_id();
        self.retry(|| async {
            table
                .manifest_list_reader(snapshot)
                .load()
                .await
                .map_err(|e| {
                    read_error(
                        e,
                        format!("error reading manifest list of snapshot {snapshot_id}"),
                    )
                })
        })
        .await
    }

    async fn read_manifest(
        &self,
        table: &IcebergTable,
        manifest_file: &ManifestFile,
    ) -> AnyResult<Manifest> {
        let path = &manifest_file.manifest_path;
        self.retry(|| async {
            table
                .manifest_reader()
                .read(manifest_file)
                .await
                .map_err(|e| read_error(e, format!("error reading manifest '{path}'")))
        })
        .await
    }

    /// Read a deletion vector's positions from its Puffin file.
    async fn read_deletion_vector(
        &self,
        file_io: &FileIO,
        dv: &DataFile,
    ) -> AnyResult<RoaringTreemap> {
        let path = dv.file_path();
        let range = deletion_vector_range(dv)?;
        let blob = self
            .retry(|| async {
                let read = async {
                    file_io
                        .new_input(path)?
                        .reader()
                        .await?
                        .read(range.clone())
                        .await
                };
                read.await.map_err(|e: iceberg::Error| {
                    read_error(e, format!("error reading deletion vector '{path}'"))
                })
            })
            .await?;
        decode_deletion_vector(dv, &blob).map_err(spec_error)
    }

    /// A read of the rows `new_deletes` newly deletes, or `None` if there are
    /// none.
    async fn new_deletes_read(
        &self,
        file_io: &FileIO,
        new_deletes: NewDeletes,
    ) -> Result<Option<FileRead>, AnyError> {
        let NewDeletes {
            data_file_path: path,
            added,
            replaced,
        } = new_deletes;

        let old = match &replaced {
            Some(old) => Some(self.read_deletion_vector(file_io, &old.data_file).await?),
            None => None,
        };
        let new = self.read_deletion_vector(file_io, &added.data_file).await?;
        let Some(positions) = newly_deleted(&path, new, old).map_err(spec_error)? else {
            return Ok(None);
        };

        // The reader needs the data file's size, which the vector's entry lacks.
        let file_size_in_bytes = self
            .retry(|| async {
                let metadata = async { file_io.new_input(&path)?.metadata().await };
                metadata.await.map_err(|e: iceberg::Error| {
                    read_error(e, format!("error reading the size of data file '{path}'"))
                })
            })
            .await?
            .size;

        // A deletion vector has the partition of the data file it applies to.
        Ok(Some(FileRead {
            path,
            // The reader reads only Parquet data files.
            file_format: DataFileFormat::Parquet,
            file_size_in_bytes,
            record_count: None,
            partition: added.data_file.partition().clone(),
            partition_spec_id: added.partition_spec_id,
            deletion_vector: None,
            selected_positions: Some(Arc::new(positions)),
        }))
    }

    /// Build an Arrow record-batch stream over `reads`, projecting `field_ids`.
    ///
    /// Uses the iceberg core reader so field-id projection, name mapping, and
    /// identity-partition constants are handled correctly. A read with
    /// selected positions reads the whole file and keeps only those rows.
    fn read_changed_files_stream(
        &self,
        table: &IcebergTable,
        schema: &IcebergSchemaRef,
        field_ids: &[i32],
        name_mapping: &Option<Arc<NameMapping>>,
        reads: &[FileRead],
        queued: HashMap<String, u64>,
    ) -> Result<stream::BoxStream<'static, AnyResult<FileBatch>>, AnyError> {
        let metadata = table.metadata();
        let selected: HashMap<String, Arc<RoaringTreemap>> = reads
            .iter()
            .filter_map(|read| Some((read.path.clone(), read.selected_positions.clone()?)))
            .collect();
        // `_file` tells which file a batch is from; `_pos` is for selected reads.
        let whole_field_ids: Vec<i32> = field_ids
            .iter()
            .copied()
            .chain([RESERVED_FIELD_ID_FILE])
            .collect();
        let selected_field_ids: Vec<i32> = whole_field_ids
            .iter()
            .copied()
            .chain([RESERVED_FIELD_ID_POS])
            .collect();
        let tasks: Vec<Result<FileScanTask, iceberg::Error>> = reads
            .iter()
            .map(|read| {
                let field_ids = match read.selected_positions {
                    Some(_) => &selected_field_ids,
                    None => &whole_field_ids,
                };
                FileScanTask::builder()
                    .with_file_size_in_bytes(read.file_size_in_bytes)
                    .with_start(0)
                    .with_length(read.file_size_in_bytes)
                    .with_record_count(read.record_count)
                    .with_data_file_path(read.path.clone())
                    .with_data_file_format(read.file_format)
                    .with_schema(schema.clone())
                    .with_project_field_ids(field_ids.to_vec())
                    .with_predicate(None)
                    .with_deletes(read.deletion_vector.iter().cloned().collect())
                    // Both `partition` and `partition_spec` must be set for the
                    // reader to materialize identity-partition column constants.
                    .with_partition(Some(read.partition.clone()))
                    .with_partition_spec(
                        metadata
                            .partition_spec_by_id(read.partition_spec_id)
                            .cloned(),
                    )
                    .with_name_mapping(name_mapping.clone())
                    .with_case_sensitive(false)
                    .build()
            })
            .collect();

        let task_stream: FileScanTaskStream = stream::iter(tasks).boxed();

        let runtime = Runtime::try_current()
            .map_err(|e| anyhow!("no tokio runtime available for the Iceberg reader: {e}"))?;
        let options = ArrowReaderOptions::builder()
            .with_data_file_concurrency_limit(self.config.read_concurrency())
            .build();
        let reader = ArrowReaderBuilder::new(table.file_io().clone(), runtime)
            .with_options(options)
            .build();

        let data_columns: Vec<usize> = (0..field_ids.len()).collect();
        // Rows of each file that this attempt read so far.
        let mut read_rows: HashMap<String, u64> = HashMap::new();
        let batch_stream = reader
            .read(task_stream)
            .map_err(|e| read_error(e, "error starting Iceberg data-file read"))?
            .stream()
            .map(move |batch| {
                let batch = batch.map_err(|e| read_error(e, "error reading Iceberg data file"))?;
                if batch.num_rows() == 0 {
                    return Ok((batch.project(&data_columns)?, None));
                }
                let file = batch_file(&batch, data_columns.len())?;
                // Only reads with selected positions add `_pos` after `_file`.
                let batch = if batch.num_columns() > data_columns.len() + 1 {
                    let positions = selected.get(&file).ok_or_else(|| {
                        anyhow!("internal error: no selected positions for data file '{file}'")
                    })?;
                    select_positions(&batch, positions).map_err(|e| {
                        let message = format!("error selecting deleted rows: {e}");
                        e.context(message)
                    })?
                } else {
                    batch
                };
                let batch = batch.project(&data_columns)?;
                let queued = queued.get(&file).copied().unwrap_or_default();
                let read = read_rows.entry(file.clone()).or_default();
                Ok((skip_queued(batch, read, queued), Some(file)))
            })
            .boxed();

        Ok(batch_stream)
    }

    /// Read `reads` and push their rows to the circuit with `polarity`, wrapped
    /// in `transaction`. Retries a transient failure, and the retry skips the
    /// rows that earlier attempts queued.
    #[allow(clippy::too_many_arguments)]
    async fn push_changed_files(
        &self,
        table: &IcebergTable,
        schema: &IcebergSchemaRef,
        field_ids: &[i32],
        name_mapping: &Option<Arc<NameMapping>>,
        reads: &[FileRead],
        polarity: bool,
        mut transaction: Option<Option<String>>,
        descr: &str,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> Result<usize, AnyError> {
        if reads.is_empty() {
            return Ok(0);
        }

        // Rows of each file that earlier attempts queued, which a retry skips.
        let queued = Arc::new(Mutex::new(HashMap::new()));
        let max_retries = self.config.max_retries();
        let mut retry_count = 0;
        loop {
            let queued_before = queued.lock().unwrap().clone();
            let result = match self.read_changed_files_stream(
                table,
                schema,
                field_ids,
                name_mapping,
                reads,
                queued_before,
            ) {
                Ok(stream) => {
                    self.drain_batch_stream(
                        stream,
                        polarity,
                        transaction.clone(),
                        Some(queued.clone()),
                        input_stream,
                        receiver,
                    )
                    .await
                }
                Err(e) => Err(e),
            };

            match result {
                Ok(_) => {
                    // Count the rows of every attempt, each once.
                    let total: u64 = queued.lock().unwrap().values().sum();
                    self.metrics
                        .follow_records_total
                        .fetch_add(total, Ordering::Relaxed);
                    self.consumer
                        .update_connector_health(ConnectorHealth::healthy());
                    return Ok(total as usize);
                }
                Err(e) => {
                    // Commit any open transaction and mark a checkpointable
                    // boundary between retries. The retry skips the rows
                    // already queued, but a restart from this boundary reads
                    // them again (at-least-once).
                    self.queue.push_entry(
                        InputQueueEntry::new_with_aux(Timestamp::now(), QueueEntry::Rollback)
                            .with_commit_transaction(true),
                        Vec::new(),
                    );

                    // The Rollback committed the open catchup transaction, so
                    // continue the window under a fresh label; the retry's rows
                    // are then not attributed to the committed transaction.
                    if self.config.transaction_mode == IcebergTransactionMode::Catchup {
                        self.abandon_catchup_transaction();
                        transaction = self.follow_data_transaction();
                    }

                    retry_count += 1;
                    let message =
                        format!("error reading {descr} after {retry_count} attempt(s): {e}");
                    self.consumer
                        .update_connector_health(ConnectorHealth::unhealthy(&message));
                    if retry_count > max_retries || self.is_permanent(&e) {
                        return Err(anyhow!(message));
                    }
                    let backoff_delay = calculate_backoff_delay(retry_count - 1);
                    // The error text can quote a value or a data file path, so it goes to
                    // `debug`.
                    warn!(
                        "iceberg {}: error reading {descr} after {retry_count} attempt(s); retrying in {backoff_delay:?}. The error text is in the log at the debug level",
                        self.endpoint_name
                    );
                    debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "iceberg {}: {}",
                        self.endpoint_name,
                        debug_detail(&self.redactor.redact(&message))
                    );
                    sleep(backoff_delay).await;
                }
            }
        }
    }

    /// Follow the table: poll for new snapshots after `start_snapshot_id` and
    /// ingest each one's changes, until the worker task is canceled.
    async fn follow_loop(
        &self,
        used_columns: &[String],
        start_snapshot_id: Option<i64>,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) {
        self.metrics.set_phase(IcebergPhase::Follow);
        if let Err(e) = self
            .follow_loop_inner(used_columns, start_snapshot_id, input_stream, receiver)
            .await
        {
            self.consumer.report_diagnostic(
                true,
                ConnectorDiagnostic::from_anyhow(e, &self.redactor),
                Some("iceberg-follow"),
            );
        }
    }

    async fn follow_loop_inner(
        &self,
        used_columns: &[String],
        start_snapshot_id: Option<i64>,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> Result<(), AnyError> {
        let mut last_snapshot_id = start_snapshot_id;
        let mut delete_manifests = DeleteManifests::default();

        loop {
            wait_running(receiver).await;

            // Refresh the table to observe snapshots committed since the last
            // poll. Retries transient catalog throttling.
            let table = self
                .open_table_with_retries()
                .await
                .map_err(|e| anyhow!("error refreshing the Iceberg table: {e}"))?;

            let new_snapshots = snapshots_after(table.metadata(), last_snapshot_id)?;

            if new_snapshots.is_empty() {
                sleep(FOLLOW_POLL_INTERVAL).await;
                continue;
            }

            // Recompute projection and name mapping from the refreshed metadata
            // so schema changes across snapshots are read with the current field
            // ids (Iceberg resolves columns by field id, so old files still read
            // correctly). The Feldera relation is fixed at pipeline creation, so
            // a non-additive change still requires a restart to take effect.
            let schema = table.metadata().current_schema().clone();
            let field_ids = Self::project_field_ids(&schema, used_columns);
            let name_mapping = table_name_mapping(&table)?;

            // `catchup` ingests the whole poll batch in one transaction that
            // commits when the loop reaches the batch's last snapshot.
            let catchup = self.config.transaction_mode == IcebergTransactionMode::Catchup;
            if catchup {
                if let Some(target) = new_snapshots.last() {
                    self.begin_catchup_window(target.snapshot_id(), target.sequence_number());
                }
            }

            for snapshot in new_snapshots {
                wait_running(receiver).await;
                let snapshot_id = snapshot.snapshot_id();

                // Compaction and other metadata-only rewrites carry no logical
                // change; skip reading but still treat the snapshot as a
                // boundary below.
                if !is_noop_operation(&snapshot) {
                    let delta = self
                        .snapshot_delta(&table, &snapshot, &mut delete_manifests)
                        .await?;
                    self.consumer
                        .update_connector_health(ConnectorHealth::healthy());

                    if !delta.is_empty() {
                        let transaction = self.follow_data_transaction();

                        // Deletes before inserts so a same-key rewrite keeps the new
                        // row on a keyed relation (matches the Delta connector).
                        self.push_changed_files(
                            &table,
                            &schema,
                            &field_ids,
                            &name_mapping,
                            &delta.deletes,
                            false,
                            transaction.clone(),
                            &format!("snapshot {snapshot_id} deletes"),
                            input_stream,
                            receiver,
                        )
                        .await?;
                        self.push_changed_files(
                            &table,
                            &schema,
                            &field_ids,
                            &name_mapping,
                            &delta.inserts,
                            true,
                            transaction,
                            &format!("snapshot {snapshot_id} inserts"),
                            input_stream,
                            receiver,
                        )
                        .await?;
                    }

                    self.metrics
                        .follow_snapshots_total
                        .fetch_add(1, Ordering::Relaxed);
                    self.metrics
                        .set_last_ingested_sequence_number(snapshot.sequence_number());
                    debug!(
                        "iceberg {}: ingested follow snapshot {snapshot_id} (sequence number {})",
                        self.endpoint_name,
                        snapshot.sequence_number()
                    );
                }

                if self.finish_at_end_snapshot(snapshot_id) {
                    self.reset_catchup_window();
                    return Ok(());
                }

                // `catchup` holds one transaction open until the loop reaches the
                // window's target snapshot; other modes commit after every
                // snapshot.
                let commit_boundary =
                    !catchup || self.catchup_target_snapshot_id() == Some(snapshot_id);
                if commit_boundary {
                    self.push_follow_boundary(snapshot_id);
                    if catchup {
                        self.reset_catchup_window();
                    }
                }
                last_snapshot_id = Some(snapshot_id);
            }
        }
    }

    async fn worker_task_inner(
        self: Arc<Self>,
        mut input_stream: Box<dyn ArrowStream>,
        schema: Relation,
        mut receiver: Receiver<PipelineState>,
        init_status_sender: mpsc::Sender<Result<(), ControllerError>>,
    ) {
        let _ = self.sql_fields.set(Arc::new(schema.fields.clone()));
        let table = match self.open_table_with_retries().await {
            Err(e) => {
                let _ = init_status_sender.send(Err(e)).await;
                return;
            }
            Ok(table) => table,
        };

        let table = Arc::new(table);

        // A connector that resumes may follow the table.
        let following = self
            .last_resume_status
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|status| status.following);
        let unstarted = self.snapshot_unstarted();

        // Pin the snapshot the connector reads (resolving `latest` to a concrete
        // id) and record it in the reported resume state, so every checkpoint
        // keeps the connector on the same immutable snapshot across restarts.
        let snapshot_id = match self.resolved_snapshot_id(&table) {
            Err(e) => {
                let _ = init_status_sender.send(Err(e)).await;
                return;
            }
            Ok(snapshot_id) => snapshot_id,
        };
        if let Some(snapshot_id) = snapshot_id {
            // Keep a resumed group or range position.
            let mut status = self.last_resume_status.lock().unwrap();
            let mut pinned = status.take().unwrap_or_else(IcebergResumeInfo::initial);
            pinned.snapshot_id = Some(snapshot_id);
            pinned.eoi = false;
            pinned.following = following;
            *status = Some(pinned);
        }

        if self
            .distributed
            .as_ref()
            .is_some_and(|distributed| distributed.shard.is_leader())
        {
            *self.startup_choice.lock().unwrap() = Some(JsonValue::from(snapshot_id));
        }

        if let Err(e) = self.validate_end_snapshot(&table, snapshot_id) {
            let _ = init_status_sender.send(Err(e)).await;
            return;
        }

        let used_columns = match self
            .prepare_snapshot_query(&table, snapshot_id, &schema)
            .await
        {
            Err(e) => {
                let _ = init_status_sender.send(Err(e)).await;
                return;
            }
            Ok(used_columns) => used_columns,
        };

        // Code before this point is part of endpoint initialization.
        // After this point, the thread should continue running until it receives a
        // shutdown command from the controller.
        let _ = init_status_sender.send(Ok(())).await;
        self.opened.store(true, Ordering::Release);

        self.start_distributed_snapshot_transaction(unstarted, &mut receiver)
            .await;

        // A connector that resumes while it follows the table already read its
        // snapshot.
        let reads_snapshot = self.config.snapshot() && !following;
        let read = if reads_snapshot && self.config.timestamp_column.is_none() {
            self.read_unordered_snapshot(
                &table,
                snapshot_id,
                &used_columns,
                input_stream.as_mut(),
                &mut receiver,
            )
            .await
        } else if reads_snapshot {
            // Ordered read: one lateness range per Feldera transaction, each a
            // checkpointable resume point.
            self.read_ordered_snapshot(
                &used_columns,
                snapshot_id,
                input_stream.as_mut(),
                &schema,
                &mut receiver,
            )
            .await
        } else {
            true
        };

        // A synchronized connector orders only its snapshot, so after the
        // snapshot it holds back none of the other hosts.
        self.queue.set_reading_floor(InputFloor::Done);

        // End of input here lets a checkpoint skip the unread part of the snapshot.
        if !read {
            return;
        }

        if reads_snapshot {
            self.metrics
                .snapshot_completed_ts
                .store(now_unix_secs(), Ordering::Relaxed);
            if let Some(snapshot) = self.ingested_snapshot(&table, snapshot_id) {
                self.metrics
                    .set_last_ingested_sequence_number(snapshot.sequence_number());
                info!(
                    "iceberg {}: ingested snapshot {} (sequence number {})",
                    self.endpoint_name,
                    snapshot.snapshot_id(),
                    snapshot.sequence_number(),
                );
            }

            if !self.follows() {
                // Snapshot fully ingested. Commit any open transaction and
                // record end-of-input, so a checkpoint here resumes into the eoi
                // state without re-reading the snapshot.
                self.queue.push_entry(
                    InputQueueEntry::new_with_aux(
                        Timestamp::now(),
                        QueueEntry::ResumeInfo(Some(IcebergResumeInfo::eoi(snapshot_id))),
                    )
                    .with_commit_transaction(true),
                    Vec::new(),
                );
            } else if let Some(snapshot_id) = snapshot_id {
                // snapshot_and_follow: pin a follow resume point at the ingested
                // snapshot, so a restart follows from it instead of re-reading.
                self.push_follow_boundary(snapshot_id);
            } else {
                // snapshot_and_follow on a table with no snapshot: commit the
                // empty snapshot's transaction, which would otherwise stay open
                // until the table gets its first snapshot, and record that a
                // restart follows the table from its first snapshot.
                self.queue.push_entry(
                    InputQueueEntry::new_with_aux(
                        Timestamp::now(),
                        QueueEntry::ResumeInfo(Some(IcebergResumeInfo::follow_from_start())),
                    )
                    .with_commit_transaction(true),
                    Vec::new(),
                );
            }
        }

        if self.follows() {
            // The home host of a distributed connector follows the table
            // alone, so it gets the connector's whole queue.
            if self.distributed.is_some() {
                self.consumer.set_input_share(1, 1);
            }

            // Follow until the worker task is canceled. `snapshot_id` is the
            // start: the snapshot just ingested (snapshot_and_follow) or the
            // resolved starting snapshot (follow-only).
            self.follow_loop(
                &used_columns,
                snapshot_id,
                input_stream.as_mut(),
                &mut receiver,
            )
            .await;
        } else {
            // Nothing follows the snapshot on this host, so the connector is
            // done once the snapshot has been read.  In `follow` mode, a
            // distributed connector's host that does not follow reads nothing.
            if !self.config.snapshot() {
                self.queue.push_entry(
                    InputQueueEntry::new_with_aux(
                        Timestamp::now(),
                        QueueEntry::ResumeInfo(Some(IcebergResumeInfo::eoi(snapshot_id))),
                    ),
                    Vec::new(),
                );
            }
            self.metrics.set_phase(IcebergPhase::Completed);
            self.consumer.eoi();
        }
    }

    /// Open the table, retrying transient catalog throttling with backoff.
    ///
    /// Under load the catalog control plane (notably AWS Glue `GetTable`) can
    /// reject an open with a rate-limit error that clears on retry.
    ///
    /// Only rate-limit errors are retried. A permanent error (missing table, bad
    /// credentials, wrong region) is surfaced immediately: `max_retries` defaults
    /// to unlimited, so retrying it would loop forever.
    async fn open_table_with_retries(&self) -> Result<IcebergTable, ControllerError> {
        let max_retries = self.config.max_retries();
        let mut retry_count = 0;
        loop {
            match self.open_table().await {
                Ok(table) => return Ok(table),
                Err(e)
                    if retry_count >= max_retries || !is_retryable_open_error(&e.to_string()) =>
                {
                    return Err(e);
                }
                Err(e) => {
                    let backoff_delay = calculate_backoff_delay(retry_count);
                    retry_count += 1;
                    // The catalog can name the object it failed to read: `debug` only.
                    warn!(
                        "iceberg {}: error opening the table; retrying in {backoff_delay:?} (attempt {retry_count}). The error text is in the log at the debug level",
                        self.endpoint_name
                    );
                    debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "iceberg {}: error opening the table: {}",
                        self.endpoint_name,
                        debug_detail(&self.redactor.redact(&e.to_string()))
                    );
                    sleep(backoff_delay).await;
                }
            }
        }
    }

    /// Open existing iceberg table.  Use snapshot id or timestamp specified in the configuration, if any.
    async fn open_table(&self) -> Result<IcebergTable, ControllerError> {
        debug!("iceberg {}: opening iceberg table", self.endpoint_name);

        match &self.config.catalog_type {
            None => self.open_table_no_catalog().await,
            Some(catalog_type) => self.open_table_catalog(catalog_type).await,
        }

        // // TODO: Validate that table schema matches relation schema

        // // TODO: Validate that timestamp is a valid column.
    }

    async fn open_table_no_catalog(&self) -> Result<IcebergTable, ControllerError> {
        // Safe due to checks in 'validate_catalog_config'.
        let metadata_location = self.config.metadata_location.as_ref().unwrap();

        // Object stores (a URL with a non-`file` scheme) need the
        // scheme-resolving factory and its props (credentials, region).
        let file_io = if !is_local_location(metadata_location) {
            FileIOBuilder::new(storage_factory())
                .with_props(&self.config.fileio_config)
                .build()
        } else {
            // Local table: a `file://` URL or a bare path. The factory can't
            // read a bare path (it URL-parses every path, and e.g.
            // `/tmp/t/metadata.json` has no scheme), so use the plain
            // filesystem reader, which takes the string as a file path.
            FileIO::new_with_fs()
        };

        // `StaticTable` loads the metadata read-only and wires up the current
        // tokio runtime for us. (Glue/REST get their table from the catalog.)
        let table_ident = TableIdent::from_strs(["default", "table"]).unwrap();
        let table = StaticTable::from_metadata_file(metadata_location, table_ident, file_io)
            .await
            .map_err(|e| {
                ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    &format!("error opening Iceberg table at '{metadata_location}': {e}"),
                )
            })?;

        Ok(table.into_table())
    }

    /// Loads the table from the configured catalog.
    async fn open_table_catalog(
        &self,
        catalog_type: &IcebergCatalogType,
    ) -> Result<IcebergTable, ControllerError> {
        let transport_error =
            |e| ControllerError::input_transport_error(&self.endpoint_name, true, e);
        let catalog = CatalogConfig {
            catalog_type,
            glue: &self.config.glue_catalog_config,
            rest: &self.config.rest_catalog_config,
            s3tables: &self.config.s3tables_catalog_config,
            fileio: &self.config.fileio_config,
        }
        .load()
        .await
        .map_err(transport_error)?;

        let table_ident = self.table_ident().unwrap()?;

        catalog
            .load_table(&table_ident)
            .await
            .map_err(|e| transport_error(anyhow!("error loading Iceberg table: {e}")))
    }

    /// Validate the filter expression specified in the 'snapshot_filter' parameter.
    fn validate_snapshot_filter(&self) -> Result<(), ControllerError> {
        if let Some(filter) = &self.config.snapshot_filter {
            validate_sql_expression(filter).map_err(|e| {
                ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    &format!("error parsing 'snapshot_filter' expression '{filter}': {e}"),
                )
            })?;
        }

        Ok(())
    }

    /// Prepare to read initial snapshot, if required by endpoint configuration.
    ///
    /// * register snapshot as a datafusion table
    /// * validate snapshot config: filter condition and timestamp column
    ///
    /// Returns the columns snapshot queries must select (see [`used_columns`]);
    /// empty when the configuration requires no snapshot.
    async fn prepare_snapshot_query(
        &self,
        table: &IcebergTable,
        snapshot_id: Option<i64>,
        schema: &Relation,
    ) -> Result<Vec<String>, ControllerError> {
        // Compute `used_columns` for both modes: follow reads no initial
        // snapshot but still projects changed files by it. The datafusion table
        // and timestamp validation below run only when a snapshot is read.

        // Validate the filter before `config_referenced_columns` extracts
        // column names from it, so an invalid filter fails with a parse error
        // rather than being silently ignored during column selection.
        self.validate_snapshot_filter()?;

        trace!(
            "iceberg {}: registering table with Datafusion",
            self.endpoint_name,
        );

        let provider =
            IcebergTableProvider::from_table(table.clone(), snapshot_id).map_err(|e| {
                ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    &format!("error creating Datafusion table provider: {e}"),
                )
            })?;

        // `iceberg_input_serde_config` reads a TIMESTAMP column as microseconds,
        // so it must be an Arrow timestamp, not an integer.
        check_used_timestamp_columns(provider.schema().as_ref(), schema, &self.config).map_err(
            |e| ControllerError::invalid_transport_configuration(&self.endpoint_name, &e),
        )?;

        let used_columns = used_columns(provider.schema().as_ref(), schema, &self.config);
        if used_columns.is_empty() {
            return Err(ControllerError::invalid_transport_configuration(
                &self.endpoint_name,
                "the connector would read no columns: none of the columns declared in the SQL table exist in the Iceberg table (columns skipped via the 'skip_unused_columns' table property don't count); check that the connector points to the correct table",
            ));
        }

        // Follow-only mode skips this: it reads changed files through the Arrow
        // reader, not the datafusion `snapshot` table.
        if self.config.snapshot() {
            let provider: Arc<dyn TableProvider> = match &self.distributed {
                Some(distributed) => {
                    let consumer = self.consumer.clone();
                    Arc::new(IcebergShareTableProvider::new(
                        &self.endpoint_name,
                        table.clone(),
                        snapshot_id,
                        provider.schema(),
                        distributed.shard,
                        ShareReporter::new(move |mine, total| {
                            consumer.set_input_share(mine, total)
                        }),
                    ))
                }
                None => Arc::new(provider),
            };
            self.datafusion
                .register_table("snapshot", provider)
                .map_err(|e| {
                    ControllerError::input_transport_error(
                        &self.endpoint_name,
                        true,
                        anyhow!("failed to register table snapshot with datafusion: {e}"),
                    )
                })?;

            if let Some(timestamp_column) = &self.config.timestamp_column {
                validate_timestamp_column(
                    &self.endpoint_name,
                    timestamp_column,
                    &self.datafusion,
                    schema,
                    "see Iceberg connector documentation for more details: https://docs.feldera.com/connectors/sources/iceberg"
                )
                .await?;
            };
        }

        Ok(used_columns)
    }

    /// The concrete id of the snapshot the connector reads, pinned across
    /// restarts. `Ok(None)` when the table has no snapshot (empty table read in
    /// `Latest` mode).
    ///
    /// On resume the id recorded in the checkpoint wins, so the connector reads
    /// the same immutable snapshot even if the table advanced. Otherwise it
    /// resolves the configured selector: `Latest` becomes the table's current
    /// snapshot id, so the choice is frozen at the first read and every later
    /// checkpoint pins it.
    fn resolved_snapshot_id(&self, table: &IcebergTable) -> Result<Option<i64>, ControllerError> {
        match &*self.last_resume_status.lock().unwrap() {
            Some(IcebergResumeInfo {
                snapshot_id: Some(snapshot_id),
                ..
            }) => return Ok(Some(*snapshot_id)),
            // Follows the table from its first snapshot.
            Some(IcebergResumeInfo {
                snapshot_id: None,
                following: true,
                ..
            }) => return Ok(None),
            _ => (),
        }

        if let Some(snapshot_id) = self.chosen_snapshot_id()? {
            return Ok(snapshot_id);
        }

        let metadata = table.metadata();
        match self.snapshot_descr()? {
            SnapshotDescr::SnapshotId(snapshot_id) => Ok(Some(snapshot_id)),
            SnapshotDescr::Timestamp(ts) => {
                let ts_ms = ts.epoch_millis();
                match metadata
                    .history()
                    .iter()
                    .rev()
                    .find(|log| log.timestamp_ms() <= ts_ms)
                {
                    Some(snapshot_log) => Ok(Some(snapshot_log.snapshot_id)),
                    None => Err(ControllerError::input_transport_error(
                        &self.endpoint_name,
                        true,
                        anyhow!(
                            "Iceberg connector configuration specifies timestamp {}; however Iceberg table does not contain a snapshot with the same or earlier timestamp",
                            ts.format_utc("%F %T%.f %Z")
                        ),
                    )),
                }
            }
            SnapshotDescr::Latest => Ok(metadata.current_snapshot().map(|s| s.snapshot_id())),
        }
    }

    /// Require `end_snapshot_id` to name a committed snapshot after the start.
    /// Snapshot ids are unordered, so a bound not in the followed history would
    /// make the connector follow forever; reject it up front instead.
    fn validate_end_snapshot(
        &self,
        table: &IcebergTable,
        start_snapshot_id: Option<i64>,
    ) -> Result<(), ControllerError> {
        let Some(end) = self.config.end_snapshot_id else {
            return Ok(());
        };
        if Some(end) == start_snapshot_id {
            return Err(ControllerError::invalid_transport_configuration(
                &self.endpoint_name,
                &format!(
                    "'end_snapshot_id' {end} is the starting snapshot; set it to a later snapshot so the connector ingests at least one change before stopping"
                ),
            ));
        }
        let after = snapshots_after(table.metadata(), start_snapshot_id).map_err(|e| {
            ControllerError::invalid_transport_configuration(&self.endpoint_name, &e.to_string())
        })?;
        if !after.iter().any(|s| s.snapshot_id() == end) {
            return Err(ControllerError::invalid_transport_configuration(
                &self.endpoint_name,
                &format!(
                    "'end_snapshot_id' {end} is not a snapshot committed after the starting snapshot in the table's current history. Set it to an existing snapshot that follows the start; an id that has not been committed yet cannot be used as an end bound because Iceberg snapshot ids are not ordered."
                ),
            ));
        }
        Ok(())
    }

    /// The Iceberg snapshot the connector reads, `None` if the table has no matching snapshot.
    fn ingested_snapshot(
        &self,
        table: &IcebergTable,
        snapshot_id: Option<i64>,
    ) -> Option<SnapshotRef> {
        table.metadata().snapshot_by_id(snapshot_id?).cloned()
    }

    /// Execute a SQL query to load a complete or partial snapshot of the table.
    /// Returns false after a reported error.
    async fn execute_snapshot_query(
        &self,
        query: &str,
        descr: &str,
        transaction: Option<Option<String>>,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> bool {
        let descr = format!("{descr} query '{query}'");
        debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "iceberg {}: {}",
            self.endpoint_name,
            debug_detail(&format!(
                "retrieving data from the Iceberg table snapshot using {descr}"
            )),
        );

        let options: SQLOptions = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false);

        let df = match self.datafusion.sql_with_options(query, options).await {
            Ok(df) => df,
            Err(e) => {
                self.consumer.report_diagnostic(
                    true,
                    ConnectorDiagnostic::from_anyhow(
                        anyhow!("error compiling query '{query}': {e}"),
                        &self.redactor,
                    ),
                    None,
                );
                return false;
            }
        };

        // On terminal failure `execute_df` has already reported the error to the
        // consumer, which stops ingestion; nothing more to do here.
        self.execute_df(df, true, &descr, transaction, input_stream, receiver)
            .await
            .is_ok()
    }

    /// Execute a prepared dataframe and push data from it to the circuit,
    /// retrying the whole dataframe on transient failures.
    ///
    /// The object-store reads underlying an Iceberg scan can fail intermittently
    /// (timeouts, throttling). Since a partially consumed dataframe stream cannot
    /// be resumed mid-flight, we retry the entire dataframe with exponential
    /// backoff. On terminal failure the error is reported to the consumer and
    /// returned.
    ///
    /// * `polarity` - determines whether records in the dataframe should be
    ///   inserted to or deleted from the table.
    ///
    /// * `descr` - dataframe description used to construct error message.
    ///
    /// * `transaction` - when `Some`, the dataframe's records are wrapped in a
    ///   Feldera transaction: entries carry the start label; the transaction is
    ///   committed by the caller's snapshot-boundary entry once the chunk
    ///   completes.
    ///
    /// * `input_stream` - handle to push updates to.
    ///
    /// * `receiver` - used to block the function until the endpoint is unpaused.
    async fn execute_df(
        &self,
        dataframe: DataFrame,
        polarity: bool,
        descr: &str,
        transaction: Option<Option<String>>,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> Result<usize, AnyError> {
        let max_retries = self.config.max_retries();
        let mut retry_count = 0;
        loop {
            match self
                .execute_df_inner(
                    dataframe.clone(),
                    polarity,
                    transaction.clone(),
                    input_stream,
                    receiver,
                )
                .await
            {
                Ok(total_records) => {
                    self.metrics
                        .snapshot_records_total
                        .fetch_add(total_records as u64, Ordering::Relaxed);
                    self.consumer
                        .update_connector_health(ConnectorHealth::healthy());
                    return Ok(total_records);
                }
                Err(e) => {
                    // Commit any transaction started by this attempt and mark a
                    // checkpointable boundary between retries. The partial data
                    // already queued is not rolled back, so a retry re-reads the
                    // whole dataframe and may re-emit those rows (at-least-once).
                    //
                    // A distributed snapshot's transaction must contain every
                    // host's whole part of the snapshot, so that the home
                    // host's changes to the table cannot reach the circuit
                    // before rows that this host reads again.  So it stays
                    // open, and the retry reads into it again.
                    let commit = self.distributed.is_none() || transaction.is_none();
                    if commit {
                        // The retry opens a new transaction to count.
                        *self.counted_snapshot_transaction.lock().unwrap() = None;
                    }
                    self.queue.push_entry(
                        InputQueueEntry::new_with_aux(Timestamp::now(), QueueEntry::Rollback)
                            .with_commit_transaction(commit),
                        Vec::new(),
                    );

                    retry_count += 1;
                    if retry_count > max_retries || self.is_permanent(&e) {
                        let message =
                            format!("error retrieving {descr} after {retry_count} attempt(s): {e}");
                        self.consumer
                            .update_connector_health(ConnectorHealth::unhealthy(&message));
                        self.consumer.report_diagnostic(
                            true,
                            ConnectorDiagnostic::from_anyhow(
                                anyhow!(message.clone()),
                                &self.redactor,
                            ),
                            Some("iceberg-read"),
                        );
                        return Err(anyhow!(message));
                    }
                    let backoff_delay = calculate_backoff_delay(retry_count - 1);
                    let message = format!(
                        "error retrieving {descr} after {retry_count} attempt(s): {e}; retrying in {backoff_delay:?}"
                    );
                    self.consumer
                        .update_connector_health(ConnectorHealth::unhealthy(&message));
                    // `descr` holds a query with timestamp bounds, and the error text can quote
                    // a value or a data file path, so both go to `debug`.
                    warn!(
                        "iceberg {}: error reading the table snapshot after {retry_count} attempt(s); retrying in {backoff_delay:?}. The query and the error text are in the log at the debug level",
                        self.endpoint_name
                    );
                    debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "iceberg {}: {}",
                        self.endpoint_name,
                        debug_detail(&self.redactor.redact(&message))
                    );
                    sleep(backoff_delay).await;
                }
            }
        }
    }

    /// A single attempt of the `execute_df` retry loop.
    ///
    /// Record batches are parsed by `num_parsers` jobs at a time. Parsing runs
    /// concurrently, but [`JobQueue`] preserves ordering, so parsed buffers reach
    /// the input queue in the same order the batches were read.
    async fn execute_df_inner(
        &self,
        dataframe: DataFrame,
        polarity: bool,
        transaction: Option<Option<String>>,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> Result<usize, AnyError> {
        wait_running(receiver).await;

        if let Some(label) = &transaction {
            let mut counted = self.counted_snapshot_transaction.lock().unwrap();
            if label.is_none() || *counted != *label {
                self.metrics
                    .snapshot_transaction_starts
                    .fetch_add(1, Ordering::Relaxed);
                counted.clone_from(label);
            }
        }

        let stream = dataframe
            .execute_stream()
            .await
            .map_err(datafusion_read_error)?
            .map(|batch| Ok((batch.map_err(datafusion_read_error)?, None)))
            .boxed();

        // The dataframe compiled and started streaming: the connector is healthy.
        self.consumer
            .update_connector_health(ConnectorHealth::healthy());

        #[cfg(feature = "testing")]
        feldera_adapterlib::test::maybe_panic(
            feldera_adapterlib::test::PanicSite::Read,
            self.config.metadata_location.as_deref().unwrap_or_default(),
        );

        self.drain_batch_stream(stream, polarity, transaction, None, input_stream, receiver)
            .await
    }

    /// Parse a record-batch stream with `num_parsers` jobs at a time and push the
    /// resulting buffers to the input queue in enqueue order.
    ///
    /// Shared by the snapshot read path ([`Self::execute_df_inner`]) and the follow
    /// read path ([`Self::push_changed_files`]). Blocks while the pipeline is paused.
    async fn drain_batch_stream(
        &self,
        mut stream: stream::BoxStream<'static, AnyResult<FileBatch>>,
        polarity: bool,
        transaction: Option<Option<String>>,
        queued: Option<Arc<Mutex<HashMap<String, u64>>>>,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> Result<usize, AnyError> {
        let mut num_batches = 0;
        let mut total_records = 0usize;

        let queue = self.queue.clone();
        let num_parsers = self.config.num_parsers() as usize;
        let fields = self.sql_fields();
        #[cfg(feature = "testing")]
        let table = self.config.metadata_location.clone().unwrap_or_default();

        // Job queue that parses record batches on the parser pool and pushes the
        // resulting buffers to the input queue in enqueue order.
        let job_queue = JobQueue::<
            (FileBatch, Timestamp),
            (
                Option<StagedInputBuffer>,
                Vec<ParseError>,
                Timestamp,
                Option<(String, u64)>,
            ),
        >::new(
            num_parsers,
            // Each worker forks its own stream, since the closure can't capture
            // the borrowed `&mut input_stream`.
            move || {
                let fields = fields.clone();
                let mut input_stream = input_stream.fork();
                #[cfg(feature = "testing")]
                let table = table.clone();
                Box::new(move |((batch, file), timestamp): (FileBatch, _)| {
                    #[cfg(feature = "testing")]
                    feldera_adapterlib::test::maybe_panic(
                        feldera_adapterlib::test::PanicSite::Parse,
                        &table,
                    );
                    let rows = file.map(|file| (file, batch.num_rows() as u64));
                    let (buffer, errors) =
                        Self::parse_record_batch(batch, polarity, &fields, input_stream.as_mut());
                    // Stage the parsed buffer so the flush cost is paid here,
                    // ahead of circuit demand, rather than when the controller
                    // drains the queue.
                    let staged_buffer = buffer.map(|buffer| {
                        let len = buffer.len();
                        StagedInputBuffer::new(input_stream.stage(vec![buffer]), len)
                    });
                    (staged_buffer, errors, timestamp, rows)
                })
            },
            move |(buffer, errors, timestamp, rows)| {
                // Data buffers carry no independent resume point, so their aux is
                // `ResumeInfo(None)`; the caller's snapshot-boundary entry
                // records the checkpointable position. Setting the start label on
                // every entry is idempotent: the input queue starts the
                // transaction on the first flushed entry and ignores the label
                // thereafter.
                queue.push_entry(
                    InputQueueEntry::new_with_aux(timestamp, QueueEntry::ResumeInfo(None))
                        .with_buffer(buffer)
                        .with_start_transaction(transaction.clone()),
                    errors,
                );
                // Count only the rows that reached the queue, which a retry skips.
                if let (Some(queued), Some((file, rows))) = (&queued, rows) {
                    *queued.lock().unwrap().entry(file).or_default() += rows;
                }
            },
        );

        // Use the timestamp when the batch was retrieved as the ingestion timestamp.
        let mut timestamp = Timestamp::now();

        while let Some(batch) = stream.next().await {
            wait_running(receiver).await;
            let batch = match batch {
                Ok(batch) => batch,
                Err(e) => {
                    // Let the batches read before the error reach the queue, so
                    // that none is pushed after the caller's `Rollback`.
                    job_queue.flush().await;
                    let message = format!("error retrieving batch {num_batches}: {e}");
                    return Err(e.context(message));
                }
            };
            num_batches += 1;
            total_records += batch.0.num_rows();
            job_queue.push_job((batch, timestamp)).await;
            timestamp = Timestamp::now();
        }

        job_queue.flush().await;
        Ok(total_records)
    }

    /// Parse a single record batch into an input buffer.
    fn parse_record_batch(
        batch: RecordBatch,
        polarity: bool,
        fields: &[Field],
        input_stream: &mut dyn ArrowStream,
    ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
        // `iceberg_input_serde_config` reads timestamps as microseconds. The startup
        // check is not sufficient: the schema of the table can change later.
        let batch = match check_timestamp_columns(fields, batch.schema_ref())
            .map_err(|e| e.to_string())
            .and_then(|()| timestamps_to_micros(batch, fields).map_err(|e| e.to_string()))
        {
            Ok(batch) => batch,
            Err(e) => {
                return (None, vec![ParseError::bin_envelope_error(e, &[], None)]);
            }
        };
        // Columns in declaration order are read by position, which is faster.
        let (batch, by_name) = order_columns(batch, fields);
        if let Some(reason) = by_name {
            debug!("reading the records of a batch by field name: {reason}");
        }
        let result = if polarity {
            input_stream.insert(&batch, &None)
        } else {
            input_stream.delete(&batch, &None)
        };
        let errors = result.map_or_else(
            |e| {
                vec![ParseError::bin_envelope_error(
                    format!("error deserializing records read from the Iceberg table: {e}"),
                    &[],
                    None,
                )]
            },
            |()| Vec::new(),
        );

        (input_stream.take_all(), errors)
    }
}

/// Block until the state is `Running`.
async fn wait_running(receiver: &mut Receiver<PipelineState>) {
    // An error indicates that the channel was closed.  It's ok to ignore
    // the error as this situation will be handled by the top-level select,
    // which will abort the worker thread.
    let _ = receiver
        .wait_for(|state| state == &PipelineState::Running)
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field as ArrowField};
    use feldera_types::program_schema::{ColumnType, PropertyValue, SourcePosition, SqlIdentifier};
    use serde_json::json;
    use std::collections::BTreeMap;

    #[test]
    fn snapshot_partitions_together_read_the_host_parallelism() {
        use iceberg_datafusion::DataFileConcurrencyLimit;
        let parallelism = std::thread::available_parallelism().unwrap().get();
        for partitions in [1, 3, parallelism, 4 * parallelism] {
            let cfg =
                snapshot_read_concurrency(SessionConfig::new().with_target_partitions(partitions));
            let limit = IcebergDataFusionConfig::from_config_or_default(&cfg)
                .execution
                .data_file_concurrency_limit;
            let DataFileConcurrencyLimit::Fixed(per_partition) = limit else {
                panic!("expected a fixed limit, got {limit}");
            };
            assert!(
                per_partition * partitions >= parallelism,
                "{partitions} partitions"
            );
            assert!(
                (per_partition - 1) * partitions < parallelism,
                "{partitions} partitions"
            );
        }
    }

    #[test]
    fn storage_factory_constructs() {
        // Smoke test; scheme dispatch is covered upstream in iceberg-rust.
        let _factory = storage_factory();
    }

    #[test]
    fn legacy_gcs_endpoint_key_still_applies() {
        let mut props = std::collections::HashMap::from([(
            "gcs.service.path".to_string(),
            "http://fake-gcs:4443".to_string(),
        )]);
        super::apply_fileio_defaults(&mut props);
        assert_eq!(
            props.get(iceberg::io::GCS_SERVICE_HOST).map(String::as_str),
            Some("http://fake-gcs:4443")
        );
    }

    #[test]
    fn io_timeout_defaults_to_60s_unless_set() {
        let key = iceberg_storage_opendal::OPENDAL_IO_TIMEOUT_MS;
        let mut props = std::collections::HashMap::new();
        super::apply_fileio_defaults(&mut props);
        assert_eq!(props.get(key).map(String::as_str), Some("60000"));

        let mut props = std::collections::HashMap::from([(key.to_string(), "5000".to_string())]);
        super::apply_fileio_defaults(&mut props);
        assert_eq!(props.get(key).map(String::as_str), Some("5000"));
    }

    #[test]
    fn retryable_open_error_matches_only_throttling() {
        // A real Glue throttling rejection is retried.
        let glue_throttle = "error loading Iceberg table: Unexpected => Operation failed \
            for hitting aws sdk error, source: aws sdk error: ServiceError { source: \
            Unhandled { source: ErrorMetadata { code: Some(\"ThrottlingException\"), \
            message: Some(\"Rate exceeded\") } } }";
        assert!(is_retryable_open_error(glue_throttle));

        // Permanent failures must fail fast, not retry.
        for permanent in [
            "error loading Iceberg table: table `db.t` not found",
            "error creating Glue catalog client: missing credentials",
            "request throttling is disabled for this method",
            "the table was not throttled; it does not exist",
        ] {
            assert!(!is_retryable_open_error(permanent), "{permanent}");
        }
    }

    fn config(value: serde_json::Value) -> IcebergReaderConfig {
        serde_json::from_value(value).unwrap()
    }

    fn snapshot_config() -> IcebergReaderConfig {
        config(json!({"mode": "snapshot", "metadata_location": "/tmp/metadata.json"}))
    }

    /// SQL field named `name`; `nullable`, `unused`, and `default` control
    /// whether `skip_unused_columns` may skip it.
    fn field(name: &str, nullable: bool, unused: bool, default: Option<&str>) -> Field {
        let mut field = Field::new(SqlIdentifier::new(name, false), ColumnType::int(nullable))
            .with_unused(unused);
        field.default = default.map(String::from);
        field
    }

    fn relation(fields: Vec<Field>, skip_unused_columns: bool) -> Relation {
        let zero = SourcePosition {
            start_line_number: 0,
            start_column: 0,
            end_line_number: 0,
            end_column: 0,
        };
        let mut properties = BTreeMap::new();
        if skip_unused_columns {
            properties.insert(
                "skip_unused_columns".to_string(),
                PropertyValue {
                    value: "true".to_string(),
                    key_position: zero,
                    value_position: zero,
                },
            );
        }
        Relation::new(
            SqlIdentifier::new("test_table", false),
            fields,
            false,
            properties,
        )
    }

    fn arrow_schema(names: &[&str]) -> ArrowSchema {
        ArrowSchema::new(
            names
                .iter()
                .map(|name| ArrowField::new(*name, DataType::Int32, true))
                .collect::<Vec<_>>(),
        )
    }

    /// A TIMESTAMP column stored as an integer stops the connector only when
    /// the connector reads the column.
    #[test]
    fn timestamp_check_skips_unread_columns() {
        let fields = vec![
            field("used", false, false, None),
            Field::new(SqlIdentifier::new("ts", false), ColumnType::timestamp(true))
                .with_unused(true),
        ];
        let table_schema = arrow_schema(&["used", "ts"]);
        let config = snapshot_config();

        let read =
            check_used_timestamp_columns(&table_schema, &relation(fields.clone(), false), &config);
        assert!(read
            .unwrap_err()
            .starts_with("column ts has SQL type TIMESTAMP"));
        check_used_timestamp_columns(&table_schema, &relation(fields, true), &config).unwrap();
    }

    /// The projection is the intersection of the Iceberg schema and the SQL
    /// declaration: table-only columns (`b`, `uuid`) are never read, and
    /// SQL-only columns (`missing`) are never selected. Output follows table
    /// schema order, not declaration order.
    #[test]
    fn used_columns_selects_sql_declared_table_columns_in_table_order() {
        let schema = relation(
            vec![
                field("c", true, false, None),
                field("a", true, false, None),
                field("missing", true, false, None),
            ],
            false,
        );
        let table_schema = arrow_schema(&["a", "b", "c", "uuid"]);

        assert_eq!(
            used_columns(&table_schema, &schema, &snapshot_config()),
            vec!["a", "c"]
        );
    }

    /// Names match case-insensitively, and the query uses the table's own
    /// spelling (quoted identifiers resolve case-sensitively in datafusion).
    #[test]
    fn used_columns_matches_case_insensitively() {
        let schema = relation(vec![field("tstz", true, false, None)], false);
        let table_schema = arrow_schema(&["TsTz"]);

        assert_eq!(
            used_columns(&table_schema, &schema, &snapshot_config()),
            vec!["TsTz"]
        );
    }

    #[test]
    fn used_columns_empty_when_nothing_matches() {
        let schema = relation(vec![field("x", true, false, None)], false);
        let table_schema = arrow_schema(&["a", "b"]);

        assert!(used_columns(&table_schema, &schema, &snapshot_config()).is_empty());
    }

    /// With the `skip_unused_columns` table property, a column is dropped only
    /// when it is unused *and* omittable (nullable or defaulted) *and* not
    /// referenced by `snapshot_filter`. Without the property, everything the
    /// SQL table declares is read.
    #[test]
    fn skip_unused_columns_drops_only_omittable_unreferenced_columns() {
        let fields = vec![
            field("used", false, false, None), // read by a view -> kept
            field("unused_nullable", true, true, None), // skippable -> dropped
            field("unused_nonnull", false, true, None), // not omittable -> kept
            field("unused_default", false, true, Some("0")), // defaulted -> dropped
            field("unused_filtered", true, true, None), // filter needs it -> kept
        ];
        let table_schema = arrow_schema(&[
            "used",
            "unused_nullable",
            "unused_nonnull",
            "unused_default",
            "unused_filtered",
        ]);
        let config = config(json!({
            "mode": "snapshot",
            "metadata_location": "/tmp/metadata.json",
            "snapshot_filter": "unused_filtered > 10",
        }));

        assert_eq!(
            used_columns(&table_schema, &relation(fields.clone(), false), &config).len(),
            5
        );
        assert_eq!(
            used_columns(&table_schema, &relation(fields, true), &config),
            vec!["used", "unused_nonnull", "unused_filtered"]
        );
    }

    #[test]
    fn used_column_list_quotes_identifiers() {
        let columns = vec![
            "simple".to_string(),
            "with\"quote".to_string(),
            "With Space".to_string(),
        ];

        assert_eq!(
            used_column_list(&columns),
            r#""simple", "with""quote", "With Space""#
        );
    }

    /// Resume metadata must survive a JSON round trip unchanged: the connector
    /// serializes it into the checkpoint and deserializes it back on resume.
    #[test]
    fn resume_info_json_round_trip() {
        for resume_info in [
            IcebergResumeInfo::initial(),
            IcebergResumeInfo::eoi(Some(555)),
            IcebergResumeInfo::snapshot_progress(1234567890123456789, "2024-01-02 00:00:00"),
        ] {
            let json = serde_json::to_value(&resume_info).unwrap();
            let parsed = parse_resume_info::<IcebergResumeInfo>(&json).unwrap();
            assert_eq!(parsed, resume_info);
        }
    }

    /// Every resume point the connector records is seekable, so it must map to
    /// `Resume::Seek` (at-least-once), never `Resume::Replay` (exactly-once,
    /// which the connector does not support).
    #[test]
    fn resume_info_maps_to_seek() {
        for resume_info in [
            IcebergResumeInfo::initial(),
            IcebergResumeInfo::eoi(None),
            IcebergResumeInfo::snapshot_progress(42, "2024-01-02 00:00:00"),
        ] {
            let resume = resume_info.to_resume();
            let Resume::Seek { seek } = resume else {
                panic!("expected Resume::Seek, got {resume:?}");
            };
            // The seek payload deserializes back into the same resume info.
            assert_eq!(
                parse_resume_info::<IcebergResumeInfo>(&seek).unwrap(),
                resume_info
            );
        }
    }

    /// A large i64 snapshot id must round-trip exactly through the resume info.
    /// This is why the opaque snapshot id lives in resume metadata (JSON, exact)
    /// rather than in the f64 sequence-number gauge, which loses precision above
    /// 2^53.
    #[test]
    fn resume_info_preserves_large_snapshot_id() {
        let snapshot_id = 8_070_808_040_601_692_143_i64;
        let resume_info = IcebergResumeInfo::snapshot_progress(snapshot_id, "2024-01-02 00:00:00");
        let json = serde_json::to_value(&resume_info).unwrap();
        let parsed = parse_resume_info::<IcebergResumeInfo>(&json).unwrap();
        assert_eq!(parsed.snapshot_id, Some(snapshot_id));
    }
}

#[cfg(test)]
mod deletion_vector_tests {
    use super::*;
    use iceberg::spec::DataFileBuilder;

    fn manifest_file(path: &str, content: DataContentType, data_file: Option<&str>) -> EntryFile {
        EntryFile {
            data_file: DataFileBuilder::default()
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .content(content)
                .record_count(1)
                .referenced_data_file(data_file.map(str::to_string))
                // A deletion vector must locate its blob.
                .content_offset(data_file.map(|_| 4))
                .content_size_in_bytes(data_file.map(|_| 10))
                .partition(Struct::empty())
                .partition_spec_id(0)
                .file_size_in_bytes(100)
                .build()
                .unwrap(),
            partition_spec_id: 0,
            sequence_number: Some(1),
        }
    }

    fn data_file(path: &str) -> EntryFile {
        manifest_file(path, DataContentType::Data, None)
    }

    fn dv(puffin: &str, data_file: &str) -> EntryFile {
        manifest_file(puffin, DataContentType::PositionDeletes, Some(data_file))
    }

    /// A `deletion-vector-v1` blob: length, magic, portable roaring bitmap, CRC.
    fn dv_blob(positions: &[u64]) -> Vec<u8> {
        let mut body = vec![0xD1, 0xD3, 0x39, 0x64];
        RoaringTreemap::from_iter(positions.iter().copied())
            .serialize_into(&mut body)
            .unwrap();
        let mut blob = (body.len() as u32).to_be_bytes().to_vec();
        blob.extend_from_slice(&body);
        blob.extend_from_slice(&crc32fast::hash(&body).to_be_bytes());
        blob
    }

    #[test]
    fn classifies_delete_files() {
        let file = |content, format| {
            DataFileBuilder::default()
                .file_path("d".to_string())
                .file_format(format)
                .content(content)
                .record_count(1)
                .partition(Struct::empty())
                .file_size_in_bytes(1)
                .build()
                .unwrap()
        };
        let v2 = file(DataContentType::PositionDeletes, DataFileFormat::Parquet);
        let equality = file(DataContentType::EqualityDeletes, DataFileFormat::Parquet);
        let dv = file(DataContentType::PositionDeletes, DataFileFormat::Puffin);
        assert!(is_deletion_vector(&dv));
        assert!(!is_deletion_vector(&v2) && !is_deletion_vector(&equality));
        assert!(v2_delete_file_error(&equality)
            .to_string()
            .contains("equality delete file ('d')"));
        assert!(v2_delete_file_error(&v2)
            .to_string()
            .contains("V2 position delete file ('d')"));
    }

    /// `retry` reports each failure as unhealthy, gives up after
    /// `max_retries`, and stops at once on a permanent error.
    #[tokio::test]
    async fn retry_reports_failures_and_gives_up() {
        use super::distributed_tests::{endpoint, Consumer};
        use std::sync::atomic::AtomicU32;

        let consumer = Consumer::default();
        let inner = endpoint(
            serde_json::json!({"mode": "follow", "max_retries": 1}),
            None,
            None,
            consumer.clone(),
        );
        let calls = AtomicU32::new(0);
        let fail_until = |ok_at: u32, kind: iceberg::ErrorKind| {
            calls.store(0, Ordering::Relaxed);
            consumer.unhealthy.lock().unwrap().clear();
            let calls = &calls;
            move || async move {
                if calls.fetch_add(1, Ordering::Relaxed) + 1 >= ok_at {
                    Ok(())
                } else {
                    Err(read_error(iceberg::Error::new(kind, "no"), "read"))
                }
            }
        };
        let transient = iceberg::ErrorKind::Unexpected;
        let unhealthy = || consumer.unhealthy.lock().unwrap().clone();

        assert!(inner.retry(fail_until(2, transient)).await.is_ok());
        assert_eq!(unhealthy(), ["read: Unexpected => no (attempt 1)"]);

        let error = inner.retry(fail_until(3, transient)).await.unwrap_err();
        assert_eq!(error.to_string(), "read: Unexpected => no (attempt 2)");
        assert_eq!(calls.load(Ordering::Relaxed), 2);

        let permanent = iceberg::ErrorKind::FeatureUnsupported;
        assert!(inner.retry(fail_until(3, permanent)).await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(unhealthy().len(), 1);
    }

    fn manifest_list_entry(
        path: &str,
        content: ManifestContentType,
        min_sequence_number: i64,
        live_files: u32,
    ) -> ManifestFile {
        ManifestFile {
            manifest_path: path.to_string(),
            manifest_length: 1,
            partition_spec_id: 0,
            content,
            sequence_number: 9,
            min_sequence_number,
            added_snapshot_id: 1,
            added_files_count: Some(live_files),
            existing_files_count: Some(0),
            deleted_files_count: Some(1),
            added_rows_count: None,
            existing_rows_count: None,
            deleted_rows_count: None,
            partitions: None,
            key_metadata: None,
            first_row_id: None,
        }
    }

    /// Only new delete manifests and those that may name a removed file are
    /// read, and the summaries of manifests that left the table are forgotten.
    #[test]
    fn reads_only_delete_manifests_that_may_name_a_file() {
        use ManifestContentType::{Data, Deletes};
        let summary = |files: &[&str], v2: Option<&str>| DeleteManifestSummary {
            dv_file_hashes: files.iter().map(|file| path_hash(file)).collect(),
            v2_delete_file: v2.map(|path| data_file(path).data_file),
        };
        let mut summaries = HashMap::from([
            ("a".to_string(), summary(&["f1"], None)),
            ("b".to_string(), summary(&["f2"], Some("v2.parquet"))),
            ("empty".to_string(), summary(&["f1"], None)),
            ("gone".to_string(), summary(&["f1"], None)),
        ]);
        let manifests = [
            manifest_list_entry("a", Deletes, 1, 1),
            manifest_list_entry("b", Deletes, 1, 1),
            manifest_list_entry("empty", Deletes, 1, 0),
            manifest_list_entry("new", Deletes, 1, 1),
            manifest_list_entry("data", Data, 1, 1),
        ];
        let (to_read, v2) =
            delete_manifests_to_read(&manifests, &HashSet::from(["f1"]), &mut summaries);
        let to_read: Vec<&str> = to_read.iter().map(|m| m.manifest_path.as_str()).collect();
        assert_eq!(to_read, ["a", "new"]);
        assert_eq!(v2.unwrap().file_path(), "v2.parquet");
        let mut cached: Vec<&String> = summaries.keys().collect();
        cached.sort();
        assert_eq!(cached, ["a", "b"]);
    }

    /// A vector removed on its own is dropped when its data file is gone, and
    /// is an error when its data file is still live.
    #[test]
    fn vector_removed_on_its_own() {
        use iceberg::spec::{ManifestEntry, ManifestStatus::*};
        let mut files = SnapshotFiles {
            removed: vec![data_file("c")],
            added_dvs: vec![dv("d2.puffin", "d")],
            removed_dvs: ["a", "b", "c", "d"]
                .map(|f| dv(&format!("{f}.puffin"), f))
                .into(),
            ..Default::default()
        };
        let lone = files.lone_removed_dv_files();
        assert_eq!(lone, HashSet::from(["a".to_string(), "b".to_string()]));

        let entry = |path: &str, status| {
            Arc::new(
                ManifestEntry::builder()
                    .status(status)
                    .data_file(data_file(path).data_file)
                    .build(),
            )
        };
        let entries = [entry("a", Existing), entry("b", Deleted), entry("e", Added)];
        let live = live_paths(&entries, &lone);
        assert_eq!(live, HashSet::from(["a".to_string()]));
        assert_eq!(live_paths(&[entry("a", Added)], &lone).len(), 1);

        files.drop_dangling_dvs(&lone, &live);
        let kept: Vec<_> = files
            .removed_dvs
            .iter()
            .map(|dv| dv.data_file.file_path())
            .collect();
        assert_eq!(kept, ["a.puffin", "c.puffin", "d.puffin"]);
        let error = pair_deletion_vectors(1, files, vec![])
            .err()
            .unwrap()
            .to_string();
        assert!(
            error.contains("removes the deletion vector of data file 'a'"),
            "{error}"
        );

        let mut files = SnapshotFiles {
            removed_dvs: vec![dv("b.puffin", "b")],
            ..Default::default()
        };
        files.drop_dangling_dvs(&lone, &live);
        assert!(files.removed_dvs.is_empty());
    }

    /// Only data manifests with a live file no newer than the vector can hold
    /// its data file.
    #[test]
    fn manifests_that_may_hold_a_vectors_file() {
        let manifest = |content, min_sequence_number, live_files| {
            manifest_list_entry("m.avro", content, min_sequence_number, live_files)
        };
        assert!(may_hold_files_for(
            &manifest(ManifestContentType::Data, 5, 1),
            5
        ));
        assert!(!may_hold_files_for(
            &manifest(ManifestContentType::Data, 6, 1),
            5
        ));
        assert!(!may_hold_files_for(
            &manifest(ManifestContentType::Data, 5, 0),
            5
        ));
        assert!(!may_hold_files_for(
            &manifest(ManifestContentType::Deletes, 5, 1),
            5
        ));
        let mut existing = manifest(ManifestContentType::Data, 5, 0);
        existing.existing_files_count = Some(1);
        assert!(may_hold_files_for(&existing, 5));
    }

    #[test]
    fn deletion_vector_range_checks_its_entry() {
        let dv = |offset, size, key_metadata| {
            DataFileBuilder::default()
                .file_path("d.puffin".to_string())
                .file_format(DataFileFormat::Puffin)
                .content(DataContentType::PositionDeletes)
                .record_count(1)
                .content_offset(offset)
                .content_size_in_bytes(size)
                .key_metadata(key_metadata)
                .partition(Struct::empty())
                .file_size_in_bytes(100)
                .build()
                .unwrap()
        };
        assert_eq!(
            deletion_vector_range(&dv(Some(4), Some(10), None)).unwrap(),
            4..14
        );
        let error = |offset, size, key| {
            deletion_vector_range(&dv(offset, size, key))
                .unwrap_err()
                .to_string()
        };
        assert!(error(Some(4), Some(10), Some(vec![1])).contains("'d.puffin' is encrypted"));
        for (offset, size) in [
            (None, Some(10)),
            (Some(4), None),
            (Some(-1), Some(10)),
            (Some(4), Some(-1)),
        ] {
            let error = error(offset, size, None);
            assert!(
                error.contains("'d.puffin' has no valid content offset and size"),
                "{error}"
            );
            assert!(error.contains("breaks the Iceberg spec"), "{error}");
        }
        let negative = EntryFile {
            data_file: dv(Some(-1), Some(10), None),
            partition_spec_id: 0,
            sequence_number: None,
        };
        let error = deletion_vector_task(&negative).unwrap_err().to_string();
        assert!(
            error.contains("'d.puffin' has no valid content offset and size"),
            "{error}"
        );
    }

    #[test]
    fn keeps_only_newly_deleted_positions() {
        let treemap = |p: &[u64]| p.iter().copied().collect::<RoaringTreemap>();
        let selected = |old: &[u64], new: &[u64]| {
            let old = (!old.is_empty()).then(|| treemap(old));
            newly_deleted("f.parquet", treemap(new), old)
                .map(|p| p.map(|p| p.iter().collect::<Vec<_>>()))
        };
        assert_eq!(
            selected(&[1, 5], &[1, 3, 5, 1 << 33]).unwrap(),
            Some(vec![3, 1 << 33])
        );
        assert_eq!(selected(&[1, 5], &[1, 5]).unwrap(), None);
        // A file's first vector: every position is new.
        assert_eq!(
            selected(&[], &[0, 1 << 33]).unwrap(),
            Some(vec![0, 1 << 33])
        );
        let shrunk = selected(&[1, 5], &[1, 3]).unwrap_err().to_string();
        assert!(shrunk.contains("does not keep all rows"), "{shrunk}");
    }

    #[test]
    fn decodes_deletion_vector_and_checks_its_count() {
        let blob = dv_blob(&[1, 1 << 33]);
        let dv = |record_count| {
            DataFileBuilder::default()
                .file_path("a.puffin".to_string())
                .file_format(DataFileFormat::Puffin)
                .content(DataContentType::PositionDeletes)
                .record_count(record_count)
                .partition(Struct::empty())
                .file_size_in_bytes(100)
                .build()
                .unwrap()
        };
        let positions = decode_deletion_vector(&dv(2), &blob).unwrap();
        assert_eq!(positions.iter().collect::<Vec<_>>(), vec![1, 1 << 33]);
        let miscounted = decode_deletion_vector(&dv(3), &blob)
            .unwrap_err()
            .to_string();
        assert!(miscounted.contains("holds 2 positions"), "{miscounted}");
    }

    /// A batch in the reader's shape: data columns of each type family, then a
    /// run-end encoded `_file` and `_pos`.
    #[test]
    fn select_positions_keeps_selected_rows_of_any_type() {
        use datafusion::arrow::array::*;
        use datafusion::arrow::compute::take_record_batch;
        use datafusion::arrow::datatypes::{Field, Int32Type};

        let mut list = ListBuilder::new(StringBuilder::new());
        let mut map = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        for row in ["a", "b", "c", "d"] {
            list.values().append_value(row);
            list.append(true);
            map.keys().append_value(row);
            map.values().append_value(row);
            map.append(true).unwrap();
        }
        let ints = || Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef;
        let file = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![4]),
            &StringArray::from(vec!["f.parquet"]),
        )
        .unwrap();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("i32", ints()),
            (
                "dec",
                Arc::new(
                    Decimal128Array::from(vec![1, 2, 3, 4])
                        .with_precision_and_scale(10, 3)
                        .unwrap(),
                ),
            ),
            (
                "time",
                Arc::new(Time64MicrosecondArray::from(vec![1, 2, 3, 4])),
            ),
            (
                "tstz",
                Arc::new(TimestampMicrosecondArray::from(vec![1, 2, 3, 4]).with_timezone("UTC")),
            ),
            (
                "s",
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c"), None])),
            ),
            (
                "bin",
                Arc::new(BinaryArray::from_vec(vec![b"a", b"b", b"c", b"d"])),
            ),
            ("list", Arc::new(list.finish())),
            (
                "struct",
                Arc::new(StructArray::from(vec![(
                    Arc::new(Field::new("x", DataType::Int32, false)),
                    ints(),
                )])),
            ),
            ("map", Arc::new(map.finish())),
            ("_file", Arc::new(file)),
            ("_pos", Arc::new(Int64Array::from(vec![10, 11, 12, 13]))),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let file_column = batch.num_columns() - 2;
        assert_eq!(batch_file(&batch, file_column).unwrap(), "f.parquet");

        let expected = take_record_batch(&batch, &UInt32Array::from(vec![1, 3])).unwrap();
        let positions = RoaringTreemap::from_iter([11, 13]);
        assert_eq!(select_positions(&batch, &positions).unwrap(), expected);
    }

    /// A retry may split a file into other batches; it must still queue each
    /// row exactly once, in order.
    #[test]
    fn a_retry_skips_the_rows_already_queued() {
        use datafusion::arrow::array::{Array, Int64Array};

        let file =
            RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from_iter_values(0..10)) as _)])
                .unwrap();
        let mut queued = 0;
        let mut out = Vec::new();
        // The first attempt queues rows 0..4 and fails; the second queues
        // 4..7 in other batches and fails; the third reads the whole file.
        for batches in [
            vec![(0, 3), (3, 1)],
            vec![(0, 2), (2, 5)],
            vec![(0, 6), (6, 4)],
        ] {
            let mut read = 0;
            let before = queued;
            for (offset, len) in batches {
                let batch = skip_queued(file.slice(offset, len), &mut read, before);
                queued += batch.num_rows() as u64;
                let x = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                out.extend(x.values().iter().copied());
            }
        }
        assert_eq!(out, (0..10).collect::<Vec<i64>>());
        assert_eq!(queued, 10);
    }

    #[test]
    fn pairs_each_deletion_vector_with_its_data_file() {
        let paired = pair_deletion_vectors(
            7,
            SnapshotFiles {
                added: vec![data_file("new.parquet")],
                removed: vec![data_file("gone.parquet")],
                added_dvs: vec![
                    dv("a.puffin", "new.parquet"),
                    dv("b.puffin", "kept.parquet"),
                ],
                removed_dvs: vec![
                    dv("c.puffin", "gone.parquet"),
                    dv("d.puffin", "kept.parquet"),
                ],
            },
            Vec::new(),
        )
        .unwrap();
        let dv_path = |read: &FileRead| {
            read.deletion_vector
                .as_ref()
                .map(|dv| dv.file_path().to_string())
        };
        assert_eq!(dv_path(&paired.added[0]).as_deref(), Some("a.puffin"));
        assert_eq!(dv_path(&paired.removed[0]).as_deref(), Some("c.puffin"));
        let [new] = &paired.new_deletes[..] else {
            panic!("{:?}", paired.new_deletes)
        };
        assert_eq!(new.data_file_path, "kept.parquet");
        assert_eq!(new.added.data_file.file_path(), "b.puffin");
        assert_eq!(
            new.replaced.as_ref().unwrap().data_file.file_path(),
            "d.puffin"
        );
    }

    #[test]
    fn rejects_inconsistent_deletion_vectors() {
        let error = |files| match pair_deletion_vectors(7, files, Vec::new()) {
            Ok(_) => panic!("inconsistent deletion vectors were accepted"),
            Err(error) => error.to_string(),
        };

        assert!(error(SnapshotFiles {
            removed_dvs: vec![dv("a.puffin", "f.parquet")],
            ..Default::default()
        })
        .contains("without replacing it"));
        assert!(error(SnapshotFiles {
            removed: vec![data_file("f.parquet")],
            added_dvs: vec![dv("a.puffin", "f.parquet")],
            ..Default::default()
        })
        .contains("adds a deletion vector for it"));
        assert!(error(SnapshotFiles {
            added_dvs: vec![dv("a.puffin", "f.parquet"), dv("b.puffin", "f.parquet")],
            ..Default::default()
        })
        .contains("two deletion vectors"));
        let error = pair_deletion_vectors(
            7,
            SnapshotFiles::default(),
            vec![dv("a.puffin", "f.parquet"), dv("b.puffin", "f.parquet")],
        )
        .map(|_| ())
        .unwrap_err()
        .to_string();
        assert!(error.contains("has two deletion vectors"), "{error}");
    }

    /// Writers before Iceberg 1.10 leave a removed file's vector in the table.
    /// The removed file's rows must still skip the rows that vector deleted.
    #[test]
    fn a_removed_file_keeps_its_leftover_deletion_vector() {
        let paired = pair_deletion_vectors(
            7,
            SnapshotFiles {
                removed: vec![data_file("gone.parquet"), data_file("clean.parquet")],
                ..Default::default()
            },
            vec![dv("a.puffin", "gone.parquet")],
        )
        .unwrap();
        let dvs: Vec<_> = paired
            .removed
            .iter()
            .map(|read| {
                let dv = read.deletion_vector.as_ref();
                (read.path.as_str(), dv.map(|dv| dv.file_path().to_string()))
            })
            .collect();
        assert_eq!(
            dvs,
            [
                ("gone.parquet", Some("a.puffin".to_string())),
                ("clean.parquet", None)
            ]
        );
    }

    /// A vector older than its data file breaks the spec, whether the snapshot
    /// removes it or leaves it.
    #[test]
    fn rejects_a_deletion_vector_older_than_its_file() {
        let with_sequence_number = |mut file: EntryFile, n| {
            file.sequence_number = Some(n);
            file
        };
        let file = || with_sequence_number(data_file("f.parquet"), 3);
        let old_dv = || with_sequence_number(dv("a.puffin", "f.parquet"), 2);
        let removed_with_dv = SnapshotFiles {
            removed: vec![file()],
            removed_dvs: vec![old_dv()],
            ..Default::default()
        };
        let removed = SnapshotFiles {
            removed: vec![file()],
            ..Default::default()
        };
        for (files, live) in [(removed_with_dv, vec![]), (removed, vec![old_dv()])] {
            let error = pair_deletion_vectors(7, files, live)
                .map(|_| ())
                .unwrap_err()
                .to_string();
            assert!(error.contains("is older than its data file"), "{error}");
        }
    }
}

#[cfg(test)]
mod variant_tests {
    use crate::iceberg_input_serde_config;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{
        DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
    };
    use feldera_sqllib::{SqlString, SqlVariant};
    use feldera_types::deserialize_table_record;
    use feldera_types::serde_with_context::{DeserializeWithContext, SqlSerdeConfig};
    use parquet_variant::VariantBuilderExt;
    use parquet_variant_compute::VariantArrayBuilder;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    #[derive(Debug, PartialEq)]
    struct VariantRecord {
        id: i64,
        v: SqlVariant,
    }

    deserialize_table_record!(VariantRecord["VariantRecord", SqlVariant, 2] {
        (id, "id", false, i64, |_| None),
        (v, "v", false, SqlVariant, |_| None)
    });

    /// An Iceberg V3 `variant` column reaches the connector as the Parquet
    /// variant binary encoding: a struct of two binary buffers. The Iceberg
    /// deserializer configuration must decode it, the way the Delta one does.
    #[test]
    fn iceberg_config_decodes_a_parquet_variant() {
        let mut builder = VariantArrayBuilder::new(1);
        {
            let mut object = builder.new_object();
            object.insert("k", 7i64);
            object.finish();
        }

        // Iceberg stores the buffers as `binary`; the builder produces
        // `binary_view`.
        let variant_type = ArrowDataType::Struct(
            vec![
                ArrowField::new("metadata", ArrowDataType::Binary, false),
                ArrowField::new("value", ArrowDataType::Binary, false),
            ]
            .into(),
        );
        let variant_column =
            datafusion::arrow::compute::cast(&ArrayRef::from(builder.build()), &variant_type)
                .unwrap();

        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int64, false),
                ArrowField::new("v", variant_type, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1i64])) as ArrayRef,
                variant_column,
            ],
        )
        .unwrap();

        let deserializer = serde_arrow::Deserializer::from_record_batch(&batch).unwrap();
        let records = Vec::<VariantRecord>::deserialize_with_context(
            deserializer,
            &iceberg_input_serde_config(),
        )
        .unwrap();

        assert_eq!(
            records,
            vec![VariantRecord {
                id: 1,
                v: SqlVariant::from(Arc::new(BTreeMap::from([(
                    SqlVariant::from(SqlString::from_ref("k")),
                    SqlVariant::from(7i64)
                )]))),
            }]
        );
    }

    /// `iceberg-rust` parses the `variant` type, so such a table loads.
    #[test]
    fn iceberg_rust_has_the_variant_type() {
        let variant_field = serde_json::json!({
            "id": 1,
            "name": "v",
            "required": false,
            "type": "variant",
        });
        let field = serde_json::from_value::<iceberg::spec::NestedField>(variant_field)
            .expect("iceberg-rust should parse the `variant` type");
        assert_eq!(
            field.field_type.as_ref(),
            &iceberg::spec::Type::Variant(iceberg::spec::VariantType)
        );
    }

    /// A `FeatureUnsupported` read error must fail the read instead of retrying until the
    /// pipeline is stopped.
    #[test]
    fn a_variant_read_error_is_permanent() {
        let unsupported = || {
            iceberg::Error::new(
                iceberg::ErrorKind::FeatureUnsupported,
                "Reading variant columns is not supported yet",
            )
        };
        for typed_io in [true, false] {
            let error = super::read_error(unsupported(), "read");
            assert!(super::is_permanent_read_error(&error, typed_io));
        }
        // The snapshot path sees it wrapped by iceberg-datafusion, as text.
        let wrapped =
            super::datafusion_read_error(iceberg_datafusion::to_datafusion_error(unsupported()));
        assert!(super::is_permanent_read_error(&wrapped, true), "{wrapped}");
        // Wrapped again, as DataFusion does when a stream fails.
        let wrapped = super::datafusion_read_error(datafusion::error::DataFusionError::External(
            Box::new(iceberg_datafusion::to_datafusion_error(unsupported())),
        ));
        assert!(super::is_permanent_read_error(&wrapped, true), "{wrapped}");

        let transient = || iceberg::Error::new(iceberg::ErrorKind::Unexpected, "connection reset");
        assert!(!super::is_permanent_read_error(
            &super::read_error(transient(), "read"),
            true
        ));
        let wrapped =
            super::datafusion_read_error(iceberg_datafusion::to_datafusion_error(transient()));
        assert!(!super::is_permanent_read_error(&wrapped, true), "{wrapped}");
    }

    /// Error kinds in a file path, such as a partition value, do not make a
    /// transient error permanent.
    #[test]
    fn error_text_does_not_make_an_error_permanent() {
        let path = "s3://b/t/data/code=NotFound/kind=DataInvalid/FeatureUnsupported.parquet";
        let timeout = opendal::Error::new(opendal::ErrorKind::Unexpected, "timeout")
            .with_context("path", path)
            .set_temporary();
        let error = iceberg::Error::new(iceberg::ErrorKind::Unexpected, format!("read {path}"))
            .with_source(timeout);
        let error = super::read_error(error, format!("error reading data file '{path}'"));
        assert!(error.to_string().contains("NotFound"), "{error}");
        assert!(!super::is_permanent_read_error(&error, true), "{error}");

        let wrapped = super::datafusion_read_error(iceberg_datafusion::to_datafusion_error(
            iceberg::Error::new(iceberg::ErrorKind::Unexpected, path),
        ));
        assert!(!super::is_permanent_read_error(&wrapped, true), "{wrapped}");
    }

    /// A missing file on an object store stops the read on the first attempt.
    #[tokio::test]
    async fn a_missing_file_is_permanent() {
        let path = format!(
            "file://{}/feldera-missing-{}.parquet",
            std::env::temp_dir().display(),
            std::process::id()
        );
        let opendal = iceberg::io::FileIOBuilder::new(super::storage_factory()).build();
        let e = opendal.new_input(&path).unwrap().read().await.unwrap_err();
        let error = super::read_error(e, format!("error reading data file '{path}'"));
        assert!(super::is_permanent_read_error(&error, true), "{error}");
    }

    /// iceberg-rust's local reader reports every I/O error as invalid data, so a
    /// local table retries it, as before.
    #[tokio::test]
    async fn a_local_read_error_is_not_permanent() {
        use super::distributed_tests::{endpoint, Consumer};
        let path = format!(
            "{}/feldera-missing-{}",
            std::env::temp_dir().display(),
            std::process::id()
        );
        let e = iceberg::io::FileIO::new_with_fs()
            .new_input(&path)
            .unwrap()
            .read()
            .await
            .unwrap_err();
        let error = super::read_error(e, format!("error reading '{path}'"));
        assert!(super::is_permanent_read_error(&error, true), "{error}");
        // Snapshot reads see only the kind, as iceberg-datafusion's label.
        let invalid = iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "read");
        let wrapped =
            super::datafusion_read_error(iceberg_datafusion::to_datafusion_error(invalid));
        assert!(super::is_permanent_read_error(&wrapped, true), "{wrapped}");
        assert!(
            !super::is_permanent_read_error(&wrapped, false),
            "{wrapped}"
        );

        let mut inner = endpoint(
            serde_json::json!({"mode": "snapshot"}),
            None,
            None,
            Consumer::default(),
        );
        assert!(!inner.is_permanent(&error), "{error}");
        inner.config.metadata_location = Some("s3://b/t/metadata.json".to_string());
        assert!(inner.is_permanent(&error), "{error}");
        assert!(super::is_local_location("t/m.json") && super::is_local_location("file:///t"));
    }

    #[derive(Debug, PartialEq)]
    struct TypedRecord {
        id: i64,
        uuid: feldera_sqllib::Uuid,
        ts: Option<feldera_sqllib::Timestamp>,
        dec: feldera_sqllib::SqlDecimal<10, 2>,
    }

    deserialize_table_record!(TypedRecord["TypedRecord", SqlVariant, 4] {
        (id, "id", false, i64, |_| None),
        (uuid, "uuid", false, feldera_sqllib::Uuid, |_| None),
        (ts, "ts", false, Option<feldera_sqllib::Timestamp>, |_| Some(None)),
        (dec, "dec", false, feldera_sqllib::SqlDecimal<10, 2>, |_| None)
    });

    /// What `parse_record_batch` does before it reads the records, on columns
    /// in another order: a binary UUID, a nanosecond timestamp and a decimal
    /// are read by position.
    #[test]
    fn iceberg_config_reads_ordered_columns_by_position() {
        use datafusion::arrow::array::{
            Decimal128Array, FixedSizeBinaryArray, TimestampNanosecondArray,
        };
        use datafusion::arrow::datatypes::TimeUnit;
        use feldera_adapterlib::utils::arrow_layout::{has_positional_fields, order_columns};
        use feldera_adapterlib::utils::arrow_timestamps::{
            check_timestamp_columns, timestamps_to_micros,
        };
        use feldera_types::program_schema::{ColumnType, Field, SqlIdentifier};

        let uuid: [u8; 16] = std::array::from_fn(|i| i as u8);
        let batch = RecordBatch::try_from_iter(vec![
            (
                "dec",
                Arc::new(
                    Decimal128Array::from(vec![12_345, -5])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ) as ArrayRef,
            ),
            (
                "ts",
                Arc::new(TimestampNanosecondArray::from(vec![
                    Some(1_704_103_200_000_001_999),
                    None,
                ])) as ArrayRef,
            ),
            (
                "uuid",
                Arc::new(FixedSizeBinaryArray::try_from_iter([uuid, uuid].iter()).unwrap())
                    as ArrayRef,
            ),
            ("id", Arc::new(Int64Array::from(vec![1i64, 2])) as ArrayRef),
        ])
        .unwrap();
        assert_eq!(
            batch.schema().field(1).data_type(),
            &ArrowDataType::Timestamp(TimeUnit::Nanosecond, None)
        );

        let field =
            |name: &str, column_type| Field::new(SqlIdentifier::new(name, false), column_type);
        let fields = [
            field("id", ColumnType::bigint(false)),
            field("uuid", ColumnType::uuid(false)),
            field("ts", ColumnType::timestamp(true)),
            field("dec", ColumnType::decimal(10, 2, false)),
        ];
        check_timestamp_columns(&fields, batch.schema_ref()).unwrap();
        let batch = timestamps_to_micros(batch, &fields).unwrap();
        let (batch, reason) = order_columns(batch, &fields);
        assert_eq!(reason, None);
        assert!(has_positional_fields(batch.schema_ref()));

        let records = Vec::<TypedRecord>::deserialize_with_context(
            serde_arrow::Deserializer::from_record_batch(&batch).unwrap(),
            &iceberg_input_serde_config().with_positional_fields(true),
        )
        .unwrap();

        assert_eq!(
            records,
            vec![
                TypedRecord {
                    id: 1,
                    uuid: feldera_sqllib::Uuid::from_bytes(uuid),
                    ts: Some(feldera_sqllib::Timestamp::from_microseconds(
                        1_704_103_200_000_001
                    )),
                    dec: "123.45".parse().unwrap(),
                },
                TypedRecord {
                    id: 2,
                    uuid: feldera_sqllib::Uuid::from_bytes(uuid),
                    ts: None,
                    dec: "-0.05".parse().unwrap(),
                },
            ]
        );
    }

    #[derive(Clone, Debug, PartialEq)]
    struct UuidRecord {
        id: Option<feldera_sqllib::Uuid>,
        ids: Option<feldera_sqllib::Array<feldera_sqllib::Uuid>>,
    }

    deserialize_table_record!(UuidRecord["UuidRecord", SqlVariant, 2] {
        (id, "id", false, Option<feldera_sqllib::Uuid>, |_| Some(None)),
        (ids, "ids", false, Option<feldera_sqllib::Array<feldera_sqllib::Uuid>>, |_| Some(None))
    });

    const UUID_TEXT: &str = "123e4567-e89b-12d3-a456-426655440000";

    fn read_uuids(id: ArrayRef, ids: ArrayRef) -> Result<Vec<UuidRecord>, String> {
        let batch = RecordBatch::try_from_iter(vec![("id", id), ("ids", ids)]).unwrap();
        Vec::<UuidRecord>::deserialize_with_context(
            serde_arrow::Deserializer::from_record_batch(&batch).unwrap(),
            &iceberg_input_serde_config(),
        )
        .map_err(|e| e.to_string())
    }

    fn uuid_list(values: ArrayRef, offsets: &[i32]) -> ArrayRef {
        use datafusion::arrow::array::ListArray;
        use datafusion::arrow::buffer::OffsetBuffer;
        let field = Arc::new(ArrowField::new("item", values.data_type().clone(), true));
        Arc::new(ListArray::new(
            field,
            OffsetBuffer::new(offsets.to_vec().into()),
            values,
            None,
        ))
    }

    /// Reads UUID text from `string` and `list<string>` columns.
    #[test]
    fn iceberg_config_reads_uuid_from_string() {
        use datafusion::arrow::array::{LargeStringArray, StringArray, StringViewArray};

        let uuid = Some(feldera_sqllib::Uuid::from(
            UUID_TEXT.parse::<uuid::Uuid>().unwrap(),
        ));
        let expected = vec![
            UuidRecord {
                id: uuid.clone(),
                ids: Some(Arc::new(vec![uuid.clone().unwrap(); 2])),
            },
            UuidRecord {
                id: None,
                ids: Some(Arc::new(vec![])),
            },
        ];
        let columns: [(ArrayRef, ArrayRef); 3] = [
            (
                Arc::new(StringArray::from(vec![Some(UUID_TEXT), None])),
                Arc::new(StringArray::from(vec![UUID_TEXT, UUID_TEXT])),
            ),
            (
                Arc::new(LargeStringArray::from(vec![Some(UUID_TEXT), None])),
                Arc::new(LargeStringArray::from(vec![UUID_TEXT, UUID_TEXT])),
            ),
            (
                Arc::new(StringViewArray::from(vec![Some(UUID_TEXT), None])),
                Arc::new(StringViewArray::from(vec![UUID_TEXT, UUID_TEXT])),
            ),
        ];
        for (id, items) in columns {
            let ty = id.data_type().clone();
            let records = read_uuids(id, uuid_list(items, &[0, 2, 2]));
            assert_eq!(records, Ok(expected.clone()), "{ty}");
        }
    }

    /// A 16-character string gave a wrong UUID, not an error.
    #[test]
    fn iceberg_config_rejects_invalid_uuid_string() {
        use datafusion::arrow::array::StringArray;

        let ids = || uuid_list(Arc::new(StringArray::from(Vec::<&str>::new())), &[0, 0]);
        for text in ["not-a-uuid", "0123456789abcdef"] {
            let error = read_uuids(Arc::new(StringArray::from(vec![text])), ids()).unwrap_err();
            assert!(error.contains("UUID parsing failed"), "{text}: {error}");
        }
        let items = Arc::new(StringArray::from(vec![UUID_TEXT, "bad"]));
        let error = read_uuids(
            Arc::new(StringArray::from(vec![UUID_TEXT])),
            uuid_list(items, &[0, 2]),
        )
        .unwrap_err();
        assert!(error.contains("UUID parsing failed"), "{error}");
    }

    #[derive(Debug, PartialEq)]
    struct RequiredUuid {
        id: feldera_sqllib::Uuid,
    }

    deserialize_table_record!(RequiredUuid["RequiredUuid", SqlVariant, 1] {
        (id, "id", false, feldera_sqllib::Uuid, |_| None)
    });

    #[test]
    fn iceberg_config_rejects_null_in_required_uuid() {
        use datafusion::arrow::array::{FixedSizeBinaryArray, StringArray};

        let nulls: [ArrayRef; 2] = [
            Arc::new(StringArray::from(vec![None::<&str>])),
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    [None::<[u8; 16]>].into_iter(),
                    16,
                )
                .unwrap(),
            ),
        ];
        for id in nulls {
            let batch = RecordBatch::try_from_iter(vec![("id", id)]).unwrap();
            let error = Vec::<RequiredUuid>::deserialize_with_context(
                serde_arrow::Deserializer::from_record_batch(&batch).unwrap(),
                &iceberg_input_serde_config(),
            )
            .unwrap_err()
            .to_string();
            assert!(error.contains("value is null"), "{error}");
        }
    }

    /// UUID text in a fixed binary column stays an error.
    #[test]
    fn iceberg_config_reads_uuid_from_fixed_binary() {
        use datafusion::arrow::array::{FixedSizeBinaryArray, StringArray};

        let bytes: [u8; 16] = std::array::from_fn(|i| i as u8);
        let uuid = feldera_sqllib::Uuid::from_bytes(bytes);
        let id = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [Some(bytes), None].into_iter(),
            16,
        )
        .unwrap();
        let items = FixedSizeBinaryArray::try_from_iter([bytes, bytes].into_iter()).unwrap();
        let records = read_uuids(Arc::new(id), uuid_list(Arc::new(items), &[0, 2, 2]));
        assert_eq!(
            records,
            Ok(vec![
                UuidRecord {
                    id: Some(uuid.clone()),
                    ids: Some(Arc::new(vec![uuid.clone(); 2])),
                },
                UuidRecord {
                    id: None,
                    ids: Some(Arc::new(vec![]))
                },
            ])
        );

        let text = FixedSizeBinaryArray::try_from_iter([UUID_TEXT.as_bytes()].into_iter()).unwrap();
        let ids = uuid_list(Arc::new(StringArray::from(Vec::<&str>::new())), &[0, 0]);
        let error = read_uuids(Arc::new(text), ids).unwrap_err();
        assert!(error.contains("UUID parsing failed"), "{error}");
    }

    #[test]
    fn iceberg_config_reads_uuid_from_dictionary_and_binary() {
        use datafusion::arrow::array::{BinaryArray, DictionaryArray, StringArray};
        use datafusion::arrow::datatypes::Int32Type;

        let uuid = feldera_sqllib::Uuid::from(UUID_TEXT.parse::<uuid::Uuid>().unwrap());
        let empty = || uuid_list(Arc::new(StringArray::from(Vec::<&str>::new())), &[0, 0]);
        let dict: DictionaryArray<Int32Type> = vec![UUID_TEXT].into_iter().collect();
        let records = read_uuids(Arc::new(dict), empty());
        assert_eq!(records.map(|r| r[0].id.clone()), Ok(Some(uuid)));

        let bytes: [u8; 16] = std::array::from_fn(|i| i as u8);
        let bin = BinaryArray::from(vec![&bytes[..]]);
        let records = read_uuids(Arc::new(bin), empty());
        let expected = feldera_sqllib::Uuid::from_bytes(bytes);
        assert_eq!(records.map(|r| r[0].id.clone()), Ok(Some(expected)));

        let short = BinaryArray::from(vec![&bytes[..15]]);
        let error = read_uuids(Arc::new(short), empty()).unwrap_err();
        assert!(error.contains("UUID parsing failed"), "{error}");
    }

    /// A deserializer configuration is only as good as the settings around it:
    /// the Iceberg configuration reads UUIDs as bytes, and that must not
    /// disturb a VARIANT column in the same record.
    #[test]
    fn iceberg_config_still_reads_uuid_as_binary() {
        assert!(matches!(
            iceberg_input_serde_config().uuid_format,
            feldera_types::serde_with_context::serde_config::UuidFormat::Binary
        ));
        assert!(matches!(
            SqlSerdeConfig::default().variant_format,
            feldera_types::serde_with_context::serde_config::VariantFormat::JsonString
        ));
    }

    /// A shredded VARIANT reads as the same values as its unshredded form, including rows that
    /// stay in `value` because they do not fit `typed_value`, in the snapshot, distributed and
    /// follow reads. Before iceberg-rust #3683 such a file was refused.
    #[test]
    fn a_shredded_variant_reads_as_its_unshredded_values() {
        use datafusion::arrow::array::Array;
        use datafusion::catalog::TableProvider;
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::prelude::SessionContext;
        use futures_util::StreamExt;
        use iceberg::spec::{
            DataContentType, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType, Schema,
            Struct, Type, VariantType,
        };
        use iceberg::transaction::{ApplyTransactionAction, Transaction};
        use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
        use iceberg_datafusion::IcebergTableProvider;
        use parquet_variant_compute::{shred_variant, VariantArray};

        let mut builder = VariantArrayBuilder::new(3);
        {
            let mut object = builder.new_object();
            object.insert("k", 7i64);
            object.finish();
        }
        {
            let mut object = builder.new_object();
            object.insert("k", "text");
            object.finish();
        }
        builder.append_value(42i64);
        let variants: VariantArray = builder.build();
        let typed_value =
            ArrowDataType::Struct(vec![ArrowField::new("k", ArrowDataType::Int64, true)].into());
        let shredded = ArrayRef::from(shred_variant(&variants, &typed_value).unwrap());
        let ArrowDataType::Struct(fields) = shredded.data_type() else {
            panic!("a variant is a struct");
        };
        assert!(
            fields.find("typed_value").is_some(),
            "the file must be shredded"
        );

        let decode = |batch: &RecordBatch| {
            let deserializer = serde_arrow::Deserializer::from_record_batch(batch).unwrap();
            Vec::<VariantRecord>::deserialize_with_context(
                deserializer,
                &iceberg_input_serde_config(),
            )
            .unwrap()
        };
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![1i64, 2, 3]));
        let with_field_id = |field: ArrowField, id: &str| {
            field.with_metadata(std::collections::HashMap::from([(
                "PARQUET:field_id".to_string(),
                id.to_string(),
            )]))
        };
        let batch_of = |v: ArrayRef| {
            RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    with_field_id(ArrowField::new("id", ArrowDataType::Int64, false), "1"),
                    with_field_id(ArrowField::new("v", v.data_type().clone(), true), "2"),
                ])),
                vec![ids.clone(), v],
            )
            .unwrap()
        };
        let variant_type = iceberg::arrow::type_to_arrow_type(&Type::Variant(VariantType)).unwrap();
        let unshredded =
            datafusion::arrow::compute::cast(&ArrayRef::from(variants), &variant_type).unwrap();
        let expected = decode(&batch_of(unshredded));

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let read = runtime.block_on(async {
            let catalog = iceberg::memory::MemoryCatalogBuilder::default()
                .load(
                    "memory",
                    [(
                        iceberg::memory::MEMORY_CATALOG_WAREHOUSE.to_string(),
                        "memory:///warehouse".to_string(),
                    )]
                    .into(),
                )
                .await
                .unwrap();
            let namespace = NamespaceIdent::new("ns".to_string());
            catalog
                .create_namespace(&namespace, Default::default())
                .await
                .unwrap();
            let schema = Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(2, "v", Type::Variant(VariantType)).into(),
                ])
                .build()
                .unwrap();
            let table = catalog
                .create_table(
                    &namespace,
                    TableCreation::builder()
                        .name("t".to_string())
                        .schema(schema)
                        .format_version(iceberg::spec::FormatVersion::V3)
                        .build(),
                )
                .await
                .unwrap();

            let mut bytes = Vec::new();
            let batch = batch_of(shredded);
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let path = format!("{}/data/shredded.parquet", table.metadata().location());
            let size = bytes.len() as u64;
            table
                .file_io()
                .new_output(&path)
                .unwrap()
                .write(bytes.into())
                .await
                .unwrap();
            let data_file = DataFileBuilder::default()
                .partition_spec_id(0)
                .content(DataContentType::Data)
                .file_path(path.clone())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(size)
                .record_count(3)
                .partition(Struct::empty())
                .build()
                .unwrap();
            let tx = Transaction::new(&table);
            let tx = tx
                .fast_append()
                .add_data_files(vec![data_file])
                .apply(tx)
                .unwrap();
            let table = tx.commit(&catalog).await.unwrap();

            // The snapshot read, and one host's share of it in a distributed read.
            let provider = IcebergTableProvider::from_table(table.clone(), None).unwrap();
            let share = crate::share::IcebergShareTableProvider::new(
                "t",
                table.clone(),
                table.metadata().current_snapshot_id(),
                provider.schema(),
                feldera_types::coordination::InputShard::ALL,
                crate::share::ShareReporter::new(|_, _| {}),
            );
            let ctx = SessionContext::new();
            ctx.register_table("t", Arc::new(provider)).unwrap();
            ctx.register_table("share", Arc::new(share)).unwrap();
            let mut reads = Vec::new();
            for name in ["t", "share"] {
                let batches = ctx
                    .sql(&format!("SELECT id, v FROM {name} ORDER BY id"))
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                reads.push((
                    name,
                    datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches)
                        .unwrap(),
                ));
            }

            // The follow read of a changed file.
            let endpoint = super::distributed_tests::endpoint(
                serde_json::json!({"mode": "follow"}),
                None,
                None,
                Default::default(),
            );
            let file = super::FileRead {
                path,
                file_format: DataFileFormat::Parquet,
                file_size_in_bytes: size,
                record_count: Some(3),
                partition: Struct::empty(),
                partition_spec_id: 0,
                deletion_vector: None,
                selected_positions: None,
            };
            let batches: Vec<RecordBatch> = endpoint
                .read_changed_files_stream(
                    &table,
                    table.metadata().current_schema(),
                    &[1, 2],
                    &None,
                    &[file],
                    Default::default(),
                )
                .unwrap()
                .map(|batch| batch.unwrap().0)
                .collect()
                .await;
            reads.push((
                "follow",
                datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap(),
            ));
            reads
        });

        for (name, read) in read {
            assert_eq!(read.num_rows(), 3, "{name}");
            assert_eq!(decode(&read), expected, "{name}");
        }
    }
}

#[cfg(test)]
mod distributed_tests {
    use super::{validate_distributed, IcebergInputEndpointInner, QueueEntry};
    use anyhow::{Error as AnyError, Result as AnyResult};
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionContext;
    use feldera_adapterlib::catalog::ArrowStream;
    use feldera_adapterlib::catalog::StagedBuffers;
    use feldera_adapterlib::format::InputBuffer;
    use feldera_adapterlib::format::{BufferSize, ParseError};
    use feldera_adapterlib::transport::InputQueueEntry;
    use feldera_adapterlib::transport::{DistributedInput, InputConsumer, Resume, Watermark};
    use feldera_adapterlib::{ConnectorMetadata, PipelineState};
    use feldera_types::adapter_stats::ConnectorHealth;
    use feldera_types::config::{FtModel, PipelineConfig};
    use feldera_types::coordination::{Completion, InputDistribution, InputShard};
    use jiff::Timestamp;
    use serde_json::{json, Value as JsonValue};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::watch::channel;

    /// Records the transactions that a connector starts and commits.
    #[derive(Clone, Default)]
    pub(super) struct Consumer {
        /// The description of each unhealthy report.
        pub(super) unhealthy: Arc<Mutex<Vec<String>>>,

        /// The number of health reports, healthy or not.
        health_updates: Arc<Mutex<usize>>,

        /// For each transaction started, whether every host starts it.
        started: Arc<Mutex<Vec<bool>>>,

        /// The number of transactions committed.
        committed: Arc<Mutex<usize>>,

        /// Each error reported, and whether it is fatal.
        errors: Arc<Mutex<Vec<(bool, String)>>>,

        /// Act like a multihost pipeline with no transaction open, so that a
        /// connector that requests a transaction waits for it.
        multihost: bool,

        resumes_open_transactions: bool,

        resumes: Arc<Mutex<Vec<Option<Resume>>>>,
    }

    impl InputConsumer for Consumer {
        fn max_batch_size(&self) -> usize {
            1000
        }
        fn pipeline_fault_tolerance(&self) -> Option<FtModel> {
            None
        }
        fn parse_errors(&self, _errors: Vec<ParseError>) {}
        fn buffered(&self, _amt: BufferSize) {}
        fn replayed(&self, _amt: BufferSize, _hash: u64) {}
        fn extended(&self, _amt: BufferSize, resume: Option<Resume>, _watermarks: Vec<Watermark>) {
            self.resumes.lock().unwrap().push(resume);
        }
        fn resume_transaction(&self, _label: Option<&str>) -> bool {
            self.resumes_open_transactions
        }
        fn resumes_open_transactions(&self) -> bool {
            self.resumes_open_transactions
        }
        fn eoi(&self) {}
        fn request_step(&self) {}
        fn start_transaction(&self, _label: Option<&str>) {
            self.started.lock().unwrap().push(false);
        }
        fn start_transaction_on_all_hosts(&self, _label: Option<&str>) {
            self.started.lock().unwrap().push(true);
        }
        fn commit_transaction(&self) {
            *self.committed.lock().unwrap() += 1;
        }
        fn open_transaction(&self) -> Option<Option<i64>> {
            self.multihost.then_some(None)
        }
        fn completion_watcher(&self) -> Option<tokio::sync::watch::Receiver<Completion>> {
            None
        }
        fn error(&self, fatal: bool, error: AnyError, _tag: Option<&'static str>) {
            self.errors.lock().unwrap().push((fatal, error.to_string()));
        }
        fn update_connector_health(&self, health: ConnectorHealth) {
            *self.health_updates.lock().unwrap() += 1;
            if let Some(description) = health.description {
                self.unhealthy.lock().unwrap().push(description);
            }
        }
    }

    /// Host `host` of 3, whose home host is 1.
    fn shard(host: usize) -> InputShard {
        InputShard::new(host, 3, InputDistribution { home: 1 }).unwrap()
    }

    pub(super) fn endpoint(
        config: JsonValue,
        shard: Option<InputShard>,
        choice: Option<JsonValue>,
        consumer: Consumer,
    ) -> IcebergInputEndpointInner {
        let mut config = config;
        config["metadata_location"] = json!("/tmp/metadata.json");
        IcebergInputEndpointInner::new(
            "t.iceberg_in",
            serde_json::from_value(config).unwrap(),
            &serde_json::from_str::<PipelineConfig>("{}").unwrap(),
            Arc::new(RuntimeEnv::default()),
            Box::new(consumer),
            shard.map(|shard| DistributedInput { shard, choice }),
            Default::default(),
        )
    }

    fn endpoint_in_mode(mode: &str, shard: Option<InputShard>) -> IcebergInputEndpointInner {
        endpoint(json!({"mode": mode}), shard, None, Consumer::default())
    }

    /// A panic between reads keeps the last complete position.
    #[test]
    fn panic_between_reads_keeps_the_position() {
        let endpoint = endpoint(json!({"mode": "snapshot"}), None, None, Consumer::default());
        endpoint
            .opened
            .store(true, std::sync::atomic::Ordering::Release);
        endpoint.queue.push_entry(
            InputQueueEntry::new_with_aux(
                Utc::now(),
                QueueEntry::ResumeInfo(Some(super::IcebergResumeInfo::initial())),
            ),
            Vec::new(),
        );
        endpoint.queue(false);

        endpoint.report_panic();
        while !endpoint.queue.is_empty() {
            endpoint.queue(false);
        }

        assert!(endpoint.last_resume_status.lock().unwrap().is_some());
    }

    /// A panic commits the open transaction, makes the connector a checkpoint barrier, and fails it.
    #[test]
    fn panic_commits_the_queued_transaction() {
        let consumer = Consumer::default();
        let endpoint = endpoint(json!({"mode": "snapshot"}), None, None, consumer.clone());
        endpoint
            .opened
            .store(true, std::sync::atomic::Ordering::Release);
        // A complete position, then part of the next read.
        endpoint.queue.push_entry(
            InputQueueEntry::new_with_aux(
                Utc::now(),
                QueueEntry::ResumeInfo(Some(super::IcebergResumeInfo::initial())),
            ),
            Vec::new(),
        );
        endpoint.queue(false);
        endpoint.queue.push_entry(
            InputQueueEntry::new_with_aux(Utc::now(), QueueEntry::ResumeInfo(None))
                .with_start_transaction(Some(Some("snapshot".to_string()))),
            Vec::new(),
        );

        endpoint.report_panic();
        while !endpoint.queue.is_empty() {
            endpoint.queue(false);
        }

        assert!(endpoint.last_resume_status.lock().unwrap().is_none());
        assert_eq!(consumer.started.lock().unwrap().len(), 1);
        assert_eq!(*consumer.committed.lock().unwrap(), 1);
        // A fatal error leaves the health as it is.
        assert_eq!(*consumer.health_updates.lock().unwrap(), 0);
        assert_eq!(
            *consumer.errors.lock().unwrap(),
            vec![(
                true,
                "the Iceberg reader stopped after a panic. The pipeline log shows where the panic occurred".to_string()
            )]
        );
    }

    /// A panic before `open` returns reports nothing, because `open` fails.
    #[test]
    fn panic_before_open_reports_nothing() {
        let consumer = Consumer::default();
        let endpoint = endpoint(json!({"mode": "snapshot"}), None, None, consumer.clone());

        endpoint.report_panic();

        assert!(endpoint.queue.is_empty());
        assert!(consumer.errors.lock().unwrap().is_empty());
    }

    /// The endpoint's datafusion session carries the snapshot read concurrency.
    #[test]
    fn endpoint_session_reads_the_host_parallelism() {
        use iceberg_datafusion::{DataFileConcurrencyLimit, IcebergDataFusionConfig};
        let endpoint = endpoint_in_mode("snapshot", None);
        let state = endpoint.datafusion.state();
        let config = state.config();
        let limit = IcebergDataFusionConfig::from_config_or_default(config)
            .execution
            .data_file_concurrency_limit;
        let DataFileConcurrencyLimit::Fixed(per_partition) = limit else {
            panic!("expected a fixed limit, got {limit}");
        };
        let parallelism = std::thread::available_parallelism().unwrap().get();
        assert!(per_partition * config.target_partitions() >= parallelism);
    }

    /// A distributed connector rejects the settings that it cannot honor.
    #[test]
    fn distributed_rejects_unsupported_settings() {
        let validate = |config: JsonValue| {
            let mut config = config;
            config["metadata_location"] = json!("/tmp/metadata.json");
            validate_distributed(&serde_json::from_value(config).unwrap())
        };
        for config in [
            json!({"mode": "snapshot"}),
            json!({"mode": "follow"}),
            json!({"mode": "snapshot_and_follow", "transaction_mode": "snapshot"}),
            json!({"mode": "snapshot", "timestamp_column": "ts"}),
        ] {
            assert!(validate(config.clone()).is_ok(), "{config}");
        }
        for config in [
            json!({"mode": "snapshot_and_follow"}),
            json!({"mode": "snapshot", "timestamp_column": "ts", "transaction_mode": "snapshot"}),
        ] {
            assert!(validate(config.clone()).is_err(), "{config}");
        }
    }

    /// Only the home host of a distributed connector follows the table.
    #[test]
    fn home_host_follows() {
        let follows = |mode, shard| endpoint_in_mode(mode, shard).follows();
        assert!(follows("follow", None));
        assert!(follows("snapshot_and_follow", None));
        assert!(follows("snapshot_and_follow", Some(shard(1))));
        assert!(follows("follow", Some(shard(1))));
        assert!(!follows("snapshot_and_follow", Some(shard(0))));
        assert!(!follows("follow", Some(shard(2))));
        assert!(!follows("snapshot", None));
        assert!(!follows("snapshot", Some(shard(1))));
    }

    /// Hosts other than host 0 read the snapshot that host 0 chose.
    #[test]
    fn followers_read_the_chosen_snapshot() {
        let chosen = |shard, choice| {
            endpoint(
                json!({"mode": "snapshot"}),
                shard,
                choice,
                Consumer::default(),
            )
            .chosen_snapshot_id()
        };
        assert_eq!(chosen(None, None).unwrap(), None);
        assert_eq!(chosen(Some(shard(0)), None).unwrap(), None);
        assert_eq!(
            chosen(Some(shard(2)), Some(json!(7))).unwrap(),
            Some(Some(7))
        );
        // Snapshot IDs use all 64 bits, beyond what a JSON double holds.
        let big = 6_917_529_027_641_081_857_i64;
        assert_eq!(
            chosen(Some(shard(2)), Some(JsonValue::from(Some(big)))).unwrap(),
            Some(Some(big))
        );
        // Host 0's table had no snapshot.
        assert_eq!(
            chosen(Some(shard(2)), Some(JsonValue::Null)).unwrap(),
            Some(None)
        );
        assert!(chosen(Some(shard(2)), None).is_err());
        assert!(chosen(Some(shard(2)), Some(json!("seven"))).is_err());
    }

    /// Runs `future` to completion.
    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(future)
    }

    /// A distributed connector that starts fresh and reads its snapshot in a
    /// transaction requests the transaction once it runs, before it reads, as
    /// one that every host requests, and the snapshot query reuses its label.
    #[test]
    fn distributed_snapshot_transaction_starts_early() {
        let consumer = Consumer::default();
        let distributed = endpoint(
            json!({"mode": "snapshot", "transaction_mode": "snapshot"}),
            Some(shard(2)),
            Some(json!(7)),
            consumer.clone(),
        );

        // A paused connector does not request the transaction.  Once it runs,
        // it does.
        let (sender, mut receiver) = channel(PipelineState::Paused);
        block_on(async {
            let request = distributed.start_distributed_snapshot_transaction(true, &mut receiver);
            let mut request = std::pin::pin!(request);
            assert!(
                tokio::time::timeout(Duration::from_millis(100), request.as_mut())
                    .await
                    .is_err()
            );
            assert_eq!(distributed.queue.len(), 0);
            sender.send_replace(PipelineState::Running);
            request.await;
        });
        assert_eq!(distributed.queue.len(), 1);
        distributed.queue.flush_with_aux();
        assert_eq!(*consumer.started.lock().unwrap(), [true]);
        let label = Some(Some("snapshot-0".to_string()));
        assert_eq!(distributed.snapshot_transaction_label(), label);
        // Only the first snapshot query reuses it.
        assert_eq!(
            distributed.snapshot_transaction_label(),
            Some(Some("snapshot-1".to_string()))
        );

        // A connector that is not distributed, does not use transactions,
        // does not read a snapshot, or resumes, does not request one early.
        for (config, shard, fresh) in [
            (
                json!({"mode": "snapshot", "transaction_mode": "none"}),
                Some(shard(2)),
                true,
            ),
            (
                json!({"mode": "snapshot", "transaction_mode": "snapshot"}),
                None,
                true,
            ),
            (
                json!({"mode": "follow", "transaction_mode": "always"}),
                Some(shard(1)),
                true,
            ),
            (
                json!({"mode": "snapshot", "transaction_mode": "snapshot"}),
                Some(shard(2)),
                false,
            ),
        ] {
            let endpoint = endpoint(config.clone(), shard, Some(json!(7)), Consumer::default());
            let (_sender, mut receiver) = channel(PipelineState::Running);
            block_on(endpoint.start_distributed_snapshot_transaction(fresh, &mut receiver));
            assert_eq!(endpoint.queue.len(), 0, "{config} {shard:?} {fresh}");
        }
    }

    /// A host that has not started its share of the snapshot joins the
    /// transaction that every host joins, even if a checkpoint pinned its
    /// snapshot while it waited to run.  It records that it started, also
    /// across a flush that the transaction holds back.  A host that started
    /// its share, or follows the table, does not join it.
    #[test]
    fn snapshot_share_joins_all_hosts_transaction_only_if_unstarted() {
        let pinned = super::IcebergResumeInfo {
            snapshot_id: Some(7),
            ..super::IcebergResumeInfo::initial()
        };
        for (status, joins) in [
            (super::IcebergResumeInfo::initial(), true),
            (pinned.clone(), true),
            (
                super::IcebergResumeInfo {
                    snapshot_started: true,
                    ..pinned.clone()
                },
                false,
            ),
            (super::IcebergResumeInfo::follow(7), false),
        ] {
            let consumer = Consumer {
                multihost: true,
                ..Consumer::default()
            };
            let endpoint = endpoint(
                json!({"mode": "snapshot", "transaction_mode": "snapshot"}),
                Some(shard(2)),
                Some(json!(7)),
                consumer.clone(),
            );
            *endpoint.last_resume_status.lock().unwrap() = Some(status.clone());
            *endpoint.last_checkpointable_status.lock().unwrap() = status.clone();
            assert_eq!(endpoint.snapshot_unstarted(), joins, "{status:?}");
            if !joins {
                continue;
            }

            let (_sender, mut receiver) = channel(PipelineState::Running);
            block_on(endpoint.start_distributed_snapshot_transaction(true, &mut receiver));
            // The flush makes the request, but the pipeline has not counted
            // this host in, so it holds the snapshot back.
            endpoint.queue(false);
            assert_eq!(consumer.started.lock().unwrap().as_slice(), [true]);
            assert_eq!(endpoint.queue.len(), 1);
            assert!(
                endpoint
                    .last_checkpointable_status
                    .lock()
                    .unwrap()
                    .snapshot_started
            );
        }
    }

    /// Groups are unlimited in a transaction the engine cannot resume.
    #[test]
    fn snapshot_group_bytes_follow_the_transaction_mode() {
        for (transaction_mode, resumes_open_transactions, expected) in [
            ("none", false, 10 << 30),
            ("none", true, 10 << 30),
            ("snapshot", false, u64::MAX),
            ("snapshot", true, 10 << 30),
            ("catchup", false, u64::MAX),
            ("always", true, 10 << 30),
        ] {
            let consumer = Consumer {
                resumes_open_transactions,
                ..Consumer::default()
            };
            let endpoint = endpoint(
                json!({"mode": "snapshot", "transaction_mode": transaction_mode}),
                None,
                None,
                consumer,
            );
            assert_eq!(
                endpoint.snapshot_group_bytes(),
                expected,
                "{transaction_mode}, resumes open transactions: {resumes_open_transactions}"
            );
        }
        let endpoint = endpoint(
            json!({"mode": "snapshot", "snapshot_chunk_size": "1Ki"}),
            None,
            None,
            Consumer::default(),
        );
        assert_eq!(endpoint.snapshot_group_bytes(), 1024);
    }

    fn group_position(last_file: &str, transaction: Option<&str>) -> super::IcebergResumeInfo {
        super::IcebergResumeInfo::snapshot_group(
            7,
            super::SnapshotPosition {
                path: last_file.to_string(),
                start: 4,
            },
            transaction.map(str::to_string),
        )
    }

    /// A flush without a checkpoint request stops at a group position.
    #[test]
    fn flush_stops_after_a_snapshot_group() {
        let consumer = Consumer::default();
        let endpoint = endpoint(json!({"mode": "snapshot"}), None, None, consumer.clone());
        let data = || InputQueueEntry::new_with_aux(Timestamp::now(), QueueEntry::ResumeInfo(None));
        endpoint.queue.push_entry(data(), Vec::new());
        endpoint.queue.push_entry(
            InputQueueEntry::new_with_aux(
                Timestamp::now(),
                QueueEntry::ResumeInfo(Some(group_position("f1", None))),
            ),
            Vec::new(),
        );
        endpoint.queue.push_entry(data(), Vec::new());

        endpoint.queue(false);
        assert_eq!(
            endpoint.queue.len(),
            1,
            "the flush must stop after the position"
        );
        let resumes = consumer.resumes.lock().unwrap();
        let Some(Some(Resume::Seek { seek })) = resumes.last() else {
            panic!("expected a position, got {resumes:?}");
        };
        assert_eq!(
            seek["snapshot_last_task"],
            json!({"path": "f1", "start": 4})
        );
        assert_eq!(
            seek["required_features"],
            json!(["iceberg_snapshot_groups"])
        );
    }

    /// A checkpoint at a retry inside a group resumes after the last group.
    #[test]
    fn checkpoint_at_a_retry_keeps_the_group_position() {
        let consumer = Consumer::default();
        let endpoint = endpoint(
            json!({"mode": "snapshot", "transaction_mode": "snapshot"}),
            None,
            None,
            consumer.clone(),
        );
        let data = || InputQueueEntry::new_with_aux(Timestamp::now(), QueueEntry::ResumeInfo(None));
        endpoint.queue.push_entry(
            InputQueueEntry::new_with_aux(
                Timestamp::now(),
                QueueEntry::ResumeInfo(Some(group_position("f1", Some("snapshot-0")))),
            ),
            Vec::new(),
        );
        endpoint.queue.push_entry(data(), Vec::new());
        endpoint.queue.push_entry(
            InputQueueEntry::new_with_aux(Timestamp::now(), QueueEntry::Rollback)
                .with_commit_transaction(true),
            Vec::new(),
        );
        endpoint.queue.push_entry(data(), Vec::new());

        endpoint.queue(false);
        endpoint.queue(true);
        assert_eq!(endpoint.queue.len(), 1, "the flush must stop at the retry");
        let resumes = consumer.resumes.lock().unwrap();
        let Some(Some(Resume::Seek { seek })) = resumes.last() else {
            panic!("expected a position, got {resumes:?}");
        };
        assert_eq!(
            seek["snapshot_last_task"],
            json!({"path": "f1", "start": 4})
        );
    }

    /// A group position continues its transaction only if the engine resumed it.
    #[test]
    fn a_position_between_groups_continues_the_transaction() {
        for resumes_open_transactions in [false, true] {
            let consumer = Consumer {
                resumes_open_transactions,
                ..Consumer::default()
            };
            let endpoint = endpoint(
                json!({"mode": "snapshot", "transaction_mode": "snapshot"}),
                None,
                None,
                consumer,
            );
            let position = group_position("f1", Some("snapshot-3"));
            *endpoint.last_resume_status.lock().unwrap() = Some(position.clone());
            *endpoint.last_checkpointable_status.lock().unwrap() = position;
            endpoint.continue_snapshot_transaction("snapshot-3");

            let status = endpoint.last_resume_status.lock().unwrap().clone().unwrap();
            let label = endpoint.snapshot_transaction_label();
            if resumes_open_transactions {
                assert_eq!(status.snapshot_transaction.as_deref(), Some("snapshot-3"));
                assert_eq!(label, Some(Some("snapshot-3".to_string())));
                assert_eq!(
                    endpoint.allocate_snapshot_transaction(),
                    Some(Some("snapshot-4".to_string()))
                );
            } else {
                assert_eq!(status.snapshot_transaction, None);
                assert_eq!(
                    endpoint
                        .last_checkpointable_status
                        .lock()
                        .unwrap()
                        .snapshot_transaction,
                    None
                );
                assert_eq!(label, Some(Some("snapshot-0".to_string())));
            }
        }
    }

    /// A distributed connector refuses a group position.
    #[test]
    fn share_refuses_group_resume() {
        let endpoint = endpoint(
            json!({"mode": "snapshot"}),
            Some(shard(0)),
            Some(json!(7)),
            Consumer::default(),
        );
        assert!(endpoint.check_share_resume().is_ok());
        *endpoint.last_resume_status.lock().unwrap() = Some(group_position("f1", None));
        let error = endpoint.check_share_resume().unwrap_err().to_string();
        assert!(error.contains("'f1'"), "{error}");
    }

    /// An Iceberg table of `files` data files with one `id` row each.
    async fn table_of_files(files: i64) -> iceberg::table::Table {
        use datafusion::parquet::arrow::ArrowWriter;
        use iceberg::spec::{
            DataContentType, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType,
            Schema as IcebergSchema, Struct, Type,
        };
        use iceberg::transaction::{ApplyTransactionAction, Transaction};
        use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};

        let catalog = iceberg::memory::MemoryCatalogBuilder::default()
            .load(
                "memory",
                [(
                    iceberg::memory::MEMORY_CATALOG_WAREHOUSE.to_string(),
                    "memory:///warehouse".to_string(),
                )]
                .into(),
            )
            .await
            .unwrap();
        let namespace = NamespaceIdent::new("ns".to_string());
        catalog
            .create_namespace(&namespace, Default::default())
            .await
            .unwrap();
        let schema = IcebergSchema::builder()
            .with_fields(vec![NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )
            .into()])
            .build()
            .unwrap();
        let table = catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name("t".to_string())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap();
        let arrow_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)
            .with_metadata(std::collections::HashMap::from([(
                "PARQUET:field_id".to_string(),
                "1".to_string(),
            )]))]));
        let mut data_files = Vec::new();
        for file in 0..files {
            let batch = RecordBatch::try_new(
                arrow_schema.clone(),
                vec![Arc::new(Int64Array::from(vec![file]))],
            )
            .unwrap();
            let mut bytes = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut bytes, arrow_schema.clone(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let path = format!("{}/data/{file:04}.parquet", table.metadata().location());
            let size = bytes.len() as u64;
            table
                .file_io()
                .new_output(&path)
                .unwrap()
                .write(bytes.into())
                .await
                .unwrap();
            data_files.push(
                DataFileBuilder::default()
                    .partition_spec_id(0)
                    .content(DataContentType::Data)
                    .file_path(path)
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(size)
                    .record_count(1)
                    .partition(Struct::empty())
                    .build()
                    .unwrap(),
            );
        }
        let tx = Transaction::new(&table);
        let tx = tx
            .fast_append()
            .add_data_files(data_files)
            .apply(tx)
            .unwrap();
        tx.commit(&catalog).await.unwrap()
    }

    /// A group reads with the position or equality delete files that the
    /// group before it loaded, and a retry loads them again.
    #[test]
    fn snapshot_groups_keep_delete_files_loaded() {
        use crate::groups::{SnapshotGroups, SnapshotGroupsProvider};
        use datafusion::arrow::array::StringArray;
        use datafusion::catalog::TableProvider;
        use datafusion::parquet::arrow::ArrowWriter;
        use feldera_types::program_schema::{ColumnType, Field as SqlField, SqlIdentifier};
        use futures_util::TryStreamExt;
        use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
        use iceberg::spec::{DataContentType, DataFileFormat};
        use iceberg_datafusion::IcebergTableProvider;

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        for equality in [false, true] {
            runtime.block_on(async {
                let table = table_of_files(4).await;
                let path =
                    |i: usize| format!("{}/data/{i:04}.parquet", table.metadata().location());

                // One delete file removes the row of files 0 and 2, whose ids are 0 and 2.
                let field = |name, data_type, id: &str| {
                    Field::new(name, data_type, false).with_metadata(
                        std::collections::HashMap::from([(
                            "PARQUET:field_id".to_string(),
                            id.to_string(),
                        )]),
                    )
                };
                let batch = if equality {
                    let schema = Arc::new(Schema::new(vec![field("id", DataType::Int64, "1")]));
                    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![0, 2]))])
                } else {
                    let schema = Arc::new(Schema::new(vec![
                        field("file_path", DataType::Utf8, "2147483546"),
                        field("pos", DataType::Int64, "2147483545"),
                    ]));
                    RecordBatch::try_new(
                        schema,
                        vec![
                            Arc::new(StringArray::from(vec![path(0), path(2)])),
                            Arc::new(Int64Array::from(vec![0, 0])),
                        ],
                    )
                }
                .unwrap();
                let delete_schema = batch.schema();
                let mut bytes = Vec::new();
                let mut writer = ArrowWriter::try_new(&mut bytes, delete_schema, None).unwrap();
                writer.write(&batch).unwrap();
                writer.close().unwrap();
                let delete_path = format!("{}/data/deletes.parquet", table.metadata().location());
                let delete_size = bytes.len() as u64;
                table
                    .file_io()
                    .new_output(&delete_path)
                    .unwrap()
                    .write(bytes.into())
                    .await
                    .unwrap();
                let delete_file = FileScanTaskDeleteFile::builder()
                    .with_file_path(delete_path.clone())
                    .with_file_size_in_bytes(delete_size)
                    .with_file_type(if equality {
                        DataContentType::EqualityDeletes
                    } else {
                        DataContentType::PositionDeletes
                    })
                    .with_file_format(DataFileFormat::Parquet)
                    .with_partition_spec_id(0)
                    .with_equality_ids(equality.then(|| vec![1]))
                    .build()
                    .unwrap();

                let mut tasks: Vec<FileScanTask> = table
                    .scan()
                    .select(["id"])
                    .build()
                    .unwrap()
                    .plan_files()
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                tasks.sort_by_key(|task| task.data_file_path().to_string());
                let tasks = tasks
                    .into_iter()
                    .map(|task| {
                        let mut task = serde_json::to_value(&task).unwrap();
                        task["deletes"] = json!([delete_file]);
                        serde_json::from_value(task).unwrap()
                    })
                    .collect();

                let schema = IcebergTableProvider::from_table(table.clone(), None)
                    .unwrap()
                    .schema();
                let groups = Arc::new(SnapshotGroups::with_tasks(
                    table.clone(),
                    schema,
                    vec!["id".to_string()],
                    tasks,
                ));
                let endpoint = endpoint(
                    json!({"mode": "snapshot", "max_retries": 0}),
                    None,
                    None,
                    Consumer::default(),
                );
                endpoint
                    .datafusion
                    .register_table(
                        super::SNAPSHOT_GROUP_TABLE,
                        Arc::new(SnapshotGroupsProvider(groups.clone())),
                    )
                    .unwrap();
                endpoint
                    .sql_fields
                    .set(Arc::new(vec![SqlField::new(
                        SqlIdentifier::new("id", false),
                        ColumnType::bigint(false),
                    )]))
                    .unwrap();
                let (_sender, mut receiver) = channel(PipelineState::Running);
                let mut read = async |range: std::ops::Range<usize>| {
                    let records = || {
                        endpoint
                            .metrics
                            .snapshot_records_total
                            .load(std::sync::atomic::Ordering::Relaxed)
                    };
                    let before = records();
                    // A read that waits for a delete file load that never ends hangs.
                    let read = tokio::time::timeout(
                        std::time::Duration::from_secs(30),
                        endpoint.read_snapshot_groups(
                            0,
                            &groups,
                            vec![range],
                            "select id from snapshot_group as snapshot",
                            &mut CountRecords(0),
                            &mut receiver,
                        ),
                    )
                    .await
                    .expect("the group read hangs");
                    read.then(|| records() - before)
                };

                // Files 0 and 2 lose their row.
                assert_eq!(read(0..2).await, Some(1), "equality: {equality}");
                // Without the delete file, only a reader that loaded it reads the next group.
                table.file_io().delete(&delete_path).await.unwrap();
                assert_eq!(read(2..4).await, Some(1), "equality: {equality}");
                // A failed read gives its reader to no later read, which then
                // loads the delete file again and does not wait for an old load.
                table.file_io().delete(path(0)).await.unwrap();
                assert_eq!(read(0..1).await, None, "equality: {equality}");
                assert_eq!(read(2..4).await, None, "equality: {equality}");
                assert_eq!(read(2..4).await, None, "equality: {equality}");
            })
        }
    }

    /// Groups in a transaction share one label, open at each position and started once.
    #[test]
    fn snapshot_groups_read_into_one_transaction() {
        use feldera_types::program_schema::{ColumnType, Field as SqlField, SqlIdentifier};
        use iceberg_datafusion::IcebergTableProvider;

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            for (mode, resumes_open_transactions, positions_expected, starts) in [
                ("snapshot", true, vec![(Some("snapshot-0"), true)], 1),
                ("snapshot", false, vec![], 1),
                ("none", false, vec![(None, false)], 0),
            ] {
                let case = format!("{mode}, resumes open transactions: {resumes_open_transactions}");
                let consumer = Consumer {
                    resumes_open_transactions,
                    ..Consumer::default()
                };
                let endpoint = endpoint(
                    json!({"mode": "snapshot", "transaction_mode": mode, "snapshot_chunk_size": "1"}),
                    None,
                    None,
                    consumer.clone(),
                );
                // Two groups of at least `target_partitions` files.
                let files = 2 * endpoint.datafusion.copied_config().target_partitions() as i64;
                let table = table_of_files(files).await;
                let snapshot_id = table.metadata().current_snapshot_id();
                endpoint
                    .datafusion
                    .register_table(
                        "snapshot",
                        Arc::new(IcebergTableProvider::from_table(table.clone(), None).unwrap()),
                    )
                    .unwrap();
                endpoint
                    .sql_fields
                    .set(Arc::new(vec![SqlField::new(
                        SqlIdentifier::new("id", false),
                        ColumnType::bigint(false),
                    )]))
                    .unwrap();
                let (_sender, mut receiver) = channel(PipelineState::Running);
                let read = endpoint
                    .read_unordered_snapshot(
                        &table,
                        snapshot_id,
                        &["id".to_string()],
                        &mut CountRecords(0),
                        &mut receiver,
                    )
                    .await;
                assert!(read, "{case}");

                // Flush like the controller and record if the transaction is open at each position.
                let open = || consumer.started.lock().unwrap().len() > *consumer.committed.lock().unwrap();
                let mut positions = Vec::new();
                while !endpoint.queue.is_empty() {
                    endpoint.queue(false);
                    let reported = endpoint.last_resume_status.lock().unwrap().clone();
                    if let Some(position) = reported.filter(|r| r.snapshot_last_task.is_some()) {
                        positions.push((position.snapshot_transaction, open()));
                    }
                }
                let positions_expected = positions_expected
                    .into_iter()
                    .map(|(label, open)| (label.map(String::from), open))
                    .collect::<Vec<_>>();
                assert_eq!(positions, positions_expected, "{case}");
                assert_eq!(
                    endpoint
                        .metrics
                        .snapshot_transaction_starts
                        .load(std::sync::atomic::Ordering::Relaxed),
                    starts,
                    "{case}"
                );
                assert_eq!(consumer.started.lock().unwrap().len() as u64, starts, "{case}");
            }
        })
    }

    /// A paused pipeline does not plan the snapshot files.
    #[test]
    fn snapshot_groups_plan_only_when_running() {
        use iceberg_datafusion::IcebergTableProvider;

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let endpoint = endpoint(
                json!({"mode": "snapshot", "snapshot_chunk_size": "1"}),
                None,
                None,
                Consumer::default(),
            );
            let files = 2 * endpoint.datafusion.copied_config().target_partitions() as i64;
            let table = table_of_files(files).await;
            endpoint
                .datafusion
                .register_table(
                    "snapshot",
                    Arc::new(IcebergTableProvider::from_table(table.clone(), None).unwrap()),
                )
                .unwrap();
            let (sender, mut receiver) = channel(PipelineState::Paused);
            let plan = endpoint.snapshot_groups(
                &table,
                table.metadata().current_snapshot_id(),
                "select id from snapshot_group as snapshot",
                &mut receiver,
            );
            tokio::pin!(plan);
            assert!(
                tokio::time::timeout(Duration::from_millis(200), &mut plan)
                    .await
                    .is_err(),
                "planned while paused"
            );
            sender.send(PipelineState::Running).unwrap();
            let (_groups, ranges) = plan.await.unwrap().unwrap();
            assert_eq!(ranges.len(), 2);
        })
    }

    /// A snapshot smaller than one group is read in one query, without planning.
    #[test]
    fn snapshot_groups_skip_a_small_snapshot() {
        use iceberg_datafusion::IcebergTableProvider;

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let table = table_of_files(8).await;
            for (size, plans) in [("1Pi", false), ("1", true)] {
                let endpoint = endpoint(
                    json!({"mode": "snapshot", "snapshot_chunk_size": size}),
                    None,
                    None,
                    Consumer::default(),
                );
                endpoint
                    .datafusion
                    .register_table(
                        "snapshot",
                        Arc::new(IcebergTableProvider::from_table(table.clone(), None).unwrap()),
                    )
                    .unwrap();
                let (_sender, mut receiver) = channel(PipelineState::Running);
                let groups = endpoint
                    .snapshot_groups(
                        &table,
                        table.metadata().current_snapshot_id(),
                        "select id from snapshot_group as snapshot",
                        &mut receiver,
                    )
                    .await
                    .unwrap();
                assert_eq!(groups.is_some(), plans, "snapshot_chunk_size {size}");
            }
        })
    }

    /// A resume skips the tasks up to the position. If no task starts at the
    /// position, it reads that file again.
    #[test]
    fn snapshot_groups_resume_skips_read_tasks() {
        use iceberg_datafusion::IcebergTableProvider;

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let table = table_of_files(6).await;
            let path = |i: usize| format!("{}/data/{i:04}.parquet", table.metadata().location());
            for (after, expected) in [
                ((path(1), 0), vec![2, 3, 4, 5]),
                ((path(5), 0), vec![]),
                // No task starts at byte 7, so file 1 is read again.
                ((path(1), 7), vec![1, 2, 3, 4, 5]),
            ] {
                let endpoint = endpoint(
                    json!({"mode": "snapshot", "snapshot_chunk_size": "1", "max_retries": 0}),
                    None,
                    None,
                    Consumer::default(),
                );
                endpoint
                    .datafusion
                    .register_table(
                        "snapshot",
                        Arc::new(IcebergTableProvider::from_table(table.clone(), None).unwrap()),
                    )
                    .unwrap();
                *endpoint.last_resume_status.lock().unwrap() =
                    Some(super::IcebergResumeInfo::snapshot_group(
                        table.metadata().current_snapshot_id().unwrap(),
                        super::SnapshotPosition {
                            path: after.0.clone(),
                            start: after.1,
                        },
                        None,
                    ));
                let (_sender, mut receiver) = channel(PipelineState::Running);
                let result = endpoint
                    .snapshot_groups(
                        &table,
                        table.metadata().current_snapshot_id(),
                        "select id from snapshot_group as snapshot",
                        &mut receiver,
                    )
                    .await;
                let (groups, ranges) = result.unwrap().unwrap();
                let n = ranges.last().map_or(0, |r| r.end);
                let read: Vec<usize> = (0..n)
                    .map(|i| groups.last_position(&(i..i + 1)).unwrap().path)
                    .map(|p| p[p.len() - 12..p.len() - 8].parse().unwrap())
                    .collect();
                assert_eq!(read, expected, "{after:?}");
            }
        })
    }

    struct CountRecords(usize);

    impl InputBuffer for CountRecords {
        fn flush(&mut self) -> AnyResult<()> {
            Ok(())
        }
        fn len(&self) -> BufferSize {
            BufferSize {
                records: self.0,
                bytes: 0,
            }
        }
        fn hash(&self, _hasher: &mut dyn std::hash::Hasher) {}
        fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
            let taken = n.min(self.0);
            self.0 -= taken;
            (taken > 0).then(|| Box::new(CountRecords(taken)) as Box<dyn InputBuffer>)
        }
    }

    impl StagedBuffers for CountRecords {
        fn flush(&mut self) -> AnyResult<()> {
            Ok(())
        }
    }

    impl ArrowStream for CountRecords {
        fn insert(
            &mut self,
            data: &RecordBatch,
            _metadata: &Option<ConnectorMetadata>,
        ) -> AnyResult<()> {
            self.0 += data.num_rows();
            Ok(())
        }
        fn delete(
            &mut self,
            _data: &RecordBatch,
            _metadata: &Option<ConnectorMetadata>,
        ) -> AnyResult<()> {
            unreachable!()
        }
        fn insert_with_polarities(
            &mut self,
            _data: &RecordBatch,
            _polarities: &[bool],
            _metadata: &Option<ConnectorMetadata>,
        ) -> AnyResult<()> {
            unreachable!()
        }
        fn fork(&self) -> Box<dyn ArrowStream> {
            Box::new(CountRecords(0))
        }
        fn stage(&self, buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
            Box::new(CountRecords(
                buffers.iter().map(|buffer| buffer.len().records).sum(),
            ))
        }
    }

    /// An [ArrowStream] for a read that fails before it yields any records.
    struct NoRecords;

    impl InputBuffer for NoRecords {
        fn flush(&mut self) -> AnyResult<()> {
            Ok(())
        }
        fn len(&self) -> BufferSize {
            BufferSize::empty()
        }
        fn hash(&self, _hasher: &mut dyn std::hash::Hasher) {}
        fn take_some(&mut self, _n: usize) -> Option<Box<dyn InputBuffer>> {
            None
        }
    }

    impl ArrowStream for NoRecords {
        fn insert(
            &mut self,
            _data: &RecordBatch,
            _metadata: &Option<ConnectorMetadata>,
        ) -> AnyResult<()> {
            unreachable!()
        }
        fn delete(
            &mut self,
            _data: &RecordBatch,
            _metadata: &Option<ConnectorMetadata>,
        ) -> AnyResult<()> {
            unreachable!()
        }
        fn insert_with_polarities(
            &mut self,
            _data: &RecordBatch,
            _polarities: &[bool],
            _metadata: &Option<ConnectorMetadata>,
        ) -> AnyResult<()> {
            unreachable!()
        }
        fn fork(&self) -> Box<dyn ArrowStream> {
            Box::new(NoRecords)
        }
        fn stage(&self, _buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
            unreachable!()
        }
    }

    /// A table can change its schema after the startup check. A batch whose
    /// `TIMESTAMP` column became an integer is an error, not microseconds.
    #[test]
    fn a_batch_with_an_integer_timestamp_column_is_rejected() {
        use feldera_types::program_schema::{ColumnType, Field as SqlField, SqlIdentifier};

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("ts", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1_704_103_200_000]))],
        )
        .unwrap();
        let fields = [SqlField::new(
            SqlIdentifier::new("ts", false),
            ColumnType::timestamp(true),
        )];

        // `NoRecords` panics if the batch reaches it.
        let (buffer, errors) =
            IcebergInputEndpointInner::parse_record_batch(batch, true, &fields, &mut NoRecords);

        assert!(buffer.is_none());
        assert_eq!(errors.len(), 1);
        let error = format!("{:?}", errors[0]);
        assert!(error.contains("has SQL type TIMESTAMP"), "{error}");
    }

    /// A read error in a distributed snapshot keeps the snapshot's
    /// transaction open, so that the retry reads into the same transaction.
    /// Without distribution, the error commits the transaction.
    #[test]
    fn distributed_snapshot_error_keeps_transaction_open() {
        for (shard, commits) in [(Some(shard(2)), 0), (None, 1)] {
            let consumer = Consumer::default();
            let endpoint = endpoint(
                json!({"mode": "snapshot", "transaction_mode": "snapshot", "max_retries": 0}),
                shard,
                Some(json!(7)),
                consumer.clone(),
            );

            // The snapshot's first records start its transaction.
            let transaction = Some(Some("snapshot-0".to_string()));
            endpoint.queue.push_entry(
                InputQueueEntry::new_with_aux(Timestamp::now(), QueueEntry::ResumeInfo(None))
                    .with_start_transaction(transaction.clone()),
                Vec::new(),
            );
            endpoint.queue.flush_with_aux();
            assert_eq!(consumer.started.lock().unwrap().len(), 1);

            block_on(async {
                // Dividing by zero fails while the query runs, after planning.
                let ctx = SessionContext::new();
                let zero = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                    vec![Arc::new(Int64Array::from(vec![0]))],
                )
                .unwrap();
                ctx.register_table(
                    "zero",
                    Arc::new(MemTable::try_new(zero.schema(), vec![vec![zero]]).unwrap()),
                )
                .unwrap();
                let dataframe = ctx.sql("select 10 / id as id from zero").await.unwrap();
                let (_sender, mut receiver) = channel(PipelineState::Running);
                // The worker task, which this test does not start, sets the columns.
                let _ = endpoint.sql_fields.set(Arc::new(Vec::new()));
                assert!(endpoint
                    .execute_df(
                        dataframe,
                        true,
                        "snapshot",
                        transaction,
                        &mut NoRecords,
                        &mut receiver,
                    )
                    .await
                    .is_err());
            });
            endpoint.queue.flush_with_aux();
            assert_eq!(*consumer.committed.lock().unwrap(), commits, "{shard:?}");
        }
    }
}
