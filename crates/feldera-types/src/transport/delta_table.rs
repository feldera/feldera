use crate::display_url::url_without_credentials;
use crate::size::ConfigSize;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::{Display, Formatter};
use utoipa::ToSchema;

/// Delta table write mode.
///
/// Determines how the Delta table connector handles an existing table at the target location.
#[derive(Default, Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub enum DeltaTableWriteMode {
    /// New updates will be appended to the existing table at the target location.
    ///
    /// If the table doesn't exist, it is created.
    #[default]
    #[serde(rename = "append")]
    Append,

    /// Existing table at the specified location will get truncated.
    ///
    /// The connector truncates the table by outputting delete actions for all
    /// files in the latest snapshot of the table.
    ///
    /// If the table doesn't exist, it is created.
    #[serde(rename = "truncate")]
    Truncate,

    /// If a table exists at the specified location, the operation must fail.
    #[serde(rename = "error_if_exists")]
    ErrorIfExists,
}

/// Encoding of `VARIANT` columns written to a Delta table.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub enum DeltaVariantEncoding {
    /// The Delta `variant` type, holding the Parquet variant binary encoding.
    ///
    /// Values keep the types they have in Feldera: a date stays a date, a
    /// decimal a decimal. Requires the `variantType` table feature, which the
    /// connector enables on tables it creates.
    #[default]
    #[serde(rename = "variant")]
    Variant,

    /// A Delta `string` column holding JSON text.
    ///
    /// What Feldera wrote before it supported the Delta `variant` type. Use
    /// this to append to a table whose `VARIANT` column is already a string,
    /// or for readers that cannot read the `variant` type. Values that JSON
    /// cannot express keep their type only approximately: a date becomes a
    /// string.
    #[serde(rename = "json_string")]
    JsonString,
}

/// How the Delta table connector applies pipeline updates to the target table.
///
/// This is orthogonal to `mode`, which governs what happens to an existing table
/// when the connector starts.
#[derive(Default, Debug, Clone, Copy, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub enum DeltaTableUpdateMode {
    /// Append a change log.
    ///
    /// Every insert and delete becomes a row carrying `__feldera_op` and `__feldera_ts`
    /// metadata columns. The table is an append-only record of changes, which a
    /// downstream job folds into a state table.
    #[default]
    #[serde(rename = "cdc")]
    Cdc,

    /// Keep the table in sync with the current contents of the view.
    ///
    /// New row versions are appended and superseded rows are tombstoned with Delta
    /// deletion vectors, so a flush never rewrites a data file. The table holds exactly the
    /// view's columns, with no metadata columns.
    ///
    /// Requires the view to have a unique key (the connector's `index` property) and the
    /// an existing target table to have `delta.enableDeletionVectors` set to `true`.
    #[serde(rename = "merge")]
    Merge,
}

impl Display for DeltaTableUpdateMode {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), std::fmt::Error> {
        match self {
            DeltaTableUpdateMode::Cdc => write!(f, "cdc"),
            DeltaTableUpdateMode::Merge => write!(f, "merge"),
        }
    }
}

/// Ceiling on `lookup_chunk_size`, in bytes.
///
/// The chunk addresses its buffer with 32-bit offsets, so a buffer that reached 4 GiB would
/// wrap one and mix up where a key ends: the lookup would then compare the wrong bytes and
/// supersede the wrong rows. Half the addressable range leaves room for the keys a chunk
/// accumulates between two budget checks, and the chunk fails the flush if a large key
/// exhausts that room.
pub const MAX_LOOKUP_CHUNK_BYTES: usize = (u32::MAX / 2) as usize;

/// Default ceiling on the encoded lookup keys held in memory at once.
///
/// At roughly 21 bytes per encoded 8-byte key this holds about 12M keys, more than a
/// steady-state flush produces, so the common case is a single lookup pass.
const fn default_lookup_chunk_size() -> ConfigSize {
    ConfigSize::from_mib(256)
}

fn schema_default_lookup_chunk_size() -> String {
    default_lookup_chunk_size().to_string()
}

/// Default number of data files read concurrently while locating rows to supersede.
///
/// The lookup reads each file in its own task, so this sets how much of the decoding runs in
/// parallel as well as how many requests are in flight. Sixteen covers a typical core count
/// and enough object-store round trips to keep those cores fed, for the projected key column
/// of sixteen files -- tens of megabytes against the hundreds `lookup_chunk_size` allows.
const fn default_max_concurrent_probes() -> usize {
    16
}

fn is_default<T: Default + Eq>(t: &T) -> bool {
    *t == T::default()
}

fn is_default_lookup_chunk_size(n: &ConfigSize) -> bool {
    *n == default_lookup_chunk_size()
}

fn is_default_max_concurrent_probes(n: &usize) -> bool {
    *n == default_max_concurrent_probes()
}

/// Delta table output connector configuration.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct DeltaTableWriterConfig {
    /// Table URI.
    pub uri: String,

    /// Encoding of `VARIANT` columns.
    ///
    /// Default: `variant`.
    #[serde(default)]
    pub variant_encoding: DeltaVariantEncoding,

    /// Determines how the Delta table connector handles an existing table at the target location.
    #[serde(default)]
    pub mode: DeltaTableWriteMode,

    /// Determines how the connector applies updates to the target table.
    ///
    /// See [`DeltaTableUpdateMode`]. When omitted, defaults to
    /// [`DeltaTableUpdateMode::Cdc`], the historical behavior. `merge` is experimental.
    // Defaults stay out of the serialized form: a runtime pinned to an older release reads
    // unknown keys into its string-valued `object_store_config`, where an integer fails.
    #[serde(default, skip_serializing_if = "is_default")]
    pub update_mode: DeltaTableUpdateMode,

    /// Ceiling on the encoded keys the connector holds while locating the rows to
    /// supersede, such as `"256Mi"`.
    ///
    /// Only used when `update_mode` is `merge`. A flush whose key set exceeds this budget
    /// is split into successive lookup passes, which bounds memory at the cost of
    /// re-scanning candidate files. Default: `"256Mi"`. Maximum: `"2147483647"`, one byte
    /// less than 2 GiB.
    #[serde(
        default = "default_lookup_chunk_size",
        skip_serializing_if = "is_default_lookup_chunk_size"
    )]
    #[schema(value_type = String, default = schema_default_lookup_chunk_size)]
    pub lookup_chunk_size: ConfigSize,

    /// Number of data files read concurrently while locating the rows to supersede.
    ///
    /// Only used when `update_mode` is `merge`. Each concurrent read holds one file's
    /// projected key column, so this bounds memory as well as request concurrency.
    /// Default: 16.
    #[serde(
        default = "default_max_concurrent_probes",
        skip_serializing_if = "is_default_max_concurrent_probes"
    )]
    #[schema(minimum = 1)]
    pub max_concurrent_probes: usize,

    /// Checkpoint interval (i.e., the number of commits after which a new checkpoint should be created) for newly created Delta tables.
    ///
    /// The option is only available when creating the Delta table (`mode = append` and there
    /// is no existing table at the target location or `mode = truncate`). It configures the `checkpointInterval`
    /// table property, which determines the number of commits after which a new checkpoint should be created.
    ///
    /// 0 means no checkpoints are created.
    ///
    /// Default: 10.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_interval: Option<u32>,

    /// Log retention duration for newly created Delta tables.
    ///
    /// Configures the `delta.logRetentionDuration` table property, which controls how long the
    /// transaction log history of the table is kept.  Each time a checkpoint is written, Delta Lake
    /// automatically cleans up log entries older than this interval (subject to
    /// `enable_expired_log_cleanup`).
    ///
    /// The option is only available when creating the Delta table (`mode = append` and there is
    /// no existing table at the target location, or `mode = truncate`).
    ///
    /// The value follows the Delta Lake interval syntax: `"interval <N> <unit>"`, where `<unit>`
    /// is one of `nanosecond[s]`, `microsecond[s]`, `millisecond[s]`, `second[s]`, `minute[s]`,
    /// `hour[s]`, `day[s]`, or `week[s]`.  Examples: `"interval 30 days"`, `"interval 6 hours"`.
    ///
    /// Default: `"interval 30 days"` (Delta Lake default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_retention_duration: Option<String>,

    /// Whether to clean up expired log entries when a checkpoint is written.
    ///
    /// Configures the `delta.enableExpiredLogCleanup` table property.  When set to `false`,
    /// transaction log entries are retained indefinitely regardless of `log_retention_duration`.
    ///
    /// The option is only available when creating the Delta table (`mode = append` and there is
    /// no existing table at the target location, or `mode = truncate`).
    ///
    /// Default: `true` (Delta Lake default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_expired_log_cleanup: Option<bool>,

    /// Maximum number of retries for failed operations.
    ///
    /// The connector performs retries on several levels: individual S3 operations, Delta Lake transaction commits,
    /// and overall operation retries. This setting controls the overall operation retries. When a write to the table
    /// fails, because of an S3 timeout or any other reason that was not resolved by lower-level retries, the connector
    /// will retry the entire operation.
    ///
    /// When not specified, the connector performs infinite retries. When set to 0, the connector doesn't
    /// retry failed operations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<u32>,

    /// Number of parallel threads used by the connector.
    ///
    /// Increasing this value can improve Delta Lake write throughput by enabling concurrent writes.
    /// Values above 1 require the view to have a unique key, so that the connector can order inserts and deletes correctly.
    /// With `update_mode: merge` the connector splits a batch only when each thread would get a
    /// substantial share of it, so a small change still writes one file rather than one small file per thread.
    /// Define the key with `CREATE INDEX` and set the connector's `index` property to that index;
    /// see [views with unique keys](https://docs.feldera.com/connectors/sinks/delta/#views-with-unique-keys) and
    /// [writing in parallel](https://docs.feldera.com/connectors/sinks/delta/#writing-in-parallel).
    ///
    /// Default: 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 1)]
    pub threads: Option<usize>,

    /// Compact the target table from the connector, between flushes.
    ///
    /// Only used when `update_mode` is `merge`. Merge mode marks an old row version deleted
    /// but leaves it in place, so without compaction the table keeps growing and reads slow
    /// down, however few live rows it holds.
    ///
    /// Off by default, because maintenance is normally the table administrator's job. Set it
    /// for tables where Feldera is the only writer and nothing else compacts the table. See
    /// "Compaction is required" in the Delta output connector documentation.
    ///
    /// Default: `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auto_compact: bool,

    /// Storage options for configuring backend object store.
    ///
    /// For specific options available for different storage backends, see:
    /// * [Azure options](https://docs.rs/object_store/latest/object_store/azure/enum.AzureConfigKey.html)
    /// * [Amazon S3 options](https://docs.rs/object_store/latest/object_store/aws/enum.AmazonS3ConfigKey.html)
    /// * [Google Cloud Storage options](https://docs.rs/object_store/latest/object_store/gcp/enum.GoogleConfigKey.html)
    #[serde(flatten)]
    pub object_store_config: HashMap<String, String>,
}

impl DeltaTableWriterConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.uri.starts_with(DELTA_SHARING_URI_PREFIX) {
            return Err(format!(
                "a '{DELTA_SHARING_URI_PREFIX}' table is read-only: \
                 the Delta Sharing protocol has no write operations"
            ));
        }
        if self.threads.is_some_and(|t| t == 0) {
            return Err("threads must be greater than 0".to_string());
        }
        if let Some(duration) = &self.log_retention_duration {
            validate_delta_interval(duration)
                .map_err(|e| format!("invalid 'log_retention_duration' value '{duration}': {e}"))?;
        }
        if self.max_concurrent_probes == 0 {
            return Err("max_concurrent_probes must be greater than 0".to_string());
        }
        if self.lookup_chunk_size.is_zero() {
            return Err("lookup_chunk_size must be greater than 0".to_string());
        }
        if self.auto_compact && self.update_mode != DeltaTableUpdateMode::Merge {
            return Err("auto_compact only applies to 'update_mode: merge', which \
                 is the only mode that supersedes rows and therefore the only one that \
                 needs compacting"
                .to_string());
        }
        if self.lookup_chunk_size > MAX_LOOKUP_CHUNK_BYTES as u64 {
            return Err(format!(
                "lookup_chunk_size is {} but must be at most {MAX_LOOKUP_CHUNK_BYTES} bytes \
                 ({} MiB): the connector locates rows in chunks addressed by 32-bit offsets. \
                 A larger budget does not speed the lookup up; lower the value.",
                self.lookup_chunk_size,
                MAX_LOOKUP_CHUNK_BYTES >> 20,
            ));
        }
        Ok(())
    }

    /// `true` if the connector keeps the target table in sync with the view rather than
    /// appending a change log.
    pub fn is_merge(&self) -> bool {
        self.update_mode == DeltaTableUpdateMode::Merge
    }
}

/// Validate a Delta Lake interval string (e.g. `"interval 30 days"`).
///
/// Mirrors the grammar accepted by delta-rs (`crates/core/src/table/config.rs::parse_interval`):
/// the keyword `interval` must be lowercase, the number must be a non-negative integer, and the
/// unit must come from delta-rs's closed list.  We replicate the grammar here so misconfigured
/// values fail fast at config-load time with a clear error message rather than being silently
/// dropped by delta-rs at runtime (delta-rs stores the string opaquely at table-create time and
/// only parses it for the log-cleanup hook, where unparseable values fall back to the default).
fn validate_delta_interval(value: &str) -> Result<(), String> {
    let mut tokens = value.split_whitespace();
    if tokens.next() != Some("interval") {
        return Err(
            "expected the value to start with lowercase \"interval\" (e.g. \"interval 30 days\")"
                .to_string(),
        );
    }
    let number_token = tokens
        .next()
        .ok_or_else(|| "expected a number after \"interval\"".to_string())?;
    let unit = tokens
        .next()
        .ok_or_else(|| "expected a unit (e.g. \"days\") after the number".to_string())?;
    if tokens.next().is_some() {
        return Err("unexpected trailing tokens".to_string());
    }
    let number: i64 = number_token
        .parse()
        .map_err(|e| format!("cannot parse '{number_token}' as integer: {e}"))?;
    if number < 0 {
        return Err("interval cannot be negative".to_string());
    }
    match unit {
        "nanosecond" | "nanoseconds" | "microsecond" | "microseconds" | "millisecond"
        | "milliseconds" | "second" | "seconds" | "minute" | "minutes" | "hour" | "hours"
        | "day" | "days" | "week" | "weeks" => Ok(()),
        other => Err(format!(
            "unknown unit '{other}'; expected one of nanosecond[s], microsecond[s], \
             millisecond[s], second[s], minute[s], hour[s], day[s], week[s]"
        )),
    }
}

/// Delta table read mode.
///
/// * `snapshot` - read a snapshot of the table and stop.
///
/// * `follow` - continuously ingest changes to the table, starting from a specified version
///   or timestamp.
///
/// * `snapshot_and_follow` - read a snapshot of the table before switching to continuous ingestion
///   mode.
///
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub enum DeltaTableIngestMode {
    /// Read a snapshot of the table and stop.
    #[serde(rename = "snapshot")]
    Snapshot,

    /// Follow the changelog of the table, only ingesting changes (new and deleted rows).
    #[serde(rename = "follow")]
    Follow,

    /// Take a snapshot of the table before switching to the `follow` mode.
    #[serde(rename = "snapshot_and_follow")]
    SnapshotAndFollow,

    /// Change-Data-Capture (CDC) mode.
    ///
    /// The table behaves as an append-only log where every row represents an insert
    /// or delete action.  The order of actions is determined by the `cdc_order_by`
    /// property, and the type of each action is determined by the `cdc_delete_filter`
    /// property.
    ///
    /// In this mode, the connector does not read the initial snapshot of the table
    /// and follows the transaction log starting from the version of the table
    /// specified by the `version` or `datetime` property.
    ///
    /// Note: this mode reads a change log the *user* encoded as table rows.  To read
    /// the change log Delta Lake itself maintains, see the `change_feed` property.
    #[serde(rename = "cdc")]
    Cdc,
}

impl Display for DeltaTableIngestMode {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), std::fmt::Error> {
        match self {
            DeltaTableIngestMode::Snapshot => write!(f, "snapshot"),
            DeltaTableIngestMode::Follow => write!(f, "follow"),
            DeltaTableIngestMode::SnapshotAndFollow => write!(f, "snapshot_and_follow"),
            DeltaTableIngestMode::Cdc => write!(f, "cdc"),
        }
    }
}

/// Whether the connector reads a Delta table's
/// [Change Data Feed](https://docs.delta.io/latest/delta-change-data-feed.html).
///
/// A table with the `delta.enableChangeDataFeed` property records the rows an
/// `UPDATE`, `DELETE`, or `MERGE` changed, in a `_change_data` directory. The connector
/// can read this data in the `follow` and `snapshot_and_follow` mode, which allows
/// it to ingest the changes to the table more efficiently than by reconstructing
/// them the data files a commit added and removed. For a
/// commit that rewrites whole files, the difference is between reading the changed
/// rows and reading every file those rows lived in.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Deserialize, Serialize, ToSchema, Default)]
pub enum DeltaTableChangeFeed {
    /// Read change data when a commit records it; otherwise read the commit's file
    /// actions.
    #[serde(rename = "auto")]
    Auto,

    /// Like `auto`, but fail at startup unless the table has
    /// `delta.enableChangeDataFeed` set.
    ///
    /// Use this when the connector is provisioned for the cost of reading changed
    /// rows rather than rewritten files: without the property the connector still
    /// works, but reads as much as `off` does.
    #[serde(rename = "require")]
    Require,

    /// Never read change data; reconstruct every change from the files a commit
    /// added and removed.
    ///
    /// The default, until reading the change feed is supported end to end.
    #[default]
    #[serde(rename = "off")]
    Off,
}

impl Display for DeltaTableChangeFeed {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), std::fmt::Error> {
        match self {
            DeltaTableChangeFeed::Auto => write!(f, "auto"),
            DeltaTableChangeFeed::Require => write!(f, "require"),
            DeltaTableChangeFeed::Off => write!(f, "off"),
        }
    }
}

/// Environment override for the default [`DeltaTableChangeFeed`].
///
/// Undocumented and temporary; see [`DeltaTableReaderConfig::change_feed`].
/// Named `DELTA_*` like the connector's other overrides, and deliberately not
/// `FELDERA_*`, which pipelines may not set (see `ENV_VAR_PREFIX_BLOCKLIST`).
const CHANGE_FEED_ENV: &str = "DELTA_CHANGE_FEED";

/// The mode [`CHANGE_FEED_ENV`] names, or `off` if it names none.
///
/// Kept apart from the lookup so it can be tested without writing to the
/// process environment, which races every other thread reading it.
fn parse_change_feed(value: &str) -> DeltaTableChangeFeed {
    match value.trim().to_ascii_lowercase().as_str() {
        "auto" => DeltaTableChangeFeed::Auto,
        "require" => DeltaTableChangeFeed::Require,
        "off" => DeltaTableChangeFeed::Off,
        _ => {
            log::warn!("ignoring {CHANGE_FEED_ENV}={value:?}: expected 'auto', 'require' or 'off'");
            DeltaTableChangeFeed::Off
        }
    }
}

fn default_change_feed() -> DeltaTableChangeFeed {
    std::env::var(CHANGE_FEED_ENV)
        .map(|value| parse_change_feed(&value))
        .unwrap_or_default()
}

/// The number of CPU cores, at most 16. Each parsing task holds a record batch.
fn default_num_parsers() -> u32 {
    std::thread::available_parallelism().map_or(4, |n| n.get().min(16) as u32)
}

/// Delta table transaction mode.
///
/// Determines how the connector breaks up its input into transactions.
///
/// * `none` - the connector does not break up its input into transactions.
/// * `snapshot` - ingest the initial snapshot of the table in one or several transactions. If the connector is
///   configured in the `snapshot_and_follow` mode, it will ingest the transaction log of the table without transactions.
/// * `catchup` - batch the initial snapshot and transaction-log catch-up into Feldera transactions (see below).
/// * `always` - all updates generated by the connector are broken up into transactions, both during the initial snapshot
///   and when following the transaction log.
/// * `manual` - the connector reads nothing until the client names a target table version with the
///   `set_target_version` connector command, and then ingests everything up to that version in one
///   transaction (see below).
///
/// # How table snapshot is ingested using transactions
///
/// If the connector is configured in the `snapshot` or `snapshot_and_follow` mode, and its
/// `transaction_mode` is set to `snapshot`, `catchup`, or `always`, it will ingest the snapshot of the
/// table in one or several transactions. The exact behavior depends on the value of the `timestamp_column` option.
/// If `timestamp_column` is not set, `catchup` and `always` ingest the snapshot in one Feldera transaction; `snapshot`
/// mode uses the same one-transaction behavior when `timestamp_column` is not set.
///
/// If `timestamp_column` is set, the connector will ingest the snapshot of the table in a series of batches, one for
/// each timestamp range of width equal to the `LATENESS` attribute of the `timestamp_column`. Each range will be
/// ingested in a separate transaction.
///
/// See `timestamp_column` documentation for more details.
///
/// # How transaction log is ingested using transactions
///
/// If the connector follows the transaction log (`follow`, `snapshot_and_follow`, or `cdc`
/// mode), and its `transaction_mode` is set to `catchup`, it ingests the
/// transaction log in batches. When it starts a
/// Feldera transaction, it reads the latest available version of the Delta table (capped by `end_version` if set) and
/// ingests all log entries up to and including that version in a single Feldera transaction before committing. It then
/// repeats for subsequent versions as they appear in the log.
///
/// The `catchup` mode offers the most efficient way for the connector to process the entire contents
/// of the table during backfill and keep up with table changes in steady state.
///
/// If `transaction_mode` is set to `always`, the connector ingests the transaction log in a series of transactions,
/// generating exactly one Feldera transaction for each entry in the table's transaction log. Feldera transaction
/// boundaries then match the transaction boundaries of the Delta Lake table: as long as the table keeps changing, each log
/// entry initiates a new Feldera transaction. Use `always` when that one-to-one alignment is required.
///
/// # How the client drives transactions in the `manual` mode
///
/// If `transaction_mode` is set to `manual`, the connector waits for the client to send it the
/// `set_target_version` command, which names a version of the table:
///
/// * In the `snapshot` and `snapshot_and_follow` modes, the first target makes the connector ingest
///   the snapshot of the table at that version in one transaction. The `version`, `datetime`, and
///   `end_version` options are not valid, because the first target names the version of the snapshot.
/// * In the `follow` and `cdc` modes, the `version` and `datetime` options set the version that the
///   connector starts after, as in the other transaction modes.
/// * Each later target makes the connector ingest all log entries after the previous target, up to
///   and including the new one, in one transaction.
///
/// The connector joins a transaction before the command returns. A client that needs several
/// tables to advance atomically starts a transaction, sends the command to each connector, and
/// commits the transaction: the transaction commits when every connector has ingested its target.
///
/// The `timestamp_column` and `end_version` options are not valid in the `manual` mode.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema, Default)]
pub enum DeltaTableTransactionMode {
    #[serde(rename = "none")]
    None,
    #[serde(rename = "snapshot")]
    Snapshot,
    #[default]
    #[serde(rename = "always")]
    Always,
    #[serde(rename = "catchup")]
    Catchup,
    #[serde(rename = "manual")]
    Manual,
}

/// Delta table input connector configuration.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct DeltaTableReaderConfig {
    /// Table URI.
    ///
    /// Example: "s3://feldera-fraud-detection-data/demographics_train"
    pub uri: String,

    /// Table read mode.
    pub mode: DeltaTableIngestMode,

    /// Transaction mode.
    ///
    /// Determines how the connector breaks up its input into transactions.
    ///
    /// See [`DeltaTableTransactionMode`]. When omitted in JSON config, defaults to
    /// [`DeltaTableTransactionMode::Always`].
    #[serde(default)]
    pub transaction_mode: DeltaTableTransactionMode,

    /// Table column that serves as an event timestamp.
    ///
    /// When this option is specified, and `mode` takes an initial snapshot (`snapshot`
    /// or `snapshot_and_follow`),
    /// table rows are ingested in the timestamp order, respecting the
    /// [`LATENESS`](https://docs.feldera.com/sql/streaming#lateness-expressions)
    /// property of the column: each ingested row has a timestamp no more than `LATENESS`
    /// time units earlier than the most recent timestamp of any previously ingested row.
    /// The ingestion is performed by partitioning the table into timestamp ranges of width
    /// `LATENESS`. Each range is processed sequentially, in increasing timestamp order.
    ///
    /// # Example
    ///
    /// Consider a table with timestamp column of type `TIMESTAMP` and lateness attribute
    /// `INTERVAL 1 DAY`. Assuming that the oldest timestamp in the table is
    /// `2024-01-01T00:00:00``, the connector will fetch all records with timestamps
    /// from `2024-01-01`, then all records for `2024-01-02`, `2024-01-03`, etc., until all records
    /// in the table have been ingested.
    ///
    /// # Requirements
    ///
    /// * The timestamp column must be of a supported type: integer, `DATE`, or `TIMESTAMP`.
    /// * The timestamp column must be declared with non-zero `LATENESS`.
    /// * For efficient ingest, the table must be optimized for timestamp-based
    ///   queries using partitioning, Z-ordering, or liquid clustering.
    pub timestamp_column: Option<String>,

    /// Optional row filter.
    ///
    /// When specified, only rows that satisfy the filter condition are read from the delta table.
    /// The condition must be a valid SQL Boolean expression that can be used in
    /// the `where` clause of the `select * from my_table where ...` query.
    pub filter: Option<String>,

    /// Don't read unused columns from the Delta table.
    ///
    /// When set to `true`, this option instructs the connector to avoid reading
    /// columns from the Delta table that are not used in any view definitions.
    /// To be skipped, the columns must be either nullable or have default
    /// values. This can improve ingestion performance, especially for wide
    /// tables.
    ///
    /// Note: The simplest way to exclude unused columns is to omit them from the Feldera SQL table
    /// declaration. The connector reads an undeclared column only when its own configuration names
    /// it in `filter`, `snapshot_filter`, `cdc_order_by`, or `cdc_delete_filter`.
    /// Additionally, the SQL compiler emits warnings for declared but unused columns—use these as
    /// a guide to optimize your schema.
    #[serde(default)]
    pub skip_unused_columns: bool,

    /// Optional snapshot filter.
    ///
    /// This option is only valid in a mode that takes an initial snapshot: `snapshot`
    /// or `snapshot_and_follow`.
    ///
    /// When specified, only rows that satisfy the filter condition are included in the
    /// snapshot.  The condition must be a valid SQL Boolean expression that can be used in
    /// the `where` clause of the `select * from snapshot where ...` query.
    ///
    /// Unlike the `filter` option, which applies to all records retrieved from the table, this
    /// filter only applies to rows in the initial snapshot of the table.
    /// For instance, it can be used to specify the range of event times to include in the snapshot,
    /// e.g.: `ts BETWEEN TIMESTAMP '2005-01-01 00:00:00' AND TIMESTAMP '2010-12-31 23:59:59'`.
    ///
    /// This option can be used together with the `filter` option. During the initial snapshot,
    /// only rows that satisfy both `filter` and `snapshot_filter` are retrieved from the Delta table.
    /// When subsequently following changes in the the transaction log (`mode = snapshot_and_follow`),
    /// all rows that meet the `filter` condition are ingested, regardless of `snapshot_filter`.
    pub snapshot_filter: Option<String>,

    /// Optional table version.
    ///
    /// When this option is set, the connector finds and opens the specified version of the table.
    /// In the snapshot-taking modes it retrieves the snapshot of this version of the table.
    /// In the log-following modes (`follow`, `snapshot_and_follow`, `cdc`) it follows
    /// transaction log records **after** this version.
    ///
    /// Note: at most one of `version` and `datetime` options can be specified.
    /// When neither of the two options is specified, the latest committed version of the table
    /// is used.
    #[serde(alias = "start_version")]
    pub version: Option<i64>,

    /// Optional timestamp for the snapshot in the ISO-8601/RFC-3339 format, e.g.,
    /// "2024-12-09T16:09:53+00:00".
    ///
    /// When this option is set, the connector finds and opens the version of the table as of the
    /// specified point in time (based on the server time recorded in the transaction log, not the
    /// event time encoded in the data).  In the snapshot-taking modes it retrieves the snapshot
    /// of this version of the table.  In the log-following modes (`follow`,
    /// `snapshot_and_follow`, `cdc`) it follows transaction log records **after** this version.
    ///
    /// Note: at most one of `version` and `datetime` options can be specified.
    /// When neither of the two options is specified, the latest committed version of the table
    /// is used.
    #[serde(alias = "start_datetime")]
    pub datetime: Option<String>,

    /// Optional final table version.
    ///
    /// Valid only when the connector follows the transaction log: `follow`,
    /// `snapshot_and_follow`, or `cdc` mode.
    ///
    /// When set, the connector will stop scanning the table’s transaction log after reaching this version or any greater version.
    /// This bound is inclusive: if the specified version appears in the log, it will be processed before signaling end-of-input.
    pub end_version: Option<i64>,

    /// How the connector reads changes: from the table's Change Data Feed, or from
    /// the data files each commit added and removed.
    ///
    /// Valid only in the `follow` and `snapshot_and_follow` modes. See
    /// [`DeltaTableChangeFeed`]. Defaults to `off`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_feed: Option<DeltaTableChangeFeed>,

    /// A predicate that determines whether the record represents a deletion.
    ///
    /// This setting is only valid in the `cdc` mode. It specifies a predicate applied to
    /// each row in the Delta table to determine whether the row represents a deletion event.
    /// Its value must be a valid Boolean SQL expression that can be used in a query of the
    /// form `SELECT * from <table> WHERE <cdc_delete_filter>`.
    pub cdc_delete_filter: Option<String>,

    /// An expression that determines the ordering of updates in the Delta table.
    ///
    /// This setting is only valid in the `cdc` mode. It specifies a predicate applied to
    /// each row in the Delta table to determine the order in which updates in the table should
    /// be applied. Its value must be a valid SQL expression that can be used in a query of the
    /// form `SELECT * from <table> ORDER BY <cdc_order_by>`.
    pub cdc_order_by: Option<String>,

    /// The number of record batches the connector parses at the same time. Parsing runs on a
    /// pool with one thread per CPU core, which all connectors share, so a larger value only
    /// helps while the pool has idle threads. Each batch in flight holds memory.
    /// All connectors together keep at most two batches per CPU core in flight.
    /// The default is the number of CPU cores available to the pipeline, at most 16.
    #[serde(default)]
    pub num_parsers: Option<u32>,

    /// Maximum number of concurrent object store reads performed by all Delta Lake connectors.
    ///
    /// This setting is used to limit the number of concurrent reads of the object store in a
    /// pipeline with a large number of Delta Lake connectors. When multiple connectors are simultaneously
    /// reading from the object store, this can lead to transport timeouts.
    ///
    /// When enabled, this setting limits the number of concurrent reads across all connectors.
    /// This is a global setting that affects all Delta Lake connectors, and not just the connector
    /// where it is specified. It should therefore be used at most once in a pipeline.  If multiple
    /// connectors specify this setting, they must all use the same value.
    ///
    /// The default value is 6.
    pub max_concurrent_readers: Option<u32>,

    /// Maximum number of rows the connector decodes into one Arrow batch.
    ///
    /// A batch is the unit the connector decodes a Parquet file into, and its
    /// memory cost is this many rows of every column it reads. The connector
    /// already lowers the batch size on its own when the Delta log says the
    /// rows are wide; set this to pin a value, for instance when the log
    /// carries no row counts and so cannot be measured.
    ///
    /// Lower values reduce the memory a read holds at the cost of throughput.
    /// The default is 8192.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<u64>,

    /// Number of data files the connector decodes concurrently.
    ///
    /// Reading more files at a time is faster and holds more decoded data in
    /// memory at once. Unlike `max_concurrent_readers`, which caps concurrent
    /// object store reads across every Delta Lake connector in the pipeline,
    /// this applies to one connector and governs the parallelism of a single
    /// read.
    ///
    /// Defaults to the pipeline's `io_workers`, or to the workers on each host
    /// when `io_workers` is not set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_parallelism: Option<u64>,

    /// Minimum total size of the data files, such as `"1Gi"`, that the
    /// connector reads between two resume points of the initial snapshot.
    /// The size is that of the files in storage, not of the rows in memory.
    ///
    /// When `timestamp_column` and `distributed` are not set, the connector
    /// reads the snapshot in groups of data files, and records the position
    /// after each group. With `transaction_mode` `none`, a pipeline that
    /// restarts from a checkpoint continues from that position, not from the
    /// start. In another transaction mode, the connector uses groups only if
    /// the pipeline can resume an open transaction after a restart, and then
    /// all the groups read into one transaction. Otherwise, it reads the
    /// snapshot in one query. A group holds at least `scan_parallelism` files,
    /// so that the files of one group are read in parallel. A snapshot has at
    /// most 1,000 groups, so a group of a large table can be larger than this
    /// size. When all the files fit in one group, the connector reads the
    /// snapshot in one query. Default: `"10Gi"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub snapshot_chunk_size: Option<ConfigSize>,

    /// Enable verbose logging.
    ///
    /// Supported values:
    /// * 0 - no verbose logging
    /// * 1 - log all Delta log entries in the log-following modes: the table
    ///   version and the number of actions at INFO level, and the start of
    ///   each action at DEBUG level. An action names a data file and holds
    ///   its statistics, which are data of the table.
    /// * >1 - reserved for future use
    #[serde(default)]
    pub verbose: u32,

    /// Maximum number of retries for failed object store operations.
    ///
    /// Controls how many times the connector retries high-level storage operations,
    /// such as reading a Delta log entry or a Parquet file.
    ///
    /// This is in addition to lower-level retries (e.g., individual S3 operation retries governed
    /// by storage options like `retry_timeout`). If those retries are exhausted
    /// or the failure is otherwise unrecoverable at the storage layer, the
    /// connector retries the entire operation.
    ///
    /// Defaults to unlimited retries. Set to 0 to disable retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<u32>,

    /// URL of the Delta Sharing server.
    ///
    /// Required when `uri` has the form
    /// `delta-sharing://<share>.<schema>.<table>`, and not valid otherwise.
    /// This is the `endpoint` field of a sharing profile file. The URL must
    /// start with `https://`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_sharing_endpoint: Option<String>,

    /// Bearer token for the Delta Sharing server.
    ///
    /// The connector sends this token with each request to the server and
    /// cannot renew it. Set exactly one of `delta_sharing_bearer_token`,
    /// `delta_sharing_token_file`, and `delta_sharing_token_endpoint`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_sharing_bearer_token: Option<String>,

    /// Path of a file that contains an OIDC token for the Delta Sharing
    /// server, for example a projected Kubernetes service account token.
    ///
    /// The connector reads the file again before each request to the server,
    /// and sends its contents as the bearer token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_sharing_token_file: Option<String>,

    /// URL of the OAuth token endpoint that issues access tokens for the
    /// Delta Sharing server.
    ///
    /// The connector authenticates to this endpoint with the client
    /// certificate in `delta_sharing_client_pem` (OAuth client credentials
    /// with mutual TLS, RFC 8705), and sends the access token to the Delta
    /// Sharing server as the bearer token. Requires `delta_sharing_client_id`,
    /// `delta_sharing_client_pem`, and `delta_sharing_client_key`. The URL
    /// must start with `https://`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_sharing_token_endpoint: Option<String>,

    /// OAuth client ID that the connector sends to
    /// `delta_sharing_token_endpoint`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_sharing_client_id: Option<String>,

    /// Client certificate in PEM format, followed by its intermediate
    /// certificates, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_sharing_client_pem: Option<String>,

    /// Private key of the client certificate in PEM format, not encrypted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_sharing_client_key: Option<String>,

    /// Storage options for configuring backend object store.
    ///
    /// For specific options available for different storage backends, see:
    /// * [Azure options](https://docs.rs/object_store/latest/object_store/azure/enum.AzureConfigKey.html)
    /// * [Amazon S3 options](https://docs.rs/object_store/latest/object_store/aws/enum.AmazonS3ConfigKey.html)
    /// * [Google Cloud Storage options](https://docs.rs/object_store/latest/object_store/gcp/enum.GoogleConfigKey.html)
    #[serde(flatten)]
    pub object_store_config: HashMap<String, String>,
}

/// The URI scheme of a table on a Delta Sharing server.
pub const DELTA_SHARING_URI_PREFIX: &str = "delta-sharing://";

/// The name of the property that holds the path of the token file.
pub const DELTA_SHARING_TOKEN_FILE: &str = "delta_sharing_token_file";

/// A table on a Delta Sharing server and the way to authenticate to that
/// server, as [`DeltaTableReaderConfig::delta_sharing`] reads them from the
/// connector configuration.
#[derive(Clone, Eq, PartialEq)]
pub struct DeltaSharingConfig {
    /// URL of the Delta Sharing server.
    pub endpoint: url::Url,
    pub share: String,
    pub schema: String,
    pub table: String,
    pub auth: DeltaSharingAuth,
}

impl std::fmt::Debug for DeltaSharingConfig {
    /// Formats the settings with the endpoint URL without its credentials.
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaSharingConfig")
            .field("endpoint", &url_without_credentials(self.endpoint.as_str()))
            .field("share", &self.share)
            .field("schema", &self.schema)
            .field("table", &self.table)
            .field("auth", &self.auth)
            .finish()
    }
}

/// The credential that a connector presents to a Delta Sharing server.
#[derive(Clone, Eq, PartialEq)]
pub enum DeltaSharingAuth {
    /// A fixed bearer token.
    BearerToken(String),
    /// A file whose contents are the bearer token.
    TokenFile(String),
    /// An access token from an OAuth token endpoint, to which the client
    /// certificate is the credential (RFC 8705).
    ClientCertificate {
        token_endpoint: url::Url,
        client_id: String,
        /// Certificate chain in PEM format, leaf first.
        client_pem: String,
        /// Private key in PEM format.
        client_key: String,
    },
}

impl std::fmt::Debug for DeltaSharingAuth {
    /// Formats the method without the token, the private key, or the
    /// credentials of the token endpoint URL.
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BearerToken(_) => f.write_str("BearerToken"),
            Self::TokenFile(path) => write!(f, "TokenFile({path:?})"),
            Self::ClientCertificate {
                token_endpoint,
                client_id,
                ..
            } => write!(
                f,
                "ClientCertificate {{ token_endpoint: {:?}, client_id: {client_id:?} }}",
                url_without_credentials(token_endpoint.as_str())
            ),
        }
    }
}

/// Parses `value` as the `https://` URL of the property `name`.
fn parse_https_url(name: &str, value: &str) -> Result<url::Url, String> {
    let url = url::Url::parse(value).map_err(|e| format!("invalid '{name}' URL: {e}"))?;
    if url.scheme() != "https" {
        return Err(format!("'{name}' must be an 'https://' URL"));
    }
    Ok(url)
}

impl DeltaTableReaderConfig {
    /// `true` if `uri` names a table on a Delta Sharing server.
    pub fn is_delta_sharing(&self) -> bool {
        self.uri.starts_with(DELTA_SHARING_URI_PREFIX)
    }

    /// Reads the Delta Sharing settings of the connector.
    ///
    /// # Returns
    ///
    /// `Ok(None)` if `uri` does not name a table on a Delta Sharing server,
    /// and an error message if the settings are incomplete or contradict
    /// each other.
    pub fn delta_sharing(&self) -> Result<Option<DeltaSharingConfig>, String> {
        let properties = [
            ("delta_sharing_endpoint", &self.delta_sharing_endpoint),
            (
                "delta_sharing_bearer_token",
                &self.delta_sharing_bearer_token,
            ),
            ("delta_sharing_token_file", &self.delta_sharing_token_file),
            (
                "delta_sharing_token_endpoint",
                &self.delta_sharing_token_endpoint,
            ),
            ("delta_sharing_client_id", &self.delta_sharing_client_id),
            ("delta_sharing_client_pem", &self.delta_sharing_client_pem),
            ("delta_sharing_client_key", &self.delta_sharing_client_key),
        ];

        let Some(name) = self.uri.strip_prefix(DELTA_SHARING_URI_PREFIX) else {
            return match properties.iter().find(|(_, value)| value.is_some()) {
                Some((property, _)) => Err(format!(
                    "'{property}' is valid only when 'uri' has the form \
                     '{DELTA_SHARING_URI_PREFIX}<share>.<schema>.<table>'"
                )),
                None => Ok(None),
            };
        };

        // The last two parts are the schema and the table, so only the share
        // name can contain periods.
        let mut parts = name.rsplitn(3, '.');
        let (table, schema, share) = match (parts.next(), parts.next(), parts.next()) {
            (Some(table), Some(schema), Some(share))
                if !table.is_empty() && !schema.is_empty() && !share.is_empty() =>
            {
                (table, schema, share)
            }
            _ => {
                return Err(format!(
                    "invalid Delta Sharing table URI '{}': expected \
                     '{DELTA_SHARING_URI_PREFIX}<share>.<schema>.<table>'",
                    self.uri
                ));
            }
        };

        let endpoint = self.delta_sharing_endpoint.as_deref().ok_or_else(|| {
            format!("a '{DELTA_SHARING_URI_PREFIX}' table URI requires 'delta_sharing_endpoint'")
        })?;
        let endpoint = parse_https_url("delta_sharing_endpoint", endpoint)?;

        // The server supplies the storage credentials, so a configured one
        // would have no effect.
        let mut storage_credential = self
            .object_store_config
            .keys()
            .find(|key| {
                matches!(
                    key.to_ascii_lowercase().as_str(),
                    "aws_access_key_id" | "access_key_id"
                )
            })
            .cloned();
        super::object_store::visit_credentials(&self.object_store_config, &mut |key, _| {
            storage_credential.get_or_insert_with(|| key.to_string());
        });
        if let Some(key) = storage_credential {
            return Err(format!(
                "'{key}' is not valid with a '{DELTA_SHARING_URI_PREFIX}' table URI: \
                 the Delta Sharing server supplies the storage credentials"
            ));
        }

        let client_certificate = [
            ("delta_sharing_client_id", &self.delta_sharing_client_id),
            ("delta_sharing_client_pem", &self.delta_sharing_client_pem),
            ("delta_sharing_client_key", &self.delta_sharing_client_key),
        ];

        let auth = match (
            &self.delta_sharing_bearer_token,
            &self.delta_sharing_token_file,
            &self.delta_sharing_token_endpoint,
        ) {
            (Some(token), None, None) => DeltaSharingAuth::BearerToken(token.clone()),
            (None, Some(path), None) => DeltaSharingAuth::TokenFile(path.clone()),
            (None, None, Some(token_endpoint)) => {
                let [client_id, client_pem, client_key] =
                    client_certificate.map(|(name, value)| {
                        value.clone().ok_or_else(|| {
                            format!("'delta_sharing_token_endpoint' requires '{name}'")
                        })
                    });
                DeltaSharingAuth::ClientCertificate {
                    token_endpoint: parse_https_url(
                        "delta_sharing_token_endpoint",
                        token_endpoint,
                    )?,
                    client_id: client_id?,
                    client_pem: client_pem?,
                    client_key: client_key?,
                }
            }
            (None, None, None) => {
                return Err(format!(
                    "a '{DELTA_SHARING_URI_PREFIX}' table URI requires one of \
                     'delta_sharing_bearer_token', 'delta_sharing_token_file', and \
                     'delta_sharing_token_endpoint'"
                ));
            }
            _ => {
                return Err("set only one of 'delta_sharing_bearer_token', \
                     'delta_sharing_token_file', and 'delta_sharing_token_endpoint'"
                    .to_string());
            }
        };

        if self.delta_sharing_token_endpoint.is_none()
            && let Some((name, _)) = client_certificate.iter().find(|(_, value)| value.is_some())
        {
            return Err(format!("'{name}' requires 'delta_sharing_token_endpoint'"));
        }

        Ok(Some(DeltaSharingConfig {
            endpoint,
            share: share.to_string(),
            schema: schema.to_string(),
            table: table.to_string(),
            auth,
        }))
    }
}

impl DeltaTableReaderConfig {
    pub fn max_retries(&self) -> u32 {
        self.max_retries.unwrap_or(u32::MAX)
    }

    /// The number of record batches to parse at the same time.
    ///
    /// The default depends on the host, so the pipeline computes it, not the
    /// service that stores the configuration.
    pub fn num_parsers(&self) -> u32 {
        self.num_parsers.unwrap_or_else(default_num_parsers)
    }
}

impl crate::sensitive::SensitiveValues for DeltaTableReaderConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        crate::sensitive::visit_url("uri", &self.uri, visit);
        super::object_store::visit_credentials(&self.object_store_config, visit);
        for (name, url) in [
            ("delta_sharing_endpoint", &self.delta_sharing_endpoint),
            (
                "delta_sharing_token_endpoint",
                &self.delta_sharing_token_endpoint,
            ),
        ] {
            if let Some(url) = url {
                crate::sensitive::visit_url(name, url, visit);
            }
        }
        if let Some(token) = &self.delta_sharing_bearer_token {
            visit("delta_sharing_bearer_token", token);
        }
        if let Some(key) = &self.delta_sharing_client_key {
            visit("delta_sharing_client_key", key);
        }
    }
}

impl crate::sensitive::SensitiveValues for DeltaTableWriterConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        crate::sensitive::visit_url("uri", &self.uri, visit);
        super::object_store::visit_credentials(&self.object_store_config, visit);
    }
}

#[cfg(test)]
mod change_feed_default_tests {
    use super::*;

    /// Built by deserializing, so the test exercises the same path a pipeline
    /// config takes, including the field's `serde(default)`.
    fn config(change_feed: Option<&str>) -> DeltaTableReaderConfig {
        let feed = change_feed
            .map(|v| format!(r#","change_feed":"{v}""#))
            .unwrap_or_default();
        serde_json::from_str(&format!(r#"{{"uri":"memory://","mode":"follow"{feed}}}"#)).unwrap()
    }

    /// Reading the change feed is off unless something asks for it.
    ///
    /// Serde and the accessor must agree, or a config that omits the field
    /// would behave differently from one that spells out the default.
    #[test]
    fn default_is_off() {
        assert_eq!(DeltaTableChangeFeed::default(), DeltaTableChangeFeed::Off);
        assert_eq!(config(Some("off")).change_feed(), DeltaTableChangeFeed::Off);
        assert!(!config(Some("off")).reads_change_feed());
    }

    /// What `DELTA_CHANGE_FEED` means, tested on the parser rather than through
    /// the variable itself: writing to the process environment races every
    /// other thread reading it, and the 120 other tests in this binary share
    /// that environment.
    #[test]
    fn env_value_selects_the_mode() {
        for (value, expected) in [
            ("auto", DeltaTableChangeFeed::Auto),
            ("require", DeltaTableChangeFeed::Require),
            ("off", DeltaTableChangeFeed::Off),
            ("  AUTO  ", DeltaTableChangeFeed::Auto),
            // Not a user-facing knob, so a typo warns and falls back rather
            // than failing the connector.
            ("sometimes", DeltaTableChangeFeed::Off),
            ("", DeltaTableChangeFeed::Off),
        ] {
            assert_eq!(parse_change_feed(value), expected, "for {value:?}");
        }
    }

    /// A configured value is returned as it stands, so the override can only
    /// set the default, never replace an explicit choice.
    #[test]
    fn configured_value_is_not_defaulted() {
        for (configured, expected) in [
            ("auto", DeltaTableChangeFeed::Auto),
            ("require", DeltaTableChangeFeed::Require),
            ("off", DeltaTableChangeFeed::Off),
        ] {
            let config = config(Some(configured));
            assert_eq!(config.change_feed, Some(expected));
            assert_eq!(config.change_feed(), expected);
        }
    }
}

#[cfg(test)]
#[test]
fn test_delta_reader_config_serde() {
    let config_str = r#"{
            "uri": "protocol:/path/to/somewhere",
            "datetime": "2010-12-31 00:00:00Z",
            "snapshot_filter": "ts BETWEEN '2005-01-01 00:00:00' AND '2010-12-31 23:59:59'",
            "timestamp_column": "ts",
            "customoption1": "val1",
            "customoption2": "val2",
            "mode": "follow",
            "cdc_delete_filter": null,
            "cdc_order_by": null
        }"#;

    let config = serde_json::from_str::<DeltaTableReaderConfig>(config_str).unwrap();

    let serialized_config = serde_json::to_string(&config).unwrap();
    // An unset `num_parsers` stays unset: the pipeline computes the default.
    let expected = r#"{"uri":"protocol:/path/to/somewhere","mode":"follow","transaction_mode":"always","timestamp_column":"ts","filter":null,"skip_unused_columns":false,"snapshot_filter":"ts BETWEEN '2005-01-01 00:00:00' AND '2010-12-31 23:59:59'","version":null,"datetime":"2010-12-31 00:00:00Z","end_version":null,"cdc_delete_filter":null,"cdc_order_by":null,"num_parsers":null,"max_concurrent_readers":null,"customoption1":"val1","customoption2":"val2","verbose":0}"#;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&serialized_config).unwrap(),
        serde_json::from_str::<serde_json::Value>(expected).unwrap()
    );
    assert_eq!(config.num_parsers(), default_num_parsers());
}

/// Each `change_feed` setting round-trips through JSON and reports the right
/// `reads_change_feed` and `requires_change_feed`.
///
/// An unset field serializes back absent, so a manager that does not know the
/// field can round-trip a config through it.
#[cfg(test)]
#[test]
fn test_delta_change_feed_serde() {
    let config: DeltaTableReaderConfig =
        serde_json::from_str(r#"{"uri":"s3://bucket/t","mode":"snapshot_and_follow"}"#).unwrap();
    // Only what serde does with an absent field: the resolved default belongs
    // to `change_feed_default_tests`, which controls the environment it reads.
    assert_eq!(config.change_feed, None);
    assert!(
        !serde_json::to_string(&config)
            .unwrap()
            .contains("change_feed"),
        "an unset change_feed must not be serialized"
    );

    for (json, expected, reads, requires) in [
        ("auto", DeltaTableChangeFeed::Auto, true, false),
        ("require", DeltaTableChangeFeed::Require, true, true),
        ("off", DeltaTableChangeFeed::Off, false, false),
    ] {
        let config: DeltaTableReaderConfig = serde_json::from_str(&format!(
            r#"{{"uri":"s3://bucket/t","mode":"follow","change_feed":"{json}"}}"#
        ))
        .unwrap();
        assert_eq!(config.change_feed(), expected);
        assert_eq!(config.reads_change_feed(), reads);
        assert_eq!(config.requires_change_feed(), requires);
        assert_eq!(config.change_feed().to_string(), json);
    }
}

/// `mode = cdc` follows the table without reading its change feed.
///
/// `cdc` reads a change log the user encoded as table rows, and Delta's own
/// change data is a different answer to the same question, so the two modes do
/// not combine.
#[cfg(test)]
#[test]
fn test_delta_change_feed_excludes_cdc_mode() {
    let config: DeltaTableReaderConfig = serde_json::from_str(
        r#"{"uri":"s3://bucket/t","mode":"cdc","cdc_order_by":"ts","cdc_delete_filter":"op='d'","change_feed":"auto"}"#,
    )
    .unwrap();
    assert!(config.follow());
    assert!(!config.reads_change_feed());
}

#[cfg(test)]
#[test]
fn test_delta_transaction_mode_catchup_serde() {
    let config: DeltaTableReaderConfig = serde_json::from_str(
        r#"{"uri":"s3://bucket/t","mode":"follow","transaction_mode":"catchup"}"#,
    )
    .unwrap();
    assert_eq!(config.transaction_mode, DeltaTableTransactionMode::Catchup);
}

/// An omitted `transaction_mode` means `always`, and `none` stays selectable.
#[cfg(test)]
#[test]
fn test_delta_transaction_mode_default() {
    let config: DeltaTableReaderConfig =
        serde_json::from_str(r#"{"uri":"s3://bucket/t","mode":"snapshot_and_follow"}"#).unwrap();
    assert_eq!(config.transaction_mode, DeltaTableTransactionMode::Always);

    let config: DeltaTableReaderConfig = serde_json::from_str(
        r#"{"uri":"s3://bucket/t","mode":"snapshot_and_follow","transaction_mode":"none"}"#,
    )
    .unwrap();
    assert_eq!(config.transaction_mode, DeltaTableTransactionMode::None);
}

#[cfg(test)]
mod manual_transaction_mode_tests {
    use super::*;

    /// A reader config in `mode` with `transaction_mode: manual` and the settings in `extra`.
    fn config(mode: &str, extra: &str) -> DeltaTableReaderConfig {
        serde_json::from_str(&format!(
            r#"{{"uri":"memory://","mode":"{mode}","transaction_mode":"manual"{extra}}}"#
        ))
        .unwrap()
    }

    #[test]
    fn accepted_in_every_mode() {
        for mode in ["snapshot", "snapshot_and_follow", "follow", "cdc"] {
            let config = config(mode, "");
            assert_eq!(config.transaction_mode, DeltaTableTransactionMode::Manual);
            assert_eq!(config.validate(), Ok(()), "mode {mode}");
        }
    }

    /// The log-following modes without a snapshot start after `version` or `datetime`.
    #[test]
    fn start_position_is_valid_without_a_snapshot() {
        for mode in ["follow", "cdc"] {
            assert_eq!(config(mode, r#","version":3"#).validate(), Ok(()));
            assert_eq!(
                config(mode, r#","datetime":"2024-12-09T16:09:53+00:00""#).validate(),
                Ok(())
            );
        }
    }

    /// The first target names the version of the snapshot, so the config cannot.
    #[test]
    fn start_position_is_rejected_with_a_snapshot() {
        for mode in ["snapshot", "snapshot_and_follow"] {
            for extra in [
                r#","version":3"#,
                r#","start_version":3"#,
                r#","datetime":"2024-12-09T16:09:53+00:00""#,
            ] {
                let error = config(mode, extra).validate().unwrap_err();
                assert!(
                    error.contains("'version' and 'datetime' are not valid"),
                    "mode {mode}, settings {extra}: {error}"
                );
            }
        }
    }

    #[test]
    fn end_version_and_timestamp_column_are_rejected() {
        for mode in ["snapshot_and_follow", "follow", "cdc"] {
            let error = config(mode, r#","end_version":7"#).validate().unwrap_err();
            assert!(error.contains("'end_version' is not valid"), "{error}");
        }
        let error = config("snapshot", r#","timestamp_column":"ts""#)
            .validate()
            .unwrap_err();
        assert!(error.contains("'timestamp_column' is not valid"), "{error}");
    }

    /// The other transaction modes keep these settings.
    #[test]
    fn other_modes_are_not_restricted() {
        let config: DeltaTableReaderConfig = serde_json::from_str(
            r#"{"uri":"memory://","mode":"snapshot_and_follow","transaction_mode":"catchup","version":3,"end_version":7,"timestamp_column":"ts"}"#,
        )
        .unwrap();
        assert_eq!(config.validate(), Ok(()));
    }
}

#[cfg(test)]
#[test]
fn test_delta_table_ingest_mode_display() {
    assert_eq!(DeltaTableIngestMode::Snapshot.to_string(), "snapshot");
    assert_eq!(DeltaTableIngestMode::Follow.to_string(), "follow");
    assert_eq!(
        DeltaTableIngestMode::SnapshotAndFollow.to_string(),
        "snapshot_and_follow"
    );
    assert_eq!(DeltaTableIngestMode::Cdc.to_string(), "cdc");
}

#[cfg(test)]
mod read_tuning_tests {
    use super::*;

    fn config(extra: &str) -> DeltaTableReaderConfig {
        serde_json::from_str(&format!(r#"{{"uri":"memory://","mode":"follow"{extra}}}"#)).unwrap()
    }

    /// Both settings are optional, and absent means "let the connector decide":
    /// it derives the batch size from the Delta log and the scan parallelism
    /// from the pipeline's worker count.
    #[test]
    fn absent_by_default() {
        let config = config("");
        assert_eq!(config.batch_size, None);
        assert_eq!(config.scan_parallelism, None);
    }

    #[test]
    fn read_from_the_connector_config() {
        let config = config(r#","batch_size":512,"scan_parallelism":4"#);
        assert_eq!(config.batch_size, Some(512));
        assert_eq!(config.scan_parallelism, Some(4));
    }

    /// Zero is rejected at config time rather than reaching DataFusion, which
    /// would be asked for empty batches or no scan partitions.
    #[test]
    fn zero_is_rejected() {
        assert_eq!(
            config(r#","batch_size":0"#).validate(),
            Err("'batch_size' must be greater than 0".to_string())
        );
        assert_eq!(
            config(r#","scan_parallelism":0"#).validate(),
            Err("'scan_parallelism' must be greater than 0".to_string())
        );
    }

    /// A set value and an absent one both validate.
    #[test]
    fn positive_and_absent_settings_validate() {
        assert_eq!(config("").validate(), Ok(()));
        assert_eq!(
            config(r#","batch_size":512,"scan_parallelism":4"#).validate(),
            Ok(())
        );
    }

    /// An unset setting stays out of the serialized form, so a config that
    /// omits it round-trips unchanged through a manager that does not know it.
    #[test]
    fn absent_settings_are_not_serialized() {
        let serialized = serde_json::to_string(&config("")).unwrap();
        assert!(
            !serialized.contains("batch_size") && !serialized.contains("scan_parallelism"),
            "unset settings must not be serialized; got: {serialized}"
        );
        let serialized = serde_json::to_string(&config(r#","batch_size":512"#)).unwrap();
        assert!(
            serialized.contains(r#""batch_size":512"#),
            "a set value must survive serialization; got: {serialized}"
        );
    }
}

#[cfg(test)]
mod log_retention_tests {
    use super::*;

    fn make_config(log_retention: Option<&str>) -> DeltaTableWriterConfig {
        DeltaTableWriterConfig {
            uri: "memory://".to_string(),
            mode: DeltaTableWriteMode::default(),
            variant_encoding: DeltaVariantEncoding::default(),
            update_mode: DeltaTableUpdateMode::default(),
            lookup_chunk_size: default_lookup_chunk_size(),
            max_concurrent_probes: default_max_concurrent_probes(),
            checkpoint_interval: None,
            log_retention_duration: log_retention.map(str::to_string),
            enable_expired_log_cleanup: None,
            max_retries: None,
            threads: None,
            auto_compact: false,
            object_store_config: HashMap::new(),
        }
    }

    #[test]
    fn validate_delta_interval_accepts_known_units() {
        for unit in [
            "nanosecond",
            "nanoseconds",
            "microsecond",
            "microseconds",
            "millisecond",
            "milliseconds",
            "second",
            "seconds",
            "minute",
            "minutes",
            "hour",
            "hours",
            "day",
            "days",
            "week",
            "weeks",
        ] {
            let s = format!("interval 5 {unit}");
            assert!(validate_delta_interval(&s).is_ok(), "failed for {s}");
        }
    }

    #[test]
    fn validate_delta_interval_accepts_zero() {
        // Zero is a valid duration; users who want to disable cleanup do so via
        // `enable_expired_log_cleanup = false`.
        assert!(validate_delta_interval("interval 0 seconds").is_ok());
        assert!(validate_delta_interval("interval 0 days").is_ok());
    }

    #[test]
    fn validate_delta_interval_rejects_malformed() {
        for bad in [
            "",
            "30 days",
            "interval",
            "interval 30",
            "interval days",
            "interval -5 days",
            "interval foo days",
            "interval 30 fortnights",
            "interval 5 dayss",
            "interval 1 hours extra",
            // delta-rs's parser is lowercase-only, so we reject anything else
            // to fail fast rather than letting it silently fall back at cleanup time.
            "INTERVAL 30 days",
            "Interval 30 days",
            "interval 30 DAYS",
        ] {
            assert!(
                validate_delta_interval(bad).is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn validate_propagates_interval_errors() {
        let cfg = make_config(Some("not an interval"));
        let err = cfg.validate().unwrap_err();
        assert!(err.contains("log_retention_duration"), "unexpected: {err}");
    }

    #[test]
    fn validate_accepts_well_formed_interval() {
        let cfg = make_config(Some("interval 30 days"));
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn validate_accepts_unset_interval() {
        let cfg = make_config(None);
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn update_mode_defaults_to_cdc() {
        let config: DeltaTableWriterConfig =
            serde_json::from_str(r#"{"uri":"memory://"}"#).unwrap();
        assert_eq!(config.update_mode, DeltaTableUpdateMode::Cdc);
        assert!(!config.is_merge());
        assert_eq!(config.lookup_chunk_size, default_lookup_chunk_size());
        assert_eq!(
            config.max_concurrent_probes,
            default_max_concurrent_probes()
        );
    }

    #[test]
    fn update_mode_merge_round_trips() {
        let config: DeltaTableWriterConfig =
            serde_json::from_str(r#"{"uri":"memory://","update_mode":"merge"}"#).unwrap();
        assert!(config.is_merge());

        // The flattened `object_store_config` makes it easy to typo a field into storage
        // options instead of failing; confirm the mode survives a round trip.
        let reparsed: DeltaTableWriterConfig =
            serde_json::from_str(&serde_json::to_string(&config).unwrap()).unwrap();
        assert_eq!(reparsed.update_mode, DeltaTableUpdateMode::Merge);
        assert!(reparsed.object_store_config.is_empty());
    }

    /// Connector-driven compaction is opt-in and merge-only, so a misconfiguration fails at
    /// startup rather than quietly never compacting: `cdc` mode never supersedes a row.
    #[test]
    fn validate_limits_auto_compact_to_merge_mode() {
        let mut cfg = make_config(None);
        cfg.update_mode = DeltaTableUpdateMode::Merge;
        cfg.auto_compact = true;
        assert!(cfg.validate().is_ok());

        cfg.update_mode = DeltaTableUpdateMode::Cdc;
        assert!(
            cfg.validate()
                .unwrap_err()
                .contains("only applies to 'update_mode: merge'")
        );

        // Off is the default, and valid in either mode.
        cfg.auto_compact = false;
        assert!(cfg.validate().is_ok());
    }

    /// Merge mode accepts threads: a flush walks its key ranges separately but joins their
    /// tombstones per file before it writes a deletion vector, so one file still gets one.
    #[test]
    fn validate_accepts_threads_in_merge_mode() {
        let mut cfg = make_config(None);
        cfg.update_mode = DeltaTableUpdateMode::Merge;
        for threads in [1, 4] {
            cfg.threads = Some(threads);
            assert!(
                cfg.validate().is_ok(),
                "merge mode rejected threads {threads}"
            );
        }

        cfg.update_mode = DeltaTableUpdateMode::Cdc;
        cfg.threads = Some(4);
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn validate_rejects_zero_budgets() {
        let mut cfg = make_config(None);
        cfg.max_concurrent_probes = 0;
        assert!(
            cfg.validate()
                .unwrap_err()
                .contains("max_concurrent_probes")
        );

        let mut cfg = make_config(None);
        cfg.lookup_chunk_size = ConfigSize::ZERO;
        assert!(cfg.validate().unwrap_err().contains("lookup_chunk_size"));
    }

    /// A budget past the chunk's 32-bit addressing has to be rejected rather than wrap.
    #[test]
    fn an_oversized_lookup_chunk_is_rejected() {
        let mut cfg = make_config(None);
        cfg.lookup_chunk_size = ConfigSize::from_bytes(MAX_LOOKUP_CHUNK_BYTES as u64);
        assert!(cfg.validate().is_ok());

        cfg.lookup_chunk_size = ConfigSize::from_bytes(MAX_LOOKUP_CHUNK_BYTES as u64 + 1);
        assert!(cfg.validate().unwrap_err().contains("lookup_chunk_size"));
    }
}

impl DeltaTableReaderConfig {
    /// Reject settings the connector cannot act on, so a misconfigured pipeline
    /// fails at startup naming the setting rather than at the first read.
    pub fn validate(&self) -> Result<(), String> {
        if self.batch_size.is_some_and(|n| n == 0) {
            return Err("'batch_size' must be greater than 0".to_string());
        }
        if self.scan_parallelism.is_some_and(|n| n == 0) {
            return Err("'scan_parallelism' must be greater than 0".to_string());
        }
        self.delta_sharing()?;
        self.validate_manual_transaction_mode()
    }

    /// Rejects the settings that `transaction_mode: manual` does not support.
    fn validate_manual_transaction_mode(&self) -> Result<(), String> {
        if self.transaction_mode != DeltaTableTransactionMode::Manual {
            return Ok(());
        }
        if self.timestamp_column.is_some() {
            return Err(
                "'timestamp_column' is not valid with 'transaction_mode: manual', which ingests each target version in one transaction"
                    .to_string(),
            );
        }
        if self.end_version.is_some() {
            return Err(
                "'end_version' is not valid with 'transaction_mode: manual': the 'set_target_version' command names the last version to ingest"
                    .to_string(),
            );
        }
        if self.snapshot() && (self.version.is_some() || self.datetime.is_some()) {
            return Err(format!(
                "'version' and 'datetime' are not valid in '{}' mode with 'transaction_mode: manual': the first 'set_target_version' command names the version of the snapshot",
                self.mode
            ));
        }
        Ok(())
    }

    /// `true` if the configuration requires taking an initial snapshot of the table.
    pub fn snapshot(&self) -> bool {
        matches!(
            &self.mode,
            DeltaTableIngestMode::Snapshot | DeltaTableIngestMode::SnapshotAndFollow
        )
    }

    /// `true` if the configuration requires following the transaction log of the table
    /// (possibly after taking an initial snapshot).
    pub fn follow(&self) -> bool {
        matches!(
            &self.mode,
            DeltaTableIngestMode::SnapshotAndFollow
                | DeltaTableIngestMode::Follow
                | DeltaTableIngestMode::Cdc
        )
    }

    /// `true` in the user-encoded change log mode (`cdc`), which is unrelated to
    /// Delta Lake's own Change Data Feed ([`Self::change_feed`]).
    pub fn is_cdc(&self) -> bool {
        matches!(&self.mode, DeltaTableIngestMode::Cdc)
    }

    /// The configured [`DeltaTableChangeFeed`], or its default.
    ///
    /// With nothing configured the default is `off`, unless the environment
    /// names another mode in `DELTA_CHANGE_FEED` (`auto`, `require` or `off`).
    /// That override is a temporary way to reach the change feed until the
    /// manager exposes `change_feed`, so it is deliberately absent from the
    /// user documentation. An unparseable value is ignored with a warning
    /// rather than failing the connector, since it is not a user-facing knob.
    ///
    /// A configured value always wins: the override sets the default, it does
    /// not replace an explicit choice.
    pub fn change_feed(&self) -> DeltaTableChangeFeed {
        self.change_feed.unwrap_or_else(default_change_feed)
    }

    /// `true` if the connector reads a commit's change data when the commit records
    /// any.
    ///
    /// The `cdc` mode is excluded: it reads a change log the user encoded as table
    /// rows, taking each row's polarity from `cdc_delete_filter`.
    pub fn reads_change_feed(&self) -> bool {
        self.follow() && !self.is_cdc() && self.change_feed() != DeltaTableChangeFeed::Off
    }

    /// `true` if the table must record a change feed for the configuration to make
    /// sense.
    pub fn requires_change_feed(&self) -> bool {
        self.change_feed() == DeltaTableChangeFeed::Require
    }
}

#[cfg(test)]
mod writer_config_tests {
    use super::*;

    /// A config that leaves the merge settings unset must serialize without them. The manager
    /// re-serializes it for the runtime, and an older runtime would fail on the integers.
    #[test]
    fn unset_merge_settings_are_not_serialized() {
        let parse = |json: &str| -> DeltaTableWriterConfig { serde_json::from_str(json).unwrap() };
        let serialized = serde_json::to_string(&parse(r#"{"uri":"x"}"#)).unwrap();
        for key in [
            "update_mode",
            "lookup_chunk_size",
            "max_concurrent_probes",
            "auto_compact",
        ] {
            assert!(
                !serialized.contains(key),
                "{key} was serialized: {serialized}"
            );
        }
        let set = r#"{"uri":"x","update_mode":"merge","lookup_chunk_size":"7Ki","max_concurrent_probes":3,"auto_compact":true}"#;
        let serialized = serde_json::to_string(&parse(set)).unwrap();
        for value in [
            r#""update_mode":"merge""#,
            r#""lookup_chunk_size":"7Ki""#,
            r#""max_concurrent_probes":3"#,
            r#""auto_compact":true"#,
        ] {
            assert!(serialized.contains(value), "{value} was lost: {serialized}");
        }
    }
}

impl DeltaTableWriterConfig {
    /// The table URI for logs and errors, without credentials.
    pub fn display_uri(&self) -> String {
        url_without_credentials(&self.uri)
    }
}

impl DeltaTableReaderConfig {
    /// The table URI for logs and errors, without credentials.
    pub fn display_uri(&self) -> String {
        url_without_credentials(&self.uri)
    }
}

#[cfg(test)]
mod delta_sharing_tests {
    use super::*;
    use crate::sensitive::SensitiveValues;

    const BEARER: &str = r#""delta_sharing_bearer_token":"secret-token""#;
    const ENDPOINT: &str = r#""delta_sharing_endpoint":"https://sharing.example.com/api""#;
    const CERTIFICATE: &str = r#""delta_sharing_token_endpoint":"https://auth.example.com/token",
        "delta_sharing_client_id":"client-1",
        "delta_sharing_client_pem":"CERTIFICATE",
        "delta_sharing_client_key":"PRIVATE KEY""#;

    /// A reader config for `uri` with the JSON properties in `extra`.
    fn config(uri: &str, extra: &[&str]) -> DeltaTableReaderConfig {
        let mut properties = vec![format!(r#""uri":"{uri}","mode":"snapshot""#)];
        properties.extend(extra.iter().map(|property| property.to_string()));
        serde_json::from_str(&format!("{{{}}}", properties.join(","))).unwrap()
    }

    /// The validation error of a shared table with the properties in `extra`.
    fn error(extra: &[&str]) -> String {
        config("delta-sharing://share.schema.table", extra)
            .validate()
            .unwrap_err()
    }

    #[test]
    fn a_table_uri_without_the_scheme_is_not_a_shared_table() {
        let config = config("s3://bucket/table", &[]);
        assert!(!config.is_delta_sharing());
        assert_eq!(config.delta_sharing(), Ok(None));
        assert!(config.validate().is_ok());
    }

    #[test]
    fn each_authentication_method_is_read() {
        let shared = |extra: &[&str]| {
            config("delta-sharing://share.schema.table", extra)
                .delta_sharing()
                .unwrap()
                .unwrap()
        };

        let bearer = shared(&[ENDPOINT, BEARER]);
        assert_eq!(bearer.endpoint.as_str(), "https://sharing.example.com/api");
        assert_eq!(
            (&*bearer.share, &*bearer.schema, &*bearer.table),
            ("share", "schema", "table")
        );
        assert_eq!(
            bearer.auth,
            DeltaSharingAuth::BearerToken("secret-token".to_string())
        );

        let file = shared(&[ENDPOINT, r#""delta_sharing_token_file":"/run/token""#]);
        assert_eq!(
            file.auth,
            DeltaSharingAuth::TokenFile("/run/token".to_string())
        );

        let certificate = shared(&[ENDPOINT, CERTIFICATE]);
        assert_eq!(
            certificate.auth,
            DeltaSharingAuth::ClientCertificate {
                token_endpoint: "https://auth.example.com/token".parse().unwrap(),
                client_id: "client-1".to_string(),
                client_pem: "CERTIFICATE".to_string(),
                client_key: "PRIVATE KEY".to_string(),
            }
        );
    }

    #[test]
    fn periods_belong_to_the_share_name() {
        let shared = config("delta-sharing://a.b.schema.table", &[ENDPOINT, BEARER])
            .delta_sharing()
            .unwrap()
            .unwrap();
        assert_eq!(
            (&*shared.share, &*shared.schema, &*shared.table),
            ("a.b", "schema", "table")
        );
    }

    #[test]
    fn a_table_name_needs_three_parts() {
        for uri in [
            "delta-sharing://schema.table",
            "delta-sharing://share..table",
            "delta-sharing://share.schema.",
            "delta-sharing://",
        ] {
            let error = config(uri, &[ENDPOINT, BEARER]).validate().unwrap_err();
            assert!(error.contains("<share>.<schema>.<table>"), "{uri}: {error}");
        }
    }

    #[test]
    fn the_endpoints_must_use_https() {
        assert!(error(&[BEARER]).contains("requires 'delta_sharing_endpoint'"));

        let plain = r#""delta_sharing_endpoint":"http://sharing.example.com""#;
        assert!(error(&[plain, BEARER]).contains("'delta_sharing_endpoint' must be an 'https://'"));

        let token_endpoint = CERTIFICATE.replace("https://auth", "http://auth");
        assert!(
            error(&[ENDPOINT, &token_endpoint])
                .contains("'delta_sharing_token_endpoint' must be an 'https://'")
        );
    }

    #[test]
    fn exactly_one_authentication_method_is_accepted() {
        assert!(error(&[ENDPOINT]).contains("requires one of"));

        let file = r#""delta_sharing_token_file":"/run/token""#;
        assert!(error(&[ENDPOINT, BEARER, file]).contains("set only one of"));
        assert!(error(&[ENDPOINT, BEARER, CERTIFICATE]).contains("set only one of"));
    }

    #[test]
    fn the_client_certificate_properties_go_together() {
        for missing in [
            "delta_sharing_client_id",
            "delta_sharing_client_pem",
            "delta_sharing_client_key",
        ] {
            let incomplete: Vec<&str> = CERTIFICATE
                .split(',')
                .filter(|property| !property.contains(missing))
                .collect();
            let message = error(&[ENDPOINT, &incomplete.join(",")]);
            assert!(
                message.contains(&format!("requires '{missing}'")),
                "{message}"
            );
        }

        let stray = r#""delta_sharing_client_id":"client-1""#;
        assert!(
            error(&[ENDPOINT, BEARER, stray])
                .contains("'delta_sharing_client_id' requires 'delta_sharing_token_endpoint'")
        );
    }

    #[test]
    fn storage_credentials_are_refused() {
        for credential in [
            r#""aws_access_key_id":"AKIA""#,
            r#""aws_secret_access_key":"secret""#,
            r#""azure_storage_sas_key":"sig=1""#,
            r#""google_service_account_key":"{}""#,
        ] {
            let message = error(&[ENDPOINT, BEARER, credential]);
            assert!(
                message.contains("supplies the storage credentials"),
                "{message}"
            );
        }

        // Other storage options stay valid.
        let region = r#""aws_region":"us-west-1""#;
        assert!(
            config("delta-sharing://s.s.t", &[ENDPOINT, BEARER, region])
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn sharing_properties_need_a_sharing_uri() {
        let message = config("s3://bucket/table", &[ENDPOINT])
            .validate()
            .unwrap_err();
        assert!(message.contains("'delta_sharing_endpoint' is valid only when"));
    }

    #[test]
    fn the_token_and_the_key_are_sensitive() {
        let mut names = Vec::new();
        config("delta-sharing://s.s.t", &[ENDPOINT, BEARER])
            .visit_sensitive_values(&mut |name, value| names.push((name.to_string(), value.len())));
        config("delta-sharing://s.s.t", &[ENDPOINT, CERTIFICATE])
            .visit_sensitive_values(&mut |name, value| names.push((name.to_string(), value.len())));
        assert_eq!(
            names,
            [
                (
                    "delta_sharing_bearer_token".to_string(),
                    "secret-token".len()
                ),
                ("delta_sharing_client_key".to_string(), "PRIVATE KEY".len()),
            ]
        );

        let debug = format!(
            "{:?}",
            config("delta-sharing://s.s.t", &[ENDPOINT, CERTIFICATE]).delta_sharing()
        );
        assert!(
            !debug.contains("PRIVATE KEY") && debug.contains("client-1"),
            "{debug}"
        );
    }

    #[test]
    fn the_credentials_of_an_endpoint_url_are_sensitive() {
        let endpoint =
            r#""delta_sharing_endpoint":"https://user:password@sharing.example.com/api""#;
        let certificate = CERTIFICATE.replace("/token", "/token?sig=signature");
        let config = config("delta-sharing://s.s.t", &[endpoint, &certificate]);

        let mut names = Vec::new();
        config.visit_sensitive_values(&mut |name, _| names.push(name.to_string()));
        assert_eq!(
            names,
            [
                "delta_sharing_endpoint",
                "delta_sharing_token_endpoint",
                "delta_sharing_client_key"
            ]
        );

        let debug = format!("{:?}", config.delta_sharing());
        assert!(
            debug.contains("https://sharing.example.com/api")
                && debug.contains("https://auth.example.com/token"),
            "{debug}"
        );
        assert!(
            !debug.contains("password") && !debug.contains("signature"),
            "{debug}"
        );
    }

    #[test]
    fn unset_properties_are_not_serialized() {
        let serialized = serde_json::to_string(&config("s3://bucket/table", &[])).unwrap();
        assert!(!serialized.contains("delta_sharing"), "{serialized}");
    }

    #[test]
    fn an_output_connector_refuses_a_shared_table() {
        let writer: DeltaTableWriterConfig =
            serde_json::from_str(r#"{"uri":"delta-sharing://share.schema.table"}"#).unwrap();
        assert!(writer.validate().unwrap_err().contains("read-only"));
    }
}
