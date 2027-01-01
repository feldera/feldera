use crate::duration::ConfigDuration;
use crate::secret::Secret;
use crate::size::{ConfigSize, LegacySizeUnit};
use serde::{Deserialize, Serialize};
use std::fmt::Display;
use std::time::Duration;
use utoipa::ToSchema;

/// PostgreSQL write mode.
///
/// Determines how the PostgreSQL output connector writes data to the target table.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema, Default)]
pub enum PostgresWriteMode {
    /// Materialized mode: perform direct INSERT, UPDATE, and DELETE operations on the table.
    /// This is the default behavior and maintains the postgres table as a materialized snapshot of the output view.
    #[default]
    #[serde(rename = "materialized")]
    Materialized,

    /// CDC (Change Data Capture) mode: write all operations as INSERT operations
    /// into a Postgres table that serves as an append-only event log.
    /// In this mode, inserts, updates, and deletes are all represented as new rows
    /// with metadata columns describing the operation type and timestamp.
    #[serde(rename = "cdc")]
    Cdc,
}

impl Display for PostgresWriteMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Materialized => write!(f, "materialized"),
            Self::Cdc => write!(f, "cdc"),
        }
    }
}

/// TLS/SSL configuration for PostgreSQL connectors.
pub type PostgresTlsConfig = super::tls::TlsConfig;

/// Batch processing configuration for the Postgres CDC connector.
///
/// Controls how replication events are buffered into a batch before being
/// flushed to Feldera. Mirrors the batch configuration of the underlying
/// `etl` replication library; fields omitted from the configuration fall
/// back to `etl`'s own defaults.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct PostgresCdcBatchConfig {
    /// Maximum time, in milliseconds, to wait before flushing a partially
    /// filled batch. This is the latency bound for batching: once the first
    /// event enters a batch, the batch is flushed when this timer elapses,
    /// even if `max_size` was not reached.
    ///
    /// Default: 10000 (10 seconds).
    #[serde(default = "default_batch_max_fill_ms")]
    #[schema(default = default_batch_max_fill_ms)]
    pub max_fill_ms: u64,

    /// Ratio of process memory reserved for incoming replication batch
    /// bytes, in the `(0.0, 1.0]` interval. The configured memory is divided
    /// by the number of active streams at runtime, so each stream gets only
    /// a per-stream share of the global memory budget.
    ///
    /// Default: 0.2.
    #[serde(
        default = "default_batch_memory_budget_ratio",
        deserialize_with = "crate::serde_via_value::deserialize"
    )]
    #[schema(default = default_batch_memory_budget_ratio)]
    pub memory_budget_ratio: f32,

    /// Maximum preferred size for one batch per active stream, such as
    /// `"32Mi"`. This is a ceiling, not a target: the runtime still chooses
    /// the smaller value between this limit and the memory-ratio budget
    /// computed from `memory_budget_ratio`.
    ///
    /// Default: `"32Mi"`, the same as etl.
    ///
    /// Before release 0.367.0 this setting was `max_bytes`, a number of
    /// bytes. That name is deprecated but still read.
    #[serde(
        default = "default_batch_max_size",
        alias = "max_bytes",
        deserialize_with = "size_batch_max_size"
    )]
    #[schema(value_type = String, default = schema_default_batch_max_size)]
    pub max_size: ConfigSize,
}

impl Default for PostgresCdcBatchConfig {
    fn default() -> Self {
        Self {
            max_fill_ms: default_batch_max_fill_ms(),
            memory_budget_ratio: default_batch_memory_budget_ratio(),
            max_size: default_batch_max_size(),
        }
    }
}

// `f32` doesn't implement `Eq` because of NaN, so it can't be derived here.
// `validate()` rejects NaN/out-of-range ratios, so equality is reflexive for
// any value that passes validation; this lets `PostgresCdcReaderConfig` (and
// its containing `TransportConfig` enum) keep deriving `Eq`.
impl Eq for PostgresCdcBatchConfig {}

impl PostgresCdcBatchConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !(0.0..=1.0).contains(&self.memory_budget_ratio) || self.memory_budget_ratio == 0.0 {
            return Err(format!(
                "batch.memory_budget_ratio must be in the (0.0, 1.0] interval, got {}",
                self.memory_budget_ratio
            ));
        }

        if self.max_size.is_zero() {
            return Err("batch.max_size must be greater than 0, got 0".to_string());
        }

        Ok(())
    }
}

fn default_batch_max_fill_ms() -> u64 {
    10_000
}

fn default_batch_memory_budget_ratio() -> f32 {
    0.2
}

fn default_batch_max_size() -> ConfigSize {
    ConfigSize::from_mib(32)
}
fn schema_default_batch_max_size() -> String {
    default_batch_max_size().to_string()
}
crate::required_size_setting!(size_batch_max_size, "max_size", LegacySizeUnit::Bytes);

/// Memory-based backpressure configuration for the Postgres CDC connector.
///
/// When the connector's memory usage rises above `activate_threshold`, it
/// pauses reading further replication events until usage drops back below
/// `resume_threshold`. Mirrors the memory backpressure configuration of the
/// underlying `etl` replication library.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct PostgresCdcMemoryBackpressureConfig {
    /// Memory usage ratio above which backpressure is activated, in the
    /// `(0.0, 1.0]` interval.
    ///
    /// Default: 0.85.
    #[serde(
        default = "default_memory_backpressure_activate_threshold",
        deserialize_with = "crate::serde_via_value::deserialize"
    )]
    #[schema(default = default_memory_backpressure_activate_threshold)]
    pub activate_threshold: f32,

    /// Memory usage ratio below which backpressure is released, in the
    /// `[0.0, 1.0)` interval. Must be lower than `activate_threshold`.
    ///
    /// Default: 0.75.
    #[serde(
        default = "default_memory_backpressure_resume_threshold",
        deserialize_with = "crate::serde_via_value::deserialize"
    )]
    #[schema(default = default_memory_backpressure_resume_threshold)]
    pub resume_threshold: f32,
}

impl Default for PostgresCdcMemoryBackpressureConfig {
    fn default() -> Self {
        Self {
            activate_threshold: default_memory_backpressure_activate_threshold(),
            resume_threshold: default_memory_backpressure_resume_threshold(),
        }
    }
}

// See the corresponding `impl Eq for PostgresCdcBatchConfig` above for why
// this is sound despite the `f32` fields.
impl Eq for PostgresCdcMemoryBackpressureConfig {}

impl PostgresCdcMemoryBackpressureConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !(0.0..=1.0).contains(&self.activate_threshold) || self.activate_threshold == 0.0 {
            return Err(format!(
                "memory_backpressure.activate_threshold must be in the (0.0, 1.0] interval, got {}",
                self.activate_threshold
            ));
        }

        if !(0.0..=1.0).contains(&self.resume_threshold) || self.resume_threshold == 1.0 {
            return Err(format!(
                "memory_backpressure.resume_threshold must be in the [0.0, 1.0) interval, got {}",
                self.resume_threshold
            ));
        }

        if self.resume_threshold >= self.activate_threshold {
            return Err(format!(
                "memory_backpressure.resume_threshold ({}) must be lower than \
                 memory_backpressure.activate_threshold ({})",
                self.resume_threshold, self.activate_threshold
            ));
        }

        Ok(())
    }
}

fn default_memory_backpressure_activate_threshold() -> f32 {
    0.85
}

fn default_memory_backpressure_resume_threshold() -> f32 {
    0.75
}

/// Postgres CDC input connector configuration.
///
/// Uses logical replication to capture ongoing changes from a Postgres database.
/// Requires a pre-created publication. Automatic source migrations require a
/// superuser; with administrator-installed source objects and
/// `run_source_migrations = false`, a replication role with the documented
/// source-table and etl state-store privileges can be used instead.
/// Tables must have primary keys and `REPLICA IDENTITY FULL` is recommended
/// for UPDATE/DELETE support.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct PostgresCdcReaderConfig {
    /// Postgres connection URI. Automatic source migrations require a superuser.
    /// With `run_source_migrations = false`, the user needs REPLICATION and the
    /// grants described in [Running as a non-superuser](https://docs.feldera.com/connectors/sources/postgresql-cdc#running-as-a-non-superuser).
    /// See: <https://docs.rs/tokio-postgres/0.7.12/tokio_postgres/config/struct.Config.html>
    pub uri: String,

    /// Name of the pre-created Postgres publication to replicate from.
    pub publication: String,

    /// Postgres table to replicate, schema-qualified (e.g. "public.orders").
    /// A name given without a schema refers to a table in "public".
    /// Must be included in the publication.
    pub source_table: String,

    /// Whether the connector runs etl's source migrations on startup.
    ///
    /// The source migrations install the schema helper functions and the
    /// `ddl_command_end` event trigger. Creating the event trigger requires a
    /// superuser, so a de-elevated role can set this to `false` and have an
    /// administrator install the source objects out-of-band. Disabling this
    /// does not skip the state-store migrations, which run on every start
    /// regardless.
    ///
    /// Default: `true`.
    #[serde(default = "default_run_source_migrations")]
    #[schema(default = default_run_source_migrations)]
    pub run_source_migrations: bool,

    /// TLS/SSL configuration.
    #[serde(flatten)]
    #[schema(inline)]
    pub tls: PostgresTlsConfig,

    /// Batch processing configuration.
    ///
    /// Controls how replication events are buffered before being flushed to
    /// Feldera. When omitted, uses the defaults listed on each field, which
    /// match the underlying `etl` library's defaults.
    #[serde(default)]
    pub batch: PostgresCdcBatchConfig,

    /// Memory-based backpressure configuration.
    ///
    /// Controls when the connector pauses reading further replication
    /// events to avoid exceeding available memory. When omitted, uses the
    /// defaults listed on each field, which match the underlying `etl`
    /// library's defaults.
    #[serde(default)]
    pub memory_backpressure: PostgresCdcMemoryBackpressureConfig,
}

fn default_run_source_migrations() -> bool {
    true
}

impl PostgresCdcReaderConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.publication.trim().is_empty() {
            return Err("publication cannot be empty".to_string());
        }

        if self.source_table.trim().is_empty() {
            return Err("source_table cannot be empty".to_string());
        }

        self.batch.validate()?;
        self.memory_backpressure.validate()?;

        if self.tls.ssl_client_pem.is_some()
            || self.tls.ssl_client_location.is_some()
            || self.tls.ssl_client_key.is_some()
            || self.tls.ssl_client_key_location.is_some()
            || self.tls.ssl_certificate_chain_location.is_some()
        {
            return Err(
                "client-certificate TLS options (ssl_client_pem, ssl_client_location, \
                 ssl_client_key, ssl_client_key_location, ssl_certificate_chain_location) \
                 are not supported by the Postgres CDC connector as the underlying etl crate \
                 doesn't support client-certificate TLS yet. CA-based TLS via ssl_ca_pem \
                 or ssl_ca_location is supported. Please file an issue if you require \
                 client-certificate TLS support: https://github.com/feldera/feldera/issues/
                 "
                .to_string(),
            );
        }

        if self.tls.verify_hostname == Some(false) {
            return Err(
                "disabling hostname verification is not supported by the Postgres CDC connector"
                    .to_string(),
            );
        }

        Ok(())
    }
}

/// Postgres input connector configuration.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct PostgresReaderConfig {
    /// Postgres URI.
    /// See: <https://docs.rs/tokio-postgres/0.7.12/tokio_postgres/config/struct.Config.html>
    pub uri: String,

    /// Query that specifies what data to fetch from postgres.
    pub query: String,

    /// TLS/SSL configuration.
    #[serde(flatten)]
    #[schema(inline)]
    pub tls: PostgresTlsConfig,
}

/// A PostgreSQL column that is not part of the output view.
///
/// The configuration accepts two forms:
///
/// - A string, such as `"batch_label"`, names a column whose value the
///   `set_extra_columns` connector command supplies while the pipeline runs.
/// - An object, such as `{"name": "updated_at", "on_update": "default"}`,
///   names a column that PostgreSQL populates according to a fixed policy.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, ToSchema)]
#[serde(untagged)]
pub enum PostgresExtraColumn {
    /// A column whose value is supplied by the `set_extra_columns` command.
    RuntimeValue(String),
    /// A column that PostgreSQL populates according to a fixed policy.
    Policy(PostgresExtraColumnPolicy),
}

impl PostgresExtraColumn {
    /// The name of the PostgreSQL column.
    pub fn name(&self) -> &str {
        match self {
            Self::RuntimeValue(name) => name,
            Self::Policy(policy) => &policy.name,
        }
    }

    /// Whether the `set_extra_columns` command supplies the column's value.
    pub fn is_runtime_value(&self) -> bool {
        matches!(self, Self::RuntimeValue(_))
    }

    fn validate_name(&self) -> Result<(), &'static str> {
        if self.name().trim().is_empty() {
            return Err("a non-empty PostgreSQL column name");
        }
        if self.name().contains('\0') {
            return Err("a PostgreSQL column name without NUL characters");
        }
        Ok(())
    }
}

// Derived deserialization of an untagged enum reports only "data did not match
// any variant", which hides the offending field. Dispatching on the JSON type
// preserves the specific error, such as an unknown `on_update` value.
impl<'de> Deserialize<'de> for PostgresExtraColumn {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ExtraColumnVisitor;

        impl<'de> serde::de::Visitor<'de> for ExtraColumnVisitor {
            type Value = PostgresExtraColumn;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str(
                    r#"a column name or an object such as {"name": "updated_at", "on_update": "default"}"#,
                )
            }

            fn visit_str<E>(self, name: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(PostgresExtraColumn::RuntimeValue(name.to_owned()))
            }

            fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                PostgresExtraColumnPolicy::deserialize(
                    serde::de::value::MapAccessDeserializer::new(map),
                )
                .map(PostgresExtraColumn::Policy)
            }
        }

        let column = deserializer.deserialize_any(ExtraColumnVisitor)?;
        column.validate_name().map_err(|expected| {
            serde::de::Error::invalid_value(serde::de::Unexpected::Str(column.name()), &expected)
        })?;
        Ok(column)
    }
}

/// How PostgreSQL populates a column that is not part of the output view.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PostgresExtraColumnPolicy {
    /// The name of the PostgreSQL column.
    pub name: String,
    /// The value of the column in a row that the connector inserts.
    #[serde(default, deserialize_with = "deserialize_column_policy")]
    pub on_insert: PostgresColumnInsert,
    /// If omitted, the connector leaves the column unchanged on update.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_on_update"
    )]
    #[schema(value_type = PostgresColumnUpdate)]
    pub on_update: Option<PostgresColumnUpdate>,
}

// Serde also accepts {"default": null} for a unit variant. Require a string
// like the SQL compiler and OpenAPI schema, then let the enum check its name.
fn deserialize_column_policy<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    use serde::de::IntoDeserializer;

    let policy = String::deserialize(deserializer)?;
    T::deserialize(policy.into_deserializer())
}

// Omission is allowed, but an explicit value must still be a policy string.
fn deserialize_on_update<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<PostgresColumnUpdate>, D::Error> {
    deserialize_column_policy(deserializer).map(Some)
}

/// The value of an extra column in a row that the connector inserts.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PostgresColumnInsert {
    /// Omit the column from the `INSERT`, so that PostgreSQL evaluates the
    /// column's default.
    #[default]
    Default,
}

/// The value of an extra column in a row that the connector updates.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PostgresColumnUpdate {
    /// Set the column to `DEFAULT`, so that PostgreSQL evaluates the column's
    /// default again.
    Default,
}

/// Postgres output connector configuration.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct PostgresWriterConfig {
    /// Postgres URI.
    /// See: <https://docs.rs/tokio-postgres/0.7.12/tokio_postgres/config/struct.Config.html>
    pub uri: String,

    /// The table to write the output to.
    pub table: String,

    /// Write mode for the connector.
    ///
    /// - `materialized` (default): Perform direct INSERT, UPDATE, and DELETE operations on the table.
    /// - `cdc`: Write all operations as INSERT operations into an append-only event log
    ///   with additional metadata columns describing the operation type and timestamp.
    #[serde(default)]
    #[schema(default = PostgresWriteMode::default)]
    pub mode: PostgresWriteMode,

    /// Name of the operation metadata column in CDC mode.
    ///
    /// Only used when `mode = "cdc"`. This column will contain:
    /// - `"i"` for insert operations
    /// - `"u"` for upsert operations
    /// - `"d"` for delete operations
    ///
    /// Default: `"__feldera_op"`
    #[serde(default = "default_cdc_op_column")]
    #[schema(default = default_cdc_op_column)]
    pub cdc_op_column: String,

    /// Name of the timestamp metadata column in CDC mode.
    ///
    /// Only used when `mode = "cdc"`. This column will contain the timestamp
    /// (in RFC 3339 format) when the batch of updates was output
    /// by the pipeline.
    ///
    /// Default: `"__feldera_ts"`
    #[serde(default = "default_cdc_ts_column")]
    #[schema(default = default_cdc_ts_column)]
    pub cdc_ts_column: String,

    /// TLS/SSL configuration.
    #[serde(flatten)]
    #[schema(inline)]
    pub tls: PostgresTlsConfig,

    /// The maximum number of records in a single buffer.
    pub max_records_in_buffer: Option<usize>,

    /// The maximum buffer size for a single operation, such as `"1Mi"`.
    /// Note that the buffers of `INSERT`, `UPDATE` and `DELETE` queries are
    /// separate.
    /// Default: `"1Mi"`.
    ///
    /// Before release 0.367.0 this setting was `max_buffer_size_bytes`, a
    /// number of bytes. That name is deprecated but still read.
    #[schema(value_type = String, default = schema_default_max_buffer_size)]
    #[serde(
        default = "default_max_buffer_size",
        alias = "max_buffer_size_bytes",
        deserialize_with = "size_max_buffer_size"
    )]
    pub max_buffer_size: ConfigSize,

    /// Specifies how the connector handles conflicts when executing an `INSERT`
    /// into a table with a primary key. By default, an existing row with the same
    /// key is overwritten. Setting this flag to `true` preserves the existing row
    /// and ignores the new insert.
    ///
    /// This setting does not affect `UPDATE` statements, which always replace the
    /// value associated with the key.
    ///
    /// This setting is not supported when `mode = "cdc"`, since all operations
    /// are performed as append-only `INSERT`s into the target table.
    /// Any conflict in CDC mode will result in an error.
    ///
    /// Default: `false`
    #[serde(default)]
    pub on_conflict_do_nothing: bool,

    /// The number of threads to use during encoding.
    ///
    /// Default: 1
    #[serde(default = "default_writer_threads")]
    #[schema(default = default_writer_threads)]
    pub threads: usize,

    /// Maximum number of times a worker thread writes a batch again after a
    /// failure that can go away, such as a lost connection or a server that
    /// is read-only after a failover.
    ///
    /// When not specified, the connector writes the batch again until it
    /// succeeds. When set to 0, the connector does not write a batch again,
    /// and drops it at the first failure. The wait for a server that is not
    /// available has no limit in each case.
    ///
    /// A failure that cannot go away, such as a constraint violation, drops
    /// the batch at once, whatever this setting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<u32>,

    /// How long a statement of a batch waits for a lock that another session holds,
    /// for example `30s`. Unset selects the default, `30s`. A positive value rounds up to
    /// the next millisecond.
    ///
    /// The connector sets this with `SET LOCAL lock_timeout` after it begins the
    /// transaction of each batch. The value replaces any `lock_timeout` from the
    /// server, from `ALTER ROLE` or `ALTER DATABASE`, or from the `options` of the URI,
    /// for that transaction. When the wait ends, the connector writes the batch again,
    /// as for any failure that can go away.
    ///
    /// `0s` sends no setting, so the value of the session applies: the one from the
    /// `options` of the URI, from `ALTER ROLE`, or from the server configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, default = default_lock_timeout)]
    pub lock_timeout: Option<ConfigDuration>,

    /// How long the server lets the connection of a worker thread stay idle inside an
    /// open transaction before it ends the session, for example `5m`. Unset selects
    /// the default, `5m`. A positive value rounds up to the next millisecond.
    ///
    /// The connector sets this with `SET LOCAL idle_in_transaction_session_timeout` after
    /// it begins the transaction of each batch. If a pipeline pod dies without closing its
    /// connection, the server ends the session of the dead pod after this time and
    /// releases its row locks, so a restarted pipeline does not wait for them.
    ///
    /// A worker thread that encodes for longer than this between two flushes loses its
    /// transaction, and the connector writes the batch again. That loses no rows while
    /// retries are left. With `max_retries` set to `0`, the worker drops its part of the
    /// batch, and other workers may already have committed theirs.
    ///
    /// `0s` sends no setting, so the value of the session applies: the one from the
    /// `options` of the URI, from `ALTER ROLE`, or from the server configuration. Use it
    /// on a server that does not know `idle_in_transaction_session_timeout`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, default = default_idle_in_transaction_timeout)]
    pub idle_in_transaction_timeout: Option<ConfigDuration>,

    /// The columns of the PostgreSQL table that are not part of the view schema.
    ///
    /// A string names a column to which the connector writes a user-defined
    /// value, configured using the `set_extra_columns` connector command.
    ///
    /// An object names a column that PostgreSQL populates. For example,
    /// `{"name": "updated_at", "on_update": "default"}` omits `updated_at`
    /// from every insert and sets it to `DEFAULT` on every update, so that
    /// PostgreSQL evaluates the column's default in both cases. Objects are
    /// supported only in `materialized` mode.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_columns: Vec<PostgresExtraColumn>,

    /// How long the connector waits for PostgreSQL to respond to a login, a
    /// statement, or the `COMMIT` of a batch, for example `5m`. The default is
    /// `5m`.
    ///
    /// The connector measures this time itself, so the limit also ends a wait that
    /// the server cannot end. For example, a pooler can lose its connection to the
    /// server while a `COMMIT` is in flight. When a statement times out, the
    /// connector asks the server to cancel it and closes the connection. Unless the
    /// statement is a `COMMIT` that the server completed, the connector then writes
    /// the batch again through a new connection, as it does after any transient
    /// failure.
    ///
    /// Set this longer than the slowest statement and the slowest `COMMIT` on the
    /// table. Time spent waiting for a lock counts, so also keep it longer than
    /// `lock_timeout`. If a `COMMIT` times out and the server completes it without
    /// a response that reaches the connector, the connector writes the batch a
    /// second time. In `cdc` mode, the table then contains duplicate rows.
    ///
    /// `0s` disables the limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, default = default_response_timeout)]
    pub response_timeout: Option<ConfigDuration>,
}

/// The time limit for the answer to a call when the connector configuration
/// does not set one.
pub const DEFAULT_RESPONSE_TIMEOUT: ConfigDuration = ConfigDuration::from_secs(5 * 60);

fn default_response_timeout() -> String {
    DEFAULT_RESPONSE_TIMEOUT.to_string()
}

/// The `lock_timeout` of a batch transaction when the connector configuration does not set one.
pub const DEFAULT_LOCK_TIMEOUT: ConfigDuration = ConfigDuration::from_secs(30);

/// The `idle_in_transaction_session_timeout` of a batch transaction when the connector
/// configuration does not set one.
pub const DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT: ConfigDuration = ConfigDuration::from_secs(5 * 60);

fn default_lock_timeout() -> String {
    DEFAULT_LOCK_TIMEOUT.to_string()
}

fn default_idle_in_transaction_timeout() -> String {
    DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT.to_string()
}

fn default_max_buffer_size() -> ConfigSize {
    ConfigSize::from_mib(1)
}
fn schema_default_max_buffer_size() -> String {
    default_max_buffer_size().to_string()
}
crate::required_size_setting!(
    size_max_buffer_size,
    "max_buffer_size",
    LegacySizeUnit::Bytes
);

fn default_writer_threads() -> usize {
    1
}

fn default_cdc_op_column() -> String {
    "__feldera_op".to_string()
}

fn default_cdc_ts_column() -> String {
    "__feldera_ts".to_string()
}

impl PostgresWriterConfig {
    /// The number of times a worker thread writes a batch, the first time
    /// included, from [`Self::max_retries`]. `u64::MAX` stands for no limit.
    pub fn max_write_attempts(&self) -> u64 {
        self.max_retries
            .map_or(u64::MAX, |retries| u64::from(retries) + 1)
    }

    /// The `lock_timeout` to set for each batch transaction, from the field
    /// [`lock_timeout`](Self#structfield.lock_timeout).
    pub fn lock_timeout(&self) -> ConfigDuration {
        self.lock_timeout.unwrap_or(DEFAULT_LOCK_TIMEOUT)
    }

    /// The `idle_in_transaction_session_timeout` to set for each batch transaction, from the
    /// field [`idle_in_transaction_timeout`](Self#structfield.idle_in_transaction_timeout).
    pub fn idle_in_transaction_timeout(&self) -> ConfigDuration {
        self.idle_in_transaction_timeout
            .unwrap_or(DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT)
    }

    pub fn validate(&self) -> Result<(), String> {
        for column in &self.extra_columns {
            column
                .validate_name()
                .map_err(|expected| format!("extra_columns: expected {expected}"))?;
            if let PostgresExtraColumn::Policy(policy) = column {
                let name = &policy.name;
                if policy.on_insert == PostgresColumnInsert::Default && policy.on_update.is_none() {
                    return Err(format!(
                        "extra column '{name}' has no effect: set `on_update`"
                    ));
                }
                if self.mode == PostgresWriteMode::Cdc && policy.on_update.is_some() {
                    return Err(format!(
                        "extra_columns: column {name:?} sets `on_update`, which is not supported in CDC mode because CDC mode only appends rows"
                    ));
                }
            }
        }

        match self.mode {
            PostgresWriteMode::Cdc => {
                if self.cdc_op_column.trim().is_empty() {
                    return Err("cdc_op_column cannot be empty in CDC mode".to_string());
                }
                if self.cdc_ts_column.trim().is_empty() {
                    return Err("cdc_ts_column cannot be empty in CDC mode".to_string());
                }

                if !self.cdc_op_column.is_ascii() {
                    return Err("cdc_op_column must contain only ASCII characters".to_string());
                }

                if !self.cdc_ts_column.is_ascii() {
                    return Err("cdc_ts_column must contain only ASCII characters".to_string());
                }

                if self.on_conflict_do_nothing {
                    return Err("on_conflict_do_nothing not supported in CDC mode since all operations are performed as append-only INSERTs into the target table".to_string());
                }
            }
            PostgresWriteMode::Materialized => {
                if self.cdc_ts_column != default_cdc_ts_column()
                    && !self.cdc_ts_column.trim().is_empty()
                {
                    return Err(
                        "cdc_ts_column must not be set when in MATERIALIZED mode".to_string()
                    );
                }
                if self.cdc_op_column != default_cdc_op_column()
                    && !self.cdc_op_column.trim().is_empty()
                {
                    return Err(
                        "cdc_op_column must not be set when in MATERIALIZED mode".to_string()
                    );
                }
            }
        };

        if self.threads == 0 {
            return Err("threads must be at least 1".to_string());
        }

        Ok(())
    }

    /// The time limit for the answer of PostgreSQL to one call, from the field
    /// [`response_timeout`](Self#structfield.response_timeout). `None` stands
    /// for no limit.
    pub fn response_timeout(&self) -> Option<Duration> {
        let limit = self.response_timeout.unwrap_or(DEFAULT_RESPONSE_TIMEOUT);
        (!limit.is_zero()).then(|| limit.into())
    }
}

impl crate::sensitive::SensitiveValues for PostgresReaderConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        // The URI can be a URL or a libpq keyword string.
        crate::sensitive::visit_connection_string("uri", &self.uri, visit);
        crate::sensitive::visit_optional(
            "ssl_client_key",
            self.tls.ssl_client_key.as_ref().map(Secret::expose_secret),
            visit,
        );
    }
}

impl crate::sensitive::SensitiveValues for PostgresCdcReaderConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        // The URI can be a URL or a libpq keyword string.
        crate::sensitive::visit_connection_string("uri", &self.uri, visit);
        crate::sensitive::visit_optional(
            "ssl_client_key",
            self.tls.ssl_client_key.as_ref().map(Secret::expose_secret),
            visit,
        );
    }
}

impl crate::sensitive::SensitiveValues for PostgresWriterConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        // The URI can be a URL or a libpq keyword string.
        crate::sensitive::visit_connection_string("uri", &self.uri, visit);
        crate::sensitive::visit_optional(
            "ssl_client_key",
            self.tls.ssl_client_key.as_ref().map(Secret::expose_secret),
            visit,
        );
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ssl_client_key_round_trips_and_hides_from_debug() {
        for key in ["test-private-key", "${secret:kubernetes:name/key}"] {
            let json = json!({
                "uri": "postgres://localhost/db",
                "query": "SELECT 1",
                "ssl_ca_pem": null,
                "ssl_ca_location": null,
                "ssl_client_pem": null,
                "ssl_client_location": null,
                "ssl_client_key": key,
                "ssl_client_key_location": null,
                "ssl_certificate_chain_location": null,
                "verify_hostname": null,
            });
            let config: PostgresReaderConfig = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(serde_json::to_value(&config).unwrap(), json);
            let debug = format!("{config:?}");
            assert!(!debug.contains(key));
            assert!(debug.contains("[REDACTED]"));
        }
    }

    /// `response_timeout` has a default, and `0s` removes the limit.
    #[test]
    fn response_timeout_has_a_default_and_zero_removes_the_limit() {
        let limit = |response_timeout: Option<&str>| {
            let mut json = json!({"uri": "postgres://localhost", "table": "t"});
            if let Some(response_timeout) = response_timeout {
                json["response_timeout"] = json!(response_timeout);
            }
            serde_json::from_value::<PostgresWriterConfig>(json)
                .unwrap()
                .response_timeout()
        };
        assert_eq!(limit(None), Some(Duration::from_secs(5 * 60)));
        assert_eq!(limit(Some("1500ms")), Some(Duration::from_millis(1500)));
        assert_eq!(limit(Some("0s")), None);
    }

    fn writer_config(extra_columns: serde_json::Value) -> PostgresWriterConfig {
        serde_json::from_value(json!({
            "uri": "postgres://localhost", "table": "t", "extra_columns": extra_columns
        }))
        .unwrap()
    }

    #[test]
    fn extra_columns_accept_names_and_policies() {
        let config = writer_config(json!([
            "batch_label",
            {"name": "updated_at", "on_update": "default"},
            {"name": "synced_at", "on_insert": "default", "on_update": "default"}
        ]));
        config.validate().unwrap();

        let updated_at = PostgresExtraColumnPolicy {
            name: "updated_at".to_string(),
            on_insert: PostgresColumnInsert::Default,
            on_update: Some(PostgresColumnUpdate::Default),
        };
        let synced_at = PostgresExtraColumnPolicy {
            name: "synced_at".to_string(),
            ..updated_at.clone()
        };
        assert_eq!(
            config.extra_columns,
            vec![
                PostgresExtraColumn::RuntimeValue("batch_label".to_string()),
                PostgresExtraColumn::Policy(updated_at),
                PostgresExtraColumn::Policy(synced_at),
            ]
        );
        assert_eq!(config.extra_columns[1].name(), "updated_at");
        assert!(config.extra_columns[0].is_runtime_value());
        assert!(!config.extra_columns[1].is_runtime_value());
    }

    #[test]
    fn extra_columns_round_trip() {
        let config = writer_config(json!([
            "batch_label",
            {"name": "updated_at", "on_update": "default"}
        ]));
        let serialized = serde_json::to_value(&config).unwrap();
        assert_eq!(
            serialized["extra_columns"],
            json!([
                "batch_label",
                {"name": "updated_at", "on_insert": "default", "on_update": "default"}
            ])
        );
        assert_eq!(
            serde_json::from_value::<PostgresWriterConfig>(serialized).unwrap(),
            config
        );
    }

    #[test]
    fn extra_columns_reject_policies_with_no_effect() {
        for entry in [
            json!({"name": "t"}),
            json!({"name": "t", "on_insert": "default"}),
        ] {
            let config = writer_config(json!([entry]));
            let serialized = serde_json::to_value(&config).unwrap();
            assert!(serialized["extra_columns"][0].get("on_update").is_none());
            assert_eq!(
                config.validate().unwrap_err(),
                "extra column 't' has no effect: set `on_update`"
            );
        }
    }

    #[test]
    fn extra_columns_reject_malformed_entries_with_specific_errors() {
        for (invalid, expected) in [
            (
                json!({"name": "t", "on_update": "write_time"}),
                "unknown variant `write_time`",
            ),
            (
                json!({"name": "t", "on_insert": "write_time", "on_update": "default"}),
                "unknown variant `write_time`",
            ),
            (
                json!({"name": "t", "on_update": {"default": null}}),
                "expected a string",
            ),
            (
                json!({"name": "t", "on_insert": {"default": null}, "on_update": "default"}),
                "expected a string",
            ),
            (
                json!({"name": "t", "on_update": "default", "on_delete": "default"}),
                "unknown field `on_delete`",
            ),
            (json!({"name": "t", "on_update": null}), "expected a string"),
            (json!({"on_update": "default"}), "missing field `name`"),
            (json!(7), "expected a column name or an object"),
            (json!(null), "expected a column name or an object"),
        ] {
            let error = serde_json::from_value::<PostgresExtraColumn>(invalid.clone())
                .unwrap_err()
                .to_string();
            assert!(error.contains(expected), "{invalid}: {error}");
        }
    }

    #[test]
    fn extra_columns_reject_invalid_names() {
        for (name, expected) in [("", "non-empty"), ("  ", "non-empty"), ("a\0b", "NUL")] {
            for column in [json!(name), json!({"name": name, "on_update": "default"})] {
                let error = serde_json::from_value::<PostgresExtraColumn>(column)
                    .unwrap_err()
                    .to_string();
                assert!(error.contains(expected), "{name:?}: {error}");
            }
        }
    }

    #[test]
    fn extra_column_policies_are_rejected_in_cdc_mode() {
        let mut config = writer_config(json!([
            "batch_label",
            {"name": "updated_at", "on_update": "default"}
        ]));
        config.mode = PostgresWriteMode::Cdc;
        let error = config.validate().unwrap_err();
        assert!(
            error.contains("updated_at") && error.contains("CDC mode"),
            "{error}"
        );

        // CDC mode still accepts columns set by `set_extra_columns`.
        config.extra_columns.pop();
        config.validate().unwrap();
    }

    fn postgres_cdc_config(tls: PostgresTlsConfig) -> PostgresCdcReaderConfig {
        PostgresCdcReaderConfig {
            uri: "postgres://user:password@localhost:5432/database".to_string(),
            publication: "publication".to_string(),
            source_table: "public.table".to_string(),
            run_source_migrations: true,
            tls,
            batch: PostgresCdcBatchConfig::default(),
            memory_backpressure: PostgresCdcMemoryBackpressureConfig::default(),
        }
    }

    #[test]
    fn postgres_cdc_config_rejects_client_certificate_tls_options() {
        let config = postgres_cdc_config(PostgresTlsConfig {
            ssl_client_pem: Some("client".to_string()),
            ..Default::default()
        });

        let err = config.validate().unwrap_err();
        assert!(err.contains("client-certificate TLS options"));
        assert!(err.contains("client-certificate TLS support"));
        assert!(!err.contains("doesn't support TLS yet"));
    }

    #[test]
    fn postgres_cdc_config_rejects_disabled_hostname_verification() {
        let config = postgres_cdc_config(PostgresTlsConfig {
            verify_hostname: Some(false),
            ..Default::default()
        });

        let err = config.validate().unwrap_err();
        assert!(err.contains("disabling hostname verification"));
    }

    #[test]
    fn postgres_cdc_config_accepts_default_tls() {
        let config = postgres_cdc_config(PostgresTlsConfig::default());

        assert!(config.validate().is_ok());
    }

    #[test]
    fn postgres_cdc_config_rejects_empty_publication() {
        let mut config = postgres_cdc_config(PostgresTlsConfig::default());
        config.publication = "   ".to_string();

        let err = config.validate().unwrap_err();
        assert!(err.contains("publication cannot be empty"));
    }

    #[test]
    fn postgres_cdc_config_rejects_empty_source_table() {
        let mut config = postgres_cdc_config(PostgresTlsConfig::default());
        config.source_table = "\t".to_string();

        let err = config.validate().unwrap_err();
        assert!(err.contains("source_table cannot be empty"));
    }

    #[test]
    fn postgres_cdc_config_defaults_run_source_migrations_to_true() {
        let config: PostgresCdcReaderConfig = serde_json::from_value(json!({
            "uri": "postgres://user:password@localhost:5432/database",
            "publication": "publication",
            "source_table": "public.table",
        }))
        .unwrap();

        assert!(config.run_source_migrations);
    }

    #[test]
    fn postgres_cdc_config_honors_run_source_migrations_false() {
        let config: PostgresCdcReaderConfig = serde_json::from_value(json!({
            "uri": "postgres://user:password@localhost:5432/database",
            "publication": "publication",
            "source_table": "public.table",
            "run_source_migrations": false,
        }))
        .unwrap();

        assert!(!config.run_source_migrations);
    }

    #[test]
    fn postgres_cdc_config_round_trips_run_source_migrations() {
        for enabled in [true, false] {
            let mut config = postgres_cdc_config(PostgresTlsConfig::default());
            config.run_source_migrations = enabled;
            let json = serde_json::to_value(&config).unwrap();
            assert_eq!(json["run_source_migrations"], enabled);
            let decoded: PostgresCdcReaderConfig = serde_json::from_value(json).unwrap();
            assert_eq!(decoded, config);
        }
    }

    #[test]
    fn postgres_cdc_config_deserializes_without_batch_or_memory_backpressure() {
        let json = r#"{
            "uri": "postgres://user:password@localhost:5432/database",
            "publication": "publication",
            "source_table": "public.table"
        }"#;
        let config: PostgresCdcReaderConfig = serde_json::from_str(json).unwrap();

        assert_eq!(config.batch, PostgresCdcBatchConfig::default());
        assert_eq!(
            config.memory_backpressure,
            PostgresCdcMemoryBackpressureConfig::default()
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn postgres_cdc_batch_config_deserializes_with_partial_fields() {
        let json = r#"{"max_size": "4Mi"}"#;
        let config: PostgresCdcBatchConfig = serde_json::from_str(json).unwrap();

        assert_eq!(config.max_size, ConfigSize::from_mib(4));
        // The superseded spelling still reads, as a number of bytes.
        let legacy: PostgresCdcBatchConfig =
            serde_json::from_str(r#"{"max_bytes": 4194304}"#).unwrap();
        assert_eq!(legacy.max_size, ConfigSize::from_mib(4));
        assert_eq!(config.max_fill_ms, default_batch_max_fill_ms());
        assert_eq!(
            config.memory_budget_ratio,
            default_batch_memory_budget_ratio()
        );
        config.validate().unwrap();
    }

    #[test]
    fn postgres_cdc_batch_config_rejects_zero_memory_budget_ratio() {
        let config = PostgresCdcBatchConfig {
            memory_budget_ratio: 0.0,
            ..Default::default()
        };

        let err = config.validate().unwrap_err();
        assert!(err.contains("batch.memory_budget_ratio"));
    }

    #[test]
    fn postgres_cdc_batch_config_rejects_out_of_range_memory_budget_ratio() {
        let config = PostgresCdcBatchConfig {
            memory_budget_ratio: 1.5,
            ..Default::default()
        };

        let err = config.validate().unwrap_err();
        assert!(err.contains("batch.memory_budget_ratio"));
        assert!(err.contains("got 1.5"));
    }

    #[test]
    fn postgres_cdc_batch_config_rejects_zero_max_size() {
        let config = PostgresCdcBatchConfig {
            max_size: ConfigSize::ZERO,
            ..Default::default()
        };

        let err = config.validate().unwrap_err();
        assert!(err.contains("batch.max_size"));
    }

    #[test]
    fn postgres_cdc_memory_backpressure_config_rejects_zero_activate_threshold() {
        let config = PostgresCdcMemoryBackpressureConfig {
            activate_threshold: 0.0,
            ..Default::default()
        };

        let err = config.validate().unwrap_err();
        assert!(err.contains("memory_backpressure.activate_threshold"));
    }

    #[test]
    fn postgres_cdc_memory_backpressure_config_rejects_resume_threshold_of_one() {
        let config = PostgresCdcMemoryBackpressureConfig {
            resume_threshold: 1.0,
            ..Default::default()
        };

        let err = config.validate().unwrap_err();
        assert!(err.contains("memory_backpressure.resume_threshold"));
    }

    #[test]
    fn postgres_cdc_memory_backpressure_config_rejects_resume_gte_activate() {
        let config = PostgresCdcMemoryBackpressureConfig {
            activate_threshold: 0.5,
            resume_threshold: 0.5,
        };

        let err = config.validate().unwrap_err();
        assert!(err.contains("must be lower than"));
    }

    #[test]
    fn postgres_cdc_config_rejects_invalid_batch_config() {
        let mut config = postgres_cdc_config(PostgresTlsConfig::default());
        config.batch.max_size = ConfigSize::ZERO;

        let err = config.validate().unwrap_err();
        assert!(err.contains("batch.max_size"));
    }

    #[test]
    fn postgres_cdc_config_rejects_invalid_memory_backpressure_config() {
        let mut config = postgres_cdc_config(PostgresTlsConfig::default());
        config.memory_backpressure.activate_threshold = 0.0;

        let err = config.validate().unwrap_err();
        assert!(err.contains("memory_backpressure.activate_threshold"));
    }

    /// Regression test: the `f32` fields must survive the JSON-string
    /// round-trip a checkpoint takes through `PipelineConfig`, whose
    /// `InputEndpointConfig` flattens the connector config. With `serde_json`'s
    /// `arbitrary_precision` feature enabled, the serde `Content` buffer that
    /// `#[serde(flatten)]` uses represents floats as maps, which breaks plain
    /// `f32` deserialization (serde-rs/json#1157). `serde_via_value` on each
    /// `f32` field fixes this.
    #[test]
    fn postgres_cdc_config_f32_fields_roundtrip_through_pipeline_config() {
        use crate::config::PipelineConfig;

        let pipeline: PipelineConfig = serde_json::from_value(json!({
            "name": "cdc_test",
            "workers": 1,
            "inputs": {
                "cdc_in": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "postgres_cdc_input",
                        "config": {
                            "uri": "postgres://user:password@localhost:5432/database",
                            "publication": "publication",
                            "source_table": "public.table",
                            "batch": {"memory_budget_ratio": 0.3},
                            "memory_backpressure": {"activate_threshold": 0.9, "resume_threshold": 0.7},
                        },
                    },
                },
            },
            "outputs": {},
        }))
        .unwrap();

        let json = serde_json::to_string(&pipeline).unwrap();
        let back: PipelineConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(back, pipeline);
    }
}
