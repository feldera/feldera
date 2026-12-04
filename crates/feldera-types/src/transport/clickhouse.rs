use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

fn default_database() -> String {
    "default".to_string()
}

fn default_user() -> String {
    "default".to_string()
}

fn default_version_column() -> String {
    "_version".to_string()
}

fn default_is_deleted_column() -> String {
    "_is_deleted".to_string()
}

/// A few MB of JSON per INSERT keeps the number of parts low without holding
/// too much in memory.
fn default_max_buffer_size_bytes() -> usize {
    16 * 1024 * 1024
}

/// ClickHouse recommends 10,000 to 1,000,000 rows per INSERT.
fn default_max_rows_per_insert() -> usize {
    100_000
}

fn default_max_concurrent_inserts() -> usize {
    4
}

fn default_writer_threads() -> usize {
    1
}

/// Checks the settings that both connectors use to reach a table.
fn validate_connection(url: &str, user: &str, database: &str, table: &str) -> Result<(), String> {
    for (field, value) in [
        ("url", url),
        ("user", user),
        ("database", database),
        ("table", table),
    ] {
        if value.trim().is_empty() {
            return Err(format!("{field} cannot be empty"));
        }
    }
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Err(format!(
            "url '{url}' must start with 'http://' or 'https://'"
        ));
    }
    Ok(())
}

/// Format of the INSERT body.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ClickHouseInsertFormat {
    /// `FORMAT ArrowStream`: columnar, the fastest for ClickHouse to parse.
    #[default]
    Arrow,
    /// `FORMAT JSONEachRow`.
    Json,
}

/// Ten attempts with the ~10s backoff ceiling retry for roughly a minute.
fn default_max_retries() -> Option<u8> {
    Some(10)
}

/// ClickHouse output connector configuration.
///
/// The connector writes each change to a view with a unique key as one row
/// of a [`ReplacingMergeTree`] table, with a version column and a delete
/// flag. The table must be created with
/// `ENGINE = ReplacingMergeTree(<version_column>, <is_deleted_column>)` and
/// `ORDER BY` the columns of the view's unique key.
///
/// [`ReplacingMergeTree`]: https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct ClickHouseWriterConfig {
    /// URL of the ClickHouse HTTP interface, e.g. `http://localhost:8123`
    /// or `https://abc.clickhouse.cloud:8443`.
    pub url: String,

    /// ClickHouse user.
    #[serde(default = "default_user")]
    #[schema(default = default_user)]
    pub user: String,

    /// Password of the ClickHouse user.
    #[serde(default)]
    pub password: Option<String>,

    /// ClickHouse database that contains `table`.
    #[serde(default = "default_database")]
    #[schema(default = default_database)]
    pub database: String,

    /// ClickHouse table to write to.
    pub table: String,

    /// `UInt64` column that receives the version of each row.
    ///
    /// All rows that the connector writes for one output batch have the same
    /// version, and each batch has a higher version than the batch before it.
    #[serde(default = "default_version_column")]
    #[schema(default = default_version_column)]
    pub version_column: String,

    /// `UInt8` column that is 1 for a deleted row and 0 for a row that is
    /// present.
    #[serde(default = "default_is_deleted_column")]
    #[schema(default = default_is_deleted_column)]
    pub is_deleted_column: String,

    /// Format of the INSERT body. Defaults to `arrow`.
    #[serde(default)]
    pub format: ClickHouseInsertFormat,

    /// Maximum size in bytes of the body of one `json` INSERT. An output batch
    /// larger than this is written with more than one INSERT.
    #[serde(default = "default_max_buffer_size_bytes")]
    #[schema(default = default_max_buffer_size_bytes)]
    pub max_buffer_size_bytes: usize,

    /// Maximum number of rows in one INSERT. An output batch with more rows
    /// is written with more than one INSERT.
    #[serde(default = "default_max_rows_per_insert")]
    #[schema(default = default_max_rows_per_insert)]
    pub max_rows_per_insert: usize,

    /// Maximum number of INSERTs of one output batch that run at the same
    /// time on each of the `threads`. The connector encodes the next INSERT
    /// while earlier ones run, and waits for all of them at the end of the
    /// batch.
    #[serde(default = "default_max_concurrent_inserts")]
    #[schema(default = default_max_concurrent_inserts)]
    pub max_concurrent_inserts: usize,

    /// Number of threads that encode an output batch. The connector splits a
    /// batch into up to this many ranges of keys, with at least
    /// `max_rows_per_insert` rows each, and each thread encodes one range and
    /// runs its own INSERTs, up to `max_concurrent_inserts` at a time. More
    /// threads write a large batch, such as the output of a backfill, faster.
    /// Defaults to `1`.
    #[serde(default = "default_writer_threads")]
    #[schema(default = default_writer_threads)]
    pub threads: usize,

    /// Maximum number of retries for an INSERT that fails because of a
    /// network error or a ClickHouse server error (HTTP 5xx).
    ///
    /// Each retry waits longer than the previous one, up to about 10 seconds.
    /// Set to `null` to retry until ClickHouse recovers, which holds back the
    /// pipeline in the meantime. Defaults to `10`.
    #[serde(default = "default_max_retries")]
    #[schema(default = default_max_retries)]
    pub max_retries: Option<u8>,

    /// ClickHouse [settings] for each INSERT, for example
    /// `{"async_insert": "1"}`.
    ///
    /// [settings]: https://clickhouse.com/docs/operations/settings/settings
    #[serde(default)]
    pub settings: BTreeMap<String, String>,
}

impl ClickHouseWriterConfig {
    pub fn validate(&self) -> Result<(), String> {
        validate_connection(&self.url, &self.user, &self.database, &self.table)?;
        for (field, value) in [
            ("version_column", &self.version_column),
            ("is_deleted_column", &self.is_deleted_column),
        ] {
            if value.trim().is_empty() {
                return Err(format!("{field} cannot be empty"));
            }
        }
        if self.version_column == self.is_deleted_column {
            return Err("version_column and is_deleted_column must be different".to_string());
        }
        for (field, value) in [
            ("max_buffer_size_bytes", self.max_buffer_size_bytes),
            ("max_rows_per_insert", self.max_rows_per_insert),
            ("max_concurrent_inserts", self.max_concurrent_inserts),
            ("threads", self.threads),
        ] {
            if value == 0 {
                return Err(format!("{field} must be greater than 0"));
            }
        }
        Ok(())
    }
}

fn default_num_parsers() -> usize {
    4
}

/// ClickHouse input connector configuration.
///
/// The connector reads a snapshot of a ClickHouse table once, with
/// `SELECT ... FORMAT ArrowStream`, and then ends its input. To keep the
/// table up to date after the snapshot, add a connector that reads the
/// changes, such as Kafka, with `start_after` set to a label of this
/// connector.
///
/// The connector reads the columns of the Feldera table by name. The
/// ClickHouse table can have more columns, which the connector ignores.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct ClickHouseReaderConfig {
    /// URL of the ClickHouse HTTP interface, e.g. `http://localhost:8123`
    /// or `https://abc.clickhouse.cloud:8443`.
    pub url: String,

    /// ClickHouse user.
    #[serde(default = "default_user")]
    #[schema(default = default_user)]
    pub user: String,

    /// Password of the ClickHouse user.
    #[serde(default)]
    pub password: Option<String>,

    /// ClickHouse database that contains `table`.
    #[serde(default = "default_database")]
    #[schema(default = default_database)]
    pub database: String,

    /// ClickHouse table to read.
    pub table: String,

    /// Optional row filter: a ClickHouse boolean expression for the `WHERE`
    /// clause of the query, e.g. `sold_date >= '2024-01-01'`.
    #[serde(default)]
    pub filter: Option<String>,

    /// Number of threads that convert the Arrow batches from ClickHouse into
    /// table rows. Defaults to `4`.
    #[serde(default = "default_num_parsers")]
    #[schema(default = default_num_parsers)]
    pub num_parsers: usize,

    /// ClickHouse [settings] for the query, for example
    /// `{"max_threads": "8"}`.
    ///
    /// [settings]: https://clickhouse.com/docs/operations/settings/settings
    #[serde(default)]
    pub settings: BTreeMap<String, String>,

    /// Read the table in one [transaction], which commits after the last row,
    /// so that the views do not show partial results. Defaults to `false`.
    ///
    /// [transaction]: https://docs.feldera.com/pipelines/transactions
    #[serde(default)]
    pub transaction: bool,
}

impl ClickHouseReaderConfig {
    pub fn validate(&self) -> Result<(), String> {
        validate_connection(&self.url, &self.user, &self.database, &self.table)?;
        if self.filter.as_ref().is_some_and(|f| f.trim().is_empty()) {
            return Err("filter cannot be empty".to_string());
        }
        if self.num_parsers == 0 {
            return Err("num_parsers must be greater than 0".to_string());
        }
        Ok(())
    }
}

impl crate::sensitive::SensitiveValues for ClickHouseWriterConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        crate::sensitive::visit_url("url", &self.url, visit);
        crate::sensitive::visit_optional("password", self.password.as_deref(), visit);
    }
}

impl crate::sensitive::SensitiveValues for ClickHouseReaderConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        crate::sensitive::visit_url("url", &self.url, visit);
        crate::sensitive::visit_optional("password", self.password.as_deref(), visit);
    }
}

#[cfg(test)]
mod tests {
    use super::{ClickHouseInsertFormat, ClickHouseReaderConfig, ClickHouseWriterConfig};

    fn config() -> ClickHouseWriterConfig {
        serde_json::from_str(r#"{"url": "http://localhost:8123", "table": "t"}"#).unwrap()
    }

    #[test]
    fn defaults() {
        let config = config();
        assert_eq!(config.user, "default");
        assert_eq!(config.database, "default");
        assert_eq!(config.version_column, "_version");
        assert_eq!(config.is_deleted_column, "_is_deleted");
        assert_eq!(config.max_retries, Some(10));
        assert_eq!(config.format, ClickHouseInsertFormat::Arrow);
        assert_eq!(config.max_rows_per_insert, 100_000);
        assert_eq!(config.max_concurrent_inserts, 4);
        assert_eq!(config.threads, 1);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn invalid() {
        let mut c = config();
        c.url = "localhost:8123".to_string();
        assert!(c.validate().unwrap_err().contains("http://"));

        let mut c = config();
        c.table = " ".to_string();
        assert_eq!(c.validate().unwrap_err(), "table cannot be empty");

        let mut c = config();
        c.is_deleted_column = c.version_column.clone();
        assert!(c.validate().unwrap_err().contains("must be different"));

        let mut c = config();
        c.max_buffer_size_bytes = 0;
        assert!(c.validate().is_err());

        let mut c = config();
        c.max_concurrent_inserts = 0;
        assert_eq!(
            c.validate().unwrap_err(),
            "max_concurrent_inserts must be greater than 0"
        );

        let mut c = config();
        c.threads = 0;
        assert_eq!(c.validate().unwrap_err(), "threads must be greater than 0");
    }

    fn reader_config() -> ClickHouseReaderConfig {
        serde_json::from_str(r#"{"url": "http://localhost:8123", "table": "t"}"#).unwrap()
    }

    #[test]
    fn reader_defaults() {
        let config = reader_config();
        assert_eq!(config.user, "default");
        assert_eq!(config.database, "default");
        assert_eq!(config.filter, None);
        assert_eq!(config.num_parsers, 4);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn reader_invalid() {
        let mut c = reader_config();
        c.url = "localhost:8123".to_string();
        assert!(c.validate().unwrap_err().contains("http://"));

        let mut c = reader_config();
        c.table = String::new();
        assert_eq!(c.validate().unwrap_err(), "table cannot be empty");

        let mut c = reader_config();
        c.filter = Some(" ".to_string());
        assert_eq!(c.validate().unwrap_err(), "filter cannot be empty");

        let mut c = reader_config();
        c.num_parsers = 0;
        assert_eq!(
            c.validate().unwrap_err(),
            "num_parsers must be greater than 0"
        );
    }
}
