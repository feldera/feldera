use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

fn default_database() -> String {
    "default".to_string()
}

fn default_user() -> String {
    "default".to_string()
}

/// Checks the settings that the connector uses to reach a table.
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

impl crate::sensitive::SensitiveValues for ClickHouseReaderConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        crate::sensitive::visit_url("url", &self.url, visit);
        crate::sensitive::visit_optional("password", self.password.as_deref(), visit);
    }
}

#[cfg(test)]
mod tests {
    use super::ClickHouseReaderConfig;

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
