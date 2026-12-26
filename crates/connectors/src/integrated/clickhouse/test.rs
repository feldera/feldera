//! The ClickHouse input connector. The cases that use a server need a ClickHouse
//! server at `CLICKHOUSE_URL`, for example:
//!
//! ```sh
//! docker run -d -p 8123:8123 -e CLICKHOUSE_PASSWORD=clickhouse clickhouse/clickhouse-server
//! CLICKHOUSE_URL=http://localhost:8123 CLICKHOUSE_PASSWORD=clickhouse \
//!     cargo test -p static-connectors --test connector_suites clickhouse
//! ```

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use feldera_adapterlib::test::{
    ConnectorTestEngine, InputOptions, TestCollection, Updates, default_timeout_ms, wait,
};
use feldera_types::program_schema::Relation;
use feldera_types::transport::clickhouse::ClickHouseReaderConfig;
use serde_json::json;

use super::ClickHouseInputEndpoint;
use crate::test::{MockInputConsumer, Service, engine_test, published_schema, relations};
use crate::transport::{InputReader, IntegratedInputEndpoint};

/// A client for test setup and checks.
struct Server {
    client: reqwest::blocking::Client,
    url: String,
    password: String,
}

impl Server {
    fn new() -> Self {
        Self {
            client: reqwest::blocking::Client::new(),
            url: Service::ClickHouse.address(),
            password: std::env::var("CLICKHOUSE_PASSWORD").unwrap_or_default(),
        }
    }

    fn query(&self, sql: &str) -> String {
        let response = self
            .client
            .post(&self.url)
            .header("X-ClickHouse-User", "default")
            .header("X-ClickHouse-Key", &self.password)
            .body(sql.to_string())
            .send()
            .unwrap();
        let status = response.status();
        let text = response.text().unwrap();
        assert!(status.is_success(), "{sql}: {status}: {text}");
        text
    }
}

/// The table of the input connector: the columns of [`relations::basic`].
pub fn input_relation() -> Relation {
    relations::basic("clickhouse_input")
}

fn input_config(table: &str) -> ClickHouseReaderConfig {
    let mut config: ClickHouseReaderConfig = serde_json::from_value(json!({
        "url": Service::ClickHouse.address(),
        "table": table,
    }))
    .unwrap();
    config.password = std::env::var("CLICKHOUSE_PASSWORD").ok();
    config
}

/// Starts the input connector on `config`'s table, into a new table of
/// `relation`, and waits until it read the snapshot or reported an error.
fn start_reader(
    engine: &dyn ConnectorTestEngine,
    relation: &Relation,
    config: &ClickHouseReaderConfig,
) -> (
    Box<dyn TestCollection>,
    Box<dyn InputReader>,
    MockInputConsumer,
    Option<String>,
) {
    let collection = engine
        .input_collection(relation, &InputOptions::default())
        .unwrap();
    let consumer = MockInputConsumer::new();
    let error = Arc::new(Mutex::new(None));
    let reported = error.clone();
    consumer.on_error(Some(Box::new(move |_fatal, e| {
        *reported.lock().unwrap() = Some(format!("{e:#}"))
    })));
    let endpoint =
        ClickHouseInputEndpoint::new("test_input", config, Box::new(consumer.clone())).unwrap();
    let reader = Box::new(endpoint)
        .open(&collection.input_handle(), None)
        .unwrap();
    reader.extend();
    wait(
        || consumer.state().eoi || error.lock().unwrap().is_some(),
        default_timeout_ms(),
    )
    .expect("the input connector did not finish");
    let error = error.lock().unwrap().take();
    (collection, reader, consumer, error)
}

/// Reads `config`'s table into a new table of `relation` with the input
/// connector, and returns the table, or the error the connector reported.
fn read_table(
    engine: &dyn ConnectorTestEngine,
    relation: &Relation,
    config: &ClickHouseReaderConfig,
) -> Result<Box<dyn TestCollection>, String> {
    let (collection, reader, consumer, error) = start_reader(engine, relation, config);
    if let Some(error) = error {
        return Err(error);
    }
    consumer.set_max_batch_size(usize::MAX);
    reader.queue(false);
    reader.disconnect();
    Ok(collection)
}

/// The connector reads the columns of the table by name, ignores the others,
/// applies the filter, and parses the batches on several threads.
#[engine_test(serial, services(ClickHouse))]
pub fn input_reads_table(engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    let table = "feldera_test_input_reads_table";
    server.query(&format!("DROP TABLE IF EXISTS default.{table}"));
    server.query(&format!(
        "CREATE TABLE default.{table} (extra String, s String, i Nullable(Int64), b Bool, id Int64) \
         ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 64"
    ));
    server.query(&format!(
        "INSERT INTO default.{table} SELECT 'x', toString(number), \
         if(number % 3 = 0, NULL, number * 1000), number % 2 = 0, number FROM numbers(1000)"
    ));
    let relation = input_relation();
    let expected = |n: i64| {
        let rows = (0..n)
            .map(|id| json!({"id": id, "b": id % 2 == 0, "i": (id % 3 != 0).then_some(id * 1000), "s": id.to_string()}).to_string())
            .collect::<Vec<_>>();
        let rows = rows.iter().map(|row| (1, row.as_str())).collect::<Vec<_>>();
        Updates::from_json(published_schema(&relation), &rows)
            .unwrap()
            .zset()
            .unwrap()
    };

    let mut config = input_config(table);
    config.num_parsers = 3;
    // Many small Arrow batches: ClickHouse reads a table in blocks of at most
    // one granule.
    config.settings = BTreeMap::from([("max_block_size".to_string(), "64".to_string())]);
    let collection = read_table(engine, &relation, &config).unwrap();
    assert_eq!(collection.zset().unwrap(), expected(1000));

    config.filter = Some("id < 100".to_string());
    let collection = read_table(engine, &relation, &config).unwrap();
    assert_eq!(collection.zset().unwrap(), expected(100));
}

/// With `transaction`, the first step starts a transaction and the step
/// after the last row commits it. Without it, no step starts one.
#[engine_test(serial, services(ClickHouse))]
pub fn input_transaction(engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    let table = "feldera_test_input_transaction";
    server.query(&format!("DROP TABLE IF EXISTS default.{table}"));
    server.query(&format!(
        "CREATE TABLE default.{table} (s String, i Nullable(Int64), b Bool, id Int64) \
         ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 64"
    ));
    server.query(&format!(
        "INSERT INTO default.{table} SELECT toString(number), number, true, number \
         FROM numbers(1000)"
    ));
    let relation = input_relation();
    for transaction in [false, true] {
        let mut config = input_config(table);
        config.transaction = transaction;
        config.settings = BTreeMap::from([("max_block_size".to_string(), "64".to_string())]);
        let (collection, reader, consumer, error) = start_reader(engine, &relation, &config);
        assert_eq!(error, None);

        // One batch of 64 rows: the transaction starts, and stays open.
        consumer.set_max_batch_size(1);
        reader.queue(false);
        assert_eq!(consumer.state().transaction_in_progress, transaction);

        // The rest of the rows, then the commit.
        consumer.set_max_batch_size(usize::MAX);
        reader.queue(false);
        assert!(!consumer.state().transaction_in_progress);
        reader.disconnect();
        assert_eq!(collection.zset().unwrap().len(), 1000);
    }
}

/// A query that ClickHouse refuses is a fatal error.
#[engine_test(serial, services(ClickHouse))]
pub fn input_reports_query_error(engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    let table = "feldera_test_input_missing";
    server.query(&format!("DROP TABLE IF EXISTS default.{table}"));
    let error = read_table(engine, &input_relation(), &input_config(table))
        .err()
        .unwrap();
    assert!(error.contains("UNKNOWN_TABLE"), "{error}");
}
