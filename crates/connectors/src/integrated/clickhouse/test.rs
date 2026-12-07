//! The ClickHouse output and input connectors. The cases that use a server need a ClickHouse
//! server at `CLICKHOUSE_URL`, for example:
//!
//! ```sh
//! docker run -d -p 8123:8123 -e CLICKHOUSE_PASSWORD=clickhouse clickhouse/clickhouse-server
//! CLICKHOUSE_URL=http://localhost:8123 CLICKHOUSE_PASSWORD=clickhouse \
//!     cargo test -p static-connectors --test connector_suites clickhouse
//! ```

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};

use feldera_adapterlib::test::{
    ConnectorTestEngine, InputOptions, TestCollection, Updates, default_timeout_ms, wait,
};
use feldera_adapterlib::transport::OutputBatchType;
use feldera_types::program_schema::{ColumnType, Field, Relation};
use feldera_types::transport::clickhouse::{ClickHouseReaderConfig, ClickHouseWriterConfig};
use proptest::strategy::{Strategy, ValueTree};
use proptest::test_runner::TestRunner;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::output::next_version;
use super::quote_identifier;
use super::{ClickHouseInputEndpoint, ClickHouseOutputEndpoint};
use crate::catalog::SerBatchReader;
use crate::controller::EndpointId;
use crate::format::Encoder;
use crate::test::{
    MockInputConsumer, Service, engine_test, published_schema, read, relations, rows,
};
use crate::transport::{InputReader, IntegratedInputEndpoint};

/// The view: the columns of [`relations::basic`].
pub fn relation() -> Relation {
    relations::basic("clickhouse_rows")
}

/// The unique key of [`relation`]: `id`.
pub fn key_relation() -> Relation {
    relations::basic_key("clickhouse_key")
}

/// A view with a column of every type.
pub fn every_type_relation() -> Relation {
    relations::every_type("clickhouse_every_type")
}

/// The unique key of [`every_type_relation`]: `bigint`.
pub fn every_type_key_relation() -> Relation {
    Relation::new(
        "clickhouse_every_type_key".into(),
        vec![Field::new("bigint".into(), ColumnType::bigint(false))],
        false,
        BTreeMap::new(),
    )
}

/// ClickHouse columns for [`relation`].
const COLUMNS: &str =
    "id Int64, b Bool, i Nullable(Int64), s String, _version UInt64, _is_deleted UInt8";

/// ClickHouse columns for [`every_type_relation`].
const EVERY_TYPE_COLUMNS: &str = "bigint Int64, binary String, boolean Bool, date Date32, \
    decimal_10_3 Decimal(10, 3), double Float64, float Float32, int Int32, smallint Int16, \
    string String, unused Nullable(String), timestamp_ntz DateTime64(6), \
    timestamp_tz DateTime64(6, 'UTC'), tinyint Int8, string_array Array(String), \
    struct1 Tuple(id Int64, b Bool, i Nullable(Int64), s String), \
    struct_array Array(Tuple(id Int64, b Bool, i Nullable(Int64), s String)), \
    string_string_map Map(String, String), \
    string_struct_map Map(String, Tuple(id Int64, b Bool, i Nullable(Int64), s String)), \
    variant String, uuid UUID, _version UInt64, _is_deleted UInt8";

/// The connection settings of a connector config for `table`.
fn connection(table: &str) -> serde_json::Value {
    json!({
        "url": Service::ClickHouse.address(),
        "password": std::env::var("CLICKHOUSE_PASSWORD").ok(),
        "table": table,
    })
}

fn config(table: &str) -> ClickHouseWriterConfig {
    serde_json::from_value(connection(table)).unwrap()
}

fn endpoint(
    config: &ClickHouseWriterConfig,
    key: Option<Relation>,
    value: Relation,
) -> Result<ClickHouseOutputEndpoint, crate::ControllerError> {
    let is_index = key.is_some();
    ClickHouseOutputEndpoint::new(
        EndpointId::default(),
        "test_endpoint",
        config,
        &key,
        &value,
        Weak::new(),
        CancellationToken::new(),
        is_index,
    )
}

/// Returns `rows` of [`relation`], each with its weight, as one output batch of its index.
fn batch(engine: &dyn ConnectorTestEngine, rows: &[(Value, i64)]) -> Arc<dyn SerBatchReader> {
    let relation = relation();
    let rows = rows
        .iter()
        .map(|(row, weight)| {
            (
                *weight,
                read::arrow_form(&relation, row.clone())
                    .unwrap()
                    .to_string(),
            )
        })
        .collect::<Vec<_>>();
    let rows = rows
        .iter()
        .map(|(weight, row)| (*weight, row.as_str()))
        .collect::<Vec<_>>();
    let updates = Updates::from_json(published_schema(&relation), &rows).unwrap();
    engine
        .indexed_output_batch(
            &key_relation(),
            &relation,
            updates.rows(),
            updates.weights(),
        )
        .unwrap()
}

/// Inserts `records` as one output batch.
fn insert(
    endpoint: &mut ClickHouseOutputEndpoint,
    engine: &dyn ConnectorTestEngine,
    records: &[Value],
) -> u64 {
    let rows = records.iter().map(|r| (r.clone(), 1)).collect::<Vec<_>>();
    write(endpoint, batch(engine, &rows))
}

/// Writes `batch` as one output batch, and fails if an INSERT failed. Returns
/// the number of rows written.
fn write(endpoint: &mut ClickHouseOutputEndpoint, batch: Arc<dyn SerBatchReader>) -> u64 {
    endpoint.consumer().batch_start(0, OutputBatchType::Delta);
    endpoint.encode(batch).unwrap();
    // `batch_end` reports a failed INSERT to the controller, which tests do not have.
    if let Some(error) = endpoint.error.take() {
        panic!("INSERT failed: {error:#}");
    }
    let rows = endpoint.records_written.load(Ordering::Relaxed);
    endpoint.consumer().batch_end();
    rows
}

fn record(id: i64, s: &str) -> Value {
    json!({"id": id, "b": id % 2 == 0, "i": (id % 3 != 0).then_some(id * 1000), "s": s})
}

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

    fn create_table(&self, table: &str, columns: &str, order_by: &str) {
        self.query(&format!("DROP TABLE IF EXISTS default.{table}"));
        self.query(&format!(
            "CREATE TABLE default.{table} ({columns}) \
             ENGINE = ReplacingMergeTree(_version, _is_deleted) ORDER BY {order_by}"
        ));
    }

    /// The merged rows of a [`relation`] table, sorted by `id`.
    fn rows(&self, table: &str) -> Vec<Value> {
        self.query(&format!(
            "SELECT id, b, i, s FROM default.{table} FINAL ORDER BY id \
             FORMAT JSONEachRow SETTINGS output_format_json_quote_64bit_integers = 0"
        ))
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
    }

    /// The number of parts that INSERTs created in `table`: one per INSERT.
    fn new_parts(&self, table: &str) -> u32 {
        self.query("SYSTEM FLUSH LOGS");
        self.query(&format!(
            "SELECT count() FROM system.part_log WHERE event_type = 'NewPart' AND table_uuid = \
             (SELECT uuid FROM system.tables WHERE database = 'default' AND name = '{table}')"
        ))
        .trim()
        .parse()
        .unwrap()
    }
}

#[test]
fn quote_identifiers() {
    assert_eq!(quote_identifier("t"), "`t`");
    assert_eq!(quote_identifier("a`b"), "`a\\`b`");
    assert_eq!(quote_identifier("a\\b"), "`a\\\\b`");
}

#[test]
fn versions_increase() {
    let now = next_version(0);
    assert!(next_version(now) > now);
    // A clock that is behind the previous version does not decrease it.
    let future = now + 1_000_000_000_000;
    assert_eq!(next_version(future), future + 1);
}

#[test]
fn requires_index() {
    let err = endpoint(&config("t"), None, relation()).err().unwrap();
    assert!(
        err.to_string()
            .contains("requires the view to have a unique key")
    );
}

#[test]
fn rejects_view_column_with_metadata_name() {
    let view = Relation::new(
        "clickhouse_rows".into(),
        vec![
            Field::new("id".into(), ColumnType::bigint(false)),
            Field::new("_version".into(), ColumnType::bigint(false)),
        ],
        false,
        BTreeMap::new(),
    );
    let err = endpoint(&config("t"), Some(key_relation()), view)
        .err()
        .unwrap();
    assert!(err.to_string().contains("'_version'"), "{err}");
}

/// Inserts, updates, and deletes reach the table.
#[engine_test(serial, services(ClickHouse))]
pub fn insert_update_delete(engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    let table = "feldera_test_insert_update_delete";
    server.create_table(table, COLUMNS, "id");
    let mut endpoint = endpoint(&config(table), Some(key_relation()), relation()).unwrap();

    let records = (0..100).map(|id| record(id, "v1")).collect::<Vec<_>>();
    insert(&mut endpoint, engine, &records);
    assert_eq!(server.rows(table), records);

    // Update the even records and delete every record divisible by 5.
    let mut changes = Vec::new();
    for id in 0..100 {
        if id % 5 == 0 {
            changes.push((record(id, "v1"), -1));
        } else if id % 2 == 0 {
            changes.push((record(id, "v1"), -1));
            changes.push((record(id, "v2"), 1));
        }
    }
    write(&mut endpoint, batch(engine, &changes));
    let expected = (0..100)
        .filter(|id| id % 5 != 0)
        .map(|id| record(id, if id % 2 == 0 { "v2" } else { "v1" }))
        .collect::<Vec<_>>();
    assert_eq!(server.rows(table), expected);

    // A deleted key can be inserted again.
    insert(&mut endpoint, engine, &[record(5, "v3")]);
    assert!(server.rows(table).contains(&record(5, "v3")));
}

/// A batch larger than one INSERT is split, and the INSERTs run concurrently.
#[engine_test(serial, services(ClickHouse))]
pub fn batch_split_into_concurrent_inserts(engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    let table = "feldera_test_batch_split";
    server.create_table(table, COLUMNS, "id");
    let mut config = config(table);
    config.max_rows_per_insert = 7;
    config.max_concurrent_inserts = 3;
    let mut endpoint = endpoint(&config, Some(key_relation()), relation()).unwrap();

    let records = (0..50).map(|id| record(id, "v1")).collect::<Vec<_>>();
    insert(&mut endpoint, engine, &records);
    assert_eq!(server.rows(table), records);
    // 50 rows, 7 per INSERT.
    assert_eq!(server.new_parts(table), 8);
}

/// With `threads`, each thread writes one range of the batch's keys with its
/// own INSERTs. A range has at least `max_rows_per_insert` rows.
#[engine_test(serial, services(ClickHouse))]
pub fn threads_write_key_ranges(engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    let table = "feldera_test_threads";
    server.create_table(table, COLUMNS, "id");
    let records = (0..50).map(|id| record(id, "v1")).collect::<Vec<_>>();

    // 50 rows fit in one INSERT, so one thread writes them.
    let mut config = config(table);
    config.threads = 4;
    let mut writer = endpoint(&config, Some(key_relation()), relation()).unwrap();
    insert(&mut writer, engine, &records);
    assert_eq!(server.rows(table), records);
    assert_eq!(server.new_parts(table), 1);

    // One thread writes 50 rows in 5 INSERTs of 10. With 4 ranges of
    // about 13 rows, each range takes 2 INSERTs.
    server.create_table(table, COLUMNS, "id");
    config.max_rows_per_insert = 10;
    let mut writer = endpoint(&config, Some(key_relation()), relation()).unwrap();
    assert_eq!(insert(&mut writer, engine, &records), 50);
    assert_eq!(server.rows(table), records);
    let parts = server.new_parts(table);
    assert!(parts > 5, "{parts} INSERTs");
}

/// The connector checks the table before it writes.
#[engine_test(serial, services(ClickHouse))]
pub fn validates_table(_engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    let table = "feldera_test_validates_table";
    let config = config(table);
    server.query(&format!("DROP TABLE IF EXISTS default.{table}"));
    let err = endpoint(&config, Some(key_relation()), relation())
        .err()
        .unwrap();
    assert!(err.to_string().contains("does not exist"), "{err}");

    server.create_table(
        table,
        "id Int64, b Bool, i Nullable(Int64), _version UInt64, _is_deleted UInt8",
        "id",
    );
    let err = endpoint(&config, Some(key_relation()), relation())
        .err()
        .unwrap();
    assert!(
        err.to_string().contains("no column for view column(s) s"),
        "{err}"
    );

    server.create_table(
        table,
        "id Int64, b Bool, i Nullable(Int64), s String, _version UInt32, _is_deleted UInt8",
        "id",
    );
    let err = endpoint(&config, Some(key_relation()), relation())
        .err()
        .unwrap();
    assert!(err.to_string().contains("has type UInt32"), "{err}");
}

// ---------------------------------------------------------------- input connector

/// The table of the input connector: the columns of [`relations::basic`].
pub fn input_relation() -> Relation {
    relations::basic("clickhouse_input")
}

/// A table of the input connector with a column of every type.
pub fn input_every_type_relation() -> Relation {
    relations::every_type("clickhouse_input_every_type")
}

fn input_config(table: &str) -> ClickHouseReaderConfig {
    serde_json::from_value(connection(table)).unwrap()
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

/// Rows of every type that the output connector wrote read back the same.
#[engine_test(serial, services(ClickHouse))]
pub fn input_every_type_round_trip(engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    let rows = rows::batches(&every_type_relation(), "bigint", 1..=1, 20)
        .prop_filter("20 rows", |batches| batches[0].len() == 20)
        .new_tree(&mut TestRunner::deterministic())
        .unwrap()
        .current()[0]
        .rows()
        .clone();
    let weights = vec![1; rows.num_rows()];
    let table = "feldera_test_input_every_type";
    server.create_table(table, EVERY_TYPE_COLUMNS, "bigint");
    let mut output = endpoint(
        &config(table),
        Some(every_type_key_relation()),
        every_type_relation(),
    )
    .unwrap();
    let batch = engine
        .indexed_output_batch(
            &every_type_key_relation(),
            &every_type_relation(),
            &rows,
            &weights,
        )
        .unwrap();
    write(&mut output, batch);

    let collection =
        read_table(engine, &input_every_type_relation(), &input_config(table)).unwrap();
    assert_eq!(
        collection.zset().unwrap(),
        Updates::new(rows, weights).unwrap().zset().unwrap()
    );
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
