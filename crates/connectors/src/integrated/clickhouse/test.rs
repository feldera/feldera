//! The ClickHouse output and input connectors. The cases that use a server need a ClickHouse
//! server at `CLICKHOUSE_URL`, for example:
//!
//! ```sh
//! docker run -d -p 8123:8123 -e CLICKHOUSE_PASSWORD=clickhouse clickhouse/clickhouse-server
//! CLICKHOUSE_URL=http://localhost:8123 CLICKHOUSE_PASSWORD=clickhouse \
//!     cargo test -p static-connectors --test connector_suites clickhouse
//! ```

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use arrow::array::{BinaryArray, Int64Array};
use arrow::compute::cast;
use arrow::datatypes::DataType;
use feldera_adapterlib::test::{ConnectorTestEngine, InputOptions, TestCollection, Updates};
use feldera_adapterlib::transport::OutputBatchType;
use feldera_types::program_schema::{ColumnType, Field, Relation};
use feldera_types::transport::clickhouse::{
    ClickHouseInsertFormat, ClickHouseReaderConfig, ClickHouseWriterConfig,
};
use proptest::strategy::{Strategy, ValueTree};
use proptest::test_runner::TestRunner;
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
use super::output::next_version;
#[cfg(test)]
use super::quote_identifier;
use super::{ClickHouseInputEndpoint, ClickHouseOutputEndpoint};
use crate::catalog::SerBatchReader;
use crate::controller::EndpointId;
use crate::format::Encoder;
use crate::test::{MockInputConsumer, engine_test, published_schema, read, relations, rows};
use crate::transport::IntegratedInputEndpoint;

const FORMATS: [ClickHouseInsertFormat; 2] =
    [ClickHouseInsertFormat::Arrow, ClickHouseInsertFormat::Json];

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

fn config(table: &str, format: ClickHouseInsertFormat) -> ClickHouseWriterConfig {
    let mut config: ClickHouseWriterConfig = serde_json::from_value(json!({
        "url": std::env::var("CLICKHOUSE_URL").unwrap_or("http://localhost:8123".to_string()),
        "table": table,
    }))
    .unwrap();
    config.password = std::env::var("CLICKHOUSE_PASSWORD").ok();
    config.format = format;
    config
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

/// Writes `batch` as one output batch, and fails if an INSERT failed.
fn write(endpoint: &mut ClickHouseOutputEndpoint, batch: Arc<dyn SerBatchReader>) {
    endpoint.consumer().batch_start(0, OutputBatchType::Delta);
    endpoint.encode(batch).unwrap();
    // `batch_end` reports a failed INSERT to the controller, which tests do not have.
    if let Some(error) = endpoint.error.take() {
        panic!("INSERT failed: {error:#}");
    }
    endpoint.consumer().batch_end();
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
            url: std::env::var("CLICKHOUSE_URL").unwrap_or("http://localhost:8123".to_string()),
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

fn table_name(case: &str, format: ClickHouseInsertFormat) -> String {
    format!("feldera_test_{case}_{format:?}").to_lowercase()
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
    let err = endpoint(
        &config("t", ClickHouseInsertFormat::Arrow),
        None,
        relation(),
    )
    .err()
    .unwrap();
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
    let err = endpoint(
        &config("t", ClickHouseInsertFormat::Arrow),
        Some(key_relation()),
        view,
    )
    .err()
    .unwrap();
    assert!(err.to_string().contains("'_version'"), "{err}");
}

/// Inserts, updates, and deletes reach the table, in both formats.
#[engine_test(serial, services(ClickHouse))]
pub fn insert_update_delete(engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    for format in FORMATS {
        let table = table_name("insert_update_delete", format);
        server.create_table(&table, COLUMNS, "id");
        let mut endpoint =
            endpoint(&config(&table, format), Some(key_relation()), relation()).unwrap();

        let records = (0..100).map(|id| record(id, "v1")).collect::<Vec<_>>();
        write(
            &mut endpoint,
            batch(
                engine,
                &records.iter().map(|r| (r.clone(), 1)).collect::<Vec<_>>(),
            ),
        );
        assert_eq!(server.rows(&table), records, "{format:?}");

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
        assert_eq!(server.rows(&table), expected, "{format:?}");

        // A deleted key can be inserted again.
        write(&mut endpoint, batch(engine, &[(record(5, "v3"), 1)]));
        assert!(server.rows(&table).contains(&record(5, "v3")), "{format:?}");
    }
}

/// A batch larger than one INSERT is split, and the INSERTs run concurrently.
#[engine_test(serial, services(ClickHouse))]
pub fn batch_split_into_concurrent_inserts(engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    for format in FORMATS {
        let table = table_name("batch_split", format);
        server.create_table(&table, COLUMNS, "id");
        let mut config = config(&table, format);
        config.max_rows_per_insert = 7;
        config.max_concurrent_inserts = 3;
        let mut endpoint = endpoint(&config, Some(key_relation()), relation()).unwrap();

        let records = (0..50).map(|id| record(id, "v1")).collect::<Vec<_>>();
        write(
            &mut endpoint,
            batch(
                engine,
                &records.iter().map(|r| (r.clone(), 1)).collect::<Vec<_>>(),
            ),
        );
        assert_eq!(server.rows(&table), records, "{format:?}");
        // 50 rows, 7 per INSERT.
        assert_eq!(server.new_parts(&table), 8, "{format:?}");
    }

    // A JSON INSERT is also split by its size in bytes.
    let table = table_name("batch_split_bytes", ClickHouseInsertFormat::Json);
    server.create_table(&table, COLUMNS, "id");
    let mut config = config(&table, ClickHouseInsertFormat::Json);
    config.max_buffer_size_bytes = 100;
    let mut endpoint = endpoint(&config, Some(key_relation()), relation()).unwrap();
    let records = (0..20).map(|id| record(id, "v1")).collect::<Vec<_>>();
    write(
        &mut endpoint,
        batch(
            engine,
            &records.iter().map(|r| (r.clone(), 1)).collect::<Vec<_>>(),
        ),
    );
    assert_eq!(server.rows(&table), records);
    assert!(server.new_parts(&table) > 1);
}

/// With `threads`, each thread writes one range of the batch's keys with its
/// own INSERTs. A range has at least `max_rows_per_insert` rows.
#[engine_test(serial, services(ClickHouse))]
pub fn threads_write_key_ranges(engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    for format in FORMATS {
        let table = table_name("threads", format);
        server.create_table(&table, COLUMNS, "id");
        let records = (0..50).map(|id| record(id, "v1")).collect::<Vec<_>>();
        let rows = records.iter().map(|r| (r.clone(), 1)).collect::<Vec<_>>();

        // 50 rows fit in one INSERT, so one thread writes them.
        let mut config = config(&table, format);
        config.threads = 4;
        let mut writer = endpoint(&config, Some(key_relation()), relation()).unwrap();
        write(&mut writer, batch(engine, &rows));
        assert_eq!(server.rows(&table), records, "{format:?}");
        assert_eq!(server.new_parts(&table), 1, "{format:?}");

        // One thread writes 50 rows in 5 INSERTs of 10. With 4 ranges of
        // about 13 rows, each range takes 2 INSERTs.
        server.create_table(&table, COLUMNS, "id");
        config.max_rows_per_insert = 10;
        let mut writer = endpoint(&config, Some(key_relation()), relation()).unwrap();
        write(&mut writer, batch(engine, &rows));
        assert_eq!(server.rows(&table), records, "{format:?}");
        let parts = server.new_parts(&table);
        assert!(parts > 5, "{format:?}: {parts} INSERTs");
        assert_eq!(writer.batch_rows, 50, "{format:?}");
    }
}

/// Rows of every type read back the same from ClickHouse whether the connector
/// wrote them as Arrow or as JSON.
#[engine_test(serial, services(ClickHouse))]
pub fn every_type_arrow_matches_json(engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    let relation = every_type_relation();
    let rows = rows::batches(&relation, "bigint", 1..=1, 20)
        .prop_filter("20 rows", |batches| batches[0].len() == 20)
        .new_tree(&mut TestRunner::deterministic())
        .unwrap()
        .current()[0]
        .rows()
        .clone();
    let weights = vec![1; rows.num_rows()];

    let mut tables: Vec<Vec<Map<String, Value>>> = Vec::new();
    for format in FORMATS {
        let table = table_name("every_type", format);
        server.create_table(&table, EVERY_TYPE_COLUMNS, "bigint");
        let mut endpoint = endpoint(
            &config(&table, format),
            Some(every_type_key_relation()),
            relation.clone(),
        )
        .unwrap();
        let batch = engine
            .indexed_output_batch(&every_type_key_relation(), &relation, &rows, &weights)
            .unwrap();
        write(&mut endpoint, batch);
        tables.push(
            server
                .query(&format!(
                    "SELECT * EXCEPT (_version) FROM default.{table} FINAL ORDER BY bigint \
                     FORMAT JSONEachRow"
                ))
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect(),
        );
    }
    assert_eq!(tables[0].len(), 20);
    assert_eq!(tables[0].len(), tables[1].len());
    let (arrow_rows, json_rows) = tables.split_at_mut(1);
    for (arrow, json) in arrow_rows[0].iter_mut().zip(json_rows[0].iter_mut()) {
        // JSON writes a binary value as an array of bytes, which a `String`
        // column keeps as text; Arrow writes the bytes. Checked below.
        arrow.remove("binary");
        json.remove("binary");
        // Arrow writes a VARIANT as JSON text. JSON writes the value itself, so
        // a `String` column cannot tell the string "1" from the number 1.
        let variant = arrow.remove("variant").unwrap();
        json.remove("variant");
        serde_json::from_str::<Value>(variant.as_str().unwrap()).unwrap();
        let differ = arrow
            .iter()
            .filter(|(column, value)| json.get(*column) != Some(*value))
            .map(|(column, value)| format!("{column}: arrow {value}, json {:?}", json.get(column)))
            .collect::<Vec<_>>();
        assert!(differ.is_empty(), "arrow and json differ: {differ:#?}");
    }

    // The bytes of each binary value, in hex, by `bigint`.
    let keys = rows
        .column_by_name("bigint")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let binary = cast(rows.column_by_name("binary").unwrap(), &DataType::Binary).unwrap();
    let binary = binary.as_any().downcast_ref::<BinaryArray>().unwrap();
    let mut expected = (0..rows.num_rows())
        .map(|i| (keys.value(i), hex(binary.value(i))))
        .collect::<Vec<_>>();
    expected.sort();
    let written = server
        .query(&format!(
            "SELECT bigint, hex(binary) FROM default.{} FINAL ORDER BY bigint FORMAT TSV",
            table_name("every_type", ClickHouseInsertFormat::Arrow)
        ))
        .lines()
        .map(|line| {
            let (key, bytes) = line.split_once('\t').unwrap();
            (key.parse().unwrap(), bytes.to_string())
        })
        .collect::<Vec<(i64, String)>>();
    assert_eq!(written, expected);
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02X}")).collect()
}

/// The connector checks the table before it writes.
#[engine_test(serial, services(ClickHouse))]
pub fn validates_table(_engine: &dyn ConnectorTestEngine) {
    let server = Server::new();
    let table = "feldera_test_validates_table";
    let config = config(table, ClickHouseInsertFormat::Arrow);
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
    let mut config: ClickHouseReaderConfig = serde_json::from_value(json!({
        "url": std::env::var("CLICKHOUSE_URL").unwrap_or("http://localhost:8123".to_string()),
        "table": table,
    }))
    .unwrap();
    config.password = std::env::var("CLICKHOUSE_PASSWORD").ok();
    config
}

/// Reads `config`'s table into a new table of `relation` with the input
/// connector, and returns the table, or the error the connector reported.
fn read_table(
    engine: &dyn ConnectorTestEngine,
    relation: &Relation,
    config: &ClickHouseReaderConfig,
) -> Result<Box<dyn TestCollection>, String> {
    let collection = engine
        .input_collection(relation, &InputOptions::default())
        .unwrap();
    let consumer = MockInputConsumer::new();
    consumer.set_max_batch_size(usize::MAX);
    let error = Arc::new(std::sync::Mutex::new(None));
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
    let deadline = Instant::now() + Duration::from_secs(60);
    while !consumer.state().eoi && error.lock().unwrap().is_none() {
        assert!(
            Instant::now() < deadline,
            "the input connector did not finish"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    if let Some(error) = error.lock().unwrap().take() {
        return Err(error);
    }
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
         ENGINE = MergeTree ORDER BY id"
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
    // Many small Arrow batches.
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
         ENGINE = MergeTree ORDER BY id"
    ));
    server.query(&format!(
        "INSERT INTO default.{table} SELECT toString(number), number, true, number \
         FROM numbers(1000)"
    ));
    let relation = input_relation();
    for transaction in [false, true] {
        let collection = engine
            .input_collection(&relation, &InputOptions::default())
            .unwrap();
        let consumer = MockInputConsumer::new();
        let mut config = input_config(table);
        config.transaction = transaction;
        config.settings = BTreeMap::from([("max_block_size".to_string(), "64".to_string())]);
        let endpoint =
            ClickHouseInputEndpoint::new("test_input", &config, Box::new(consumer.clone()))
                .unwrap();
        let reader = Box::new(endpoint)
            .open(&collection.input_handle(), None)
            .unwrap();
        reader.extend();
        let deadline = Instant::now() + Duration::from_secs(60);
        while !consumer.state().eoi {
            assert!(
                Instant::now() < deadline,
                "the input connector did not finish"
            );
            std::thread::sleep(Duration::from_millis(10));
        }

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
        &config(table, ClickHouseInsertFormat::Arrow),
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
