use super::datetime::PgValue;
use crate::{
    Controller,
    controller::MAX_CONNECTOR_ERROR_LEN,
    integrated::postgres::test::pg::{TempPgTable, TempTestStruct, pg_connect, test_circuit},
    test::{
        engine_test,
        pipeline::{PipelineTestEngine, TestCircuit},
        postgres::{SELECT_BLOCKED_PIDS, postgres_url},
        published_schema, read, relations,
    },
};
use crossbeam::channel::Receiver;
use feldera_adapterlib::test::{ZSet, wait};
use feldera_datetime::{Date, DateTime, Time};
use feldera_types::{
    adapter_stats::ConnectorHealthStatus,
    config::PipelineConfig,
    program_schema::{ColumnType, Field, Relation},
    transport::postgres::{PostgresTlsConfig, PostgresWriteMode},
};
use postgres::Row;
use rand::Rng;
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    ops::RangeInclusive,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tempfile::NamedTempFile;
use tokio::sync::Semaphore;

/// The table that most cases write: a column of each type that the Postgres output connector
/// writes, with the index [`key_relation`] on `bigint_`.
pub fn relation() -> Relation {
    let basic_struct = || ColumnType::structure(false, &relations::basic_columns());
    Relation::new(
        "postgres".into(),
        vec![
            Field::new("boolean_".into(), ColumnType::boolean(false)),
            Field::new("tinyint_".into(), ColumnType::tinyint(false)),
            Field::new("smallint_".into(), ColumnType::smallint(false)),
            Field::new("int_".into(), ColumnType::int(false)),
            Field::new("bigint_".into(), ColumnType::bigint(false)),
            Field::new("decimal_".into(), ColumnType::decimal(10, 3, false)),
            Field::new("float_".into(), ColumnType::real(false)),
            Field::new("double_".into(), ColumnType::double(false)),
            Field::new("varchar_".into(), ColumnType::varchar(false)),
            Field::new("time_".into(), ColumnType::time(false)),
            Field::new("date_".into(), ColumnType::date(false)),
            Field::new("timestamp_".into(), ColumnType::timestamp(false)),
            Field::new("variant_".into(), ColumnType::variant(false)),
            Field::new("uuid_".into(), ColumnType::uuid(false)),
            Field::new("varbinary_".into(), ColumnType::varbinary(false)),
            Field::new("struct_".into(), basic_struct()),
            Field::new(
                "string_array_".into(),
                ColumnType::array(false, ColumnType::varchar(false)),
            ),
            Field::new(
                "struct_array_".into(),
                ColumnType::array(false, basic_struct()),
            ),
            Field::new(
                "map_".into(),
                ColumnType::map(false, ColumnType::varchar(false), basic_struct()),
            ),
        ],
        false,
        BTreeMap::new(),
    )
}

/// The index of [`relation`] on `bigint_`.
pub fn key_relation() -> Relation {
    Relation::new(
        "postgres_key".into(),
        vec![Field::new("bigint_".into(), ColumnType::bigint(false))],
        false,
        BTreeMap::new(),
    )
}

/// A table with the columns of [`relations::basic`], which the input connector reads.
pub fn basic_relation() -> Relation {
    relations::basic("postgres_basic")
}

/// The index of [`basic_relation`] on `id`.
pub fn basic_key_relation() -> Relation {
    relations::basic_key("postgres_basic_key")
}

/// Returns the row of [`relation`] with `bigint_`, the string `variant` as its VARIANT, and the
/// default value of every other column, in the default JSON flavor.
fn default_record(bigint_: i64) -> Value {
    json!({
        "boolean_": false,
        "tinyint_": 0,
        "smallint_": 0,
        "int_": 0,
        "bigint_": bigint_,
        "decimal_": "0.000",
        "float_": 0.0,
        "double_": 0.0,
        "varchar_": "",
        "time_": "00:00:00",
        "date_": "1970-01-01",
        "timestamp_": "1970-01-01 00:00:00",
        "variant_": "variant",
        "uuid_": "00000000-0000-0000-0000-000000000000",
        "varbinary_": [],
        "struct_": { "id": 0, "b": false, "i": null, "s": "" },
        "string_array_": [],
        "struct_array_": [],
        "map_": {},
    })
}

/// Returns the circuit whose table `test_input1` has the columns of [`relation`] and no primary
/// key, whose view `test_output1` holds its rows, and whose index `idx` on the view is keyed by
/// `bigint_`.
fn indexed_view() -> TestCircuit {
    TestCircuit::IndexedView {
        key: key_relation(),
        relation: relation(),
        index: "idx".to_string(),
    }
}

/// Returns a random row of [`relation`] in the default JSON flavor: the time columns hold the
/// current time, and the other columns values that Postgres stores exactly.
fn random_record(rng: &mut impl Rng) -> Value {
    let now_micros = jiff::Timestamp::now().as_microsecond();
    let now = DateTime::from_epoch_micros(now_micros).unwrap();
    // A TIME column whose last digit is zero.
    let time = DateTime::from_epoch_micros(now_micros - now_micros % 10).unwrap();
    let mut map = Map::new();
    map.insert(rng.r#gen::<u32>().to_string(), random_basic_record(rng));
    json!({
        "boolean_": rng.r#gen::<bool>(),
        "tinyint_": rng.r#gen::<i8>(),
        "smallint_": rng.r#gen::<i16>(),
        "int_": rng.r#gen::<i32>(),
        "bigint_": rng.r#gen::<i64>(),
        "decimal_": decimal_text(rng.gen_range(-100..100)),
        "float_": (rng.r#gen::<f32>() * 1000.0).trunc() / 1000.0,
        "double_": (rng.r#gen::<f64>() * 1000.0).trunc() / 1000.0,
        "varchar_": rng.r#gen::<u32>().to_string(),
        "time_": time.time().format("%H:%M:%S%.f").to_string(),
        "date_": now.date().format("%Y-%m-%d").to_string(),
        "timestamp_": now.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
        "variant_": rng.r#gen::<u32>().to_string(),
        "uuid_": uuid::Uuid::new_v4().to_string(),
        "varbinary_": [rng.gen_range(0..127u8)],
        "struct_": random_basic_record(rng),
        "string_array_": [],
        "struct_array_": [random_basic_record(rng)],
        "map_": map,
    })
}

/// Returns a random row of [`relations::basic`] in the default JSON flavor.
fn random_basic_record(rng: &mut impl Rng) -> Value {
    json!({
        "id": rng.gen_range(0..i32::MAX as u32),
        "b": rng.r#gen::<bool>(),
        "i": rng.r#gen::<Option<i64>>(),
        "s": rng.r#gen::<u32>().to_string(),
    })
}

/// Returns `thousandths` as decimal text with three digits after the point.
fn decimal_text(thousandths: i64) -> String {
    let sign = if thousandths < 0 { "-" } else { "" };
    let magnitude = thousandths.unsigned_abs();
    format!("{sign}{}.{:03}", magnitude / 1000, magnitude % 1000)
}

/// Returns `count` random rows of [`relation`].
fn random_records(count: usize) -> Vec<Value> {
    let mut rng = rand::thread_rng();
    (0..count).map(|_| random_record(&mut rng)).collect()
}

/// Returns `rows`, rows of `relation` in the default JSON flavor, as a Z-set.
fn rows_zset(relation: &Relation, rows: &[Value]) -> ZSet {
    let rows: Vec<String> = rows
        .iter()
        .map(|row| read::arrow_form(relation, row.clone()).unwrap().to_string())
        .collect();
    let rows: Vec<(i64, &str)> = rows.iter().map(|row| (1, row.as_str())).collect();
    feldera_adapterlib::test::Updates::from_json(published_schema(relation), &rows)
        .unwrap()
        .zset()
        .unwrap()
}

/// Returns the `bigint_` of `row`, a row of [`relation`].
fn bigint(row: &Value) -> i64 {
    row["bigint_"].as_i64().unwrap()
}

impl TempTestStruct {
    /// Returns the value as a row of [`relations::basic`] in the default JSON flavor.
    fn record(self) -> Value {
        json!({ "id": self.id.unwrap(), "b": self.b.unwrap(), "i": self.i, "s": self.s.unwrap() })
    }
}

/// Returns `row`, a row of a table that [`TempPgTable`] created, as a row of [`relation`] in
/// the default JSON flavor.
fn row_record(row: &Row) -> Value {
    json!({
        "boolean_": row.get::<_, bool>("boolean_"),
        "tinyint_": row.get::<_, i16>("tinyint_"),
        "smallint_": row.get::<_, i16>("smallint_"),
        "int_": row.get::<_, i32>("int_"),
        "bigint_": row.get::<_, i64>("bigint_"),
        "decimal_": row.get::<_, String>("decimal_str"),
        "float_": row.get::<_, f32>("float_"),
        "double_": row.get::<_, f64>("double_"),
        "varchar_": row.get::<_, String>("varchar_"),
        "time_": row.get::<_, PgValue<Time>>("time_").0.format("%H:%M:%S%.f").to_string(),
        "date_": row.get::<_, PgValue<Date>>("date_").0.format("%Y-%m-%d").to_string(),
        "timestamp_": row
            .get::<_, PgValue<DateTime>>("timestamp_")
            .0
            .format("%Y-%m-%d %H:%M:%S%.f")
            .to_string(),
        "variant_": row.get::<_, Value>("variant_"),
        "uuid_": row.get::<_, uuid::Uuid>("uuid_").to_string(),
        "varbinary_": row.get::<_, Vec<u8>>("varbinary_"),
        "struct_": row.get::<_, TempTestStruct>("struct_").record(),
        "string_array_": row.get::<_, Vec<String>>("string_array_"),
        "struct_array_": row
            .get::<_, Vec<TempTestStruct>>("struct_array_")
            .into_iter()
            .map(TempTestStruct::record)
            .collect::<Vec<_>>(),
        "map_": row.get::<_, Value>("map_"),
    })
}

/// Returns `rows`, read from a table that [`TempPgTable`] created, as rows of [`relation`] in
/// the default JSON flavor.
fn records_of(rows: Vec<Row>) -> Vec<Value> {
    rows.iter().map(row_record).collect()
}

/// Returns `rows`, read from a table that a connector in cdc mode wrote, as rows of
/// [`relation`] in the default JSON flavor, each with its `__feldera_op`.
fn cdc_records_of(rows: Vec<Row>) -> Vec<(Value, String)> {
    rows.iter()
        .map(|row| (row_record(row), row.get::<_, String>("__feldera_op")))
        .collect()
}

/// Returns the rows of `records`, without their operations.
fn rows_only(records: &[(Value, String)]) -> Vec<Value> {
    records.iter().map(|(row, _)| row.clone()).collect()
}

/// Returns the wall-clock time in microseconds since the epoch, the unit of `__feldera_ts`.
fn now_micros() -> i64 {
    jiff::Timestamp::now().as_microsecond()
}

/// Checks that each of `rows`, read from a table that a connector in cdc mode wrote, carries a
/// `__feldera_ts` within the time window of the run that wrote it. `run_of` returns that
/// window, in microseconds since the epoch, for the row and its `__feldera_op`.
fn check_cdc_times(rows: Vec<Row>, run_of: impl Fn(&Value, &str) -> RangeInclusive<i64>) {
    for row in &rows {
        let record = row_record(row);
        let op: String = row.get("__feldera_op");
        let ts: i64 = row.get("__feldera_ts");
        let run = run_of(&record, &op);
        assert!(
            run.contains(&ts),
            "the '{op}' row {record} has __feldera_ts {ts}, outside its run {run:?}"
        );
    }
}

/// Whether `got` and `expected`, rows of [`relation`] in the default JSON flavor, hold the
/// same rows, as SQL compares them.
fn same_rows(got: &[Value], expected: &[Value]) -> bool {
    rows_zset(&relation(), got) == rows_zset(&relation(), expected)
}

pub(super) fn unique_pg_name(prefix: &str) -> String {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let max_prefix_len = 63 - suffix.len() - 1;
    let prefix = &prefix[..prefix.len().min(max_prefix_len)];

    format!("{prefix}_{suffix}")
}

/// Returns the SSL connection URL and TLS config if the SSL environment
/// variables are set (`POSTGRES_SSL_URL`, `POSTGRES_SSL_CA_LOCATION`,
/// `POSTGRES_SSL_CLIENT_LOCATION`, `POSTGRES_SSL_CLIENT_KEY_LOCATION`).
pub(super) fn postgres_ssl_config() -> (String, PostgresTlsConfig) {
    let url = std::env::var("POSTGRES_SSL_URL")
        .unwrap_or("postgres://postgres:secret@localhost:5432/postgres".to_string());
    let ssl_ca_pem = std::env::var("POSTGRES_SSL_CA_PEM").ok();
    let ssl_ca_location = std::env::var("POSTGRES_SSL_CA_LOCATION").ok();
    let ssl_client_pem = std::env::var("POSTGRES_SSL_CLIENT_CERT_PEM").ok();
    let ssl_client_location = std::env::var("POSTGRES_SSL_CLIENT_LOCATION").ok();
    let ssl_client_key = std::env::var("POSTGRES_SSL_CLIENT_KEY_PEM")
        .ok()
        .map(Into::into);
    let ssl_client_key_location = std::env::var("POSTGRES_SSL_CLIENT_KEY_LOCATION").ok();
    let ssl_certificate_chain_location =
        std::env::var("POSTGRES_SSL_CERTIFICATE_CHAIN_LOCATION").ok();
    let verify_hostname = std::env::var("POSTGRES_SSL_VERIFY_HOSTNAME")
        .ok()
        .and_then(|s| s.parse::<bool>().ok());

    (
        url,
        PostgresTlsConfig {
            ssl_ca_location,
            ssl_ca_pem,
            ssl_client_location,
            ssl_client_key_location,
            ssl_client_pem,
            ssl_client_key,
            ssl_certificate_chain_location,
            verify_hostname,
        },
    )
}

/// Returns the SSL connection URL and TLS config supported by the CDC connector.
pub(super) fn postgres_cdc_ssl_config() -> (String, PostgresTlsConfig) {
    let (url, tls) = postgres_ssl_config();
    (
        url,
        PostgresTlsConfig {
            ssl_ca_location: tls.ssl_ca_location,
            ssl_ca_pem: tls.ssl_ca_pem,
            ..Default::default()
        },
    )
}

fn test_pg_on_conflict(
    engine: &dyn PipelineTestEngine,
    on_conflict_do_nothing: bool,
    mode: PostgresWriteMode,
) {
    let table_name = unique_pg_name("test_pg_on_conflict");
    let url = postgres_url();
    let max_buffer_size_bytes = 1024;
    let timeout_ms = 120_000;

    let data: Vec<Value> = random_records(10000);
    let mut insert_file = NamedTempFile::new().unwrap();

    for datum in data.iter() {
        let row_bytes = serde_json::to_vec(&datum).unwrap();
        insert_file.as_file_mut().write_all(&row_bytes).unwrap();
        insert_file.write_all(b"\n").unwrap();
    }

    let upsert_data = data
        .clone()
        .into_iter()
        .map(|mut d| {
            d["varchar_"] = Value::from("updated");
            d
        })
        .collect::<Vec<_>>();

    let mut upsert_file = NamedTempFile::new().unwrap();

    for new in upsert_data.iter() {
        let row_bytes = serde_json::to_vec(&new).unwrap();
        upsert_file.as_file_mut().write_all(&row_bytes).unwrap();
    }

    let url_clone = url.clone();

    let get_config = |in_file: &Path| {
        serde_json::from_value(json!({
            "name": "test",
            "workers": 4,
            "inputs": {
                "ins": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "file_input",
                        "config": {
                            "path": in_file,
                        },
                    },
                    "format": {
                        "name": "json",
                        "config": {
                            "update_format": "raw",
                            "array": false
                        }
                    }
                }
            },
            "outputs": {
                "test_output1": {
                    "stream": "test_output1",
                    "transport": {
                        "name": "postgres_output",
                        "config": {
                            "uri": url_clone,
                            "table": &table_name,
                            "max_buffer_size_bytes": max_buffer_size_bytes,
                            "on_conflict_do_nothing": on_conflict_do_nothing,
                            "mode": match mode {
                                PostgresWriteMode::Materialized => "materialized",
                                PostgresWriteMode::Cdc => "cdc",
                            }
                        }
                    },
                    "index": "idx"
                }
            }
        }))
        .unwrap()
    };

    let mut table = TempPgTable::new(
        &table_name,
        url,
        matches!(mode, PostgresWriteMode::Materialized),
        &None,
    );

    let (controller, err_receiver) = test_circuit(engine, get_config(insert_file.path()));

    controller.start();

    wait(
        || match mode {
            PostgresWriteMode::Materialized => {
                let rows = table.query();

                let got = records_of(rows);

                same_rows(&got, &data) || !err_receiver.is_empty()
            }
            PostgresWriteMode::Cdc => {
                let rows = table.query();

                let got = cdc_records_of(rows);

                same_rows(&rows_only(&got), &data) && got.iter().all(|(_, op)| op == "i")
                    || !err_receiver.is_empty()
            }
        },
        timeout_ms,
    )
    .expect("timeout: failed to insert data into postgres");

    controller.stop().unwrap();

    let (controller, err_receiver) = test_circuit(engine, get_config(upsert_file.path()));

    controller.start();

    let expected = if on_conflict_do_nothing && matches!(mode, PostgresWriteMode::Materialized) {
        data
    } else {
        upsert_data
    };

    match mode {
        PostgresWriteMode::Materialized => {
            wait(
                || {
                    let rows = table.query();

                    let got = records_of(rows);

                    same_rows(&got, &expected) || !err_receiver.is_empty()
                },
                timeout_ms,
            )
            .expect("timeout: failed to update data into postgres");
        }
        PostgresWriteMode::Cdc => {
            wait(
                || {
                    let rows = table.query();

                    let got = cdc_records_of(rows);

                    let got: Vec<_> = got
                        .iter()
                        .filter(|(r, _)| r["varchar_"] == "updated")
                        .cloned()
                        .collect();

                    same_rows(&rows_only(&got), &expected) && got.iter().all(|(_, op)| op == "i")
                        || !err_receiver.is_empty()
                },
                timeout_ms,
            )
            .expect("timeout: failed to update data into postgres");
        }
    }

    controller.stop().unwrap();
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn on_conflict_do_update(engine: &dyn PipelineTestEngine) {
    test_pg_on_conflict(engine, false, PostgresWriteMode::Materialized);
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn on_conflict_do_nothing(engine: &dyn PipelineTestEngine) {
    test_pg_on_conflict(engine, true, PostgresWriteMode::Materialized);
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn insert0(engine: &dyn PipelineTestEngine) {
    pg_insert0(engine, PostgresWriteMode::Materialized);
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn insert0_cdc(engine: &dyn PipelineTestEngine) {
    pg_insert0(engine, PostgresWriteMode::Cdc);
}

fn pg_insert0(engine: &dyn PipelineTestEngine, mode: PostgresWriteMode) {
    let table_name = unique_pg_name("test_pg_insert");
    let url = postgres_url();
    let max_buffer_size_bytes = 1024;
    let timeout_ms = 120_000;

    // On average 1 record is about 590 bytes, so 2000 records produce a buffer
    // of over 1 MiB
    let data: Vec<Value> = random_records(10000);

    let mut temp_file = NamedTempFile::new().unwrap();

    for datum in data.iter() {
        let row_bytes = serde_json::to_vec(&datum).unwrap();
        let inner = &row_bytes;
        temp_file.as_file_mut().write_all(inner).unwrap();
        temp_file.write_all(b"\n").unwrap();
    }

    let config = serde_json::from_value(json!({
      "name": "test",
      "workers": 4,
      "inputs": {
        "ins": {
          "stream": "test_input1",
          "transport": {
            "name": "file_input",
            "config": {
              "path": temp_file.path(),
              "byte_size_buffer": 2097152
            }
          },
          "format": {
            "name": "json",
            "config": {
              "update_format": "raw",
              "array": false
            }
          }
        }
      },
      "outputs": {
        "test_output1": {
          "stream": "test_output1",
          "transport": {
            "name": "postgres_output",
            "config": {
              "uri": url,
              "table": &table_name,
              "max_buffer_size_bytes": max_buffer_size_bytes,
              "mode": match mode {
                  PostgresWriteMode::Materialized => "materialized",
                  PostgresWriteMode::Cdc => "cdc",
              }
            }
          },
          "index": "idx"
        }
      }
    }))
    .unwrap();

    let mut table = TempPgTable::new(
        &table_name,
        url,
        matches!(mode, PostgresWriteMode::Materialized),
        &None,
    );

    let start = now_micros();
    let (controller, err_receiver) = test_circuit(engine, config);

    controller.start();

    wait(
        || match mode {
            PostgresWriteMode::Materialized => {
                let rows = table.query();

                let got = records_of(rows);

                same_rows(&got, &data) || !err_receiver.is_empty()
            }
            PostgresWriteMode::Cdc => {
                let rows = table.query();

                let got = cdc_records_of(rows);

                same_rows(&rows_only(&got), &data) && got.iter().all(|(_, op)| op == "i")
                    || !err_receiver.is_empty()
            }
        },
        timeout_ms,
    )
    .expect("timeout: failed to insert data into postgres");

    if matches!(mode, PostgresWriteMode::Cdc) {
        let rows = table.query();
        let run = start..=now_micros();
        check_cdc_times(rows, |_, _| run.clone());
    }
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn reconnect_does_not_lose_the_batch(engine: &dyn PipelineTestEngine) {
    pg_reconnect_test(engine, "test_pg_reconnect", 1, 1);
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn reconnect_does_not_lose_the_batch_multi_thread(engine: &dyn PipelineTestEngine) {
    pg_reconnect_test(engine, "test_pg_reconnect_mt", 3, 1);
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn reconnect_survives_repeated_drops(engine: &dyn PipelineTestEngine) {
    pg_reconnect_test(engine, "test_pg_reconnect_repeat", 1, 3);
}

/// Makes the connector's database refuse new connections, and lets them through
/// again when dropped.
///
/// `ALTER DATABASE ... ALLOW_CONNECTIONS false` turns away even a superuser, so
/// it stands in for a server that is restarting or under maintenance.
///
/// It turns away every connection to the database, not only the connector's.
/// The harness gives each case a database of its own, so no other case fails.
struct RefusedConnections {
    admin: postgres::Client,
    database: String,
    refusing: bool,
}

impl RefusedConnections {
    /// Opens the connection this needs up front, so that starting to refuse is a
    /// single statement once the moment arrives.
    fn prepare(url: &str) -> Self {
        let database: String = pg_connect(url, &None)
            .query_one("SELECT current_database()", &[])
            .expect("failed to read the database name")
            .get(0);

        // ALTER DATABASE cannot run from a session connected to that database.
        let admin = pg_connect(&Self::other_database_url(url), &None);

        Self {
            admin,
            database,
            refusing: false,
        }
    }

    fn refuse(&mut self) {
        let refuse = Self::allow_connections(&self.database, false);
        self.admin
            .execute(&refuse, &[])
            .expect("failed to make the database refuse connections");
        self.refusing = true;
    }

    fn other_database_url(url: &str) -> String {
        match url::Url::parse(url) {
            Ok(mut parsed) => {
                parsed.set_path("/template1");
                parsed.to_string()
            }
            Err(_) => format!("{url}/template1"),
        }
    }

    fn allow_connections(database: &str, allow: bool) -> String {
        format!(r#"ALTER DATABASE "{database}" WITH ALLOW_CONNECTIONS {allow}"#)
    }
}

/// Restoring on drop matters: leaving the database closed would fail every later test.
impl Drop for RefusedConnections {
    fn drop(&mut self) {
        if !self.refusing {
            return;
        }
        let restore = Self::allow_connections(&self.database, true);
        self.admin
            .execute(&restore, &[])
            .expect("failed to let connections through again");
    }
}

/// A database that refuses the reconnect must be waited out, not given up on.
///
/// This is the one path in the connector that dropping a backend does not reach:
/// there the reconnect succeeds on the first try, so `retry_connecting_with_backoff` never
/// enters its error branch. Refusing connections for a few seconds forces that
/// branch, and the batch still has to arrive once they are let through.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn reconnect_waits_out_a_refusing_database(engine: &dyn PipelineTestEngine) {
    const RECORDS: usize = 3000;

    let table_name = unique_pg_name("test_pg_refused");
    let url = postgres_url();
    let verify_url = url.clone();

    let mut data: Vec<Value> = random_records(RECORDS);
    for (i, datum) in data.iter_mut().enumerate() {
        datum["bigint_"] = Value::from(i as i64);
    }
    let temp_file = write_records_to_temp_file(&data);
    let config = pg_output_test_config(temp_file.path(), &url, &table_name, 1, Some(RECORDS));

    let _table = TempPgTable::new(&table_name, url, true, &None);
    let (controller, _err_receiver) = test_circuit(engine, config);

    // Every connection the test needs has to exist before the database starts
    // turning connections away.
    let mut watcher = pg_connect(&verify_url, &None);
    let mut refused = RefusedConnections::prepare(&verify_url);

    // Close the database before the batch starts rather than once it is under
    // way. The connector connected and prepared while the controller was built,
    // and closing the database leaves an established connection alone, so this
    // costs it nothing until it has to reconnect. What it buys is that the drop
    // below no longer has to land in the stretch between the batch opening and
    // `refuse()` returning, which is a matter of milliseconds.
    refused.refuse();
    controller.start();
    assert!(
        poll_and_terminate_batch_backends(&mut watcher, &table_name),
        "never dropped the connector's connection while the database was refusing them, \
         so this test proves nothing"
    );

    // Hold the refusal until the loop has failed twice, so that it outlasts the
    // first backoff steps of one and two seconds instead of assuming they fit
    // in a sleep.
    wait(|| pg_conn_retry_failures(&controller) >= 2, 60_000)
        .expect("the reconnect loop did not fail twice, so it was never exercised");
    drop(refused);

    wait(
        || pg_total_processed_input_records(&controller) >= RECORDS as u64,
        180_000,
    )
    .expect("timeout: connector did not finish handling the input");

    let (records, _bytes) = pg_transmitted_totals(&controller);
    let fatal_error = {
        let status = controller.status();
        let outputs = status.output_status();
        outputs
            .values()
            .next()
            .expect("output endpoint")
            .fatal_error()
    };
    let _ = controller.stop();

    assert_eq!(
        pg_row_count(&verify_url, &table_name),
        RECORDS as u64,
        "rows were lost while the database refused connections"
    );
    assert_eq!(
        records, RECORDS as u64,
        "reported {records} of {RECORDS} rows as transmitted"
    );
    assert_eq!(
        fatal_error, None,
        "the connector recovered, yet the endpoint is marked as fatally failed"
    );
}

/// The pipeline must be able to stop while postgres is unreachable.
///
/// A worker waiting out a database it cannot reach sits in a backoff loop, and
/// the endpoint's drop joins that thread, so anything that keeps the loop from
/// noticing the shutdown hangs the pipeline rather than merely stalling its
/// output.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn stops_while_the_database_is_unreachable(engine: &dyn PipelineTestEngine) {
    const RECORDS: usize = 3000;
    const STOP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

    let table_name = unique_pg_name("test_pg_stop_unreachable");
    let url = postgres_url();
    let verify_url = url.clone();

    let mut data: Vec<Value> = random_records(RECORDS);
    for (i, datum) in data.iter_mut().enumerate() {
        datum["bigint_"] = Value::from(i as i64);
    }
    let temp_file = write_records_to_temp_file(&data);
    let config = pg_output_test_config(temp_file.path(), &url, &table_name, 1, Some(RECORDS));

    let _table = TempPgTable::new(&table_name, url, true, &None);
    let (controller, _err_receiver) = test_circuit(engine, config);

    // Both connections have to exist before the database starts turning them
    // away. `refused` lets connections through again when it drops, including
    // while this test unwinds, which releases the worker either way.
    let mut watcher = pg_connect(&verify_url, &None);
    let mut refused = RefusedConnections::prepare(&verify_url);

    // Close the database before the batch starts, as
    // `test_pg_reconnect_waits_out_a_refusing_database` explains.
    refused.refuse();
    controller.start();
    assert!(
        poll_and_terminate_batch_backends(&mut watcher, &table_name),
        "never dropped the connector's connection"
    );

    // The worker is in the backoff loop once a reconnect of its own has failed,
    // which is the state to ask for a stop from.
    wait(|| pg_conn_retry_failures(&controller) >= 1, 60_000)
        .expect("the worker never entered the reconnect backoff loop");

    let (stopped_sender, stopped) = crossbeam::channel::bounded(1);
    std::thread::spawn(move || {
        let _ = controller.stop();
        let _ = stopped_sender.send(());
    });

    // Wait with a deadline rather than blocking: a regression here would
    // otherwise hang the whole test run instead of failing this one test.
    assert!(
        stopped.recv_timeout(STOP_TIMEOUT).is_ok(),
        "the pipeline did not stop within {STOP_TIMEOUT:?} while postgres was unreachable"
    );
}

/// The `transmitted_records` counter still reports every row of a batch that commits.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn transmitted_records_counts_committed_rows(engine: &dyn PipelineTestEngine) {
    let table_name = unique_pg_name("test_pg_commit_count");
    let url = postgres_url();
    let verify_url = url.clone();

    let data: Vec<Value> = random_records(1000);
    let temp_file = write_records_to_temp_file(&data);
    let config = pg_output_test_config(temp_file.path(), &url, &table_name, 1, None);

    let _table = TempPgTable::new(&table_name, url, true, &None);

    let (controller, err_receiver) = test_circuit(engine, config);
    controller.start();

    wait(
        || pg_transmitted_totals(&controller).0 >= data.len() as u64 || !err_receiver.is_empty(),
        60_000,
    )
    .expect("timeout: connector did not report the committed rows");

    let (records, bytes) = pg_transmitted_totals(&controller);
    let _ = controller.stop();

    assert!(err_receiver.is_empty(), "connector reported an error");
    assert_eq!(
        records,
        data.len() as u64,
        "reported {records} of {} rows as transmitted",
        data.len()
    );
    assert!(bytes > 0, "reported 0 bytes for {records} rows");
    assert_eq!(
        pg_row_count(&verify_url, &table_name),
        records,
        "the counter and the table disagree"
    );
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn insert(engine: &dyn PipelineTestEngine) {
    let table_name = unique_pg_name("test_pg_insert");
    let url = postgres_url();
    let max_records_in_buffer = 1000;

    // On average 1 record is about 590 bytes, so 2000 records produce a buffer
    // of over 1 MiB
    let data: Vec<Value> = random_records(10000);

    let mut temp_file = NamedTempFile::new().unwrap();

    for datum in data.iter() {
        let row_bytes = serde_json::to_vec(&datum).unwrap();
        let inner = &row_bytes;
        temp_file.as_file_mut().write_all(inner).unwrap();
        temp_file.write_all(b"\n").unwrap();
    }

    let config = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": {
            "ins": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_file.path(),
                        "byte_size_buffer": 2097152
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "update_format": "raw",
                        "array": false
                    }
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "postgres_output",
                    "config": {
                        "uri": url,
                      "table": &table_name,
                        "max_records_in_buffer": max_records_in_buffer
                    }
                },
                "index": "idx"
            }
        }
    }))
    .unwrap();

    let mut table = TempPgTable::new(&table_name, url, true, &None);

    let (controller, err_receiver) = test_circuit(engine, config);

    controller.start();

    wait(
        || {
            let rows = table.query();

            let got = records_of(rows);

            same_rows(&got, &data) || !err_receiver.is_empty()
        },
        40_000,
    )
    .expect("timeout: failed to insert data into postgres");
}

// A NOT NULL DEFAULT column (served_at) omitted from the Feldera schema must be
// populated from its default, not NULL (#6694).
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn insert_omitted_default_column(engine: &dyn PipelineTestEngine) {
    let table_name = unique_pg_name("test_pg_default");
    let url = postgres_url();
    let verify_url = url.clone();
    let timeout_ms = 60_000;

    let data: Vec<Value> = random_records(100);

    let mut temp_file = NamedTempFile::new().unwrap();
    for datum in data.iter() {
        let row_bytes = serde_json::to_vec(&datum).unwrap();
        temp_file.as_file_mut().write_all(&row_bytes).unwrap();
        temp_file.write_all(b"\n").unwrap();
    }

    let config = serde_json::from_value(json!({
      "name": "test",
      "workers": 4,
      "inputs": {
        "ins": {
          "stream": "test_input1",
          "transport": { "name": "file_input", "config": { "path": temp_file.path() } },
          "format": { "name": "json", "config": { "update_format": "raw", "array": false } }
        }
      },
      "outputs": {
        "test_output1": {
          "stream": "test_output1",
          "transport": { "name": "postgres_output", "config": { "uri": url, "table": &table_name } },
          "index": "idx"
        }
      }
    }))
    .unwrap();

    // The Feldera view (`relation`) has no served_at column.
    let mut table = TempPgTable::new_with_extra_columns(
        &table_name,
        url,
        true,
        &None,
        "served_at TIMESTAMP DEFAULT now() NOT NULL",
    );

    let (controller, err_receiver) = test_circuit(engine, config);
    controller.start();

    wait(
        || {
            let got = records_of(table.query());
            same_rows(&got, &data) || !err_receiver.is_empty()
        },
        timeout_ms,
    )
    .expect("timeout: failed to insert data into postgres");

    assert!(err_receiver.is_empty(), "connector reported an error");

    // Every row's served_at was filled by the DEFAULT rather than left NULL.
    let mut client = pg_connect(&verify_url, &None);
    let rows = client
        .query(&format!("SELECT served_at FROM {table_name}"), &[])
        .expect("failed to query table");
    assert_eq!(rows.len(), data.len());
    assert!(
        rows.iter()
            .all(|r| r.get::<_, Option<PgValue<DateTime>>>("served_at").is_some()),
        "served_at should be populated by its DEFAULT"
    );
}

/// Bytes reported by the `while executing ... statement for N record(s) (M
/// bytes)` context that the connector attaches to a failed statement.
fn payload_bytes_in_error(message: &str) -> Option<usize> {
    message
        .split(" record(s) (")
        .nth(1)?
        .split(" bytes)")
        .next()?
        .parse()
        .ok()
}

/// A statement Postgres rejects must not carry the whole batch into the error
/// message.
///
/// The payload of one statement is as large as `max_buffer_size` (1 MiB by
/// default) and an endpoint retains up to `MAX_CONNECTOR_ERRORS` messages per
/// tag, so quoting the payload in full grew `/stats` and
/// `/output_endpoints/{name}/stats` past the size limit the pipeline manager
/// applies while proxying them, failing the whole request.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn error_message_is_bounded(engine: &dyn PipelineTestEngine) {
    let table_name = unique_pg_name("test_pg_errmsg");
    let url = postgres_url();

    // One record is about 590 bytes, so 10000 records fill the connector's
    // default 1 MiB buffer several times over.
    let data: Vec<Value> = random_records(10000);

    let mut temp_file = NamedTempFile::new().unwrap();
    for datum in data.iter() {
        let row_bytes = serde_json::to_vec(&datum).unwrap();
        temp_file.as_file_mut().write_all(&row_bytes).unwrap();
        temp_file.write_all(b"\n").unwrap();
    }

    let config = serde_json::from_value(json!({
      "name": "test",
      "workers": 4,
      // Step on large batches so that the connector fills its 1 MiB buffer,
      // instead of flushing a handful of records at a time.
      "min_batch_size_records": 5000,
      "max_buffering_delay_usecs": 5000000,
      "inputs": {
        "ins": {
          "stream": "test_input1",
          "transport": { "name": "file_input", "config": { "path": temp_file.path(), "byte_size_buffer": 8388608 } },
          "format": { "name": "json", "config": { "update_format": "raw", "array": false } }
        }
      },
      "outputs": {
        "test_output1": {
          "stream": "test_output1",
          "transport": { "name": "postgres_output", "config": { "uri": url, "table": &table_name } },
          "index": "idx"
        }
      }
    }))
    .unwrap();

    // `freshness_timestamp` is NOT NULL, has no DEFAULT, and is absent from the
    // Feldera view, so every INSERT the connector issues violates the
    // constraint.
    let _table = TempPgTable::new_with_extra_columns(
        &table_name,
        url,
        true,
        &None,
        "freshness_timestamp TIMESTAMP NOT NULL",
    );

    let (controller, _err_receiver) = test_circuit(engine, config);
    controller.start();

    wait(
        || {
            controller
                .status()
                .output_status()
                .values()
                .any(|endpoint| {
                    endpoint
                        .metrics
                        .num_transport_errors
                        .load(std::sync::atomic::Ordering::Relaxed)
                        > 0
                })
        },
        60_000,
    )
    .expect("timeout: connector reported no transport error");

    // Snapshot the errors and shut the pipeline down before asserting, so that a
    // failing assertion does not race the table teardown.
    let (errors, fatal_error) = {
        let status = controller.status();
        let outputs = status.output_status();
        let endpoint = outputs.values().next().expect("output endpoint");
        (
            endpoint.transport_errors.lock().unwrap().to_api_type(),
            endpoint.fatal_error(),
        )
    };
    let _ = controller.stop();

    assert!(!errors.is_empty(), "no transport error was recorded");

    for error in &errors {
        assert!(
            !error.message.contains("bytes elided"),
            "connector produced a {}-byte message that the status layer had to \
             truncate: {}",
            error.message.len(),
            error.message
        );
        assert!(
            error.message.len() <= MAX_CONNECTOR_ERROR_LEN,
            "error message is {} bytes",
            error.message.len()
        );
    }

    // Truncating must keep the diagnosis, which Postgres reports at the end of
    // the error chain: the SQLSTATE, the server's message, and the DETAIL
    // naming the offending row.
    let diagnosed = errors.iter().find(|e| e.message.contains("E23502"));
    let diagnosed = diagnosed
        .unwrap_or_else(|| panic!("no error reports the SQLSTATE: {errors:#?}"))
        .message
        .as_str();
    assert!(
        diagnosed.contains("violates not-null constraint"),
        "error drops the server's message: {diagnosed}"
    );
    assert!(
        diagnosed.contains("DETAIL: Failing row contains"),
        "error drops the server's DETAIL: {diagnosed}"
    );

    // At least one failed statement has
    // to have carried a payload far larger than the message describing it.
    let largest_payload = errors
        .iter()
        .filter_map(|e| payload_bytes_in_error(&e.message))
        .max()
        .expect("no error reports its payload size");
    assert!(
        largest_payload > 64 * 1024,
        "the connector never buffered a large batch (largest was {largest_payload} bytes), \
         so this test would pass without truncation"
    );

    // The connector drops the batch and writes the next one, so no error is
    // fatal.
    assert_eq!(fatal_error, None);
}

/// Serializes `data` as the newline-delimited JSON into a temp file the file input reads.
fn write_records_to_temp_file(data: &[Value]) -> NamedTempFile {
    let mut temp_file = NamedTempFile::new().unwrap();
    for datum in data {
        let row_bytes = serde_json::to_vec(&datum).unwrap();
        temp_file.as_file_mut().write_all(&row_bytes).unwrap();
        temp_file.write_all(b"\n").unwrap();
    }
    temp_file
}

fn pg_file_input(path: &Path) -> Value {
    json!({
        "stream": "test_input1",
        "transport": { "name": "file_input", "config": { "path": path } },
        "format": { "name": "json", "config": { "update_format": "raw", "array": false } }
    })
}

/// Pipeline that feeds the records in `path` to a postgres output connector
/// writing to `table_name` through `threads` connections.
///
/// `min_batch_size_records`, when set, makes the pipeline ingest that
/// many records in one large batch.
fn pg_output_test_config(
    path: &Path,
    url: &str,
    table_name: &str,
    threads: usize,
    min_batch_size_records: Option<usize>,
) -> PipelineConfig {
    let mut config = json!({
      "name": "test",
      "workers": 4,
      "inputs": {
        "ins": pg_file_input(path)
      },
      "outputs": {
        "test_output1": {
          "stream": "test_output1",
          "transport": { "name": "postgres_output", "config": { "uri": url, "table": table_name, "threads": threads } },
          "index": "idx"
        }
      }
    });

    if let Some(records) = min_batch_size_records {
        config["min_batch_size_records"] = json!(records);
        config["max_buffering_delay_usecs"] = json!(5_000_000);
        config["inputs"]["ins"]["transport"]["config"]["byte_size_buffer"] = json!(8_388_608);
    }

    serde_json::from_value(config).unwrap()
}

fn pg_transmitted_totals(controller: &Controller) -> (u64, u64) {
    let status = controller.status();
    let outputs = status.output_status();
    let endpoint = outputs.values().next().expect("output endpoint");
    (
        endpoint
            .metrics
            .transmitted_records
            .load(std::sync::atomic::Ordering::Relaxed),
        endpoint
            .metrics
            .transmitted_bytes
            .load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// The description of the health of the output endpoint, if it reports
/// itself as unhealthy.
fn pg_unhealthy_because(controller: &Controller) -> Option<String> {
    let status = controller.status();
    let outputs = status.output_status();
    let endpoint = outputs.values().next().expect("output endpoint");
    let health = endpoint.health.lock().unwrap().clone()?;
    matches!(health.status, ConnectorHealthStatus::Unhealthy)
        .then(|| health.description.unwrap_or_default())
}

fn pg_total_processed_input_records(controller: &Controller) -> u64 {
    let status = controller.status();
    let outputs = status.output_status();
    let endpoint = outputs.values().next().expect("output endpoint");
    endpoint
        .metrics
        .total_processed_input_records
        .load(std::sync::atomic::Ordering::Relaxed)
}

/// How many attempts of the reconnect loop have failed, from the health
/// that the connector reports.
///
/// Only `retry_connecting_with_backoff` reports an attempt number, so a
/// non-zero count means a worker lost its connection and is waiting out a
/// database it cannot reach. That is a state the tests below can wait for,
/// unlike the sleeps they used to spend guessing at it.
fn pg_conn_retry_failures(controller: &Controller) -> usize {
    let status = controller.status();
    let outputs = status.output_status();
    let endpoint = outputs.values().next().expect("output endpoint");
    let health = endpoint.health.lock().unwrap().clone();
    health
        .and_then(|health| health.description)
        .and_then(|text| {
            let (_, rest) = text.split_once("could not connect again (attempt ")?;
            rest.split_once(')')?.0.parse().ok()
        })
        .unwrap_or(0)
}

fn pg_row_count(url: &str, table_name: &str) -> u64 {
    let mut client = pg_connect(url, &None);
    let count: i64 = client
        .query_one(&format!("SELECT count(*) FROM {table_name}"), &[])
        .expect("failed to count rows")
        .get(0);
    count as u64
}

/// `transmitted_records` counts what Postgres committed, not what the connector
/// buffered.
///
/// A failing statement aborts the whole transaction, and Postgres answers the
/// following COMMIT with ROLLBACK instead of an error, so a commit that reports
/// success proves nothing on its own.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn transmitted_records_excludes_rolled_back_rows(engine: &dyn PipelineTestEngine) {
    let table_name = unique_pg_name("test_pg_rollback_count");
    let url = postgres_url();
    let verify_url = url.clone();

    let data: Vec<Value> = random_records(1000);
    let temp_file = write_records_to_temp_file(&data);
    let config = pg_output_test_config(temp_file.path(), &url, &table_name, 1, None);

    // `freshness_timestamp` is NOT NULL, has no DEFAULT, and is absent from the
    // Feldera view, so every INSERT the connector issues aborts its transaction
    // and the batch writes nothing.
    let _table = TempPgTable::new_with_extra_columns(
        &table_name,
        url,
        true,
        &None,
        "freshness_timestamp TIMESTAMP NOT NULL",
    );

    let (controller, _err_receiver) = test_circuit(engine, config);
    controller.start();

    // Wait until the connector has finished handling every record. `total_processed_input_records`
    // reports what the connector handled whether or not the write succeeded, so
    // it advances even though nothing reaches the table, which keeps the
    // assertions below from passing against counters that have yet to move.
    wait(
        || pg_total_processed_input_records(&controller) >= data.len() as u64,
        60_000,
    )
    .expect("timeout: connector did not finish handling the input");

    let (records, bytes) = pg_transmitted_totals(&controller);
    let _ = controller.stop();

    assert_eq!(
        records, 0,
        "reported {records} records as transmitted, but every transaction was rolled back"
    );
    assert_eq!(
        bytes, 0,
        "reported {bytes} bytes as transmitted, but every transaction was rolled back"
    );
    assert_eq!(
        pg_row_count(&verify_url, &table_name),
        0,
        "the table should have rejected every row"
    );
}

/// Writes 100 rows with `threads` writers while a lock holds the last key,
/// ends the session of the writer that waits for the lock one time, and
/// returns the live count at the lock in the first and in the second attempt.
fn progress_counts_before_and_after_retry(
    engine: &dyn PipelineTestEngine,
    threads: usize,
    records_per_statement: usize,
) -> [u64; 2] {
    let url = postgres_url();
    let name = unique_pg_name("test_pg_retry_progress");
    let rows: Vec<_> = (0..100).map(default_record).collect();
    let input = write_records_to_temp_file(&rows);
    let mut config = pg_output_test_config(input.path(), &url, &name, threads, Some(rows.len()));
    config.global.workers = 1;
    let output = config.outputs.get_mut("test_output1").unwrap();
    let feldera_types::config::TransportConfig::PostgresOutput(writer) =
        &mut output.connector_config.transport
    else {
        unreachable!()
    };
    writer.max_records_in_buffer = Some(records_per_statement);

    let mut table = TempPgTable::new(&name, url.clone(), true, &None);
    let (controller, _errors) = test_circuit(engine, config);
    let counter = controller
        .status()
        .output_status()
        .values()
        .next()
        .unwrap()
        .metrics
        .batch_records_written
        .clone()
        .unwrap();
    let mut lock = table.client.transaction().unwrap();
    // Hold the last key so both attempts stop at the same statement.
    lock.execute(&format!("INSERT INTO {name} (bigint_) VALUES (99)"), &[])
        .unwrap();
    controller.start();

    let mut committed_rows = 0;
    if threads == 2 {
        let mut observer = pg_connect(&url, &None);
        let count_rows = format!("SELECT count(*) FROM {name}");
        // Only the other writer can commit while the last key is locked.
        wait(
            || {
                committed_rows = observer
                    .query_one(&count_rows, &[])
                    .unwrap()
                    .get::<_, i64>(0) as u64;
                committed_rows > 0
            },
            60_000,
        )
        .expect("the other writer did not commit its rows");
    }

    let mut counts = [0; 2];
    for (attempt, count) in counts.iter_mut().enumerate() {
        let mut writer_pid = None;
        wait(
            || {
                writer_pid = lock
                    .query_opt(SELECT_BLOCKED_PIDS, &[])
                    .unwrap()
                    .map(|row| row.get::<_, i32>(0));
                writer_pid.is_some()
            },
            60_000,
        )
        .expect("writer did not reach the last key");
        *count = counter.load(Ordering::Relaxed);
        if attempt == 0 {
            let terminated: bool = lock
                .query_one(
                    "SELECT pg_terminate_backend($1, 5000)",
                    &[&writer_pid.unwrap()],
                )
                .unwrap()
                .get(0);
            assert!(terminated);
        }
    }

    lock.rollback().unwrap();
    wait(
        || pg_transmitted_totals(&controller).0 == rows.len() as u64,
        60_000,
    )
    .expect("writer did not commit the batch");
    controller.stop().unwrap();
    assert!(
        counts[0] > committed_rows,
        "the blocked writer counted no rows"
    );
    counts
}

/// The live count of the records that the current batch wrote must not keep
/// the records of an attempt whose transaction was lost.
///
/// A lock on the last key stops each attempt after it wrote 90 of 100 rows.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn progress_counter_excludes_lost_attempt(engine: &dyn PipelineTestEngine) {
    let counts = progress_counts_before_and_after_retry(engine, 1, 10);
    assert_eq!(counts, [90, 90]);
}

/// With two writers, a new attempt of one writer takes only its own rows out
/// of the live count, and keeps the rows of the other writer.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn progress_counter_keeps_other_writers_rows_on_retry(engine: &dyn PipelineTestEngine) {
    let [first, retry] = progress_counts_before_and_after_retry(engine, 2, 1);
    assert_eq!(first, 99);
    assert_eq!(retry, first);
}

/// Records reported by the `... statement for N record(s)` context that the
/// connector attaches to a failed statement.
fn records_in_error(message: &str) -> Option<usize> {
    message
        .split(" statement for ")
        .nth(1)?
        .split(" record(s)")
        .next()?
        .parse()
        .ok()
}

/// A transaction that fails partway discards the statements that already
/// succeeded, so none of the batch counts as transmitted.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn transmitted_records_excludes_rows_lost_to_a_later_failure(engine: &dyn PipelineTestEngine) {
    const RECORDS: usize = 3000;
    const REJECTED: &str = "__reject__";

    let table_name = unique_pg_name("test_pg_partial_rollback");
    let url = postgres_url();
    let verify_url = url.clone();

    // Enough records to fill the connector's 1 MiB buffer more than once, so the
    // batch issues several statements to postgres. Keys ascend and the cursor walks them in
    // order, which puts the rejected record in the last statement and leaves
    // every statement before it valid.
    let mut data: Vec<Value> = random_records(RECORDS);
    for (i, datum) in data.iter_mut().enumerate() {
        datum["bigint_"] = Value::from(i as i64);
    }
    data.last_mut().unwrap()["varchar_"] = Value::from(REJECTED);

    let temp_file = write_records_to_temp_file(&data);

    let config = serde_json::from_value(json!({
      "name": "test",
      "workers": 4,
      // Step once over the whole input, so it becomes a single transaction.
      "min_batch_size_records": RECORDS,
      "max_buffering_delay_usecs": 5000000,
      "inputs": {
        "ins": {
          "stream": "test_input1",
          "transport": { "name": "file_input", "config": { "path": temp_file.path(), "byte_size_buffer": 8388608 } },
          "format": { "name": "json", "config": { "update_format": "raw", "array": false } }
        }
      },
      "outputs": {
        "test_output1": {
          "stream": "test_output1",
          "transport": { "name": "postgres_output", "config": { "uri": url, "table": &table_name } },
          "index": "idx"
        }
      }
    }))
    .unwrap();

    let _table = TempPgTable::new_with_extra_columns(
        &table_name,
        url,
        true,
        &None,
        &format!("CHECK (varchar_ <> '{REJECTED}')"),
    );

    let (controller, _err_receiver) = test_circuit(engine, config);
    controller.start();

    wait(
        || pg_total_processed_input_records(&controller) >= RECORDS as u64,
        60_000,
    )
    .expect("timeout: connector did not finish handling the input");

    let (records, bytes) = pg_transmitted_totals(&controller);
    let errors = {
        let status = controller.status();
        let outputs = status.output_status();
        outputs
            .values()
            .next()
            .expect("output endpoint")
            .transport_errors
            .lock()
            .unwrap()
            .to_api_type()
    };
    let _ = controller.stop();

    // Guard against the test going vacuous: the rejected record has to arrive in
    // a statement that carries only part of the batch, so that an earlier
    // statement succeeded and had rows to lose.
    let failed_records = errors
        .iter()
        .filter_map(|e| records_in_error(&e.message))
        .min()
        .expect("no statement failure was reported");
    assert!(
        failed_records < RECORDS,
        "the whole batch went out as one statement of {failed_records} records, so no earlier \
         statement succeeded and this test would pass without the commit guard"
    );

    assert_eq!(
        records, 0,
        "reported {records} records as transmitted, but the transaction was rolled back"
    );
    assert_eq!(
        bytes, 0,
        "reported {bytes} bytes as transmitted, but the transaction was rolled back"
    );
    assert_eq!(
        pg_row_count(&verify_url, &table_name),
        0,
        "the aborted transaction should have left the table empty"
    );
}

/// Selects the backends that the connector under test is writing a batch
/// through, which is where the tests below inject their faults. Callers bind
/// `$1` to the pattern from [`statements_on`].
///
/// Postgres serves each connection from a process of its own, a backend, lists
/// one row per backend in `pg_stat_activity`, and terminates one on
/// `pg_terminate_backend(pid)`. That is the whole mechanism: a thread of the
/// test connects as an ordinary client and terminates the connector's backends,
/// which the connector sees as its connection dropping, taking with it the
/// transaction it was writing the batch into. The backends to terminate are the
/// ones connected to this database (`datname`), inside a transaction
/// (`xact_start`), whose latest statement is one of the connector's writes,
/// which all call `jsonb_populate_recordset` on the table under test;
/// `pg_backend_pid` excludes the injecting thread's own backend.
///
/// Matching the table keeps the fault inside the test that injects it. These
/// tests share one database, so a predicate that named only the connector's
/// statements would match another test's connector just as readily: that fails
/// a test which asked for no fault, and counts here as a fault this test landed,
/// which is worse, since the count is how these tests know their fault arrived.
///
/// `xact_start` narrows the match to a backend with a statement in flight or a
/// transaction open. It does not tell writing a statement apart from preparing
/// one: preparing puts the statement's text through the parser, which reports it
/// in `query` under a transaction of its own.
///
/// The window in which terminating a backend lands mid-batch runs from the
/// connector's first write statement until its transaction ends. It covers the
/// whole batch rather than the instant a statement is running, because Postgres
/// keeps reporting the last statement in `query` while the backend sits idle
/// inside its transaction. Terminating a backend before the window opens costs
/// the connector no more than an idle connection, or statements it prepares
/// again; terminating one after the window closes finds the batch already
/// committed. Neither exercises the reconnect path under test.
///
/// The window is measured in milliseconds, so every caller arms its terminate
/// loop before the batch starts and lets that loop do the finding. Watching for
/// the window and acting on what it saw takes a second round trip, which the
/// batch can commit inside of.
const BATCH_BACKENDS: &str = "SELECT pid FROM pg_stat_activity \
     WHERE pid <> pg_backend_pid() AND datname = current_database() \
       AND xact_start IS NOT NULL \
       AND query ILIKE '%jsonb_populate_recordset%' \
       AND query LIKE $1";

/// The pattern that matches the statements the connector writes to `table`,
/// whose name it quotes in every one of them.
fn statements_on(table: &str) -> String {
    format!("%\"{table}\"%")
}

/// Terminates every backend that the connector under test has inside a batch
/// transaction, and reports whether it found one to terminate.
///
/// Finding and terminating are one statement on purpose. The window is a matter
/// of milliseconds, so checking first and terminating in a second round trip
/// leaves a gap the batch can commit in.
pub(super) fn terminate_batch_backends(client: &mut postgres::Client, table: &str) -> bool {
    let terminated: i64 = client
        .query_one(
            &format!(
                "SELECT count(*) FROM \
                 (SELECT pg_terminate_backend(pid) FROM ({BATCH_BACKENDS}) backends) terminated"
            ),
            &[&statements_on(table)],
        )
        .map(|row| row.get(0))
        .unwrap_or(0);
    terminated > 0
}

/// Polls for up to eight seconds until it terminates a backend of the connector
/// writing to `table` inside a batch transaction.
fn poll_and_terminate_batch_backends(client: &mut postgres::Client, table: &str) -> bool {
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        if terminate_batch_backends(client, table) {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
    false
}

/// Drops the connector's connections mid-batch, `rounds` times over, and reports
/// how many rounds landed.
///
/// A round lands when it terminates a backend inside the window. A round that
/// misses ends the loop; the caller asserts on the count, so a test whose fault
/// never landed fails instead of passing.
fn terminate_connector_backends(url: &str, table: &str, rounds: usize) -> usize {
    let mut client = pg_connect(url, &None);
    let mut landed = 0;

    for _ in 0..rounds {
        if !poll_and_terminate_batch_backends(&mut client, table) {
            break;
        }
        landed += 1;
    }

    landed
}

/// Losing the connection in the middle of a batch must not lose the batch.
///
/// Reconnecting is not enough on its own: the dropped connection rolled its
/// transaction back, and the payloads that carried those rows were drained from
/// the buffers as they flushed, so the batch has to be encoded again from the
/// cursor the worker retained.
///
/// `threads` is the number of connections the connector writes through, each
/// with a transaction and a partition of the batch of its own. `kills` is how
/// many connection drops to inject, one round after another: any drop past the
/// first lands while the connector is writing the batch again.
fn pg_reconnect_test(engine: &dyn PipelineTestEngine, name: &str, threads: usize, kills: usize) {
    // Enough records per connection to fill the connector's 1 MiB buffer more
    // than once, so that statements have already written rows into the
    // transaction by the time the connection drops.
    //
    // Scale with `threads`, because the batch is split between them: sizing the
    // whole batch instead left each connection with less than a bufferful, so it
    // wrote its partition in a single statement and committed. That shrank the
    // window from 79ms to 15ms, narrow enough to miss on CI.
    let records = 3000 * threads;

    let table_name = unique_pg_name(name);
    let url = postgres_url();
    let verify_url = url.clone();

    let mut data: Vec<Value> = random_records(records);
    for (i, datum) in data.iter_mut().enumerate() {
        datum["bigint_"] = Value::from(i as i64);
    }
    let temp_file = write_records_to_temp_file(&data);

    let config = pg_output_test_config(temp_file.path(), &url, &table_name, threads, Some(records));

    let _table = TempPgTable::new(&table_name, url, true, &None);

    // Build the pipeline before arming the killer: the connector connects and
    // prepares its statements while the controller is being constructed.
    let (controller, _err_receiver) = test_circuit(engine, config);

    // The killer is the fault injector: a thread that terminates the connector's
    // backends over SQL from a connection of its own, as `BATCH_BACKENDS` describes.
    let killer_url = verify_url.clone();
    let killer_table = table_name.clone();
    let killer =
        std::thread::spawn(move || terminate_connector_backends(&killer_url, &killer_table, kills));

    controller.start();
    let landed = killer.join().expect("killer thread panicked");

    // The endpoint reports the batch as processed whether or not it wrote it, so
    // this settles the test in both outcomes.
    wait(
        || pg_total_processed_input_records(&controller) >= records as u64,
        120_000,
    )
    .expect("timeout: connector did not finish handling the input");

    let (transmitted, _bytes) = pg_transmitted_totals(&controller);
    let fatal_error = {
        let status = controller.status();
        let outputs = status.output_status();
        outputs
            .values()
            .next()
            .expect("output endpoint")
            .fatal_error()
    };
    let _ = controller.stop();

    assert_eq!(
        landed, kills,
        "landed {landed} of {kills} connection drops, so this test proves less than it should"
    );
    assert_eq!(
        pg_row_count(&verify_url, &table_name),
        records as u64,
        "rows were lost when the connection dropped"
    );
    assert_eq!(
        transmitted, records as u64,
        "reported {transmitted} of {records} rows as transmitted"
    );

    assert_eq!(
        fatal_error, None,
        "the connector recovered, yet the endpoint is marked as fatally failed"
    );
}

/// What a [`FaultyPooler`] does to the sessions of the connector.
enum PoolerFault {
    /// Pass each message to the server.
    None,
    /// A pool of one server connection in transaction mode: a transaction
    /// holds the connection until it ends, and the next `START TRANSACTION`
    /// waits for it.
    OneServerConnection(Arc<Semaphore>),
    /// The pooler cannot log in to the server. It lets a client log in, and
    /// ends the session at the first message that needs a server. PgBouncer
    /// does this for `server_login_retry` seconds after a login to the server
    /// fails.
    ServerDown,
    /// The server connection dies under the second statement that a session
    /// runs in a transaction, so the server has run a part of the batch
    /// before. This fault ends one session and then clears itself.
    ServerCrash,
    /// As `ServerCrash`, and then the fault becomes `MissingTable`, so the
    /// worker connects again while the table is not there.
    ServerCrashThenMissingTable,
    /// The table is not there, as when it was renamed. The server rejects the
    /// next statement to prepare with an error that cannot go away (SQLSTATE
    /// `42P01`), and the session stays open. This fault then clears itself.
    MissingTable,
    /// The server ends the session at the next statement that runs in a
    /// transaction, with an error of its own that is not a connection error:
    /// the idle-in-transaction timeout (SQLSTATE 25P03). This fault ends one
    /// session and then clears itself.
    SessionTimeout,
    /// The session that runs the next statement is on a server that became
    /// read-only, as the old primary is after a failover. The server rejects
    /// each statement of that session and the session stays open. This fault
    /// selects one session and then clears itself, so a new session can write.
    ReadOnlySession,
    /// Each session is on a read-only server, until the server has rejected
    /// this number of statements.
    ReadOnlyServer(usize),
    /// A different transaction holds a lock on the table for a long time. The
    /// statement timeout of the server cancels each statement that writes to
    /// the table and each statement to prepare. The session stays open.
    LockedTable,
    /// The server rejects each `SET LOCAL` that the connector sends after
    /// `BEGIN`, with this SQLSTATE and message. The session stays open.
    RejectSettings(&'static str, &'static str),
    /// As `ServerDown`, from a pooler that sends its errors with severity
    /// ERROR, as PgBouncer did before 1.16. The fault clears itself after
    /// this number of failed statements to prepare.
    OldPoolerServerDown(usize),
    /// As `ServerCrash`, and then the pooler refuses this number of logins
    /// with an error of severity ERROR that is not a connection error: too
    /// many clients (SQLSTATE 53300).
    ServerCrashThenLoginsRefused(usize),
    /// As `ServerCrash`, and then the fault becomes `RejectPassword` with
    /// the same gate.
    CrashThenRejectPassword(crossbeam::channel::Receiver<()>),
    /// The server rejects each login with `FATAL 28P01`, as after a password
    /// change, until the test drops the sender of this channel.
    RejectPassword(crossbeam::channel::Receiver<()>),
    /// The pooler refuses this number of logins, as above.
    LoginsRefused(usize),
    /// Hold a statement until the test releases it, then close the session.
    IgnoreStatement(Receiver<()>),
    /// Hold a statement until the test releases it, then send it to the server.
    HoldStatement(Receiver<()>),
    /// Close the session at the next statement and hold the next login.
    DisconnectThenIgnoreLogin(Receiver<()>),
    /// The server connection is dead under a `COMMIT`: the pooler takes the
    /// `COMMIT` and sends no answer, as PgBouncer does while the kernel sends
    /// the statement again to a server that is gone. This fault holds one
    /// session until the client closes it, for 90 seconds at most, and then
    /// clears itself.
    UnansweredCommit,
    /// The pooler sends the simple query that has this text to the server and
    /// holds the answer until a cancel request comes, for 90 seconds at most.
    /// A server that waits for a synchronous standby answers a `COMMIT` in
    /// this way: a cancel request ends the wait, and the answer is a success.
    /// This fault holds one answer and then clears itself.
    AnsweredAfterCancel(&'static str),
}

/// The state of one session of a [`FaultyPooler`].
struct PoolerSession {
    /// How many prepared statements the session has run (Bind messages).
    statements: usize,
    /// Set when `PoolerFault::ReadOnlySession` selects this session.
    read_only: bool,
}

/// An error that ends a session: severity, SQLSTATE and message. PgBouncer
/// sends these three fields for an error of its own.
const POOLER_ERROR_FIELDS: [u8; 3] = *b"SCM";

#[derive(Default)]
struct PoolerCounts {
    /// Transactions that the workers tried to start.
    starts: AtomicUsize,
    /// Sessions ended at the start of a transaction.
    transactions: AtomicUsize,
    /// Sessions ended at a statement to prepare.
    prepares: AtomicUsize,
    /// Sessions ended at a statement that ran in a transaction.
    statements: AtomicUsize,
    /// The time of each statement that a read-only server rejected.
    rejected_writes: Mutex<Vec<Instant>>,
    /// `SET LOCAL` statements that the server rejected.
    rejected_settings: AtomicUsize,
    /// Statements that wrote to a locked table.
    cancelled_writes: AtomicUsize,
    /// Statements to prepare that waited for a locked table.
    cancelled_prepares: AtomicUsize,
    /// Parse messages that the proxy sends to the server.
    forwarded_prepares: AtomicUsize,
    /// Logins that the pooler refused.
    refused_logins: AtomicUsize,
    /// Statements and logins that the proxy holds with no answer.
    unanswered_requests: AtomicUsize,
    /// Sessions with a server connection that have ended.
    ended_sessions: AtomicUsize,
    /// Requests to cancel the call of a different session, which the proxy
    /// sent to the server.
    cancel_requests: AtomicUsize,
    /// The number of the last session that logged in, from 1, and the
    /// numbers of the sessions that are logged in and not ended.
    sessions: Mutex<(usize, HashSet<usize>)>,
}

/// A TCP proxy between the connector and postgres that fails in the way
/// PgBouncer does when it loses the server.
///
/// PgBouncer reports each error of its own as a FATAL error with SQLSTATE 08P01
/// and then closes the session. Postgres alone does not send that pair, and a
/// backend that the test terminates reports 57P01. So the tests that need the
/// pair go through this proxy, which reads the messages of the connector and
/// answers one of them as PgBouncer does.
///
/// The proxy reads the protocol in plain text, so it works only for a
/// connection without TLS. Its threads end with the test process.
struct FaultyPooler {
    /// The URL of the proxy, for the connector.
    url: String,
    fault: Arc<Mutex<PoolerFault>>,
    counts: Arc<PoolerCounts>,
}

impl FaultyPooler {
    /// The protocol version that opens the startup message.
    const PROTOCOL_3_0: [u8; 4] = 196608u32.to_be_bytes();
    /// The code that opens a cancel request, which has the form of a startup
    /// message.
    const CANCEL_REQUEST: [u8; 4] = 80877102u32.to_be_bytes();

    /// Starts a proxy in front of the server at `url`.
    fn start(url: &str) -> Self {
        let mut url = url::Url::parse(url).expect("failed to parse the postgres URL");
        let server = format!(
            "{}:{}",
            url.host_str().expect("the postgres URL has no host"),
            url.port().unwrap_or(5432)
        );

        let listener = TcpListener::bind("127.0.0.1:0").expect("failed to bind the proxy");
        let port = listener.local_addr().unwrap().port();
        url.set_host(Some("127.0.0.1")).unwrap();
        url.set_port(Some(port)).unwrap();

        let fault = Arc::new(Mutex::new(PoolerFault::None));
        let counts = Arc::new(PoolerCounts::default());

        let (session_fault, session_counts) = (fault.clone(), counts.clone());
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let server = server.clone();
                let (fault, counts) = (session_fault.clone(), session_counts.clone());
                std::thread::spawn(move || Self::session(client, &server, &fault, &counts));
            }
        });

        Self {
            url: url.to_string(),
            fault,
            counts,
        }
    }

    fn set_fault(&self, fault: PoolerFault) {
        *self.fault.lock().unwrap() = fault;
    }

    /// Starts the pipeline, waits until the proxy holds a request, and checks
    /// that the pipeline then stops within 20 seconds.
    fn assert_stops_with_unanswered_request(
        &self,
        controller: Controller,
        fault: fn(Receiver<()>) -> PoolerFault,
    ) {
        let (release, held) = crossbeam::channel::bounded(0);
        self.set_fault(fault(held));
        controller.start();
        wait(
            || self.counts.unanswered_requests.load(Ordering::Relaxed) > 0,
            20_000,
        )
        .expect("the proxy did not receive the request");

        let (done, stopped) = crossbeam::channel::bounded(1);
        std::thread::spawn(move || {
            let _ = done.send(controller.stop());
        });
        let result = stopped.recv_timeout(Duration::from_secs(20));
        drop(release);
        result
            .expect("the pipeline did not stop within 20 seconds")
            .expect("the pipeline failed to stop");
    }

    /// Runs one session: copies the messages of the server to the client as
    /// they come, and reads the messages of the client one by one, to fail the
    /// session at the message that the fault selects.
    fn session(
        mut client: TcpStream,
        server_addr: &str,
        fault: &Mutex<PoolerFault>,
        counts: &PoolerCounts,
    ) {
        let held_login = match &*fault.lock().unwrap() {
            PoolerFault::DisconnectThenIgnoreLogin(release) => Some(release.clone()),
            _ => None,
        };
        if let Some(release) = held_login {
            while let Ok((_, body)) = Self::read_startup_message(&mut client) {
                if body.starts_with(&Self::PROTOCOL_3_0) {
                    counts.unanswered_requests.fetch_add(1, Ordering::Relaxed);
                    let _ = release.recv();
                    break;
                }
                // Refuse encryption so the client sends the login in plain text.
                if client.write_all(b"N").is_err() {
                    break;
                }
            }
            return;
        }

        let Ok(mut server) = TcpStream::connect(server_addr) else {
            return;
        };
        let mut from_server = server.try_clone().unwrap();
        let relay_client = Mutex::new(Some(client.try_clone().unwrap()));
        std::thread::scope(|scope| {
            scope.spawn(|| Self::relay_server_messages(&mut from_server, &relay_client));
            let _ = Self::forward_client_messages(
                &mut client,
                &mut server,
                fault,
                counts,
                &relay_client,
            );
            let _ = client.shutdown(Shutdown::Both);
            let _ = server.shutdown(Shutdown::Both);
        });
        counts.ended_sessions.fetch_add(1, Ordering::Relaxed);
    }

    /// Copies the messages of the server to the client, until one side closes.
    fn relay_server_messages(server: &mut TcpStream, relay_client: &Mutex<Option<TcpStream>>) {
        let mut bytes = [0; 8192];
        loop {
            let read = server.read(&mut bytes);
            if matches!(&read, Err(e) if e.kind() == std::io::ErrorKind::Interrupted) {
                continue;
            }
            let mut socket = relay_client.lock().unwrap();
            let Some(client) = socket.as_mut() else {
                return;
            };
            if let Ok(n) = read
                && n > 0
                && client.write_all(&bytes[..n]).is_ok()
            {
                continue;
            }
            let _ = client.shutdown(Shutdown::Both);
            socket.take();
            return;
        }
    }

    /// Reads one message that has a length and no type.
    fn read_startup_message(client: &mut TcpStream) -> std::io::Result<([u8; 4], Vec<u8>)> {
        let mut length = [0u8; 4];
        client.read_exact(&mut length)?;
        let mut body = vec![0u8; u32::from_be_bytes(length) as usize - 4];
        client.read_exact(&mut body)?;
        Ok((length, body))
    }

    /// Returns true if the proxy must close the session at this statement.
    fn end_at_statement(
        fault: &Mutex<PoolerFault>,
        counts: &PoolerCounts,
        relay_client: &Mutex<Option<TcpStream>>,
    ) -> bool {
        let (release, close) = {
            let mut fault = fault.lock().unwrap();
            match &*fault {
                PoolerFault::DisconnectThenIgnoreLogin(_) => return true,
                PoolerFault::IgnoreStatement(release) => (release.clone(), true),
                PoolerFault::HoldStatement(release) => {
                    let release = release.clone();
                    *fault = PoolerFault::None;
                    (release, false)
                }
                _ => return false,
            }
        };
        // Keep a server timeout from closing the client socket while the test holds the statement.
        let socket = relay_client.lock().unwrap();
        if socket.is_none() {
            return true;
        }
        counts.unanswered_requests.fetch_add(1, Ordering::Relaxed);
        let _ = release.recv();
        close
    }

    fn forward_client_messages(
        client: &mut TcpStream,
        server: &mut TcpStream,
        fault: &Mutex<PoolerFault>,
        counts: &PoolerCounts,
        relay_client: &Mutex<Option<TcpStream>>,
    ) -> std::io::Result<()> {
        let mut session = PoolerSession {
            statements: 0,
            read_only: false,
        };

        // The messages up to the startup message have a length and no type.
        loop {
            let (length, body) = Self::read_startup_message(client)?;
            if body.starts_with(&Self::PROTOCOL_3_0)
                && let Some(fields) = Self::refuse_login(fault)
            {
                client.write_all(&Self::error_response(&fields))?;
                counts.refused_logins.fetch_add(1, Ordering::Relaxed);
                // Close only when the client has read the error, as below.
                client.set_read_timeout(Some(std::time::Duration::from_secs(30)))?;
                let _ = client.read(&mut [0u8; 1]);
                return Ok(());
            }
            if body.starts_with(&Self::CANCEL_REQUEST) {
                // A pooler drops a cancel request for a client that is gone:
                // PgBouncer then logs "failed cancel request". It can also see
                // the end of the client session before a cancel request that
                // the client sent first, because the two use different
                // connections. So wait, and then look for the session. The
                // tests that cancel a call have one session at a time, so the
                // request is for the last session that logged in.
                let session = counts.sessions.lock().unwrap().0;
                std::thread::sleep(Duration::from_millis(100));
                if !counts.sessions.lock().unwrap().1.contains(&session) {
                    return Ok(());
                }
                counts.cancel_requests.fetch_add(1, Ordering::Relaxed);
            }
            server.write_all(&length)?;
            server.write_all(&body)?;
            if body.starts_with(&Self::PROTOCOL_3_0) {
                break;
            }
        }

        /// Keeps a session in the open sessions until it drops.
        struct OpenSession<'a>(&'a Mutex<(usize, HashSet<usize>)>, usize);
        impl Drop for OpenSession<'_> {
            fn drop(&mut self) {
                self.0.lock().unwrap().1.remove(&self.1);
            }
        }
        let _open = {
            let mut sessions = counts.sessions.lock().unwrap();
            sessions.0 += 1;
            let number = sessions.0;
            sessions.1.insert(number);
            OpenSession(&counts.sessions, number)
        };

        let mut transaction_permit = None;

        // Each later message is a type, a length that includes itself, and a body.
        loop {
            let mut header = [0u8; 5];
            client.read_exact(&mut header)?;
            let length = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
            let mut body = vec![0u8; length - 4];
            client.read_exact(&mut body)?;

            if header[0] == b'B' && Self::end_at_statement(fault, counts, relay_client) {
                return Ok(());
            }

            let sets_local = header[0] == b'Q' && body.starts_with(b"SET LOCAL");
            if let Some((sqlstate, message)) =
                Self::reject(header[0], sets_local, fault, counts, &mut session)
            {
                // The server does not get the statement. Skip the rest of the
                // request, and answer it as the server does: an error, then
                // ReadyForQuery. A simple query is one message, and an extended
                // query ends with a Sync message. A statement that runs (Bind)
                // and a `SET LOCAL` are in a transaction, which has now failed.
                let transaction_status = if header[0] == b'B' || sets_local {
                    b'E'
                } else {
                    b'I'
                };
                while !matches!(header[0], b'Q' | b'S') {
                    client.read_exact(&mut header)?;
                    let length = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
                    client.read_exact(&mut vec![0u8; length - 4])?;
                }
                client.write_all(&Self::error_response(&[
                    (b'S', "ERROR"),
                    (b'V', "ERROR"),
                    (b'C', sqlstate),
                    (b'M', message),
                ]))?;
                client.write_all(&[b'Z', 0, 0, 0, 5, transaction_status])?;
                continue;
            }

            let starts_transaction = header[0] == b'Q' && body.starts_with(b"START TRANSACTION");
            if let Some(error) =
                Self::fail(header[0], starts_transaction, fault, counts, &mut session)
            {
                // The session ends here, and the server rolls back what it held.
                client.write_all(&Self::error_response(&error))?;

                // A pooler ends the session at once. Here, the end waits for
                // the next request of the client, which the client sends
                // only after it has the error. If the end of the stream
                // reaches the client together with the error, the client
                // can report a closed connection and not the error, and the
                // connector retried a closed connection before the fix too.
                //
                // First skip the rest of this request: an extended query
                // ends with a Sync message.
                let mut message_type = header[0];
                while !matches!(message_type, b'Q' | b'S') {
                    client.read_exact(&mut header)?;
                    let length = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
                    client.read_exact(&mut vec![0u8; length - 4])?;
                    message_type = header[0];
                }

                // A pooler does not send ReadyForQuery after this error. The
                // proxy sends it, so that the client has no request without
                // an answer. A client with such a request sends nothing when
                // the connector drops it, and waits for the end of the stream.
                client.write_all(&[b'Z', 0, 0, 0, 5, b'I'])?;
                client.set_read_timeout(Some(std::time::Duration::from_secs(30)))?;
                let _ = client.read(&mut [0u8; 1]);
                return Ok(());
            }

            if starts_transaction {
                let slot = match &*fault.lock().unwrap() {
                    PoolerFault::OneServerConnection(slot) => Some(slot.clone()),
                    _ => None,
                };
                if let Some(slot) = slot {
                    // Closing the semaphore lets a held START pass during test cleanup.
                    transaction_permit = futures::executor::block_on(slot.acquire_owned()).ok();
                }
            }

            if header[0] == b'Q'
                && body.as_slice() == b"COMMIT\0"
                && Self::takes_fault(fault, |fault| {
                    matches!(fault, PoolerFault::UnansweredCommit)
                })
            {
                counts.unanswered_requests.fetch_add(1, Ordering::Relaxed);
                // The server does not get the `COMMIT`, and rolls the
                // transaction back when the client closes the session. The
                // hold has a limit, so that a test that fails can drop its
                // table, which the open transaction locks.
                client.set_read_timeout(Some(Duration::from_secs(90)))?;
                while matches!(client.read(&mut [0u8; 64]), Ok(read) if read > 0) {}
                return Ok(());
            }

            // The lock keeps the answer of the server from the client.
            let held_answer = (header[0] == b'Q'
                && Self::takes_fault(fault, |fault| {
                    matches!(fault, PoolerFault::AnsweredAfterCancel(sql)
                        if body.strip_suffix(b"\0") == Some(sql.as_bytes()))
                }))
            .then(|| relay_client.lock().unwrap());
            let cancel_requests = counts.cancel_requests.load(Ordering::Relaxed);

            server.write_all(&header)?;
            server.write_all(&body)?;
            if let Some(socket) = held_answer {
                counts.unanswered_requests.fetch_add(1, Ordering::Relaxed);
                let end = Instant::now() + Duration::from_secs(90);
                while counts.cancel_requests.load(Ordering::Relaxed) == cancel_requests
                    && Instant::now() < end
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
                drop(socket);
            }
            if header[0] == b'Q' && matches!(body.as_slice(), b"COMMIT\0" | b"ROLLBACK\0") {
                drop(transaction_permit.take());
            }
            if header[0] == b'P' {
                counts.forwarded_prepares.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Whether the fault is the one that `selects`. If it is, this clears
    /// the fault, so that it applies one time.
    fn takes_fault(fault: &Mutex<PoolerFault>, selects: impl Fn(&PoolerFault) -> bool) -> bool {
        let mut fault = fault.lock().unwrap();
        let selected = selects(&fault);
        if selected {
            *fault = PoolerFault::None;
        }
        selected
    }

    /// The fields of the error for this login, if the fault refuses it.
    fn refuse_login(fault: &Mutex<PoolerFault>) -> Option<[(u8, &'static str); 3]> {
        let gate = {
            let mut fault = fault.lock().unwrap();
            match &mut *fault {
                PoolerFault::RejectPassword(gate) => gate.clone(),
                PoolerFault::LoginsRefused(left) => {
                    *left -= 1;
                    if *left == 0 {
                        *fault = PoolerFault::None;
                    }
                    return Some([
                        (b'S', "ERROR"),
                        (b'C', "53300"),
                        (b'M', "sorry, too many clients already"),
                    ]);
                }
                _ => return None,
            }
        };
        matches!(
            gate.try_recv(),
            Err(crossbeam::channel::TryRecvError::Empty)
        )
        .then_some([
            (b'S', "FATAL"),
            (b'C', "28P01"),
            (b'M', "password authentication failed"),
        ])
    }

    /// Returns the SQLSTATE and the message of the error that the server
    /// answers to this message, if the fault selects the message. The server
    /// does not run the statement, and the session stays open.
    fn reject(
        message_type: u8,
        sets_local: bool,
        fault: &Mutex<PoolerFault>,
        counts: &PoolerCounts,
        session: &mut PoolerSession,
    ) -> Option<(&'static str, &'static str)> {
        const READ_ONLY: (&str, &str) =
            ("25006", "cannot execute INSERT in a read-only transaction");
        const CANCELLED: (&str, &str) = ("57014", "canceling statement due to statement timeout");

        let mut fault = fault.lock().unwrap();
        match (&mut *fault, message_type) {
            // Bind: the connector runs a prepared statement.
            (PoolerFault::LockedTable, b'B') => {
                counts.cancelled_writes.fetch_add(1, Ordering::Relaxed);
                return Some(CANCELLED);
            }
            // Parse: the connector prepares its statements after it logs in.
            (PoolerFault::LockedTable, b'P') => {
                counts.cancelled_prepares.fetch_add(1, Ordering::Relaxed);
                return Some(CANCELLED);
            }
            (PoolerFault::RejectSettings(sqlstate, message), _) if sets_local => {
                counts.rejected_settings.fetch_add(1, Ordering::Relaxed);
                return Some((*sqlstate, *message));
            }
            (PoolerFault::MissingTable, b'P') => {
                *fault = PoolerFault::None;
                return Some(("42P01", "relation does not exist"));
            }
            (PoolerFault::ReadOnlySession, b'B') => {
                *fault = PoolerFault::None;
                session.read_only = true;
            }
            (PoolerFault::ReadOnlyServer(left), b'B') => {
                *left -= 1;
                if *left == 0 {
                    *fault = PoolerFault::None;
                }
                counts.rejected_writes.lock().unwrap().push(Instant::now());
                return Some(READ_ONLY);
            }
            _ => (),
        }
        if session.read_only && message_type == b'B' {
            counts.rejected_writes.lock().unwrap().push(Instant::now());
            return Some(READ_ONLY);
        }
        None
    }

    /// Returns the error that ends the session at this message, if the fault
    /// selects the message. The error is a list of fields and their values.
    fn fail(
        message_type: u8,
        starts_transaction: bool,
        fault: &Mutex<PoolerFault>,
        counts: &PoolerCounts,
        session: &mut PoolerSession,
    ) -> Option<Vec<(u8, &'static str)>> {
        const SERVER_DOWN: [&str; 3] = [
            "FATAL",
            "08P01",
            "server login has been failing, cached error: \
             the database system is starting up (server_login_retry)",
        ];
        const SERVER_CRASH: [&str; 3] = ["FATAL", "08P01", "server conn crashed?"];
        const OLD_SERVER_DOWN: [&str; 3] = [
            "ERROR",
            SERVER_DOWN[1],
            "server login has been failing, try again later (server_login_retry)",
        ];

        // Bind: the connector runs a prepared statement.
        if message_type == b'B' {
            session.statements += 1;
        }
        if starts_transaction {
            counts.starts.fetch_add(1, Ordering::Relaxed);
        }

        let mut fault = fault.lock().unwrap();
        match (&mut *fault, message_type) {
            (PoolerFault::OldPoolerServerDown(_), b'Q') if starts_transaction => {
                counts.transactions.fetch_add(1, Ordering::Relaxed);
                return Some(
                    POOLER_ERROR_FIELDS
                        .into_iter()
                        .zip(OLD_SERVER_DOWN)
                        .collect(),
                );
            }
            (PoolerFault::OldPoolerServerDown(left), b'P') => {
                *left -= 1;
                if *left == 0 {
                    *fault = PoolerFault::None;
                }
                counts.prepares.fetch_add(1, Ordering::Relaxed);
                return Some(
                    POOLER_ERROR_FIELDS
                        .into_iter()
                        .zip(OLD_SERVER_DOWN)
                        .collect(),
                );
            }
            (PoolerFault::CrashThenRejectPassword(gate), b'B') if session.statements == 2 => {
                *fault = PoolerFault::RejectPassword(gate.clone());
                counts.statements.fetch_add(1, Ordering::Relaxed);
                return Some(POOLER_ERROR_FIELDS.into_iter().zip(SERVER_CRASH).collect());
            }
            (PoolerFault::ServerCrashThenLoginsRefused(logins), b'B')
                if session.statements == 2 =>
            {
                *fault = PoolerFault::LoginsRefused(*logins);
                counts.statements.fetch_add(1, Ordering::Relaxed);
                return Some(POOLER_ERROR_FIELDS.into_iter().zip(SERVER_CRASH).collect());
            }
            _ => (),
        }
        let (count, error) = match (&*fault, message_type) {
            (PoolerFault::ServerDown, b'Q') if starts_transaction => {
                (&counts.transactions, SERVER_DOWN)
            }
            // Parse: the connector prepares its statements after it logs in.
            (PoolerFault::ServerDown, b'P') => (&counts.prepares, SERVER_DOWN),
            (PoolerFault::ServerCrash, b'B') if session.statements == 2 => {
                *fault = PoolerFault::None;
                (&counts.statements, SERVER_CRASH)
            }
            (PoolerFault::ServerCrashThenMissingTable, b'B') if session.statements == 2 => {
                *fault = PoolerFault::MissingTable;
                (&counts.statements, SERVER_CRASH)
            }
            (PoolerFault::SessionTimeout, b'B') => {
                *fault = PoolerFault::None;
                counts.statements.fetch_add(1, Ordering::Relaxed);
                // A server also sends the severity that is not localized (V).
                return Some(vec![
                    (b'S', "FATAL"),
                    (b'V', "FATAL"),
                    (b'C', "25P03"),
                    (
                        b'M',
                        "terminating connection due to idle-in-transaction timeout",
                    ),
                ]);
            }
            _ => return None,
        };
        count.fetch_add(1, Ordering::Relaxed);
        Some(POOLER_ERROR_FIELDS.into_iter().zip(error).collect())
    }

    /// Encodes an ErrorResponse from fields and their values.
    fn error_response(fields_and_values: &[(u8, &str)]) -> Vec<u8> {
        let mut fields = Vec::new();
        for &(field, value) in fields_and_values {
            fields.push(field);
            fields.extend_from_slice(value.as_bytes());
            fields.push(0);
        }
        fields.push(0);

        let mut response = vec![b'E'];
        response.extend_from_slice(&(fields.len() as u32 + 4).to_be_bytes());
        response.extend(fields);
        response
    }
}

/// A role that can have one connection at a time. The role goes away with
/// this value.
struct OneConnectionRole {
    name: String,
    client: postgres::Client,
}

impl OneConnectionRole {
    const PASSWORD: &str = "feldera";

    fn new(url: &str) -> Self {
        let name = unique_pg_name("test_pg_one_connection");
        let mut client = pg_connect(url, &None);
        client
            .batch_execute(&format!(
                "CREATE ROLE {name} LOGIN PASSWORD '{}' CONNECTION LIMIT 1",
                Self::PASSWORD
            ))
            .expect("failed to create the role");
        Self { name, client }
    }
}

impl Drop for OneConnectionRole {
    fn drop(&mut self) {
        let _ = self.client.batch_execute(&format!(
            "DROP OWNED BY {name}; DROP ROLE {name}",
            name = self.name
        ));
    }
}

/// A pipeline that writes one batch of rows to a new table through a
/// [`FaultyPooler`].
struct PoolerTest {
    controller: Controller,
    pooler: FaultyPooler,
    /// The URL of the server, for the checks that must not go through the proxy.
    url: String,
    table: TempPgTable,
    records: usize,
    _input: NamedTempFile,
    _errors: crossbeam::channel::Receiver<String>,
}

impl PoolerTest {
    /// Builds the pipeline and does not start it. The connector has one
    /// writer thread.
    fn new(engine: &dyn PipelineTestEngine, name: &str, records: usize) -> Self {
        Self::with_threads(engine, name, records, 1)
    }

    /// Builds the pipeline and does not start it.
    fn with_threads(
        engine: &dyn PipelineTestEngine,
        name: &str,
        records: usize,
        threads: usize,
    ) -> Self {
        Self::build(engine, name, records, threads, None, &[])
    }

    /// Builds the pipeline and does not start it. The connector has one
    /// writer thread and the given `max_retries`.
    fn with_max_retries(
        engine: &dyn PipelineTestEngine,
        name: &str,
        records: usize,
        max_retries: u32,
    ) -> Self {
        Self::build(
            engine,
            name,
            records,
            1,
            None,
            &[("max_retries", json!(max_retries))],
        )
    }

    /// Builds the pipeline and does not start it. The connector has one
    /// writer thread, the given `response_timeout`, and the given
    /// `max_retries`, if any.
    fn with_response_timeout(
        engine: &dyn PipelineTestEngine,
        name: &str,
        records: usize,
        response_timeout: &str,
        max_retries: Option<u32>,
    ) -> Self {
        let mut settings = vec![("response_timeout", json!(response_timeout))];
        if let Some(max_retries) = max_retries {
            settings.push(("max_retries", json!(max_retries)));
        }
        Self::build(engine, name, records, 1, None, &settings)
    }

    /// Builds the pipeline and does not start it. With a `role`, the
    /// connector logs in as that role. `settings` are fields of the connector
    /// configuration.
    fn build(
        engine: &dyn PipelineTestEngine,
        name: &str,
        records: usize,
        threads: usize,
        role: Option<&OneConnectionRole>,
        settings: &[(&str, Value)],
    ) -> Self {
        let url = postgres_url();
        let mut pooler = FaultyPooler::start(&url);
        let table_name = unique_pg_name(name);
        let mut uri = url::Url::parse(&pooler.url).unwrap();
        uri.query_pairs_mut()
            .append_pair("application_name", &table_name);
        pooler.url = uri.into();

        let mut data: Vec<Value> = random_records(records);
        for (i, datum) in data.iter_mut().enumerate() {
            datum["bigint_"] = Value::from(i as i64);
        }
        let input = write_records_to_temp_file(&data);
        if let Some(role) = role {
            let mut pooler_url = url::Url::parse(&pooler.url).unwrap();
            // A URL with no database connects to the database that has the
            // name of the user. Keep the role in the database of the table.
            if pooler_url.path().trim_matches('/').is_empty() {
                let database = pooler_url.username().to_string();
                pooler_url.set_path(&database);
            }
            pooler_url.set_username(&role.name).unwrap();
            pooler_url
                .set_password(Some(OneConnectionRole::PASSWORD))
                .unwrap();
            pooler.url = pooler_url.to_string();
        }
        let mut config = pg_output_test_config(
            input.path(),
            &pooler.url,
            &table_name,
            threads,
            Some(records),
        );
        if !settings.is_empty() {
            let mut json = serde_json::to_value(&config).unwrap();
            for (field, value) in settings {
                json["outputs"]["test_output1"]["transport"]["config"][field] = value.clone();
            }
            config = serde_json::from_value(json).unwrap();
        }

        let mut table = TempPgTable::new(&table_name, url.clone(), true, &None);
        if let Some(role) = role {
            table
                .client
                .batch_execute(&format!("GRANT ALL ON TABLE {table_name} TO {}", role.name))
                .expect("failed to grant the table to the role");
        }

        // The connector logs in and prepares its statements while the
        // controller is built, so the proxy must have no fault yet.
        let (controller, errors) = test_circuit(engine, config);

        Self {
            controller,
            pooler,
            url,
            table,
            records,
            _input: input,
            _errors: errors,
        }
    }

    /// Whether the endpoint has finished the batch. It reports the batch as
    /// processed whether or not it wrote it.
    fn batch_processed(&self) -> bool {
        pg_total_processed_input_records(&self.controller) >= self.records as u64
    }

    /// Whether the endpoint reports itself as unhealthy.
    fn unhealthy(&self) -> bool {
        self.unhealthy_because().is_some()
    }

    /// The description of the health of the endpoint, if it reports itself
    /// as unhealthy.
    fn unhealthy_because(&self) -> Option<String> {
        pg_unhealthy_because(&self.controller)
    }

    /// The fatal error of the endpoint, if any.
    fn fatal_error(&self) -> Option<String> {
        let status = self.controller.status();
        let outputs = status.output_status();
        outputs
            .values()
            .next()
            .expect("output endpoint")
            .fatal_error()
    }

    /// The message of the latest error with `tag`, if any.
    fn last_error(&self, tag: &str) -> Option<String> {
        let status = self.controller.status();
        let outputs = status.output_status();
        let endpoint = outputs.values().next().expect("output endpoint");
        let errors = endpoint.transport_errors.lock().unwrap().to_api_type();
        errors
            .into_iter()
            .filter(|e| e.tag.as_deref() == Some(tag))
            .max_by_key(|e| e.index)
            .map(|e| e.message)
    }

    /// The errors that the endpoint reported.
    fn errors(&self) -> Vec<String> {
        let status = self.controller.status();
        let outputs = status.output_status();
        let endpoint = outputs.values().next().expect("output endpoint");
        let errors = endpoint.transport_errors.lock().unwrap().to_api_type();
        errors.into_iter().map(|e| e.message).collect()
    }

    /// Whether the endpoint reported an error that contains `text`, such as
    /// `E08P01` for a SQLSTATE. With a `tag`, only an error with that tag
    /// counts.
    fn saw_error(&self, text: &str, tag: Option<&str>) -> bool {
        let status = self.controller.status();
        let outputs = status.output_status();
        let endpoint = outputs.values().next().expect("output endpoint");
        let errors = endpoint.transport_errors.lock().unwrap().to_api_type();
        errors
            .iter()
            .any(|e| e.message.contains(text) && (tag.is_none() || e.tag.as_deref() == tag))
    }

    /// Waits for the endpoint to finish the batch, stops the pipeline, and
    /// checks that each row is in the table and that the connector reported
    /// no error.  The connector reports a failure that it retries, here
    /// `retried`, such as a SQLSTATE, only in its health, because it loses
    /// no data.
    fn assert_batch_arrived(self, retried: &str) {
        wait(|| self.batch_processed(), 180_000)
            .expect("timeout: connector did not finish handling the input");

        let errors = {
            let status = self.controller.status();
            let outputs = status.output_status();
            let endpoint = outputs.values().next().expect("output endpoint");
            endpoint.transport_errors.lock().unwrap().to_api_type()
        };
        assert!(
            errors.is_empty(),
            "the connector retried {retried:?} and lost no data, so it must report no error: {errors:?}"
        );
        self.assert_committed_rows();
    }

    fn assert_committed_rows(self) {
        let (transmitted, _bytes) = pg_transmitted_totals(&self.controller);
        let fatal_error = {
            let status = self.controller.status();
            let outputs = status.output_status();
            outputs
                .values()
                .next()
                .expect("output endpoint")
                .fatal_error()
        };
        let _ = self.controller.stop();

        let records = self.records as u64;
        assert_eq!(
            pg_row_count(&self.url, &self.table.name),
            records,
            "rows were lost when the pooler ended the session"
        );
        assert_eq!(
            transmitted, records,
            "reported {transmitted} of {records} rows as transmitted"
        );
        assert_eq!(
            fatal_error, None,
            "the connector recovered, yet the endpoint is marked as fatally failed"
        );
    }
}

/// The pipeline stops while a statement of the connector has no answer.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn stops_with_an_unanswered_statement(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::new(engine, "test_pg_unanswered_statement", 1);
    test.pooler
        .assert_stops_with_unanswered_request(test.controller, PoolerFault::IgnoreStatement);
}

/// The pipeline stops while a login after a lost session has no answer.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn stops_with_an_unanswered_login(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::new(engine, "test_pg_unanswered_login", 1);
    test.pooler.assert_stops_with_unanswered_request(
        test.controller,
        PoolerFault::DisconnectThenIgnoreLogin,
    );
}

/// A worker whose held statement returns after the stop writes no more
/// statements and does not commit.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn rolls_back_a_batch_after_stop(engine: &dyn PipelineTestEngine) {
    let url = postgres_url();
    let pooler = FaultyPooler::start(&url);
    let name = unique_pg_name("test_pg_stop_rollback");
    let mut table = TempPgTable::new_with_extra_columns(
        &name,
        url.clone(),
        true,
        &None,
        "write_number BIGSERIAL",
    );

    // The final flush sends the insert for key 1, then the upsert for key 2.
    let old = default_record(2);
    let mut new = old.clone();
    new["varchar_"] = json!("updated");
    let updates = [
        json!({"insert": default_record(1)}),
        json!({"delete": old}),
        json!({"insert": new}),
    ];
    let input = write_records_to_temp_file(&[json!(updates)]);
    let mut config =
        pg_output_test_config(input.path(), &pooler.url, &name, 1, Some(updates.len()));
    let input_config = &mut config.inputs.get_mut("ins").unwrap().connector_config;
    input_config.format.as_mut().unwrap().config =
        json!({"update_format": "insert_delete", "array": true});
    let (controller, _errors) = test_circuit(engine, config);

    pooler.assert_stops_with_unanswered_request(controller, PoolerFault::HoldStatement);
    wait(
        || pooler.counts.ended_sessions.load(Ordering::Relaxed) == 1,
        20_000,
    )
    .expect("the worker session did not end after the proxy released the statement");

    assert_eq!(
        pg_row_count(&url, &name),
        0,
        "the worker committed rows after the stop"
    );
    // Each statement takes one sequence value, which survives a rollback.
    let writes: Option<i64> = table
        .client
        .query_one(
            "SELECT pg_sequence_last_value(pg_get_serial_sequence($1, 'write_number')::regclass)",
            &[&name],
        )
        .expect("failed to read the write sequence")
        .get(0);
    assert_eq!(
        writes,
        Some(1),
        "only the held insert should reach PostgreSQL"
    );
}

/// A pooler that has lost the server must be waited out, also when the batch
/// has not started yet.
///
/// The session of the connector is idle between batches, so the first message
/// to fail is the one that starts the transaction of the next batch. The
/// connector then logs in to the pooler again, which works, and fails once
/// more when it prepares its statements. Each of these failures has SQLSTATE
/// 08P01, which the connector took for a permanent error: it did not connect
/// again, and it dropped the batch (issue 8014).
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn pooler_without_a_server_does_not_lose_the_batch(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::new(engine, "test_pg_pooler_down", 3000);

    test.pooler.set_fault(PoolerFault::ServerDown);
    test.controller.start();

    // Hold the fault until the connector has logged in again two times, so
    // that it lasts longer than the first wait of the reconnect loop. A
    // connector that drops the batch does not log in again: stop the wait
    // then, and let the checks below fail.
    let counts = &test.pooler.counts;
    wait(
        || counts.prepares.load(Ordering::Relaxed) >= 2 || test.batch_processed(),
        60_000,
    )
    .expect("timeout: the connector did not log in again and did not end the batch");
    assert!(
        counts.transactions.load(Ordering::Relaxed) >= 1,
        "the pooler never failed the start of a transaction, so this test proves nothing"
    );
    test.pooler.set_fault(PoolerFault::None);

    // The worker does not wait at the failed start: it writes the batch when
    // the batch ends.
    test.assert_batch_arrived("E08P01");
}

/// A server connection that dies under a statement loses the transaction, not
/// the batch.
///
/// PgBouncer reports this as SQLSTATE 08P01 too, and ends the session. The
/// connector took it for a statement that the server rejected, rolled the
/// transaction back, and dropped the batch (issue 8014).
///
/// The batch is larger than the buffer of the connector, so the session dies
/// under the second statement, after the server has run the first one. The
/// connector must write the whole batch again, not only the rest of it.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn pooler_server_crash_does_not_lose_the_batch(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::new(engine, "test_pg_pooler_crash", 3000);

    test.pooler.set_fault(PoolerFault::ServerCrash);
    test.controller.start();

    wait(|| test.batch_processed(), 180_000)
        .expect("timeout: connector did not finish handling the input");
    assert_eq!(
        test.pooler.counts.statements.load(Ordering::Relaxed),
        1,
        "the pooler never failed a statement, so this test proves nothing"
    );

    test.assert_batch_arrived("E08P01");
}

/// An error of the server that ends the session loses the transaction, not
/// the batch, whatever its SQLSTATE.
///
/// The idle-in-transaction timeout has SQLSTATE 25P03, which is not a
/// connection error. Only its severity, FATAL, tells the connector that the
/// session is gone.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn fatal_server_error_does_not_lose_the_batch(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::new(engine, "test_pg_pooler_fatal", 3000);

    test.pooler.set_fault(PoolerFault::SessionTimeout);
    test.controller.start();

    wait(|| test.batch_processed(), 180_000)
        .expect("timeout: connector did not finish handling the input");
    assert_eq!(
        test.pooler.counts.statements.load(Ordering::Relaxed),
        1,
        "the server never ended a session, so this test proves nothing"
    );

    test.assert_batch_arrived("E25P03");
}

/// A writer thread that has no rows in a batch opens no transaction, so it
/// holds no server connection of a pool.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn idle_worker_opens_no_transaction(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::with_threads(engine, "test_pg_pooler_idle_worker", 1, 2);
    test.controller.start();

    wait(|| test.batch_processed(), 60_000)
        .expect("timeout: the thread with no rows holds the batch");
    assert_eq!(
        test.pooler.counts.starts.load(Ordering::Relaxed),
        1,
        "only the worker with a row should start a transaction"
    );
    test.assert_committed_rows();
}

/// Two writer threads behind a pool of one server connection finish the
/// batch: no thread waits for the other while it holds a transaction.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn two_workers_share_one_server_connection(engine: &dyn PipelineTestEngine) {
    let mut test = PoolerTest::with_threads(engine, "test_pg_one_server", 100, 2);
    let slot = Arc::new(Semaphore::new(1));
    test.pooler
        .set_fault(PoolerFault::OneServerConnection(slot.clone()));
    test.controller.start();

    let processed = wait(|| test.batch_processed(), 30_000);
    slot.close();
    if processed.is_err() {
        test.controller.stop().unwrap();
        panic!("the workers did not finish the batch on one server connection in 30 seconds");
    }

    let writers: i64 = test
        .table
        .client
        .query_one(
            &format!("SELECT count(DISTINCT xmin::text) FROM {}", test.table.name),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(writers, 2, "both workers must commit rows");
    test.assert_committed_rows();
}

/// A session on a server that became read-only loses the transaction, not the
/// batch.
///
/// After a failover, a pooler can hold a session on the old primary. The
/// server rejects each write with SQLSTATE 25006 and the session stays open.
/// The connector took this for a statement that the server rejected, and
/// dropped the batch. It must open a new session: the old one continues to
/// answer, and each new attempt on it fails in the same way.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn read_only_session_does_not_lose_the_batch(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::new(engine, "test_pg_pooler_read_only", 3000);

    test.pooler.set_fault(PoolerFault::ReadOnlySession);
    test.controller.start();

    wait(|| test.batch_processed(), 180_000)
        .expect("timeout: connector did not finish handling the input");

    // The read-only session rejects each statement that it gets, so more than
    // one rejected statement means that the connector used the session again.
    assert_eq!(
        test.pooler.counts.rejected_writes.lock().unwrap().len(),
        1,
        "the connector must use the read-only session for one statement only"
    );

    test.assert_batch_arrived("E25006");
}

/// A new connection must not need a second connection slot.
///
/// The server or a pooler can limit the connections of the role of the
/// connector. If the worker logs in again while its old session is open, the
/// server refuses the login for as long as the old session stays, and the
/// worker waits for a connection with no end.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn reconnect_needs_no_second_connection_slot(engine: &dyn PipelineTestEngine) {
    let role = OneConnectionRole::new(&postgres_url());
    let test = PoolerTest::build(engine, "test_pg_pooler_one_slot", 3000, 1, Some(&role), &[]);

    test.pooler.set_fault(PoolerFault::ReadOnlySession);
    test.controller.start();

    wait(|| test.batch_processed(), 60_000)
        .expect("timeout: the connector did not get a new connection");

    test.assert_batch_arrived("E25006");
}

/// A server that stays read-only must be waited out, with no limit on the
/// attempts when `max_retries` is not set.
///
/// Each new session is read-only too, so a new connection alone does not
/// help. The connector must wait between the attempts, and must not stop at
/// 10 attempts, the limit before `max_retries`.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn read_only_server_is_waited_out(engine: &dyn PipelineTestEngine) {
    read_only_server_is_waited_out_with_threads(engine, 1);
}

/// As [`read_only_server_is_waited_out`], with two writer threads. A thread
/// that commits its part must not report the connector as healthy while the
/// other thread retries, and the connector is healthy at the end.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn read_only_server_is_waited_out_by_two_threads(engine: &dyn PipelineTestEngine) {
    read_only_server_is_waited_out_with_threads(engine, 2);
}

fn read_only_server_is_waited_out_with_threads(engine: &dyn PipelineTestEngine, threads: usize) {
    /// The first attempt and 10 new attempts: one more than the limit of
    /// before.
    const REJECTED_ATTEMPTS: usize = 11;

    let test = PoolerTest::with_threads(
        engine,
        &format!("test_pg_pooler_read_only_wait_{threads}"),
        3000,
        threads,
    );

    test.pooler
        .set_fault(PoolerFault::ReadOnlyServer(REJECTED_ATTEMPTS));
    test.controller.start();

    let mut was_unhealthy = false;
    wait(
        || {
            was_unhealthy |= test.unhealthy();
            test.batch_processed()
        },
        180_000,
    )
    .expect("timeout: connector did not finish handling the input");
    assert!(
        was_unhealthy,
        "the connector did not report itself as unhealthy while it could not write"
    );
    assert!(
        !test.unhealthy(),
        "the connector wrote the batch, yet it still reports itself as unhealthy"
    );

    // An attempt stops at the first statement that the server rejects. With
    // one thread, the connector waits 0, 0, 1, 2 ... 8 seconds before the 10
    // new attempts. With two, the threads share the rejections, so check
    // only that the rejections were not all at once.
    let rejected = test.pooler.counts.rejected_writes.lock().unwrap().clone();
    assert_eq!(rejected.len(), REJECTED_ATTEMPTS);
    let waited = rejected[REJECTED_ATTEMPTS - 1] - rejected[0];
    let min_wait = if threads == 1 { 36 } else { 3 };
    assert!(
        waited >= Duration::from_secs(min_wait),
        "the connector made {REJECTED_ATTEMPTS} attempts in {waited:?}, so it did not \
         wait between them"
    );

    test.assert_batch_arrived("E25006");
}

/// A server that answers and does not prepare the statements uses the attempts
/// to write the batch, so the worker gives up at the limit that `max_retries`
/// sets.
///
/// The worker waits with no limit for a server or a pooler that is not
/// available. A server that cancels each statement is available, so a wait
/// with no limit would hold the output of the pipeline for as long as the
/// cause stays, for example a lock that is never released.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn prepare_failure_on_an_open_session_uses_the_attempts(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::with_max_retries(engine, "test_pg_pooler_locked", 100, 9);

    test.pooler.set_fault(PoolerFault::LockedTable);
    test.controller.start();

    // The waits between the 10 attempts add up to 36 seconds.
    wait(|| test.batch_processed(), 120_000)
        .expect("timeout: the connector did not give up on the batch");

    let fatal_error = test.fatal_error();
    let batch_error = test.last_error("pg_batch_end");
    let errors = test.errors();
    let _ = test.controller.stop();
    // Only the dropped batch is an error.  The failed attempts before it lose
    // no data.
    assert_eq!(errors.len(), 1, "{errors:?}");

    // The first attempt runs one statement. Each of the 9 new attempts stops
    // at the first statement that the server does not prepare.
    let counts = &test.pooler.counts;
    assert_eq!(counts.cancelled_writes.load(Ordering::Relaxed), 1);
    assert_eq!(counts.cancelled_prepares.load(Ordering::Relaxed), 9);

    // The last attempt failed at the prepare, so the cause is the prepare
    // error, not the error of the first write.
    // The connector writes the next batch, so the error is not fatal.
    assert_eq!(fatal_error, None);
    let batch_error = batch_error.expect("the connector must report the batch that it dropped");
    assert!(
        batch_error.contains("after 10 attempts")
            && batch_error.contains("E57014")
            && batch_error.contains("error preparing statements"),
        "the error must give the number of attempts and the cause: {batch_error}"
    );
    assert_eq!(pg_row_count(&test.url, &test.table.name), 0);
}

/// With `max_retries` set to 0, the first failure drops the batch, with no
/// new attempt and no wait.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn zero_max_retries_drops_the_batch_at_the_first_failure(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::with_max_retries(engine, "test_pg_pooler_no_retry", 100, 0);

    test.pooler.set_fault(PoolerFault::ReadOnlyServer(5));
    test.controller.start();

    wait(|| test.batch_processed(), 10_000)
        .expect("timeout: the connector did not drop the batch at once");

    let fatal_error = test.fatal_error();
    let batch_error = test.last_error("pg_batch_end");
    let _ = test.controller.stop();

    assert_eq!(test.pooler.counts.rejected_writes.lock().unwrap().len(), 1);
    // The connector writes the next batch, so the error is not fatal.
    assert_eq!(fatal_error, None);
    let batch_error = batch_error.expect("the connector must report the batch that it dropped");
    assert!(
        batch_error.contains("after 1 attempt,") && batch_error.contains("E25006"),
        "{batch_error}"
    );
    assert_eq!(pg_row_count(&test.url, &test.table.name), 0);
}

/// Rejects each `SET LOCAL` with `sqlstate` and `message`, and checks that the
/// connector drops the batch after `max_retries` + 1 attempts. Returns the
/// error that reports the batch.
fn settings_rejected(
    engine: &dyn PipelineTestEngine,
    name: &str,
    max_retries: u32,
    sqlstate: &'static str,
    message: &'static str,
) -> String {
    let test = PoolerTest::with_max_retries(engine, name, 100, max_retries);

    test.pooler
        .set_fault(PoolerFault::RejectSettings(sqlstate, message));
    test.controller.start();

    let dropped = wait(|| test.batch_processed(), 20_000);
    let fatal_error = test.fatal_error();
    let batch_error = test.last_error("pg_batch_end");
    let _ = test.controller.stop();
    dropped.expect("timeout: the connector did not give up on the batch");

    assert_eq!(
        test.pooler.counts.rejected_settings.load(Ordering::Relaxed),
        max_retries as usize + 1,
        "each rejected `SET LOCAL` must use one attempt"
    );
    // The connector writes the next batch, so the error is not fatal.
    assert_eq!(fatal_error, None);
    assert_eq!(pg_row_count(&test.url, &test.table.name), 0);
    batch_error.expect("the connector must report the batch that it dropped")
}

/// A `SET LOCAL` that fails after `BEGIN` worked uses an attempt. With
/// `max_retries` set to 0, it is the only one.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn failed_settings_use_the_only_attempt(engine: &dyn PipelineTestEngine) {
    let error = settings_rejected(
        engine,
        "test_pg_pooler_settings_once",
        0,
        "57014",
        "canceling statement due to statement timeout",
    );
    assert!(
        error.contains("after 1 attempt,") && error.contains("E57014"),
        "{error}"
    );
    // The failure can go away, so the user does not have to change a field.
    assert!(!error.contains("\"0s\""), "{error}");
}

/// A `SET LOCAL` that fails when the worker writes the batch again also uses
/// an attempt.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn failed_settings_use_the_attempts(engine: &dyn PipelineTestEngine) {
    let error = settings_rejected(
        engine,
        "test_pg_pooler_settings_retry",
        2,
        "57014",
        "canceling statement due to statement timeout",
    );
    assert!(
        error.contains("after 3 attempts") && error.contains("E57014"),
        "{error}"
    );
}

/// A server that does not know a setting rejects it each time. The error tells
/// the user which field turns the setting off.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn unknown_setting_error_names_the_field(engine: &dyn PipelineTestEngine) {
    let error = settings_rejected(
        engine,
        "test_pg_pooler_settings_unknown",
        0,
        "42704",
        "unrecognized configuration parameter \"idle_in_transaction_session_timeout\"",
    );
    assert!(
        error.contains("E42704") && error.contains("set `idle_in_transaction_timeout` to \"0s\""),
        "{error}"
    );
}

/// The `response_timeout` of the tests below. A call to a server that is
/// there must stay below it, also on a machine with a high load.
const LIMIT: &str = "5s";

/// A `COMMIT` that gets no answer ends at `response_timeout`, and the
/// connector writes the batch again through a new session.
///
/// A pooler whose server connection is dead takes the `COMMIT` and does not
/// answer for as long as the kernel sends the statement again, about 15
/// minutes. The connection of the connector to the pooler is healthy, so no
/// setting of the server and no TCP setting of the connector ends that wait
/// (issue 8307).
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn commit_with_no_answer_does_not_hold_the_batch(engine: &dyn PipelineTestEngine) {
    let test =
        PoolerTest::with_response_timeout(engine, "test_pg_commit_no_answer", 3000, LIMIT, None);

    test.pooler.set_fault(PoolerFault::UnansweredCommit);
    test.controller.start();

    let counts = &test.pooler.counts;
    wait(
        || counts.unanswered_requests.load(Ordering::Relaxed) > 0,
        60_000,
    )
    .expect("the proxy held no COMMIT, so this test proves nothing");
    // A connector with no limit waits until the proxy ends the session.
    wait(|| test.batch_processed(), 60_000)
        .expect("timeout: the connector still waits for the answer to the COMMIT");
    assert!(
        counts.cancel_requests.load(Ordering::Relaxed) >= 1,
        "the connector must ask the server to cancel the call before it closes the session"
    );

    test.assert_batch_arrived("a COMMIT with no answer");
}

/// A `COMMIT` that gets no answer uses one of the attempts that `max_retries`
/// allows, and the error for the dropped batch tells the user what to do.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn commit_with_no_answer_uses_a_write_attempt(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::with_response_timeout(
        engine,
        "test_pg_commit_no_answer_no_retry",
        100,
        LIMIT,
        Some(0),
    );

    test.pooler.set_fault(PoolerFault::UnansweredCommit);
    test.controller.start();

    wait(|| test.batch_processed(), 60_000)
        .expect("timeout: the connector still waits for the answer to the COMMIT");

    let fatal_error = test.fatal_error();
    let batch_error = test.last_error("pg_batch_end");
    let _ = test.controller.stop();

    assert_eq!(
        test.pooler
            .counts
            .unanswered_requests
            .load(Ordering::Relaxed),
        1
    );
    // The connector writes the next batch, so the error is not fatal.
    assert_eq!(fatal_error, None);
    let batch_error = batch_error.expect("the connector must report the batch that it dropped");
    assert!(
        batch_error.contains("after 1 attempt")
            && batch_error.contains(&format!("did not answer (COMMIT) in {LIMIT}"))
            && batch_error.contains("possible that the server committed the batch")
            && batch_error.contains("`response_timeout`"),
        "the error must give the call, the limit and the setting: {batch_error}"
    );
    // The proxy did not send the COMMIT to the server.
    assert_eq!(pg_row_count(&test.url, &test.table.name), 0);
}

/// A login that gets no answer ends at `response_timeout`, and the connector
/// logs in again.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn login_with_no_answer_is_tried_again(engine: &dyn PipelineTestEngine) {
    let test =
        PoolerTest::with_response_timeout(engine, "test_pg_login_no_answer", 100, LIMIT, None);

    let (release, held) = crossbeam::channel::bounded(0);
    test.pooler
        .set_fault(PoolerFault::DisconnectThenIgnoreLogin(held));
    test.controller.start();

    // The proxy holds each login. A second login shows that the connector
    // gave up on the first one.
    wait(
        || {
            test.pooler
                .counts
                .unanswered_requests
                .load(Ordering::Relaxed)
                >= 2
        },
        60_000,
    )
    .expect("timeout: the connector still waits for the answer to its first login");
    test.pooler.set_fault(PoolerFault::None);
    drop(release);

    test.assert_batch_arrived("a login with no answer");
}

/// A call that the connector gave up on does not stay in the server.
///
/// The server does not look at the socket while a statement waits for a
/// lock. A session that the connector only closed stays there until it gets
/// the lock, with the locks of its transaction. So the connector first asks
/// the server to cancel the call, and waits for the answer.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn call_with_no_answer_does_not_stay_in_the_server(engine: &dyn PipelineTestEngine) {
    /// How many calls the connector must give up on, one after the other,
    /// before the test releases the lock.
    const CALLS: usize = 4;

    let test =
        PoolerTest::with_response_timeout(engine, "test_pg_no_answer_lock", 100, LIMIT, None);
    // `PoolerTest` gives the sessions of the connector the name of the table.
    let name = test.table.name.clone();

    // The lock holds the first statement of the batch, and then each
    // statement that a new session of the connector prepares.
    let mut locker = pg_connect(&test.url, &None);
    let mut lock = locker.transaction().unwrap();
    lock.batch_execute(&format!("LOCK TABLE {name}")).unwrap();
    test.controller.start();

    let mut monitor = pg_connect(&test.url, &None);
    let mut seen = HashSet::new();
    let mut most_at_one_time = 0;
    let mut reported = None;
    wait(
        || {
            let waiting = monitor
                .query(
                    "SELECT pid FROM pg_stat_activity \
                     WHERE application_name = $1 AND wait_event_type = 'Lock'",
                    &[&name],
                )
                .expect("failed to read pg_stat_activity");
            most_at_one_time = most_at_one_time.max(waiting.len());
            seen.extend(waiting.iter().map(|row| row.get::<_, i32>(0)));
            if reported.is_none() {
                reported = test
                    .unhealthy_because()
                    .filter(|health| health.contains("did not answer"));
            }
            // Each call that the connector gives up on has a server process
            // of its own, or a cancel request: a pooler in front of the
            // server gives the same server process to the next session.
            seen.len() >= CALLS
                || test.pooler.counts.cancel_requests.load(Ordering::Relaxed) >= CALLS
        },
        120_000,
    )
    .expect("timeout: the connector did not give up on the calls that wait for the lock");

    // Without the cancel request, each of the sessions still waits here.
    assert!(
        most_at_one_time <= 2,
        "{most_at_one_time} sessions of the connector waited for the lock at one time: only the \
         session in use can wait, and one more while the server ends it"
    );
    let reported = reported.expect("the connector must report the calls that got no answer");
    assert!(
        reported.contains("`response_timeout`"),
        "the health must name the setting: {reported}"
    );

    lock.rollback().unwrap();
    test.assert_batch_arrived("a statement with no answer");
}

/// A `COMMIT` that the server answers only after the cancel request is a
/// success, so the connector does not write the batch again. In `cdc` mode, a
/// second write gives duplicate rows.
///
/// A server that waits for a synchronous standby answers a `COMMIT` in this
/// way.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn commit_answered_after_the_cancel_request_is_not_written_again(
    engine: &dyn PipelineTestEngine,
) {
    let test =
        PoolerTest::with_response_timeout(engine, "test_pg_commit_late_answer", 100, LIMIT, None);

    test.pooler
        .set_fault(PoolerFault::AnsweredAfterCancel("COMMIT"));
    test.controller.start();

    let counts = &test.pooler.counts;
    wait(
        || counts.unanswered_requests.load(Ordering::Relaxed) > 0,
        60_000,
    )
    .expect("the proxy held the answer to no COMMIT, so this test proves nothing");
    wait(|| test.batch_processed(), 60_000)
        .expect("timeout: the connector still waits for the answer to the COMMIT");

    assert_eq!(counts.cancel_requests.load(Ordering::Relaxed), 1);
    // The connector writes a batch again only through a new session.
    let sessions = counts.sessions.lock().unwrap().0;
    assert_eq!(
        sessions, 1,
        "the server committed the batch, so the connector must not write it again"
    );
    assert_eq!(test.unhealthy_because(), None);
    test.assert_batch_arrived("no failure");
}

/// A call other than `COMMIT` that the server answers only after the cancel
/// request is a failure, and the connector writes the batch through a new
/// session. The cancel request can reach the server after the answer, and
/// then cancels the next call of a session that stays in use.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn call_answered_after_the_cancel_request_is_written_through_a_new_session(
    engine: &dyn PipelineTestEngine,
) {
    let test =
        PoolerTest::with_response_timeout(engine, "test_pg_begin_late_answer", 100, LIMIT, None);

    test.pooler
        .set_fault(PoolerFault::AnsweredAfterCancel("START TRANSACTION"));
    test.controller.start();

    let counts = &test.pooler.counts;
    wait(
        || counts.unanswered_requests.load(Ordering::Relaxed) > 0,
        60_000,
    )
    .expect("the proxy held the answer to no call, so this test proves nothing");
    wait(|| test.batch_processed(), 60_000)
        .expect("timeout: the connector did not write the batch");

    assert_eq!(counts.cancel_requests.load(Ordering::Relaxed), 1);
    let sessions = counts.sessions.lock().unwrap().0;
    assert_eq!(
        sessions, 2,
        "the connector must not use a session again after a cancel request"
    );
    test.assert_batch_arrived("a call with an answer after the cancel request");
}

/// The cancel request of a session with TLS uses TLS too. A server that
/// accepts only TLS drops a cancel request without it, and the call then
/// stays in the server with its locks.
#[engine_test(serial, requires(PostgresRendering), services(PostgresTls))]
pub fn call_with_no_answer_is_cancelled_over_tls(engine: &dyn PipelineTestEngine) {
    const RECORDS: usize = 100;

    let (url, tls) = postgres_ssl_config();
    let tls = Some(tls);
    let name = unique_pg_name("test_pg_no_answer_tls");
    let mut data: Vec<Value> = random_records(RECORDS);
    for (i, datum) in data.iter_mut().enumerate() {
        datum["bigint_"] = Value::from(i as i64);
    }
    let input = write_records_to_temp_file(&data);

    let config = pg_output_test_config(input.path(), &url, &name, 1, Some(RECORDS));
    let mut config = serde_json::to_value(&config).unwrap();
    let connector = config["outputs"]["test_output1"]["transport"]["config"]
        .as_object_mut()
        .unwrap();
    connector.insert("response_timeout".to_owned(), json!(LIMIT));
    connector.extend(
        serde_json::to_value(&tls)
            .unwrap()
            .as_object()
            .unwrap()
            .clone(),
    );
    let _table = TempPgTable::new(&name, url.clone(), true, &tls);
    let (controller, _errors) = test_circuit(engine, serde_json::from_value(config).unwrap());

    // The lock holds the first statement of the batch.
    let mut locker = pg_connect(&url, &tls);
    let mut lock = locker.transaction().unwrap();
    lock.batch_execute(&format!("LOCK TABLE {name}")).unwrap();
    controller.start();

    let mut reported = None;
    wait(
        || {
            reported = pg_unhealthy_because(&controller)
                .filter(|health| health.contains("did not answer"));
            reported.is_some()
        },
        120_000,
    )
    .expect("timeout: the connector did not give up on the call that waits for the lock");
    let reported = reported.unwrap();
    // Without the answer to the cancel request, the connector closes the
    // connection, and says so.
    assert!(
        reported.contains("so the connector cancelled the call"),
        "the server did not cancel the call, so the cancel request did not get to it: {reported}"
    );

    lock.rollback().unwrap();
    wait(
        || pg_total_processed_input_records(&controller) >= RECORDS as u64,
        180_000,
    )
    .expect("timeout: connector did not finish handling the input");
    let _ = controller.stop();
    let rows: i64 = pg_connect(&url, &tls)
        .query_one(&format!("SELECT count(*) FROM {name}"), &[])
        .unwrap()
        .get(0);
    assert_eq!(rows, RECORDS as i64);
}

/// After a new session did not prepare the statements, for a cause that
/// cannot go away, the connector drops the batch. The next batch must prepare
/// the statements on a session of its own, and not use the statements of an
/// old session.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn next_batch_writes_after_a_permanent_prepare_error(engine: &dyn PipelineTestEngine) {
    let mut test = PoolerTest::new(engine, "test_pg_pooler_missing_table", 3000);
    let counts = &test.pooler.counts;
    let initial_prepares = counts.forwarded_prepares.load(Ordering::Relaxed);
    test.pooler
        .set_fault(PoolerFault::ServerCrashThenMissingTable);
    test.controller.start();

    wait(|| test.batch_processed(), 60_000).expect("the first batch did not finish");
    // The connector dropped the batch, so it no longer retries, and it is
    // healthy.  The loss is an error.
    assert_eq!(test.unhealthy_because(), None);
    let (fatal_error, prepare_error, errors) = {
        let outputs = test.controller.status().output_status();
        let endpoint = outputs.values().next().expect("output endpoint");
        (
            endpoint.fatal_error(),
            test.last_error("pg_batch_end")
                .expect("the connector must report the failed prepare"),
            endpoint.transport_errors.lock().unwrap().to_api_type(),
        )
    };
    // The connector writes the next batch, so the errors are not fatal.
    assert_eq!(fatal_error, None);
    assert!(
        prepare_error.contains("E42P01") && prepare_error.contains("error preparing statements"),
        "{prepare_error}"
    );
    // The failed reconnect loses no data, so only the dropped batch is an
    // error.
    assert!(
        errors
            .iter()
            .all(|error| error.tag.as_deref() == Some("pg_batch_end")),
        "{errors:?}"
    );
    let batch_error = errors
        .into_iter()
        .find(|error| error.tag.as_deref() == Some("pg_batch_end"))
        .expect("the connector must report the dropped batch")
        .message;
    assert!(
        batch_error.contains("rows were dropped")
            && batch_error.contains("failed to prepare insert statement")
            && batch_error.contains("E42P01")
            && !batch_error.contains("credentials"),
        "{batch_error}"
    );
    assert_eq!(counts.statements.load(Ordering::Relaxed), 1);

    let second_batch = [default_record(-2), default_record(-1)];
    let input = write_records_to_temp_file(&second_batch);
    let config = serde_json::from_value(pg_file_input(input.path())).unwrap();
    test.controller
        .connect_input("second_batch", &config, None)
        .unwrap();
    wait(
        || {
            pg_total_processed_input_records(&test.controller)
                >= (test.records + second_batch.len()) as u64
        },
        60_000,
    )
    .expect("the second batch did not finish");
    let _ = test.controller.stop();

    let mut keys: Vec<i64> = test
        .table
        .query()
        .iter()
        .map(|row| row.get("bigint_"))
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [-2, -1],
        "the table must contain only the second batch"
    );
    assert!(initial_prepares > 0);
    assert_eq!(
        counts.forwarded_prepares.load(Ordering::Relaxed),
        2 * initial_prepares
    );
}

/// A pooler that sends its errors with severity ERROR, and then closes the
/// session, must be waited out as one that sends FATAL.
///
/// PgBouncer did this before 1.16. The error is a connection error (class
/// 08), so the session did not stay open. The batch must arrive when the
/// pooler can reach its server again, with `max_retries: 1`.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn old_pooler_without_a_server_does_not_lose_the_batch(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::with_max_retries(engine, "test_pg_pooler_old", 100, 1);

    test.pooler.set_fault(PoolerFault::OldPoolerServerDown(1));
    test.controller.start();

    wait(|| test.batch_processed(), 60_000)
        .expect("timeout: connector did not finish handling the input");
    assert_eq!(test.pooler.counts.prepares.load(Ordering::Relaxed), 1);

    test.assert_batch_arrived("E08P01");
}

/// A failed login must be waited out, whatever the severity of the error. It
/// has no session that can stay open.
///
/// The pooler refuses the login of the only new attempt that `max_retries`
/// allows, with an error that is not a connection error.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn refused_login_does_not_use_the_attempts(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::with_max_retries(engine, "test_pg_pooler_login", 3000, 1);

    test.pooler
        .set_fault(PoolerFault::ServerCrashThenLoginsRefused(1));
    test.controller.start();

    wait(|| test.batch_processed(), 60_000)
        .expect("timeout: connector did not finish handling the input");
    assert_eq!(test.pooler.counts.refused_logins.load(Ordering::Relaxed), 1);

    test.assert_batch_arrived("too many clients");
}

/// Starts the pipeline with a session that is lost and then logins that the
/// server rejects. Returns, with the gate that ends the rejections, when the
/// proxy rejected 3 logins and the health of the connector says what to do.
fn reject_password_after_crash(test: &PoolerTest) -> crossbeam::channel::Sender<()> {
    let (release, gate) = crossbeam::channel::bounded(0);
    test.pooler
        .set_fault(PoolerFault::CrashThenRejectPassword(gate));
    test.controller.start();
    wait(
        || {
            test.pooler.counts.refused_logins.load(Ordering::Relaxed) >= 3
                && test.unhealthy_because().is_some_and(|text| {
                    text.contains("28P01")
                        && text.contains("Restore access for the role")
                        && text.contains("restart the pipeline")
                })
                || test.batch_processed()
        },
        60_000,
    )
    .expect("no login rejection or batch result");
    assert!(
        !test.batch_processed(),
        "the worker dropped the batch during login"
    );
    assert!(test.pooler.counts.refused_logins.load(Ordering::Relaxed) >= 3);
    release
}

/// Rejects logins, then accepts them, and checks that the batch arrived and
/// that the connector is healthy.
fn wait_for_password_recovery(mut test: PoolerTest) {
    let release = reject_password_after_crash(&test);
    drop(release);
    wait(|| test.batch_processed(), 60_000).expect("batch did not finish after login");
    let status = test.controller.status();
    let outputs = status.output_status();
    let health = outputs
        .values()
        .next()
        .unwrap()
        .health
        .lock()
        .unwrap()
        .clone()
        .unwrap();
    drop(outputs);
    assert!(matches!(health.status, ConnectorHealthStatus::Healthy));
    let keys = test
        .table
        .client
        .query(
            &format!("SELECT bigint_ FROM {} ORDER BY bigint_", test.table.name),
            &[],
        )
        .unwrap();
    assert!(
        keys.iter()
            .map(|row| row.get::<_, i64>(0))
            .eq(0..test.records as i64),
        "the table is missing batch keys"
    );
    test.assert_batch_arrived("28P01");
}

/// A login that the server rejects after the start, as after a password
/// change, is waited out. The batch is written when the server accepts the
/// login again.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn rejected_password_is_waited_out(engine: &dyn PipelineTestEngine) {
    wait_for_password_recovery(PoolerTest::new(engine, "test_pg_password_wait", 3000));
}

/// A rejected login uses none of the attempts that `max_retries` allows: 3
/// rejections with `max_retries: 1` do not drop the batch.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn rejected_password_uses_no_write_attempt(engine: &dyn PipelineTestEngine) {
    wait_for_password_recovery(PoolerTest::with_max_retries(
        engine,
        "test_pg_password_retry",
        3000,
        1,
    ));
}

/// The pipeline stops while the connector waits for a login that the server
/// rejects.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn stop_while_password_is_rejected(engine: &dyn PipelineTestEngine) {
    let test = PoolerTest::new(engine, "test_pg_password_stop", 3000);
    let release = reject_password_after_crash(&test);
    let (tx, stopped) = crossbeam::channel::bounded(1);
    std::thread::spawn(move || {
        let _ = tx.send(test.controller.stop());
    });
    stopped
        .recv_timeout(Duration::from_secs(20))
        .expect("pipeline did not stop")
        .unwrap();
    drop(release);
}

/// Sends 2 more rows through a second input, and checks that they are in
/// the table.
fn write_second_batch(test: &mut PoolerTest) {
    let rows = [default_record(10000), default_record(10001)];
    let file = write_records_to_temp_file(&rows);
    let config = pg_output_test_config(file.path(), &test.pooler.url, &test.table.name, 1, None);
    test.controller
        .connect_input("second", &config.inputs["ins"], None)
        .unwrap();
    wait(
        || pg_total_processed_input_records(&test.controller) >= (test.records + rows.len()) as u64,
        60_000,
    )
    .expect("second batch did not finish");
    let written: Vec<_> = records_of(test.table.query())
        .into_iter()
        .filter(|row| bigint(row) >= 10000)
        .collect();
    assert!(
        same_rows(&written, &rows),
        "second batch in PostgreSQL: {written:?}"
    );
}

/// With `max_retries: 0`, a session that is lost drops its batch. The next
/// batch must connect again and be written: a transaction that does not
/// start on the dead session uses no attempt.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn zero_retries_recovers_after_a_dropped_batch(engine: &dyn PipelineTestEngine) {
    let mut test = PoolerTest::with_max_retries(engine, "test_pg_drop_then_write", 3000, 0);
    test.pooler.set_fault(PoolerFault::ServerCrash);
    test.controller.start();
    wait(|| test.batch_processed(), 60_000).expect("first batch did not finish");
    assert!(test.saw_error("after 1 attempt", Some("pg_batch_end")));
    assert_eq!(pg_row_count(&test.url, &test.table.name), 0);
    write_second_batch(&mut test);
    test.controller.stop().unwrap();
}

/// With `max_retries: 0`, a session that ended while the connector was idle
/// does not drop the next batch.
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn zero_retries_recovers_after_an_idle_disconnect(engine: &dyn PipelineTestEngine) {
    let mut test = PoolerTest::with_max_retries(engine, "test_pg_idle_then_write", 1, 0);
    test.controller.start();
    wait(|| test.batch_processed(), 60_000).expect("first batch did not finish");
    assert_eq!(pg_row_count(&test.url, &test.table.name), 1);
    let killed = test.table.client.query_one(
        "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE application_name = $1 AND state = 'idle'",
        &[&test.table.name],
    ).unwrap().get::<_, bool>(0);
    assert!(killed, "the idle session did not end");
    write_second_batch(&mut test);
    test.controller.stop().unwrap();
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn upsert0(engine: &dyn PipelineTestEngine) {
    pg_upsert0(engine, PostgresWriteMode::Materialized);
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn upsert0_cdc(engine: &dyn PipelineTestEngine) {
    pg_upsert0(engine, PostgresWriteMode::Cdc);
}

fn pg_upsert0(engine: &dyn PipelineTestEngine, mode: PostgresWriteMode) {
    let table_name = unique_pg_name("test_pg_upsert");
    let url = postgres_url();
    let max_buffer_size_bytes = 1024;
    let timeout_ms = 120_000;

    let data: Vec<Value> = random_records(10000);
    let mut insert_file = NamedTempFile::new().unwrap();

    for datum in data.iter() {
        let row_bytes = serde_json::to_vec(&datum).unwrap();
        insert_file.as_file_mut().write_all(&row_bytes).unwrap();
        insert_file.write_all(b"\n").unwrap();
    }

    let upsert_data = data
        .clone()
        .into_iter()
        .map(|mut d| {
            d["varchar_"] = Value::from("updated");
            d
        })
        .collect::<Vec<_>>();

    let mut upsert_file = NamedTempFile::new().unwrap();

    for old in data.iter() {
        let row_bytes = serde_json::to_vec(&old).unwrap();
        upsert_file
            .as_file_mut()
            .write_all(br#"{"delete": "#)
            .unwrap();
        upsert_file.as_file_mut().write_all(&row_bytes).unwrap();
        upsert_file.write_all(b"}\n").unwrap();
    }

    for new in upsert_data.iter() {
        let row_bytes = serde_json::to_vec(&new).unwrap();
        upsert_file
            .as_file_mut()
            .write_all(br#"{"insert": "#)
            .unwrap();
        upsert_file.as_file_mut().write_all(&row_bytes).unwrap();
        upsert_file.write_all(b"}\n").unwrap();
    }

    let config = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": {
            "ins": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": insert_file.path(),
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "update_format": "raw",
                        "array": false
                    }
                }
            },
            "ups": {
                "paused": true,
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": upsert_file.path(),
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "update_format": "insert_delete",
                        "array": false
                    }
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "postgres_output",
                    "config": {
                        "uri": url,
                        "table": &table_name,
                        "max_buffer_size_bytes": max_buffer_size_bytes,
                        "mode": match mode {
                            PostgresWriteMode::Materialized => "materialized",
                            PostgresWriteMode::Cdc => "cdc",
                        }

                    }
                },
                "index": "idx"
            }
        }
    }))
    .unwrap();

    let mut table = TempPgTable::new(
        &table_name,
        url,
        matches!(mode, PostgresWriteMode::Materialized),
        &None,
    );

    let start = now_micros();
    let (controller, err_receiver) = test_circuit(engine, config);

    controller.start();

    wait(
        || match mode {
            PostgresWriteMode::Materialized => {
                let rows = table.query();

                let got = records_of(rows);

                same_rows(&got, &data) || !err_receiver.is_empty()
            }
            PostgresWriteMode::Cdc => {
                let rows = table.query();

                let got = cdc_records_of(rows);

                same_rows(&rows_only(&got), &data) && got.iter().all(|(_, op)| op == "i")
                    || !err_receiver.is_empty()
            }
        },
        timeout_ms,
    )
    .expect("timeout: failed to insert data into postgres");

    let run1 = start..=now_micros();
    if matches!(mode, PostgresWriteMode::Cdc) {
        check_cdc_times(table.query(), |_, _| run1.clone());
    }

    let start = now_micros();
    controller
        .start_input_endpoint("ups")
        .expect("failed to start upsert input file connector");

    wait(
        || match mode {
            PostgresWriteMode::Materialized => {
                let rows = table.query();

                let got = records_of(rows);

                same_rows(&got, &upsert_data) || !err_receiver.is_empty()
            }
            PostgresWriteMode::Cdc => {
                let rows = table.query();

                let got = cdc_records_of(rows);

                let deletes = got
                    .iter()
                    .filter(|(_, op)| op == "d")
                    .cloned()
                    .collect::<Vec<_>>();

                let updates = got
                    .iter()
                    .filter(|(r, op)| r["varchar_"] == "updated" && op == "i")
                    .cloned()
                    .collect::<Vec<_>>();

                same_rows(&rows_only(&deletes), &data)
                    && same_rows(&rows_only(&updates), &upsert_data)
                    || !err_receiver.is_empty()
            }
        },
        timeout_ms,
    )
    .expect("timeout: failed to update data into postgres");

    if matches!(mode, PostgresWriteMode::Cdc) {
        // The first run inserts the original rows; the second deletes them and inserts the
        // updated ones.
        let rows = table.query();
        let run2 = start..=now_micros();
        check_cdc_times(rows, |record, op| {
            if op == "d" || record["varchar_"] == "updated" {
                run2.clone()
            } else {
                run1.clone()
            }
        });
    }
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn upsert(engine: &dyn PipelineTestEngine) {
    let table_name = unique_pg_name("test_pg_upsert");
    let url = postgres_url();
    let max_records_in_buffer = 1000;

    let data: Vec<Value> = random_records(10000);
    let mut insert_file = NamedTempFile::new().unwrap();

    for datum in data.iter() {
        let row_bytes = serde_json::to_vec(&datum).unwrap();
        insert_file.as_file_mut().write_all(&row_bytes).unwrap();
        insert_file.write_all(b"\n").unwrap();
    }

    let upsert_data = data
        .clone()
        .into_iter()
        .map(|mut d| {
            d["varchar_"] = Value::from("updated");
            d
        })
        .collect::<Vec<_>>();

    let mut upsert_file = NamedTempFile::new().unwrap();

    for old in data.iter() {
        let row_bytes = serde_json::to_vec(&old).unwrap();
        upsert_file
            .as_file_mut()
            .write_all(br#"{"delete": "#)
            .unwrap();
        upsert_file.as_file_mut().write_all(&row_bytes).unwrap();
        upsert_file.write_all(b"}\n").unwrap();
    }

    for new in upsert_data.iter() {
        let row_bytes = serde_json::to_vec(&new).unwrap();
        upsert_file
            .as_file_mut()
            .write_all(br#"{"insert": "#)
            .unwrap();
        upsert_file.as_file_mut().write_all(&row_bytes).unwrap();
        upsert_file.write_all(b"}\n").unwrap();
    }

    let config = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": {
            "ins": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": insert_file.path(),
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "update_format": "raw",
                        "array": false
                    }
                }
            },
            "ups": {
                "paused": true,
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": upsert_file.path(),
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "update_format": "insert_delete",
                        "array": false
                    }
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "postgres_output",
                    "config": {
                        "uri": url,
                      "table": &table_name,
                        "max_records_in_buffer": max_records_in_buffer
                    }
                },
                "index": "idx"
            }
        }
    }))
    .unwrap();

    let mut table = TempPgTable::new(&table_name, url, true, &None);

    let (controller, err_receiver) = test_circuit(engine, config);

    controller.start();

    wait(
        || {
            let rows = table.query();

            let got = records_of(rows);

            same_rows(&got, &data) || !err_receiver.is_empty()
        },
        40_000,
    )
    .expect("timeout: failed to insert data into postgres");

    controller
        .start_input_endpoint("ups")
        .expect("failed to start upsert input file connector");

    wait(
        || {
            let rows = table.query();

            let got = records_of(rows);

            same_rows(&got, &upsert_data) || !err_receiver.is_empty()
        },
        40_000,
    )
    .expect("timeout: failed to update data into postgres");
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn delete(engine: &dyn PipelineTestEngine) {
    pg_delete(engine, PostgresWriteMode::Materialized)
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn delete_cdc(engine: &dyn PipelineTestEngine) {
    pg_delete(engine, PostgresWriteMode::Cdc)
}

fn pg_delete(engine: &dyn PipelineTestEngine, mode: PostgresWriteMode) {
    let table_name = unique_pg_name("test_pg_delete");
    let url = postgres_url();

    let data: Vec<Value> = random_records(10000);
    let mut insert_file = NamedTempFile::new().unwrap();

    for datum in data.iter() {
        let row_bytes = serde_json::to_vec(&datum).unwrap();
        insert_file.as_file_mut().write_all(&row_bytes).unwrap();
        insert_file.write_all(b"\n").unwrap();
    }

    let mut delete_file = NamedTempFile::new().unwrap();

    for old in data.iter() {
        let row_bytes = serde_json::to_vec(&old).unwrap();
        delete_file
            .as_file_mut()
            .write_all(br#"{"delete": "#)
            .unwrap();
        delete_file.as_file_mut().write_all(&row_bytes).unwrap();
        delete_file.write_all(b"}\n").unwrap();
    }

    let config = serde_json::from_value(json!({
      "name": "test",
      "workers": 4,
      "inputs": {
        "ins": {
          "stream": "test_input1",
          "transport": {
            "name": "file_input",
            "config": {
              "path": insert_file.path()
            }
          },
          "format": {
            "name": "json",
            "config": {
              "update_format": "raw",
              "array": false
            }
          }
        },
        "dels": {
          "paused": true,
          "stream": "test_input1",
          "transport": {
            "name": "file_input",
            "config": {
              "path": delete_file.path()
            }
          },
          "format": {
            "name": "json",
            "config": {
              "update_format": "insert_delete",
              "array": false
            }
          }
        }
      },
      "outputs": {
        "test_output1": {
          "stream": "test_output1",
          "transport": {
            "name": "postgres_output",
            "config": {
              "uri": url,
              "table": &table_name,
              "mode": match mode {
                  PostgresWriteMode::Materialized => "materialized",
                  PostgresWriteMode::Cdc => "cdc",
              }
            }
          },
          "index": "idx"
        }
      }
    }))
    .unwrap();

    let mut table = TempPgTable::new(
        &table_name,
        url,
        matches!(mode, PostgresWriteMode::Materialized),
        &None,
    );

    let start = now_micros();
    let (controller, err_receiver) = test_circuit(engine, config);

    controller.start();

    wait(
        || match mode {
            PostgresWriteMode::Materialized => {
                let rows = table.query();

                let got = records_of(rows);

                same_rows(&got, &data) || !err_receiver.is_empty()
            }
            PostgresWriteMode::Cdc => {
                let rows = table.query();

                let got = cdc_records_of(rows);

                same_rows(&rows_only(&got), &data) && got.iter().all(|(_, op)| op == "i")
                    || !err_receiver.is_empty()
            }
        },
        40_000,
    )
    .expect("timeout: failed to insert data into postgres");

    let run1 = start..=now_micros();
    if matches!(mode, PostgresWriteMode::Cdc) {
        check_cdc_times(table.query(), |_, _| run1.clone());
    }

    let start = now_micros();
    controller
        .start_input_endpoint("dels")
        .expect("failed to start delete input file connector");

    wait(
        || match mode {
            PostgresWriteMode::Materialized => {
                let rows = table.query();

                let got = records_of(rows);

                got.is_empty() || !err_receiver.is_empty()
            }
            PostgresWriteMode::Cdc => {
                let rows = table.query();

                let got = cdc_records_of(rows);

                let got = got
                    .iter()
                    .filter(|(_, op)| op != "i")
                    .cloned()
                    .collect::<Vec<_>>();

                // Comparing through the relation parses each column, the decimals and maps too.
                same_rows(&rows_only(&got), &data) && got.iter().all(|(_, op)| op == "d")
                    || !err_receiver.is_empty()
            }
        },
        40_000,
    )
    .expect("timeout: failed to delete data from postgres");

    if matches!(mode, PostgresWriteMode::Cdc) {
        let rows = table.query();
        let run2 = start..=now_micros();
        check_cdc_times(rows, |_, op| {
            if op == "i" {
                run1.clone()
            } else {
                run2.clone()
            }
        });
    }
}

fn pg_simple(engine: &dyn PipelineTestEngine, url: String, tls: Option<PostgresTlsConfig>) {
    let table_name = unique_pg_name("simple_test");

    let mut client = pg_connect(&url, &tls);
    client
        .execute(
            &format!(
                r#"CREATE TABLE IF NOT EXISTS {table_name} (
    id int primary key,
    b bool not null,
    i int8,
    s varchar not null
)"#
            ),
            &[],
        )
        .expect("failed to create test table in postgres");

    client
        .execute(&format!("TRUNCATE {table_name}"), &[])
        .unwrap();

    let input_file = NamedTempFile::new().unwrap();
    let data = vec![
        json!({ "id": 1, "b": true, "i": null, "s": "test" }),
        json!({ "id": 2, "b": false, "i": 1, "s": "test" }),
    ];

    input_file
        .as_file()
        .write_all(&serde_json::to_vec(&data).unwrap())
        .unwrap();

    let upsert_file = NamedTempFile::new().unwrap();
    let upsert_data: Vec<serde_json::Value> = data
        .clone()
        .into_iter()
        .flat_map(|d| {
            let updated = {
                let mut n = d.clone();
                n["s"] = Value::from("updated");
                n
            };
            [
                json!({
                    "delete": d,
                }),
                json!({
                    "insert": updated,
                }),
            ]
        })
        .collect();

    upsert_file
        .as_file()
        .write_all(&serde_json::to_vec(&upsert_data).unwrap())
        .unwrap();

    let delete_file = NamedTempFile::new().unwrap();
    delete_file
        .as_file()
        .write_all(
            &serde_json::to_vec(
                &data
                    .clone()
                    .into_iter()
                    .map(|d| json!({"delete": d}))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        )
        .unwrap();

    let idx = "v1_idx";

    let mut pg_output_config = json!({
        "uri": url,
        "table": &table_name,
    });
    if let Some(ref tls) = tls {
        let tls_json = serde_json::to_value(tls).unwrap();
        pg_output_config
            .as_object_mut()
            .unwrap()
            .extend(tls_json.as_object().unwrap().clone());
    }

    let config = serde_json::from_value(json!({
      "name": "test",
      "workers": 4,
      "inputs": {
        "ins": {
          "stream": "test_input1",
          "transport": {
            "name": "file_input",
            "config": {
              "path": input_file.path(),
            }
          },
          "format": {
            "name": "json",
            "config": {
              "update_format": "raw",
              "array": true
            }
          }
        },
        "ups": {
          "paused": true,
          "stream": "test_input1",
          "transport": {
            "name": "file_input",
            "config": {
              "path": upsert_file.path()
            }
          },
          "format": {
            "name": "json",
            "config": {
              "update_format": "insert_delete",
              "array": true
            }
          }
        },
        "del": {
          "paused": true,
          "stream": "test_input1",
          "transport": {
            "name": "file_input",
            "config": {
              "path": delete_file.path()
            }
          },
          "format": {
            "name": "json",
            "config": {
              "update_format": "insert_delete",
              "array": true
            }
          }
        }
      },
      "outputs": {
        "test_output1": {
          "stream": "test_output1",
          "transport": {
            "name": "postgres_output",
            "config": pg_output_config,
          },
          "index": idx
        }
      }
    }))
    .unwrap();

    // An index on the view, which holds the rows of the table as they arrive.
    let (err_sender, err_receiver) = crossbeam::channel::unbounded();
    let controller = engine
        .controller(
            &TestCircuit::IndexedView {
                key: basic_key_relation(),
                relation: basic_relation(),
                index: idx.to_string(),
            },
            &config,
            Box::new(move |e, _| {
                let msg = format!("postgres_output_test: error: {e}");
                println!("{msg}");
                err_sender.send(msg).unwrap()
            }),
        )
        .unwrap();

    controller.start();

    wait(
        ||
            {
                let rows = client
                    .query(
                        &format!("SELECT * FROM {table_name} ORDER BY id"),
                        &[],
                    )
                    .unwrap();
                let got: Vec<Value> = rows
                    .into_iter()
                    .map(|row| {
                        let id: i32 = row.get(0);
                        let b: bool = row.get(1);
                        let i: Option<i64> = row.get(2);
                        let s: String = row.get(3);

                        json!({ "id": id, "b": b, "i": i, "s": s })
                    })
                    .collect();

                got == data
            }
            || !err_receiver.is_empty(),
        1_000,
    )
    .expect("timeout: inserting records into postgres failed");

    controller.start_input_endpoint("ups").unwrap();

    wait(
        ||
            {
                client
                    .query(&format!("SELECT * FROM {table_name}"), &[])
                    .unwrap()
                    .iter()
                    .all(|r| {
                        let s: String = r.get("s");
                        s.as_str() == "updated"
                    })
            }
            || !err_receiver.is_empty(),
        1_000,
    )
    .expect("timeout");

    controller.start_input_endpoint("del").unwrap();

    wait(
        || {
            client
                .query(&format!("SELECT * FROM {table_name}"), &[])
                .unwrap()
                .is_empty()
                || !err_receiver.is_empty()
        },
        1_000,
    )
    .expect("timedout: failed to delete records");

    client
        .execute(&format!("DROP TABLE {table_name}"), &[])
        .unwrap();
}

#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn simple(engine: &dyn PipelineTestEngine) {
    pg_simple(engine, postgres_url(), None);
}

/// Same as `test_pg_simple` but over a TLS connection.
#[engine_test(serial, requires(PostgresRendering), services(PostgresTls))]
pub fn simple_tls(engine: &dyn PipelineTestEngine) {
    let (url, tls) = postgres_ssl_config();
    pg_simple(engine, url, Some(tls));
}

/// Test the postgres *input* connector over a TLS connection.
///
/// Inserts rows into TLS-enabled postgres directly, then reads them back
/// through the `postgres_input` transport and writes them to a file.
#[engine_test(serial, services(PostgresTls))]
pub fn input_tls(engine: &dyn PipelineTestEngine) {
    let (url, tls) = postgres_ssl_config();
    let table_name = unique_pg_name("test_pg_input_tls");

    // -- seed the table via the sync client --
    let mut client = pg_connect(&url, &Some(tls.clone()));
    client
        .execute(
            &format!(
                r#"CREATE TABLE IF NOT EXISTS {table_name} (
    id int primary key,
    b bool not null,
    i int8,
    s varchar not null
)"#
            ),
            &[],
        )
        .expect("failed to create test table");
    client
        .execute(&format!("TRUNCATE {table_name}"), &[])
        .unwrap();
    client
        .execute(
            &format!("INSERT INTO {table_name} VALUES (1, true, NULL, 'hello')"),
            &[],
        )
        .unwrap();
    client
        .execute(
            &format!("INSERT INTO {table_name} VALUES (2, false, 42, 'world')"),
            &[],
        )
        .unwrap();

    // -- set up the pipeline: postgres_input -> file_output --
    let output_file = NamedTempFile::new().unwrap();
    let output_path = output_file.path().to_owned();

    let mut pg_input_config = json!({
        "uri": url,
        "query": format!("SELECT * FROM {table_name} ORDER BY id"),
    });
    let tls_json = serde_json::to_value(&tls).unwrap();
    pg_input_config
        .as_object_mut()
        .unwrap()
        .extend(tls_json.as_object().unwrap().clone());

    let config = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "inputs": {
            "pg_in": {
                "stream": "test_input1",
                "transport": {
                    "name": "postgres_input",
                    "config": pg_input_config,
                },
            },
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "file_output",
                    "config": {
                        "path": output_path,
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "update_format": "insert_delete",
                        "array": false,
                    }
                }
            }
        }
    }))
    .unwrap();

    let (err_sender, err_receiver) = crossbeam::channel::unbounded();
    let controller = engine
        .controller(
            &TestCircuit::identity(basic_relation()),
            &config,
            Box::new(move |e, _| {
                let msg = format!("test_pg_input_tls: error: {e}");
                println!("{msg}");
                err_sender.send(msg).unwrap()
            }),
        )
        .unwrap();

    controller.start();

    // Wait for the output file to contain the expected data.
    wait(
        || {
            let content = std::fs::read_to_string(&output_path).unwrap_or_default();
            let lines: Vec<&str> = content.lines().filter(|l| !l.is_empty()).collect();
            lines.len() >= 2 || !err_receiver.is_empty()
        },
        10_000,
    )
    .expect("timeout: postgres input TLS test did not produce output");

    assert!(err_receiver.is_empty(), "unexpected errors in pipeline");

    let content = std::fs::read_to_string(&output_path).unwrap();
    let rows: Vec<serde_json::Value> = content
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();

    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["insert"]["id"], 1);
    assert_eq!(rows[0]["insert"]["b"], true);
    assert!(rows[0]["insert"]["i"].is_null());
    assert_eq!(rows[0]["insert"]["s"], "hello");
    assert_eq!(rows[1]["insert"]["id"], 2);
    assert_eq!(rows[1]["insert"]["b"], false);
    assert_eq!(rows[1]["insert"]["i"], 42);
    assert_eq!(rows[1]["insert"]["s"], "world");

    controller.stop().unwrap();

    client
        .execute(&format!("DROP TABLE {table_name}"), &[])
        .unwrap();
}

/// A runtime failure of the connector's query must be reported to the
/// controller as a fatal input error.
///
/// Regression test: initialization succeeds because the connection to
/// PostgreSQL can be established, so by the time the query executes, the
/// init-status channel has been consumed. The query error used to be sent on
/// that channel and silently dropped, so the connector terminated without
/// notifying the controller and the pipeline stalled forever.
#[engine_test(serial, services(Postgres))]
pub fn input_query_error(engine: &dyn PipelineTestEngine) {
    use super::PostgresInputEndpoint;
    use crate::transport::{InputReaderCommand, IntegratedInputEndpoint};
    use feldera_adapterlib::test::{InputOptions, MockInputConsumer};
    use feldera_types::secret_redaction::SecretRedactor;
    use feldera_types::transport::postgres::PostgresReaderConfig;

    let table = "feldera_missing_table_regression";
    let url = postgres_url();

    let output_file = NamedTempFile::new().unwrap();
    let output_path = output_file.path().to_owned();

    let config = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "inputs": {
            "pg_in": {
                "stream": "test_input1",
                "transport": {
                    "name": "postgres_input",
                    "config": {
                        "uri": url,
                        "query": format!("SELECT * FROM {table}"),
                    },
                },
            },
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "file_output",
                    "config": {
                        "path": output_path,
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "update_format": "insert_delete",
                        "array": false,
                    }
                }
            }
        }
    }))
    .unwrap();

    let (err_sender, err_receiver) = crossbeam::channel::unbounded();
    let controller = engine
        .controller(
            &TestCircuit::identity(basic_relation()),
            &config,
            Box::new(move |e, _| {
                err_sender
                    .send(format!("test_pg_input_query_error: {e}"))
                    .unwrap()
            }),
        )
        .unwrap();

    controller.start();

    wait(|| !err_receiver.is_empty(), 10_000)
        .expect("timeout: postgres input query error was not reported to the controller");

    let error = err_receiver.recv().unwrap();
    assert!(
        error.contains("error executing query"),
        "unexpected error: {error}"
    );

    controller.stop().unwrap();

    let reference = "${secret:kubernetes:pg/missing-table}";
    let redactor = Arc::new(SecretRedactor::new());
    redactor.register(reference, table);

    let collection = engine
        .input_collection(&basic_relation(), &InputOptions::default())
        .unwrap();
    let config = PostgresReaderConfig {
        uri: url,
        query: format!("SELECT * FROM {table}"),
        tls: PostgresTlsConfig::default(),
    };
    let consumer = MockInputConsumer::new();
    let (sender, receiver) = crossbeam::channel::bounded(1);
    consumer.on_error(Some(Box::new(move |fatal, error| {
        sender.send((fatal, error.to_string())).unwrap();
    })));
    let endpoint = PostgresInputEndpoint::new("pg_in", &config, Box::new(consumer), redactor);
    let reader = Box::new(endpoint)
        .open(&collection.input_handle(), None)
        .unwrap();
    reader.request(InputReaderCommand::Extend);

    let (fatal, error) = receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("timeout: postgres input query error was not reported to the controller");
    assert!(fatal, "{error}");
    assert!(
        error.contains("error executing query"),
        "unexpected error: {error}"
    );
    assert!(error.contains(reference), "{error}");
    assert!(!error.contains(table), "{error}");
}

/// A unique-key constraint violation in an indexed postgres output must skip
/// only the offending key, not the rest of the batch, and must report one error
/// per non-unique key.
///
/// The connector is configured with `index: idx`, so every key is expected to
/// map to a single value.  We feed a single batch in which most keys are unique
/// but two keys (`bigint_` 100 and 200) carry two distinct values each.  The
/// connector must (a) write every well-formed record and (b) report a
/// uniqueness-violation error for each of the two offending keys while leaving
/// their records out of the table.
///
/// Output buffering is sized so the whole input collapses into one output
/// batch; this guarantees that both values of each non-unique key are encoded
/// together (otherwise the conflict would not be observable within a single
/// batch).
#[engine_test(serial, requires(PostgresRendering), services(Postgres))]
pub fn non_unique_keys_skipped(engine: &dyn PipelineTestEngine) {
    let table_name = unique_pg_name("test_pg_non_unique");
    let url = postgres_url();

    let make_record = default_record;

    // Ten well-formed keys, one value each.
    let unique: Vec<Value> = (0..10).map(make_record).collect();

    // Two non-unique keys, each with two distinct values in the same batch.
    let make_conflict = |bigint_: i64| -> [Value; 2] {
        let first = make_record(bigint_);
        let mut second = first.clone();
        second["int_"] = Value::from((first["int_"].as_i64().unwrap() as i32).wrapping_add(1));
        assert_eq!(bigint(&first), bigint(&second));
        assert_ne!(first, second);
        [first, second]
    };
    let conflict_a = make_conflict(100);
    let conflict_b = make_conflict(200);

    let mut input_file = NamedTempFile::new().unwrap();
    for record in unique
        .iter()
        .chain(conflict_a.iter())
        .chain(conflict_b.iter())
    {
        let row_bytes = serde_json::to_vec(&record).unwrap();
        input_file.as_file_mut().write_all(&row_bytes).unwrap();
        input_file.write_all(b"\n").unwrap();
    }

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_file.path() }
                },
                "format": {
                    "name": "json",
                    "config": { "update_format": "raw" }
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "index": "idx",
                "enable_output_buffer": true,
                "max_output_buffer_size_records": 1_000_000,
                "max_output_buffer_time_millis": 2_000,
                "transport": {
                    "name": "postgres_output",
                    "config": {
                        "uri": url.clone(),
                        "table": &table_name
                    }
                }
            }
        }
    }))
    .unwrap();

    // The connector uses INSERT ... ON CONFLICT DO UPDATE, which requires a
    // UNIQUE constraint.  The Feldera-level check in `indexed_operation_type`
    // filters out conflicting keys before they reach postgres.
    let mut table = TempPgTable::new(&table_name, url, true, &None);

    let errors = Arc::new(Mutex::new(Vec::<(String, Option<String>)>::new()));
    let errors_clone = errors.clone();

    let controller = engine
        .controller(
            &indexed_view(),
            &config,
            Box::new(move |e, tag| {
                errors_clone.lock().unwrap().push((e.to_string(), tag));
            }),
        )
        .unwrap();

    controller.start();

    // Wait until exactly the ten unique records have been committed to postgres.
    wait(|| table.query().len() == unique.len(), 60_000)
        .expect("timeout waiting for the well-formed records to reach postgres");

    controller.stop().unwrap();

    // (a) Exactly the well-formed records are written; the non-unique keys are
    //     dropped entirely.
    let written = records_of(table.query());
    assert!(
        same_rows(&written, &unique),
        "non-unique keys must be skipped while every unique key is preserved"
    );
    assert!(
        written.iter().all(|r| bigint(r) != 100 && bigint(r) != 200),
        "no record for a non-unique key should appear in the output"
    );

    // (b) One uniqueness-violation error is reported per non-unique key.
    let errors = errors.lock().unwrap();
    let violations: Vec<&(String, Option<String>)> = errors
        .iter()
        .filter(|(_, tag)| {
            tag.as_deref()
                .is_some_and(|t| t.contains("pg_uniqueness_violation"))
        })
        .collect();
    assert_eq!(
        violations.len(),
        2,
        "expected one uniqueness-violation error per non-unique key, got: {errors:?}"
    );
    assert!(
        violations.iter().any(|(msg, _)| msg.contains("100")),
        "a uniqueness-violation error should name key 100: {violations:?}"
    );
    assert!(
        violations.iter().any(|(msg, _)| msg.contains("200")),
        "a uniqueness-violation error should name key 200: {violations:?}"
    );
}

// Postgres CDC input connector tests that reach no engine. The `postgres_cdc`
// connector suite holds the pipeline tests.

#[cfg(feature = "with-postgres-cdc")]
pub mod cdc_scenarios;

#[cfg(feature = "with-postgres-cdc")]
pub mod cdc_privileges;

#[cfg(feature = "with-postgres-cdc")]
pub mod cdc_tests {
    use crate::{
        Controller, PipelineState,
        integrated::postgres::{
            cdc_input::PostgresCdcInputReader,
            test::{pg::pg_connect, postgres_cdc_ssl_config, postgres_url, unique_pg_name},
        },
        test::{
            engine_test,
            pipeline::{PipelineTestEngine, TestCircuit},
            relations, wait,
        },
    };
    use etl::{
        config::{PgConnectionConfig, TcpKeepaliveConfig, TlsConfig},
        error::ErrorKind,
        etl_error,
        schema::TableId,
        store::{CachedStore, PostgresStore, StateStore, TableRetryPolicy, TableState},
    };
    use feldera_types::{
        config::PipelineConfig,
        program_schema::{ColumnType, Field, Relation},
        transport::postgres::PostgresTlsConfig,
    };
    use serde_json::json;
    #[cfg(test)]
    use serial_test::serial;
    use std::{
        collections::BTreeMap,
        path::Path,
        time::{Duration, Instant},
    };
    use tempfile::NamedTempFile;

    /// The table of the temporal case: the temporal types that have Postgres values Feldera cannot
    /// hold.
    pub fn cdc_temporal_relation() -> Relation {
        Relation::new(
            "postgres_cdc_temporal".into(),
            vec![
                Field::new("id".into(), ColumnType::int(false)),
                Field::new("d".into(), ColumnType::date(true)),
                Field::new("t".into(), ColumnType::time(true)),
            ],
            false,
            BTreeMap::new(),
        )
    }

    /// Helper: creates a table, publication, and sets REPLICA IDENTITY FULL.
    /// Returns a connected client for further DML operations.
    /// On drop, cleans up the publication and table.
    pub(super) struct CdcTestTable {
        pub(super) client: postgres::Client,
        pub(super) table_name: String,
        pub(super) publication_name: String,
        pub(super) url: String,
    }

    impl CdcTestTable {
        pub(super) fn new_simple(table_name: &str, publication_name: &str, url: &str) -> Self {
            Self::new_simple_with_tls(table_name, publication_name, url, None)
        }

        fn new_simple_with_tls(
            table_name: &str,
            publication_name: &str,
            url: &str,
            tls: Option<&PostgresTlsConfig>,
        ) -> Self {
            let tls = tls.cloned();
            let mut client = pg_connect(url, &tls);

            // Clean up any leftover objects from previous runs.
            let _ = client.execute(
                &format!("DROP PUBLICATION IF EXISTS {publication_name}"),
                &[],
            );
            let _ = client.execute(&format!("DROP TABLE IF EXISTS {table_name}"), &[]);

            client
                .execute(
                    &format!(
                        r#"CREATE TABLE {table_name} (
id   INTEGER PRIMARY KEY,
b    BOOLEAN NOT NULL,
i    BIGINT,
s    VARCHAR NOT NULL
)"#
                    ),
                    &[],
                )
                .expect("failed to create CDC test table");

            client
                .execute(
                    &format!("ALTER TABLE {table_name} REPLICA IDENTITY FULL"),
                    &[],
                )
                .expect("failed to set REPLICA IDENTITY FULL");

            client
                .execute(
                    &format!("CREATE PUBLICATION {publication_name} FOR TABLE {table_name}"),
                    &[],
                )
                .expect("failed to create publication");

            CdcTestTable {
                client,
                table_name: table_name.to_string(),
                publication_name: publication_name.to_string(),
                url: url.to_string(),
            }
        }

        /// Creates a table with many Postgres types for data type coverage testing.
        pub(super) fn new_all_types(table_name: &str, publication_name: &str, url: &str) -> Self {
            let mut client = pg_connect(url, &None);

            let _ = client.execute(
                &format!("DROP PUBLICATION IF EXISTS {publication_name}"),
                &[],
            );
            let _ = client.execute(&format!("DROP TABLE IF EXISTS {table_name}"), &[]);

            client
                .execute(
                    &format!(
                        r#"CREATE TABLE {table_name} (
id              SERIAL PRIMARY KEY,
col_text        TEXT,
col_integer     INTEGER,
col_bigint      BIGINT,
col_boolean     BOOLEAN,
col_real        REAL,
col_double      DOUBLE PRECISION,
col_date        DATE,
col_time        TIME,
col_timetz      TIMETZ,
col_timetz_array TIMETZ[],
col_timestamp   TIMESTAMP,
col_timestamptz TIMESTAMPTZ,
col_uuid        UUID,
col_jsonb       JSONB,
col_bytea       BYTEA,
col_numeric     NUMERIC(10,2),
col_smallint    SMALLINT,
col_int_array   INTEGER[]
)"#
                    ),
                    &[],
                )
                .expect("failed to create CDC all-types test table");

            client
                .execute(
                    &format!("ALTER TABLE {table_name} REPLICA IDENTITY FULL"),
                    &[],
                )
                .expect("failed to set REPLICA IDENTITY FULL");

            client
                .execute(
                    &format!("CREATE PUBLICATION {publication_name} FOR TABLE {table_name}"),
                    &[],
                )
                .expect("failed to create publication");

            CdcTestTable {
                client,
                table_name: table_name.to_string(),
                publication_name: publication_name.to_string(),
                url: url.to_string(),
            }
        }

        pub(super) fn execute(&mut self, query: &str) {
            self.client
                .execute(query, &[])
                .unwrap_or_else(|e| panic!("failed to execute '{query}': {e}"));
        }
    }

    impl Drop for CdcTestTable {
        fn drop(&mut self) {
            self.drop_replication_slots();
            let _ = self.client.execute(
                &format!("DROP PUBLICATION IF EXISTS {}", self.publication_name),
                &[],
            );
            let _ = self
                .client
                .execute(&format!("DROP TABLE IF EXISTS {}", self.table_name), &[]);
        }
    }

    impl CdcTestTable {
        /// Drop the replication slots etl created for this pipeline.
        fn drop_replication_slots(&mut self) {
            let source_table = format!("public.{}", self.table_name);
            drop_pipeline_slots(
                &mut self.client,
                &self.url,
                &self.publication_name,
                &source_table,
            );
        }
    }

    /// Drop the replication slots etl created for the pipeline that reads
    /// `source_table` from `publication`.
    ///
    /// etl names slots after the *pipeline ID* (e.g.
    /// `supabase_etl_apply_<id>` and `supabase_etl_table_sync_<id>_<oid>`),
    /// not the publication, so we reconstruct that ID exactly as the
    /// connector does. The slot limit is small (4 by default on
    /// `debezium/postgres`); leaking even one slot per test exhausts it
    /// within a couple of tests, so cleanup must be reliable.
    fn drop_pipeline_slots(
        client: &mut postgres::Client,
        url: &str,
        publication: &str,
        source_table: &str,
    ) {
        let connector_url = cdc_connector_url(url);
        let pipeline_id = crate::integrated::postgres::cdc_input::pipeline_id(
            &connector_url,
            publication,
            source_table,
        )
        .to_string();

        // The pipeline ID appears as a `_`-delimited token in every slot
        // name etl creates, so an exact-token match avoids dropping an
        // unrelated slot whose ID merely shares these digits.
        let owns_slot = |name: &str| name.split('_').any(|token| token == pipeline_id);

        for _attempt in 0..20 {
            let slots: Vec<(String, Option<i32>)> = client
                .query(
                    "SELECT slot_name, active_pid FROM pg_replication_slots",
                    &[],
                )
                .unwrap_or_default()
                .into_iter()
                .map(|r| {
                    (
                        r.get::<_, String>("slot_name"),
                        r.get::<_, Option<i32>>("active_pid"),
                    )
                })
                .filter(|(name, _)| owns_slot(name))
                .collect();

            if slots.is_empty() {
                return;
            }

            for (slot, active_pid) in &slots {
                if let Some(pid) = active_pid {
                    let _ = client.execute(&format!("SELECT pg_terminate_backend({pid})"), &[]);
                }
                let _ = client.execute(&format!("SELECT pg_drop_replication_slot('{slot}')"), &[]);
            }

            // Any slots left over had a backend that has not detached yet;
            // wait for it to clear, then retry.
            std::thread::sleep(std::time::Duration::from_millis(250));
        }
    }

    /// A table that inherits from a [`CdcTestTable`]'s table and is a member
    /// of its publication.
    ///
    /// Declare it after the parent so that it drops first: PostgreSQL refuses
    /// to drop a parent that still has a child.
    struct InheritedChild {
        client: postgres::Client,
        table_name: String,
        publication_name: String,
        url: String,
    }

    impl InheritedChild {
        fn new(parent: &mut CdcTestTable, table_name: &str) -> Self {
            let parent_name = parent.table_name.clone();
            let publication_name = parent.publication_name.clone();
            let url = parent.url.clone();
            parent.execute(&format!("DROP TABLE IF EXISTS {table_name}"));
            parent.execute(&format!(
                "CREATE TABLE {table_name} (PRIMARY KEY (id)) INHERITS ({parent_name})"
            ));
            parent.execute(&format!("ALTER TABLE {table_name} REPLICA IDENTITY FULL"));
            // A child created after the publication is not a member of it, as
            // PostgreSQL expands `FOR TABLE` only when the publication is
            // created or altered.
            parent.execute(&format!(
                "ALTER PUBLICATION {publication_name} ADD TABLE {table_name}"
            ));
            InheritedChild {
                client: pg_connect(&url, &None),
                table_name: table_name.to_string(),
                publication_name,
                url,
            }
        }

        fn execute(&mut self, query: &str) {
            self.client
                .execute(query, &[])
                .unwrap_or_else(|e| panic!("failed to execute '{query}': {e}"));
        }
    }

    impl Drop for InheritedChild {
        fn drop(&mut self) {
            let source_table = format!("public.{}", self.table_name);
            drop_pipeline_slots(
                &mut self.client,
                &self.url,
                &self.publication_name,
                &source_table,
            );
            let _ = self
                .client
                .execute(&format!("DROP TABLE IF EXISTS {}", self.table_name), &[]);
        }
    }

    pub(super) fn cdc_connector_url(url: &str) -> String {
        let Ok(mut url) = url::Url::parse(url) else {
            return url.to_string();
        };

        if url.path().trim_start_matches('/').is_empty() {
            let database = if url.username().is_empty() {
                "postgres".to_string()
            } else {
                url.username().to_string()
            };
            url.set_path(&database);
        }

        url.to_string()
    }

    /// Build a test circuit that reads from CDC input and writes to a file output.
    /// The input schema matches the "simple" table (id, b, i, s).
    fn cdc_simple_test_circuit(
        engine: &dyn PipelineTestEngine,
        url: &str,
        publication: &str,
        source_table: &str,
        output_path: &Path,
    ) -> (Controller, crossbeam::channel::Receiver<String>) {
        cdc_simple_test_circuit_with_tls(engine, url, publication, source_table, output_path, None)
    }

    fn cdc_simple_test_circuit_with_tls(
        engine: &dyn PipelineTestEngine,
        url: &str,
        publication: &str,
        source_table: &str,
        output_path: &Path,
        tls: Option<&PostgresTlsConfig>,
    ) -> (Controller, crossbeam::channel::Receiver<String>) {
        try_cdc_simple_test_circuit_with_tls(
            engine,
            url,
            publication,
            source_table,
            output_path,
            tls,
        )
        .unwrap()
    }

    /// Like `cdc_simple_test_circuit_with_tls`, for tests that expect the
    /// connector to refuse its configuration while the controller is built.
    fn try_cdc_simple_test_circuit_with_tls(
        engine: &dyn PipelineTestEngine,
        url: &str,
        publication: &str,
        source_table: &str,
        output_path: &Path,
        tls: Option<&PostgresTlsConfig>,
    ) -> Result<(Controller, crossbeam::channel::Receiver<String>), crate::ControllerError> {
        if tls.is_some() {
            crate::ensure_default_crypto_provider();
        }

        let url = cdc_connector_url(url);
        let mut postgres_cdc_config = json!({
            "uri": url,
            "publication": publication,
            "source_table": source_table,
        });
        if let Some(tls) = tls {
            let tls_json = serde_json::to_value(tls).unwrap();
            postgres_cdc_config
                .as_object_mut()
                .unwrap()
                .extend(tls_json.as_object().unwrap().clone());
        }

        build_simple_cdc_test_circuit(engine, postgres_cdc_config, output_path)
    }

    /// Build a CDC test circuit from a ready-made `postgres_cdc_input` config.
    ///
    /// Shared by the plain and the de-elevated-role scenarios: the input schema
    /// matches the "simple" table (id, b, i, s) and the output is a JSON file.
    pub(super) fn build_simple_cdc_test_circuit(
        engine: &dyn PipelineTestEngine,
        postgres_cdc_config: serde_json::Value,
        output_path: &Path,
    ) -> Result<(Controller, crossbeam::channel::Receiver<String>), crate::ControllerError> {
        let config = serde_json::from_value(json!({
            "name": "cdc_test",
            "workers": 1,
            "inputs": {
                "cdc_in": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "postgres_cdc_input",
                        "config": postgres_cdc_config,
                    },
                },
            },
            "outputs": {
                "test_output1": {
                    "stream": "test_output1",
                    "transport": {
                        "name": "file_output",
                        "config": {
                            "path": output_path,
                        }
                    },
                    "format": {
                        "name": "json",
                        "config": {
                            "update_format": "insert_delete",
                            "array": false,
                        }
                    }
                }
            }
        }))
        .unwrap();

        let (err_sender, err_receiver) = crossbeam::channel::unbounded();
        let controller = engine.controller(
            &TestCircuit::identity(cdc_relation()),
            &config,
            Box::new(move |e, _| {
                let msg = format!("cdc_test: error: {e}");
                println!("{msg}");

                let _ = err_sender.send(msg);
            }),
        )?;

        Ok((controller, err_receiver))
    }

    /// The table that most cases read into: the columns of [`relations::basic`], which the
    /// source tables of the cases have.
    pub fn cdc_relation() -> Relation {
        relations::basic("postgres_cdc")
    }

    /// The table of the all-types cases: a column for each Postgres type that the connector reads.
    pub fn cdc_all_types_relation() -> Relation {
        Relation::new(
            "postgres_cdc_all_types".into(),
            vec![
                Field::new("id".into(), ColumnType::int(false)),
                Field::new("col_text".into(), ColumnType::varchar(true)),
                Field::new("col_integer".into(), ColumnType::int(true)),
                Field::new("col_bigint".into(), ColumnType::bigint(true)),
                Field::new("col_boolean".into(), ColumnType::boolean(true)),
                Field::new("col_real".into(), ColumnType::real(true)),
                Field::new("col_double".into(), ColumnType::double(true)),
                Field::new("col_date".into(), ColumnType::varchar(true)),
                Field::new("col_time".into(), ColumnType::varchar(true)),
                // Feldera has no TIME WITH TIME ZONE, so TIMETZ arrives as
                // Postgres text with the offset.
                Field::new("col_timetz".into(), ColumnType::varchar(true)),
                Field::new(
                    "col_timetz_array".into(),
                    ColumnType::array(true, ColumnType::varchar(true)),
                ),
                Field::new("col_timestamp".into(), ColumnType::varchar(true)),
                Field::new("col_timestamptz".into(), ColumnType::varchar(true)),
                Field::new("col_uuid".into(), ColumnType::varchar(true)),
                Field::new("col_jsonb".into(), ColumnType::variant(true)),
                Field::new("col_bytea".into(), ColumnType::varbinary(true)),
                Field::new("col_numeric".into(), ColumnType::varchar(true)),
                Field::new("col_smallint".into(), ColumnType::smallint(true)),
                Field::new(
                    "col_int_array".into(),
                    ColumnType::array(true, ColumnType::int(true)),
                ),
            ],
            false,
            BTreeMap::new(),
        )
    }

    fn cdc_all_types_test_circuit(
        engine: &dyn PipelineTestEngine,
        url: &str,
        publication: &str,
        source_table: &str,
        output_path: &Path,
    ) -> (Controller, crossbeam::channel::Receiver<String>) {
        let url = cdc_connector_url(url);
        let config = serde_json::from_value(json!({
            "name": "cdc_all_types_test",
            "workers": 1,
            "inputs": {
                "cdc_in": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "postgres_cdc_input",
                        "config": {
                            "uri": url,
                            "publication": publication,
                            "source_table": source_table,
                        },
                    },
                },
            },
            "outputs": {
                "test_output1": {
                    "stream": "test_output1",
                    "transport": {
                        "name": "file_output",
                        "config": {
                            "path": output_path,
                        }
                    },
                    "format": {
                        "name": "json",
                        "config": {
                            "update_format": "insert_delete",
                            "array": false,
                        }
                    }
                }
            }
        }))
        .unwrap();

        let (err_sender, err_receiver) = crossbeam::channel::unbounded();
        let controller = engine
            .controller(
                &TestCircuit::identity(cdc_all_types_relation()),
                &config,
                Box::new(move |e, _| {
                    let msg = format!("cdc_all_types_test: error: {e}");
                    println!("{msg}");
                    let _ = err_sender.send(msg);
                }),
            )
            .unwrap();

        (controller, err_receiver)
    }

    /// Like `cdc_simple_test_circuit` but with fault tolerance enabled,
    /// file storage at `storage_dir`, and a 3600-second checkpoint interval so
    /// that no automatic checkpoint fires during the test.  With fault
    /// tolerance enabled the connector uses strict mode: the replication slot
    /// only advances after a durable checkpoint.
    pub(super) fn cdc_ft_test_circuit(
        engine: &dyn PipelineTestEngine,
        url: &str,
        publication: &str,
        source_table: &str,
        storage_dir: &Path,
        output_path: &Path,
    ) -> (Controller, crossbeam::channel::Receiver<String>) {
        cdc_ft_test_circuit_for(
            engine,
            url,
            publication,
            source_table,
            storage_dir,
            output_path,
            &cdc_relation(),
            CircuitShape::default(),
        )
    }

    /// How a fault-tolerant test circuit runs: how many workers it has, and
    /// how many records its reader takes per step, which a test that needs a
    /// write to reach the circuit over several steps sets to one.
    #[derive(Clone, Copy)]
    pub(super) struct CircuitShape {
        pub workers: usize,
        pub max_batch_size: Option<u64>,
    }

    impl Default for CircuitShape {
        fn default() -> Self {
            Self {
                workers: 1,
                max_batch_size: None,
            }
        }
    }

    /// Fault-tolerant CDC circuit for record type `T` with `schema`, in the
    /// given `shape`. Checkpoints only when the test asks for one (interval
    /// set to one hour).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn cdc_ft_test_circuit_for(
        engine: &dyn PipelineTestEngine,
        url: &str,
        publication: &str,
        source_table: &str,
        storage_dir: &Path,
        output_path: &Path,
        relation: &Relation,
        shape: CircuitShape,
    ) -> (Controller, crossbeam::channel::Receiver<String>) {
        let url = cdc_connector_url(url);
        let config: PipelineConfig = serde_json::from_value(json!({
            "name": "cdc_ft_test",
            "workers": shape.workers,
            "storage_config": { "path": storage_dir },
            "storage": true,
            "fault_tolerance": { "model": "at_least_once", "checkpoint_interval_secs": 3600 },
            "inputs": {
                "cdc_in": {
                    "stream": "test_input1",
                    "max_batch_size": shape.max_batch_size,
                    "transport": {
                        "name": "postgres_cdc_input",
                        "config": {
                            "uri": url,
                            "publication": publication,
                            "source_table": source_table,
                        },
                    },
                },
            },
            "outputs": {
                "test_output1": {
                    "stream": "test_output1",
                    "transport": {
                        "name": "file_output",
                        "config": { "path": output_path },
                    },
                    "format": {
                        "name": "json",
                        "config": { "update_format": "insert_delete", "array": false },
                    },
                },
            },
        }))
        .unwrap();

        let (err_sender, err_receiver) = crossbeam::channel::unbounded();
        let controller = engine
            .controller(
                &TestCircuit::Identity {
                    relation: relation.clone(),
                    persistent_output_ids: vec![Some("output".to_string())],
                    input_properties: Vec::new(),
                    materialized: true,
                    persistent_ids: true,
                    table_version: 0,
                    attribute_defaults: BTreeMap::new(),
                },
                &config,
                Box::new(move |e, _| {
                    let msg = format!("cdc_ft_test: error: {e}");
                    println!("{msg}");
                    let _ = err_sender.send(msg);
                }),
            )
            .unwrap();

        (controller, err_receiver)
    }

    /// etl states in which a table's initial sync is complete: etl keeps the
    /// table's data on a restart and streams changes instead of copying it
    /// again. `sync_done` is the durable catchup handoff; `ready` follows only
    /// once a later streamed write advances etl's replication checkpoint past
    /// the handoff, so a table nobody writes to stays in `sync_done`.
    pub(super) const ETL_SYNC_COMPLETED_STATES: [&str; 2] = ["sync_done", "ready"];

    /// Wait until etl has completed the initial sync of a table of this
    /// connector's pipeline, which is when a stop no longer makes the next
    /// start read the table again. The publications these callers use hold
    /// one table, the source table.
    pub(super) fn wait_for_etl_sync_completed(table: &mut CdcTestTable) {
        wait(
            || {
                etl_table_states(table)
                    .iter()
                    .any(|s| ETL_SYNC_COMPLETED_STATES.contains(&s.as_str()))
            },
            60_000,
        )
        .unwrap_or_else(|_| {
            panic!(
                "timeout waiting for etl to complete the table sync (one of \
             {ETL_SYNC_COMPLETED_STATES:?}); current states: {:?}",
                etl_table_states(table)
            )
        });
    }

    /// Block until part of the initial copy of `table` has reached the
    /// circuit, and report how much of it has if etl is still copying.
    ///
    /// `copied_so_far` returns the number of copied records the circuit has
    /// taken from the connector; `row_count` is the size of the table.
    ///
    /// etl writes `init` for every published table at pipeline startup, before
    /// any table-sync worker runs, so `init` says nothing about a running
    /// copy. It writes `data_sync` immediately before it creates the copy
    /// slot, so a `data_sync` state that has already delivered records places
    /// the caller inside the copy, with the copy slot created.
    ///
    /// Returns `None` when the copy outran the measurement: etl had left
    /// `data_sync`, or every row was already in the circuit. How fast the copy
    /// runs is a property of the runner, not of the connector, so the caller
    /// retries with a larger table instead of failing.
    pub(super) fn wait_for_etl_copy_in_progress(
        table: &mut CdcTestTable,
        copied_so_far: impl Fn() -> u64,
        row_count: u64,
        what: &str,
    ) -> Option<u64> {
        // Stop on any state past `init`, so a copy that etl ran to completion
        // between two polls reports `None` instead of waiting out the timeout.
        wait(
            || etl_table_states(table).iter().any(|s| s != "init"),
            60_000,
        )
        .unwrap_or_else(|_| {
            panic!(
                "timeout waiting for etl to start the copy for {what}; etl states: {:?}",
                etl_table_states(table)
            )
        });
        let started = std::time::Instant::now();
        wait(|| copied_so_far() > 0, 60_000)
            .unwrap_or_else(|_| panic!("timeout waiting for the first copied rows of {what}"));
        // Measure before re-reading the state, so the state decides whether
        // the measurement describes a copy that was still running.
        let copied = copied_so_far();
        let states = etl_table_states(table);
        // The margin the callers' row counts rest on is visible only here.
        println!(
            "{what}: {copied} copied records in the circuit {:?} after etl entered the copy, \
         etl states: {states:?}",
            started.elapsed()
        );
        let mid_copy = states.iter().any(|s| s == "data_sync") && copied < row_count;
        mid_copy.then_some(copied)
    }

    /// Wait until every replication slot of `table`'s connector is inactive,
    /// which is when a restarted connector can reattach to them. A fixed delay
    /// here is a timing race: the walsender releases the slot some time after
    /// the controller has stopped.
    pub(super) fn wait_for_slots_released(table: &mut CdcTestTable) {
        let pipeline_id = crate::integrated::postgres::cdc_input::pipeline_id(
            &cdc_connector_url(&table.url),
            &table.publication_name,
            &format!("public.{}", table.table_name),
        )
        .to_string();
        let active_slots = |table: &mut CdcTestTable| -> Vec<String> {
            table
                .client
                .query(
                    "SELECT slot_name::text FROM pg_replication_slots WHERE active",
                    &[],
                )
                .unwrap_or_else(|e| panic!("querying pg_replication_slots failed: {e}"))
                .iter()
                .map(|r| r.get::<_, String>(0))
                .filter(|name| name.split('_').any(|token| token == pipeline_id))
                .collect()
        };
        wait(|| active_slots(table).is_empty(), 60_000).unwrap_or_else(|_| {
            panic!(
                "timeout: replication slots still active after stop: {:?}",
                active_slots(table)
            )
        });
    }

    /// Current `state` of every table etl tracks for this connector's pipeline.
    ///
    /// Reuses the table's client: `wait_for_etl_sync_completed` polls this every 10 ms.
    /// A failed query panics rather than reading as "no tables", which would let
    /// the `errored`-state assertions pass vacuously.
    pub(super) fn etl_table_states(table: &mut CdcTestTable) -> Vec<String> {
        let pipeline_id = crate::integrated::postgres::cdc_input::pipeline_id(
            &cdc_connector_url(&table.url),
            &table.publication_name,
            &format!("public.{}", table.table_name),
        ) as i64;
        table
            .client
            .query(
                "SELECT state::text FROM etl.replication_state WHERE pipeline_id = $1 AND is_current",
                &[&pipeline_id],
            )
            .unwrap_or_else(|e| panic!("querying etl.replication_state failed: {e}"))
            .iter()
            .map(|r| r.get(0))
            .collect()
    }

    /// Helper: read output file lines as JSON values.
    pub(super) fn read_output_json(path: &Path) -> Vec<serde_json::Value> {
        let content = std::fs::read_to_string(path).unwrap_or_default();
        content
            .lines()
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    /// Helper: count the number of "insert" entries in the output.
    fn count_inserts(rows: &[serde_json::Value]) -> usize {
        rows.iter().filter(|r| r.get("insert").is_some()).count()
    }

    /// Helper: count the number of "delete" entries in the output.
    fn count_deletes(rows: &[serde_json::Value]) -> usize {
        rows.iter().filter(|r| r.get("delete").is_some()).count()
    }

    fn has_insert_id(rows: &[serde_json::Value], id: i64) -> bool {
        rows.iter().any(|r| {
            r.get("insert")
                .and_then(|v| v.get("id"))
                .and_then(|v| v.as_i64())
                == Some(id)
        })
    }

    /// The `id` of every "insert" entry in the output, in ascending order.
    fn sorted_insert_ids(rows: &[serde_json::Value]) -> Vec<i64> {
        let mut ids: Vec<i64> = rows
            .iter()
            .filter_map(|r| r.get("insert")?.get("id")?.as_i64())
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Tests that the CDC connector picks up rows inserted into a Postgres table
    /// via the initial snapshot and/or logical replication stream.
    ///
    /// Requires: wal_level=logical, user with REPLICATION privilege.
    #[engine_test(serial, ignore, services(Postgres))]
    pub fn basic_insert(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let table_name = unique_pg_name("cdc_test_basic_insert");
        let publication = unique_pg_name("cdc_pub_basic_insert");

        // Pre-insert some rows before starting the pipeline (tests snapshot).
        let mut table = CdcTestTable::new_simple(&table_name, &publication, &url);
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (1, true, NULL, 'hello')"
        ));
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (2, false, 42, 'world')"
        ));

        let output_file = NamedTempFile::new().unwrap();
        let output_path = output_file.path().to_owned();

        let (controller, err_receiver) = cdc_simple_test_circuit(
            engine,
            &url,
            &publication,
            &format!("public.{table_name}"),
            &output_path,
        );

        controller.start();

        // Wait for the snapshot data to appear in the output.
        wait(
            || {
                let rows = read_output_json(&output_path);
                count_inserts(&rows) >= 2 || !err_receiver.is_empty()
            },
            60_000,
        )
        .expect("timeout: CDC basic insert test did not receive snapshot rows");

        assert!(err_receiver.is_empty(), "unexpected errors in CDC pipeline");

        // Now insert more rows while the pipeline is running (tests replication).
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (3, true, 100, 'streaming')"
        ));

        wait(
            || {
                let rows = read_output_json(&output_path);
                count_inserts(&rows) >= 3 || !err_receiver.is_empty()
            },
            60_000,
        )
        .expect("timeout: CDC basic insert test did not receive streamed row");

        let rows = read_output_json(&output_path);
        assert!(count_inserts(&rows) >= 3);

        // Verify the content of the rows
        let inserts: Vec<&serde_json::Value> =
            rows.iter().filter_map(|r| r.get("insert")).collect();

        // Check that we have rows with ids 1, 2, 3
        let ids: Vec<i64> = inserts
            .iter()
            .filter_map(|r| r.get("id").and_then(|v| v.as_i64()))
            .collect();
        assert!(ids.contains(&1), "missing row with id=1");
        assert!(ids.contains(&2), "missing row with id=2");
        assert!(ids.contains(&3), "missing row with id=3");

        controller.stop().unwrap();
    }

    /// Tests CDC replication of all common Postgres data types.
    ///
    /// Requires: wal_level=logical, user with REPLICATION privilege.
    #[engine_test(serial, ignore, services(Postgres))]
    pub fn all_data_types(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let table_name = unique_pg_name("cdc_test_all_types");
        let publication = unique_pg_name("cdc_pub_all_types");

        let mut table = CdcTestTable::new_all_types(&table_name, &publication, &url);

        // Insert a row with all types populated.
        table.execute(&format!(
            r#"INSERT INTO {table_name} (
            id, col_text, col_integer, col_bigint, col_boolean,
            col_real, col_double, col_date, col_time, col_timetz, col_timetz_array,
            col_timestamp, col_timestamptz, col_uuid, col_jsonb,
            col_bytea, col_numeric, col_smallint, col_int_array
        ) VALUES (
            1, 'hello world', 42, 9876543210, true,
            3.5, 2.25, '2024-06-15', '14:30:00',
            '14:30:00+02', ARRAY['08:30:00-05'::timetz, NULL],
            '2024-01-01 12:00:00', '2024-01-01 12:00:00+00', '550e8400-e29b-41d4-a716-446655440000',
            '{{"key": "value", "nested": {{"a": 1}}}}',
            E'\\xDEADBEEF', 12345.67, 7, ARRAY[1, 2, 3]
        )"#
        ));

        // Insert a row with NULLs for nullable columns.
        table.execute(&format!(r#"INSERT INTO {table_name} (id) VALUES (2)"#));

        let output_file = NamedTempFile::new().unwrap();
        let output_path = output_file.path().to_owned();

        let (controller, err_receiver) = cdc_all_types_test_circuit(
            engine,
            &url,
            &publication,
            &format!("public.{table_name}"),
            &output_path,
        );

        controller.start();

        // Wait for both rows to appear.
        wait(
            || {
                let rows = read_output_json(&output_path);
                count_inserts(&rows) >= 2 || !err_receiver.is_empty()
            },
            60_000,
        )
        .expect("timeout: CDC all-types test did not receive rows");

        assert!(
            err_receiver.is_empty(),
            "unexpected errors in CDC all-types pipeline"
        );

        let rows = read_output_json(&output_path);
        let inserts: Vec<&serde_json::Value> =
            rows.iter().filter_map(|r| r.get("insert")).collect();

        // Find the fully-populated row (id=1).
        let row1 = inserts
            .iter()
            .find(|r| r.get("id").and_then(|v| v.as_i64()) == Some(1))
            .expect("missing row with id=1");

        // Verify types are present and correctly encoded.
        assert_eq!(row1["col_text"], json!("hello world"));
        assert_eq!(row1["col_integer"], json!(42));
        assert_eq!(row1["col_bigint"], json!(9876543210i64));
        assert_eq!(row1["col_boolean"], json!(true));
        // REAL travels as f32, whose spacing at 3.5 is 2^-22 (about 2.4e-7),
        // so 1e-6 forgives a few rounding steps and nothing more. The same
        // tolerance guards this column in test_all_types_replayed_after_restart.
        assert!((row1["col_real"].as_f64().unwrap() - 3.5).abs() < 1e-6);
        assert!((row1["col_double"].as_f64().unwrap() - 2.25).abs() < 1e-9);
        // Date, time, timestamp are encoded as strings
        assert!(
            row1["col_date"].as_str().unwrap().contains("2024-06-15"),
            "col_date mismatch: {:?}",
            row1["col_date"]
        );
        assert!(
            row1["col_time"].as_str().unwrap().contains("14:30"),
            "col_time mismatch: {:?}",
            row1["col_time"]
        );
        // TIMETZ keeps the offset it was inserted with: Postgres stores the
        // offset with the time and never normalizes it to the session zone.
        assert_eq!(row1["col_timetz"], json!("14:30:00+02"));
        assert_eq!(row1["col_timetz_array"], json!(["08:30:00-05", null]));
        assert!(
            row1["col_timestamp"]
                .as_str()
                .unwrap()
                .contains("2024-01-01"),
            "col_timestamp mismatch: {:?}",
            row1["col_timestamp"]
        );
        assert!(
            row1["col_timestamptz"].as_str().unwrap().contains("2024"),
            "col_timestamptz mismatch: {:?}",
            row1["col_timestamptz"]
        );
        // UUID
        assert_eq!(
            row1["col_uuid"].as_str().unwrap(),
            "550e8400-e29b-41d4-a716-446655440000"
        );
        // JSONB - should be passed through as JSON
        assert!(row1["col_jsonb"].is_object() || row1["col_jsonb"].is_string());
        // BYTEA is encoded as a JSON byte array.
        assert_eq!(row1["col_bytea"], json!([0xde, 0xad, 0xbe, 0xef]));
        // NUMERIC - encoded as string to preserve precision
        assert!(
            row1["col_numeric"].as_str().is_some(),
            "col_numeric should be a string: {:?}",
            row1["col_numeric"]
        );
        assert_eq!(row1["col_smallint"], json!(7));
        // Integer array
        assert!(row1["col_int_array"].is_array());
        let arr = row1["col_int_array"].as_array().unwrap();
        assert_eq!(arr.len(), 3);

        // Find the NULL row (id=2).
        let row2 = inserts
            .iter()
            .find(|r| r.get("id").and_then(|v| v.as_i64()) == Some(2))
            .expect("missing row with id=2");

        assert!(row2["col_text"].is_null());
        assert!(row2["col_integer"].is_null());
        assert!(row2["col_bigint"].is_null());
        assert!(row2["col_boolean"].is_null());
        assert!(row2["col_timetz"].is_null());
        assert!(row2["col_timetz_array"].is_null());
        assert!(row2["col_uuid"].is_null());
        assert!(row2["col_jsonb"].is_null());
        assert!(row2["col_bytea"].is_null());

        controller.stop().unwrap();
    }

    /// Tests that the CDC connector correctly captures UPDATE and DELETE operations.
    ///
    /// Requires: wal_level=logical, user with REPLICATION privilege, REPLICA IDENTITY FULL.
    #[engine_test(serial, ignore, services(Postgres))]
    pub fn update_delete(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let table_name = unique_pg_name("cdc_test_upd_del");
        let publication = unique_pg_name("cdc_pub_upd_del");

        let mut table = CdcTestTable::new_simple(&table_name, &publication, &url);

        let output_file = NamedTempFile::new().unwrap();
        let output_path = output_file.path().to_owned();

        let (controller, err_receiver) = cdc_simple_test_circuit(
            engine,
            &url,
            &publication,
            &format!("public.{table_name}"),
            &output_path,
        );

        controller.start();

        // Give the pipeline a moment to start and establish the replication connection.
        std::thread::sleep(std::time::Duration::from_secs(2));

        // Phase 1: Insert rows.
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (1, true, 10, 'alpha')"
        ));
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (2, false, 20, 'beta')"
        ));

        wait(
            || {
                let rows = read_output_json(&output_path);
                count_inserts(&rows) >= 2 || !err_receiver.is_empty()
            },
            60_000,
        )
        .expect("timeout: CDC update/delete test did not receive initial inserts");

        // Phase 2: Update a row.
        table.execute(&format!(
            "UPDATE {table_name} SET s = 'alpha_updated', i = 11 WHERE id = 1"
        ));

        // An UPDATE with REPLICA IDENTITY FULL should produce a delete of the old
        // row and an insert of the new row in Feldera's insert/delete model.
        wait(
            || {
                let rows = read_output_json(&output_path);
                // We should see at least one delete (the old row) and one more insert
                // (the new row) beyond the initial 2 inserts.
                let ins = count_inserts(&rows);
                let dels = count_deletes(&rows);
                (ins >= 3 && dels >= 1) || !err_receiver.is_empty()
            },
            60_000,
        )
        .expect("timeout: CDC update/delete test did not receive update events");

        // Phase 3: Delete a row.
        table.execute(&format!("DELETE FROM {table_name} WHERE id = 2"));

        wait(
            || {
                let rows = read_output_json(&output_path);
                let dels = count_deletes(&rows);
                dels >= 2 || !err_receiver.is_empty()
            },
            60_000,
        )
        .expect("timeout: CDC update/delete test did not receive delete event");

        assert!(
            err_receiver.is_empty(),
            "unexpected errors in CDC update/delete pipeline"
        );

        let rows = read_output_json(&output_path);

        // Verify the delete for id=2 is present.
        let deletes: Vec<&serde_json::Value> =
            rows.iter().filter_map(|r| r.get("delete")).collect();
        let deleted_ids: Vec<i64> = deletes
            .iter()
            .filter_map(|r| r.get("id").and_then(|v| v.as_i64()))
            .collect();
        assert!(
            deleted_ids.contains(&2),
            "missing delete for id=2, got deletes: {:?}",
            deleted_ids
        );

        // Verify the updated row (id=1, s='alpha_updated') is present in inserts.
        let inserts: Vec<&serde_json::Value> =
            rows.iter().filter_map(|r| r.get("insert")).collect();
        let updated = inserts.iter().find(|r| {
            r.get("id").and_then(|v| v.as_i64()) == Some(1)
                && r.get("s").and_then(|v| v.as_str()) == Some("alpha_updated")
        });
        assert!(
            updated.is_some(),
            "missing updated row (id=1, s='alpha_updated') in inserts"
        );

        controller.stop().unwrap();
    }

    /// Tests that a paused CDC input endpoint stops delivering new rows and
    /// resumes delivery after the endpoint is started again.
    ///
    /// Requires: wal_level=logical, user with REPLICATION privilege.
    #[engine_test(serial, ignore, services(Postgres))]
    pub fn pause_unpause(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let table_name = unique_pg_name("cdc_test_pause_unpause");
        let publication = unique_pg_name("cdc_pub_pause_unpause");

        let mut table = CdcTestTable::new_simple(&table_name, &publication, &url);

        let output_file = NamedTempFile::new().unwrap();
        let output_path = output_file.path().to_owned();

        // By default, the connector can hold a change for 10 s to fill a batch. The check below
        // waits only 2 s for a row that the pause did not stop, so use a much shorter time.
        let connector_config = json!({
            "uri": cdc_connector_url(&url),
            "publication": publication,
            "source_table": format!("public.{table_name}"),
            "batch": { "max_fill_ms": 100 },
        });
        let (controller, err_receiver) =
            build_simple_cdc_test_circuit(engine, connector_config, &output_path).unwrap();

        controller.start();

        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (1, true, 10, 'before_pause')"
        ));

        wait(
            || has_insert_id(&read_output_json(&output_path), 1) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: CDC pause/unpause test did not receive initial row");
        assert!(
            err_receiver.is_empty(),
            "unexpected error before pause: {:?}",
            err_receiver.try_recv()
        );

        // The first row can come from the initial copy. Wait for one more, so that the connector
        // streams changes before the pause.
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (2, true, 20, 'streamed')"
        ));
        wait(
            || has_insert_id(&read_output_json(&output_path), 2) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: CDC pause/unpause test did not receive the streamed row");
        assert!(
            err_receiver.is_empty(),
            "unexpected error while streaming: {:?}",
            err_receiver.try_recv()
        );

        // `is_input_endpoint_paused` is true as soon as the pause is requested, while the worker
        // can still accept rows. Wait until the pause reaches the worker.
        controller.pause_input_endpoint("cdc_in").unwrap();
        let reader = controller
            .get_input_endpoint("cdc_in")
            .unwrap()
            .as_any()
            .downcast::<PostgresCdcInputReader>()
            .unwrap();
        wait(|| reader.state() == PipelineState::Paused, 10_000)
            .expect("timeout: the pause did not reach the CDC connector");

        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (3, false, 30, 'while_paused')"
        ));

        std::thread::sleep(std::time::Duration::from_secs(2));
        let rows = read_output_json(&output_path);
        assert!(
            !has_insert_id(&rows, 3),
            "paused CDC input delivered row id=3 before unpause: {rows:?}"
        );
        assert!(
            err_receiver.is_empty(),
            "unexpected error while paused: {:?}",
            err_receiver.try_recv()
        );

        controller.start_input_endpoint("cdc_in").unwrap();
        wait(
            || {
                !controller
                    .is_input_endpoint_paused("cdc_in")
                    .unwrap_or(true)
            },
            10_000,
        )
        .expect("timeout: CDC input endpoint did not report unpaused");

        wait(
            || has_insert_id(&read_output_json(&output_path), 3) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: CDC pause/unpause test did not receive row after unpause");
        assert!(
            err_receiver.is_empty(),
            "unexpected error after unpause: {:?}",
            err_receiver.try_recv()
        );

        controller.stop().unwrap();
    }

    /// Same as `test_cdc_basic_insert` but over a TLS connection.
    ///
    /// Requires: wal_level=logical, user with REPLICATION privilege, and
    /// `POSTGRES_SSL_URL`/`POSTGRES_SSL_CA_LOCATION` or `POSTGRES_SSL_CA_PEM`.
    #[engine_test(serial, ignore, services(PostgresTls))]
    pub fn basic_insert_tls(engine: &dyn PipelineTestEngine) {
        let (url, tls) = postgres_cdc_ssl_config();
        let table_name = unique_pg_name("cdc_test_basic_insert_tls");
        let publication = unique_pg_name("cdc_pub_basic_insert_tls");

        let mut table =
            CdcTestTable::new_simple_with_tls(&table_name, &publication, &url, Some(&tls));

        let output_file = NamedTempFile::new().unwrap();
        let output_path = output_file.path().to_owned();

        let (controller, err_receiver) = cdc_simple_test_circuit_with_tls(
            engine,
            &url,
            &publication,
            &format!("public.{table_name}"),
            &output_path,
            Some(&tls),
        );

        controller.start();

        std::thread::sleep(std::time::Duration::from_secs(2));

        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (1, true, 100, 'streaming')"
        ));

        wait(
            || {
                let rows = read_output_json(&output_path);
                count_inserts(&rows) >= 1 || !err_receiver.is_empty()
            },
            60_000,
        )
        .expect("timeout: CDC TLS basic insert test did not receive streamed row");

        assert!(
            err_receiver.is_empty(),
            "unexpected errors in CDC TLS pipeline"
        );

        let rows = read_output_json(&output_path);
        let inserts: Vec<&serde_json::Value> =
            rows.iter().filter_map(|r| r.get("insert")).collect();
        assert!(
            inserts.iter().any(|r| {
                r.get("id").and_then(|v| v.as_i64()) == Some(1)
                    && r.get("s").and_then(|v| v.as_str()) == Some("streaming")
            }),
            "missing streamed TLS row in inserts: {inserts:?}"
        );

        controller.stop().unwrap();
    }

    /// Tests that compatible source schema changes continue to replicate:
    /// adding an extra Postgres column and dropping `i`, which is nullable in
    /// the Feldera schema.
    ///
    /// Requires: wal_level=logical, user with REPLICATION privilege.
    #[engine_test(serial, ignore, services(Postgres))]
    pub fn compatible_schema_changes(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let table_name = unique_pg_name("cdc_test_compatible_schema");
        let publication = unique_pg_name("cdc_pub_compatible_schema");

        let mut table = CdcTestTable::new_simple(&table_name, &publication, &url);

        let output_file = NamedTempFile::new().unwrap();
        let output_path = output_file.path().to_owned();

        let (controller, err_receiver) = cdc_simple_test_circuit(
            engine,
            &url,
            &publication,
            &format!("public.{table_name}"),
            &output_path,
        );

        controller.start();

        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (1, true, 10, 'alpha')"
        ));
        wait(
            || has_insert_id(&read_output_json(&output_path), 1) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: did not receive the initial insert");
        assert!(
            err_receiver.is_empty(),
            "unexpected error before the schema change: {:?}",
            err_receiver.try_recv()
        );

        table.execute(&format!("ALTER TABLE {table_name} ADD COLUMN extra TEXT"));
        table.execute(&format!(
            "INSERT INTO {table_name} (id, b, i, s, extra) \
         VALUES (2, false, 20, 'with_extra', 'ignored')"
        ));

        wait(
            || has_insert_id(&read_output_json(&output_path), 2) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: did not receive row after adding an extra source column");
        assert!(
            err_receiver.is_empty(),
            "unexpected error after add-column schema change: {:?}",
            err_receiver.try_recv()
        );

        table.execute(&format!("ALTER TABLE {table_name} DROP COLUMN i"));
        table.execute(&format!(
            "INSERT INTO {table_name} (id, b, s, extra) \
         VALUES (3, true, 'without_nullable_i', 'ignored')"
        ));

        wait(
            || has_insert_id(&read_output_json(&output_path), 3) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: did not receive row after dropping nullable source column");
        assert!(
            err_receiver.is_empty(),
            "unexpected error after dropping nullable column: {:?}",
            err_receiver.try_recv()
        );

        let rows = read_output_json(&output_path);
        assert!(has_insert_id(&rows, 1), "missing pre-schema-change row");
        assert!(
            has_insert_id(&rows, 2),
            "missing row after add-column change"
        );
        assert!(
            has_insert_id(&rows, 3),
            "missing row after drop-column change"
        );

        controller.stop().unwrap();
    }

    /// An unqualified `source_table` means `public`, so a pipeline that named
    /// a table outside `public` by its bare name no longer matches anything.
    /// Such a pipeline must fail at start with the publication's table list,
    /// instead of ingesting nothing until the stall monitor speaks.
    #[engine_test(serial, services(Postgres))]
    pub fn source_table_not_in_publication_fails_at_start(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let table_name = unique_pg_name("cdc_test_not_published");
        let publication = unique_pg_name("cdc_pub_not_published");
        let _table = CdcTestTable::new_simple(&table_name, &publication, &url);
        let output_file = NamedTempFile::new().unwrap();

        // The connector checks the publication while it opens, so the refusal
        // comes out of the controller's constructor.
        let err = match try_cdc_simple_test_circuit_with_tls(
            engine,
            &url,
            &publication,
            "no_such_table",
            output_file.path(),
            None,
        ) {
            Err(err) => err.to_string(),
            Ok((controller, _)) => {
                let _ = controller.stop();
                panic!("a source table outside the publication started a pipeline");
            }
        };
        assert!(
            err.contains("'no_such_table' is not in publication")
                && err.contains(&format!("public.{table_name}")),
            "unexpected error: {err}"
        );
    }

    /// Tests that dropping the source primary-key column (`id`), which is a
    /// required Feldera column, is surfaced as a fatal connector error.
    ///
    /// Requires: wal_level=logical, user with REPLICATION privilege.
    #[engine_test(serial, ignore, services(Postgres))]
    pub fn drop_primary_key_column_rejected(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let table_name = unique_pg_name("cdc_test_drop_pk_col");
        let publication = unique_pg_name("cdc_pub_drop_pk_col");

        let mut table = CdcTestTable::new_simple(&table_name, &publication, &url);

        let output_file = NamedTempFile::new().unwrap();
        let output_path = output_file.path().to_owned();

        let (controller, err_receiver) = cdc_simple_test_circuit(
            engine,
            &url,
            &publication,
            &format!("public.{table_name}"),
            &output_path,
        );

        controller.start();

        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (1, true, 10, 'alpha')"
        ));
        wait(
            || has_insert_id(&read_output_json(&output_path), 1) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: did not receive the initial insert");
        assert!(
            err_receiver.is_empty(),
            "unexpected error before dropping primary key column: {:?}",
            err_receiver.try_recv()
        );

        table.execute(&format!("ALTER TABLE {table_name} DROP COLUMN id CASCADE"));
        table.execute(&format!(
            "INSERT INTO {table_name} (b, i, s) VALUES (false, 20, 'missing_id')"
        ));

        wait(|| !err_receiver.is_empty(), 60_000)
            .expect("timeout: dropped primary-key column was not reported as an error");

        let err = err_receiver.try_recv().unwrap_or_default();
        assert!(
            err.to_lowercase().contains("missing required")
                || err.to_lowercase().contains("missing")
                || err.to_lowercase().contains("schema")
                || err.to_lowercase().contains("replication error"),
            "error should report the missing required primary-key column, got: {err}"
        );

        let _ = controller.stop();
    }

    /// Stop the pipeline right after a row streamed in behind the initial
    /// copy, and check that the replication slots are released at once.
    ///
    /// etl buffers streamed rows for up to its batch fill time before it hands
    /// them over. Until etl discarded such a buffer at shutdown, the worker
    /// holding it waited the fill time out with its slot active, and under CI
    /// load the wait grew past the release timeout (#7170, #7201). Whether a
    /// stop lands on a buffered row is a matter of timing, so the test stops
    /// several pipelines. Every release must stay within the connector's
    /// bound, and no stop may reach the grace that closes etl's connections
    /// by force: that fallback releases the slots too, but late, and a
    /// release is prompt only when etl stopped on its own.
    #[engine_test(serial, services(Postgres))]
    pub fn stop_with_buffered_rows_releases_slots_promptly(engine: &dyn PipelineTestEngine) {
        use crate::integrated::postgres::cdc_input::{
            ETL_STOP_GRACE, RUNTIME_SHUTDOWN_TIMEOUT, STOPPED_PAST_GRACE, WATCHER_SHUTDOWN_TIMEOUT,
            pipeline_id,
        };

        // The connector's bound on a stop, with room for PostgreSQL to notice
        // a closed connection.
        let release_bound = WATCHER_SHUTDOWN_TIMEOUT
            + ETL_STOP_GRACE
            + RUNTIME_SHUTDOWN_TIMEOUT
            + Duration::from_secs(2);

        let url = postgres_url();
        for _ in 0..10 {
            let table_name = unique_pg_name("cdc_test_prompt_release");
            let publication = unique_pg_name("cdc_pub_prompt_release");
            let mut table = CdcTestTable::new_simple(&table_name, &publication, &url);
            table.execute(&format!(
                "INSERT INTO {table_name} VALUES (1, true, NULL, 'first')"
            ));
            let output_file = NamedTempFile::new().unwrap();
            let output_path = output_file.path().to_owned();
            let (controller, err_receiver) = cdc_simple_test_circuit(
                engine,
                &url,
                &publication,
                &format!("public.{table_name}"),
                &output_path,
            );
            controller.start();
            wait(
                || count_inserts(&read_output_json(&output_path)) >= 1 || !err_receiver.is_empty(),
                60_000,
            )
            .expect("timeout: the copied row did not arrive");
            // Commit a row as the copy lands, so that it streams in while etl
            // is still handing the table over between its workers.
            table.execute(&format!(
                "INSERT INTO {table_name} VALUES (2, false, 42, 'second')"
            ));
            wait(
                || count_inserts(&read_output_json(&output_path)) >= 2 || !err_receiver.is_empty(),
                60_000,
            )
            .expect("timeout: the streamed row did not arrive");
            assert!(err_receiver.is_empty(), "unexpected errors before stop");

            controller.stop().unwrap();
            let stopped = Instant::now();
            wait_for_slots_released(&mut table);
            let release = stopped.elapsed();
            assert!(
                release < release_bound,
                "replication slots released {release:?} after stop"
            );
            let pipeline = pipeline_id(
                &cdc_connector_url(&url),
                &publication,
                &format!("public.{table_name}"),
            );
            assert!(
                !STOPPED_PAST_GRACE.lock().unwrap().contains(&pipeline),
                "the stop ran past the grace: etl held its slots for more than {ETL_STOP_GRACE:?} \
             and the connector closed its connections by force"
            );
        }
    }

    /// Shutting the connector's runtime down closes the PostgreSQL connections
    /// it hosts. That is what releases a replication slot when an etl worker
    /// outlives the stop grace, so a backend held by a hosted connection must
    /// be gone once the runtime is.
    #[test]
    #[serial]
    fn test_cdc_runtime_shutdown_closes_hosted_connections() {
        let url = postgres_url();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let backend_pid: i32 = runtime.block_on(async {
            let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
                .await
                .expect("failed to connect");
            tokio::spawn(connection);
            let pid = client
                .query_one("SELECT pg_backend_pid()", &[])
                .await
                .unwrap()
                .get(0);
            // A query that does not return stands in for an etl worker that
            // does not stop.
            tokio::spawn(async move {
                let _ = client.execute("SELECT pg_sleep(600)", &[]).await;
            });
            // Let the hosted task send its query before the runtime goes.
            tokio::task::yield_now().await;
            pid
        });
        runtime.shutdown_timeout(crate::integrated::postgres::cdc_input::RUNTIME_SHUTDOWN_TIMEOUT);

        let mut observer = pg_connect(&url, &None);
        wait(
            || {
                observer
                    .query(
                        "SELECT 1 FROM pg_stat_activity WHERE pid = $1",
                        &[&backend_pid],
                    )
                    .unwrap()
                    .is_empty()
            },
            5_000,
        )
        .expect("the backend of a hosted connection outlived the runtime");
    }

    #[engine_test(serial, services(Postgres))]
    pub fn restart_resumes_from_slot(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let table_name = unique_pg_name("cdc_test_restart");
        let publication = unique_pg_name("cdc_pub_restart");

        // Insert initial rows.
        let mut table = CdcTestTable::new_simple(&table_name, &publication, &url);
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (1, true, NULL, 'first')"
        ));

        // --- First pipeline run ---
        let output_file_1 = NamedTempFile::new().unwrap();
        let output_path_1 = output_file_1.path().to_owned();

        let (controller_1, err_receiver_1) = cdc_simple_test_circuit(
            engine,
            &url,
            &publication,
            &format!("public.{table_name}"),
            &output_path_1,
        );

        controller_1.start();

        // Wait for the snapshot row to appear.
        wait(
            || {
                let rows = read_output_json(&output_path_1);
                count_inserts(&rows) >= 1 || !err_receiver_1.is_empty()
            },
            60_000,
        )
        .expect("timeout: first run did not receive snapshot row");

        assert!(
            err_receiver_1.is_empty(),
            "unexpected errors in first pipeline run"
        );

        // A stop before etl completes the initial sync makes the next start copy the table again.
        wait_for_etl_sync_completed(&mut table);

        // Insert a second row while the pipeline is running.
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (2, false, 42, 'second')"
        ));

        wait(
            || {
                let rows = read_output_json(&output_path_1);
                count_inserts(&rows) >= 2 || !err_receiver_1.is_empty()
            },
            60_000,
        )
        .expect("timeout: first run did not receive streamed row");

        // Stop the first pipeline.
        controller_1.stop().unwrap();
        wait_for_slots_released(&mut table);

        // --- Second pipeline run (restart) ---
        let output_file_2 = NamedTempFile::new().unwrap();
        let output_path_2 = output_file_2.path().to_owned();

        let (controller_2, err_receiver_2) = cdc_simple_test_circuit(
            engine,
            &url,
            &publication,
            &format!("public.{table_name}"),
            &output_path_2,
        );

        controller_2.start();

        // Insert a third row in the restarted pipeline.
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (3, true, 99, 'third')"
        ));

        // Wait for the third row to appear.
        wait(
            || {
                let rows = read_output_json(&output_path_2);
                count_inserts(&rows) >= 1 || !err_receiver_2.is_empty()
            },
            60_000,
        )
        .expect("timeout: second run did not receive any rows");

        assert!(
            err_receiver_2.is_empty(),
            "unexpected errors in second pipeline run"
        );

        let rows = read_output_json(&output_path_2);
        let inserts: Vec<&serde_json::Value> =
            rows.iter().filter_map(|r| r.get("insert")).collect();

        let ids: Vec<i64> = inserts
            .iter()
            .filter_map(|r| r.get("id").and_then(|v| v.as_i64()))
            .collect();

        // The third row (id=3) must be present — it was inserted after restart.
        assert!(
            ids.contains(&3),
            "missing row with id=3 after restart, got ids: {ids:?}"
        );

        // Row id=1 should NOT be re-snapshotted in the second run's output.
        // If PostgresStore is working correctly, etl resumes from the slot
        // position and skips the snapshot phase.
        //
        // Note: some replay of recent rows (id=2) is acceptable under
        // at-least-once semantics, but a full re-snapshot (id=1 appearing)
        // indicates the stored state was not preserved.
        assert!(
            !ids.contains(&1),
            "row id=1 was re-snapshotted after restart — PostgresStore state \
         was not preserved. Got ids: {ids:?}"
        );

        controller_2.stop().unwrap();
    }

    /// A parent's initial read carries only the parent's own rows: etl reads
    /// each table of an inheritance tree with `select ... from only`, and the
    /// connector skips the rows of every publication table other than
    /// `source_table`, in the initial read and in the change stream alike. A
    /// child's rows reach Feldera through a connector of their own.
    ///
    /// Requires: wal_level=logical, user with REPLICATION privilege.
    #[engine_test(serial, services(Postgres))]
    pub fn inherited_child_rows_need_their_own_connector(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let parent_name = unique_pg_name("cdc_test_inherit_parent");
        let child_name = unique_pg_name("cdc_test_inherit_child");
        let publication = unique_pg_name("cdc_pub_inherit");

        let mut parent = CdcTestTable::new_simple(&parent_name, &publication, &url);
        let mut child = InheritedChild::new(&mut parent, &child_name);
        parent.execute(&format!(
            "INSERT INTO {parent_name} VALUES (1, true, NULL, 'parent')"
        ));
        child.execute(&format!(
            "INSERT INTO {child_name} VALUES (10, true, NULL, 'child')"
        ));

        // --- A connector on the parent ---
        let parent_output = NamedTempFile::new().unwrap();
        let parent_output_path = parent_output.path().to_owned();
        let (controller, err_receiver) = cdc_simple_test_circuit(
            engine,
            &url,
            &publication,
            &format!("public.{parent_name}"),
            &parent_output_path,
        );
        controller.start();
        wait(
            || has_insert_id(&read_output_json(&parent_output_path), 1) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: the parent's own row did not arrive");
        assert!(err_receiver.is_empty(), "unexpected errors in CDC pipeline");

        // The child's change precedes the parent's in the log, so once the
        // parent's row is out the child's has been skipped, not merely delayed.
        child.execute(&format!(
            "INSERT INTO {child_name} VALUES (11, false, 42, 'child')"
        ));
        parent.execute(&format!(
            "INSERT INTO {parent_name} VALUES (2, false, 42, 'parent')"
        ));
        wait(
            || has_insert_id(&read_output_json(&parent_output_path), 2) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: the parent's streamed row did not arrive");
        assert!(err_receiver.is_empty(), "unexpected errors in CDC pipeline");
        assert_eq!(
            sorted_insert_ids(&read_output_json(&parent_output_path)),
            vec![1, 2]
        );
        controller.stop().unwrap();
        // Free the parent connector's slots before the child connector takes
        // its own: CI's PostgreSQL allows four, and the child's start takes
        // three at once, an apply slot and one per table of the publication.
        wait_for_slots_released(&mut parent);
        parent.drop_replication_slots();

        // --- A connector on the child ---
        let child_output = NamedTempFile::new().unwrap();
        let child_output_path = child_output.path().to_owned();
        let (controller, err_receiver) = cdc_simple_test_circuit(
            engine,
            &url,
            &publication,
            &format!("public.{child_name}"),
            &child_output_path,
        );
        controller.start();
        wait(
            || has_insert_id(&read_output_json(&child_output_path), 11) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: the child's rows did not arrive");
        assert!(err_receiver.is_empty(), "unexpected errors in CDC pipeline");

        parent.execute(&format!(
            "INSERT INTO {parent_name} VALUES (3, true, 100, 'parent')"
        ));
        child.execute(&format!(
            "INSERT INTO {child_name} VALUES (12, true, 100, 'child')"
        ));
        wait(
            || has_insert_id(&read_output_json(&child_output_path), 12) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: the child's streamed row did not arrive");
        assert!(err_receiver.is_empty(), "unexpected errors in CDC pipeline");
        assert_eq!(
            sorted_insert_ids(&read_output_json(&child_output_path)),
            vec![10, 11, 12]
        );
        controller.stop().unwrap();
    }

    /// etl's state store for the pipeline that reads `table` from its
    /// publication, opened as the connector opens it.
    fn etl_store(table: &CdcTestTable) -> (tokio::runtime::Runtime, PostgresStore) {
        let connector_url = cdc_connector_url(&table.url);
        let url = url::Url::parse(&connector_url).unwrap();
        let pg_conn = PgConnectionConfig {
            host: url.host_str().unwrap().to_string(),
            hostaddr: None,
            port: url.port().unwrap_or(5432),
            name: url.path().trim_start_matches('/').to_string(),
            username: url.username().to_string(),
            password: url.password().map(|p| p.to_string().into()),
            tls: TlsConfig::disabled(),
            keepalive: TcpKeepaliveConfig::default(),
        };
        let pipeline_id = crate::integrated::postgres::cdc_input::pipeline_id(
            &connector_url,
            &table.publication_name,
            &format!("public.{}", table.table_name),
        );
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let store = runtime.block_on(async {
            let store = PostgresStore::new(pipeline_id, pg_conn).await.unwrap();
            store.load_cache().await.unwrap();
            store
        });
        (runtime, store)
    }

    /// Wait until etl has completed the sync of every table of `table`'s
    /// publication, `tables` of them.
    fn wait_for_etl_sync_completed_on(table: &mut CdcTestTable, tables: usize) {
        wait(
            || {
                let states = etl_table_states(table);
                states.len() == tables
                    && states
                        .iter()
                        .all(|s| ETL_SYNC_COMPLETED_STATES.contains(&s.as_str()))
            },
            60_000,
        )
        .unwrap_or_else(|_| {
            panic!(
                "timeout waiting for etl to complete the sync of {tables} tables; current \
             states: {:?}",
                etl_table_states(table)
            )
        });
    }

    /// An older connector refused the writes of every publication table at a
    /// stop, and etl recorded the refusal as a manual-retry error on the
    /// table it was writing, which may be one other than the source table.
    /// etl never retries such an error, and the monitor reports it as fatal,
    /// so the start after an upgrade must roll it back on every table.
    ///
    /// Requires: wal_level=logical, user with REPLICATION privilege.
    #[engine_test(serial, services(Postgres))]
    pub fn legacy_stop_error_on_another_table_is_cleared_at_start(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let name_a = unique_pg_name("cdc_test_legacy_a");
        let publication_a = unique_pg_name("cdc_pub_legacy_a");
        let name_b = unique_pg_name("cdc_test_legacy_b");
        let publication_b = unique_pg_name("cdc_pub_legacy_b");
        let mut table_a = CdcTestTable::new_simple(&name_a, &publication_a, &url);
        let mut table_b = CdcTestTable::new_simple(&name_b, &publication_b, &url);
        table_a.execute(&format!(
            "ALTER PUBLICATION {publication_a} ADD TABLE {name_b}"
        ));
        table_a.execute(&format!(
            "INSERT INTO {name_a} VALUES (1, true, NULL, 'first')"
        ));

        // --- Run 1: etl syncs both tables under A's pipeline ---
        let output_1 = NamedTempFile::new().unwrap();
        let output_path_1 = output_1.path().to_owned();
        let (controller, err_receiver) = cdc_simple_test_circuit(
            engine,
            &url,
            &publication_a,
            &format!("public.{name_a}"),
            &output_path_1,
        );
        controller.start();
        wait(
            || has_insert_id(&read_output_json(&output_path_1), 1) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: the copied row did not arrive");
        assert!(err_receiver.is_empty(), "unexpected errors in run 1");
        wait_for_etl_sync_completed_on(&mut table_a, 2);
        controller.stop().unwrap();
        wait_for_slots_released(&mut table_a);

        // Leave on table B what an older connector left on the table it was
        // writing when it stopped.
        let oid: u32 = table_b
            .client
            .query_one("SELECT oid FROM pg_class WHERE relname = $1", &[&name_b])
            .unwrap()
            .get(0);
        let (runtime, store) = etl_store(&table_a);
        runtime
            .block_on(
                store.update_table_state(
                    TableId::new(oid),
                    TableState::Errored {
                        reason: "Postgres CDC input connector terminated before accepting batch"
                            .to_string(),
                        solution: None,
                        retry_policy: TableRetryPolicy::ManualRetry,
                        source_err: etl_error!(ErrorKind::DestinationError, "left by a stop"),
                    },
                ),
            )
            .unwrap();
        drop(store);
        drop(runtime);
        assert!(
            etl_table_states(&mut table_a)
                .iter()
                .any(|s| s == "errored"),
            "the planted error must be current"
        );

        // --- Run 2: the start clears the error and streams as before ---
        let output_2 = NamedTempFile::new().unwrap();
        let output_path_2 = output_2.path().to_owned();
        let (controller, err_receiver) = cdc_simple_test_circuit(
            engine,
            &url,
            &publication_a,
            &format!("public.{name_a}"),
            &output_path_2,
        );
        controller.start();
        wait(
            || {
                let states = etl_table_states(&mut table_a);
                !err_receiver.is_empty()
                    || (states.len() == 2
                        && states
                            .iter()
                            .all(|s| ETL_SYNC_COMPLETED_STATES.contains(&s.as_str())))
            },
            60_000,
        )
        .expect("timeout: etl neither cleared the error nor reported it");
        assert!(
            err_receiver.is_empty(),
            "the start must clear the error an older connector left on another table: {:?}",
            err_receiver.try_recv()
        );
        table_a.execute(&format!(
            "INSERT INTO {name_a} VALUES (2, false, 42, 'second')"
        ));
        wait(
            || has_insert_id(&read_output_json(&output_path_2), 2) || !err_receiver.is_empty(),
            60_000,
        )
        .expect("timeout: the streamed row did not arrive");
        assert!(err_receiver.is_empty(), "unexpected errors in run 2");
        controller.stop().unwrap();
    }

    /// PostgreSQL's `infinity` dates and `24:00:00` time have no Feldera
    /// counterpart. A row that holds one is reported as a malformed record,
    /// in the initial read and in the stream alike, and the rows around it
    /// still arrive.
    ///
    /// Requires: wal_level=logical, user with REPLICATION privilege.
    #[engine_test(serial, requires(Storage, FaultTolerance), services(Postgres))]
    pub fn temporal_special_values_fail_per_row(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let table_name = unique_pg_name("cdc_test_temporal");
        let publication = unique_pg_name("cdc_pub_temporal");
        let mut table = CdcTestTable::new_simple(&table_name, &publication, &url);
        table.execute(&format!(
            "ALTER TABLE {table_name} ADD COLUMN d DATE, ADD COLUMN t TIME"
        ));
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (1, true, NULL, 'x', 'infinity', '14:30:00')"
        ));
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (2, true, NULL, 'x', '2024-06-15', '24:00:00')"
        ));
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (3, true, NULL, 'x', '2024-06-15', '14:30:00')"
        ));

        let storage = tempfile::tempdir().unwrap();
        let output = NamedTempFile::new().unwrap();
        let output_path = output.path().to_owned();
        let (controller, err_receiver) = cdc_ft_test_circuit_for(
            engine,
            &url,
            &publication,
            &format!("public.{table_name}"),
            storage.path(),
            &output_path,
            &cdc_temporal_relation(),
            CircuitShape::default(),
        );
        controller.start();

        // The good row of the initial read arrives; the two bad ones are
        // reported, one error each, and nothing is fatal.
        wait(|| has_insert_id(&read_output_json(&output_path), 3), 60_000)
            .expect("timeout: the well-formed copied row did not arrive");
        let errors = collect_errors(&err_receiver, 2);
        assert!(
            errors.iter().any(|e| e.contains("infinity"))
                && errors.iter().any(|e| e.contains("24:00:00")),
            "each special value is reported once: {errors:?}"
        );
        assert!(
            errors.iter().all(|e| !e.contains("FATAL")),
            "a malformed row is not fatal: {errors:?}"
        );

        // The same in the stream. Stream only once etl has recorded the sync
        // as done: under fault tolerance a change committed before that is
        // delivered during catch-up, and its acknowledgment waits for a
        // checkpoint the connector holds back until the sync is recorded, so
        // etl never gets there (known issue, found while reviewing this test's
        // PR).
        wait_for_etl_sync_completed(&mut table);
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (4, true, NULL, 'x', '-infinity', '14:30:00')"
        ));
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (5, true, NULL, 'x', '2024-06-16', '15:00:00')"
        ));
        wait(|| has_insert_id(&read_output_json(&output_path), 5), 60_000)
            .expect("timeout: the well-formed streamed row did not arrive");
        let errors = collect_errors(&err_receiver, 1);
        assert!(
            errors.iter().any(|e| e.contains("-infinity")),
            "the streamed special value is reported: {errors:?}"
        );
        assert_eq!(
            sorted_insert_ids(&read_output_json(&output_path)),
            vec![3, 5]
        );
        controller.stop().unwrap();
    }

    /// Wait for at least `at_least` reported errors and return all of them.
    fn collect_errors(
        err_receiver: &crossbeam::channel::Receiver<String>,
        at_least: usize,
    ) -> Vec<String> {
        let mut errors = Vec::new();
        wait(
            || {
                errors.extend(err_receiver.try_iter());
                errors.len() >= at_least
            },
            60_000,
        )
        .unwrap_or_else(|_| panic!("timeout: expected {at_least} errors, got {errors:?}"));
        errors
    }

    /// With fault tolerance enabled, a pipeline stopped before any checkpoint
    /// must deliver the initial snapshot again when restarted on fresh
    /// storage, which holds none of the rows. Rows 1 and 2 are snapshot rows
    /// that never came through the replication slot, so holding the slot
    /// alone cannot bring them back; scenario 3 in `cdc_scenarios` covers
    /// slot replay.
    ///
    /// Requires: wal_level=logical, user with REPLICATION privilege.
    #[engine_test(serial, requires(Storage, FaultTolerance), services(Postgres))]
    pub fn ft_mode_holds_slot(engine: &dyn PipelineTestEngine) {
        let url = postgres_url();
        let table_name = unique_pg_name("cdc_test_strict_hold");
        let publication = unique_pg_name("cdc_pub_strict_hold");

        let mut table = CdcTestTable::new_simple(&table_name, &publication, &url);
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (1, true, NULL, 'first')"
        ));
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (2, false, 42, 'second')"
        ));

        // --- Run 1: FT mode (strict), no checkpoint fires (interval = 3600 s) ---
        let storage = tempfile::tempdir().unwrap();
        let out_1 = NamedTempFile::new().unwrap();
        let (ctrl_1, errs_1) = cdc_ft_test_circuit(
            engine,
            &url,
            &publication,
            &format!("public.{table_name}"),
            storage.path(),
            out_1.path(),
        );
        ctrl_1.start();

        wait(
            || count_inserts(&read_output_json(out_1.path())) >= 2 || !errs_1.is_empty(),
            60_000,
        )
        .expect("timeout: run 1 did not receive snapshot rows");
        assert!(
            errs_1.is_empty(),
            "unexpected errors in run 1: {:?}",
            errs_1.try_recv()
        );

        // Stop without a checkpoint, but only once etl has persisted the copy
        // as complete. Stopping earlier leaves etl in `data_sync` or
        // `finished_copy`, and it redoes the copy on restart, which would
        // hide a lost snapshot.
        wait_for_etl_sync_completed(&mut table);
        ctrl_1.stop().unwrap();
        wait_for_slots_released(&mut table);

        // --- Run 2: fresh output, same slot (same url/publication/source_table) ---
        let out_2 = NamedTempFile::new().unwrap();
        let storage_2 = tempfile::tempdir().unwrap();
        let (ctrl_2, errs_2) = cdc_ft_test_circuit(
            engine,
            &url,
            &publication,
            &format!("public.{table_name}"),
            storage_2.path(),
            out_2.path(),
        );
        ctrl_2.start();

        // Insert a new row to confirm replication is flowing.
        table.execute(&format!(
            "INSERT INTO {table_name} VALUES (3, true, 99, 'third')"
        ));

        wait(
            || count_inserts(&read_output_json(out_2.path())) >= 3 || !errs_2.is_empty(),
            60_000,
        )
        .expect("timeout: run 2 did not receive expected rows");
        assert!(
            errs_2.is_empty(),
            "unexpected errors in run 2: {:?}",
            errs_2.try_recv()
        );

        let rows = read_output_json(out_2.path());
        let ids: Vec<i64> = rows
            .iter()
            .filter_map(|r| {
                r.get("insert")
                    .and_then(|v| v.get("id"))
                    .and_then(|v| v.as_i64())
            })
            .collect();

        // Run 1 never checkpointed, so run 2 must deliver the snapshot again.
        assert!(
            ids.contains(&1),
            "row 1 must be redelivered (no checkpoint); ids={ids:?}"
        );
        assert!(
            ids.contains(&2),
            "row 2 must be redelivered (no checkpoint); ids={ids:?}"
        );
        assert!(ids.contains(&3), "row 3 (new) must appear; ids={ids:?}");

        ctrl_2.stop().unwrap();
    }
}

#[cfg(any(test, feature = "testing"))]
pub mod pg {

    use feldera_types::{config::PipelineConfig, transport::postgres::PostgresTlsConfig};
    use postgres::{NoTls, Row};

    use crate::{
        Controller,
        integrated::postgres::{test::indexed_view, tls::make_tls_connector},
        test::pipeline::PipelineTestEngine,
    };

    /// The composite type `test_struct` that the tables of the cases use for their struct columns.
    #[derive(Debug, postgres_types::ToSql, postgres_types::FromSql)]
    #[postgres(name = "test_struct")]
    pub(crate) struct TempTestStruct {
        pub(crate) id: Option<i32>,
        pub(crate) i: Option<i64>,
        pub(crate) b: Option<bool>,
        pub(crate) s: Option<String>,
    }

    pub(in crate::integrated::postgres) struct TempPgTable {
        pub(crate) client: postgres::Client,
        pub(crate) name: String,
    }

    /// Connects a sync postgres client, with TLS if config is provided.
    pub(super) fn pg_connect(uri: &str, tls: &Option<PostgresTlsConfig>) -> postgres::Client {
        if let Some(tls) = tls {
            // The binary installs the process-level provider at startup;
            // tests must do it themselves.
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            let connector = make_tls_connector(tls, "test")
                .expect("failed to build TLS connector")
                .expect("TLS config should produce a connector");
            postgres::Client::connect(uri, connector).expect("failed to connect with TLS")
        } else {
            postgres::Client::connect(uri, NoTls).expect("failed to connect")
        }
    }

    impl TempPgTable {
        pub(crate) fn new(
            name: &str,
            uri: String,
            pk: bool,
            tls: &Option<PostgresTlsConfig>,
        ) -> Self {
            Self::new_with_extra_columns(name, uri, pk, tls, "")
        }

        /// Same as `new`, but appends `extra_columns` to the table: column
        /// definitions absent from the Feldera schema, e.g.
        /// `"served_at TIMESTAMP DEFAULT now() NOT NULL"`.
        pub(crate) fn new_with_extra_columns(
            name: &str,
            uri: String,
            pk: bool,
            tls: &Option<PostgresTlsConfig>,
            extra_columns: &str,
        ) -> Self {
            let mut client = pg_connect(&uri, tls);

            let pk = if pk { "PRIMARY KEY" } else { "" };
            let extra_columns = if extra_columns.is_empty() {
                String::new()
            } else {
                format!(",\n    {extra_columns}")
            };

            client
                .execute(
                    r#"DO $$
BEGIN
CREATE TYPE test_struct AS (
    id INTEGER,
    b BOOL,
    i BIGINT,
    s VARCHAR
);
EXCEPTION
WHEN duplicate_object THEN NULL;
END $$"#,
                    &[],
                )
                .expect("failed to create type test_struct");

            client
                .execute(
                    &format!(
                        r#"
CREATE TABLE {name} (
boolean_      BOOLEAN,
tinyint_      SMALLINT,
smallint_     SMALLINT,
int_          INTEGER,
bigint_       BIGINT {pk},
decimal_      DECIMAL,
float_        REAL,
double_       DOUBLE PRECISION,
varchar_      TEXT,
time_         TIME,
date_         DATE,
timestamp_    TIMESTAMP,
variant_      JSONB,
uuid_         UUID,
varbinary_    BYTEA,
string_array_ VARCHAR ARRAY,
struct_       test_struct,
struct_array_ test_struct ARRAY,
map_          JSONB,
__feldera_op  CHAR,
__feldera_ts  BIGINT
{extra_columns}
)"#
                    ),
                    &[],
                )
                .unwrap_or_else(|_| panic!("failed to create table {name}"));

            TempPgTable {
                client,
                name: name.to_owned(),
            }
        }

        pub fn query(&mut self) -> Vec<Row> {
            self.client
                .query(
                    &format!(
                        "SELECT *, CAST(decimal_ AS VARCHAR) AS decimal_str FROM {}",
                        self.name
                    ),
                    &[],
                )
                .expect("failed to query table")
        }
    }

    impl Drop for TempPgTable {
        fn drop(&mut self) {
            self.client
                .execute(&format!("DROP TABLE {}", self.name), &[])
                .unwrap_or_else(|_| panic!("failed to drop table {}", self.name));
        }
    }

    /// Builds the pipeline of [`indexed_view`] with `config`, and returns it with a channel of the
    /// errors that it reports.
    pub(crate) fn test_circuit(
        engine: &dyn PipelineTestEngine,
        config: PipelineConfig,
    ) -> (Controller, crossbeam::channel::Receiver<String>) {
        let (err_sender, err_receiver) = crossbeam::channel::unbounded();
        let controller = engine
            .controller(
                &indexed_view(),
                &config,
                Box::new(move |e, _| {
                    let msg = format!("postgres_output_test: error: {}", e);
                    println!("{msg}");
                    err_sender.send(msg).unwrap()
                }),
            )
            .unwrap();
        (controller, err_receiver)
    }
}

/// Tests of a [`Session`] on the thread of the test, which can read the log
/// of the session.
///
/// [`Session`]: super::session::Session
#[cfg(test)]
mod session_tests {
    use super::{FaultyPooler, LIMIT, PoolerFault};
    use crate::integrated::postgres::error::{BackoffError, ConnectionPhase};
    use crate::integrated::postgres::session::Session;
    use crate::test::log_capture::Log;
    use crate::test::postgres::postgres_url;
    use serde_json::json;
    use std::sync::atomic::Ordering;

    fn ok<T>(result: Result<T, BackoffError>) -> T {
        result.map_err(BackoffError::inner).unwrap()
    }

    /// A `COMMIT` that the server answers only after the cancel request is a
    /// success. The log then tells the user that a synchronous standby
    /// possibly does not have the batch.
    #[test]
    fn commit_answered_after_the_cancel_request_gives_a_warning() {
        let log = Log::default();
        let _guard = log.set_default();
        let warnings = || {
            log.info_and_above()
                .lines()
                .filter(|line| line.trim_start().starts_with("WARN"))
                .collect::<Vec<_>>()
                .join("\n")
        };

        let pooler = FaultyPooler::start(&postgres_url());
        let config = serde_json::from_value(json!({
            "uri": pooler.url, "table": "not_used", "response_timeout": LIMIT
        }))
        .unwrap();
        let mut session = ok(Session::connect(&config, "out", ConnectionPhase::Start));

        ok(session.begin());
        ok(session.commit());
        assert_eq!(
            warnings(),
            "",
            "a COMMIT with an answer in time is not news"
        );

        pooler.set_fault(PoolerFault::AnsweredAfterCancel("COMMIT"));
        ok(session.begin());
        ok(session.commit());
        assert_eq!(pooler.counts.cancel_requests.load(Ordering::Relaxed), 1);
        let warnings = warnings();
        assert!(
            warnings.contains(&format!(
                "postgres out: PostgreSQL answered a COMMIT only after {LIMIT} and a cancel request"
            )) && warnings.contains("synchronous replication")
                && warnings.contains("`response_timeout`"),
            "the warning must give the cause and the setting: {warnings}"
        );

        // The cancel request can reach the server late, so the session is at
        // its end: the request must not cancel a call of the next batch.
        assert!(
            session.begin().is_err(),
            "a session must not run a call after its cancel request"
        );
    }

    /// A call other than `COMMIT` that the server answers only after the
    /// cancel request fails with an error that can go away, and the session is
    /// at its end.
    #[test]
    fn call_answered_after_the_cancel_request_ends_the_session() {
        let pooler = FaultyPooler::start(&postgres_url());
        let config = serde_json::from_value(json!({
            "uri": pooler.url, "table": "not_used", "response_timeout": LIMIT
        }))
        .unwrap();
        let mut session = ok(Session::connect(&config, "out", ConnectionPhase::Start));

        pooler.set_fault(PoolerFault::AnsweredAfterCancel("START TRANSACTION"));
        let error = session
            .begin()
            .expect_err("a call with an answer after the cancel request must fail");
        assert_eq!(pooler.counts.cancel_requests.load(Ordering::Relaxed), 1);
        assert!(error.should_retry(), "the batch must be written again");
        let message = error.message();
        assert!(
            message.contains(&format!(
                "PostgreSQL answered (BEGIN) only after {LIMIT} and a cancel request"
            )) && message.contains("`response_timeout`"),
            "the error must give the cause and the setting: {message}"
        );
        assert!(!session.in_transaction());
        assert!(
            session.begin().is_err(),
            "a session must not run a call after its cancel request"
        );
    }
}
