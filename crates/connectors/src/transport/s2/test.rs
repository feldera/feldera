use crate::test::{
    Service, engine_test, init_test_logger,
    pipeline::{PipelineTestEngine, TestCircuit},
    published_schema, read, relations,
};
use crate::transport::s2::{S2Metadata, S2Reader};
use crate::{Controller, PipelineConfig};
use feldera_adapterlib::test::{Updates, wait};
use feldera_storage::tokio::TOKIO;
use feldera_types::program_schema::Relation;
use s2_sdk::{
    S2, S2Basin, S2Stream,
    types::{
        AppendInput, AppendRecord, BasinName, CommandRecord, ReadInput, ReadStart, S2Config,
        S2Endpoints, SequencedRecord, StreamName,
    },
};
use serde_json::{Value as JsonValue, json};
use std::{
    collections::BTreeMap,
    fs::create_dir,
    io::Write,
    ops::Range,
    path::Path,
    sync::atomic::Ordering,
    thread::sleep,
    time::{Duration, Instant},
};
use tempfile::{NamedTempFile, TempDir};

const TEST_AUTH_TOKEN: &str = "test-token";
const TEST_TIMEOUT_MS: u64 = 10_000;

/// The table and view of the S2 integration suite, with the columns of [`relations::basic`].
pub fn relation() -> Relation {
    relations::basic("s2_rows")
}

fn ft_circuit() -> TestCircuit {
    TestCircuit::Identity {
        relation: relation(),
        persistent_output_ids: vec![Some("output".to_string())],
        input_properties: Vec::new(),
        materialized: true,
        persistent_ids: true,
        table_version: 0,
        attribute_defaults: BTreeMap::new(),
    }
}

fn record(id: usize) -> JsonValue {
    json!({"id": id, "b": id.is_multiple_of(2), "i": id, "s": format!("msg{id}")})
}

fn records(ids: Range<usize>) -> Updates {
    let rows: Vec<String> = ids.map(|id| record(id).to_string()).collect();
    let pairs: Vec<(i64, &str)> = rows.iter().map(|r| (1, r.as_str())).collect();
    Updates::from_json(published_schema(&relation()), &pairs).unwrap()
}

/// Isolated S2 basin (and its streams) against `Service::S2`, deleted on drop.
struct S2TestFixture {
    endpoint: String,
    basin_name: BasinName,
    client: S2,
    basin: S2Basin,
    streams: Vec<StreamName>,
}

impl S2TestFixture {
    fn new() -> Self {
        let endpoint = Service::S2.address();
        let raw_basin = format!(
            "feldera-s2-{}",
            &uuid::Uuid::new_v4().simple().to_string()[..12]
        );
        let basin_name: BasinName = raw_basin.parse().unwrap();
        let client = S2::new(
            S2Config::new(TEST_AUTH_TOKEN).with_endpoints(S2Endpoints::single(&endpoint).unwrap()),
        )
        .unwrap();
        TOKIO
            .block_on(client.create_basin(basin_name.clone()))
            .unwrap_or_else(|e| {
                panic!("failed to create S2 basin '{raw_basin}' at {endpoint}: {e}")
            });
        let basin = client.basin(basin_name.clone());
        Self {
            endpoint,
            basin_name,
            client,
            basin,
            streams: Vec::new(),
        }
    }

    fn create_stream(&mut self, name: &str) -> S2Stream {
        let stream_name: StreamName = name.parse().unwrap();
        TOKIO
            .block_on(self.basin.create_stream(stream_name.clone()))
            .unwrap_or_else(|e| panic!("failed to create S2 stream '{name}': {e}"));
        self.streams.push(stream_name.clone());
        self.basin.stream(stream_name)
    }

    fn s2_input_config(&self, stream: &str, start_from: JsonValue) -> JsonValue {
        json!({
            "stream": "test_input1",
            "transport": {
                "name": "s2_input",
                "config": {
                    "basin": self.basin_name.as_ref(),
                    "stream": stream,
                    "auth_token": TEST_AUTH_TOKEN,
                    "endpoint": self.endpoint,
                    "start_from": start_from,
                }
            },
            "format": { "name": "json", "config": { "update_format": "raw" } }
        })
    }

    fn s2_output_config(&self, stream: &str) -> JsonValue {
        json!({
            "stream": "test_output1",
            "transport": {
                "name": "s2_output",
                "config": {
                    "basin": self.basin_name.as_ref(),
                    "stream": stream,
                    "auth_token": TEST_AUTH_TOKEN,
                    "endpoint": self.endpoint,
                }
            },
            "format": { "name": "json", "config": { "update_format": "insert_delete" } }
        })
    }
}

impl Drop for S2TestFixture {
    fn drop(&mut self) {
        TOKIO.block_on(async {
            for stream in self.streams.drain(..) {
                let _ = self.basin.delete_stream(stream).await;
            }
            let _ = self.client.delete_basin(self.basin_name.clone()).await;
        });
        self.client.close();
    }
}

fn pipeline_config(name: &str, input: JsonValue, output: JsonValue) -> PipelineConfig {
    serde_json::from_value(json!({
        "name": name,
        "workers": 2,
        "inputs": { "test_input1": input },
        "outputs": { "test_output1": output },
    }))
    .unwrap()
}

fn ft_pipeline_config(
    name: &str,
    storage_dir: &Path,
    input: JsonValue,
    output: JsonValue,
) -> PipelineConfig {
    serde_json::from_value(json!({
        "name": name,
        "workers": 2,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
        "inputs": { "test_input1": input },
        "outputs": { "test_output1": output },
    }))
    .unwrap()
}

fn file_output_config(output_path: &Path) -> JsonValue {
    json!({
        "stream": "test_output1",
        "transport": { "name": "file_output", "config": { "path": output_path } },
        "format": { "name": "csv" }
    })
}

fn start_controller(
    engine: &dyn PipelineTestEngine,
    circuit: &TestCircuit,
    config: &PipelineConfig,
) -> Controller {
    let controller = engine
        .controller(
            circuit,
            config,
            Box::new(|e, _| panic!("unexpected controller error: {e}")),
        )
        .unwrap();
    controller.start();
    controller
}

fn append_records(stream: &S2Stream, ids: Range<usize>) {
    let all: Vec<AppendRecord> = ids
        .map(|id| AppendRecord::new(record(id).to_string()))
        .collect();
    TOKIO.block_on(async {
        for chunk in all.chunks(1_000) {
            stream.append(chunk.to_vec()).await.unwrap();
        }
    });
}

fn append_fence_pair(stream: &S2Stream) {
    TOKIO.block_on(async {
        stream
            .append(CommandRecord::fence("f1".parse().unwrap()))
            .await
            .unwrap();
        stream
            .append(
                AppendInput::from(CommandRecord::fence("".parse().unwrap()))
                    .with_fencing_token("f1".parse().unwrap()),
            )
            .await
            .unwrap();
    });
}

fn append_trim(stream: &S2Stream, trim_point: u64) {
    TOKIO.block_on(async {
        stream
            .append(CommandRecord::trim(trim_point))
            .await
            .unwrap();
    });
}

fn read_all_records(stream: &S2Stream, expected_count: usize) -> Vec<SequencedRecord> {
    TOKIO.block_on(async {
        let mut out = Vec::with_capacity(expected_count);
        let mut next_seq = 0u64;
        while out.len() < expected_count {
            let batch = stream
                .read(ReadInput::new(ReadStart::SeqNum(next_seq)))
                .await
                .unwrap();
            if batch.records.is_empty() {
                break;
            }
            next_seq = batch.records.last().unwrap().seq_num + 1;
            out.extend(batch.records);
        }
        out
    })
}

fn parse_s2_insert_records(recs: &[SequencedRecord]) -> Updates {
    let rows: Vec<String> = recs
        .iter()
        .map(|rec| {
            let v: JsonValue = serde_json::from_slice(&rec.body).unwrap();
            v.get("insert")
                .unwrap_or_else(|| panic!("expected insert wrapper, got {v}"))
                .to_string()
        })
        .collect();
    let pairs: Vec<(i64, &str)> = rows.iter().map(|r| (1, r.as_str())).collect();
    Updates::from_json(published_schema(&relation()), &pairs).unwrap()
}

fn transmitted_records(controller: &Controller) -> u64 {
    controller
        .status()
        .output_status()
        .get(&0)
        .unwrap()
        .transmitted_records()
}

fn wait_for_transmitted(controller: &Controller, expected: u64) {
    wait(
        || transmitted_records(controller) >= expected,
        TEST_TIMEOUT_MS,
    )
    .unwrap_or_else(|()| {
        panic!(
            "timed out waiting for {expected} transmitted records (got {})",
            transmitted_records(controller)
        )
    });
}

fn assert_csv_output_eq(output_path: &Path, expected_ids: Range<usize>) {
    let actual = read::csv_updates(&relation(), &std::fs::read(output_path).unwrap()).unwrap();
    assert!(actual.weights().iter().all(|w| *w == 1));
    assert_eq!(actual.len(), expected_ids.len());
    assert_eq!(
        actual.zset().unwrap(),
        records(expected_ids).zset().unwrap()
    );
}

/// Full `s2_input` -> DBSP -> `s2_output` roundtrip covering pre-existing & live
/// records, `fence`/`trim` command filtering with zero errors, and pause/resume.
#[engine_test(services(S2))]
pub fn s2_pipeline_roundtrip(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let mut fixture = S2TestFixture::new();
    let in_stream = fixture.create_stream("in-stream");
    let out_stream = fixture.create_stream("out-stream");

    append_records(&in_stream, 0..3);
    append_fence_pair(&in_stream);

    let config = pipeline_config(
        "s2_roundtrip",
        fixture.s2_input_config("in-stream", json!("Beginning")),
        fixture.s2_output_config("out-stream"),
    );
    let controller = start_controller(engine, &TestCircuit::identity(relation()), &config);

    wait_for_transmitted(&controller, 3);
    append_trim(&in_stream, 1);
    append_records(&in_stream, 3..5);
    wait_for_transmitted(&controller, 5);

    // Pause input, wait until the pause reaches the worker, verify new records wait while paused,
    // then resume cleanly.
    controller.pause_input_endpoint("test_input1").unwrap();
    let reader = controller
        .get_input_endpoint("test_input1")
        .unwrap()
        .as_any()
        .downcast::<S2Reader>()
        .unwrap();
    wait(|| reader.is_paused(), TEST_TIMEOUT_MS)
        .expect("timed out waiting for pause to reach S2 input worker");
    append_records(&in_stream, 5..8);
    sleep(Duration::from_millis(250));
    assert_eq!(
        transmitted_records(&controller),
        5,
        "paused S2 input must not ingest new records"
    );

    controller.start_input_endpoint("test_input1").unwrap();
    wait_for_transmitted(&controller, 8);
    sleep(Duration::from_millis(100));
    assert_eq!(transmitted_records(&controller), 8);
    {
        let input_status = controller.status().input_status();
        let metrics = &input_status.get(&0).unwrap().metrics;
        assert_eq!(metrics.num_parse_errors.load(Ordering::Acquire), 0);
        assert_eq!(metrics.num_transport_errors.load(Ordering::Acquire), 0);
    }
    controller.stop().unwrap();

    let written = read_all_records(&out_stream, 8);
    assert_eq!(written.len(), 8);
    assert_eq!(TOKIO.block_on(out_stream.check_tail()).unwrap().seq_num, 8);
    assert_eq!(
        parse_s2_insert_records(&written).zset().unwrap(),
        records(0..8).zset().unwrap()
    );
}

/// Verifies `S2OutputEndpoint` splits > 1,000 records across multiple S2 batches
/// in a single step via `Producer` and flushes durably on `batch_end`.
#[engine_test(services(S2))]
pub fn s2_output_multi_batch_producer(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let mut fixture = S2TestFixture::new();
    let out_stream = fixture.create_stream("out-multi-batch");

    const NUM_RECORDS: usize = 1_250;
    let mut input_file = NamedTempFile::new().unwrap();
    for id in 0..NUM_RECORDS {
        writeln!(input_file, "{}", record(id)).unwrap();
    }
    input_file.flush().unwrap();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "s2_output_multi_batch",
        "workers": 2,
        "min_batch_size_records": NUM_RECORDS - 1,
        "max_buffering_delay": "5s",
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "paused": true,
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": input_file.path(),
                        "follow": true,
                        "buffer_size": "1Mi",
                    }
                },
                "format": { "name": "json", "config": { "update_format": "raw" } }
            }
        },
        "outputs": { "test_output1": fixture.s2_output_config("out-multi-batch") },
    }))
    .unwrap();

    let controller = start_controller(engine, &TestCircuit::identity(relation()), &config);
    // Wait for Controller::start()'s initial 0-record step before unpausing file_input.
    wait(
        || controller.status().global_metrics.total_completed_steps() >= 1,
        TEST_TIMEOUT_MS,
    )
    .expect("timed out waiting for initial startup step");
    let steps_before = controller.status().global_metrics.total_completed_steps();

    controller.start_input_endpoint("test_input1").unwrap();
    wait(
        || controller.status().global_metrics.total_completed_steps() > steps_before,
        TEST_TIMEOUT_MS,
    )
    .expect("timed out waiting for single-step batch to complete");
    assert_eq!(
        controller.status().global_metrics.total_completed_steps(),
        steps_before + 1
    );
    assert_eq!(transmitted_records(&controller), NUM_RECORDS as u64);
    // Durable on S2 as soon as batch_end() returns (before stop()).
    assert_eq!(
        TOKIO.block_on(out_stream.check_tail()).unwrap().seq_num,
        NUM_RECORDS as u64
    );

    controller.stop().unwrap();
    let written = read_all_records(&out_stream, NUM_RECORDS);
    assert_eq!(
        parse_s2_insert_records(&written).zset().unwrap(),
        records(0..NUM_RECORDS).zset().unwrap()
    );
}

/// Verifies `S2StartFrom::SeqNum`, `TailOffset`, and `Timestamp` start modes.
#[engine_test(services(S2))]
pub fn s2_input_start_from_modes(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let mut fixture = S2TestFixture::new();
    let stream = fixture.create_stream("start-modes");

    append_records(&stream, 0..5);
    sleep(Duration::from_millis(25));
    append_records(&stream, 5..10);

    let all = read_all_records(&stream, 10);
    let split_ts = all[5].timestamp;
    assert!(split_ts > all[4].timestamp);

    let tempdir = TempDir::new().unwrap();
    for (label, start_from, expected_ids) in [
        ("seq_num", json!({"SeqNum": 6}), 6..10),
        ("tail_offset", json!({"TailOffset": 3}), 7..10),
        ("timestamp", json!({"Timestamp": split_ts}), 5..10),
    ] {
        let output_path = tempdir.path().join(format!("{label}.csv"));
        let config = pipeline_config(
            &format!("s2_start_{label}"),
            fixture.s2_input_config("start-modes", start_from),
            file_output_config(&output_path),
        );
        let controller = start_controller(engine, &TestCircuit::identity(relation()), &config);
        wait_for_transmitted(&controller, expected_ids.len() as u64);
        sleep(Duration::from_millis(100));
        assert_eq!(transmitted_records(&controller), expected_ids.len() as u64);
        controller.stop().unwrap();
        assert_csv_output_eq(&output_path, expected_ids);
    }
}

/// Fault-tolerance lifecycle: checkpoint across command records, crash without
/// checkpoint, hash-verified replay across command records + live continuation,
/// and clean restart without duplicates.
#[engine_test(requires(Storage, Checkpoints), services(S2))]
pub fn s2_input_fault_tolerance_checkpoint_and_replay(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let mut fixture = S2TestFixture::new();
    let stream = fixture.create_stream("ft-stream");

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let output_path = tempdir.path().join("output.csv");
    let config = ft_pipeline_config(
        "s2_ft_test",
        &storage_dir,
        fixture.s2_input_config("ft-stream", json!("Beginning")),
        file_output_config(&output_path),
    );
    let start_ft = || start_controller(engine, &ft_circuit(), &config);

    // Round 1: ingest 0..5 + fence pair + 5..8, checkpoint, stop.
    append_records(&stream, 0..5);
    append_fence_pair(&stream);
    append_records(&stream, 5..8);
    let controller = start_ft();
    wait_for_transmitted(&controller, 8);
    controller.checkpoint().unwrap();
    controller.stop().unwrap();
    assert_csv_output_eq(&output_path, 0..8);

    // Round 2: ingest 8..10 + fence pair + 10..12 and stop WITHOUT checkpointing.
    append_records(&stream, 8..10);
    append_fence_pair(&stream);
    append_records(&stream, 10..12);
    let controller = start_ft();
    wait_for_transmitted(&controller, 12);
    controller.stop().unwrap();
    assert_csv_output_eq(&output_path, 8..12);

    // Round 3: append 12..15 while stopped; replay 8..12 (with fence pair) + live 12..15.
    append_records(&stream, 12..15);
    let controller = start_ft();
    wait_for_transmitted(&controller, 15);
    sleep(Duration::from_millis(100));
    assert_eq!(transmitted_records(&controller), 15);
    controller.checkpoint().unwrap();
    controller.stop().unwrap();
    assert_csv_output_eq(&output_path, 8..15);

    // Round 4: restart with no new data (must not re-ingest), then live 15..18.
    let controller = start_ft();
    sleep(Duration::from_millis(150));
    assert_eq!(transmitted_records(&controller), 15);
    append_records(&stream, 15..18);
    wait_for_transmitted(&controller, 18);
    sleep(Duration::from_millis(100));
    assert_eq!(transmitted_records(&controller), 18);
    controller.stop().unwrap();
    assert_csv_output_eq(&output_path, 15..18);
}

/// Verifies `Tail` and `TailOffset(0)` anchor via the initial server heartbeat
/// in an empty checkpoint so records written while stopped are ingested on restart.
#[engine_test(requires(Storage, Checkpoints), services(S2))]
pub fn s2_input_tail_checkpoint_anchors_position(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let mut fixture = S2TestFixture::new();

    for (label, start_from) in [
        ("tail", json!("Tail")),
        ("tail_offset_zero", json!({"TailOffset": 0})),
    ] {
        let stream_name = format!("ft-{label}-anchor");
        let stream = fixture.create_stream(&stream_name);
        append_records(&stream, 0..5);

        let tempdir = TempDir::new().unwrap();
        let storage_dir = tempdir.path().join("storage");
        create_dir(&storage_dir).unwrap();
        let output_path = tempdir.path().join("output.csv");
        let config = ft_pipeline_config(
            &format!("s2_ft_{label}_anchor"),
            &storage_dir,
            fixture.s2_input_config(&stream_name, start_from),
            file_output_config(&output_path),
        );

        let controller = start_controller(engine, &ft_circuit(), &config);
        let deadline = Instant::now() + Duration::from_millis(TEST_TIMEOUT_MS);
        let anchored = loop {
            let cp = controller.checkpoint().unwrap();
            if let Some(raw) = cp.input_metadata.0.get("test_input1") {
                let meta: S2Metadata = serde_json::from_value(raw.clone()).unwrap();
                if meta.position_resolved {
                    break meta;
                }
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {label} to anchor"
            );
            sleep(Duration::from_millis(25));
        };
        assert_eq!(anchored.seq_num_range, 5..5);
        assert_eq!(transmitted_records(&controller), 0);
        controller.stop().unwrap();

        append_records(&stream, 5..8);
        let controller = start_controller(engine, &ft_circuit(), &config);
        wait_for_transmitted(&controller, 3);
        sleep(Duration::from_millis(100));
        assert_eq!(transmitted_records(&controller), 3);
        controller.stop().unwrap();
        assert_csv_output_eq(&output_path, 5..8);
    }
}

/// Verifies a non-existent S2 stream fails the input endpoint fatally without retrying.
#[engine_test(services(S2))]
pub fn s2_missing_stream_fails_fatally(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let fixture = S2TestFixture::new();
    let tempdir = TempDir::new().unwrap();
    let output_path = tempdir.path().join("missing.csv");
    let config = pipeline_config(
        "s2_missing_stream",
        fixture.s2_input_config("does-not-exist", json!("Beginning")),
        file_output_config(&output_path),
    );

    let controller = engine
        .controller(
            &TestCircuit::identity(relation()),
            &config,
            Box::new(|_, _| {}),
        )
        .unwrap();
    controller.start();

    wait(
        || {
            controller
                .status()
                .input_status()
                .get(&0)
                .unwrap()
                .fatal_error
                .lock()
                .unwrap()
                .is_some()
        },
        TEST_TIMEOUT_MS,
    )
    .expect("expected fatal error on input endpoint for non-existent S2 stream");
    let fatal = controller
        .status()
        .input_status()
        .get(&0)
        .unwrap()
        .fatal_error
        .lock()
        .unwrap()
        .clone()
        .unwrap()
        .to_lowercase();
    assert!(
        fatal.contains("stream_not_found") || fatal.contains("not found"),
        "unexpected fatal error: {fatal}"
    );
    controller.stop().unwrap();
}

#[cfg(test)]
mod tests {
    use feldera_types::config::TransportConfig;
    use feldera_types::transport::s2::{S2InputConfig, S2OutputConfig, S2StartFrom};
    use serde_json::{self, json};

    /// The output reports the endpoint reference when the SDK rejects the endpoint scheme.
    #[test]
    fn new_redacts_basin_on_invalid_endpoint() {
        use crate::transport::s2::S2OutputEndpoint;
        use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
        use feldera_types::secret_redaction::SecretRedactor;
        use std::sync::Arc;
        use tokio_util::sync::CancellationToken;

        let value = "private-output-basin";
        let reference = "${secret:kubernetes:s2-output/basin}";
        let redactor = Arc::new(SecretRedactor::new());
        redactor.register(reference, value);
        let config = S2OutputConfig {
            basin: value.to_string(),
            stream: "stream".to_string(),
            auth_token: "token".into(),
            endpoint: Some("bad scheme://localhost".to_string()),
        };
        let error = S2OutputEndpoint::new(config, redactor, CancellationToken::new())
            .err()
            .expect("invalid endpoint");
        let diagnostic = error.downcast_ref::<ConnectorDiagnostic>().unwrap();
        assert_eq!(
            diagnostic.message(),
            format!(
                "S2 output initialization failed for stream 'stream' in basin '{reference}': invalid endpoint scheme: only http and https are supported"
            )
        );
    }

    #[test]
    fn config_wire_format_and_checkpoint_metadata() {
        use crate::transport::s2::S2Metadata as Metadata;

        let minimal: S2InputConfig =
            serde_json::from_str(r#"{"basin":"b","stream":"s","auth_token":"t"}"#).unwrap();
        assert_eq!(minimal.start_from, S2StartFrom::Beginning);
        assert_eq!(minimal.endpoint, None);
        assert!(
            !serde_json::to_string(&minimal)
                .unwrap()
                .contains("endpoint")
        );

        for (variant, expected) in [
            (r#"{"SeqNum":10}"#, S2StartFrom::SeqNum(10)),
            (r#"{"Timestamp":1000}"#, S2StartFrom::Timestamp(1000)),
            (r#"{"TailOffset":5}"#, S2StartFrom::TailOffset(5)),
            (r#""Beginning""#, S2StartFrom::Beginning),
            (r#""Tail""#, S2StartFrom::Tail),
        ] {
            let parsed: S2InputConfig = serde_json::from_str(&format!(
                r#"{{"basin":"b","stream":"s","auth_token":"t","start_from":{variant}}}"#
            ))
            .unwrap();
            assert_eq!(parsed.start_from, expected);
        }

        for (transport, name) in [
            (TransportConfig::S2Input(minimal), "s2_input"),
            (
                TransportConfig::S2Output(S2OutputConfig {
                    basin: "b".to_string(),
                    stream: "s".to_string(),
                    auth_token: "t".into(),
                    endpoint: Some("http://localhost:8080".to_string()),
                }),
                "s2_output",
            ),
        ] {
            assert_eq!(transport.name(), name);
            let roundtripped: TransportConfig =
                serde_json::from_value(serde_json::to_value(&transport).unwrap()).unwrap();
            assert_eq!(roundtripped, transport);
        }

        // Fresh and legacy checkpoints (missing `position_resolved`) deserialize as unresolved.
        let fresh = Metadata::from_resume_info(None).unwrap();
        assert_eq!(
            (fresh.seq_num_range, fresh.position_resolved),
            (0..0, false)
        );
        let legacy = Metadata::from_resume_info(Some(json!({
            "seq_num_range": { "start": 0, "end": 0 }
        })))
        .unwrap();
        assert_eq!(
            (legacy.seq_num_range, legacy.position_resolved),
            (0..0, false)
        );
        let modern = Metadata::from_resume_info(Some(
            serde_json::to_value(Metadata {
                seq_num_range: 6..10,
                position_resolved: true,
            })
            .unwrap(),
        ))
        .unwrap();
        assert_eq!(
            (modern.seq_num_range, modern.position_resolved),
            (6..10, true)
        );
    }

    #[test]
    fn output_parse_records_splits_lines_and_validates_eagerly() {
        use crate::transport::s2::output::parse_output_records;
        use s2_sdk::types::BatchLimits;

        let records = parse_output_records(b"\n{\"a\":1}\n\n{\"a\":2}").unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].body().as_ref(), b"{\"a\":1}");
        assert_eq!(records[1].body().as_ref(), b"{\"a\":2}");
        assert!(parse_output_records(b"\n\n").unwrap().is_empty());

        let mut buf = b"{\"ok\":true}\n".to_vec();
        buf.extend(std::iter::repeat_n(b'x', BatchLimits::MAX.bytes));
        assert!(
            parse_output_records(&buf)
                .unwrap_err()
                .to_string()
                .contains("failed to validate AppendRecord")
        );
    }

    #[test]
    fn output_endpoint_lifecycle_memory_and_inflight_shutdown() {
        use crate::transport::s2::S2OutputEndpoint;
        use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
        use feldera_adapterlib::test::MockOutputCallbacks;
        use feldera_adapterlib::transport::OutputEndpoint;
        use std::net::TcpListener;
        use std::sync::{Arc, mpsc};
        use std::thread;
        use std::time::{Duration, Instant};
        use tokio_util::sync::CancellationToken;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (accepted_tx, accepted_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let server = thread::spawn(move || {
            if let Ok((_stream, _)) = listener.accept() {
                let _ = accepted_tx.send(());
                let _ = done_rx.recv_timeout(Duration::from_secs(5));
            }
        });

        let shutdown = CancellationToken::new();
        let mut endpoint = S2OutputEndpoint::new(
            S2OutputConfig {
                basin: "test-basin".to_string(),
                stream: "test-stream".to_string(),
                auth_token: "tok_test123".into(),
                endpoint: Some(format!("http://{addr}")),
            },
            Arc::default(),
            shutdown.clone(),
        )
        .unwrap();
        endpoint.connect(Arc::new(MockOutputCallbacks)).unwrap();

        assert!(!endpoint.is_fault_tolerant());
        assert_eq!(endpoint.memory(), 0);
        endpoint.push_buffer(b"\n\n").unwrap();
        endpoint.batch_end().unwrap();

        let key_err = endpoint.push_key(Some(b"k"), Some(b"v"), &[]).unwrap_err();
        assert!(key_err.to_string().contains("push_key is not supported"));

        endpoint.push_buffer(b"{\"id\":1}\n").unwrap();
        assert!(endpoint.memory() > 0);

        let shutdown_trigger = shutdown.clone();
        let canceller = thread::spawn(move || {
            let _ = accepted_rx.recv_timeout(Duration::from_secs(2));
            shutdown_trigger.cancel();
        });

        let started = Instant::now();
        let err = endpoint.batch_end().unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(
            err.downcast_ref::<ConnectorDiagnostic>()
                .unwrap()
                .message()
                .contains("shutdown")
        );
        assert_eq!(endpoint.memory(), 0);

        let post = endpoint.push_buffer(b"{\"id\":2}\n").unwrap_err();
        assert!(
            post.downcast_ref::<ConnectorDiagnostic>()
                .unwrap()
                .message()
                .contains("shutdown")
        );

        let _ = done_tx.send(());
        canceller.join().unwrap();
        server.join().unwrap();
    }

    #[test]
    fn open_s2_stream_cloud_default_and_validation() {
        use crate::transport::s2::open_s2_stream;
        use feldera_types::secret::Secret;

        let (client, stream) = open_s2_stream(
            "test-basin",
            "test-stream",
            &Secret::from("tok_test123"),
            None,
        )
        .unwrap();
        assert_eq!(stream.basin_name().as_ref(), "test-basin");
        assert_eq!(stream.name().as_ref(), "test-stream");
        client.close();

        assert!(open_s2_stream("INVALID_BASIN!", "s", &Secret::from("tok"), None).is_err());
    }
}
