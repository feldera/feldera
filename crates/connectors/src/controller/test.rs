use super::{
    Action, BatchQueue, BatchQueueEntry, ControllerInner, EndpointId, FtState, IDLE_STEP_INTERVAL,
    LastCheckpoint, OutputEndpointDescr, QueuedOutput, StepSelection, StepTrigger,
    TransactionState,
    journal::{InputChecksums, InputLog, StepMetadata},
    stats::CompletionToken,
};
#[cfg(test)]
use super::{IdleStepTimer, OutputEndpointControl, TimedPush};
#[cfg(feature = "with-avro")]
use crate::catalog::AvroStream;
#[cfg(test)]
use crate::controller::{ControllerStatusContext, TransactionInfo};
use crate::{
    ConfigError, Controller, ControllerError, InputConsumer, InputEndpoint, OutputEndpoint,
    OutputEndpointCallbacks, TransactionToCommit, TransportInputEndpoint,
    catalog::{
        ArrowStream, CircuitCatalog, DeCollectionHandle, DeCollectionStream, InputCollectionHandle,
        OutputCollectionHandles,
    },
    engine::{
        CheckpointCommitter, CircuitDriver, CircuitFactory, EngineCircuit, EngineMetrics,
        EngineRuntime, FailureReporter, Initiators, JsonProfileChunks, NextOutput, OpenInput,
        OpenTransaction, OutputBatch, OutputConnector, OutputSource, PipelineStorage,
        TransactionCommitMetadata,
    },
    format::{LineSplitter, SpongeSplitter},
    preprocess::{DecryptionPreprocessorFactory, PassthroughPreprocessorFactory},
    test::{
        engine_test, init_test_logger,
        pipeline::{
            ControllerErrorCallback, ControllerOptions, PipelineTestEngine, TestCircuit, query,
        },
        published_schema, read, relations, render, rows,
    },
    transport::{
        InputQueue, InputQueueEntry, InputReader, InputReaderCommand,
        http::{HttpInputEndpoint, REPLAY_GATES},
        input_transport_config_to_endpoint, set_barrier, set_failure,
    },
};
use anyhow::anyhow;
use arrow::array::{Array, Int64Array};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use crossbeam::sync::{Parker, Unparker};
use csv::{ReaderBuilder as CsvReaderBuilder, WriterBuilder as CsvWriterBuilder};
use feldera_adapterlib::{
    catalog::{RecordFormat, SerBatch, SerBatchReader, SerCursor, SerKeyRange, SerTrace},
    format::{BufferSize, Encoder, InputBuffer, OutputConsumer, Parser, Splitter},
    postprocess::{
        Postprocessor, PostprocessorCreateError, PostprocessorFactory, PostprocessorRegistry,
    },
    preprocess::{
        Preprocessor, PreprocessorCreateError, PreprocessorFactory, PreprocessorRegistry,
    },
    test::{Updates, default_timeout_ms, wait},
    transport::{
        IntegratedInputEndpoint, OutputBatchType, Resume, Step, TransmittedTotals,
        require_resume_features,
    },
};
use feldera_storage::tokio::TOKIO;
use feldera_types::memory_pressure::MemoryPressure;
use feldera_types::serde_with_context::SqlSerdeConfig;
use feldera_types::size::ConfigSize;
use feldera_types::{
    adapter_stats::{ConnectorHealth, ExternalOutputEndpointMetrics},
    checkpoint::CheckpointMetadata,
    config::{
        ConnectorConfig, DynamicConfig, DynamicResources, FormatConfig, FtModel,
        InputEndpointConfig, OutputBufferConfig, OutputEndpointConfig, PipelineConfig,
    },
    coordination::{StepAction, StepInputs, StepRequest},
    error::DetailedError,
    postprocess::PostprocessorConfig,
    preprocess::PreprocessorConfig,
    program_schema::{Relation, SqlIdentifier},
    transport::http::HttpInputConfig,
};
use jiff::Timestamp;
use proptest::prelude::*;
use serde_json::json;
use std::{
    borrow::Cow,
    cmp::min,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    fs::{File, create_dir},
    io::Write,
    iter::repeat_n,
    ops::Range,
    panic::resume_unwind,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread::{self, sleep},
    time::{Duration, Instant},
};
use tempfile::{NamedTempFile, TempDir};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tracing::info;
use uuid::Uuid;

#[engine_test]
pub fn start_after_cyclic(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": {
            "test_input1.endpoint1": {
                "stream": "test_input1",
                "labels": [
                    "label1"
                ],
                "start_after": "label2",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": "file1"
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "array": true,
                        "update_format": "raw"
                    }
                }
            },
            "test_input1.endpoint2": {
                "stream": "test_input1",
                "labels": [
                    "label2"
                ],
                "start_after": "label1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": "file2"
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "array": true,
                        "update_format": "raw"
                    }
                }
            }
        }
    }))
    .unwrap();
    let Err(err) = engine.controller(
        &identity(&[None]),
        &config,
        Box::new(|e, _| panic!("error: {e}")),
    ) else {
        panic!("expected to fail")
    };

    assert_eq!(
        &err.to_string(),
        "invalid controller configuration: cyclic 'start_after' dependency detected: endpoint 'test_input1.endpoint1' with label 'label1' waits for endpoint 'test_input1.endpoint2' with label 'label2', which waits for endpoint 'test_input1.endpoint1' with label 'label1'"
    );
}

#[engine_test]
pub fn start_after(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    // Two JSON files with a few records each.
    let temp_input_file1 = NamedTempFile::new().unwrap();
    let temp_input_file2 = NamedTempFile::new().unwrap();

    temp_input_file1
        .as_file()
        .write_all(br#"[{"id": 1, "b": true, "s": "foo"}, {"id": 2, "b": true, "s": "foo"}]"#)
        .unwrap();
    temp_input_file2
        .as_file()
        .write_all(br#"[{"id": 3, "b": true, "s": "foo"}, {"id": 4, "b": true, "s": "foo"}]"#)
        .unwrap();

    // Controller configuration with two input connectors;
    // the second starts after the first one finishes.
    let config: PipelineConfig = serde_json::from_value(json! ({
        "name": "test",
        "workers": 4,
        "inputs": {
            "test_input1.endpoint1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "labels": [
                        "backfill"
                    ],
                    "config": {
                        "path": temp_input_file1.path(),
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "array": true,
                        "update_format": "raw"
                    }
                }
            },
            "test_input1.endpoint2": {
                "stream": "test_input1",
                "start_after": "backfill",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file2.path(),
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "array": true,
                        "update_format": "raw"
                    }
                }
            }
        }
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();

    // Wait 3 seconds, assert(no data in the output table)

    // Unpause the first connector.

    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();

    let result = controller
        .execute_query_text_sync("select * from test_output1 order by id")
        .unwrap();

    let expected = r#"+----+------+---+-----+
| id | b    | i | s   |
+----+------+---+-----+
| 1  | true |   | foo |
| 2  | true |   | foo |
| 3  | true |   | foo |
| 4  | true |   | foo |
+----+------+---+-----+"#;

    assert_eq!(&result, expected);
    controller.stop().unwrap();
}

/// A panic on the circuit thread after initialization must reach the error
/// callback as `ControllerPanic`; otherwise the server never learns that the
/// pipeline died and keeps reporting it as running.
#[engine_test]
pub fn circuit_thread_panic_is_reported(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "inputs": {}
    }))
    .unwrap();

    let errors = Arc::new(Mutex::new(Vec::new()));
    let errors_clone = errors.clone();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(move |e, _| errors_clone.lock().unwrap().push(e.error_code())),
        )
        .unwrap();
    controller.start();

    // The circuit thread runs this callback, so the panic unwinds through it.
    // `resume_unwind` skips the panic hook.  With `RUST_BACKTRACE=1`, the hook
    // resolves a backtrace under a process-wide lock that other panicking
    // tests share, which can delay the report past the timeout below.
    controller.start_json_profile(Box::new(|_| {
        resume_unwind(Box::new("injected circuit thread panic"))
    }));

    // A short timeout: without the fix the report never arrives.
    wait(|| !errors.lock().unwrap().is_empty(), 10_000)
        .expect("the circuit thread panic was not reported");
    assert_eq!(errors.lock().unwrap().as_slice(), ["ControllerPanic"]);

    let stop_error = controller
        .stop()
        .expect_err("stopping a controller whose circuit thread panicked must fail");
    assert_eq!(stop_error.error_code(), "ControllerPanic");
}

/// A resize changes the memory budget, or caps it when `max_rss` sets it. The
/// pipeline reports only the last `memory_max` it got; an update without one
/// changes nothing.
#[engine_test]
pub fn resize_sets_memory_budget(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let resize = |cpu_cores_max: Option<f64>, memory_mb: Option<u64>| DynamicConfig {
        resources: DynamicResources {
            cpu_cores_max,
            memory_max: memory_mb.map(ConfigSize::from_mb),
            ..Default::default()
        },
    };

    // DataFusion keeps 5% of 1000 MB, so the limit is 950 MB; a resize to
    // 600 MB leaves 550 MB. The test machine has more memory than that.
    for (max_rss_mb, memory_mb, update, expected_mb) in [
        (None, Some(1_000), resize(None, Some(600)), 550),
        // `max_rss` sets the budget, and `memory_max` caps it.
        (Some(1_000), None, resize(None, Some(600)), 550),
        (Some(1_000), None, resize(None, Some(2_000)), 950),
        // DataFusion reserved 50 MB, but keeps at most half of 40 MB.
        (None, Some(1_000), resize(None, Some(40)), 20),
        // No `memory_max`: CPU only.
        (None, Some(1_000), resize(Some(4.0), None), 950),
    ] {
        let config: PipelineConfig = serde_json::from_value(json!({
            "name": "test",
            "workers": 1,
            "max_rss": max_rss_mb.map(ConfigSize::from_mb),
            "resources": { "memory_max": memory_mb.map(ConfigSize::from_mb) },
            "inputs": {}
        }))
        .unwrap();
        let controller = engine
            .controller(
                &identity(&[None]),
                &config,
                Box::new(|e, _| panic!("error: {e}")),
            )
            .unwrap();
        let limit_mb = || {
            controller
                .inner
                .runtime
                .metrics()
                .runtime
                .unwrap()
                .max_rss_bytes
                .unwrap()
                / 1_000_000
        };
        assert_eq!(limit_mb(), 950);
        assert_eq!(controller.memory_max(), memory_mb.map(ConfigSize::from_mb));

        controller.apply_dynamic_config(update.clone());
        assert_eq!(limit_mb(), expected_mb, "{update:?}");
        let reported_mb = match update.resources.memory_max {
            Some(memory_max) => Some(memory_max.as_bytes() / 1_000_000),
            None => memory_mb,
        };
        assert_eq!(
            controller.memory_max(),
            reported_mb.map(ConfigSize::from_mb)
        );
        controller.stop().unwrap();
    }
}

/// An output endpoint that blocks in `push_buffer` until the test releases it,
/// standing in for a sink that has stopped accepting data.
pub(crate) struct BlockedOutputEndpoint {
    /// Set once the endpoint is blocked inside `push_buffer`, so that the test
    /// can wait for the connector to be genuinely stuck rather than guess.
    pub(crate) blocked: Arc<AtomicBool>,

    /// Cleared by the test to let the endpoint (and thus the pipeline
    /// shutdown) proceed.
    pub(crate) hold: Arc<AtomicBool>,
}

impl OutputEndpoint for BlockedOutputEndpoint {
    fn connect(
        &mut self,
        _callbacks: Arc<dyn OutputEndpointCallbacks>,
    ) -> Result<(), anyhow::Error> {
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn push_buffer(&mut self, _buffer: &[u8]) -> Result<(), anyhow::Error> {
        self.blocked.store(true, Ordering::Release);
        while self.hold.load(Ordering::Acquire) {
            sleep(Duration::from_millis(10));
        }
        Ok(())
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> Result<(), anyhow::Error> {
        unreachable!("the test uses a format that pushes buffers, not keys")
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

/// An output endpoint that keeps every buffer that it gets.
struct RecordingOutputEndpoint(Arc<Mutex<Vec<u8>>>);

impl OutputEndpoint for RecordingOutputEndpoint {
    fn connect(
        &mut self,
        _callbacks: Arc<dyn OutputEndpointCallbacks>,
    ) -> Result<(), anyhow::Error> {
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn push_buffer(&mut self, buffer: &[u8]) -> Result<(), anyhow::Error> {
        self.0.lock().unwrap().extend_from_slice(buffer);
        Ok(())
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> Result<(), anyhow::Error> {
        unreachable!("the test uses a format that pushes buffers, not keys")
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

/// Random rows, written as CSV to a file that a secret names, reach the output file that
/// another secret names, whatever the batch sizes and buffering of the pipeline.
#[engine_test]
pub fn proptest_csv_file(engine: &dyn PipelineTestEngine) {
    let relation = relation();
    let cases = (
        rows::batches(&relation, "id", 1..=1, 5000),
        1..100usize,
        1..2000usize,
        1..1000usize,
        1..100usize,
    );
    proptest!(ProptestConfig::with_cases(30), |((
        batches,
        min_batch_size_records,
        max_buffering_delay_usecs,
        input_buffer_size_bytes,
        output_buffer_size_records,
    ) in cases)| {
        let rows = &batches[0];
        let input_file = NamedTempFile::new().unwrap();
        let output_path = NamedTempFile::new().unwrap().into_temp_path();
        let output = output_path.to_str().unwrap().to_string();
        output_path.close().unwrap();

        let secrets_dir = TempDir::new().unwrap();
        create_dir(secrets_dir.path().join("kubernetes")).unwrap();
        create_dir(secrets_dir.path().join("kubernetes/paths")).unwrap();
        std::fs::write(
            secrets_dir.path().join("kubernetes/paths/input"),
            input_file.path().as_os_str().as_encoded_bytes(),
        )
        .unwrap();
        std::fs::write(secrets_dir.path().join("kubernetes/paths/output"), &output).unwrap();

        let config: PipelineConfig = serde_json::from_value(json!({
            "secrets_dir": secrets_dir.path(),
            "min_batch_size_records": min_batch_size_records,
            "max_buffering_delay_usecs": max_buffering_delay_usecs,
            "name": "test",
            "workers": 4,
            "inputs": {
                "test_input1": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "file_input",
                        "config": {
                            "path": "${secret:kubernetes:paths/input}",
                            "buffer_size_bytes": input_buffer_size_bytes,
                            "follow": false
                        }
                    },
                    "format": { "name": "csv" }
                }
            },
            "outputs": {
                "test_output1": {
                    "stream": "test_output1",
                    "transport": {
                        "name": "file_output",
                        "config": { "path": "${secret:kubernetes:paths/output}" }
                    },
                    "format": {
                        "name": "csv",
                        "config": { "buffer_size_records": output_buffer_size_records }
                    }
                }
            }
        }))
        .unwrap();

        std::fs::write(input_file.path(), render::csv(&relation, rows.rows())).unwrap();
        let controller = engine
            .controller(
                &TestCircuit::identity(relation.clone()),
                &config,
                Box::new(|error, _| panic!("error: {error}")),
            )
            .unwrap();
        controller.start();
        wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();
        prop_assert_eq!(
            controller
                .status()
                .output_status()
                .get(&0)
                .unwrap()
                .transmitted_records(),
            rows.len() as u64
        );
        controller.stop().unwrap();

        let output_rows = read::csv_updates(&relation, &std::fs::read(&output).unwrap()).unwrap();
        prop_assert!(output_rows.weights().iter().all(|weight| *weight == 1));
        prop_assert_eq!(output_rows.zset().unwrap(), rows.zset().unwrap());
        std::fs::remove_file(&output).unwrap();
    });
}

#[derive(Clone)]
struct FtTestRound {
    n_records: usize,
    do_checkpoint: bool,
    pause_afterward: bool,
    immediate_checkpoint: bool,

    /// Apply function to modify pipeline configuration before starting the pipeline.
    /// Modified config prevents the pipeline from replaying the journal; however it
    /// should still produce the same result by replaying inputs from the last checkpointed
    /// offset.
    modify_config: Option<fn(PipelineConfig) -> PipelineConfig>,
}

impl FtTestRound {
    fn with_checkpoint(n_records: usize) -> Self {
        Self {
            n_records,
            do_checkpoint: true,
            pause_afterward: false,
            immediate_checkpoint: false,
            modify_config: None,
        }
    }
    fn without_checkpoint(n_records: usize) -> Self {
        Self {
            n_records,
            do_checkpoint: false,
            pause_afterward: false,
            immediate_checkpoint: false,
            modify_config: None,
        }
    }
    fn with_pause_afterward(self) -> Self {
        Self {
            pause_afterward: true,
            ..self
        }
    }

    fn with_modify_config(self, f: fn(PipelineConfig) -> PipelineConfig) -> Self {
        Self {
            modify_config: Some(f),
            ..self
        }
    }

    /// Requests a checkpoint immediately upon resume, without waiting for
    /// records to be replayed.  This helps catch regression for bugs in
    /// handling this case (usually because the initial input positions are
    /// written as empty instead of as a copy of the previous positions).
    fn immediate_checkpoint() -> Self {
        Self {
            n_records: 0,
            do_checkpoint: false,
            pause_afterward: false,
            immediate_checkpoint: true,
            modify_config: None,
        }
    }
}

/// The table and view of the cases.
pub fn relation() -> Relation {
    relations::basic("controller_rows")
}

/// The key of [`relation`], for the cases of the aliased-index circuit.
pub fn key_relation() -> Relation {
    relations::basic_key("controller_key")
}

/// Returns the identity circuit over [`relation`]: one table and one view per entry of
/// `persistent_output_ids`, each view with that persistent id.
pub(crate) fn identity(persistent_output_ids: &[Option<&str>]) -> TestCircuit {
    TestCircuit::Identity {
        relation: relation(),
        persistent_output_ids: persistent_output_ids
            .iter()
            .map(|id| id.map(str::to_string))
            .collect(),
        input_properties: Vec::new(),
        materialized: true,
        persistent_ids: true,
        table_version: 0,
        attribute_defaults: BTreeMap::new(),
    }
}

/// Returns the CSV record of the row of [`relation`] with `id`: `b` false, `i` NULL, and `s`
/// empty.
pub(crate) fn for_id(id: usize) -> (usize, bool, Option<i64>, &'static str) {
    (id, false, None, "")
}

/// Returns the rows of [`relation`] with `ids`, as [`for_id`] writes them, each inserted
/// once.
pub(crate) fn for_ids(ids: impl IntoIterator<Item = usize>) -> Updates {
    let rows: Vec<String> = ids
        .into_iter()
        .map(|id| json!({"id": id, "b": false, "i": null, "s": ""}).to_string())
        .collect();
    let rows: Vec<(i64, &str)> = rows.iter().map(|row| (1, row.as_str())).collect();
    Updates::from_json(published_schema(&relation()), &rows).unwrap()
}

/// Reads `path` and ensures that it contains the rows of [`for_ids`] with the ids in
/// `expect`.
#[track_caller]
pub(crate) fn check_file_contents(path: &Path, expect: Range<usize>) {
    check_file_ids(path, expect);
}

/// Reads `path` and ensures that it contains exactly the rows of [`for_ids`] with the ids in
/// `expect`, which need not be contiguous, each with weight 1.
#[track_caller]
pub(crate) fn check_file_ids(path: &Path, expect: impl IntoIterator<Item = usize>) {
    let actual = read::csv_updates(&relation(), &std::fs::read(path).unwrap()).unwrap();
    assert!(actual.weights().iter().all(|weight| *weight == 1));
    let expect = for_ids(expect);
    assert_eq!(actual.len(), expect.len());
    assert_eq!(actual.zset().unwrap(), expect.zset().unwrap());
}

pub(crate) fn count_endpoint_records(controller: &Controller, output_index: usize) -> u64 {
    let endpoint_id = controller
        .inner
        .output_endpoint_id_by_name(&format!("test_output{}", output_index + 1))
        .unwrap();
    controller
        .status()
        .output_status()
        .get(&endpoint_id)
        .unwrap()
        .transmitted_records()
}

pub(crate) fn collect_endpoint_records(controller: &Controller, n: usize) -> Vec<usize> {
    (0..n)
        .map(|i| count_endpoint_records(controller, i) as usize)
        .collect()
}

/// Default budget for [`wait_for_records`] to observe the expected output.
pub(crate) const OUTPUT_TIMEOUT_MS: u64 = 10_000;

/// Longer output budget for waits taken while a suspend is in progress.
///
/// While a suspend is pending, the controller advances only the barrier inputs
/// while re-attempting the checkpoint each step, so under CI CPU contention
/// output can lag far behind input even though stepping keeps making forward
/// progress. Using the default [`OUTPUT_TIMEOUT_MS`] in that window makes the
/// suspend tests flake. Matches the 100s budget already used for the
/// suspend-completion `recv_timeout` in these tests.
pub(crate) const SUSPEND_OUTPUT_TIMEOUT_MS: u64 = 100_000;

/// Like `println!`, but prefixes a UTC timestamp so test output interleaves
/// legibly with the controller's tracing logs when diagnosing timing issues.
macro_rules! tprintln {
    ($($arg:tt)*) => {
        println!("[{}] {}", jiff::Timestamp::now().strftime("%H:%M:%S%.6f"), format_args!($($arg)*))
    };
}

/// Wait until every output endpoint has received at least the expected number
/// of records, then verify the counts match exactly, using the default
/// [`OUTPUT_TIMEOUT_MS`] budget.
#[track_caller]
pub(crate) fn wait_for_records(controller: &Controller, expect_n: &[usize]) {
    wait_for_records_within(controller, expect_n, OUTPUT_TIMEOUT_MS);
}

/// Like [`wait_for_records`], but waits up to `timeout_ms` for the records to
/// arrive.
#[track_caller]
pub(crate) fn wait_for_records_within(
    controller: &Controller,
    expect_n: &[usize],
    timeout_ms: u64,
) {
    tprintln!("waiting for {expect_n:?} records...");
    let n = expect_n.len();
    let mut last_n = repeat_n(0, n).collect::<Vec<_>>();
    wait(
        || {
            let new_n = collect_endpoint_records(controller, n);
            for i in 0..n {
                if new_n[i] > last_n[i] {
                    tprintln!("received {} records on test_output{}", new_n[i], i + 1);
                }
            }
            last_n = new_n;
            last_n
                .iter()
                .zip(expect_n.iter())
                .all(|(&last, &expect)| last >= expect)
        },
        timeout_ms,
    )
    .unwrap();

    // No more records should arrive, but give the controller some time
    // to send some more in case there's a bug.
    sleep(Duration::from_millis(100));

    // Then verify that the number is as expected.
    assert_eq!(&collect_endpoint_records(controller, n), expect_n);
}

fn assert_bounded_suspend_steps(controller: &Controller, suspend_request_step: u64) {
    let suspend_complete_step = controller.status().global_metrics.total_initiated_steps();
    let suspend_steps = suspend_complete_step.saturating_sub(suspend_request_step);

    assert!(
        suspend_steps <= 1000,
        "suspend advanced {suspend_steps} steps while waiting for barriers \
         ({suspend_request_step}..{suspend_complete_step})"
    );
}

/// Runs a basic test of fault tolerance.
///
/// The test proceeds in multiple rounds. For each element of `rounds`, the
/// test writes `n_records` records to the input file, and starts the
/// pipeline and waits for it to process the data.  If `do_checkpoint` is
/// true, it creates a new checkpoint. Then it stops the pipeline, checks
/// that the output is as expected, and goes on to the next round.
///
/// This also tests that the controller resolves secrets and that it freshly
/// resolves them every time it resumes from a checkpoint, by using a secret for
/// the location of its input and output files and renaming these files before
/// each round.  If the controller did not re-resolve the secrets when it
/// resumes, then it would try to read an input file that was no longer there,
/// or it would try to write output to an old location, and in either case that
/// would cause an error.
fn test_ft(engine: &dyn PipelineTestEngine, rounds: &[FtTestRound]) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();

    // This allows the temporary directory to be deleted when we finish.  If
    // you want to keep it for inspection instead, comment out the following
    // line and then remove the comment markers on the two lines after that.
    let tempdir_path = tempdir.path();
    //let tempdir_path = tempdir.into_path();
    //println!("{}", tempdir_path.display());

    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();

    create_dir(tempdir.path().join("kubernetes")).unwrap();
    create_dir(tempdir.path().join("kubernetes/paths")).unwrap();

    const INPUT_SECRET_REFERENCE: &str = "${secret:kubernetes:paths/input}";
    const OUTPUT_SECRET_REFERENCE: &str = "${secret:kubernetes:paths/output}";

    let mut config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": {
            "path": storage_dir,
        },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
        "secrets_dir": tempdir_path,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": INPUT_SECRET_REFERENCE,
                        "follow": true
                    }
                },
                "format": {
                    "name": "csv"
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "file_output",
                    "config": {
                        "path": OUTPUT_SECRET_REFERENCE,
                    }
                },
                "format": {
                    "name": "csv",
                    "config": {}
                }
            }
        }
    }))
    .unwrap();

    // Number of records written to the input.
    let mut total_records = 0usize;

    // Number of input records included in the latest checkpoint (always <=
    // total_records).
    let mut checkpointed_records = 0usize;

    let mut paused = false;

    let mut prev_input_path = None;
    let mut prev_output_path = None;

    const TABOO: &str = "TABOO";

    for (
        round,
        FtTestRound {
            n_records,
            do_checkpoint,
            pause_afterward,
            immediate_checkpoint,
            modify_config,
        },
    ) in rounds.iter().cloned().enumerate()
    {
        // Create input file, or move it from its previous location.
        let input_path = tempdir_path.join(format!("{TABOO}-input{round}.csv"));
        let input_file = if let Some(prev_input_path) = &prev_input_path {
            std::fs::rename(prev_input_path, &input_path).unwrap();
            File::options().append(true).open(&input_path).unwrap()
        } else {
            File::create_new(&input_path).unwrap()
        };
        let mut writer = CsvWriterBuilder::new()
            .has_headers(false)
            .from_writer(&input_file);

        // Move output file from its previous location, if any.
        let output_path = tempdir_path.join(format!("{TABOO}-output{round}.csv"));
        if let Some(prev_output_path) = &prev_output_path {
            std::fs::rename(prev_output_path, &output_path).unwrap();
        };

        // Update secrets to point to new locations.
        for (name, path) in [("input", &input_path), ("output", &output_path)] {
            std::fs::write(
                tempdir.path().join("kubernetes/paths").join(name),
                path.as_os_str().as_encoded_bytes(),
            )
            .unwrap();
        }
        std::fs::write(
            tempdir.path().join("kubernetes/paths/input"),
            input_path.as_os_str().as_encoded_bytes(),
        )
        .unwrap();
        std::fs::write(
            tempdir.path().join("kubernetes/paths/output"),
            output_path.as_os_str().as_encoded_bytes(),
        )
        .unwrap();

        println!(
            "--- round {round}: {}{}{}add {n_records} records{}, {} --- ",
            if modify_config.is_some() {
                "run pipeline with modified config, "
            } else {
                ""
            },
            if paused { "unpause the input, " } else { "" },
            if immediate_checkpoint {
                "immediately initiate a checkpoint, "
            } else {
                ""
            },
            if pause_afterward {
                ", then pause the input"
            } else {
                ""
            },
            if do_checkpoint {
                "and checkpoint"
            } else {
                "no checkpoint"
            },
        );

        // Write records to the input file.
        println!(
            "Writing records {total_records}..{}",
            total_records + n_records
        );
        if n_records > 0 {
            for id in total_records..total_records + n_records {
                writer.serialize(for_id(id)).unwrap();
            }
            writer.flush().unwrap();
            total_records += n_records;
        }

        // Start pipeline.
        println!("start pipeline");

        if let Some(modify_config) = modify_config {
            config = modify_config(config);
        }

        let controller = engine
            .controller(
                &identity(&[Some("output")]),
                &config,
                Box::new(|e, _| panic!("error: {e}")),
            )
            .unwrap();
        controller.start();

        let (sender, receiver) = oneshot::channel();
        if immediate_checkpoint {
            println!("start checkpoint in background");
            controller.start_checkpoint(Box::new(move |result| sender.send(result).unwrap()));
        } else {
            // Wait for replay for finish and then check that the input endpoint's
            // pause state matches what it should be.
            wait(|| !controller.is_replaying(), 10_000).unwrap();
            assert_eq!(
                controller.is_input_endpoint_paused("test_input1").unwrap(),
                paused
            );
        }

        // Wait for the records that are not in the checkpoint to be
        // processed or replayed.
        let expect_n = total_records - checkpointed_records;
        if paused && expect_n > 0 {
            controller.start_input_endpoint("test_input1").unwrap();
            paused = false;
        }
        println!(
            "wait for {} records {checkpointed_records}..{total_records}",
            expect_n
        );
        wait_for_records(&controller, &[total_records]);

        if pause_afterward {
            controller.pause_input_endpoint("test_input1").unwrap();
            paused = true;

            // Wait to journal the pause.
            wait(
                || {
                    !controller
                        .status()
                        .global_metrics
                        .step_requested
                        .load(Ordering::Relaxed)
                },
                1000,
            )
            .unwrap();

            // Make sure the step gets executed.
            sleep(Duration::from_millis(1000));
        }

        // Checkpoint, if requested.
        if immediate_checkpoint {
            println!("wait for checkpoint to complete");
            receiver.blocking_recv().unwrap().unwrap();
        } else if do_checkpoint {
            println!("checkpoint");
            controller.checkpoint().unwrap();
        }

        // Stop controller.
        println!("stop controller");
        controller.stop().unwrap();

        // Read output and compare. Our output adapter, which is not
        // fault-tolerant, truncates the output file to length 0 each
        // time. Therefore, the output file should contain all the records
        // in `checkpointed_records..total_records`.
        check_file_contents(&output_path, checkpointed_records..total_records);

        if do_checkpoint || immediate_checkpoint {
            checkpointed_records = total_records;

            // Read the stored state to resume from and make sure that, as
            // JSON:
            //
            // - The TABOO string does not appear in it.  It must not be in
            //   there because it appears only in the expanded version of the
            //   secret, not in the name of the secret.
            //
            // - The INPUT_SECRET_REFERENCE and OUTPUT_SECRET_REFERENCE strings
            //   do appear in it.  These must be there because they are what
            //   expands to the secrets.
            let checkpoint = open_storage(engine, &config)
                .latest_checkpoint()
                .unwrap()
                .expect("the pipeline stored no state to resume from");
            let checkpoint = serde_json::to_vec(&checkpoint).unwrap();
            assert!(!contains_subslice(&checkpoint, TABOO.as_bytes()));
            assert!(contains_subslice(
                &checkpoint,
                INPUT_SECRET_REFERENCE.as_bytes()
            ));
            assert!(contains_subslice(
                &checkpoint,
                OUTPUT_SECRET_REFERENCE.as_bytes()
            ));
        }

        prev_input_path = Some(input_path);
        prev_output_path = Some(output_path);
    }
}

/// Returns true if `needle` is present as any subslice of `haystack`.
///
/// Yes it's appalling that this isn't part of the standard library, see
/// https://github.com/rust-lang/rust/issues/54961
fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

fn multiple_input_files(
    n: usize,
) -> (
    Vec<NamedTempFile>,
    BTreeMap<Cow<'static, str>, InputEndpointConfig>,
) {
    let mut temp_input_files = Vec::new();
    let mut inputs: BTreeMap<Cow<'static, str>, InputEndpointConfig> = BTreeMap::new();
    for i in 0..n {
        let file = NamedTempFile::new().unwrap();
        file.as_file()
            .write_all(&format!(r#"[{{"id": {i}, "b": true, "s": "foo"}}]"#).into_bytes())
            .unwrap();
        let config: InputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_input1",
            "transport": {
                "name": "file_input",
                "config": {
                    "path": file.path(),
                }
            },
            "format": {
                "name": "json",
                "config": {
                    "array": true,
                    "update_format": "raw"
                }
            }
        }))
        .unwrap();
        inputs.insert(format!("test_input1.endpoint{i}").into(), config);
        temp_input_files.push(file);
    }
    (temp_input_files, inputs)
}

/// Starts a pipeline whose 100 file connectors initialize at most
/// `max_parallel_connector_init` at a time, and checks that every record arrives.
fn check_concurrent_init(engine: &dyn PipelineTestEngine, max_parallel_connector_init: u64) {
    init_test_logger();

    let (_temp_input_files, inputs) = multiple_input_files(100);

    // Controller configuration with 100 input connectors.
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "max_parallel_connector_init": max_parallel_connector_init,
        "inputs": inputs,
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();

    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();

    let result = controller
        .execute_query_text_sync("select count(*) from test_output1")
        .unwrap();

    let expected = r#"+----------+
| count(*) |
+----------+
| 100      |
+----------+"#;

    assert_eq!(&result, expected);
    controller.stop().unwrap();
}

/// One flush that the controller reported to the engine: the endpoint whose handle took the
/// report, the flush's records, and the position to resume from after them, if any.
type FlushReport = (String, u64, Option<serde_json::Value>);

/// A handle to a table, or to a table for one input endpoint, that hands everything on to
/// the engine's handle and records the flush reports.
struct RecordingHandle {
    /// The engine's handle.
    inner: Box<dyn DeCollectionHandle>,

    /// The endpoint that the handle belongs to; `None` for a table's own handle.
    endpoint: Option<String>,

    /// The reports that the handles of the catalog have taken so far.
    reports: Arc<Mutex<Vec<FlushReport>>>,

    /// The endpoint whose reports the handles of the catalog refuse, as an engine that
    /// cannot take them does.
    refused: Option<String>,

    /// The input connectors in a process of their own that the handles take, as an engine
    /// that runs them does; `None` to hand them to the engine's handle.
    process: Option<ProcessInputs>,
}

/// An input connector in a process of its own that a handle took: its name, the
/// configuration that it came with, and the consumer of its reports.
type TakenProcessInput = (String, ConnectorConfig, Box<dyn InputConsumer>);

/// The input connectors in a process of their own that the handles of a [`RecordingCatalog`]
/// took, as an engine that runs such connectors does.
#[derive(Clone, Default)]
struct ProcessInputs {
    /// The connectors taken, in order.
    taken: Arc<Mutex<Vec<TakenProcessInput>>>,

    /// Whether the handles fail each connector, as an engine that cannot start its process
    /// does, instead of accepting it.
    fails: bool,
}

/// The endpoint of an input connector in a process of its own that [`ProcessInputs`]
/// accepted. It reads nothing.
struct ProcessInputEndpoint;

impl InputEndpoint for ProcessInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        None
    }
}

impl IntegratedInputEndpoint for ProcessInputEndpoint {
    fn open(
        self: Box<Self>,
        _input_handle: &InputCollectionHandle,
        _resume_info: Option<serde_json::Value>,
    ) -> anyhow::Result<Box<dyn InputReader>> {
        Ok(Box::new(ProcessInputReader))
    }
}

/// The reader of a [`ProcessInputEndpoint`], which takes every command and does nothing.
struct ProcessInputReader;

impl InputReader for ProcessInputReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, _command: InputReaderCommand) {}

    fn is_closed(&self) -> bool {
        false
    }
}

impl DeCollectionHandle for RecordingHandle {
    fn configure_deserializer(
        &self,
        record_format: RecordFormat,
    ) -> Result<Box<dyn DeCollectionStream>, ControllerError> {
        self.inner.configure_deserializer(record_format)
    }

    fn configure_arrow_deserializer(
        &self,
        config: SqlSerdeConfig,
    ) -> Result<Box<dyn ArrowStream>, ControllerError> {
        self.inner.configure_arrow_deserializer(config)
    }

    #[cfg(feature = "with-avro")]
    fn configure_avro_deserializer(&self) -> Result<Box<dyn AvroStream>, ControllerError> {
        self.inner.configure_avro_deserializer()
    }

    fn fork(&self) -> Box<dyn DeCollectionHandle> {
        Box::new(RecordingHandle {
            inner: self.inner.fork(),
            endpoint: self.endpoint.clone(),
            reports: self.reports.clone(),
            refused: self.refused.clone(),
            process: self.process.clone(),
        })
    }

    fn connector_handle(&self, endpoint_name: &str) -> Box<dyn DeCollectionHandle> {
        Box::new(RecordingHandle {
            inner: self.inner.connector_handle(endpoint_name),
            endpoint: Some(endpoint_name.to_string()),
            reports: self.reports.clone(),
            refused: self.refused.clone(),
            process: self.process.clone(),
        })
    }

    fn flushed(&self, records: u64, resume: Option<&Resume>) -> anyhow::Result<()> {
        let endpoint = self.endpoint.clone().unwrap_or_default();
        if self.refused.as_deref() == Some(endpoint.as_str()) {
            anyhow::bail!("the engine cannot take the report");
        }
        let position = resume.and_then(Resume::seek).cloned();
        self.reports
            .lock()
            .unwrap()
            .push((endpoint, records, position));
        self.inner.flushed(records, resume)
    }

    fn process_endpoint(
        &self,
        endpoint_name: &str,
        config: &ConnectorConfig,
        consumer: Box<dyn InputConsumer>,
    ) -> Option<anyhow::Result<Box<dyn IntegratedInputEndpoint>>> {
        let Some(process) = &self.process else {
            return self.inner.process_endpoint(endpoint_name, config, consumer);
        };
        process
            .taken
            .lock()
            .unwrap()
            .push((endpoint_name.to_string(), config.clone(), consumer));
        if process.fails {
            return Some(Err(anyhow!(
                "the engine cannot start the connector's process"
            )));
        }
        Some(Ok(Box::new(ProcessInputEndpoint)))
    }
}

/// A catalog that serves an engine's tables through handles that record the flush reports,
/// and everything else as the engine's catalog serves it.
struct RecordingCatalog {
    /// The engine's catalog.
    inner: Box<dyn CircuitCatalog>,

    /// The recording handle of each table.
    tables: BTreeMap<SqlIdentifier, InputCollectionHandle>,
}

impl RecordingCatalog {
    /// Wraps `inner`.  The handles record the flush reports in `reports`, refuse the
    /// reports of the endpoint `refused`, if any, and take the input connectors in a process
    /// of their own in `process`, if any.
    fn new(
        inner: Box<dyn CircuitCatalog>,
        reports: Arc<Mutex<Vec<FlushReport>>>,
        refused: Option<&str>,
        process: Option<ProcessInputs>,
    ) -> Self {
        let tables = inner
            .input_iter()
            .map(|(name, table)| {
                let handle = RecordingHandle {
                    inner: table.handle.fork(),
                    endpoint: None,
                    reports: reports.clone(),
                    refused: refused.map(str::to_string),
                    process: process.clone(),
                };
                let table = InputCollectionHandle::new(
                    table.schema.clone(),
                    handle,
                    table.persistent_id.clone(),
                );
                (name.clone(), table)
            })
            .collect();
        Self { inner, tables }
    }
}

impl CircuitCatalog for RecordingCatalog {
    fn input_collection_handle(&self, name: &SqlIdentifier) -> Option<&InputCollectionHandle> {
        self.tables.get(name)
    }

    fn input_iter(
        &self,
    ) -> Box<dyn Iterator<Item = (&SqlIdentifier, &InputCollectionHandle)> + '_> {
        Box::new(self.tables.iter())
    }

    fn output_iter(
        &self,
    ) -> Box<dyn Iterator<Item = (&SqlIdentifier, &OutputCollectionHandles)> + '_> {
        self.inner.output_iter()
    }

    fn output_handles(&self, name: &SqlIdentifier) -> Option<&OutputCollectionHandles> {
        self.inner.output_handles(name)
    }

    fn index_handles(
        &self,
        endpoint_name: &str,
        stream: &SqlIdentifier,
        index: &SqlIdentifier,
    ) -> Result<&OutputCollectionHandles, ControllerError> {
        self.inner.index_handles(endpoint_name, stream, index)
    }

    fn output_handles_mut(&mut self, name: &SqlIdentifier) -> Option<&mut OutputCollectionHandles> {
        self.inner.output_handles_mut(name)
    }

    fn preprocessor_registry(&self) -> Arc<Mutex<PreprocessorRegistry>> {
        self.inner.preprocessor_registry()
    }

    fn postprocessor_registry(&self) -> Arc<Mutex<PostprocessorRegistry>> {
        self.inner.postprocessor_registry()
    }
}

/// Starts a controller over three file connectors of the table `test_input1`, each with
/// one record, whose catalog records the flush reports and refuses the reports of the
/// endpoint `refused`, if any.
///
/// Returns the input files, which the connectors read while the controller runs, the
/// controller, and the reports.
fn controller_that_records_flush_reports(
    engine: &dyn PipelineTestEngine,
    refused: Option<&'static str>,
    error_cb: ControllerErrorCallback,
) -> (Vec<NamedTempFile>, Controller, Arc<Mutex<Vec<FlushReport>>>) {
    let (temp_input_files, inputs) = multiple_input_files(3);
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": inputs,
    }))
    .unwrap();

    let reports = Arc::new(Mutex::new(Vec::new()));
    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    let recording: CircuitFactory = Box::new({
        let reports = reports.clone();
        move |params| {
            let mut circuit = factory(params)?;
            circuit.catalog = Box::new(RecordingCatalog::new(
                circuit.catalog,
                reports,
                refused,
                None,
            ));
            Ok(circuit)
        }
    });
    let controller =
        Controller::with_test_config(recording, &engine.open_storage(), &config, error_cb).unwrap();
    (temp_input_files, controller, reports)
}

/// Returns the records that each endpoint has reported in `reports`.
fn reported_records(reports: &[FlushReport]) -> BTreeMap<String, u64> {
    let mut records: BTreeMap<String, u64> = BTreeMap::new();
    for (endpoint, flushed, _position) in reports {
        *records.entry(endpoint.clone()).or_default() += flushed;
    }
    records
}

/// The controller gives each input endpoint a handle of its own to the endpoint's table,
/// and reports each flush of the endpoint to the engine through that handle, with the
/// records of the flush and the position that the endpoint can resume from.
#[engine_test]
pub fn flush_reports_reach_the_endpoints_handle(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let (_temp_input_files, controller, reports) =
        controller_that_records_flush_reports(engine, None, Box::new(|e, _| panic!("error: {e}")));
    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();
    controller.stop().unwrap();

    let reports = reports.lock().unwrap();
    for (endpoint, flushed, position) in reports.iter() {
        if *flushed > 0 {
            assert!(
                position.is_some(),
                "{endpoint} reported {flushed} records with no position to resume from"
            );
        }
    }
    let expected: BTreeMap<String, u64> = (0..3)
        .map(|i| (format!("test_input1.endpoint{i}"), 1))
        .collect();
    assert_eq!(
        reported_records(&reports),
        expected,
        "each endpoint's flushes are reported through its own handle: {reports:?}"
    );
}

/// An engine that cannot take a flush report fails the endpoint of the flush: the
/// controller reports a fatal error of that endpoint, and goes on with the flushes of the
/// other endpoints.
#[engine_test]
pub fn a_refused_flush_report_fails_the_endpoint(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let errors = Arc::new(Mutex::new(Vec::new()));
    let (_temp_input_files, controller, reports) = controller_that_records_flush_reports(
        engine,
        Some("test_input1.endpoint1"),
        Box::new({
            let errors = errors.clone();
            move |e, _| errors.lock().unwrap().push(e.to_string())
        }),
    );
    controller.start();
    let others: BTreeMap<String, u64> = [0, 2]
        .map(|i| (format!("test_input1.endpoint{i}"), 1))
        .into();
    wait(
        || {
            !errors.lock().unwrap().is_empty()
                && reported_records(&reports.lock().unwrap()) == others
        },
        default_timeout_ms(),
    )
    .unwrap();
    controller.stop().unwrap();

    let errors = errors.lock().unwrap();
    let refusal =
        "FATAL error on input endpoint 'test_input1.endpoint1': the engine cannot take the report";
    assert!(errors.iter().all(|error| error == refusal), "{errors:?}");
    assert_eq!(reported_records(&reports.lock().unwrap()), others);
}

/// What the endpoint of a scripted output source and the endpoint's thread
/// did, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
enum OutputEvent {
    /// The endpoint started a batch of this kind for this transaction.
    Start(u64, OutputBatchType),

    /// The endpoint ended its batch.
    End,

    /// The thread told the source that the endpoint has sent the batch that
    /// the source handed out last.
    Delivered,

    /// The thread told the source that the pipeline stopped while the
    /// endpoint sent the batch that the source handed out last.
    Interrupted,

    /// The thread told the source that the controller removed the endpoint.
    Disconnected,
}

/// An output source that hands out the batches that a test gives it, and the
/// output endpoint that sends them.  Both record what happens to them.
#[derive(Clone, Default)]
struct OutputScript {
    /// The batches that the source has yet to hand out.
    batches: Arc<Mutex<VecDeque<OutputBatch>>>,

    /// What the endpoint and its thread did.
    events: Arc<Mutex<Vec<OutputEvent>>>,

    /// The bytes that the endpoint got.
    bytes: Arc<Mutex<Vec<u8>>>,

    /// Wakes the endpoint's thread, once the controller has asked for the
    /// source.
    wake: Arc<Mutex<Option<Unparker>>>,

    /// Whether the engine fails to supply the source.
    fails: Arc<AtomicBool>,

    /// How many of the next batches the endpoint fails to end.
    fails_batch_ends: Arc<AtomicUsize>,

    /// The token of a stop of the pipeline: if set, the endpoint ends a batch
    /// only once the pipeline stops, as one that waits for its destination.
    ends_at_stop: Arc<Mutex<Option<CancellationToken>>>,

    /// Whether the endpoint waits in the end of a batch.
    waits_to_end: Arc<AtomicBool>,

    /// The counts that the endpoint got in `steps_processed`, in order.
    steps_processed: Arc<Mutex<Vec<Step>>>,

    /// The token of a stop of the pipeline: if set, the endpoint returns from
    /// `steps_processed` only once the pipeline stops, as a part of a
    /// distributed connector that waits for its leader's commit.
    commits_at_stop: Arc<Mutex<Option<CancellationToken>>>,

    /// Whether the endpoint waits in `steps_processed`.
    waits_to_commit: Arc<AtomicBool>,
}

impl OutputScript {
    /// Gives the source `batch` to hand out, and wakes the endpoint's thread.
    fn hand_out(&self, batch: OutputBatch) {
        self.batches.lock().unwrap().push_back(batch);
        self.wake
            .lock()
            .unwrap()
            .as_ref()
            .expect("the controller did not ask the engine for the endpoint's source")
            .unpark();
    }

    /// Waits until the thread has reported `batches` batches as sent, and
    /// returns what happened since the test started.
    fn events_after(&self, batches: usize) -> Vec<OutputEvent> {
        let delivered = || {
            let events = self.events.lock().unwrap();
            events
                .iter()
                .filter(|event| **event == OutputEvent::Delivered)
                .count()
        };
        wait(|| delivered() >= batches, default_timeout_ms())
            .unwrap_or_else(|()| panic!("the source heard of {} batches", delivered()));
        self.events.lock().unwrap().clone()
    }
}

impl OutputSource for OutputScript {
    fn next(&mut self) -> NextOutput {
        match self.batches.lock().unwrap().pop_front() {
            Some(batch) => NextOutput::Batch(batch),
            None => NextOutput::Wait(None),
        }
    }

    fn delivered(&mut self) {
        self.events.lock().unwrap().push(OutputEvent::Delivered);
    }

    fn interrupted(&mut self) {
        self.events.lock().unwrap().push(OutputEvent::Interrupted);
    }

    fn disconnected(&mut self) {
        self.events.lock().unwrap().push(OutputEvent::Disconnected);
    }
}

impl OutputEndpoint for OutputScript {
    fn connect(
        &mut self,
        _callbacks: Arc<dyn OutputEndpointCallbacks>,
    ) -> Result<(), anyhow::Error> {
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn batch_start(&mut self, step: u64, batch_type: OutputBatchType) -> Result<(), anyhow::Error> {
        let event = OutputEvent::Start(step, batch_type);
        self.events.lock().unwrap().push(event);
        Ok(())
    }

    fn push_buffer(&mut self, buffer: &[u8]) -> Result<(), anyhow::Error> {
        self.bytes.lock().unwrap().extend_from_slice(buffer);
        Ok(())
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> Result<(), anyhow::Error> {
        unreachable!("the test uses a format that pushes buffers, not keys")
    }

    fn batch_end(&mut self) -> Result<(), anyhow::Error> {
        let stop = self.ends_at_stop.lock().unwrap().clone();
        if let Some(stop) = stop {
            self.waits_to_end.store(true, Ordering::Release);
            while !stop.is_cancelled() {
                sleep(Duration::from_millis(10));
            }
        }
        self.events.lock().unwrap().push(OutputEvent::End);
        // Only the endpoint's thread ends batches.
        let fails = self.fails_batch_ends.load(Ordering::Acquire);
        if fails > 0 {
            self.fails_batch_ends.store(fails - 1, Ordering::Release);
            anyhow::bail!("the destination refused the batch");
        }
        Ok(())
    }

    fn steps_processed(&mut self, count: Step) {
        self.steps_processed.lock().unwrap().push(count);
        let stop = self.commits_at_stop.lock().unwrap().clone();
        if let Some(stop) = stop {
            self.waits_to_commit.store(true, Ordering::Release);
            while !stop.is_cancelled() {
                sleep(Duration::from_millis(10));
            }
        }
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

/// The runtime of an engine, which also supplies a scripted output source.
struct ScriptedRuntime {
    /// The engine's own runtime.
    engine: Arc<dyn EngineRuntime>,

    /// The endpoint that gets the scripted source.
    endpoint: &'static str,

    /// The source that the endpoint gets.
    script: OutputScript,
}

impl EngineRuntime for ScriptedRuntime {
    fn shutdown_token(&self) -> CancellationToken {
        self.engine.shutdown_token()
    }

    fn spawn_aux_thread(
        &self,
        name: &str,
        parker: Parker,
        f: Box<dyn FnOnce(Parker) + Send>,
    ) -> Result<(), ControllerError> {
        self.engine.spawn_aux_thread(name, parker, f)
    }

    fn memory_pressure(&self) -> Option<(MemoryPressure, u64)> {
        self.engine.memory_pressure()
    }

    fn set_memory_limit(&self, max_rss: Option<u64>, container_limit: Option<u64>) {
        self.engine.set_memory_limit(max_rss, container_limit)
    }

    fn metrics(&self) -> EngineMetrics {
        self.engine.metrics()
    }

    fn has_wall_clock(&self) -> bool {
        self.engine.has_wall_clock()
    }

    fn output_source(
        &self,
        connector: &OutputConnector<'_>,
    ) -> Result<Option<Box<dyn OutputSource>>, ControllerError> {
        if connector.endpoint_name != self.endpoint {
            return self.engine.output_source(connector);
        }
        if self.script.fails.load(Ordering::Acquire) {
            return Err(ControllerError::output_transport_error(
                connector.endpoint_name,
                true,
                anyhow!("the engine cannot record the endpoint"),
            ));
        }
        *self.script.wake.lock().unwrap() = Some(connector.wake.clone());
        Ok(Some(Box::new(self.script.clone())))
    }
}

/// The endpoint that takes its output from an [`OutputScript`].
const SCRIPTED: &str = "test_output1.scripted";

/// A pipeline whose endpoint [`SCRIPTED`] takes its output from a script.
struct ScriptedPipeline {
    /// The pipeline's controller, not started.
    controller: Controller,

    /// The id of the endpoint [`SCRIPTED`].
    endpoint_id: EndpointId,

    /// The source of the endpoint's output, which is also the endpoint.
    script: OutputScript,

    /// The files of the pipeline's three input records, which live as long
    /// as the pipeline.
    _input_files: Vec<NamedTempFile>,
}

/// The controller of a pipeline on `engine` whose endpoint [`SCRIPTED`], once
/// added, takes its output from `script`, and the files of the pipeline's three
/// input records, which live as long as the controller.
fn scripted_controller(
    engine: &dyn PipelineTestEngine,
    script: &OutputScript,
) -> (Controller, Vec<NamedTempFile>) {
    scripted_controller_reporting(engine, script, Box::new(|e, _| panic!("error: {e}")))
}

/// The controller of [`scripted_controller`], which reports each error to `error_cb`.
fn scripted_controller_reporting(
    engine: &dyn PipelineTestEngine,
    script: &OutputScript,
    error_cb: ControllerErrorCallback,
) -> (Controller, Vec<NamedTempFile>) {
    let (input_files, inputs) = multiple_input_files(3);
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": inputs,
    }))
    .unwrap();

    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    let scripted: CircuitFactory = Box::new({
        let script = script.clone();
        move |params| {
            let mut circuit = factory(params)?;
            circuit.runtime = Arc::new(ScriptedRuntime {
                engine: circuit.runtime.clone(),
                endpoint: SCRIPTED,
                script,
            });
            Ok(circuit)
        }
    });
    let controller =
        Controller::with_test_config(scripted, &engine.open_storage(), &config, error_cb).unwrap();
    (controller, input_files)
}

/// The configuration of endpoint [`SCRIPTED`], which asks for an initial
/// snapshot if `send_snapshot`.
fn scripted_endpoint_config(send_snapshot: bool) -> OutputEndpointConfig {
    serde_json::from_value(json!({
        "stream": "test_output1",
        "send_snapshot": send_snapshot,
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap()
}

impl ScriptedPipeline {
    /// Builds the pipeline on `engine`, with endpoint [`SCRIPTED`].
    fn new(engine: &dyn PipelineTestEngine) -> Self {
        let script = OutputScript::default();
        let (controller, input_files) = scripted_controller(engine, &script);
        let endpoint_config = scripted_endpoint_config(false);
        let endpoint_id = controller
            .add_output_endpoint(SCRIPTED, &endpoint_config, Box::new(script.clone()), None)
            .unwrap();
        Self {
            controller,
            endpoint_id,
            script,
            _input_files: input_files,
        }
    }

    /// Starts the pipeline, and waits until the endpoint's thread has sent a
    /// batch with no records from the script.
    fn start_and_deliver(&self) {
        self.controller.start();
        self.script.hand_out(OutputBatch {
            data: None,
            batch_type: OutputBatchType::Delta,
            transaction: 1,
            processed_records: None,
        });
        self.script.events_after(1);
    }
}

/// An engine can supply the source of an endpoint's output.  The endpoint
/// then sends what the source hands out and nothing that the circuit thread
/// queues, the source hears of each batch once the endpoint has ended it, and
/// the endpoint's progress follows the batches.
#[engine_test]
pub fn an_engine_supplies_the_output_source_of_an_endpoint(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let ScriptedPipeline {
        controller,
        endpoint_id,
        script,
        _input_files,
    } = ScriptedPipeline::new(engine);
    let batch = |ids: Range<usize>| {
        let rows = for_ids(ids);
        let batch = engine.output_batch(&relation(), rows.rows(), rows.weights());
        Some(batch.unwrap())
    };

    // The circuit processes its three records.  Their output is not the
    // endpoint's to send, and the endpoint's progress waits for its source.
    controller.start();
    wait(
        || {
            controller
                .status()
                .committed()
                .total_processed_input_records
                == 3
        },
        default_timeout_ms(),
    )
    .expect("the circuit did not process its input");
    assert!(!controller.pipeline_complete());

    // Changes: the source hears of the batch after the endpoint has ended it.
    script.hand_out(OutputBatch {
        data: batch(10..12),
        batch_type: OutputBatchType::Delta,
        transaction: 7,
        processed_records: None,
    });
    assert_eq!(
        script.events_after(1),
        [
            OutputEvent::Start(7, OutputBatchType::Delta),
            OutputEvent::End,
            OutputEvent::Delivered
        ]
    );

    // Progress with nothing to send: the endpoint catches up with the
    // pipeline, which is then complete.
    assert!(!controller.pipeline_complete());
    script.hand_out(OutputBatch {
        data: None,
        batch_type: OutputBatchType::Delta,
        transaction: 8,
        processed_records: Some(controller.status().committed()),
    });
    assert_eq!(script.events_after(2)[3..], [OutputEvent::Delivered]);
    wait(|| controller.pipeline_complete(), default_timeout_ms())
        .expect("the endpoint's progress did not follow its source");

    let sent = read::csv_updates(&relation(), &script.bytes.lock().unwrap()).unwrap();
    assert_eq!(
        sent.zset().unwrap(),
        for_ids([10, 11]).zset().unwrap(),
        "the endpoint sends what its source hands out, and none of the circuit's output"
    );
    let queued = {
        let outputs = controller.status().output_status();
        let metrics = &outputs.get(&endpoint_id).unwrap().metrics;
        metrics.queued_records.load(Ordering::Acquire)
    };
    assert_eq!(
        queued, 0,
        "the circuit thread queued output for the endpoint"
    );
    controller.stop().unwrap();
}

/// An error of the endpoint does not hold a batch of an engine's source back:
/// the thread reports the error, and the source hears that the batch was sent.
#[engine_test]
pub fn an_error_of_the_endpoint_does_not_hold_a_batch_back(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let script = OutputScript::default();
    let errors = Arc::new(Mutex::new(Vec::<String>::new()));
    let (controller, _input_files) = scripted_controller_reporting(
        engine,
        &script,
        Box::new({
            let errors = errors.clone();
            move |error, _| errors.lock().unwrap().push(error.to_string())
        }),
    );
    controller
        .add_output_endpoint(
            SCRIPTED,
            &scripted_endpoint_config(false),
            Box::new(script.clone()),
            None,
        )
        .unwrap();
    script.fails_batch_ends.store(1, Ordering::Release);
    controller.start();

    let rows = for_ids(10..12);
    let data = engine
        .output_batch(&relation(), rows.rows(), rows.weights())
        .unwrap();
    script.hand_out(OutputBatch {
        data: Some(data),
        batch_type: OutputBatchType::Delta,
        transaction: 7,
        processed_records: None,
    });
    assert_eq!(
        script.events_after(1),
        [
            OutputEvent::Start(7, OutputBatchType::Delta),
            OutputEvent::End,
            OutputEvent::Delivered,
        ]
    );
    assert!(
        errors
            .lock()
            .unwrap()
            .iter()
            .any(|error| error.contains("the destination refused the batch")),
        "{:?}",
        errors.lock().unwrap()
    );
    controller.stop().unwrap();
}

/// A batch whose end a stop cuts short is not counted as sent: the source
/// hears that the stop interrupted it, so that a source that keeps a cursor
/// sends it again after a restart.
#[engine_test]
pub fn a_batch_that_a_stop_cuts_short_is_not_sent(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let pipeline = ScriptedPipeline::new(engine);
    let script = pipeline.script.clone();
    *script.ends_at_stop.lock().unwrap() = Some(pipeline.controller.shutdown_token().clone());
    pipeline.controller.start();
    let rows = for_ids(10..12);
    let data = engine
        .output_batch(&relation(), rows.rows(), rows.weights())
        .unwrap();
    script.hand_out(OutputBatch {
        data: Some(data),
        batch_type: OutputBatchType::Delta,
        transaction: 7,
        processed_records: None,
    });
    wait(
        || script.waits_to_end.load(Ordering::Acquire),
        default_timeout_ms(),
    )
    .expect("the endpoint never ended the batch");

    // The stop joins the endpoint's thread, so the thread is done with the
    // source when it returns.
    pipeline.controller.stop().unwrap();
    assert_eq!(
        *script.events.lock().unwrap(),
        [
            OutputEvent::Start(7, OutputBatchType::Delta),
            OutputEvent::End,
            OutputEvent::Interrupted,
        ]
    );
}

/// After a stop that cuts the send of a batch short, the endpoint does not
/// hear that the batch's steps are complete (issue #8218): an endpoint such
/// as HTTP output would tell its client that it has all the output of the
/// steps.
#[engine_test]
pub fn a_stop_during_a_send_does_not_complete_the_steps(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let pipeline = ScriptedPipeline::new(engine);
    let script = pipeline.script.clone();
    *script.ends_at_stop.lock().unwrap() = Some(pipeline.controller.shutdown_token().clone());
    pipeline.controller.start();
    let rows = for_ids(10..12);
    let data = engine
        .output_batch(&relation(), rows.rows(), rows.weights())
        .unwrap();
    script.hand_out(OutputBatch {
        data: Some(data),
        batch_type: OutputBatchType::Delta,
        transaction: 7,
        processed_records: Some(pipeline.controller.status().committed()),
    });
    wait(
        || script.waits_to_end.load(Ordering::Acquire),
        default_timeout_ms(),
    )
    .expect("the endpoint never ended the batch");

    // The stop joins the endpoint's thread, so the thread is done with the
    // endpoint when it returns.
    pipeline.controller.stop().unwrap();
    assert!(
        script.steps_processed.lock().unwrap().is_empty(),
        "the endpoint heard that steps were complete after the stop cut their output short"
    );
    assert_eq!(
        *script.events.lock().unwrap(),
        [
            OutputEvent::Start(7, OutputBatchType::Delta),
            OutputEvent::End,
            OutputEvent::Interrupted,
        ]
    );
}

/// A batch whose `steps_processed` call a stop cuts short is not counted as
/// sent (issue #8218): a part of a distributed connector commits in that
/// call, and gives the commit up when the pipeline stops.
#[engine_test]
pub fn a_commit_that_a_stop_cuts_short_is_not_sent(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let pipeline = ScriptedPipeline::new(engine);
    let script = pipeline.script.clone();
    *script.commits_at_stop.lock().unwrap() = Some(pipeline.controller.shutdown_token().clone());
    pipeline.controller.start();
    script.hand_out(OutputBatch {
        data: None,
        batch_type: OutputBatchType::Delta,
        transaction: 7,
        processed_records: Some(pipeline.controller.status().committed()),
    });
    wait(
        || script.waits_to_commit.load(Ordering::Acquire),
        default_timeout_ms(),
    )
    .expect("the endpoint never heard of the processed steps");

    // The stop joins the endpoint's thread, so the thread is done with the
    // source when it returns.
    pipeline.controller.stop().unwrap();
    assert_eq!(*script.events.lock().unwrap(), [OutputEvent::Interrupted]);
}

/// The controller refuses an endpoint that asks for an initial snapshot, when
/// the engine supplies the endpoint's source, which sends none.
#[engine_test]
pub fn an_engine_source_refuses_an_initial_snapshot(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let script = OutputScript::default();
    let (controller, _input_files) = scripted_controller(engine, &script);
    let endpoint_config = scripted_endpoint_config(true);
    let error = controller
        .add_output_endpoint(SCRIPTED, &endpoint_config, Box::new(script.clone()), None)
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "invalid controller configuration: invalid transport configuration for endpoint 'test_output1.scripted': 'send_snapshot: true' is not supported by this pipeline's engine"
    );
    assert!(controller.status().output_status().is_empty());
    controller.stop().unwrap();
    assert_eq!(
        *script.events.lock().unwrap(),
        [OutputEvent::Disconnected],
        "the refused source did not hear that its endpoint is gone"
    );
}

/// The source of an endpoint that the controller fails to add hears that its
/// endpoint is gone, and the endpoint of the same name that runs hears of no
/// removal.
#[engine_test]
pub fn an_output_source_hears_that_its_endpoint_failed_to_start(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let pipeline = ScriptedPipeline::new(engine);
    pipeline.start_and_deliver();

    let endpoint_config = scripted_endpoint_config(false);
    let error = pipeline
        .controller
        .add_output_endpoint(
            SCRIPTED,
            &endpoint_config,
            Box::new(pipeline.script.clone()),
            None,
        )
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        ControllerError::duplicate_output_endpoint(SCRIPTED).to_string()
    );
    pipeline.controller.stop().unwrap();
    assert_eq!(
        *pipeline.script.events.lock().unwrap(),
        [OutputEvent::Delivered, OutputEvent::Disconnected]
    );
}

/// The controller refuses an endpoint whose source the engine fails to supply,
/// with the engine's error.
#[engine_test]
pub fn an_engine_that_fails_to_supply_a_source_refuses_the_endpoint(
    engine: &dyn PipelineTestEngine,
) {
    init_test_logger();
    let script = OutputScript::default();
    script.fails.store(true, Ordering::Release);
    let (controller, _input_files) = scripted_controller(engine, &script);
    let endpoint_config = scripted_endpoint_config(false);
    let error = controller
        .add_output_endpoint(SCRIPTED, &endpoint_config, Box::new(script.clone()), None)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the engine cannot record the endpoint"),
        "{error}"
    );
    assert!(controller.status().output_status().is_empty());
    controller.stop().unwrap();
    assert!(script.events.lock().unwrap().is_empty());
}

/// The source of an endpoint that the controller removes hears of the removal,
/// as the last call of the endpoint's thread.
#[engine_test]
pub fn an_output_source_hears_that_its_endpoint_is_removed(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let pipeline = ScriptedPipeline::new(engine);
    pipeline.start_and_deliver();

    pipeline.controller.disconnect_output(&pipeline.endpoint_id);
    let events = || pipeline.script.events.lock().unwrap().clone();
    wait(
        || events().contains(&OutputEvent::Disconnected),
        default_timeout_ms(),
    )
    .expect("the source did not hear that its endpoint is removed");
    pipeline.controller.stop().unwrap();
    assert_eq!(
        events(),
        [OutputEvent::Delivered, OutputEvent::Disconnected],
        "the thread called the source after the removal"
    );
}

/// The source of an endpoint hears of no removal when the pipeline stops, so
/// that it keeps what the endpoint resumes from after a restart.
#[engine_test]
pub fn an_output_source_hears_of_no_removal_when_the_pipeline_stops(
    engine: &dyn PipelineTestEngine,
) {
    init_test_logger();
    let pipeline = ScriptedPipeline::new(engine);
    pipeline.start_and_deliver();

    // The stop joins the endpoint's thread, so the thread is done with the
    // source when it returns.
    pipeline.controller.stop().unwrap();
    assert_eq!(
        *pipeline.script.events.lock().unwrap(),
        [OutputEvent::Delivered]
    );
}

/// A call that a [`RecordingDriver`] saw, of those that start and commit
/// transactions.
#[derive(Clone, Debug)]
enum DriverCall {
    /// `record_join` of the engine's runtime, with every initiator of the
    /// transaction, for a runtime that records joins.
    Join(Initiators),

    /// `resume`.
    Resume,

    /// `roll_back`.
    RollBack,

    /// `transaction`, with who starts the transaction and the state that the
    /// controller handed over.
    Transaction(Initiators, Option<Box<TransactionCommitMetadata>>),

    /// `start_transaction`, with who starts the transaction.
    Start(Initiators),

    /// `start_commit_transaction`, with the state that the controller handed
    /// over.
    StartCommit(Option<Box<TransactionCommitMetadata>>),

    /// `prepare_checkpoint`.
    Checkpoint,
}

impl DriverCall {
    /// Who starts the transaction that the call starts, if it starts one.
    fn initiators(&self) -> Option<&Initiators> {
        match self {
            DriverCall::Start(initiators) | DriverCall::Transaction(initiators, _) => {
                Some(initiators)
            }
            _ => None,
        }
    }
}

/// The driver of an engine, which also records the calls that start and commit
/// transactions, with the state that the controller hands over.
struct RecordingDriver {
    /// The engine's own driver.
    engine: Box<dyn CircuitDriver>,

    /// The calls so far, in order.
    calls: Arc<Mutex<Vec<DriverCall>>>,

    /// Whether the driver takes the controller's state.
    takes_state: bool,

    /// Whether the driver refuses the state that it is handed.
    refuses: bool,

    /// The open transaction that the driver reports.
    open: Option<OpenTransaction>,

    /// The number of next steps that return while the commit goes on, as the steps of an
    /// engine whose commit outlasts a step do.
    unfinished_steps: Arc<AtomicUsize>,
}

/// How long a step of a [`RecordingDriver`] waits before it returns while the commit goes on.
const UNFINISHED_STEP_WAIT: Duration = Duration::from_millis(20);

impl RecordingDriver {
    /// Records `call`.
    fn record(&self, call: DriverCall) {
        self.calls.lock().unwrap().push(call);
    }

    /// Fails if the driver refuses the state that it is handed, and is
    /// handed `commit`.
    fn refuse(&self, commit: Option<&TransactionCommitMetadata>) -> Result<(), ControllerError> {
        if self.refuses && commit.is_some() {
            return Err(ControllerError::not_supported(
                "the driver refuses the state",
            ));
        }
        Ok(())
    }
}

/// A call that the driver refuses is not recorded.  The engine's own driver
/// takes no state.
impl CircuitDriver for RecordingDriver {
    fn transaction(
        &mut self,
        initiators: &Initiators,
        commit: Option<TransactionCommitMetadata>,
    ) -> Result<(), ControllerError> {
        self.refuse(commit.as_ref())?;
        self.record(DriverCall::Transaction(
            initiators.clone(),
            commit.map(Box::new),
        ));
        self.engine.transaction(initiators, None)
    }

    fn start_transaction(&mut self, initiators: &Initiators) -> Result<(), ControllerError> {
        self.record(DriverCall::Start(initiators.clone()));
        self.engine.start_transaction(initiators)
    }

    fn start_commit_transaction(
        &mut self,
        commit: Option<TransactionCommitMetadata>,
    ) -> Result<(), ControllerError> {
        self.refuse(commit.as_ref())?;
        self.record(DriverCall::StartCommit(commit.map(Box::new)));
        self.engine.start_commit_transaction(None)
    }

    fn takes_commit_state(&self) -> bool {
        self.takes_state
    }

    fn open_transaction(&self) -> Option<OpenTransaction> {
        self.open.clone()
    }

    /// The engine holds no open transaction of its own, so there is none to resume.
    fn resume(&mut self) -> Result<(), ControllerError> {
        self.record(DriverCall::Resume);
        Ok(())
    }

    /// The engine holds no open transaction of its own, so there is none to drop.
    fn roll_back(&mut self) -> Result<(), ControllerError> {
        self.record(DriverCall::RollBack);
        Ok(())
    }

    /// A step that the commit outlasts waits a moment, and the count falls when it returns.
    fn step(&mut self, max_wait: Duration) -> Result<bool, ControllerError> {
        let unfinished = self.unfinished_steps.load(Ordering::SeqCst);
        if unfinished > 0 {
            sleep(UNFINISHED_STEP_WAIT.min(max_wait));
            self.unfinished_steps
                .store(unfinished - 1, Ordering::SeqCst);
            return Ok(false);
        }
        self.engine.step(max_wait)
    }

    fn commit_progress(
        &mut self,
    ) -> Result<feldera_types::transaction::CommitProgressSummary, ControllerError> {
        self.engine.commit_progress()
    }

    fn runtime_elapsed(&self) -> Duration {
        self.engine.runtime_elapsed()
    }

    fn prepare_checkpoint(
        &mut self,
        steps: u64,
        processed_records: u64,
        multihost_uuid: Option<Uuid>,
    ) -> Result<Box<dyn CheckpointCommitter>, ControllerError> {
        self.record(DriverCall::Checkpoint);
        self.engine
            .prepare_checkpoint(steps, processed_records, multihost_uuid)
    }

    fn gc_checkpoint(
        &mut self,
        keep: HashSet<Uuid>,
        multihost: bool,
    ) -> Result<(), ControllerError> {
        self.engine.gc_checkpoint(keep, multihost)
    }

    fn gc_checkpoints_before(
        &mut self,
        keep: HashSet<Uuid>,
        uuid: Uuid,
    ) -> Result<(), ControllerError> {
        self.engine.gc_checkpoints_before(keep, uuid)
    }

    fn bootstrap_in_progress(&self) -> bool {
        self.engine.bootstrap_in_progress()
    }

    fn bootstrap_info(&self) -> Option<feldera_adapterlib::bootstrap::BootstrapInfo> {
        self.engine.bootstrap_info()
    }

    fn start_concurrent_bootstrap(
        &mut self,
        base: Uuid,
    ) -> Result<feldera_adapterlib::bootstrap::ConcurrentRestoreOutcome, ControllerError> {
        self.engine.start_concurrent_bootstrap(base)
    }

    fn step_bootstrap_circuit(&mut self) -> Result<bool, ControllerError> {
        self.engine.step_bootstrap_circuit()
    }

    fn sync_concurrent_bootstrap(&mut self) -> Result<(), ControllerError> {
        self.engine.sync_concurrent_bootstrap()
    }

    fn complete_concurrent_bootstrap(&mut self) -> Result<(), ControllerError> {
        self.engine.complete_concurrent_bootstrap()
    }

    fn destroy_bootstrap_circuit(&mut self) -> Result<(), ControllerError> {
        self.engine.destroy_bootstrap_circuit()
    }

    fn bootstrap_commit_progress(
        &mut self,
    ) -> Result<feldera_types::transaction::CommitProgressSummary, ControllerError> {
        self.engine.bootstrap_commit_progress()
    }

    fn lir(&mut self) -> Result<feldera_ir::LirCircuit, ControllerError> {
        self.engine.lir()
    }

    fn json_profile(&mut self) -> Result<JsonProfileChunks, ControllerError> {
        self.engine.json_profile()
    }

    fn enable_cpu_profiler(&mut self) -> Result<(), ControllerError> {
        self.engine.enable_cpu_profiler()
    }

    fn set_auto_rebalance(&mut self, enable: bool) -> Result<(), ControllerError> {
        self.engine.set_auto_rebalance(enable)
    }

    fn rebalance(&mut self) -> Result<(), ControllerError> {
        self.engine.rebalance()
    }

    fn start_compaction(&mut self) -> Result<(), ControllerError> {
        self.engine.start_compaction()
    }

    fn inject_fatal_error(&mut self) -> Result<(), ControllerError> {
        self.engine.inject_fatal_error()
    }

    fn kill(self: Box<Self>) -> Result<(), ControllerError> {
        self.engine.kill()
    }
}

/// The runtime of an engine, which also records the joins of transactions in
/// the calls of a [`RecordingDriver`].
struct RecordingRuntime {
    /// The engine's own runtime.
    engine: Arc<dyn EngineRuntime>,

    /// The calls of the driver, which the joins go into.
    calls: Arc<Mutex<Vec<DriverCall>>>,

    /// Whether the runtime fails to record each join.
    refuses: bool,
}

impl EngineRuntime for RecordingRuntime {
    fn shutdown_token(&self) -> CancellationToken {
        self.engine.shutdown_token()
    }

    fn spawn_aux_thread(
        &self,
        name: &str,
        parker: Parker,
        f: Box<dyn FnOnce(Parker) + Send>,
    ) -> Result<(), ControllerError> {
        self.engine.spawn_aux_thread(name, parker, f)
    }

    fn memory_pressure(&self) -> Option<(MemoryPressure, u64)> {
        self.engine.memory_pressure()
    }

    fn set_memory_limit(&self, max_rss: Option<u64>, container_limit: Option<u64>) {
        self.engine.set_memory_limit(max_rss, container_limit)
    }

    fn metrics(&self) -> EngineMetrics {
        self.engine.metrics()
    }

    fn has_wall_clock(&self) -> bool {
        self.engine.has_wall_clock()
    }

    fn output_source(
        &self,
        connector: &OutputConnector<'_>,
    ) -> Result<Option<Box<dyn OutputSource>>, ControllerError> {
        self.engine.output_source(connector)
    }

    fn record_join(&self, initiators: &Initiators) -> Result<(), ControllerError> {
        self.calls
            .lock()
            .unwrap()
            .push(DriverCall::Join(initiators.clone()));
        if self.refuses {
            return Err(ControllerError::not_supported(
                "the runtime refuses the join",
            ));
        }
        self.engine.record_join(initiators)
    }
}

/// The name of the input endpoint that the tests of the commit state feed.
const COMMIT_STATE_INPUT: &str = "manual";

/// How a test of the commit state sets up its pipeline.
struct CommitStateTest {
    /// Whether the driver takes the controller's state.
    takes_state: bool,

    /// Whether the driver refuses the state that it is handed.
    refuses: bool,

    /// Whether a step without a transaction of the API or of a connector
    /// starts a transaction and commits it, as by default, or runs a
    /// transaction that starts and commits at once.
    auto_transactions: bool,

    /// More settings of the pipeline, as a JSON object.
    settings: serde_json::Value,

    /// Whether the engine's runtime records the joins of transactions.
    records_joins: bool,

    /// Whether the engine fails to record each join, for a runtime that records joins.
    refuses_joins: bool,

    /// The transaction that the engine resumed, if any.
    open: Option<OpenTransaction>,
}

impl CommitStateTest {
    /// A driver that takes the state, in a pipeline with the default
    /// settings.
    fn new() -> Self {
        Self {
            takes_state: true,
            refuses: false,
            auto_transactions: true,
            settings: json!({}),
            records_joins: false,
            refuses_joins: false,
            open: None,
        }
    }
}

/// Starts a pipeline whose driver is a [`RecordingDriver`], and adds the input
/// endpoint [`COMMIT_STATE_INPUT`], which starts at a barrier and numbers its
/// positions.
///
/// Returns the controller, the endpoint, and the driver's calls.
fn start_commit_state_test(
    engine: &dyn PipelineTestEngine,
    test: CommitStateTest,
    error_cb: ControllerErrorCallback,
) -> (Controller, ManualInputEndpoint, Arc<Mutex<Vec<DriverCall>>>) {
    init_test_logger();
    let CommitStateTest {
        takes_state,
        refuses,
        auto_transactions,
        settings,
        records_joins,
        refuses_joins,
        open,
    } = test;
    let mut config = json!({
        "name": "test",
        "workers": 4,
        "min_batch_size_records": 1,
        "clock_resolution_usecs": null,
        "dev_tweaks": { "disable_auto_transaction": !auto_transactions },
    });
    for (setting, value) in settings.as_object().unwrap() {
        config[setting] = value.clone();
    }
    let mut config: PipelineConfig = serde_json::from_value(config).unwrap();
    // A program IR, which the state of a commit leaves out.
    config.program_ir = Some(Arc::new(feldera_types::config::ProgramIr {
        mir: Default::default(),
        program_schema: json!({ "inputs": [], "outputs": [] }),
        circuit_ir: None,
        udf_library: None,
    }));

    let calls = Arc::new(Mutex::new(Vec::new()));
    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    let recording: CircuitFactory = Box::new({
        let calls = calls.clone();
        move |params| {
            let EngineCircuit {
                driver,
                runtime,
                catalog,
            } = factory(params)?;
            let runtime: Arc<dyn EngineRuntime> = match records_joins {
                true => Arc::new(RecordingRuntime {
                    engine: runtime,
                    calls: calls.clone(),
                    refuses: refuses_joins,
                }),
                false => runtime,
            };
            Ok(EngineCircuit {
                driver: Box::new(RecordingDriver {
                    engine: driver,
                    calls,
                    takes_state,
                    refuses,
                    open,
                    unfinished_steps: Arc::default(),
                }),
                runtime,
                catalog,
            })
        }
    });
    let controller =
        Controller::with_test_config(recording, &engine.open_storage(), &config, error_cb).unwrap();
    controller.start();

    let manual = ManualInputEndpoint::with_numbered_positions();
    controller
        .add_input_endpoint(
            COMMIT_STATE_INPUT,
            commit_state_input_config(),
            Box::new(manual.clone()),
            None,
        )
        .unwrap();
    (controller, manual, calls)
}

/// The input file of the tests of an open transaction, with six records, and the position
/// after the first three of them, as the file input reports it: the input that the open
/// transaction holds.
fn open_transaction_input() -> (NamedTempFile, serde_json::Value) {
    let file = NamedTempFile::new().unwrap();
    let lines: Vec<String> = (1..=6).map(|id| format!("{id},true,,foo\n")).collect();
    file.as_file().write_all(lines.concat().as_bytes()).unwrap();
    let held: usize = lines[..3].iter().map(String::len).sum();
    (file, json!({ "offsets": { "start": 0, "end": held } }))
}

/// Starts a pipeline whose driver is a [`RecordingDriver`] that reports `open`, and whose
/// input endpoint `file_in` reads the CSV file at `path`.
///
/// Returns the controller and the driver's calls.
fn start_open_transaction_test(
    engine: &dyn PipelineTestEngine,
    open: OpenTransaction,
    path: &Path,
) -> (Controller, Arc<Mutex<Vec<DriverCall>>>) {
    init_test_logger();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "min_batch_size_records": 1,
        "clock_resolution_usecs": null,
        "inputs": {
            "file_in": {
                "stream": "test_input1",
                "transport": { "name": "file_input", "config": { "path": path } },
                "format": { "name": "csv" }
            }
        }
    }))
    .unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    let recording: CircuitFactory = Box::new({
        let calls = calls.clone();
        move |params| {
            let EngineCircuit {
                driver,
                runtime,
                catalog,
            } = factory(params)?;
            Ok(EngineCircuit {
                driver: Box::new(RecordingDriver {
                    engine: driver,
                    calls,
                    takes_state: true,
                    refuses: false,
                    open: Some(open),
                    unfinished_steps: Arc::default(),
                }),
                runtime,
                catalog,
            })
        }
    });
    let controller = Controller::with_test_config(
        recording,
        &engine.open_storage(),
        &config,
        Box::new(|e, _| panic!("error: {e}")),
    )
    .unwrap();
    controller.start();
    (controller, calls)
}

/// The calls among `calls` that decide what becomes of an open transaction.
fn decisions(calls: &Mutex<Vec<DriverCall>>) -> Vec<DriverCall> {
    let calls = calls.lock().unwrap();
    let decides = |call: &&DriverCall| matches!(call, DriverCall::Resume | DriverCall::RollBack);
    calls.iter().filter(decides).cloned().collect()
}

/// The state of the first commit after which the input endpoint `file_in` of a test of an
/// open transaction has read all of `file`.
fn commit_after_the_file(
    controller: &Controller,
    calls: &Mutex<Vec<DriverCall>>,
    file: &NamedTempFile,
) -> TransactionCommitMetadata {
    let end = std::fs::metadata(file.path()).unwrap().len();
    commit_state_where(
        controller,
        calls,
        "the input endpoint read its file",
        |commit| {
            commit
                .state
                .input_metadata
                .0
                .get("file_in")
                .is_some_and(|seek| seek["offsets"]["end"] == end)
        },
    )
}

/// The position of an input endpoint that an open transaction holds input of replaces the
/// endpoint's position in the checkpoint that the controller starts from, and the records of
/// the transaction add to the endpoint's statistics. An endpoint of which the transaction
/// holds no position keeps the checkpoint's.
#[test]
fn an_open_transaction_moves_its_inputs_past_the_checkpoint() {
    let mut input_metadata = Some(HashMap::from([
        ("a".to_string(), json!(1)),
        ("b".to_string(), json!(2)),
    ]));
    let mut input_statistics = HashMap::from([(
        "a".to_string(),
        super::CheckpointInputEndpointMetrics {
            circuit_input_records: 10,
            ..super::CheckpointInputEndpointMetrics::default()
        },
    )]);
    let input = |position, records| OpenInput {
        position,
        records,
        repeats: false,
    };
    let open = OpenTransaction {
        inputs: BTreeMap::from([
            ("a".to_string(), input(Some(json!(5)), 3)),
            ("b".to_string(), input(None, 2)),
        ]),
        ..OpenTransaction::default()
    };
    super::resume_open_input(&open, &mut input_metadata, &mut input_statistics);
    assert_eq!(
        input_metadata,
        Some(HashMap::from([
            ("a".to_string(), json!(5)),
            ("b".to_string(), json!(2)),
        ]))
    );
    assert_eq!(input_statistics["a"].circuit_input_records, 13);
    assert_eq!(input_statistics["b"].circuit_input_records, 2);
}

/// An engine holds an open transaction whose input had not ended: the controller resumes it once,
/// before any other call. The input endpoint resumes after the input that the transaction holds,
/// the controller's next transaction is the open one, and it counts that input as processed. The
/// controller commits nothing at the start.
#[engine_test]
pub fn an_open_transaction_resumes_its_inputs_after_what_it_holds(engine: &dyn PipelineTestEngine) {
    let (file, held) = open_transaction_input();
    let input = OpenInput {
        position: Some(held),
        records: 3,
        repeats: false,
    };
    let open = OpenTransaction {
        inputs: BTreeMap::from([("file_in".to_string(), input)]),
        ..OpenTransaction::default()
    };
    let (controller, calls) = start_open_transaction_test(engine, open, file.path());
    let commit = commit_after_the_file(&controller, &calls, &file);
    // Three records that the transaction holds and three read after them; a reread of the
    // file would count nine.
    assert_eq!(commit.state.processed_records, 6);
    let recorded = calls.lock().unwrap().clone();
    assert!(
        matches!(recorded.first(), Some(DriverCall::Resume)),
        "{recorded:?}"
    );
    assert_eq!(decisions(&calls).len(), 1, "{recorded:?}");
    // The first transaction is the open one, with the input that it holds.
    let first = commit_states(&calls).remove(0);
    assert_eq!(first.state.transaction_number, 1);
    assert!(
        first.state.processed_records >= 3,
        "{}",
        first.state.processed_records
    );
    controller.stop().unwrap();
}

/// An engine holds an open transaction whose input had ended: the controller resumes it and
/// commits it before its input endpoint starts, with the state that holds the transaction's
/// input, and the endpoint then resumes after that input.
#[engine_test]
pub fn an_open_transaction_whose_input_ended_commits_at_the_start(engine: &dyn PipelineTestEngine) {
    let (file, held) = open_transaction_input();
    let input = OpenInput {
        position: Some(held.clone()),
        records: 3,
        repeats: true,
    };
    let open = OpenTransaction {
        inputs: BTreeMap::from([("file_in".to_string(), input)]),
        input_ended: true,
        ..OpenTransaction::default()
    };
    let (controller, calls) = start_open_transaction_test(engine, open, file.path());
    {
        let calls = calls.lock().unwrap();
        let [
            DriverCall::Resume,
            DriverCall::Transaction(begun, Some(resumed)),
            ..,
        ] = calls.as_slice()
        else {
            panic!("the first calls resume and commit the open transaction: {calls:?}");
        };
        // The controller started the transaction on its own when it resumed it.
        assert!(begun.is_empty(), "{begun:?}");
        let state = &resumed.state;
        assert_eq!(
            (
                state.step,
                state.transaction_number,
                state.processed_records
            ),
            (1, 1, 3)
        );
        assert_eq!(state.input_metadata.0.get("file_in"), Some(&held));
        assert_eq!(state.input_statistics["file_in"].circuit_input_records, 3);
        assert_eq!(state.config.program_ir, None);
        assert_eq!(
            resumed.repeating_inputs,
            BTreeSet::from(["file_in".to_string()])
        );
    }
    let commit = commit_after_the_file(&controller, &calls, &file);
    assert_eq!(commit.state.processed_records, 6);
    assert!(commit.state.transaction_number >= 2);
    controller.stop().unwrap();
}

/// An engine holds an open transaction that the API started: the controller drops it instead of
/// resuming it, whether its input had ended or not. The input endpoint starts at its position
/// in the checkpoint, which is the start of its file here, and none of the dropped input
/// counts as processed.
#[engine_test]
pub fn an_open_transaction_that_the_api_started_is_rolled_back(engine: &dyn PipelineTestEngine) {
    for input_ended in [false, true] {
        let (file, held) = open_transaction_input();
        // More records than the endpoint reads, so that a controller that resumed the dropped
        // transaction would count more than the file holds.
        let input = OpenInput {
            position: Some(held),
            records: 30,
            repeats: false,
        };
        let open = OpenTransaction {
            inputs: BTreeMap::from([("file_in".to_string(), input)]),
            input_ended,
            initiators: Initiators {
                api: true,
                ..Initiators::default()
            },
        };
        let (controller, calls) = start_open_transaction_test(engine, open, file.path());
        let commit = commit_after_the_file(&controller, &calls, &file);
        let ended = format!("input ended: {input_ended}");
        assert_eq!(commit.state.processed_records, 6, "{ended}");
        let endpoint = controller.input_endpoint_id_by_name("file_in").unwrap();
        let read = controller.status().input_status()[&endpoint]
            .metrics
            .total_records
            .load(Ordering::Acquire);
        // The endpoint read the whole file; one that resumed would read three records.
        assert_eq!(read, 6, "{ended}");
        let recorded = calls.lock().unwrap().clone();
        assert!(
            matches!(recorded.first(), Some(DriverCall::RollBack)),
            "{ended}: {recorded:?}"
        );
        assert_eq!(decisions(&calls).len(), 1, "{ended}: {recorded:?}");
        assert_eq!(
            commit_states(&calls)[0].state.transaction_number,
            1,
            "{ended}"
        );
        controller.stop().unwrap();
    }
}

/// The configuration of an input endpoint that starts transactions of its own.
fn transactional_input_config() -> InputEndpointConfig {
    commit_state_input_config()
}

/// Adds an input endpoint named `name` that starts transactions of its own to `controller`.
fn add_transactional_input(controller: &Controller, name: &str) -> TransactionalInputEndpoint {
    let endpoint = TransactionalInputEndpoint::new();
    controller
        .add_input_endpoint(
            name,
            transactional_input_config(),
            Box::new(endpoint.clone()),
            None,
        )
        .unwrap();
    endpoint
}

/// The initiators of a transaction that one input endpoint started, with its label.
fn started_by_endpoint(name: &str, label: &str) -> Initiators {
    Initiators {
        connectors: BTreeMap::from([(name.to_string(), Some(label.to_string()))]),
        ..Initiators::default()
    }
}

/// Asks for steps until the driver has recorded a call that satisfies `holds`.
fn wait_for_call(
    controller: &Controller,
    calls: &Mutex<Vec<DriverCall>>,
    what: &str,
    holds: impl Fn(&DriverCall) -> bool,
) {
    wait(
        || {
            controller.request_step();
            calls.lock().unwrap().iter().any(&holds)
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .unwrap_or_else(|()| panic!("the driver never saw {what}"));
}

/// The controller tells the driver who starts each transaction with the call that starts it:
/// no initiator for a transaction that it starts on its own, the API for one that the API
/// starts, and an input endpoint, with its label, for one that the endpoint starts.
#[engine_test]
pub fn each_transaction_records_who_starts_it(engine: &dyn PipelineTestEngine) {
    let (controller, manual, calls) = start_commit_state_test(
        engine,
        // A step with no transaction runs one that starts and commits at once, so no
        // automatic transaction is committing when the endpoint starts one.
        CommitStateTest {
            auto_transactions: false,
            ..CommitStateTest::new()
        },
        Box::new(|e, _| panic!("error: {e}")),
    );
    commit_state_after_record(&controller, &manual, &calls, 1);

    start_api_transaction(&controller);
    manual.push("2,true,,foo\n");
    wait(
        || controller.status().num_total_processed_records() == 2,
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction of the API did not take the record");
    commit_api_transaction(&controller);

    let endpoint = add_transactional_input(&controller, "transactional");
    endpoint.start_transaction("label");
    endpoint.push("3,true,,foo\n");
    endpoint.commit_transaction();
    let by_endpoint = started_by_endpoint("transactional", "label");
    wait_for_call(
        &controller,
        &calls,
        "the start of the endpoint's transaction",
        |call| call.initiators() == Some(&by_endpoint),
    );
    controller.stop().unwrap();

    let recorded = calls.lock().unwrap().clone();
    let begins: Vec<&Initiators> = recorded.iter().filter_map(DriverCall::initiators).collect();
    let api = Initiators {
        api: true,
        ..Initiators::default()
    };
    assert!(begins.contains(&&Initiators::default()), "{begins:?}");
    assert!(begins.contains(&&api), "{begins:?}");
    assert!(begins.contains(&&by_endpoint), "{begins:?}");
}

/// An initiator that joins a transaction that has started is recorded before the join returns,
/// with every initiator of the transaction: the engine recorded the others when the
/// transaction started.
#[engine_test]
pub fn a_join_of_a_started_transaction_is_recorded(engine: &dyn PipelineTestEngine) {
    let (controller, _manual, calls) = start_commit_state_test(
        engine,
        // A step with no transaction runs one that starts and commits at once, so no
        // automatic transaction is committing when the endpoint starts one.
        CommitStateTest {
            records_joins: true,
            auto_transactions: false,
            ..CommitStateTest::new()
        },
        Box::new(|e, _| panic!("error: {e}")),
    );
    let endpoint = add_transactional_input(&controller, "transactional");
    endpoint.start_transaction("label");
    endpoint.push("1,true,,foo\n");
    let by_endpoint = started_by_endpoint("transactional", "label");
    wait_for_call(
        &controller,
        &calls,
        "the start of the endpoint's transaction",
        |call| call.initiators() == Some(&by_endpoint),
    );
    wait(
        || controller.inner.get_transaction_state().is_started(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction of the endpoint never started");

    controller.start_transaction().unwrap();
    let joined = Initiators {
        api: true,
        ..by_endpoint
    };
    let recorded = calls.lock().unwrap().clone();
    assert!(
        recorded
            .iter()
            .any(|call| matches!(call, DriverCall::Join(initiators) if *initiators == joined)),
        "{recorded:?}"
    );

    endpoint.commit_transaction();
    commit_api_transaction(&controller);
    controller.stop().unwrap();
}

/// A join that the engine fails to record fails, and leaves the transaction as it was: the
/// API is then no initiator of it, and an input endpoint reports the error, and its input
/// lands in the transaction without it. The transaction commits once the endpoint that
/// started it commits.
#[engine_test]
pub fn a_join_that_the_engine_fails_to_record_fails(engine: &dyn PipelineTestEngine) {
    let errors = Arc::new(Mutex::new(Vec::<String>::new()));
    let (controller, _manual, calls) = start_commit_state_test(
        engine,
        CommitStateTest {
            records_joins: true,
            refuses_joins: true,
            auto_transactions: false,
            ..CommitStateTest::new()
        },
        Box::new({
            let errors = errors.clone();
            move |error, _| errors.lock().unwrap().push(error.to_string())
        }),
    );
    let first = add_transactional_input(&controller, "first");
    first.start_transaction("label");
    first.push("1,true,,foo\n");
    wait_for_call(
        &controller,
        &calls,
        "the start of the endpoint's transaction",
        |call| {
            call.initiators()
                .is_some_and(|initiators| initiators.connectors.contains_key("first"))
        },
    );
    wait(
        || controller.inner.get_transaction_state().is_started(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction of the endpoint never started");

    assert!(controller.start_transaction().is_err());
    // The API has no transaction to commit.
    assert!(
        controller
            .start_commit_transaction(TransactionToCommit::Open)
            .is_err()
    );

    let second = add_transactional_input(&controller, "second");
    second.start_transaction("other");
    second.push("2,true,,foo\n");
    wait(
        || {
            controller.request_step();
            errors
                .lock()
                .unwrap()
                .iter()
                .any(|error| error.contains("initiate a transaction"))
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the endpoint reported no failed join");

    first.commit_transaction();
    wait(
        || {
            controller.request_step();
            controller.inner.get_transaction_state() == TransactionState::None
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction did not commit when the endpoint that started it committed");
    controller.stop().unwrap();
}

/// An input endpoint that opens at a position inside a transaction that it started before a
/// restart continues it, if the engine resumed the transaction: the controller counts it as an
/// initiator before it queues input, the transaction that starts next records it, and the
/// transaction stays open until the endpoint commits it.
#[engine_test]
pub fn an_endpoint_that_opens_inside_its_transaction_continues_it(engine: &dyn PipelineTestEngine) {
    let (controller, _manual, calls) = start_commit_state_test(
        engine,
        CommitStateTest {
            auto_transactions: false,
            open: Some(OpenTransaction {
                initiators: started_by_endpoint("transactional", "window"),
                ..OpenTransaction::default()
            }),
            ..CommitStateTest::new()
        },
        Box::new(|e, _| panic!("error: {e}")),
    );
    let endpoint = TransactionalInputEndpoint::new();
    let position = json!({ "transaction": "window" });
    controller
        .add_input_endpoint(
            "transactional",
            transactional_input_config(),
            Box::new(endpoint.clone()),
            Some((position, super::CheckpointInputEndpointMetrics::default())),
        )
        .unwrap();
    let continued = started_by_endpoint("transactional", "window");
    wait_for_call(
        &controller,
        &calls,
        "the start of the transaction",
        |call| call.initiators() == Some(&continued),
    );

    endpoint.push("1,true,,foo\n");
    wait(
        || {
            controller.request_step();
            controller.status().num_total_processed_records() == 1
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction did not take the record");
    assert!(controller.inner.get_transaction_state().is_started());

    endpoint.commit_transaction();
    wait(
        || {
            controller.request_step();
            controller.inner.get_transaction_state() == TransactionState::None
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction did not commit when the endpoint committed it");
    controller.stop().unwrap();
}

/// An input endpoint that opens at a position inside a transaction continues none unless the
/// engine resumed a transaction that the endpoint started. A pipeline that restarts from a
/// checkpoint has no open transaction, and the transaction that an engine resumed can be
/// another endpoint's. The endpoint then starts no transaction, and its input commits without
/// a commit of the endpoint.
#[engine_test]
pub fn an_endpoint_continues_no_transaction_that_the_engine_did_not_resume(
    engine: &dyn PipelineTestEngine,
) {
    let of_another_endpoint = OpenTransaction {
        initiators: started_by_endpoint("another", "window"),
        ..OpenTransaction::default()
    };
    for (takes_state, open) in [(false, None), (true, Some(of_another_endpoint))] {
        let case = format!("the engine resumed {open:?}");
        let resumes = usize::from(open.is_some());
        let (controller, _manual, calls) = start_commit_state_test(
            engine,
            CommitStateTest {
                takes_state,
                open,
                ..CommitStateTest::new()
            },
            Box::new(|e, _| panic!("error: {e}")),
        );
        let endpoint = TransactionalInputEndpoint::new();
        let position = json!({ "transaction": "window" });
        controller
            .add_input_endpoint(
                "transactional",
                transactional_input_config(),
                Box::new(endpoint.clone()),
                Some((position, super::CheckpointInputEndpointMetrics::default())),
            )
            .unwrap();

        endpoint.push("1,true,,foo\n");
        wait(
            || {
                controller.request_step();
                controller.status().num_total_processed_records() == 1
                    && controller.inner.get_transaction_state() == TransactionState::None
            },
            API_TRANSACTION_TIMEOUT_MS,
        )
        .unwrap_or_else(|_| panic!("the endpoint's input did not commit: {case}"));
        let started_by_the_endpoint = calls.lock().unwrap().iter().any(|call| {
            call.initiators()
                .is_some_and(|initiators| initiators.connectors.contains_key("transactional"))
        });
        assert!(!started_by_the_endpoint, "{case}");
        // Without an open transaction there is nothing to decide.
        assert_eq!(decisions(&calls).len(), resumes, "{case}");
        controller.stop().unwrap();
    }
}

/// The configuration of the input endpoint [`COMMIT_STATE_INPUT`].
fn commit_state_input_config() -> InputEndpointConfig {
    serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {"name": "file_input", "config": {"path": "unused"}},
        "format": {"name": "csv"}
    }))
    .unwrap()
}

/// The states that the driver was handed, in order.
fn commit_states(calls: &Mutex<Vec<DriverCall>>) -> Vec<TransactionCommitMetadata> {
    calls
        .lock()
        .unwrap()
        .iter()
        .filter_map(|call| match call {
            DriverCall::Transaction(_, Some(commit)) | DriverCall::StartCommit(Some(commit)) => {
                Some((**commit).clone())
            }
            _ => None,
        })
        .collect()
}

/// Asks for steps until the last state that the driver was handed satisfies
/// `holds`, and returns that state.  A step that is under way when a test
/// changes something can miss the change, and the step after it cannot.
fn commit_state_where(
    controller: &Controller,
    calls: &Mutex<Vec<DriverCall>>,
    what: &str,
    holds: impl Fn(&TransactionCommitMetadata) -> bool,
) -> TransactionCommitMetadata {
    wait(
        || {
            controller.request_step();
            commit_states(calls).last().is_some_and(&holds)
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .unwrap_or_else(|()| panic!("no commit state in which {what}"));
    commit_states(calls).pop().unwrap()
}

/// Pushes one record to `manual`, waits until the controller has processed
/// `processed` records in committed transactions, and returns the state of the
/// transaction that took the record: the first one that counts `processed`
/// records.
fn commit_state_after_record(
    controller: &Controller,
    manual: &ManualInputEndpoint,
    calls: &Mutex<Vec<DriverCall>>,
    processed: u64,
) -> TransactionCommitMetadata {
    manual.push(&format!("{processed},true,,foo\n"));
    wait(
        || {
            controller.status().num_total_processed_records() == processed
                && controller.inner.get_transaction_state() == TransactionState::None
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .unwrap_or_else(|()| panic!("the controller did not process record {processed}"));
    commit_states(calls)
        .into_iter()
        .find(|commit| commit.state.processed_records == processed)
        .unwrap_or_else(|| panic!("no commit state counts {processed} records"))
}

/// Starts a transaction of the API, waits until a step has opened it, and
/// returns its number.  A step that was asked for earlier can run a
/// transaction of its own first, so the number is read while the
/// transaction of the API is open.
fn start_api_transaction(controller: &Controller) -> u64 {
    controller.start_transaction().unwrap();
    controller.request_step();
    wait(
        || controller.inner.get_transaction_state().is_started(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction never started");
    controller.inner.get_transaction_number()
}

/// Commits the open transaction of the API, and waits for the commit to end.
fn commit_api_transaction(controller: &Controller) {
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    wait(
        || controller.inner.get_transaction_state() == TransactionState::None,
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the commit never finished");
}

/// A transaction takes its number in the call that opens it, so no thread sees
/// the transaction open with the number of the one before it.  A replay starts
/// its transactions by a rule of its own.
#[engine_test]
pub fn a_transaction_opens_with_its_number(engine: &dyn PipelineTestEngine) {
    for replays in [false, true] {
        let (controller, _manual, _calls) = start_commit_state_test(
            engine,
            CommitStateTest::new(),
            Box::new(|e, _| panic!("error: {e}")),
        );
        // After the stop, no step of the circuit thread moves the state.
        let inner = controller.inner.clone();
        controller.stop().unwrap();
        assert_eq!(inner.get_transaction_state(), TransactionState::None);
        inner.restoring.store(replays, Ordering::Release);
        inner.set_replay_transaction_id(replays.then_some(1));

        let number = inner.get_transaction_number();
        assert!(inner.advance_transaction_state(None).is_some());
        assert!(inner.get_transaction_state().tid().is_some());
        assert_eq!(
            inner.get_transaction_number(),
            number + 1,
            "replays: {replays}"
        );
    }
}

/// The position of [`COMMIT_STATE_INPUT`] in `commit`.
fn commit_position(commit: &TransactionCommitMetadata) -> Option<&serde_json::Value> {
    commit.state.input_metadata.0.get(COMMIT_STATE_INPUT)
}

/// A driver that stores the controller's state with each transaction gets the
/// state with the call that starts each commit.  The state counts the records
/// of the transaction as processed.  An input endpoint at a barrier contributes
/// the last position that it recorded, and is named as one whose rows may
/// repeat.
#[engine_test]
pub fn the_driver_gets_the_controllers_state_with_each_commit(engine: &dyn PipelineTestEngine) {
    let (controller, manual, calls) = start_commit_state_test(
        engine,
        CommitStateTest::new(),
        Box::new(|e, _| panic!("error: {e}")),
    );
    let repeats =
        |commit: &TransactionCommitMetadata| commit.repeating_inputs.contains(COMMIT_STATE_INPUT);

    // At a barrier from the start: no position, and its rows may repeat.
    let first = commit_state_after_record(&controller, &manual, &calls, 1);
    assert_eq!(commit_position(&first), None);
    assert!(repeats(&first));
    assert!(first.state.circuit.is_none());
    assert!(first.state.config.program_ir.is_none());
    assert!(first.state.config.inputs.contains_key(COMMIT_STATE_INPUT));

    // Past the barrier: the position after the record, and no repeat.
    manual.release_barrier();
    commit_state_where(&controller, &calls, "the input has a position", |commit| {
        !repeats(commit)
    });
    let second = commit_state_after_record(&controller, &manual, &calls, 2);
    assert!(!repeats(&second));
    let position = |commit: &TransactionCommitMetadata| {
        commit_position(commit).expect("the input has a position")["position"]
            .as_u64()
            .unwrap()
    };
    let second_position = position(&second);

    // At a barrier again: the last position that the input recorded stays, and
    // the rows after it may repeat.
    manual.hold_barrier();
    commit_state_where(&controller, &calls, "the input is at a barrier", |commit| {
        repeats(commit)
    });
    let last_position = manual.positions_reported() - 1;
    let third = commit_state_after_record(&controller, &manual, &calls, 3);
    assert!(repeats(&third));
    assert_eq!(position(&third), last_position);
    assert!(last_position >= second_position);

    // Each state counts more steps and transactions than the one before, and
    // every call that starts a commit carries one.
    let states = commit_states(&calls);
    for pair in states.windows(2) {
        assert!(pair[0].state.step < pair[1].state.step);
        assert!(pair[0].state.transaction_number < pair[1].state.transaction_number);
        assert!(pair[0].state.processed_records <= pair[1].state.processed_records);
    }
    let recorded = calls.lock().unwrap().clone();
    assert!(
        !recorded.iter().any(|call| matches!(
            call,
            DriverCall::Transaction(_, None) | DriverCall::StartCommit(None)
        )),
        "a commit started without the controller's state: {recorded:?}"
    );

    // A transaction of the API: one state, at its commit, with the records
    // that every step of the transaction fed.
    let number = start_api_transaction(&controller);
    for processed in [4, 5] {
        manual.push(&format!("{processed},true,,foo\n"));
        wait(
            || controller.status().num_total_processed_records() == processed,
            API_TRANSACTION_TIMEOUT_MS,
        )
        .expect("the open transaction did not take a record");
    }
    commit_api_transaction(&controller);
    let recorded = calls.lock().unwrap().clone();
    let states: Vec<usize> = (0..recorded.len())
        .filter(|&index| {
            matches!(
                &recorded[index],
                DriverCall::Transaction(_, Some(commit)) | DriverCall::StartCommit(Some(commit))
                    if commit.state.transaction_number == number
            )
        })
        .collect();
    let [index] = states[..] else {
        panic!("the transaction has {} states", states.len());
    };
    match &recorded[index - 1..=index] {
        [DriverCall::Start(_), DriverCall::StartCommit(Some(commit))] => {
            assert_eq!(commit.state.processed_records, 5)
        }
        other => panic!("the driver saw {other:?}"),
    }

    // An input endpoint that takes the name of one that is gone has no
    // position until it records one.
    let gone = controller
        .input_endpoint_id_by_name(COMMIT_STATE_INPUT)
        .unwrap();
    controller.disconnect_input(&gone);
    wait(
        || {
            controller.request_step();
            controller
                .input_endpoint_id_by_name(COMMIT_STATE_INPUT)
                .is_err()
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the input endpoint was not removed");
    let replacement = ManualInputEndpoint::with_numbered_positions();
    controller
        .add_input_endpoint(
            COMMIT_STATE_INPUT,
            commit_state_input_config(),
            Box::new(replacement.clone()),
            None,
        )
        .unwrap();
    let sixth = commit_state_after_record(&controller, &replacement, &calls, 6);
    assert_eq!(commit_position(&sixth), None);
    assert!(repeats(&sixth));
    controller.stop().unwrap();
}

/// An input endpoint that closes with no error while a step waits for its input leaves with
/// its position: an endpoint that takes its name later has no position until it records one.
#[engine_test]
pub fn an_endpoint_that_closes_leaves_its_name_no_position(engine: &dyn PipelineTestEngine) {
    let (controller, manual, calls) = start_commit_state_test(
        engine,
        CommitStateTest::new(),
        Box::new(|e, _| panic!("error: {e}")),
    );
    manual.release_barrier();
    commit_state_where(&controller, &calls, "the input has a position", |commit| {
        commit_position(commit).is_some()
    });
    let first = commit_state_after_record(&controller, &manual, &calls, 1);
    assert!(commit_position(&first).is_some());

    manual.close_when_polled();
    wait(
        || {
            controller.request_step();
            controller
                .input_endpoint_id_by_name(COMMIT_STATE_INPUT)
                .is_err()
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the closed input endpoint was not removed");

    // At a barrier from the start, so only a position of the endpoint that is gone could
    // show.
    let replacement = ManualInputEndpoint::with_numbered_positions();
    controller
        .add_input_endpoint(
            COMMIT_STATE_INPUT,
            commit_state_input_config(),
            Box::new(replacement.clone()),
            None,
        )
        .unwrap();
    let second = commit_state_after_record(&controller, &replacement, &calls, 2);
    assert_eq!(commit_position(&second), None);
    assert!(second.repeating_inputs.contains(COMMIT_STATE_INPUT));
    controller.stop().unwrap();
}

/// The state that a driver gets with a commit names the output endpoints that
/// send none of the transaction's output: a paused endpoint, and an endpoint
/// that was created during the transaction.
#[engine_test]
pub fn the_commit_state_names_the_outputs_that_skip_the_transaction(
    engine: &dyn PipelineTestEngine,
) {
    let (controller, _manual, calls) = start_commit_state_test(
        engine,
        CommitStateTest::new(),
        Box::new(|e, _| panic!("error: {e}")),
    );
    let endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap();
    let add_output = |name: &str| {
        controller
            .add_output_endpoint(
                name,
                &endpoint_config,
                Box::new(OutputScript::default()),
                None,
            )
            .unwrap();
    };
    let skipping = |names: &[&str]| -> BTreeSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    };
    add_output("kept");
    add_output("paused");

    // An endpoint skips the transactions that commit while it is paused.
    controller.pause_output_endpoint("paused").unwrap();
    commit_state_where(&controller, &calls, "the paused output skips", |commit| {
        commit.skipping_outputs == skipping(&["paused"])
    });
    controller.start_output_endpoint("paused").unwrap();
    commit_state_where(&controller, &calls, "no output skips", |commit| {
        commit.skipping_outputs.is_empty()
    });

    // An endpoint skips the transaction that it was created during, and not
    // the one after it.
    let number = start_api_transaction(&controller);
    add_output("late");
    commit_api_transaction(&controller);
    let commit = commit_states(&calls)
        .into_iter()
        .find(|commit| commit.state.transaction_number == number)
        .expect("the driver got the state of the transaction");
    assert_eq!(commit.skipping_outputs, skipping(&["late"]));
    commit_state_where(&controller, &calls, "the new output sends", |commit| {
        commit.state.transaction_number > number && commit.skipping_outputs.is_empty()
    });
    controller.stop().unwrap();
}

/// A transaction that starts and commits at once has its state too, in the
/// call that runs it.
#[engine_test]
pub fn the_driver_gets_the_state_of_a_transaction_that_commits_at_once(
    engine: &dyn PipelineTestEngine,
) {
    let test = CommitStateTest {
        auto_transactions: false,
        ..CommitStateTest::new()
    };
    let (controller, manual, calls) =
        start_commit_state_test(engine, test, Box::new(|e, _| panic!("error: {e}")));
    let commit = commit_state_after_record(&controller, &manual, &calls, 1);
    assert!(commit.repeating_inputs.contains(COMMIT_STATE_INPUT));

    // The first state counts the first step and the first transaction.
    let first = commit_states(&calls).remove(0);
    assert_eq!(first.state.step, 1);
    assert_eq!(first.state.transaction_number, 1);

    // The transaction is committed when its call returns, so its step counts
    // as checkpointed.
    assert!(*controller.status().checkpoint_notifier.borrow() >= commit.state.step);

    let recorded = calls.lock().unwrap().clone();
    assert!(
        !recorded
            .iter()
            .any(|call| matches!(call, DriverCall::Start(_) | DriverCall::StartCommit(_))),
        "the pipeline ran a transaction in two calls: {recorded:?}"
    );
    assert!(
        recorded
            .iter()
            .all(|call| matches!(call, DriverCall::Transaction(_, Some(_)))),
        "a transaction ran without the controller's state: {recorded:?}"
    );
    controller.stop().unwrap();
}

/// A driver that does not store the controller's state gets none.
#[engine_test]
pub fn a_driver_that_takes_no_commit_state_gets_none(engine: &dyn PipelineTestEngine) {
    let test = CommitStateTest {
        takes_state: false,
        ..CommitStateTest::new()
    };
    let (controller, manual, calls) =
        start_commit_state_test(engine, test, Box::new(|e, _| panic!("error: {e}")));
    manual.push("1,true,,foo\n");
    wait(
        || {
            controller.status().num_total_processed_records() == 1
                && controller.inner.get_transaction_state() == TransactionState::None
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the controller did not process the record");
    let recorded = calls.lock().unwrap().clone();
    assert!(
        recorded.iter().any(|call| matches!(
            call,
            DriverCall::Transaction(..) | DriverCall::StartCommit(_)
        )),
        "the driver committed no transaction"
    );
    assert!(commit_states(&calls).is_empty());
    controller.stop().unwrap();
}

/// A driver's refusal of the controller's state is an error of the pipeline,
/// and the transaction that the state was for does not commit.
#[engine_test]
pub fn a_refused_commit_state_fails_the_pipeline(engine: &dyn PipelineTestEngine) {
    let errors = Arc::new(Mutex::new(Vec::new()));
    let error_cb: ControllerErrorCallback = Box::new({
        let errors = errors.clone();
        move |error, _| errors.lock().unwrap().push(error.to_string())
    });
    let test = CommitStateTest {
        refuses: true,
        ..CommitStateTest::new()
    };
    let (controller, manual, calls) = start_commit_state_test(engine, test, error_cb);
    manual.push("1,true,,foo\n");
    wait(
        || !errors.lock().unwrap().is_empty(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the pipeline reported no error");
    assert!(
        errors.lock().unwrap()[0].contains("the driver refuses the state"),
        "the pipeline reported {:?}",
        errors.lock().unwrap()
    );
    let recorded = calls.lock().unwrap().clone();
    assert!(
        !recorded.iter().any(|call| matches!(
            call,
            DriverCall::Transaction(..) | DriverCall::StartCommit(_)
        )),
        "a transaction committed although the driver refused its state: {recorded:?}"
    );
    let _ = controller.stop();
}

/// The configuration of a pipeline with no endpoints and no clock, which steps only at its
/// start.
fn idle_pipeline_config() -> PipelineConfig {
    serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
    }))
    .unwrap()
}

/// Returns the factory of a circuit with one input and one output, whose commits outlast steps
/// of the driver.
///
/// # Arguments
///
/// * `engine` - The engine that builds the circuit.
/// * `unfinished_steps` - The number of next steps that return while the commit goes on.
///
/// # Returns
///
/// The factory.
fn long_commit_factory(
    engine: &dyn PipelineTestEngine,
    unfinished_steps: Arc<AtomicUsize>,
) -> CircuitFactory {
    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    Box::new(move |params| {
        let EngineCircuit {
            driver,
            runtime,
            catalog,
        } = factory(params)?;
        Ok(EngineCircuit {
            driver: Box::new(RecordingDriver {
                engine: driver,
                calls: Arc::default(),
                takes_state: false,
                refuses: false,
                open: None,
                unfinished_steps,
            }),
            runtime,
            catalog,
        })
    })
}

/// A pipeline starts when its first transaction has committed, also when the commit outlasts
/// a step of the driver.
#[engine_test]
pub fn a_pipeline_starts_after_its_first_commit(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let unfinished_steps = Arc::new(AtomicUsize::new(3));
    let controller = Controller::with_test_config(
        long_commit_factory(engine, unfinished_steps.clone()),
        &engine.open_storage(),
        &idle_pipeline_config(),
        Box::new(|e, _| panic!("error: {e}")),
    )
    .unwrap();
    // Read at once: a pipeline that starts too early goes on with the steps of the commit.
    let unfinished = unfinished_steps.load(Ordering::SeqCst);
    let committing = controller.inner.transaction_commit_in_progress();
    controller.stop().unwrap();

    assert_eq!(
        (unfinished, committing),
        (0, false),
        "the pipeline started while its first transaction was committing"
    );
}

/// After a commit that outlasts steps of the driver, an ad hoc query reads the rows of the
/// transaction from the table as well as from the view over it.
#[engine_test]
pub fn an_adhoc_query_reads_tables_and_views_after_a_long_commit(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let unfinished_steps = Arc::new(AtomicUsize::new(0));
    let controller = Controller::with_test_config(
        long_commit_factory(engine, unfinished_steps.clone()),
        &engine.open_storage(),
        &idle_pipeline_config(),
        Box::new(|e, _| panic!("error: {e}")),
    )
    .unwrap();
    controller.start();
    for rows in 1..=3 {
        controller.start_transaction().unwrap();
        insert_row(&controller, rows).unwrap();
        // The steps from here on are those of the commit.
        unfinished_steps.store(3, Ordering::SeqCst);
        controller
            .start_commit_transaction(TransactionToCommit::Open)
            .unwrap();
        wait(
            || count_rows(&controller, "test_output1") == i64::from(rows),
            default_timeout_ms(),
        )
        .expect("the view never held the row");
        assert_eq!(unfinished_steps.load(Ordering::SeqCst), 0);
        assert_eq!(count_rows(&controller, "test_input1"), i64::from(rows));
    }
    controller.stop().unwrap();
}

/// An error that an engine reports between the calls of its driver reaches the error
/// callback of the pipeline, with the tag of no endpoint.
#[engine_test]
pub fn an_error_that_the_engine_reports_reaches_the_error_callback(
    engine: &dyn PipelineTestEngine,
) {
    init_test_logger();
    let errors = Arc::new(Mutex::new(Vec::new()));
    let error_cb: ControllerErrorCallback = Box::new({
        let errors = errors.clone();
        move |error, tag| errors.lock().unwrap().push((error.to_string(), tag))
    });
    let reporter: Arc<Mutex<Option<FailureReporter>>> = Arc::default();
    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    let reporting: CircuitFactory = Box::new({
        let reporter = reporter.clone();
        move |params| {
            *reporter.lock().unwrap() = Some(params.failure_reporter.clone());
            factory(params)
        }
    });
    let controller = Controller::with_test_config(
        reporting,
        &engine.open_storage(),
        &idle_pipeline_config(),
        error_cb,
    )
    .unwrap();

    let reporter = reporter.lock().unwrap().take().unwrap();
    let error = || ControllerError::not_supported("the engine failed between two steps");
    reporter.report(error());
    assert_eq!(*errors.lock().unwrap(), [(error().to_string(), None)]);
    controller.stop().unwrap();
}

/// A stop in the middle of a step ends the step without a commit: the stop
/// removes the input endpoints, so the state of a commit after it would hold no
/// position of theirs, and a restart would read their input again.  This holds
/// for an automatic transaction, for a transaction that starts and commits in
/// one call, and for the commit of a transaction of the API.
#[engine_test]
pub fn a_stop_during_a_step_commits_nothing(engine: &dyn PipelineTestEngine) {
    for case in ["automatic", "one call", "api"] {
        let test = CommitStateTest {
            auto_transactions: case == "automatic",
            ..CommitStateTest::new()
        };
        let (controller, manual, calls) = start_commit_state_test(
            engine,
            test,
            Box::new(move |e, _| panic!("{case}: error: {e}")),
        );
        commit_state_after_record(&controller, &manual, &calls, 1);
        if case == "api" {
            start_api_transaction(&controller);
        }

        // The stop comes while a step waits for the endpoint's input.  The
        // request to commit the transaction of the API comes in the same step:
        // an earlier request can start the commit in a step that already has
        // its input, and no step asks for input during a commit.
        let stopped_at = Arc::new(Mutex::new(None));
        *controller.inner.collect_input_hook.lock().unwrap() = Some(Box::new({
            let (stopped_at, calls) = (stopped_at.clone(), calls.clone());
            move |inner, names| {
                if !names.contains(&COMMIT_STATE_INPUT) {
                    return false;
                }
                if case == "api" {
                    inner
                        .start_commit_transaction_from_api(TransactionToCommit::Open)
                        .unwrap();
                }
                inner.stop();
                *stopped_at.lock().unwrap() = Some(calls.lock().unwrap().len());
                true
            }
        }));
        manual.push("2,true,,foo\n");
        controller.request_step();
        wait(
            || stopped_at.lock().unwrap().is_some(),
            API_TRANSACTION_TIMEOUT_MS,
        )
        .unwrap_or_else(|()| panic!("{case}: no step asked the endpoint for input"));
        controller.stop().unwrap();

        let stopped_at = stopped_at.lock().unwrap().unwrap();
        let after = calls.lock().unwrap()[stopped_at..].to_vec();
        assert!(
            !after.iter().any(|call| matches!(
                call,
                DriverCall::StartCommit(_) | DriverCall::Transaction(..)
            )),
            "{case}: a commit started after the stop: {after:?}"
        );
    }
}

/// Makes a storage directory in `storage`, and returns the settings of a
/// pipeline that keeps its state there.
fn commit_state_storage(storage: &TempDir) -> serde_json::Value {
    let path = storage.path().join("storage");
    create_dir(&path).unwrap();
    json!({
        "storage_config": { "path": path },
        "storage": true,
    })
}

/// Whether the driver was asked for a checkpoint of the circuit.
fn driver_checkpointed(calls: &Mutex<Vec<DriverCall>>) -> bool {
    calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| matches!(call, DriverCall::Checkpoint))
}

/// For a driver that stores the controller's state with each transaction, a
/// checkpoint is the last transaction that committed.  A request gets the
/// state of that transaction at once, also while a transaction is open, and
/// the driver writes no checkpoint of the circuit.
#[engine_test(requires(Storage))]
pub fn a_checkpoint_of_a_driver_that_takes_the_state_is_its_last_transaction(
    engine: &dyn PipelineTestEngine,
) {
    let storage = TempDir::new().unwrap();
    let test = CommitStateTest {
        settings: commit_state_storage(&storage),
        ..CommitStateTest::new()
    };
    let (controller, manual, calls) =
        start_commit_state_test(engine, test, Box::new(|e, _| panic!("error: {e}")));
    commit_state_after_record(&controller, &manual, &calls, 1);

    // Between transactions: a state that the driver was handed, with the
    // record.
    let checkpoint = controller.checkpoint().unwrap();
    assert_eq!(checkpoint.processed_records, 1);
    assert!(checkpoint.circuit.is_none());
    assert!(
        commit_states(&calls)
            .iter()
            .any(|commit| commit.state.step == checkpoint.step
                && commit.state.transaction_number == checkpoint.transaction_number),
        "the checkpoint is not the state of a transaction"
    );

    // In an open transaction: the transaction before it, at once.
    let number = start_api_transaction(&controller);
    manual.push("2,true,,foo\n");
    wait(
        || controller.status().num_total_processed_records() == 2,
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the open transaction did not take a record");
    let before = controller.checkpoint().unwrap();
    assert!(controller.inner.get_transaction_state().is_started());
    assert!(before.transaction_number < number);
    assert_eq!(before.processed_records, 1);

    // After its commit: the transaction, or one after it.
    commit_api_transaction(&controller);
    let after = controller.checkpoint().unwrap();
    assert!(after.transaction_number >= number);
    assert_eq!(after.processed_records, 2);

    assert!(
        !driver_checkpointed(&calls),
        "the driver wrote a checkpoint"
    );
    controller.stop().unwrap();
}

/// The count of checkpointed steps, which connectors wait on, follows the
/// transactions that such a driver commits, and stays while a transaction is
/// open.
#[engine_test]
pub fn the_checkpointed_steps_follow_the_commits_of_a_driver_that_takes_the_state(
    engine: &dyn PipelineTestEngine,
) {
    let (controller, manual, calls) = start_commit_state_test(
        engine,
        CommitStateTest::new(),
        Box::new(|e, _| panic!("error: {e}")),
    );
    let status = controller.status();
    let checkpointed = || *status.checkpoint_notifier.borrow();

    let commit = commit_state_after_record(&controller, &manual, &calls, 1);
    assert!(checkpointed() >= commit.state.step);

    // The steps of an open transaction are no checkpoints.
    let number = start_api_transaction(&controller);
    let at_start = checkpointed();
    manual.push("2,true,,foo\n");
    wait(
        || status.num_total_processed_records() == 2,
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the open transaction did not take a record");
    assert_eq!(checkpointed(), at_start);

    // Its commit is one.
    commit_api_transaction(&controller);
    let commit = commit_states(&calls)
        .into_iter()
        .find(|commit| commit.state.transaction_number == number)
        .expect("the driver got the state of the transaction");
    assert!(commit.state.step > at_start);
    assert!(checkpointed() >= commit.state.step);
    controller.stop().unwrap();
}

/// A suspend of such a pipeline ends it at its last transaction, with no
/// checkpoint of the circuit.
#[engine_test(requires(Storage))]
pub fn a_suspend_of_a_driver_that_takes_the_state_writes_no_checkpoint(
    engine: &dyn PipelineTestEngine,
) {
    let storage = TempDir::new().unwrap();
    let test = CommitStateTest {
        settings: commit_state_storage(&storage),
        ..CommitStateTest::new()
    };
    let (controller, manual, calls) =
        start_commit_state_test(engine, test, Box::new(|e, _| panic!("error: {e}")));
    commit_state_after_record(&controller, &manual, &calls, 1);

    controller.suspend().unwrap();
    assert!(controller.status().global_metrics.suspended());
    assert!(
        !driver_checkpointed(&calls),
        "the driver wrote a checkpoint"
    );
    let _ = controller.stop();
}

/// Such a pipeline needs storage for a checkpoint, as any pipeline does, and
/// nothing of its input endpoints: an endpoint at a barrier does not delay it.
#[engine_test]
pub fn a_checkpoint_of_a_driver_that_takes_the_state_needs_storage(
    engine: &dyn PipelineTestEngine,
) {
    let test = CommitStateTest {
        settings: json!({ "storage": false }),
        ..CommitStateTest::new()
    };
    let (controller, manual, calls) =
        start_commit_state_test(engine, test, Box::new(|e, _| panic!("error: {e}")));
    commit_state_after_record(&controller, &manual, &calls, 1);

    use feldera_types::suspend::{PermanentSuspendError, SuspendError};
    let error = controller.checkpoint().unwrap_err();
    assert!(
        matches!(
            &*error,
            ControllerError::SuspendError(SuspendError::Permanent(reasons))
                if reasons == &[PermanentSuspendError::StorageRequired]
        ),
        "the checkpoint failed with {error}"
    );
    assert!(
        !driver_checkpointed(&calls),
        "the driver wrote a checkpoint"
    );
    controller.stop().unwrap();
}

/// A scheduled checkpoint of such a pipeline does nothing, and the one after
/// it is one interval later.
#[engine_test(requires(Storage))]
pub fn a_scheduled_checkpoint_of_a_driver_that_takes_the_state_does_nothing(
    engine: &dyn PipelineTestEngine,
) {
    let storage = TempDir::new().unwrap();
    let mut settings = commit_state_storage(&storage);
    settings["fault_tolerance"] = json!({ "model": "at_least_once", "checkpoint_interval": "1s" });
    let test = CommitStateTest {
        settings,
        ..CommitStateTest::new()
    };
    let (controller, manual, calls) =
        start_commit_state_test(engine, test, Box::new(|e, _| panic!("error: {e}")));
    let scheduled = || controller.inner.last_checkpoint().timestamp;
    let start = scheduled();
    commit_state_after_record(&controller, &manual, &calls, 1);

    // The checkpoint falls due after one interval, and again after one more.
    wait(|| scheduled() > start, API_TRANSACTION_TIMEOUT_MS).expect("no checkpoint was scheduled");
    let first = scheduled();
    assert!(first - start >= Duration::from_secs(1));
    wait(|| scheduled() > first, API_TRANSACTION_TIMEOUT_MS)
        .expect("no second checkpoint was scheduled");
    assert!(scheduled() - first >= Duration::from_secs(1));

    assert!(
        !driver_checkpointed(&calls),
        "the driver wrote a checkpoint"
    );
    assert!(controller.inner.last_checkpoint().id.is_none());
    controller.stop().unwrap();
}

/// The step status reports how many input records the host has committed, so
/// that a multihost coordinator can add up the hosts' counts.
#[engine_test]
pub fn step_status_reports_committed_records(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let (_temp_input_files, inputs) = multiple_input_files(5);
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": inputs,
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    let step_watcher = controller.step_watcher();
    assert_eq!(step_watcher.borrow().total_committed_records, Some(0));

    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();
    wait(
        || {
            let status = *step_watcher.borrow();
            status.action == StepAction::Idle && status.total_committed_records == Some(5)
        },
        10_000,
    )
    .unwrap_or_else(|_| panic!("last step status: {:?}", *step_watcher.borrow()));
    controller.stop().unwrap();
}

#[engine_test]
pub fn concurrent_init(engine: &dyn PipelineTestEngine) {
    check_concurrent_init(engine, 1);
    check_concurrent_init(engine, 10);
    check_concurrent_init(engine, 100);
}

#[engine_test]
pub fn connector_init_error(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let (_temp_input_files, mut connectors) = multiple_input_files(20);
    connectors.insert(
        Cow::from("test_input1.error_endpoint"),
        serde_json::from_value(json!({
            "stream": "test_input1",
            "transport": {
                "name": "file_input",
                "config": {
                    "path": "path_does_not_exist"
                }
            },
            "format": {
                "name": "json",
                "config": {
                    "array": true,
                    "update_format": "raw"
                }
            }
        }))
        .unwrap(),
    );

    // Controller configuration with two input connectors;
    // the second starts after the first one finishes.
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": connectors,
    }))
    .unwrap();

    let result = engine.controller(
        &identity(&[None]),
        &config,
        Box::new(|e, _| panic!("error: {e}")),
    );

    let Err(error) = result else {
        panic!("the pipeline started")
    };
    assert_eq!(
        error.to_string(),
        "FATAL error on input endpoint 'test_input1.error_endpoint': Failed to open input file 'path_does_not_exist': No such file or directory (os error 2)"
    );
}

/// A connector rejected by the fault-tolerance check must leave nothing behind.
///
/// `add_input_endpoint` used to return the error while leaving the endpoint in
/// the status map, where the endpoint could never run yet still reserved its
/// own name against a retry.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn fault_tolerance_mismatch_unregisters_the_endpoint(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);
    let input_file = tempdir.path().join("input.csv");
    File::create(&input_file).unwrap();

    // `file_input` reports at-least-once for a path with a barrier, weaker than
    // this pipeline's exactly-once requirement.
    set_barrier(input_file.to_str().unwrap(), 0);

    let connector = json!({
        "name": "file_input",
        "config": {
            "path": input_file,
            "follow": true
        }
    });
    let endpoint = input_transport_config_to_endpoint(
        &serde_json::from_value(connector.clone()).unwrap(),
        "weak_ft",
        tempdir.path(),
        None,
        &Arc::default(),
    )
    .unwrap()
    .unwrap();
    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": connector,
        "format": { "name": "csv" }
    }))
    .unwrap();

    let error = controller
        .add_input_endpoint("weak_ft", endpoint_config, endpoint, None)
        .expect_err("an at-least-once connector must be rejected by an exactly-once pipeline");
    assert!(error.to_string().contains("fault tolerance"), "{error}");

    assert!(
        controller.input_endpoint_id_by_name("weak_ft").is_err(),
        "the rejected endpoint stayed registered"
    );
    assert!(controller.status().input_status().is_empty());

    controller.stop().unwrap();
}

/// Starts an exactly-once pipeline with storage in `tempdir` and waits until it
/// accepts new input endpoints.
fn start_exactly_once_controller(engine: &dyn PipelineTestEngine, tempdir: &TempDir) -> Controller {
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": {
            "path": storage_dir,
        },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    // `add_input_endpoint` refuses to run while the pipeline is still restoring,
    // which on a fault-tolerant pipeline is the state it starts in.
    controller.start();
    wait(|| !controller.is_replaying(), default_timeout_ms()).unwrap();
    controller
}

/// A failed reader's last seek cursor belongs in checkpoints, not in a new
/// step's input log: it did not consume any input in that step.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn closed_reader_seek_cursor_is_not_journaled(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    create_dir(tempdir.path().join("storage")).unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test", "workers": 4,
        "storage_config": {"path": tempdir.path().join("storage")},
        "storage": true, "fault_tolerance": {}, "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| tprintln!("controller error: {e}")),
        )
        .unwrap();
    controller.start();
    wait(|| !controller.is_replaying(), 10_000).unwrap();
    let input_file = tempdir.path().join("input.csv");
    File::create(&input_file).unwrap();
    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {"name": "file_input", "config": {"path": input_file, "follow": true}},
        "format": {"name": "csv"}
    }))
    .unwrap();
    let cursor = json!({"offset": 0});
    let endpoint = input_transport_config_to_endpoint(
        &endpoint_config.connector_config.transport,
        "closed",
        tempdir.path(),
        None,
        &Arc::default(),
    )
    .unwrap()
    .unwrap();
    let id = controller
        .inner
        .add_input_endpoint("closed", endpoint_config, Some(endpoint), None)
        .unwrap();
    let closed = ManualInputEndpoint::new();
    closed.closed.store(true, Ordering::Release);
    {
        let mut statuses = controller.status().inputs.write();
        let status = statuses.get_mut(&id).unwrap();
        status.reader.as_ref().unwrap().disconnect();
        status.reader = Some(Arc::new(closed));
        *status.fatal_error.lock().unwrap() = Some("injected fatal reader failure".into());
    }
    controller.pause();
    let saved_cursor = cursor.clone();
    *controller.inner.input_step_hook.lock().unwrap() = Some(Box::new(move |metadata| {
        metadata.insert(
            "closed".into(),
            Some(super::Resume::Seek { seek: saved_cursor }),
        );
    }));
    let before = controller.status().global_metrics.total_initiated_steps();
    controller.request_step();
    let stepped = wait(
        || controller.status().global_metrics.total_committed_steps() > before,
        10_000,
    )
    .is_ok();
    let checkpoint = controller.checkpoint();
    controller.stop().unwrap();
    assert!(stepped, "closed reader prevented an otherwise empty step");
    assert_eq!(checkpoint.unwrap().input_metadata.0["closed"], cursor);
}

/// A non-fault-tolerant input endpoint that records whether it was opened.
struct OpenRecordingEndpoint {
    opened: Arc<AtomicBool>,
}

impl InputEndpoint for OpenRecordingEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        None
    }
}

/// A non-fault-tolerant input endpoint that knows the resume features
/// `features` and records the resume info that it was opened with, and the
/// metadata of the steps that it is asked to replay.
struct ResumeFeaturesEndpoint {
    features: &'static [&'static str],
    opened_with: Arc<Mutex<Option<Option<serde_json::Value>>>>,
    replayed: Arc<Mutex<Vec<serde_json::Value>>>,
}

/// An input reader that records the metadata of each step that it is asked
/// to replay, instead of replaying it, and passes other commands to `inner`.
struct ReplayRecordingReader {
    inner: Box<dyn InputReader>,
    replayed: Arc<Mutex<Vec<serde_json::Value>>>,
}

impl InputReader for ReplayRecordingReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        match command {
            InputReaderCommand::Replay { metadata, .. } => {
                self.replayed.lock().unwrap().push(metadata)
            }
            command => self.inner.request(command),
        }
    }

    fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }
}

impl InputEndpoint for ResumeFeaturesEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        None
    }

    fn resume_features(&self) -> &'static [&'static str] {
        self.features
    }
}

impl TransportInputEndpoint for ResumeFeaturesEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        schema: Relation,
        resume_info: Option<serde_json::Value>,
    ) -> anyhow::Result<Box<dyn InputReader>> {
        *self.opened_with.lock().unwrap() = Some(resume_info.clone());
        Ok(Box::new(ReplayRecordingReader {
            inner: TransactionalInputEndpoint::new().open(consumer, parser, schema, resume_info)?,
            replayed: self.replayed.clone(),
        }))
    }
}

/// An HTTP input endpoint whose `open` waits for a message on `gate`.
struct GatedHttpEndpoint {
    inner: HttpInputEndpoint,
    gate: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl InputEndpoint for GatedHttpEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        self.inner.fault_tolerance()
    }
}

impl TransportInputEndpoint for OpenRecordingEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        schema: Relation,
        resume_info: Option<serde_json::Value>,
    ) -> anyhow::Result<Box<dyn InputReader>> {
        self.opened.store(true, Ordering::Release);
        TransactionalInputEndpoint::new().open(consumer, parser, schema, resume_info)
    }
}

impl TransportInputEndpoint for GatedHttpEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        schema: Relation,
        resume_info: Option<serde_json::Value>,
    ) -> anyhow::Result<Box<dyn InputReader>> {
        let _ = self.gate.lock().unwrap().recv();
        self.inner.open(consumer, parser, schema, resume_info)
    }
}

/// An HTTP input endpoint that acts on its commands in order on a thread of
/// its own, as many transports do, and holds each `Queue` until the test opens
/// `gate`.
#[derive(Clone)]
struct QueueGatedEndpoint {
    inner: HttpInputEndpoint,
    gate: Arc<AtomicBool>,
    /// While false, `request` holds the controller's thread inside each
    /// `Queue` request before it records the command.
    request_gate: Arc<AtomicBool>,
    /// A `Queue` request waits for `request_gate`.
    request_held: Arc<AtomicBool>,
    /// The commands that the controller sent, in order.
    commands: Arc<Mutex<Vec<&'static str>>>,
}

impl QueueGatedEndpoint {
    fn new(name: &str) -> Self {
        Self {
            inner: HttpInputEndpoint::new(HttpInputConfig { name: name.into() }),
            gate: Arc::new(AtomicBool::new(false)),
            request_gate: Arc::new(AtomicBool::new(true)),
            request_held: Arc::new(AtomicBool::new(false)),
            commands: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl InputEndpoint for QueueGatedEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        self.inner.fault_tolerance()
    }
}

impl TransportInputEndpoint for QueueGatedEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        schema: Relation,
        resume_info: Option<serde_json::Value>,
    ) -> anyhow::Result<Box<dyn InputReader>> {
        let inner: Arc<dyn InputReader> =
            Arc::from(self.inner.open(consumer, parser, schema, resume_info)?);
        let (sender, receiver) = mpsc::channel::<InputReaderCommand>();
        let closed = Arc::new(AtomicBool::new(false));
        thread::spawn({
            let inner = inner.clone();
            let gate = self.gate.clone();
            let closed = closed.clone();
            move || {
                for command in receiver {
                    if matches!(command, InputReaderCommand::Queue { .. }) {
                        while !gate.load(Ordering::Acquire) {
                            sleep(Duration::from_millis(1));
                        }
                    }
                    let disconnect = matches!(command, InputReaderCommand::Disconnect);
                    inner.request(command);
                    if disconnect {
                        break;
                    }
                }
                closed.store(true, Ordering::Release);
            }
        });
        Ok(Box::new(QueueGatedReader {
            inner,
            sender: Mutex::new(sender),
            closed,
            request_gate: self.request_gate.clone(),
            request_held: self.request_held.clone(),
            commands: self.commands.clone(),
        }))
    }
}

struct QueueGatedReader {
    inner: Arc<dyn InputReader>,
    sender: Mutex<mpsc::Sender<InputReaderCommand>>,
    closed: Arc<AtomicBool>,
    request_gate: Arc<AtomicBool>,
    request_held: Arc<AtomicBool>,
    commands: Arc<Mutex<Vec<&'static str>>>,
}

impl InputReader for QueueGatedReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        if matches!(command, InputReaderCommand::Queue { .. }) {
            while !self.request_gate.load(Ordering::Acquire) {
                self.request_held.store(true, Ordering::Release);
                sleep(Duration::from_millis(1));
            }
        }
        self.commands.lock().unwrap().push(match command {
            InputReaderCommand::Replay { .. } => "Replay",
            InputReaderCommand::Extend => "Extend",
            InputReaderCommand::Pause => "Pause",
            InputReaderCommand::Queue { .. } => "Queue",
            InputReaderCommand::Disconnect => "Disconnect",
        });
        let _ = self.sender.lock().unwrap().send(command);
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn take_completion(&self) -> Option<futures::future::BoxFuture<'static, ()>> {
        self.inner.take_completion()
    }
}

/// The controller opens an endpoint from resume info that requires features
/// only if the endpoint knows all of them, and then without the list of
/// features.  Otherwise, it fails without opening the endpoint, for example
/// when a newer version wrote the checkpoint.
#[engine_test]
pub fn resume_info_requires_known_features(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "inputs": {}
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    for (name, features, known) in [
        ("knows_all", &["a", "b"][..], true),
        ("knows_one", &["a"][..], false),
    ] {
        let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_input1",
            "transport": { "name": "file_input", "config": { "path": "unused" } },
            "format": { "name": "csv" }
        }))
        .unwrap();
        let mut seek = json!({"cursor": 3});
        require_resume_features(&mut seek, &["a", "b"]);
        let opened_with = Arc::new(Mutex::new(None));
        let result = controller.inner.add_input_endpoint(
            name,
            endpoint_config,
            Some(Box::new(ResumeFeaturesEndpoint {
                features,
                opened_with: opened_with.clone(),
                replayed: Default::default(),
            })),
            Some((seek, Default::default())),
        );
        if known {
            result.unwrap();
            wait(
                || opened_with.lock().unwrap().is_some(),
                default_timeout_ms(),
            )
            .unwrap();
            assert_eq!(
                *opened_with.lock().unwrap(),
                Some(Some(json!({"cursor": 3})))
            );
        } else {
            let error = result.expect_err("an unknown required feature must be rejected");
            assert!(error.to_string().contains("'b'"), "{error}");
            assert!(!error.to_string().contains("'a'"), "{error}");
            assert!(
                opened_with.lock().unwrap().is_none(),
                "the rejected endpoint was opened"
            );
            assert!(controller.input_endpoint_id_by_name(name).is_err());
        }
    }

    // An integrated endpoint is checked after it is created, before it is
    // opened.  Creating one does not connect or start work, so a rejected one
    // leaves nothing behind.
    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {
            "name": "delta_table_input",
            "config": { "uri": "file:///nonexistent", "mode": "snapshot" }
        }
    }))
    .unwrap();
    let mut seek = json!({"version": 3, "snapshot_timestamp": null, "eoi": false});
    require_resume_features(&mut seek, &["x"]);
    let error = controller
        .inner
        .add_input_endpoint(
            "integrated",
            endpoint_config,
            None,
            Some((seek, Default::default())),
        )
        .expect_err("an unknown required feature must be rejected");
    assert!(error.to_string().contains("'x'"), "{error}");
    assert!(controller.input_endpoint_id_by_name("integrated").is_err());

    controller.stop().unwrap();
}

/// Replay of a journaled step whose resume info requires a feature that the
/// endpoint does not know fails with an error that names the feature, and the
/// endpoint does not replay the step.  If the endpoint knows every feature, it
/// replays the step without the list of features.
#[engine_test]
pub fn replay_requires_known_features(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "inputs": {}
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    for (name, features, known) in [
        ("knows_all", &["a", "b"][..], true),
        ("knows_one", &["a"][..], false),
    ] {
        let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_input1",
            "transport": { "name": "file_input", "config": { "path": "unused" } },
            "format": { "name": "csv" }
        }))
        .unwrap();
        let opened_with = Arc::new(Mutex::new(None));
        let replayed = Arc::new(Mutex::new(Vec::new()));
        let endpoint_id = controller
            .inner
            .add_input_endpoint(
                name,
                endpoint_config,
                Some(Box::new(ResumeFeaturesEndpoint {
                    features,
                    opened_with: opened_with.clone(),
                    replayed: replayed.clone(),
                })),
                None,
            )
            .unwrap();
        wait(
            || {
                controller.status().input_status()[&endpoint_id]
                    .reader
                    .is_some()
            },
            default_timeout_ms(),
        )
        .unwrap();

        let mut metadata = json!({"cursor": 3});
        require_resume_features(&mut metadata, &["a", "b"]);
        let step = StepMetadata {
            step: 0,
            transaction_id: 0,
            remove_inputs: HashSet::new(),
            add_inputs: HashMap::new(),
            changed_inputs: HashMap::new(),
            input_logs: HashMap::from([(
                name.to_string(),
                InputLog {
                    data: rmpv::Value::Nil,
                    metadata,
                    checksums: InputChecksums {
                        num_records: 0,
                        hash: 0,
                    },
                },
            )]),
            changed_outputs: HashMap::new(),
        };
        let result = FtState::replay_step(0, &step, &controller.inner);
        if known {
            result.unwrap();
            assert_eq!(*replayed.lock().unwrap(), [json!({"cursor": 3})]);
        } else {
            let error = result.expect_err("an unknown required feature must be rejected");
            assert!(error.to_string().contains("'b'"), "{error}");
            assert!(!error.to_string().contains("'a'"), "{error}");
            assert!(replayed.lock().unwrap().is_empty());
        }
    }

    controller.stop().unwrap();
}

/// A connector rejected by the fault-tolerance check must never be opened.
///
/// Opening a connector can connect to external systems, start threads, and
/// report end of input, so the check must come before `open`, not after it.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn fault_tolerance_mismatch_does_not_open_the_endpoint(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);

    let opened = Arc::new(AtomicBool::new(false));
    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": { "name": "file_input", "config": { "path": "unused" } },
        "format": { "name": "csv" }
    }))
    .unwrap();

    let error = controller
        .add_input_endpoint(
            "weak_ft",
            endpoint_config,
            Box::new(OpenRecordingEndpoint {
                opened: opened.clone(),
            }),
            None,
        )
        .expect_err(
            "a connector without fault tolerance must be rejected by an exactly-once pipeline",
        );
    assert!(error.to_string().contains("fault tolerance"), "{error}");
    assert!(
        !opened.load(Ordering::Acquire),
        "the rejected endpoint was opened"
    );
    assert!(controller.status().input_status().is_empty());

    controller.stop().unwrap();
}

/// An input endpoint whose `open()` blocks until the test releases it.
struct GatedOpenEndpoint {
    entered: mpsc::Sender<()>,
    release: Mutex<mpsc::Receiver<()>>,
    inner: TransactionalInputEndpoint,
}

impl InputEndpoint for GatedOpenEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        None
    }
}

impl TransportInputEndpoint for GatedOpenEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        schema: Relation,
        resume_info: Option<serde_json::Value>,
    ) -> anyhow::Result<Box<dyn InputReader>> {
        self.entered.send(()).unwrap();
        self.release.lock().unwrap().recv().unwrap();
        self.inner.open(consumer, parser, schema, resume_info)
    }
}

/// A step that starts while a new endpoint is still in `open()` must not wait
/// for that endpoint.
///
/// The endpoint is visible to the circuit thread before it has a reader, and an
/// endpoint without a reader never gets `queue()`, so it can never report
/// progress.  Waiting for it stalls the pipeline forever.  Once `open()`
/// returns, later steps must consume the endpoint's input.
#[engine_test]
pub fn step_does_not_wait_for_endpoint_without_reader(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": { "name": "file_input", "config": { "path": "unused" } },
        "format": { "name": "csv" }
    }))
    .unwrap();
    let endpoint = TransactionalInputEndpoint::new();
    let adder = {
        let controller = controller.clone();
        let endpoint = endpoint.clone();
        thread::spawn(move || {
            controller.add_input_endpoint(
                "gated",
                endpoint_config,
                Box::new(GatedOpenEndpoint {
                    entered: entered_tx,
                    release: Mutex::new(release_rx),
                    inner: endpoint,
                }),
                None,
            )
        })
    };

    // The endpoint is now visible, without a reader.
    entered_rx.recv().unwrap();
    let steps = controller.status().global_metrics.total_completed_steps();
    controller.request_step();
    let progressed = wait(
        || controller.status().global_metrics.total_completed_steps() > steps,
        10_000,
    )
    .is_ok();

    release_tx.send(()).unwrap();
    adder.join().unwrap().unwrap();
    endpoint.push("1,true,,foo\n");
    let consumed = wait(
        || controller.status().num_total_processed_records() == 1,
        10_000,
    )
    .is_ok();
    controller.stop().unwrap();
    assert!(progressed, "step waited for an endpoint that had no reader");
    assert!(
        consumed,
        "input pushed after open() returned was never processed"
    );
}

/// Stopping the pipeline while a new input endpoint is in `open()` must make
/// adding the endpoint fail, not panic.
///
/// `stop` removes every input endpoint, including one that is registered but
/// whose reader is not set yet.
#[engine_test]
pub fn stop_during_input_endpoint_open(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": { "name": "file_input", "config": { "path": "unused" } },
        "format": { "name": "csv" }
    }))
    .unwrap();
    let adder = {
        let controller = controller.clone();
        thread::spawn(move || {
            controller.add_input_endpoint(
                "gated",
                endpoint_config,
                Box::new(GatedOpenEndpoint {
                    entered: entered_tx,
                    release: Mutex::new(release_rx),
                    inner: TransactionalInputEndpoint::new(),
                }),
                None,
            )
        })
    };

    // Stop while the endpoint is registered without a reader.
    entered_rx.recv().unwrap();
    controller.initiate_stop();
    release_tx.send(()).unwrap();
    let result = adder.join();
    controller.stop().unwrap();
    assert!(
        result.is_ok(),
        "adding an input endpoint panicked when the pipeline stopped during open()"
    );
    assert!(
        result.unwrap().is_err(),
        "adding an input endpoint succeeded although the pipeline stopped"
    );
}

/// Adding an input endpoint after the pipeline stopped must fail and leave no
/// endpoint behind.
///
/// `stop` clears the inputs only once, so an endpoint added after it would
/// keep a live reader on a terminated controller.
#[engine_test]
pub fn add_input_endpoint_after_stop(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    controller.initiate_stop();

    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": { "name": "file_input", "config": { "path": "unused" } },
        "format": { "name": "csv" }
    }))
    .unwrap();
    let result = controller.add_input_endpoint(
        "late",
        endpoint_config,
        Box::new(TransactionalInputEndpoint::new()),
        None,
    );
    // Check before `Controller::stop`, which clears the inputs again.
    let num_inputs = controller.status().input_status().len();
    controller.stop().unwrap();
    assert!(
        result.is_err(),
        "adding an input endpoint succeeded although the pipeline stopped"
    );
    assert_eq!(
        num_inputs, 0,
        "a stopped pipeline kept a new input endpoint"
    );
}

/// A commit that takes several steps must finish even if a client starts a
/// new API transaction while it runs.
///
/// The API accepts `start_transaction` during a commit.  The commit only
/// advances when the circuit thread steps, and nothing else asks it to step
/// while no input is buffered, so the commit must keep asking for steps of
/// its own whether or not a new transaction is open.
#[engine_test(requires(ChunkedCommit))]
pub fn api_transaction_started_during_commit_does_not_stall_it(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "min_batch_size_records": 0,
        "max_buffering_delay_usecs": 0,
        "clock_resolution_usecs": null,
        // A commit processes one chunk of this many records per step.
        "dev_tweaks": { "splitter_chunk_size_records": 1 },
    }))
    .unwrap();
    let circuit = TestCircuit::Aggregate {
        relation: relation(),
        n_keys: 16,
    };
    let controller = engine
        .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    controller.start();

    let feeder = TransactionalInputEndpoint::new();
    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": { "name": "file_input", "config": { "path": "unused" } },
        "format": { "name": "csv" }
    }))
    .unwrap();
    controller
        .add_input_endpoint("feeder", endpoint_config, Box::new(feeder.clone()), None)
        .unwrap();

    // Each wait below is for a few steps of a small circuit.
    const TIMEOUT_MS: u64 = 20_000;

    // Transaction X ingests more records than fit in one chunk, so its commit
    // takes more than one step.
    const RECORDS: usize = 100;
    controller.start_transaction().unwrap();
    feeder.push(
        &(0..RECORDS)
            .map(|id| format!("{id},true,{id},record-{id}\n"))
            .collect::<String>(),
    );
    wait(
        || controller.status().num_total_circuit_input_records() >= RECORDS as u64,
        TIMEOUT_MS,
    )
    .expect("transaction X never ingested its records");

    // Client Y starts transaction Y right after the first step of X's commit.
    let (sender, receiver) = std::sync::mpsc::channel();
    *controller.inner.commit_step_hook.lock().unwrap() = Some(Box::new(move |inner| {
        sender
            .send(
                inner
                    .start_transaction_from_api()
                    .map_err(|e| e.to_string()),
            )
            .unwrap();
    }));
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    receiver
        .recv_timeout(Duration::from_millis(TIMEOUT_MS))
        .expect("X's commit finished in one step, so the test cannot start Y during it")
        .expect("the API refused to start Y during X's commit");

    // Y sends no input, so only X's commit can make the circuit thread step.
    let x_committed = wait(
        || !controller.inner.get_transaction_state().is_committing(),
        TIMEOUT_MS,
    );

    // Commit Y, so that the pipeline stops cleanly whatever happened to X.
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    wait(
        || controller.inner.get_transaction_state() == TransactionState::None,
        TIMEOUT_MS,
    )
    .expect("transaction Y never committed");
    controller.stop().unwrap();

    x_committed.expect("X's commit stalled after Y started");
}

/// Starts a controller for an API transaction test, with input endpoint
/// "feeder" that hands the circuit at most 10 records per step.  If
/// `multi_step_commit` is true, each commit of more than one record takes
/// more than one step.
///
/// Input never triggers a step on its own, because it never reaches
/// `min_batch_size_records` and the buffering delay is an hour.  The clock
/// ticks once an hour, so it does not trigger steps either.  Only a commit or
/// [Controller::request_step] does.
///
/// Returns the controller, the endpoint, and the controller's transaction
/// count after the step that the controller takes when it starts.
fn start_api_transaction_test(
    engine: &dyn PipelineTestEngine,
    multi_step_commit: bool,
) -> (Controller, TransactionalInputEndpoint, u64) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "min_batch_size_records": 1_000_000_000,
        "max_buffering_delay_usecs": 3_600_000_000u64,
        "clock_resolution_usecs": 3_600_000_000u64,
        // A commit processes one chunk of this many records per step.
        "dev_tweaks": { "splitter_chunk_size_records": 1 },
    }))
    .unwrap();
    let circuit = if multi_step_commit {
        TestCircuit::Aggregate {
            relation: relation(),
            n_keys: 16,
        }
    } else {
        TestCircuit::identity(relation())
    };
    let controller = engine
        .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    controller.start();

    let feeder = TransactionalInputEndpoint::new();
    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": { "name": "file_input", "config": { "path": "unused" } },
        "format": { "name": "csv" },
        "max_batch_size": 10,
    }))
    .unwrap();
    controller
        .add_input_endpoint("feeder", endpoint_config, Box::new(feeder.clone()), None)
        .unwrap();

    wait(
        || controller.status().global_metrics.total_completed_steps() >= 1,
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the controller's first step never ran");
    let transactions = controller.inner.get_transaction_number();

    (controller, feeder, transactions)
}

/// Each wait in the API transaction tests is for a few steps of a small
/// circuit.
const API_TRANSACTION_TIMEOUT_MS: u64 = 20_000;

/// Pushes records `ids` to `feeder`.
fn push_records(feeder: &TransactionalInputEndpoint, ids: Range<usize>) {
    feeder.push(
        &ids.map(|id| format!("{id},true,{id},record-{id}\n"))
            .collect::<String>(),
    );
}

/// Waits until `controller` has committed `records` records and has no
/// transaction, then returns how many transactions it ran after `before`.
fn transactions_to_commit(controller: &Controller, records: u64, before: u64) -> u64 {
    wait(
        || {
            controller.status().num_total_processed_records() >= records
                && controller.inner.get_transaction_state() == TransactionState::None
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .unwrap_or_else(|()| {
        panic!(
            "only {} of {records} records were committed",
            controller.status().num_total_processed_records()
        )
    });
    controller.inner.get_transaction_number() - before
}

/// An API transaction committed before any step started it keeps the records
/// queued for it, in one transaction.
#[engine_test]
pub fn api_transaction_committed_before_it_starts(engine: &dyn PipelineTestEngine) {
    let (controller, feeder, before) = start_api_transaction_test(engine, false);

    // No step runs between the start and the commit.
    controller.start_transaction().unwrap();
    push_records(&feeder, 0..100);
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();

    assert_eq!(transactions_to_commit(&controller, 100, before), 1);
    controller.stop().unwrap();
}

/// An API transaction's commit includes every record queued before the
/// commit request, even more than one step takes from an endpoint.
#[engine_test]
pub fn api_transaction_commit_includes_queued_records(engine: &dyn PipelineTestEngine) {
    let (controller, feeder, before) = start_api_transaction_test(engine, false);

    controller.start_transaction().unwrap();
    controller.request_step();
    wait(
        || controller.inner.get_transaction_state().is_started(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction never started");

    // The step trigger ignores this input, so it is all still queued when the
    // commit request arrives.
    push_records(&feeder, 0..100);
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();

    assert_eq!(transactions_to_commit(&controller, 100, before), 1);
    controller.stop().unwrap();
}

/// An API commit on a paused pipeline includes the records that a connector
/// queued before the commit request.  A paused step does not poll the
/// connector, so the commit must make the pipeline poll it.
#[engine_test]
pub fn paused_api_transaction_commit_includes_queued_records(engine: &dyn PipelineTestEngine) {
    let (controller, feeder, before) = start_api_transaction_test(engine, false);

    controller.start_transaction().unwrap();
    push_records(&feeder, 0..100);
    controller.pause();
    wait(
        || controller.status().global_metrics.reported_state() == super::PipelineState::Paused,
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the circuit thread never reported the pause");
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();

    assert_eq!(transactions_to_commit(&controller, 100, before), 1);
    assert_eq!(
        controller.status().global_metrics.reported_state(),
        super::PipelineState::Paused
    );
    controller.stop().unwrap();
}

/// Waits until `controller` has run a transaction after `before` and has no
/// transaction open, that is, until a commit that the test requested is done.
fn wait_for_commit(controller: &Controller, before: u64) {
    wait(
        || {
            controller.inner.get_transaction_number() > before
                && controller.inner.get_transaction_state() == TransactionState::None
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the commit never finished");
}

/// A connector that commits its own part of an API transaction holds back the
/// input that it queued after that.  The API commit must not wait for that
/// input.  (The input goes into the next step's transaction.)
#[engine_test]
pub fn api_transaction_commit_does_not_wait_for_held_back_input(engine: &dyn PipelineTestEngine) {
    let (controller, feeder, before) = start_api_transaction_test(engine, false);

    // The connector joins the transaction, sends 5 records, commits its part,
    // and then queues 95 records for later.
    controller.start_transaction().unwrap();
    feeder.start_transaction("t");
    push_records(&feeder, 0..5);
    feeder.commit_transaction();
    push_records(&feeder, 5..100);
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();

    wait_for_commit(&controller, before);
    controller.stop().unwrap();
}

/// An API commit must not wait for input that a client keeps sending after
/// the commit request.
#[engine_test]
pub fn api_transaction_commit_is_not_starved_by_later_input(engine: &dyn PipelineTestEngine) {
    let (controller, feeder, before) = start_api_transaction_test(engine, false);
    controller.start_transaction().unwrap();
    controller.request_step();
    wait(
        || controller.inner.get_transaction_state().is_started(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction never started");

    // A client sends 100 records every millisecond, faster than the commit
    // takes them (10 records per step).
    let stop = Arc::new(AtomicBool::new(false));
    let sender = {
        let feeder = feeder.clone();
        let stop = stop.clone();
        std::thread::spawn(move || {
            let mut id = 0;
            while !stop.load(Ordering::Acquire) {
                push_records(&feeder, id..id + 100);
                id += 100;
                std::thread::sleep(Duration::from_millis(1));
            }
        })
    };
    wait(
        || controller.status().num_buffered_input_records() >= 1000,
        API_TRANSACTION_TIMEOUT_MS,
    )
    .unwrap();

    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    wait_for_commit(&controller, before);
    stop.store(true, Ordering::Release);
    sender.join().unwrap();
    controller.stop().unwrap();
}

/// An API commit must not wait for input queued in an endpoint that is
/// removed before it feeds that input.
#[engine_test]
pub fn api_transaction_commit_does_not_wait_for_removed_endpoint(engine: &dyn PipelineTestEngine) {
    let (controller, feeder, before) = start_api_transaction_test(engine, false);
    controller.start_transaction().unwrap();
    controller.request_step();
    wait(
        || controller.inner.get_transaction_state().is_started(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction never started");
    push_records(&feeder, 0..100);

    // The first step after the commit request removes the endpoint before it
    // feeds anything.
    let inner = controller.inner.clone();
    let endpoint_id = inner.input_endpoint_id_by_name("feeder").unwrap();
    *controller.inner.input_step_hook.lock().unwrap() = Some(Box::new(move |_| {
        inner.disconnect_input(&endpoint_id);
    }));
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();

    wait_for_commit(&controller, before);
    controller.stop().unwrap();
}

/// A retry of an API commit must not add the input that arrived after the
/// first request to the commit.
#[engine_test]
pub fn retried_api_commit_keeps_its_input(engine: &dyn PipelineTestEngine) {
    let (controller, feeder, before) = start_api_transaction_test(engine, false);
    let tid = controller.start_transaction().unwrap().transaction_id;
    controller.request_step();
    wait(
        || controller.inner.get_transaction_state().is_started(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction never started");
    push_records(&feeder, 0..100);

    // The first step after the commit request waits, so the commit cannot
    // take its input before the retry.
    let (entered_sender, entered) = std::sync::mpsc::channel();
    let (release, release_receiver) = std::sync::mpsc::channel::<()>();
    *controller.inner.input_step_hook.lock().unwrap() = Some(Box::new(move |_| {
        entered_sender.send(()).unwrap();
        let _ = release_receiver.recv();
    }));
    controller
        .start_commit_transaction(TransactionToCommit::Id(tid))
        .unwrap();
    entered
        .recv_timeout(Duration::from_millis(API_TRANSACTION_TIMEOUT_MS))
        .expect("no step ran after the commit request");

    let commit_target = || {
        controller
            .inner
            .transaction_info
            .lock()
            .unwrap()
            .commit_target
            .clone()
            .expect("the commit has no target")
    };
    let target = commit_target();
    push_records(&feeder, 100..200);
    controller
        .start_commit_transaction(TransactionToCommit::Id(tid))
        .unwrap();
    let retried = commit_target();
    assert_eq!(retried.records, target.records);
    assert_eq!(retried.polls_begun, target.polls_begun);

    drop(release);
    wait_for_commit(&controller, before);
    controller.stop().unwrap();
}

/// In a multihost pipeline, the coordinator commits an API transaction with a
/// step that feeds no input.  A host must finish the commit in that step even
/// if the transaction was committed before any step started it, so that every
/// host reports the same transaction status.
#[engine_test]
pub fn multihost_api_transaction_committed_before_it_starts(engine: &dyn PipelineTestEngine) {
    use feldera_types::coordination::{StepAction, StepInputs, StepRequest};

    init_test_logger();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "clock_resolution_usecs": null,
        "multihost": { "hosts": 1 },
    }))
    .unwrap();
    let controller = engine
        .controller(
            &TestCircuit::identity(relation()),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    let feeder = TransactionalInputEndpoint::new();
    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": { "name": "file_input", "config": { "path": "unused" } },
        "format": { "name": "csv" },
    }))
    .unwrap();
    controller
        .add_input_endpoint("feeder", endpoint_config, Box::new(feeder.clone()), None)
        .unwrap();

    // The coordinator has not asked for a step, so none runs.
    controller.start_transaction().unwrap();
    push_records(&feeder, 0..100);
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();

    let step = controller.step_watcher().borrow().step;
    controller.set_coordination_request(StepRequest::new(step, StepAction::Step, StepInputs::None));
    wait(
        || controller.step_watcher().borrow().step > step,
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the coordinator's step never ran");

    assert_eq!(
        controller.inner.get_transaction_state(),
        TransactionState::None
    );
    assert_eq!(controller.status().num_buffered_input_records(), 100);
    controller.stop().unwrap();
}

/// In a multihost pipeline, the step status reports the number of the latest
/// step request that the circuit thread saw, whether or not it started a step.
/// The coordinator relies on this to tell when a host saw a cancellation.
#[engine_test]
pub fn multihost_step_status_reports_request_seq(engine: &dyn PipelineTestEngine) {
    use feldera_types::coordination::{StepAction, StepInputs, StepRequest};

    init_test_logger();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "clock_resolution_usecs": null,
        "multihost": { "hosts": 1 },
    }))
    .unwrap();
    let controller = engine
        .controller(
            &TestCircuit::identity(relation()),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    let watcher = controller.step_watcher();
    let status = || *watcher.borrow();
    let wait_for = |what: &str, condition: &dyn Fn() -> bool| {
        wait(condition, 10_000)
            .unwrap_or_else(|_| panic!("{what}; last step status: {:?}", status()));
    };

    // No numbered request yet.
    assert_eq!(status().request_seq, None);
    let step = status().step;

    // The host reports a numbered `Idle` request and starts no step.
    controller.set_coordination_request(StepRequest::new_idle(step).with_seq(1));
    wait_for("seq 1 never reported", &|| status().request_seq == Some(1));
    assert_eq!((status().step, status().action), (step, StepAction::Idle));

    // The host reports a `Trigger` request even without a reason to step, and
    // can still start the step from it later.
    controller.set_coordination_request(
        StepRequest::new(step, StepAction::Trigger, StepInputs::All).with_seq(2),
    );
    wait_for("seq 2 never reported", &|| status().request_seq == Some(2));
    assert_eq!((status().step, status().action), (step, StepAction::Idle));
    controller.request_step();
    wait_for("the triggered step never ran", &|| {
        status().step > step && status().action == StepAction::Idle
    });
    assert_eq!(status().request_seq, Some(2));

    // After a `Step` request, the host reports its number with the step.
    let step = status().step;
    controller.set_coordination_request(
        StepRequest::new(step, StepAction::Step, StepInputs::None).with_seq(3),
    );
    wait_for("the requested step never ran", &|| {
        status().step > step && status().action == StepAction::Idle
    });
    assert_eq!(status().request_seq, Some(3));

    // An `Idle` request for an older step starts no step.
    let after = status().step;
    controller.set_coordination_request(StepRequest::new_idle(step).with_seq(4));
    wait_for("seq 4 never reported", &|| status().request_seq == Some(4));
    assert_eq!((status().step, status().action), (after, StepAction::Idle));

    controller.stop().unwrap();
}

/// A numbered step request that does not follow the previous one is logged.
#[test]
fn unexpected_step_request_seq() {
    use super::unexpected_step_request_seq as check;
    use feldera_types::coordination::{StepAction, StepInputs, StepRequest};

    let idle = |seq| StepRequest::new_idle(5).with_seq(seq);
    let step = |seq| StepRequest::new(5, StepAction::Step, StepInputs::None).with_seq(seq);

    // Nothing to compare with.
    assert_eq!(check(None, &idle(1)), None);
    assert_eq!(check(Some(&StepRequest::new_idle(5)), &idle(1)), None);

    // A larger number, or a retry of the same request.
    assert_eq!(check(Some(&idle(1)), &idle(2)), None);
    assert_eq!(check(Some(&idle(2)), &idle(2)), None);

    // A smaller number, or the same number on another request.
    assert!(check(Some(&idle(2)), &idle(1)).is_some());
    assert!(check(Some(&idle(2)), &step(2)).is_some());
}

/// An API transaction that is started and committed while another
/// transaction commits keeps the records queued for it, in one transaction.
#[engine_test(requires(ChunkedCommit))]
pub fn api_transaction_committed_during_another_commit(engine: &dyn PipelineTestEngine) {
    let (controller, feeder, before) = start_api_transaction_test(engine, true);

    // Transaction X has more records than fit in one chunk, so its commit
    // takes more than one step.
    controller.start_transaction().unwrap();
    controller.request_step();
    wait(
        || controller.inner.get_transaction_state().is_started(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("transaction X never started");
    push_records(&feeder, 0..100);

    // Right after the first step of X's commit, a client starts transaction
    // Y, sends it records, and commits it.
    let (sender, receiver) = std::sync::mpsc::channel();
    let y_feeder = feeder.clone();
    *controller.inner.commit_step_hook.lock().unwrap() = Some(Box::new(move |inner| {
        let result = inner.start_transaction_from_api().and_then(|_| {
            push_records(&y_feeder, 100..200);
            inner.start_commit_transaction_from_api(TransactionToCommit::Open)
        });
        sender.send(result.is_ok()).unwrap();
    }));
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    assert!(
        receiver
            .recv_timeout(Duration::from_millis(API_TRANSACTION_TIMEOUT_MS))
            .expect("X's commit finished in one step, so the test cannot run Y during it"),
        "the API refused to start Y during X's commit"
    );

    assert_eq!(transactions_to_commit(&controller, 200, before), 2);
    controller.stop().unwrap();
}

/// An input endpoint that answers each `Queue` command at once, with no input,
/// except the one after [DeferredQueueEndpoint::arm], which it answers only
/// when the test calls [DeferredQueueEndpoint::release].
///
/// The controller polls endpoints in order of their ids, so an armed endpoint
/// added after another one holds the circuit thread inside a step after the
/// step has polled the other endpoint and before it decides whether the
/// transaction starts or commits.
#[derive(Clone)]
struct DeferredQueueEndpoint {
    /// The consumer that the controller opened the endpoint with.
    consumer: Arc<Mutex<Option<Box<dyn InputConsumer>>>>,

    /// Told when the armed `Queue` command arrives.
    armed: Arc<Mutex<Option<mpsc::Sender<()>>>>,
}

impl DeferredQueueEndpoint {
    fn new() -> Self {
        Self {
            consumer: Arc::new(Mutex::new(None)),
            armed: Arc::new(Mutex::new(None)),
        }
    }

    /// Defers the answer to the next `Queue` command.  Returns a receiver
    /// that gets a message when that command arrives.
    fn arm(&self) -> mpsc::Receiver<()> {
        let (sender, receiver) = mpsc::channel();
        *self.armed.lock().unwrap() = Some(sender);
        receiver
    }

    /// Answers the deferred `Queue` command, with no input.
    fn release(&self) {
        self.consumer.lock().unwrap().as_ref().unwrap().extended(
            BufferSize::empty(),
            None,
            Vec::new(),
        );
    }
}

impl InputEndpoint for DeferredQueueEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        None
    }
}

impl TransportInputEndpoint for DeferredQueueEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        _parser: Box<dyn Parser>,
        _schema: Relation,
        _resume_info: Option<serde_json::Value>,
    ) -> anyhow::Result<Box<dyn InputReader>> {
        *self.consumer.lock().unwrap() = Some(consumer);
        Ok(Box::new(self.clone()))
    }
}

impl InputReader for DeferredQueueEndpoint {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        if let InputReaderCommand::Queue { .. } = command {
            match self.armed.lock().unwrap().take() {
                Some(polled) => polled.send(()).unwrap(),
                None => self.release(),
            }
        }
    }

    fn is_closed(&self) -> bool {
        false
    }
}

/// Adds a [DeferredQueueEndpoint] named "gate" to `controller`, after the
/// endpoints that it already has.
fn add_gate(controller: &Controller) -> DeferredQueueEndpoint {
    let gate = DeferredQueueEndpoint::new();
    let config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": { "name": "file_input", "config": { "path": "unused" } },
        "format": { "name": "csv" },
    }))
    .unwrap();
    controller
        .add_input_endpoint("gate", config, Box::new(gate.clone()), None)
        .unwrap();
    gate
}

/// Requests a step and returns once the step has polled every endpoint but
/// `gate`, which holds it until the test calls
/// [DeferredQueueEndpoint::release].
fn hold_next_step(controller: &Controller, gate: &DeferredQueueEndpoint) {
    let polled = gate.arm();
    controller.request_step();
    polled
        .recv_timeout(Duration::from_millis(API_TRANSACTION_TIMEOUT_MS))
        .expect("the step never polled the gate");
}

/// An API transaction's commit includes the records queued before the commit
/// request, even if the request arrives during a step that polled their
/// endpoint before they were queued.
#[engine_test]
pub fn api_transaction_commit_during_a_step_includes_queued_records(
    engine: &dyn PipelineTestEngine,
) {
    let (controller, feeder, before) = start_api_transaction_test(engine, false);
    let gate = add_gate(&controller);

    controller.start_transaction().unwrap();
    controller.request_step();
    wait(
        || controller.inner.get_transaction_state().is_started(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction never started");

    hold_next_step(&controller, &gate);
    push_records(&feeder, 0..100);
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    gate.release();

    assert_eq!(transactions_to_commit(&controller, 100, before), 1);
    controller.stop().unwrap();
}

/// Like [api_transaction_commit_during_a_step_includes_queued_records], for a
/// transaction that no step has started yet.
#[engine_test]
pub fn api_transaction_committed_before_it_starts_during_a_step(engine: &dyn PipelineTestEngine) {
    let (controller, feeder, before) = start_api_transaction_test(engine, false);
    let gate = add_gate(&controller);

    controller.start_transaction().unwrap();
    hold_next_step(&controller, &gate);
    push_records(&feeder, 0..100);
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    gate.release();

    assert_eq!(transactions_to_commit(&controller, 100, before), 1);
    controller.stop().unwrap();
}

/// Like [api_transaction_commit_during_a_step_includes_queued_records], for
/// records sent to an endpoint that the client created after the step began,
/// the way the first `/ingress` request for a table creates one.
#[engine_test]
pub fn api_transaction_commit_during_a_step_includes_records_of_a_new_endpoint(
    engine: &dyn PipelineTestEngine,
) {
    let (controller, _feeder, before) = start_api_transaction_test(engine, false);
    let gate = add_gate(&controller);

    controller.start_transaction().unwrap();
    controller.request_step();
    wait(
        || controller.inner.get_transaction_state().is_started(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction never started");

    hold_next_step(&controller, &gate);
    let late = TransactionalInputEndpoint::new();
    let config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": { "name": "file_input", "config": { "path": "unused" } },
        "format": { "name": "csv" },
        "max_batch_size": 10,
    }))
    .unwrap();
    controller
        .add_input_endpoint("late", config, Box::new(late.clone()), None)
        .unwrap();
    push_records(&late, 0..100);
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    gate.release();

    assert_eq!(transactions_to_commit(&controller, 100, before), 1);
    controller.stop().unwrap();
}

/// A step must replay even if an ad hoc INSERT whose input it consumed removed
/// its endpoint before the step was journaled.
///
/// The journal records, for each step, the input endpoints added and removed
/// since the previous step and the input each endpoint supplied.  Replay adds
/// and removes endpoints first, then feeds each endpoint its input, so a
/// record that removes an endpoint, or never adds it, cannot also feed it.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn adhoc_insert_removed_before_journaling_replays(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let circuit = identity(&[Some("output")]);
    let is_adhoc = |name: &str| name.starts_with("adhoc-ingress-");

    let controller = engine
        .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    controller.start();
    wait(|| !controller.is_replaying(), 10_000).unwrap();

    // Hold the journal write of the step that consumes the INSERT until the
    // INSERT has disconnected its endpoint.
    let held = Arc::new(AtomicBool::new(false));
    *controller.inner.journal_step_hook.lock().unwrap() = Some(Box::new({
        let held = held.clone();
        move |inner, names| {
            if !names.iter().any(|name| is_adhoc(name)) {
                return false;
            }
            let removed = wait(
                || {
                    inner
                        .status
                        .input_status()
                        .values()
                        .filter(|status| is_adhoc(&status.endpoint_name))
                        .all(|status| status.is_removal_requested())
                },
                10_000,
            );
            held.store(removed.is_ok(), Ordering::Release);
            true
        }
    }));
    query(
        &controller,
        "INSERT INTO test_input1 VALUES (1, true, 1, 'one')",
    )
    .unwrap();
    // The INSERT returns once its step has taken its input, which is before
    // the step is journaled.
    wait(|| held.load(Ordering::Acquire), 10_000)
        .expect("the INSERT did not disconnect its endpoint before its step was journaled");
    controller.stop().unwrap();

    // Restart from the journal.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &circuit,
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e.to_string())
            }),
        )
        .unwrap_or_else(|e| panic!("replay failed: {e}"));
    controller.start();
    let replayed = wait(
        || !controller.is_replaying() || !errors.lock().unwrap().is_empty(),
        10_000,
    );
    let errors = errors.lock().unwrap().clone();
    replayed.expect("replay never finished");
    assert!(errors.is_empty(), "replay failed: {errors:?}");

    // No step ran after the INSERT's step, so the journal never recorded
    // removing its endpoint.  Replay must remove it anyway, once it has fed
    // the endpoint its input.
    assert_eq!(adhoc_input_endpoints(&controller), Vec::<String>::new());
    assert_eq!(count_rows(&controller, "test_input1"), 1);
    controller.stop().unwrap();
}

/// An ad hoc INSERT whose endpoint is removed before the step collects its
/// input must still have that input journaled.
///
/// The INSERT's endpoint hands its rows to the circuit when the step asks it
/// for input, and the INSERT then removes the endpoint at once.  If the
/// removal comes before the step collects the endpoint's reply, the step
/// still processes the rows, so the journal must record them, or a restart
/// from the journal loses a row whose INSERT succeeded.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn adhoc_insert_removed_before_collection_replays(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);
    let config = controller.inner.status.pipeline_config.clone();
    let is_adhoc = |name: &str| name.starts_with("adhoc-ingress-");

    // Hold the step that asked the INSERT's endpoint for input until the
    // INSERT has disconnected the endpoint.
    let held = Arc::new(AtomicBool::new(false));
    *controller.inner.collect_input_hook.lock().unwrap() = Some(Box::new({
        let held = held.clone();
        move |inner, names| {
            if !names.iter().any(|name| is_adhoc(name)) {
                return false;
            }
            let removed = wait(
                || {
                    inner
                        .status
                        .input_status()
                        .values()
                        .filter(|status| is_adhoc(&status.endpoint_name))
                        .all(|status| status.is_removal_requested())
                },
                10_000,
            );
            held.store(removed.is_ok(), Ordering::Release);
            true
        }
    }));
    insert_row(&controller, 1).unwrap();
    wait(|| held.load(Ordering::Acquire), 10_000)
        .expect("the INSERT did not disconnect its endpoint before the step collected its input");
    let _ = wait(|| count_rows(&controller, "test_input1") >= 1, 10_000);
    assert_eq!(count_rows(&controller, "test_input1"), 1);
    controller.stop().unwrap();

    // Restart from the journal.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e.to_string())
            }),
        )
        .unwrap_or_else(|e| panic!("restart failed: {e}"));
    controller.start();
    let replayed = wait(
        || !controller.is_replaying() || !errors.lock().unwrap().is_empty(),
        10_000,
    );
    let errors = errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "replay failed: {errors:?}");
    replayed.expect("replay never finished");
    assert_eq!(
        count_rows(&controller, "test_input1"),
        1,
        "the restart lost the INSERT's row"
    );
    controller.stop().unwrap();
}

/// An ad hoc INSERT that returns just before a stop must still have its input
/// journaled.
///
/// The INSERT returns once the step has taken its rows, before the step
/// collects its endpoint's reply.  A stop in that window removes every input
/// endpoint, so the step must collect the reply anyway, or a restart from the
/// journal loses a row whose INSERT succeeded.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn adhoc_insert_before_stop_replays(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);
    let config = controller.inner.status.pipeline_config.clone();

    // Hold the step that asked the INSERT's endpoint for input until the stop
    // has removed the endpoints.
    let held = Arc::new(AtomicBool::new(false));
    *controller.inner.collect_input_hook.lock().unwrap() = Some(Box::new({
        let held = held.clone();
        move |inner, names| {
            if !takes_adhoc_rows(inner, names) {
                return false;
            }
            let stopped = wait(
                || {
                    inner.state() == super::PipelineState::Terminated
                        && inner.status.input_status().is_empty()
                },
                10_000,
            );
            held.store(stopped.is_ok(), Ordering::Release);
            true
        }
    }));
    insert_row(&controller, 1).unwrap();
    controller.stop().unwrap();
    assert!(
        held.load(Ordering::Acquire),
        "the stop did not come before the step collected the INSERT's input"
    );

    let controller = restart_from_journal(engine, &config);
    let _ = wait(|| count_rows(&controller, "test_input1") >= 1, 10_000);
    assert_eq!(
        count_rows(&controller, "test_input1"),
        1,
        "the restart lost the INSERT's row"
    );
    controller.stop().unwrap();
}

/// True if the step that polled the endpoints named `names` takes the rows of
/// an ad hoc INSERT.  The INSERT's endpoint exists before the INSERT queues its
/// rows, so a step can poll it and take nothing.
fn takes_adhoc_rows(inner: &ControllerInner, names: &[&str]) -> bool {
    names.iter().any(|name| name.starts_with("adhoc-ingress-"))
        && inner.status.input_status().values().any(|status| {
            status.endpoint_name.starts_with("adhoc-ingress-")
                && status
                    .progress
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|results| results.amt.records > 0)
        })
}

/// Restarts the pipeline with `config` from its journal, and waits until the
/// replay is complete.  Panics if the restart or the replay fails.
fn restart_from_journal(engine: &dyn PipelineTestEngine, config: &PipelineConfig) -> Controller {
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &identity(&[None]),
            config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e.to_string())
            }),
        )
        .unwrap_or_else(|e| panic!("restart failed: {e}"));
    controller.start();
    let replayed = wait(
        || !controller.is_replaying() || !errors.lock().unwrap().is_empty(),
        10_000,
    );
    let errors = errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "replay failed: {errors:?}");
    replayed.expect("replay never finished");
    controller
}

/// Adds a `file_input` endpoint named `name` that follows the file `file_name`
/// in `tempdir` and feeds `test_input1`, creating the file if necessary.
/// Returns the endpoint's ID and the file's path.
fn add_file_input(
    controller: &Controller,
    tempdir: &TempDir,
    name: &str,
    file_name: &str,
) -> (EndpointId, PathBuf) {
    let path = tempdir.path().join(file_name);
    File::options()
        .create(true)
        .append(true)
        .open(&path)
        .unwrap();
    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {"name": "file_input", "config": {"path": path, "follow": true}},
        "format": {"name": "csv"}
    }))
    .unwrap();
    let endpoint = input_transport_config_to_endpoint(
        &endpoint_config.connector_config.transport,
        name,
        tempdir.path(),
        None,
        &Arc::default(),
    )
    .unwrap()
    .unwrap();
    let id = controller
        .add_input_endpoint(name, endpoint_config, endpoint, None)
        .unwrap();
    (id, path)
}

/// An input reader that can hold back the `Queue` commands that the
/// controller sends to the reader that it wraps, and every command after one,
/// so that the reader answers a step only when the test says so.
struct HeldQueueReader {
    inner: Arc<dyn InputReader>,
    /// Hold back `Queue` commands.
    holding: AtomicBool,
    /// The commands held back, in order.
    held: Mutex<Vec<InputReaderCommand>>,
}

impl HeldQueueReader {
    /// Wraps the reader of input endpoint `endpoint_id`, at first without
    /// holding anything back.
    fn wrap(controller: &Controller, endpoint_id: EndpointId) -> Arc<Self> {
        let mut statuses = controller.status().inputs.write();
        let status = statuses.get_mut(&endpoint_id).unwrap();
        let reader = Arc::new(Self {
            inner: status.reader.clone().unwrap(),
            holding: AtomicBool::new(false),
            held: Mutex::new(Vec::new()),
        });
        status.reader = Some(reader.clone());
        reader
    }

    /// Sends the commands held back to the wrapped reader, in order.
    fn forward_held(&self) {
        let mut held = self.held.lock().unwrap();
        for command in held.drain(..) {
            self.inner.request(command);
        }
    }
}

impl InputReader for HeldQueueReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        let mut held = self.held.lock().unwrap();
        let queue = matches!(command, InputReaderCommand::Queue { .. });
        if (queue && self.holding.load(Ordering::Acquire)) || !held.is_empty() {
            held.push(command);
        } else {
            self.inner.request(command);
        }
    }

    fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }
}

/// An ad hoc INSERT whose step also waits for a slower input endpoint must
/// still have its input journaled if a stop comes first, and so must the
/// input that the slower endpoint reports after the stop.
///
/// The step collects the INSERT's reply and waits for the slower endpoint.  A
/// stop that ended the step there would leave the INSERT's rows out of the
/// journal.  The slower endpoint hands its records to the circuit before it
/// reports them, so the step must also wait for that report and journal it.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn adhoc_insert_with_slow_input_before_stop_replays(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);
    let config = controller.inner.status.pipeline_config.clone();
    let (slow_id, slow_path) = add_file_input(&controller, &tempdir, "slow", "slow.csv");
    let slow = HeldQueueReader::wrap(&controller, slow_id);

    // Let `slow` answer every step but the one that takes the INSERT's rows.
    let insert_step = Arc::new(AtomicBool::new(false));
    *controller.inner.collect_input_hook.lock().unwrap() = Some(Box::new({
        let slow = slow.clone();
        let insert_step = insert_step.clone();
        move |inner, names| {
            if takes_adhoc_rows(inner, names) {
                insert_step.store(true, Ordering::Release);
                true
            } else {
                slow.forward_held();
                false
            }
        }
    }));
    slow.holding.store(true, Ordering::Release);

    // Record the endpoints that the last journaled step logs.
    let journaled = Arc::new(Mutex::new(Vec::new()));
    *controller.inner.journal_step_hook.lock().unwrap() = Some(Box::new({
        let journaled = journaled.clone();
        move |_inner, names| {
            *journaled.lock().unwrap() = names.iter().map(|name| name.to_string()).collect();
            false
        }
    }));

    insert_row(&controller, 1).unwrap();
    wait(|| insert_step.load(Ordering::Acquire), 10_000).expect("no step took the INSERT's rows");

    // Give `slow` a record to report, and wait until the step has collected
    // the INSERT's reply, so that it waits for `slow` alone.
    writeln!(
        File::options().append(true).open(&slow_path).unwrap(),
        "2,true,,slow"
    )
    .unwrap();
    wait(
        || {
            let statuses = controller.status().input_status();
            statuses[&slow_id]
                .metrics
                .buffered_records
                .load(Ordering::Acquire)
                > 0
                && statuses.values().all(|status| {
                    !status.endpoint_name.starts_with("adhoc-ingress-")
                        || status.progress.lock().unwrap().is_none()
                })
        },
        10_000,
    )
    .expect("the step did not collect the INSERT's input");

    // `slow` answers only after the stop removed it.
    controller.initiate_stop();
    slow.forward_held();
    controller.stop().unwrap();
    let journaled = journaled.lock().unwrap().clone();
    assert!(
        journaled
            .iter()
            .any(|name| name.starts_with("adhoc-ingress-"))
            && journaled.iter().any(|name| name == "slow"),
        "the last step journaled only {journaled:?}"
    );

    let controller = restart_from_journal(engine, &config);
    let _ = wait(|| count_rows(&controller, "test_input1") >= 2, 10_000);
    assert_eq!(
        count_rows(&controller, "test_input1"),
        2,
        "the restart lost rows"
    );
    controller.stop().unwrap();
}

/// A stop must not keep a step from journaling the removal of an input
/// endpoint whose name a new endpoint took.
///
/// The circuit thread removes a disconnected endpoint between steps, and the
/// next step journals the removal.  If that step also logs the input of a new
/// endpoint with the same name, and a stop comes first, the journal must still
/// record the removal, or replay finds the name taken when it adds the new
/// endpoint.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn reused_input_name_before_stop_replays(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);
    let config = controller.inner.status.pipeline_config.clone();

    // Journal an endpoint named `source`, then remove it.
    let (old_id, _) = add_file_input(&controller, &tempdir, "source", "old.csv");
    // An endpoint that stays live up to the stop, which replay must keep.
    add_file_input(&controller, &tempdir, "other", "other.csv");
    let steps = controller.status().global_metrics.total_completed_steps();
    controller.request_step();
    wait(
        || controller.status().global_metrics.total_completed_steps() > steps,
        10_000,
    )
    .expect("no step journaled the first endpoint");
    controller.disconnect_input(&old_id);
    wait(
        || controller.input_endpoint_id_by_name("source").is_err(),
        10_000,
    )
    .expect("the first endpoint was never removed");

    // Hold the step that polls the new `source` until the stop has removed the
    // endpoints.
    let held = Arc::new(AtomicBool::new(false));
    *controller.inner.collect_input_hook.lock().unwrap() = Some(Box::new({
        let held = held.clone();
        move |inner, names| {
            if !names.contains(&"source") {
                return false;
            }
            held.store(true, Ordering::Release);
            wait(
                || {
                    inner.state() == super::PipelineState::Terminated
                        && inner.status.input_status().is_empty()
                },
                10_000,
            )
            .expect("the stop never came");
            true
        }
    }));
    add_file_input(&controller, &tempdir, "source", "new.csv");
    controller.request_step();
    wait(|| held.load(Ordering::Acquire), 10_000).expect("no step polled the new endpoint");
    controller.stop().unwrap();

    let controller = restart_from_journal(engine, &config);
    assert!(
        controller.input_endpoint_id_by_name("source").is_ok()
            && controller.input_endpoint_id_by_name("other").is_ok(),
        "replay removed the endpoint that was live at the stop"
    );
    controller.stop().unwrap();
}

/// A step that finds the pipeline terminated, but not by `stop`, must journal
/// its endpoint changes against the live endpoints.
///
/// Only `stop` moves the endpoints to the stopped list.  If the step used that
/// list whenever the pipeline is terminated, it would find it empty and record
/// the removal of every live endpoint.  Replay would then remove them, or fail
/// to feed the input that the same step logs for them.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn terminated_without_stop_keeps_endpoints(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);
    let config = controller.inner.status.pipeline_config.clone();

    // Journal an endpoint.
    add_file_input(&controller, &tempdir, "source", "source.csv");
    let steps = controller.status().global_metrics.total_completed_steps();
    controller.request_step();
    wait(
        || controller.status().global_metrics.total_completed_steps() > steps,
        10_000,
    )
    .expect("no step journaled the endpoint");

    // Terminate the pipeline, without a stop, during a later step.
    let held = Arc::new(AtomicBool::new(false));
    *controller.inner.collect_input_hook.lock().unwrap() = Some(Box::new({
        let held = held.clone();
        move |inner, names| {
            if !names.contains(&"source") {
                return false;
            }
            inner.set_terminated();
            held.store(true, Ordering::Release);
            true
        }
    }));
    controller.request_step();
    wait(|| held.load(Ordering::Acquire), 10_000).expect("no step polled the endpoint");
    controller.stop().unwrap();

    let controller = restart_from_journal(engine, &config);
    assert!(
        controller.input_endpoint_id_by_name("source").is_ok(),
        "replay removed the endpoint that was live when the pipeline terminated"
    );
    controller.stop().unwrap();
}

/// A stop must finish even if an input endpoint never answers the step in
/// progress.  The step gives up after `STOP_INPUT_TIMEOUT` and journals
/// nothing, and the pipeline can restart from its journal.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn silent_input_at_stop_times_out(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);
    let config = controller.inner.status.pipeline_config.clone();
    let (silent_id, _) = add_file_input(&controller, &tempdir, "silent", "silent.csv");
    let silent = HeldQueueReader::wrap(&controller, silent_id);
    silent.holding.store(true, Ordering::Release);

    // Wait for a step that `silent` does not answer.
    let polled = Arc::new(AtomicBool::new(false));
    *controller.inner.collect_input_hook.lock().unwrap() = Some(Box::new({
        let polled = polled.clone();
        move |_inner, names| {
            let silent = names.contains(&"silent");
            polled.store(silent, Ordering::Release);
            silent
        }
    }));
    controller.request_step();
    wait(|| polled.load(Ordering::Acquire), 10_000).expect("no step polled the endpoint");

    // Stop in a thread, so that a stop that never finishes fails the test.
    let start = std::time::Instant::now();
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || sender.send(controller.stop()).unwrap());
    receiver
        .recv_timeout(super::STOP_INPUT_TIMEOUT * 6)
        .expect("the stop never finished")
        .unwrap();
    assert!(
        start.elapsed() >= super::STOP_INPUT_TIMEOUT,
        "the step did not wait for the endpoint before it gave up"
    );
    // Let the file reader see its `Disconnect`, so that its thread ends.
    silent.forward_held();

    restart_from_journal(engine, &config).stop().unwrap();
}

/// An input endpoint disconnected after a step collected its input, but before
/// the step was journaled, must still exist when replay feeds it that input,
/// even though an earlier journal entry already added it.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn input_disconnected_before_journaling_replays(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);
    let config = controller.inner.status.pipeline_config.clone();

    // The first request's step journals the endpoint's addition.
    let name = "http";
    let endpoint = HttpInputEndpoint::new(HttpInputConfig { name: name.into() });
    let endpoint_id = controller
        .add_input_endpoint(
            name,
            http_input_config(name),
            Box::new(endpoint.clone()),
            None,
        )
        .unwrap();
    send_ingress(&endpoint, 0..2);
    wait_for_completion(&controller, &controller.completion_token(name).unwrap());

    // Hold the journal write of the step that consumes the second request's
    // last row until the endpoint is disconnected.
    let reached = Arc::new(AtomicBool::new(false));
    let released = Arc::new(AtomicBool::new(false));
    *controller.inner.journal_step_hook.lock().unwrap() = Some(Box::new({
        let reached = reached.clone();
        let released = released.clone();
        move |inner, names| {
            if !names.contains(&name) || inner.status.num_total_circuit_input_records() < 4 {
                return false;
            }
            reached.store(true, Ordering::Release);
            let _ = wait(|| released.load(Ordering::Acquire), 10_000);
            true
        }
    }));
    send_ingress(&endpoint, 2..4);
    wait(|| reached.load(Ordering::Acquire), 10_000)
        .expect("the second request's step was never journaled");
    controller.disconnect_input(&endpoint_id);
    released.store(true, Ordering::Release);
    wait(|| count_rows(&controller, "test_input1") == 4, 10_000)
        .expect("the second request's rows never arrived");
    controller.stop().unwrap();

    // Restart from the journal.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e.to_string())
            }),
        )
        .unwrap_or_else(|e| panic!("restart failed: {e}"));
    controller.start();
    let replayed = wait(
        || !controller.is_replaying() || !errors.lock().unwrap().is_empty(),
        10_000,
    );
    let errors = errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "replay failed: {errors:?}");
    replayed.expect("replay never finished");
    assert_eq!(count_rows(&controller, "test_input1"), 4);
    controller.stop().unwrap();
}

/// Input that an endpoint reports after it is disconnected, in reply to a
/// `Queue` sent before, must be journaled.
///
/// A transport that acts on its commands on a thread of its own answers the
/// step's `Queue` before it acts on the `Disconnect` that follows, so the step
/// must keep waiting for that answer, and the endpoint must still exist when
/// the step journals it.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn input_reported_after_disconnect_replays(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);
    let config = controller.inner.status.pipeline_config.clone();

    let name = "gated";
    let endpoint = QueueGatedEndpoint::new(name);
    let endpoint_id = controller
        .add_input_endpoint(
            name,
            http_input_config(name),
            Box::new(endpoint.clone()),
            None,
        )
        .unwrap();

    // Note when a step has asked the endpoint for input.
    let asked = Arc::new(AtomicBool::new(false));
    *controller.inner.collect_input_hook.lock().unwrap() = Some(Box::new({
        let asked = asked.clone();
        move |_inner, names| {
            if !names.contains(&name) {
                return false;
            }
            asked.store(true, Ordering::Release);
            true
        }
    }));
    let request = thread::spawn({
        let inner = endpoint.inner.clone();
        move || send_ingress(&inner, 0..2)
    });
    wait(|| asked.load(Ordering::Acquire), 10_000).expect("no step asked the endpoint for input");

    // Disconnect the endpoint, and only then let it answer.  A controller that
    // stopped waiting for the answer would remove the endpoint meanwhile, so
    // give it the time to.
    controller.disconnect_input(&endpoint_id);
    let _ = wait(
        || {
            !controller
                .status()
                .input_status()
                .contains_key(&endpoint_id)
        },
        500,
    );
    endpoint.gate.store(true, Ordering::Release);
    request.join().unwrap();
    wait(|| count_rows(&controller, "test_input1") == 2, 10_000)
        .expect("the endpoint's rows never arrived");
    controller.stop().unwrap();

    // Restart from the journal.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e.to_string())
            }),
        )
        .unwrap_or_else(|e| panic!("restart failed: {e}"));
    controller.start();
    let replayed = wait(
        || !controller.is_replaying() || !errors.lock().unwrap().is_empty(),
        10_000,
    );
    let errors = errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "replay failed: {errors:?}");
    replayed.expect("replay never finished");
    assert_eq!(
        count_rows(&controller, "test_input1"),
        2,
        "the restart lost the rows reported after the disconnect"
    );
    controller.stop().unwrap();
}

/// Input that a step collects from a new endpoint while the pipeline stops
/// must be journaled with the endpoint's addition.
///
/// `stop` removes every input endpoint at once, and the step's journal entry
/// then skips the comparison that would add the endpoint, so the entry must
/// add it from what the step polled.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn input_collected_while_stopping_replays(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);
    let config = controller.inner.status.pipeline_config.clone();

    // Hold the journal write of the step that consumes the new endpoint's
    // last row until `stop` has removed the endpoint.
    let name = "late";
    let held = Arc::new(AtomicBool::new(false));
    *controller.inner.journal_step_hook.lock().unwrap() = Some(Box::new({
        let held = held.clone();
        move |inner, names| {
            if !names.contains(&name) || inner.status.num_total_circuit_input_records() < 2 {
                return false;
            }
            held.store(true, Ordering::Release);
            let _ = wait(|| inner.status.input_status().is_empty(), 10_000);
            true
        }
    }));
    let request = thread::spawn({
        let controller = controller.clone();
        move || {
            let endpoint = HttpInputEndpoint::new(HttpInputConfig { name: name.into() });
            controller
                .add_input_endpoint(
                    name,
                    http_input_config(name),
                    Box::new(endpoint.clone()),
                    None,
                )
                .unwrap();
            send_ingress(&endpoint, 0..2);
        }
    });
    wait(|| held.load(Ordering::Acquire), 10_000)
        .expect("the new endpoint's step was never journaled");
    controller.stop().unwrap();
    request.join().unwrap();

    // Restart from the journal.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e.to_string())
            }),
        )
        .unwrap_or_else(|e| panic!("restart failed: {e}"));
    controller.start();
    let replayed = wait(
        || !controller.is_replaying() || !errors.lock().unwrap().is_empty(),
        10_000,
    );
    let errors = errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "replay failed: {errors:?}");
    replayed.expect("replay never finished");
    assert_eq!(count_rows(&controller, "test_input1"), 2);
    controller.stop().unwrap();
}

/// An input endpoint disconnected while the pipeline is paused goes away
/// without waiting for a step.
#[engine_test]
pub fn input_disconnected_while_paused_is_removed_without_step(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    controller.pause();

    let name = "http";
    let endpoint = HttpInputEndpoint::new(HttpInputConfig { name: name.into() });
    let endpoint_id = controller
        .add_input_endpoint(
            name,
            http_input_config(name),
            Box::new(endpoint.clone()),
            None,
        )
        .unwrap();
    let steps = controller.status().global_metrics.total_completed_steps();

    controller.disconnect_input(&endpoint_id);
    wait(
        || {
            !controller
                .status()
                .input_status()
                .contains_key(&endpoint_id)
        },
        10_000,
    )
    .expect("the paused pipeline never removed the disconnected endpoint");
    assert_eq!(
        controller.status().global_metrics.total_completed_steps(),
        steps
    );
    controller.stop().unwrap();
}

/// A checkpoint taken after an input endpoint is disconnected must not bring
/// the endpoint back on restart.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn input_disconnected_before_checkpoint_is_not_restored(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let mut config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
    }))
    .unwrap();

    // The same program information in both runs tells the restart that the
    // program is unchanged, which is the case that restores the checkpoint's
    // input endpoints.
    config.program_ir = Some(Arc::new(feldera_types::config::ProgramIr {
        mir: serde_json::from_value(json!({
            "0": { "operation": "source", "table": "test_input1", "persistent_id": "test_input1" },
            "1": { "operation": "sink", "view": "test_output1", "persistent_id": "output" },
        }))
        .unwrap(),
        program_schema: json!({ "inputs": [], "outputs": [] }),
        circuit_ir: None,
        udf_library: None,
    }));

    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    wait(|| !controller.is_replaying(), 10_000).unwrap();

    // A step journals the endpoint and its input.
    let name = "http";
    let endpoint = HttpInputEndpoint::new(HttpInputConfig { name: name.into() });
    let endpoint_id = controller
        .add_input_endpoint(
            name,
            http_input_config(name),
            Box::new(endpoint.clone()),
            None,
        )
        .unwrap();
    send_ingress(&endpoint, 0..2);
    wait_for_completion(&controller, &controller.completion_token(name).unwrap());

    // Disconnect it while no step runs, and checkpoint at once.
    controller.pause();
    controller.disconnect_input(&endpoint_id);
    controller.checkpoint().unwrap();
    controller.stop().unwrap();

    // Restart from the checkpoint.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e.to_string())
            }),
        )
        .unwrap_or_else(|e| panic!("restart failed: {e}"));
    controller.start();
    let replayed = wait(
        || !controller.is_replaying() || !errors.lock().unwrap().is_empty(),
        10_000,
    );
    let errors = errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "restart failed: {errors:?}");
    replayed.expect("replay never finished");
    assert!(
        controller.input_endpoint_id_by_name(name).is_err(),
        "the restart brought back the disconnected endpoint"
    );
    let _ = wait(|| count_rows(&controller, "test_input1") >= 2, 10_000);
    assert_eq!(count_rows(&controller, "test_input1"), 2);
    controller.stop().unwrap();
}

/// The backpressure thread must not restart a disconnected input endpoint,
/// even after the endpoint is started.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn disconnected_input_is_not_restarted(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);

    // `gated` holds a step until the test is done with it.  The backpressure
    // thread visits endpoints in order of id, so once it starts `witness`, it
    // has also seen `gated` started.
    let gated = QueueGatedEndpoint::new("gated");
    let witness = QueueGatedEndpoint::new("witness");
    witness.gate.store(true, Ordering::Release);
    let mut ids = Vec::new();
    for (name, endpoint) in [("gated", &gated), ("witness", &witness)] {
        ids.push(
            controller
                .add_input_endpoint(
                    name,
                    http_input_config(name),
                    Box::new(endpoint.clone()),
                    None,
                )
                .unwrap(),
        );
    }
    assert!(ids[0] < ids[1]);
    let asked = Arc::new(AtomicBool::new(false));
    *controller.inner.collect_input_hook.lock().unwrap() = Some(Box::new({
        let asked = asked.clone();
        move |_inner, names| {
            if !names.contains(&"gated") {
                return false;
            }
            asked.store(true, Ordering::Release);
            true
        }
    }));

    // Once both have started, pause both, which also runs a step that asks
    // `gated` for input.
    let sent = |endpoint: &QueueGatedEndpoint, command| {
        endpoint.commands.lock().unwrap().contains(&command)
    };
    wait(
        || sent(&gated, "Extend") && sent(&witness, "Extend"),
        10_000,
    )
    .expect("the endpoints never started");
    let paused = |endpoint: &QueueGatedEndpoint| sent(endpoint, "Pause");
    controller.pause_input_endpoint("gated").unwrap();
    controller.pause_input_endpoint("witness").unwrap();
    wait(|| paused(&gated) && paused(&witness), 10_000).expect("the endpoints never paused");
    wait(|| asked.load(Ordering::Acquire), 10_000).expect("no step asked `gated` for input");

    controller.disconnect_input(&ids[0]);

    // The step still waits for `gated`, so it is not removed yet, but the step
    // trigger must not count its buffered input; see `StepSelection`.
    let polls_gated = controller
        .status()
        .input_status()
        .get(&ids[0])
        .map(|status| {
            super::StepSelection {
                inputs: super::StepInputs::All,
                committed: Default::default(),
            }
            .polls(status)
        });
    assert_eq!(
        polls_gated,
        Some(false),
        "step selection polls a disconnected endpoint"
    );

    controller.start_input_endpoint("gated").unwrap();
    controller.start_input_endpoint("witness").unwrap();
    wait(
        || witness.commands.lock().unwrap().last() == Some(&"Extend"),
        10_000,
    )
    .expect("the backpressure thread never restarted `witness`");
    let commands = gated.commands.lock().unwrap().clone();
    let disconnect = commands
        .iter()
        .position(|command| *command == "Disconnect")
        .unwrap();
    assert!(
        !commands[disconnect..].contains(&"Extend"),
        "a disconnected endpoint was restarted: {commands:?}"
    );

    gated.gate.store(true, Ordering::Release);
    controller.stop().unwrap();
}

/// An input endpoint must get the `Queue` of a step that asks it for input
/// before the `Disconnect` of a concurrent `disconnect_input`, as
/// [InputReaderCommand::Disconnect] promises.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn input_disconnected_while_queued_gets_queue_first(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let controller = start_exactly_once_controller(engine, &tempdir);

    let endpoint = QueueGatedEndpoint::new("held");
    endpoint.gate.store(true, Ordering::Release);
    let id = controller
        .add_input_endpoint(
            "held",
            http_input_config("held"),
            Box::new(endpoint.clone()),
            None,
        )
        .unwrap();
    wait(
        || endpoint.commands.lock().unwrap().contains(&"Extend"),
        10_000,
    )
    .expect("the endpoint never started");

    // Hold a step inside its request for input.
    endpoint.request_gate.store(false, Ordering::Release);
    controller.request_step();
    wait(|| endpoint.request_held.load(Ordering::Acquire), 10_000)
        .expect("no step asked the endpoint for input");

    // Disconnect meanwhile.  Before the fix, `Disconnect` arrived at once.
    let disconnector = thread::spawn({
        let inner = controller.inner.clone();
        move || inner.disconnect_input(&id)
    });
    let overtook = wait(
        || endpoint.commands.lock().unwrap().contains(&"Disconnect"),
        500,
    )
    .is_ok();
    endpoint.request_gate.store(true, Ordering::Release);
    disconnector.join().unwrap();

    let commands = endpoint.commands.lock().unwrap().clone();
    assert!(!overtook, "`Disconnect` overtook `Queue`: {commands:?}");
    let disconnect = commands
        .iter()
        .position(|command| *command == "Disconnect")
        .unwrap();
    assert_eq!(commands[disconnect - 1], "Queue", "{commands:?}");
    controller.stop().unwrap();
}

/// Makes one `/ingress` request for rows with `ids` to `test_input1` through a
/// new HTTP input endpoint named `name`, the way the server does.  Returns the
/// request's completion token.
fn ingress_rows(controller: &Controller, name: &str, ids: Range<u32>) -> CompletionToken {
    let endpoint = HttpInputEndpoint::new(HttpInputConfig { name: name.into() });
    controller
        .add_input_endpoint(
            name,
            http_input_config(name),
            Box::new(endpoint.clone()),
            None,
        )
        .unwrap();
    send_ingress(&endpoint, ids);
    controller.completion_token(name).unwrap()
}

/// Sends one `/ingress` request for rows with `ids` to `endpoint`.
fn send_ingress(endpoint: &HttpInputEndpoint, ids: Range<u32>) {
    send_ingress_with_force(endpoint, ids, false);
}

/// Like [send_ingress], with `force` as in an HTTP request's `?force=` query.
fn send_ingress_with_force(endpoint: &HttpInputEndpoint, ids: Range<u32>, force: bool) {
    TOKIO.block_on(async {
        let (request, mut payload) = actix_web::test::TestRequest::default()
            .set_payload(
                ids.map(|id| format!(r#"{{"id": {id}, "b": true, "i": {id}, "s": "row-{id}"}}"#))
                    .collect::<Vec<_>>()
                    .join("\n"),
            )
            .to_http_parts();
        let payload = <actix_web::web::Payload as actix_web::FromRequest>::from_request(
            &request,
            &mut payload,
        )
        .await
        .unwrap();
        endpoint
            .complete_request(payload, force, None, tokio::time::Instant::now())
            .await
            .unwrap();
    });
}

/// Waits until the input that `token` identifies completes.
fn wait_for_completion(controller: &Controller, token: &CompletionToken) {
    wait(
        || {
            matches!(
                controller.completion_status(token),
                Ok(Some(step)) if controller.status().global_metrics.total_completed_steps() >= step
            )
        },
        default_timeout_ms(),
    )
    .expect("the /ingress input never completed");
}

/// Replay must not feed a journaled step's input to the circuit while it
/// commits the previous replayed transaction.
///
/// The HTTP endpoint parses and flushes replayed input from its own task.  If
/// replay hands a step's input to the endpoint before the controller has
/// committed the previous replayed transaction, the input can reach the
/// circuit during that commit, and a worker panics with "cannot process input
/// received during commit".
///
/// The journal holds an empty step, an API transaction with 100 records from
/// one request, and one more request in its own transaction.  Both requests
/// are at a transaction boundary.  With one record per commit chunk, a commit
/// takes many steps.  The second endpoint's replay waits for the first
/// transaction to commit, so that a replay that hands it the input too early
/// flushes during the commit.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn replay_does_not_feed_http_input_during_commit(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    const FIRST: &str = "test_input1.api-ingress-first";
    const SECOND: &str = "test_input1.api-ingress-second";

    const RECORDS: u32 = 100;

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
        // A commit processes one chunk of this many records per step.
        "dev_tweaks": { "splitter_chunk_size_records": 1 },
    }))
    .unwrap();
    let circuit = TestCircuit::Aggregate {
        relation: relation(),
        n_keys: 16,
    };

    let controller = engine
        .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    controller.start();
    wait(|| !controller.is_replaying(), default_timeout_ms()).unwrap();
    let first_tid = controller.start_transaction().unwrap().transaction_id;
    let token = ingress_rows(&controller, FIRST, 0..RECORDS);
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    wait_for_completion(&controller, &token);
    let token = ingress_rows(&controller, SECOND, RECORDS..RECORDS + 1);
    wait_for_completion(&controller, &token);
    controller.stop().unwrap();

    // Hold the second endpoint's replay until the first transaction commits or
    // is already done, and note whether its commit was in progress.
    let restarted = Arc::new(std::sync::OnceLock::<Controller>::new());
    let flushed_in_commit = Arc::new(AtomicBool::new(false));
    REPLAY_GATES.lock().unwrap().insert(
        SECOND.into(),
        Box::new({
            let restarted = restarted.clone();
            let flushed_in_commit = flushed_in_commit.clone();
            move || {
                let state = || restarted.get().map(|c| c.inner.get_transaction_state());
                let first_pending =
                    |state: &TransactionState| state.tid().is_some_and(|tid| tid <= first_tid);
                let _ = wait(
                    || state().is_some_and(|state| state.is_committing() || !first_pending(&state)),
                    default_timeout_ms(),
                );
                flushed_in_commit.store(
                    state().is_some_and(|state| state.is_committing() && first_pending(&state)),
                    Ordering::Release,
                );
            }
        }),
    );

    // Restart from the journal.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &circuit,
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e.to_string())
            }),
        )
        .unwrap_or_else(|e| panic!("replay failed: {e}"));
    let _ = restarted.set(controller.clone());
    controller.start();
    let replayed = wait(
        || !controller.is_replaying() || !errors.lock().unwrap().is_empty(),
        default_timeout_ms(),
    );
    let errors = errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "replay failed: {errors:?}");
    replayed.expect("replay never finished");
    assert!(
        !flushed_in_commit.load(Ordering::Acquire),
        "replay handed the second request's input to its endpoint during a commit"
    );
    // Replay can finish before the ad hoc snapshot includes its last step.
    let _ = wait(
        || count_rows(&controller, "test_input1") > RECORDS as i64,
        default_timeout_ms(),
    );
    assert_eq!(count_rows(&controller, "test_input1"), RECORDS as i64 + 1);
    controller.stop().unwrap();
}

/// Replay fails, rather than committing a transaction with the next one's
/// input, if it hands a journaled step to the input endpoints before the
/// previous transaction commits.
///
/// A test-only switch restores the eager feeding of an old bug.  The journal
/// holds an API transaction and one more request in its own transaction, so
/// replay crosses a transaction boundary.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn replay_fails_if_input_is_fed_before_commit(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    const FIRST: &str = "test_input1.api-ingress-first";
    const SECOND: &str = "test_input1.api-ingress-second";

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let circuit = TestCircuit::Aggregate {
        relation: relation(),
        n_keys: 16,
    };

    let controller = engine
        .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    controller.start();
    wait(|| !controller.is_replaying(), default_timeout_ms()).unwrap();
    controller.start_transaction().unwrap();
    let token = ingress_rows(&controller, FIRST, 0..10);
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    wait_for_completion(&controller, &token);
    let token = ingress_rows(&controller, SECOND, 10..11);
    wait_for_completion(&controller, &token);
    controller.stop().unwrap();

    // Restart from the journal, feeding replayed steps early.  Replay starts
    // before `start`, so the controller must have the switch from the start.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller_with_options(
            &circuit,
            &config,
            ControllerOptions {
                feed_replay_early: true,
                ..ControllerOptions::default()
            },
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e.to_string())
            }),
        )
        .unwrap_or_else(|e| panic!("restart failed: {e}"));
    controller.start();
    wait(|| !errors.lock().unwrap().is_empty(), default_timeout_ms())
        .expect("replay did not detect input fed before a commit");
    let errors = errors.lock().unwrap().clone();
    assert!(
        errors
            .iter()
            .any(|e| e.contains("before the previous transaction committed")),
        "{errors:?}"
    );
}

/// Replay must not wait for input from an endpoint that the replayed step
/// did not record.
///
/// `add_input_endpoint` registers an endpoint before `open` returns its
/// reader.  A checkpoint in that window records the endpoint, but the next
/// step skips it, because it has no reader yet, so the journal holds no
/// input for it.  On restart, the checkpoint restores the endpoint and replay
/// of that step must not wait for it.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn replay_does_not_wait_for_endpoint_without_journaled_input(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    const OPENED: &str = "test_input1.api-ingress-opened";
    const BLOCKED: &str = "test_input1.api-ingress-blocked";

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let circuit = identity(&[Some("output")]);
    let controller = engine
        .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    controller.start();
    wait(|| !controller.is_replaying(), default_timeout_ms()).unwrap();

    // Register BLOCKED.  Its `open` blocks until the test sends on `open_gate`.
    let (open_gate, gate) = std::sync::mpsc::channel();
    let adding = thread::spawn({
        let controller = controller.clone();
        move || {
            let endpoint = GatedHttpEndpoint {
                inner: HttpInputEndpoint::new(HttpInputConfig {
                    name: BLOCKED.into(),
                }),
                gate: Mutex::new(gate),
            };
            controller.add_input_endpoint(
                BLOCKED,
                http_input_config(BLOCKED),
                Box::new(endpoint),
                None,
            )
        }
    });
    wait(
        || {
            controller
                .status()
                .input_status()
                .values()
                .any(|status| status.endpoint_name == BLOCKED)
        },
        default_timeout_ms(),
    )
    .unwrap();

    // The checkpoint records BLOCKED, and the step that takes OPENED's row
    // skips BLOCKED.
    controller.checkpoint().unwrap();
    let token = ingress_rows(&controller, OPENED, 0..1);
    wait_for_completion(&controller, &token);
    open_gate.send(()).unwrap();
    adding.join().unwrap().unwrap();
    controller.stop().unwrap();

    // Restart from the checkpoint and the journal.  The restart replays the
    // journal, so a replay that waits forever blocks it: give it a deadline.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let (sender, receiver) = std::sync::mpsc::channel();
    // The restart runs on a thread of its own, which cannot borrow the engine, so it takes the
    // circuit factory and the storage opener that the engine's `controller` would use.
    let factory = engine.circuit_factory(&circuit, None).unwrap();
    let open_storage = engine.open_storage();
    thread::spawn({
        let errors = errors.clone();
        move || {
            let _ = sender.send(Controller::with_test_config(
                factory,
                &open_storage,
                &config,
                Box::new(move |e, _| errors.lock().unwrap().push(e.to_string())),
            ));
        }
    });
    let controller = receiver
        .recv_timeout(Duration::from_secs(30))
        .expect("restart never finished")
        .unwrap_or_else(|e| panic!("restart failed: {e}"));
    controller.start();
    let replayed = wait(
        || !controller.is_replaying() || !errors.lock().unwrap().is_empty(),
        default_timeout_ms(),
    );
    let errors = errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "replay failed: {errors:?}");
    replayed.expect("replay never finished");
    assert_eq!(count_rows(&controller, "test_input1"), 1);
    controller.stop().unwrap();
}

/// A replay that reads different input than the journal recorded must stop the
/// pipeline and record the replay failure as the cause, so that `/status`
/// reports it instead of a bare `PipelineTerminated`.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn replay_failure_is_recorded_as_fatal_error(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir.path().join("input.csv");
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_path, "follow": true }
                },
                "format": { "name": "csv" }
            }
        }
    }))
    .unwrap();
    let circuit = identity(&[Some("output")]);

    // Journal three records, without a checkpoint.
    std::fs::write(&input_path, "1,true,,foo\n2,true,,foo\n3,true,,foo\n").unwrap();
    let controller = engine
        .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    controller.start();
    wait(
        || controller.status().num_total_processed_records() == 3,
        default_timeout_ms(),
    )
    .expect("the input was never processed");
    controller.stop().unwrap();

    // Change the input, with the same length, so that the replay reads
    // different records at the journaled offsets.
    std::fs::write(&input_path, "4,true,,bar\n5,true,,bar\n6,true,,bar\n").unwrap();

    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(&circuit, &config, {
            let errors = errors.clone();
            Box::new(move |e, _| errors.lock().unwrap().push(e.error_code()))
        })
        .unwrap();
    controller.start();
    wait(
        || controller.status().global_metrics.get_state() == crate::PipelineState::Terminated,
        default_timeout_ms(),
    )
    .expect("the replay failure did not stop the pipeline");

    let fatal_error = controller
        .status()
        .global_metrics
        .fatal_error()
        .expect("the pipeline stopped without recording the cause");
    assert_eq!(fatal_error.error_code(), "ReplayFailure");
    assert_eq!(errors.lock().unwrap().as_slice(), ["ReplayFailure"]);
    let _ = controller.stop();
}

/// Returns the names of the ad hoc INSERT input endpoints of `controller`.
fn adhoc_input_endpoints(controller: &Controller) -> Vec<String> {
    controller
        .status()
        .input_status()
        .values()
        .map(|status| status.endpoint_name.clone())
        .filter(|name| name.starts_with("adhoc-ingress-"))
        .collect()
}

/// Returns the number of rows in `table`, by ad hoc query.
fn count_rows(controller: &Controller, table: &str) -> i64 {
    query(controller, &format!("SELECT COUNT(*) FROM {table}"))
        .unwrap()
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .unwrap()
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

/// Runs an ad hoc INSERT of one row into `test_input1` with the given `id`.
fn insert_row(controller: &Controller, id: u32) -> Result<(), String> {
    query(
        controller,
        &format!("INSERT INTO test_input1 VALUES ({id}, true, {id}, 'row-{id}')"),
    )
    .map(|_| ())
    .map_err(|e| e.to_string())
}

/// An ad hoc INSERT in progress at a checkpoint must not leave its endpoint
/// behind after a restart from that checkpoint.
///
/// A checkpoint records the configuration of every input endpoint, and a
/// restart with the same program reconnects them all.  An ad hoc INSERT's
/// endpoint belongs to one request, so after the restart, and after replay
/// feeds it any journaled input, nothing can use it.  Left in place, it would
/// keep the pipeline from completing.
///
/// With `resume`, the pipeline runs the INSERT to completion after the
/// checkpoint, so that the journal records its input, before it stops.
fn restored_adhoc_insert(engine: &dyn PipelineTestEngine, fault_tolerance: bool, resume: bool) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let mut config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    if fault_tolerance {
        config.global.fault_tolerance = serde_json::from_value(json!({})).unwrap();
    }

    // The same program information in both runs tells the restart that the
    // program is unchanged, which is the case that restores the checkpoint's
    // input endpoints.
    config.program_ir = Some(Arc::new(feldera_types::config::ProgramIr {
        mir: serde_json::from_value(json!({
            "0": { "operation": "source", "table": "test_input1", "persistent_id": "test_input1" },
            "1": { "operation": "sink", "view": "test_output1", "persistent_id": "output" },
        }))
        .unwrap(),
        program_schema: json!({ "inputs": [], "outputs": [] }),
        circuit_ir: None,
        udf_library: None,
    }));
    let circuit = identity(&[Some("output")]);

    let controller = engine
        .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    controller.start();
    wait(|| !controller.is_replaying(), 10_000).unwrap();
    wait(|| controller.pipeline_complete(), 10_000).expect("the new pipeline never completed");

    // While the pipeline is paused, an INSERT adds its endpoint and then
    // waits for the pipeline to run.  Take a checkpoint in that window.
    controller.pause();
    let insert = std::thread::spawn({
        let controller = controller.clone();
        move || insert_row(&controller, 1)
    });
    wait(|| !adhoc_input_endpoints(&controller).is_empty(), 10_000)
        .expect("the INSERT never added its endpoint");
    controller.checkpoint().unwrap();
    if resume {
        controller.start();
        insert.join().unwrap().expect("the INSERT failed");
        controller.stop().unwrap();
    } else {
        controller.stop().unwrap();
        let _ = insert.join().unwrap();
    }

    // Restart from the checkpoint.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &circuit,
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e.to_string())
            }),
        )
        .unwrap_or_else(|e| panic!("restart failed: {e}"));
    controller.start();
    let started = wait(
        || !controller.is_replaying() || !errors.lock().unwrap().is_empty(),
        10_000,
    );
    assert!(
        errors.lock().unwrap().is_empty(),
        "restart failed: {:?}",
        errors.lock().unwrap()
    );
    started.expect("replay never finished");

    assert_eq!(adhoc_input_endpoints(&controller), Vec::<String>::new());
    wait(|| controller.pipeline_complete(), 10_000)
        .expect("the pipeline never completed after the restart");

    // Ad hoc INSERTs still work, and only an INSERT that completed and was
    // journaled before the stop survives it.
    insert_row(&controller, 2).expect("an INSERT after the restart failed");
    let expected = if resume && fault_tolerance { 2 } else { 1 };
    // An INSERT returns once its step has taken its input, before the ad hoc
    // snapshot includes it.
    let _ = wait(
        || count_rows(&controller, "test_input1") >= expected,
        default_timeout_ms(),
    );
    assert_eq!(count_rows(&controller, "test_input1"), expected);
    controller.stop().unwrap();
}

#[engine_test(requires(Storage, Checkpoints))]
pub fn restored_adhoc_insert_without_fault_tolerance(engine: &dyn PipelineTestEngine) {
    restored_adhoc_insert(engine, false, false);
}

#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn restored_adhoc_insert_with_nothing_to_replay(engine: &dyn PipelineTestEngine) {
    restored_adhoc_insert(engine, true, false);
}

#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn restored_adhoc_insert_after_replay(engine: &dyn PipelineTestEngine) {
    restored_adhoc_insert(engine, true, true);
}

/// The configuration of an `/ingress` endpoint named `name` for `test_input1`.
fn http_input_config(name: &str) -> InputEndpointConfig {
    serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": { "name": "http_input", "config": { "name": name } },
        "format": { "name": "json", "config": { "update_format": "raw" } },
    }))
    .unwrap()
}

/// Replay of a journal entry that adds an input endpoint must skip an endpoint
/// that a checkpoint already restored with the same configuration, but must
/// still reject a different endpoint with the same name.
#[engine_test]
pub fn replay_add_input_that_already_exists(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    const NAME: &str = "test_input1.api-ingress-existing";

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    let endpoint = HttpInputEndpoint::new(HttpInputConfig { name: NAME.into() });
    let endpoint_id = controller
        .add_input_endpoint(NAME, http_input_config(NAME), Box::new(endpoint), None)
        .unwrap();

    let step = |config: InputEndpointConfig| StepMetadata {
        step: 0,
        transaction_id: 0,
        remove_inputs: HashSet::new(),
        add_inputs: HashMap::from([(NAME.to_string(), config)]),
        changed_inputs: HashMap::new(),
        input_logs: HashMap::new(),
        changed_outputs: HashMap::new(),
    };

    // The same configuration is the endpoint that the checkpoint restored.
    FtState::replay_step(0, &step(http_input_config(NAME)), &controller.inner)
        .expect("replay did not accept the restored endpoint");
    assert_eq!(
        controller.inner.input_endpoint_id_by_name(NAME).unwrap(),
        endpoint_id
    );

    // A different configuration is a different endpoint.
    let mut other = http_input_config(NAME);
    other.connector_config.format = Some(FormatConfig {
        name: "csv".into(),
        config: json!({}),
    });
    let error = FtState::replay_step(0, &step(other), &controller.inner)
        .expect_err("replay replaced an endpoint with a different one of the same name");
    assert!(
        matches!(
            &error,
            ControllerError::Config { config_error }
                if matches!(**config_error, ConfigError::DuplicateInputEndpoint { .. })
        ),
        "unexpected error: {error}"
    );
    controller.stop().unwrap();
}

/// Replay must not fail on removing an endpoint that the checkpoint it starts
/// from no longer has.
///
/// An ad hoc INSERT removes its endpoint once its step has taken its input,
/// and the journal records the removal only in the next entry.  A checkpoint
/// taken in between does not include the endpoint, but the next entry, which
/// replay of that checkpoint starts with, removes it.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn replay_removes_endpoint_missing_from_checkpoint(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    const HTTP: &str = "test_input1.api-ingress-after-checkpoint";

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let circuit = identity(&[Some("output")]);

    let controller = engine
        .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    controller.start();
    wait(|| !controller.is_replaying(), default_timeout_ms()).unwrap();

    // Insert a row and wait for the INSERT's endpoint to go away.
    insert_row(&controller, 1).unwrap();
    wait(
        || adhoc_input_endpoints(&controller).is_empty(),
        default_timeout_ms(),
    )
    .unwrap();

    // No step has journaled the removal yet, so the checkpoint omits the
    // endpoint and the next step removes it.
    controller.checkpoint().unwrap();

    // The next step journals the removal.
    let token = ingress_rows(&controller, HTTP, 2..3);
    wait_for_completion(&controller, &token);
    controller.stop().unwrap();

    // Restart from the checkpoint and the journal.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &circuit,
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e.to_string())
            }),
        )
        .unwrap_or_else(|e| panic!("restart failed: {e}"));
    controller.start();
    let replayed = wait(
        || !controller.is_replaying() || !errors.lock().unwrap().is_empty(),
        default_timeout_ms(),
    );
    let errors = errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "replay failed: {errors:?}");
    replayed.expect("replay never finished");
    let _ = wait(
        || count_rows(&controller, "test_input1") >= 2,
        default_timeout_ms(),
    );
    assert_eq!(count_rows(&controller, "test_input1"), 2);
    controller.stop().unwrap();
}

/// An input endpoint that opens and commits Feldera transactions, the way a
/// connector configured with a `transaction_mode` does.
///
/// It hands over whatever it has queued in reply to a `Queue` command, like an
/// ordinary connector, so an endpoint that keeps input buffered across steps is
/// one the controller chose not to poll.
#[derive(Clone)]
struct TransactionalInputEndpoint {
    details: Arc<Mutex<Option<TransactionalInputEndpointDetails>>>,
    closed: Arc<AtomicBool>,
}

struct TransactionalInputEndpointDetails {
    parser: Box<dyn Parser>,
    queue: InputQueue,
}

impl TransactionalInputEndpoint {
    fn new() -> Self {
        Self {
            details: Arc::new(Mutex::new(None)),
            closed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Close with an unflushed batch after reporting a fatal error. The lock
    /// keeps a concurrent `Queue` from flushing the batch before closing.
    fn fail_with_buffered_input(&self, data: &str) {
        let consumer = self
            .details
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .queue
            .consumer
            .clone();
        // Report before closing, outside the details lock: the controller
        // invokes its error callback here, which may itself inspect the reader.
        consumer.error(true, anyhow!("injected fatal reader failure"), None);
        let mut guard = self.details.lock().unwrap();
        let details = guard.as_mut().unwrap();
        let parsed = details.parser.parse(data.as_bytes(), None);
        details.queue.push(parsed, Timestamp::now());
        self.closed.store(true, Ordering::Release);
        guard.take();
    }

    /// Opens the transaction labeled `label`, or joins it if another connector
    /// has already opened it, ahead of the input queued next.
    fn start_transaction(&self, label: &str) {
        self.push_entry(
            InputQueueEntry::new_with_aux(Timestamp::now(), ())
                .with_start_transaction(Some(Some(label.to_string()))),
        );
    }

    /// Commits this connector's part of the transaction, after the input
    /// queued so far.  The transaction itself commits once every participant
    /// has done this.
    fn commit_transaction(&self) {
        self.push_entry(
            InputQueueEntry::new_with_aux(Timestamp::now(), ()).with_commit_transaction(true),
        );
    }

    /// Parses `data` and queues it, reporting the records as buffered.
    fn push(&self, data: &str) {
        let mut guard = self.details.lock().unwrap();
        let details = guard.as_mut().unwrap();
        let parsed = details.parser.parse(data.as_bytes(), None);
        details.queue.push(parsed, Timestamp::now());
    }

    fn push_entry(&self, entry: InputQueueEntry<(), Box<dyn InputBuffer>>) {
        self.details
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .queue
            .push_entry(entry, Vec::new());
    }
}

/// A fatally failed reader stays visible, but its unflushed input cannot be
/// consumed. Counting that input in the step trigger spins on empty steps.
#[engine_test]
pub fn failed_connector_with_buffered_input_does_not_spin_the_circuit(
    engine: &dyn PipelineTestEngine,
) {
    init_test_logger();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "min_batch_size_records": 0,
        "max_buffering_delay_usecs": 0,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None, None]),
            &config,
            Box::new(|e, _| tprintln!("controller error: {e}")),
        )
        .unwrap();
    controller.start();

    let add_endpoint = |name: &str, stream: &str| {
        let endpoint = TransactionalInputEndpoint::new();
        let config = serde_json::from_value(json!({
            "stream": stream,
            "transport": {"name": "file_input", "config": {"path": "unused"}},
            "format": {"name": "csv"},
        }))
        .unwrap();
        let id = controller
            .add_input_endpoint(name, config, Box::new(endpoint.clone()), None)
            .unwrap();
        (id, endpoint)
    };
    let (failed_id, failed) = add_endpoint("failed", "test_input1");
    let (_, healthy) = add_endpoint("healthy", "test_input2");

    failed.fail_with_buffered_input(&"1,true,,foo\n".repeat(100));
    assert!(failed.is_closed());
    assert_eq!(controller.status().num_buffered_input_records(), 100);

    // Match the existing committed-connector spin test: no input, clock or
    // checkpoint timer can legitimately keep taking steps during this window.
    let before = controller.status().global_metrics.total_initiated_steps();
    sleep(Duration::from_secs(1));
    let steps = controller.status().global_metrics.total_initiated_steps() - before;
    let retained_fatal = controller
        .status()
        .input_status()
        .get(&failed_id)
        .is_some_and(|status| status.fatal_error.lock().unwrap().is_some());
    let polls_failed = controller
        .status()
        .input_status()
        .get(&failed_id)
        .is_some_and(|status| {
            super::StepSelection {
                inputs: super::StepInputs::All,
                committed: Default::default(),
            }
            .polls(status)
        });

    // Parking must not become a hang: the other reader can still advance.
    healthy.push("2,true,,bar\n");
    let progressed = wait(
        || controller.status().num_total_processed_records() == 1,
        10_000,
    )
    .is_ok();
    controller.stop().unwrap();

    assert!(
        retained_fatal,
        "the failed connector lost its status or error"
    );
    assert!(
        steps < 10,
        "the circuit took {steps} empty steps in a second after its reader failed"
    );
    assert!(
        !polls_failed,
        "step selection still polls the closed reader"
    );
    assert!(
        progressed,
        "input on the healthy reader was never processed"
    );
}

impl InputEndpoint for TransactionalInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        None
    }
}

impl TransportInputEndpoint for TransactionalInputEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        _schema: Relation,
        resume_info: Option<serde_json::Value>,
    ) -> anyhow::Result<Box<dyn InputReader>> {
        let queue = InputQueue::new(consumer);
        // A position inside a transaction of the endpoint continues the transaction.
        if let Some(label) = resume_info
            .as_ref()
            .and_then(|info| info.get("transaction"))
            .and_then(|label| label.as_str())
        {
            queue.resume_transaction(Some(label));
        }
        *self.details.lock().unwrap() = Some(TransactionalInputEndpointDetails { parser, queue });
        Ok(Box::new(self.clone()))
    }
}

impl InputReader for TransactionalInputEndpoint {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        let guard = self.details.lock().unwrap();
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        match command {
            InputReaderCommand::Queue { .. } => guard.as_ref().unwrap().queue.queue(),
            InputReaderCommand::Extend
            | InputReaderCommand::Pause
            | InputReaderCommand::Disconnect => (),
            InputReaderCommand::Replay { .. } => {
                unreachable!("this endpoint is not fault tolerant")
            }
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

/// Input buffered by a connector that has committed the in-progress
/// transaction must not keep the circuit thread stepping.
///
/// Such a connector is not polled until the transaction commits, so that a
/// participant cannot extend forever the transaction it just committed.  Its
/// input therefore stays buffered across every step.  A step trigger that
/// counts it decides to step, takes a step that consumes nothing, finds the
/// same input still buffered, and steps again: the circuit thread spins on
/// empty steps for the rest of the transaction, evaluating the whole circuit
/// each time.
#[engine_test]
pub fn committed_connector_input_does_not_spin_the_circuit(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    // Step as soon as anything is buffered, with no clock connector and no
    // checkpoint timer to ask for a step of its own.  Any step the test
    // observes is then one the trigger decided to take on buffered input.
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "min_batch_size_records": 0,
        "max_buffering_delay_usecs": 0,
        "clock_resolution_usecs": null,
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[None, None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    let add_endpoint = |name: &str, stream: &str| {
        let endpoint = TransactionalInputEndpoint::new();
        let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
            "stream": stream,
            "transport": { "name": "file_input", "config": { "path": "unused" } },
            "format": { "name": "csv" }
        }))
        .unwrap();
        controller
            .add_input_endpoint(name, endpoint_config, Box::new(endpoint.clone()), None)
            .unwrap();
        endpoint
    };
    let committer = add_endpoint("committer", "test_input1");
    let holder = add_endpoint("holder", "test_input2");

    let committed = |name: &str| {
        controller
            .inner
            .transaction_info
            .lock()
            .unwrap()
            .committed_connectors()
            .contains(name)
    };
    let participates = |name: &str| {
        controller
            .inner
            .transaction_info
            .lock()
            .unwrap()
            .initiators
            .initiated_by_connectors
            .contains_key(name)
    };

    // Both connectors open the same transaction. `holder` never commits, so
    // the transaction stays open for the rest of the test.
    holder.start_transaction("t");
    committer.start_transaction("t");
    committer.push("1,true,,foo\n");
    wait(
        || participates("holder") && participates("committer"),
        default_timeout_ms(),
    )
    .expect("the connectors never opened a transaction");

    // `committer` commits its part. From here the controller stops polling it.
    committer.commit_transaction();
    wait(|| committed("committer"), default_timeout_ms())
        .expect("the connector never committed its part of the transaction");

    // Input it buffers now cannot be consumed until the transaction commits.
    committer.push(&"2,true,,foo\n".repeat(100));
    wait(
        || controller.status().num_buffered_input_records() == 100,
        default_timeout_ms(),
    )
    .expect("the committed connector's input was consumed after all");

    // Nothing the next step can consume is buffered, so the circuit thread
    // must stay parked.
    let before = controller.status().global_metrics.total_initiated_steps();
    sleep(Duration::from_secs(1));
    let steps = controller.status().global_metrics.total_initiated_steps() - before;
    assert!(
        steps < 10,
        "the circuit thread took {steps} steps in a second with nothing to consume"
    );

    // The pipeline is parked, not wedged: input on the connector that is still
    // polled gets processed.
    let processed = controller.status().num_total_processed_records();
    holder.push("3,true,,foo\n");
    wait(
        || controller.status().num_total_processed_records() > processed,
        default_timeout_ms(),
    )
    .expect("input on a polled connector was never processed");

    // Committing the transaction releases the backlog.
    holder.commit_transaction();
    wait(
        || controller.status().num_buffered_input_records() == 0,
        default_timeout_ms(),
    )
    .expect("the backlog was never consumed after the transaction committed");

    // The step that drains the backlog is not the one that ends the
    // transaction: the circuit thread clears the state on a later pass, once
    // it sees the commit finished. Waiting for that is not the same as
    // asserting it, which raced the commit under load.
    wait(
        || controller.inner.get_transaction_state() == TransactionState::None,
        default_timeout_ms(),
    )
    .expect("the transaction never finished committing");

    controller.stop().unwrap();
}

/// An input endpoint that hands its input to the circuit when the test says so,
/// rather than in reply to a `Queue` command.
///
/// The controller collects an endpoint's input in two steps: the endpoint
/// reports it with [`InputConsumer::extended`], which parks the result in the
/// endpoint's status entry, and the circuit thread then picks the result up and
/// counts the records as processed.  Releasing the input outside a `Queue`
/// command puts the endpoint between those two steps for as long as the test
/// needs, which is the window that a removed endpoint has to lose input in.
#[derive(Clone)]
struct ManualInputEndpoint {
    details: Arc<Mutex<Option<ManualInputEndpointDetails>>>,
    closed: Arc<AtomicBool>,
    /// Answer `Queue` by flushing the queued records, as a real connector
    /// does, instead of waiting for `release`.
    polled: bool,

    /// If set, the endpoint supports suspend, and each `Queue` reports a
    /// checkpoint barrier if this is true and a seekable position otherwise.
    barrier: Option<Arc<AtomicBool>>,

    /// If set, each position that the endpoint reports holds the count of the
    /// positions that it reported before, so that a test can tell them apart.
    positions: Option<Arc<AtomicU64>>,

    /// If true, the endpoint closes at its next `Queue` with no answer, as a
    /// connector that exits between a step's request and its reply does.
    closes_when_polled: Arc<AtomicBool>,
}

struct ManualInputEndpointDetails {
    parser: Box<dyn Parser>,
    queue: InputQueue,
}

impl ManualInputEndpoint {
    fn new() -> Self {
        Self {
            details: Arc::new(Mutex::new(None)),
            closed: Arc::new(AtomicBool::new(false)),
            polled: false,
            barrier: None,
            positions: None,
            closes_when_polled: Arc::new(AtomicBool::new(false)),
        }
    }

    /// A polled endpoint that holds a checkpoint barrier until
    /// [Self::release_barrier].
    fn with_barrier() -> Self {
        Self {
            polled: true,
            barrier: Some(Arc::new(AtomicBool::new(true))),
            ..Self::new()
        }
    }

    /// A polled endpoint that holds a checkpoint barrier until
    /// [Self::release_barrier], and whose positions are numbered from 0.
    fn with_numbered_positions() -> Self {
        Self {
            positions: Some(Arc::new(AtomicU64::new(0))),
            ..Self::with_barrier()
        }
    }

    /// Makes the next `Queue` report a seekable position, which releases the
    /// barrier.
    fn release_barrier(&self) {
        self.barrier
            .as_ref()
            .unwrap()
            .store(false, Ordering::Release);
    }

    /// Makes the next `Queue` report a barrier again.
    fn hold_barrier(&self) {
        self.barrier
            .as_ref()
            .unwrap()
            .store(true, Ordering::Release);
    }

    /// Makes the endpoint close at its next `Queue`, with no answer and no
    /// error, so that the step that polls it removes it.
    fn close_when_polled(&self) {
        self.closes_when_polled.store(true, Ordering::Release);
    }

    /// The count of the positions that the endpoint has reported.
    fn positions_reported(&self) -> u64 {
        self.positions.as_ref().unwrap().load(Ordering::Acquire)
    }

    /// Flushes the queued records and reports a barrier or a seekable
    /// position (see [Self::with_barrier]).
    fn queue_with_barrier(&self, barrier: &AtomicBool) {
        let guard = self.details.lock().unwrap();
        let queue = &guard.as_ref().unwrap().queue;
        let (amt, _hasher, _aux) = queue.flush_with_aux();
        let resume = if barrier.load(Ordering::Acquire) {
            super::Resume::Barrier
        } else {
            let seek = match &self.positions {
                Some(positions) => json!({ "position": positions.fetch_add(1, Ordering::AcqRel) }),
                None => json!({}),
            };
            super::Resume::Seek { seek }
        };
        queue.consumer.extended(amt, Some(resume), Vec::new());
    }

    /// An endpoint that flushes its queued records when polled.
    fn polled() -> Self {
        Self {
            polled: true,
            ..Self::new()
        }
    }

    /// Parses `data` and queues it, reporting the records as buffered.
    fn push(&self, data: &str) {
        let mut guard = self.details.lock().unwrap();
        let details = guard.as_mut().unwrap();
        let parsed = details.parser.parse(data.as_bytes(), None);
        details.queue.push(parsed, Timestamp::now());
    }

    /// Flushes the queued records to the circuit and reports them to the
    /// controller.
    fn release(&self) {
        self.details.lock().unwrap().as_ref().unwrap().queue.queue();
    }
}

/// A paused pipeline does not take input that a connector buffered: the input
/// waits until the pipeline starts again.  The pipeline reports the pause only
/// when no step in progress can take that input.
#[engine_test]
pub fn paused_pipeline_does_not_poll_buffered_input(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "min_batch_size_records": 1,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    let endpoint = ManualInputEndpoint::polled();
    let endpoint_config = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {"name": "file_input", "config": {"path": "unused"}},
        "format": {"name": "csv"}
    }))
    .unwrap();
    controller
        .add_input_endpoint("manual", endpoint_config, Box::new(endpoint.clone()), None)
        .unwrap();
    let status = controller.status();
    let reported_state = || status.global_metrics.reported_state();

    // A running pipeline takes buffered input.
    endpoint.push("1,true,,foo\n2,true,,foo\n");
    wait(|| status.num_total_processed_records() == 2, 10_000)
        .expect("a running pipeline did not take buffered input");

    // A paused pipeline does not, even in a step that something else requests.
    controller.pause();
    wait(|| reported_state() == super::PipelineState::Paused, 10_000)
        .expect("the circuit thread never reported the pause");
    endpoint.push("3,true,,foo\n");
    let steps = status.global_metrics.total_completed_steps();
    controller.request_step();
    wait(
        || status.global_metrics.total_completed_steps() > steps,
        10_000,
    )
    .expect("no step");
    assert_eq!(status.num_total_processed_records(), 2);
    assert_eq!(status.num_buffered_input_records(), 1);

    // Starting the pipeline releases the input.
    controller.start();
    wait(|| reported_state() == super::PipelineState::Running, 10_000)
        .expect("the circuit thread never reported the start");
    wait(|| status.num_total_processed_records() == 3, 10_000)
        .expect("a started pipeline did not take buffered input");
    controller.stop().unwrap();
}

/// A suspend of a paused pipeline without fault tolerance takes the input that
/// an endpoint buffered at a checkpoint barrier, so that the endpoint passes
/// the barrier.  Otherwise, the suspend would wait until the pipeline starts.
#[engine_test(requires(Storage, Checkpoints, SuspendResume))]
pub fn paused_suspend_polls_barrier_input(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "min_batch_size_records": 1,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    let endpoint = ManualInputEndpoint::with_barrier();
    let endpoint_config = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {"name": "file_input", "config": {"path": "unused"}},
        "format": {"name": "csv"}
    }))
    .unwrap();
    let id = controller
        .add_input_endpoint("manual", endpoint_config, Box::new(endpoint.clone()), None)
        .unwrap();
    let status = controller.status();

    // The endpoint reaches a barrier.
    endpoint.push("1,true,,foo\n");
    wait(|| status.num_total_processed_records() == 1, 10_000)
        .expect("a running pipeline did not take buffered input");
    assert!(status.input_status()[&id].is_barrier());

    // While paused, the endpoint buffers input that passes the barrier.  A step
    // does not take it.
    controller.pause();
    wait(
        || status.global_metrics.reported_state() == super::PipelineState::Paused,
        10_000,
    )
    .expect("the circuit thread never reported the pause");
    endpoint.push("2,true,,foo\n");
    endpoint.release_barrier();
    let steps = status.global_metrics.total_completed_steps();
    controller.request_step();
    wait(
        || status.global_metrics.total_completed_steps() > steps,
        10_000,
    )
    .expect("no step");
    assert_eq!(status.num_total_processed_records(), 1);

    // A suspend takes it.
    let (sender, receiver) = mpsc::channel();
    controller.start_suspend(Box::new(move |result| sender.send(result).unwrap()));
    receiver
        .recv_timeout(Duration::from_secs(20))
        .expect("the suspend waited for the pipeline to start")
        .expect("the suspend failed");
    assert_eq!(status.num_total_processed_records(), 2);
    let _ = controller.stop();
}

/// Until a pipeline first runs, it polls every endpoint even though it starts
/// out paused: no reader has buffered input yet, and the first poll records
/// each connector's resume position, which a checkpoint needs.
#[engine_test]
pub fn paused_pipeline_polls_until_it_first_runs(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    let endpoint = ManualInputEndpoint::polled();
    let endpoint_config = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {"name": "file_input", "config": {"path": "unused"}},
        "format": {"name": "csv"}
    }))
    .unwrap();
    controller
        .add_input_endpoint("manual", endpoint_config, Box::new(endpoint.clone()), None)
        .unwrap();

    endpoint.push("1,true,,foo\n");
    controller.request_step();
    let status = controller.status();
    wait(|| status.num_total_processed_records() == 1, 10_000)
        .expect("a pipeline that never ran did not poll its endpoint");
    controller.stop().unwrap();
}

/// A step request that arrives just after a start, while the circuit thread
/// still selects the inputs of a paused pipeline, does not get lost.
///
/// The clock requests a step on a start and adds a tick only when that step
/// polls it.  If a paused step takes the request without polling the clock,
/// the clock never ticks again (issue #8104).
///
/// The test makes the request in place of the clock, because the backpressure
/// thread decides when the clock makes its request.
#[engine_test(requires(WallClock))]
pub fn step_request_at_start_polls_all_inputs(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    // With an hour between ticks, only a step request adds a tick.
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "clock_resolution_usecs": 3_600_000_000u64,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &TestCircuit::Clock,
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    let status = controller.status();
    let metrics = &status.global_metrics;

    // A paused endpoint gets no command to run, so the clock requests no step.
    controller.pause_input_endpoint("now").unwrap();

    // Only a pipeline that ran selects the inputs of a paused step.
    controller.start();
    controller.pause();
    wait(
        || metrics.reported_state() == super::PipelineState::Paused,
        10_000,
    )
    .expect("the circuit thread never reported the pause");

    // Hold the circuit thread after it selects the inputs of a paused step.
    let (entered_sender, entered) = mpsc::channel();
    let (release, release_receiver) = mpsc::channel::<()>();
    *controller.inner.step_selection_hook.lock().unwrap() = Some(Box::new(move |selection| {
        if selection.inputs != StepInputs::Paused {
            return false;
        }
        entered_sender.send(()).unwrap();
        let _ = release_receiver.recv();
        true
    }));
    controller.inner.unpark_circuit();
    entered
        .recv_timeout(Duration::from_secs(10))
        .expect("the circuit thread did not select paused inputs");

    // The circuit thread waits, so the number of ticks does not change.
    let ticks = status.num_total_processed_records();

    // Start, and request a step before the circuit thread goes on.
    controller.start();
    controller.request_step();
    release.send(()).unwrap();

    wait(|| status.num_total_processed_records() == ticks + 1, 10_000)
        .expect("the clock did not tick after the start");
    controller.stop().unwrap();
}

/// In a paused multihost pipeline, a step with [StepInputs::Paused] takes the
/// input forced into an HTTP input endpoint.  Other input stays buffered.
#[engine_test]
pub fn multihost_paused_step_polls_only_http_input(engine: &dyn PipelineTestEngine) {
    use feldera_types::coordination::{StepAction, StepInputs, StepRequest};

    init_test_logger();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
        "multihost": { "hosts": 1 },
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.pause();
    let manual = ManualInputEndpoint::polled();
    let manual_config = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {"name": "file_input", "config": {"path": "unused"}},
        "format": {"name": "csv"}
    }))
    .unwrap();
    let manual_id = controller
        .add_input_endpoint("manual", manual_config, Box::new(manual.clone()), None)
        .unwrap();
    let http = HttpInputEndpoint::new(HttpInputConfig {
        name: "http".into(),
    });
    controller
        .add_input_endpoint(
            "http",
            http_input_config("http"),
            Box::new(http.clone()),
            None,
        )
        .unwrap();

    manual.push("1,true,,foo\n");
    send_ingress_with_force(&http, 10..12, true);
    let step = controller.step_watcher().borrow().step;
    controller.set_coordination_request(StepRequest::new(
        step,
        StepAction::Step,
        StepInputs::Paused,
    ));
    wait(|| controller.step_watcher().borrow().step > step, 10_000)
        .expect("the coordinator's step never ran");

    let status = controller.status();
    wait(|| status.num_total_processed_records() == 2, 10_000)
        .expect("the step did not take the HTTP input");
    let manual_buffered = status.input_status()[&manual_id]
        .metrics
        .buffered_records
        .load(Ordering::Acquire);
    assert_eq!(manual_buffered, 1);
    assert_eq!(status.num_total_processed_records(), 2);
    controller.stop().unwrap();
}

/// A final batch reported before closure must still be collected and counted.
#[engine_test]
pub fn closed_reader_final_progress_is_collected(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "min_batch_size_records": 1_000_000,
        "max_buffering_delay_usecs": 1_000_000_000,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    let endpoint = ManualInputEndpoint::new();
    let endpoint_config = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {"name": "file_input", "config": {"path": "unused"}},
        "format": {"name": "csv"}
    }))
    .unwrap();
    let id = controller
        .add_input_endpoint("manual", endpoint_config, Box::new(endpoint.clone()), None)
        .unwrap();
    endpoint.push("1,true,,foo\n2,true,,foo\n3,true,,foo\n");
    endpoint.release();
    endpoint.closed.store(true, Ordering::Release);
    assert_eq!(controller.status().num_total_processed_records(), 0);
    assert!(
        controller
            .status()
            .input_status()
            .get(&id)
            .unwrap()
            .progress
            .lock()
            .unwrap()
            .is_some()
    );
    controller.request_step();
    let collected = wait(
        || controller.status().num_total_processed_records() == 3,
        10_000,
    )
    .is_ok();
    let pending = controller
        .status()
        .input_status()
        .get(&id)
        .is_some_and(|s| s.progress.lock().unwrap().is_some());
    controller.stop().unwrap();
    assert!(
        collected,
        "closed reader's final records were never counted"
    );
    assert!(!pending, "closed reader's final progress was not collected");
}

impl InputEndpoint for ManualInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        self.barrier.as_ref().map(|_| FtModel::AtLeastOnce)
    }
}

impl TransportInputEndpoint for ManualInputEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        _schema: Relation,
        _resume_info: Option<serde_json::Value>,
    ) -> anyhow::Result<Box<dyn InputReader>> {
        *self.details.lock().unwrap() = Some(ManualInputEndpointDetails {
            parser,
            queue: InputQueue::new(consumer),
        });
        Ok(Box::new(self.clone()))
    }
}

impl InputReader for ManualInputEndpoint {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        if self.is_closed() {
            return;
        }
        match command {
            InputReaderCommand::Queue { .. } if self.closes_when_polled.load(Ordering::Acquire) => {
                self.closed.store(true, Ordering::Release)
            }
            InputReaderCommand::Queue { .. } if self.polled => match &self.barrier {
                Some(barrier) => self.queue_with_barrier(barrier),
                None => self.release(),
            },
            // Report no input: the test releases it with
            // `ManualInputEndpoint::release`.
            InputReaderCommand::Queue { .. } => self
                .details
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .queue
                .consumer
                .extended(BufferSize::empty(), None, Vec::new()),
            InputReaderCommand::Extend
            | InputReaderCommand::Pause
            | InputReaderCommand::Disconnect => (),
            InputReaderCommand::Replay { .. } => {
                unreachable!("this endpoint is not fault tolerant")
            }
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

/// Removing an input endpoint must not take the count of the input it already
/// handed to the circuit with it.
///
/// The endpoint reports its input with `extended`, which stores the result in
/// the endpoint's status entry for the circuit thread to count as processed.
/// After a `disconnect_input`, a step must still collect that result before
/// the endpoint goes away.  The records reach the circuit either way, so
/// losing their count would leave `total_processed_records` permanently below
/// `total_input_records`.
#[engine_test]
pub fn removed_input_endpoint_input_is_still_counted(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    // Buffer enough that the trigger runs no step on its own: the test decides
    // when the circuit sees the input.
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "min_batch_size_records": 1_000_000,
        "max_buffering_delay_usecs": 1_000_000_000,
        "clock_resolution_usecs": null,
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    let endpoint = ManualInputEndpoint::new();
    let endpoint_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {
            "name": "file_input",
            "config": { "path": "unused" }
        },
        "format": { "name": "csv" }
    }))
    .unwrap();
    let endpoint_id = controller
        .add_input_endpoint("manual", endpoint_config, Box::new(endpoint.clone()), None)
        .unwrap();

    // The endpoint hands three records to the circuit and is removed before the
    // circuit thread collects the result.
    endpoint.push("1,true,,foo\n2,true,,foo\n3,true,,foo\n");
    endpoint.release();
    let status = controller.status();
    assert_eq!(status.num_total_input_records(), 3);
    assert_eq!(status.num_buffered_input_records(), 0);
    assert_eq!(
        status.num_total_processed_records(),
        0,
        "the test needs the result to still be uncollected here"
    );

    controller.disconnect_input(&endpoint_id);
    wait(|| controller.pipeline_complete(), 10_000)
        .expect("the input of a removed endpoint was never counted as processed");
    assert_eq!(controller.status().num_total_processed_records(), 3);

    // Same again, except that the endpoint reports the input only after it is
    // gone.  An endpoint that keeps to the `InputReader` contract cannot, but
    // the count must survive one that does not.
    wait(
        || {
            !controller
                .status()
                .input_status()
                .contains_key(&endpoint_id)
        },
        10_000,
    )
    .expect("the disconnected endpoint was never removed");
    endpoint.push("4,true,,foo\n5,true,,foo\n6,true,,foo\n");
    endpoint.release();
    wait(|| controller.pipeline_complete(), 10_000)
        .expect("input reported after the endpoint was removed was never counted as processed");
    assert_eq!(controller.status().num_total_processed_records(), 6);

    controller.stop().unwrap();
}

#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn ft_with_checkpoints(engine: &dyn PipelineTestEngine) {
    test_ft(
        engine,
        &[
            FtTestRound::with_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
        ],
    );
}

#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn ft_immediate_checkpoints(engine: &dyn PipelineTestEngine) {
    test_ft(
        engine,
        &[
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::immediate_checkpoint(),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::immediate_checkpoint(),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::immediate_checkpoint(),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::immediate_checkpoint(),
            FtTestRound::with_checkpoint(2500),
        ],
    );
}

#[engine_test(requires(Storage, FaultTolerance))]
pub fn ft_without_checkpoints(engine: &dyn PipelineTestEngine) {
    test_ft(
        engine,
        &[
            FtTestRound::without_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
        ],
    );
}

#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn ft_with_checkpoints_with_pauses(engine: &dyn PipelineTestEngine) {
    test_ft(
        engine,
        &[
            FtTestRound::with_checkpoint(2500).with_pause_afterward(),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::with_checkpoint(2500).with_pause_afterward(),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::with_checkpoint(2500).with_pause_afterward(),
        ],
    );
}

#[engine_test(requires(Storage, FaultTolerance))]
pub fn ft_without_checkpoints_with_pauses(engine: &dyn PipelineTestEngine) {
    test_ft(
        engine,
        &[
            FtTestRound::without_checkpoint(2500).with_pause_afterward(),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::without_checkpoint(2500).with_pause_afterward(),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::without_checkpoint(2500).with_pause_afterward(),
        ],
    );
}

#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn ft_alternating(engine: &dyn PipelineTestEngine) {
    test_ft(
        engine,
        &[
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
        ],
    );
}

#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn ft_initially_zero_without_checkpoint(engine: &dyn PipelineTestEngine) {
    test_ft(
        engine,
        &[
            FtTestRound::without_checkpoint(0),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::without_checkpoint(0),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
        ],
    );
}

#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn ft_initially_zero_with_checkpoint(engine: &dyn PipelineTestEngine) {
    test_ft(
        engine,
        &[
            FtTestRound::with_checkpoint(0),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::without_checkpoint(0),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
        ],
    );
}

fn add_output(mut config: PipelineConfig) -> PipelineConfig {
    let tmpfile = NamedTempFile::new().unwrap();
    println!("adding output to {}", tmpfile.path().display());

    let output_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": {
            "name": "file_output",
            "config": {
                "path": tmpfile.path(),
            }
        },
        "format": {
            "name": "csv",
            "config": {}
        }
    }))
    .unwrap();

    config
        .outputs
        .insert(Cow::Borrowed("test_output2"), output_config);
    config
}

fn add_input(mut config: PipelineConfig) -> PipelineConfig {
    let input_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {
            "name": "file_input",
            "config": {
                "path": "/dev/null",
                "follow": true
            }
        },
        "format": {
            "name": "csv"
        }
    }))
    .unwrap();

    config
        .inputs
        .insert(Cow::Borrowed("test_input2"), input_config);
    config
}

fn remove_output(mut config: PipelineConfig) -> PipelineConfig {
    config.outputs.remove(&Cow::Borrowed("test_output2"));
    config
}

#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn ft_modified_connectors(engine: &dyn PipelineTestEngine) {
    test_ft(
        engine,
        &[
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500).with_modify_config(add_output),
            FtTestRound::without_checkpoint(2500).with_modify_config(remove_output),
            FtTestRound::with_checkpoint(2500).with_modify_config(add_input),
            FtTestRound::without_checkpoint(2500),
            FtTestRound::with_checkpoint(2500),
            FtTestRound::without_checkpoint(2500),
        ],
    );
}

/// Verifies that a `send_snapshot: true` output connector delivers the
/// snapshot exactly once across the pipeline's lifetime.
///
/// If the `snapshot_sent` flag were not persisted in the checkpoint, the
/// connector would re-send the full snapshot every time the pipeline
/// restarts, which would overwrite the file with the cumulative view state
/// (all records so far) instead of just the new records produced since the
/// last checkpoint. The assertion below catches that regression: in every
/// round after the first, the file must contain only records in
/// `checkpointed_records..total_records`.
///
/// Round 0 is handled separately because that is the one round where the
/// (empty) snapshot is sent.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn ft_send_snapshot_delivered_once(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();

    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();

    let input_path = tempdir_path.join("input.csv");
    let output_path = tempdir_path.join("output.csv");

    // Pre-create the (empty) input file so `file_input` can open it on the
    // first start; the connector keeps the file open in follow mode and we
    // append new rows at the start of each round.
    File::create_new(&input_path).unwrap();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": {
            "path": storage_dir,
        },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": input_path.display().to_string(),
                        "follow": true,
                    },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "send_snapshot": true,
                "transport": {
                    "name": "file_output",
                    "config": {
                        "path": output_path.display().to_string(),
                    },
                },
                "format": { "name": "csv", "config": {} },
            },
        },
    }))
    .unwrap();

    // Three rounds, each appending 500 records and taking a checkpoint.
    let rounds: &[usize] = &[500, 500, 500];
    let mut total_records = 0usize;
    let mut checkpointed_records = 0usize;

    for (round, n_records) in rounds.iter().copied().enumerate() {
        let input_file = File::options().append(true).open(&input_path).unwrap();
        let mut writer = CsvWriterBuilder::new()
            .has_headers(false)
            .from_writer(&input_file);
        for id in total_records..total_records + n_records {
            writer.serialize(for_id(id)).unwrap();
        }
        writer.flush().unwrap();
        total_records += n_records;

        let controller = engine
            .controller(
                &identity(&[Some("output")]),
                &config,
                Box::new(|e, _| panic!("error: {e}")),
            )
            .unwrap();
        controller.start();

        wait(|| !controller.is_replaying(), 10_000).unwrap();
        wait_for_records(&controller, &[total_records]);
        controller.checkpoint().unwrap();
        controller.stop().unwrap();

        if round == 0 {
            // Round 0: the initial snapshot carries every record seen so
            // far, so the file must reflect the full cumulative state.
            check_file_contents(&output_path, 0..total_records);
        } else {
            // Round 1+: snapshot was already delivered in round 0 and
            // checkpointed as `snapshot_sent = true`. The restarted
            // connector truncates the file (FileOutputEndpoint opens with
            // File::create) and then writes only the delta records emitted
            // during this round. If the checkpoint-aware guard regressed
            // and the snapshot were re-sent, we would see all
            // `0..total_records` records here instead.
            check_file_contents(&output_path, checkpointed_records..total_records);
        }
        checkpointed_records = total_records;
    }
}

/// Verifies that flipping `send_snapshot` from `false` to `true` across a
/// checkpoint restart re-delivers the full snapshot as the first batch
/// the connector sees after restart, before any new deltas. Models the
/// realistic scenario where a user decides after the fact that a sink
/// needs a snapshot, edits the config, and restarts the pipeline.
///
/// Three rounds:
/// * Round 0 (`send_snapshot: false`, 500 records in) -- only deltas land
///   in the file; no snapshot is emitted.
/// * Round 1 (`send_snapshot: true`, no new input) -- the flag flip counts
///   as a connector modification, so the snapshot is re-delivered; the
///   file is repopulated with the full view state.
/// * Round 2 (`send_snapshot: true` unchanged, 500 more records) -- the
///   snapshot is not re-sent; only the new deltas reach the file.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn ft_send_snapshot_resent_on_flag_flip(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();

    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();

    let input_path = tempdir_path.join("input.csv");
    let output_path = tempdir_path.join("output.csv");
    File::create_new(&input_path).unwrap();

    fn build_config(
        input_path: &Path,
        output_path: &Path,
        storage_dir: &Path,
        send_snapshot: bool,
    ) -> PipelineConfig {
        serde_json::from_value(json!({
            "name": "test",
            "workers": 4,
            "storage_config": { "path": storage_dir },
            "storage": true,
            "fault_tolerance": {},
            "clock_resolution_usecs": null,
            "inputs": {
                "test_input1": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "file_input",
                        "config": {
                            "path": input_path.display().to_string(),
                            "follow": true,
                        },
                    },
                    "format": { "name": "csv" },
                },
            },
            "outputs": {
                "test_output1": {
                    "stream": "test_output1",
                    "send_snapshot": send_snapshot,
                    "transport": {
                        "name": "file_output",
                        "config": {
                            "path": output_path.display().to_string(),
                        },
                    },
                    "format": { "name": "csv", "config": {} },
                },
            },
        }))
        .unwrap()
    }

    let run_round = |config: &PipelineConfig, expected_total: usize| {
        let controller = engine
            .controller(
                &identity(&[Some("output")]),
                config,
                Box::new(|e, _| panic!("error: {e}")),
            )
            .unwrap();
        controller.start();
        wait(|| !controller.is_replaying(), 10_000).unwrap();
        wait_for_records(&controller, &[expected_total]);
        controller.checkpoint().unwrap();
        controller.stop().unwrap();
    };

    // `run_round` passes an expected total `transmitted_records` count
    // straight to `wait_for_records`. That counter is persisted across
    // checkpoints (see `CheckpointOutputEndpointMetrics`), so every record
    // the connector emits across all rounds contributes cumulatively.

    // Round 0: send_snapshot=false, push 500 records. Only deltas hit the
    // file; cumulative transmitted = 500.
    {
        let mut writer = CsvWriterBuilder::new()
            .has_headers(false)
            .from_writer(File::options().append(true).open(&input_path).unwrap());
        for id in 0..500 {
            writer.serialize(for_id(id)).unwrap();
        }
        writer.flush().unwrap();
    }
    let config_off = build_config(&input_path, &output_path, &storage_dir, false);
    run_round(&config_off, 500);
    check_file_contents(&output_path, 0..500);

    // Round 1: flip send_snapshot to true with no new input. Changing the
    // field makes pipeline_diff classify the connector as modified, which
    // overrides the checkpointed `snapshot_sent=true` back to `false`, so
    // the initial snapshot fires again as the first (and only) batch on
    // the queue. The output file starts empty here because
    // `FileOutputEndpoint::new` opens the path with `File::create` (which
    // truncates) on every controller startup, and the fresh snapshot
    // writes 0..500 into it. Cumulative transmitted jumps to 1000. If the
    // modified-connector path did not clear `snapshot_sent`, nothing
    // would land in the file on this restart and transmitted would stay
    // at 500.
    let config_on = build_config(&input_path, &output_path, &storage_dir, true);
    assert_ne!(
        config_off, config_on,
        "flipping send_snapshot must actually change the config so pipeline_diff classifies it as modified"
    );
    run_round(&config_on, 1000);
    check_file_contents(&output_path, 0..500);

    // Round 2: send_snapshot=true unchanged, append 500 more records. The
    // snapshot_sent flag was set to true at the end of round 1, so the
    // snapshot does not fire again; only the new delta records 500..1000
    // hit the file on this restart (cumulative transmitted 1500).
    {
        let mut writer = CsvWriterBuilder::new()
            .has_headers(false)
            .from_writer(File::options().append(true).open(&input_path).unwrap());
        for id in 500..1000 {
            writer.serialize(for_id(id)).unwrap();
        }
        writer.flush().unwrap();
    }
    run_round(&config_on, 1500);
    check_file_contents(&output_path, 500..1000);
}

/// The other half of `ControllerInner::shutdown_token`: an ordinary stop cancels the
/// shutdown signal without any help from the DBSP runtime.
#[engine_test]
pub fn stop_cancels_the_shutdown_signal(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let temp_output = NamedTempFile::new().unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "clock_resolution_usecs": null,
        "inputs": {},
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "file_output",
                    "config": { "path": temp_output.path() },
                },
                "format": { "name": "csv" },
            },
        },
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    assert!(!controller.inner.shutdown_token().is_cancelled());

    // Checked right after `initiate_stop`, which cancels the signal before it
    // returns.  Waiting for `stop` to join the circuit thread would let the
    // circuit's own kill cancel it and hide a missing cancel here.
    controller.initiate_stop();
    assert!(controller.inner.shutdown_token().is_cancelled());

    controller.stop().unwrap();
}

/// End-to-end: modified `send_snapshot: true` delta sink delivers its
/// snapshot on a restart that never calls `start()` (stays paused).
#[cfg(feature = "with-deltalake")]
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn ft_send_snapshot_delta_delivered_while_paused(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();
    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    let delta_dir = tempdir_path.join("delta_output");
    let delta_uri = format!("file://{}", delta_dir.display());
    File::create_new(&input_path).unwrap();

    fn build_config(
        input_path: &Path,
        delta_uri: &str,
        storage_dir: &Path,
        send_snapshot: bool,
    ) -> PipelineConfig {
        serde_json::from_value(json!({
            "name": "test",
            "workers": 4,
            "storage_config": { "path": storage_dir },
            "storage": true,
            "fault_tolerance": {},
            "clock_resolution_usecs": null,
            "inputs": {
                "test_input1": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "file_input",
                        "config": {
                            "path": input_path.display().to_string(),
                            "follow": true,
                        },
                    },
                    "format": { "name": "csv" },
                },
            },
            "outputs": {
                "test_output1": {
                    "stream": "test_output1",
                    "send_snapshot": send_snapshot,
                    "transport": {
                        "name": "delta_table_output",
                        "config": {
                            "uri": delta_uri,
                            "mode": "truncate",
                        },
                    },
                },
            },
        }))
        .unwrap()
    }

    // Round 0: send_snapshot=false; push 500 records. The delta sink writes
    // them as CDC inserts via the normal delta path. Checkpoint, stop.
    {
        let mut writer = CsvWriterBuilder::new()
            .has_headers(false)
            .from_writer(File::options().append(true).open(&input_path).unwrap());
        for id in 0..500 {
            writer.serialize(for_id(id)).unwrap();
        }
        writer.flush().unwrap();
    }
    let config_off = build_config(&input_path, &delta_uri, &storage_dir, false);
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config_off,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    wait(|| !controller.is_replaying(), 10_000).unwrap();
    wait_for_records(&controller, &[500]);
    controller.checkpoint().unwrap();
    controller.stop().unwrap();

    // Round 1: flip send_snapshot=true and restart, but do NOT call
    // `controller.start()`: the pipeline stays in the default `Paused`
    // state. The connector definition changed, so `is_snapshot_pending`
    // becomes true; with the fix, registration requests a step that fires
    // even while paused and delivers the snapshot (500 records) to the
    // truncated delta table. `transmitted_records` should reach 1000
    // (500 carried over from the checkpoint seed + 500 from the snapshot).
    let config_on = build_config(&input_path, &delta_uri, &storage_dir, true);
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config_on,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    // Notably: no `controller.start()`, so the pipeline stays paused.
    wait_for_records(&controller, &[1000]);
    controller.stop().unwrap();
}

/// Configuration for the output-connector pause tests: one input file feeding a
/// view with two output connectors, `test_output1` and `test_output2`.  The
/// tests pause `test_output1`; `test_output2` keeps running and shows what the
/// pipeline produced meanwhile.
fn output_pause_config(
    input_path: &Path,
    output1_path: &Path,
    output2_path: &Path,
    storage_dir: &Path,
    output1_paused: bool,
) -> PipelineConfig {
    let output = |path: &Path, paused: bool| {
        json!({
            "stream": "test_output1",
            "paused": paused,
            "transport": {
                "name": "file_output",
                "config": { "path": path.display().to_string() },
            },
            "format": { "name": "csv", "config": {} },
        })
    };
    serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": input_path.display().to_string(),
                        "follow": true,
                    },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {
            "test_output1": output(output1_path, output1_paused),
            "test_output2": output(output2_path, false),
        },
    }))
    .unwrap()
}

/// Starts a controller for [output_pause_config].
fn start_output_pause_controller(
    engine: &dyn PipelineTestEngine,
    config: &PipelineConfig,
) -> Controller {
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    wait(|| !controller.is_replaying(), 10_000).unwrap();
    controller
}

/// Appends the records with ids in `ids` to the input file.
/// Appends the CSV records of the rows with `ids` to the file at `input_path`.
pub(crate) fn append_input(input_path: &Path, ids: Range<usize>) {
    let mut writer = csv::WriterBuilder::new()
        .has_headers(false)
        .from_writer(File::options().append(true).open(input_path).unwrap());
    for id in ids {
        writer.serialize(for_id(id)).unwrap();
    }
    writer.flush().unwrap();
}

/// Returns the metrics of output endpoint `endpoint_name`.
pub(crate) fn output_endpoint_metrics(
    controller: &Controller,
    endpoint_name: &str,
) -> ExternalOutputEndpointMetrics {
    let endpoint_id = controller
        .inner
        .output_endpoint_id_by_name(endpoint_name)
        .unwrap();
    controller
        .status()
        .output_status()
        .get(&endpoint_id)
        .unwrap()
        .metrics
        .to_api_type()
}

/// A paused output connector drops the output it receives on the floor: the
/// records never reach its sink and its `transmitted_records` stops advancing.
/// The output is still accounted as processed, so the pipeline's progress does
/// not depend on a paused connector, and the connector queues nothing while it
/// is paused.
///
/// Output produced while the connector was paused is gone for good: starting it
/// again resumes with the next output the pipeline produces.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn output_connector_pause_drops_output(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();
    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    let output1_path = tempdir_path.join("output1.csv");
    let output2_path = tempdir_path.join("output2.csv");
    File::create_new(&input_path).unwrap();

    let config = output_pause_config(
        &input_path,
        &output1_path,
        &output2_path,
        &storage_dir,
        false,
    );

    append_input(&input_path, 0..100);
    let controller = start_output_pause_controller(engine, &config);
    wait_for_records(&controller, &[100, 100]);
    assert!(
        !controller
            .is_output_endpoint_paused("test_output1")
            .unwrap()
    );

    // Pause `test_output1` and feed the pipeline another 100 records. Only
    // `test_output2` receives them; `wait_for_records` fails the test if
    // `test_output1` transmits any of them.
    controller.pause_output_endpoint("test_output1").unwrap();
    assert!(
        controller
            .is_output_endpoint_paused("test_output1")
            .unwrap()
    );
    append_input(&input_path, 100..200);
    wait_for_records(&controller, &[100, 200]);

    // The dropped output still counts as processed. `wait_for_records` returned
    // when the running connector transmitted its last record, and the two
    // connectors drain independently, so wait for the paused one to get there
    // rather than sampling it at that instant.
    let processed = controller
        .status()
        .global_metrics
        .num_total_processed_records();
    wait(
        || {
            output_endpoint_metrics(&controller, "test_output1").total_processed_input_records
                == processed
        },
        10_000,
    )
    .unwrap();

    // Nothing accumulates in the paused connector's queue: the entries it
    // receives carry no records.
    let paused = output_endpoint_metrics(&controller, "test_output1");
    assert_eq!(paused.queued_records, 0);
    assert_eq!(paused.transmitted_records, 100);

    // Start the connector again: it picks up with the output produced from now
    // on. The records dropped while it was paused never arrive.
    controller.start_output_endpoint("test_output1").unwrap();
    assert!(
        !controller
            .is_output_endpoint_paused("test_output1")
            .unwrap()
    );
    append_input(&input_path, 200..300);
    wait_for_records(&controller, &[200, 300]);
    controller.stop().unwrap();

    check_file_ids(&output1_path, (0..100).chain(200..300));
    check_file_contents(&output2_path, 0..300);
}

/// A connector configured with `paused: true` starts out paused and transmits
/// nothing until it is started.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn output_connector_paused_on_startup(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();
    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    let output1_path = tempdir_path.join("output1.csv");
    let output2_path = tempdir_path.join("output2.csv");
    File::create_new(&input_path).unwrap();

    let config = output_pause_config(
        &input_path,
        &output1_path,
        &output2_path,
        &storage_dir,
        true,
    );

    append_input(&input_path, 0..100);
    let controller = start_output_pause_controller(engine, &config);
    assert!(
        controller
            .is_output_endpoint_paused("test_output1")
            .unwrap()
    );
    wait_for_records(&controller, &[0, 100]);

    controller.start_output_endpoint("test_output1").unwrap();
    append_input(&input_path, 100..200);
    wait_for_records(&controller, &[100, 200]);
    controller.stop().unwrap();

    check_file_ids(&output1_path, 100..200);
    check_file_contents(&output2_path, 0..200);
}

/// Pausing a connector flushes what its output buffer already holds. Those
/// updates were produced before the pause, so they are still owed to the sink,
/// and the pipeline's progress counter for the endpoint waits on them.
///
/// Nothing else would flush them: a paused connector receives no more output to
/// grow the buffer past its size limit, and the time limit is not configured
/// here (nor by default).
#[engine_test(requires(Storage, FaultTolerance))]
pub fn output_connector_pause_flushes_the_output_buffer(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();
    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    let output1_path = tempdir_path.join("output1.csv");
    let output2_path = tempdir_path.join("output2.csv");
    File::create_new(&input_path).unwrap();

    let mut config = output_pause_config(
        &input_path,
        &output1_path,
        &output2_path,
        &storage_dir,
        false,
    );
    config
        .outputs
        .get_mut("test_output1")
        .unwrap()
        .connector_config
        .output_buffer_config
        .enable_output_buffer = true;

    // The buffered connector holds its output; the unbuffered one shows that
    // the pipeline produced it.
    append_input(&input_path, 0..100);
    let controller = start_output_pause_controller(engine, &config);
    wait_for_records(&controller, &[0, 100]);

    // Pausing flushes the buffer.
    controller.pause_output_endpoint("test_output1").unwrap();
    wait_for_records(&controller, &[100, 100]);

    // Output produced from now on is dropped, and the endpoint keeps up with
    // the pipeline instead of stalling behind a buffer that never flushes.
    append_input(&input_path, 100..200);
    wait_for_records(&controller, &[100, 200]);
    let processed = controller
        .status()
        .global_metrics
        .num_total_processed_records();
    wait(
        || {
            let paused = output_endpoint_metrics(&controller, "test_output1");
            paused.total_processed_input_records == processed && paused.buffered_records == 0
        },
        10_000,
    )
    .unwrap();

    controller.stop().unwrap();
    check_file_contents(&output1_path, 0..100);
    check_file_contents(&output2_path, 0..200);
}

/// A step of an open transaction that follows the initial snapshot must not
/// move the processed counts of a buffered endpoint back.
#[engine_test]
pub fn buffered_output_keeps_snapshot_counts_during_transaction(engine: &dyn PipelineTestEngine) {
    check_buffered_output_counts_during_transaction(engine, true);
}

/// A step of an open transaction that is the first step of a buffered
/// endpoint must not move its processed counts back.
#[engine_test]
pub fn buffered_output_keeps_initial_counts_during_transaction(engine: &dyn PipelineTestEngine) {
    check_buffered_output_counts_during_transaction(engine, false);
}

/// Takes a checkpoint after the buffered endpoint transmits all input records.
pub(crate) fn checkpoint_buffered_output(
    engine: &dyn PipelineTestEngine,
    dir: &Path,
    records: usize,
) -> (Controller, PipelineConfig) {
    init_test_logger();
    let input = dir.join("input.csv");
    File::create_new(&input).unwrap();
    append_input(&input, 0..records);
    let storage = dir.join("storage");
    create_dir(&storage).unwrap();
    let mut config = output_pause_config(
        &input,
        &dir.join("output1.csv"),
        &dir.join("output2.csv"),
        &storage,
        false,
    );
    config.outputs.remove("test_output2");
    config.program_ir = Some(Arc::new(crate::server::test_http_helpers::test_program_ir(
        "output",
    )));
    let buffer = &mut config
        .outputs
        .get_mut("test_output1")
        .unwrap()
        .connector_config
        .output_buffer_config;
    buffer.enable_output_buffer = true;
    buffer.max_output_buffer_size_records = records;
    let controller = start_output_pause_controller(engine, &config);
    wait(
        || {
            output_endpoint_metrics(&controller, "test_output1").total_processed_input_records
                == records as u64
        },
        OUTPUT_TIMEOUT_MS,
    )
    .expect("the endpoint did not process the input");
    let (sender, receiver) = mpsc::channel();
    controller.start_checkpoint(Box::new(move |result| {
        let _ = sender.send(result);
    }));
    let checkpoint = receiver
        .recv_timeout(Duration::from_millis(OUTPUT_TIMEOUT_MS))
        .expect("the checkpoint did not finish")
        .unwrap();
    assert_eq!(
        checkpoint.output_statistics["test_output1"].transmitted_records,
        records as u64
    );
    (controller, config)
}

/// An output thread with a buffer starts with the counts of its endpoint.
///
/// A step of an open transaction carries no counts, so the thread reports the
/// counts of the buffer for it. If the buffer of a new thread started at zero,
/// such a first step would move the counts of the endpoint back, for example
/// below the counts from a checkpoint.
#[engine_test]
pub fn buffered_output_thread_starts_with_endpoint_counts(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    // No clock, so the circuit takes no step that could change the counts.
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &TestCircuit::identity(relation()),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    // Register an endpoint, for its counters.  The test runs its own output
    // thread on them, with a queue that only the test fills.
    let output_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap();
    controller
        .add_output_endpoint(
            "test_output1",
            &output_config,
            Box::new(DiscardOutputEndpoint),
            None,
        )
        .unwrap();
    wait_for_earlier_commands(&controller);
    let endpoint_id = controller
        .inner
        .output_endpoint_id_by_name("test_output1")
        .unwrap();

    // Counts as the endpoint has them after a start from a checkpoint.
    let counts = super::stats::ProcessedRecords {
        total_processed_input_records: 5,
        total_processed_steps: 7,
    };
    let status = &controller.inner.status;
    status.enqueue_batch(endpoint_id, 0);
    status.output_batch(
        endpoint_id,
        Some(counts),
        0,
        &controller.inner.circuit_thread_unparker,
    );

    // One step of an open transaction: no data and no counts.
    let queue = Arc::new(BatchQueue::new());
    status.enqueue_batch(endpoint_id, 0);
    queue.push(BatchQueueEntry {
        step: 8,
        transaction: 8,
        batch_type: OutputBatchType::Delta,
        data: None,
        processed_records: None,
        replayed: false,
    });

    let buffer_config: OutputBufferConfig = serde_json::from_value(json!({
        "enable_output_buffer": true,
        "max_output_buffer_size_records": 1_000_000,
    }))
    .unwrap();
    let parker = Parker::new();
    let unparker = parker.unparker().clone();
    let disconnect = Arc::new(AtomicBool::new(false));
    let thread = thread::spawn({
        let queue = queue.clone();
        let disconnect = disconnect.clone();
        let inner = controller.inner.clone();
        move || {
            let source = QueuedOutput::new(
                endpoint_id,
                "test_output1",
                buffer_config,
                queue,
                inner.status.clone(),
                inner.circuit_thread_unparker.clone(),
            );
            ControllerInner::output_thread_func(
                endpoint_id,
                "test_output1".to_string(),
                Box::new(source),
                Box::new(NullEncoder),
                parker,
                disconnect,
                inner,
            )
        }
    });

    // The thread reports an entry before it looks at `disconnect` again.
    wait(|| queue.is_empty(), OUTPUT_TIMEOUT_MS).expect("the thread did not take the step");
    disconnect.store(true, Ordering::Release);
    unparker.unpark();
    thread.join().unwrap();

    let after = output_endpoint_metrics(&controller, "test_output1");
    assert_eq!(
        (
            after.total_processed_input_records,
            after.total_processed_steps
        ),
        (5, 7)
    );
    // The seed and the step are both out of the queue.
    assert_eq!(after.queued_batches, 0);
    controller.stop().unwrap();
}

/// The first step of an open transaction after a replay keeps the record
/// count of the replay, which does not use the buffer.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn buffered_output_keeps_replayed_counts_during_transaction(engine: &dyn PipelineTestEngine) {
    let dir = TempDir::new().unwrap();
    let (controller, config) = checkpoint_buffered_output(engine, dir.path(), 2);
    let input = dir.path().join("input.csv");

    // Leave one record in the journal. Its commit is too small to flush the buffer.
    append_input(&input, 2..3);
    wait(
        || output_endpoint_metrics(&controller, "test_output1").buffered_records == 1,
        OUTPUT_TIMEOUT_MS,
    )
    .expect("the endpoint did not buffer the third record");
    controller.stop().unwrap();

    let controller = start_output_pause_controller(engine, &config);
    wait(
        || output_endpoint_metrics(&controller, "test_output1").total_processed_input_records == 3,
        OUTPUT_TIMEOUT_MS,
    )
    .expect("the endpoint did not send the replayed record");
    controller.start_transaction().unwrap();
    check_buffered_transaction_counts(&controller, &input, 3);
    controller.stop().unwrap();
}

/// Commits record `records` in the open transaction and checks that
/// `test_output1` buffers it and keeps its count of `records` records.
fn check_buffered_transaction_counts(controller: &Controller, input: &Path, records: usize) {
    let metrics = || output_endpoint_metrics(controller, "test_output1");
    let steps_before = metrics().total_processed_steps;
    append_input(input, records..records + 1);
    wait_for_processed_records(controller, records + 1);
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();

    // The commit enters the buffer after the endpoint reports the empty
    // transaction step. It is too small to flush the buffer.
    wait(|| metrics().buffered_records == 1, OUTPUT_TIMEOUT_MS)
        .expect("the endpoint did not buffer the record of the transaction");
    let after = metrics();
    assert_eq!(
        (
            after.transmitted_records,
            after.total_processed_input_records
        ),
        (records as u64, records as u64)
    );
    // The buffer did not flush, so a lower count of steps is an old count.
    assert!(after.total_processed_steps >= steps_before);
}

/// The output of a replayed transaction does not use the output buffer
/// (issue #8318).
///
/// The sink has the insert of the first transaction when the pipeline stops.
/// If the replay put both transactions in the buffer, the delete would cancel
/// the insert there, and the sink would keep the row.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn replayed_output_bypasses_output_buffer(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let dir = TempDir::new().unwrap();
    let input = dir.path().join("input.json");
    let output = dir.path().join("output1.csv");
    let mut config = unflushed_buffer_config(dir.path(), &input);
    config
        .inputs
        .get_mut("test_input1")
        .unwrap()
        .connector_config
        .format = Some(
        serde_json::from_value(json!({
            "name": "json",
            "config": { "update_format": "insert_delete" },
        }))
        .unwrap(),
    );
    let update = |op: &str| {
        let row = json!({ "id": 0, "b": false, "i": null, "s": "" });
        let mut file = File::options().append(true).open(&input).unwrap();
        writeln!(file, "{}", json!({ op: row })).unwrap();
    };

    let controller = start_output_pause_controller(engine, &config);
    let metrics = || output_endpoint_metrics(&controller, "test_output1");
    update("insert");
    wait(|| metrics().buffered_records == 1, OUTPUT_TIMEOUT_MS)
        .expect("the endpoint did not buffer the insert");
    // A pause flushes the buffer, so the sink gets the insert.  Wait for the
    // buffer count to go back to zero, so that the next wait sees the delete.
    controller.pause_output_endpoint("test_output1").unwrap();
    wait(
        || {
            let metrics = metrics();
            metrics.transmitted_records == 1 && metrics.buffered_records == 0
        },
        OUTPUT_TIMEOUT_MS,
    )
    .expect("the endpoint did not flush the insert");
    controller.start_output_endpoint("test_output1").unwrap();
    update("delete");
    wait(|| metrics().buffered_records == 1, OUTPUT_TIMEOUT_MS)
        .expect("the endpoint did not buffer the delete");
    controller.stop().unwrap();
    let weights = || {
        let updates = read::csv_updates(&relation(), &std::fs::read(&output).unwrap()).unwrap();
        updates.weights().to_vec()
    };
    assert_eq!(weights(), [1]);

    // The file sink starts a new file.  The replay sends the insert again,
    // then the delete.
    let controller = start_output_pause_controller(engine, &config);
    let metrics = || output_endpoint_metrics(&controller, "test_output1");
    wait(|| metrics().transmitted_records == 2, OUTPUT_TIMEOUT_MS)
        .expect("the endpoint did not send the replayed transactions");
    assert_eq!(metrics().buffered_records, 0);
    controller.stop().unwrap();
    assert_eq!(weights(), [1, -1]);
}

/// Returns [output_pause_config] with `test_output1` only, which writes
/// `output1.csv` in `dir`, and makes the empty input file `input`.  The limits
/// of the output buffer are too large to flush it.
fn unflushed_buffer_config(dir: &Path, input: &Path) -> PipelineConfig {
    File::create_new(input).unwrap();
    let storage = dir.join("storage");
    create_dir(&storage).unwrap();
    let mut config = output_pause_config(
        input,
        &dir.join("output1.csv"),
        &dir.join("output2.csv"),
        &storage,
        false,
    );
    config.outputs.remove("test_output2");
    config
        .outputs
        .get_mut("test_output1")
        .unwrap()
        .connector_config
        .output_buffer_config = serde_json::from_value(json!({
        "enable_output_buffer": true,
        "max_output_buffer_time_millis": 3_600_000,
        "max_output_buffer_size_records": 1_000_000,
    }))
    .unwrap();
    config
}

/// A replayed transaction can have a commit of several steps.  The engine
/// gives the output of a transaction in one batch, with the last step of the
/// commit.  Here the commit runs after the last step of the journal, and the
/// batch does not use the output buffer.
#[engine_test(requires(Storage, FaultTolerance, ChunkedCommit))]
pub fn replayed_multi_step_commit_bypasses_output_buffer(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    const RECORDS: usize = 100;
    let dir = TempDir::new().unwrap();
    let input = dir.path().join("input.csv");
    let mut config = unflushed_buffer_config(dir.path(), &input);
    // A commit processes one chunk of this many records per step.
    config.global.dev_tweaks =
        serde_json::from_value(json!({ "splitter_chunk_size_records": 1 })).unwrap();
    config.outputs.get_mut("test_output1").unwrap().stream = "passthrough".into();
    let circuit = TestCircuit::Aggregate {
        relation: relation(),
        n_keys: 16,
    };
    let start = || {
        let controller = engine
            .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
            .unwrap();
        controller.start();
        wait(|| !controller.is_replaying(), OUTPUT_TIMEOUT_MS).unwrap();
        controller
    };

    // The first run keeps the output of the transaction in the buffer.
    let controller = start();
    let metrics = || output_endpoint_metrics(&controller, "test_output1");
    controller.start_transaction().unwrap();
    append_input(&input, 0..RECORDS);
    wait_for_processed_records(&controller, RECORDS);
    // The hook runs after a step of the commit that does not complete it.
    let several_steps = Arc::new(AtomicBool::new(false));
    *controller.inner.commit_step_hook.lock().unwrap() = Some(Box::new({
        let several_steps = several_steps.clone();
        move |_| several_steps.store(true, Ordering::Release)
    }));
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    wait(
        || metrics().buffered_records == RECORDS as u64,
        OUTPUT_TIMEOUT_MS,
    )
    .expect("the endpoint did not buffer the transaction");
    assert!(
        several_steps.load(Ordering::Acquire),
        "the commit took one step, so the test does not replay a commit of several steps"
    );
    controller.stop().unwrap();

    let controller = start();
    let metrics = || output_endpoint_metrics(&controller, "test_output1");
    wait(
        || metrics().transmitted_records == RECORDS as u64,
        OUTPUT_TIMEOUT_MS,
    )
    .expect("the endpoint did not send the replayed transaction");
    assert_eq!(metrics().buffered_records, 0);
    controller.stop().unwrap();
    let output = std::fs::read(dir.path().join("output1.csv")).unwrap();
    let updates = read::csv_updates(&relation(), &output).unwrap();
    assert_eq!(updates.weights(), vec![1; RECORDS]);
}

/// The journal can end in an open transaction.  The replay commits it after
/// the last step of the journal, and its output does not use the output
/// buffer.  The buffer is in use again for the output that follows.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn replayed_open_transaction_bypasses_output_buffer(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let dir = TempDir::new().unwrap();
    let input = dir.path().join("input.csv");
    let config = unflushed_buffer_config(dir.path(), &input);

    // The journal gets one step of a transaction and no commit.
    let controller = start_output_pause_controller(engine, &config);
    controller.start_transaction().unwrap();
    append_input(&input, 0..1);
    wait_for_processed_records(&controller, 1);
    controller.stop().unwrap();

    let controller = start_output_pause_controller(engine, &config);
    let metrics = || output_endpoint_metrics(&controller, "test_output1");
    wait(|| metrics().transmitted_records == 1, OUTPUT_TIMEOUT_MS)
        .expect("the endpoint did not send the replayed transaction");
    assert_eq!(metrics().buffered_records, 0);

    append_input(&input, 1..2);
    wait(|| metrics().buffered_records == 1, OUTPUT_TIMEOUT_MS)
        .expect("the endpoint did not buffer the output after the replay");
    assert_eq!(metrics().transmitted_records, 1);
    controller.stop().unwrap();
}

/// A buffered endpoint keeps the counts from its deferred snapshot during an open transaction.
#[engine_test]
pub fn buffered_output_keeps_deferred_snapshot_counts_during_transaction(
    engine: &dyn PipelineTestEngine,
) {
    let (controller, feeder, _) = start_api_transaction_test(engine, false);
    // Adding the paused endpoint requests the step that reads the first record.
    push_records(&feeder, 0..1);
    let config = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv" },
        "paused": true,
        "send_snapshot": true,
        "enable_output_buffer": true,
    }))
    .unwrap();
    controller
        .add_output_endpoint("out", &config, Box::new(DiscardOutputEndpoint), None)
        .unwrap();
    let metrics = || output_endpoint_metrics(&controller, "out");
    wait(
        || metrics().total_processed_input_records == 1,
        OUTPUT_TIMEOUT_MS,
    )
    .expect("the paused endpoint did not process the first record");
    assert_eq!(metrics().transmitted_records, 0);

    // Starting the endpoint requests a step. Its snapshot includes both records.
    push_records(&feeder, 1..2);
    controller.start_output_endpoint("out").unwrap();
    wait(
        || {
            let endpoint = metrics();
            endpoint.transmitted_records == 2
                && endpoint.total_processed_input_records == 2
                && endpoint.total_processed_steps
                    == controller.status().committed().total_processed_steps
        },
        OUTPUT_TIMEOUT_MS,
    )
    .expect("the endpoint did not deliver the deferred snapshot");
    check_next_transaction_counts(&controller, &feeder, 2);
    controller.stop().unwrap();
}

/// Adds a buffered endpoint after one committed step, with or without a
/// snapshot, and checks its counts after a step of an open transaction.
fn check_buffered_output_counts_during_transaction(
    engine: &dyn PipelineTestEngine,
    send_snapshot: bool,
) {
    let (controller, feeder, _) = start_api_transaction_test(engine, false);
    push_records(&feeder, 0..1);
    controller.request_step();
    wait_for_processed_records(&controller, 1);
    // Let the circuit finish distributing the committed step before the endpoint joins.
    wait_for_earlier_commands(&controller);

    let config = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
        "send_snapshot": send_snapshot,
        "enable_output_buffer": true,
    }))
    .unwrap();
    controller
        .add_output_endpoint("out", &config, Box::new(DiscardOutputEndpoint), None)
        .unwrap();
    let metrics = || output_endpoint_metrics(&controller, "out");
    wait(
        || {
            let endpoint = metrics();
            endpoint.transmitted_records == u64::from(send_snapshot)
                && endpoint.total_processed_input_records == 1
                && endpoint.total_processed_steps
                    == controller.status().committed().total_processed_steps
        },
        OUTPUT_TIMEOUT_MS,
    )
    .unwrap();
    check_next_transaction_counts(&controller, &feeder, 1);
    controller.stop().unwrap();
}

/// Checks both counts after an open transaction takes one more input record.
fn check_next_transaction_counts(
    controller: &Controller,
    feeder: &TransactionalInputEndpoint,
    next_id: usize,
) {
    let metrics = || output_endpoint_metrics(controller, "out");
    let before = metrics();

    controller.start_transaction().unwrap();
    push_records(feeder, next_id..next_id + 1);
    controller.request_step();
    wait_for_processed_records(controller, next_id + 1);
    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();

    // The commit enters the buffer after the output thread reports the empty transaction step.
    wait(|| metrics().buffered_records == 1, OUTPUT_TIMEOUT_MS).unwrap();
    let after = metrics();
    assert_eq!(
        (
            after.total_processed_input_records,
            after.total_processed_steps
        ),
        (
            before.total_processed_input_records,
            before.total_processed_steps
        ),
    );
}

/// An output endpoint records the transaction it was created during only
/// after it enables its stream's accumulator.  Recording it first would let a
/// transaction that starts in between miss the enable, and yet reach the
/// endpoint as if its output were complete.
///
/// The view is not materialized, because a materialized view's accumulator
/// is always enabled.
#[engine_test]
pub fn output_endpoint_records_transaction_after_enable(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": {},
        "outputs": {},
    }))
    .unwrap();
    let circuit = TestCircuit::Identity {
        relation: relation(),
        persistent_output_ids: vec![None],
        input_properties: Vec::new(),
        materialized: false,
        persistent_ids: true,
        table_version: 0,
        attribute_defaults: BTreeMap::new(),
    };
    let controller = engine
        .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    let catalog = controller.catalog().clone();
    let enable_count = &catalog
        .output_handles(&SqlIdentifier::from("test_output1"))
        .unwrap()
        .enable_count;
    assert!(!enable_count.is_enabled());

    let endpoint = OutputEndpointDescr::new(
        "endpoint",
        "test_output1",
        false,
        false,
        false,
        false,
        None,
        Parker::new().unparker().clone(),
    );
    let mut outputs = controller.inner.outputs.write().unwrap();
    outputs
        .insert(12345, endpoint, || {
            assert!(enable_count.is_enabled());
            7
        })
        .unwrap();
    assert_eq!(
        outputs
            .lookup_by_id(&12345)
            .unwrap()
            .created_during_transaction_number,
        7
    );
    outputs.remove(&12345);
    drop(outputs);
    assert!(!enable_count.is_enabled());

    controller.stop().unwrap();
}

/// The circuit keeps running while an output connector writes one transaction's
/// output that is bigger than `max_queued_records`, and stalls only when the
/// next transaction's output is queued behind it.
///
/// Before, the circuit stalled as soon as the first output batch went over the
/// limit, so the next transaction could not start until the connector had
/// written that batch, and output never overlapped with processing.
#[engine_test]
pub fn oversized_transaction_output_overlaps_next_transaction(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    const MAX_QUEUED: usize = 10;
    // Each transaction's output, one batch that is over the limit.
    const TXN: usize = 20 * MAX_QUEUED;

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "min_batch_size_records": 1_000_000_000,
        "max_buffering_delay_usecs": 3_600_000_000u64,
        "clock_resolution_usecs": 3_600_000_000u64,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &TestCircuit::identity(relation()),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    // The connector blocks in each write until the test releases `hold`.
    let blocked = Arc::new(AtomicBool::new(false));
    let hold = Arc::new(AtomicBool::new(true));
    let output_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "max_queued_records": MAX_QUEUED,
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap();
    controller
        .add_output_endpoint(
            "test_output1",
            &output_config,
            Box::new(BlockedOutputEndpoint {
                blocked: blocked.clone(),
                hold: hold.clone(),
            }),
            None,
        )
        .unwrap();
    controller.start();

    let feeder = TransactionalInputEndpoint::new();
    let input_config: InputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": { "name": "file_input", "config": { "path": "unused" } },
        "format": { "name": "csv" },
    }))
    .unwrap();
    controller
        .add_input_endpoint("feeder", input_config, Box::new(feeder.clone()), None)
        .unwrap();

    let commit = |ids: Range<usize>| {
        controller.start_transaction().unwrap();
        push_records(&feeder, ids);
        controller
            .start_commit_transaction(TransactionToCommit::Open)
            .unwrap();
    };

    // Transaction 1's output reaches the connector, which blocks writing it.
    let before = controller.inner.get_transaction_number();
    commit(0..TXN);
    wait_for_commit(&controller, before);
    wait(|| blocked.load(Ordering::Acquire), 10_000).unwrap();

    // Transaction 2 runs and commits while the connector is still writing
    // transaction 1's output.
    let before = controller.inner.get_transaction_number();
    commit(TXN..2 * TXN);
    wait_for_commit(&controller, before);
    assert!(hold.load(Ordering::Acquire));

    // Now two oversized batches are queued, so the circuit stalls, and
    // transaction 3 cannot start until the connector catches up.
    let before = controller.inner.get_transaction_number();
    commit(2 * TXN..3 * TXN);
    assert!(
        wait(|| controller.inner.get_transaction_number() > before, 1_000).is_err(),
        "transaction 3 ran while two oversized output batches were queued"
    );
    assert_eq!(
        output_endpoint_metrics(&controller, "test_output1").queued_records,
        2 * TXN as u64
    );

    // Once the connector writes, everything goes through.
    hold.store(false, Ordering::Release);
    wait_for_commit(&controller, before);
    wait(
        || {
            output_endpoint_metrics(&controller, "test_output1").transmitted_records
                == 3 * TXN as u64
        },
        10_000,
    )
    .unwrap();
    controller.stop().unwrap();
}

/// An output batch that takes `free_time` to free.
///
/// To free a large batch that is in memory takes a long time, because each
/// record has values to drop. This batch has no records, so it sleeps instead.
/// Clones share one payload.  The last clone to drop does the free.
#[derive(Clone)]
struct SlowFreeBatch {
    len: usize,
    /// Held only so that the last clone frees it.
    _payload: Arc<SlowFree>,
}

struct SlowFree {
    free_time: Duration,
    /// Set when the free starts.
    freeing: Arc<AtomicBool>,
}

impl Drop for SlowFree {
    fn drop(&mut self) {
        self.freeing.store(true, Ordering::Release);
        sleep(self.free_time);
    }
}

impl SerBatchReader for SlowFreeBatch {
    fn key_count(&self) -> usize {
        self.len
    }

    fn len(&self) -> usize {
        self.len
    }

    fn cursor<'a>(
        &'a self,
        _record_format: RecordFormat,
    ) -> Result<Box<dyn SerCursor + Send + 'a>, ControllerError> {
        unimplemented!("the encoder does not read the batch")
    }

    fn batches(&self) -> Vec<Arc<dyn SerBatch>> {
        vec![Arc::new(self.clone())]
    }

    fn snapshot(&self) -> Arc<dyn SerBatchReader> {
        Arc::new(self.clone())
    }

    fn split(
        self: Arc<Self>,
        _num_ranges: usize,
        _record_format: RecordFormat,
    ) -> anyhow::Result<Vec<Box<dyn SerKeyRange>>> {
        unimplemented!("the encoder does not read the batch")
    }
}

impl SerBatch for SlowFreeBatch {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn merge(self: Arc<Self>, _other: Vec<Arc<dyn SerBatch>>) -> Arc<dyn SerBatch> {
        unimplemented!("the output buffer holds one batch")
    }

    fn concat(self: Arc<Self>, _other: Vec<Arc<dyn SerBatch>>) -> Arc<dyn SerBatchReader> {
        unimplemented!("the output buffer holds one batch")
    }

    fn as_batch_reader(&self) -> &dyn SerBatchReader {
        self
    }

    fn arc_as_batch_reader(self: Arc<Self>) -> Arc<dyn SerBatchReader> {
        self
    }

    fn into_trace(self: Arc<Self>) -> Box<dyn SerTrace> {
        Box::new(SlowFreeTrace(self.as_ref().clone()))
    }
}

/// An output buffer that holds one `SlowFreeBatch`.
struct SlowFreeTrace(SlowFreeBatch);

impl SerBatchReader for SlowFreeTrace {
    fn key_count(&self) -> usize {
        self.0.len
    }

    fn len(&self) -> usize {
        self.0.len
    }

    fn cursor<'a>(
        &'a self,
        _record_format: RecordFormat,
    ) -> Result<Box<dyn SerCursor + Send + 'a>, ControllerError> {
        unimplemented!("the encoder does not read the batch")
    }

    fn batches(&self) -> Vec<Arc<dyn SerBatch>> {
        self.0.batches()
    }

    fn snapshot(&self) -> Arc<dyn SerBatchReader> {
        SerBatchReader::snapshot(&self.0)
    }

    fn split(
        self: Arc<Self>,
        _num_ranges: usize,
        _record_format: RecordFormat,
    ) -> anyhow::Result<Vec<Box<dyn SerKeyRange>>> {
        unimplemented!("the encoder does not read the batch")
    }
}

impl SerTrace for SlowFreeTrace {
    fn insert(&mut self, _batch: Arc<dyn SerBatch>) {
        unimplemented!("the output buffer holds one batch")
    }

    fn insert_without_blocking(&mut self, _batch: Arc<dyn SerBatch>) -> bool {
        unimplemented!("the output buffer holds one batch")
    }

    fn backpressure_wait(&self) {}

    fn as_batch_reader(&self) -> &dyn SerBatchReader {
        self
    }
}

/// An encoder that sends nothing.
struct NullEncoder;

impl OutputConsumer for NullEncoder {
    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn batch_start(&mut self, _step: Step, _batch_type: OutputBatchType) {}

    fn push_buffer(&mut self, _buffer: &[u8], _num_records: usize) {}

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
        _num_records: usize,
    ) {
    }

    fn batch_end(&mut self) {}
}

impl Encoder for NullEncoder {
    fn consumer(&mut self) -> &mut dyn OutputConsumer {
        self
    }

    fn encode(&mut self, _batch: Arc<dyn SerBatchReader>) -> anyhow::Result<()> {
        Ok(())
    }
}

/// An output thread that runs on a big batch that is slow to free, then a
/// small batch.
struct SlowFreeOutput {
    controller: Controller,
    freeing: Arc<AtomicBool>,
    disconnect: Arc<AtomicBool>,
    unparker: crossbeam::sync::Unparker,
    thread: thread::JoinHandle<()>,
}

impl SlowFreeOutput {
    const MAX_QUEUED: usize = 10;
    const FIRST_STEP: Step = 10;

    fn start(engine: &dyn PipelineTestEngine, buffer_config: OutputBufferConfig) -> Self {
        let config: PipelineConfig = serde_json::from_value(json!({
            "name": "test",
            "workers": 1,
        }))
        .unwrap();
        let controller = engine
            .controller(
                &TestCircuit::identity(relation()),
                &config,
                Box::new(|e, _| panic!("error: {e}")),
            )
            .unwrap();

        // Register an endpoint, for its counters.  The test runs its own
        // output thread on them, with a queue that only the test fills.
        let output_config: OutputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_output1",
            "max_queued_records": Self::MAX_QUEUED,
            "transport": { "name": "null_output" },
            "format": { "name": "csv", "config": {} },
        }))
        .unwrap();
        controller
            .add_output_endpoint(
                "test_output1",
                &output_config,
                Box::new(BlockedOutputEndpoint {
                    blocked: Arc::new(AtomicBool::new(false)),
                    hold: Arc::new(AtomicBool::new(false)),
                }),
                None,
            )
            .unwrap();
        let endpoint_id = controller
            .inner
            .output_endpoint_id_by_name("test_output1")
            .unwrap();

        // A big batch that takes 2 s to free, then a small batch.  The
        // endpoint starts with 1 processed step, so the steps start above it.
        let queue = Arc::new(BatchQueue::new());
        let freeing = Arc::new(AtomicBool::new(false));
        let first = Self::FIRST_STEP;
        for (step, len, free_time, freeing) in [
            (
                first,
                20 * Self::MAX_QUEUED,
                Duration::from_secs(2),
                freeing.clone(),
            ),
            (
                first + 1,
                1,
                Duration::ZERO,
                Arc::new(AtomicBool::new(false)),
            ),
        ] {
            controller.inner.status.enqueue_batch(endpoint_id, len);
            queue.push(BatchQueueEntry {
                step,
                transaction: step,
                batch_type: OutputBatchType::Delta,
                data: Some(Arc::new(SlowFreeBatch {
                    len,
                    _payload: Arc::new(SlowFree { free_time, freeing }),
                })),
                processed_records: Some(super::stats::ProcessedRecords {
                    total_processed_input_records: 0,
                    total_processed_steps: step,
                }),
                replayed: false,
            });
        }

        let parker = Parker::new();
        let unparker = parker.unparker().clone();
        let disconnect = Arc::new(AtomicBool::new(false));
        let thread = thread::spawn({
            let disconnect = disconnect.clone();
            let inner = controller.inner.clone();
            move || {
                let source = QueuedOutput::new(
                    endpoint_id,
                    "slow_free",
                    buffer_config,
                    queue,
                    inner.status.clone(),
                    inner.circuit_thread_unparker.clone(),
                );
                ControllerInner::output_thread_func(
                    endpoint_id,
                    "slow_free".to_string(),
                    Box::new(source),
                    Box::new(NullEncoder),
                    parker,
                    disconnect,
                    inner,
                )
            }
        });

        Self {
            controller,
            freeing,
            disconnect,
            unparker,
            thread,
        }
    }

    /// Waits until the big batch starts to free.
    fn wait_for_free(&self) {
        wait(|| self.freeing.load(Ordering::Acquire), 10_000).unwrap();
    }

    fn stop(self) {
        wait(
            || output_endpoint_metrics(&self.controller, "test_output1").queued_records == 0,
            10_000,
        )
        .unwrap();
        self.disconnect.store(true, Ordering::Release);
        self.unparker.unpark();
        self.thread.join().unwrap();
        self.controller.stop().unwrap();
    }
}

/// The output thread removes a batch from the queue counters before it frees
/// the batch.
///
/// The circuit stops while the queue is full. To free a large batch that is in
/// memory can take many seconds. Before, the encoder freed the batch, and only
/// then did the output thread update the counters. During the free, the next
/// non-empty batch made the queue full, so the circuit could not run.
#[engine_test]
pub fn output_free_does_not_stall_the_circuit(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let output = SlowFreeOutput::start(engine, OutputBufferConfig::default());

    // While the big batch is freed, only the small batch is in the queue, so
    // the queue is not full.
    output.wait_for_free();
    assert!(
        !output.controller.inner.status.output_buffers_full(),
        "the output thread freed a batch before it removed the batch from the queue"
    );

    output.stop();
}

/// The output thread reports the progress of a buffered batch before it frees
/// the batch.
#[engine_test]
pub fn output_free_does_not_delay_buffered_progress(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let output = SlowFreeOutput::start(
        engine,
        OutputBufferConfig {
            enable_output_buffer: true,
            max_output_buffer_time: None,
            max_output_buffer_size_records: 1,
        },
    );

    output.wait_for_free();
    assert_eq!(
        output_endpoint_metrics(&output.controller, "test_output1").total_processed_steps,
        SlowFreeOutput::FIRST_STEP,
        "the output thread freed a buffered batch before it reported its progress"
    );

    output.stop();
}

/// A paused connector cannot push the pipeline into backpressure.
///
/// The circuit thread parks when an output endpoint has `max_queued_records`
/// records queued in two or more batches (see `output_buffers_full`). Because a
/// paused endpoint is handed entries with no data, its queue stops growing, and
/// the pipeline keeps processing input even though the endpoint is wedged in a
/// write that never returns.
///
/// The bound is on growth, not on what is already queued: an endpoint that is
/// already over the limit when it is paused keeps the pipeline parked until its
/// queue drains, which is why the test pauses the connector while its queue is
/// still small.
#[engine_test(requires(Storage))]
pub fn output_connector_pause_lifts_backpressure(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();
    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    File::create_new(&input_path).unwrap();

    // `max_queued_records` is small, so a connector that keeps receiving
    // records reaches the backpressure threshold within a few steps.
    const MAX_QUEUED: usize = 1_000;
    const AFTER_PAUSE: usize = 20 * MAX_QUEUED;

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_path.display().to_string(), "follow": true },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {},
    }))
    .unwrap();

    append_input(&input_path, 0..100);

    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    let blocked = Arc::new(AtomicBool::new(false));
    let hold = Arc::new(AtomicBool::new(true));
    let endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "max_queued_records": MAX_QUEUED,
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap();
    controller
        .add_output_endpoint(
            "test_output1",
            &endpoint_config,
            Box::new(BlockedOutputEndpoint {
                blocked: blocked.clone(),
                hold: hold.clone(),
            }),
            None,
        )
        .unwrap();
    controller.start();

    // Wait until the connector is stuck in a write it will never finish.
    wait(|| blocked.load(Ordering::Acquire), 10_000).unwrap();

    // Pause it while its queue is still well under the threshold, then feed the
    // pipeline far more records than the threshold allows to be queued.
    controller.pause_output_endpoint("test_output1").unwrap();
    let queued_when_paused = output_endpoint_metrics(&controller, "test_output1").queued_records;
    assert!(queued_when_paused < MAX_QUEUED as u64);

    append_input(&input_path, 100..100 + AFTER_PAUSE);
    wait(
        || {
            controller
                .status()
                .global_metrics
                .num_total_processed_records()
                >= (100 + AFTER_PAUSE) as u64
        },
        30_000,
    )
    .unwrap();

    // The endpoint is still stuck, and its queue never grew: the records the
    // pipeline processed while it was paused were never queued for it.
    assert!(hold.load(Ordering::Acquire));
    let paused = output_endpoint_metrics(&controller, "test_output1");
    assert_eq!(paused.queued_records, queued_when_paused);
    assert_eq!(paused.transmitted_records, 0);

    hold.store(false, Ordering::Release);
    controller.stop().unwrap();
}

/// An output endpoint that reports through the callbacks it gets from
/// `connect`: a gauge, its health, and an error.
struct ReportingOutputEndpoint {
    callbacks: Option<Arc<dyn OutputEndpointCallbacks>>,
    /// A copy of the callbacks for the test, which outlives the endpoint.
    shared: Arc<Mutex<Option<Arc<dyn OutputEndpointCallbacks>>>>,
    gauge: Arc<AtomicU64>,
}

/// The gauge that `ReportingOutputEndpoint` registers.
struct ReportingMetrics(Arc<AtomicU64>);

impl ReportingMetrics {
    const NAME: &'static str = "reporting_output_queue_messages";
}

impl feldera_adapterlib::metrics::ConnectorMetrics for ReportingMetrics {
    fn metrics(
        &self,
    ) -> Vec<(
        &'static str,
        &'static str,
        feldera_adapterlib::metrics::ValueType,
        f64,
    )> {
        vec![(
            Self::NAME,
            "Messages the mock endpoint holds.",
            feldera_adapterlib::metrics::ValueType::Gauge,
            self.0.load(Ordering::Acquire) as f64,
        )]
    }
}

impl OutputEndpoint for ReportingOutputEndpoint {
    fn connect(
        &mut self,
        callbacks: Arc<dyn OutputEndpointCallbacks>,
    ) -> Result<(), anyhow::Error> {
        callbacks.set_custom_metrics(Arc::new(ReportingMetrics(self.gauge.clone())));
        callbacks.update_connector_health(ConnectorHealth::unhealthy("waiting for the sink"));
        *self.shared.lock().unwrap() = Some(callbacks.clone());
        self.callbacks = Some(callbacks);
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn push_buffer(&mut self, _buffer: &[u8]) -> Result<(), anyhow::Error> {
        let callbacks = self.callbacks.as_ref().unwrap();
        callbacks.error(
            false,
            anyhow!("the sink dropped a message"),
            Some("dropped"),
        );
        callbacks.update_connector_health(ConnectorHealth::healthy());
        Ok(())
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> Result<(), anyhow::Error> {
        unreachable!("the test uses a format that pushes buffers, not keys")
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

/// What a transport output endpoint reports through `OutputEndpointCallbacks`
/// reaches the endpoint status and the Prometheus metrics.
#[engine_test]
pub fn output_endpoint_callbacks_reach_status_and_metrics(engine: &dyn PipelineTestEngine) {
    use crate::server::metrics::{LabelStack, MetricsWriter, PrometheusFormatter};
    use feldera_types::adapter_stats::ConnectorHealthStatus;

    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let input_path = tempdir.path().join("input.csv");
    File::create_new(&input_path).unwrap();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_path.display().to_string(), "follow": true },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {},
    }))
    .unwrap();

    // The mock reports a non-fatal error on each buffer. The pipeline must
    // keep running, and the error must only reach the endpoint status.
    let errors = Arc::new(Mutex::new(Vec::new()));
    let errors_clone = errors.clone();
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(move |e, tag| errors_clone.lock().unwrap().push((e.to_string(), tag))),
        )
        .unwrap();

    let gauge = Arc::new(AtomicU64::new(7));
    let shared = Arc::new(Mutex::new(None));
    let endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap();
    let endpoint_id = controller
        .add_output_endpoint(
            "test_output1",
            &endpoint_config,
            Box::new(ReportingOutputEndpoint {
                callbacks: None,
                shared: shared.clone(),
                gauge: gauge.clone(),
            }),
            None,
        )
        .unwrap();

    // Health reported at connect time.
    let status = controller.output_endpoint_status("test_output1").unwrap();
    let health = status.health.expect("health reported in connect");
    assert!(matches!(health.status, ConnectorHealthStatus::Unhealthy));
    assert_eq!(health.description.as_deref(), Some("waiting for the sink"));
    assert_eq!(status.metrics.num_transport_errors, 0);

    // The gauge registered at connect time, labeled with the endpoint name.
    let prometheus = |controller: &Controller| {
        let mut writer = MetricsWriter::<PrometheusFormatter>::new();
        controller.write_metrics(&mut writer, &LabelStack::new(), controller.status());
        writer.into_output()
    };
    let metric_line = |value: u64| {
        format!(
            "{}{{endpoint=\"test_output1\"}} {value}",
            ReportingMetrics::NAME
        )
    };
    let output = prometheus(&controller);
    assert!(output.contains(&metric_line(7)), "{output}");

    // Health and errors reported from `push_buffer`, gauge read on each scrape.
    controller.start();
    append_input(&input_path, 0..10);
    wait_for_records(&controller, &[10]);
    gauge.store(0, Ordering::Release);
    wait(
        || {
            let status = controller.output_endpoint_status("test_output1").unwrap();
            status.metrics.num_transport_errors > 0
                && matches!(
                    status.health.as_ref().map(|h| &h.status),
                    Some(ConnectorHealthStatus::Healthy)
                )
        },
        default_timeout_ms(),
    )
    .unwrap();
    let status = controller.output_endpoint_status("test_output1").unwrap();
    let transport_errors = status.transport_errors.unwrap_or_default();
    assert_eq!(
        transport_errors.first().map(|e| e.tag.as_deref()),
        Some(Some("dropped")),
        "{transport_errors:?}"
    );
    assert!(
        transport_errors[0]
            .message
            .contains("the sink dropped a message"),
        "{transport_errors:?}"
    );
    let output = prometheus(&controller);
    assert!(output.contains(&metric_line(0)), "{output}");

    // The error reached the controller's error callback under the endpoint's
    // tag, and the pipeline went on running.
    let errors = errors.lock().unwrap();
    assert!(
        errors
            .iter()
            .any(|(_, tag)| tag.as_deref() == Some("test_output1-dropped")),
        "{errors:?}"
    );
    drop(errors);
    let status = controller.output_endpoint_status("test_output1").unwrap();
    assert_eq!(status.fatal_error, None);

    // A transport thread can report after the endpoint is gone. With the
    // endpoint removed, the reports find no status to update and do nothing;
    // with the controller gone, they find no controller.
    let callbacks = shared.lock().unwrap().clone().unwrap();
    controller.disconnect_output(&endpoint_id);
    assert!(controller.output_endpoint_status("test_output1").is_err());
    callbacks.update_connector_health(ConnectorHealth::unhealthy("late report"));
    callbacks.set_custom_metrics(Arc::new(ReportingMetrics(gauge.clone())));
    callbacks.error(false, anyhow!("late error"), Some("late"));
    assert!(controller.output_endpoint_status("test_output1").is_err());
    assert!(!prometheus(&controller).contains(ReportingMetrics::NAME));

    controller.stop().unwrap();
    callbacks.update_connector_health(ConnectorHealth::healthy());
    callbacks.set_custom_metrics(Arc::new(ReportingMetrics(gauge)));
    callbacks.error(false, anyhow!("error after stop"), Some("after-stop"));
}

/// An output endpoint whose first `batch_end` waits until the test releases
/// it and then fails, as a sink does when a shutdown ends its wait.
struct ShutdownFailingOutputEndpoint {
    entered: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
    waited: bool,
}

impl OutputEndpoint for ShutdownFailingOutputEndpoint {
    fn connect(
        &mut self,
        _callbacks: Arc<dyn OutputEndpointCallbacks>,
    ) -> Result<(), anyhow::Error> {
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn push_buffer(&mut self, _buffer: &[u8]) -> Result<(), anyhow::Error> {
        Ok(())
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> Result<(), anyhow::Error> {
        unreachable!("the test uses a format that pushes buffers, not keys")
    }

    fn batch_end(&mut self) -> Result<(), anyhow::Error> {
        if self.waited {
            return Ok(());
        }
        self.waited = true;
        self.entered.send(()).unwrap();
        self.release.recv().unwrap();
        Err(anyhow!(
            "gave up waiting because the pipeline is shutting down"
        ))
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

/// An output endpoint error that a shutdown causes is not reported as an
/// endpoint error.
#[engine_test]
pub fn output_endpoint_error_at_shutdown_is_not_reported(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let input_path = tempdir.path().join("input.csv");
    File::create_new(&input_path).unwrap();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_path.display().to_string(), "follow": true },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {},
    }))
    .unwrap();

    let errors = Arc::new(Mutex::new(Vec::new()));
    let errors_clone = errors.clone();
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(move |e, tag| errors_clone.lock().unwrap().push((e.to_string(), tag))),
        )
        .unwrap();

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap();
    controller
        .add_output_endpoint(
            "test_output1",
            &endpoint_config,
            Box::new(ShutdownFailingOutputEndpoint {
                entered: entered_tx,
                release: release_rx,
                waited: false,
            }),
            None,
        )
        .unwrap();

    controller.start();
    append_input(&input_path, 0..10);
    entered_rx
        .recv_timeout(Duration::from_millis(default_timeout_ms()))
        .unwrap();

    // Fail `batch_end` only after the stop has begun.
    controller.initiate_stop();
    release_tx.send(()).unwrap();
    controller.stop().unwrap();

    let errors = errors.lock().unwrap();
    assert!(errors.is_empty(), "{errors:?}");
}

/// The UUIDs in the checkpoint catalog, oldest first, or an empty list if the
/// catalog does not exist yet.
fn published_checkpoints(engine: &dyn PipelineTestEngine, config: &PipelineConfig) -> Vec<Uuid> {
    open_storage(engine, config)
        .checkpoints()
        .unwrap()
        .iter()
        .map(|metadata| metadata.uuid)
        .collect()
}

/// The storage that `config` names, opened as `engine` opens it.
fn open_storage(
    engine: &dyn PipelineTestEngine,
    config: &PipelineConfig,
) -> Arc<dyn PipelineStorage> {
    engine.open_storage()(config)
        .unwrap()
        .expect("the configuration names no storage")
}

/// True if a checkpoint directory exists in `storage_dir`, which means the
/// operators have written their state for a checkpoint.
fn checkpoint_dir_exists(storage_dir: &Path) -> bool {
    std::fs::read_dir(storage_dir).unwrap().any(|entry| {
        let entry = entry.unwrap();
        entry.file_type().unwrap().is_dir()
            && Uuid::parse_str(&entry.file_name().to_string_lossy()).is_ok()
    })
}

/// A checkpoint reaches the catalog only after the output it covers has reached
/// the output connectors.
///
/// The controller commits the checkpoint's operator data, waits for every
/// output connector to transmit the output for the records the checkpoint
/// covers, and publishes the checkpoint only then.  Publishing before the wait
/// would leave a checkpoint that looks restorable but whose output never
/// reached its sinks (feldera/feldera#7031).
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout))]
pub fn checkpoint_publishes_only_after_output_completes(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();
    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    File::create_new(&input_path).unwrap();

    const RECORDS: usize = 100;

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_path.display().to_string(), "follow": true },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {},
    }))
    .unwrap();

    append_input(&input_path, 0..RECORDS);

    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    let blocked = Arc::new(AtomicBool::new(false));
    let hold = Arc::new(AtomicBool::new(true));
    let endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap();
    controller
        .add_output_endpoint(
            "test_output1",
            &endpoint_config,
            Box::new(BlockedOutputEndpoint {
                blocked: blocked.clone(),
                hold: hold.clone(),
            }),
            None,
        )
        .unwrap();
    controller.start();

    // The pipeline processes every record, but the connector is stuck in a
    // write that never finishes, so none of them can complete.
    wait(|| blocked.load(Ordering::Acquire), default_timeout_ms()).unwrap();
    wait(
        || {
            controller
                .status()
                .global_metrics
                .num_total_processed_records()
                >= RECORDS as u64
        },
        default_timeout_ms(),
    )
    .unwrap();
    assert_eq!(
        output_endpoint_metrics(&controller, "test_output1").transmitted_records,
        0
    );

    let before = published_checkpoints(engine, &config);
    let (sender, receiver) = oneshot::channel();
    controller.start_checkpoint(Box::new(move |result| sender.send(result).unwrap()));

    // A checkpoint directory means the operators have written their state, so
    // the checkpoint is past the point where it used to be published.  Give a
    // premature publication time to appear: committing that state is a set of
    // flushes on files that are already written, so it finishes long inside
    // this window.
    wait(|| checkpoint_dir_exists(&storage_dir), default_timeout_ms()).unwrap();
    sleep(Duration::from_secs(2));

    assert_eq!(
        output_endpoint_metrics(&controller, "test_output1").transmitted_records,
        0,
        "the connector drained, so it never held the checkpoint back"
    );
    assert_eq!(
        published_checkpoints(engine, &config),
        before,
        "the checkpoint was published while its output was still stuck in a connector"
    );

    // Release the connector.  The output completes, and the checkpoint is
    // published.
    hold.store(false, Ordering::Release);
    let checkpoint = receiver.blocking_recv().unwrap().unwrap();
    let uuid = checkpoint.circuit.as_ref().unwrap().uuid;

    let mut expected = before;
    expected.push(uuid);
    assert_eq!(published_checkpoints(engine, &config), expected);
    assert_eq!(
        output_endpoint_metrics(&controller, "test_output1").transmitted_records,
        RECORDS as u64
    );

    controller.stop().unwrap();
}

/// How many records a held checkpoint covers; the pipeline then processes as
/// many again while the checkpoint waits.
const HELD_RECORDS: usize = 100;

/// A pipeline whose first checkpoint, over the first `HELD_RECORDS` records,
/// waits in its background phase until [`HeldCheckpoint::release`], while the
/// pipeline processes `HELD_RECORDS` more records.
struct HeldCheckpoint {
    _tempdir: TempDir,
    config: PipelineConfig,
    controller: Controller,
    hold: Arc<AtomicBool>,
    /// The records that the first checkpoint holds, once it completes;
    /// [`HeldCheckpoint::release`] takes it.
    first: Option<oneshot::Receiver<Result<u64, Arc<ControllerError>>>>,
}

impl HeldCheckpoint {
    /// Starts the pipeline and its first checkpoint, and waits until the
    /// checkpoint is in its background phase and the later records are
    /// processed.
    ///
    /// # Arguments
    ///
    /// * `engine` - the engine that runs the pipeline.
    ///
    /// # Returns
    ///
    /// The running pipeline, with the first checkpoint held.
    fn start(engine: &dyn PipelineTestEngine) -> Self {
        init_test_logger();
        let tempdir = TempDir::new().unwrap();
        let storage_dir = tempdir.path().join("storage");
        create_dir(&storage_dir).unwrap();
        let input_path = tempdir.path().join("input.csv");
        File::create_new(&input_path).unwrap();

        let config: PipelineConfig = serde_json::from_value(json!({
            "name": "test",
            "workers": 4,
            "storage_config": { "path": storage_dir },
            "storage": true,
            "clock_resolution_usecs": null,
            "inputs": {
                "test_input1": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "file_input",
                        "config": { "path": input_path.display().to_string(), "follow": true },
                    },
                    "format": { "name": "csv" },
                },
            },
            "outputs": {},
        }))
        .unwrap();

        append_input(&input_path, 0..HELD_RECORDS);
        let controller = engine
            .controller(
                &identity(&[Some("output")]),
                &config,
                Box::new(|e, _| panic!("error: {e}")),
            )
            .unwrap();

        // An output that cannot complete holds a checkpoint in its background phase.
        let blocked = Arc::new(AtomicBool::new(false));
        let hold = Arc::new(AtomicBool::new(true));
        let endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_output1",
            "transport": { "name": "null_output" },
            "format": { "name": "csv", "config": {} },
        }))
        .unwrap();
        controller
            .add_output_endpoint(
                "test_output1",
                &endpoint_config,
                Box::new(BlockedOutputEndpoint {
                    blocked: blocked.clone(),
                    hold: hold.clone(),
                }),
                None,
            )
            .unwrap();
        controller.start();

        wait(|| blocked.load(Ordering::Acquire), default_timeout_ms()).unwrap();
        wait_for_processed_records(&controller, HELD_RECORDS);
        let (sender, first) = oneshot::channel();
        controller.start_checkpoint(Box::new(move |result| {
            sender
                .send(result.map(|checkpoint| checkpoint.processed_records))
                .unwrap()
        }));
        wait(|| checkpoint_dir_exists(&storage_dir), default_timeout_ms()).unwrap();

        // The pipeline keeps processing input while the first checkpoint waits.
        append_input(&input_path, HELD_RECORDS..2 * HELD_RECORDS);
        wait_for_processed_records(&controller, 2 * HELD_RECORDS);

        Self {
            _tempdir: tempdir,
            config,
            controller,
            hold,
            first: Some(first),
        }
    }

    /// Lets the first checkpoint complete, and returns how many records it
    /// holds.
    fn release(&mut self) -> u64 {
        self.hold.store(false, Ordering::Release);
        let first = self.first.take().expect("the checkpoint is released once");
        first.blocking_recv().unwrap().unwrap()
    }
}

/// Waits until `controller` has processed at least `records` records.
#[track_caller]
fn wait_for_processed_records(controller: &Controller, records: usize) {
    wait(
        || {
            controller
                .status()
                .global_metrics
                .num_total_processed_records()
                >= records as u64
        },
        default_timeout_ms(),
    )
    .unwrap();
}

/// Waits until the circuit thread has taken every command sent before this
/// call: it takes commands in order, so its reply to a profile request comes
/// after them.
fn wait_for_earlier_commands(controller: &Controller) {
    let (sender, receiver) = oneshot::channel();
    controller.start_json_profile(Box::new(move |_profile| sender.send(()).unwrap()));
    receiver.blocking_recv().unwrap();
}

/// A checkpoint requested while an earlier checkpoint runs holds every record
/// processed before the request.
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout))]
pub fn checkpoint_requested_while_a_checkpoint_runs_holds_the_later_records(
    engine: &dyn PipelineTestEngine,
) {
    let mut held = HeldCheckpoint::start(engine);
    let (sender, receiver) = oneshot::channel();
    held.controller.start_checkpoint(Box::new(move |result| {
        sender
            .send(result.map(|checkpoint| checkpoint.processed_records))
            .unwrap()
    }));
    wait_for_earlier_commands(&held.controller);

    assert_eq!(held.release(), HELD_RECORDS as u64);
    assert_eq!(
        receiver.blocking_recv().unwrap().unwrap(),
        2 * HELD_RECORDS as u64
    );
    held.controller.stop().unwrap();
}

/// A suspend requested while a checkpoint runs leaves a checkpoint that holds
/// every record processed before the request.
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout, SuspendResume))]
pub fn suspend_requested_while_a_checkpoint_runs_holds_the_later_records(
    engine: &dyn PipelineTestEngine,
) {
    let mut held = HeldCheckpoint::start(engine);
    let (sender, receiver) = oneshot::channel();
    held.controller
        .start_suspend(Box::new(move |result| sender.send(result).unwrap()));
    wait_for_earlier_commands(&held.controller);

    assert_eq!(held.release(), HELD_RECORDS as u64);
    receiver.blocking_recv().unwrap().unwrap();
    held.controller.stop().unwrap();
    let newest = open_storage(engine, &held.config)
        .checkpoints()
        .unwrap()
        .back()
        .cloned()
        .expect("the suspend left no checkpoint");
    assert_eq!(newest.processed_records, Some(2 * HELD_RECORDS as u64));
}

/// A stop that cuts short the output that a checkpoint waits for cancels the
/// checkpoint, and a restart produces that output again (issue #8218).
///
/// A sink gives up its write when the pipeline stops.  The destination then
/// does not have the batch, so the endpoint must not count the batch, and the
/// controller must not publish the checkpoint: a restart from that checkpoint
/// does not produce the batch again.
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout))]
pub fn stop_cancels_a_checkpoint_that_waits_for_output(engine: &dyn PipelineTestEngine) {
    let held = HeldCheckpoint::start(engine);
    let status = held.controller.inner.status.clone();
    let (sender, background) = mpsc::channel();
    *held.controller.inner.checkpoint_result_hook.lock().unwrap() = Some(Box::new(move |result| {
        let result = result.as_ref().map(|_| ()).map_err(|e| e.to_string());
        let _ = sender.send(result);
    }));

    // The stop comes before the write returns, as for a sink that waits for
    // its destination until the shutdown token.
    held.controller.initiate_stop();
    held.hold.store(false, Ordering::Release);

    // The stop joins the endpoint's thread, so the count is final.
    held.controller.stop().unwrap();
    assert_eq!(
        status.num_total_completed_records(),
        0,
        "the endpoint counted a batch that the stop cut short"
    );

    // The stop does not join the checkpoint thread, so wait for its result
    // before the look at storage.
    let result = background
        .recv_timeout(Duration::from_millis(default_timeout_ms()))
        .expect("the checkpoint thread did not end after the stop");
    assert_eq!(result, Err(ControllerError::ControllerExit.to_string()));
    assert!(
        published_checkpoints(engine, &held.config).is_empty(),
        "the checkpoint was published without the output that the stop cut short"
    );

    // The restart produces every record again, including the ones that the
    // stop cut short.  Had the checkpoint been published, the restart would
    // resume after its records, and the output would not have them.
    let output = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &held.config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    let endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap();
    controller
        .add_output_endpoint(
            "test_output1",
            &endpoint_config,
            Box::new(RecordingOutputEndpoint(output.clone())),
            None,
        )
        .unwrap();
    controller.start();
    let status = controller.inner.status.clone();
    wait(
        || status.num_total_completed_records() >= 2 * HELD_RECORDS as u64,
        default_timeout_ms(),
    )
    .expect("the restarted pipeline did not complete the output");
    controller.stop().unwrap();
    let lines = output
        .lock()
        .unwrap()
        .split(|&b| b == b'\n')
        .filter(|line| !line.is_empty())
        .count();
    assert_eq!(
        lines,
        2 * HELD_RECORDS,
        "the restart did not produce the output that the stop cut short"
    );
}

/// An output endpoint whose first `push_buffer` blocks until the test releases
/// it, and then fails.  Later writes succeed.
struct FailingOutputEndpoint {
    /// Set once the endpoint is blocked inside its first `push_buffer`.
    blocked: Arc<AtomicBool>,

    /// Cleared by the test to let the first write fail.
    hold: Arc<AtomicBool>,

    /// True after the first write.
    failed: bool,

    /// If true, the first write reports its error through the callbacks and
    /// returns `Ok`, as a sink that writes in the background does.
    report_through_callbacks: bool,

    /// Whether an error reported through the callbacks is fatal.
    fatal: bool,

    callbacks: Option<Arc<dyn OutputEndpointCallbacks>>,
}

impl FailingOutputEndpoint {
    fn new(blocked: &Arc<AtomicBool>, hold: &Arc<AtomicBool>) -> Self {
        Self {
            blocked: blocked.clone(),
            hold: hold.clone(),
            failed: false,
            report_through_callbacks: false,
            fatal: false,
            callbacks: None,
        }
    }
}

impl OutputEndpoint for FailingOutputEndpoint {
    fn connect(
        &mut self,
        callbacks: Arc<dyn OutputEndpointCallbacks>,
    ) -> Result<(), anyhow::Error> {
        self.callbacks = Some(callbacks);
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn push_buffer(&mut self, _buffer: &[u8]) -> Result<(), anyhow::Error> {
        if self.failed {
            return Ok(());
        }
        self.failed = true;
        self.blocked.store(true, Ordering::Release);
        while self.hold.load(Ordering::Acquire) {
            sleep(Duration::from_millis(10));
        }
        let error = anyhow::anyhow!("the destination refused the write");
        if self.report_through_callbacks {
            self.callbacks
                .as_ref()
                .unwrap()
                .error(self.fatal, error, None);
            Ok(())
        } else {
            Err(error)
        }
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> Result<(), anyhow::Error> {
        unreachable!("the test uses a format that pushes buffers, not keys")
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

/// An output error while a checkpoint waits for the output, with the
/// pipeline's `fail_on_output_error` set to `pipeline` and the connector's
/// `fail_pipeline_on_error` set to `connector`.  If `fatal`, the endpoint
/// reports a fatal error through its callbacks; otherwise, its write fails.
///
/// If the error fails the pipeline, the controller reports
/// `OutputEndpointFailure`, and it publishes neither that checkpoint nor a
/// later one, because they would cover the lost output (issue #8310).
/// Otherwise, it reports the transport error and publishes the checkpoint.
fn check_output_error_during_checkpoint(
    engine: &dyn PipelineTestEngine,
    pipeline: bool,
    connector: Option<bool>,
    fails: bool,
    fatal: bool,
) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir.path().join("input.csv");
    File::create_new(&input_path).unwrap();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "clock_resolution_usecs": null,
        "fail_on_output_error": pipeline,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_path.display().to_string(), "follow": true },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {},
    }))
    .unwrap();

    append_input(&input_path, 0..HELD_RECORDS);
    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e)
            }),
        )
        .unwrap();

    let blocked = Arc::new(AtomicBool::new(false));
    let hold = Arc::new(AtomicBool::new(true));
    let mut endpoint_config = json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    });
    if let Some(connector) = connector {
        endpoint_config["fail_pipeline_on_error"] = json!(connector);
    }
    let endpoint_config: OutputEndpointConfig = serde_json::from_value(endpoint_config).unwrap();
    controller
        .add_output_endpoint(
            "test_output1",
            &endpoint_config,
            Box::new(FailingOutputEndpoint {
                report_through_callbacks: fatal,
                fatal,
                ..FailingOutputEndpoint::new(&blocked, &hold)
            }),
            None,
        )
        .unwrap();
    controller.start();

    // The checkpoint starts while the write that fails is in progress, so it
    // covers the output that the write loses.
    wait(|| blocked.load(Ordering::Acquire), default_timeout_ms()).unwrap();
    wait_for_processed_records(&controller, HELD_RECORDS);
    let (sender, receiver) = oneshot::channel();
    controller.start_checkpoint(Box::new(move |result| sender.send(result).unwrap()));
    wait(|| checkpoint_dir_exists(&storage_dir), default_timeout_ms()).unwrap();
    hold.store(false, Ordering::Release);
    let result = receiver.blocking_recv().unwrap();

    let is_failure = |e: &ControllerError| matches!(e, ControllerError::OutputEndpointFailure { endpoint_name, .. } if endpoint_name == "test_output1");
    let reported = errors.lock().unwrap().drain(..).collect::<Vec<_>>();
    assert_eq!(reported.len(), 1, "unexpected errors: {reported:?}");
    if fails {
        let error = result.expect_err("the checkpoint covers lost output but was published");
        assert!(is_failure(&error), "unexpected checkpoint error: {error}");
        assert!(
            is_failure(&reported[0]),
            "unexpected error: {}",
            reported[0]
        );

        // A later checkpoint, such as one on the way down, also covers the
        // lost output.
        let error = controller
            .checkpoint()
            .expect_err("a checkpoint after the error was published");
        assert!(is_failure(&error), "unexpected checkpoint error: {error}");
        assert!(published_checkpoints(engine, &config).is_empty());
    } else {
        assert_eq!(result.unwrap().processed_records, HELD_RECORDS as u64);
        assert!(
            matches!(
                &*reported[0],
                ControllerError::OutputTransportError { fatal: f, .. } if *f == fatal
            ),
            "unexpected error: {}",
            reported[0]
        );
        assert_eq!(published_checkpoints(engine, &config).len(), 1);
    }
    controller.stop().unwrap();
}

/// An output error in the initial snapshot of a connector fails the pipeline,
/// and no checkpoint covers the snapshot that the connector lost.
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout))]
pub fn failed_snapshot_blocks_checkpoint(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir.path().join("input.csv");
    File::create_new(&input_path).unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "clock_resolution_usecs": null,
        "fail_on_output_error": true,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_path.display().to_string(), "follow": true },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {},
    }))
    .unwrap();
    append_input(&input_path, 0..HELD_RECORDS);
    let controller = engine
        .controller(&identity(&[Some("output")]), &config, Box::new(|_, _| ()))
        .unwrap();
    controller.start();
    wait_for_processed_records(&controller, HELD_RECORDS);
    wait_for_earlier_commands(&controller);

    let blocked = Arc::new(AtomicBool::new(false));
    let hold = Arc::new(AtomicBool::new(true));
    let endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
        "send_snapshot": true,
    }))
    .unwrap();
    controller
        .add_output_endpoint(
            "test_output1",
            &endpoint_config,
            Box::new(FailingOutputEndpoint::new(&blocked, &hold)),
            None,
        )
        .unwrap();
    wait(|| blocked.load(Ordering::Acquire), default_timeout_ms()).unwrap();

    // The snapshot is still in flight, so the checkpoint has to wait for it.
    let (sender, receiver) = oneshot::channel();
    controller.start_checkpoint(Box::new(move |result| sender.send(result).unwrap()));
    wait(|| checkpoint_dir_exists(&storage_dir), default_timeout_ms()).unwrap();
    sleep(Duration::from_secs(1));
    hold.store(false, Ordering::Release);
    let result = receiver.blocking_recv().unwrap();
    assert!(
        result.is_err(),
        "a checkpoint that covers the lost snapshot was published"
    );
    controller.stop().unwrap();
}

/// The configuration of the restart tests: `test_output1` writes to
/// `output1`, and any output error fails the pipeline.
fn lost_output_config(dir: &Path, model: &str) -> PipelineConfig {
    let mut config = output_pause_config(
        &dir.join("input.csv"),
        &dir.join("output1.csv"),
        &dir.join("output2.csv"),
        &dir.join("storage"),
        false,
    );
    config.global.fault_tolerance =
        serde_json::from_value(json!({ "model": model, "checkpoint_interval": null })).unwrap();
    config.global.fail_on_output_error = true;
    // Without a program IR, a restart treats every connector as modified.
    config.program_ir = Some(Arc::new(feldera_types::config::ProgramIr {
        mir: Default::default(),
        program_schema: json!({ "inputs": [], "outputs": [] }),
        circuit_ir: None,
        udf_library: None,
    }));
    config
}

/// Replaces `path` by a named pipe and returns a thread that opens its read
/// end.  A write fails once the read end is closed.
fn broken_file(path: &Path) -> std::thread::JoinHandle<File> {
    let _ = std::fs::remove_file(path);
    assert!(
        std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .unwrap()
            .success()
    );
    let path = path.to_path_buf();
    std::thread::spawn(move || File::open(path).unwrap())
}

type ReportedErrors = Arc<Mutex<Vec<Arc<ControllerError>>>>;

fn start_lost_output_controller(
    engine: &dyn PipelineTestEngine,
    config: &PipelineConfig,
) -> (Controller, ReportedErrors) {
    start_lost_output_controller_with(engine, config, "output", ControllerOptions::default())
}

/// Like [`start_lost_output_controller`], with the program's persistent id
/// for the output and the controller's options.
fn start_lost_output_controller_with(
    engine: &dyn PipelineTestEngine,
    config: &PipelineConfig,
    output_id: &str,
    options: ControllerOptions,
) -> (Controller, ReportedErrors) {
    // A stopped controller can hold the storage lock for a moment, which does not
    // matter to the new process of a real restart.
    let storage = &config.storage_config.as_ref().unwrap().path;
    let _ = std::fs::remove_file(Path::new(storage).join("feldera.pidlock"));
    let errors = ReportedErrors::default();
    // The server stops the controller from inside the error callback.
    let started = Arc::new(Mutex::new(None::<Controller>));
    let controller = engine
        .controller_with_options(
            &identity(&[Some(output_id)]),
            config,
            options,
            Box::new({
                let errors = errors.clone();
                let started = started.clone();
                move |e, _| {
                    let failed = matches!(&*e, ControllerError::OutputEndpointFailure { .. });
                    errors.lock().unwrap().push(e);
                    if failed && let Some(controller) = started.lock().unwrap().take() {
                        controller.initiate_stop();
                    }
                }
            }),
        )
        .unwrap();
    *started.lock().unwrap() = Some(controller.clone());
    controller.start();
    wait(|| !controller.is_replaying(), 10_000).unwrap();
    (controller, errors)
}

/// A restart after a failure writes the lost output again.
fn check_restart_writes_lost_output(engine: &dyn PipelineTestEngine, model: &str) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let dir = tempdir.path();
    create_dir(dir.join("storage")).unwrap();
    let input = dir.join("input.csv");
    let output1 = dir.join("output1.csv");
    File::create_new(&input).unwrap();
    let config = lost_output_config(dir, model);

    append_input(&input, 0..100);
    let (controller, errors) = start_lost_output_controller(engine, &config);
    wait_for_records(&controller, &[100, 100]);
    controller.checkpoint().unwrap();
    controller.stop().unwrap();
    assert!(errors.lock().unwrap().is_empty());

    // The destination breaks, and the connector loses 100..200.
    let reader = broken_file(&output1);
    let (controller, errors) = start_lost_output_controller(engine, &config);
    drop(reader.join().unwrap());
    append_input(&input, 100..200);
    wait(|| !errors.lock().unwrap().is_empty(), default_timeout_ms()).unwrap();
    assert!(matches!(
        &*errors.lock().unwrap()[0],
        ControllerError::OutputEndpointFailure { .. }
    ));
    let _ = controller
        .checkpoint()
        .map(|c| panic!("published {}", c.processed_records));
    controller.stop().unwrap();

    // The destination works again.
    std::fs::remove_file(&output1).unwrap();
    let (controller, errors) = start_lost_output_controller(engine, &config);
    wait(
        || std::fs::read_to_string(&output1).unwrap().lines().count() >= 100,
        default_timeout_ms(),
    )
    .expect("the restart did not write the lost output again");
    controller.stop().unwrap();
    assert!(errors.lock().unwrap().is_empty());
    check_file_contents(&output1, 100..200);
}

#[engine_test(requires(Storage, FaultTolerance))]
pub fn restart_writes_lost_output_exactly_once(engine: &dyn PipelineTestEngine) {
    check_restart_writes_lost_output(engine, "exactly_once");
}

#[engine_test(requires(Storage, FaultTolerance))]
pub fn restart_writes_lost_output_at_least_once(engine: &dyn PipelineTestEngine) {
    check_restart_writes_lost_output(engine, "at_least_once");
}

/// A restart after a failure sends a lost initial snapshot again.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn restart_writes_lost_snapshot(engine: &dyn PipelineTestEngine) {
    const ROWS: usize = 20_000;
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let dir = tempdir.path();
    create_dir(dir.join("storage")).unwrap();
    let input = dir.join("input.csv");
    let output1 = dir.join("output1.csv");
    File::create_new(&input).unwrap();
    let mut config = lost_output_config(dir, "at_least_once");

    append_input(&input, 0..ROWS);
    let (controller, _) = start_lost_output_controller(engine, &config);
    wait_for_records(&controller, &[ROWS, ROWS]);
    controller.checkpoint().unwrap();
    controller.stop().unwrap();

    // The user asks for a snapshot.  Its write blocks, because the snapshot
    // is larger than the buffer of the named pipe.
    config
        .outputs
        .get_mut("test_output1")
        .unwrap()
        .connector_config
        .send_snapshot = true;
    let reader = broken_file(&output1);
    let (controller, errors) = start_lost_output_controller(engine, &config);
    let reader = reader.join().unwrap();
    sleep(Duration::from_secs(2));
    let (sender, receiver) = oneshot::channel();
    controller.start_checkpoint(Box::new(move |result| sender.send(result).unwrap()));
    sleep(Duration::from_secs(3));
    assert!(errors.lock().unwrap().is_empty());
    drop(reader);
    wait(|| !errors.lock().unwrap().is_empty(), default_timeout_ms()).unwrap();
    assert!(
        receiver.blocking_recv().unwrap().is_err(),
        "a checkpoint that covers the lost snapshot was published"
    );
    controller.stop().unwrap();

    std::fs::remove_file(&output1).unwrap();
    let (controller, _) = start_lost_output_controller(engine, &config);
    let result = wait(
        || std::fs::read_to_string(&output1).unwrap().lines().count() >= ROWS,
        15_000,
    );
    controller.stop().unwrap();
    result.expect("the restart did not send the lost snapshot again");
}

/// A restart after a failure sends a lost bootstrap re-emission again.
///
/// A changed program makes the bootstrap write the whole view again.  A
/// checkpoint that covers no new input must wait for that output, or a restart
/// from the checkpoint does not bootstrap again and the output is lost.
#[engine_test(requires(Storage, FaultTolerance, Bootstrap))]
pub fn restart_writes_lost_bootstrap_output(engine: &dyn PipelineTestEngine) {
    const ROWS: usize = 20_000;
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let dir = tempdir.path();
    create_dir(dir.join("storage")).unwrap();
    let input = dir.join("input.csv");
    let output1 = dir.join("output1.csv");
    File::create_new(&input).unwrap();
    // The program IR names the view's persistent id, so that the controller
    // sees the same change as the circuit.
    let config = |view: &str| {
        let mut config = lost_output_config(dir, "at_least_once");
        config.program_ir = Some(Arc::new(crate::server::test_http_helpers::test_program_ir(
            view,
        )));
        config
    };
    let keep_program_diff = || ControllerOptions {
        keep_program_diff: true,
        ..ControllerOptions::default()
    };

    append_input(&input, 0..ROWS);
    let (controller, _) =
        start_lost_output_controller_with(engine, &config("v0"), "v0", keep_program_diff());
    wait_for_records(&controller, &[ROWS, ROWS]);
    controller.checkpoint().unwrap();
    controller.stop().unwrap();

    // The program changes, so the bootstrap writes the view again.  Its write
    // blocks, because the output is larger than the buffer of the named pipe.
    let reader = broken_file(&output1);
    let (controller, errors) =
        start_lost_output_controller_with(engine, &config("v1"), "v1", keep_program_diff());
    let reader = reader.join().unwrap();
    wait(
        || !controller.status().bootstrap_in_progress(),
        default_timeout_ms(),
    )
    .unwrap();
    sleep(Duration::from_secs(2));
    let (sender, receiver) = oneshot::channel();
    controller.start_checkpoint(Box::new(move |result| sender.send(result).unwrap()));
    sleep(Duration::from_secs(3));
    assert!(errors.lock().unwrap().is_empty());
    drop(reader);
    wait(|| !errors.lock().unwrap().is_empty(), default_timeout_ms()).unwrap();
    assert!(
        receiver.blocking_recv().unwrap().is_err(),
        "a checkpoint that covers the lost re-emission was published"
    );
    controller.stop().unwrap();

    std::fs::remove_file(&output1).unwrap();
    let (controller, _) =
        start_lost_output_controller_with(engine, &config("v1"), "v1", keep_program_diff());
    let result = wait(
        || {
            std::fs::read_to_string(&output1)
                .map(|text| text.lines().count() >= ROWS)
                .unwrap_or(false)
        },
        15_000,
    );
    controller.stop().unwrap();
    result.expect("the restart did not write the lost re-emission again");
}

/// By default, an output error does not fail the pipeline.
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout))]
pub fn output_error_does_not_fail_pipeline_by_default(engine: &dyn PipelineTestEngine) {
    check_output_error_during_checkpoint(engine, false, None, false, false);
}

/// `fail_on_output_error` makes an output error fail the pipeline.
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout))]
pub fn fail_on_output_error_fails_pipeline(engine: &dyn PipelineTestEngine) {
    check_output_error_during_checkpoint(engine, true, None, true, false);
}

/// A connector's `fail_pipeline_on_error` makes its error fail the pipeline.
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout))]
pub fn fail_pipeline_on_error_fails_pipeline(engine: &dyn PipelineTestEngine) {
    check_output_error_during_checkpoint(engine, false, Some(true), true, false);
}

/// A connector's `fail_pipeline_on_error: false` overrides the pipeline's
/// `fail_on_output_error`.
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout))]
pub fn fail_pipeline_on_error_overrides_pipeline(engine: &dyn PipelineTestEngine) {
    check_output_error_during_checkpoint(engine, true, Some(false), false, false);
}

/// A fatal output error fails the pipeline too.
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout))]
pub fn fatal_output_error_fails_pipeline(engine: &dyn PipelineTestEngine) {
    check_output_error_during_checkpoint(engine, true, None, true, true);
}

/// A fatal output error does not fail the pipeline by default.
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout))]
pub fn fatal_output_error_does_not_fail_pipeline_by_default(engine: &dyn PipelineTestEngine) {
    check_output_error_during_checkpoint(engine, false, None, false, true);
}

/// A change to an output connector's `fail_pipeline_on_error` takes effect
/// when the pipeline resumes from a checkpoint, and the connector does not
/// count as modified, so it resumes in the state it had: here, paused
/// (issue #8310).
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn fail_pipeline_on_error_change_takes_effect_on_resume(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir.path().join("input.csv");
    File::create_new(&input_path).unwrap();
    let mut config = output_pause_config(
        &input_path,
        &tempdir.path().join("output1.csv"),
        &tempdir.path().join("output2.csv"),
        &storage_dir,
        false,
    );
    // Without a program IR, the restart cannot compare the programs, and it
    // treats every connector as modified.
    config.program_ir = Some(Arc::new(feldera_types::config::ProgramIr {
        mir: Default::default(),
        program_schema: json!({ "inputs": [], "outputs": [] }),
        circuit_ir: None,
        udf_library: None,
    }));

    append_input(&input_path, 0..100);
    let controller = start_output_pause_controller(engine, &config);
    wait_for_records(&controller, &[100, 100]);
    controller.pause_output_endpoint("test_output1").unwrap();
    controller.checkpoint().unwrap();
    controller.stop().unwrap();

    config
        .outputs
        .get_mut("test_output1")
        .unwrap()
        .connector_config
        .fail_pipeline_on_error = Some(true);
    let controller = start_output_pause_controller(engine, &config);
    assert!(
        controller
            .is_output_endpoint_paused("test_output1")
            .unwrap(),
        "the change modified the connector, so it did not resume paused"
    );
    let status = controller.inner.status.clone();
    let endpoint_id = status
        .output_status()
        .iter()
        .find(|(_, endpoint)| endpoint.endpoint_name == "test_output1")
        .map(|(id, _)| *id)
        .unwrap();
    assert!(
        status.output_error_fails_pipeline(endpoint_id),
        "the new value did not take effect"
    );
    controller.stop().unwrap();
}

/// An output error during a stop does not fail the pipeline, because the
/// user asked for the stop, but it still blocks checkpoints (issue #8310).
#[engine_test]
pub fn output_error_during_stop_does_not_fail_pipeline(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let input_path = tempdir.path().join("input.csv");
    File::create_new(&input_path).unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
        "fail_on_output_error": true,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_path.display().to_string(), "follow": true },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {},
    }))
    .unwrap();
    append_input(&input_path, 0..HELD_RECORDS);

    let errors = Arc::new(Mutex::new(Vec::new()));
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e)
            }),
        )
        .unwrap();
    let blocked = Arc::new(AtomicBool::new(false));
    let hold = Arc::new(AtomicBool::new(true));
    let endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap();
    controller
        .add_output_endpoint(
            "test_output1",
            &endpoint_config,
            Box::new(FailingOutputEndpoint {
                report_through_callbacks: true,
                ..FailingOutputEndpoint::new(&blocked, &hold)
            }),
            None,
        )
        .unwrap();
    controller.start();
    wait(|| blocked.load(Ordering::Acquire), default_timeout_ms()).unwrap();

    // The write fails after the stop has begun.
    let status = controller.inner.status.clone();
    controller.initiate_stop();
    hold.store(false, Ordering::Release);
    controller.stop().unwrap();

    let reported = errors.lock().unwrap().drain(..).collect::<Vec<_>>();
    assert_eq!(reported.len(), 1, "unexpected errors: {reported:?}");
    assert!(
        matches!(
            &*reported[0],
            ControllerError::OutputTransportError { fatal: false, .. }
        ),
        "an error during a stop failed the pipeline: {}",
        reported[0]
    );
    assert!(
        status.output_failure().is_some(),
        "an error during a stop did not block checkpoints"
    );
}

/// After an output error that fails the pipeline, a driver that stores the
/// controller's state with each transaction commits no more transactions,
/// and a checkpoint request fails instead of answering with the last commit
/// (issue #8310).
#[engine_test]
pub fn output_failure_stops_commits_with_state(engine: &dyn PipelineTestEngine) {
    let (controller, manual, calls) = start_commit_state_test(
        engine,
        CommitStateTest::new(),
        Box::new(|e, _| panic!("error: {e}")),
    );
    manual.push("1,true,,foo\n");
    wait(
        || !commit_states(&calls).is_empty(),
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the driver committed no transaction");
    controller
        .checkpoint()
        .expect("the last commit is a checkpoint");

    let failure = ControllerError::output_transport_error(
        "test_output1",
        false,
        anyhow::anyhow!("the destination refused the write"),
    );
    controller
        .inner
        .status
        .set_output_failure("test_output1", &failure);
    let commits = commit_states(&calls).len();

    // The record cannot count as processed, because that needs a commit.
    // The transaction instead stays in its commit phase.
    manual.push("2,true,,bar\n");
    wait(
        || {
            matches!(
                controller.inner.get_transaction_state(),
                TransactionState::Committing { .. }
            )
        },
        API_TRANSACTION_TIMEOUT_MS,
    )
    .expect("the transaction did not reach its commit phase");
    // Give a commit time to happen, if it were going to.
    for _ in 0..10 {
        controller.inner.request_step();
        sleep(Duration::from_millis(20));
    }
    assert_eq!(
        commit_states(&calls).len(),
        commits,
        "a transaction committed its state after the failure"
    );
    let error = controller
        .checkpoint()
        .expect_err("a commit before the failure answered a checkpoint request");
    assert!(
        matches!(&*error, ControllerError::OutputEndpointFailure { .. }),
        "unexpected checkpoint error: {error}"
    );
    controller.stop().unwrap();
}

/// The `CheckpointMetadata` that the state stored with checkpoint `uuid` names.
fn checkpoint_state_circuit(
    engine: &dyn PipelineTestEngine,
    config: &PipelineConfig,
    uuid: Uuid,
) -> CheckpointMetadata {
    open_storage(engine, config)
        .checkpoint(uuid)
        .unwrap()
        .circuit
        .expect("the state stored with the checkpoint has no circuit metadata")
}

/// A checkpoint's own `state.json` names the circuit checkpoint it belongs to.
///
/// Checkpoint sync reads `circuit` from this file to describe the checkpoint it
/// uploads, and a multihost host restoring a checkpoint the coordinator names
/// reads it to find the circuit to open.  Taking the metadata from
/// `CheckpointPublisher::metadata` puts it there; taking it from `publish`
/// instead, now that the file is written first, records a null circuit, which
/// fails the first reader and makes the second restore an empty circuit while
/// replaying from the checkpoint's input offsets, with no error to show for it.
///
/// This guards the ordering that the fix for #7031 introduced.  It is not a
/// regression test for the issue itself: before that fix the metadata was
/// already in hand when this file was written, so `circuit` was never null.
/// The other half of the fix, that the catalog entry appears only once this
/// file is on disk, is a crash window that no test here covers.
#[engine_test(requires(Storage, Checkpoints, StaticStorageLayout))]
pub fn checkpoint_state_file_names_its_own_circuit(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();
    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    File::create_new(&input_path).unwrap();

    const RECORDS: usize = 100;

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_path.display().to_string(), "follow": true },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {},
    }))
    .unwrap();

    append_input(&input_path, 0..RECORDS);

    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    wait(
        || {
            controller
                .status()
                .global_metrics
                .num_total_processed_records()
                >= RECORDS as u64
        },
        default_timeout_ms(),
    )
    .unwrap();

    // Two checkpoints, because a `state.json` that names the checkpoint before
    // it is wrong in a way that only the second checkpoint can show.
    for round in 0..2 {
        append_input(&input_path, (round + 1) * RECORDS..(round + 2) * RECORDS);
        let uuid = controller
            .checkpoint()
            .unwrap()
            .circuit
            .expect("the checkpoint the controller reports has no circuit metadata")
            .uuid;
        assert_eq!(
            checkpoint_state_circuit(engine, &config, uuid).uuid,
            uuid,
            "checkpoint {uuid}'s state.json names a different checkpoint"
        );
        assert!(published_checkpoints(engine, &config).contains(&uuid));
    }

    controller.stop().unwrap();
}

/// The state that a pipeline stores records the runtime version that wrote
/// it.  This checks both writers: the initial state of a fault-tolerant
/// pipeline, and a checkpoint.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance, StaticStorageLayout))]
pub fn stored_state_records_runtime_version(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test", "workers": 4,
        "storage_config": {"path": storage_dir},
        "storage": true, "fault_tolerance": {}, "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    let version = Some(crate::controller::checkpoint::runtime_version());

    let initial = open_storage(engine, &config)
        .latest_checkpoint()
        .unwrap()
        .expect("the fault-tolerant pipeline stored no initial state");
    assert!(
        initial.circuit.is_none(),
        "expected the initial state, but found a checkpoint"
    );
    assert_eq!(initial.runtime_version.as_deref(), version);

    controller.start();
    wait(|| !controller.is_replaying(), default_timeout_ms()).unwrap();
    let uuid = controller
        .checkpoint()
        .unwrap()
        .circuit
        .expect("the checkpoint the controller reports has no circuit metadata")
        .uuid;
    let checkpoint = open_storage(engine, &config).checkpoint(uuid).unwrap();
    assert_eq!(checkpoint.runtime_version.as_deref(), version);

    controller.stop().unwrap();
}

/// A restart resumes from the newest published checkpoint, even when the root
/// `state.json` still names the one before it, as a crash between publishing a
/// checkpoint and rewriting the root file leaves it.
#[engine_test(requires(Storage, Checkpoints))]
pub fn restart_resumes_from_newest_published_checkpoint(engine: &dyn PipelineTestEngine) {
    test_restart_from_newest_published_checkpoint(engine, false);
}

/// Exactly-once variant: journal replay starts at the newest checkpoint and
/// counts no record twice.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn ft_restart_resumes_from_newest_published_checkpoint(engine: &dyn PipelineTestEngine) {
    test_restart_from_newest_published_checkpoint(engine, true);
}

/// Restarts a pipeline, fault-tolerant if `fault_tolerant`, after a crash left the root
/// `state.json` naming the checkpoint before the newest, and checks that it resumes from the
/// newest.
fn test_restart_from_newest_published_checkpoint(
    engine: &dyn PipelineTestEngine,
    fault_tolerant: bool,
) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();
    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    File::create_new(&input_path).unwrap();

    const RECORDS: usize = 100;

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "fault_tolerance": if fault_tolerant { json!({}) } else { json!(null) },
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_path.display().to_string(), "follow": true },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {},
    }))
    .unwrap();
    let start_controller = || {
        engine
            .controller(
                &identity(&[Some("output")]),
                &config,
                Box::new(|e, _| panic!("error: {e}")),
            )
            .unwrap()
    };
    let processed_records = |controller: &Controller| {
        controller
            .status()
            .global_metrics
            .num_total_processed_records()
    };
    let wait_processed = |controller: &Controller, records: usize| {
        wait(
            || processed_records(controller) >= records as u64,
            default_timeout_ms(),
        )
        .unwrap();
    };
    let checkpoint_after = |controller: &Controller, records: usize| {
        wait_processed(controller, records);
        controller.checkpoint().unwrap()
    };

    let controller = start_controller();
    controller.start();
    append_input(&input_path, 0..RECORDS);
    let older = checkpoint_after(&controller, RECORDS);
    append_input(&input_path, RECORDS..2 * RECORDS);
    let newest = checkpoint_after(&controller, 2 * RECORDS);
    // Steps after the newest checkpoint, which the restart reads again from
    // the input or replays from the journal.
    append_input(&input_path, 2 * RECORDS..3 * RECORDS);
    wait_processed(&controller, 3 * RECORDS);
    controller.stop().unwrap();

    let older_uuid = older.circuit.as_ref().unwrap().uuid;
    engine.rewind_resume_state(&storage_dir, &older);

    let controller = start_controller();
    if fault_tolerant {
        // Replay runs before `start`, so check the count after it ends.
        wait(|| !controller.is_replaying(), default_timeout_ms()).unwrap();
        assert_eq!(
            processed_records(&controller),
            3 * RECORDS as u64,
            "replay did not start at checkpoint {}",
            newest.circuit.unwrap().uuid
        );
    } else {
        assert_eq!(
            processed_records(&controller),
            newest.processed_records,
            "the restart resumed from checkpoint {older_uuid}, which the root state.json names"
        );
    }

    // Later checkpoints, and the cleanup after each, leave a checkpoint that
    // the next restart can open.
    controller.start();
    checkpoint_after(&controller, 3 * RECORDS);
    append_input(&input_path, 3 * RECORDS..4 * RECORDS);
    checkpoint_after(&controller, 4 * RECORDS);
    controller.stop().unwrap();
    let controller = start_controller();
    assert_eq!(processed_records(&controller), 4 * RECORDS as u64);
    controller.stop().unwrap();
}

/// An output endpoint that accepts and discards everything, standing in for one
/// created through the API rather than the pipeline configuration.
struct DiscardOutputEndpoint;

impl OutputEndpoint for DiscardOutputEndpoint {
    fn connect(
        &mut self,
        _callbacks: Arc<dyn OutputEndpointCallbacks>,
    ) -> Result<(), anyhow::Error> {
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn push_buffer(&mut self, _buffer: &[u8]) -> Result<(), anyhow::Error> {
        Ok(())
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> Result<(), anyhow::Error> {
        unreachable!("the test uses a format that pushes buffers, not keys")
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

/// A connector that starts paused with `send_snapshot` keeps owing its
/// snapshot rather than dropping it, and receives it when it is started --
/// reflecting the state of the view at that moment, not at startup.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn output_connector_paused_defers_the_initial_snapshot(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();
    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    let output1_path = tempdir_path.join("output1.csv");
    let output2_path = tempdir_path.join("output2.csv");
    File::create_new(&input_path).unwrap();

    let mut config = output_pause_config(
        &input_path,
        &output1_path,
        &output2_path,
        &storage_dir,
        true,
    );
    config
        .outputs
        .get_mut("test_output1")
        .unwrap()
        .connector_config
        .send_snapshot = true;

    // The paused connector receives nothing, including its snapshot.
    append_input(&input_path, 0..100);
    let controller = start_output_pause_controller(engine, &config);
    wait_for_records(&controller, &[0, 100]);

    // More input, still nothing: the snapshot is deferred, not dropped.
    append_input(&input_path, 100..200);
    wait_for_records(&controller, &[0, 200]);

    // Starting the connector delivers the snapshot, which covers everything the
    // view holds by then -- both the records that arrived before the connector
    // was created and those that arrived while it was paused.
    controller.start_output_endpoint("test_output1").unwrap();
    wait_for_records(&controller, &[200, 200]);
    controller.stop().unwrap();

    check_file_contents(&output1_path, 0..200);
    check_file_contents(&output2_path, 0..200);
}

/// Replay tolerates a recorded pause for an output endpoint that no longer
/// exists.
///
/// Output endpoints are not journaled as a set: replay rebuilds them from the
/// pipeline configuration. An endpoint added through the API -- an `/egress`
/// stream, which the manager also reaches as connector `api-<uuid>` of its view
/// -- is not in that configuration, so its recorded paused state names an
/// endpoint that is gone. Failing over it would leave the pipeline unable to
/// start, and every retry would fail the same way.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn output_connector_pause_replays_without_the_endpoint(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();
    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    let output1_path = tempdir_path.join("output1.csv");
    let output2_path = tempdir_path.join("output2.csv");
    File::create_new(&input_path).unwrap();

    let config = output_pause_config(
        &input_path,
        &output1_path,
        &output2_path,
        &storage_dir,
        false,
    );

    // Add an endpoint the pipeline configuration does not have.
    append_input(&input_path, 0..100);
    let controller = start_output_pause_controller(engine, &config);
    let api_endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": { "name": "null_output" },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap();
    controller
        .add_output_endpoint(
            "test_output1.api-test",
            &api_endpoint_config,
            Box::new(DiscardOutputEndpoint),
            None,
        )
        .unwrap();

    // Let a step record it as running: an endpoint the journal has never seen
    // is written down with whatever state it has, and only a later change is
    // journaled as one.
    append_input(&input_path, 100..200);
    wait_for_records(&controller, &[200, 200]);

    // Now pause it, and feed the pipeline again so that the step carrying the
    // change reaches the journal.
    controller
        .pause_output_endpoint("test_output1.api-test")
        .unwrap();
    append_input(&input_path, 200..300);
    wait_for_records(&controller, &[300, 300]);
    controller.stop().unwrap();

    // The endpoint is gone on restart, so replaying its pause has nothing to
    // act on. The pipeline must come up all the same.
    let controller = start_output_pause_controller(engine, &config);
    append_input(&input_path, 300..400);
    wait_for_records(&controller, &[400, 400]);
    controller.stop().unwrap();
}

/// A pause survives a restart: the checkpoint records the state the user left
/// the connector in, and the journal carries a change that happened after the
/// last checkpoint.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn output_connector_pause_survives_restart(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let tempdir_path = tempdir.path();
    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    let output1_path = tempdir_path.join("output1.csv");
    let output2_path = tempdir_path.join("output2.csv");
    File::create_new(&input_path).unwrap();

    let config = output_pause_config(
        &input_path,
        &output1_path,
        &output2_path,
        &storage_dir,
        false,
    );

    // Round 0: pause the connector, then checkpoint, so that the checkpoint
    // carries the paused state.
    append_input(&input_path, 0..100);
    let controller = start_output_pause_controller(engine, &config);
    wait_for_records(&controller, &[100, 100]);
    controller.pause_output_endpoint("test_output1").unwrap();
    append_input(&input_path, 100..200);
    wait_for_records(&controller, &[100, 200]);
    controller.checkpoint().unwrap();
    controller.stop().unwrap();

    // Round 1: the connector comes back paused, and stays that way until it is
    // started again.  This round does not checkpoint, so only the journal
    // records the start.
    let controller = start_output_pause_controller(engine, &config);
    assert!(
        controller
            .is_output_endpoint_paused("test_output1")
            .unwrap()
    );
    append_input(&input_path, 200..300);
    wait_for_records(&controller, &[100, 300]);

    controller.start_output_endpoint("test_output1").unwrap();
    append_input(&input_path, 300..400);
    wait_for_records(&controller, &[200, 400]);
    controller.stop().unwrap();

    // Round 2: replaying the journal reproduces the start, over the paused
    // state that the round 0 checkpoint restores.
    let controller = start_output_pause_controller(engine, &config);
    assert!(
        !controller
            .is_output_endpoint_paused("test_output1")
            .unwrap()
    );
    controller.stop().unwrap();
}

/// Name of the view in the aliased-index tests.
const ALIASED_VIEW: &str = "test_output1";

/// Index names for the aliased-index tests.  The first sorts after the view's
/// name, as in feldera/feldera#7281; the second sorts before it.
const ALIASED_INDEXES: [&str; 2] = ["test_output1_idx", "idx1"];

/// Configuration of a CSV file connector on [`ALIASED_VIEW`] writing to `path`.
fn aliased_view_output(path: &Path) -> serde_json::Value {
    json!({
        "stream": ALIASED_VIEW,
        "transport": {
            "name": "file_output",
            "config": { "path": path.display().to_string() },
        },
        "format": { "name": "csv", "config": {} },
    })
}

/// An output endpoint that keeps the value of each keyed message and skips tombstones,
/// standing in for a transport that writes keys, such as Kafka.
struct KeyedOutputEndpoint(Arc<Mutex<Vec<u8>>>);

impl OutputEndpoint for KeyedOutputEndpoint {
    fn connect(
        &mut self,
        _callbacks: Arc<dyn OutputEndpointCallbacks>,
    ) -> Result<(), anyhow::Error> {
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn push_buffer(&mut self, _buffer: &[u8]) -> Result<(), anyhow::Error> {
        unreachable!("the test uses a format that pushes keys, not buffers")
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> Result<(), anyhow::Error> {
        if let Some(val) = val {
            self.0.lock().unwrap().extend_from_slice(val);
        }
        Ok(())
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

/// Attaches the connector `index_output` on `index`, an index of [`ALIASED_VIEW`], to
/// `controller`. The connector writes Debezium JSON.
///
/// # Returns
///
/// The values of the messages that the connector writes.
fn attach_aliased_index_output(
    controller: &Controller,
    index: &str,
    send_snapshot: bool,
) -> Arc<Mutex<Vec<u8>>> {
    let config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": ALIASED_VIEW,
        "index": index,
        "send_snapshot": send_snapshot,
        "transport": { "name": "null_output" },
        "format": {
            "name": "json",
            "config": { "update_format": "debezium", "json_flavor": "default" },
        },
    }))
    .unwrap();
    let output = Arc::new(Mutex::new(Vec::new()));
    controller
        .add_output_endpoint(
            "index_output",
            &config,
            Box::new(KeyedOutputEndpoint(output.clone())),
            None,
        )
        .unwrap();
    output
}

/// Ensures that `output`, Debezium JSON, holds exactly the rows of [`for_ids`] with the ids
/// in `expect`, each inserted once.
#[track_caller]
fn check_debezium_ids(output: &Mutex<Vec<u8>>, expect: Range<usize>) {
    let actual = read::debezium_updates(&relation(), &output.lock().unwrap()).unwrap();
    assert!(actual.weights().iter().all(|weight| *weight == 1));
    let expect = for_ids(expect);
    assert_eq!(actual.len(), expect.len());
    assert_eq!(actual.zset().unwrap(), expect.zset().unwrap());
}

/// Starts a controller for [`TestCircuit::AliasedIndex`].
///
/// # Arguments
///
/// * `input_path` - CSV file the pipeline reads in follow mode.
/// * `index` - Name of the view's index.
/// * `outputs` - Output connector configurations, keyed by connector name.
///
/// # Returns
///
/// The running controller.
fn start_aliased_index_controller(
    engine: &dyn PipelineTestEngine,
    input_path: &Path,
    index: &str,
    outputs: serde_json::Value,
) -> Controller {
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": input_path.display().to_string(),
                        "follow": true,
                    },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": outputs,
    }))
    .unwrap();

    let circuit = TestCircuit::AliasedIndex {
        key: key_relation(),
        relation: relation(),
        index: index.to_string(),
    };
    let controller = engine
        .controller(&circuit, &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    controller.start();
    controller
}

/// Checks that output endpoint `endpoint_name` transmits one record for each
/// of the first `n_records` input records.
///
/// Waits for the endpoint to process those input records first.  An endpoint
/// processes a step's input records even when the step gives it no output, so
/// a starved endpoint fails the check instead of timing out.
///
/// # Arguments
///
/// * `controller` - The pipeline's controller.
/// * `endpoint_name` - Name of the output endpoint.
/// * `n_records` - Number of input records, each producing one output record.
#[track_caller]
fn check_endpoint_transmitted(controller: &Controller, endpoint_name: &str, n_records: u64) {
    wait(
        || {
            output_endpoint_metrics(controller, endpoint_name).total_processed_input_records
                >= n_records
        },
        OUTPUT_TIMEOUT_MS,
    )
    .unwrap();
    assert_eq!(
        output_endpoint_metrics(controller, endpoint_name).transmitted_records,
        n_records,
        "endpoint '{endpoint_name}' processed the input without transmitting its output"
    );
}

/// Connectors on a materialized view and on its first index receive the same
/// output.
///
/// The circuit publishes the view and its first index through one output
/// handle, and reading a handle removes the step's updates from it.  The
/// controller must read the handle once and hand the updates to every
/// connector on either relation, whichever of the two names sorts first.
#[engine_test]
pub fn view_and_aliased_index_connectors_receive_the_same_output(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    for index in ALIASED_INDEXES {
        let tempdir = TempDir::new().unwrap();
        let input_path = tempdir.path().join("input.csv");
        let view_path = tempdir.path().join("view.csv");
        File::create_new(&input_path).unwrap();

        let controller = start_aliased_index_controller(
            engine,
            &input_path,
            index,
            json!({ "view_output": aliased_view_output(&view_path) }),
        );
        let index_output = attach_aliased_index_output(&controller, index, false);
        append_input(&input_path, 0..100);
        check_endpoint_transmitted(&controller, "view_output", 100);
        check_endpoint_transmitted(&controller, "index_output", 100);
        controller.stop().unwrap();

        check_file_contents(&view_path, 0..100);
        check_debezium_ids(&index_output, 0..100);
    }
}

/// Closing a connector on a materialized view does not starve a connector on
/// the view's first index, which shares the view's output handle.
///
/// This is feldera/feldera#7281: a client opened and closed an `/egress`
/// stream on the view before any input arrived.  From then on, the PostgreSQL
/// connector on the index received nothing, although the view held every
/// record.
#[engine_test]
pub fn closing_a_view_connector_does_not_starve_its_aliased_index(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    for index in ALIASED_INDEXES {
        let tempdir = TempDir::new().unwrap();
        let input_path = tempdir.path().join("input.csv");
        let view_path = tempdir.path().join("view.csv");
        File::create_new(&input_path).unwrap();

        let controller = start_aliased_index_controller(engine, &input_path, index, json!({}));
        let index_output = attach_aliased_index_output(&controller, index, false);

        // Connect a connector to the view and disconnect it, as an `/egress`
        // request does when its client goes away.
        let view_config: OutputEndpointConfig =
            serde_json::from_value(aliased_view_output(&view_path)).unwrap();
        let view_endpoint = controller
            .inner
            .connect_output("view_output", &view_config, None)
            .unwrap();
        controller.disconnect_output(&view_endpoint);

        append_input(&input_path, 0..100);
        check_endpoint_transmitted(&controller, "index_output", 100);
        controller.stop().unwrap();

        check_debezium_ids(&index_output, 0..100);
    }
}

/// A connector with `send_snapshot` on a materialized view's first index
/// starts with the view's contents.
///
/// The index shares the view's output handles, so the controller files the
/// connector under the view's name, and finds the view's snapshot under that
/// name.
#[engine_test]
pub fn aliased_index_connector_receives_the_snapshot(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    for index in ALIASED_INDEXES {
        let tempdir = TempDir::new().unwrap();
        let input_path = tempdir.path().join("input.csv");
        File::create_new(&input_path).unwrap();

        let controller = start_aliased_index_controller(engine, &input_path, index, json!({}));
        append_input(&input_path, 0..100);
        wait(
            || {
                controller
                    .status()
                    .global_metrics
                    .num_total_processed_records()
                    >= 100
            },
            OUTPUT_TIMEOUT_MS,
        )
        .unwrap();

        // Attach the connector after the view holds every record, so that
        // only the snapshot can deliver them.
        let index_output = attach_aliased_index_output(&controller, index, true);

        wait(
            || output_endpoint_metrics(&controller, "index_output").transmitted_records >= 100,
            OUTPUT_TIMEOUT_MS,
        )
        .unwrap_or_else(|()| panic!("the connector on '{index}' received no snapshot"));
        controller.stop().unwrap();

        check_debezium_ids(&index_output, 0..100);
    }
}

/// A connector attached to a materialized view between transactions receives
/// no output from before it was attached, even when the next transaction
/// takes several steps.
///
/// A materialized view's output handle receives every transaction's output,
/// with or without connectors.  In an explicit transaction, the connector's
/// group first reads the handle before the transaction commits, so the handle
/// must not still hold the output of the transaction that committed before
/// the connector was attached.
#[engine_test]
pub fn connector_attached_between_transactions_receives_no_earlier_output(
    engine: &dyn PipelineTestEngine,
) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let input_path = tempdir.path().join("input.csv");
    let output_path = tempdir.path().join("output.csv");
    File::create_new(&input_path).unwrap();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": input_path.display().to_string(),
                        "follow": true,
                    },
                },
                "format": { "name": "csv" },
            },
        },
        "outputs": {},
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    // The view has no connector while it processes these records.
    append_input(&input_path, 0..100);
    wait(
        || {
            controller
                .status()
                .global_metrics
                .num_total_processed_records()
                >= 100
        },
        OUTPUT_TIMEOUT_MS,
    )
    .unwrap();

    // Attach a connector between transactions, then feed an explicit
    // transaction, whose step reads the view's handle before the commit.
    let output_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": {
            "name": "file_output",
            "config": { "path": output_path.display().to_string() },
        },
        "format": { "name": "csv", "config": {} },
    }))
    .unwrap();
    controller
        .inner
        .connect_output("test_output1", &output_config, None)
        .unwrap();
    controller.start_transaction().unwrap();
    append_input(&input_path, 100..200);
    wait(
        || controller.status().num_total_circuit_input_records() >= 200,
        OUTPUT_TIMEOUT_MS,
    )
    .unwrap();

    controller
        .start_commit_transaction(TransactionToCommit::Open)
        .unwrap();
    wait(
        || {
            output_endpoint_metrics(&controller, "test_output1").total_processed_input_records
                >= 200
        },
        OUTPUT_TIMEOUT_MS,
    )
    .unwrap();
    controller.stop().unwrap();

    check_file_contents(&output_path, 100..200);
}

/// Runs a basic test of suspend and resume, without fault tolerance.
///
/// For each element of `rounds`, the test writes the specified number of
/// records to the input file, and starts the pipeline and waits for it to
/// process the data.  Then it suspends the pipeline, checks that the output
/// is as expected, and goes on to the next round.
fn test_suspend(engine: &dyn PipelineTestEngine, rounds: &[usize]) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();

    // This allows the temporary directory to be deleted when we finish.  If
    // you want to keep it for inspection instead, comment out the following
    // line and then remove the comment markers on the two lines after that.
    let tempdir_path = tempdir.path();
    //let tempdir_path = tempdir.into_path();
    //println!("{}", tempdir_path.display());

    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    let input_file = File::create(&input_path).unwrap();
    let output_path = tempdir_path.join("output.csv");

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": {
            "path": storage_dir,
        },
        "storage": true,
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": input_path,
                        "follow": true
                    }
                },
                "format": {
                    "name": "csv"
                }
            }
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
                    "name": "csv",
                    "config": {}
                }
            }
        }
    }))
    .unwrap();

    let mut writer = CsvWriterBuilder::new()
        .has_headers(false)
        .from_writer(&input_file);

    // Number of records written to the input.
    let mut total_records = 0usize;

    // Number of input records included in the latest checkpoint (always <=
    // total_records).
    let mut checkpointed_records = 0usize;

    for (round, n_records) in rounds.iter().copied().enumerate() {
        println!("--- round {round}: add {n_records} records and suspend --- ");

        // Write records to the input file.
        println!(
            "Writing records {total_records}..{}",
            total_records + n_records
        );
        if n_records > 0 {
            for id in total_records..total_records + n_records {
                writer.serialize(for_id(id)).unwrap();
            }
            writer.flush().unwrap();
            total_records += n_records;
        }

        // Start pipeline.
        println!("start pipeline");
        let controller = engine
            .controller(
                &identity(&[Some("output")]),
                &config,
                Box::new(|e, _| panic!("error: {e}")),
            )
            .unwrap();
        controller.start();

        // Wait for the records that are not in the checkpoint to be
        // processed or replayed.
        wait_for_output(
            &controller,
            checkpointed_records,
            checkpointed_records..total_records,
            &output_path,
        );

        // Suspend.
        println!("suspend");
        controller.suspend().unwrap();

        // Stop controller.
        println!("stop controller");
        controller.stop().unwrap();

        // Read output and compare. Our output adapter, which is not
        // fault-tolerant, truncates the output file to length 0 each
        // time. Therefore, the output file should contain all the records
        // in `checkpointed_records..total_records`.
        check_file_contents(&output_path, checkpointed_records..total_records);

        checkpointed_records = total_records;
        println!();
    }
}

#[engine_test(requires(Storage, Checkpoints, SuspendResume))]
pub fn suspend(engine: &dyn PipelineTestEngine) {
    test_suspend(engine, &[2500, 2500, 2500, 2500, 2500]);
}

/// Test suspend and resume with bootstrapping of modified parts of the circuit
/// on resume.
///
/// Starts the pipeline, then for each element of `rounds`:
///
/// * append the specified number of records to the input file
/// * wait for the newly added records to show up in the output file
/// * suspend the pipeline
/// * modify the pipeline by changing the persistent id of the output stream
/// * resume the pipeline, make sure that the entire input shows up in the
///   output stream.
fn test_bootstrap(engine: &dyn PipelineTestEngine, rounds: &[usize]) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();

    // This allows the temporary directory to be deleted when we finish.  If
    // you want to keep it for inspection instead, comment out the following
    // line and then remove the comment markers on the two lines after that.
    let tempdir_path = tempdir.path();
    //let tempdir_path = tempdir.into_path();
    //println!("{}", tempdir_path.display());

    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir_path.join("input.csv");
    let input_file = File::create(&input_path).unwrap();
    let output_path = tempdir_path.join("output.csv");

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": {
            "path": storage_dir,
        },
        "storage": true,
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": input_path,
                        "follow": true
                    }
                },
                "format": {
                    "name": "csv"
                }
            }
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
                    "name": "csv",
                    "config": {}
                }
            }
        }
    }))
    .unwrap();

    let mut writer = CsvWriterBuilder::new()
        .has_headers(false)
        .from_writer(&input_file);

    // Number of records written to the input.
    let mut total_records = 0usize;

    // Start pipeline.
    println!("start pipeline");
    let keep_program_diff = || ControllerOptions {
        keep_program_diff: true,
        ..ControllerOptions::default()
    };
    let mut controller = engine
        .controller_with_options(
            &identity(&[Some("v0")]),
            &config,
            keep_program_diff(),
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    let mut prev_output = 0;
    for (round, n_records) in rounds.iter().copied().enumerate() {
        println!("--- round {round}: add {n_records} records and suspend --- ");

        // Write records to the input file.
        println!(
            "Writing records {total_records}..{}",
            total_records + n_records
        );
        if n_records > 0 {
            for id in total_records..total_records + n_records {
                writer.serialize(for_id(id)).unwrap();
            }
            writer.flush().unwrap();
            total_records += n_records;
        }

        // Wait for the new records to be processed.
        wait_for_output(&controller, prev_output, 0..total_records, &output_path);
        prev_output += total_records;

        // Suspend.
        println!("suspend");
        controller.suspend().unwrap();

        // Stop controller.
        println!("stop controller");
        controller.stop().unwrap();

        // Resume modified pipeline.
        controller = engine
            .controller_with_options(
                &identity(&[Some(&format!("v{}", round + 1))]),
                &config,
                keep_program_diff(),
                Box::new(|e, _| panic!("error: {e}")),
            )
            .unwrap();
        controller.start();

        // Wait for the entire input to show up in the output stream.
        wait_for_output(&controller, prev_output, 0..total_records, &output_path);

        println!();
    }
}

#[engine_test(requires(Storage, Checkpoints, SuspendResume, Bootstrap))]
pub fn bootstrap(engine: &dyn PipelineTestEngine) {
    test_bootstrap(engine, &[2500, 2500, 2500, 2500, 2500]);
}

/// Waits for output endpoint 0 of `controller` to transmit `initial_n_records` records and
/// then the rows with `expected_ids`, and checks that the file at `csv_file_path` holds those
/// rows.
fn wait_for_output(
    controller: &Controller,
    initial_n_records: usize,
    expected_ids: Range<usize>,
    csv_file_path: &Path,
) {
    let expect_n = initial_n_records + expected_ids.len();

    println!("wait for records {initial_n_records}..{}", expect_n);

    let mut last_n = 0;

    // Make sure that the entire input shows up in the output file.
    wait(
        || {
            let n = controller
                .status()
                .output_status()
                .get(&0)
                .unwrap()
                .transmitted_records() as usize;
            if n > last_n {
                println!("received {n} records");
                last_n = n;
            }
            n >= expect_n
        },
        10_000,
    )
    .unwrap();

    // No more records should arrive, but give the controller some time
    // to send some more in case there's a bug.
    sleep(Duration::from_millis(100));

    // Then verify that the number is as expected.
    assert_eq!(
        controller
            .status()
            .output_status()
            .get(&0)
            .unwrap()
            .transmitted_records(),
        expect_n as u64
    );

    // Read output and compare. Our output adapter, which is not
    // fault-tolerant, truncates the output file to length 0 each
    // time. Therefore, the output file should contain all the records
    // in `checkpointed_records..total_records`.
    check_file_ids(csv_file_path, expected_ids);
}

#[engine_test(requires(Storage, Checkpoints, SuspendResume))]
pub fn suspend_empty(engine: &dyn PipelineTestEngine) {
    test_suspend(engine, &[0, 2500, 0, 2500, 0, 0, 0, 2500, 2500, 2500, 0]);
}

fn input_path(storage_dir: &Path, i: usize) -> PathBuf {
    storage_dir.join(format!("input{}.csv", i + 1))
}

fn output_path(storage_dir: &Path, i: usize) -> PathBuf {
    storage_dir.join(format!("output{}.csv", i + 1))
}

/// Buffering input wakes the circuit thread, whatever else is buffered.
///
/// A wake rule that reasons about how much is buffered has to know which
/// endpoints the next step polls, and gets it wrong every time that set
/// narrows: input buffered by an endpoint the step skips stays buffered, so
/// the global count never falls back and every other endpoint's wakeup is
/// swallowed.  Waking unconditionally and leaving the decision to
/// `StepTrigger` costs one trigger evaluation and cannot go stale.
///
/// A missed wakeup here is a hang, not a slowdown:
/// [`committed_connector_input_does_not_spin_the_circuit`] covers the case
/// end to end.
#[engine_test]
pub fn input_batch_wakes_the_circuit_thread(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        // High enough that a wake rule reading the buffered count would
        // suppress the wakeup below.
        "min_batch_size_records": 1_000_000,
        "clock_resolution_usecs": null,
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    let status = controller.status();

    let parker = Parker::new();
    let batch = BufferSize {
        records: 1,
        bytes: 1,
    };
    // A backlog no step will consume, of the kind a connector that has
    // committed the in-progress transaction leaves behind.
    status.input_batch_global(
        BufferSize {
            records: 1_000,
            bytes: 1_000,
        },
        parker.unparker(),
    );
    parker.park_timeout(Duration::ZERO);

    status.input_batch_global(batch, parker.unparker());

    controller.stop().unwrap();

    // Set, so `park` returns without blocking. Unset, this waits the full
    // timeout and the assertion fails.
    let start = Instant::now();
    parker.park_timeout(Duration::from_secs(10));
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "buffering input did not wake the circuit thread"
    );
}

/// The idle step timer fires after [IDLE_STEP_INTERVAL] with no step, and then
/// at most once in each interval.
#[test]
fn idle_step_timer() {
    let start = Instant::now();
    let at = |secs: u64| start + Duration::from_secs(secs);
    let mut timer = IdleStepTimer::new(start);

    assert!(!timer.due(at(0), 0));
    assert!(!timer.due(at(4), 0));
    assert!(timer.due(at(5), 0));
    // Rate limit: not again in the same interval.
    assert!(!timer.due(at(6), 0));
    assert!(timer.due(at(10), 0));

    // A step restarts the timer.
    assert!(!timer.due(at(11), 1));
    assert!(!timer.due(at(15), 1));
    assert!(timer.due(at(16), 1));
}

/// The push timer waits for the newest checkpoint until the pipeline has
/// pushed it, and never on a host of a multihost pipeline.
#[test]
fn timed_push_waits_for_a_checkpoint_that_is_not_pushed() {
    let interval = Duration::from_secs(10);
    let pushed_at = Instant::now();
    let pushed = uuid::Uuid::now_v7();
    let newest = uuid::Uuid::now_v7();
    let last_sync = LastCheckpoint {
        timestamp: pushed_at,
        id: Some(pushed),
    };
    let next = |checkpoint: Option<uuid::Uuid>,
                interval: Option<Duration>,
                push_requested: bool,
                coordinated: bool| {
        let last_checkpoint = LastCheckpoint {
            timestamp: pushed_at,
            id: checkpoint,
        };
        TimedPush::next(
            interval,
            &last_checkpoint,
            &last_sync,
            push_requested,
            coordinated,
        )
    };

    assert_eq!(
        next(Some(newest), Some(interval), false, false),
        Some(TimedPush {
            checkpoint: newest,
            at: pushed_at + interval,
        })
    );
    // Nothing to push.
    assert_eq!(next(Some(pushed), Some(interval), false, false), None);
    assert_eq!(next(None, Some(interval), false, false), None);
    assert_eq!(
        next(Some(uuid::Uuid::nil()), Some(interval), false, false),
        None
    );
    // No push timer, or a push requested already.
    assert_eq!(next(Some(newest), None, false, false), None);
    assert_eq!(next(Some(newest), Some(interval), true, false), None);
    // The coordinator of a multihost pipeline starts the pushes of its hosts.
    assert_eq!(next(Some(newest), Some(interval), false, true), None);
}

/// An idle pipeline parks until its push timer and then pushes. A host of a
/// multihost pipeline does not park until a push that only its coordinator
/// starts: that deadline is soon in the past, and the host's circuit thread
/// would spin until the coordinator's push.
#[engine_test]
pub fn push_timer_wakes_only_a_pipeline_that_pushes_by_itself(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    let inner = controller.inner.clone();
    // A stopped controller requests no more steps, so each call of `trigger`
    // below sees only the state that the test sets up.
    controller.stop().unwrap();
    inner.status.unset_step_requested(StepInputs::All);

    let mut trigger = StepTrigger::new(inner);
    trigger.checkpoint_interval = None;
    let pushed = LastCheckpoint {
        timestamp: Instant::now(),
        id: Some(uuid::Uuid::now_v7()),
    };
    let newest = LastCheckpoint {
        timestamp: Instant::now(),
        id: Some(uuid::Uuid::now_v7()),
    };
    let selection = StepSelection {
        inputs: StepInputs::All,
        committed: HashSet::new(),
    };
    let decide = |trigger: &mut StepTrigger, request: Option<StepRequest>| {
        trigger.trigger(
            newest.clone(),
            pushed.clone(),
            false,
            false,
            false,
            false,
            false,
            &selection,
            request,
            0,
        )
    };

    // Before the timer expires, an idle pipeline parks until it.
    let interval = Duration::from_secs(3600);
    trigger.sync_interval = Some(interval);
    assert_eq!(
        decide(&mut trigger, None),
        Action::Park(Some(pushed.timestamp + interval))
    );

    // Once the timer expires, the pipeline pushes its newest checkpoint.
    trigger.sync_interval = Some(Duration::ZERO);
    assert_eq!(
        decide(&mut trigger, None),
        Action::SyncCheckpoint(newest.id.unwrap())
    );

    // A host that waits for its coordinator parks without that deadline.
    let request = StepRequest::new(0, StepAction::Trigger, StepInputs::All);
    let Action::Park(deadline) = decide(&mut trigger, Some(request)) else {
        panic!("a host with nothing to do must park");
    };
    assert!(
        deadline.is_none_or(|deadline| deadline > Instant::now()),
        "the host parks until {deadline:?}, which has passed, so its circuit thread spins"
    );
}

/// An idle pipeline whose checkpoint timer expired requests a checkpoint.
/// While that checkpoint is requested, for example while it waits for an
/// output connector, the pipeline does not park until the expired timer:
/// that deadline is in the past, so the circuit thread would spin until the
/// checkpoint completes (#8120).
#[engine_test]
pub fn requested_checkpoint_does_not_spin(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    let inner = controller.inner.clone();
    // A stopped controller requests no more steps, so each call of `trigger`
    // below sees only the state that the test sets up.
    controller.stop().unwrap();
    inner.status.unset_step_requested(StepInputs::All);

    let mut trigger = StepTrigger::new(inner);
    // The checkpoint timer expires at once.
    trigger.checkpoint_interval = Some(Duration::ZERO);
    trigger.sync_interval = None;
    let last_checkpoint = LastCheckpoint {
        timestamp: Instant::now(),
        id: Some(uuid::Uuid::now_v7()),
    };
    let selection = StepSelection {
        inputs: StepInputs::All,
        committed: HashSet::new(),
    };
    let decide = |trigger: &mut StepTrigger, checkpoint_requested: bool| {
        trigger.trigger(
            last_checkpoint.clone(),
            last_checkpoint.clone(),
            false,
            false,
            false,
            checkpoint_requested,
            false,
            &selection,
            None,
            0,
        )
    };

    assert_eq!(decide(&mut trigger, false), Action::Checkpoint);

    let Action::Park(deadline) = decide(&mut trigger, true) else {
        panic!("an idle pipeline that waits for a checkpoint must park");
    };
    assert!(
        deadline.is_none_or(|deadline| deadline > Instant::now()),
        "the pipeline parks until {deadline:?}, which has passed, so its circuit thread spins"
    );
}

/// A step request that a step with only some inputs takes is deferred to the
/// next step with every input, once.  Without a request, no step happens.
#[engine_test]
pub fn partial_step_defers_its_step_request(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "clock_resolution_usecs": null,
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    let inner = controller.inner.clone();
    // A stopped controller requests no more steps, so each call of `trigger`
    // below sees only the state that the test sets up.
    controller.stop().unwrap();
    inner.status.unset_step_requested(StepInputs::All);

    let mut trigger = StepTrigger::new(inner.clone());
    trigger.checkpoint_interval = None;
    let last = LastCheckpoint {
        timestamp: Instant::now(),
        id: None,
    };
    let decide = |trigger: &mut StepTrigger, inputs: StepInputs| {
        let selection = StepSelection {
            inputs,
            committed: HashSet::new(),
        };
        let action = trigger.trigger(
            last.clone(),
            last.clone(),
            false,
            false,
            false,
            false,
            false,
            &selection,
            None,
            0,
        );
        action == Action::Step
    };

    // Without a request, no selection steps, so a start adds no step.
    for inputs in [StepInputs::Paused, StepInputs::All] {
        assert!(!decide(&mut trigger, inputs), "{inputs:?} stepped");
    }

    for partial in [StepInputs::Paused, StepInputs::CheckpointBarriers] {
        // A partial step takes the request, and the next partial selection
        // does not step again, so a paused pipeline does not spin.
        inner.request_step();
        assert!(decide(&mut trigger, partial), "{partial:?} did not step");
        assert!(!decide(&mut trigger, partial), "{partial:?} stepped again");

        // The next step with every input takes the request, once.
        assert!(
            decide(&mut trigger, StepInputs::All),
            "the request that {partial:?} took is lost"
        );
        assert!(
            !decide(&mut trigger, StepInputs::All),
            "the request that {partial:?} took stepped twice"
        );
    }
}

/// Waits until `controller` takes no step for 1 s, so that the steps after
/// `start()` are done, and returns the step count.
fn wait_for_idle(controller: &Controller) -> u64 {
    let steps = || controller.status().global_metrics.total_initiated_steps();
    loop {
        let before = steps();
        sleep(Duration::from_secs(1));
        if steps() == before {
            return before;
        }
    }
}

/// An idle pipeline under high memory pressure takes a step, so that the ad-hoc
/// snapshot releases batches that merges or spills replaced.
#[engine_test]
pub fn idle_pipeline_steps_under_memory_pressure(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    // A 1 MB budget keeps the memory pressure critical.
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "max_rss": ConfigSize::from_mb(1),
        "clock_resolution_usecs": null,
        "inputs": {}
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    let steps = || controller.status().global_metrics.total_initiated_steps();
    let before = wait_for_idle(&controller);
    let timeout = IDLE_STEP_INTERVAL + Duration::from_secs(10);
    wait(|| steps() > before, timeout.as_millis() as u64)
        .expect("an idle pipeline under memory pressure did not step");

    controller.stop().unwrap();
}

/// Without memory pressure, an idle pipeline takes no step.
#[engine_test]
pub fn idle_pipeline_does_not_step_without_memory_pressure(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "clock_resolution_usecs": null,
        "inputs": {}
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    // The limit comes from the host's available memory, so a host that is
    // short of memory can have high pressure. This test checks nothing then.
    let pressure = controller.inner.runtime.memory_pressure();
    if pressure.is_some_and(|(pressure, _)| pressure >= MemoryPressure::High) {
        info!("skipping the test: memory pressure is {pressure:?}");
        controller.stop().unwrap();
        return;
    }

    let steps = || controller.status().global_metrics.total_initiated_steps();
    let before = wait_for_idle(&controller);
    let timeout = IDLE_STEP_INTERVAL + Duration::from_secs(3);
    assert!(
        wait(|| steps() > before, timeout.as_millis() as u64).is_err(),
        "an idle pipeline without memory pressure stepped"
    );

    controller.stop().unwrap();
}

/// Starts a pipeline with one file input and one file output per entry of `barriers`, each
/// input in `storage_dir` with that barrier.
fn start_controller(
    engine: &dyn PipelineTestEngine,
    storage_dir: &Path,
    barriers: &[usize],
) -> Controller {
    start_controller_with_error_cb(
        engine,
        storage_dir,
        barriers,
        Box::new(|e, _| panic!("error: {e}")),
    )
}

/// Like [`start_controller`], with `error_cb` as the controller's error
/// callback.
fn start_controller_with_error_cb(
    engine: &dyn PipelineTestEngine,
    storage_dir: &Path,
    barriers: &[usize],
    error_cb: ControllerErrorCallback,
) -> Controller {
    let n = barriers.len();
    for (i, barrier) in barriers.iter().copied().enumerate() {
        set_barrier(input_path(storage_dir, i).to_str().unwrap(), barrier);
    }

    let mut config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": {
            "path": storage_dir,
        },
        "storage": true,
        "clock_resolution_usecs": null,
        "inputs": {}
    }))
    .unwrap();

    for i in 0..n {
        config.inputs.insert(
            format!("test_input{}", i + 1).into(),
            serde_json::from_value(json!({
                "stream": format!("test_input{}", i + 1),
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": input_path(storage_dir, i),
                        "follow": true
                    }
                },
                "format": {
                    "name": "csv"
                }
            }))
            .unwrap(),
        );

        let output_path = output_path(storage_dir, i);
        let _ = std::fs::remove_file(&output_path);
        config.outputs.insert(
            format!("test_output{}", i + 1).into(),
            serde_json::from_value(json!({
                "stream": format!("test_output{}", i + 1),
                "transport": {
                    "name": "file_output",
                    "config": {
                        "path": output_path,
                    }
                },
                "format": {
                    "name": "csv"
                }
            }))
            .unwrap(),
        );
    }

    let persistent_output_ids = (1..=n).map(|i| format!("output{i}")).collect::<Vec<_>>();
    let persistent_strs = persistent_output_ids
        .iter()
        .map(|s| Some(s.as_str()))
        .collect::<Vec<_>>();
    let controller = engine
        .controller(&identity(&persistent_strs), &config, error_cb)
        .unwrap();

    controller.start();
    controller
}

/// Suspend fails with an actionable error, instead of waiting forever, when an
/// input endpoint failed while it held a barrier.
///
/// The controller keeps a failed endpoint in the pipeline status. Its barrier
/// flag is set by the last step it reported, and a failed endpoint never
/// reports a step again, so the flag never clears.
#[engine_test(requires(Storage, Checkpoints, SuspendResume))]
pub fn failed_input_at_barrier_fails_suspend(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let input = input_path(&storage_dir, 0);
    let input_file = File::create(&input).unwrap();
    let mut writer = CsvWriterBuilder::new()
        .has_headers(false)
        .from_writer(&input_file);
    for id in 0..1000 {
        writer.serialize(for_id(id)).unwrap();
    }
    writer.flush().unwrap();

    // The barrier lies past the end of the file, so the endpoint holds it.
    let controller = start_controller_with_error_cb(
        engine,
        &storage_dir,
        &[2000],
        Box::new(|e, _| tprintln!("controller error: {e}")),
    );
    wait_for_records(&controller, &[1000]);
    assert!(
        controller
            .status()
            .input_status()
            .get(&0)
            .unwrap()
            .is_barrier()
    );

    set_failure(input.to_str().unwrap());
    wait(
        || {
            controller
                .status()
                .input_status()
                .get(&0)
                .is_none_or(|status| status.fatal_error.lock().unwrap().is_some())
        },
        default_timeout_ms(),
    )
    .expect("the input endpoint did not fail");

    // The controller sees that the endpoint stopped during a step. This
    // pipeline has no clock and no new input, so request steps.
    for _ in 0..10 {
        controller.request_step();
        sleep(Duration::from_millis(200));
    }

    let (sender, receiver) = mpsc::channel();
    controller.start_suspend(Box::new(move |result| sender.send(result).unwrap()));
    let result = receiver
        .recv_timeout(Duration::from_secs(30))
        .expect("suspend did not complete within 30s of the input endpoint failing at a barrier");
    let error = result
        .expect_err("suspend succeeded although the failed input endpoint holds a barrier")
        .to_string();
    assert!(
        error.contains("failed with a fatal error at a position that cannot be checkpointed"),
        "unexpected suspend error: {error}"
    );
    let endpoint_name = controller.status().input_status()[&0].endpoint_name.clone();
    assert_eq!(
        controller.permanent_checkpoint_errors(),
        Some(vec![
            feldera_types::suspend::PermanentSuspendError::FailedInputEndpointBarrier(
                endpoint_name
            )
        ])
    );

    controller.stop().unwrap();
}

/// A checkpoint taken after an input endpoint was removed while it held a
/// barrier must not crash the pipeline.
///
/// Pruning resume entries during an input step is not enough: an immediate
/// checkpoint can run without another step. A removed barrier entry has no
/// seek position, and must not be serialized into that checkpoint.
#[engine_test(requires(Storage, Checkpoints))]
pub fn checkpoint_after_removing_input_at_barrier(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let input_file = File::create(input_path(&storage_dir, 0)).unwrap();
    let mut writer = CsvWriterBuilder::new()
        .has_headers(false)
        .from_writer(&input_file);
    for id in 0..1000 {
        writer.serialize(for_id(id)).unwrap();
    }
    writer.flush().unwrap();

    // The barrier lies past the end of the file, so the endpoint holds it.
    let controller = start_controller(engine, &storage_dir, &[2000]);
    wait_for_records(&controller, &[1000]);
    assert!(
        controller
            .status()
            .input_status()
            .get(&0)
            .unwrap()
            .is_barrier()
    );

    controller.disconnect_input(&0);
    // Do not request intervening steps: they would prune the stale entry and
    // hide the immediate-checkpoint failure.
    let checkpoint = controller
        .checkpoint()
        .expect("checkpoint immediately after removing the input endpoint failed");
    assert!(checkpoint.config.inputs.is_empty());
    assert!(checkpoint.input_metadata.0.is_empty());
    assert!(checkpoint.input_statistics.is_empty());
    controller.stop().unwrap();
}

/// Removal after capturing configuration must not discard that input's cursor
/// or statistics from the same checkpoint.
#[engine_test(requires(Storage, Checkpoints))]
pub fn checkpoint_removal_between_snapshots_keeps_cursor(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let input_file = File::create(input_path(&storage_dir, 0)).unwrap();
    let mut writer = CsvWriterBuilder::new()
        .has_headers(false)
        .from_writer(&input_file);
    for id in 0..1000 {
        writer.serialize(for_id(id)).unwrap();
    }
    writer.flush().unwrap();
    let controller = start_controller(engine, &storage_dir, &[0]);
    wait_for_records(&controller, &[1000]);
    let inner = controller.inner.clone();
    *controller.inner.checkpoint_snapshot_hook.lock().unwrap() =
        Some(Box::new(move || inner.disconnect_input(&0)));
    let checkpoint = controller.checkpoint().unwrap();
    controller.stop().unwrap();
    assert!(checkpoint.config.inputs.contains_key("test_input1"));
    assert!(
        checkpoint.input_metadata.0.contains_key("test_input1"),
        "checkpoint restores the input, but omits its seek cursor"
    );
    assert!(checkpoint.input_statistics.contains_key("test_input1"));
}

/// Test suspend when barriers are involved, with one input
///
/// An input endpoint that supports suspend and resume can emit a barrier,
/// specifically [feldera_adapterlib::transport::Resume::Barrier], when it
/// can't suspend after a particular step.  When a suspend is requested and
/// there's a barrier, the controller advances the input endpoints with
/// barriers (and only those input endpoints) until past the barrier.
///
/// This tests:
///
/// - A barrier on one input that is released after one step.
///
/// - A barrier on one input that is released after multiple steps.
///
/// Ignored on aarch64.
#[engine_test(
    ignore_if(target_arch = "aarch64"),
    requires(Storage, Checkpoints, SuspendResume)
)]
pub fn suspend_barrier(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();

    // This allows the temporary directory to be deleted when we finish.  If
    // you want to keep it for inspection instead, comment out the following
    // line and then remove the comment markers on the two lines after that.
    let tempdir_path = tempdir.path();
    //let tempdir_path = tempdir.into_path();
    //println!("{}", tempdir_path.display());

    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();
    let input_file = File::create(input_path(&storage_dir, 0)).unwrap();

    let mut writer = CsvWriterBuilder::new()
        .has_headers(false)
        .from_writer(&input_file);

    // Write records to the input file.
    tprintln!("Writing records 0..4000");
    for id in 0..4000 {
        writer.serialize(for_id(id)).unwrap();
    }
    writer.flush().unwrap();

    // Start pipeline.
    tprintln!("start pipeline");

    let controller = start_controller(engine, &storage_dir, &[5000]);

    // Wait for the records that are not in the checkpoint to be
    // processed or replayed.
    tprintln!("wait for 4000 records 0..4000");
    wait_for_records(&controller, &[4000]);

    // Suspend.
    let (sender, receiver) = mpsc::channel();
    tprintln!("start suspend");
    let suspend_request_step = controller.status().global_metrics.total_initiated_steps();
    controller.start_suspend(Box::new(move |result| sender.send(result).unwrap()));

    // Suspend should not succeed, because of the barrier.
    sleep(Duration::from_millis(1000));
    receiver.try_recv().unwrap_err();

    // Write 1000 more records.
    for id in 4000..5000 {
        writer.serialize(for_id(id)).unwrap();
    }
    writer.flush().unwrap();

    // Suspend should now succeed, because we crossed the barrier.
    receiver
        .recv_timeout(Duration::from_millis(100000))
        .unwrap()
        .unwrap();
    assert_bounded_suspend_steps(&controller, suspend_request_step);

    // Stop controller.
    tprintln!("stop controller");
    controller.stop().unwrap();

    // Read output and compare. Our output adapter, which is not
    // fault-tolerant, truncates the output file to length 0 each
    // time. Therefore, the output file should contain all the records
    // in `0..5000`
    check_file_contents(&output_path(&storage_dir, 0), 0..5000);

    // Restart the controller.  It should output no records initially
    // because the checkpoint covered all of them.
    let controller = start_controller(engine, &storage_dir, &[5000]);
    wait_for_records(&controller, &[5000]);

    tprintln!("start suspend");
    let (sender, receiver) = mpsc::channel();
    let mut sender = Some(sender);

    for i in 0..5 {
        // Make sure suspend hasn't completed yet.
        receiver.try_recv().unwrap_err();

        let start = (i + 5) * 1000;
        let end = start + 1000;
        tprintln!("writing records {start}..{end}");
        for id in start..end {
            writer.serialize(for_id(id)).unwrap();
        }
        writer.flush().unwrap();
        tprintln!("waiting for {end} records");
        // After the first iteration a suspend is pending: the controller only
        // advances barrier inputs while re-attempting the checkpoint each step,
        // so output can lag under CI CPU load. Use the longer budget.
        wait_for_records_within(&controller, &[end], SUSPEND_OUTPUT_TIMEOUT_MS);
        check_file_contents(&(output_path(&storage_dir, 0)), 5000..end);

        if let Some(sender) = sender.take() {
            // Start suspend.  It should not succeed, because of the barrier.
            //
            // (We need to output some records before we do this, otherwise
            // it would succeed immediately because we haven't stepped past
            // the checkpoint.)
            controller.start_suspend(Box::new(move |result| sender.send(result).unwrap()));
        }
    }

    // Suspend should now succeed, because we crossed the barrier.
    receiver
        .recv_timeout(Duration::from_millis(100000))
        .unwrap()
        .unwrap();
}

/// Test suspend when barriers are involved, with multiple inputs.
///
/// An input endpoint that supports suspend and resume can emit a barrier,
/// specifically [feldera_adapterlib::transport::Resume::Barrier], when it
/// can't suspend after a particular step.  When a suspend is requested and
/// there's a barrier, the controller advances the input endpoints with
/// barriers (and only those input endpoints) until past the barrier.
///
/// This tests writing to multiple inputs that all have different barriers,
/// and ensures that suspend occurs as soon as all the barriers are
/// released, and that the other inputs don't advance further than needed
/// for their barriers.
fn suspend_multiple_barriers(engine: &dyn PipelineTestEngine, n_inputs: usize) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();

    // This allows the temporary directory to be deleted when we finish.  If
    // you want to keep it for inspection instead, comment out the following
    // line and then remove the comment markers on the two lines after that.
    let tempdir_path = tempdir.path();
    //let tempdir_path = tempdir.into_path();
    //println!("{}", tempdir_path.display());

    let storage_dir = tempdir_path.join("storage");
    create_dir(&storage_dir).unwrap();

    let input_files = (0..n_inputs)
        .map(|i| File::create(input_path(&storage_dir, i)).unwrap())
        .collect::<Vec<_>>();

    let mut writers = (0..n_inputs)
        .map(|i| {
            CsvWriterBuilder::new()
                .has_headers(false)
                .from_writer(&input_files[i])
        })
        .collect::<Vec<_>>();

    // Write records to the input files.
    tprintln!("Writing 1000 records to each of {n_inputs} files");
    for writer in writers.iter_mut().take(n_inputs) {
        for id in 0..1000 {
            writer.serialize(for_id(id)).unwrap();
        }
        writer.flush().unwrap();
    }

    // Start pipeline.
    tprintln!("start pipeline");

    // The barrier for input 0 is record 0,
    // for input 1 is record 1000,
    // for input 2 is record 2000,
    // and so on.
    let barriers = (0..n_inputs).map(|i| i * 1000).collect::<Vec<_>>();
    let controller = start_controller(engine, &storage_dir, &barriers);

    // Wait for the first 1000 records in each file to be read and copied to the
    // output.
    tprintln!("wait for 1000 records in each file");
    let mut written = repeat_n(1000, n_inputs).collect::<Vec<_>>();
    wait_for_records(&controller, &written);

    // Start a suspend operation.
    //
    // If we have 1 or 2 inputs, the suspend will complete quickly, because
    // we're past all the barriers; otherwise, it will not complete due to
    // barriers, since each input only has 1000 records so far.
    let (sender, receiver) = mpsc::channel();
    tprintln!("start suspend");
    let suspend_request_step = controller.status().global_metrics.total_initiated_steps();
    controller.start_suspend(Box::new(move |result| sender.send(result).unwrap()));

    // Iterate as long as we shouldn't have reached the barrier, adding records
    // round-robin to input 0, then to input 1, and so on, 1000 records at a
    // time.
    fn expectations(written: &[usize], barriers: &[usize]) -> Vec<usize> {
        written
            .iter()
            .zip(barriers.iter())
            .map(|(&written, &barrier)| min(written, barrier).max(1000))
            .collect()
    }
    let mut next = 0;
    while written
        .iter()
        .zip(barriers.iter())
        .any(|(&written, &barrier)| written < barrier)
    {
        // Suspend shouldn't have succeeded; check.
        sleep(Duration::from_millis(1000));
        receiver.try_recv().unwrap_err();

        // Write 1000 more records to the `next` input.
        tprintln!("writing 1000 more records to test_input{}", next + 1);
        for id in written[next]..written[next] + 1000 {
            writers[next].serialize(for_id(id)).unwrap();
        }
        writers[next].flush().unwrap();
        written[next] += 1000;
        next = (next + 1) % n_inputs;

        // Wait for the records to be written to the output, then check that
        // we got exactly what we expect on output.
        //
        // We won't get any more records on output from inputs that have reached
        // their barrier, so the writes to inputs 0 and 1 won't have any effect
        // here.
        tprintln!("total written: {written:?}");
        let expect = expectations(&written, &barriers);
        // A suspend is pending here: the controller only advances barrier inputs
        // while re-attempting the checkpoint each step, so output can lag far
        // behind under CI CPU load. Use the longer budget.
        wait_for_records_within(&controller, &expect, SUSPEND_OUTPUT_TIMEOUT_MS);
        for (i, expectation) in expect.iter().enumerate().take(n_inputs) {
            check_file_contents(&output_path(&storage_dir, i), 0..*expectation);
        }
    }

    // Suspend should now succeed, because we crossed the barrier.
    receiver
        .recv_timeout(Duration::from_millis(100000))
        .unwrap()
        .unwrap();
    assert_bounded_suspend_steps(&controller, suspend_request_step);

    // Stop controller.
    tprintln!("stop controller");
    controller.stop().unwrap();

    // Check output one more time.
    tprintln!("check output one more time now that controller is stopped");
    let expect = expectations(&written, &barriers);
    for (i, e) in expect.iter().enumerate().take(n_inputs) {
        check_file_contents(&output_path(&storage_dir, i), 0..*e);
    }

    // Now restart the controller and wait for all the records that we wrote
    // beyond the barriers get copied to output (and nothing else).
    tprintln!("restart controller and wait for records beyond the barriers");
    let controller = start_controller(engine, &storage_dir, &barriers);
    wait_for_records(&controller, &written);
    for i in 0..n_inputs {
        check_file_contents(&output_path(&storage_dir, i), expect[i]..written[i]);
    }
}

#[engine_test(requires(Storage, Checkpoints, SuspendResume))]
pub fn suspend_barrier2(engine: &dyn PipelineTestEngine) {
    suspend_multiple_barriers(engine, 2);
}

#[engine_test(requires(Storage, Checkpoints, SuspendResume))]
pub fn suspend_barrier3(engine: &dyn PipelineTestEngine) {
    suspend_multiple_barriers(engine, 3);
}

#[engine_test(requires(Storage, Checkpoints, SuspendResume))]
pub fn suspend_barrier4(engine: &dyn PipelineTestEngine) {
    suspend_multiple_barriers(engine, 4);
}

#[engine_test(requires(Storage, Checkpoints, SuspendResume))]
pub fn suspend_barrier5(engine: &dyn PipelineTestEngine) {
    suspend_multiple_barriers(engine, 5);
}

/// Test that `ControllerStatus` and its `ExternalControllerStatus` conversion produce identical JSON.
///
/// This test verifies that:
/// 1. A `ControllerStatus` instance with detailed mock data can be serialized to JSON
/// 2. Converting it to `ExternalControllerStatus` via `to_api_type()` and serializing produces the same JSON
/// 3. All fields (global metrics, suspend errors, input/output endpoints) are correctly preserved
///
/// This ensures consistency between the internal representation (with atomics/mutexes) and
/// the external API type used for HTTP responses.
#[test]
fn test_external_controller_status_serialization() {
    use crate::controller::stats::InputEndpointStatus;
    use crate::{ControllerStatus, OutputEndpointConfig, PipelineState};
    use feldera_types::suspend::{PermanentSuspendError, SuspendError};
    use jiff::Timestamp;
    use std::sync::atomic::Ordering;
    use uuid::Uuid;

    // Helper function to create a ControllerStatus with detailed mock values
    fn create_mock_status() -> ControllerStatus {
        let config = serde_json::from_value(json!({
            "name": "test_pipeline",
            "workers": 4,
        }))
        .unwrap();

        let mut status = ControllerStatus::new(config, 998500, None, Uuid::nil());

        // Configure global metrics using available public API
        status.set_state(PipelineState::Paused);
        status.set_bootstrap_in_progress(false);

        // Set public atomic fields
        status.global_metrics.start_time = Timestamp::from_second(1700000000).unwrap();
        status.global_metrics.incarnation_uuid =
            Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        status.global_metrics.initial_start_time = Timestamp::from_second(1699999000).unwrap();
        status
            .global_metrics
            .storage_bytes
            .store(1024 * 1024 * 1024 * 2, Ordering::Relaxed); // 2 GB
        status
            .global_metrics
            .storage_mb_secs
            .store(500000, Ordering::Relaxed);
        status
            .global_metrics
            .runtime_elapsed_msecs
            .store(98000, Ordering::Relaxed);
        status
            .global_metrics
            .buffered_input_records
            .store(1500, Ordering::Relaxed);
        status
            .global_metrics
            .buffered_input_bytes
            .store(150000, Ordering::Relaxed);
        status
            .global_metrics
            .total_input_records
            .store(1000000, Ordering::Relaxed);
        status
            .global_metrics
            .total_input_bytes
            .store(500000000, Ordering::Relaxed);
        status
            .global_metrics
            .total_processed_records
            .store(998500, Ordering::Relaxed);
        status
            .global_metrics
            .total_processed_bytes
            .store(499250000, Ordering::Relaxed);
        status
            .global_metrics
            .total_completed_records
            .store(998000, Ordering::Relaxed);

        // Add input endpoints
        let mut inputs = status.inputs.write();

        // Input 1: kafka_input with errors and paused
        let kafka_endpoint = InputEndpointStatus::new(
            "kafka_input",
            serde_json::from_value(json!({
                "stream": "test_stream",
                "transport": {
                    "name": "kafka_input",
                    "config": {
                        "topics": ["test-topic"],
                        "bootstrap.servers": "localhost:9092"
                    }
                },
                "format": {
                    "name": "json",
                    "config": {}
                }
            }))
            .unwrap(),
            None,
            None,
            None,
            Arc::default(),
        );
        kafka_endpoint
            .metrics
            .total_bytes
            .store(250000000, Ordering::Relaxed);
        kafka_endpoint
            .metrics
            .total_records
            .store(500000, Ordering::Relaxed);
        kafka_endpoint
            .metrics
            .buffered_records
            .store(750, Ordering::Relaxed);
        kafka_endpoint
            .metrics
            .buffered_bytes
            .store(75000, Ordering::Relaxed);
        kafka_endpoint
            .metrics
            .num_transport_errors
            .store(4, Ordering::Relaxed);
        kafka_endpoint
            .metrics
            .num_parse_errors
            .store(12, Ordering::Relaxed);
        kafka_endpoint
            .metrics
            .end_of_input
            .store(false, Ordering::Relaxed);
        kafka_endpoint.set_paused_by_user(true);
        kafka_endpoint.transport_error(
            true,
            None,
            &anyhow!("Connection refused: Unable to connect to Kafka broker"),
        );
        inputs.insert(0, kafka_endpoint);

        // Input 2: file_input with barrier and no errors
        let file_endpoint = InputEndpointStatus::new(
            "file_input",
            serde_json::from_value(json!({
                "stream": "file_stream",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": "/data/input.csv"
                    }
                },
                "format": {
                    "name": "csv",
                    "config": {}
                }
            }))
            .unwrap(),
            None,
            None,
            None,
            Arc::default(),
        );
        file_endpoint
            .metrics
            .total_bytes
            .store(250000000, Ordering::Relaxed);
        file_endpoint
            .metrics
            .total_records
            .store(500000, Ordering::Relaxed);
        file_endpoint
            .metrics
            .buffered_records
            .store(750, Ordering::Relaxed);
        file_endpoint
            .metrics
            .buffered_bytes
            .store(75000, Ordering::Relaxed);
        file_endpoint
            .metrics
            .num_transport_errors
            .store(0, Ordering::Relaxed);
        file_endpoint
            .metrics
            .num_parse_errors
            .store(3, Ordering::Relaxed);
        file_endpoint
            .metrics
            .end_of_input
            .store(true, Ordering::Relaxed);
        file_endpoint.barrier.store(true, Ordering::Relaxed);
        inputs.insert(1, file_endpoint);

        drop(inputs);

        // Add output endpoint
        let output_config: OutputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_output",
            "transport": {
                "name": "http_output",
                "config": {}
            },
            "format": {
                "name": "json",
                "config": {}
            }
        }))
        .unwrap();
        status.add_output(
            &0,
            "http_output",
            &output_config,
            None,
            true,
            Arc::default(),
        );

        // Set output metrics
        if let Some(output) = status.output_status().get(&0) {
            output
                .metrics
                .transmitted_records
                .store(998000, Ordering::Relaxed);
            output
                .metrics
                .transmitted_bytes
                .store(499000000, Ordering::Relaxed);
            output.metrics.queued_records.store(100, Ordering::Relaxed);
            output.metrics.queued_batches.store(5, Ordering::Relaxed);
            output.metrics.buffered_records.store(50, Ordering::Relaxed);
            output.metrics.buffered_batches.store(2, Ordering::Relaxed);
            output.metrics.num_encode_errors.store(8, Ordering::Relaxed);
            output
                .metrics
                .num_transport_errors
                .store(3, Ordering::Relaxed);
            output
                .metrics
                .total_processed_input_records
                .store(998500, Ordering::Relaxed);
            output
                .metrics
                .memory
                .store(1024 * 1024 * 10, Ordering::Relaxed); // 10 MB
        }

        status
    }

    // Create ControllerStatus with mock values
    let controller_status = create_mock_status();

    // Convert to ExternalControllerStatus using the to_api_type method
    let mut external_status = controller_status.to_api_type(ControllerStatusContext {
        suspend_error: Err(SuspendError::Permanent(vec![
            PermanentSuspendError::StorageRequired,
            PermanentSuspendError::UnsupportedInputEndpoint("kafka_input".to_string()),
        ])),
        checkpoint_activity: feldera_types::checkpoint::CheckpointActivity::Idle,
        permanent_checkpoint_errors: None,
        pipeline_complete: false,
        transaction_info: TransactionInfo::default(),
        memory_pressure: MemoryPressure::default(),
        memory_pressure_epoch: 0,
        disk_usage: None,
        include_connector_errors: false,
    });
    external_status.global_metrics.rss_bytes = 1024 * 1024 * 512; // 512 MB
    external_status.global_metrics.cpu_msecs = 45_000;
    external_status.global_metrics.uptime_msecs = 120_000;

    // Serialize the ExternalControllerStatus to JSON
    let external_json = serde_json::to_value(&external_status)
        .expect("Failed to serialize ExternalControllerStatus");

    // Verify specific fields to ensure they were properly converted
    assert_eq!(
        external_json["global_metrics"]["state"],
        json!("Paused"),
        "Pipeline state should be Paused"
    );
    assert_eq!(
        external_json["global_metrics"]["rss_bytes"],
        json!(1024 * 1024 * 512),
        "RSS bytes should match"
    );
    assert_eq!(
        external_json["global_metrics"]["total_input_records"],
        json!(1000000),
        "Total input records should match"
    );

    // Verify suspend error
    assert!(
        external_json["suspend_error"].is_object(),
        "Suspend error should be present"
    );
    assert_eq!(
        external_json["suspend_error"]["Permanent"][0]["StorageRequired"],
        json!(null),
        "Should have StorageRequired error"
    );

    // Verify inputs array
    let inputs = external_json["inputs"]
        .as_array()
        .expect("inputs should be an array");
    assert_eq!(inputs.len(), 2, "Should have 2 input endpoints");

    // Verify first input (kafka_input)
    assert_eq!(
        inputs[1]["endpoint_name"],
        json!("kafka_input"),
        "First input should be kafka_input"
    );
    assert_eq!(
        inputs[1]["metrics"]["total_records"],
        json!(500000),
        "kafka_input should have 500000 total records"
    );
    assert_eq!(
        inputs[1]["paused"],
        json!(true),
        "kafka_input should be paused"
    );
    assert_eq!(
        inputs[1]["fatal_error"],
        json!("Connection refused: Unable to connect to Kafka broker"),
        "kafka_input should have fatal error"
    );

    // Verify second input (file_input)
    assert_eq!(
        inputs[0]["endpoint_name"],
        json!("file_input"),
        "Second input should be file_input"
    );
    assert_eq!(
        inputs[0]["barrier"],
        json!(true),
        "file_input should have barrier"
    );
    assert_eq!(
        inputs[0]["metrics"]["end_of_input"],
        json!(true),
        "file_input should have end_of_input"
    );

    // Verify outputs array
    let outputs = external_json["outputs"]
        .as_array()
        .expect("outputs should be an array");
    assert_eq!(outputs.len(), 1, "Should have 1 output endpoint");

    // Verify output (http_output)
    assert_eq!(
        outputs[0]["endpoint_name"],
        json!("http_output"),
        "Output should be http_output"
    );
    assert_eq!(
        outputs[0]["metrics"]["transmitted_records"],
        json!(998000),
        "http_output should have 998000 transmitted records"
    );
    assert_eq!(
        outputs[0]["metrics"]["num_encode_errors"],
        json!(8),
        "http_output should have 8 encode errors"
    );
}

/// The disk reported on the stats endpoint is the one holding the storage
/// backend's own path, so a pipeline with local storage reports it and one
/// without storage omits it.
#[engine_test(requires(Storage))]
pub fn api_status_reports_disk_usage_from_storage_backend(engine: &dyn PipelineTestEngine) {
    use feldera_storage::disk::DiskUsage;

    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir.path().join("input.csv");
    let output_path = tempdir.path().join("output.csv");
    File::create_new(&input_path).unwrap();

    let global_metrics = |storage: serde_json::Value| {
        let mut config = json!({
            "name": "test",
            "workers": 2,
            "inputs": {
                "test_input1": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "file_input",
                        "config": { "path": input_path.display().to_string(), "follow": true },
                    },
                    "format": { "name": "csv" },
                },
            },
            "outputs": {
                "test_output1": {
                    "stream": "test_output1",
                    "transport": {
                        "name": "file_output",
                        "config": { "path": output_path.display().to_string() },
                    },
                    "format": { "name": "csv", "config": {} },
                },
            },
        });
        config
            .as_object_mut()
            .unwrap()
            .extend(storage.as_object().unwrap().clone());
        let config: PipelineConfig = serde_json::from_value(config).unwrap();

        let controller = engine
            .controller(
                &identity(&[None]),
                &config,
                Box::new(|e, _| info!("error: {e}")),
            )
            .unwrap();
        controller.start();
        let status = controller.api_status(false);
        controller.stop().unwrap();
        status.global_metrics
    };

    let with = global_metrics(json!({
        "storage_config": { "path": storage_dir },
        "storage": true,
    }));
    let total = with
        .disk_total_bytes
        .expect("local storage reports its disk");
    let available = with
        .disk_available_bytes
        .expect("local storage reports its disk");
    assert!(available <= total, "{available} > {total}");
    // Capacity is stable, so it must equal a direct reading of the same directory.
    let direct = DiskUsage::from_path(&storage_dir).unwrap();
    assert_eq!(total, direct.total_bytes);

    let without = global_metrics(json!({}));
    assert_eq!(without.disk_total_bytes, None);
    assert_eq!(without.disk_available_bytes, None);
}

#[test]
fn test_stats_reports_disk_usage_from_context() {
    use crate::{ControllerStatus, controller::stats::ControllerStatusContext};
    use feldera_storage::disk::DiskUsage;
    use feldera_types::suspend::SuspendError;
    use uuid::Uuid;

    let global_metrics = |disk_usage: Option<DiskUsage>| {
        ControllerStatus::new(
            serde_json::from_value(json!({})).unwrap(),
            0,
            None,
            Uuid::nil(),
        )
        .to_api_type(ControllerStatusContext {
            suspend_error: Ok::<(), SuspendError>(()),
            checkpoint_activity: feldera_types::checkpoint::CheckpointActivity::Idle,
            permanent_checkpoint_errors: None,
            pipeline_complete: false,
            transaction_info: TransactionInfo::default(),
            memory_pressure: MemoryPressure::default(),
            memory_pressure_epoch: 0,
            disk_usage,
            include_connector_errors: false,
        })
        .global_metrics
    };

    // Absence means unknown, never zero.
    let without = global_metrics(None);
    assert_eq!(without.disk_total_bytes, None);
    assert_eq!(without.disk_available_bytes, None);

    let with = global_metrics(Some(DiskUsage {
        total_bytes: 1000,
        available_bytes: 200,
    }));
    assert_eq!(with.disk_total_bytes, Some(1000));
    assert_eq!(with.disk_available_bytes, Some(200));
}

/// Test that custom connector metrics registered via `set_input_custom_metrics` are
/// included in the Prometheus output produced by the custom-metrics loop in
/// `write_metrics`.
#[test]
fn test_custom_connector_metrics_prometheus_output() {
    use crate::{
        ControllerStatus,
        controller::{stats::InputEndpointStatus, write_custom_metrics},
        server::metrics::{LabelStack, MetricsWriter, PrometheusFormatter},
    };
    use feldera_adapterlib::metrics::{ConnectorMetrics, ValueType};
    use std::sync::Arc;
    use uuid::Uuid;

    struct MockMetrics;

    impl ConnectorMetrics for MockMetrics {
        fn metrics(&self) -> Vec<(&'static str, &'static str, ValueType, f64)> {
            vec![
                (
                    "kafka_consumer_lag",
                    "Consumer lag for the Kafka topic partition.",
                    ValueType::Gauge,
                    42.0,
                ),
                (
                    "kafka_messages_fetched_total",
                    "Total number of messages fetched from Kafka.",
                    ValueType::Counter,
                    1000.0,
                ),
            ]
        }
    }

    let config = serde_json::from_value(json!({
        "name": "test_custom_metrics",
        "workers": 1,
    }))
    .unwrap();

    let status = ControllerStatus::new(config, 0, None, Uuid::nil());

    let endpoint = InputEndpointStatus::new(
        "kafka_in",
        serde_json::from_value(json!({
            "stream": "s",
            "transport": { "name": "kafka_input", "config": { "topics": ["t"], "bootstrap.servers": "localhost:9092" } },
            "format": { "name": "json", "config": {} }
        }))
        .unwrap(),
        None,
        None,
        None,
        Arc::default(),
    );
    status.inputs.write().insert(0, endpoint);

    // Register custom metrics on the endpoint.
    status.set_input_custom_metrics(0, Arc::new(MockMetrics));

    let mut writer = MetricsWriter::<PrometheusFormatter>::new();
    let labels = LabelStack::new();
    write_custom_metrics(&status, &mut writer, &labels);
    let output = writer.into_output();

    // Verify custom metric names and values appear with the endpoint label.
    assert!(
        output.contains("kafka_consumer_lag"),
        "output missing kafka_consumer_lag:\n{output}"
    );
    assert!(
        output.contains("kafka_messages_fetched_total"),
        "output missing kafka_messages_fetched_total:\n{output}"
    );
    assert!(
        output.contains(r#"endpoint="kafka_in""#),
        "output missing endpoint label:\n{output}"
    );
    assert!(
        output.contains("42"),
        "output missing gauge value 42:\n{output}"
    );
    assert!(
        output.contains("1000"),
        "output missing counter value 1000:\n{output}"
    );
}

/// Test that custom connector metrics registered on output endpoints are
/// included in Prometheus output.
#[test]
fn test_custom_output_connector_metrics_prometheus_output() {
    use crate::{
        ControllerStatus,
        controller::write_custom_metrics,
        server::metrics::{LabelStack, MetricsWriter, PrometheusFormatter},
    };
    use feldera_adapterlib::metrics::{ConnectorHistogram, ConnectorMetrics, ValueType};
    use feldera_storage::histogram::ExponentialHistogram;
    use feldera_types::config::OutputEndpointConfig;
    use std::sync::Arc;
    use uuid::Uuid;

    struct MockMetrics;

    impl ConnectorMetrics for MockMetrics {
        fn metrics(&self) -> Vec<(&'static str, &'static str, ValueType, f64)> {
            vec![(
                "mock_metric_total",
                "Mock connector-specific metric for the output connector.",
                ValueType::Counter,
                3.0,
            )]
        }

        fn histograms(&self) -> Vec<ConnectorHistogram> {
            let histogram = ExponentialHistogram::new();
            histogram.record(5u64);
            histogram.record(15u64);
            vec![ConnectorHistogram {
                name: "mock_latency_microseconds",
                help: "Mock connector-specific histogram for the output connector.",
                snapshot: histogram.snapshot(),
            }]
        }
    }

    let config = serde_json::from_value(json!({
        "name": "test_output_custom_metrics",
        "workers": 1,
    }))
    .unwrap();
    let status = ControllerStatus::new(config, 0, None, Uuid::nil());

    let output_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "s",
        "transport": { "name": "http_output", "config": {} },
        "format": { "name": "json", "config": {} }
    }))
    .unwrap();
    status.add_output(
        &0,
        "mock_output",
        &output_config,
        None,
        true,
        Arc::default(),
    );
    status.set_output_custom_metrics(0, Arc::new(MockMetrics));

    let mut writer = MetricsWriter::<PrometheusFormatter>::new();
    let labels = LabelStack::new();
    write_custom_metrics(&status, &mut writer, &labels);
    let output = writer.into_output();

    assert!(
        output.contains("mock_metric_total"),
        "output missing mock_metric_total:\n{output}"
    );
    assert!(
        output.contains(r#"endpoint="mock_output""#),
        "output missing endpoint label:\n{output}"
    );
    assert!(output.contains("3"), "output missing value 3:\n{output}");

    // The histogram is exported with its standard `_bucket`, `_sum`, and
    // `_count` series under a single `# TYPE ... histogram` header.  The mock
    // records observations of 5 and 15, so sum is 20 and count is 2.
    assert!(
        output.contains("# TYPE mock_latency_microseconds histogram"),
        "output missing histogram type header:\n{output}"
    );
    assert!(
        output.contains(r#"mock_latency_microseconds_bucket{endpoint="mock_output","#),
        "output missing histogram bucket:\n{output}"
    );
    assert!(
        output.contains(r#"mock_latency_microseconds_sum{endpoint="mock_output"} 20"#),
        "output missing histogram sum:\n{output}"
    );
    assert!(
        output.contains(r#"mock_latency_microseconds_count{endpoint="mock_output"} 2"#),
        "output missing histogram count:\n{output}"
    );
}

/// Test that when two endpoints register the same custom metric name, the
/// grouping logic emits a single `# TYPE` header for that metric (Prometheus
/// format violation fix).
#[test]
fn test_custom_connector_metrics_prometheus_grouping() {
    use crate::{
        ControllerStatus,
        controller::{stats::InputEndpointStatus, write_custom_metrics},
        server::metrics::{LabelStack, MetricsWriter, PrometheusFormatter},
    };
    use feldera_adapterlib::metrics::{ConnectorMetrics, ValueType};
    use std::sync::Arc;
    use uuid::Uuid;

    struct MockMetrics;

    impl ConnectorMetrics for MockMetrics {
        fn metrics(&self) -> Vec<(&'static str, &'static str, ValueType, f64)> {
            vec![(
                "kafka_consumer_lag",
                "Consumer lag for the Kafka topic partition.",
                ValueType::Gauge,
                42.0,
            )]
        }
    }

    let config = serde_json::from_value(json!({
        "name": "test_grouping",
        "workers": 1,
    }))
    .unwrap();

    let status = ControllerStatus::new(config, 0, None, Uuid::nil());

    for (id, name) in [(0u64, "kafka_in_1"), (1u64, "kafka_in_2")] {
        let endpoint = InputEndpointStatus::new(
            name,
            serde_json::from_value(json!({
                "stream": "s",
                "transport": { "name": "kafka_input", "config": { "topics": ["t"], "bootstrap.servers": "localhost:9092" } },
                "format": { "name": "json", "config": {} }
            }))
            .unwrap(),
            None,
            None,
            None,
            Arc::default(),
        );
        status.inputs.write().insert(id, endpoint);
        status.set_input_custom_metrics(id, Arc::new(MockMetrics));
    }

    let mut writer = MetricsWriter::<PrometheusFormatter>::new();
    let labels = LabelStack::new();
    write_custom_metrics(&status, &mut writer, &labels);
    let output = writer.into_output();

    // `# TYPE kafka_consumer_lag gauge` must appear exactly once.
    let type_header = "# TYPE kafka_consumer_lag gauge";
    let occurrences = output.matches(type_header).count();
    assert_eq!(
        occurrences, 1,
        "expected exactly one '# TYPE kafka_consumer_lag gauge', got {occurrences}:\n{output}"
    );

    // Both endpoint labels must appear in the output.
    assert!(
        output.contains(r#"endpoint="kafka_in_1""#),
        "output missing kafka_in_1 label:\n{output}"
    );
    assert!(
        output.contains(r#"endpoint="kafka_in_2""#),
        "output missing kafka_in_2 label:\n{output}"
    );

    // There must be no second `# TYPE` header between the two endpoint values.
    let first_pos = output.find(r#"endpoint="kafka_in_1""#).unwrap();
    let second_pos = output.find(r#"endpoint="kafka_in_2""#).unwrap();
    let between = &output[first_pos.min(second_pos)..first_pos.max(second_pos)];
    assert!(
        !between.contains("# TYPE"),
        "unexpected '# TYPE' header between endpoint values:\n{output}"
    );
}

#[engine_test]
pub fn preprocessor(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    // Create test JSON data with various strings that will be filtered and transformed
    let temp_input_file = NamedTempFile::new().unwrap();
    temp_input_file
        .as_file()
        .write_all(
            br#"[
            {"id": 1, "b": true, "s": "one"},
            {"id": 2, "b": false, "s": "two"}
        ]"#,
        )
        .unwrap();

    // Controller configuration with a preprocessor :
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_preprocessor",
        "workers": 1,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file.path(),
                        "follow": false
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "array": true,
                        "update_format": "raw"
                    }
                },
                "preprocessor": [
                    {
                        "name": "passthrough",
                        "message_oriented": true,
                        "config": {}
                    }
                ]
            }
        }
    }))
    .unwrap();

    let controller = engine
        .controller_with_options(
            &identity(&[None]),
            &config,
            ControllerOptions {
                setup: Some(Box::new(|catalog| {
                    // Register the factory before connectors are initialized.
                    catalog
                        .preprocessor_registry()
                        .lock()
                        .unwrap()
                        .register("passthrough", Box::new(PassthroughPreprocessorFactory));
                })),
                ..ControllerOptions::default()
            },
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();

    let result = controller
        .execute_query_text_sync("select * from test_output1 order by id")
        .unwrap();

    let expected = r#"+----+-------+---+-----+
| id | b     | i | s   |
+----+-------+---+-----+
| 1  | true  |   | one |
| 2  | false |   | two |
+----+-------+---+-----+"#;

    assert_eq!(&result, expected);
    controller.stop().unwrap();
}

#[engine_test]
pub fn decryption_preprocessor(engine: &dyn PipelineTestEngine) {
    use crate::preprocess::aes256gcm_encrypt;

    init_test_logger();

    // AES-256 key (32 bytes) and nonce (12 bytes).
    let key = b"0123456789abcdef0123456789abcdef";
    let nonce = b"test_nonce_1";

    // Encrypt JSON data that the pipeline will decrypt and parse.
    let json_input = br#"[
        {"id": 1, "b": true, "s": "one"},
        {"id": 2, "b": false, "s": "two"}
    ]"#;
    let encrypted = aes256gcm_encrypt(key, nonce, json_input);

    let temp_input_file = NamedTempFile::new().unwrap();
    temp_input_file.as_file().write_all(&encrypted).unwrap();

    let key_b64 = BASE64.encode(key);

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_decryption_preprocessor",
        "workers": 1,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file.path(),
                        "follow": false
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "array": true,
                        "update_format": "raw"
                    }
                },
                "preprocessor": [
                    {
                        "name": "decryption",
                        "message_oriented": true,
                        "config": {
                            "key": key_b64
                        }
                    }
                ]
            }
        }
    }))
    .unwrap();

    let controller = engine
        .controller_with_options(
            &identity(&[None]),
            &config,
            ControllerOptions {
                setup: Some(Box::new(|catalog| {
                    // Register the factory before connectors are initialized.
                    catalog
                        .preprocessor_registry()
                        .lock()
                        .unwrap()
                        .register("decryption", Box::new(DecryptionPreprocessorFactory));
                })),
                ..ControllerOptions::default()
            },
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();

    let result = controller
        .execute_query_text_sync("select * from test_output1 order by id")
        .unwrap();

    let expected = r#"+----+-------+---+-----+
| id | b     | i | s   |
+----+-------+---+-----+
| 1  | true  |   | one |
| 2  | false |   | two |
+----+-------+---+-----+"#;

    assert_eq!(&result, expected);
    controller.stop().unwrap();
}

/// Preprocessor that base64-decodes each line it receives.
///
/// The `NewlineSplitter` above ensures that `process` is called with exactly
/// one base64-encoded line (including the trailing `\n`) at a time.
/// `process` strips the newline and decodes the rest, returning the original
/// CSV bytes (e.g. `b"1,true,,one\n"`).
struct Base64LinePreprocessor;

impl Preprocessor for Base64LinePreprocessor {
    fn process(&mut self, data: &[u8]) -> (Vec<u8>, Vec<crate::format::ParseError>) {
        let without_newline = data.strip_suffix(b"\n").unwrap_or(data);
        match BASE64.decode(without_newline) {
            Ok(decoded) => (decoded, vec![]),
            Err(e) => (
                vec![],
                vec![crate::format::ParseError::bin_envelope_error(
                    format!("base64 decode error: {e}"),
                    without_newline,
                    None,
                )],
            ),
        }
    }

    fn fork(&self) -> Box<dyn Preprocessor> {
        Box::new(Base64LinePreprocessor)
    }

    fn splitter(&self) -> Option<Box<dyn Splitter>> {
        Some(Box::new(LineSplitter))
    }
}

struct Base64LinePreprocessorFactory;

impl PreprocessorFactory for Base64LinePreprocessorFactory {
    fn create(
        &self,
        _config: &PreprocessorConfig,
    ) -> Result<Box<dyn Preprocessor>, PreprocessorCreateError> {
        Ok(Box::new(Base64LinePreprocessor))
    }
}

/// Verify that `PreprocessedParser` exercises both the preprocessor splitter
/// and the parser splitter in the same pipeline.
///
/// Input format: the file contains newline-separated base64-encoded CSV rows.
///
/// Preprocessor splitter (`NewlineSplitter`): the file transport calls
/// `PreprocessedParser::splitter()`, which returns the preprocessor's splitter.
/// That splitter finds `\n` boundaries in the raw byte stream so that each
/// call to `PreprocessedParser::parse` receives exactly one base64-encoded
/// line.
///
/// Parser splitter (`CsvSplitter`): inside `PreprocessedParser::parse`,
/// after `process` decodes a base64 line back to a CSV row (e.g.
/// `b"1,true,,one\n"`), the result is appended to the internal
/// `StreamSplitter`, which uses the CSV parser's own splitter to find the
/// CSV record boundary before forwarding the complete row to `CsvParser`.
#[engine_test]
pub fn base64_csv_preprocessor(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    // Two CSV rows of the columns `id`, `b`, `i`, and `s`.
    // `i` is None, which serialises as an empty field in CSV.
    let rows: &[&[u8]] = &[b"1,true,,one\n", b"2,false,,two\n"];

    // Build the input file: each CSV row is base64-encoded, one per line.
    let mut file_contents = Vec::new();
    for row in rows {
        file_contents.extend_from_slice(BASE64.encode(row).as_bytes());
        file_contents.push(b'\n');
    }
    // skip newline after last row
    file_contents.pop();

    let temp_input_file = NamedTempFile::new().unwrap();
    temp_input_file.as_file().write_all(&file_contents).unwrap();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_base64_csv_preprocessor",
        "workers": 1,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file.path(),
                        "follow": false
                    }
                },
                "format": {
                    "name": "csv",
                    "config": {}
                },
                "preprocessor": [
                    {
                        "name": "base64LinePreprocessor",
                        "message_oriented": true,
                        "config": {}
                    }
                ]
            }
        }
    }))
    .unwrap();

    let controller = engine
        .controller_with_options(
            &identity(&[None]),
            &config,
            ControllerOptions {
                setup: Some(Box::new(|catalog| {
                    catalog.preprocessor_registry().lock().unwrap().register(
                        "base64LinePreprocessor",
                        Box::new(Base64LinePreprocessorFactory),
                    );
                })),
                ..ControllerOptions::default()
            },
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();

    let result = controller
        .execute_query_text_sync("select * from test_output1 order by id")
        .unwrap();

    let expected = r#"+----+-------+---+-----+
| id | b     | i | s   |
+----+-------+---+-----+
| 1  | true  |   | one |
| 2  | false |   | two |
+----+-------+---+-----+"#;

    assert_eq!(&result, expected);
    controller.stop().unwrap();
}

/// Preprocessor that base64-decodes the input it receives.
struct Base64SpongePreprocessor;

impl Preprocessor for Base64SpongePreprocessor {
    fn process(&mut self, data: &[u8]) -> (Vec<u8>, Vec<crate::format::ParseError>) {
        let without_newline = data.strip_suffix(b"\n").unwrap_or(data);
        match BASE64.decode(without_newline) {
            Ok(decoded) => (decoded, vec![]),
            Err(e) => (
                vec![],
                vec![crate::format::ParseError::bin_envelope_error(
                    format!("base64 decode error: {e}"),
                    without_newline,
                    None,
                )],
            ),
        }
    }

    fn fork(&self) -> Box<dyn Preprocessor> {
        Box::new(Base64SpongePreprocessor)
    }

    fn splitter(&self) -> Option<Box<dyn Splitter>> {
        Some(Box::new(SpongeSplitter))
    }
}

struct Base64SpongePreprocessorFactory;

impl PreprocessorFactory for Base64SpongePreprocessorFactory {
    fn create(
        &self,
        _config: &PreprocessorConfig,
    ) -> Result<Box<dyn Preprocessor>, PreprocessorCreateError> {
        Ok(Box::new(Base64SpongePreprocessor))
    }
}

/// Like the previous test, but use a SpongeSplitter in the preprocessor and
/// uudecode everything, not at line boundaries.
#[engine_test]
pub fn base64_sponge_csv_preprocessor(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    // Two CSV rows of the columns `id`, `b`, `i`, and `s`.
    // `i` is None, which serialises as an empty field in CSV.
    let rows: &[u8] = b"1,true,,one\n2,false,,two";

    // Build the input file: each CSV row is base64-encoded, one per line.
    let mut file_contents = Vec::new();
    file_contents.extend_from_slice(BASE64.encode(rows).as_bytes());

    let temp_input_file = NamedTempFile::new().unwrap();
    temp_input_file.as_file().write_all(&file_contents).unwrap();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_base64_sponge_csv_preprocessor",
        "workers": 1,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file.path(),
                        "follow": false
                    }
                },
                "format": {
                    "name": "csv",
                    "config": {}
                },
                "preprocessor": [
                    {
                        "name": "base64SpongePreprocessor",
                        "message_oriented": true,
                        "config": {}
                    }
                ]
            }
        }
    }))
    .unwrap();

    let controller = engine
        .controller_with_options(
            &identity(&[None]),
            &config,
            ControllerOptions {
                setup: Some(Box::new(|catalog| {
                    catalog.preprocessor_registry().lock().unwrap().register(
                        "base64SpongePreprocessor",
                        Box::new(Base64SpongePreprocessorFactory),
                    );
                })),
                ..ControllerOptions::default()
            },
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();

    let result = controller
        .execute_query_text_sync("select * from test_output1 order by id")
        .unwrap();

    let expected = r#"+----+-------+---+-----+
| id | b     | i | s   |
+----+-------+---+-----+
| 1  | true  |   | one |
| 2  | false |   | two |
+----+-------+---+-----+"#;

    assert_eq!(&result, expected);
    controller.stop().unwrap();
}

/// Tests that `checkpoint_activity()` returns correct states and timestamps
/// during a coordinated checkpoint flow (prepare → delayed → in_progress → idle).
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn checkpoint_activity_state_transitions(engine: &dyn PipelineTestEngine) {
    use feldera_types::checkpoint::CheckpointActivity;
    use feldera_types::coordination::CheckpointCoordination;
    use feldera_types::suspend::TemporarySuspendError;
    use jiff::Timestamp;

    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();

    let temp_input_file = NamedTempFile::new().unwrap();
    {
        let mut writer = CsvWriterBuilder::new()
            .has_headers(false)
            .from_writer(temp_input_file.as_file());
        for id in 0..10 {
            writer.serialize(for_id(id)).unwrap();
        }
        writer.flush().unwrap();
    }

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_checkpoint_activity",
        "workers": 4,
        "storage_config": {
            "path": storage_dir,
        },
        "storage": true,
        "fault_tolerance": {},
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file.path(),
                        "follow": true
                    }
                },
                "format": {
                    "name": "csv"
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "file_output",
                    "config": {
                        "path": tempdir.path().join("output.csv"),
                    }
                },
                "format": {
                    "name": "csv",
                    "config": {}
                }
            }
        }
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();

    // Wait for data to be processed.
    wait_for_records(&controller, &[10]);

    // --- Before any checkpoint, activity should be Idle ---
    let activity = controller.checkpoint_activity();
    assert!(
        matches!(activity, CheckpointActivity::Idle),
        "expected Idle before checkpoint, got {activity:?}"
    );
    assert!(controller.checkpoint_delay_started().is_none());
    assert!(controller.checkpoint_started().is_none());

    // --- Initiate a coordinated (prepare) checkpoint ---
    // This sets coordination_prepare_checkpoint = true, which will
    // cause the checkpoint to stall in "Ready" state (only the
    // Coordination temporary error remains).
    let before_prepare = Timestamp::now();
    controller.prepare_checkpoint(None);

    // Wait for the checkpoint coordination to reach Ready state.
    // In Ready state, only TemporarySuspendError::Coordination is blocking.
    wait(
        || {
            matches!(
                *controller.checkpoint_watcher().borrow(),
                Some(CheckpointCoordination::Ready)
            )
        },
        10_000,
    )
    .expect("checkpoint coordination should reach Ready state");

    // At this point, checkpoint_activity() should report Delayed with
    // the Coordination reason.
    let activity = controller.checkpoint_activity();
    match &activity {
        CheckpointActivity::Delayed {
            reasons,
            delayed_since,
        } => {
            assert!(
                reasons
                    .iter()
                    .any(|r| matches!(r, TemporarySuspendError::Coordination)),
                "expected Coordination reason in {reasons:?}"
            );
            // The delay timestamp should have been set around our prepare time.
            assert!(
                *delayed_since >= before_prepare,
                "delayed_since {delayed_since:?} should be >= before_prepare {before_prepare:?}"
            );
        }
        other => panic!("expected Delayed, got {other:?}"),
    }

    // checkpoint_delay_started should be set, checkpoint_started should not.
    assert!(
        controller.checkpoint_delay_started().is_some(),
        "checkpoint_delay_started should be set in Delayed state"
    );
    assert!(
        controller.checkpoint_started().is_none(),
        "checkpoint_started should not be set before InProgress"
    );

    // --- Release the checkpoint so it proceeds to InProgress/Done ---
    controller.release_checkpoint();

    // Wait for the checkpoint to complete (Done).
    wait(
        || {
            matches!(
                *controller.checkpoint_watcher().borrow(),
                Some(CheckpointCoordination::Done)
            )
        },
        10_000,
    )
    .expect("checkpoint coordination should reach Done state");

    // After completion, activity should be Idle and timestamps cleared.
    let activity = controller.checkpoint_activity();
    assert!(
        matches!(activity, CheckpointActivity::Idle),
        "expected Idle after checkpoint done, got {activity:?}"
    );
    assert!(
        controller.checkpoint_delay_started().is_none(),
        "checkpoint_delay_started should be cleared after Done"
    );
    assert!(
        controller.checkpoint_started().is_none(),
        "checkpoint_started should be cleared after Done"
    );

    controller.stop().unwrap();
}

/// Tests that `checkpoint_activity()` transitions correctly during a
/// `start_checkpoint()` call, and that the `checkpoint_started` timestamp is
/// set during the write.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance))]
pub fn checkpoint_activity_async_checkpoint(engine: &dyn PipelineTestEngine) {
    use feldera_types::checkpoint::CheckpointActivity;
    use feldera_types::coordination::CheckpointCoordination;
    use jiff::Timestamp;

    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();

    let temp_input_file = NamedTempFile::new().unwrap();
    {
        let mut writer = CsvWriterBuilder::new()
            .has_headers(false)
            .from_writer(temp_input_file.as_file());
        for id in 0..10 {
            writer.serialize(for_id(id)).unwrap();
        }
        writer.flush().unwrap();
    }

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_checkpoint_activity_async",
        "workers": 4,
        "storage_config": {
            "path": storage_dir,
        },
        "storage": true,
        "fault_tolerance": {},
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file.path(),
                        "follow": true
                    }
                },
                "format": {
                    "name": "csv"
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "file_output",
                    "config": {
                        "path": tempdir.path().join("output.csv"),
                    }
                },
                "format": {
                    "name": "csv",
                    "config": {}
                }
            }
        }
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();
    wait_for_records(&controller, &[10]);

    // Use the async start_checkpoint so we can observe the InProgress state
    // from another thread.
    let (sender, receiver) = oneshot::channel();
    let before_checkpoint = Timestamp::now();
    controller.start_checkpoint(Box::new(move |result| sender.send(result).unwrap()));

    // Poll until we see either InProgress or Done.  The checkpoint may
    // complete very quickly, so we accept either.
    wait(
        || {
            let coord = controller.checkpoint_watcher().borrow().clone();
            if matches!(coord, Some(CheckpointCoordination::InProgress)) {
                // Also verify the timestamp.
                if let Some(started) = controller.checkpoint_started() {
                    assert!(
                        started >= before_checkpoint,
                        "checkpoint_started {started:?} should be >= before_checkpoint {before_checkpoint:?}"
                    );
                }
            }
            matches!(coord, Some(CheckpointCoordination::Done))
        },
        10_000,
    )
    .expect("checkpoint should complete");

    // After completion, both timestamps should be cleared.
    assert!(
        controller.checkpoint_delay_started().is_none(),
        "checkpoint_delay_started should be cleared after checkpoint"
    );
    assert!(
        controller.checkpoint_started().is_none(),
        "checkpoint_started should be cleared after checkpoint"
    );

    // Activity should be Idle.
    let activity = controller.checkpoint_activity();
    assert!(
        matches!(activity, CheckpointActivity::Idle),
        "expected Idle after checkpoint, got {activity:?}"
    );

    // The checkpoint should have succeeded.
    receiver.blocking_recv().unwrap().unwrap();

    controller.stop().unwrap();
}

/// Tests that `permanent_checkpoint_errors()` returns errors when storage
/// is explicitly disabled (the pipeline cannot checkpoint).
#[engine_test]
pub fn permanent_checkpoint_errors_without_storage(engine: &dyn PipelineTestEngine) {
    use feldera_types::suspend::PermanentSuspendError;

    init_test_logger();

    let temp_input_file = NamedTempFile::new().unwrap();
    temp_input_file
        .as_file()
        .write_all(b"1,true,,foo\n")
        .unwrap();

    // Storage explicitly disabled: the pipeline cannot checkpoint.
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_no_storage",
        "workers": 1,
        "storage": false,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file.path(),
                        "follow": false
                    }
                },
                "format": {
                    "name": "csv"
                }
            }
        }
    }))
    .unwrap();

    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();

    // With storage disabled, permanent_checkpoint_errors should report
    // StorageRequired.
    let errors = controller.permanent_checkpoint_errors();
    assert!(
        errors.is_some(),
        "expected permanent errors with storage disabled"
    );
    let errors = errors.unwrap();
    assert!(
        errors
            .iter()
            .any(|e| matches!(e, PermanentSuspendError::StorageRequired)),
        "expected StorageRequired error in {errors:?}"
    );

    // checkpoint_activity should still be Idle (no checkpoint was requested).
    let activity = controller.checkpoint_activity();
    assert!(
        matches!(
            activity,
            feldera_types::checkpoint::CheckpointActivity::Idle
        ),
        "expected Idle, got {activity:?}"
    );

    controller.stop().unwrap();
}

/// A restart whose program changed a table's definition rebuilds the table: its
/// fault-tolerant input reads the input again from the start, rather than resuming where the
/// checkpoint left it, so the table holds every row again.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance, Bootstrap))]
pub fn bootstrap_restarts_the_input_of_a_changed_table(engine: &dyn PipelineTestEngine) {
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;

    use crate::test::pipeline::{ControllerOptions, TestCircuit, query};
    use crate::test::suites::controller::relation;

    const RECORDS: usize = 1000;

    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir.path().join("input.csv");
    let input_file = File::create_new(&input_path).unwrap();
    let mut writer = CsvWriterBuilder::new()
        .has_headers(false)
        .from_writer(&input_file);
    for id in 0..RECORDS {
        writer.serialize(for_id(id)).unwrap();
    }
    writer.flush().unwrap();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "storage_config": {
            "path": storage_dir,
        },
        "storage": true,
        "fault_tolerance": {},
        "clock_resolution_usecs": null,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": input_path.display().to_string(),
                    },
                },
                "format": { "name": "csv" },
            },
        },
    }))
    .unwrap();

    // Version 1 stands for a changed table, and the view that reads it changes with it, as
    // the SQL compiler gives both new persistent ids.
    let circuit = |table_version: u32| TestCircuit::Identity {
        relation: relation(),
        persistent_output_ids: vec![Some(format!("output_v{table_version}"))],
        input_properties: Vec::new(),
        materialized: true,
        persistent_ids: true,
        table_version,
        attribute_defaults: BTreeMap::new(),
    };
    let table_rows = |controller: &Controller| -> i64 {
        let batches = query(controller, "select count(*) from test_input1").unwrap();
        batches
            .iter()
            .find(|batch| batch.num_rows() > 0)
            .map(|batch| batch.column(0).as_primitive::<Int64Type>().value(0))
            .unwrap_or_default()
    };
    let read_all_input = |controller: &Controller| {
        controller.start();
        wait(|| controller.pipeline_complete(), default_timeout_ms())
            .expect("the pipeline never read all of its input");
    };

    let controller = engine
        .controller(&circuit(0), &config, Box::new(|e, _| panic!("error: {e}")))
        .unwrap();
    read_all_input(&controller);
    assert_eq!(table_rows(&controller), RECORDS as i64);
    controller.checkpoint().unwrap();
    controller.stop().unwrap();

    // The test configuration carries no program IR, so the controller cannot tell what
    // changed; it keeps the diff, which then counts as a change, rather than taking the
    // circuit as unchanged.
    let controller = engine
        .controller_with_options(
            &circuit(1),
            &config,
            ControllerOptions {
                keep_program_diff: true,
                ..ControllerOptions::default()
            },
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    read_all_input(&controller);
    assert_eq!(
        table_rows(&controller),
        RECORDS as i64,
        "the changed table did not read its input again"
    );
    controller.stop().unwrap();
}

/// `send_snapshot: false` connectors never need an initial snapshot, so
/// they start "delivered".
#[test]
fn send_snapshot_false_starts_delivered() {
    let control = OutputEndpointControl::new(false, /*snapshot_already_sent=*/ false);
    assert!(control.initial_snapshot_sent());
    assert!(!control.is_snapshot_pending());
}

/// `send_snapshot: true` with `snapshot_already_sent: true` (resumed from a
/// checkpoint that records the snapshot was delivered) also starts
/// "delivered".
#[test]
fn send_snapshot_true_with_already_sent_starts_delivered() {
    let control = OutputEndpointControl::new(true, /*snapshot_already_sent=*/ true);
    assert!(control.initial_snapshot_sent());
    assert!(!control.is_snapshot_pending());
}

/// `send_snapshot: true` with `snapshot_already_sent: false` (fresh start)
/// is pending until `mark_snapshot_delivered` flips the flag.
#[test]
fn send_snapshot_true_starts_pending_then_delivered() {
    let control = OutputEndpointControl::new(true, /*snapshot_already_sent=*/ false);
    assert!(!control.initial_snapshot_sent());
    assert!(control.is_snapshot_pending());

    control.mark_snapshot_delivered();
    assert!(control.initial_snapshot_sent());
    assert!(!control.is_snapshot_pending());
}

// Tests for max_queued_records and max_queued_bytes backpressure limits.
#[cfg(test)]
mod queue_limit_tests {
    use super::*;
    use crate::ControllerStatus;
    use crate::controller::stats::InputEndpointStatus;
    use feldera_types::config::InputEndpointConfig;
    use std::sync::mpsc;
    use std::thread;
    use uuid::Uuid;

    fn make_endpoint(
        max_queued_records: u64,
        max_queued_bytes: Option<u64>,
    ) -> InputEndpointStatus {
        let mut config = json!({
            "stream": "test_stream",
            "transport": {
                "name": "file_input",
                "config": { "path": "/dev/null" }
            },
            "format": { "name": "csv" },
            "max_queued_records": max_queued_records,
        });
        if let Some(bytes) = max_queued_bytes {
            config["max_queued_bytes"] = json!(bytes);
        }
        let config: InputEndpointConfig = serde_json::from_value(config).unwrap();
        InputEndpointStatus::new("test_endpoint", config, None, None, None, Arc::default())
    }

    fn make_status_with_endpoint(
        max_queued_records: u64,
        max_queued_bytes: Option<u64>,
    ) -> (ControllerStatus, u64) {
        let pipeline_config = serde_json::from_value(json!({
            "name": "test",
            "workers": 1,
        }))
        .unwrap();
        let status = ControllerStatus::new(pipeline_config, 0, None, Uuid::nil());
        let endpoint = make_endpoint(max_queued_records, max_queued_bytes);
        let endpoint_id: u64 = 0;
        status.inputs.write().insert(endpoint_id, endpoint);
        (status, endpoint_id)
    }

    // --- ConnectorConfig::max_queued_bytes() ---

    /// When `max_queued_size` is unset, it defaults to `max_queued_records * 1000`.
    #[test]
    fn max_queued_bytes_defaults_to_1000x_records() {
        let endpoint = make_endpoint(100, None);
        assert_eq!(endpoint.config.connector_config.max_queued_bytes(), 100_000);
    }

    /// When `max_queued_size` is explicitly set, that value is used directly.
    #[test]
    fn max_queued_bytes_explicit_value() {
        let endpoint = make_endpoint(100, Some(50_000));
        assert_eq!(endpoint.config.connector_config.max_queued_bytes(), 50_000);
    }

    /// Saturation: very large `max_queued_records` must not overflow the default.
    #[test]
    fn max_queued_bytes_default_saturates() {
        let endpoint = make_endpoint(u64::MAX / 500, None);
        assert_eq!(
            endpoint.config.connector_config.max_queued_bytes(),
            u64::MAX
        );
    }

    // --- InputEndpointStatus::is_full() for records ---

    /// Below the records threshold the endpoint is not full.
    #[test]
    fn is_full_records_below_threshold() {
        // Use a very high bytes limit so only the records limit matters.
        let endpoint = make_endpoint(10, Some(u64::MAX));
        endpoint
            .metrics
            .buffered_records
            .store(9, Ordering::Relaxed);
        assert!(!endpoint.is_full());
    }

    /// At exactly the records threshold the endpoint is full.
    #[test]
    fn is_full_records_at_threshold() {
        let endpoint = make_endpoint(10, Some(u64::MAX));
        endpoint
            .metrics
            .buffered_records
            .store(10, Ordering::Relaxed);
        assert!(endpoint.is_full());
    }

    /// Above the records threshold the endpoint remains full.
    #[test]
    fn is_full_records_above_threshold() {
        let endpoint = make_endpoint(10, Some(u64::MAX));
        endpoint
            .metrics
            .buffered_records
            .store(11, Ordering::Relaxed);
        assert!(endpoint.is_full());
    }

    // --- InputEndpointStatus::is_full() for bytes ---

    /// Below the bytes threshold the endpoint is not full.
    #[test]
    fn is_full_bytes_below_threshold() {
        // Use a very high records limit so only the bytes limit matters.
        let endpoint = make_endpoint(u64::MAX, Some(500));
        endpoint
            .metrics
            .buffered_bytes
            .store(499, Ordering::Relaxed);
        assert!(!endpoint.is_full());
    }

    /// At exactly the bytes threshold the endpoint is full.
    #[test]
    fn is_full_bytes_at_threshold() {
        let endpoint = make_endpoint(u64::MAX, Some(500));
        endpoint
            .metrics
            .buffered_bytes
            .store(500, Ordering::Relaxed);
        assert!(endpoint.is_full());
    }

    /// Exceeding the bytes limit makes the endpoint full even when the
    /// records count is far below `max_queued_records`.
    #[test]
    fn is_full_bytes_triggers_independently_of_records() {
        let endpoint = make_endpoint(1_000_000, Some(100));
        endpoint
            .metrics
            .buffered_records
            .store(1, Ordering::Relaxed);
        endpoint
            .metrics
            .buffered_bytes
            .store(100, Ordering::Relaxed);
        assert!(endpoint.is_full());
    }

    /// With no explicit `max_queued_size`, the default byte threshold
    /// (`max_queued_records * 1000`) is used for the `is_full` check.
    #[test]
    fn is_full_uses_default_bytes_threshold() {
        // max_queued_records=10 → default byte threshold = 10_000.
        let endpoint = make_endpoint(10, None);
        endpoint
            .metrics
            .buffered_records
            .store(1, Ordering::Relaxed);
        endpoint
            .metrics
            .buffered_bytes
            .store(9_999, Ordering::Relaxed);
        assert!(!endpoint.is_full());

        endpoint
            .metrics
            .buffered_bytes
            .store(10_000, Ordering::Relaxed);
        assert!(endpoint.is_full());
    }

    // --- ControllerStatus::input_batch_from_endpoint backpressure signaling ---

    /// The backpressure thread is unparked when a batch causes the buffered
    /// record count to cross `max_queued_records`.
    #[test]
    fn backpressure_unparked_when_records_threshold_crossed() {
        let (status, endpoint_id) = make_status_with_endpoint(10, Some(u64::MAX));

        let parker = Parker::new();
        let unparker = parker.unparker().clone();
        let (tx, rx) = mpsc::channel::<()>();

        // Park a thread so we can observe the unpark signal.
        thread::spawn(move || {
            parker.park();
            let _ = tx.send(());
        });

        // Add exactly the threshold number of records in one batch.
        status.input_batch_from_endpoint(
            endpoint_id,
            BufferSize {
                records: 10,
                bytes: 1,
            },
            &unparker,
        );

        assert!(
            rx.recv_timeout(Duration::from_millis(100)).is_ok(),
            "backpressure thread was not unparked when records threshold was crossed"
        );
    }

    /// The backpressure thread is unparked when a batch causes the buffered
    /// byte count to cross `max_queued_size`, even when the records count
    /// remains well below `max_queued_records`.
    #[test]
    fn backpressure_unparked_when_bytes_threshold_crossed() {
        let (status, endpoint_id) = make_status_with_endpoint(1_000_000, Some(500));

        let parker = Parker::new();
        let unparker = parker.unparker().clone();
        let (tx, rx) = mpsc::channel::<()>();

        thread::spawn(move || {
            parker.park();
            let _ = tx.send(());
        });

        // One record + exactly the byte threshold; records stays far below limit.
        status.input_batch_from_endpoint(
            endpoint_id,
            BufferSize {
                records: 1,
                bytes: 500,
            },
            &unparker,
        );

        assert!(
            rx.recv_timeout(Duration::from_millis(100)).is_ok(),
            "backpressure thread was not unparked when bytes threshold was crossed"
        );
    }

    /// The backpressure thread is unparked only when a threshold is *crossed*,
    /// not on every subsequent batch once already above the threshold.
    #[test]
    fn backpressure_unparked_only_on_threshold_crossing() {
        let (status, endpoint_id) = make_status_with_endpoint(10, Some(u64::MAX));

        // First batch: crosses the records threshold → unpark.
        let parker1 = Parker::new();
        let unparker1 = parker1.unparker().clone();
        let (tx1, rx1) = mpsc::channel::<()>();
        thread::spawn(move || {
            parker1.park();
            let _ = tx1.send(());
        });
        status.input_batch_from_endpoint(
            endpoint_id,
            BufferSize {
                records: 10,
                bytes: 0,
            },
            &unparker1,
        );
        assert!(
            rx1.recv_timeout(Duration::from_millis(100)).is_ok(),
            "first batch crossing threshold should unpark"
        );

        // Second batch: already above threshold, no new crossing → no unpark.
        let parker2 = Parker::new();
        let unparker2 = parker2.unparker().clone();
        let (tx2, rx2) = mpsc::channel::<()>();
        thread::spawn(move || {
            parker2.park();
            let _ = tx2.send(());
        });
        status.input_batch_from_endpoint(
            endpoint_id,
            BufferSize {
                records: 5,
                bytes: 0,
            },
            &unparker2,
        );
        assert!(
            rx2.recv_timeout(Duration::from_millis(50)).is_err(),
            "second batch above threshold should not unpark again"
        );
    }
}

/// Verify that a passthrough postprocessor does not alter output.
///
/// The output JSON produced by the encoder passes through the postprocessor
/// unchanged and lands in the output file as valid JSON that the query engine
/// can read back.
#[engine_test]
pub fn postprocessor(engine: &dyn PipelineTestEngine) {
    use crate::postprocess::PassthroughPostprocessorFactory;

    init_test_logger();

    let temp_input_file = NamedTempFile::new().unwrap();
    temp_input_file
        .as_file()
        .write_all(
            br#"[
            {"id": 1, "b": true, "s": "one"},
            {"id": 2, "b": false, "s": "two"}
        ]"#,
        )
        .unwrap();

    let temp_output_file = NamedTempFile::new().unwrap();
    let output_path = temp_output_file.path().to_path_buf();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_postprocessor",
        "workers": 1,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file.path(),
                        "follow": false
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "array": true,
                        "update_format": "raw"
                    }
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "file_output",
                    "config": { "path": output_path }
                },
                "format": {
                    "name": "csv",
                    "config": {}
                },
                "postprocessor": [
                    {
                        "name": "passthrough",
                        "config": {}
                    }
                ]
            }
        }
    }))
    .unwrap();

    let controller = engine
        .controller_with_options(
            &identity(&[None]),
            &config,
            ControllerOptions {
                setup: Some(Box::new(|catalog| {
                    catalog
                        .postprocessor_registry()
                        .lock()
                        .unwrap()
                        .register("passthrough", Box::new(PassthroughPostprocessorFactory));
                })),
                ..ControllerOptions::default()
            },
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();

    let result = controller
        .execute_query_text_sync("select * from test_output1 order by id")
        .unwrap();

    let expected = r#"+----+-------+---+-----+
| id | b     | i | s   |
+----+-------+---+-----+
| 1  | true  |   | one |
| 2  | false |   | two |
+----+-------+---+-----+"#;

    assert_eq!(&result, expected);
    controller.stop().unwrap();
}

/// A postprocessor that fails with an error that quotes the encoded records.
mod rejecting {
    use anyhow::{Result as AnyResult, anyhow};
    use feldera_adapterlib::postprocess::{
        Postprocessor, PostprocessorCreateError, PostprocessorFactory,
    };
    use feldera_types::postprocess::PostprocessorConfig;

    pub(super) struct Rejecting;
    impl Postprocessor for Rejecting {
        fn push_buffer(&mut self, buffer: &[u8]) -> AnyResult<Vec<u8>> {
            Err(anyhow!("rejected {}", String::from_utf8_lossy(buffer)))
        }
        fn fork(&self) -> Box<dyn Postprocessor> {
            Box::new(Rejecting)
        }
    }
    pub(super) struct RejectingFactory;
    impl PostprocessorFactory for RejectingFactory {
        fn create(
            &self,
            _config: &PostprocessorConfig,
        ) -> Result<Box<dyn Postprocessor>, PostprocessorCreateError> {
            Ok(Box::new(Rejecting))
        }
    }
}
use rejecting::RejectingFactory;

/// The text of a transport error goes to the log only for a transport of
/// `transport_error_text_in_log`, for inputs and for outputs. The controller
/// finds the transport of the endpoint that reports the error.
#[engine_test]
pub fn a_transport_error_text_is_in_the_log_only_for_an_allowed_transport(
    engine: &dyn PipelineTestEngine,
) {
    use feldera_adapterlib::errors::controller::ControllerError;
    use feldera_types::error::DetailedError;

    init_test_logger();
    let input_files = [NamedTempFile::new().unwrap(), NamedTempFile::new().unwrap()];
    let output_file = NamedTempFile::new().unwrap();
    let file_input = |file: &NamedTempFile| {
        json!({
            "stream": "test_input1",
            "transport": {"name": "file_input", "config": {"path": file.path()}},
            "format": {"name": "json", "config": {"update_format": "raw"}}
        })
    };
    let null_output = || {
        json!({
            "stream": "test_output1",
            "transport": {"name": "null_output"},
            "format": {"name": "csv", "config": {}}
        })
    };
    // One input of three and two outputs of three have the text in the log,
    // so a lookup among the endpoints of the other direction gives at least
    // one wrong answer.
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "inputs": {
            "in_a_datagen": {
                "stream": "test_input1",
                "transport": {"name": "datagen", "config": {"plan": [{"limit": 1}]}}
            },
            "in_b_file": file_input(&input_files[0]),
            "in_c_file": file_input(&input_files[1])
        },
        "outputs": {
            "out_a_null": null_output(),
            "out_b_null": null_output(),
            "out_c_file": {
                "stream": "test_output1",
                "transport": {"name": "file_output", "config": {"path": output_file.path()}},
                "format": {"name": "csv", "config": {}}
            }
        }
    }))
    .unwrap();

    let errors: Arc<Mutex<Vec<Arc<ControllerError>>>> = Arc::default();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e)
            }),
        )
        .unwrap();
    let inner = &controller.inner;
    let cases = [
        ("in_a_datagen", true),
        ("in_b_file", false),
        ("in_c_file", false),
        ("out_a_null", true),
        ("out_b_null", true),
        ("out_c_file", false),
    ];
    for (name, _) in cases {
        let error = anyhow!("text-2136 of {name}");
        if name.starts_with("in_") {
            let id = inner.input_endpoint_id_by_name(name).unwrap();
            inner.input_transport_error(id, name, false, error, None);
        } else {
            let id = inner.output_endpoint_id_by_name(name).unwrap();
            inner.output_transport_error(id, name, false, error, None);
        }
    }
    wait(|| errors.lock().unwrap().len() >= 6, default_timeout_ms()).unwrap();
    controller.stop().unwrap();

    let errors = errors.lock().unwrap();
    for (name, in_log) in cases {
        let text = format!("text-2136 of {name}");
        let error = errors
            .iter()
            .find(|error| error.to_string().contains(&text))
            .unwrap_or_else(|| panic!("no error of {name}"));
        let log = error.log_message();
        assert_eq!(log.contains(&text), in_log, "{name}: {log}");
    }
}

/// A postprocessor sees the encoded records, so the log text of its error
/// leaves out the error text, also on a transport whose errors can go to the
/// log (here `null_output`).
#[engine_test]
pub fn a_postprocessor_error_is_not_in_the_log(engine: &dyn PipelineTestEngine) {
    use feldera_adapterlib::errors::controller::ControllerError;
    use feldera_types::error::DetailedError;

    init_test_logger();
    let temp_input_file = NamedTempFile::new().unwrap();
    temp_input_file
        .as_file()
        .write_all(br#"[{"id": 1, "b": true, "s": "canary-post-2136"}]"#)
        .unwrap();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_rejecting_postprocessor",
        "workers": 1,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": temp_input_file.path(), "follow": false }
                },
                "format": { "name": "json", "config": { "array": true, "update_format": "raw" } }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": { "name": "null_output" },
                "format": { "name": "csv", "config": {} },
                "postprocessor": [{ "name": "rejecting", "config": {} }]
            }
        }
    }))
    .unwrap();

    let errors: Arc<Mutex<Vec<Arc<ControllerError>>>> = Arc::default();
    let controller = engine
        .controller_with_options(
            &identity(&[None]),
            &config,
            ControllerOptions {
                setup: Some(Box::new(|catalog| {
                    catalog
                        .postprocessor_registry()
                        .lock()
                        .unwrap()
                        .register("rejecting", Box::new(RejectingFactory));
                })),
                ..ControllerOptions::default()
            },
            Box::new({
                let errors = errors.clone();
                move |e, _| errors.lock().unwrap().push(e)
            }),
        )
        .unwrap();
    controller.start();
    wait(|| !errors.lock().unwrap().is_empty(), default_timeout_ms()).unwrap();
    controller.stop().unwrap();

    let errors = errors.lock().unwrap();
    let error = &errors[0];
    assert!(error.to_string().contains("canary-post-2136"), "{error}");
    let log = error.log_message();
    assert!(!log.contains("canary-post-2136"), "{log}");
}

/// Verify that the encryption postprocessor encrypts output and the file
/// cannot be parsed as plain JSON.  Decrypt the raw file bytes and confirm
/// that the decrypted payload matches what the pipeline produced.
#[engine_test]
pub fn encryption_postprocessor(engine: &dyn PipelineTestEngine) {
    use crate::postprocess::EncryptionPostprocessorFactory;
    use crate::preprocess::aes256gcm_decrypt;

    init_test_logger();

    let key = b"0123456789abcdef0123456789abcdef"; // 32 bytes
    let nonce = b"test_nonce_1"; // 12 bytes

    let temp_input_file = NamedTempFile::new().unwrap();
    temp_input_file
        .as_file()
        .write_all(
            br#"[
            {"id": 1, "b": true, "s": "one"},
            {"id": 2, "b": false, "s": "two"}
        ]"#,
        )
        .unwrap();

    let temp_output_file = NamedTempFile::new().unwrap();
    let output_path = temp_output_file.path().to_path_buf();

    let key_b64 = BASE64.encode(key);
    let nonce_b64 = BASE64.encode(nonce);

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_encryption_postprocessor",
        "workers": 1,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file.path(),
                        "follow": false
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "array": true,
                        "update_format": "raw"
                    }
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "file_output",
                    "config": { "path": output_path.clone() }
                },
                "format": {
                    "name": "csv",
                    "config": {}
                },
                "postprocessor": [
                    {
                        "name": "encryption",
                        "config": {
                            "key": key_b64,
                            "nonce": nonce_b64
                        }
                    }
                ]
            }
        }
    }))
    .unwrap();

    let controller = engine
        .controller_with_options(
            &identity(&[None]),
            &config,
            ControllerOptions {
                setup: Some(Box::new(|catalog| {
                    catalog
                        .postprocessor_registry()
                        .lock()
                        .unwrap()
                        .register("encryption", Box::new(EncryptionPostprocessorFactory));
                })),
                ..ControllerOptions::default()
            },
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();
    controller.stop().unwrap();

    // Read the raw output file and decrypt it.
    let encrypted = std::fs::read(&output_path).unwrap();
    assert!(
        !encrypted.is_empty(),
        "output file should not be empty after encryption"
    );

    // The encrypted blob is not valid UTF-8 CSV.
    assert!(
        std::str::from_utf8(&encrypted).is_err() || !encrypted.contains(&b','),
        "encrypted output should not look like plain CSV"
    );

    // Decrypt and verify the result contains CSV records.
    let enc_nonce = &encrypted[..12];
    let tag_start = encrypted.len() - 16;
    let ciphertext = &encrypted[12..tag_start];
    let tag = &encrypted[tag_start..];
    let plaintext = aes256gcm_decrypt(key, enc_nonce, ciphertext, tag)
        .expect("decryption of postprocessed output failed");

    // The decrypted payload must be parseable CSV with 2 records.
    let mut rdr = CsvReaderBuilder::new()
        .has_headers(false)
        .from_reader(plaintext.as_slice());
    let rows: Vec<_> = rdr.records().collect();
    assert_eq!(rows.len(), 2, "expected 2 rows in decrypted CSV output");
}

/// Verify that a base64-encoding postprocessor transforms the output and that
/// decoding it yields the original JSON payload.
struct Base64EncodePostprocessor;

impl Postprocessor for Base64EncodePostprocessor {
    fn push_buffer(&mut self, data: &[u8]) -> anyhow::Result<Vec<u8>> {
        Ok(BASE64.encode(data).into_bytes())
    }

    fn fork(&self) -> Box<dyn Postprocessor> {
        Box::new(Base64EncodePostprocessor)
    }
}

struct Base64EncodePostprocessorFactory;

impl PostprocessorFactory for Base64EncodePostprocessorFactory {
    fn create(
        &self,
        _config: &PostprocessorConfig,
    ) -> Result<Box<dyn Postprocessor>, PostprocessorCreateError> {
        Ok(Box::new(Base64EncodePostprocessor))
    }
}

/// Verify that a custom postprocessor can transform output bytes and that
/// decoding the result yields the original JSON payload.
#[engine_test]
pub fn base64_postprocessor(engine: &dyn PipelineTestEngine) {
    init_test_logger();

    let temp_input_file = NamedTempFile::new().unwrap();
    temp_input_file
        .as_file()
        .write_all(
            br#"[
            {"id": 1, "b": true, "s": "one"},
            {"id": 2, "b": false, "s": "two"}
        ]"#,
        )
        .unwrap();

    let temp_output_file = NamedTempFile::new().unwrap();
    let output_path = temp_output_file.path().to_path_buf();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_base64_postprocessor",
        "workers": 1,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file.path(),
                        "follow": false
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "array": true,
                        "update_format": "raw"
                    }
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "file_output",
                    "config": { "path": output_path.clone() }
                },
                "format": {
                    "name": "csv",
                    "config": {}
                },
                "postprocessor": [
                    {
                        "name": "base64Encode",
                        "config": {}
                    }
                ]
            }
        }
    }))
    .unwrap();

    let controller = engine
        .controller_with_options(
            &identity(&[None]),
            &config,
            ControllerOptions {
                setup: Some(Box::new(|catalog| {
                    catalog
                        .postprocessor_registry()
                        .lock()
                        .unwrap()
                        .register("base64Encode", Box::new(Base64EncodePostprocessorFactory));
                })),
                ..ControllerOptions::default()
            },
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();
    controller.stop().unwrap();

    // Read the raw output and base64-decode it; the result must be parseable CSV.
    let encoded = std::fs::read(&output_path).unwrap();
    assert!(
        !encoded.is_empty(),
        "output file should not be empty after base64 encoding"
    );

    let decoded = BASE64
        .decode(&encoded)
        .expect("output file should be valid base64");
    let mut rdr = CsvReaderBuilder::new()
        .has_headers(false)
        .from_reader(decoded.as_slice());
    let rows: Vec<_> = rdr.records().collect();
    assert_eq!(rows.len(), 2, "expected 2 rows in decoded CSV output");
}

/// A postprocessor that rejects every record with an error, used in
/// [`postprocessor_error_reported`].
struct AlwaysErrorPostprocessor;

impl Postprocessor for AlwaysErrorPostprocessor {
    fn push_buffer(&mut self, _buffer: &[u8]) -> anyhow::Result<Vec<u8>> {
        Err(anyhow::anyhow!("deliberate postprocessor error"))
    }

    fn fork(&self) -> Box<dyn Postprocessor> {
        Box::new(AlwaysErrorPostprocessor)
    }
}

struct AlwaysErrorPostprocessorFactory;

impl PostprocessorFactory for AlwaysErrorPostprocessorFactory {
    fn create(
        &self,
        _config: &PostprocessorConfig,
    ) -> Result<Box<dyn Postprocessor>, PostprocessorCreateError> {
        Ok(Box::new(AlwaysErrorPostprocessor))
    }
}

/// Verify that a postprocessor error is forwarded to the controller error callback.
///
/// When [`Postprocessor::push_buffer`] returns [`Err`], the record is dropped
/// and the error is delivered to the controller's error callback as a non-fatal
/// `ControllerError::OutputTransportError`.  The pipeline must continue
/// running without panicking or hanging.
#[engine_test]
pub fn postprocessor_error_reported(engine: &dyn PipelineTestEngine) {
    use crate::controller::ControllerError;
    use std::sync::{Arc, Mutex};

    init_test_logger();

    let temp_input_file = NamedTempFile::new().unwrap();
    temp_input_file
        .as_file()
        .write_all(
            br#"[
            {"id": 1, "b": true, "s": "one"},
            {"id": 2, "b": false, "s": "two"}
        ]"#,
        )
        .unwrap();

    let temp_output_file = NamedTempFile::new().unwrap();
    let output_path = temp_output_file.path().to_path_buf();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_postprocessor_error_reported",
        "workers": 1,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": temp_input_file.path(), "follow": false }
                },
                "format": {
                    "name": "json",
                    "config": { "array": true, "update_format": "raw" }
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "file_output",
                    "config": { "path": output_path }
                },
                "format": { "name": "csv", "config": {} },
                "postprocessor": [{ "name": "always_error", "config": {} }]
            }
        }
    }))
    .unwrap();

    let captured: Arc<Mutex<Vec<Arc<ControllerError>>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = captured.clone();

    let controller = engine
        .controller_with_options(
            &identity(&[None]),
            &config,
            ControllerOptions {
                setup: Some(Box::new(|catalog| {
                    catalog
                        .postprocessor_registry()
                        .lock()
                        .unwrap()
                        .register("always_error", Box::new(AlwaysErrorPostprocessorFactory));
                })),
                ..ControllerOptions::default()
            },
            Box::new(move |e, _| {
                captured_clone.lock().unwrap().push(e);
            }),
        )
        .unwrap();

    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();
    controller.stop().unwrap();

    let errors = captured.lock().unwrap();
    assert!(
        !errors.is_empty(),
        "error callback should have been invoked at least once by the postprocessor"
    );
    for err in errors.iter() {
        let ControllerError::OutputTransportError {
            endpoint_name,
            fatal,
            ..
        } = err.as_ref()
        else {
            panic!("expected OutputTransportError, got: {err}");
        };
        assert_eq!(endpoint_name, "test_output1");
        assert!(!fatal, "postprocessor errors must be non-fatal");
    }
}

/// Verify that attaching a postprocessor to a `delta_table_output` (integrated)
/// connector is rejected at startup.
///
/// Integrated connectors own their own serialization pipeline and bypass the
/// postprocessor layer, so a postprocessor cannot be wired into them.  The
/// controller should return a `ControllerError::PostprocessorCreateError`
/// before the circuit starts running.
#[engine_test]
pub fn postprocessor_on_delta_output_fails(engine: &dyn PipelineTestEngine) {
    use crate::controller::ControllerError;

    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test_postprocessor_delta_fails",
        "workers": 1,
        "inputs": {
            "test_input1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": "/dev/null", "follow": false }
                },
                "format": { "name": "csv" }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "delta_table_output",
                    "config": { "uri": "file:///tmp/test_delta_postprocessor" }
                },
                "postprocessor": [{ "name": "passthrough", "config": {} }]
            }
        }
    }))
    .unwrap();

    let err = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("unexpected error callback: {e}")),
        )
        .err()
        .expect(
            "expected an error when attaching a postprocessor to a delta_table_output connector",
        );

    let ControllerError::PostprocessorCreateError {
        ref endpoint_name,
        ref error,
    } = err
    else {
        panic!("expected PostprocessorCreateError, got: {err}");
    };
    assert_eq!(endpoint_name, "test_output1");
    assert!(
        error.contains("delta_table_output"),
        "error should name the unsupported transport, got: {error}"
    );
}

/// A command whose reply channel closes without a reply must report that the
/// controller is gone, not panic.
///
/// [`Command::flush`] answers every command the circuit thread can still see when
/// it exits, but a command that arrives while the thread is already tearing down
/// is never seen, and neither is anything queued when the thread unwinds on a
/// panic: those commands are dropped unanswered. `/suspend` awaits its reply
/// inside a spawned task whose `JoinHandle` is discarded, so panicking there is
/// silent and leaves the pipeline with no outcome recorded at all.
#[test]
fn a_dropped_reply_or_controller_exit_reports_controller_exit() {
    use crate::controller::{Command, ControllerError, reply_or_controller_exit};
    use std::sync::Arc;

    type SuspendReply = oneshot::Receiver<Result<(), Arc<ControllerError>>>;
    fn suspend_command() -> (Command, SuspendReply) {
        let (sender, receiver) = oneshot::channel();
        let command = Command::Suspend(Box::new(move |result| {
            let _ = sender.send(result);
        }));
        (command, receiver)
    }

    // Flushed: the caller is told the controller exited.
    let (command, receiver) = suspend_command();
    command.flush();
    let error =
        reply_or_controller_exit(receiver.blocking_recv()).expect_err("a flush reports an error");
    assert!(matches!(*error, ControllerError::ControllerExit));

    // Dropped unanswered: the caller must be told the same thing.
    let (command, receiver) = suspend_command();
    drop(command);
    let error = reply_or_controller_exit(receiver.blocking_recv())
        .expect_err("a dropped reply reports an error");
    assert!(matches!(*error, ControllerError::ControllerExit));
}

/// An output endpoint that is still owed output must not report the pipeline's
/// progress before it has delivered that output.
///
/// `total_processed_input_records` promises that the endpoint's output equals the
/// circuit's output after that many input records. Seeding it from the restored
/// global counter breaks the promise for an endpoint whose relation the bootstrap
/// re-emits: the counter reaches its target while the re-emitted batch is still
/// queued, so a reader concludes the sink is up to date before anything reaches it.
#[test]
fn test_output_progress_counter_waits_for_owed_output() {
    use super::stats::ProcessedRecords;
    use crate::{ControllerStatus, OutputEndpointConfig};
    use uuid::Uuid;

    // Records the pipeline had processed when the checkpoint was taken.
    const RESTORED_RECORDS: u64 = 3;

    let config = serde_json::from_value(json!({
        "name": "test_output_progress_counter",
        "workers": 1,
    }))
    .unwrap();
    let status = ControllerStatus::new(config, RESTORED_RECORDS, None, Uuid::nil());

    let output_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "v1",
        "transport": { "name": "http_output", "config": {} },
        "format": { "name": "json", "config": {} }
    }))
    .unwrap();

    let processed = |endpoint_id| {
        status
            .output_status()
            .get(&endpoint_id)
            .unwrap()
            .metrics
            .total_processed_input_records
            .load(Ordering::Acquire)
    };

    // A caught-up endpoint handles only future output, so it adopts the pipeline's
    // progress right away.
    status.add_output(&0, "caught_up", &output_config, None, true, Arc::default());
    assert_eq!(processed(0), RESTORED_RECORDS);

    // An endpoint still owed output starts from zero.
    status.add_output(
        &1,
        "owed_output",
        &output_config,
        None,
        false,
        Arc::default(),
    );
    assert_eq!(processed(1), 0);

    // Starting behind must not drag `total_completed_records` backwards. The
    // checkpoint path blocks until that counter reaches the records processed when
    // the checkpoint started, so a regression here would stall checkpoints rather
    // than merely misreport progress.
    status.update_total_completed_records();
    assert_eq!(status.num_total_completed_records(), RESTORED_RECORDS);

    // Queueing the owed output does not count as delivering it.
    let parker = Parker::new();
    let unparker = parker.unparker().clone();
    status.enqueue_batch(1, 2);
    assert_eq!(processed(1), 0);

    // Processing the batch that carries the owed output brings the endpoint up to
    // the pipeline's progress.
    status.output_batch(
        1,
        Some(ProcessedRecords {
            total_processed_input_records: RESTORED_RECORDS,
            total_processed_steps: 1,
        }),
        2,
        &unparker,
    );
    assert_eq!(processed(1), RESTORED_RECORDS);
}

/// One batch bigger than `max_queued_records` does not stall the circuit.
///
/// A transaction's output arrives in one batch at commit. If that batch alone
/// filled the queue, the circuit would wait for the endpoint to write all of
/// it before it ran the next transaction, so output would never overlap with
/// processing. The queue is full only when a second non-empty batch arrives,
/// and the endpoint wakes the circuit when it is no longer full.
#[test]
fn test_one_oversized_output_batch_does_not_fill_the_queue() {
    use super::stats::ProcessedRecords;
    use crate::{ControllerStatus, OutputEndpointConfig};

    const MAX_QUEUED: u64 = 10;
    const BIG: usize = 100;
    // Also over the limit, so the queue is still over it after `BIG` is written.
    const SECOND: usize = 2 * MAX_QUEUED as usize;

    let config = serde_json::from_value(json!({
        "name": "test_oversized_output_batch",
        "workers": 1,
    }))
    .unwrap();
    let status = ControllerStatus::new(config, 0, None, Uuid::nil());

    // Endpoint 0 sends batches directly, endpoint 1 buffers them. They leave the
    // queue through `output_batch` and `buffer_batch`.
    for (id, name, buffered) in [(0, "direct", false), (1, "buffered", true)] {
        let output_config: OutputEndpointConfig = serde_json::from_value(json!({
            "stream": "v1",
            "transport": { "name": "http_output", "config": {} },
            "format": { "name": "json", "config": {} },
            "max_queued_records": MAX_QUEUED,
            "enable_output_buffer": buffered,
        }))
        .unwrap();
        status.add_output(&id, name, &output_config, None, true, Arc::default());
    }

    let parker = Parker::new();
    let unparker = parker.unparker().clone();
    let processed = ProcessedRecords {
        total_processed_input_records: 0,
        total_processed_steps: 1,
    };

    for id in [0, 1] {
        // One oversized batch, then empty batches that only carry progress.
        status.enqueue_batch(id, BIG);
        status.enqueue_batch(id, 0);
        status.enqueue_batch(id, 0);
        assert!(
            !status.output_buffers_full(),
            "endpoint {id}: one batch over the limit must not stall the circuit"
        );

        // A second non-empty batch, while the queue is over the limit, stalls it.
        status.enqueue_batch(id, SECOND);
        assert!(status.output_buffers_full(), "endpoint {id}");

        // Writing the oversized batch leaves one non-empty batch, so the queue is
        // no longer full, though still over the limit, and the endpoint must wake
        // the circuit.
        parker.park_timeout(Duration::ZERO);
        if id == 0 {
            status.output_batch(id, Some(processed), BIG, &unparker);
        } else {
            status.buffer_batch(id, BIG, &unparker);
        }
        assert!(!status.output_buffers_full(), "endpoint {id}");
        let start = Instant::now();
        parker.park_timeout(Duration::from_secs(10));
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "endpoint {id}: draining the queue did not wake the circuit thread"
        );

        // Drain the rest, so the next endpoint starts from an empty queue.
        for n in [0, 0, SECOND] {
            if id == 0 {
                status.output_batch(id, Some(processed), n, &unparker);
            } else {
                status.buffer_batch(id, n, &unparker);
            }
        }
        assert!(!status.output_buffers_full(), "endpoint {id}");
    }
}

/// Every batch that leaves an output queue must wake the circuit thread if the
/// queue is then not full, even if the queue held fewer records than the limit
/// before the batch left.
///
/// The circuit thread decides from two counters, the records and the non-empty
/// batches, and the endpoint updates them in two steps. With a limit of 10,
/// while the endpoint takes a 3-record batch, the circuit can add a 12-record
/// batch between the two steps and see the queue as full (12 records in 2
/// batches) and park. The endpoint then sees 3 records before its batch left,
/// which is under the limit. If the endpoint wakes the circuit only when the
/// queue was over the limit, the circuit sleeps until its park deadline.
///
/// That interleaving is too narrow to hit reliably, so this test checks the
/// rule that prevents it: a dequeue that leaves the queue not full always wakes
/// the circuit, whatever the queue held before.
#[test]
fn test_output_dequeue_under_the_limit_wakes_the_circuit() {
    use super::stats::ProcessedRecords;
    use crate::{ControllerStatus, OutputEndpointConfig};

    const MAX_QUEUED: u64 = 10;
    const SMALL: usize = 3;

    let config = serde_json::from_value(json!({
        "name": "test_output_dequeue_wakes",
        "workers": 1,
    }))
    .unwrap();
    let status = ControllerStatus::new(config, 0, None, Uuid::nil());

    // Endpoint 0 sends batches directly, endpoint 1 buffers them.
    for (id, name, buffered) in [(0, "direct", false), (1, "buffered", true)] {
        let output_config: OutputEndpointConfig = serde_json::from_value(json!({
            "stream": "v1",
            "transport": { "name": "http_output", "config": {} },
            "format": { "name": "json", "config": {} },
            "max_queued_records": MAX_QUEUED,
            "enable_output_buffer": buffered,
        }))
        .unwrap();
        status.add_output(&id, name, &output_config, None, true, Arc::default());
    }

    let parker = Parker::new();
    let unparker = parker.unparker().clone();
    let processed = ProcessedRecords {
        total_processed_input_records: 0,
        total_processed_steps: 1,
    };

    for id in [0, 1] {
        // Two small batches, so that the queue is not empty after one leaves.
        // An empty queue wakes the circuit for another reason.
        status.enqueue_batch(id, SMALL);
        status.enqueue_batch(id, SMALL);

        parker.park_timeout(Duration::ZERO);
        if id == 0 {
            status.output_batch(id, Some(processed), SMALL, &unparker);
        } else {
            status.buffer_batch(id, SMALL, &unparker);
        }
        let start = Instant::now();
        parker.park_timeout(Duration::from_secs(10));
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "endpoint {id}: a dequeue under the limit did not wake the circuit thread"
        );

        // Drain the rest, so the next endpoint starts from an empty queue.
        if id == 0 {
            status.output_batch(id, Some(processed), SMALL, &unparker);
        } else {
            status.buffer_batch(id, SMALL, &unparker);
        }
    }
}

/// Dropping an output endpoint that is behind must republish the pipeline's
/// completion counters.
///
/// `total_completed_records` and `total_completed_steps` are the minimum over the
/// registered output endpoints, so an endpoint that has not delivered a step holds
/// both back. An abandoned `/egress` stream is disconnected with its queue still
/// unread, which means the endpoint disappears without ever reaching that step. If
/// removal does not recompute the minimum, nothing else does until the next step,
/// and an idle pipeline runs no further step: `/completion_status` then reports
/// `inprogress` forever and a checkpoint waiting on `total_completed_records`
/// never unblocks.
#[test]
fn test_removing_a_lagging_output_endpoint_republishes_completion() {
    use super::stats::ProcessedRecords;
    use crate::{ControllerStatus, OutputEndpointConfig};
    use uuid::Uuid;

    // Records the circuit processes in the one step of this test.
    const STEP_RECORDS: u64 = 10;

    let config = serde_json::from_value(json!({
        "name": "test_remove_lagging_output",
        "workers": 1,
    }))
    .unwrap();
    let status = ControllerStatus::new(config, 0, None, Uuid::nil());

    let output_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "v1",
        "transport": { "name": "http_output", "config": {} },
        "format": { "name": "json", "config": {} }
    }))
    .unwrap();

    // Two `/egress` streams of the same view: one client reads, the other walks
    // away.
    status.add_output(&0, "reader", &output_config, None, true, Arc::default());
    status.add_output(&1, "abandoned", &output_config, None, true, Arc::default());

    // The circuit initiates and evaluates one step, and its output is queued for
    // both endpoints.
    status
        .global_metrics
        .total_initiated_steps
        .store(1, Ordering::Release);
    status.processed_data(BufferSize {
        records: STEP_RECORDS as usize,
        bytes: 0,
    });
    status.set_committed(ProcessedRecords {
        total_processed_input_records: STEP_RECORDS,
        total_processed_steps: 1,
    });
    status.enqueue_batch(0, STEP_RECORDS as usize);
    status.enqueue_batch(1, STEP_RECORDS as usize);

    // Only `reader` transmits the batch.
    let parker = Parker::new();
    let unparker = parker.unparker().clone();
    let step_processed = ProcessedRecords {
        total_processed_input_records: STEP_RECORDS,
        total_processed_steps: 1,
    };
    status.output_batch(0, Some(step_processed), STEP_RECORDS as usize, &unparker);

    assert_eq!(
        status.global_metrics.total_completed_steps(),
        0,
        "the step is not complete while `abandoned` still owes its output"
    );
    assert_eq!(status.num_total_completed_records(), 0);

    // The abandoned client disconnects, so the endpoint goes away with the batch
    // still queued. The step is now complete as far as any endpoint is concerned.
    status.remove_output(&1);

    assert_eq!(
        status.global_metrics.total_completed_steps(),
        1,
        "removing the endpoint that owed the output must complete the step"
    );
    assert_eq!(
        status.num_total_completed_records(),
        STEP_RECORDS,
        "removing the endpoint that owed the output must complete its records"
    );
}

/// The wait of a checkpoint for its output ends with an error when the
/// pipeline stops, so that the controller does not publish the checkpoint
/// without the output (issue #8218).  A checkpoint whose output is all
/// transmitted is good, also after a stop.
#[test]
fn test_checkpoint_output_wait_ends_at_shutdown() {
    use super::CheckpointThread;
    use super::stats::ProcessedRecords;

    // Records the circuit processes in the one step of this test.
    const STEP_RECORDS: u64 = 10;

    let status = Arc::new(test_controller_status("test_checkpoint_output_wait"));
    status.add_output(&0, "out", &test_output_config(), None, true, Arc::default());

    // The circuit evaluates one step, and its output is queued for the endpoint.
    let step_processed = ProcessedRecords {
        total_processed_input_records: STEP_RECORDS,
        total_processed_steps: 1,
    };
    status
        .global_metrics
        .total_initiated_steps
        .store(1, Ordering::Release);
    status.processed_data(BufferSize {
        records: STEP_RECORDS as usize,
        bytes: 0,
    });
    status.set_committed(step_processed);
    status.enqueue_batch(0, STEP_RECORDS as usize);

    let shutdown = CancellationToken::new();
    shutdown.cancel();

    // The endpoint owes the output.  A wait that ignores the stop never
    // returns, so it runs on a thread that the test does not join.
    let (sender, receiver) = mpsc::channel();
    thread::spawn({
        let status = status.clone();
        let shutdown = shutdown.clone();
        move || {
            let result = CheckpointThread::wait_for_output(&status, STEP_RECORDS, &shutdown);
            let _ = sender.send(result);
        }
    });
    let result = receiver
        .recv_timeout(Duration::from_millis(default_timeout_ms()))
        .expect("the wait for the output did not end when the pipeline stopped");
    assert!(
        matches!(result, Err(ControllerError::ControllerExit)),
        "{result:?}"
    );

    // The endpoint transmits the batch.
    let parker = Parker::new();
    status.output_batch(
        0,
        Some(step_processed),
        STEP_RECORDS as usize,
        parker.unparker(),
    );
    CheckpointThread::wait_for_output(&status, STEP_RECORDS, &shutdown).unwrap();
}

/// A bare [`ControllerStatus`] for the output-endpoint accounting tests.
#[cfg(test)]
fn test_controller_status(name: &str) -> crate::ControllerStatus {
    crate::ControllerStatus::new(
        serde_json::from_value(json!({ "name": name, "workers": 1 })).unwrap(),
        0,
        None,
        uuid::Uuid::nil(),
    )
}

/// A file sink writing CSV, which transmits one record per tuple.
#[cfg(test)]
fn test_output_config() -> OutputEndpointConfig {
    serde_json::from_value(json!({
        "stream": "v1",
        "transport": { "name": "file_output", "config": { "path": "/dev/null" } },
        "format": { "name": "csv", "config": {} }
    }))
    .unwrap()
}

/// An output endpoint must report what it had transmitted at the moment it
/// caught up with a checkpoint: not less, because the endpoint was still
/// writing when the checkpoint started, and not more, because it keeps working
/// while the checkpoint commits.
///
/// The checkpoint stores this as the endpoint's `transmitted_records`, so
/// getting it wrong makes a resumed connector misreport for the rest of the
/// pipeline's life. Adding up the live counters cannot produce it: a batch
/// stays queued until the endpoint has finished writing it, by which time
/// `transmitted_records` already covers what went out, so the two overlap.
#[test]
fn test_output_endpoint_reports_totals_at_the_checkpoint() {
    use super::stats::ProcessedRecords;

    // Two steps of output that the circuit queued before the endpoint thread
    // got to either. These are the batch sizes from the `suspend_barrier4` CI
    // failure that exposed the double count.
    const FIRST_BATCH: usize = 630;
    const SECOND_BATCH: usize = 370;
    const TOTAL: u64 = (FIRST_BATCH + SECOND_BATCH) as u64;

    let status = test_controller_status("test_checkpoint_output_stats");
    let output_config = test_output_config();
    status.add_output(&0, "out", &output_config, None, true, Arc::default());

    let parker = Parker::new();
    let unparker = parker.unparker().clone();
    let processed = |records: u64, steps| ProcessedRecords {
        total_processed_input_records: records,
        total_processed_steps: steps,
    };
    let transmitted = || {
        status
            .output_status()
            .get(&0)
            .unwrap()
            .transmitted_records()
    };
    let reported = || {
        status
            .take_output_checkpoint_totals()
            .remove("out")
            .map(|totals| totals.records)
    };

    // The circuit queues two steps of output, then takes a checkpoint covering
    // every record it has ingested.
    status.enqueue_batch(0, FIRST_BATCH);
    status.enqueue_batch(0, SECOND_BATCH);
    status.arm_output_checkpoint(TOTAL);

    // The endpoint writes the first batch to the transport. That write does not
    // take the batch off the queue; the endpoint thread does that once it is
    // done with the whole batch. The endpoint owes the checkpoint the rest, so
    // it has nothing to report yet.
    status.output_buffer(0, 4096, FIRST_BATCH);
    status.output_batch(
        0,
        Some(processed(FIRST_BATCH as u64, 1)),
        FIRST_BATCH,
        &unparker,
    );

    // The second batch takes it to the checkpoint.
    status.output_buffer(0, 4096, SECOND_BATCH);
    status.output_batch(0, Some(processed(TOTAL, 2)), SECOND_BATCH, &unparker);
    assert_eq!(transmitted(), TOTAL);

    // The circuit keeps running while the checkpoint commits. What the endpoint
    // transmits now belongs to the steps after the checkpoint, and the
    // pipeline re-emits it on resume, so the checkpoint must not count it.
    const AFTERWARDS: usize = 500;
    status.enqueue_batch(0, AFTERWARDS);
    status.output_buffer(0, 4096, AFTERWARDS);
    status.output_batch(
        0,
        Some(processed(TOTAL + AFTERWARDS as u64, 3)),
        AFTERWARDS,
        &unparker,
    );
    assert_eq!(transmitted(), TOTAL + AFTERWARDS as u64);

    assert_eq!(reported(), Some(TOTAL));
    assert_eq!(reported(), None, "collecting the reading disarms the latch");
}

/// An endpoint that is already caught up when the checkpoint starts must
/// report right away.
///
/// Nothing more reaches it on an idle pipeline, so it would never take the
/// reading otherwise, and the checkpoint would wait on it forever.
#[test]
fn test_idle_output_endpoint_reports_at_once() {
    use super::stats::ProcessedRecords;

    const RECORDS: usize = 100;

    let status = test_controller_status("test_checkpoint_idle_endpoint");
    let output_config = test_output_config();
    status.add_output(&0, "out", &output_config, None, true, Arc::default());

    let parker = Parker::new();
    let unparker = parker.unparker().clone();

    status.enqueue_batch(0, RECORDS);
    status.output_buffer(0, 4096, RECORDS);
    status.output_batch(
        0,
        Some(ProcessedRecords {
            total_processed_input_records: RECORDS as u64,
            total_processed_steps: 1,
        }),
        RECORDS,
        &unparker,
    );

    status.arm_output_checkpoint(RECORDS as u64);
    assert_eq!(
        status
            .take_output_checkpoint_totals()
            .remove("out")
            .map(|totals| totals.records),
        Some(RECORDS as u64)
    );
}

/// An endpoint removed before it catches up reports nothing, and the
/// checkpoint keeps the figures it captured when it started.
#[test]
fn test_removed_output_endpoint_reports_nothing() {
    const RECORDS: usize = 100;

    let status = test_controller_status("test_checkpoint_removed_endpoint");
    let output_config = test_output_config();
    status.add_output(&0, "out", &output_config, None, true, Arc::default());

    // The endpoint is still holding the batch when the checkpoint starts.
    status.enqueue_batch(0, RECORDS);
    status.arm_output_checkpoint(RECORDS as u64);

    status.remove_output(&0);
    assert!(status.take_output_checkpoint_totals().is_empty());
}

/// The reading an endpoint reports must be exact however the checkpoint
/// interleaves with the endpoint's own work.
///
/// Each round arms the checkpoint at a different point, so it lands before the
/// endpoint has caught up, at the moment it does, and after. The endpoint
/// transmits one record per record the circuit ingested, so whatever the
/// checkpoint covers is exactly what it must report.
#[test]
fn test_output_endpoint_reports_totals_under_concurrency() {
    use super::stats::ProcessedRecords;
    use std::sync::mpsc::channel;
    use std::sync::{Arc, Mutex};
    use std::thread;

    const BATCHES: usize = 400;
    // Transmitting a batch in two chunks widens the window in which the
    // endpoint has put part of a batch on the transport but has not yet
    // released it.
    const FIRST_CHUNK: usize = 630;
    const SECOND_CHUNK: usize = 370;
    const BATCH: usize = FIRST_CHUNK + SECOND_CHUNK;
    const ROUNDS: usize = 16;

    for round in 0..ROUNDS {
        let status = Arc::new(test_controller_status("test_checkpoint_concurrency"));
        status.add_output(&0, "out", &test_output_config(), None, true, Arc::default());

        let (sender, receiver) = channel();
        // Stands in for the circuit thread. The thread that produces output is
        // the thread that arms the checkpoint, so no output can appear while a
        // checkpoint is being armed, and the endpoint can never be past what
        // the checkpoint covers.
        let ingested = Arc::new(Mutex::new(0u64));

        let circuit = {
            let status = status.clone();
            let ingested = ingested.clone();
            thread::spawn(move || {
                for _ in 0..BATCHES {
                    let mut ingested = ingested.lock().unwrap();
                    status.enqueue_batch(0, BATCH);
                    *ingested += BATCH as u64;
                    let processed = *ingested;
                    drop(ingested);
                    sender.send(processed).unwrap();
                }
            })
        };

        let endpoint = {
            let status = status.clone();
            thread::spawn(move || {
                let parker = Parker::new();
                let unparker = parker.unparker().clone();
                while let Ok(processed) = receiver.recv() {
                    status.output_buffer(0, 4096, FIRST_CHUNK);
                    thread::yield_now();
                    status.output_buffer(0, 4096, SECOND_CHUNK);
                    status.output_batch(
                        0,
                        Some(ProcessedRecords {
                            total_processed_input_records: processed,
                            total_processed_steps: 0,
                        }),
                        BATCH,
                        &unparker,
                    );
                }
            })
        };

        let arm_after = ((round * BATCHES) / ROUNDS * BATCH) as u64;
        while *ingested.lock().unwrap() < arm_after {
            thread::yield_now();
        }
        let threshold = {
            let ingested = ingested.lock().unwrap();
            status.arm_output_checkpoint(*ingested);
            *ingested
        };

        circuit.join().unwrap();
        endpoint.join().unwrap();

        assert_eq!(
            status
                .take_output_checkpoint_totals()
                .remove("out")
                .map(|totals| totals.records),
            Some(threshold),
            "round {round}: the checkpoint covers {threshold} records"
        );
    }
}

/// Only a changed relation makes an output endpoint fall behind. A connector whose
/// own definition changed still emits nothing for inputs already processed, so it
/// stays caught up and keeps its seeded progress counter.
#[test]
fn test_bootstrapped_output_endpoints_ignores_connector_changes() {
    use super::bootstrapped_output_endpoints;
    use feldera_types::pipeline_diff::{PipelineDiff, ProgramDiff};

    let output_config = |stream: &str| -> OutputEndpointConfig {
        serde_json::from_value(json!({
            "stream": stream,
            "transport": { "name": "http_output", "config": {} },
            "format": { "name": "json", "config": {} }
        }))
        .unwrap()
    };

    let outputs = BTreeMap::from([
        (Cow::from("changed_view"), output_config("v_changed")),
        (Cow::from("changed_connector"), output_config("v_stable")),
        (Cow::from("untouched"), output_config("v_stable")),
    ]);

    let diff = PipelineDiff::new_with_program_diff(
        ProgramDiff::new().with_modified_views(vec!["v_changed".to_string()]),
    )
    .with_modified_output_connectors(vec!["changed_connector".to_string()]);

    assert_eq!(
        bootstrapped_output_endpoints(&outputs, Some(&diff)),
        std::collections::HashSet::from(["changed_view".to_string()])
    );

    // Without a diff nothing is re-emitted, so every endpoint starts caught up.
    assert!(bootstrapped_output_endpoints(&outputs, None).is_empty());
}

/// Every materialized view must land on the same input prefix when a
/// transaction commits.
///
/// Shape of the failure in feldera/cloud#1934: an ad-hoc read of a `group by`
/// view returned the count over the first 839,785 of 1,000,000 ingested
/// records, while the view feeding it returned all 1,000,000, in a pipeline
/// that had committed its transaction and reported completion.  Here
/// `passthrough` stands in for the complete view and `counts` for the short
/// one.
///
/// The ingest deliberately runs many small steps with the connector racing
/// ahead of the circuit, so that the commit boundary falls while records are
/// still queued.
#[engine_test(requires(Storage))]
pub fn transaction_leaves_views_on_the_same_input_prefix(engine: &dyn PipelineTestEngine) {
    // The circuit keeps up with the connector: nothing is queued when the
    // commit starts.
    transaction_view_consistency(engine, 200_000, 5_000, true, 0);
}

/// The shape of the CI failure: the commit lands when nearly everything has
/// been fed into the transaction and only a couple of batches are still
/// queued.  In the failing run the aggregate view was short by 160,215
/// records, two of that pipeline's 80,000-record batches.
#[engine_test(requires(Storage))]
pub fn transaction_committing_on_a_short_tail_leaves_views_on_the_same_input_prefix(
    engine: &dyn PipelineTestEngine,
) {
    transaction_view_consistency(engine, 200_000, 5_000, true, 10_000);
}

/// Same, with the circuit far behind the connector, so that end of input (and
/// therefore the commit) arrives while a large backlog is still queued.  That
/// is the state the CI pipeline was in: at the last progress sample it had
/// received 830,486 records and processed 814,623 of them.
#[engine_test(requires(Storage))]
pub fn transaction_with_a_backlog_leaves_views_on_the_same_input_prefix(
    engine: &dyn PipelineTestEngine,
) {
    transaction_view_consistency(engine, 200_000, 100, true, 0);
}

/// How long to keep repeating a reproduction test, in seconds.
///
/// One pass by default, so the tests' cost is unchanged.  The failure in
/// feldera/cloud#1934 is a rare race that has only ever been seen on arm64, and
/// one pass is one sample; set `FELDERA_REPRO_SECONDS` to spend a CI job
/// hunting it on real arm64 hardware instead.
fn repro_budget() -> Option<Duration> {
    std::env::var("FELDERA_REPRO_SECONDS")
        .ok()
        .and_then(|seconds| seconds.parse::<u64>().ok())
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
}

/// Runs `body` once, or repeatedly until `FELDERA_REPRO_SECONDS` is spent.
fn repeat_for_budget(name: &str, mut body: impl FnMut()) {
    let Some(budget) = repro_budget() else {
        body();
        return;
    };
    let start = Instant::now();
    let mut passes = 0;
    while start.elapsed() < budget {
        body();
        passes += 1;
    }
    info!(
        "{name}: {passes} passes in {:.1}s",
        start.elapsed().as_secs_f64()
    );
}

/// Like [`wait`], but polls every 100us instead of every 10ms.  Used around
/// transaction boundaries, where a 10ms gap lets the circuit drain thousands of
/// records outside any transaction.
fn wait_fast<P>(mut predicate: P, timeout_ms: u64) -> Result<(), ()>
where
    P: FnMut() -> bool,
{
    let start = Instant::now();
    while !predicate() {
        if start.elapsed() >= Duration::from_millis(timeout_ms) {
            return Err(());
        }
        sleep(Duration::from_micros(100));
    }
    Ok(())
}

/// The same invariant across many transactions instead of one.
///
/// The single-transaction tests observe only one or two distinct snapshots per
/// run, because the pipeline goes idle as soon as the ingest is over, so they
/// barely sample the window where the failure would show.  Here each
/// transaction gets input of its own and commits when it has processed part of
/// it: a run produces dozens of commits, which land while a backlog is still
/// queued, which is the state the CI pipeline committed in.
///
/// Two invariants are checked over every snapshot the run produces:
///
/// * `passthrough` and `counts` agree, so no snapshot is internally torn.
/// * neither view ever goes backwards from one snapshot to the next.
#[engine_test(requires(Storage))]
pub fn many_transactions_leave_views_on_the_same_input_prefix(engine: &dyn PipelineTestEngine) {
    repeat_for_budget("many_transactions", || {
        transaction_rounds(engine, 200_000, 4_000, 16, 0)
    });
}

/// Same, with one group per record instead of sixteen, so the aggregate carries
/// a large trace and the circuit merges and spills while the transaction runs.
#[engine_test(requires(Storage))]
pub fn many_transactions_with_a_high_cardinality_aggregate(engine: &dyn PipelineTestEngine) {
    repeat_for_budget("high_cardinality", || {
        transaction_rounds(engine, 200_000, 4_000, 200_000, 0)
    });
}

/// Same, with kilobyte records, so each step carries far more bytes and spends
/// far longer in parse, exchange, and spill.
#[engine_test(requires(Storage))]
pub fn many_transactions_with_large_records(engine: &dyn PipelineTestEngine) {
    repeat_for_budget("large_records", || {
        transaction_rounds(engine, 50_000, 4_000, 16, 1_024)
    });
}

/// Ingests `records` in many transactions and checks every snapshot that the
/// run produces.
///
/// Each transaction commits after it has processed `per_transaction` records.
/// The test appends twice as many to the input file once the transaction is
/// open, so a backlog is queued at the commit.  An engine may put all the input
/// that is queued at a commit into the transaction, and the test thread may ask
/// for the commit late.  Either way a transaction holds no more than the file
/// does, so the number of transactions has a lower bound that does not depend
/// on the speed of the host.
///
/// # Arguments
///
/// * `engine` - The engine that runs the pipeline.
/// * `records` - The number of records to ingest.
/// * `per_transaction` - The records that a transaction processes before it
///   commits.
/// * `keys` - The number of groups of the aggregate view.
/// * `payload_bytes` - The filler in each record.
fn transaction_rounds(
    engine: &dyn PipelineTestEngine,
    records: u64,
    per_transaction: u64,
    keys: i64,
    payload_bytes: usize,
) {
    /// The approximate number of records that one step ingests.
    const BATCH_RECORDS: u64 = 500;

    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();

    let payload = "x".repeat(payload_bytes);

    let mut file = NamedTempFile::new().unwrap();
    let input_path = file.path().to_path_buf();
    let mut append = |ids: std::ops::Range<u64>| {
        let rows: String = ids
            .map(|id| {
                format!(r#"{{"id": {id}, "b": true, "i": {id}, "s": "record-{id}{payload}"}}"#)
                    + "\n"
            })
            .collect();
        file.write_all(rows.as_bytes()).unwrap();
    };

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 8,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "inputs": {
            "test_input1.file": {
                "stream": "test_input1",
                "max_batch_size": BATCH_RECORDS,
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": input_path,
                        "follow": true,
                        // A batch holds at least one read of the file.
                        "buffer_size_bytes": BATCH_RECORDS * (payload_bytes as u64 + 50)
                    }
                },
                "format": {
                    "name": "json",
                    "config": { "array": false, "update_format": "raw" }
                }
            }
        },
    }))
    .unwrap();

    let circuit = TestCircuit::Aggregate {
        relation: relation(),
        n_keys: keys,
    };
    let controller = engine
        .controller(
            &circuit,
            &config,
            Box::new(|e, _| panic!("controller error: {e}")),
        )
        .unwrap();

    let done = AtomicBool::new(false);
    let mut torn: Vec<Sample> = Vec::new();
    let mut regressions: Vec<(Sample, Sample)> = Vec::new();
    let mut rounds = 0u64;
    let mut appended = 0u64;
    let appended_per_transaction = 2 * per_transaction;
    let mut snapshots = 0usize;

    let processed = || {
        controller
            .status()
            .global_metrics
            .num_total_processed_records()
    };

    std::thread::scope(|scope| {
        let samplers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    let mut samples = Vec::new();
                    let mut last = None;
                    while !done.load(Ordering::Acquire) {
                        if let Some(sample) = sample_views(&controller)
                            && Some(sample) != last
                        {
                            samples.push(sample);
                            last = Some(sample);
                        }
                    }
                    samples
                })
            })
            .collect();

        // A failed wait below panics; `thread::scope` then waits for the samplers before it
        // passes the panic on, so the samplers must stop on the way out as well.
        let stop_samplers = StopSampler(&done);

        controller.start();

        while processed() < records {
            controller.start_transaction().unwrap();
            let target = std::cmp::min(processed() + per_transaction, records);
            let end = std::cmp::min(appended + appended_per_transaction, records);
            append(appended..end);
            appended = end;
            wait_fast(|| processed() >= target, default_timeout_ms())
                .expect("timed out waiting for a transaction to ingest its slice");

            controller
                .start_commit_transaction(TransactionToCommit::Open)
                .unwrap();
            wait_fast(
                || controller.inner.get_transaction_state() == TransactionState::None,
                default_timeout_ms(),
            )
            .expect("timed out waiting for a commit to finish");

            rounds += 1;
        }

        // The connector follows the file, so the input has no end to wait for.
        wait(
            || controller.status().num_total_completed_records() == records,
            default_timeout_ms(),
        )
        .expect("timed out waiting for the pipeline to complete");

        drop(stop_samplers);
        // Each sampler's own sequence is ordered in time, so a view going
        // backwards within one sequence is a real regression.  Across
        // samplers the interleaving is arbitrary, so they are checked
        // separately.
        for sampler in samplers {
            let samples = sampler.join().unwrap();
            snapshots += samples.len();
            torn.extend(
                samples
                    .iter()
                    .copied()
                    .filter(|sample| sample.passthrough != sample.counts),
            );
            regressions.extend(
                samples
                    .windows(2)
                    .filter(|pair| {
                        pair[1].passthrough < pair[0].passthrough || pair[1].counts < pair[0].counts
                    })
                    .map(|pair| (pair[0], pair[1])),
            );
        }
    });

    let final_sample = sample_views(&controller).expect("no final snapshot");
    info!("{rounds} transactions, {snapshots} distinct snapshots, final {final_sample:?}");

    assert!(
        torn.is_empty(),
        "views disagree within a single snapshot: {torn:?}"
    );
    assert!(
        regressions.is_empty(),
        "a view went backwards between snapshots: {regressions:?}"
    );
    let min_rounds = records.div_ceil(appended_per_transaction);
    assert!(
        rounds >= min_rounds,
        "expected at least {min_rounds} transactions, got {rounds}"
    );
    assert_eq!(
        final_sample.passthrough, records as i64,
        "passthrough view is short"
    );
    assert_eq!(
        final_sample.counts, records as i64,
        "aggregate view is short"
    );

    controller.stop().unwrap();
}

/// `commit_tail` delays the commit until the connector queue has drained to
/// that many records, so the transaction covers everything except a known
/// tail.  Zero commits as soon as the connector reports end of input.
fn transaction_view_consistency(
    engine: &dyn PipelineTestEngine,
    records: u64,
    max_batch_size: u64,
    storage: bool,
    commit_tail: u64,
) {
    init_test_logger();

    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();

    #[allow(dead_code)]
    const KEYS: i64 = 16;

    // One JSON record per line, written up front, so the connector can fill
    // its queue much faster than the circuit drains it.
    let mut file = NamedTempFile::new().unwrap();
    {
        let mut out = std::io::BufWriter::new(file.as_file_mut());
        for id in 0..records {
            writeln!(
                out,
                r#"{{"id": {id}, "b": true, "i": {id}, "s": "record-{id}"}}"#
            )
            .unwrap();
        }
        out.flush().unwrap();
    }

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 8,
        "storage_config": { "path": storage_dir },
        "storage": storage,
        "inputs": {
            "test_input1.file": {
                "stream": "test_input1",
                "max_batch_size": max_batch_size,
                "transport": {
                    "name": "file_input",
                    "config": { "path": file.path(), "buffer_size_bytes": 1_000_000 }
                },
                "format": {
                    "name": "json",
                    "config": { "array": false, "update_format": "raw" }
                }
            }
        },
    }))
    .unwrap();

    let circuit = TestCircuit::Aggregate {
        relation: relation(),
        n_keys: KEYS,
    };
    let controller = engine
        .controller(
            &circuit,
            &config,
            Box::new(|e, _| panic!("controller error: {e}")),
        )
        .unwrap();

    // Open the transaction before any record can be ingested, so the whole
    // ingest belongs to it.
    controller.start_transaction().unwrap();

    let done = AtomicBool::new(false);
    let mut torn: Vec<Sample> = Vec::new();

    std::thread::scope(|scope| {
        // Sample every view out of one snapshot, over and over, for as long as
        // the pipeline runs.  Each sample is a single SQL statement, so all
        // three counts come from the same snapshot and any disagreement
        // between them is an inconsistency within that snapshot, not a race
        // between two reads.
        let sampler = scope.spawn(|| {
            let mut samples = Vec::new();
            let mut last = None;
            while !done.load(Ordering::Acquire) {
                if let Some(sample) = sample_views(&controller)
                    && Some(sample) != last
                {
                    samples.push(sample);
                    last = Some(sample);
                }
            }
            samples
        });
        // A failed wait below panics; `thread::scope` then waits for the sampler before it
        // passes the panic on, so the sampler must stop on the way out as well.
        let stop_sampler = StopSampler(&done);

        controller.start();

        wait(
            || {
                controller
                    .status()
                    .input_status()
                    .values()
                    .all(|status| status.metrics.end_of_input.load(Ordering::Acquire))
            },
            default_timeout_ms(),
        )
        .expect("timed out waiting for end of input");

        if commit_tail > 0 {
            wait(
                || controller.status().num_buffered_input_records() <= commit_tail,
                default_timeout_ms(),
            )
            .expect("timed out waiting for the queue to drain to the commit tail");
        }

        info!(
            "end of input: {} processed, {} still queued",
            controller
                .status()
                .global_metrics
                .num_total_processed_records(),
            controller.status().num_buffered_input_records()
        );

        controller
            .start_commit_transaction(TransactionToCommit::Open)
            .unwrap();
        wait(|| controller.pipeline_complete(), default_timeout_ms())
            .expect("timed out waiting for the pipeline to complete");

        drop(stop_sampler);
        let samples = sampler.join().unwrap();
        info!("{} distinct snapshots observed", samples.len());
        torn = samples
            .into_iter()
            .filter(|sample| sample.passthrough != sample.counts)
            .collect();
    });

    let final_sample = sample_views(&controller).expect("no final snapshot");
    info!("final snapshot: {final_sample:?}");

    assert!(
        torn.is_empty(),
        "views disagree within a single snapshot: {torn:?}"
    );
    assert_eq!(
        final_sample.passthrough, records as i64,
        "passthrough view is short"
    );
    assert_eq!(
        final_sample.counts, records as i64,
        "aggregate view is short"
    );

    controller.stop().unwrap();
}

/// Sets its flag when it is dropped, also while a panic unwinds, to stop the sampler of
/// [`transaction_view_consistency`] or the samplers of [`transaction_rounds`].
struct StopSampler<'a>(&'a AtomicBool);

impl Drop for StopSampler<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// One ad-hoc snapshot, read through a single query so that every count comes
/// from the same snapshot.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Sample {
    /// `count(*)` over the view that mirrors the input.
    passthrough: i64,
    /// `sum(n)` over the `group by` view, which must equal `passthrough`.
    counts: i64,
}

/// Returns the row counts of the views of [`TestCircuit::Aggregate`] in one ad-hoc snapshot,
/// or `None` if the query fails or returns no row.
fn sample_views(controller: &Controller) -> Option<Sample> {
    let sql = "select \
         (select count(*) from passthrough) as passthrough_rows, \
         (select coalesce(sum(n), 0) from counts) as counted";
    let batches = query(controller, sql).ok()?;
    let batch = batches.iter().find(|batch| batch.num_rows() > 0)?;
    let column = |i: usize| -> i64 {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap_or_else(|| panic!("column {i} is not a BIGINT"))
            .value(0)
    };
    Some(Sample {
        passthrough: column(0),
        counts: column(1),
    })
}

/// Removing the last output endpoint while a step is in flight must not report
/// that step complete.
///
/// The completion frontier is the minimum over the output endpoints, so removing
/// the last one leaves whatever ceiling the computation started from. Starting it
/// from the steps the circuit has initiated hands out the step the circuit is
/// still evaluating: a Postgres CDC connector deferring its acknowledgment until
/// the frontier passes that step then acknowledges rows the circuit does not yet
/// hold, and `/completion_status` reports them complete.
#[test]
fn test_removing_last_output_endpoint_mid_step_keeps_the_frontier() {
    use super::stats::ProcessedRecords;

    let status = test_controller_status("test_remove_last_output_mid_step");
    let output_config = test_output_config();
    let parker = Parker::new();
    let unparker = parker.unparker().clone();

    // A `/egress` stream is the only output endpoint of this pipeline.
    status.add_output(&0, "egress", &output_config, None, true, Arc::default());

    // Step 0: initiated, evaluated, and delivered by the endpoint.
    status
        .global_metrics
        .total_initiated_steps
        .store(1, Ordering::Release);
    status.processed_data(BufferSize {
        records: 10,
        bytes: 0,
    });
    status.set_committed(ProcessedRecords {
        total_processed_input_records: 10,
        total_processed_steps: 1,
    });
    status.enqueue_batch(0, 10);
    status.output_batch(
        0,
        Some(ProcessedRecords {
            total_processed_input_records: 10,
            total_processed_steps: 1,
        }),
        10,
        &unparker,
    );
    assert_eq!(status.global_metrics.total_completed_steps(), 1);

    // Step 1 starts. The circuit is still evaluating it, so it has committed
    // neither the step nor its records.
    status
        .global_metrics
        .total_initiated_steps
        .store(2, Ordering::Release);

    // The client closes the stream in the middle of that step.
    status.remove_output(&0);

    assert_eq!(
        status.global_metrics.total_completed_steps(),
        1,
        "step 1 is still in flight, so the completion frontier must stay at 1"
    );
}

/// Removing the last output endpoint during a transaction must not report the
/// transaction's records complete.
///
/// Records ingested inside a transaction are in the circuit but are not committed
/// until it ends, which is why a step taken during one advances
/// `total_processed_records` and leaves the completion frontier where it was.
/// Removal has to respect the same rule.
#[test]
fn test_removing_last_output_endpoint_mid_transaction_keeps_the_frontier() {
    let status = test_controller_status("test_remove_last_output_mid_transaction");
    let output_config = test_output_config();

    status.add_output(&0, "egress", &output_config, None, true, Arc::default());

    // One step ingests 10 records inside an open transaction: processed by the
    // circuit, not committed, so nothing is published.
    status
        .global_metrics
        .total_initiated_steps
        .store(1, Ordering::Release);
    status.processed_data(BufferSize {
        records: 10,
        bytes: 0,
    });
    status.update_total_completed_records();
    assert_eq!(status.num_total_completed_records(), 0);

    // The client closes the stream while the transaction is still open.
    status.remove_output(&0);

    assert_eq!(
        status.num_total_completed_records(),
        0,
        "the transaction has not committed, so its records are not complete"
    );
}

/// The completion watch must never move backwards.
///
/// A caller publishes its count and then announces it, and the two steps are not one operation,
/// so the caller holding the smaller count can announce last. Watchers act on what they read
/// here rather than on the published counter: the Postgres CDC connector records the count at
/// flush time and acknowledges the write once the watch passes it, so a watch reading below the
/// steps that are really complete acknowledges a write one step early.
#[test]
fn test_completion_watch_never_moves_backwards() {
    let status = test_controller_status("test_completion_watch_monotonic");

    status.publish_completed_steps(7);
    assert_eq!(status.completion_notifier.borrow().total_completed_steps, 7);

    // What the racing caller with the smaller count announces.
    status.publish_completed_steps(5);
    assert_eq!(
        status.completion_notifier.borrow().total_completed_steps,
        7,
        "a smaller count announced last must not lower the watch"
    );
}

/// A caught-up output endpoint must not hold the step frontier at the count it was added at.
///
/// `/egress` adds an endpoint to a running pipeline, and such an endpoint only receives output
/// produced from then on, so it owes nothing for the steps before it. Claiming zero steps for it
/// makes the minimum over the endpoints zero until it delivers its first batch, which leaves the
/// frontier where it was even once every other endpoint has delivered the steps in between.
#[test]
fn test_caught_up_output_endpoint_does_not_hold_back_the_frontier() {
    use super::stats::ProcessedRecords;

    let status = test_controller_status("test_caught_up_output_seeding");
    let output_config = test_output_config();
    let parker = Parker::new();
    let unparker = parker.unparker().clone();

    let step = ProcessedRecords {
        total_processed_input_records: 10,
        total_processed_steps: 1,
    };

    // A configured connector that is slow to deliver.
    status.add_output(&0, "slow", &output_config, None, true, Arc::default());

    // The circuit commits one step, which the slow connector has not delivered.
    status
        .global_metrics
        .total_initiated_steps
        .store(1, Ordering::Release);
    status.processed_data(BufferSize {
        records: 10,
        bytes: 0,
    });
    status.set_committed(step);
    status.enqueue_batch(0, 10);
    status.update_total_completed_records();
    assert_eq!(status.global_metrics.total_completed_steps(), 0);

    // Someone opens an `/egress` stream on the same pipeline.
    status.add_output(&1, "egress", &output_config, None, true, Arc::default());

    // The slow connector delivers the step it owed.
    status.output_batch(0, Some(step), 10, &unparker);

    assert_eq!(
        status.global_metrics.total_completed_steps(),
        1,
        "the step is complete: the endpoint that owed it delivered, and the stream opened later"
    );
}

/// What the circuit has committed is neither what it has processed nor the completion frontier.
///
/// An output connector that owes nothing claims this pair, and so does a connector receiving an
/// initial snapshot mid-transaction. Reading it from `total_processed_records` would claim records
/// an open transaction has not committed; reading it from `total_completed_steps` would claim
/// fewer steps whenever another connector is behind.
#[test]
fn test_committed_is_neither_the_processed_count_nor_the_frontier() {
    use super::stats::ProcessedRecords;

    let status = test_controller_status("test_committed_pair");
    let output_config = test_output_config();

    // One step commits 10 records, and a connector that never delivers holds the frontier at 0.
    status.add_output(&0, "lagging", &output_config, None, true, Arc::default());
    status
        .global_metrics
        .total_initiated_steps
        .store(1, Ordering::Release);
    status.processed_data(BufferSize {
        records: 10,
        bytes: 0,
    });
    status.set_committed(ProcessedRecords {
        total_processed_input_records: 10,
        total_processed_steps: 1,
    });
    status.enqueue_batch(0, 10);
    status.update_total_completed_records();
    assert_eq!(status.global_metrics.total_completed_steps(), 0);

    // A second step ingests 5 more records inside an open transaction: processed by the circuit,
    // not committed, so nothing is published.
    status
        .global_metrics
        .total_initiated_steps
        .store(2, Ordering::Release);
    status.processed_data(BufferSize {
        records: 5,
        bytes: 0,
    });
    assert_eq!(status.num_total_processed_records(), 15);

    let committed = status.committed();
    assert_eq!(
        committed.total_processed_input_records, 10,
        "the transaction's records are processed but not committed"
    );
    assert_eq!(
        committed.total_processed_steps, 1,
        "the lagging connector holds the frontier, not what the circuit committed"
    );
}

/// An input reader asks which step it is feeding while handling a `Queue`
/// command, and the controller answers from the count of steps it has
/// initiated. A connector that defers acknowledgment stamps its writes with
/// that step, so an off-by-one here would acknowledge rows against a
/// checkpoint that predates them.
#[test]
fn the_step_a_reader_feeds_is_one_below_the_count_initiated() {
    use super::current_step_of;

    // `CircuitThread::step` stores the count before it collects input, so
    // while the reader feeds step 0 the count already reads 1.
    assert_eq!(current_step_of(1), Some(0));
    assert_eq!(current_step_of(42), Some(41));
    // No step has started, so there is none to feed. A reader never asks
    // then, and saying `Some(0)` would claim a step that has not begun.
    assert_eq!(current_step_of(0), None);
}

/// The controller keeps the LIR that the engine gives it, and no LIR when the engine keeps none;
/// any other error fails the start.
#[test]
fn an_engine_without_a_lir_leaves_the_controller_without_one() {
    use super::optional_lir;
    use crate::ControllerError;
    use feldera_ir::LirCircuit;

    assert!(matches!(
        optional_lir(Ok(LirCircuit::default())),
        Ok(Ok(lir)) if lir.nodes.is_empty()
    ));
    assert!(matches!(
        optional_lir(Err(ControllerError::NotImplemented("LIR"))),
        Ok(Err("LIR"))
    ));
    assert!(matches!(
        optional_lir(Err(ControllerError::EnterpriseFeature("LIR"))),
        Err(ControllerError::EnterpriseFeature("LIR"))
    ));
}

/// The step a reader feeds comes from the steps the controller has started,
/// never from the steps its output connectors have finished. The two agree
/// while every output keeps up, which is why reading the wrong one hid for so
/// long, and they part as soon as one falls behind. A connector that defers
/// acknowledgment stamps its writes with this step, so reading the lagging
/// count acknowledges rows against a checkpoint that predates them (#7122).
///
/// Reading `total_completed_steps` here instead of `total_initiated_steps`
/// makes this test fail, which the arithmetic test above cannot do.
#[engine_test]
pub fn a_reader_is_told_the_step_being_fed_not_the_one_the_outputs_finished(
    engine: &dyn PipelineTestEngine,
) {
    init_test_logger();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "current_step_test",
        "workers": 1,
        "inputs": {},
        "outputs": {},
    }))
    .unwrap();
    let controller = engine
        .controller(
            &identity(&[None]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();

    // An output connector two steps behind the circuit, which is what a slow
    // sink looks like to the counters.
    let metrics = &controller.inner.status.global_metrics;
    metrics.total_initiated_steps.store(7, Ordering::Release);
    metrics.total_completed_steps.store(5, Ordering::Release);

    let probe = super::InputProbe {
        endpoint_id: 0,
        endpoint_name: "test_input".to_string(),
        controller: controller.inner.clone(),
        max_batch_size: 1024,
        transaction_in_progress: AtomicBool::new(false),
        sync: None,
        input_handle: endpoint_handle(&controller, "test_input"),
    };

    assert_eq!(
        probe.current_step(),
        Some(6),
        "the controller started seven steps, so it is feeding the seventh"
    );
    assert_ne!(
        probe.current_step(),
        Some(metrics.total_completed_steps.load(Ordering::Acquire)),
        "the outputs have finished fewer steps than the circuit has started, \
         and an answer stamped with their count would go out too early"
    );

    controller.stop().unwrap();
}

/// Returns the handle through which the input endpoint `endpoint_name` of `controller`
/// feeds the table `test_input1`.
fn endpoint_handle(controller: &Controller, endpoint_name: &str) -> Box<dyn DeCollectionHandle> {
    controller
        .inner
        .catalog
        .input_collection_handle(&SqlIdentifier::from("test_input1"))
        .expect("the circuit has the table test_input1")
        .handle
        .connector_handle(endpoint_name)
}

/// Returns a controller for `config` and a probe for input connector
/// `test_input` with endpoint id 0, which has a status entry but no reader.
fn controller_with_probe(
    engine: &dyn PipelineTestEngine,
    config: serde_json::Value,
) -> (Controller, super::InputProbe) {
    init_test_logger();
    let controller = engine
        .controller(
            &identity(&[None]),
            &serde_json::from_value(config).unwrap(),
            Box::new(|_e, _| ()),
        )
        .unwrap();
    let input_config = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {"name": "datagen", "config": {}},
    }))
    .unwrap();
    controller.inner.status.inputs.write().insert(
        0,
        super::stats::InputEndpointStatus::new(
            "test_input",
            input_config,
            None,
            None,
            None,
            Arc::default(),
        ),
    );
    let probe = super::InputProbe {
        endpoint_id: 0,
        endpoint_name: "test_input".to_string(),
        controller: controller.inner.clone(),
        max_batch_size: 1024,
        transaction_in_progress: AtomicBool::new(false),
        sync: None,
        input_handle: endpoint_handle(&controller, "test_input"),
    };
    (controller, probe)
}

/// A reader that records the input floors that the controller sets.
struct FloorRecorder(std::sync::Mutex<Vec<feldera_types::coordination::InputFloor>>);

impl feldera_adapterlib::transport::InputReader for FloorRecorder {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
    fn request(&self, _command: feldera_adapterlib::transport::InputReaderCommand) {}
    fn is_closed(&self) -> bool {
        false
    }
    fn set_input_floor(&self, floor: feldera_types::coordination::InputFloor) {
        self.0.lock().unwrap().push(floor);
    }
}

/// A connector that synchronizes its input alone uses its own floor at once.
/// One that the coordinator synchronizes publishes its floor for the
/// coordinator, and its reader gets the coordinator's floor from the step
/// request.
#[engine_test]
pub fn input_floors_flow_through_the_coordinator(engine: &dyn PipelineTestEngine) {
    use feldera_adapterlib::transport::InputConsumer;
    use feldera_types::coordination::{InputFloor, OrderKey, StepRequest};
    use std::collections::BTreeMap;

    let (controller, mut probe) = controller_with_probe(
        engine,
        json!({
            "name": "test",
            "workers": 1,
            "inputs": {},
            "outputs": {},
            "multihost": {"hosts": 1},
        }),
    );
    let reader = Arc::new(FloorRecorder(std::sync::Mutex::new(Vec::new())));
    controller
        .inner
        .status
        .inputs
        .write()
        .get_mut(&0)
        .unwrap()
        .reader = Some(reader.clone());
    let key = |k| InputFloor::Key(OrderKey::U64(k));
    let mut watcher = controller.input_floors_watcher();

    // A host that decides alone flushes in the order that it admits, so it
    // uses the floor of the records that it has not admitted.
    probe.sync = Some(super::FloorSync::Local);
    assert_eq!(probe.report_input_floor(key(3), key(5)), Some(key(5)));
    assert!(!watcher.has_changed().unwrap());

    // A host that the coordinator synchronizes publishes the floor of the
    // records that it has not flushed.
    probe.sync = Some(super::FloorSync::Coordinated);
    assert_eq!(probe.report_input_floor(key(7), key(9)), None);
    assert!(watcher.has_changed().unwrap());
    assert_eq!(
        watcher.borrow_and_update().floors,
        BTreeMap::from([("test_input".to_string(), key(7))])
    );
    // The same floor again is not an update, and neither is a lower one that
    // arrives late.
    assert_eq!(probe.report_input_floor(key(7), key(9)), None);
    assert_eq!(probe.report_input_floor(key(6), key(9)), None);
    assert!(!watcher.has_changed().unwrap());
    assert_eq!(probe.report_input_floor(key(8), key(9)), None);
    assert_eq!(
        watcher.borrow_and_update().floors,
        BTreeMap::from([("test_input".to_string(), key(8))])
    );

    // The reader gets its own connector's floor, and only that.
    controller.set_coordination_request(StepRequest::new_idle(0).with_input_floors(
        BTreeMap::from([
            ("test_input".to_string(), key(6)),
            ("other".to_string(), key(9)),
        ]),
    ));
    assert_eq!(*reader.0.lock().unwrap(), [key(6)]);
    controller.stop().unwrap();
}

/// The records that a synchronized connector holds back count toward its
/// queue limits, so that a host that reads ahead of the others pauses, but
/// not toward the records buffered for a step, which could not take them.
#[engine_test]
pub fn held_records_fill_the_queue(engine: &dyn PipelineTestEngine) {
    use feldera_adapterlib::format::BufferSize;
    use feldera_adapterlib::transport::InputConsumer;

    let (controller, probe) = controller_with_probe(
        engine,
        json!({"name": "test", "workers": 1, "inputs": {}, "outputs": {}}),
    );
    let status = || controller.status().input_status();
    let max_queued = status().get(&0).unwrap().max_queued();
    assert!(!status().get(&0).unwrap().is_full());
    probe.set_held(max_queued);
    assert!(status().get(&0).unwrap().is_full());
    assert_eq!(controller.status().num_buffered_input_records(), 0);
    probe.set_held(BufferSize::empty());
    assert!(!status().get(&0).unwrap().is_full());
    controller.stop().unwrap();
}

/// A reader whose input is a synchronized [InputQueue], as a connector that
/// reads ranges of keys has.  It records the commands that change whether it
/// runs, and flushes its queue when the circuit asks for input.
struct SynchronizedReader {
    queue: Arc<feldera_adapterlib::transport::InputQueue>,
    commands: std::sync::Mutex<Vec<&'static str>>,
}

impl feldera_adapterlib::transport::InputReader for SynchronizedReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
    fn request(&self, command: feldera_adapterlib::transport::InputReaderCommand) {
        use feldera_adapterlib::transport::InputReaderCommand;
        match command {
            InputReaderCommand::Extend => self.commands.lock().unwrap().push("extend"),
            InputReaderCommand::Pause => self.commands.lock().unwrap().push("pause"),
            InputReaderCommand::Queue { .. } => {
                let (amt, _, _) = self.queue.flush_with_aux();
                self.queue.consumer.extended(amt, None, Vec::new());
            }
            _ => (),
        }
    }
    fn is_closed(&self) -> bool {
        false
    }
    fn set_input_floor(&self, floor: feldera_types::coordination::InputFloor) {
        self.queue.set_input_floor(floor);
    }
}

/// Records that only count, for a [SynchronizedReader].
struct CountedRecords(usize);

impl feldera_adapterlib::format::InputBuffer for CountedRecords {
    fn flush(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn len(&self) -> feldera_adapterlib::format::BufferSize {
        feldera_adapterlib::format::BufferSize {
            records: self.0,
            bytes: self.0,
        }
    }
    fn hash(&self, _hasher: &mut dyn std::hash::Hasher) {}
    fn take_some(&mut self, _n: usize) -> Option<Box<dyn feldera_adapterlib::format::InputBuffer>> {
        unreachable!()
    }
}

/// A synchronized reader that the floor holds back pauses once the records
/// that it holds reach its queue limits, without taking a step for them.
/// When the coordinator's floor admits them, the circuit takes them in its
/// steps, and the reader resumes.
#[engine_test]
pub fn a_synchronized_reader_pauses_on_held_records_and_resumes(engine: &dyn PipelineTestEngine) {
    use feldera_adapterlib::transport::{InputQueue, InputQueueEntry};
    use feldera_types::coordination::{InputFloor, OrderKey};

    let (controller, mut probe) = controller_with_probe(
        engine,
        json!({"name": "test", "workers": 1, "inputs": {}, "outputs": {}}),
    );
    // Replace the probe's endpoint with one whose queue holds 10 records.
    let input_config = serde_json::from_value(json!({
        "stream": "test_input1",
        "transport": {"name": "datagen", "config": {}},
        "max_queued_records": 10,
    }))
    .unwrap();
    controller.inner.status.inputs.write().insert(
        0,
        super::stats::InputEndpointStatus::new(
            "test_input",
            input_config,
            None,
            None,
            None,
            Arc::default(),
        ),
    );
    probe.sync = Some(super::FloorSync::Coordinated);
    let queue = Arc::new(InputQueue::new(Box::new(probe)).synchronized());
    let reader = Arc::new(SynchronizedReader {
        queue: queue.clone(),
        commands: std::sync::Mutex::new(Vec::new()),
    });
    controller
        .inner
        .status
        .inputs
        .write()
        .get_mut(&0)
        .unwrap()
        .reader = Some(reader.clone());
    controller.start();
    let commands = || reader.commands.lock().unwrap().clone();
    wait(|| commands() == ["extend"], 10_000).expect("the reader should start");

    // A range of 20 records that starts at key 0, which the floor does not
    // admit yet.
    queue.set_push_lower(Some(OrderKey::U64(0)));
    for _ in 0..20 {
        queue.push_entry(
            InputQueueEntry::new_with_aux(Timestamp::now(), ())
                .with_buffer(Some(Box::new(CountedRecords(1)))),
            Vec::new(),
        );
    }
    queue.set_push_lower(None);
    wait(|| commands() == ["extend", "pause"], 10_000)
        .expect("held records should pause the reader");
    assert_eq!(controller.status().num_buffered_input_records(), 0);
    assert_eq!(controller.status().num_total_processed_records(), 0);

    // The coordinator's floor admits the range, the circuit takes it, and the
    // reader resumes.
    reader.set_input_floor(InputFloor::Key(OrderKey::U64(0)));
    wait(
        || controller.status().num_total_processed_records() == 20,
        10_000,
    )
    .expect("the circuit should take the admitted records");
    wait(|| commands() == ["extend", "pause", "extend"], 10_000)
        .expect("the reader should resume once its records flush");
    controller.stop().unwrap();
}

/// True if `controller`'s open transaction waits for a connector to commit.
fn waits_for_connector(controller: &Controller) -> bool {
    let transaction_info = controller.inner.transaction_info.lock().unwrap();
    transaction_info
        .initiators
        .is_ongoing(transaction_info.is_multihost)
}

/// A connector that fails, or is disconnected, in the middle of a
/// transaction can never commit it, so its part ends.  Otherwise the
/// transaction would stay open forever.  A connector that recovers from an
/// error keeps its part.
#[engine_test]
pub fn stopped_connector_ends_its_transaction(engine: &dyn PipelineTestEngine) {
    let config = json!({"name": "test", "workers": 1, "inputs": {}, "outputs": {}});
    for stop in ["nonfatal", "fatal", "disconnect"] {
        let (controller, probe) = controller_with_probe(engine, config.clone());
        probe.start_transaction(Some("t"));
        assert!(waits_for_connector(&controller));
        match stop {
            "nonfatal" => probe.error(false, anyhow!("retrying"), None),
            "fatal" => probe.error(true, anyhow!("failed"), None),
            _ => controller.disconnect_input(&0),
        }
        assert_eq!(
            waits_for_connector(&controller),
            stop == "nonfatal",
            "{stop}"
        );
        controller.stop().unwrap();
    }
}

/// In a multihost pipeline, a host whose part of a transaction that needs
/// every host fails reports the connector as done, so that the coordinator
/// does not wait for it forever.
#[engine_test]
pub fn stopped_connector_finishes_all_hosts_transaction(engine: &dyn PipelineTestEngine) {
    let (controller, probe) = controller_with_probe(
        engine,
        json!({
            "name": "test",
            "workers": 1,
            "inputs": {},
            "outputs": {},
            "multihost": {"hosts": 1},
        }),
    );
    probe.start_transaction_on_all_hosts(Some("snapshot-0"));
    let all_hosts_done = || {
        controller
            .inner
            .transaction_info
            .lock()
            .unwrap()
            .sender
            .borrow()
            .all_hosts_done
            .clone()
    };
    assert!(all_hosts_done().is_empty());
    probe.error(true, anyhow!("failed"), None);
    assert_eq!(
        all_hosts_done(),
        std::collections::HashMap::from([("test_input".to_string(), None)])
    );
    controller.stop().unwrap();
}

/// The controller reports a paused input connector that the open transaction
/// waits for, because the transaction cannot commit until it is started.
#[engine_test]
pub fn paused_connector_holds_transaction(engine: &dyn PipelineTestEngine) {
    let (controller, probe) = controller_with_probe(
        engine,
        json!({
            "name": "test",
            "workers": 1,
            "inputs": {},
            "outputs": {},
        }),
    );
    let paused = || controller.inner.paused_transaction_connectors();
    let test_input = std::collections::BTreeSet::from(["test_input".to_string()]);

    // A paused connector outside a transaction holds nothing.
    controller.inner.status.pause_input_endpoint(&0);
    assert!(paused().is_empty());

    // A connector in the transaction holds it only while it is paused.
    probe.start_transaction(Some("t"));
    assert_eq!(paused(), test_input);
    controller.inner.status.start_input_endpoint(&0);
    assert!(paused().is_empty());
    controller.inner.status.pause_input_endpoint(&0);
    assert_eq!(paused(), test_input);

    // Once it commits its part, it holds the transaction no longer.
    probe.commit_transaction();
    assert!(paused().is_empty());
    controller.stop().unwrap();
}

/// Takes a checkpoint and returns its UUID.
fn take_checkpoint(controller: &Controller) -> Uuid {
    let (sender, receiver) = oneshot::channel();
    controller.start_checkpoint(Box::new(move |result| sender.send(result).unwrap()));
    receiver
        .blocking_recv()
        .unwrap()
        .unwrap()
        .circuit
        .unwrap()
        .uuid
}

/// Storage-backed configuration for the checkpoint retention tests.
fn retention_config(storage_dir: &Path, multihost: bool) -> PipelineConfig {
    let mut config = json!({
        "name": "test",
        "workers": 2,
        "storage_config": { "path": storage_dir },
        "storage": true,
        "clock_resolution_usecs": null,
    });
    if multihost {
        config["multihost"] = json!({ "hosts": 1 });
    }
    serde_json::from_value(config).unwrap()
}

/// A single-host pipeline keeps only its newest checkpoint.
#[engine_test(requires(Storage, Checkpoints))]
pub fn single_host_keeps_one_checkpoint(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let config = retention_config(tempdir.path(), false);
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    for _ in 0..3 {
        let uuid = take_checkpoint(&controller);
        assert_eq!(published_checkpoints(engine, &config), vec![uuid]);
    }
    controller.stop().unwrap();
}

/// A single-host pipeline has no output assignment, so its checkpoint records none, and its
/// `state.json` has no `output_assignment` key.
#[engine_test(requires(Storage, Checkpoints))]
pub fn single_host_checkpoint_records_no_output_assignment(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let config = retention_config(tempdir.path(), false);
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();
    let uuid = take_checkpoint(&controller);
    controller.stop().unwrap();

    let state = tempdir.path().join(uuid.to_string()).join("state.json");
    let record: serde_json::Value = serde_json::from_slice(&std::fs::read(state).unwrap()).unwrap();
    assert!(record.get("output_assignment").is_none(), "{record}");
}

/// A host of a multihost pipeline keeps its two newest checkpoints, until the
/// coordinator says that every host has the newest one.
#[engine_test(requires(Storage, Checkpoints))]
pub fn multihost_keeps_two_checkpoints_until_complete(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let config = retention_config(tempdir.path(), true);
    let controller = engine
        .controller(
            &identity(&[Some("output")]),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        )
        .unwrap();
    controller.start();

    let first = take_checkpoint(&controller);
    let second = take_checkpoint(&controller);
    let third = take_checkpoint(&controller);
    assert_eq!(published_checkpoints(engine, &config), vec![second, third]);

    // A checkpoint that this host no longer has changes nothing.
    controller.checkpoint_complete(first);
    sleep(Duration::from_millis(500));
    assert_eq!(published_checkpoints(engine, &config), vec![second, third]);

    // The coordinator says that every host has `third`.
    controller.checkpoint_complete(third);
    wait(
        || published_checkpoints(engine, &config) == vec![third],
        default_timeout_ms(),
    )
    .expect("the host kept its older checkpoint");
    controller.stop().unwrap();
}

/// An exactly-once sink must not use the output buffer (issue #8145), and
/// other sinks keep their output buffer configuration.
#[test]
fn exactly_once_sink_ignores_output_buffer() {
    use super::exactly_once_output_buffer_config;
    use feldera_types::config::OutputBufferConfig;

    let buffered: OutputBufferConfig = serde_json::from_value(serde_json::json!({
        "enable_output_buffer": true,
        "max_output_buffer_time_millis": 10_000,
        "max_output_buffer_size_records": 100,
    }))
    .unwrap();

    let exactly_once = exactly_once_output_buffer_config("sink", &buffered, true);
    assert!(!exactly_once.enable_output_buffer);
    assert_eq!(
        exactly_once.max_output_buffer_size_records,
        buffered.max_output_buffer_size_records
    );

    assert_eq!(
        exactly_once_output_buffer_config("sink", &buffered, false),
        buffered
    );
}

/// An exactly-once Kafka sink with a JSON `index` writes no tombstones by
/// default, and refuses `"tombstones_on_delete": true`.  Other sinks keep
/// their format configuration.
#[test]
fn exactly_once_kafka_sink_writes_no_tombstones() {
    use super::exactly_once_tombstones;
    use feldera_types::config::ConnectorConfig;

    let connector = |transport: &str, index: bool, format_config: serde_json::Value| {
        let mut config = json!({
            "transport": {"name": transport, "config": {"topic": "t", "path": "f"}},
            "format": {"name": "json", "config": format_config},
        });
        if index {
            config["index"] = json!("idx");
        }
        serde_json::from_value::<ConnectorConfig>(config).unwrap()
    };
    let tombstones = |config: &ConnectorConfig| {
        config.format.as_ref().unwrap().config["tombstones_on_delete"].clone()
    };
    let debezium = json!({"update_format": "debezium"});

    // The default becomes `false`, with or without a format configuration.
    for format_config in [debezium.clone(), serde_json::Value::Null] {
        let mut config = connector("kafka_output", true, format_config);
        exactly_once_tombstones("sink", &mut config, true).unwrap();
        assert_eq!(tombstones(&config), json!(false));
    }

    // An explicit `false` stays, and an explicit `true` is an error.
    let mut config = connector(
        "kafka_output",
        true,
        json!({"update_format": "debezium", "tombstones_on_delete": false}),
    );
    exactly_once_tombstones("sink", &mut config, true).unwrap();
    assert_eq!(tombstones(&config), json!(false));
    let mut config = connector(
        "kafka_output",
        true,
        json!({"update_format": "debezium", "tombstones_on_delete": true}),
    );
    let error = exactly_once_tombstones("sink", &mut config, true).unwrap_err();
    assert!(
        error.to_string().contains("cannot write tombstones"),
        "unexpected error: {error}"
    );

    // Without exactly-once, without an index, or with another transport, the
    // configuration does not change.
    for (transport, index, exactly_once) in [
        ("kafka_output", true, false),
        ("kafka_output", false, true),
        ("file_output", true, true),
    ] {
        let mut config = connector(transport, index, debezium.clone());
        exactly_once_tombstones("sink", &mut config, exactly_once).unwrap();
        assert_eq!(tombstones(&config), serde_json::Value::Null);
    }
}

/// Under `exactly_once`, the controller ignores `enable_output_buffer` on a
/// fault-tolerant sink (here `null_output`) but keeps it on a sink that is not
/// fault tolerant (`file_output`).  The limits are too large to flush, so a
/// buffered connector holds every record.
#[engine_test(requires(Storage, FaultTolerance))]
pub fn exactly_once_controller_ignores_output_buffer(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let tempdir = TempDir::new().unwrap();
    let storage_dir = tempdir.path().join("storage");
    create_dir(&storage_dir).unwrap();
    let input_path = tempdir.path().join("input.csv");
    let output_path = tempdir.path().join("output.csv");
    File::create_new(&input_path).unwrap();

    let mut config =
        output_pause_config(&input_path, &output_path, &output_path, &storage_dir, false);
    assert_eq!(
        config.global.fault_tolerance.model,
        Some(FtModel::ExactlyOnce)
    );
    for (name, transport) in [
        ("test_output1", json!({ "name": "null_output" })),
        (
            "test_output2",
            json!({ "name": "file_output", "config": { "path": output_path.display().to_string() } }),
        ),
    ] {
        let ep = config.outputs.get_mut(name).unwrap();
        ep.connector_config.transport = serde_json::from_value(transport).unwrap();
        ep.connector_config.output_buffer_config = serde_json::from_value(json!({
            "enable_output_buffer": true,
            "max_output_buffer_time_millis": 3_600_000,
            "max_output_buffer_size_records": 1_000_000,
        }))
        .unwrap();
    }

    append_input(&input_path, 0..100);
    let controller = start_output_pause_controller(engine, &config);
    wait(
        || {
            output_endpoint_metrics(&controller, "test_output1").transmitted_records == 100
                && output_endpoint_metrics(&controller, "test_output2").buffered_records == 100
        },
        10_000,
    )
    .unwrap();
    assert_eq!(
        output_endpoint_metrics(&controller, "test_output1").buffered_records,
        0
    );
    assert_eq!(
        output_endpoint_metrics(&controller, "test_output2").transmitted_records,
        0
    );
    controller.stop().unwrap();
}

// Tests for the output source of the queue that the circuit thread fills.
#[cfg(test)]
mod queued_output_tests {
    use super::super::stats::ProcessedRecords;
    use super::super::{BatchQueue, BatchQueueEntry, EndpointId, QueuedOutput};
    use super::*;
    use crate::ControllerStatus;
    use crate::catalog::{SerBatch, SerBatchReader, SerCursor, SerKeyRange, SerTrace};
    use anyhow::Result as AnyResult;
    use crossbeam::queue::SegQueue;
    use feldera_types::config::OutputBufferConfig;
    use std::any::Any;
    use uuid::Uuid;

    /// The endpoint that the source under test serves.
    const ENDPOINT: EndpointId = 0;

    /// A batch of this many rows.  The source counts and moves batches, and
    /// never reads their rows.
    struct Rows(usize);

    impl SerBatchReader for Rows {
        fn key_count(&self) -> usize {
            self.0
        }

        fn len(&self) -> usize {
            self.0
        }

        fn cursor<'a>(
            &'a self,
            _record_format: RecordFormat,
        ) -> Result<Box<dyn SerCursor + Send + 'a>, ControllerError> {
            unimplemented!("the source reads no rows")
        }

        fn batches(&self) -> Vec<Arc<dyn SerBatch>> {
            vec![Arc::new(Rows(self.0))]
        }

        fn snapshot(&self) -> Arc<dyn SerBatchReader> {
            Arc::new(Rows(self.0))
        }

        fn split(
            self: Arc<Self>,
            _num_ranges: usize,
            _record_format: RecordFormat,
        ) -> AnyResult<Vec<Box<dyn SerKeyRange>>> {
            unimplemented!("the source reads no rows")
        }
    }

    impl SerBatch for Rows {
        fn as_any(self: Arc<Self>) -> Arc<dyn Any + Sync + Send> {
            self
        }

        fn merge(self: Arc<Self>, other: Vec<Arc<dyn SerBatch>>) -> Arc<dyn SerBatch> {
            Arc::new(Rows(
                self.0 + other.iter().map(|batch| batch.len()).sum::<usize>(),
            ))
        }

        fn concat(self: Arc<Self>, other: Vec<Arc<dyn SerBatch>>) -> Arc<dyn SerBatchReader> {
            Arc::new(Rows(
                self.0 + other.iter().map(|batch| batch.len()).sum::<usize>(),
            ))
        }

        fn as_batch_reader(&self) -> &dyn SerBatchReader {
            self
        }

        fn arc_as_batch_reader(self: Arc<Self>) -> Arc<dyn SerBatchReader> {
            self
        }

        fn into_trace(self: Arc<Self>) -> Box<dyn SerTrace> {
            Box::new(Rows(self.0))
        }
    }

    impl SerTrace for Rows {
        fn insert(&mut self, batch: Arc<dyn SerBatch>) {
            self.0 += batch.len();
        }

        fn insert_without_blocking(&mut self, batch: Arc<dyn SerBatch>) -> bool {
            self.0 += batch.len();
            true
        }

        fn backpressure_wait(&self) {}

        fn as_batch_reader(&self) -> &dyn SerBatchReader {
            self
        }
    }

    /// The progress of a pipeline that has processed `records` records in as
    /// many steps.
    fn progress(records: u64) -> ProcessedRecords {
        ProcessedRecords {
            total_processed_input_records: records,
            total_processed_steps: records,
        }
    }

    /// The settings of an output buffer that is on, with these limits.
    fn buffer(max_records: usize, max_time: Option<Duration>) -> OutputBufferConfig {
        let mut config = json!({
            "enable_output_buffer": true,
            "max_output_buffer_size_records": max_records,
        });
        if let Some(max_time) = max_time {
            config["max_output_buffer_time_millis"] = json!(max_time.as_millis() as u64);
        }
        serde_json::from_value(config).unwrap()
    }

    /// A source, the queue that feeds it, and the statistics of its endpoint.
    struct Fixture {
        /// The source under test.
        source: QueuedOutput,

        /// The queue that the source reads.
        queue: Arc<BatchQueue>,

        /// Holds the statistics of the endpoint.
        status: Arc<ControllerStatus>,

        /// Stands in for the circuit thread, which the source wakes.
        circuit_thread: Parker,
    }

    impl Fixture {
        /// A source whose output buffer follows `config`.
        fn new(config: OutputBufferConfig) -> Self {
            let pipeline_config = serde_json::from_value(json!({
                "name": "test",
                "workers": 1,
            }))
            .unwrap();
            let status = Arc::new(ControllerStatus::new(pipeline_config, 0, None, Uuid::nil()));
            let endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
                "stream": "test_output",
                "transport": {
                    "name": "file_output",
                    "config": { "path": "/dev/null" }
                },
                "format": { "name": "csv" },
            }))
            .unwrap();
            status.add_output(
                &ENDPOINT,
                "test_endpoint",
                &endpoint_config,
                None,
                true,
                Arc::default(),
            );

            let queue: Arc<BatchQueue> = Arc::new(SegQueue::new());
            let circuit_thread = Parker::new();
            let source = QueuedOutput::new(
                ENDPOINT,
                "test_endpoint",
                config,
                queue.clone(),
                status.clone(),
                circuit_thread.unparker().clone(),
            );
            Self {
                source,
                queue,
                status,
                circuit_thread,
            }
        }

        /// Queues an entry of `rows` rows, as the circuit thread does:
        /// `None` is an entry with no batch.  `processed` is the progress of
        /// the pipeline at the entry, or `None` for a step of an open
        /// transaction.
        fn queue(
            &self,
            batch_type: OutputBatchType,
            transaction: u64,
            rows: Option<usize>,
            processed: Option<u64>,
        ) {
            self.status.enqueue_batch(ENDPOINT, rows.unwrap_or(0));
            self.queue.push(BatchQueueEntry {
                step: transaction,
                transaction,
                batch_type,
                data: rows.map(|rows| Arc::new(Rows(rows)) as Arc<dyn SerBatchReader>),
                processed_records: processed.map(progress),
                replayed: false,
            });
        }

        /// The batch that the source has for the endpoint now.
        fn batch(&mut self) -> OutputBatch {
            match self.source.next() {
                NextOutput::Batch(batch) => batch,
                NextOutput::Again => panic!("the source has no batch and asks for another call"),
                NextOutput::Wait(time) => panic!("the source has no batch and waits {time:?}"),
            }
        }

        /// Whether the source has no batch now and asks for another call at
        /// once.
        fn again(&mut self) -> bool {
            matches!(self.source.next(), NextOutput::Again)
        }

        /// The records that the endpoint's queue, its buffer, and its
        /// progress count, in this order.
        fn counts(&self) -> (u64, u64, u64) {
            let outputs = self.status.output_status();
            let metrics = &outputs.get(&ENDPOINT).unwrap().metrics;
            (
                metrics.queued_records.load(Ordering::Acquire),
                metrics.buffered_records.load(Ordering::Acquire),
                metrics
                    .total_processed_input_records
                    .load(Ordering::Acquire),
            )
        }

        /// Waits up to `limit` for a wakeup of the circuit thread, and
        /// returns whether one came.  A test that expects a wakeup gives a
        /// long limit, and a test that expects none a short one, so that a
        /// slow host fails neither.
        fn circuit_thread_woken_within(&self, limit: Duration) -> bool {
            let start = Instant::now();
            self.circuit_thread.park_timeout(limit);
            start.elapsed() < limit
        }
    }

    /// The rows of the batch that `batch` sends, if it sends one.
    fn rows_of(batch: &OutputBatch) -> Option<usize> {
        batch.data.as_ref().map(|data| data.len())
    }

    /// The records that the pipeline had processed at `batch`, if it says.
    fn progress_of(batch: &OutputBatch) -> Option<u64> {
        batch
            .processed_records
            .map(|processed| processed.total_processed_input_records)
    }

    /// With the buffer off, an entry goes to the endpoint as the circuit
    /// thread queued it, and leaves the queue's count once it is sent.
    #[test]
    fn an_entry_goes_to_the_endpoint_as_it_was_queued() {
        let mut fixture = Fixture::new(OutputBufferConfig::default());
        fixture.queue(OutputBatchType::Delta, 7, Some(3), Some(10));

        let batch = fixture.batch();
        assert_eq!(rows_of(&batch), Some(3));
        assert_eq!(batch.batch_type, OutputBatchType::Delta);
        assert_eq!(batch.transaction, 7);
        assert_eq!(progress_of(&batch), Some(10));
        assert_eq!(
            fixture.counts(),
            (3, 0, 0),
            "the entry is sent, not yet delivered"
        );

        fixture.source.delivered();
        assert_eq!(fixture.counts(), (0, 0, 10));
    }

    /// An entry with no rows sends no batch, and the endpoint's progress
    /// still moves.
    #[test]
    fn an_entry_with_no_rows_sends_no_batch() {
        for rows in [None, Some(0)] {
            let mut fixture = Fixture::new(OutputBufferConfig::default());
            fixture.queue(OutputBatchType::Delta, 7, rows, Some(10));

            let batch = fixture.batch();
            assert_eq!(rows_of(&batch), None, "an entry of {rows:?} rows");
            fixture.source.delivered();
            assert_eq!(fixture.counts(), (0, 0, 10), "an entry of {rows:?} rows");
        }
    }

    /// A step of an open transaction carries no progress, so the endpoint's
    /// progress stays where it was.
    #[test]
    fn a_step_of_an_open_transaction_leaves_the_progress() {
        let mut fixture = Fixture::new(OutputBufferConfig::default());
        fixture.queue(OutputBatchType::Delta, 7, Some(3), None);

        let batch = fixture.batch();
        assert_eq!(rows_of(&batch), Some(3));
        assert_eq!(progress_of(&batch), None);
        fixture.source.delivered();
        assert_eq!(fixture.counts(), (0, 0, 0));
    }

    /// A source with nothing queued and nothing buffered waits for a wakeup.
    #[test]
    fn an_idle_source_waits_for_a_wakeup() {
        for config in [OutputBufferConfig::default(), buffer(5, None)] {
            let mut fixture = Fixture::new(config);
            assert!(matches!(fixture.source.next(), NextOutput::Wait(None)));
        }
    }

    /// The buffer folds the queued changes and holds them back until it
    /// reaches its size.  The endpoint then gets them as one batch, with the
    /// transaction and the progress of the last entry.
    #[test]
    fn the_buffer_holds_changes_until_it_reaches_its_size() {
        let mut fixture = Fixture::new(buffer(5, None));
        fixture.queue(OutputBatchType::Delta, 7, Some(2), Some(10));
        fixture.queue(OutputBatchType::Delta, 8, Some(2), Some(20));

        assert!(fixture.again());
        assert_eq!(fixture.counts(), (2, 2, 0));
        assert!(fixture.again());
        assert_eq!(fixture.counts(), (0, 4, 0));
        assert!(
            matches!(fixture.source.next(), NextOutput::Wait(Some(_))),
            "a buffer below its size is not due"
        );

        fixture.queue(OutputBatchType::Delta, 9, Some(1), Some(30));
        assert!(fixture.again());
        let batch = fixture.batch();
        assert_eq!(rows_of(&batch), Some(5));
        assert_eq!(batch.batch_type, OutputBatchType::Delta);
        assert_eq!(batch.transaction, 9);
        assert_eq!(progress_of(&batch), Some(30));
        assert_eq!(
            fixture.counts(),
            (0, 5, 0),
            "the buffer is sent, not yet delivered"
        );
        assert!(
            fixture.circuit_thread_woken_within(Duration::from_secs(60)),
            "an entry that leaves a queue with room wakes the circuit thread"
        );

        fixture.source.delivered();
        assert_eq!(fixture.counts(), (0, 0, 30));
        assert!(
            fixture.circuit_thread_woken_within(Duration::from_secs(60)),
            "the circuit thread may wait for the buffer to empty"
        );
        assert!(matches!(fixture.source.next(), NextOutput::Wait(None)));
    }

    /// The buffer keeps the progress of the last committed step that it
    /// took: a later step of an open transaction does not move it.
    #[test]
    fn the_buffer_reports_the_progress_of_the_last_committed_step() {
        let mut fixture = Fixture::new(buffer(4, None));
        fixture.queue(OutputBatchType::Delta, 7, Some(2), Some(10));
        fixture.queue(OutputBatchType::Delta, 8, Some(2), None);
        assert!(fixture.again());
        assert!(fixture.again());

        let batch = fixture.batch();
        assert_eq!(rows_of(&batch), Some(4));
        assert_eq!(batch.transaction, 8);
        assert_eq!(progress_of(&batch), Some(10));
    }

    /// By default, a source does not count a batch that a stop interrupted,
    /// so that a source that keeps a cursor keeps it before the batch.
    #[test]
    fn an_interrupted_batch_does_not_count_by_default() {
        struct CountingSource(usize);
        impl OutputSource for CountingSource {
            fn next(&mut self) -> NextOutput {
                NextOutput::Wait(None)
            }
            fn delivered(&mut self) {
                self.0 += 1;
            }
        }
        let mut source = CountingSource(0);
        source.interrupted();
        assert_eq!(source.0, 0);
    }

    /// A batch that a stop interrupted leaves the endpoint's progress where
    /// it was, from the queue and from the buffer (issue #8218).
    #[test]
    fn an_interrupted_batch_leaves_the_progress() {
        let mut fixture = Fixture::new(OutputBufferConfig::default());
        fixture.queue(OutputBatchType::Delta, 7, Some(3), Some(10));
        assert_eq!(rows_of(&fixture.batch()), Some(3));
        fixture.source.interrupted();
        assert_eq!(fixture.counts(), (3, 0, 0));

        let mut fixture = Fixture::new(buffer(2, None));
        fixture.queue(OutputBatchType::Delta, 7, Some(2), Some(10));
        assert!(fixture.again());
        assert_eq!(rows_of(&fixture.batch()), Some(2));
        fixture.source.interrupted();
        assert_eq!(fixture.counts(), (0, 2, 0));
    }

    /// While the buffer holds no rows, an entry with no rows moves the
    /// endpoint's progress at once, with nothing to send.
    #[test]
    fn an_empty_buffer_moves_the_progress_at_once() {
        let mut fixture = Fixture::new(buffer(5, None));
        fixture.queue(OutputBatchType::Delta, 7, None, Some(10));

        let batch = fixture.batch();
        assert_eq!(rows_of(&batch), None);
        assert_eq!(batch.transaction, 7);
        assert_eq!(progress_of(&batch), Some(10));
        assert!(
            fixture.circuit_thread_woken_within(Duration::from_secs(60)),
            "an entry that leaves a queue with room wakes the circuit thread"
        );
        fixture.source.delivered();
        assert_eq!(fixture.counts(), (0, 0, 10));
        assert!(
            !fixture.circuit_thread_woken_within(Duration::from_millis(100)),
            "the endpoint held no output"
        );
    }

    /// A snapshot goes past the buffer, which folds changes only.
    #[test]
    fn a_snapshot_goes_past_the_buffer() {
        let mut fixture = Fixture::new(buffer(5, None));
        fixture.queue(OutputBatchType::Snapshot, 7, Some(3), Some(10));

        let batch = fixture.batch();
        assert_eq!(rows_of(&batch), Some(3));
        assert_eq!(batch.batch_type, OutputBatchType::Snapshot);
        assert_eq!(fixture.counts(), (3, 0, 0));
        fixture.source.delivered();
        assert_eq!(fixture.counts(), (0, 0, 10));
    }

    /// The buffer is due once it has held changes for longer than its time.
    #[test]
    fn the_buffer_is_due_when_its_time_is_up() {
        let max_time = Duration::from_millis(1);
        let mut fixture = Fixture::new(buffer(1_000, Some(max_time)));
        fixture.queue(OutputBatchType::Delta, 7, Some(2), Some(10));
        assert!(fixture.again());

        std::thread::sleep(max_time * 20);
        let batch = fixture.batch();
        assert_eq!(rows_of(&batch), Some(2));
        assert_eq!(progress_of(&batch), Some(10));
    }

    /// A buffer that is not due tells the thread to wait no longer than the
    /// rest of the buffer's time.
    #[test]
    fn a_buffer_that_is_not_due_says_how_long_to_wait() {
        let max_time = Duration::from_secs(3_600);
        let mut fixture = Fixture::new(buffer(1_000, Some(max_time)));
        fixture.queue(OutputBatchType::Delta, 7, Some(2), Some(10));
        assert!(fixture.again());

        let NextOutput::Wait(Some(wait)) = fixture.source.next() else {
            panic!("a buffer that holds changes within its time is not due");
        };
        assert!(
            wait <= max_time,
            "the wait of {wait:?} passes the buffer's time"
        );
        assert!(
            wait > max_time / 2,
            "the wait of {wait:?} ends long before the buffer's time"
        );
    }

    /// A paused endpoint gets no more output, so the buffer cannot reach its
    /// size: the endpoint gets what the buffer holds.
    #[test]
    fn a_paused_endpoint_gets_what_the_buffer_holds() {
        let mut fixture = Fixture::new(buffer(1_000, None));
        fixture.queue(OutputBatchType::Delta, 7, Some(2), Some(10));
        assert!(fixture.again());
        assert!(matches!(fixture.source.next(), NextOutput::Wait(Some(_))));

        fixture.status.set_output_endpoint_paused(&ENDPOINT, true);
        let batch = fixture.batch();
        assert_eq!(rows_of(&batch), Some(2));
        fixture.source.delivered();
        assert_eq!(fixture.counts(), (0, 0, 10));
        assert!(
            matches!(fixture.source.next(), NextOutput::Wait(None)),
            "a paused endpoint with an empty buffer has nothing to send"
        );
    }
}

// Tests for the decision of what an output endpoint gets for a step.
#[cfg(test)]
mod step_output_tests {
    use super::super::step_output_type;
    use feldera_adapterlib::transport::OutputBatchType::{Delta, Snapshot};

    /// What an endpoint gets for a step follows from its state by the first
    /// rule that holds: paused, silent bootstrap, new endpoint, snapshot,
    /// and the changes otherwise.
    #[test]
    fn the_first_rule_that_holds_decides() {
        // Paused, silent bootstrap, created in the transaction, snapshot
        // pending, and what the endpoint gets.
        let cases = [
            (false, false, false, false, Some(Delta)),
            (false, false, false, true, Some(Snapshot)),
            (false, false, true, false, None),
            (false, false, true, true, None),
            (false, true, false, false, None),
            (false, true, false, true, None),
            (false, true, true, false, None),
            (false, true, true, true, None),
            (true, false, false, false, None),
            (true, false, false, true, None),
            (true, false, true, false, None),
            (true, false, true, true, None),
            (true, true, false, false, None),
            (true, true, false, true, None),
            (true, true, true, false, None),
            (true, true, true, true, None),
        ];
        for (paused, silent_bootstrap, created_in_transaction, snapshot_pending, expected) in cases
        {
            assert_eq!(
                step_output_type(
                    paused,
                    silent_bootstrap,
                    created_in_transaction,
                    snapshot_pending
                ),
                expected,
                "paused {paused}, silent bootstrap {silent_bootstrap}, \
                 created in transaction {created_in_transaction}, \
                 snapshot pending {snapshot_pending}"
            );
        }
    }
}

/// The canary of the rule "no pipeline data in a log line at the `info` level
/// and above". A real pipeline reads input records whose values are markers,
/// through the real JSON and CSV parsers. Each error that the controller
/// reports also goes through the log functions of the server. No marker may
/// reach a log line at the `info` level and above, from any thread. The
/// status of the connector (the API) still has them, and the `debug` level
/// has only the start of each text: a marker after byte 512 of a text is
/// in no line. The filtered log must have no marker at any level.
///
/// The case runs again in a process of its own, whose global log writer is
/// set before the pipeline starts, so that the log of each thread (workers,
/// connectors, controller) is in the check.
///
/// A new error path that puts a value of a record in its log text fails here
/// only if this test feeds it: add the input that reaches it.
#[engine_test]
pub fn no_record_value_in_the_log(engine: &dyn PipelineTestEngine) {
    use crate::server::error::{ErrorResponse, PipelineError};
    use crate::server::log_controller_error;
    use colored::Colorize;
    use feldera_types::constants::USER_DATA_LOG_TARGET;
    use feldera_types::secret_redaction::secret_redactor;
    use std::sync::Mutex as StdMutex;

    // Each bad record holds a marker: a wrong type, a JSON fragment that does
    // not parse, and a CSV field that is not a number. The long value has a
    // marker at its start and one after byte 512.
    const MARKERS: [&str; 5] = [
        "canary-type-2136",
        "canary-json-2136",
        "canary-csv-2136",
        "canary-head-2136",
        "canary-tail-2136",
    ];
    const TAIL: &str = MARKERS[4];
    // A valid record holds this one: the error of the output postprocessor
    // quotes the record.
    const OUTPUT_MARKER: &str = "canary-post-2136";
    const HTTP_MARKER: &str = "canary-http-2136";
    const CHILD: &str = "FELDERA_CANARY_LOG_CHILD";

    // The text format, then the JSON format of the pipeline log.
    const JSON: &str = "FELDERA_LOG_JSON";
    for json in [false, true] {
        if std::env::var_os(CHILD).is_some() {
            break;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .env(
                "FELDERA_ENGINE_TEST_CASE",
                "controller::test::no_record_value_in_the_log",
            )
            .env(CHILD, "1")
            .env(JSON, if json { "1" } else { "0" })
            .env("NO_COLOR", "1")
            .env_remove("RUST_LOG")
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap();
        let log = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stderr}\n{log}");

        // A line without a level continues the line before it.
        let mut level = String::new();
        let mut debug_markers = 0;
        for line in log.lines() {
            let mut marked_target = false;
            if json {
                // Each event is one JSON object with its level.
                if let Ok(event) = serde_json::from_str::<serde_json::Value>(line)
                    && let Some(event_level) = event["level"].as_str()
                {
                    level = event_level.to_string();
                    marked_target = event["target"] == USER_DATA_LOG_TARGET;
                }
            } else if let Some(first) = line
                .strip_prefix("canary ")
                .and_then(|event| event.split_whitespace().nth(1))
                && ["TRACE", "DEBUG", "INFO", "WARN", "ERROR"].contains(&first)
            {
                level = first.to_string();
                marked_target = line.contains(&format!("{USER_DATA_LOG_TARGET}:"));
            }
            for marker in MARKERS.into_iter().chain([OUTPUT_MARKER, HTTP_MARKER]) {
                if line.contains(marker) {
                    assert!(
                        level == "DEBUG" || level == "TRACE",
                        "{marker} is in a log line at {level}: {line}"
                    );
                    assert_ne!(marker, TAIL, "a debug line is not cut: {line}");
                    assert!(
                        line.contains(USER_DATA_LOG_TARGET),
                        "filtered log contains {marker}: {line}"
                    );
                    assert!(marked_target, "wrong target for {marker}: {line}");
                    if marker != HTTP_MARKER {
                        debug_markers += 1;
                    }
                }
            }
            assert!(line.len() < 2048, "{line}");
        }
        assert!(log.contains(HTTP_MARKER), "missing log crate event: {log}");
        assert!(log.contains("test_input1.json"), "{log}");
        assert!(debug_markers > 0, "the debug level has no detail: {log}");
        assert!(
            log.contains("error on output endpoint 'test_output1'"),
            "{log}"
        );
        for marker in MARKERS.into_iter().chain([OUTPUT_MARKER, HTTP_MARKER]) {
            assert!(!stderr.contains(marker), "{marker} is in stderr: {stderr}");
        }
        assert!(level == "DEBUG" || level == "INFO", "no level in: {log}");
    }
    if std::env::var_os(CHILD).is_none() {
        return;
    }

    // Capture every thread with the pipeline formatter and its global subscriber.
    feldera_observability::json_logging::init_pipeline_logging_with_redaction(
        "canary".normal(),
        None,
        tracing_subscriber::EnvFilter::new("debug"),
        crate::server::SecretLineRedactor(secret_redactor()),
    )
    .unwrap();

    // This HTTP error goes through the log crate and the tracing bridge.
    feldera_types::error::ErrorResponse::from_error(&PipelineError::AdHocQueryError {
        error: HTTP_MARKER.to_string(),
        df: None,
    });

    let long_value = format!("{}{}{TAIL}", MARKERS[3], "x".repeat(600));
    let json_input = NamedTempFile::new().unwrap();
    json_input
        .as_file()
        .write_all(
            format!(
                "{{\"id\": 1, \"b\": true, \"s\": \"{OUTPUT_MARKER}\"}}\n\
                 {{\"id\": \"{}\", \"b\": true, \"s\": \"x\"}}\n\
                 {{\"id\": 2, \"b\": {}}}\n\
                 {{\"id\": \"{long_value}\", \"b\": true, \"s\": \"x\"}}\n",
                MARKERS[0], MARKERS[1]
            )
            .as_bytes(),
        )
        .unwrap();
    let csv_input = NamedTempFile::new().unwrap();
    csv_input
        .as_file()
        .write_all(format!("3,true,,ok\n{},true,,x\n", MARKERS[2]).as_bytes())
        .unwrap();

    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "inputs": {
            "test_input1.json": {
                "stream": "test_input1",
                "transport": {"name": "file_input", "config": {"path": json_input.path()}},
                "format": {"name": "json", "config": {"update_format": "raw"}}
            },
            "test_input1.csv": {
                "stream": "test_input1",
                "transport": {"name": "file_input", "config": {"path": csv_input.path()}},
                "format": {"name": "csv", "config": {}}
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {"name": "null_output"},
                "format": {"name": "csv", "config": {}},
                "postprocessor": [{"name": "rejecting", "config": {}}]
            }
        }
    }))
    .unwrap();

    let errors = Arc::new(StdMutex::new(Vec::<Arc<ControllerError>>::new()));
    let errors_clone = errors.clone();
    let controller = engine
        .controller_with_options(
            &identity(&[None]),
            &config,
            ControllerOptions {
                setup: Some(Box::new(|catalog| {
                    catalog
                        .postprocessor_registry()
                        .lock()
                        .unwrap()
                        .register("rejecting", Box::new(RejectingFactory));
                })),
                ..ControllerOptions::default()
            },
            Box::new(move |e, _| {
                // As the server does with each error of the controller.
                log_controller_error(&e);
                ErrorResponse::from_error(&PipelineError::from(e.clone()));
                errors_clone.lock().unwrap().push(e);
            }),
        )
        .unwrap();
    controller.start();
    wait(|| controller.pipeline_complete(), default_timeout_ms()).unwrap();

    // The API has each marker, also the one after byte 512.
    let mut status = String::new();
    for endpoint in ["test_input1.json", "test_input1.csv"] {
        let endpoint = controller.input_endpoint_status(endpoint).unwrap();
        status += &serde_json::to_string(&endpoint).unwrap();
    }
    for marker in MARKERS {
        assert!(
            status.contains(marker),
            "{marker} is not in the status: {status}"
        );
    }
    assert!(errors.lock().unwrap().len() >= 3);
    // The error of the postprocessor has the record: the API shows it.
    let has_output_error = || {
        let errors = errors.lock().unwrap();
        errors.iter().any(|e| e.to_string().contains(OUTPUT_MARKER))
    };
    wait(has_output_error, default_timeout_ms()).unwrap();
    controller.stop().unwrap();
}

/// The configuration of an input connector of the table `test_input1` that runs in a process
/// of its own, with the extra fields in `extra`. Its topic is a secret that no directory
/// holds, so a pipeline that resolved the connector's secrets would fail on it.
fn process_input_config(extra: serde_json::Value) -> serde_json::Value {
    let mut config = json!({
        "stream": "test_input1",
        "transport": {"name": "kafka_input", "config": {
            "topic": "${secret:kubernetes:absent/topic}",
            "bootstrap.servers": "127.0.0.1:1"
        }},
        "format": {"name": "json"},
        "process": {"address": "http://127.0.0.1:1", "commit_interval": "500ms"}
    });
    config
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    config
}

/// A pipeline on an engine that runs no input connector in a process of its own refuses to
/// start with one, and the refusal comes before the connector's secrets are read.
#[engine_test(requires(RefusesProcessInput))]
pub fn a_pipeline_refuses_an_input_connector_in_a_process(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let config: PipelineConfig = serde_json::from_value(json!({
        "name": "test",
        "workers": 1,
        "inputs": {"orders": process_input_config(json!({}))},
    }))
    .unwrap();
    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    let Err(error) = Controller::with_test_config(
        factory,
        &engine.open_storage(),
        &config,
        Box::new(|e, _| panic!("error: {e}")),
    ) else {
        panic!("the pipeline started with an input connector in a process");
    };
    assert_eq!(
        error.to_string(),
        "invalid controller configuration: invalid transport configuration for endpoint \
         'orders': 'process' is set, but this \
         pipeline runs no input connector in a process of its own; remove 'process' from the \
         connector's configuration to run the connector in the pipeline"
    );
}

/// An input connector in a process of its own that the coordinator distributes is refused,
/// whether or not it sets `distributed`, whatever the engine.
#[engine_test]
pub fn a_distributed_input_connector_in_a_process_is_refused(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let config: PipelineConfig =
        serde_json::from_value(json!({"name": "test", "workers": 1, "inputs": {}})).unwrap();
    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    let controller = Controller::with_test_config(
        factory,
        &engine.open_storage(),
        &config,
        Box::new(|e, _| panic!("error: {e}")),
    )
    .unwrap();
    let activation = super::distribution::ActivationInput {
        distribution: feldera_types::coordination::InputDistribution { home: 0 },
        choice: None,
        synchronized: false,
    };
    let refusal = |reason: &str| {
        format!(
            "invalid controller configuration: invalid transport configuration for \
             endpoint 'orders': {reason}"
        )
    };
    let cases = [
        (
            json!({}),
            refusal(
                "the coordinator distributed a connector that does not set the 'distributed' \
                 property",
            ),
        ),
        (
            json!({"distributed": true}),
            refusal("an input connector that sets 'process' cannot set 'distributed'"),
        ),
    ];
    for (extra, expected) in cases {
        let endpoint_config: InputEndpointConfig =
            serde_json::from_value(process_input_config(extra)).unwrap();
        let error = controller
            .inner
            .connect_input("orders", &endpoint_config, None, Some(&activation))
            .unwrap_err();
        assert_eq!(error.to_string(), expected);
    }
    controller.stop().unwrap();
}

/// The configuration of an output connector of the view `test_output1` that runs in a
/// process of its own, with the extra fields in `extra`. Its topic is a secret that no
/// directory holds, so a pipeline that resolved the connector's secrets would fail on it.
fn process_output_config(extra: serde_json::Value) -> serde_json::Value {
    let mut config = json!({
        "stream": "test_output1",
        "transport": {"name": "kafka_output", "config": {
            "topic": "${secret:kubernetes:absent/topic}",
            "bootstrap.servers": "127.0.0.1:1"
        }},
        "format": {"name": "json"},
        "process": {"address": "http://127.0.0.1:1"}
    });
    config
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    config
}

/// A pipeline on an engine that runs no output connector in a process of its own refuses to
/// start with one, and the refusal comes before the connector's secrets are read.
#[engine_test(requires(RefusesProcessOutput))]
pub fn a_pipeline_refuses_an_output_connector_in_a_process(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    // With an address, and with none: an empty `process` is valid, so it reaches the refusal.
    for process in [json!({}), json!({"process": {}})] {
        let config: PipelineConfig = serde_json::from_value(json!({
            "name": "test",
            "workers": 1,
            "outputs": {"orders": process_output_config(process)},
        }))
        .unwrap();
        let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
        let Err(error) = Controller::with_test_config(
            factory,
            &engine.open_storage(),
            &config,
            Box::new(|e, _| panic!("error: {e}")),
        ) else {
            panic!("the pipeline started with an output connector in a process");
        };
        assert_eq!(
            error.to_string(),
            "invalid controller configuration: invalid transport configuration for endpoint \
             'orders': 'process' is set, but this \
             pipeline runs no output connector in a process of its own; remove 'process' from \
             the connector's configuration to run the connector in the pipeline"
        );
    }
}

/// An output connector that runs in a process of its own cannot set what the pipeline does
/// between the circuit and the transport, nor a commit interval, whatever the engine.
#[engine_test]
pub fn an_output_connector_in_a_process_refuses_what_runs_in_the_pipeline(
    engine: &dyn PipelineTestEngine,
) {
    init_test_logger();
    let config: PipelineConfig =
        serde_json::from_value(json!({"name": "test", "workers": 1, "outputs": {}})).unwrap();
    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    let controller = Controller::with_test_config(
        factory,
        &engine.open_storage(),
        &config,
        Box::new(|e, _| panic!("error: {e}")),
    )
    .unwrap();
    let cases = [
        (json!({"distributed": true}), "'distributed'"),
        (json!({"index": "i"}), "'index'"),
        (json!({"send_snapshot": true}), "'send_snapshot'"),
        (
            json!({"enable_output_buffer": true}),
            "'enable_output_buffer'",
        ),
        (
            json!({"postprocessor": [{"name": "p", "config": {}}]}),
            "'postprocessor'",
        ),
        (
            json!({"process": {"commit_interval": "1s"}}),
            "'commit_interval' in 'process'",
        ),
    ];
    for (extra, refused) in cases {
        let endpoint_config: OutputEndpointConfig =
            serde_json::from_value(process_output_config(extra)).unwrap();
        let error = controller
            .inner
            .connect_output("orders", &endpoint_config, None)
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            format!(
                "invalid controller configuration: invalid transport configuration for \
                 endpoint 'orders': an output connector \
                 that sets 'process' cannot set {refused}"
            )
        );
    }
    controller.stop().unwrap();
}

/// A controller with no connectors whose input handles take the input connectors in a
/// process of their own, as an engine that runs them does, and fail each one if `fails`. It
/// reports each error to `error_cb`.
///
/// Returns the controller and the connectors that its handles took.
fn controller_that_takes_process_inputs(
    engine: &dyn PipelineTestEngine,
    fails: bool,
    error_cb: ControllerErrorCallback,
) -> (Controller, ProcessInputs) {
    let config: PipelineConfig =
        serde_json::from_value(json!({"name": "test", "workers": 1, "inputs": {}})).unwrap();
    let process = ProcessInputs {
        fails,
        ..ProcessInputs::default()
    };
    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    let taking: CircuitFactory = Box::new({
        let process = process.clone();
        move |params| {
            let mut circuit = factory(params)?;
            circuit.catalog = Box::new(RecordingCatalog::new(
                circuit.catalog,
                Arc::default(),
                None,
                Some(process.clone()),
            ));
            Ok(circuit)
        }
    });
    let controller =
        Controller::with_test_config(taking, &engine.open_storage(), &config, error_cb).unwrap();
    (controller, process)
}

/// An engine that runs input connectors in processes of their own takes each one with its
/// secret references unresolved, and the pipeline reports the engine's failure to start one
/// as the connector's transport error.
#[engine_test]
pub fn an_engine_takes_an_input_connector_in_a_process_with_its_secrets_unresolved(
    engine: &dyn PipelineTestEngine,
) {
    init_test_logger();
    for fails in [false, true] {
        let (controller, process) = controller_that_takes_process_inputs(
            engine,
            fails,
            Box::new(|e, _| panic!("error: {e}")),
        );
        let endpoint_config: InputEndpointConfig =
            serde_json::from_value(process_input_config(json!({}))).unwrap();
        let result =
            controller
                .inner
                .add_input_endpoint("orders", endpoint_config.clone(), None, None);
        {
            let taken = process.taken.lock().unwrap();
            assert_eq!(taken.len(), 1);
            assert_eq!(taken[0].0, "orders");
            assert_eq!(taken[0].1, endpoint_config.connector_config);
        }
        if fails {
            assert_eq!(
                result.unwrap_err().to_string(),
                "FATAL error on input endpoint 'orders': the engine cannot start the connector's \
                 process"
            );
        } else {
            result.unwrap();
        }
        controller.stop().unwrap();
    }
}

/// The pipeline redacts the plain credentials of an input connector in a process of its own
/// from the errors that the engine reports for it, and keeps the names of its secret
/// references, which are no credentials.
#[engine_test]
pub fn an_input_connector_in_a_process_has_its_plain_credentials_redacted(
    engine: &dyn PipelineTestEngine,
) {
    init_test_logger();
    let password = "process-password-8396";
    let reference = "${secret:kubernetes:kafka/key-password}";
    // The test reports an error on purpose; the status shows it.
    let (controller, process) =
        controller_that_takes_process_inputs(engine, false, Box::new(|_, _| {}));
    let mut config = process_input_config(json!({}));
    config["transport"]["config"]["sasl.password"] = json!(password);
    config["transport"]["config"]["ssl.key.password"] = json!(reference);
    let endpoint_config: InputEndpointConfig = serde_json::from_value(config).unwrap();
    controller
        .inner
        .add_input_endpoint("orders", endpoint_config, None, None)
        .unwrap();
    process.taken.lock().unwrap()[0].2.error(
        false,
        anyhow!("the broker refused {password} for {reference}"),
        None,
    );
    let status =
        serde_json::to_string(&controller.input_endpoint_status("orders").unwrap()).unwrap();
    assert!(!status.contains(password), "{status}");
    assert!(
        status.contains(&format!("the broker refused [REDACTED] for {reference}")),
        "{status}"
    );
    controller.stop().unwrap();
}

/// An engine that runs output connectors in processes of their own takes one with no format,
/// as a Delta Lake connector has, and the pipeline builds no encoder for one with a format:
/// an Avro format whose registry does not answer does not stop it.
#[engine_test]
pub fn an_output_connector_in_a_process_needs_no_format(engine: &dyn PipelineTestEngine) {
    init_test_logger();
    let script = OutputScript::default();
    let (controller, _input_files) = scripted_controller(engine, &script);
    let delta = json!({
        "stream": "test_output1",
        "transport": {"name": "delta_table_output", "config": {
            "uri": "s3://bucket/orders",
            "mode": "truncate"
        }},
        "process": {}
    });
    let avro = json!({
        "stream": "test_output1",
        "transport": {"name": "kafka_output", "config": {
            "topic": "orders",
            "bootstrap.servers": "127.0.0.1:1"
        }},
        "format": {"name": "avro", "config": {"registry_urls": ["http://127.0.0.1:1"]}},
        "process": {}
    });
    for config in [delta, avro] {
        let endpoint_config: OutputEndpointConfig = serde_json::from_value(config).unwrap();
        let endpoint_id = controller
            .inner
            .connect_output(SCRIPTED, &endpoint_config, None)
            .unwrap();
        controller.disconnect_output(&endpoint_id);
    }
    controller.stop().unwrap();
}

/// What an engine reports through an output endpoint's callbacks counts as transmitted, and
/// the callbacks read the endpoint's totals back; an endpoint that the controller does not
/// hold has none.
#[engine_test]
pub fn output_callbacks_count_and_read_what_an_endpoint_transmitted(
    engine: &dyn PipelineTestEngine,
) {
    init_test_logger();
    let dir = TempDir::new().unwrap();
    let config: PipelineConfig =
        serde_json::from_value(json!({"name": "test", "workers": 1, "outputs": {}})).unwrap();
    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    let controller = Controller::with_test_config(
        factory,
        &engine.open_storage(),
        &config,
        Box::new(|e, _| panic!("error: {e}")),
    )
    .unwrap();
    let endpoint_config: OutputEndpointConfig = serde_json::from_value(json!({
        "stream": "test_output1",
        "transport": {"name": "file_output", "config": {"path": dir.path().join("out.csv")}},
        "format": {"name": "csv"},
    }))
    .unwrap();
    let endpoint_id = controller
        .inner
        .connect_output("out", &endpoint_config, None)
        .unwrap();
    let callbacks = |endpoint_id| super::OutputCallbacks {
        controller: Arc::downgrade(&controller.inner),
        endpoint_id,
        endpoint_name: "out".to_string(),
    };

    let before = callbacks(endpoint_id).total_transmitted().unwrap();
    callbacks(endpoint_id).transmitted(30, 3);
    callbacks(endpoint_id).transmitted(12, 1);
    assert_eq!(
        callbacks(endpoint_id).total_transmitted(),
        Some(TransmittedTotals {
            records: before.records + 4,
            bytes: before.bytes + 42,
        })
    );
    assert_eq!(callbacks(endpoint_id + 1000).total_transmitted(), None);

    // Output that an engine reports for an endpoint that the controller has removed is
    // dropped: it neither panics nor counts toward another endpoint.
    controller.disconnect_output(&endpoint_id);
    callbacks(endpoint_id).transmitted(30, 3);
    assert_eq!(callbacks(endpoint_id).total_transmitted(), None);
    controller.stop().unwrap();
}

/// An input connector that runs in a process of its own cannot set `soft_delete`,
/// `distributed`, or a preprocessor, and its queue limits are checked, whatever the engine.
#[engine_test]
pub fn an_input_connector_in_a_process_refuses_what_runs_in_the_pipeline(
    engine: &dyn PipelineTestEngine,
) {
    init_test_logger();
    let config: PipelineConfig =
        serde_json::from_value(json!({"name": "test", "workers": 1, "inputs": {}})).unwrap();
    let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
    let controller = Controller::with_test_config(
        factory,
        &engine.open_storage(),
        &config,
        Box::new(|e, _| panic!("error: {e}")),
    )
    .unwrap();
    let refusal = |refused: &str| {
        format!(
            "invalid controller configuration: invalid transport configuration for \
             endpoint 'orders': an input connector \
             that sets 'process' cannot set {refused}"
        )
    };
    let cases = [
        (json!({"soft_delete": true}), refusal("'soft_delete'")),
        (json!({"distributed": true}), refusal("'distributed'")),
        (
            json!({"preprocessor": [{"name": "p", "message_oriented": true, "config": {}}]}),
            refusal("'preprocessor'"),
        ),
        // The pipeline still checks what it can of a configuration that it hands on whole.
        (
            json!({"max_queued_records": 0}),
            "invalid controller configuration: invalid backpressure configuration for \
             endpoint 'orders': 'max_queued_records' must be greater than 0"
                .to_string(),
        ),
    ];
    for (extra, expected) in cases {
        let endpoint_config: InputEndpointConfig =
            serde_json::from_value(process_input_config(extra)).unwrap();
        let error = controller
            .inner
            .add_input_endpoint("orders", endpoint_config, None, None)
            .unwrap_err();
        assert_eq!(error.to_string(), expected);
    }
    controller.stop().unwrap();
}
