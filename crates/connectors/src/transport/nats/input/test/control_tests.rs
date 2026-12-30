use crate::{
    Controller, ControllerError, PipelineConfig,
    controller::{ControllerBuilder, ControllerStatusContext, TransactionInfo},
    test::{
        engine_test, init_test_logger,
        pipeline::{PipelineTestEngine, TestCircuit},
        published_schema, read, relations,
    },
    transport::nats::{
        input::test::{
            jetstream_proxy::ProxyFaults,
            mock_tests::nats_config,
            util::{NatsFixture, STREAM_NAME, SUBJECT_NAME, abandoned_consumers},
        },
        output::MAX_MESSAGE_ID_LEN,
    },
};
use anyhow::{Context as _, Result as AnyResult, anyhow, ensure};
use feldera_adapterlib::{
    metrics::ConnectorMetrics,
    test::{Updates, wait},
};
use feldera_types::{
    adapter_stats::ConnectorHealthStatus, memory_pressure::MemoryPressure, program_schema::Relation,
};
use serde_json::{Value as JsonValue, json};
use std::{
    collections::BTreeMap,
    fs::create_dir,
    io::Write,
    ops::Range,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tempfile::{NamedTempFile, TempDir};

/// The table, and view, of each case.
pub fn relation() -> Relation {
    relations::basic("nats_rows")
}

/// The circuit of the fault tolerance cases: the table `test_input1` and the view
/// `test_output1`, whose persistent id is `output`.
pub(crate) fn circuit() -> TestCircuit {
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

/// Returns the record with `id`, as the fault tolerance cases publish it.
fn record(id: usize) -> JsonValue {
    json!({"id": id, "b": id.is_multiple_of(2), "i": id, "s": format!("msg{id}")})
}

/// Returns the records with `ids`, each inserted once.
pub(crate) fn records(ids: Range<usize>) -> Updates {
    let rows: Vec<String> = ids.map(|id| record(id).to_string()).collect();
    let rows: Vec<(i64, &str)> = rows.iter().map(|row| (1, row.as_str())).collect();
    Updates::from_json(published_schema(&relation()), &rows).unwrap()
}

/// Atomic actions for the declarative fault tolerance cases of these tests.
///
/// Each test is expressed as a sequence of actions executed by
/// [`run_nats_controller_test`]. The runner maintains internal state (NATS
/// process, tokio runtime, storage dir, cumulative record counts, etc.)
/// and executes actions in order, printing a trace for easy debugging.
#[derive(Clone, Debug)]
pub(crate) enum NatsControllerAction {
    /// Start a NATS server with a proxy in front of it. Pipelines connect to
    /// the proxy; the runner's own requests go to the server.
    StartNats,
    /// Create the JetStream stream (hardcoded stream="str", subject="sub").
    CreateStream,
    /// Purge all messages from the JetStream stream.
    PurgeStream,
    /// Delete the JetStream stream entirely.
    DeleteStream,
    /// Read two records while the server never hears of a consumer delete,
    /// optionally pause or disconnect the connector, and verify that
    /// Controller::stop does not return before the connector gives the delete up.
    StopWaitsForHeldDelete {
        pause_first: bool,
        disconnect_first: bool,
    },

    /// Publish `n` records, start a Controller pipeline, wait for all
    /// outstanding records (including replayed from previous uncommitted
    /// rounds) to be transmitted, verify CSV output, optionally checkpoint,
    /// then stop the pipeline.
    RunFtCycle { publish: usize, checkpoint: bool },

    /// Start the pipeline and assert that the connector reports unhealthy, as
    /// it does when it retries, and no error.
    ExpectStartupRetrying,

    /// Start the pipeline and assert that the connector fails with a fatal
    /// error.
    ExpectStartupFatal,

    /// Like [`NatsControllerAction::RunFtCycle`] without a checkpoint, but
    /// while the pipeline runs, assert that every consumer on the stream is
    /// named `<name_prefix>_<suffix>` and carries `metadata[key] == value`
    /// for each entry of `metadata`. After the pipeline stops, assert that
    /// its consumers have been deleted.
    RunAndInspectConsumers {
        publish: usize,
        name_prefix: &'static str,
        metadata: &'static [(&'static str, &'static str)],
    },

    /// Publish `publish` records, start the pipeline, wait for them and
    /// checkpoint. Then let every health check and connection attempt fail
    /// until the connector's retry breaker gives up with a fatal error, and
    /// let the pipeline run a few more steps. Needs a [`fatal_runner`].
    RunUntilConnectorFatal { publish: usize },

    /// Assert that the input endpoint is still listed in the pipeline status
    /// and reports its fatal error.
    AssertInputKeepsFatalError,

    /// Checkpoint the running pipeline and stop it.
    CheckpointAndStop,

    /// Assert that restarting from the latest checkpoint with the unchanged
    /// pipeline configuration reports no change to the input connector.
    AssertRestartSeesNoConnectorChanges,
}

/// The errors that a controller has reported.
type ControllerErrors = Arc<Mutex<Vec<Arc<ControllerError>>>>;

/// Internal state held by the Controller FT test runner.
pub(crate) struct NatsControllerRunner<'a> {
    engine: &'a dyn PipelineTestEngine,
    nats: Option<NatsFixture>,

    // Temp FS state kept alive for duration of test
    _tempdir: TempDir,
    storage_dir: PathBuf,
    output_path: PathBuf,

    /// Settings of the NATS connector on top of [`nats_config`].
    connector_overrides: JsonValue,
    given_name: Option<String>,

    controller: Option<Controller>,
    /// Errors of all controllers so far that the test did not expect.
    errors: ControllerErrors,

    // Cumulative record bookkeeping across rounds
    total_published: usize,
    checkpointed: usize,
}

impl<'a> NatsControllerRunner<'a> {
    pub(crate) fn new(engine: &'a dyn PipelineTestEngine) -> AnyResult<Self> {
        let tempdir = TempDir::new()?;
        let tempdir_path = tempdir.path();
        let storage_dir = tempdir_path.join("storage");
        create_dir(&storage_dir)?;
        let output_path = tempdir_path.join("output.csv");

        Ok(Self {
            engine,
            nats: None,
            _tempdir: tempdir,
            storage_dir,
            output_path,
            connector_overrides: json!({}),
            given_name: None,
            controller: None,
            errors: ControllerErrors::default(),
            total_published: 0,
            checkpointed: 0,
        })
    }

    /// Sets settings of the NATS connector on top of [`nats_config`].
    pub(crate) fn with_connector_overrides(mut self, overrides: JsonValue) -> Self {
        self.connector_overrides = overrides;
        self
    }

    /// Sets the pipeline's `given_name`, which the controller injects into
    /// the consumer's metadata under the `pipeline` key.
    pub(crate) fn with_given_name(mut self, name: &str) -> Self {
        self.given_name = Some(name.to_string());
        self
    }

    fn nats(&self) -> &NatsFixture {
        self.nats
            .as_ref()
            .expect("StartNats must be called before this action")
    }

    fn controller(&self) -> &Controller {
        self.controller
            .as_ref()
            .expect("the pipeline must run during this action")
    }

    /// The configuration of the pipeline, which is the same for every run.
    fn pipeline_config(&self) -> PipelineConfig {
        let mut config = json!({
            "name": "test",
            "workers": 4,
            "storage_config": {
                "path": self.storage_dir,
            },
            "storage": true,
            "fault_tolerance": {},
            "clock_resolution_usecs": null,
            "inputs": {
                "test_input1": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "nats_input",
                        "config": nats_config(self.nats().proxy.url(), &self.connector_overrides),
                    },
                    "format": {
                        "name": "json",
                        "config": {
                            "update_format": "raw",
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
                            "path": self.output_path,
                        },
                    },
                    "format": {
                        "name": "csv",
                    },
                },
            },
        });
        if let Some(given_name) = &self.given_name {
            config["given_name"] = json!(given_name);
        }
        serde_json::from_value(config).unwrap()
    }

    fn publish_records(&mut self, publish: usize) -> AnyResult<()> {
        let start = self.total_published;
        println!("Writing records {start}..{}", start + publish);
        let records: Vec<JsonValue> = (start..start + publish).map(record).collect();
        self.nats().publish(&records)?;
        self.total_published += publish;
        Ok(())
    }

    fn start_pipeline(&mut self) {
        assert!(self.controller.is_none(), "a controller is already running");

        println!("start pipeline");
        let errors = self.errors.clone();
        let controller = self
            .engine
            .controller(
                &circuit(),
                &self.pipeline_config(),
                Box::new(move |error, _tag| {
                    println!("Controller error: {error}");
                    errors.lock().unwrap().push(error);
                }),
            )
            .unwrap();

        controller.start();
        self.controller = Some(controller);
    }

    fn ensure_no_errors(&self, when: &str) -> AnyResult<()> {
        let errors = self.errors.lock().unwrap();
        ensure!(
            errors.is_empty(),
            "unexpected controller errors {when}: {errors:?}"
        );
        Ok(())
    }

    /// Waits until `condition` holds for the running pipeline. Fails as soon as
    /// the controller reports an error.
    fn wait(&self, what: &str, mut condition: impl FnMut(&Controller) -> bool) -> AnyResult<()> {
        let controller = self.controller();
        let result = wait(what, || {
            condition(controller) || !self.errors.lock().unwrap().is_empty()
        });
        self.ensure_no_errors(&format!("while waiting for {what}"))?;
        result.map_err(|timeout| {
            let status = controller.status().to_api_type(ControllerStatusContext {
                suspend_error: Ok(()),
                checkpoint_activity: feldera_types::checkpoint::CheckpointActivity::Idle,
                permanent_checkpoint_errors: None,
                pipeline_complete: false,
                transaction_info: TransactionInfo::default(),
                memory_pressure: MemoryPressure::default(),
                memory_pressure_epoch: 0,
                disk_usage: None,
                include_connector_errors: false,
            });
            anyhow!(
                "{timeout}; controller status:\n{}",
                serde_json::to_string_pretty(&status).unwrap()
            )
        })
    }

    fn wait_for_error(&self) -> AnyResult<()> {
        wait("a controller error", || {
            !self.errors.lock().unwrap().is_empty()
        })
        .map_err(Into::into)
    }

    /// Asserts that the errors so far are fatal errors of the connector, and
    /// forgets them, so that a later one is unexpected.
    fn take_fatal_errors(&self) -> AnyResult<()> {
        let errors = std::mem::take(&mut *self.errors.lock().unwrap());
        let is_fatal = |error: &ControllerError| {
            matches!(
                error,
                ControllerError::InputTransportError { fatal: true, .. }
            )
        };
        ensure!(
            errors.iter().all(|error| is_fatal(error)),
            "expected only fatal connector errors: {errors:?}"
        );
        Ok(())
    }

    fn wait_for_transmitted(&self) -> AnyResult<()> {
        let total = self.total_published;
        println!("wait for records {}..{total}", self.checkpointed);
        let transmitted = |controller: &Controller| {
            let outputs = controller.status().output_status();
            outputs.get(&0).unwrap().transmitted_records() as usize
        };
        self.wait("the output of all records", |controller| {
            transmitted(controller) >= total
        })?;
        assert_eq!(transmitted(self.controller()), total);
        Ok(())
    }

    fn checkpoint(&mut self) {
        println!("checkpoint");
        self.controller().checkpoint().unwrap();
        self.checkpointed = self.total_published;
    }

    /// Stops the controller, after which it outputs and reports nothing more.
    fn stop_controller(&mut self) -> AnyResult<()> {
        println!("stop controller");
        let controller = self.controller.take();
        controller.context("no pipeline runs")?.stop()?;
        Ok(())
    }

    fn stop_pipeline(&mut self) -> AnyResult<()> {
        self.stop_controller()?;
        self.ensure_no_errors("before the stop")
    }

    /// The metrics of the NATS connector, which outlive the controller.
    fn connector_metrics(&self) -> Arc<dyn ConnectorMetrics> {
        let inputs = self.controller().status().input_status();
        let metrics = inputs.get(&0).unwrap().custom_metrics.clone();
        metrics.expect("the connector registers its metrics when it opens")
    }

    /// Verifies that the output file holds the records `ids`, each once.
    fn verify_output(&self, ids: Range<usize>) {
        let actual =
            read::csv_updates(&relation(), &std::fs::read(&self.output_path).unwrap()).unwrap();
        assert!(actual.weights().iter().all(|weight| *weight == 1));
        assert_eq!(actual.len(), ids.len());
        assert_eq!(actual.zset().unwrap(), records(ids).zset().unwrap());
    }

    /// Asserts that the stream has at least one consumer and that each is
    /// named `<name_prefix>_<suffix>` and carries every `metadata` entry.
    fn verify_consumers(&self, name_prefix: &str, metadata: &[(&str, &str)]) -> AnyResult<()> {
        let consumers = self.nats().consumers()?;
        assert!(
            !consumers.is_empty(),
            "expected at least one consumer on stream '{STREAM_NAME}'"
        );
        let expected_prefix = format!("{name_prefix}_");
        for info in &consumers {
            assert!(
                info.name.starts_with(&expected_prefix),
                "consumer '{}' is not named '{expected_prefix}<suffix>'",
                info.name
            );
            for (key, value) in metadata {
                assert_eq!(
                    info.config.metadata.get(*key).map(String::as_str),
                    Some(*value),
                    "consumer '{}' metadata[{key:?}]; full metadata: {:?}",
                    info.name,
                    info.config.metadata
                );
            }
        }
        Ok(())
    }

    /// Publishes `publish` records, runs the pipeline until it has output them,
    /// calls `inspect`, and stops it. Verifies the output since the checkpoint
    /// that the pipeline started from.
    fn run_cycle(
        &mut self,
        publish: usize,
        inspect: impl FnOnce(&mut Self) -> AnyResult<()>,
    ) -> AnyResult<()> {
        let first_id = self.checkpointed;
        self.publish_records(publish)?;
        self.start_pipeline();
        self.wait_for_transmitted()?;
        // A cycle without records must still let the connector read the stream.
        self.wait("the connector to reach the end of the stream", |_| {
            let consumers = self.nats().consumers().unwrap();
            consumers.iter().any(|consumer| consumer.num_pending == 0)
        })?;
        inspect(self)?;
        self.stop_pipeline()?;
        self.verify_output(first_id..self.total_published);
        Ok(())
    }

    fn stop_waits_for_held_delete(
        &mut self,
        pause_first: bool,
        disconnect_first: bool,
    ) -> AnyResult<()> {
        self.nats().proxy.set_faults(ProxyFaults {
            hold_deletes: true,
            ..Default::default()
        });
        self.publish_records(2)?;
        self.start_pipeline();
        self.wait_for_transmitted()?;
        let metrics = self.connector_metrics();
        if pause_first {
            self.controller().pause_input_endpoint("test_input1")?;
            self.nats().proxy.wait_for_held_request()?;
        }
        if disconnect_first {
            let endpoint_id = self.controller().input_endpoint_id_by_name("test_input1")?;
            self.controller().disconnect_input(&endpoint_id);
            self.nats().proxy.wait_for_held_request()?;
        }
        self.stop_pipeline()?;
        assert_no_consumer_abandoned(&*metrics);
        Ok(())
    }

    fn run_until_connector_fatal(&mut self, publish: usize) -> AnyResult<()> {
        self.publish_records(publish)?;
        self.start_pipeline();
        self.wait_for_transmitted()?;
        self.checkpoint();

        self.nats().proxy.set_faults(ProxyFaults {
            reject_stream_infos: usize::MAX,
            ..Default::default()
        });
        self.wait_for_error()?;
        self.take_fatal_errors()?;
        self.nats().proxy.set_faults(ProxyFaults::default());

        // A real pipeline keeps stepping (at least once per clock tick); the
        // test config has no clock, so request steps.
        let completed_steps =
            |controller: &Controller| controller.status().global_metrics.total_completed_steps();
        for _ in 0..3 {
            let before = completed_steps(self.controller());
            self.controller().request_step();
            self.wait("a step", |controller| completed_steps(controller) > before)?;
        }
        Ok(())
    }

    fn exec(&mut self, action: &NatsControllerAction) -> AnyResult<()> {
        use NatsControllerAction::*;
        match action {
            StartNats => self.nats = Some(NatsFixture::start()?),
            CreateStream => self.nats().create_stream()?,
            PurgeStream => self.nats().purge_stream()?,
            DeleteStream => self.nats().delete_stream()?,
            StopWaitsForHeldDelete {
                pause_first,
                disconnect_first,
            } => self.stop_waits_for_held_delete(*pause_first, *disconnect_first)?,
            RunFtCycle {
                publish,
                checkpoint,
            } => self.run_cycle(*publish, |runner| {
                if *checkpoint {
                    runner.checkpoint();
                }
                Ok(())
            })?,
            RunAndInspectConsumers {
                publish,
                name_prefix,
                metadata,
            } => {
                let mut metrics = None;
                self.run_cycle(*publish, |runner| {
                    metrics = Some(runner.connector_metrics());
                    runner.verify_consumers(name_prefix, metadata)
                })?;
                assert_no_consumer_abandoned(&*metrics.unwrap());
                wait("the pipeline to delete its consumers", || {
                    self.nats().consumers().unwrap().is_empty()
                })?;
            }
            ExpectStartupRetrying => {
                self.start_pipeline();
                self.wait("an unhealthy report", |controller| {
                    let inputs = controller.status().input_status();
                    let health = inputs.get(&0).unwrap().health.lock().unwrap();
                    health.as_ref().is_some_and(|health| {
                        matches!(health.status, ConnectorHealthStatus::Unhealthy)
                    })
                })?;
                self.stop_pipeline()?;
            }
            ExpectStartupFatal => {
                self.start_pipeline();
                self.wait_for_error()?;
                // The controller also reports a reader that closed during a
                // replay, so check the errors after the last of them.
                self.stop_controller()?;
                self.take_fatal_errors()?;
            }
            RunUntilConnectorFatal { publish } => self.run_until_connector_fatal(*publish)?,
            AssertInputKeepsFatalError => {
                let inputs = self.controller().status().input_status();
                let input = inputs
                    .get(&0)
                    .context("the failed input endpoint vanished from the pipeline status")?;
                assert!(
                    input.fatal_error.lock().unwrap().is_some(),
                    "the input endpoint no longer reports its fatal error"
                );
            }
            CheckpointAndStop => {
                self.checkpoint();
                self.stop_pipeline()?;
            }
            AssertRestartSeesNoConnectorChanges => {
                let init =
                    ControllerBuilder::new(&self.pipeline_config(), &self.engine.open_storage())?
                        .open_latest_checkpoint()?;
                if let Some(diff) = init.pipeline_diff.as_ref() {
                    assert!(
                        !diff.is_affected_connector("test_input1"),
                        "restart with an unchanged configuration reports connector changes: {diff}"
                    );
                }
            }
        }
        Ok(())
    }
}

/// Asserts that a connector that has ended had deleted, or given up to delete,
/// each consumer that it created.
#[track_caller]
fn assert_no_consumer_abandoned(metrics: &dyn ConnectorMetrics) {
    let metrics = metrics.metrics();
    let abandoned = abandoned_consumers(|name| {
        let (.., value) = metrics.iter().find(|(metric, ..)| *metric == name).unwrap();
        *value
    });
    assert!(
        abandoned <= 0.0,
        "the pipeline stopped before the cleanup of {abandoned} consumers"
    );
}

pub(crate) fn run_nats_controller_test(
    runner: NatsControllerRunner,
    actions: &[NatsControllerAction],
) -> AnyResult<()> {
    init_test_logger();

    let mut runner = runner;
    for (i, action) in actions.iter().enumerate() {
        println!("--- action {i}: {action:?} ---");
        runner
            .exec(action)
            .with_context(|| format!("action {i}, {action:?}, failed"))?;
    }

    Ok(())
}

/// Convenience: run a controller FT test with a default runner (no special config).
fn run_nats_ft_default(engine: &dyn PipelineTestEngine, actions: &[NatsControllerAction]) {
    run_nats_controller_test(NatsControllerRunner::new(engine).unwrap(), actions).unwrap();
}

// ---------------------------------------------------------------------------
// Fault Tolerance Cycles
// ---------------------------------------------------------------------------

/// One round delivers its records and checkpoints.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn ft_simple(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_ft_default(
        engine,
        &[
            StartNats,
            CreateStream,
            RunFtCycle {
                publish: 5,
                checkpoint: true,
            },
        ],
    );
}

/// Restarts after checkpoints deliver each record once.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn ft_with_checkpoints(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_ft_default(
        engine,
        &[
            StartNats,
            CreateStream,
            RunFtCycle {
                publish: 10,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 15,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 20,
                checkpoint: true,
            },
        ],
    );
}

/// Restarts without checkpoints replay every record.
#[engine_test(requires(Storage, FaultTolerance), services(Nats))]
pub fn ft_without_checkpoints(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_ft_default(
        engine,
        &[
            StartNats,
            CreateStream,
            RunFtCycle {
                publish: 10,
                checkpoint: false,
            },
            RunFtCycle {
                publish: 15,
                checkpoint: false,
            },
            RunFtCycle {
                publish: 20,
                checkpoint: false,
            },
        ],
    );
}

/// Rounds with and without checkpoints alternate, starting with a checkpoint.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn ft_alternating(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_ft_default(
        engine,
        &[
            StartNats,
            CreateStream,
            RunFtCycle {
                publish: 10,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 15,
                checkpoint: false,
            },
            RunFtCycle {
                publish: 20,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 10,
                checkpoint: false,
            },
            RunFtCycle {
                publish: 15,
                checkpoint: true,
            },
        ],
    );
}

/// The first round has no records and no checkpoint.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn ft_initially_zero_without_checkpoint(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_ft_default(
        engine,
        &[
            StartNats,
            CreateStream,
            RunFtCycle {
                publish: 0,
                checkpoint: false,
            },
            RunFtCycle {
                publish: 10,
                checkpoint: false,
            },
            RunFtCycle {
                publish: 0,
                checkpoint: false,
            },
            RunFtCycle {
                publish: 15,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 10,
                checkpoint: false,
            },
            RunFtCycle {
                publish: 20,
                checkpoint: true,
            },
        ],
    );
}

/// The first round has no records and a checkpoint.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn ft_initially_zero_with_checkpoint(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_ft_default(
        engine,
        &[
            StartNats,
            CreateStream,
            RunFtCycle {
                publish: 0,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 10,
                checkpoint: false,
            },
            RunFtCycle {
                publish: 0,
                checkpoint: false,
            },
            RunFtCycle {
                publish: 15,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 10,
                checkpoint: false,
            },
            RunFtCycle {
                publish: 20,
                checkpoint: true,
            },
        ],
    );
}

/// Rounds without records checkpoint between rounds with records.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn ft_empty_step_checkpoint(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_ft_default(
        engine,
        &[
            StartNats,
            CreateStream,
            RunFtCycle {
                publish: 5,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 0,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 10,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 0,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 0,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 10,
                checkpoint: true,
            },
        ],
    );
}

// ---------------------------------------------------------------------------
// Fault Tolerance Replay and Stream Lifecycle
// ---------------------------------------------------------------------------

/// Tests that replay fails with an error (rather than looping forever) when the
/// stream has been purged and the checkpointed messages no longer exist.
///
/// Scenario:
/// 1. Publish 5 messages, run pipeline, checkpoint (sequences committed)
/// 2. Publish 5 more messages, consume them but do NOT checkpoint, stop
/// 3. Purge the stream (all messages deleted)
/// 4. Start pipeline: the FT framework sends a Replay for the uncommitted
///    sequences, but those messages are gone -> expect fatal error
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn ft_replay_after_stream_purge(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_ft_default(
        engine,
        &[
            StartNats,
            CreateStream,
            RunFtCycle {
                publish: 5,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 5,
                checkpoint: false,
            },
            PurgeStream,
            ExpectStartupFatal,
        ],
    );
}

/// Tests rapid restart+replay with a named consumer.
///
/// This reproduces a bug where the previous ordered consumer hadn't expired yet,
/// causing "consumer already exists" errors. The fix generates unique consumer names
/// by appending a UUID suffix when a name is explicitly configured.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn ft_with_named_consumer(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_controller_test(
        NatsControllerRunner::new(engine)
            .unwrap()
            .with_connector_overrides(json!({"consumer_config": {"name": "my_named_consumer"}})),
        &[
            StartNats,
            CreateStream,
            RunFtCycle {
                publish: 5,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 5,
                checkpoint: true,
            },
            RunFtCycle {
                publish: 0,
                checkpoint: true,
            },
        ],
    )
    .unwrap();
}

/// Checkpoint, delete+recreate stream, then restart. Replay should fail
/// because the committed sequence numbers no longer exist in the new stream.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn ft_stream_deletion_and_recreation(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_ft_default(
        engine,
        &[
            StartNats,
            CreateStream,
            // Round 1: publish 5 records, consume and checkpoint.
            RunFtCycle {
                publish: 5,
                checkpoint: true,
            },
            // Round 2: publish 5 more, consume but do NOT checkpoint.
            RunFtCycle {
                publish: 5,
                checkpoint: false,
            },
            // Delete and recreate the stream: all old messages are gone.
            DeleteStream,
            CreateStream,
            // Restart: FT framework tries to replay uncommitted sequences,
            // but they don't exist in the fresh stream -> fatal startup error.
            ExpectStartupFatal,
        ],
    );
}

/// Checkpoint, delete+recreate stream, publish new data, and restart.
/// Even with a fully checkpointed round, the checkpoint resume sequence no
/// longer matches the recreated stream and startup should fail fast.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn ft_stream_deletion_after_full_checkpoint(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_ft_default(
        engine,
        &[
            StartNats,
            CreateStream,
            // Round 1: publish and checkpoint everything.
            RunFtCycle {
                publish: 5,
                checkpoint: true,
            },
            // Delete and recreate stream, but everything was checkpointed,
            // so nothing needs replaying.
            DeleteStream,
            CreateStream,
            // Resume metadata points at old stream sequence space; startup fails fatally.
            ExpectStartupFatal,
        ],
    );
}

// ---------------------------------------------------------------------------
// Startup Behavior
// ---------------------------------------------------------------------------

/// Startup should enter retrying error mode when the server is up but the
/// configured stream has not been created yet.
#[engine_test(requires(Storage, FaultTolerance), services(Nats))]
pub fn ft_startup_retries_when_stream_missing(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_ft_default(
        engine,
        &[
            StartNats,
            // Intentionally skip CreateStream to force startup retry mode.
            ExpectStartupRetrying,
        ],
    );
}

// ---------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------

pub(crate) fn check_output_pipeline_end_to_end(
    engine: &dyn PipelineTestEngine,
) -> anyhow::Result<()> {
    init_test_logger();

    let nats = NatsFixture::start()?;
    nats.create_stream()?;

    // Two inserts followed by a delete of the first record.
    let input_file = NamedTempFile::new()?;
    input_file.as_file().write_all(
        br#"{"insert":{"id":1,"b":true,"s":"first"}}
{"insert":{"id":2,"b":false,"s":"second"}}
{"delete":{"id":1,"b":true,"s":"first"}}
"#,
    )?;

    let config = serde_json::from_value(json!({
      "name": "test",
      "workers": 4,
      "inputs": {
        "file1": {
          "paused": true,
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
              "update_format": "insert_delete"
            }
          }
        }
      },
      "outputs": {
        "test_output1": {
          "stream": "test_output1",
          "transport": {
            "name": "nats_output",
            "config": {
              "connection_config": {
                "server_url": nats.server_url(),
              },
              "subject": SUBJECT_NAME
            }
          },
          "format": {
            "name": "json",
            "config": {
              "update_format": "insert_delete"
            }
          }
        }
      }
    }))?;

    let (err_sender, err_receiver) = crossbeam::channel::unbounded();
    let controller = engine.controller(
        &TestCircuit::identity(relation()),
        &config,
        Box::new(move |e, _| {
            err_sender
                .send(format!("nats_output_test: error: {e}"))
                .unwrap()
        }),
    )?;

    controller.start();
    controller.start_input_endpoint("file1")?;

    wait("the output of the three input records", || {
        controller.pipeline_complete() || !err_receiver.is_empty()
    })?;
    // Nothing publishes to the stream after the stop.
    controller.stop()?;
    assert!(
        err_receiver.is_empty(),
        "pipeline reported errors: {:?}",
        err_receiver.try_iter().collect::<Vec<_>>()
    );
    let messages = nats.messages()?;

    // The test circuit materializes the input zset: the batch the encoder
    // sees is the net change of the view, so `+1, +2, -1` collapses to the
    // single record `+2`, which the encoder emits in one buffer.
    assert_eq!(
        messages.len(),
        1,
        "the net change of one record must arrive as one message, got: {:?}",
        messages
            .iter()
            .map(|m| String::from_utf8_lossy(&m.payload).to_string())
            .collect::<Vec<_>>()
    );
    let record: serde_json::Value = serde_json::from_slice(&messages[0].payload)?;
    assert_eq!(record["insert"]["s"], "second");
    let message_id = messages[0]
        .headers
        .get(async_nats::header::NATS_MESSAGE_ID)
        .expect("message must carry a Nats-Msg-Id header")
        .as_str();
    assert!(
        message_id.len() <= MAX_MESSAGE_ID_LEN && message_id.matches('-').count() == 2,
        "unexpected message id shape: {message_id}"
    );
    Ok(())
}

/// A controller runner whose connector checks the server every second, and gives
/// up after one failed retry.
pub(crate) fn fatal_runner(engine: &dyn PipelineTestEngine) -> AnyResult<NatsControllerRunner<'_>> {
    let overrides = json!({"inactivity_timeout": "1s", "retry_max_attempts": 1});
    Ok(NatsControllerRunner::new(engine)?.with_connector_overrides(overrides))
}

/// Controller shutdown also has to join cleanup detached by an earlier Pause.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn controller_stop_after_pause_waits_for_consumer_delete(engine: &dyn PipelineTestEngine) {
    test_controller_stop_waits_for_delete(engine, true, false).unwrap();
}

/// A removed reader's cleanup is still part of controller shutdown.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn controller_stop_after_disconnect_waits_for_consumer_delete(engine: &dyn PipelineTestEngine) {
    test_controller_stop_waits_for_delete(engine, false, true).unwrap();
}

pub(crate) fn test_controller_stop_waits_for_delete(
    engine: &dyn PipelineTestEngine,
    pause_first: bool,
    disconnect_first: bool,
) -> AnyResult<()> {
    use NatsControllerAction::*;
    // The time after which the connector gives a delete up.
    let overrides = json!({"connection_config": {"request_timeout": "2s"}});
    run_nats_controller_test(
        NatsControllerRunner::new(engine)?.with_connector_overrides(overrides),
        &[
            StartNats,
            CreateStream,
            StopWaitsForHeldDelete {
                pause_first,
                disconnect_first,
            },
        ],
    )
}
