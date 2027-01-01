use crate::{
    test::{engine_test, init_test_logger, parser, published_schema},
    transport::{
        InputReader, TransportInputEndpoint,
        nats::{
            NatsInputEndpoint,
            input::test::{
                jetstream_proxy::ProxyFaults,
                util::{
                    NatsFixture, STREAM_NAME, SUBJECT_NAME, abandoned_consumers, patient_timeout,
                },
            },
        },
    },
};
use anyhow::{Context as _, Result as AnyResult, anyhow, ensure};
use feldera_adapterlib::test::{
    ConnectorTestEngine, InputOptions, MockInputConsumer, TestCollection, Updates, completes, wait,
};
use feldera_storage::tokio::TOKIO;
use feldera_types::{
    adapter_stats::ConnectorHealthStatus,
    program_schema::{ColumnType, Field, Relation},
};
use futures::future::BoxFuture;
use serde_json::{Value as JsonValue, json};
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Mutex},
};

/// The table that each case reads the stream into.
pub fn relation() -> Relation {
    Relation::new(
        "nats_input".into(),
        vec![
            Field::new("s".into(), ColumnType::varchar(false)),
            Field::new("b".into(), ColumnType::boolean(false)),
            Field::new("i".into(), ColumnType::bigint(false)),
        ],
        false,
        BTreeMap::new(),
    )
}

/// Atomic actions for the declarative cases of these tests.
///
/// Each test is expressed as a sequence of actions executed by
/// [`run_nats_mock_test`]. An action that waits names the event that it waits
/// for, never a duration. It fails at once if the connector reports an error
/// that the test does not expect.
#[derive(Clone, Debug)]
pub(crate) enum NatsMockAction {
    /// Start a NATS server with a proxy in front of it. Connectors connect to
    /// the proxy; the runner's own requests go to the server.
    StartNats,
    /// Kill the server. The proxy then closes each connection.
    KillServer,
    /// Replace the server with a new one, whose stream holds `n` records from
    /// its start. Connectors reach the new server once the records are there.
    ReplaceServer(usize),
    /// Replace the faults that the proxy injects.
    SetFaults(ProxyFaults),

    /// Create the JetStream stream (hardcoded stream="str", subject="sub").
    CreateStream,
    /// Delete the stream via the JetStream API.
    DeleteStream,
    /// Purge all messages from the JetStream stream.
    PurgeStream,
    /// Publish `n` deterministic records using the runner's auto-increment counter.
    /// Record `i` is `{"s": "msg{i}", "b": i % 2 == 0, "i": i}`.
    ///
    /// Records are appended to the runner's 1-based `published` vec so that
    /// `published[seq]` is the record with JetStream sequence number `seq`.
    Publish(usize),

    /// Open a connector with the configuration of the test.
    CreatePipeline,
    /// Assert that the connector rejects the configuration of the test with an
    /// error that includes the text.
    CreatePipelineFails(&'static str),
    /// Call `endpoint.extend()` to start reading.
    Extend,
    /// Call `endpoint.pause()` to stop ingest/retry loop.
    Pause,
    /// Issue a replay for the half-open JetStream sequence range `[start, end)`.
    ///
    /// JetStream sequences are 1-based (first message = sequence 1), and
    /// the runner's `published` vec uses the same numbering, so sequence `s`
    /// is simply `published[s]`.
    Replay { start: u64, end: u64 },
    /// Call `endpoint.queue()` once, without waiting for the step.
    Queue,
    /// Call `endpoint.queue()` and wait until the connector has completed that
    /// step. The connector handles commands in order, so it has then completed
    /// everything the test asked for before, and has flushed what it received.
    CompleteStep,
    /// Disconnect the endpoint, wait until its worker has exited, and assert
    /// that it reported no error since the last expected one.
    Disconnect,
    /// Like `Disconnect`, but drops the endpoint instead of disconnecting it,
    /// which the worker reports as a fatal error.
    DropEndpoint,

    /// Queue repeatedly until `n` total records have been flushed to the collection.
    WaitForRecords(usize),
    /// Wait until `n` records have been flushed to the collection by replay.
    /// Unlike `WaitForRecords`, this does not call `endpoint.queue()`:
    /// replay flushes records directly via `buffer.flush()`.
    WaitForReplayedRecords(usize),
    /// Wait for the next unhealthy report, which the connector makes each time
    /// that it is about to retry, and assert that it includes the text.
    WaitForUnhealthy(&'static str),
    /// Wait for the next unhealthy report, and assert that it announces a retry
    /// after this number of seconds, plus up to a quarter of jitter.
    WaitForRetryDelay(u32),
    /// Wait until the connector is healthy again after a retry.
    WaitForHealthy,
    /// Wait for a fatal error, and assert that it includes the text.
    WaitForFatalError(&'static str),
    /// Assert that the connector made exactly these unhealthy reports, by a text that each
    /// includes, since the last one that the test accounted for.
    ///
    /// For the reports before a fatal error: `WaitForUnhealthy` fails if that error comes first.
    AssertUnhealthyReports(&'static [&'static str]),
    /// Wait until the connector has passed `n` more health checks, which it
    /// makes whenever no message arrives within the inactivity timeout.
    WaitForHealthChecks(usize),
    /// Wait until the connector has connected to the proxy.
    WaitForConnection,
    /// Wait until the proxy holds a request, as its faults say.
    WaitForHeldRequest,
    /// Wait until the server has exactly `n` consumers on the stream, and the
    /// connector's counters of created and deleted consumers agree.
    WaitForConsumers(usize),

    /// Run a second connector with the same configuration, but with a retry
    /// interval of a second, until it has retried twice. If the connector under
    /// test were still retrying, it would have done so by then.
    LetAnotherConnectorRetry,
    /// Assert that the connector has not reported unhealthy since the last
    /// `CompleteStep` or awaited unhealthy report.
    AssertNoUnhealthyReport,

    /// Verify that `count` output records starting at `output_index` match
    /// the corresponding published records. The NATS sequence is derived
    /// automatically (`output_index + 1`), since `published` is 1-based.
    VerifyRecords { output_index: usize, count: usize },
    /// Verify that the output records starting at `output_index` match
    /// the published records starting at JetStream sequence `nats_seq`.
    ///
    /// `output_index` is a 0-based index into the rows flushed to the collection.
    /// `nats_seq` is a 1-based JetStream sequence number that indexes
    /// directly into the runner's `published` vec.
    VerifyOutputSlice {
        output_index: usize,
        nats_seq: usize,
        count: usize,
    },
    /// Assert that the collection holds exactly `n` flushed records (no waiting).
    AssertRecordCount(usize),
    /// Assert that every consumer on the stream is named `<prefix>_<suffix>`.
    AssertConsumerNamesStartWith(&'static str),
    /// Delete every consumer on the stream through the JetStream API, once each
    /// has a pull request waiting: the server reports the deletion only to
    /// those.
    DeleteConsumers,
    /// Assert that the worker had deleted, or given up to delete, each consumer
    /// that it created by the time it exited.
    AssertNoConsumerAbandonedAtExit,
}

/// An error that a connector reported.
#[derive(Clone, Debug)]
struct ReportedError {
    is_fatal: bool,
    text: String,
}

/// A connector under test, with the mock consumer and the collection it feeds.
struct MockPipeline {
    /// `None` once the test has dropped the endpoint.
    reader: Option<Box<dyn InputReader>>,
    /// Completes when the worker has exited. `None` once the test has awaited it.
    completion: Option<BoxFuture<'static, ()>>,
    consumer: MockInputConsumer,
    collection: Box<dyn TestCollection>,
    errors: Arc<Mutex<Vec<ReportedError>>>,
    /// Number of `queue()` calls. The connector answers each one.
    queued_steps: usize,
    /// Number of unhealthy reports that the test has accounted for.
    seen_unhealthy_reports: usize,
    /// See [`abandoned_consumers`]. Set when the worker has exited.
    abandoned_at_exit: Option<f64>,
}

impl MockPipeline {
    /// Opens a connector with the NATS configuration `config`.
    fn open(engine: &dyn ConnectorTestEngine, config: JsonValue) -> AnyResult<Self> {
        println!("Config:\n{config:#}");
        let endpoint = NatsInputEndpoint::new(serde_json::from_value(config)?, Arc::default())?
            .with_cleanup_timeout(patient_timeout());

        let collection = engine.input_collection(&relation(), &InputOptions::default())?;
        let format = json!({"name": "json", "config": {"update_format": "raw"}});
        let parser = parser(collection.as_ref(), &serde_json::from_value(format)?);
        let consumer = MockInputConsumer::new();
        let errors = Arc::new(Mutex::new(Vec::new()));
        consumer.on_error(Some(Box::new({
            let errors = errors.clone();
            move |is_fatal, error| {
                errors.lock().unwrap().push(ReportedError {
                    is_fatal,
                    text: format!("{error:#}"),
                })
            }
        })));
        let reader = endpoint.open(
            Box::new(consumer.clone()),
            Box::new(parser),
            relation(),
            None,
        )?;
        Ok(Self {
            completion: reader.take_completion(),
            reader: Some(reader),
            consumer,
            collection,
            errors,
            queued_steps: 0,
            seen_unhealthy_reports: 0,
            abandoned_at_exit: None,
        })
    }

    fn reader(&self) -> &dyn InputReader {
        self.reader.as_deref().expect("the endpoint was dropped")
    }

    fn queue(&mut self) {
        self.reader().queue(false);
        self.queued_steps += 1;
    }

    fn errors(&self) -> Vec<ReportedError> {
        self.errors.lock().unwrap().clone()
    }

    fn ensure_no_errors(&self, when: &str) -> AnyResult<()> {
        let errors = self.errors();
        ensure!(errors.is_empty(), "unexpected errors {when}: {errors:?}");
        Ok(())
    }

    /// Waits until `condition` holds. Fails as soon as the connector reports an
    /// error.
    fn wait(&mut self, what: &str, mut condition: impl FnMut(&mut Self) -> bool) -> AnyResult<()> {
        let result = wait(what, || condition(self) || !self.errors().is_empty());
        self.ensure_no_errors(&format!("while waiting for {what}"))?;
        result.map_err(|timeout| {
            anyhow!(
                "{timeout}; {} records arrived; health reports: {:?}",
                self.collection.len(),
                self.consumer.state().health
            )
        })
    }

    /// The descriptions of the unhealthy reports so far.
    fn unhealthy_reports(&self) -> Vec<String> {
        self.consumer
            .state()
            .health
            .iter()
            .filter(|health| matches!(health.status, ConnectorHealthStatus::Unhealthy))
            .map(|health| health.description.clone().unwrap_or_default())
            .collect()
    }

    fn next_unhealthy_report(&mut self) -> AnyResult<String> {
        let index = self.seen_unhealthy_reports;
        self.wait("an unhealthy report", |pipeline| {
            pipeline.unhealthy_reports().len() > index
        })?;
        self.seen_unhealthy_reports += 1;
        Ok(self.unhealthy_reports().swap_remove(index))
    }

    fn is_healthy_again(&self) -> bool {
        let state = self.consumer.state();
        let last = state.health.last();
        last.is_some_and(|health| matches!(health.status, ConnectorHealthStatus::Healthy))
    }

    fn complete_step(&mut self) -> AnyResult<()> {
        self.queue();
        self.wait("the end of the step", |pipeline| {
            pipeline.consumer.state().n_extended == pipeline.queued_steps
        })?;
        self.seen_unhealthy_reports = self.unhealthy_reports().len();
        Ok(())
    }

    /// Waits for a fatal error, and forgets it, so that a later one is
    /// unexpected.
    fn take_fatal_error(&mut self) -> AnyResult<String> {
        let is_failed = |errors: Vec<ReportedError>| errors.iter().any(|error| error.is_fatal);
        wait("a fatal error", || is_failed(self.errors()))?;
        let errors = std::mem::take(&mut *self.errors.lock().unwrap());
        ensure!(errors.len() == 1, "more than the fatal error: {errors:?}");
        Ok(errors[0].text.clone())
    }

    /// The value of the connector's own metric `name`. The connector updates
    /// its counts of creates and deletes when the server answers the request.
    fn metric(consumer: &MockInputConsumer, name: &str) -> f64 {
        consumer
            .custom_metric(name)
            .unwrap_or_else(|| panic!("the connector has no metric '{name}'"))
    }

    fn disconnect(&mut self) -> AnyResult<()> {
        self.reader().disconnect();
        self.await_exit()?;
        self.ensure_no_errors("before the exit")
    }

    /// Waits until the worker has exited, so that nothing reads the stream any
    /// more.
    fn await_exit(&mut self) -> AnyResult<()> {
        let completion = self
            .completion
            .take()
            .context("the connector has already ended")?;
        let consumer = self.consumer.clone();
        let abandoned = completes("the exit of the worker", async move {
            completion.await;
            abandoned_consumers(|name| Self::metric(&consumer, name))
        });
        self.abandoned_at_exit = Some(TOKIO.block_on(abandoned));
        ensure!(
            !self.consumer.state().eoi,
            "a NATS connector must never signal the end of the input"
        );
        Ok(())
    }
}

/// Runs the actions of one test.
struct NatsMockRunner<'a> {
    engine: &'a dyn ConnectorTestEngine,
    /// See [`nats_config`].
    overrides: JsonValue,
    nats: Option<NatsFixture>,
    /// Published records, 1-indexed to match JetStream sequence numbers.
    /// `published[seq]` is the record with JetStream sequence number `seq`.
    /// Index 0 is a dummy sentinel and must never be accessed.
    published: Vec<JsonValue>,
    pipeline: Option<MockPipeline>,
}

impl<'a> NatsMockRunner<'a> {
    fn new(engine: &'a dyn ConnectorTestEngine, overrides: JsonValue) -> Self {
        Self {
            engine,
            overrides,
            nats: None,
            published: vec![JsonValue::Null],
            pipeline: None,
        }
    }

    fn nats(&self) -> &NatsFixture {
        self.nats
            .as_ref()
            .expect("StartNats must be called before this action")
    }

    fn pipeline(&mut self) -> &mut MockPipeline {
        self.pipeline
            .as_mut()
            .expect("CreatePipeline must be called before this action")
    }

    /// Opens a connector to the proxy, or to an address that refuses
    /// connections if the test runs no server.
    fn open_pipeline(&self, overrides: &JsonValue) -> AnyResult<MockPipeline> {
        let url = self
            .nats
            .as_ref()
            .map_or("nats://127.0.0.1:1", |nats| nats.proxy.url());
        MockPipeline::open(self.engine, nats_config(url, overrides))
    }

    /// Adds the next `count` records to `published`, and returns them.
    fn next_records(&mut self, count: usize) -> Vec<JsonValue> {
        let start = self.published.len();
        self.published.extend(
            (start..start + count)
                .map(|i| json!({"s": format!("msg{i}"), "b": i % 2 == 0, "i": i as i64})),
        );
        self.published[start..].to_vec()
    }

    /// Returns the rows that the collection received at the positions in `range`, with their
    /// weights.
    fn received(&mut self, range: Range<usize>) -> Updates {
        let updates = self.pipeline().collection.updates().unwrap();
        let indices: Vec<u32> = range.clone().map(|index| index as u32).collect();
        updates
            .take(&indices, updates.weights()[range].to_vec())
            .unwrap()
    }

    /// Returns the published records with the JetStream sequence numbers in `sequences`, each
    /// inserted once.
    fn published(&self, sequences: Range<usize>) -> Updates {
        let rows: Vec<String> = self.published[sequences]
            .iter()
            .map(|record| record.to_string())
            .collect();
        let rows: Vec<(i64, &str)> = rows.iter().map(|row| (1, row.as_str())).collect();
        Updates::from_json(published_schema(&relation()), &rows).unwrap()
    }

    fn verify_output(&mut self, output_index: usize, nats_seq: usize, count: usize) {
        let flushed = self.pipeline().collection.len();
        assert!(
            flushed >= output_index + count,
            "expected at least {} flushed records, got {flushed}",
            output_index + count,
        );
        assert_eq!(
            self.received(output_index..output_index + count),
            self.published(nats_seq..nats_seq + count),
            "Record mismatch: output[{output_index}..] vs published[{nats_seq}..]",
        );
    }

    fn wait_for_consumers(&self, count: usize) -> AnyResult<()> {
        let consumer = &self
            .pipeline
            .as_ref()
            .expect("CreatePipeline first")
            .consumer;
        let metric = |name| MockPipeline::metric(consumer, name);
        let mut last_seen = Ok((Vec::new(), 0.0));
        wait(&format!("{count} consumers"), || {
            last_seen = self.nats().consumers().map(|consumers| {
                let names: Vec<String> = consumers.into_iter().map(|info| info.name).collect();
                let connector_count = metric("input_connector_nats_consumers_created_total")
                    - metric("input_connector_nats_consumers_deleted_total");
                (names, connector_count)
            });
            match &last_seen {
                Ok((names, connector_count)) => {
                    names.len() == count && *connector_count == count as f64
                }
                Err(_) => true,
            }
        })
        .map_err(|timeout| {
            anyhow!(
                "{timeout}; the server's consumers and the connector's own count: {last_seen:?}"
            )
        })?;
        last_seen.map(|_| ())
    }

    fn assert_consumer_names_start_with(&self, prefix: &str) -> AnyResult<()> {
        let consumers = self.nats().consumers()?;
        assert!(!consumers.is_empty(), "no consumers on the stream");
        let expected = format!("{prefix}_");
        for info in &consumers {
            assert!(
                info.name.starts_with(&expected),
                "Consumer '{}' is not named '{expected}<suffix>'",
                info.name
            );
        }
        Ok(())
    }

    fn let_another_connector_retry(&self) -> AnyResult<()> {
        let mut overrides = self.overrides.clone();
        merge(
            &mut overrides,
            &json!({"retry_interval": "1s", "retry_max_interval": "1s"}),
        );
        let mut other = self.open_pipeline(&overrides)?;
        other.reader().extend();
        const FIRST_FAILURE_AND_RETRIES: usize = 3;
        for _ in 0..FIRST_FAILURE_AND_RETRIES {
            other.next_unhealthy_report()?;
        }
        other.disconnect()
    }

    fn exec(&mut self, action: &NatsMockAction) -> AnyResult<()> {
        use NatsMockAction::*;
        match action {
            StartNats => self.nats = Some(NatsFixture::start()?),
            KillServer => self.nats.as_mut().context("StartNats first")?.kill_server(),
            ReplaceServer(count) => {
                self.published.truncate(1);
                let records = self.next_records(*count);
                let nats = self.nats.as_mut().context("StartNats first")?;
                nats.replace_server(&records)?;
            }
            SetFaults(faults) => self.nats().proxy.set_faults(faults.clone()),
            CreateStream => self.nats().create_stream()?,
            DeleteStream => self.nats().delete_stream()?,
            PurgeStream => self.nats().purge_stream()?,
            Publish(count) => {
                let records = self.next_records(*count);
                self.nats().publish(&records)?;
            }
            CreatePipeline => self.pipeline = Some(self.open_pipeline(&self.overrides)?),
            CreatePipelineFails(needle) => {
                let error = self
                    .open_pipeline(&self.overrides)
                    .err()
                    .context("the connector accepted an invalid configuration")?;
                assert_contains(&format!("{error:#}"), needle);
            }
            Extend => self.pipeline().reader().extend(),
            Pause => self.pipeline().reader().pause(),
            Replay { start, end } => {
                let metadata = json!({"sequence_numbers": {"start": start, "end": end}});
                let reader = self.pipeline().reader();
                reader.replay(metadata, rmpv::Value::Nil);
            }
            Queue => self.pipeline().queue(),
            CompleteStep => self.pipeline().complete_step()?,
            Disconnect => self.pipeline().disconnect()?,
            DropEndpoint => {
                self.pipeline().reader = None;
                self.pipeline().await_exit()?;
                assert_contains(&self.pipeline().take_fatal_error()?, "sender disconnected");
            }
            WaitForRecords(count) => self.pipeline().wait("the records", |pipeline| {
                pipeline.queue();
                pipeline.collection.len() >= *count
            })?,
            WaitForReplayedRecords(count) => {
                self.pipeline().wait("the replayed records", |pipeline| {
                    pipeline.collection.len() >= *count
                })?
            }
            WaitForUnhealthy(needle) => {
                assert_contains(&self.pipeline().next_unhealthy_report()?, needle);
            }
            WaitForRetryDelay(nominal_secs) => {
                let report = self.pipeline().next_unhealthy_report()?;
                let nominal_secs = f64::from(*nominal_secs);
                let delay_secs = announced_retry_delay_secs(&report);
                assert!(
                    (nominal_secs..=nominal_secs * 1.25).contains(&delay_secs),
                    "the retry delay is not {nominal_secs}s: {report}"
                );
            }
            WaitForHealthy => self
                .pipeline()
                .wait("a healthy report", |pipeline| pipeline.is_healthy_again())?,
            WaitForFatalError(needle) => {
                assert_contains(&self.pipeline().take_fatal_error()?, needle);
            }
            // The connector sends the request of the next check once it has
            // passed these.
            WaitForHealthChecks(count) => self.nats().proxy.wait_for_stream_infos(count + 1)?,
            WaitForConnection => self.nats().proxy.wait_for_connection()?,
            WaitForHeldRequest => self.nats().proxy.wait_for_held_request()?,
            WaitForConsumers(count) => self.wait_for_consumers(*count)?,
            LetAnotherConnectorRetry => self.let_another_connector_retry()?,
            AssertUnhealthyReports(needles) => {
                let pipeline = self.pipeline();
                let reports = pipeline.unhealthy_reports();
                let new_reports = &reports[pipeline.seen_unhealthy_reports..];
                assert_eq!(new_reports.len(), needles.len(), "{new_reports:?}");
                for (report, needle) in new_reports.iter().zip(*needles) {
                    assert_contains(report, needle);
                }
                pipeline.seen_unhealthy_reports = reports.len();
            }
            AssertNoUnhealthyReport => self.exec(&AssertUnhealthyReports(&[]))?,
            VerifyRecords {
                output_index,
                count,
            } => self.verify_output(*output_index, output_index + 1, *count),
            VerifyOutputSlice {
                output_index,
                nats_seq,
                count,
            } => self.verify_output(*output_index, *nats_seq, *count),
            AssertRecordCount(count) => {
                let received = self.pipeline().collection.len();
                assert_eq!(received, *count, "wrong number of records");
            }
            AssertConsumerNamesStartWith(prefix) => {
                self.assert_consumer_names_start_with(prefix)?
            }
            DeleteConsumers => {
                let nats = self.nats();
                wait("a pull request of each consumer", || {
                    let consumers = nats.consumers().unwrap();
                    !consumers.is_empty() && consumers.iter().all(|info| info.num_waiting > 0)
                })?;
                nats.delete_consumers()?;
            }
            AssertNoConsumerAbandonedAtExit => {
                let abandoned = self.pipeline().abandoned_at_exit;
                let abandoned = abandoned.context("the connector has not ended")?;
                assert!(
                    abandoned <= 0.0,
                    "the worker exited before the cleanup of {abandoned} consumers"
                );
            }
        }
        Ok(())
    }
}

#[track_caller]
fn assert_contains(text: &str, needle: &str) {
    assert!(text.contains(needle), "expected '{needle}' in: {text}");
}

/// The delay in seconds before the next retry, from an unhealthy report such as
/// `NATS input failed, will retry in 1.5s: ..`.
fn announced_retry_delay_secs(report: &str) -> f64 {
    let delay = ["will retry in ", "next attempt in ", "retrying in "]
        .iter()
        .find_map(|label| Some(report.split_once(label)?.1.split_once("s: ")?.0))
        .unwrap_or_else(|| panic!("no retry delay in: {report}"));
    delay
        .parse()
        .unwrap_or_else(|error| panic!("bad retry delay '{delay}' ({error}) in: {report}"))
}

/// Runs `actions` on a connector whose configuration is [`nats_config`] with
/// `overrides`.
pub(crate) fn run_nats_mock_test(
    engine: &dyn ConnectorTestEngine,
    overrides: JsonValue,
    actions: &[NatsMockAction],
) {
    init_test_logger();

    let mut runner = NatsMockRunner::new(engine, overrides);
    for (i, action) in actions.iter().enumerate() {
        println!("--- action {i}: {action:?} ---");
        runner
            .exec(action)
            .unwrap_or_else(|error| panic!("action {i}, {action:?}, failed: {error:#}"));
    }
}

/// Adds the settings of `overrides` to those of `config`, and replaces the ones
/// that both have.
fn merge(config: &mut JsonValue, overrides: &JsonValue) {
    match (config, overrides) {
        (JsonValue::Object(config), JsonValue::Object(overrides)) => {
            for (key, value) in overrides {
                merge(config.entry(key.clone()).or_insert(JsonValue::Null), value);
            }
        }
        (config, overrides) => *config = overrides.clone(),
    }
}

/// The configuration of a connector that reads [`STREAM_NAME`] at `nats_url`,
/// with `overrides` on top.
///
/// By default no timeout ends on a slow machine, so the connector fails only if
/// the test makes it, and then retries every second.
pub(crate) fn nats_config(nats_url: &str, overrides: &JsonValue) -> JsonValue {
    let patient = format!("{}ms", patient_timeout().as_millis());
    let mut config = json!({
        "connection_config": {
            "server_url": nats_url,
            "connection_timeout": patient,
            "request_timeout": patient,
        },
        "stream_name": STREAM_NAME,
        "inactivity_timeout": patient,
        "retry_interval": "1s",
        "retry_max_interval": "1s",
        "consumer_config": {
            "deliver_policy": "All",
            "filter_subjects": [SUBJECT_NAME],
        },
    });
    merge(&mut config, overrides);
    config
}

/// The settings of a connector that notices within seconds that its server was
/// killed. The kill leaves the health check without an answer, so only the
/// request timeout can end it. On a slow machine that timeout can also cause
/// earlier unhealthy reports.
fn notices_dead_server() -> JsonValue {
    json!({
        "inactivity_timeout": "1s",
        "connection_config": {"request_timeout": "2s"},
    })
}

/// The settings of a connector whose every attempt fails, because the server
/// has no such stream.
fn missing_stream() -> JsonValue {
    json!({"stream_name": "missing_stream"})
}

// ---------------------------------------------------------------------------
// Basic Ingestion and Lifecycle
// ---------------------------------------------------------------------------

/// Records published before the endpoint starts arrive in order.
#[engine_test(services(Nats))]
pub fn basic_input_consumption(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(2),
            CreatePipeline,
            Extend,
            WaitForRecords(2),
            VerifyRecords {
                output_index: 0,
                count: 2,
            },
            AssertRecordCount(2),
            Disconnect,
        ],
    );
}

// ---------------------------------------------------------------------------
// Retry and Recovery
// ---------------------------------------------------------------------------

/// Connector should enter retrying ERROR state, then recover automatically
/// once the server and stream become available again.
#[engine_test(services(Nats))]
pub fn resume_after_server_becomes_available(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        notices_dead_server(),
        &[
            StartNats,
            CreateStream,
            Publish(1),
            CreatePipeline,
            Extend,
            WaitForRecords(1),
            KillServer,
            // The reader fails, and then an attempt to reconnect.
            WaitForUnhealthy("NATS input"),
            WaitForUnhealthy("NATS input"),
            // The connector resumes at sequence 2.
            ReplaceServer(5),
            WaitForRecords(5),
            VerifyRecords {
                output_index: 0,
                count: 5,
            },
            AssertRecordCount(5),
            WaitForHealthy,
            Disconnect,
        ],
    );
}

/// PAUSE should stop the retry loop while in ERROR state; RESUME should restart
/// retries and eventually ingest when availability is restored.
#[engine_test(services(Nats))]
pub fn pause_during_retry_loop(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        notices_dead_server(),
        &[
            StartNats,
            CreateStream,
            Publish(1),
            CreatePipeline,
            Extend,
            WaitForRecords(1),
            KillServer,
            WaitForUnhealthy("NATS input"),
            Pause,
            CompleteStep,
            LetAnotherConnectorRetry,
            AssertNoUnhealthyReport,
            Extend,
            WaitForUnhealthy("will retry in 1s"),
            ReplaceServer(4),
            WaitForRecords(4),
            AssertRecordCount(4),
            Disconnect,
        ],
    );
}

/// The connector reports each failed retry while NATS is down, and none of
/// them is an error.
#[engine_test(services(Nats))]
pub fn retry_loop_when_server_unavailable(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        notices_dead_server(),
        &[
            StartNats,
            CreateStream,
            Publish(1),
            CreatePipeline,
            Extend,
            WaitForRecords(1),
            KillServer,
            WaitForUnhealthy("NATS input"),
            WaitForUnhealthy("NATS input"),
            WaitForUnhealthy("NATS input"),
            Disconnect,
        ],
    );
}

/// A reader that fails while the connector pauses must not make the connector
/// retry after the next Extend.
#[engine_test(services(Nats))]
pub fn no_stale_error_after_pause_extend(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({"inactivity_timeout": "1s"}),
        &[
            StartNats,
            CreateStream,
            Publish(1),
            CreatePipeline,
            Extend,
            WaitForRecords(1),
            // The pause waits for the reader, which is in a health check. The
            // probe and its fallback then fail.
            SetFaults(ProxyFaults {
                hold_stream_infos: true,
                ..Default::default()
            }),
            WaitForHeldRequest,
            Pause,
            SetFaults(ProxyFaults {
                reject_stream_infos: 2,
                ..Default::default()
            }),
            CompleteStep,
            Extend,
            Publish(2),
            WaitForRecords(3),
            AssertNoUnhealthyReport,
            AssertRecordCount(3),
            Disconnect,
        ],
    );
}

/// The health checks of a healthy but quiet stream do not make the connector
/// retry, and it still receives messages after them.
#[engine_test(services(Nats))]
pub fn quiet_but_healthy_no_false_alarm(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({"inactivity_timeout": "1s"}),
        &[
            StartNats,
            CreateStream,
            Publish(1),
            CreatePipeline,
            Extend,
            WaitForRecords(1),
            WaitForHealthChecks(2),
            Publish(2),
            WaitForRecords(3),
            VerifyRecords {
                output_index: 1,
                count: 2,
            },
            AssertRecordCount(3),
            AssertNoUnhealthyReport,
            Disconnect,
        ],
    );
}

/// A server outage shorter than the inactivity timeout is not an error, and the
/// connector resumes after the last record that it read.
#[engine_test(services(Nats))]
pub fn mid_run_server_restart_recovers_no_fatal(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(1),
            CreatePipeline,
            Extend,
            WaitForRecords(1),
            KillServer,
            ReplaceServer(5),
            WaitForRecords(5),
            VerifyRecords {
                output_index: 0,
                count: 5,
            },
            Disconnect,
        ],
    );
}

/// The configured inactivity timeout triggers the health check that notices an
/// outage.
#[engine_test(services(Nats))]
pub fn inactivity_timeout_config_is_honored(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({"inactivity_timeout": "1s"}),
        &[
            StartNats,
            CreateStream,
            Publish(1),
            CreatePipeline,
            Extend,
            WaitForRecords(1),
            SetFaults(ProxyFaults {
                reject_stream_infos: usize::MAX,
                ..Default::default()
            }),
            WaitForUnhealthy("stalled for 1s"),
            Disconnect,
        ],
    );
}

/// Startup does not fail when the server refuses the connection: the connector
/// retries.
#[engine_test(services(Nats))]
pub fn connection_refused_enters_retry_loop(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            CreatePipeline,
            Extend,
            WaitForUnhealthy("Failed to connect to NATS server"),
            Pause,
            Disconnect,
        ],
    );
}

/// Startup keeps retrying while the server refuses connections.
#[engine_test(services(Nats))]
pub fn startup_connection_refused_retries_repeatedly(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            CreatePipeline,
            Extend,
            WaitForUnhealthy("will retry in 1s"),
            WaitForUnhealthy("retry #1 failed"),
            WaitForUnhealthy("retry #2 failed"),
            Disconnect,
        ],
    );
}

// ---------------------------------------------------------------------------
// Consumer Lifecycle
// ---------------------------------------------------------------------------

/// Without a configured name, consumers are named after the table.
#[engine_test(services(Nats))]
pub fn consumer_name_defaults_to_table_prefix(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(1),
            CreatePipeline,
            Extend,
            WaitForRecords(1),
            AssertConsumerNamesStartWith("nats_input"),
            Disconnect,
        ],
    );
}

/// Test that missing stream enters retry loop instead of failing pipeline open.
#[engine_test(services(Nats))]
pub fn stream_not_found_enters_retry_loop(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        missing_stream(),
        &[
            StartNats,
            CreatePipeline,
            Extend,
            WaitForUnhealthy("Failed to get stream 'missing_stream'"),
            Pause,
            Disconnect,
        ],
    );
}

/// A configured consumer name is sanitized and used as the prefix.
#[engine_test(services(Nats))]
pub fn consumer_name_uses_sanitized_configured_prefix(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({"consumer_config": {"name": "orders.v1 reader"}}),
        &[
            StartNats,
            CreateStream,
            Publish(1),
            CreatePipeline,
            Extend,
            WaitForRecords(1),
            AssertConsumerNamesStartWith("orders_v1_reader"),
            Disconnect,
        ],
    );
}

/// The connection timeout ends an attempt to connect to a server that accepts
/// the connection and says nothing.
#[engine_test(services(Nats))]
pub fn connection_timeout(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({"connection_config": {"connection_timeout": "1s"}}),
        &[
            StartNats,
            SetFaults(ProxyFaults {
                silent: true,
                ..Default::default()
            }),
            CreatePipeline,
            Extend,
            WaitForUnhealthy("Failed to connect to NATS server"),
            Pause,
            Disconnect,
        ],
    );
}

/// A pause that arrives during an attempt to connect stops the retries once
/// that attempt has failed.
#[engine_test(services(Nats))]
pub fn pause_during_inflight_attempt_stops_retries(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        missing_stream(),
        &[
            StartNats,
            SetFaults(ProxyFaults {
                silent: true,
                ..Default::default()
            }),
            CreatePipeline,
            Extend,
            WaitForConnection,
            Pause,
            // Ends the attempt.
            SetFaults(ProxyFaults::default()),
            CompleteStep,
            LetAnotherConnectorRetry,
            AssertNoUnhealthyReport,
            Disconnect,
        ],
    );
}

/// The connector waits for `retry_interval` before it retries.
///
/// Pinning `retry_max_interval` to `retry_interval` disables the
/// exponential growth, so retries run at a fixed (jittered) interval.
#[engine_test(services(Nats))]
pub fn retry_interval_config_is_honored(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({
            "stream_name": "missing_stream",
            "retry_interval": "1h",
            "retry_max_interval": "1h",
        }),
        &[
            StartNats,
            CreatePipeline,
            Extend,
            WaitForRetryDelay(3600),
            LetAnotherConnectorRetry,
            AssertNoUnhealthyReport,
            Disconnect,
        ],
    );
}

/// The delay between retries doubles on each consecutive failure.
#[engine_test(services(Nats))]
pub fn retry_backs_off_exponentially(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({"stream_name": "missing_stream", "retry_max_interval": "60s"}),
        &[
            StartNats,
            CreatePipeline,
            Extend,
            WaitForRetryDelay(1),
            WaitForRetryDelay(2),
            WaitForRetryDelay(4),
            Pause,
            Disconnect,
        ],
    );
}

/// With `retry_max_attempts` set, the connector gives up with a fatal error
/// after that many consecutive failed retries instead of retrying forever.
#[engine_test(services(Nats))]
pub fn retry_max_attempts_ends_in_fatal_error(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({"stream_name": "missing_stream", "retry_max_attempts": 2}),
        &[
            StartNats,
            CreatePipeline,
            Extend,
            WaitForFatalError("gave up after 2 consecutive failed attempts (retry_max_attempts=2)"),
            AssertUnhealthyReports(&["will retry in 1s", "retry #1 failed"]),
            Disconnect,
        ],
    );
}

/// The circuit breaker applies to replay retries too.
#[engine_test(services(Nats))]
pub fn replay_retry_max_attempts_ends_in_fatal_error(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({"stream_name": "missing_stream", "retry_max_attempts": 1}),
        &[
            StartNats,
            CreatePipeline,
            Replay { start: 1, end: 2 },
            WaitForFatalError("NATS replay gave up after"),
            AssertUnhealthyReports(&["NATS replay failed (failure #1)"]),
            Disconnect,
        ],
    );
}

/// `retry_interval: 0s` is rejected when the connector is created.
#[engine_test(services(Nats))]
pub fn retry_interval_zero_rejected(engine: &dyn ConnectorTestEngine) {
    run_nats_mock_test(
        engine,
        json!({"retry_interval": "0s"}),
        &[NatsMockAction::CreatePipelineFails("`retry_interval`")],
    );
}

/// `retry_max_interval` below `retry_interval` is rejected when the
/// connector is created.
#[engine_test(services(Nats))]
pub fn retry_max_interval_below_interval_rejected(engine: &dyn ConnectorTestEngine) {
    run_nats_mock_test(
        engine,
        json!({"retry_interval": "10s", "retry_max_interval": "5s"}),
        &[NatsMockAction::CreatePipelineFails(
            "`retry_max_interval` is 5s, but it must be at least `retry_interval` (10s)",
        )],
    );
}

/// `retry_max_attempts: 0` is rejected when the connector is created.
#[engine_test(services(Nats))]
pub fn retry_max_attempts_zero_rejected(engine: &dyn ConnectorTestEngine) {
    run_nats_mock_test(
        engine,
        json!({"retry_max_attempts": 0}),
        &[NatsMockAction::CreatePipelineFails(
            "retry_max_attempts must be at least 1",
        )],
    );
}

// ---------------------------------------------------------------------------
// Replay Happy Paths
// ---------------------------------------------------------------------------

/// Replay a subset of published records (partial range).
#[engine_test(services(Nats))]
pub fn replay_partial_range(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(10),
            // First pipeline: consume all records.
            CreatePipeline,
            Extend,
            WaitForRecords(10),
            AssertRecordCount(10),
            Disconnect,
            // Second pipeline: replay sequences [3, 8), i.e. sequences 3, 4, 5, 6, 7.
            CreatePipeline,
            Replay { start: 3, end: 8 },
            CompleteStep,
            AssertRecordCount(5),
            VerifyOutputSlice {
                output_index: 0,
                nats_seq: 3,
                count: 5,
            },
            Disconnect,
        ],
    );
}

/// Replay all published records from a fresh pipeline and verify correctness.
#[engine_test(services(Nats))]
pub fn replay_basic(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(5),
            CreatePipeline,
            Extend,
            WaitForRecords(5),
            VerifyRecords {
                output_index: 0,
                count: 5,
            },
            AssertRecordCount(5),
            Disconnect,
            // Replay all 5 records: sequences [1, 6).
            CreatePipeline,
            Replay { start: 1, end: 6 },
            CompleteStep,
            AssertRecordCount(5),
            VerifyRecords {
                output_index: 0,
                count: 5,
            },
            Disconnect,
        ],
    );
}

/// Replay records then extend to consume new records published after the replay range.
#[engine_test(services(Nats))]
pub fn replay_then_extend(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(5),
            CreatePipeline,
            Extend,
            WaitForRecords(5),
            AssertRecordCount(5),
            Disconnect,
            Publish(10),
            CreatePipeline,
            Replay { start: 1, end: 6 },
            CompleteStep,
            AssertRecordCount(5),
            // Now extend to consume the 10 new records (sequences [6, 16)).
            Extend,
            WaitForRecords(15),
            AssertRecordCount(15),
            VerifyRecords {
                output_index: 0,
                count: 15,
            },
            Disconnect,
        ],
    );
}

/// Replay with an empty range should succeed immediately without errors.
#[engine_test(services(Nats))]
pub fn replay_empty_range(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(3),
            CreatePipeline,
            // Empty range: start == end (e.g., nothing to replay).
            Replay { start: 1, end: 1 },
            CompleteStep,
            AssertRecordCount(0),
            // Extend to consume records normally.
            Extend,
            WaitForRecords(3),
            VerifyRecords {
                output_index: 0,
                count: 3,
            },
            AssertRecordCount(3),
            Disconnect,
        ],
    );
}

/// Multiple sequential replays before extending.
#[engine_test(services(Nats))]
pub fn replay_multiple_ranges(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(10),
            CreatePipeline,
            Extend,
            WaitForRecords(10),
            AssertRecordCount(10),
            Disconnect,
            CreatePipeline,
            Replay { start: 1, end: 4 },
            WaitForReplayedRecords(3),
            // The first step ends the replays, so only the last one can have a
            // `CompleteStep`.
            Replay { start: 4, end: 8 },
            CompleteStep,
            AssertRecordCount(7),
            Extend,
            WaitForRecords(10),
            AssertRecordCount(10),
            VerifyRecords {
                output_index: 0,
                count: 10,
            },
            Disconnect,
        ],
    );
}

// ---------------------------------------------------------------------------
// Replay Failure Modes
// ---------------------------------------------------------------------------

/// Replay should treat transient stream unavailability as retryable (non-fatal)
/// and keep retrying until the stream is recreated with replayable data.
#[engine_test(services(Nats))]
pub fn replay_stream_deleted_retries_and_recovers(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(5),
            CreatePipeline,
            // Delete before starting the replay: fast machines finish a
            // started replay before a disruption can land.
            DeleteStream,
            Replay { start: 1, end: 6 },
            WaitForUnhealthy("Failed to get stream"),
            ReplaceServer(5),
            CompleteStep,
            VerifyRecords {
                output_index: 0,
                count: 5,
            },
            AssertRecordCount(5),
            Disconnect,
        ],
    );
}

/// Replay should keep retrying with non-fatal errors while the server is
/// down and complete once the server and stream come back.
#[engine_test(services(Nats))]
pub fn replay_server_killed_retries_non_fatal(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(5),
            CreatePipeline,
            // Kill before starting the replay: fast machines finish a
            // started replay before a disruption can land.
            KillServer,
            Replay { start: 1, end: 6 },
            WaitForUnhealthy("Failed to connect to NATS server"),
            ReplaceServer(5),
            CompleteStep,
            VerifyRecords {
                output_index: 0,
                count: 5,
            },
            AssertRecordCount(5),
            WaitForHealthy,
            Disconnect,
        ],
    );
}

/// A replay that fails after it sent some messages to the circuit retries
/// after the last message that it sent.  It does not send messages twice, and
/// the retry is not an error.
#[engine_test(services(Nats))]
pub fn replay_retry_sends_each_message_once(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            // More than the 500 messages of the first pull, which the proxy
            // lets through. The second one fails.
            Publish(1_000),
            SetFaults(ProxyFaults {
                fail_pull: Some(2),
                ..Default::default()
            }),
            CreatePipeline,
            Replay {
                start: 1,
                end: 1_001,
            },
            WaitForUnhealthy("400"),
            CompleteStep,
            AssertRecordCount(1_000),
            VerifyRecords {
                output_index: 0,
                count: 1_000,
            },
            WaitForHealthy,
            Disconnect,
        ],
    );
}

/// Replay fails with a fatal error when the stream has been purged and the
/// requested sequence numbers no longer exist.
#[engine_test(services(Nats))]
pub fn replay_after_purge_errors(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(5),
            // First pipeline: consume all 5 records.
            CreatePipeline,
            Extend,
            WaitForRecords(5),
            AssertRecordCount(5),
            Disconnect,
            // Purge the stream: all messages deleted.
            PurgeStream,
            // Second pipeline: attempt to replay sequences [1, 6), which should fail.
            CreatePipeline,
            Replay { start: 1, end: 6 },
            WaitForFatalError("Replay requested sequences"),
            Disconnect,
        ],
    );
}

/// Replay fails without a retry when the requested end sequence is above the
/// stream tail.
#[engine_test(services(Nats))]
pub fn replay_end_after_last_sequence_fails_fast(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(5),
            CreatePipeline,
            Replay { start: 1, end: 100 },
            WaitForFatalError("Replay end sequence 99 exceeds available stream tail 5"),
            AssertNoUnhealthyReport,
            Disconnect,
        ],
    );
}

/// Replay fails without a retry when the requested start sequence is older than
/// the stream head (messages have been purged and replaced with newer ones).
#[engine_test(services(Nats))]
pub fn replay_start_before_first_sequence_fails_fast(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(5),
            // Consume once to establish realistic sequence progression.
            CreatePipeline,
            Extend,
            WaitForRecords(5),
            Disconnect,
            // Remove old messages and publish new ones at higher sequences.
            PurgeStream,
            Publish(3),
            CreatePipeline,
            Replay { start: 1, end: 2 },
            WaitForFatalError("Replay start sequence 1 is outside available stream range [6, 8]"),
            AssertNoUnhealthyReport,
            Disconnect,
        ],
    );
}

/// Replay fails without a retry when requesting a non-empty range from an empty
/// stream.
#[engine_test(services(Nats))]
pub fn replay_empty_stream_fails_fast(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            CreatePipeline,
            Replay { start: 1, end: 2 },
            WaitForFatalError("the stream is empty"),
            AssertNoUnhealthyReport,
            Disconnect,
        ],
    );
}

// ---------------------------------------------------------------------------
// Disconnect Behavior
// ---------------------------------------------------------------------------

/// Verifies that after calling `Disconnect`, records published to the stream
/// are NOT delivered to the pipeline.
#[engine_test(services(Nats))]
pub fn disconnect_stops_delivery(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(3),
            CreatePipeline,
            Extend,
            WaitForRecords(3),
            VerifyRecords {
                output_index: 0,
                count: 3,
            },
            // The worker has exited, and the server has no consumer left to
            // deliver to.
            Disconnect,
            WaitForConsumers(0),
            Publish(5),
            AssertRecordCount(3),
        ],
    );
}
