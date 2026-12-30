//! Tests of the exactly-once Kafka sink's commit loop against a librdkafka
//! mock cluster, which supports the transaction API, can take its broker
//! down and up, delay its responses, and answer a request with an error.
//!
//! The mock broker does not apply commit and abort visibility to consumers,
//! so these tests check what reached the broker, not isolation. The tests in
//! `real` below checks recovery and visibility against the Kafka test broker.

use super::*;
use crate::test::kafka::read_partition;
use crate::transport::kafka::nonft::test::RecordingCallbacks;
use feldera_adapterlib::test::recv;
use feldera_adapterlib::test::wait;
use feldera_types::adapter_stats::ConnectorHealthStatus;
use feldera_types::transport::kafka::default_redpanda_server;
use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use rdkafka::util::Timeout;
use serde_json::json;
use std::sync::mpsc;
use std::thread;

mod proxy;
mod real;
mod unknown_tail;

const TOPIC: &str = "ft_test_topic";
const TOPIC_REFERENCE: &str = "${secret:kubernetes:kafka-replay/topic}";

/// The `transaction_api_timeout` of a sink that must see a call time out. The sink repeats such
/// a call, so a slow machine only adds repetitions.
const SHORT_API_TIMEOUT: Duration = Duration::from_millis(100);

/// A round trip time that no test waits for. The mock broker sends the replies that it holds back
/// as soon as the test sets a shorter time.
const ENDLESS_ROUND_TRIP: Duration = Duration::from_secs(3600);

/// The producer reports the endpoint reference for an unsupported SASL mechanism.
#[test]
fn new_redacts_unsupported_sasl_mechanism() {
    use feldera_adapterlib::diagnostic::ConnectorDiagnostic;

    let mechanism = "PRIVATE-MECHANISM";
    let reference = "${secret:kubernetes:kafka-ft-output/mechanism}";
    let redactor = Arc::new(SecretRedactor::new());
    redactor.register(reference, mechanism);
    let config = serde_json::from_value(json!({
        "topic": TOPIC,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": mechanism,
    }))
    .unwrap();
    let error = KafkaOutputEndpoint::new(config, CancellationToken::new(), None, redactor)
        .err()
        .expect("unsupported SASL mechanism");
    let diagnostic = error.downcast::<ConnectorDiagnostic>().unwrap();
    assert_eq!(
        diagnostic.message(),
        format!(
            "error creating Kafka producer: Client creation error: Unsupported SASL mechanism: {reference}"
        )
    );
}

/// A connected sink on `cluster`. Its deliveries do not time out within a test, so that they fail
/// only when the test makes them fail.
fn endpoint(
    cluster: &MockCluster<'_, DefaultProducerContext>,
) -> (
    KafkaOutputEndpoint,
    Arc<RecordingCallbacks>,
    CancellationToken,
) {
    endpoint_with(cluster, json!({}), Arc::default())
}

/// Like [`endpoint`], with `producer_options` and `redactor`. By default, the statistics interval
/// is 100 ms, so that the producer queue part of `memory()` is soon up to date.
fn endpoint_with(
    cluster: &MockCluster<'_, DefaultProducerContext>,
    producer_options: serde_json::Value,
    redactor: Arc<SecretRedactor>,
) -> (
    KafkaOutputEndpoint,
    Arc<RecordingCallbacks>,
    CancellationToken,
) {
    let mut all_options = json!({"statistics.interval.ms": "100"});
    all_options
        .as_object_mut()
        .unwrap()
        .extend(producer_options.as_object().unwrap().clone());
    let config: KafkaOutputConfig = serde_json::from_value(json!({
        "topic": TOPIC,
        "bootstrap.servers": cluster.bootstrap_servers(),
        "fault_tolerance": { "producer_options": all_options }
    }))
    .unwrap();
    let shutdown = CancellationToken::new();
    let mut endpoint = KafkaOutputEndpoint::new(config, shutdown.clone(), None, redactor).unwrap();
    let callbacks = Arc::new(RecordingCallbacks::default());
    endpoint.connect(callbacks.clone()).unwrap();
    (endpoint, callbacks, shutdown)
}

fn cluster() -> MockCluster<'static, DefaultProducerContext> {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic(TOPIC, 1, 1).unwrap();
    cluster
}

/// Returns the records of the first `partition_count` partitions of `topic`. See
/// [`read_partition`].
fn read_records(
    bootstrap: &str,
    topic: &str,
    partition_count: i32,
    isolation: &str,
) -> Vec<SpooledRecord> {
    let mut received = Vec::new();
    for partition in 0..partition_count {
        read_partition(bootstrap, topic, partition, isolation, |message| {
            received.push(SpooledRecord {
                partition: message.partition(),
                key: message.key().map(<[u8]>::to_vec),
                payload: message.payload().map(<[u8]>::to_vec),
                headers: message
                    .headers()
                    .map(|headers| {
                        headers
                            .iter()
                            .map(|h| (h.key.to_owned(), h.value.map(<[u8]>::to_vec)))
                            .collect()
                    })
                    .unwrap_or_default(),
            })
        });
    }
    received
}

/// Returns the committed records of `topic` on the test broker.
fn committed(topic: &str, partition_count: i32) -> Vec<SpooledRecord> {
    read_records(
        &default_redpanda_server(),
        topic,
        partition_count,
        "read_committed",
    )
}

fn read_topic(cluster: &MockCluster<'_, DefaultProducerContext>) -> Vec<(OutputPosition, String)> {
    read_records(&cluster.bootstrap_servers(), TOPIC, 1, "read_uncommitted")
        .into_iter()
        .map(|r| {
            (
                serde_json::from_slice(r.key.as_ref().unwrap()).unwrap(),
                String::from_utf8(r.payload.unwrap()).unwrap(),
            )
        })
        .collect()
}

fn statuses(callbacks: &RecordingCallbacks) -> Vec<ConnectorHealthStatus> {
    callbacks
        .health_history()
        .into_iter()
        .map(|health| health.status)
        .collect()
}

/// Runs one call on the sink in a thread, since a call that recovers or
/// holds does not return on its own. Cancels and joins the thread even when
/// an assertion fails.
struct BatchWorker {
    shutdown: CancellationToken,
    /// Receives, when the call returns, whether the sink was shutting down.
    finished: mpsc::Receiver<bool>,
    handle: Option<thread::JoinHandle<(AnyResult<()>, KafkaOutputEndpoint)>>,
}

impl BatchWorker {
    /// Runs `batch_end`.
    fn new(endpoint: KafkaOutputEndpoint) -> Self {
        Self::run(endpoint, |endpoint| endpoint.batch_end())
    }

    fn run(
        mut endpoint: KafkaOutputEndpoint,
        call: impl FnOnce(&mut KafkaOutputEndpoint) -> AnyResult<()> + Send + 'static,
    ) -> Self {
        let shutdown = endpoint.shutdown.clone();
        let (done, finished) = mpsc::channel();
        let handle = thread::spawn(move || {
            let result = call(&mut endpoint);
            let _ = done.send(endpoint.shutdown.is_cancelled());
            (result, endpoint)
        });
        Self {
            shutdown,
            finished,
            handle: Some(handle),
        }
    }

    fn finish(mut self) -> (AnyResult<()>, KafkaOutputEndpoint) {
        recv("the end of the sink's call", &self.finished);
        self.join()
    }

    /// Shuts the sink down, and checks that its call returned only then.
    fn finish_by_shutdown(mut self) -> (AnyResult<()>, KafkaOutputEndpoint) {
        self.shutdown.cancel();
        assert!(
            recv("the end of the sink's call", &self.finished),
            "the sink must hold the output thread until the shutdown"
        );
        self.join()
    }

    fn join(&mut self) -> (AnyResult<()>, KafkaOutputEndpoint) {
        self.handle.take().unwrap().join().unwrap()
    }
}

impl Drop for BatchWorker {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            self.shutdown.cancel();
            if let Err(timeout) = wait("the sink's call to end", || handle.is_finished()) {
                // A join would hang, and a second panic would abort the process.
                assert!(thread::panicking(), "{timeout}");
                return;
            }
            let result = handle.join();
            if !thread::panicking() {
                let _ = result.unwrap();
            }
        }
    }
}

/// A broker outage during a transaction breaks its deliveries. The sink
/// aborts the transaction once the broker is back, sends every record again
/// and commits.
///
/// The deliveries of a replay can expire too, and the mock broker does not
/// hide what they left behind. So this checks the end of the topic, which
/// the committed attempt wrote.
#[test]
fn an_outage_aborts_and_replays_the_transaction() {
    let cluster = cluster();
    let (mut endpoint, callbacks, _shutdown) = endpoint_with(
        &cluster,
        json!({"transaction.timeout.ms": "1000"}),
        Arc::default(),
    );

    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    cluster.broker_down(1).unwrap();
    for i in 0..4 {
        endpoint
            .push_buffer(format!("message {i}").as_bytes())
            .unwrap();
    }
    // The one second transaction timeout expires the deliveries, which puts
    // the transaction in an error state. librdkafka still accepts sends in
    // that state; the commit reports it.
    wait(
        "the deliveries to time out while the broker is down",
        || callbacks.metric("kafka_output_delivery_errors_total") >= 1.0,
    )
    .unwrap();
    endpoint.push_buffer(b"message 4").unwrap();
    assert!(
        callbacks.errors().is_empty(),
        "a delivery failure that the replay repairs is not an output error: {:?}",
        callbacks.errors()
    );

    // `batch_end` recovers once the broker is back. Bring it back after the
    // unhealthy report, so the commit loop waited on it.
    let worker = BatchWorker::new(endpoint);
    wait(
        "the sink to report itself unhealthy while the broker is down",
        || {
            matches!(
                callbacks.health_status(),
                Some(ConnectorHealthStatus::Unhealthy)
            )
        },
    )
    .unwrap();
    cluster.broker_up(1).unwrap();
    let (result, mut endpoint) = worker.finish();
    result.expect("the commit loop must succeed once the broker is back");

    assert!(callbacks.metric("kafka_output_transaction_aborts_total") >= 1.0);
    assert!(matches!(
        callbacks.health_status(),
        Some(ConnectorHealthStatus::Healthy)
    ));
    // Timed out deliveries are an outage, not a refusal to report.
    assert!(
        callbacks
            .errors()
            .iter()
            .all(|(fatal, tag, _)| !fatal && *tag != Some("kafka_ft_replay")),
        "{:?}",
        callbacks.errors()
    );
    // `memory()` also counts the producer queue from the last statistics
    // callback, which can be from before the commit.
    wait(
        "the spool and the producer queue to be released at commit",
        || endpoint.memory() == 0,
    )
    .unwrap();
    assert_eq!(callbacks.metric("kafka_output_replay_spool_bytes"), 0.0);

    let expected: Vec<_> = (0..5)
        .map(|substep| {
            let position = OutputPosition {
                transaction: 0,
                substep,
            };
            (position, format!("message {substep}"))
        })
        .collect();
    let received = read_topic(&cluster);
    assert!(received.ends_with(&expected), "{received:?}");

    // The next transaction adds its record once. An attempt that a slow machine aborts can leave
    // one more.
    let aborts = || callbacks.metric("kafka_output_transaction_aborts_total") as usize;
    let earlier_aborts = aborts();
    endpoint.batch_start(1, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"after recovery").unwrap();
    endpoint.batch_end().unwrap();
    let position = OutputPosition {
        transaction: 1,
        substep: 0,
    };
    let record = (position, "after recovery".to_owned());
    let all = read_topic(&cluster);
    let added = all.strip_prefix(&received[..]).unwrap_or_default();
    assert!(
        (1..=1 + aborts() - earlier_aborts).contains(&added.len())
            && added.iter().all(|added| *added == record),
        "{all:?}"
    );
}

/// A commit whose response is late times out with a retriable error. The
/// sink repeats the commit, which completes without a replay.
#[test]
fn a_late_commit_response_is_retried_without_replay() {
    let cluster = cluster();
    let (mut endpoint, callbacks, _shutdown) = endpoint(&cluster);
    endpoint.transaction_api_timeout = SHORT_API_TIMEOUT;

    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"slow commit").unwrap();
    wait("the delivery of the record", || {
        callbacks.metric("kafka_output_delivered_messages_total") == 1.0
    })
    .unwrap();
    // The commit call times out until the broker answers, once the sink has
    // reported the retry.
    cluster
        .broker_round_trip_time(1, ENDLESS_ROUND_TRIP)
        .unwrap();
    let worker = BatchWorker::new(endpoint);
    wait("the timed-out commit to make the sink unhealthy", || {
        matches!(
            callbacks.health_status(),
            Some(ConnectorHealthStatus::Unhealthy)
        )
    })
    .unwrap();
    cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
    let (result, _endpoint) = worker.finish();
    result.expect("the repeated commit must succeed");
    assert!(callbacks.metric("kafka_output_commit_retries_total") >= 1.0);
    assert_eq!(
        callbacks.metric("kafka_output_transaction_aborts_total"),
        0.0
    );
    // Each retry reports the sink unhealthy, and the commit reports it healthy.
    let statuses = statuses(&callbacks);
    let (last, retries) = statuses.split_last().unwrap();
    assert!(
        matches!(last, ConnectorHealthStatus::Healthy)
            && retries
                .iter()
                .all(|status| matches!(status, ConnectorHealthStatus::Unhealthy)),
        "{statuses:?}"
    );
    assert_eq!(read_topic(&cluster).len(), 1);
}

/// Waits until the sink reports that the flush at the start of a commit timed out.
fn wait_for_flush_timeout(callbacks: &RecordingCallbacks) {
    wait("the flush timeout to make the sink unhealthy", || {
        callbacks.health_history().iter().any(|health| {
            matches!(health.status, ConnectorHealthStatus::Unhealthy)
                && health
                    .description
                    .as_deref()
                    .is_some_and(|d| d.contains("Flush error"))
        })
    })
    .unwrap();
}

/// A record still in the producer queue makes the flush at the start of a
/// commit time out. The sink repeats the commit, which flushes the record
/// and commits it (issue #8146).
#[test]
fn a_flush_timeout_in_a_commit_is_retried() {
    let cluster = cluster();
    let (mut endpoint, callbacks, _shutdown) = endpoint(&cluster);
    endpoint.transaction_api_timeout = SHORT_API_TIMEOUT;

    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    cluster
        .broker_round_trip_time(1, ENDLESS_ROUND_TRIP)
        .unwrap();
    endpoint.push_buffer(b"slow delivery").unwrap();
    let worker = BatchWorker::new(endpoint);
    wait_for_flush_timeout(&callbacks);
    // `report_fatal` records the error through `callbacks.error` before it
    // publishes the Unhealthy health. So if the flush timeout were fatal,
    // the error would be in `callbacks.errors()` by now.
    assert!(
        callbacks.errors().iter().all(|(fatal, ..)| !fatal),
        "a flush timeout must not be fatal: {:?}",
        callbacks.errors()
    );
    cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
    let (result, _endpoint) = worker.finish();
    result.expect("the repeated commit must succeed");
    assert!(callbacks.metric("kafka_output_commit_retries_total") >= 1.0);
    assert_eq!(
        callbacks.metric("kafka_output_transaction_aborts_total"),
        0.0
    );
    assert_eq!(read_topic(&cluster).len(), 1);
}

/// A flush timeout is retried. When the stuck delivery then fails, the
/// commit aborts and replays instead of stopping the sink.
#[test]
fn a_flush_timeout_then_a_failed_delivery_is_replayed() {
    let cluster = cluster();
    let (mut endpoint, callbacks, _shutdown) = endpoint(&cluster);
    endpoint.transaction_api_timeout = SHORT_API_TIMEOUT;
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    // The broker refuses the record, but its reply comes after the flush
    // timeout.
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_REQUIRED_ACKS],
    );
    cluster
        .broker_round_trip_time(1, ENDLESS_ROUND_TRIP)
        .unwrap();
    endpoint.push_buffer(b"slow delivery").unwrap();
    let worker = BatchWorker::new(endpoint);
    wait_for_flush_timeout(&callbacks);
    cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
    let (result, _endpoint) = worker.finish();
    result.expect("the replayed commit must succeed");
    assert!(callbacks.metric("kafka_output_transaction_aborts_total") >= 1.0);
    assert!(
        callbacks.errors().iter().all(|(fatal, ..)| !fatal),
        "a flush timeout must not be fatal: {:?}",
        callbacks.errors()
    );
    assert!(callbacks.metric("kafka_output_commit_retries_total") >= 1.0);
    assert_eq!(read_topic(&cluster).len(), 1);
}

/// While the proxy holds commits, it passes an EndTxn error reply to the
/// client, which retries, and holds only the reply that succeeds.
#[test]
fn proxy_passes_end_txn_errors_and_holds_the_success() {
    let cluster = cluster();
    let proxy = proxy::BrokerProxy::new(cluster.bootstrap_servers());
    let config: KafkaOutputConfig = serde_json::from_value(json!({
        "topic": TOPIC,
        "bootstrap.servers": proxy.address,
    }))
    .unwrap();
    let mut endpoint =
        KafkaOutputEndpoint::new(config, CancellationToken::new(), None, Arc::default()).unwrap();
    let callbacks = Arc::new(RecordingCallbacks::default());
    endpoint.connect(callbacks.clone()).unwrap();
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"retried commit").unwrap();
    cluster.request_errors(
        RDKafkaApiKey::EndTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_CONCURRENT_TRANSACTIONS],
    );
    proxy.hold_commit(true);
    let worker = BatchWorker::new(endpoint);
    wait("the successful EndTxn to be held", || {
        proxy.held_commits() > 0
    })
    .unwrap();
    assert_eq!(proxy.passed_end_txn_errors(), 1);
    assert_eq!(proxy.held_commits(), 1);
    proxy.hold_commit(false);
    let (result, _endpoint) = worker.finish();
    result.unwrap();
    assert_eq!(read_topic(&cluster).len(), 1);
}

/// Asserts that the sink reported replacing its producer as unhealthy, not as
/// an error, that a report contains `hint`, and that the sink is healthy
/// again.
fn assert_replaced(callbacks: &RecordingCallbacks, hint: &str) {
    // No record is lost by replacing the producer, so it is not an error.
    // Skipping a transaction that another producer committed drops records,
    // so that is.
    let errors = callbacks.errors();
    assert!(
        errors
            .iter()
            .all(|(fatal, _, text)| !fatal && !text.contains("replacing the producer")),
        "{errors:?}"
    );
    let health = callbacks.health_history();
    let unhealthy: Vec<&str> = health
        .iter()
        .filter(|health| matches!(health.status, ConnectorHealthStatus::Unhealthy))
        .filter_map(|health| health.description.as_deref())
        .collect();
    assert!(
        unhealthy
            .iter()
            .any(|text| text.contains("replacing the producer")),
        "replacing the producer must be reported as unhealthy: {health:?}"
    );
    assert!(
        unhealthy.iter().any(|text| text.contains(hint))
            || errors.iter().any(|(_, _, text)| text.contains(hint)),
        "a report must contain {hint:?}: {health:?} {errors:?}"
    );
    assert!(matches!(
        callbacks.health_status(),
        Some(ConnectorHealthStatus::Healthy)
    ));
}

/// Returns the transaction number and payload of each record in the topic.
fn read_payloads(cluster: &MockCluster<'_, DefaultProducerContext>) -> Vec<(u64, String)> {
    read_topic(cluster)
        .into_iter()
        .map(|(position, payload)| (position.transaction, payload))
        .collect()
}

fn payloads<const N: usize>(expected: [(u64, &str); N]) -> Vec<(u64, String)> {
    expected
        .map(|(transaction, payload)| (transaction, payload.to_owned()))
        .to_vec()
}

/// A fenced producer is unusable. As a restart would, the sink replaces it,
/// sends the transaction again and commits, without a fatal error. A fence
/// during a short transaction probably comes from another producer, and the
/// report says what that does to the topic.
///
/// The fences in these tests come on AddPartitionsToTxn, so that no record of
/// the first attempt reaches the mock broker, which does not hide aborted
/// records.
#[test]
fn a_fence_replaces_the_producer() {
    let cluster = cluster();
    let (mut sink, callbacks, _shutdown) = endpoint(&cluster);

    sink.batch_start(0, OutputBatchType::Delta).unwrap();
    cluster.request_errors(
        RDKafkaApiKey::AddPartitionsToTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_PRODUCER_FENCED],
    );
    sink.push_buffer(b"fenced").unwrap();
    let (result, mut sink) = BatchWorker::new(sink).finish();
    result.expect("the sink must replace a fenced producer");
    assert_replaced(
        &callbacks,
        "probably fenced this one; if the other producer is an old instance of this pipeline",
    );
    assert_replaced(&callbacks, "the topic gets a mix of the output of both");

    sink.batch_start(1, OutputBatchType::Delta).unwrap();
    sink.push_buffer(b"after recovery").unwrap();
    sink.batch_end().unwrap();
    assert_eq!(
        read_payloads(&cluster),
        payloads([(0, "fenced"), (1, "after recovery")])
    );
}

/// A broker that expires a transaction fences its producer, and librdkafka
/// reports that as a fatal fence (issue #8151). The sink replaces the
/// producer, and the report suggests a larger `transaction.timeout.ms`.
#[test]
fn a_fence_after_the_transaction_timeout_replaces_the_producer() {
    let cluster = cluster();
    let (mut sink, callbacks, _shutdown) = endpoint(&cluster);

    sink.batch_start(0, OutputBatchType::Delta).unwrap();
    sink.push_buffer(b"committed before").unwrap();
    sink.batch_end().unwrap();

    sink.batch_start(1, OutputBatchType::Delta).unwrap();
    // The transaction has outlived the timeout, as far as the sink knows.
    sink.transaction_timeout = Duration::ZERO;
    cluster.request_errors(
        RDKafkaApiKey::AddPartitionsToTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH],
    );
    sink.push_buffer(b"expired").unwrap();
    sink.push_buffer(b"expired too").unwrap();

    let (result, mut sink) = BatchWorker::new(sink).finish();
    result.expect("the sink must recover from a fence after the transaction timeout");
    assert_replaced(&callbacks, "raise transaction.timeout.ms");

    sink.batch_start(2, OutputBatchType::Delta).unwrap();
    sink.push_buffer(b"after recovery").unwrap();
    sink.batch_end().unwrap();
    assert_eq!(
        read_payloads(&cluster),
        payloads([
            (0, "committed before"),
            (1, "expired"),
            (1, "expired too"),
            (2, "after recovery")
        ])
    );
}

/// When the new producer finds that another producer committed the open
/// transaction, the sink skips it, as a restart would, instead of writing it
/// twice, and goes on with the next one. The report says what a second
/// pipeline does to the topic.
#[test]
fn a_fence_by_a_producer_that_committed_the_transaction_skips_it() {
    let cluster = cluster();
    let (mut sink, callbacks, _shutdown) = endpoint(&cluster);

    sink.batch_start(0, OutputBatchType::Delta).unwrap();
    let (mut other, _other_callbacks, _other_shutdown) = endpoint(&cluster);
    other.batch_start(0, OutputBatchType::Delta).unwrap();
    other.push_buffer(b"from the other producer").unwrap();
    other.batch_end().unwrap();
    // The mock broker gives the second producer a new producer id instead of
    // fencing the first one, so inject the fence.
    cluster.request_errors(
        RDKafkaApiKey::AddPartitionsToTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_PRODUCER_FENCED],
    );
    sink.push_buffer(b"from the fenced producer").unwrap();

    let (result, mut sink) = BatchWorker::new(sink).finish();
    result.expect("the sink must skip a transaction that another producer committed");
    assert_replaced(
        &callbacks,
        "committed transaction 0 for Kafka topic 'ft_test_topic', so this pipeline skips it, as a restart would, and drops its 1 messages; if the other producer is an old instance",
    );
    assert!(sink.spool.is_empty());
    assert_eq!(sink.next_transaction, 1);

    sink.batch_start(1, OutputBatchType::Delta).unwrap();
    sink.push_buffer(b"next transaction").unwrap();
    sink.batch_end().unwrap();
    assert_eq!(
        read_payloads(&cluster),
        payloads([(0, "from the other producer"), (1, "next transaction")])
    );
}

/// Shutdown ends a commit loop that waits on a down broker.
#[test]
fn shutdown_ends_a_stalled_commit() {
    let cluster = cluster();
    let (mut endpoint, callbacks, _shutdown) = endpoint(&cluster);
    endpoint.transaction_api_timeout = SHORT_API_TIMEOUT;

    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"never committed").unwrap();
    cluster.broker_down(1).unwrap();

    let worker = BatchWorker::new(endpoint);
    wait("the commit to time out while the broker is down", || {
        callbacks.metric("kafka_output_commit_retries_total") >= 1.0
    })
    .unwrap();
    let (result, _endpoint) = worker.finish_by_shutdown();
    let error = result.expect_err("a shutdown must end the commit loop with an error");
    assert!(error.to_string().contains("shutting down"), "{error}");
    assert!(
        callbacks.errors().iter().all(|(fatal, ..)| !fatal),
        "{:?}",
        callbacks.errors()
    );
}

/// The controller keeps encoding after a `batch_start` that a shutdown
/// ended.  The records and the batch end then fail with errors instead of
/// panicking.
#[test]
fn output_after_a_failed_batch_start_is_an_error() {
    let cluster = cluster();
    let (mut endpoint, _callbacks, shutdown) = endpoint(&cluster);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"committed").unwrap();
    endpoint.batch_end().unwrap();

    shutdown.cancel();
    assert!(endpoint.batch_start(1, OutputBatchType::Delta).is_err());
    assert!(endpoint.push_buffer(b"dropped").is_err());
    assert!(endpoint.batch_end().is_err());
}

#[test]
fn an_unclassified_error_retains_the_batch_until_shutdown() {
    let cluster = cluster();
    let (mut endpoint, callbacks, _shutdown) = endpoint(&cluster);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"kept for recovery").unwrap();
    // Force an unclassified State error at commit, without setting the native
    // fatal or abortable flags. It must follow the same policy as a fatal error.
    endpoint
        .kafka_producer
        .abort_transaction(Timeout::Never)
        .unwrap();
    let worker = BatchWorker::new(endpoint);
    wait("a fatal error", || {
        callbacks.errors().iter().any(|(fatal, ..)| *fatal)
    })
    .unwrap();
    let (result, endpoint) = worker.finish_by_shutdown();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("outcome is unknown")
    );
    assert_eq!(endpoint.spool.len(), 1);
    assert_eq!(endpoint.next_transaction, 0);
}

fn assert_replay_refusal(callbacks: &RecordingCallbacks) {
    let errors = callbacks.errors();
    let replay_errors: Vec<_> = errors
        .iter()
        .filter(|(_, tag, _)| *tag == Some("kafka_ft_replay"))
        .collect();
    let [(fatal, _, error)] = replay_errors[..] else {
        panic!("one replay error expected, got {replay_errors:?}");
    };
    assert!(error.contains("being dropped"), "{error}");
    assert!(!fatal);
    assert!(
        error.contains(TOPIC_REFERENCE) && !error.contains(TOPIC),
        "{error}"
    );
}

/// A replay that refuses an oversized record reports the endpoint's topic reference.
#[test]
fn replay_refusal_redacts_the_topic() {
    let redactor = Arc::new(SecretRedactor::new());
    redactor.register(TOPIC_REFERENCE, TOPIC);
    let config = serde_json::from_value(json!({"topic": TOPIC})).unwrap();
    let context = DataProducerContext::new(&config, Arc::default(), redactor).unwrap();
    let callbacks = Arc::new(RecordingCallbacks::default());
    *context.callbacks.write().unwrap() = Some(callbacks.clone());
    context.report_refused_record(&AnyError::new(KafkaError::MessageProduction(
        RDKafkaErrorCode::MessageSizeTooLarge,
    )));
    assert_replay_refusal(&callbacks);
}

/// A record appended after the transaction broke is first sent by the
/// replay. When that send refuses it, the sink reports it once, even when a
/// second abort replays the spool again.
#[test]
fn replay_reports_a_record_first_refused_after_an_abort() {
    let cluster = cluster();
    let redactor = Arc::new(SecretRedactor::new());
    redactor.register(TOPIC_REFERENCE, TOPIC);
    let (mut endpoint, callbacks, _shutdown) = endpoint_with(&cluster, json!({}), redactor);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"first").unwrap();
    // While `needs_abort` is set, as after a send that found the transaction
    // in an error state, records go to the spool unsent. Clear it again so
    // that `batch_end` commits, and the replays come from the commit errors.
    endpoint.needs_abort = true;
    endpoint
        .push_buffer(&vec![b'x'; DEFAULT_MAX_MESSAGE_SIZE + 1])
        .unwrap();
    endpoint.push_buffer(b"last").unwrap();
    endpoint.needs_abort = false;
    assert_eq!(endpoint.spool.len(), 3);
    wait("the delivery of the record", || {
        callbacks.metric("kafka_output_delivered_messages_total") == 1.0
    })
    .unwrap();
    // The first commit fails with an abortable error, and the produce of the
    // first replay fails, so the spool is replayed twice. (An abort is an
    // EndTxn request too, so a second EndTxn error would hit the abort.)
    cluster.request_errors(
        RDKafkaApiKey::EndTxn,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN],
    );
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_REQUIRED_ACKS],
    );
    let (result, endpoint) = BatchWorker::new(endpoint).finish();
    result.unwrap();
    assert!(
        callbacks.metric("kafka_output_transaction_aborts_total") >= 2.0,
        "aborts {} errors {:?}",
        callbacks.metric("kafka_output_transaction_aborts_total"),
        callbacks.errors()
    );
    assert_replay_refusal(&callbacks);
    assert!(endpoint.spool.is_empty());
    // The mock broker keeps the aborted attempts visible. The committed
    // attempt is the last one, and no attempt carried the refused record.
    let payloads: Vec<_> = read_topic(&cluster)
        .into_iter()
        .map(|(_, payload)| payload)
        .collect();
    assert!(
        payloads.ends_with(&["first".into(), "last".into()]),
        "{payloads:?}"
    );
    assert!(payloads.iter().all(|p| p.len() < 100), "{payloads:?}");
}

/// A produce error about the topic rather than the record, which librdkafka
/// keeps answering from its cache for a while, does not drop the record: the
/// sink aborts and replays until the topic takes records again.
#[test]
fn a_topic_error_during_replay_is_retried_not_dropped() {
    let cluster = cluster();
    let (mut endpoint, callbacks, _shutdown) = endpoint(&cluster);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    for api in [RDKafkaApiKey::Metadata, RDKafkaApiKey::Produce] {
        cluster.request_errors(
            api,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 1000],
        );
    }
    endpoint.push_buffer(b"first").unwrap();
    wait("a failed delivery", || {
        callbacks.metric("kafka_output_delivery_errors_total") > 0.0
    })
    .unwrap();
    // librdkafka now refuses the topic from its cache, so this send and the
    // replays that follow are refused until the metadata clears the cache.
    endpoint.push_buffer(b"second").unwrap();
    assert!(endpoint.needs_abort);
    assert_eq!(endpoint.spool.len(), 2);
    let worker = BatchWorker::new(endpoint);
    wait("the refused replay to abort again", || {
        callbacks.metric("kafka_output_transaction_aborts_total") >= 2.0
    })
    .unwrap();
    for api in [RDKafkaApiKey::Metadata, RDKafkaApiKey::Produce] {
        cluster.clear_request_errors(api);
    }
    let (result, endpoint) = worker.finish();
    result.unwrap();
    assert!(
        !callbacks
            .errors()
            .iter()
            .any(|(.., e)| e.contains("being dropped")),
        "no record is dropped: {:?}",
        callbacks.errors()
    );
    assert!(endpoint.spool.is_empty());
    assert_eq!(
        read_topic(&cluster)
            .into_iter()
            .map(|(_, payload)| payload)
            .collect::<Vec<_>>(),
        ["first", "second"]
    );
}

/// A record that the first send refuses is reported to the caller there and
/// is not kept, so a later replay does not report it again.
#[test]
fn a_record_refused_on_first_send_is_not_reported_again_on_replay() {
    let cluster = cluster();
    let (mut endpoint, callbacks, _shutdown) = endpoint(&cluster);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    let error = endpoint
        .push_buffer(&vec![b'x'; DEFAULT_MAX_MESSAGE_SIZE + 1])
        .unwrap_err();
    assert!(error.to_string().contains(TOPIC), "{error}");
    assert_eq!(endpoint.spool.len(), 0, "a refused record is not kept");
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED],
    );
    endpoint.push_buffer(b"forces an abort").unwrap();
    wait("a failed delivery", || {
        callbacks.metric("kafka_output_delivery_errors_total") > 0.0
    })
    .unwrap();
    let (result, _endpoint) = BatchWorker::new(endpoint).finish();
    result.unwrap();
    assert!(callbacks.metric("kafka_output_transaction_aborts_total") >= 1.0);
    assert!(
        !callbacks
            .errors()
            .iter()
            .any(|(.., e)| e.contains("being dropped")),
        "the replay must not report the refused record: {:?}",
        callbacks.errors()
    );
    assert_eq!(
        read_topic(&cluster)
            .into_iter()
            .map(|(_, payload)| payload)
            .collect::<Vec<_>>(),
        ["forces an abort"]
    );
}

/// The broker refuses a batch, as it does when the topic's `max.message.bytes`
/// is below the connector's `message.max.bytes`. librdkafka fails every record
/// of the batch with that error, so the sink cannot single out a record: it
/// aborts and replays, and once the refusals have gone on for a while it
/// reports their cause in the health once, dropping nothing. The transaction commits
/// when the broker takes the batch.
#[test]
fn a_broker_refusal_is_reported_once_and_drops_nothing() {
    // One record, so that each replay is one produce request and consumes one
    // injected error. The refusal after the reported one must not be reported
    // again.
    const REFUSALS: usize = REFUSAL_REPORT_ABORTS as usize + 1;
    let cluster = cluster();
    let (mut endpoint, callbacks, _shutdown) = endpoint(&cluster);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    // The refusals have already gone on for as long as the report needs.
    endpoint.refusals.since = Some(endpoint.attempt_started - REFUSAL_REPORT_DELAY);
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE; REFUSALS],
    );
    endpoint.push_buffer(b"refused by the broker").unwrap();
    wait("a failed delivery", || {
        callbacks.metric("kafka_output_delivery_errors_total") > 0.0
    })
    .unwrap();
    let (result, endpoint) = BatchWorker::new(endpoint).finish();
    result.unwrap();
    // librdkafka can answer more sends from its cached topic error.
    let aborts = callbacks.metric("kafka_output_transaction_aborts_total");
    assert!(aborts >= REFUSALS as f64, "{aborts}");
    // No record is lost, so the refusal is not an error, but the health names
    // its cause.
    let errors = callbacks.errors();
    assert!(errors.is_empty(), "{errors:?}");
    let refusals: Vec<String> = callbacks
        .health_history()
        .into_iter()
        .filter_map(|health| health.description)
        // Later unhealthy reports repeat the cause after their own text.
        .filter(|text| text.starts_with("transaction ") && text.contains("times in a row"))
        .collect();
    let [error] = &refusals[..] else {
        panic!("one refusal report expected, got {refusals:?}");
    };
    assert!(
        error.contains("aborted") && error.contains(TOPIC),
        "{error}"
    );
    assert!(error.contains("max.message.bytes"), "{error}");
    assert!(error.contains("no record is dropped"), "{error}");
    assert!(endpoint.spool.is_empty());
    assert!(matches!(
        callbacks.health_status(),
        Some(ConnectorHealthStatus::Healthy)
    ));
    // The mock broker keeps the refused attempts visible; the committed
    // attempt is the last one.
    let payloads: Vec<_> = read_topic(&cluster)
        .into_iter()
        .map(|(_, payload)| payload)
        .collect();
    assert!(
        !payloads.is_empty() && payloads.iter().all(|p| p == "refused by the broker"),
        "{payloads:?}"
    );
}

/// A spool that cannot take a record is a fatal error: the sink holds the
/// output thread, the transaction is not committed, and the health does not
/// change.
#[test]
fn a_spool_write_failure_holds_the_sink_without_a_commit() {
    let cluster = cluster();
    let (mut endpoint, callbacks, _shutdown) = endpoint(&cluster);
    let missing = std::env::temp_dir().join(format!("missing-spool-dir-{}", std::process::id()));
    endpoint.spool = ReplaySpool::new(1, Some(missing));
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();

    let worker = BatchWorker::run(endpoint, |endpoint| endpoint.push_buffer(b"not kept"));
    wait("the spool failure to be reported as a fatal error", || {
        callbacks.errors().iter().any(|(fatal, ..)| *fatal)
    })
    .unwrap();
    let (result, endpoint) = worker.finish_by_shutdown();
    let error = result.unwrap_err().to_string();
    assert!(error.contains("cannot keep output for replay"), "{error}");
    assert!(error.contains("spool directory"), "{error}");
    assert_eq!(endpoint.next_transaction, 0, "nothing was committed");
    // A fatal error does not change the health.
    assert!(
        callbacks.health_history().is_empty(),
        "{:?}",
        callbacks.health_history()
    );
}

/// A begin that finds the producer in an abortable state aborts, begins
/// again, and stops there: it neither replays nor commits the new
/// transaction, which the batch that follows owns.
#[test]
fn an_abortable_error_at_begin_leaves_a_fresh_transaction_open() {
    let cluster = cluster();
    let (mut endpoint, callbacks, _shutdown) = endpoint(&cluster);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED],
    );
    endpoint.push_buffer(b"breaks the transaction").unwrap();
    wait("a failed delivery", || {
        callbacks.metric("kafka_output_delivery_errors_total") > 0.0
    })
    .unwrap();

    let worker = BatchWorker::run(endpoint, |endpoint| {
        endpoint.drive(1, Phase::Begin { replay: false })
    });
    let (result, endpoint) = worker.finish();
    result.expect("the begin must recover from the abortable state");
    assert!(callbacks.metric("kafka_output_transaction_aborts_total") >= 1.0);
    // The new transaction is open and empty: a commit succeeds and delivers
    // nothing. Without a transaction open, this call fails with a state
    // error; after a replay, the commit delivers the spooled record.
    endpoint
        .kafka_producer
        .commit_transaction(Timeout::Never)
        .expect("a transaction must be open after the begin");
    assert_eq!(
        callbacks.metric("kafka_output_delivered_messages_total"),
        0.0,
        "the begin must not replay"
    );
}

#[test]
fn cancellation_stops_replay_with_room_in_the_queue() {
    for limit in [SPOOL_MEMORY_LIMIT, 1] {
        let cluster = cluster();
        let (mut endpoint, _callbacks, shutdown) = endpoint(&cluster);
        endpoint.spool = ReplaySpool::new(limit, None);
        endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
        endpoint.push_buffer(b"kept for replay").unwrap();
        endpoint
            .kafka_producer
            .abort_transaction(Timeout::Never)
            .unwrap();
        endpoint.kafka_producer.begin_transaction().unwrap();
        shutdown.cancel();
        assert!(
            endpoint
                .replay()
                .unwrap_err()
                .to_string()
                .contains("shutting down")
        );
        assert_eq!(endpoint.spool.len(), 1);
    }
}
