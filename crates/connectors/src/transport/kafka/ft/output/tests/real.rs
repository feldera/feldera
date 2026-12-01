//! Recovery tests using the normal Kafka test service and a per-test proxy.
//! The proxy changes connectivity and response timing; the real broker decides
//! transaction outcomes and read_committed visibility.

use super::proxy::BrokerProxy;
use super::*;
use crate::test::kafka::KafkaResources;
use feldera_types::transport::kafka::default_redpanda_server;

fn endpoint(
    topic: &str,
    proxy: &BrokerProxy,
    transaction_timeout_ms: u64,
    message_timeout_ms: u64,
) -> (KafkaOutputEndpoint, Arc<RecordingCallbacks>) {
    let config = serde_json::from_value(json!({
        "topic": topic,
        "bootstrap.servers": proxy.address,
        "initialization_timeout": "30s",
        "fault_tolerance": {
            "producer_options": {
                "transaction.timeout.ms": transaction_timeout_ms.to_string(),
                "message.timeout.ms": message_timeout_ms.to_string(),
            }
        }
    }))
    .unwrap();
    let mut endpoint =
        KafkaOutputEndpoint::new(config, CancellationToken::new(), None, Arc::default()).unwrap();
    let callbacks = Arc::new(RecordingCallbacks::default());
    endpoint.connect(callbacks.clone()).unwrap();
    (endpoint, callbacks)
}

fn high_watermark(topic: &str, isolation: &str) -> i64 {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", default_redpanda_server())
        .set("group.id", "watermark")
        .set("isolation.level", isolation)
        .create()
        .unwrap();
    consumer
        .fetch_watermarks(topic, 0, Duration::from_secs(10))
        .unwrap()
        .1
}

fn committed(topic: &str, partitions: i32) -> Vec<SpooledRecord> {
    read_records(
        &default_redpanda_server(),
        topic,
        partitions,
        "read_committed",
    )
}

#[test]
fn an_outage_replays_a_spilled_transaction_exactly_once() {
    let topic = "ft_recovery_spilled_outage";
    let _topics = KafkaResources::create_topics(&[(topic, 3)]);
    let proxy = BrokerProxy::new(default_redpanda_server());
    let (mut endpoint, callbacks) = endpoint(topic, &proxy, 60_000, 1000);
    // Exercise the endpoint's disk path without making the test allocate 64 MiB.
    endpoint.spool = ReplaySpool::new(1024, None);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    for _ in 0..3 {
        endpoint
            .push_key(None, Some(&[b'a'; 1024]), &[("header", Some(b"value"))])
            .unwrap();
    }
    wait(
        || callbacks.metric("kafka_output_delivered_messages_total") == 3.0,
        30_000,
    )
    .unwrap();
    proxy.disconnect();
    let outage = Instant::now();
    endpoint.push_key(None, None, &[("null", None)]).unwrap();
    endpoint.push_buffer(b"after disconnect").unwrap();
    wait(
        || {
            outage.elapsed() >= Duration::from_secs(3)
                && callbacks.metric("kafka_output_delivery_errors_total") > 0.0
        },
        30_000,
    )
    .unwrap();
    assert!(endpoint.spool.is_spilled());
    let mut expected = Vec::new();
    endpoint
        .spool
        .replay(|_, record| {
            expected.push(record.clone());
            Ok(())
        })
        .unwrap();
    let worker = BatchWorker::new(endpoint);
    wait(
        || {
            matches!(
                callbacks.health_status(),
                Some(ConnectorHealthStatus::Unhealthy)
            )
        },
        30_000,
    )
    .unwrap();
    proxy.reconnect();
    wait(
        || {
            worker.handle.as_ref().unwrap().is_finished()
                || callbacks.errors().iter().any(|(fatal, ..)| *fatal)
        },
        30_000,
    )
    .unwrap_or_else(|_| {
        panic!(
            "recovery stalled: {:?}; {:?}",
            callbacks.errors(),
            callbacks.health_history()
        )
    });
    assert!(
        !callbacks.errors().iter().any(|(fatal, ..)| *fatal),
        "{:?}",
        callbacks.errors()
    );
    let (result, mut endpoint) = worker.finish();
    result.unwrap();
    assert!(callbacks.metric("kafka_output_transaction_aborts_total") >= 1.0);
    assert!(matches!(
        callbacks.health_status(),
        Some(ConnectorHealthStatus::Healthy)
    ));
    assert!(endpoint.spool.is_empty());
    assert!(!endpoint.spool.is_spilled());
    expected.sort_by_key(|r| (r.partition, r.key.clone()));
    let mut actual = committed(topic, 3);
    actual.sort_by_key(|r| (r.partition, r.key.clone()));
    assert_eq!(actual, expected);
    // At least the three acknowledged records also exist in an aborted attempt.
    // They must be present in the log but absent from read_committed output.
    assert!(
        read_records(&default_redpanda_server(), topic, 3, "read_uncommitted").len() > actual.len()
    );
    endpoint.batch_start(1, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"next transaction").unwrap();
    endpoint.batch_end().unwrap();
    assert_eq!(committed(topic, 3).len(), expected.len() + 1);
}

#[test]
fn a_committed_transaction_with_a_delayed_reply_is_not_replayed() {
    let topic = "ft_recovery_delayed_commit";
    let _topics = KafkaResources::create_topics(&[(topic, 1)]);
    let proxy = BrokerProxy::new(default_redpanda_server());
    let (mut endpoint, callbacks) = endpoint(topic, &proxy, 60_000, 60_000);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"committed before its reply").unwrap();
    proxy.hold_commit(true);
    let worker = BatchWorker::new(endpoint);
    wait(|| proxy.held_commits() > 0, 30_000).unwrap();
    let before = committed(topic, 1);
    assert_eq!(before.len(), 1);
    wait(
        || callbacks.metric("kafka_output_commit_retries_total") > 0.0,
        30_000,
    )
    .unwrap();
    proxy.hold_commit(false);
    let (result, _endpoint) = worker.finish();
    result.unwrap();
    assert_eq!(
        callbacks.metric("kafka_output_transaction_aborts_total"),
        0.0
    );
    assert_eq!(committed(topic, 1), before);
}

/// The broker answers EndTxn before it writes the commit markers, so a read
/// that starts while the transaction is open must not judge the end of the
/// partition by a watermark it took before the markers landed.
#[test]
fn a_read_that_starts_before_the_commit_lands_sees_it() {
    let topic = "ft_recovery_early_read";
    let _topics = KafkaResources::create_topics(&[(topic, 1)]);
    let proxy = BrokerProxy::new(default_redpanda_server());
    let (mut endpoint, callbacks) = endpoint(topic, &proxy, 60_000, 60_000);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"read before its markers").unwrap();
    wait(
        || callbacks.metric("kafka_output_delivered_messages_total") == 1.0,
        30_000,
    )
    .unwrap();
    // The record is on the broker and nothing has committed it yet: the
    // read_committed watermark is below the read_uncommitted one.
    assert!(high_watermark(topic, "read_committed") < high_watermark(topic, "read_uncommitted"));
    proxy.hold_commit(true);
    // The reader goes through the proxy so the test can see its first Fetch,
    // which follows its watermark query. The worker does not exist yet, so
    // the transaction is still open at that point.
    let reader = std::thread::spawn({
        let bootstrap = proxy.address.clone();
        let topic = topic.to_owned();
        move || read_records(&bootstrap, &topic, 1, "read_committed")
    });
    wait(|| proxy.fetches() > 0, 30_000).unwrap();
    let worker = BatchWorker::new(endpoint);
    wait(|| proxy.held_commits() > 0, 30_000).unwrap();
    assert_eq!(reader.join().unwrap().len(), 1);
    proxy.hold_commit(false);
    let (result, _) = worker.finish();
    result.unwrap();
}

#[test]
fn restart_skips_a_commit_whose_reply_was_lost() {
    let topic = "ft_recovery_lost_commit";
    let _topics = KafkaResources::create_topics(&[(topic, 1)]);
    let proxy = BrokerProxy::new(default_redpanda_server());
    let (mut output, _) = endpoint(topic, &proxy, 60_000, 60_000);
    output.batch_start(0, OutputBatchType::Delta).unwrap();
    output.push_buffer(b"committed before shutdown").unwrap();
    proxy.hold_commit(true);
    let worker = BatchWorker::new(output);
    wait(|| proxy.held_commits() > 0, 30_000).unwrap();
    assert_eq!(committed(topic, 1).len(), 1);
    worker.shutdown.cancel();
    let (result, output) = worker.finish();
    assert!(result.is_err());
    assert_eq!(output.spool.len(), 1);
    drop(output);
    proxy.hold_commit(false);

    let (mut output, _) = endpoint(topic, &proxy, 60_000, 60_000);
    assert_eq!(output.next_transaction, 1);
    output.batch_start(0, OutputBatchType::Delta).unwrap();
    output.push_buffer(b"committed before shutdown").unwrap();
    output.batch_end().unwrap();
    output.batch_start(1, OutputBatchType::Delta).unwrap();
    output.push_buffer(b"after restart").unwrap();
    output.batch_end().unwrap();
    let messages = committed(topic, 1);
    assert_eq!(messages.len(), 2);
    assert_eq!(
        messages[0].payload.as_deref(),
        Some(b"committed before shutdown".as_slice())
    );
    assert_eq!(
        messages[1].payload.as_deref(),
        Some(b"after restart".as_slice())
    );
}

/// Two producers with the same `transactional.id` fence each other, and each
/// one replaces its producer as a restart would, so neither stops. The
/// topic still holds each transaction once: the fenced producer commits
/// transaction 0 again, and the other one then finds it committed and skips
/// it.
#[test]
fn fenced_producers_recover_and_commit_each_transaction_once() {
    let topic = "ft_recovery_real_fence";
    let _topics = KafkaResources::create_topics(&[(topic, 1)]);
    let proxy = BrokerProxy::new(default_redpanda_server());
    let (mut old, old_callbacks) = endpoint(topic, &proxy, 60_000, 60_000);
    old.batch_start(0, OutputBatchType::Delta).unwrap();
    old.push_buffer(b"first copy").unwrap();
    wait(
        || old_callbacks.metric("kafka_output_delivered_messages_total") == 1.0,
        30_000,
    )
    .unwrap();
    // This fences `old` and aborts its transaction.
    let (mut new, new_callbacks) = endpoint(topic, &proxy, 60_000, 60_000);
    let (result, _old) = BatchWorker::new(old).finish();
    result.expect("the fenced producer must be replaced");
    for callbacks in [&old_callbacks, &new_callbacks] {
        assert!(
            !callbacks.errors().iter().any(|(fatal, ..)| *fatal),
            "{:?}",
            callbacks.errors()
        );
    }

    // `old` took the `transactional.id` back and committed transaction 0, so
    // `new` replaces its producer and skips it.
    new.batch_start(0, OutputBatchType::Delta).unwrap();
    new.push_buffer(b"second copy").unwrap();
    new.batch_end().unwrap();
    assert_eq!(new.next_transaction, 1);
    new.batch_start(1, OutputBatchType::Delta).unwrap();
    new.push_buffer(b"transaction 1").unwrap();
    new.batch_end().unwrap();
    assert!(
        !new_callbacks.errors().iter().any(|(fatal, ..)| *fatal),
        "{:?}",
        new_callbacks.errors()
    );

    let messages = committed(topic, 1);
    let payloads = messages
        .iter()
        .map(|message| message.payload.as_deref().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        payloads,
        [b"first copy".as_slice(), b"transaction 1".as_slice()]
    );
}

/// The broker can fence a producer after it expires the producer's
/// transaction. The sink then replaces the producer, as a restart would, and
/// commits exactly one copy without a fatal error (issue #8151). A broker
/// that permits an abort and a replay after the expiry gives the same result.
#[test]
fn a_broker_timeout_recovers_without_a_restart() {
    let topic = "ft_recovery_expired_transaction";
    let _topics = KafkaResources::create_topics(&[(topic, 1)]);
    let proxy = BrokerProxy::new(default_redpanda_server());
    let (mut output, callbacks) = endpoint(topic, &proxy, 3000, 3000);
    output.batch_start(0, OutputBatchType::Delta).unwrap();
    output.push_buffer(b"before outage").unwrap();
    wait(
        || callbacks.metric("kafka_output_delivered_messages_total") == 1.0,
        30_000,
    )
    .unwrap();
    proxy.disconnect();
    let outage = Instant::now();
    output.push_buffer(b"during outage").unwrap();
    wait(
        || {
            outage.elapsed() >= Duration::from_secs(3)
                && callbacks.metric("kafka_output_delivery_errors_total") > 0.0
        },
        30_000,
    )
    .unwrap();
    let worker = BatchWorker::new(output);
    proxy.reconnect();
    wait(
        || {
            worker.handle.as_ref().unwrap().is_finished()
                || callbacks.errors().iter().any(|(fatal, ..)| *fatal)
        },
        60_000,
    )
    .unwrap();
    assert!(
        !callbacks.errors().iter().any(|(fatal, ..)| *fatal),
        "{:?}",
        callbacks.errors()
    );
    let (result, mut output) = worker.finish();
    result.unwrap();
    assert!(output.spool.is_empty());
    output.batch_start(1, OutputBatchType::Delta).unwrap();
    output.push_buffer(b"after outage").unwrap();
    output.batch_end().unwrap();

    let messages = committed(topic, 1);
    let payloads = messages
        .iter()
        .map(|message| message.payload.as_deref().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        payloads,
        [
            b"before outage".as_slice(),
            b"during outage".as_slice(),
            b"after outage".as_slice()
        ]
    );
}
