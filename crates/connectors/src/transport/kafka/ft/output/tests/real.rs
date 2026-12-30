//! Recovery tests using the normal Kafka test service and a per-test proxy.
//! The proxy changes connectivity and response timing; the real broker decides
//! transaction outcomes and read_committed visibility.

use super::proxy::BrokerProxy;
use super::*;
use crate::test::kafka::{INITIALIZATION_TIMEOUT, KafkaResources, fetch_watermarks};
use rdkafka::producer::PurgeConfig;

/// A connected sink on `topic` of the broker behind `proxy`.
fn endpoint(topic: &str, proxy: &BrokerProxy) -> (KafkaOutputEndpoint, Arc<RecordingCallbacks>) {
    endpoint_with(topic, proxy, json!({}))
}

/// Like [`endpoint`], with `producer_options`.
fn endpoint_with(
    topic: &str,
    proxy: &BrokerProxy,
    producer_options: serde_json::Value,
) -> (KafkaOutputEndpoint, Arc<RecordingCallbacks>) {
    let config = serde_json::from_value(json!({
        "topic": topic,
        "bootstrap.servers": proxy.address,
        "initialization_timeout": INITIALIZATION_TIMEOUT,
        "fault_tolerance": { "producer_options": producer_options }
    }))
    .unwrap();
    let mut endpoint =
        KafkaOutputEndpoint::new(config, CancellationToken::new(), None, Arc::default()).unwrap();
    let callbacks = Arc::new(RecordingCallbacks::default());
    endpoint.connect(callbacks.clone()).unwrap();
    (endpoint, callbacks)
}

/// Returns the end of partition 0 of `topic`. With read_committed, this is where its first
/// open transaction starts.
fn high_watermark(topic: &str, isolation: &str) -> i64 {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", default_redpanda_server())
        .set("group.id", "watermark")
        .set("isolation.level", isolation)
        .create()
        .unwrap();
    fetch_watermarks(consumer.client(), topic, 0).unwrap().1
}

/// Whether the broker has ended every transaction on `topic`.
fn transactions_are_decided(topic: &str) -> bool {
    high_watermark(topic, "read_committed") == high_watermark(topic, "read_uncommitted")
}

#[test]
fn an_outage_replays_a_spilled_transaction_exactly_once() {
    let topic = "ft_recovery_spilled_outage";
    let _topics = KafkaResources::create_topics(&[(topic, 3)]);
    let proxy = BrokerProxy::new(default_redpanda_server());
    let (mut endpoint, callbacks) = endpoint(topic, &proxy);
    // Exercise the endpoint's disk path without making the test allocate 64 MiB.
    endpoint.spool = ReplaySpool::new(1024, None);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    for _ in 0..3 {
        endpoint
            .push_key(None, Some(&[b'a'; 1024]), &[("header", Some(b"value"))])
            .unwrap();
    }
    wait("the delivery of three records", || {
        callbacks.metric("kafka_output_delivered_messages_total") == 3.0
    })
    .unwrap();
    proxy.disconnect();
    endpoint.push_key(None, None, &[("null", None)]).unwrap();
    endpoint.push_buffer(b"after disconnect").unwrap();
    // Fail the two deliveries now, as `message.timeout.ms` does later.
    endpoint
        .kafka_producer
        .purge(PurgeConfig::default().queue().inflight());
    wait("two failed deliveries", || {
        callbacks.metric("kafka_output_delivery_errors_total") == 2.0
    })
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
    wait("the sink to report itself unhealthy", || {
        matches!(
            callbacks.health_status(),
            Some(ConnectorHealthStatus::Unhealthy)
        )
    })
    .unwrap();
    proxy.reconnect();
    wait("the recovery to end", || {
        worker.handle.as_ref().unwrap().is_finished()
            || callbacks.errors().iter().any(|(fatal, ..)| *fatal)
    })
    .unwrap_or_else(|timeout| {
        panic!(
            "{timeout}; {:?}; {:?}",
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
    let (mut endpoint, callbacks) = endpoint(topic, &proxy);
    endpoint.transaction_api_timeout = SHORT_API_TIMEOUT;
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"committed before its reply").unwrap();
    proxy.hold_commit(true);
    let worker = BatchWorker::new(endpoint);
    wait("the proxy to hold the commit", || proxy.held_commits() > 0).unwrap();
    let before = committed(topic, 1);
    assert_eq!(before.len(), 1);
    wait("a retry of the commit", || {
        callbacks.metric("kafka_output_commit_retries_total") > 0.0
    })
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
    let (mut endpoint, callbacks) = endpoint(topic, &proxy);
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    endpoint.push_buffer(b"read before its markers").unwrap();
    wait("the delivery of the record", || {
        callbacks.metric("kafka_output_delivered_messages_total") == 1.0
    })
    .unwrap();
    // The record is on the broker and nothing has committed it yet: the
    // read_committed watermark is below the read_uncommitted one.
    wait("the open transaction on the broker", || {
        !transactions_are_decided(topic)
    })
    .unwrap();
    proxy.hold_commit(true);
    // The reader goes through the proxy so the test can see its first Fetch,
    // which follows its watermark query. The worker does not exist yet, so
    // the transaction is still open at that point.
    let reader = std::thread::spawn({
        let bootstrap = proxy.address.clone();
        let topic = topic.to_owned();
        move || read_records(&bootstrap, &topic, 1, "read_committed")
    });
    wait("the reader to fetch", || proxy.fetches() > 0).unwrap();
    let worker = BatchWorker::new(endpoint);
    wait("the proxy to hold the commit", || proxy.held_commits() > 0).unwrap();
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
    let (mut output, _) = endpoint(topic, &proxy);
    output.transaction_api_timeout = SHORT_API_TIMEOUT;
    output.batch_start(0, OutputBatchType::Delta).unwrap();
    output.push_buffer(b"committed before shutdown").unwrap();
    proxy.hold_commit(true);
    let worker = BatchWorker::new(output);
    wait("the proxy to hold the commit", || proxy.held_commits() > 0).unwrap();
    assert_eq!(committed(topic, 1).len(), 1);
    worker.shutdown.cancel();
    let (result, output) = worker.finish();
    assert!(result.is_err());
    assert_eq!(output.spool.len(), 1);
    drop(output);
    proxy.hold_commit(false);

    let (mut output, _) = endpoint(topic, &proxy);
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
    let (mut old, old_callbacks) = endpoint(topic, &proxy);
    old.batch_start(0, OutputBatchType::Delta).unwrap();
    old.push_buffer(b"first copy").unwrap();
    wait("the delivery of the record", || {
        old_callbacks.metric("kafka_output_delivered_messages_total") == 1.0
    })
    .unwrap();
    // This fences `old` and aborts its transaction.
    let (mut new, new_callbacks) = endpoint(topic, &proxy);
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
    let (mut output, callbacks) =
        endpoint_with(topic, &proxy, json!({"transaction.timeout.ms": "3000"}));
    output.batch_start(0, OutputBatchType::Delta).unwrap();
    output.push_buffer(b"before outage").unwrap();
    // A slow broker does not acknowledge the record before it expires. The sink recovers from
    // that too.
    wait("the record to be delivered or to expire", || {
        callbacks.metric("kafka_output_delivered_messages_total") == 1.0
            || callbacks.metric("kafka_output_delivery_errors_total") > 0.0
    })
    .unwrap();
    proxy.disconnect();
    output.push_buffer(b"during outage").unwrap();
    wait("a failed delivery", || {
        callbacks.metric("kafka_output_delivery_errors_total") > 0.0
    })
    .unwrap();
    wait("the broker to expire the transaction", || {
        transactions_are_decided(topic)
    })
    .unwrap();
    let worker = BatchWorker::new(output);
    proxy.reconnect();
    wait("the sink's call to end or to fail", || {
        worker.handle.as_ref().unwrap().is_finished()
            || callbacks.errors().iter().any(|(fatal, ..)| *fatal)
    })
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
