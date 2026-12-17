//! Startup after records were deleted from the output topic, for example by
//! retention, so that the last written transaction is unknown (issue #8216).
//! These tests use the Kafka test broker, because they delete records.

use super::*;
use crate::test::kafka::KafkaResources;
use feldera_types::transport::kafka::default_redpanda_server;
use std::ops::Range;

/// A sink on `topic` whose pipeline replays transactions through
/// `last_replay`.
fn sink(
    topic: &str,
    last_replay: Option<u64>,
    ignore_unknown_last_transaction: bool,
) -> (KafkaOutputEndpoint, Arc<RecordingCallbacks>) {
    let config = serde_json::from_value(json!({
        "topic": topic,
        "bootstrap.servers": default_redpanda_server(),
        "initialization_timeout": "30s",
        "fault_tolerance": {
            "ignore_unknown_last_transaction": ignore_unknown_last_transaction,
        }
    }))
    .unwrap();
    let mut endpoint =
        KafkaOutputEndpoint::new(config, CancellationToken::new(), None, Arc::default()).unwrap();
    let callbacks = Arc::new(RecordingCallbacks::with_replay(last_replay));
    endpoint.connect(callbacks.clone()).unwrap();
    (endpoint, callbacks)
}

/// Writes one record in each of `transactions` to `topic`, which has one
/// partition, then deletes all of its records, as retention does. Returns the
/// offset where the topic now starts and ends.
fn write_then_delete(resources: &KafkaResources, topic: &str, transactions: Range<u64>) -> i64 {
    let n_transactions = transactions.clone().count();
    let (mut endpoint, _) = sink(topic, None, false);
    for transaction in transactions {
        endpoint
            .batch_start(transaction, OutputBatchType::Delta)
            .unwrap();
        endpoint
            .push_buffer(format!("first run {transaction}").as_bytes())
            .unwrap();
        endpoint.batch_end().unwrap();
    }
    drop(endpoint);
    // A commit can return before the broker writes its commit marker, and
    // until then the high watermark stops before the last transaction.
    wait(|| committed(topic).len() == n_transactions, 30_000)
        .unwrap_or_else(|_| panic!("{topic} does not have {n_transactions} committed records"));
    let (_, high) = resources.watermarks(topic, 1)[0].as_ref().copied().unwrap();
    resources.delete_records(topic, 0, high);
    high
}

fn committed(topic: &str) -> Vec<SpooledRecord> {
    read_records(&default_redpanda_server(), topic, 1, "read_committed")
}

/// Writes one record in `transaction` and commits it.
fn write(endpoint: &mut KafkaOutputEndpoint, transaction: u64) {
    endpoint
        .batch_start(transaction, OutputBatchType::Delta)
        .unwrap();
    endpoint
        .push_buffer(format!("second run {transaction}").as_bytes())
        .unwrap();
    endpoint.batch_end().unwrap();
}

/// The topic had transactions 0..=2, retention deleted them, and the pipeline
/// replays transactions through 2. The sink cannot tell which of them it
/// wrote, so it stops with a fatal error and writes nothing.
#[test]
fn a_replay_into_a_deleted_topic_is_fatal() {
    let topic = "ft_unknown_tail_replay";
    let resources = KafkaResources::create_topics(&[(topic, 1)]);
    let end = write_then_delete(&resources, topic, 0..3);

    let (endpoint, callbacks) = sink(topic, Some(2), false);
    assert!(endpoint.tail_unknown);
    let worker = BatchWorker::run(endpoint, |endpoint| {
        endpoint.batch_start(1, OutputBatchType::Delta)?;
        endpoint.push_buffer(b"second run 1")?;
        endpoint.batch_end()
    });
    wait(
        || callbacks.errors().iter().any(|(fatal, ..)| *fatal),
        30_000,
    )
    .unwrap_or_else(|_| panic!("no fatal error: {:?}", callbacks.errors()));
    let errors = callbacks.errors();
    assert!(
        errors[0].2.contains("ignore_unknown_last_transaction"),
        "{errors:?}"
    );
    worker.shutdown.cancel();
    let (result, _) = worker.finish();
    assert!(result.is_err());
    // Nothing reached the topic, not even an aborted transaction.
    assert_eq!(
        resources.watermarks(topic, 1)[0].as_ref().copied().unwrap(),
        (end, end)
    );
}

/// The same, but with `ignore_unknown_last_transaction`: the sink writes the
/// replayed transactions again.
#[test]
fn ignore_unknown_last_transaction_writes_the_replay() {
    let topic = "ft_unknown_tail_ignore";
    let resources = KafkaResources::create_topics(&[(topic, 1)]);
    write_then_delete(&resources, topic, 0..3);

    let (mut endpoint, callbacks) = sink(topic, Some(2), true);
    assert!(endpoint.tail_unknown);
    write(&mut endpoint, 1);
    write(&mut endpoint, 2);
    assert_eq!(callbacks.errors(), Vec::new());
    assert_eq!(committed(topic).len(), 2);
}

/// Deleted records do not matter when the first transaction is not a replay:
/// after a clean stop (no replay) or past the end of the replay.
#[test]
fn a_new_transaction_after_deletion_is_written() {
    for (topic, last_replay) in [
        ("ft_unknown_tail_no_replay", None),
        ("ft_unknown_tail_past_replay", Some(2)),
    ] {
        let resources = KafkaResources::create_topics(&[(topic, 1)]);
        write_then_delete(&resources, topic, 0..3);

        let (mut endpoint, callbacks) = sink(topic, last_replay, false);
        assert!(endpoint.tail_unknown);
        write(&mut endpoint, 3);
        assert_eq!(callbacks.errors(), Vec::new(), "{topic}");
        assert_eq!(committed(topic).len(), 1, "{topic}");
    }
}

/// With nothing deleted, the sink finds the last transaction and skips the
/// replayed transactions that it wrote already.
#[test]
fn a_replay_into_an_intact_topic_skips_written_transactions() {
    let topic = "ft_unknown_tail_intact";
    let _resources = KafkaResources::create_topics(&[(topic, 1)]);
    let (mut endpoint, _) = sink(topic, None, false);
    for transaction in 0..3 {
        write(&mut endpoint, transaction);
    }
    drop(endpoint);

    let (mut endpoint, callbacks) = sink(topic, Some(2), false);
    assert!(!endpoint.tail_unknown);
    assert_eq!(endpoint.next_transaction, 3);
    write(&mut endpoint, 1);
    write(&mut endpoint, 2);
    assert_eq!(callbacks.errors(), Vec::new());
    assert_eq!(committed(topic).len(), 3);
}

/// Records deleted from one partition only: the other partition still gives
/// the last transaction, so the sink skips the replay and reports nothing.
/// Time and size retention delete the newest records last, so this is the
/// usual state of a topic with an idle partition.
#[test]
fn one_intact_partition_is_enough() {
    let topic = "ft_unknown_tail_partial";
    let resources = KafkaResources::create_topics(&[(topic, 2)]);
    let (mut endpoint, _) = sink(topic, None, false);
    // One record per transaction, in turn: partition 0 gets transactions 0
    // and 2, partition 1 gets 1 and 3.
    for transaction in 0..4 {
        write(&mut endpoint, transaction);
    }
    drop(endpoint);
    let (_, high) = resources.watermarks(topic, 2)[0].as_ref().copied().unwrap();
    resources.delete_records(topic, 0, high);
    let before = resources
        .watermarks(topic, 2)
        .into_iter()
        .map(Result::unwrap)
        .collect::<Vec<_>>();

    let (mut endpoint, callbacks) = sink(topic, Some(3), false);
    assert!(!endpoint.tail_unknown);
    assert_eq!(endpoint.next_transaction, 4);
    write(&mut endpoint, 1);
    write(&mut endpoint, 3);
    assert_eq!(callbacks.errors(), Vec::new());
    // The replayed transactions were skipped, so nothing reached the topic.
    let after = resources
        .watermarks(topic, 2)
        .into_iter()
        .map(Result::unwrap)
        .collect::<Vec<_>>();
    assert_eq!(after, before);
}

/// A partition that holds only an aborted transaction, with nothing deleted,
/// has no committed message, but its start offset is 0, so nothing was ever
/// committed to it. The last transaction is known: there is none.
#[test]
fn a_partition_with_only_aborted_data_is_not_unknown() {
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};

    let topic = "ft_unknown_tail_aborted";
    let resources = KafkaResources::create_topics(&[(topic, 1)]);
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", default_redpanda_server())
        .set("transactional.id", "ft_unknown_tail_aborted_producer")
        .create()
        .unwrap();
    producer.init_transactions(Duration::from_secs(30)).unwrap();
    producer.begin_transaction().unwrap();
    producer
        .send(
            BaseRecord::<(), _>::to(topic)
                .partition(0)
                .payload("aborted"),
        )
        .map_err(|(error, _)| error)
        .unwrap();
    producer.flush(Duration::from_secs(30)).unwrap();
    producer.abort_transaction(Duration::from_secs(30)).unwrap();
    drop(producer);
    let (start, high) = resources.watermarks(topic, 1)[0].as_ref().copied().unwrap();
    assert_eq!(start, 0);
    assert!(high > 0);

    let (mut endpoint, callbacks) = sink(topic, Some(2), false);
    assert!(!endpoint.tail_unknown);
    assert_eq!(endpoint.next_transaction, 0);
    write(&mut endpoint, 0);
    assert_eq!(callbacks.errors(), Vec::new());
    assert_eq!(committed(topic).len(), 1);
}
