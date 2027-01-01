//! Kafka topics, a producer, and a consumer of an output topic, for the Kafka suites and the
//! Kafka transport's tests.

use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use anyhow::{Result as AnyResult, anyhow, bail};
use feldera_adapterlib::format::{InputBuffer, Parser};
use feldera_adapterlib::test::{
    ConnectorTestEngine, InputOptions, TestCollection, Updates, ZSet, default_timeout, wait,
};
use feldera_types::config::FormatConfig;
use feldera_types::program_schema::Relation;
use feldera_types::transport::kafka::default_redpanda_server;
use futures::executor::block_on;
use rdkafka::message::{BorrowedMessage, Header, OwnedHeaders};
use rdkafka::{
    ClientConfig, ClientContext, Message, Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication},
    client::{Client, DefaultClientContext},
    config::{FromClientConfig, RDKafkaLogLevel},
    consumer::{BaseConsumer, Consumer},
    error::{KafkaError, RDKafkaErrorCode},
    producer::{BaseRecord, DefaultProducerContext, Producer, ThreadedProducer},
    util::Timeout,
};
use serde_json::Value;
use tracing::{error, info};
use uuid::Uuid;

use crate::test::parser;

/// The `initialization_timeout` of a test's connector: a slow broker does not end its start.
pub const INITIALIZATION_TIMEOUT: &str = "600s";

/// The time limit of one broker call. The tests repeat a call that fails, so this only ends a
/// call whose request or answer is lost.
const BROKER_CALL_TIMEOUT: Duration = Duration::from_secs(60);

pub struct KafkaResources {
    admin_client: AdminClient<DefaultClientContext>,
    topics: Vec<String>,
}

// Checks `consumer` to make sure that all of the topics in `topics` are
// accessible and have the specified number of partitions.
fn check_topics<C: ClientContext>(consumer: &Client<C>, topics: &[(&str, i32)]) -> AnyResult<()> {
    // Retrieve the list of all topics and then filter it.  If the broker is
    // configured to automatically create topics, then asking for each of them
    // individually will create them, which is no good for topics we want to
    // delete.
    let metadata = consumer.fetch_metadata(None, BROKER_CALL_TIMEOUT)?;

    for &(topic, partitions) in topics.iter() {
        let cur_partitions = metadata
            .topics()
            .iter()
            .find(|m| m.name() == topic)
            .map(|mt| mt.partitions().len())
            .unwrap_or(0) as i32;
        if cur_partitions != partitions {
            bail!("{topic} has {cur_partitions} partitions, waiting for {partitions}");
        }
        if partitions > 0 {
            for partition in 0..partitions {
                consumer
                    .fetch_watermarks(topic, partition, BROKER_CALL_TIMEOUT)
                    .map_err(|e| anyhow!("topic {topic}: {e}"))?;
            }
        }
    }
    Ok(())
}

/// Waits until each of `topics` has its number of partitions.
fn wait_for_topics<C: ClientContext>(client: &Client<C>, topics: &[(&str, i32)]) {
    let mut last_error = String::new();
    wait(&format!("the topics {topics:?}"), || {
        match check_topics(client, topics) {
            Ok(()) => true,
            Err(error) => {
                let error = error.to_string();
                if error != last_error {
                    info!("waiting for the topics {topics:?}: {error}");
                    last_error = error;
                }
                false
            }
        }
    })
    .unwrap_or_else(|timeout| panic!("{timeout}: {last_error}"));
}

/// Returns the low and high watermarks of `partition` of `topic`, or the last error if the
/// broker does not give them.
pub fn fetch_watermarks<C: ClientContext>(
    client: &Client<C>,
    topic: &str,
    partition: i32,
) -> AnyResult<(i64, i64)> {
    let mut last_error = None;
    let mut watermarks = None;
    wait(&format!("the watermarks of partition {partition}"), || {
        match client.fetch_watermarks(topic, partition, BROKER_CALL_TIMEOUT) {
            Ok(answer) => watermarks = Some(answer),
            Err(error) => last_error = Some(error),
        }
        watermarks.is_some()
    })
    .map_err(|timeout| anyhow!("{timeout}: {last_error:?}"))?;
    Ok(watermarks.unwrap())
}

/// Panics if `error` of a test's consumer is fatal. librdkafka recovers from the others, such as
/// a lost connection.
fn check_consumer_error(error: KafkaError) {
    if error.rdkafka_error_code() == Some(RDKafkaErrorCode::Fatal) {
        panic!("fatal error of a test's consumer: {error}");
    }
    info!("ignored error of a test's consumer: {error}");
}

/// Reads `partition` of `topic` from its start to its end, and passes each message that
/// `isolation_level` shows to `on_message`. Every transaction on the partition must have ended.
///
/// A broker answers EndTxn before it writes the commit markers, so a read_committed watermark
/// can lag an ended transaction. The end is therefore the read_uncommitted high watermark, which
/// a read_committed consumer reaches only after the markers.
pub fn read_partition(
    bootstrap_servers: &str,
    topic: &str,
    partition: i32,
    isolation_level: &str,
    mut on_message: impl FnMut(&BorrowedMessage),
) {
    let consumer = |isolation_level: &str| -> BaseConsumer {
        ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("group.id", "test-reader")
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "true")
            .set("isolation.level", isolation_level)
            .create()
            .unwrap()
    };
    let uncommitted = consumer("read_uncommitted");
    let watermarks = || fetch_watermarks(uncommitted.client(), topic, partition).unwrap();
    let (low, high) = watermarks();
    if low == high {
        return;
    }
    let consumer = consumer(isolation_level);
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(topic, partition, Offset::Offset(low))
        .unwrap();
    consumer.assign(&assignment).unwrap();
    let mut last_eof = None;
    wait(&format!("the consumer to reach the end of {topic}[{partition}]"), || {
        while let Some(event) = consumer.poll(Duration::from_millis(100)) {
            match event {
                Ok(message) => on_message(&message),
                Err(KafkaError::PartitionEOF(_)) => {
                    let position = consumer.position().unwrap();
                    let position = position.find_partition(topic, partition).unwrap().offset();
                    let (_, high) = watermarks();
                    last_eof = Some((position, high));
                    return position == Offset::Offset(high);
                }
                Err(error) => check_consumer_error(error),
            }
        }
        false
    })
    .unwrap_or_else(|timeout| {
        panic!(
            "{timeout}; last end that it saw (position, high watermark): {last_eof:?}; an open transaction holds a read_committed consumer below the high watermark"
        )
    });
}

/// Returns options that give the broker as long as the waits of the tests.
fn admin_options() -> AdminOptions {
    AdminOptions::new().request_timeout(Some(default_timeout()))
}

/// Returns a topic name that starts with `prefix` and that no other call returns, so that the
/// cases of several processes share one broker.
pub fn unique_topic(prefix: &str) -> String {
    format!("{prefix}_{}", Uuid::new_v4().simple())
}

/// Returns the file whose lock serializes topic setup, in the temporary directory that every
/// test process on this machine shares.
fn topic_setup_lock_path() -> PathBuf {
    std::env::temp_dir().join("feldera-kafka-test-topics.lock")
}

/// Opens `path` and waits for its exclusive lock, which lasts until the returned file is
/// dropped. Unlike a mutex, the lock also excludes holders in other processes.
fn lock_file(path: &Path) -> File {
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .unwrap_or_else(|error| panic!("cannot open {}: {error}", path.display()));
    file.lock()
        .unwrap_or_else(|error| panic!("cannot lock {}: {error}", path.display()));
    file
}

/// An object that creates Kafka topics on startup and deletes them
/// on drop.  Helps make sure that test runs don't leave garbage behind.
impl KafkaResources {
    /// `(topic, n_partitions)` creates a topic with `n_partitions` partitions.
    /// If `n_partitions` is 0 then the topic is deleted instead.
    pub fn create_topics(topics: &[(&str, i32)]) -> Self {
        Self::create_topics_with_config(topics, &[])
    }

    /// Like [`Self::create_topics`], but also sets each `(name, value)` in
    /// `config` (for example, `("cleanup.policy", "compact")`) on every topic
    /// that it creates.
    pub fn create_topics_with_config(topics: &[(&str, i32)], config: &[(&str, &str)]) -> Self {
        // Kafka does not handle topic deletion and creation consistently when
        // multiple operations are performed in parallel, so serialize calls to
        // this function, also across the processes that run the tests.
        let _lock = lock_file(&topic_setup_lock_path());

        let mut admin_config = ClientConfig::new();
        admin_config
            .set("bootstrap.servers", default_redpanda_server())
            .set_log_level(RDKafkaLogLevel::Debug);
        let admin_client = AdminClient::from_config(&admin_config).unwrap();

        // Delete topics if they exist from previous failed runs that crashed before
        // cleaning up.  Otherwise, it may take a long time to re-join a
        // group whose members are dead, plus the old topics may contain
        // messages that will mess up our tests.
        //
        // We wait for deletion to finish before creating topics, because Kafka
        // doesn't seem to always do what we want if we tell it to re-create a
        // topic before it's been fully deleted.
        let delete_topics = topics
            .iter()
            .map(|(topic_name, _partitions)| &**topic_name)
            .collect::<Vec<_>>();
        let _ = block_on(admin_client.delete_topics(&delete_topics, &admin_options()));
        let deleted_topics: Vec<_> = topics.iter().map(|(name, _)| (*name, 0)).collect();
        wait_for_topics(admin_client.inner(), &deleted_topics);

        // Now create the topics and wait for the creations to complete.
        let new_topics = topics
            .iter()
            .filter(|&(_topic_name, partitions)| *partitions > 0)
            .map(|(topic_name, partitions)| {
                config.iter().fold(
                    NewTopic::new(topic_name, *partitions, TopicReplication::Fixed(1)),
                    |topic, (name, value)| topic.set(name, value),
                )
            })
            .collect::<Vec<_>>();
        if !new_topics.is_empty() {
            block_on(admin_client.create_topics(&new_topics, &admin_options())).unwrap();
            wait_for_topics(admin_client.inner(), topics);
        }
        Self {
            admin_client,
            topics: topics
                .iter()
                .map(|(topic_name, _)| topic_name.to_string())
                .collect::<Vec<_>>(),
        }
    }

    pub fn add_partition(&self, topic: &str, new_partition_count: usize) {
        block_on(self.admin_client.create_partitions(
            &[NewPartitions::new(topic, new_partition_count)],
            &admin_options(),
        ))
        .unwrap();
        wait_for_topics(
            self.admin_client.inner(),
            &[(topic, new_partition_count as i32)],
        );
    }

    /// Returns the low and high watermarks of partitions `0..n_partitions` of `topic`, or the
    /// error of a partition whose watermarks the broker does not give.
    pub fn watermarks(&self, topic: &str, n_partitions: usize) -> Vec<AnyResult<(i64, i64)>> {
        (0..n_partitions as i32)
            .map(|partition| fetch_watermarks(self.admin_client.inner(), topic, partition))
            .collect()
    }

    /// Deletes the messages before `offset` in `partition` of `topic`, as
    /// retention does.
    pub fn delete_records(&self, topic: &str, partition: i32, offset: i64) {
        let mut offsets = TopicPartitionList::new();
        offsets
            .add_partition_offset(topic, partition, Offset::Offset(offset))
            .unwrap();
        let result =
            block_on(self.admin_client.delete_records(&offsets, &admin_options())).unwrap();
        for element in result.elements() {
            element.error().unwrap();
        }
    }
}

impl Drop for KafkaResources {
    fn drop(&mut self) {
        let topic_names = self
            .topics
            .iter()
            .map(|topic_name| &**topic_name)
            .collect::<Vec<_>>();
        let _ = block_on(
            self.admin_client
                .delete_topics(&topic_names, &admin_options()),
        )
        .map_err(|e| error!("Failed to delete topics {topic_names:?}: {e}"));
    }
}

/// A producer of test messages to the local broker.
///
/// Dropping it discards the messages it has not delivered yet, so a test that sends without
/// waiting for delivery keeps it alive until the messages are consumed.
pub struct TestProducer {
    pub producer: ThreadedProducer<DefaultProducerContext>,
}

impl Default for TestProducer {
    fn default() -> Self {
        Self::new()
    }
}

impl TestProducer {
    pub fn new() -> Self {
        let mut producer_config = ClientConfig::new();
        producer_config
            .set("bootstrap.servers", default_redpanda_server())
            .set("message.timeout.ms", "0") // infinite timeout
            .set_log_level(RDKafkaLogLevel::Debug);
        let producer = ThreadedProducer::from_config(&producer_config).unwrap();

        Self { producer }
    }

    /// Sends each of `messages` to `topic` as one message, without waiting for delivery.
    pub fn send_to_topic(&self, messages: &[Vec<u8>], topic: &str) {
        for message in messages {
            let record = <BaseRecord<(), [u8], ()>>::to(topic).payload(message);
            self.producer.send(record).unwrap();
        }
    }

    /// Like [`Self::send_to_topic`], but each message has the timestamp `timestamp_ms`.
    pub fn send_to_topic_at(&self, messages: &[Vec<u8>], topic: &str, timestamp_ms: i64) {
        for message in messages {
            let record = <BaseRecord<(), [u8], ()>>::to(topic)
                .payload(message)
                .timestamp(timestamp_ms);
            self.producer.send(record).unwrap();
        }
    }

    /// Sends each of `messages` to `partition` of `topic` as one message, without waiting for
    /// delivery.
    pub fn send_to_topic_partition(&self, messages: &[Vec<u8>], topic: &str, partition: i32) {
        for message in messages {
            let record = <BaseRecord<(), [u8], ()>>::to(topic)
                .partition(partition)
                .payload(message);
            self.producer.send(record).unwrap();
        }
    }

    /// Sends `data` to `topic` with `headers`, where a header without a value is `None`, and
    /// waits for delivery.
    pub fn send_message(
        &self,
        data: &[u8],
        topic: &str,
        headers: Option<BTreeMap<String, Option<Vec<u8>>>>,
    ) {
        let mut kafka_headers = OwnedHeaders::new();

        for (key, value) in headers.unwrap_or_default().iter() {
            kafka_headers = kafka_headers.insert(Header {
                key,
                value: value.as_ref().map(|value| value.as_slice()),
            });
        }
        let record = <BaseRecord<(), [u8], ()>>::to(topic)
            .payload(data)
            .headers(kafka_headers);
        self.producer.send(record).unwrap();
        self.producer.flush(Timeout::Never).unwrap();
    }

    /// Sends a message with `key` and no payload to `topic`, and waits for delivery.
    pub fn send_tombstone(&self, key: &[u8], topic: &str) {
        let record = BaseRecord::<[u8], (), ()>::to(topic).key(key);
        self.producer.send(record).unwrap();
        self.producer.flush(Timeout::Never).unwrap();
    }

    /// Sends `string` to `topic`, and waits for delivery.
    pub fn send_string(&self, string: &str, topic: &str) {
        let record = <BaseRecord<(), str, ()>>::to(topic).payload(string);
        self.producer.send(record).unwrap();
        self.producer.flush(Timeout::Never).unwrap();
    }

    /// Sends `string` to `partition` of `topic`, and waits for delivery.
    pub fn send_string_partition(&self, string: &str, topic: &str, partition: i32) {
        let record = <BaseRecord<(), str, ()>>::to(topic)
            .partition(partition)
            .payload(string);
        self.producer.send(record).unwrap();
        self.producer.flush(Timeout::Never).unwrap();
    }

    /// Waits for delivery of the messages sent so far.
    pub fn flush(&self) {
        self.producer.flush(Timeout::Never).unwrap();
    }
}

/// A callback that a [`BufferConsumer`] calls for each message it receives.
type MessageCallback = Box<dyn Fn(&BorrowedMessage) + Send>;

/// A thread that reads an output topic from the start and parses each message into a
/// collection of the engine fixture.
pub struct BufferConsumer {
    thread_handle: Option<JoinHandle<()>>,
    collection: Box<dyn TestCollection>,
    shutdown_flag: Arc<AtomicBool>,
}

impl Drop for BufferConsumer {
    fn drop(&mut self) {
        self.shutdown_flag.store(true, Ordering::Release);
        self.thread_handle.take().unwrap().join().unwrap();
    }
}

impl BufferConsumer {
    /// Starts reading `topic`, parsing each message in the input format `format` with
    /// `format_config` into a fresh collection of `relation`, after passing it to
    /// `message_cb`.
    pub fn new(
        engine: &dyn ConnectorTestEngine,
        relation: &Relation,
        topic: &str,
        format: &str,
        format_config: Value,
        message_cb: Option<MessageCallback>,
    ) -> Self {
        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let shutdown_flag_clone = shutdown_flag.clone();

        let topic = topic.to_string();
        let collection = engine
            .input_collection(relation, &InputOptions::default())
            .unwrap();
        let mut parser = parser(
            collection.as_ref(),
            &FormatConfig {
                name: format.to_string().into(),
                config: format_config,
            },
        );

        let thread_handle = thread::Builder::new()
            .name("test consumer".to_string())
            .spawn(move || {
                // Two consumers of one group would share the partitions of the topic.
                let group_id = format!("test_group_{}", Uuid::new_v4().simple());

                let kafka_consumer = ClientConfig::new()
                    .set("bootstrap.servers", default_redpanda_server())
                    .set("enable.auto.commit", "true")
                    .set("enable.auto.offset.store", "true")
                    .set("auto.offset.reset", "earliest")
                    .set("group.id", &group_id)
                    .create::<BaseConsumer>()
                    .unwrap();

                kafka_consumer.subscribe(&[&topic]).unwrap();

                while !shutdown_flag_clone.load(Ordering::Acquire) {
                    let message = match kafka_consumer.poll(Duration::from_millis(100)) {
                        None => continue,
                        Some(Err(error)) => {
                            check_consumer_error(error);
                            continue;
                        }
                        Some(Ok(message)) => message,
                    };
                    if let Some(cb) = &message_cb {
                        cb(&message)
                    };
                    if let Some(payload) = message.payload() {
                        parser.parse(payload, None).0.flush().unwrap();
                    }
                }
            })
            .unwrap();

        Self {
            thread_handle: Some(thread_handle),
            collection,
            shutdown_flag,
        }
    }

    /// Returns the number of rows read so far.
    pub fn len(&self) -> usize {
        self.collection.len()
    }

    /// Returns `true` if no rows were read since the last [`Self::clear`].
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Forgets the rows read so far.
    pub fn clear(&self) {
        self.collection.reset()
    }

    /// Waits for the rows of `batches` to arrive, then checks that the consumer read exactly
    /// those rows, in any order, each inserted once per unit of weight.
    pub fn wait_for_output_unordered(&self, batches: &[Updates]) {
        let count: usize = batches.iter().map(Updates::len).sum();
        let mut received = 0;
        wait(&format!("{count} records"), move || {
            let n = self.len();
            if n != received {
                info!("waiting for {count} records (received {n})");
                received = n;
            }
            n >= count
        })
        .unwrap();
        let mut expected = ZSet::empty(self.collection.schema()).unwrap();
        for batch in batches {
            expected.add(&batch.zset().unwrap()).unwrap();
        }
        let updates = self.collection.updates().unwrap();
        assert!(updates.weights().iter().all(|weight| *weight == 1));
        assert_eq!(updates.zset().unwrap(), expected);
    }
}

/// Returns each batch of `data` as one message of CSV records.
pub fn csv_messages<T: serde::Serialize>(data: &[Vec<T>]) -> Vec<Vec<u8>> {
    data.iter()
        .map(|batch| {
            let mut writer = csv::WriterBuilder::new()
                .has_headers(false)
                .from_writer(Vec::with_capacity(batch.len() * 32));
            for val in batch {
                writer.serialize(val).unwrap();
            }
            writer.flush().unwrap();
            writer.into_inner().unwrap()
        })
        .collect()
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use std::fs::{File, TryLockError};

    use super::lock_file;

    /// The lock excludes another open file of the same path, as it excludes another process.
    #[test]
    fn a_topic_setup_lock_excludes_another_holder() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topics.lock");
        let held = lock_file(&path);
        let other = File::options().write(true).open(&path).unwrap();
        assert!(matches!(other.try_lock(), Err(TryLockError::WouldBlock)));
        drop(held);
        other.try_lock().unwrap();
    }
}
