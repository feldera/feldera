//! Fault-tolerant Kafka input and output transports.
//!
//! For output to Kafka, we need to be able to discard duplicate output.  We do
//! that by recording the transaction number in each output message: as the
//! key of a keyless message, or in a header of a message whose key the caller
//! supplies.  On initialization, we read the final transaction number and
//! discard any output for duplicate transactions.  We use Kafka transactions
//! to avoid writing partial output for a transaction.
mod input;
mod output;
mod spool;

use anyhow::{Context, Error as AnyError, Result as AnyResult, bail};
use feldera_types::transport::kafka::{
    KafkaLogLevel, check_kafka_options, default_redpanda_server,
};
use rdkafka::{
    ClientConfig, ClientContext, Offset, TopicPartitionList,
    client::Client as KafkaClient,
    consumer::{BaseConsumer, Consumer, ConsumerContext},
    error::{KafkaError, KafkaResult},
    message::BorrowedMessage,
    producer::{Producer, ProducerContext, ThreadedProducer},
    types::RDKafkaErrorCode,
    util::Timeout,
};
use std::{
    collections::BTreeMap,
    fmt::{Display, Formatter, Result as FmtResult},
    marker::PhantomData,
    ops::Range,
    sync::Arc,
    time::Duration,
};
use tracing::{debug, error, warn};
use uuid::Uuid;

pub use input::KafkaFtInputEndpoint;
pub use output::KafkaOutputEndpoint as KafkaFtOutputEndpoint;

use super::{START_CALL_TIMEOUT, StartRetry, rdkafka_loglevel_from, retry_while_starting};

#[cfg(any(test, feature = "testing"))]
#[deny(clippy::disallowed_methods)]
pub mod test;

/// Set `option` to `val`; return an error if `option` is set to a different
/// value.
fn enforce_option<'a>(
    settings: &mut BTreeMap<&'a str, &'a str>,
    option: &'a str,
    val: &'a str,
) -> AnyResult<()> {
    if *settings.entry(option).or_insert(val) != val {
        bail!(
            "cannot override '{option}' option: the Kafka transport adapter sets this option to '{val}'"
        );
    }
    Ok(())
}

/// Set `option` to `val`, if missing.
fn set_option_if_missing<'a>(
    settings: &mut BTreeMap<&'a str, &'a str>,
    option: &'a str,
    val: &'a str,
) {
    settings.entry(option).or_insert(val);
}

/// Returns a Kafka client configuration from `source.kafka_options` as
/// overridden by `type_specific_options`.  The latter should be
/// `&source.consumer_options` or `&source.producer_options` depending on
/// the type of client to be configured.
///
/// `overrides` specifies key-value pairs to override. This function flags
/// an error on if `source` and `type_specific_options` conflict with
/// `overrides`.
///
/// `config_name` is used only in the returned error message, if any.
fn kafka_config(
    kafka_options: &BTreeMap<String, String>,
    type_specific_options: &BTreeMap<String, String>,
    log_level: Option<KafkaLogLevel>,
    overrides: &[(&str, &str)],
    add_group_id: bool,
    config_name: &str,
) -> AnyResult<ClientConfig> {
    let mut settings: BTreeMap<&str, &str> = kafka_options
        .iter()
        .chain(type_specific_options.iter())
        .map(|(o, v)| (o.as_str(), v.as_str()))
        .collect();
    check_kafka_options(&settings).map_err(AnyError::msg)?;
    for (option, val) in overrides {
        enforce_option(&mut settings, option, val)
            .with_context(|| format!("Failed to validate Kafka options for {config_name}"))?;
    }

    // Set a unique `group.id` to ensure that we don't conflict with any
    // existing consumer group.  In experiments, Kafka won't create any
    // consumer group on the backend unless we implicitly (with
    // `enable.auto.commit`) or explicitly commit an offset.  We don't do
    // that, so this doesn't waste space on the Kafka brokers.
    let group_id = &Uuid::new_v4().to_string();
    if add_group_id {
        enforce_option(&mut settings, "group.id", group_id)
            .with_context(|| format!("Failed to validate Kafka options for {config_name}"))?;
    }

    let default_redpanda_server = default_redpanda_server();
    set_option_if_missing(&mut settings, "bootstrap.servers", &default_redpanda_server);

    // We link with openssl statically, which means that the default OPENSSLDIR location
    // baked into openssl is not correct (see https://github.com/fede1024/rust-rdkafka/issues/594).
    // We set the ssl.ca.location to "probe" so that librdkafka can find the CA certificates in a
    // standard location (e.g., /etc/ssl/).
    set_option_if_missing(&mut settings, "ssl.ca.location", "probe");

    // Enable client context `stats` callback so we can periodically check
    // up on librdkafka memory usage.
    set_option_if_missing(&mut settings, "statistics.interval.ms", "10000");

    let mut config = ClientConfig::new();
    for (key, value) in settings {
        config.set(String::from(key), String::from(value));
    }
    if let Some(log_level) = log_level {
        config.set_log_level(rdkafka_loglevel_from(log_level));
    }

    Ok(config)
}

/// A collection of Kafka client configurations for use by the input and output
/// endpoints.
#[derive(Clone)]
struct CommonConfig {
    /// Kafka client configuration for reading with multiple seeks.
    seekable_consumer_config: ClientConfig,

    /// Kafka client configuration for writing to the data and index topics.
    producer_config: ClientConfig,
}

impl CommonConfig {
    fn new(
        kafka_options: &BTreeMap<String, String>,
        consumer_options: &BTreeMap<String, String>,
        producer_options: &BTreeMap<String, String>,
        log_level: Option<KafkaLogLevel>,
    ) -> AnyResult<Self> {
        const CONSUMER_SETTINGS: &[(&str, &str)] = &[
            ("enable.auto.commit", "false"),
            ("enable.auto.offset.store", "false"),
            ("auto.offset.reset", "earliest"),
            ("isolation.level", "read_committed"),
            ("fetch.wait.max.ms", "0"),
            ("fetch.min.bytes", "1"),
        ];
        let mut seekable_consumer_config = kafka_config(
            kafka_options,
            consumer_options,
            log_level,
            CONSUMER_SETTINGS,
            true,
            "consumer",
        )?;
        let mut data_consumer_config = seekable_consumer_config.clone();
        seekable_consumer_config.set("enable.partition.eof", "true");
        data_consumer_config.set("fetch.wait.max.ms", "1000");

        const PRODUCER_SETTINGS: &[(&str, &str)] = &[
            ("acks", "all"),
            ("enable.idempotence", "true"),
            ("socket.nagle.disable", "true"),
        ];
        let mut producer_config = kafka_config(
            kafka_options,
            producer_options,
            log_level,
            PRODUCER_SETTINGS,
            true,
            "producer",
        )?;
        producer_config.remove("group.id");

        Ok(Self {
            seekable_consumer_config,
            producer_config,
        })
    }
}

/// Provides access to the `KafkaClient` inside Kafka consumers and producers.
trait AsKafkaClient<C: ClientContext> {
    /// Returns this type's Kafka client.
    fn as_kafka_client(&self) -> &KafkaClient<C>;
}

impl<C: ClientContext + ConsumerContext> AsKafkaClient<C> for BaseConsumer<C> {
    fn as_kafka_client(&self) -> &KafkaClient<C> {
        self.client()
    }
}

impl<C: ClientContext + ConsumerContext> AsKafkaClient<C> for Arc<BaseConsumer<C>> {
    fn as_kafka_client(&self) -> &KafkaClient<C> {
        self.client()
    }
}

impl<C: ClientContext + ProducerContext> AsKafkaClient<C> for ThreadedProducer<C> {
    fn as_kafka_client(&self) -> &KafkaClient<C> {
        self.client()
    }
}

/// Client, topic, and partition.
///
/// [`rdkafka`] uses these three pieces together for a lot of calls, without
/// providing a type to bind them together.  This helps.
struct Ctp<'a, T, C>
where
    T: AsKafkaClient<C>,
    C: ClientContext,
{
    client: &'a T,
    topic: &'a str,
    partition: i32,
    _marker: PhantomData<C>,
}

impl<'a, T, C> Ctp<'a, T, C>
where
    T: AsKafkaClient<C>,
    C: ClientContext,
{
    /// Returns a new `Ctp` for `client`, `topic`, and `partition`.
    fn new(client: &'a T, topic: &'a str, partition: i32) -> Ctp<'a, T, C> {
        Self {
            client,
            partition,
            topic,
            _marker: PhantomData,
        }
    }

    /// Fetches the watermarks for this client, topic, and particular, and
    /// returns them as a `Range`.
    fn fetch_watermarks<W>(&self, timeout: W) -> KafkaResult<Range<i64>>
    where
        W: Into<Timeout>,
    {
        self.client
            .as_kafka_client()
            .fetch_watermarks(self.topic, self.partition, timeout)
            .map(|(low, high)| {
                assert!(high >= low);
                low..high
            })
    }
}

/// Consumer, topic, and partition.
impl<T: Consumer<C> + AsKafkaClient<C>, C: ClientContext + ConsumerContext> Ctp<'_, T, C> {
    /// Assigns this consumer to read this topic and partition starting at
    /// `offset`.
    ///
    /// For consuming a single partition, this has the effect of a Kafka seek
    /// operation.  However, a seek operation only works after an assign
    /// operation, and only if there was a poll operation in between, whereas
    /// assign always works.
    fn assign(&self, offset: i64) -> KafkaResult<()> {
        let assignment =
            make_topic_partition_list([(self.topic, self.partition, Offset::Offset(offset))])?;
        self.client.assign(&assignment)
    }
}

impl<'a, C: ClientContext + ConsumerContext> Ctp<'a, BaseConsumer<C>, C> {
    /// Finds and returns the position for `self`.
    fn position(&self) -> KafkaResult<i64> {
        let list = self.client.position().map_err(|error| {
            warn!("Failed to obtain position for {self} ({error})");
            error
        })?;
        let elem = list
            .find_partition(self.topic, self.partition)
            .ok_or_else(|| {
                warn!("Client lacks position for {self}");
                KafkaError::OffsetFetch(RDKafkaErrorCode::UnknownTopicOrPartition)
            })?;
        match elem.offset() {
            Offset::Offset(offset) => Ok(offset),
            other => {
                warn!("Client reports invalid position {other:?} for {self}");
                Err(KafkaError::OffsetFetch(RDKafkaErrorCode::InvalidArgument))
            }
        }
    }

    /// Reads a message from `self`.  Returns the message.
    ///
    /// Occasionally, librdkafka does something really weird.  It hangs without
    /// ever returning either a message or an EOF or other error.  I don't know
    /// why it does this.  In this case, librdkafka can't even report the
    /// current position for `self`.  This code detects the problem and recovers
    /// by seeking to `start_offset` and trying again, which in practice works
    /// OK.
    fn read_toward_end(&self, start_offset: i64) -> KafkaResult<BorrowedMessage<'a>> {
        let timeout = Duration::from_millis(100);
        for loops in 0u128.. {
            if let Some(result) = self.client.poll(timeout) {
                return result;
            }
            if loops > 50 && loops.is_power_of_two() {
                // Never seen yet in practice.
                error!(
                    "Waited over {} ms for librdkafka to read a message",
                    timeout.as_millis() * loops
                );
            }

            if self.position().is_err() {
                warn!(
                    "Can't get current position for {self}, starting over from offset {start_offset}"
                );
                self.assign(start_offset)?;
            }
        }
        unreachable!();
    }

    // Read the last message in the partition, which has the given `watermarks`.
    // The consumer should have `enable.partition.eof` set to `true`.
    //
    // This is harder than it seems because the high watermark probably points
    // to a Kafka "control record" that indicates the end of a transaction.  In
    // fact, if transactions were aborted, there can be any number of these.  So
    // we have to try reading earlier offsets too.  We step backward at an
    // exponentially growing rate to allow Kafka to do some of the work for us.
    fn read_last_message(&self, watermarks: &Range<i64>) -> AnyResult<Option<BorrowedMessage<'a>>> {
        if watermarks.is_empty() {
            return Ok(None);
        }

        let mut offset = watermarks.end - 1;
        let mut delta = 1;
        loop {
            self.assign(offset)?;

            // Read messages until we get an error.  Retain the last message we
            // read.
            let mut last_message = None;
            loop {
                match self.read_toward_end(offset) {
                    Ok(message) => last_message = Some(message),
                    Err(KafkaError::PartitionEOF(p)) if p == self.partition => break,
                    Err(error) => return Err(error.into()),
                }
            }

            // Return the message if we got one.
            if let Some(message) = last_message {
                return Ok(Some(message));
            }

            // Step backward.
            if offset == watermarks.start {
                return Ok(None);
            }
            offset = offset.saturating_sub(delta).max(watermarks.start);
            delta = delta.saturating_mul(2);
        }
    }
}

impl<T, C> Display for Ctp<'_, T, C>
where
    T: AsKafkaClient<C>,
    C: ClientContext,
{
    fn fmt(&self, f: &mut Formatter) -> FmtResult {
        write!(f, "topic {} partition {}", self.topic, self.partition)
    }
}

/// Returns the number of partitions in `topic`.  A topic that exists always has
/// at least one partition.
///
/// This function is used early on in endpoint initialization.  It retries
/// transient errors only until `start.deadline`, so that a bad configuration
/// still shows up quickly.
fn count_partitions_in_topic<C: ConsumerContext>(
    consumer: &impl Consumer<C>,
    topic: &str,
    start: &StartRetry,
) -> AnyResult<usize> {
    let n_partitions = retry_while_starting(
        &format!("reading metadata for Kafka topic '{topic}'"),
        start,
        |remaining| {
            let metadata =
                consumer.fetch_metadata(Some(topic), remaining.min(START_CALL_TIMEOUT))?;
            // `None` should not happen: if `topic` doesn't exist, the server
            // should tell us that.
            let Some(metadata_topic) = metadata.topics().first() else {
                return Ok(None);
            };
            // A topic error such as `LeaderNotAvailable` can be transient
            // too, so it goes through the retry.
            if let Some(error) = metadata_topic.error() {
                return Err(KafkaError::MetadataFetch(error.into()));
            }
            Ok(Some(metadata_topic.partitions().len()))
        },
    )
    .with_context(|| format!("Failed to read metadata for topic {topic}"))?;
    let Some(n_partitions) = n_partitions else {
        bail!("Kafka server returned no results for {topic}")
    };
    if n_partitions == 0 {
        bail!("Kafka server reports {topic} has zero partitions but it should have at least one");
    }
    debug!("{topic} has {n_partitions} partitions");
    Ok(n_partitions)
}

/// Returns a `TopicPartitionList` that contains `elements`.
fn make_topic_partition_list<'a>(
    elements: impl IntoIterator<Item = (&'a str, i32, Offset)>,
) -> KafkaResult<TopicPartitionList> {
    let mut list = TopicPartitionList::new();
    for (topic, partition, offset) in elements {
        list.add_partition_offset(topic, partition, offset)?;
    }
    Ok(list)
}
