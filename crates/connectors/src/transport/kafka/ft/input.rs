use crate::transport::InputCommandReceiver;
use crate::transport::kafka::buffered_bytes;
use crate::transport::kafka::client_creation_error;
use crate::transport::kafka::ft::count_partitions_in_topic;
use crate::transport::kafka::{
    OauthbearerAuth, generate_oauthbearer_token, resolve_oauthbearer_auth,
};
use crate::transport::kafka::{
    START_CALL_TIMEOUT, StartDeadline, StartError, StartErrors, StartRetry, retry_while_starting,
};
use crate::util::MemoryUseReporter;
use crate::{InputBuffer, Parser};
use crate::{
    InputConsumer, TransportInputEndpoint,
    transport::{
        InputReader,
        kafka::{DeferredLogging, rdkafka_loglevel_from, refine_kafka_error},
    },
};
use anyhow::{Error as AnyError, Result as AnyResult, anyhow, bail};
use chrono::{DateTime, Utc};
use crossbeam::queue::ArrayQueue;
use crossbeam::sync::{Parker, Unparker};
use feldera_adapterlib::ConnectorMetadata;
use feldera_adapterlib::catalog::StagedBuffers;
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::format::BufferSize;
use feldera_adapterlib::transport::{
    InputEndpoint, InputReaderCommand, Resume, Watermark, parse_resume_info,
};
use feldera_adapterlib::utils::datafusion::{integer_lateness, lateness_millis};
use feldera_types::adapter_stats::ConnectorHealth;
use feldera_types::config::FtModel;
use feldera_types::coordination::{InputFloor, InputShard, OrderKey};
use feldera_types::program_schema::{Relation, SqlType};
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::kafka::{
    CompiledHeaderFilter, KafkaInputConfig, KafkaStartFromConfig, check_kafka_options,
};
use feldera_types::variant::VariantValue;
use itertools::Itertools;
use rdkafka::client::OAuthToken;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::base_consumer::PartitionQueue;
use rdkafka::message::{BorrowedMessage, Headers};
use rdkafka::{
    ClientConfig, ClientContext, Message,
    config::FromClientConfigAndContext,
    consumer::{BaseConsumer, Consumer, ConsumerContext},
    error::{KafkaError, KafkaResult, RDKafkaErrorCode},
};
use rdkafka::{Offset, Statistics, TopicPartitionList};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
#[cfg(any(test, feature = "testing"))]
use std::collections::BTreeSet;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::error::Error;
use std::hash::Hasher;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle, Thread};
use std::{
    iter,
    sync::{Arc, Mutex, Weak},
    thread::spawn,
    time::{Duration, Instant},
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tracing::span::EnteredSpan;
use tracing::{debug, info, info_span, warn};
use xxhash_rust::xxh3::Xxh3Default;

/// Poll timeout must be low, as it bounds the amount of time it takes to resume the connector.
const POLL_TIMEOUT: Duration = Duration::from_millis(5);

const METADATA_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a replay step waits for messages before it asks the broker whether
/// the partitions still hold the offsets that it waits for.
const REPLAY_STALL_CHECK: Duration = Duration::from_secs(1);

// Size of the circular buffer used to pass errors and statistics from
// ClientContext to the worker thread.
const EVENT_BUFFER_SIZE: usize = 1000;

/// A Kafka message's headers borrowed as `(key, value)` pairs for header
/// filtering.  A `None` value denotes a header present with a null value.
type HeaderPairs<'a> = SmallVec<[(&'a str, Option<&'a [u8]>); 8]>;

pub struct KafkaFtInputEndpoint {
    config: KafkaInputConfig,
    redactor: Arc<SecretRedactor>,

    /// For a distributed connector, the partitions that this host reads.
    shard: Option<InputShard>,
}

impl KafkaFtInputEndpoint {
    pub fn new(
        mut config: KafkaInputConfig,
        shard: Option<InputShard>,
        redactor: Arc<SecretRedactor>,
    ) -> AnyResult<KafkaFtInputEndpoint> {
        config
            .validate()
            .map_err(|e| AnyError::new(ConnectorDiagnostic::from_anyhow(e, &redactor)))?;
        Ok(KafkaFtInputEndpoint {
            config,
            shard,
            redactor,
        })
    }
}

/// Returns `config` modified to read only the partitions that belong to
/// `shard`, out of the `partition_count` partitions in the topic.
///
/// The partitions are the units of the input: in ascending order, the `i`th
/// partition to read goes to the host that owns unit `i`.  Going by position,
/// rather than by partition number, divides an explicit `partitions` list
/// evenly even if its numbers are not consecutive, such as `[0, 2, 4, 6]`.
///
/// The result lists its partitions explicitly in ascending order, so the reader
/// treats it like any configuration with a `partitions` list.  The resume
/// metadata is positional in that list, and partitions that the topic gains
/// later always sort after the existing ones on each host, so the reader's
/// support for new partitions continues to work.
pub(super) fn select_partitions(
    config: KafkaInputConfig,
    partition_count: usize,
    shard: &InputShard,
) -> AnyResult<KafkaInputConfig> {
    let mut config = sort_partitions(config);
    let partitions = config
        .partitions
        .clone()
        .unwrap_or_else(|| (0..partition_count as i32).collect());
    let keep = (0..partitions.len())
        .map(|index| shard.contains(index as u64))
        .collect::<Vec<bool>>();
    fn select<T: Copy>(items: &[T], keep: &[bool]) -> Vec<T> {
        iter::zip(items, keep)
            .filter_map(|(item, keep)| keep.then_some(*item))
            .collect()
    }

    if let KafkaStartFromConfig::Offsets(offsets) = &mut config.start_from {
        if offsets.len() != partitions.len() {
            bail!(
                "Topic {} has {} partitions but configuration specifies {} offsets.",
                config.topic,
                partitions.len(),
                offsets.len()
            );
        }
        *offsets = select(offsets, &keep);
    }
    config.partitions = Some(select(&partitions, &keep));
    info!(
        "distributed connector reads partitions {:?} of topic {}",
        config.partitions.as_deref().unwrap_or_default(),
        config.topic
    );
    Ok(config)
}

/// Returns `config` modified so that its `partitions` list, if any, is in
/// ascending order, with any offsets in `start_from` reordered to match.
///
/// The reader keeps its partitions in ascending order, and so do the offsets in
/// its resume metadata.  Code that pairs the reader's partitions with the
/// configuration's partitions by position is only correct if both are in the
/// same order.
pub(super) fn sort_partitions(mut config: KafkaInputConfig) -> KafkaInputConfig {
    if let Some(partitions) = &mut config.partitions {
        match &mut config.start_from {
            KafkaStartFromConfig::Offsets(offsets) => {
                // If the lengths differ, keep the order so that the reader
                // reports the mismatch with the offsets that the user wrote.
                if offsets.len() == partitions.len() {
                    let mut pairs = iter::zip(partitions.iter().copied(), offsets.iter().copied())
                        .collect::<Vec<_>>();
                    pairs.sort_by_key(|(partition, _offset)| *partition);
                    (*partitions, *offsets) = pairs.into_iter().unzip();
                }
            }
            _ => partitions.sort(),
        }
    }
    config
}

struct KafkaFtInputReader {
    inner: Arc<KafkaFtInputReaderInner>,
    command_sender: UnboundedSender<InputReaderCommand>,
    poller_thread: Thread,
}

struct KafkaFtInputContext {
    // We keep a weak reference to the endpoint to avoid a reference cycle:
    // endpoint->BaseConsumer->context->endpoint.
    endpoint: Mutex<Weak<KafkaFtInputReaderInner>>,

    deferred_logging: DeferredLogging,
    redactor: Arc<SecretRedactor>,

    oauthbearer_config: OauthbearerAuth,

    memory_use_reporter: Mutex<MemoryUseReporter>,

    topic: String,

    /// Errors reported while the connector starts.
    start_errors: StartErrors,
}

impl KafkaFtInputContext {
    fn new(kafka_config: &KafkaInputConfig, redactor: Arc<SecretRedactor>) -> AnyResult<Self> {
        let oauthbearer_config = resolve_oauthbearer_auth(
            &kafka_config.kafka_options,
            kafka_config.oauth_provider,
            kafka_config.region.clone(),
        )?;

        Ok(Self {
            endpoint: Mutex::new(Weak::new()),
            deferred_logging: DeferredLogging::new(),
            redactor: redactor.clone(),
            oauthbearer_config,
            topic: kafka_config.topic.clone(),
            start_errors: StartErrors::new(&kafka_config.kafka_options, redactor),
            memory_use_reporter: Mutex::new(MemoryUseReporter::new("buffers", 1024 * 1024)),
        })
    }
}

impl ClientContext for KafkaFtInputContext {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        self.start_errors.record_log(fac, log_message);
        self.deferred_logging.log(level, fac, log_message);
    }

    fn error(&self, error: KafkaError, reason: &str) {
        self.start_errors.record(&error, reason);
        if let Some(endpoint) = self.endpoint.lock().unwrap().upgrade() {
            endpoint.push_event(ClientEvent::Error(error, reason.to_string()));
        }
    }

    fn generate_oauth_token(&self, _: Option<&str>) -> Result<OAuthToken, Box<dyn Error>> {
        generate_oauthbearer_token(&self.oauthbearer_config)
    }

    fn stats(&self, statistics: Statistics) {
        let _guard = span(&self.topic);
        self.memory_use_reporter
            .lock()
            .unwrap()
            .update(buffered_bytes(&statistics));
        if let Some(endpoint) = self.endpoint.lock().unwrap().upgrade() {
            endpoint.push_event(ClientEvent::Statistics(BrokerSnapshot::new(
                &statistics,
                &self.topic,
            )));
        }
    }
}

impl ConsumerContext for KafkaFtInputContext {}

/// Returns whether `error` is a failure to reach a broker, which librdkafka
/// retries.
fn is_connection_error(error: &KafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::Resolve
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::Authentication
                | RDKafkaErrorCode::SSL
        )
    )
}

/// An event of the Kafka client, which the poller thread handles in order.
enum ClientEvent {
    /// An error, with its description.
    Error(KafkaError, String),
    Statistics(BrokerSnapshot),
}

/// The state of the brokers, and the partition leaders of the topic, from the
/// statistics of the Kafka client.
#[derive(Debug, Default)]
struct BrokerSnapshot {
    /// The brokers that are up, by id.
    up: HashSet<i32>,

    /// The leader of each partition of the topic, or -1 if it has none.
    /// `None` if the client has no metadata for the topic.
    leaders: Option<BTreeMap<i32, i32>>,
}

impl BrokerSnapshot {
    fn new(statistics: &Statistics, topic: &str) -> Self {
        Self {
            // A bootstrap broker has id -1.  It leads no partition.
            up: statistics
                .brokers
                .values()
                .filter(|broker| broker.nodeid >= 0 && broker.state == "UP")
                .map(|broker| broker.nodeid)
                .collect(),
            // librdkafka adds an internal partition -1.
            leaders: statistics.topics.get(topic).map(|topic| {
                topic
                    .partitions
                    .values()
                    .filter(|partition| partition.partition >= 0)
                    .map(|partition| (partition.partition, partition.leader))
                    .collect()
            }),
        }
    }

    /// Returns why the client cannot fetch some of `partitions` of `topic`, or
    /// `None` if the leader of each one is up.
    fn problem(&self, topic: &str, partitions: &[i32]) -> Option<String> {
        let Some(leaders) = &self.leaders else {
            return (!partitions.is_empty())
                .then(|| format!("the Kafka client has no metadata for topic '{topic}'"));
        };
        // The description leaves out the state of each broker, which changes
        // often while librdkafka tries to connect, so that it changes only
        // when the set of brokers that are down changes.
        let mut no_leader = Vec::new();
        let mut down = BTreeMap::<i32, usize>::new();
        for partition in partitions {
            match leaders
                .get(partition)
                .copied()
                .filter(|leader| *leader >= 0)
            {
                None => no_leader.push(*partition),
                Some(leader) if !self.up.contains(&leader) => *down.entry(leader).or_default() += 1,
                Some(_) => (),
            }
        }
        let n_down = down.values().sum::<usize>();
        if no_leader.is_empty() && n_down == 0 {
            return None;
        }
        let mut causes = down
            .keys()
            .map(|leader| format!("no connection to broker {leader}"))
            .collect::<Vec<_>>();
        if !no_leader.is_empty() {
            causes.push(format!(
                "no leader for partitions {}",
                no_leader.iter().join(", ")
            ));
        }
        Some(format!(
            "cannot fetch {} of {} partitions of topic '{topic}' ({})",
            no_leader.len() + n_down,
            partitions.len(),
            causes.join("; ")
        ))
    }
}

/// The first error of an outage of the Kafka client.
struct Outage {
    first_error: String,

    /// Why the client cannot fetch, from the latest statistics after
    /// `first_error`, if any came.
    problem: Option<String>,
}

/// The health of a reader, from the errors and the statistics of its Kafka
/// client.
///
/// A connection error (see [is_connection_error]) loses no data, because the
/// reader reads by offset and librdkafka retries.  Many errors do not stop a
/// fetch, for example an error
/// on the connection to a bootstrap broker or to the group coordinator, so
/// the reader is unhealthy only once statistics that come after the error show
/// a partition that it reads whose leader is not up.  librdkafka reports no
/// recovery, so the reader is healthy again when statistics show the leader of
/// each partition up.
///
/// Without statistics, a connection error makes the reader unhealthy, and a
/// message that it reads makes it healthy again.
struct ReaderHealth {
    topic: String,
    partitions: Vec<i32>,

    /// Whether the client sends statistics.
    statistics: bool,

    outage: Option<Outage>,

    /// The description published last, or `None` if healthy.
    published: Option<String>,
}

impl ReaderHealth {
    fn new(config: &KafkaInputConfig, partitions: &[i32]) -> Self {
        Self {
            topic: config.topic.clone(),
            partitions: partitions.to_vec(),
            statistics: config
                .kafka_options
                .get("statistics.interval.ms")
                .and_then(|interval| interval.trim().parse::<u64>().ok())
                .is_some_and(|interval| interval > 0),
            outage: None,
            published: None,
        }
    }

    fn error(&mut self, reason: String) {
        self.outage.get_or_insert(Outage {
            first_error: reason,
            problem: None,
        });
    }

    fn statistics(&mut self, snapshot: &BrokerSnapshot) {
        if let Some(outage) = &mut self.outage {
            match snapshot.problem(&self.topic, &self.partitions) {
                Some(problem) => outage.problem = Some(problem),
                None => self.outage = None,
            }
        }
    }

    fn message(&mut self) {
        if !self.statistics {
            self.outage = None;
        }
    }

    /// The unhealthy description, or `None` if healthy.
    fn description(&self) -> Option<String> {
        let outage = self.outage.as_ref()?;
        if self.statistics {
            let problem = outage.problem.as_ref()?;
            Some(format!(
                "{problem}; librdkafka retries; first error: {}",
                outage.first_error
            ))
        } else {
            Some(format!(
                "librdkafka retries after an error: {}",
                outage.first_error
            ))
        }
    }

    /// Publishes the health to `consumer` if it changed.
    fn publish(&mut self, consumer: &dyn InputConsumer, redactor: &SecretRedactor) {
        let description = self.description();
        if description != self.published {
            consumer.update_connector_health(match &description {
                Some(description) => ConnectorHealth::unhealthy(&redactor.redact(description)),
                None => ConnectorHealth::healthy(),
            });
            self.published = description;
        }
    }
}

struct KafkaFtHasher(BTreeMap<i32, Xxh3Default>);

impl KafkaFtHasher {
    fn new(partitions: &[i32]) -> Self {
        Self(
            partitions
                .iter()
                .cloned()
                .zip(iter::repeat_with(Xxh3Default::new))
                .collect(),
        )
    }

    fn add<B>(&mut self, partition: &i32, buffer: &B)
    where
        B: InputBuffer,
    {
        buffer.hash(&mut self.0.get_mut(partition).unwrap_or_else(|| {
            panic!("failed to get the partition '{partition}' in KafkaFtHasher")
        }));
    }

    fn reset(&mut self) {
        for hasher in self.0.values_mut() {
            hasher.reset();
        }
    }

    fn finish(&self) -> u64 {
        let mut h = Xxh3Default::new();
        for (partition, hasher) in self.0.iter() {
            h.write_i32(*partition);
            h.write_u64(hasher.finish());
        }
        h.finish()
    }

    fn take(&mut self) -> u64 {
        let hash = self.finish();
        self.reset();
        hash
    }
}

struct KafkaFtInputReaderInner {
    kafka_consumer: Arc<BaseConsumer<KafkaFtInputContext>>,
    events: ArrayQueue<ClientEvent>,

    /// With `synchronize_partitions`, the global floor: the reader stages only
    /// the messages whose ranks it admits (see [PartitionReceiver::rank_at],
    /// [admits_rank], and [InputReader::set_input_floor]).
    input_floor: Mutex<InputFloor>,

    /// With `synchronize_partitions`, how far past the floor, in
    /// milliseconds, the reader may admit messages (see
    /// [kafka_lateness_slack]).
    slack: i64,
}

/// Error returned by [KafkaFtInputReaderInner::check_offsets].
enum OffsetError {
    /// Error fetching watermarks for Kafka partitions.
    FetchError(AnyError),

    /// `offset` is not in `partition`, which holds offsets `low..=high`.
    MissingOffset {
        partition: i32,
        offset: i64,
        low: i64,
        high: i64,
    },
}

impl OffsetError {
    /// Returns the inner [AnyError].
    fn into_any_error(self) -> AnyError {
        match self {
            OffsetError::FetchError(error) => error,
            OffsetError::MissingOffset {
                partition, offset, ..
            } => anyhow!(
                "configuration error: provided offset '{offset}' not currently in partition '{partition}'"
            ),
        }
    }
}

impl KafkaFtInputReaderInner {
    /// Raises the global floor to `floor`.  Returns true if it rose.  A floor
    /// that is not higher does nothing, because the messages that the floor
    /// admitted stay admitted.
    fn raise_input_floor(&self, floor: InputFloor) -> bool {
        let mut current = self.input_floor.lock().unwrap();
        if floor > *current {
            *current = floor;
            true
        } else {
            false
        }
    }

    /// Returns what [`retry_while_starting`] needs to retry a call of our
    /// consumer until `deadline`.
    fn start_retry(&self, deadline: StartDeadline) -> StartRetry<'_> {
        StartRetry::for_consumer(
            deadline,
            &self.kafka_consumer.context().start_errors,
            &self.kafka_consumer,
        )
    }

    /// Fetches the low and high watermarks of `partition` while the
    /// connector starts, retrying transient errors until `deadline`.
    fn fetch_watermarks_while_starting(
        &self,
        config: &KafkaInputConfig,
        partition: i32,
        deadline: StartDeadline,
    ) -> Result<(i64, i64), StartError> {
        retry_while_starting(
            &format!(
                "fetching watermarks for partition {partition} of Kafka topic '{}'",
                config.topic
            ),
            &self.start_retry(deadline),
            |remaining| {
                self.kafka_consumer.fetch_watermarks(
                    &config.topic,
                    partition,
                    remaining.min(START_CALL_TIMEOUT),
                )
            },
        )
    }

    /// Returns the offsets at which to resume from checkpoint `metadata`.
    fn resume_offsets(
        &self,
        config: &KafkaInputConfig,
        metadata: Metadata,
        n_partitions: usize,
        shard: Option<&InputShard>,
        persisted_partitions: &mut Option<usize>,
        deadline: StartDeadline,
    ) -> AnyResult<Vec<Offset>> {
        let topic = &config.topic;
        let mut offsets = metadata
            .parse(n_partitions, shard, persisted_partitions)?
            .into_iter()
            .map(|range| range.end)
            .collect::<Vec<_>>();
        // The checkpoint has no offsets for the partitions that `parse` added.
        let n_checkpointed = persisted_partitions.expect("`parse` sets the partition count");
        offsets.truncate(n_checkpointed);
        let new_partitions = iter::repeat_n(Offset::Beginning, n_partitions - n_checkpointed);

        // Check the offsets in all cases: librdkafka resets an offset that is
        // out of range to the end of the partition, which skips data without
        // an error.
        match self.check_offsets(config, &offsets, deadline) {
            Ok(offsets) => Ok(offsets.into_iter().chain(new_partitions).collect()),
            Err(OffsetError::FetchError(error)) => Err(error),
            Err(OffsetError::MissingOffset { .. }) if config.resume_earliest_if_data_expires => {
                warn!(
                    "Checkpoint for topic {topic} refers to offsets that are not in the topic; as configured, the connector will resume from the earliest offsets now in the topic (checkpointed offsets were {offsets:?})"
                );
                Ok(iter::repeat_n(Offset::Beginning, n_partitions).collect())
            }
            Err(OffsetError::MissingOffset {
                partition,
                offset,
                low,
                ..
            }) if offset < low => Err(anyhow!(
                "checkpoint for topic {topic} resumes partition {partition} at offset {offset}, but the partition now starts at offset {low}, so the records in between were deleted; set 'resume_earliest_if_data_expires' to resume from the earliest offsets now in the topic"
            )),
            Err(OffsetError::MissingOffset {
                partition,
                offset,
                high,
                ..
            }) => Err(anyhow!(
                "checkpoint for topic {topic} resumes partition {partition} at offset {offset}, but the partition ends at offset {high}, so the topic may have been deleted and created again; if the new topic holds the records that follow the checkpoint, set 'resume_earliest_if_data_expires' to resume from its earliest offsets"
            )),
        }
    }

    fn check_offsets(
        &self,
        config: &KafkaInputConfig,
        offsets: &[i64],
        deadline: StartDeadline,
    ) -> Result<Vec<Offset>, OffsetError> {
        let partitions = config
            .partitions
            .clone()
            .unwrap_or((0..offsets.len() as i32).collect());

        for (offset, partition) in offsets.iter().copied().zip(partitions) {
            let (low, high) = self
                .fetch_watermarks_while_starting(config, partition, deadline)
                .map_err(|e| {
                    OffsetError::FetchError(anyhow!(
                        "error fetching metadata for partition '{partition}': {e}"
                    ))
                })?;

            // Return an error if the specified offset doesn't exist.
            if !(low..=high).contains(&offset) {
                return Err(OffsetError::MissingOffset {
                    partition,
                    offset,
                    low,
                    high,
                });
            }
        }
        Ok(offsets.iter().copied().map(Offset::Offset).collect())
    }

    /// Resolves `start_from: latest` to a concrete end offset per partition.
    ///
    /// The caller must invoke this synchronously, before `open()` returns, so
    /// that the start position is pinned to the log end as it stands at open
    /// time.  Assigning the symbolic [`Offset::End`] instead defers resolution
    /// to librdkafka's fetch thread, which runs after `open()` returns: any
    /// records a producer appends in that window would raise the resolved
    /// watermark above them, so the connector would start past them and never
    /// deliver them.
    ///
    /// This is useful because some tests assume that partition
    /// offsets have been resolved after the open call returns;
    /// otherwise, it's difficult to tell when that has been done.
    fn fetch_latest_offsets(
        &self,
        config: &KafkaInputConfig,
        n_partitions: usize,
        deadline: StartDeadline,
    ) -> AnyResult<Vec<Offset>> {
        let partitions = config
            .partitions
            .clone()
            .unwrap_or((0..n_partitions as i32).collect());

        partitions
            .iter()
            .copied()
            .map(|partition| {
                let (_low, high) = self
                    .fetch_watermarks_while_starting(config, partition, deadline)
                    .map_err(|e| {
                        anyhow!("error fetching watermarks for partition '{partition}': {e}")
                    })?;
                Ok(Offset::Offset(high))
            })
            .collect()
    }

    #[allow(clippy::borrowed_box, clippy::too_many_arguments)]
    fn poller_thread(
        &self,
        config: Arc<KafkaInputConfig>,
        consumer: &Box<dyn InputConsumer>,
        mut parser: Box<dyn Parser>,
        n_partitions: usize,
        shard: Option<InputShard>,
        command_receiver: UnboundedReceiver<InputReaderCommand>,
        initial_offsets: Option<Vec<Offset>>,
        mut persisted_partitions: Option<usize>,
        start_deadline: StartDeadline,
    ) -> AnyResult<()> {
        let topic = &config.topic;

        let report_error = |fatal, error, tag| {
            consumer.report_diagnostic(
                fatal,
                ConnectorDiagnostic::from_anyhow(error, &self.kafka_consumer.context().redactor),
                tag,
            )
        };

        // Start reading the partitions either at the resume point or at the
        // beginning.
        let mut command_receiver = InputCommandReceiver::<Metadata, ()>::new(command_receiver);
        let initial_offsets = match initial_offsets {
            Some(offsets) => offsets,
            None => match &config.start_from {
                KafkaStartFromConfig::Earliest => {
                    iter::repeat_n(Offset::Beginning, n_partitions).collect()
                }
                KafkaStartFromConfig::Latest => {
                    unreachable!("latest start offsets are resolved in KafkaFtInputReader::new")
                }
                KafkaStartFromConfig::Offsets(offsets) => {
                    if n_partitions != offsets.len() {
                        bail!(
                            "Topic {topic} has {n_partitions} partitions but configuration specifies {} offsets.",
                            offsets.len()
                        );
                    }

                    self.check_offsets(&config, offsets, start_deadline)
                        .map_err(|e| e.into_any_error())?
                }
                KafkaStartFromConfig::Timestamp(timestamp) => {
                    // The partitions that we're reading.
                    let partitions = config
                        .partitions
                        .clone()
                        .unwrap_or((0..n_partitions as i32).collect());

                    // Assemble a TopicPartitionList with the desired timestamp
                    // as the "offset" for each partition.
                    let mut timestamps = TopicPartitionList::new();
                    for partition in partitions.iter().copied() {
                        timestamps
                            .add_partition_offset(topic, partition, Offset::Offset(*timestamp))
                            .map_err(|error| self.refine_error(error).1)?;
                    }

                    // Translate the timestamps to offsets.  librdkafka
                    // rejects an empty list, which a host of a distributed
                    // connector has if it reads no partitions.
                    let offsets = if partitions.is_empty() {
                        TopicPartitionList::new()
                    } else {
                        retry_while_starting(
                            &format!("looking up start offsets in Kafka topic '{topic}'"),
                            &self.start_retry(start_deadline),
                            |remaining| {
                                self.kafka_consumer.offsets_for_times(
                                    timestamps.clone(),
                                    remaining.min(START_CALL_TIMEOUT),
                                )
                            },
                        )
                        .map_err(|error| {
                            if error.cause.is_none() && error.gave_up.is_none() {
                                self.refine_error(error.error).1
                            } else {
                                error.into()
                            }
                        })?
                    };

                    // Extract the offsets from the returned value.
                    offsets
                        .elements()
                        .into_iter()
                        .zip_eq(partitions)
                        .map(|(elem, partition)| {
                            if elem.partition() == partition {
                                Ok(elem.offset())
                            } else {
                                Err(anyhow!(
                                    "rdkafka returned partition {} instead of expected {partition}",
                                    elem.partition()
                                ))
                            }
                        })
                        .collect::<Result<_, AnyError>>()?
                }
            },
        };
        let next_offsets = initial_offsets
            .iter()
            .map(|o| match o {
                Offset::Offset(offset) => *offset,
                _ => 0,
            })
            .collect::<Vec<_>>();

        let mut assignment = TopicPartitionList::new();

        let partitions = config
            .partitions
            .clone()
            .unwrap_or((0..initial_offsets.len() as i32).collect());

        for (partition, offset) in partitions.iter().zip(initial_offsets) {
            assignment
                .add_partition_offset(topic, *partition, offset)
                .map_err(|error| self.refine_error(error).1)?;
        }

        self.kafka_consumer
            .assign(&assignment)
            .map_err(|error| self.refine_error(error).1)?;
        let mut health = ReaderHealth::new(&config, &partitions);
        #[cfg(any(test, feature = "testing"))]
        if DELAY_SPLIT.lock().unwrap().contains(topic) {
            // Let librdkafka fetch into the main queue before the split.
            thread::sleep(Duration::from_secs(2));
        }

        // Prepare to launch threads.
        let exit = Arc::new(AtomicBool::new(false));
        let n_threads = config.poller_threads().min(n_partitions);
        let mut threads = (0..n_threads)
            .map(|_| RecvThread {
                topic: topic.clone(),
                exit: exit.clone(),
                main_thread: thread::current(),
                parker: Parker::new(),
                base_consumer: self.kafka_consumer.clone(),
                consumer: consumer.clone(),
                parser: parser.fork(),
                receivers: Vec::with_capacity(n_partitions.div_ceil(n_threads)),
            })
            .collect::<Vec<_>>();

        // Compile the header filter once and share it across partition
        // receivers.  A malformed filter is already rejected by
        // `KafkaInputConfig::validate`, so this normally cannot fail.
        let header_filter = config
            .header_filter
            .as_ref()
            .map(|filter| filter.compile())
            .transpose()?
            .map(Arc::new);

        // Split every partition away as its own separate queue.
        let mut receivers = BTreeMap::new();

        for ((partition, thread), next_offset) in partitions
            .iter()
            .copied()
            .zip((0..n_threads).cycle())
            .zip(next_offsets)
        {
            let thread = &mut threads[thread];
            let mut queue = self
                .kafka_consumer
                .split_partition_queue(topic, partition)
                .ok_or_else(|| anyhow!("could not split queue for partition {partition}"))?;

            let unparker = thread.parker.unparker().clone();
            queue.set_nonempty_callback({
                let unparker = unparker.clone();
                move || unparker.unpark()
            });

            let receiver = Arc::new(PartitionReceiver::new(
                partition,
                queue,
                next_offset,
                &config,
                header_filter.clone(),
                unparker,
            ));
            receivers.insert(partition, receiver.clone());
            thread.receivers.push(receiver);
        }

        // Poll the main consumer queue until it is empty.
        //
        // We have to do this because there's a race between assigning topics
        // and splitting the partition queues.  But (presumably), after we
        // process initial messages that might go to the main queue, the rest
        // should go to the split queues.
        while let Some(message) = self.poll_main() {
            match message {
                Err(KafkaError::PartitionEOF(p)) if receivers.contains_key(&p) => {
                    receivers[&p].eof.store(true, Ordering::Relaxed);
                }
                Err(e) if is_connection_error(&e) => self.push_connection_error(e),
                Err(e) => {
                    let (fatal, e) = self.refine_error(e);
                    report_error(fatal, e, Some("kafka-poll"));
                    if fatal {
                        return Ok(());
                    }
                }
                Ok(message) => {
                    #[cfg(any(test, feature = "testing"))]
                    {
                        *DRAINED.lock().unwrap().entry(topic.clone()).or_default() += 1;
                    }
                    let partition = message.partition();
                    let receiver = receivers.get_mut(&partition).ok_or_else(|| {
                        anyhow!("received message for nonexistent partition {partition}")
                    })?;
                    receiver.handle_kafka_message(
                        &self.kafka_consumer,
                        &**consumer,
                        &mut *parser,
                        Ok(message),
                    );
                }
            }
        }

        // Launch threads.
        let threads = threads
            .into_iter()
            .map(RecvThreadHandle::new)
            .collect::<Vec<_>>();

        // Then replay as many steps as requested.
        while let Some((metadata, ())) = command_receiver.blocking_recv_replay()? {
            let n_offsets = metadata.offsets.len();
            let metadata =
                metadata.parse(n_partitions, shard.as_ref(), &mut persisted_partitions)?;
            let mut incomplete_partitions = HashSet::new();
            for (offsets, (partition, receiver)) in metadata.iter().zip(receivers.iter()) {
                if !offsets.is_empty() {
                    receiver.set_max_offset(offsets.end - 1);
                    incomplete_partitions.insert(partition);
                }
            }
            for thread in &threads {
                thread.unparker.unpark();
            }
            let mut total = BufferSize::empty();
            let mut hasher = KafkaFtHasher::new(&partitions[..n_offsets]);
            let missing_offset = |partition: i32, max: i64| {
                anyhow!(
                    "cannot replay partition {partition} of topic {topic}: the journal holds input up to offset {max}, but the topic no longer holds that offset (retention or compaction may have deleted it, or the topic may have been deleted and created again)"
                )
            };
            let mut stalled_since = Instant::now();
            loop {
                // Process messages for all partitions.
                let mut progress = false;
                for (partition, receiver) in receivers.iter() {
                    let max = receiver.max_offset();

                    // Once the receiver has gone past `max`, every message up
                    // to `max` that the topic still holds is in the receiver.
                    // Check before we read, so that we read all of them.
                    let passed = receiver.next_offset() > max;

                    while let Some((offset, (mut msg, _timestamp))) = receiver.read(max) {
                        progress = true;
                        let amt = msg.len();
                        total += amt;
                        hasher.add(partition, &msg);
                        consumer.buffered(amt);
                        // The caller reports the error as fatal.
                        msg.flush().map_err(|e| {
                            e.context(format!(
                                "Kafka replay failed to flush offset {offset} of partition {partition}"
                            ))
                        })?;
                        if offset == max {
                            incomplete_partitions.remove(partition);
                        }
                    }
                    if passed && incomplete_partitions.contains(partition) {
                        return Err(missing_offset(*partition, max));
                    }
                }
                if incomplete_partitions.is_empty() {
                    break;
                }

                // A partition that ends before `max`, for example because the
                // topic was deleted and created again, never delivers it.
                if progress {
                    stalled_since = Instant::now();
                } else if stalled_since.elapsed() >= REPLAY_STALL_CHECK {
                    for &&partition in &incomplete_partitions {
                        let max = receivers[&partition].max_offset();
                        match self.kafka_consumer.fetch_watermarks(
                            topic,
                            partition,
                            METADATA_TIMEOUT,
                        ) {
                            Ok((_low, high)) if high <= max => {
                                return Err(missing_offset(partition, max));
                            }
                            Ok(_) => (),
                            Err(error) => warn!(
                                "error fetching watermarks for partition {partition} of topic {topic}: {error}"
                            ),
                        }
                    }
                    stalled_since = Instant::now();
                }

                // Poll the Kafka consumer. We don't want messages from it but it's obligatory.
                match self.poll_main() {
                    Some(Err(e)) if is_connection_error(&e) => self.push_connection_error(e),
                    Some(Err(e)) => {
                        let (fatal, e) = self.refine_error(e);
                        report_error(fatal, e, Some("kafka-poll"));
                        if fatal {
                            return Ok(());
                        }
                    }
                    Some(Ok(message)) => {
                        bail!(
                            "All partitions are split but the main consumer received a message anyway: {message:?}"
                        );
                    }
                    None => (),
                }

                if progress {
                    health.message();
                }
                if self.handle_client_events(&mut health, &**consumer) {
                    return Ok(());
                }
                if receivers.values().any(|receiver| receiver.fatal_error()) {
                    return Ok(());
                }

                thread::park_timeout(POLL_TIMEOUT);
            }
            consumer.replayed(total, hasher.finish());
        }

        // We're done replaying.

        let mut running = false;
        let mut kafka_paused = false;
        struct StagedBuffer {
            buffers: Box<dyn StagedBuffers>,
            timestamp: DateTime<Utc>,
            amt: BufferSize,
            hash: Option<u64>,
            offsets: Vec<Range<i64>>,
            /// With synchronized partitions, the rank of the first message of
            /// each partition in the buffer, if any (see
            /// [PartitionReceiver::rank_at]).
            first_ranks: Vec<Option<i64>>,
        }
        struct Stager {
            buffers: VecDeque<StagedBuffer>,
            offsets: Vec<Range<i64>>,
            /// `Some` only with exactly-once fault tolerance: the step hash is
            /// verified on replay, which never happens below that level, and
            /// hashing every parsed row is expensive.
            hasher: Option<KafkaFtHasher>,
            inputs: Vec<Box<dyn InputBuffer>>,
            amt: BufferSize,
            timestamp: Option<DateTime<Utc>>,
            /// The `first_ranks` of the buffer being staged (see
            /// [StagedBuffer::first_ranks]).
            first_ranks: Vec<Option<i64>>,
        }
        impl Stager {
            fn new(
                receivers: &BTreeMap<i32, Arc<PartitionReceiver>>,
                partitions: &[i32],
                hashing: bool,
            ) -> Self {
                Self {
                    buffers: VecDeque::new(),
                    // Not `next_offset`: messages drained from the main queue
                    // can be waiting unread, and a step queued before they are
                    // read must not resume past them.
                    offsets: receivers
                        .values()
                        .map(|r| {
                            let offset = r.first_unread_offset();
                            offset..offset
                        })
                        .collect(),
                    hasher: hashing.then(|| KafkaFtHasher::new(partitions)),
                    inputs: Vec::new(),
                    amt: BufferSize::default(),
                    timestamp: None,
                    first_ranks: vec![None; receivers.len()],
                }
            }
            fn take_offsets(&mut self) -> Vec<Range<i64>> {
                let offsets = self.offsets.clone();
                for partition_offsets in &mut self.offsets {
                    partition_offsets.start = partition_offsets.end;
                }
                offsets
            }
            fn take_buffer(&mut self, parser: &dyn Parser) -> StagedBuffer {
                StagedBuffer {
                    buffers: parser.stage(std::mem::take(&mut self.inputs)),
                    timestamp: self.timestamp.take().unwrap_or_else(Utc::now),
                    amt: std::mem::take(&mut self.amt),
                    hash: self.hasher.as_mut().map(KafkaFtHasher::take),
                    offsets: self.take_offsets(),
                    first_ranks: std::mem::replace(
                        &mut self.first_ranks,
                        vec![None; self.offsets.len()],
                    ),
                }
            }
            /// Returns the rank of the oldest message of the partition with
            /// `index` that is staged but not flushed yet, if any.  The
            /// buffers flush in order, so it is the first one found.
            fn unflushed_rank(&self, index: usize) -> Option<i64> {
                self.buffers
                    .iter()
                    .map(|buffer| &buffer.first_ranks)
                    .chain(std::iter::once(&self.first_ranks))
                    .find_map(|first_ranks| first_ranks[index])
            }
            fn pop_staged_buffer(&mut self, parser: &dyn Parser) -> StagedBuffer {
                self.buffers
                    .pop_front()
                    .unwrap_or_else(|| self.take_buffer(parser))
            }
            fn push_record(
                &mut self,
                consumer: &dyn InputConsumer,
                partition: &i32,
                offset: i64,
                msg: Option<Box<dyn InputBuffer>>,
                index: usize,
                rank: Option<i64>,
            ) {
                if self.first_ranks[index].is_none() {
                    self.first_ranks[index] = rank;
                }
                // Set the time when we start getting new data to be staged as ingestion timestamp.
                if self.timestamp.is_none() {
                    self.timestamp = Some(Utc::now());
                }
                let amt = msg.len();
                consumer.buffered(amt);
                self.amt += amt;
                if let Some(hasher) = &mut self.hasher {
                    hasher.add(partition, &msg);
                }
                if let Some(buffer) = msg {
                    self.inputs.push(buffer);
                }

                let range = &mut self.offsets[index];
                if range.is_empty() {
                    *range = offset..offset + 1;
                } else {
                    range.end = offset + 1;
                }
            }

            fn maybe_stage(&mut self, consumer: &dyn InputConsumer, parser: &dyn Parser) {
                if self.amt.records >= consumer.max_batch_size() {
                    let buffer = self.take_buffer(parser);
                    self.buffers.push_back(buffer);
                }
            }
        }
        // The step hash is only ever verified when the pipeline replays a
        // step, which requires exactly-once fault tolerance; below that
        // level, skip hashing (it walks every parsed row) and emit
        // `Resume::Seek`, which still carries the offsets needed for
        // suspend/resume.
        let hashing = consumer.pipeline_fault_tolerance() == Some(FtModel::ExactlyOnce);
        let mut stager = Stager::new(&receivers, &partitions, hashing);
        // A distributed connector names its partitions in its metadata, so
        // that the coordinator can join the hosts' offsets.
        let shard_partitions = shard.map(|_| receivers.keys().copied().collect::<Vec<_>>());
        let mut eoi = false;
        let mut last_reported_floor = None;

        loop {
            let was_running = running;
            while let Some(command) = command_receiver.try_recv()? {
                match command {
                    command @ InputReaderCommand::Replay { .. } => {
                        unreachable!("{command:?} must be at the beginning of the command stream")
                    }
                    InputReaderCommand::Extend => running = true,
                    InputReaderCommand::Pause => running = false,
                    InputReaderCommand::Queue { .. } => {
                        let mut buffer = stager.pop_staged_buffer(&*parser);
                        // The caller reports the error as fatal.
                        buffer
                            .buffers
                            .flush()
                            .map_err(|e| e.context("Kafka input failed to flush its records"))?;
                        let metadata = serde_json::to_value(&Metadata {
                            offsets: buffer.offsets,
                            shard,
                            partitions: shard_partitions.clone(),
                        })
                        .unwrap();
                        consumer.extended(
                            buffer.amt,
                            Some(Resume::new_metadata_only(metadata.clone(), buffer.hash)),
                            vec![Watermark::new(buffer.timestamp, Some(metadata))],
                        );
                    }
                    InputReaderCommand::Disconnect => return Ok(()),
                }
            }

            // After the end of input, the reader reads nothing more, even if
            // more messages arrive, but it keeps acting on commands (see
            // `InputReader::is_closed`).
            if !running || eoi {
                if !kafka_paused {
                    self.pause_partitions()
                        .map_err(|error| self.refine_error(error).1)?;
                    for receiver in receivers.values() {
                        receiver.set_max_offset(i64::MIN);
                    }
                    kafka_paused = true;
                }
            } else {
                if kafka_paused {
                    self.resume_partitions()
                        .map_err(|error| self.refine_error(error).1)?;
                    kafka_paused = false;
                }
                if !was_running {
                    for receiver in receivers.values() {
                        receiver.set_max_offset(i64::MAX);
                    }
                    for thread in &threads {
                        thread.unparker.unpark();
                    }
                }
            }

            let mut n_read = 0;
            if running && !eoi {
                // With synchronized partitions, stage only the messages that
                // the floor admits.  They stay admitted, so they can wait for
                // a later step.
                let floor = config
                    .synchronize_partitions
                    .then(|| self.input_floor.lock().unwrap().clone());
                for (index, (partition, receiver)) in receivers.iter().enumerate() {
                    let message = match &floor {
                        Some(floor) => receiver
                            .read_admitted(floor, self.slack)
                            .map(|(offset, message, rank)| (offset, message, Some(rank))),
                        None => receiver
                            .read(i64::MAX)
                            .map(|(offset, message)| (offset, message, None)),
                    };
                    if let Some((offset, (msg, _timestamp), rank)) = message {
                        stager.push_record(&**consumer, partition, offset, msg, index, rank);
                        n_read += 1;
                    }
                }
                stager.maybe_stage(&**consumer, &*parser);
            }

            // Keep polling even while the consumer is paused as `BaseConsumer`
            // processes control messages (including rebalancing and errors)
            // within the polling thread.
            match self.poll_main() {
                None => (),
                Some(Err(e)) if is_connection_error(&e) => self.push_connection_error(e),
                Some(Err(e)) => {
                    let (fatal, e) = self.refine_error(e);
                    report_error(fatal, e, Some("kafka-poll"));
                    if fatal {
                        return Ok(());
                    }
                }
                Some(Ok(message)) => {
                    bail!(
                        "All partitions are split but the main consumer received a message anyway: {message:?}"
                    );
                }
            }

            if n_read > 0 {
                health.message();
            }
            if self.handle_client_events(&mut health, &**consumer) {
                return Ok(());
            }

            if receivers.values().any(|r| r.fatal_error()) {
                return Ok(());
            }
            // Report this host's floors, and take the global floor right away
            // if this host decides it alone.  A partition's oldest message that
            // is staged but not flushed yet holds its floor down until a step
            // flushes it (see [InputConsumer::report_input_floor]).
            let mut floor_changed = false;
            if config.synchronize_partitions {
                let unadmitted = receivers
                    .values()
                    .map(|receiver| receiver.floor())
                    .collect::<Vec<_>>();
                let unflushed =
                    synchronized_floor(unadmitted.iter().enumerate().map(|(index, floor)| {
                        unflushed_floor(stager.unflushed_rank(index), floor)
                    }));
                let floors = (unflushed, synchronized_floor(unadmitted));
                if last_reported_floor.as_ref() != Some(&floors) {
                    if let Some(floor) =
                        consumer.report_input_floor(floors.0.clone(), floors.1.clone())
                    {
                        floor_changed = self.raise_input_floor(floor);
                    }
                    last_reported_floor = Some(floors);
                }
            }

            // A host with no partitions ends its input once it runs, so
            // that it does not hold back the connector's merged frontier.
            //
            // The reader keeps running after it ends its input, because the
            // controller removes an endpoint whose reader exits, and a
            // distributed connector must stay on every host.
            //
            // A partition can reach its end while messages that it received
            // still wait to be staged, so wait for those too.
            if !eoi
                && receivers.values().all(|r| r.eof() && r.is_empty())
                && (running || !receivers.is_empty())
            {
                tracing::info!("reached end of all partitions (`enable.partition.eof` configured)");
                consumer.eoi();
                eoi = true;
            }

            if n_read == 0 && !floor_changed {
                thread::park_timeout(Duration::from_secs(1));
            }
        }
    }

    fn push_event(&self, event: ClientEvent) {
        // `force_push` makes the queue operate as a circular buffer.
        self.events.force_push(event);
    }

    /// Passes `error`, which the consumer queue gave, to the health, as if it
    /// came from [ClientContext::error].
    fn push_connection_error(&self, error: KafkaError) {
        let reason = error.to_string();
        self.push_event(ClientEvent::Error(error, reason));
    }

    /// Handles the errors and statistics of the Kafka client, and publishes
    /// the health.  Returns true after a fatal error, which it reports.
    fn handle_client_events(
        &self,
        health: &mut ReaderHealth,
        consumer: &dyn InputConsumer,
    ) -> bool {
        let redactor = &self.kafka_consumer.context().redactor;
        while let Some(event) = self.events.pop() {
            match event {
                ClientEvent::Error(error, reason) => {
                    // `reason` contains a human-readable description of the
                    // error.
                    let connection = is_connection_error(&error);
                    let fatal = self.refine_error(error).0;
                    if connection && !fatal {
                        warn!("{}", redactor.redact(&reason));
                        health.error(reason);
                    } else {
                        consumer.report_diagnostic(
                            fatal,
                            ConnectorDiagnostic::from_anyhow(anyhow!(reason), redactor),
                            None,
                        );
                        if fatal {
                            return true;
                        }
                    }
                }
                ClientEvent::Statistics(snapshot) => health.statistics(&snapshot),
            }
        }
        health.publish(consumer, redactor);
        false
    }

    /// Pause all partitions assigned to the consumer.
    fn pause_partitions(&self) -> KafkaResult<()> {
        self.kafka_consumer
            .pause(&self.kafka_consumer.assignment()?)
    }

    /// Resume all partitions assigned to the consumer.
    fn resume_partitions(&self) -> KafkaResult<()> {
        self.kafka_consumer
            .resume(&self.kafka_consumer.assignment()?)
    }

    fn refine_error(&self, e: KafkaError) -> (bool, AnyError) {
        refine_kafka_error(self.kafka_consumer.client(), e)
    }

    /// Polls the consumer queue, which [BaseConsumer::poll] reads, without
    /// waiting, until it gets a message or an error or the queue is empty.
    ///
    /// With a zero timeout, [BaseConsumer::poll] also returns `None` after it
    /// handles one event that is not a message, such as a statistics or log
    /// event, even if messages wait behind that event (issue #8147).  When
    /// rdkafka fixes <https://github.com/fede1024/rust-rdkafka/issues/878>,
    /// remove this workaround and [main_queue_len].
    ///
    /// The loop has no limit, because librdkafka gives log, statistics and
    /// other events a priority, which puts each new event in front of the
    /// messages that wait in the queue.  A limit on the number of polls could
    /// thus stop before a message.  Each poll takes microseconds, and
    /// librdkafka makes events much more slowly than that, so the loop ends.
    ///
    /// Before the split, librdkafka puts each fetched message in this queue,
    /// and the split stops that.  Thus, after the start-up drain, a message
    /// from this function means a bug.
    fn poll_main(&self) -> Option<KafkaResult<BorrowedMessage<'_>>> {
        loop {
            if let Some(result) = self.kafka_consumer.poll(Duration::ZERO) {
                return Some(result);
            }
            if main_queue_len(&self.kafka_consumer) == 0 {
                return None;
            }
        }
    }
}

/// Returns the number of events in the queue that [BaseConsumer::poll] reads
/// for `consumer`.
///
/// That is the consumer queue if `consumer` has a `group.id`, which
/// `KafkaInputConfig::validate` always sets, and otherwise the main queue
/// (see `BaseConsumer::from_config`).
fn main_queue_len<C: ConsumerContext>(consumer: &BaseConsumer<C>) -> usize {
    use rdkafka::bindings::{
        rd_kafka_queue_destroy, rd_kafka_queue_get_consumer, rd_kafka_queue_get_main,
        rd_kafka_queue_length,
    };

    // SAFETY: the client stays alive during the call, and we destroy the new
    // queue handle that we get.
    unsafe {
        let client = consumer.client().native_ptr();
        let mut queue = rd_kafka_queue_get_consumer(client);
        if queue.is_null() {
            queue = rd_kafka_queue_get_main(client);
        }
        let len = rd_kafka_queue_length(queue);
        rd_kafka_queue_destroy(queue);
        len
    }
}

fn span(topic: &str) -> EnteredSpan {
    info_span!("kafka_input", topic = topic).entered()
}

impl KafkaFtInputReader {
    fn new(
        config: KafkaInputConfig,
        shard: Option<&InputShard>,
        redactor: Arc<SecretRedactor>,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        schema: &Relation,
        resume_info: Option<serde_json::Value>,
    ) -> AnyResult<Self> {
        let resume_info = if let Some(resume_info) = resume_info {
            Some(parse_resume_info::<Metadata>(&resume_info)?)
        } else {
            None
        };
        let _guard = span(&config.topic);

        // Broker calls retry transient errors until this deadline, so that a
        // short broker outage while the pipeline starts does not stop it.
        let start_deadline = StartDeadline::initialization(config.initialization_timeout().into());

        // Create Kafka consumer configuration.
        debug!("Starting Kafka input endpoint for topic '{}'", config.topic);

        check_kafka_options(&config.kafka_options).map_err(AnyError::msg)?;
        let mut client_config = ClientConfig::new();

        for (key, value) in config.kafka_options.iter() {
            client_config.set(key, value);
        }

        if let Some(log_level) = config.log_level {
            client_config.set_log_level(rdkafka_loglevel_from(log_level));
        }

        // Create Kafka consumer and count the number of partitions in the topic.
        //
        // This has the desirable side effect of ensuring that we can reach the
        // broker and failing with an error if we cannot by `start_deadline`.
        let context = KafkaFtInputContext::new(&config, redactor.clone())?;
        let kafka_consumer = BaseConsumer::from_config_and_context(&client_config, context)
            .map_err(client_creation_error)?;

        // IMPORTANT: Poll before trying to fetch metadata. Necessary so that OAUTHBREAKER token
        // is set.
        kafka_consumer.poll(std::time::Duration::from_nanos(0));
        let partition_count = count_partitions_in_topic(
            &kafka_consumer,
            &config.topic,
            &StartRetry::for_consumer(
                start_deadline,
                &kafka_consumer.context().start_errors,
                &kafka_consumer,
            ),
        )?;
        let mut config = sort_partitions(config);
        if let Some(shard) = shard {
            let total = config
                .partitions
                .as_ref()
                .map_or(partition_count, |partitions| partitions.len());
            config = select_partitions(config, partition_count, shard)?;
            let mine = config
                .partitions
                .as_ref()
                .map_or(0, |partitions| partitions.len());
            consumer.set_input_share(mine, total);
        }
        let config = Arc::new(config);

        let inner = Arc::new(KafkaFtInputReaderInner {
            kafka_consumer: Arc::new(kafka_consumer),
            events: ArrayQueue::new(EVENT_BUFFER_SIZE),
            input_floor: Mutex::new(InputFloor::NotReady),
            slack: if config.synchronize_partitions {
                kafka_lateness_slack(&config.topic, schema, config.lateness_unit_ms)
            } else {
                0
            },
        });
        *inner.kafka_consumer.context().endpoint.lock().unwrap() = Arc::downgrade(&inner);

        let n_partitions = config
            .partitions
            .as_deref()
            .map(|p| p.len())
            .unwrap_or(partition_count);

        // Pin `start_from: latest` to a concrete end offset now, on the caller's
        // thread, so the position is fixed before the poller thread runs and
        // before any records a producer may append once `open()` returns.  A
        // checkpoint (`resume_info`) supersedes `start_from`, so skip it then.
        let mut persisted_partitions = None;
        let initial_offsets = match resume_info {
            Some(metadata) => Some(inner.resume_offsets(
                &config,
                metadata,
                n_partitions,
                shard,
                &mut persisted_partitions,
                start_deadline,
            )?),
            None if matches!(config.start_from, KafkaStartFromConfig::Latest) => {
                Some(inner.fetch_latest_offsets(&config, n_partitions, start_deadline)?)
            }
            None => None,
        };

        let (command_sender, command_receiver) = unbounded_channel();
        let poller_handle = thread::Builder::new()
            .name("kafka-input-poller".to_string())
            .spawn({
                let endpoint = inner.clone();
                let shard = shard.copied();
                move || {
                    let _guard = span(&config.topic);
                    if let Err(e) = endpoint.poller_thread(
                        config.clone(),
                        &consumer,
                        parser,
                        n_partitions,
                        shard,
                        command_receiver,
                        initial_offsets,
                        persisted_partitions,
                        start_deadline,
                    ) {
                        consumer.report_diagnostic(
                            true,
                            ConnectorDiagnostic::from_anyhow(e, &redactor),
                            None,
                        );
                    }
                    tracing::info!("kafka input complete")
                }
            })
            .expect("failed to spawn Kafka input poller thread");
        let poller_thread = poller_handle.thread().clone();
        Ok(KafkaFtInputReader {
            inner,
            command_sender,
            poller_thread,
        })
    }
}

impl InputEndpoint for KafkaFtInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        Some(FtModel::ExactlyOnce)
    }
}

impl TransportInputEndpoint for KafkaFtInputEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        schema: Relation,
        resume_info: Option<serde_json::Value>,
    ) -> AnyResult<Box<dyn InputReader>> {
        let reader = KafkaFtInputReader::new(
            self.config.clone(),
            self.shard.as_ref(),
            self.redactor.clone(),
            consumer,
            parser,
            &schema,
            resume_info,
        )
        .map_err(|e| AnyError::new(ConnectorDiagnostic::from_anyhow(e, &self.redactor)))?;
        Ok(Box::new(reader))
    }
}

impl InputReader for KafkaFtInputReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        let _ = self.command_sender.send(command);
        self.poller_thread.unpark();
    }
    fn set_input_floor(&self, floor: InputFloor) {
        if self.inner.raise_input_floor(floor) {
            self.poller_thread.unpark();
        }
    }
    fn is_closed(&self) -> bool {
        self.command_sender.is_closed()
    }
    fn memory(&self) -> usize {
        self.inner
            .kafka_consumer
            .context()
            .memory_use_reporter
            .lock()
            .unwrap()
            .current()
    }
}

impl Drop for KafkaFtInputReader {
    fn drop(&mut self) {
        self.request(InputReaderCommand::Disconnect);
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Metadata {
    /// Per-partition ranges of offsets.
    pub offsets: Vec<Range<i64>>,

    /// For a distributed connector, the shard of the partitions that this host
    /// read.  `offsets` is positional in this shard's partitions, so it is only
    /// meaningful to a host that reads the same shard.
    ///
    /// This is `None` for a connector that is not distributed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard: Option<InputShard>,

    /// For a distributed connector, this host's partitions, in the same order
    /// as `offsets`, so that the coordinator can combine the hosts' offsets
    /// into a frontier for the whole topic (see `FrontierMerge::Partitioned`).
    ///
    /// This is `None` for a connector that is not distributed, and in
    /// checkpoints that older versions wrote.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitions: Option<Vec<i32>>,
}

impl Metadata {
    /// Returns the offsets for each of this host's `n_partitions` partitions,
    /// or an error if the metadata does not fit the partitions.  This host
    /// reads `shard`, if it is distributed.
    fn parse(
        self,
        n_partitions: usize,
        shard: Option<&InputShard>,
        persisted_partitions: &mut Option<usize>,
    ) -> AnyResult<Vec<Range<i64>>> {
        // Growth in the topic's partitions does not change the shard, because a
        // shard assigns each partition by its number.  But a different shard
        // gives this host different partitions, so applying `offsets` to them
        // by position would skip or repeat records.
        if let Some(recorded) = self.shard
            && Some(&recorded) != shard
        {
            bail!(
                "this host read shard {recorded:?} of the topic's partitions before the pipeline restarted, but now it reads {}; the pipeline cannot resume because the offsets that it recorded do not apply to the new partitions",
                shard.map_or_else(
                    || "all of the partitions".to_string(),
                    |shard| format!("shard {shard:?}")
                )
            );
        }

        // Kafka supports increasing the number of partitions in a topic, but
        // not decreasing it.  If we are restarted with more partitions than we
        // previously had, then we interpret checkpoints and journal entries as
        // having empty ranges for the new partitions.  We log the discrepancy
        // once at the beginning and once each time the number of journaled
        // partitions increases.
        //
        // We disallow and fail if the number of partitions decreases, because
        // Kafka doesn't support that either and we don't have a sensible way to
        // recover from it (probably the lost partitions contained data and we
        // can't recover it).
        //
        // We use `persisted_partitions` to ensure that the number of partitions
        // increases monotonically.
        let mut offsets = self.offsets;
        let n_offsets = offsets.len();
        if n_offsets > n_partitions {
            bail!(
                "metadata for replay has offsets for {n_offsets} partitions but topic has only {n_partitions} partitions; because Kafka does not allow partitions to be deleted, this implies that the topic has been deleted and recreated, which makes data loss likely"
            );
        }

        if let Some(persisted_partitions) = *persisted_partitions {
            if n_offsets > persisted_partitions {
                warn!("journaled partitions increased from {persisted_partitions} to {n_offsets}");
            } else if n_offsets < persisted_partitions {
                // Decreasing number of offsets indicates an inconsistency.
                bail!("journaled partitions decreased from {persisted_partitions} to {n_offsets}");
            }
        } else if n_offsets != n_partitions {
            warn!(
                "topic partitions increased since the checkpoint from {n_offsets} to {n_partitions}; reading additional partitions from the start",
            );
        }
        *persisted_partitions = Some(n_offsets);
        offsets.extend((n_offsets..n_partitions).map(|_| 0..0));
        Ok(offsets)
    }
}

/// For testing purposes, keeps track of partitions that we're not reading from
/// because there is already too much queued.
#[cfg(any(test, feature = "testing"))]
pub static BACKPRESSURE: Mutex<BTreeSet<(String, i32)>> = Mutex::new(BTreeSet::new());

/// For testing purposes, topics whose readers wait between assigning their
/// partitions and splitting their queues, so that messages reach the main
/// queue.
#[cfg(any(test, feature = "testing"))]
pub static DELAY_SPLIT: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// For testing purposes, the number of messages drained from the main queue,
/// per topic.
#[cfg(any(test, feature = "testing"))]
pub static DRAINED: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());

#[cfg(any(test, feature = "testing"))]
fn update_backpressure(topic: &str, partition: i32, has_backpressure: bool) {
    let mut backpressure = BACKPRESSURE.lock().unwrap();
    let member = (topic.into(), partition);
    if has_backpressure {
        backpressure.insert(member);
    } else {
        backpressure.remove(&member);
    }
}

#[cfg(not(any(test, feature = "testing")))]
fn update_backpressure(_topic: &str, _partition: i32, _has_backpressure: bool) {}

/// Returns this host's floor `f_h` for a Kafka connector with
/// `synchronize_partitions` (see the `feldera_types::coordination` module),
/// given the floor of each of its partitions (see [PartitionReceiver::floor]):
/// the lowest of them, or [InputFloor::Done] if the host has no partitions.
pub(super) fn synchronized_floor(partitions: impl IntoIterator<Item = InputFloor>) -> InputFloor {
    partitions
        .into_iter()
        .fold(InputFloor::Done, InputFloor::min)
}

/// Returns the rank of the message at `offset` with `timestamp` (see
/// [PartitionReceiver::rank_at]), given the highest timestamp read from its
/// partition so far, `read_max`, and the timestamps of the messages that the
/// header filter skipped, by offset.  A skipped message counts only for the
/// messages after it.
pub(super) fn rank(
    read_max: i64,
    skipped: &BTreeMap<i64, i64>,
    offset: i64,
    timestamp: i64,
) -> i64 {
    skipped
        .range(..offset)
        .map(|(_, timestamp)| *timestamp)
        .fold(read_max.max(timestamp), i64::max)
}

/// Records in `skipped` that the header filter skipped the message at
/// `offset` with `timestamp`, while the last queued message of its partition
/// is at `last_queued`.  All of the skipped messages after `last_queued` count
/// for the same messages, the ones after them, so they share one entry, at the
/// first of their offsets, with the highest of their timestamps.  Thus,
/// `skipped` has at most one entry for each queued message.
pub(super) fn record_skipped(
    skipped: &mut BTreeMap<i64, i64>,
    last_queued: i64,
    offset: i64,
    timestamp: i64,
) {
    match skipped.last_entry() {
        Some(mut last) if *last.key() > last_queued => {
            let max = (*last.get()).max(timestamp);
            *last.get_mut() = max;
        }
        _ => {
            skipped.insert(offset, timestamp);
        }
    }
}

/// Returns the floor of the messages of a partition that are not flushed yet,
/// given the rank of its oldest staged message that is not flushed yet, if
/// any, and the partition's floor `unadmitted` (see
/// [PartitionReceiver::floor]).
pub(super) fn unflushed_floor(staged_rank: Option<i64>, unadmitted: &InputFloor) -> InputFloor {
    match staged_rank {
        Some(rank) => InputFloor::Key(OrderKey::from_i64(rank)).min(unadmitted.clone()),
        None => unadmitted.clone(),
    }
}

/// Returns true if the global floor `floor` admits a message with `rank`
/// (see [PartitionReceiver::rank_at]), given `slack` (see
/// [kafka_lateness_slack]): if `rank` is at most `floor + slack - 1`, or at
/// most `floor` if `slack` is 0.
///
/// Every message that no host has flushed yet has a rank of at least `floor`.
/// An admitted message has a rank below `floor + slack`, so it moves the
/// waterline to below `floor`, if the Kafka timestamps follow the `LATENESS`
/// column.  Thus, it makes none of the others late.
pub(super) fn admits_rank(floor: &InputFloor, rank: i64, slack: i64) -> bool {
    match floor {
        InputFloor::NotReady => false,
        InputFloor::Key(OrderKey::U64(floor)) => {
            // `OrderKey::from_i64` adds 2**63, so adding to the key adds to
            // the timestamp.
            let limit = floor.saturating_add(slack.saturating_sub(1).max(0) as u64);
            OrderKey::from_i64(rank) <= OrderKey::U64(limit)
        }
        InputFloor::Done => true,
    }
}

/// Returns how far past the global floor, in milliseconds, a Kafka connector
/// with `synchronize_partitions` on topic `topic` that feeds table `schema`
/// may admit messages: the shortest `LATENESS` of the table's `TIMESTAMP`
/// and `DATE` columns, and, if `lateness_unit_ms` gives the milliseconds in
/// one unit of its integer columns, of those too (see [admits_rank]).
///
/// The slack lets each rise of the floor admit up to a `LATENESS` of input.
/// Without it, a distributed connector would admit about one timestamp per
/// round trip to the coordinator.  Returns 0, the safe value, if the table
/// has no such column, or if a `LATENESS` cannot be evaluated, which it also
/// warns about.
pub(super) fn kafka_lateness_slack(
    topic: &str,
    schema: &Relation,
    lateness_unit_ms: Option<u64>,
) -> i64 {
    schema
        .fields
        .iter()
        .filter_map(|field| {
            let lateness = field.lateness.as_ref()?;
            let millis = match field.columntype.typ {
                SqlType::Timestamp | SqlType::Date => lateness_millis(lateness),
                _ if field.columntype.is_integral_type() => {
                    let unit = i64::try_from(lateness_unit_ms?).unwrap_or(i64::MAX);
                    integer_lateness(lateness)
                        .map(|lateness| lateness.saturating_mul(unit))
                }
                _ => return None,
            };
            match millis {
                Ok(millis) => Some(millis.max(0)),
                Err(error) => {
                    warn!(
                        "Kafka topic {topic}: column {} has LATENESS {lateness}, which cannot be evaluated ({error}), so 'synchronize_partitions' admits input one timestamp at a time, which can be slow",
                        field.name.sql_name()
                    );
                    Some(0)
                }
            }
        })
        .min()
        .unwrap_or(0)
}

/// Returns the floor of a partition (see [PartitionReceiver::floor]).
///
/// - `read_max` is the highest timestamp read from the partition so far.
///
/// - `next` is the timestamp of the next message to read, if one is queued.
///
/// - `latest` is the highest timestamp received, or `None` if the partition
///   has received nothing.
///
/// - `eof` is true if the partition will receive nothing more.
pub(super) fn partition_floor(
    read_max: i64,
    next: Option<i64>,
    latest: Option<i64>,
    eof: bool,
) -> InputFloor {
    match (next, latest) {
        (Some(next), _) => InputFloor::Key(OrderKey::from_i64(read_max.max(next))),
        (None, _) if eof => InputFloor::Done,
        (None, Some(latest)) => InputFloor::Key(OrderKey::from_i64(latest)),
        (None, None) => InputFloor::NotReady,
    }
}

/// Returns true if a partition queue that holds `n_bytes` should pause for
/// backpressure.
fn needs_backpressure(n_bytes: usize) -> bool {
    n_bytes >= 1_000_000
}

struct PartitionReceiver {
    partition: i32,
    queue: PartitionQueue<KafkaFtInputContext>,
    config: KafkaInputConfig,
    metadata_requested: bool,

    /// Compiled header filter, shared across partitions.  Messages that do not
    /// match are dropped before parsing.  `None` admits all messages.
    header_filter: Option<Arc<CompiledHeaderFilter>>,

    /// The maximum message offset that we want to receive, used as follows:
    ///
    /// - `i64::MIN`, the initial value, disables receiving messages entirely.
    ///
    /// - The offset of a specific message ensures that we will not read
    ///   messages beyond that one.  This is used during replay, set to the
    ///   offset of the final message to be replayed.
    ///
    /// - `i64::MAX`, used when replaying is complete, will read all messages.
    max_offset: AtomicI64,

    /// The minimum message offset that we could receive next in this partition
    /// and offset.
    ///
    /// We process messages in order, so when `messages` is non-empty, this is
    /// the largest offset (key) in `messages` plus 1.
    next_offset: AtomicI64,

    /// Initial value of `next_offset`.  Only used in log messages.
    initial_next_offset: i64,

    /// Parsed messages and errors, paired with timestamps.
    #[allow(clippy::type_complexity)]
    messages: Mutex<BTreeMap<i64, (Option<Box<dyn InputBuffer>>, i64)>>,

    /// Number of bytes of buffers in `messages`, available without taking the
    /// lock.
    n_bytes: AtomicUsize,

    /// Wakes up the [RecvThread] that receives into this partition.
    unparker: Unparker,

    eof: AtomicBool,
    fatal_error: AtomicBool,

    /// The latest timestamp of a message received in this partition, or
    /// `i64::MIN` if none has been received or none had a timestamp.  With
    /// `synchronize_partitions`, the messages that the partition receives
    /// later should not have earlier timestamps.
    latest_timestamp: AtomicI64,

    /// Whether this partition has received a message.
    received: AtomicBool,

    /// The highest timestamp of a message read from this partition, or
    /// skipped by the header filter before the next message to read, or
    /// `i64::MIN` if none.
    read_max: AtomicI64,

    /// The timestamps of the messages that the header filter skipped while
    /// earlier messages still waited to be read, one entry for each run of
    /// skipped messages between queued messages (see [record_skipped]).  They
    /// count toward `read_max` once the reader reads past them, so that they
    /// do not raise the rank of the messages before them.
    skipped: Mutex<BTreeMap<i64, i64>>,
}

impl PartitionReceiver {
    pub fn new(
        partition: i32,
        queue: PartitionQueue<KafkaFtInputContext>,
        next_offset: i64,
        config: &KafkaInputConfig,
        header_filter: Option<Arc<CompiledHeaderFilter>>,
        unparker: Unparker,
    ) -> Self {
        let metadata_requested = config.metadata_requested();

        Self {
            partition,
            queue,
            max_offset: AtomicI64::new(i64::MIN),
            next_offset: AtomicI64::new(next_offset),
            initial_next_offset: next_offset,
            messages: Mutex::new(BTreeMap::new()),
            n_bytes: AtomicUsize::new(0),
            eof: AtomicBool::new(false),
            fatal_error: AtomicBool::new(false),
            latest_timestamp: AtomicI64::new(i64::MIN),
            received: AtomicBool::new(false),
            read_max: AtomicI64::new(i64::MIN),
            skipped: Mutex::new(BTreeMap::new()),
            config: config.clone(),
            metadata_requested,
            header_filter,
            unparker,
        }
    }

    #[allow(clippy::type_complexity)]
    pub fn read(&self, max: i64) -> Option<(i64, (Option<Box<dyn InputBuffer>>, i64))> {
        self.read_ranked(max)
            .map(|(offset, message, _rank)| (offset, message))
    }

    /// Like [Self::read], and also returns the message's rank (see
    /// [Self::rank_at]).  It computes the rank under the same lock as the
    /// read, because a message that the header filter skips can raise the
    /// partition's read maximum as soon as the queue is empty.
    #[allow(clippy::type_complexity)]
    fn read_ranked(&self, max: i64) -> Option<(i64, (Option<Box<dyn InputBuffer>>, i64), i64)> {
        let mut messages = self.messages.lock().unwrap();
        match messages.first_key_value() {
            Some((offset, _)) if *offset <= max => {
                let (offset, (buffer, timestamp)) = messages.pop_first().unwrap();

                // Account the subtraction of the buffer from `self.n_bytes`.
                // If that releases backpressure, then wake up its receiver
                // thread.
                let buffer_len = buffer.len().bytes;
                let old_nbytes = self.n_bytes.fetch_sub(buffer_len, Ordering::Relaxed);
                let new_bytes = old_nbytes - buffer_len;
                if needs_backpressure(old_nbytes) && !needs_backpressure(new_bytes) {
                    self.unparker.unpark();
                }
                let rank = self.rank_at(offset, timestamp);
                self.read_max.fetch_max(rank, Ordering::Relaxed);
                // The skipped messages before this one now count in the read
                // maximum.
                let mut skipped = self.skipped.lock().unwrap();
                *skipped = skipped.split_off(&(offset + 1));

                Some((offset, (buffer, timestamp), rank))
            }
            _ => None,
        }
    }

    /// Returns the rank of the message at `offset` with `timestamp`, if it is
    /// the next one to read: the highest timestamp of the messages before it
    /// in the partition, including the ones that the header filter skipped,
    /// or `timestamp`, whichever is higher.
    ///
    /// The reader reads each partition in order, so a message can be staged
    /// only after every message before it.  The timestamps in a partition
    /// should not go backward, but they can, for example when the clocks of
    /// producers or brokers differ.  Ranking a message by its own timestamp
    /// would then admit it before a message ahead of it, which the reader
    /// cannot stage yet.
    fn rank_at(&self, offset: i64, timestamp: i64) -> i64 {
        rank(
            self.read_max.load(Ordering::Relaxed),
            &self.skipped.lock().unwrap(),
            offset,
            timestamp,
        )
    }

    /// Returns the highest timestamp read from this partition so far, which
    /// is the rank of the message read last.
    pub fn read_max(&self) -> i64 {
        self.read_max.load(Ordering::Relaxed)
    }

    /// Reads the next message, if `floor` with `slack` admits its rank (see
    /// [Self::rank_at] and [admits_rank]).  Returns the message's rank too,
    /// as [Self::read_ranked] does.
    #[allow(clippy::type_complexity)]
    pub fn read_admitted(
        &self,
        floor: &InputFloor,
        slack: i64,
    ) -> Option<(i64, (Option<Box<dyn InputBuffer>>, i64), i64)> {
        let next = self
            .messages
            .lock()
            .unwrap()
            .first_key_value()
            .map(|(offset, (_, timestamp))| (*offset, *timestamp));
        match next {
            Some((offset, timestamp))
                if admits_rank(floor, self.rank_at(offset, timestamp), slack) =>
            {
                self.read_ranked(offset)
            }
            _ => None,
        }
    }

    /// Returns this partition's floor: the lowest rank (see [Self::rank_at]) of a
    /// message that the reader has not read yet, whether received or not (see
    /// [partition_floor]).  The messages that the partition receives later
    /// have ranks of at least the latest timestamp received.
    pub fn floor(&self) -> InputFloor {
        let next = self
            .messages
            .lock()
            .unwrap()
            .first_key_value()
            .map(|(offset, (_, timestamp))| (*offset, *timestamp));
        partition_floor(
            next.map_or(self.read_max(), |(offset, _)| {
                self.rank_at(offset, i64::MIN)
            }),
            next.map(|(_, timestamp)| timestamp),
            self.latest_timestamp(),
            self.eof(),
        )
    }

    /// Returns the latest timestamp received in this partition, or `None` if it
    /// has received no message.  A message without a timestamp counts as
    /// `i64::MIN`, as it does in the queue.
    pub fn latest_timestamp(&self) -> Option<i64> {
        self.received
            .load(Ordering::Acquire)
            .then(|| self.latest_timestamp.load(Ordering::Acquire))
    }

    /// Returns true if every message received has been read.
    pub fn is_empty(&self) -> bool {
        self.messages.lock().unwrap().is_empty()
    }

    pub fn fatal_error(&self) -> bool {
        self.fatal_error.load(Ordering::Relaxed)
    }

    pub fn eof(&self) -> bool {
        self.eof.load(Ordering::Relaxed)
    }

    fn set_max_offset(&self, max: i64) {
        self.max_offset.store(max, Ordering::Relaxed);
    }

    pub fn max_offset(&self) -> i64 {
        self.max_offset.load(Ordering::Relaxed)
    }

    fn next_offset(&self) -> i64 {
        self.next_offset.load(Ordering::Acquire)
    }

    /// Returns the offset of the first message received but not yet read, or
    /// `next_offset` if there is none.
    fn first_unread_offset(&self) -> i64 {
        let messages = self.messages.lock().unwrap();
        messages
            .first_key_value()
            .map_or_else(|| self.next_offset(), |(offset, _)| *offset)
    }

    /// Returns `true` if `message` satisfies the configured header filter, or if
    /// no filter is configured.  Messages for which this returns `false` are
    /// dropped before parsing.
    fn header_filter_admits(&self, message: &BorrowedMessage<'_>) -> bool {
        let Some(filter) = &self.header_filter else {
            return true;
        };

        // Borrow the message's headers as (key, value) pairs; nothing is copied.
        let headers: HeaderPairs = match message.headers() {
            Some(headers) => (0..headers.count())
                .map(|i| {
                    let header = headers.get(i);
                    (header.key, header.value)
                })
                .collect(),
            None => SmallVec::new(),
        };
        filter.matches(&headers)
    }

    /// Create record metadata from Kafka message containing only properties specified in the connector config.
    fn create_metadata(&self, message: &BorrowedMessage<'_>) -> Option<ConnectorMetadata> {
        if !self.metadata_requested {
            return None;
        }

        let mut metadata = ConnectorMetadata::new();

        if self.config.include_topic == Some(true) {
            metadata.insert(
                "kafka_topic",
                VariantValue::String(message.topic().to_string()),
            );
        };

        if self.config.include_timestamp == Some(true) {
            let timestamp = message.timestamp().to_millis();
            if let Some(timestamp) = timestamp {
                // Saturates at chrono's limits; the SQL engine clamps to the TIMESTAMP range
                let saturated = if timestamp < 0 {
                    DateTime::<Utc>::MIN_UTC
                } else {
                    DateTime::<Utc>::MAX_UTC
                };
                let timestamp = DateTime::from_timestamp_millis(timestamp).unwrap_or(saturated);
                metadata.insert(
                    "kafka_timestamp",
                    VariantValue::TimestampNtzMicros(timestamp.naive_utc()),
                );
            }
        }

        if self.config.include_partition == Some(true) {
            metadata.insert("kafka_partition", VariantValue::Int32(message.partition()));
        }

        if self.config.include_offset == Some(true) {
            metadata.insert("kafka_offset", VariantValue::Int64(message.offset()));
        }

        if self.config.include_headers == Some(true) {
            let mut kafka_headers = BTreeMap::new();

            if let Some(headers) = message.headers() {
                for i in 0..headers.count() {
                    let header = headers.get(i);
                    let value = if let Some(value) = header.value {
                        VariantValue::Binary(value.to_vec())
                    } else {
                        VariantValue::Null
                    };
                    kafka_headers.insert(header.key.to_string(), value);
                }
            }

            metadata.insert("kafka_headers", VariantValue::Object(kafka_headers));
        }

        Some(metadata)
    }

    fn handle_kafka_message(
        &self,
        base_consumer: &BaseConsumer<KafkaFtInputContext>,
        consumer: &dyn InputConsumer,
        parser: &mut dyn Parser,
        message: KafkaResult<BorrowedMessage<'_>>,
    ) {
        match message {
            Err(KafkaError::PartitionEOF(_)) => {
                self.eof.store(true, Ordering::Relaxed);
            }
            Err(e) => {
                let (fatal, e) = refine_kafka_error(base_consumer.client(), e);
                consumer.report_diagnostic(
                    fatal,
                    ConnectorDiagnostic::from_anyhow(e, &base_consumer.context().redactor),
                    Some("kafka-msg"),
                );
                if fatal {
                    self.fatal_error.store(true, Ordering::Relaxed);
                }
            }
            Ok(message) => {
                let offset = message.offset();
                let next_offset = self.next_offset();
                if offset >= next_offset {
                    if let Some(timestamp) = message.timestamp().to_millis() {
                        self.latest_timestamp.fetch_max(timestamp, Ordering::AcqRel);
                    }
                    self.received.store(true, Ordering::Release);
                    // Drop messages rejected by the header filter before parsing,
                    // so they never enter the offset ranges or the step hash.
                    // The consume position still moves forward, and replay
                    // applies the filter in the same way, keeping ranges and
                    // hashes deterministic.
                    if !self.header_filter_admits(&message) {
                        // A skipped message still counts toward the ranks of
                        // the messages after it (see [Self::rank_at]).
                        let timestamp = message.timestamp().to_millis().unwrap_or(i64::MIN);
                        let messages = self.messages.lock().unwrap();
                        match messages.last_key_value() {
                            None => {
                                self.read_max.fetch_max(timestamp, Ordering::Relaxed);
                            }
                            Some((last_queued, _)) => record_skipped(
                                &mut self.skipped.lock().unwrap(),
                                *last_queued,
                                offset,
                                timestamp,
                            ),
                        }
                    } else {
                        let timestamp = message.timestamp().to_millis().unwrap_or(i64::MIN);
                        let (buffer, errors) = match message.payload() {
                            Some(payload) => parser.parse(payload, self.create_metadata(&message)),
                            // Skip tombstones; keep offsets.
                            None => (None, Vec::new()),
                        };
                        self.n_bytes
                            .fetch_add(buffer.len().bytes, Ordering::Relaxed);
                        self.messages
                            .lock()
                            .unwrap()
                            .insert(offset, (buffer, timestamp));
                        consumer.parse_errors(errors);
                    }

                    // Advance only after `messages` holds the message, so that
                    // replay, which sees `next_offset` past an offset, also
                    // finds that offset's message.
                    self.next_offset.store(offset + 1, Ordering::Release);
                } else {
                    tracing::error!(
                        "Received message in partition {} at out-of-order offset {offset} (expected offset {next_offset} or greater; initial offset for this partition was {})",
                        self.partition,
                        self.initial_next_offset
                    );
                }
            }
        }
    }

    fn run(
        &self,
        base_consumer: &BaseConsumer<KafkaFtInputContext>,
        consumer: &dyn InputConsumer,
        parser: &mut dyn Parser,
    ) -> bool {
        // Limit per-partition queuing.  This should ultimately exert
        // backpressure on librdkafka reading from the partition (see [1]).
        //
        // The limit is pretty arbitrary.  It only needs to be high enough to
        // keep up with `KafkaFtInputReaderInner::poller_thread`, which serially
        // polls all of the partitions.
        //
        // For the unit tests only, we set an additional 1000-message limit
        // because that is easier to test precisely.  Generally speaking,
        // though, counting messages is undesirable because small messages will
        // be dequeued quicker than we can start queuing them again.
        //
        // [1]: https://github.com/confluentinc/librdkafka/wiki/FAQ#what-are-partition-queues-and-why-are-some-partitions-slower-than-others
        let backpressure = needs_backpressure(self.n_bytes.load(Ordering::Relaxed));
        #[cfg(any(test, feature = "testing"))]
        let backpressure = backpressure || self.messages.lock().unwrap().len() >= 1000;
        update_backpressure(&self.config.topic, self.partition, backpressure);
        if backpressure {
            return false;
        }

        let next_offset = self.next_offset();
        let max_offset = self.max_offset();
        if next_offset > max_offset {
            return false;
        }

        match self.queue.poll(Duration::ZERO) {
            Some(message) => {
                self.handle_kafka_message(base_consumer, consumer, parser, message);
                true
            }
            None => false,
        }
    }
}

struct RecvThreadHandle {
    exit: Arc<AtomicBool>,
    join_handle: Option<JoinHandle<()>>,
    unparker: Unparker,
}

impl RecvThreadHandle {
    fn new(mut thread: RecvThread) -> RecvThreadHandle {
        Self {
            exit: thread.exit.clone(),
            unparker: thread.parker.unparker().clone(),
            join_handle: {
                Some(spawn(move || {
                    //let _guard = span(&endpoint.config);
                    thread.run();
                }))
            },
        }
    }
}

impl Drop for RecvThreadHandle {
    /// When we're dropped, make the thread exit.
    ///
    /// *Careful*: `exit` is shared with all the helper threads, so if one gets
    /// dropped, the others will exit too. Currently this is OK because we
    /// always drop all of them together. It is in fact desirable because if
    /// they had separate `should_exit` flags then we'd have to block up to
    /// `POLL_TIMEOUT` per thread whereas since it is shared we will only block
    /// that long once.
    fn drop(&mut self) {
        self.exit.store(true, Ordering::Release);

        let _ = self.join_handle.take().map(|handle| {
            self.unparker.unpark();
            handle.join()
        });
    }
}

struct RecvThread {
    exit: Arc<AtomicBool>,
    topic: String,
    main_thread: Thread,
    parker: Parker,
    base_consumer: Arc<BaseConsumer<KafkaFtInputContext>>,
    consumer: Box<dyn InputConsumer>,
    parser: Box<dyn Parser>,
    receivers: Vec<Arc<PartitionReceiver>>,
}

impl RecvThread {
    fn run(&mut self) {
        let _guard = span(&self.topic);
        while !self.exit.load(Ordering::Relaxed) {
            let mut did_work = false;
            for receiver in &self.receivers {
                if receiver.run(&self.base_consumer, &*self.consumer, &mut *self.parser) {
                    did_work = true;
                }
            }
            if did_work {
                self.main_thread.unpark();
            } else {
                self.parker.park_timeout(Duration::from_secs(1));
            }
        }
    }
}

#[cfg(test)]
mod health_tests {
    use super::{BrokerSnapshot, ReaderHealth};
    use feldera_adapterlib::test::MockInputConsumer;
    use feldera_types::{
        adapter_stats::ConnectorHealthStatus, secret_redaction::SecretRedactor,
        transport::kafka::KafkaInputConfig,
    };
    use rdkafka::statistics::{Broker, Partition, Statistics, Topic};
    use serde_json::json;

    /// Statistics in which the brokers have the given states, and in which
    /// topic `t`, if `leaders` is not `None`, has partitions with the given
    /// leaders.
    fn statistics(brokers: &[(i32, &str)], leaders: Option<&[(i32, i32)]>) -> Statistics {
        let mut brokers = brokers
            .iter()
            .map(|&(id, state)| {
                let broker = Broker {
                    name: format!("localhost:9092/{id}"),
                    nodeid: id,
                    state: state.to_string(),
                    ..Default::default()
                };
                (broker.name.clone(), broker)
            })
            .collect::<std::collections::HashMap<_, _>>();
        // A bootstrap broker that is down must not matter.
        brokers.insert(
            "localhost:9092/bootstrap".to_string(),
            Broker {
                nodeid: -1,
                state: "DOWN".to_string(),
                ..Default::default()
            },
        );
        let mut topics = std::collections::HashMap::new();
        if let Some(leaders) = leaders {
            // librdkafka's internal partition -1 has no leader, and must not
            // matter.
            let partitions = leaders
                .iter()
                .chain(&[(-1, -1)])
                .map(|&(partition, leader)| {
                    (
                        partition,
                        Partition {
                            partition,
                            leader,
                            ..Default::default()
                        },
                    )
                })
                .collect();
            topics.insert(
                "t".to_string(),
                Topic {
                    topic: "t".to_string(),
                    partitions,
                    ..Default::default()
                },
            );
        }
        Statistics {
            brokers,
            topics,
            ..Default::default()
        }
    }

    fn snapshot(brokers: &[(i32, &str)], leaders: Option<&[(i32, i32)]>) -> BrokerSnapshot {
        BrokerSnapshot::new(&statistics(brokers, leaders), "t")
    }

    /// Only a failure to reach a broker goes to the health.  A fatal error,
    /// and an error that can lose data, such as an offset reset, stay errors.
    #[test]
    fn only_a_connection_error_goes_to_the_health() {
        use super::is_connection_error;
        use rdkafka::error::{KafkaError, RDKafkaErrorCode};
        for code in [
            RDKafkaErrorCode::BrokerTransportFailure,
            RDKafkaErrorCode::AllBrokersDown,
            RDKafkaErrorCode::Resolve,
            RDKafkaErrorCode::OperationTimedOut,
            RDKafkaErrorCode::Authentication,
            RDKafkaErrorCode::SSL,
        ] {
            assert!(is_connection_error(&KafkaError::Global(code)), "{code:?}");
            assert!(
                is_connection_error(&KafkaError::MessageConsumption(code)),
                "{code:?}"
            );
        }
        for code in [
            RDKafkaErrorCode::Fatal,
            RDKafkaErrorCode::OffsetOutOfRange,
            RDKafkaErrorCode::AutoOffsetReset,
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::UnknownTopicOrPartition,
        ] {
            assert!(!is_connection_error(&KafkaError::Global(code)), "{code:?}");
            assert!(
                !is_connection_error(&KafkaError::MessageConsumption(code)),
                "{code:?}"
            );
        }
    }

    #[test]
    fn the_snapshot_names_what_stops_a_fetch() {
        let leaders = [(0, 1), (1, 2), (2, 2), (3, -1), (4, 3)];
        let all_up = snapshot(&[(1, "UP"), (2, "UP"), (3, "UP")], Some(&leaders[..3]));
        assert_eq!(all_up.problem("t", &[0, 1, 2]), None);

        let down = snapshot(&[(1, "UP"), (2, "DOWN"), (3, "CONNECT")], Some(&leaders));
        assert_eq!(
            down.problem("t", &[0, 1, 2, 3, 4]).as_deref(),
            Some(
                "cannot fetch 4 of 5 partitions of topic 't' (no connection to broker 2; \
                 no connection to broker 3; no leader for partitions 3)"
            )
        );
        // Only the partitions that the reader reads matter.
        assert_eq!(down.problem("t", &[0]), None);
        assert_eq!(down.problem("t", &[]), None);

        // A leader that the statistics do not list is not up.
        let unknown = snapshot(&[(1, "UP")], Some(&[(0, 7)]));
        assert_eq!(
            unknown.problem("t", &[0]).as_deref(),
            Some("cannot fetch 1 of 1 partitions of topic 't' (no connection to broker 7)")
        );

        let no_topic = snapshot(&[(1, "UP")], None);
        assert_eq!(
            no_topic.problem("t", &[0]).as_deref(),
            Some("the Kafka client has no metadata for topic 't'")
        );
    }

    fn reader_health(statistics_interval: &str) -> ReaderHealth {
        let config: KafkaInputConfig = serde_json::from_value(json!({
            "topic": "t",
            "statistics.interval.ms": statistics_interval,
        }))
        .unwrap();
        ReaderHealth::new(&config, &[0, 1])
    }

    /// The descriptions that `consumer` received, with `None` for healthy.
    fn published(consumer: &MockInputConsumer) -> Vec<Option<String>> {
        consumer
            .state()
            .health
            .iter()
            .map(|health| match health.status {
                ConnectorHealthStatus::Healthy => None,
                _ => Some(health.description.clone().unwrap()),
            })
            .collect()
    }

    #[test]
    fn statistics_confirm_an_outage_and_its_end() {
        let consumer = MockInputConsumer::new();
        let redactor = SecretRedactor::default();
        let mut health = reader_health("100");
        let up = snapshot(&[(1, "UP")], Some(&[(0, 1), (1, 1)]));
        let down = snapshot(&[(1, "DOWN")], Some(&[(0, 1), (1, 1)]));

        // Statistics alone do not make the reader unhealthy: a broker is not
        // up for a moment while the client starts.
        health.statistics(&down);
        health.publish(&consumer, &redactor);
        assert_eq!(published(&consumer), Vec::<Option<String>>::new());

        // An error that statistics show stops no fetch makes the reader
        // unhealthy at no time.
        health.error("bootstrap: Connection refused".into());
        health.publish(&consumer, &redactor);
        health.statistics(&up);
        health.publish(&consumer, &redactor);
        assert_eq!(published(&consumer), Vec::<Option<String>>::new());

        // The reader is unhealthy only once statistics confirm the error.
        health.error("broker 1: Connection refused".into());
        health.publish(&consumer, &redactor);
        assert_eq!(published(&consumer), Vec::<Option<String>>::new());
        // The description keeps the first error of the outage.
        health.error("broker 1: Connection reset".into());
        health.publish(&consumer, &redactor);
        health.statistics(&down);
        health.publish(&consumer, &redactor);
        health.statistics(&down);
        health.publish(&consumer, &redactor);
        // With statistics, a message does not end the outage, because it can
        // come from a partition whose leader is up.
        health.message();
        health.publish(&consumer, &redactor);
        health.statistics(&up);
        health.publish(&consumer, &redactor);

        assert_eq!(
            published(&consumer),
            [
                Some(
                    "cannot fetch 2 of 2 partitions of topic 't' (no connection to broker 1); \
                     librdkafka retries; first error: broker 1: Connection refused"
                        .into()
                ),
                None,
            ]
        );
    }

    #[test]
    fn without_statistics_a_message_ends_the_outage() {
        let consumer = MockInputConsumer::new();
        let redactor = SecretRedactor::default();
        let mut health = reader_health("0");
        health.error("broker 1: Connection refused".into());
        health.publish(&consumer, &redactor);
        health.message();
        health.publish(&consumer, &redactor);
        assert_eq!(
            published(&consumer),
            [
                Some("librdkafka retries after an error: broker 1: Connection refused".into()),
                None,
            ]
        );
    }
}
