use crate::transport::kafka::metrics::KafkaOutputMetrics;
use crate::transport::kafka::{
    DeferredLogging, OauthbearerAuth, PemToLocation, buffered_bytes, build_headers,
    generate_oauthbearer_token, kafka_send, rdkafka_loglevel_from, resolve_oauthbearer_auth,
};
use crate::transport::kafka::{
    START_CALL_TIMEOUT, StartDeadline, StartErrors, StartRetry, producer_creation_error,
    retry_while_starting,
};
use crate::util::MemoryUseReporter;
use crate::{OutputEndpoint, OutputEndpointCallbacks};
use anyhow::{Error as AnyError, Result as AnyResult, anyhow, bail};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_storage::tokio::TOKIO;
use feldera_types::adapter_stats::ConnectorHealth;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::kafka::{KafkaOutputConfig, check_kafka_options};
use rdkafka::client::OAuthToken;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::{
    ClientConfig, ClientContext,
    config::FromClientConfigAndContext,
    error::KafkaError,
    producer::{BaseRecord, DeliveryResult, Producer, ProducerContext, ThreadedProducer},
    types::RDKafkaErrorCode,
};
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::span::EnteredSpan;
use tracing::{debug, info_span, warn};

const DEFAULT_MAX_MESSAGE_SIZE: usize = 1_000_000;

/// Max metadata overhead added by Kafka to each message.  Useful payload size
/// plus this overhead must not exceed `message.max.bytes`.
// This value was established empirically.
const MAX_MESSAGE_OVERHEAD: usize = 64;

/// The sink is stalled, and unhealthy, when a message has waited this long
/// for delivery and no delivery completed in the same time. Age alone is not
/// a stall: a sink limited by broker throughput can hold a large queue for
/// longer than this while it delivers.
const DELIVERY_STALL_TIMEOUT: Duration = Duration::from_secs(10);
const HEALTH_CHECK_INTERVAL: Duration = Duration::from_millis(100);

/// How often `batch_end` checks for shutdown while it waits for deliveries.
const DELIVERY_WAIT_INTERVAL: Duration = Duration::from_millis(100);

/// Pending deliveries include the record currently waiting for queue space.
/// IDs preserve enqueue order even when acknowledgements arrive out of order.
struct DeliveryState {
    next_id: usize,
    pending: BTreeMap<usize, Instant>,
    /// When the last delivery succeeded.
    last_delivery: Option<Instant>,
    /// Set after a fatal error.  The sink then sends nothing more.
    fatal_error: Option<String>,
    unhealthy: bool,
    /// [`DELIVERY_STALL_TIMEOUT`], which a test changes.
    stall_timeout: Duration,
    /// How often `batch_end` started to wait for a delivery.
    #[cfg(test)]
    n_batch_end_waits: usize,
}

impl Default for DeliveryState {
    fn default() -> Self {
        Self {
            next_id: 0,
            pending: BTreeMap::new(),
            last_delivery: None,
            fatal_error: None,
            unhealthy: false,
            stall_timeout: DELIVERY_STALL_TIMEOUT,
            #[cfg(test)]
            n_batch_end_waits: 0,
        }
    }
}

/// Producer context object used to handle async delivery notifications from
/// Kafka.
struct KafkaOutputContext {
    /// Channel to the controller, set by `connect`.
    callbacks: RwLock<Option<Arc<dyn OutputEndpointCallbacks>>>,

    metrics: Arc<KafkaOutputMetrics>,

    /// Also serializes health publication across send, delivery, and timer.
    delivery_state: Mutex<DeliveryState>,

    /// Notified whenever an entry leaves `delivery_state.pending`.
    delivery_done: Condvar,

    deferred_logging: DeferredLogging,
    redactor: Arc<SecretRedactor>,

    oauthbearer_config: OauthbearerAuth,

    memory_use_reporter: Mutex<MemoryUseReporter>,

    topic: String,

    /// Errors reported while the connector starts.
    start_errors: StartErrors,
}

impl KafkaOutputContext {
    fn new(kafka_config: &KafkaOutputConfig, redactor: Arc<SecretRedactor>) -> AnyResult<Self> {
        let oauthbearer_config = resolve_oauthbearer_auth(
            &kafka_config.kafka_options,
            kafka_config.oauth_provider,
            kafka_config.region.clone(),
        )?;

        Ok(Self {
            oauthbearer_config,
            callbacks: RwLock::new(None),
            metrics: Arc::new(KafkaOutputMetrics::default()),
            delivery_state: Mutex::new(DeliveryState::default()),
            delivery_done: Condvar::new(),
            deferred_logging: DeferredLogging::new(),
            redactor: redactor.clone(),
            topic: kafka_config.topic.clone(),
            memory_use_reporter: Mutex::new(MemoryUseReporter::new("buffers", 1024 * 1024)),
            start_errors: StartErrors::new(&kafka_config.kafka_options, redactor),
        })
    }

    fn start_delivery(&self) -> usize {
        let mut state = self.delivery_state.lock().unwrap();
        let id = state.next_id;
        state.next_id = id.checked_add(1).expect("Kafka delivery ID overflow");
        state.pending.insert(id, Instant::now());
        id
    }

    fn complete_delivery(&self, id: usize, error: Option<&KafkaError>, now: Instant) {
        let mut state = self.delivery_state.lock().unwrap();
        state.pending.remove(&id);
        self.delivery_done.notify_all();
        match error {
            None => {
                self.metrics
                    .delivered_messages
                    .fetch_add(1, Ordering::Relaxed);
                state.last_delivery = Some(now);
            }
            Some(error)
                if matches!(
                    error.rdkafka_error_code(),
                    Some(RDKafkaErrorCode::PurgeQueue | RDKafkaErrorCode::PurgeInflight)
                ) =>
            {
                // Only dropping the producer purges the queue, at pipeline
                // shutdown. The queue can hold 100k records then; one error
                // callback each would flood the log and the status with the
                // one fact that the pipeline is stopping.
                self.metrics.delivery_errors.fetch_add(1, Ordering::Relaxed);
                debug!(
                    "{}",
                    self.redactor.redact(&format!(
                        "a record queued for topic '{}' was purged at shutdown: {error}",
                        self.topic
                    ))
                );
                return;
            }
            Some(error) => {
                self.metrics.delivery_errors.fetch_add(1, Ordering::Relaxed);
                if let Some(cb) = self.callbacks.read().unwrap().as_ref() {
                    cb.report_diagnostic(
                        false,
                        ConnectorDiagnostic::from_anyhow(
                            AnyError::new(error.clone()),
                            &self.redactor,
                        ),
                        Some("kafka_nonft_delivery"),
                    );
                }
            }
        }
        self.update_health(&mut state, now);
    }

    fn check_health(&self, now: Instant) {
        self.update_health(&mut self.delivery_state.lock().unwrap(), now);
    }

    /// Reports the sink unhealthy while its deliveries stall, and healthy
    /// again when they resume.  A record that fails is lost, so the sink
    /// reports it as an error, and not in the health.
    ///
    /// Keep the state lock through publication: otherwise a timer can publish
    /// an obsolete unhealthy status after a delivery has restored health.
    fn update_health(&self, state: &mut DeliveryState, now: Instant) {
        if state.fatal_error.is_some() {
            // The sink has stopped, so its health no longer changes.
            return;
        }
        let stall_timeout = state.stall_timeout;
        let progressing = state
            .last_delivery
            .is_some_and(|last| now.duration_since(last) < stall_timeout);
        let overdue = state.pending.first_key_value().and_then(|(_, started)| {
            let age = now.duration_since(*started);
            (age >= stall_timeout && !progressing).then(|| {
                format!(
                    "output queued for topic '{}' has waited {age:.0?} for delivery and no delivery completed in the last {stall_timeout:?}; check broker availability",
                    self.topic
                )
            })
        });
        let description = overdue.as_ref();
        let unhealthy = description.is_some();
        if state.unhealthy != unhealthy
            && let Some(cb) = self.callbacks.read().unwrap().as_ref()
        {
            cb.update_connector_health(match description {
                Some(description) => ConnectorHealth::unhealthy(description),
                None => ConnectorHealth::healthy(),
            });
            state.unhealthy = unhealthy;
        }
    }
}

impl ClientContext for KafkaOutputContext {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn log(&self, level: rdkafka::config::RDKafkaLogLevel, fac: &str, log_message: &str) {
        self.start_errors.record_log(fac, log_message);
        self.deferred_logging.log(level, fac, log_message);
    }

    fn error(&self, error: KafkaError, reason: &str) {
        self.start_errors.record(&error, reason);
        if matches!(
            error.rdkafka_error_code(),
            Some(RDKafkaErrorCode::AllBrokersDown | RDKafkaErrorCode::BrokerTransportFailure)
        ) {
            // librdkafka reconnects without losing the queued messages. The
            // delivery-age monitor reports a sustained outage; an output
            // error would incorrectly imply that records were lost. Log it,
            // so the log says why the pipeline stalled.
            let _guard = span(&self.topic);
            warn!(
                "{}",
                self.redactor.redact(&format!(
                    "Kafka producer lost its broker connection and is reconnecting: {error}; {reason}"
                ))
            );
            return;
        }
        let fatal = match error.rdkafka_error_code() {
            Some(code) => code == RDKafkaErrorCode::Fatal,
            _ => false,
        };

        if fatal {
            self.delivery_state.lock().unwrap().fatal_error = Some(format!(
                "Kafka producer for topic '{}' failed: {error}; {reason}; fix the broker or configuration error and restart the pipeline",
                self.topic
            ));
        }

        if let Some(cb) = self.callbacks.read().unwrap().as_ref() {
            cb.report_diagnostic(
                fatal,
                ConnectorDiagnostic::from_anyhow(
                    anyhow!("Kafka producer error: {error}; Reason: {reason}"),
                    &self.redactor,
                ),
                Some("kafka_nonft_producer"),
            );
        }
    }

    fn generate_oauth_token(&self, _: Option<&str>) -> Result<OAuthToken, Box<dyn Error>> {
        generate_oauthbearer_token(&self.oauthbearer_config)
    }

    fn stats(&self, statistics: rdkafka::Statistics) {
        let _guard = span(&self.topic);
        self.metrics.update_from_statistics(&statistics);
        self.memory_use_reporter
            .lock()
            .unwrap()
            .update(buffered_bytes(&statistics));
    }
}

impl ProducerContext for KafkaOutputContext {
    type DeliveryOpaque = usize;

    fn delivery(
        &self,
        delivery_result: &DeliveryResult<'_>,
        delivery_opaque: Self::DeliveryOpaque,
    ) {
        self.complete_delivery(
            delivery_opaque,
            delivery_result.as_ref().err().map(|(error, _)| error),
            Instant::now(),
        );
    }
}

pub struct KafkaOutputEndpoint {
    /// Abort the lightweight monitor before destroying the producer.
    _health_task: AbortOnDropHandle<()>,
    kafka_producer: ThreadedProducer<KafkaOutputContext>,
    config: KafkaOutputConfig,
    headers: OwnedHeaders,
    max_message_size: usize,
    /// `ControllerInner::shutdown_token`, which ends a wait on a full
    /// producer queue.  See [kafka_send].
    shutdown: CancellationToken,
}

fn span(topic: &str) -> EnteredSpan {
    info_span!("kafka_output", ft = false, topic = topic).entered()
}

impl KafkaOutputEndpoint {
    pub fn new(
        config: KafkaOutputConfig,
        endpoint_name: &str,
        shutdown: CancellationToken,
        redactor: Arc<SecretRedactor>,
    ) -> AnyResult<Self> {
        Self::create(config, endpoint_name, shutdown, redactor.clone())
            .map_err(|e| AnyError::new(ConnectorDiagnostic::from_anyhow(e, &redactor)))
    }

    fn create(
        mut config: KafkaOutputConfig,
        endpoint_name: &str,
        shutdown: CancellationToken,
        redactor: Arc<SecretRedactor>,
    ) -> AnyResult<Self> {
        let _guard = span(&config.topic);
        // Create Kafka producer configuration.
        config.validate()?;
        check_kafka_options(&config.kafka_options).map_err(AnyError::msg)?;
        debug!(
            "Starting Kafka output endpoint for topic '{}'",
            config.topic
        );

        let mut client_config = ClientConfig::new();

        for (key, value) in config.kafka_options.iter() {
            client_config.set(key, value);
        }

        client_config.pem_to_location(endpoint_name)?;

        let headers = build_headers(&config.headers);

        if let Some(log_level) = config.log_level {
            client_config.set_log_level(rdkafka_loglevel_from(log_level));
        }

        // Context object to intercept message delivery events.
        let context = KafkaOutputContext::new(&config, redactor)?;

        let message_max_bytes = client_config
            .get("message.max.bytes")
            .map(|s| s.parse::<usize>().unwrap_or(DEFAULT_MAX_MESSAGE_SIZE))
            .unwrap_or(DEFAULT_MAX_MESSAGE_SIZE);
        if message_max_bytes <= MAX_MESSAGE_OVERHEAD {
            bail!(
                "Invalid setting 'message.max.bytes={message_max_bytes}'. 'message.max.bytes' must be greated than {MAX_MESSAGE_OVERHEAD}"
            );
        }

        let max_message_size = message_max_bytes - MAX_MESSAGE_OVERHEAD;
        debug!(
            "Configured max message size: {max_message_size} ('message.max.bytes={message_max_bytes}')"
        );

        // Create Kafka producer.
        let kafka_producer = ThreadedProducer::from_config_and_context(&client_config, context)
            .map_err(producer_creation_error)?;

        let context = Arc::downgrade(kafka_producer.context());
        let stopping = shutdown.clone();
        let health_task = TOKIO.spawn(async move {
            let mut interval = tokio::time::interval(HEALTH_CHECK_INTERVAL);
            loop {
                tokio::select! {
                    biased;
                    _ = stopping.cancelled() => break,
                    _ = interval.tick() => {
                        let Some(context) = context.upgrade() else { break };
                        context.check_health(Instant::now());
                    }
                }
            }
        });

        Ok(Self {
            _health_task: AbortOnDropHandle::new(health_task),
            kafka_producer,
            config,
            headers,
            max_message_size,
            shutdown,
        })
    }
}

impl KafkaOutputEndpoint {
    /// Makes the sink report a stall after `stall_timeout`.
    #[cfg(test)]
    pub(super) fn set_stall_timeout(&self, stall_timeout: Duration) {
        let mut state = self.kafka_producer.context().delivery_state.lock().unwrap();
        state.stall_timeout = stall_timeout;
    }

    /// Enqueues `record`, waiting out a full producer queue, and reports the
    /// wait to the metrics and the health status.
    fn send<T1, T2>(&self, record: BaseRecord<T1, T2, ()>) -> AnyResult<()>
    where
        T1: rdkafka::message::ToBytes + ?Sized,
        T2: rdkafka::message::ToBytes + ?Sized,
    {
        let context = self.kafka_producer.context();
        if context.delivery_state.lock().unwrap().fatal_error.is_some() {
            // The fatal error already reported that the sink writes no more
            // output.
            return Ok(());
        }
        let id = context.start_delivery();
        let record = BaseRecord {
            topic: record.topic,
            partition: record.partition,
            payload: record.payload,
            key: record.key,
            timestamp: record.timestamp,
            headers: record.headers,
            delivery_opaque: id,
        };
        let result = kafka_send(
            &self.kafka_producer,
            &self.config.topic,
            record,
            &self.shutdown,
            &mut context.metrics.count_queue_full_wait(),
        );
        if result.is_err() {
            let mut state = context.delivery_state.lock().unwrap();
            state.pending.remove(&id);
            context.delivery_done.notify_all();
        }
        result.map(|_| ())
    }
}

impl OutputEndpoint for KafkaOutputEndpoint {
    fn connect(&mut self, callbacks: Arc<dyn OutputEndpointCallbacks>) -> AnyResult<()> {
        // Retrieve metadata for our producer.  This makes first contact with
        // the broker, which allows us to limit the time for initialization to
        // make sure that the configuration is correct.  Transient errors are
        // retried until then, so that a short broker outage does not stop the
        // pipeline.  After this, Kafka will retry indefinitely.
        //
        // We don't actually care about the metadata.
        let _guard = span(&self.config.topic);
        let context = self.kafka_producer.context();
        let deadline = StartDeadline::initialization(self.config.initialization_timeout().into());
        retry_while_starting(
            &format!("reading metadata for Kafka topic '{}'", self.config.topic),
            &StartRetry::new(deadline, &context.start_errors),
            |remaining| {
                context.deferred_logging.with_deferred_logging(|| {
                    self.kafka_producer
                        .client()
                        .fetch_metadata(Some(&self.config.topic), remaining.min(START_CALL_TIMEOUT))
                })
            },
        )
        .map_err(|e| {
            let error = anyhow!(
                "error retrieving metadata for topic '{}': {e}",
                self.config.topic
            );
            AnyError::new(ConnectorDiagnostic::from_anyhow(error, &context.redactor))
        })?;
        callbacks.set_custom_metrics(context.metrics.clone());
        *context.callbacks.write().unwrap() = Some(callbacks);
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        self.max_message_size
    }

    fn push_buffer(&mut self, buffer: &[u8]) -> AnyResult<()> {
        let _guard = span(&self.config.topic);
        let record = <BaseRecord<(), [u8], ()>>::to(&self.config.topic)
            .payload(buffer)
            .headers(self.headers.clone());
        self.send(record).map_err(|e| {
            AnyError::new(ConnectorDiagnostic::from_anyhow(
                e,
                &self.kafka_producer.context().redactor,
            ))
        })
    }

    fn push_key(
        &mut self,
        key: Option<&[u8]>,
        val: Option<&[u8]>,
        headers: &[(&str, Option<&[u8]>)],
    ) -> AnyResult<()> {
        let _guard = span(&self.config.topic);
        let mut record = <BaseRecord<[u8], [u8], ()>>::to(&self.config.topic);

        if let Some(key) = key {
            record = record.key(key);
        }

        if let Some(val) = val {
            record = record.payload(val);
        }

        let mut all_headers = self.headers.clone();

        for (key, value) in headers {
            all_headers = all_headers.insert(Header { key, value: *value });
        }

        record = record.headers(all_headers);
        self.send(record).map_err(|e| {
            AnyError::new(ConnectorDiagnostic::from_anyhow(
                e,
                &self.kafka_producer.context().redactor,
            ))
        })
    }

    /// Waits until Kafka has acknowledged or failed every record sent so far.
    ///
    /// The controller counts a batch as transmitted once this returns, and a
    /// checkpoint may then cover it.  Records still in librdkafka's queue
    /// would be lost if the pipeline crashed after that checkpoint, which
    /// breaks at-least-once output.
    ///
    /// While the broker is unreachable, this blocks the output thread, so
    /// output backs up as it does for any slow sink.
    ///
    /// A record that fails, because Kafka refuses it or because a finite
    /// `message.timeout.ms` expires, is reported as an error but does not
    /// make this fail: it is lost even though a checkpoint may cover it.
    /// The default timeout is unlimited, so only explicit configuration
    /// loses records this way.
    fn batch_end(&mut self) -> AnyResult<()> {
        let context = self.kafka_producer.context();
        let mut state = context.delivery_state.lock().unwrap();
        while !state.pending.is_empty() {
            if self.shutdown.is_cancelled() {
                let error = anyhow!(
                    "gave up waiting for {} records to reach Kafka topic '{}' because the pipeline is shutting down",
                    state.pending.len(),
                    self.config.topic
                );
                return Err(AnyError::new(ConnectorDiagnostic::from_anyhow(
                    error,
                    &context.redactor,
                )));
            }
            #[cfg(test)]
            {
                state.n_batch_end_waits += 1;
            }
            state = context
                .delivery_done
                .wait_timeout(state, DELIVERY_WAIT_INTERVAL)
                .unwrap()
                .0;
        }
        Ok(())
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }

    fn memory(&self) -> usize {
        let context = self.kafka_producer.context();
        // Include the timestamps and B-tree node overhead for pending sends.
        let tracking = context.delivery_state.lock().unwrap().pending.len()
            * (std::mem::size_of::<(usize, Instant)>() + 4 * std::mem::size_of::<usize>());
        tracking + context.memory_use_reporter.lock().unwrap().current()
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::super::test::{RecordingCallbacks, endpoint};
    use super::*;
    use feldera_adapterlib::test::wait;
    use feldera_types::adapter_stats::ConnectorHealthStatus;
    use rdkafka::mocking::MockCluster;
    use serde_json::json;
    use std::thread::{JoinHandle, spawn};

    fn context() -> (KafkaOutputContext, Arc<RecordingCallbacks>) {
        let config = serde_json::from_value(serde_json::json!({"topic": "test"})).unwrap();
        let context = KafkaOutputContext::new(&config, Arc::default()).unwrap();
        let callbacks = Arc::new(RecordingCallbacks::default());
        *context.callbacks.write().unwrap() = Some(callbacks.clone());
        (context, callbacks)
    }

    /// Starts a delivery, and returns its ID and when it started.
    fn start_delivery(context: &KafkaOutputContext) -> (usize, Instant) {
        let id = context.start_delivery();
        (id, context.delivery_state.lock().unwrap().pending[&id])
    }

    /// A thread that runs `batch_end`.
    type BatchEnd = JoinHandle<(AnyResult<()>, KafkaOutputEndpoint)>;

    /// Runs `batch_end` in a thread, and returns the thread once `batch_end` waits for a
    /// delivery.
    fn waiting_batch_end(mut endpoint: KafkaOutputEndpoint) -> BatchEnd {
        let context = endpoint.kafka_producer.context().clone();
        let batch = spawn(move || (endpoint.batch_end(), endpoint));
        wait("`batch_end` to wait", || {
            context.delivery_state.lock().unwrap().n_batch_end_waits > 0 || batch.is_finished()
        })
        .unwrap();
        assert!(!batch.is_finished(), "batch ended before delivery");
        batch
    }

    fn finish(batch: BatchEnd) -> (AnyResult<()>, KafkaOutputEndpoint) {
        wait("`batch_end` to return", || batch.is_finished()).unwrap();
        batch.join().unwrap()
    }

    /// An old pending message makes the sink unhealthy only while deliveries
    /// have stopped: a slow broker that keeps acknowledging is not a stall.
    #[test]
    fn a_stall_is_an_old_pending_message_without_recent_deliveries() {
        let (context, callbacks) = context();
        let (old, start) = start_delivery(&context);
        let recent = context.start_delivery();
        let old_is_overdue = start + DELIVERY_STALL_TIMEOUT;
        context.check_health(old_is_overdue);
        assert!(matches!(
            callbacks.health_status(),
            Some(ConnectorHealthStatus::Unhealthy)
        ));
        // Different partitions can acknowledge out of enqueue order: a
        // delivery is progress, even with the old message still pending.
        context.complete_delivery(recent, None, old_is_overdue);
        assert!(matches!(
            callbacks.health_status(),
            Some(ConnectorHealthStatus::Healthy)
        ));
        // Deliveries stop again while the old message still waits.
        let deliveries_stopped = old_is_overdue + DELIVERY_STALL_TIMEOUT;
        context.check_health(deliveries_stopped);
        assert!(matches!(
            callbacks.health_status(),
            Some(ConnectorHealthStatus::Unhealthy)
        ));
        context.complete_delivery(old, None, deliveries_stopped);
        assert!(matches!(
            callbacks.health_status(),
            Some(ConnectorHealthStatus::Healthy)
        ));
    }

    /// A lost broker connection is logged, not reported as an output error:
    /// librdkafka reconnects and the queued records are not lost.
    #[test]
    fn a_broker_disconnection_is_not_an_output_error() {
        let (context, callbacks) = context();
        context.error(
            KafkaError::Global(RDKafkaErrorCode::AllBrokersDown),
            "all brokers down",
        );
        context.error(
            KafkaError::Global(RDKafkaErrorCode::BrokerTransportFailure),
            "connection reset",
        );
        assert!(callbacks.errors().is_empty(), "{:?}", callbacks.errors());
        assert!(callbacks.health_status().is_none());
        context.error(KafkaError::Global(RDKafkaErrorCode::Fatal), "fatal");
        assert_eq!(callbacks.errors().len(), 1);
    }

    /// Records purged when the producer is dropped at shutdown count as
    /// delivery errors but raise no error callback and no health report.
    #[test]
    fn a_purge_at_shutdown_is_counted_but_not_reported() {
        let (context, callbacks) = context();
        let (id, start) = start_delivery(&context);
        context.complete_delivery(
            id,
            Some(&KafkaError::MessageProduction(RDKafkaErrorCode::PurgeQueue)),
            start,
        );
        assert_eq!(context.metrics.delivery_errors.load(Ordering::Relaxed), 1);
        assert!(callbacks.errors().is_empty(), "{:?}", callbacks.errors());
        assert!(callbacks.health_status().is_none());
        assert!(context.delivery_state.lock().unwrap().pending.is_empty());
    }

    /// A record that librdkafka refuses to enqueue, here for its size, is an
    /// error, because the record is lost, and leaves no pending entry behind.
    /// It does not change the health, which is for problems that lose no data.
    #[test]
    fn a_refused_record_is_an_error_and_leaks_no_pending_entry() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("test_topic", 1, 1).unwrap();
        let (mut endpoint, callbacks) = endpoint(&cluster, json!({}));
        // A slow delivery is not a stall here.
        endpoint.set_stall_timeout(Duration::MAX);
        let error = endpoint
            .push_buffer(&vec![b'x'; DEFAULT_MAX_MESSAGE_SIZE + 1])
            .unwrap_err();
        assert!(error.to_string().contains("test_topic"), "{error}");
        assert!(
            callbacks.health_history().is_empty(),
            "{:?}",
            callbacks.health_history()
        );
        assert!(
            endpoint
                .kafka_producer
                .context()
                .delivery_state
                .lock()
                .unwrap()
                .pending
                .is_empty()
        );
        endpoint.push_buffer(b"fits").unwrap();
        endpoint.batch_end().unwrap();
        assert!(
            callbacks.health_history().is_empty(),
            "{:?}",
            callbacks.health_history()
        );
    }

    /// After a fatal error, the sink sends nothing more, and its health does
    /// not change.
    #[test]
    fn a_fatal_error_stops_sending() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("test_topic", 1, 1).unwrap();
        let (mut endpoint, callbacks) = endpoint(&cluster, json!({}));
        endpoint.kafka_producer.context().error(
            KafkaError::Global(RDKafkaErrorCode::Fatal),
            "test fatal error",
        );
        let errors = callbacks.errors();
        assert!(matches!(errors[..], [(true, ..)]), "{errors:?}");
        endpoint.push_buffer(b"after the fatal error").unwrap();
        endpoint.batch_end().unwrap();
        assert_eq!(
            callbacks.metric("kafka_output_delivered_messages_total"),
            0.0
        );
        assert_eq!(callbacks.errors().len(), 1, "{:?}", callbacks.errors());
        assert!(
            callbacks.health_history().is_empty(),
            "{:?}",
            callbacks.health_history()
        );
    }

    /// `batch_end` returns only after Kafka acknowledges the batch, so that
    /// a checkpoint never covers records still queued in librdkafka.
    ///
    /// Without `batch_end`, the batch ends while the broker is down and
    /// nothing is delivered yet.
    #[test]
    fn batch_end_waits_for_delivery() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("test_topic", 1, 1).unwrap();
        let (mut endpoint, callbacks) = endpoint(&cluster, json!({}));
        cluster.broker_down(1).unwrap();
        endpoint.push_buffer(b"record").unwrap();
        let batch = waiting_batch_end(endpoint);
        cluster.broker_up(1).unwrap();
        let (result, _endpoint) = finish(batch);
        result.unwrap();
        assert_eq!(
            callbacks.metric("kafka_output_delivered_messages_total"),
            1.0
        );
    }

    /// `batch_end` returns at once if no record is pending.
    #[test]
    fn batch_end_without_pending_records() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("test_topic", 1, 1).unwrap();
        let (mut endpoint, _callbacks) = endpoint(&cluster, json!({}));
        cluster.broker_down(1).unwrap();
        endpoint.batch_end().unwrap();
    }

    /// A delivery that fails while `batch_end` waits ends the wait, and the
    /// failure is counted as an error.
    #[test]
    fn delivery_failure_ends_batch_end() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("test_topic", 1, 1).unwrap();
        let (mut endpoint, callbacks) = endpoint(&cluster, json!({"message.timeout.ms": "1000"}));
        cluster.broker_down(1).unwrap();
        endpoint.push_buffer(b"will expire").unwrap();
        endpoint.batch_end().unwrap();
        assert_eq!(callbacks.metric("kafka_output_delivery_errors_total"), 1.0);
        assert_eq!(
            callbacks.metric("kafka_output_delivered_messages_total"),
            0.0
        );
    }

    /// A shutdown ends a `batch_end` that waits for a broker that is down.
    #[test]
    fn shutdown_ends_batch_end() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("test_topic", 1, 1).unwrap();
        let (mut endpoint, _callbacks) = endpoint(&cluster, json!({}));
        cluster.broker_down(1).unwrap();
        endpoint.push_buffer(b"record").unwrap();
        let shutdown = endpoint.shutdown.clone();
        let batch = waiting_batch_end(endpoint);
        shutdown.cancel();
        let (result, _endpoint) = finish(batch);
        assert!(result.is_err());
    }

    /// A record that times out before delivery is lost, so the sink reports
    /// an error for it, and not an unhealthy status.  The sink delivers again,
    /// and is healthy, once the broker is back.
    #[test]
    fn a_delivery_timeout_is_an_error_not_unhealthy() {
        // The outage can also stall a record long enough to make the sink
        // unhealthy, but no health report may describe the lost records.
        let assert_no_loss_in_health = |callbacks: &RecordingCallbacks| {
            let health = callbacks.health_history();
            assert!(
                health.iter().all(|health| health
                    .description
                    .as_deref()
                    .is_none_or(|text| text.contains("waited") && !text.contains("failed"))),
                "{health:?}"
            );
        };
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("test_topic", 1, 1).unwrap();
        let (mut endpoint, callbacks) = endpoint(
            &cluster,
            json!({
                "queue.buffering.max.messages": "1",
                "message.timeout.ms": "1000",
                "statistics.interval.ms": "0",
            }),
        );
        cluster.broker_down(1).unwrap();
        endpoint.push_buffer(b"will expire").unwrap();
        // This push waits until the first delivery fails and frees its queue slot.
        endpoint.push_buffer(b"also expires").unwrap();
        // Wait for the reports and not for the metric: the producer thread
        // counts a failed delivery before it reports it.
        wait("both deliveries to expire at the explicit timeout", || {
            callbacks.errors().len() == 2
        })
        .unwrap();
        let errors = callbacks.errors();
        assert!(
            errors
                .iter()
                .all(|(fatal, tag, _)| !fatal && *tag == Some("kafka_nonft_delivery")),
            "{errors:?}"
        );
        assert_eq!(callbacks.metric("kafka_output_delivery_errors_total"), 2.0);
        assert_no_loss_in_health(&callbacks);
        cluster.broker_up(1).unwrap();
        // The reconnect can outlast the 1 s deadline of a record, so send
        // records until one is delivered.
        wait("a record to be delivered after the broker is back", || {
            let errors = callbacks.metric("kafka_output_delivery_errors_total");
            endpoint.push_buffer(b"recovered").unwrap();
            wait("the record to be delivered or to fail", || {
                callbacks.metric("kafka_output_delivered_messages_total") > 0.0
                    || callbacks.metric("kafka_output_delivery_errors_total") > errors
            })
            .unwrap();
            callbacks.metric("kafka_output_delivered_messages_total") > 0.0
        })
        .unwrap();
        // The producer thread counts a delivery before it reports the health.
        wait("a delivery to restore the health", || {
            callbacks
                .health_status()
                .is_none_or(|status| matches!(status, ConnectorHealthStatus::Healthy))
        })
        .unwrap();
        assert_no_loss_in_health(&callbacks);
    }
}
