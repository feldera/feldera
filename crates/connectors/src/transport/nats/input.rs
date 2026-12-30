//! NATS JetStream input adapter with exactly-once fault tolerance.
//!
//! This adapter reads from a NATS JetStream using an **ordered pull consumer**,
//! which provides strict message ordering with automatic recreation on failures.
//! Combined with feldera message tracking, we achieve exactly-once semantics.
//!
//! # Ordered Pull Consumer
//!
//! We use `jetstream::consumer::pull::OrderedConfig` which provides:
//! - **Strict ordering**: Messages delivered in exact stream order
//! - **No acknowledgments**: Uses `AckPolicy::None` (tracked via sequences instead)
//! - **Automatic recreation**: On gap detection, heartbeat loss, or deletion
//! - **Ephemeral & single-replica**: Always in-memory, no durability overhead
//!
//! The ordered consumer automatically detects sequence gaps and recreates itself,
//! resuming from the last processed position. This complements our exactly-once
//! logic: we track sequences externally for checkpointing while the ordered
//! consumer ensures no gaps in the message stream.
//!
//! # Authentication
//!
//! Currently only credentials-based authentication (`.creds` files or inline strings)
//! is implemented. Additional authentication methods are defined in the configuration
//! schema but not yet implemented:
//! - TODO: JWT authentication
//! - TODO: NKey authentication
//! - TODO: Token authentication
//! - TODO: Username/password authentication
//!
//! See `config_utils::translate_connect_options` for implementation details.

pub(crate) mod config_utils;
mod metrics;
mod retry;
#[cfg(any(test, feature = "testing"))]
#[deny(clippy::disallowed_methods)]
pub mod test;

use super::display_server_url;
use crate::{
    InputConsumer, InputEndpoint, InputReader, Parser, TransportInputEndpoint,
    transport::{InputQueue, InputReaderCommand},
};
use anyhow::{Context, Error as AnyError, Result as AnyResult, anyhow};
use async_nats::{
    self,
    jetstream::{self, consumer as nats_consumer, stream::ConsumerCreateStrictErrorKind},
};

use config_utils::{translate_connect_options, translate_consumer_options};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::format::BufferSize;
use feldera_adapterlib::metrics::ConnectorMetrics;
use feldera_adapterlib::transport::{InputCommandReceiver, Resume, Watermark};
use feldera_storage::tokio::TOKIO;
use feldera_types::{
    adapter_stats::ConnectorHealth,
    config::FtModel,
    program_schema::Relation,
    secret_redaction::SecretRedactor,
    transport::nats::{self as cfg, NatsInputConfig},
};
use futures::StreamExt;
use jiff::Timestamp;
use metrics::{NatsInputMetrics, RetryState};
use retry::RetryPolicy;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::cmp;
use std::hash::Hasher;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::{
    select,
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, info, info_span, trace, warn};
use xxhash_rust::xxh3::Xxh3Default;

type NatsConsumerConfig = nats_consumer::pull::OrderedConfig;
type NatsConsumer = nats_consumer::Consumer<NatsConsumerConfig>;

/// Connection and identification context for a NATS stream.
#[derive(Clone)]
struct StreamContext {
    connection_config: cfg::ConnectOptions,
    stream_name: String,
    inactivity_timeout: Duration,
    /// Prefix for the names of consumers this connector creates.
    /// See [`consumer_name_prefix`].
    consumer_name_prefix: String,
    redactor: Arc<SecretRedactor>,
    metrics: Arc<NatsInputMetrics>,
    /// See [`NatsInputEndpoint::cleanup_timeout`].
    cleanup_timeout: Duration,
}

/// The [`NatsInputEndpoint::cleanup_timeout`] of a pipeline.
const DEFAULT_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Shared mutable state for the reader task.
#[derive(Clone)]
struct ReaderState {
    next_sequence: Arc<AtomicU64>,
    queue: Arc<InputQueue<u64>>,
    /// Set when a reader passes a health check, so that its later failure
    /// counts as a new outage.
    healthy: Arc<AtomicBool>,
}

/// Consumer and parser pair for message processing.
struct MessagePipeline {
    consumer: Box<dyn InputConsumer>,
    parser: Box<dyn Parser>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReaderLifecycleState {
    Running,
    ErrorRetrying,
    Paused,
    Stopped,
}

enum ConnectorError {
    Retryable(AnyError),
    Fatal(AnyError),
}

impl std::fmt::Debug for ConnectorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Retryable(e) => write!(f, "Retryable({e:#})"),
            Self::Fatal(e) => write!(f, "Fatal({e:#})"),
        }
    }
}

impl ConnectorError {
    fn with_context(self, context: impl std::fmt::Display + Send + Sync + 'static) -> Self {
        match self {
            Self::Retryable(error) => Self::Retryable(error.context(context)),
            Self::Fatal(error) => Self::Fatal(error.context(context)),
        }
    }
}

/// Checkpoint/resume metadata
///
/// The sequence_numbers is a range `[start, end)` where:
/// - `start` = first message sequence in batch
/// - `end - 1` = last message in batch
/// - `end` = next message to consume (exclusive)
///
/// - `[0, 0)`: No messages processed and no checkpoint yet, start from beginning
/// - `[6, 6)`: (empty) All messages up to #6 processed, resume from #6
/// - `[6, 10)`: Batch contained messages #6-9, resume from #10
#[derive(Debug, Serialize, Deserialize)]
struct Metadata {
    sequence_numbers: std::ops::Range<u64>,
}

impl Metadata {
    fn from_resume_info(resume_info: Option<JsonValue>) -> Result<Self, AnyError> {
        // If None JsonValue create Metadata value 0..0, meaning "start from beginning"
        Ok(resume_info
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or(Self {
                sequence_numbers: 0..0,
            }))
    }
}

#[derive(Clone)]
pub struct NatsInputEndpoint {
    config: Arc<NatsInputConfig>,
    redactor: Arc<SecretRedactor>,
    /// Upper bound on how long teardown waits for the server to list the
    /// connector's consumers, and to acknowledge a consumer delete, before
    /// giving up and leaving the consumer to `inactive_threshold`.
    cleanup_timeout: Duration,
}

impl NatsInputEndpoint {
    pub fn new(config: NatsInputConfig, redactor: Arc<SecretRedactor>) -> Result<Self, AnyError> {
        Self::validate(&config)
            .map_err(|e| AnyError::new(ConnectorDiagnostic::from_anyhow(e, &redactor)))?;
        Ok(Self {
            config: Arc::new(config),
            redactor,
            cleanup_timeout: DEFAULT_CLEANUP_TIMEOUT,
        })
    }

    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn with_cleanup_timeout(mut self, cleanup_timeout: Duration) -> Self {
        self.cleanup_timeout = cleanup_timeout;
        self
    }

    fn validate(config: &NatsInputConfig) -> AnyResult<()> {
        if config.inactivity_timeout() < Duration::from_secs(1) {
            return Err(anyhow!(
                "Invalid NATS input configuration: `inactivity_timeout` is {}, but it must be at least 1 second; raise it, for example to `30s`",
                config.inactivity_timeout()
            ));
        }
        if config.retry_interval() < Duration::from_secs(1) {
            return Err(anyhow!(
                "Invalid NATS input configuration: `retry_interval` is {}, but it must be at least 1 second; raise it, for example to `1s`",
                config.retry_interval()
            ));
        }
        if config.retry_max_interval() < config.retry_interval() {
            return Err(anyhow!(
                "Invalid NATS input configuration: `retry_max_interval` is {}, but it must be at least `retry_interval` ({}); raise `retry_max_interval` or lower `retry_interval`",
                config.retry_max_interval(),
                config.retry_interval()
            ));
        }
        if config.retry_max_attempts == Some(0) {
            return Err(anyhow!(
                "Invalid NATS input configuration: retry_max_attempts must be at least 1 when set"
            ));
        }
        Ok(())
    }
}

impl InputEndpoint for NatsInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        Some(FtModel::ExactlyOnce)
    }
}

impl TransportInputEndpoint for NatsInputEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        schema: Relation,
        resume_info: Option<JsonValue>,
    ) -> AnyResult<Box<dyn InputReader>> {
        let reader = NatsReader::new(
            self.clone(),
            resume_info,
            consumer,
            parser,
            &schema.name.name(),
        )
        .map_err(|e| AnyError::new(ConnectorDiagnostic::from_anyhow(e, &self.redactor)))?;
        Ok(Box::new(reader))
    }
}

struct NatsReader {
    redactor: Arc<SecretRedactor>,
    command_sender: UnboundedSender<InputReaderCommand>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl NatsReader {
    fn new(
        endpoint: NatsInputEndpoint,
        resume_info: Option<JsonValue>,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        table_name: &str,
    ) -> AnyResult<Self> {
        let resume_info = Metadata::from_resume_info(resume_info)?;
        info!("Resume info: {:?}", resume_info);

        let metrics = Arc::new(NatsInputMetrics::default());
        consumer.set_custom_metrics(Arc::clone(&metrics) as Arc<dyn ConnectorMetrics>);

        let config = &endpoint.config;
        let redactor = endpoint.redactor.clone();
        let span = info_span!(
            "nats_input",
            table = %redactor.redact(table_name),
            server_url = %display_server_url(&config.connection_config.server_url, &redactor),
            stream_name = %redactor.redact(&config.stream_name),
            // Note: this is consumer_name from config, not the created name with unique suffix.
            consumer_name = %redactor.redact(config.consumer_config.name.as_deref().unwrap_or("")),
            consumer_description = %redactor.redact(config.consumer_config.description.as_deref().unwrap_or("")),
            pipeline = %redactor.redact(config.consumer_config.metadata.get("pipeline").map(|s| s.as_str()).unwrap_or("")),
            filter_subjects = ?config.consumer_config.filter_subjects.iter().map(|subject| redactor.redact(subject)).collect::<Vec<_>>(),
        );
        let (command_sender, command_receiver) = unbounded_channel();
        let consumer_name_prefix = consumer_name_prefix(&config.consumer_config, table_name);

        let consumer_clone = consumer.clone();
        let worker = TOKIO.spawn(async move {
            Self::worker_task(
                &endpoint,
                resume_info,
                consumer_clone,
                parser,
                command_receiver,
                consumer_name_prefix,
                metrics,
            )
            .instrument(span)
            .await
            .unwrap_or_else(|e| {
                consumer.report_diagnostic(
                    true,
                    ConnectorDiagnostic::from_anyhow(e, &endpoint.redactor),
                    Some("nats-input"),
                )
            });
        });

        Ok(Self {
            command_sender,
            worker: Mutex::new(Some(worker)),
            redactor,
        })
    }

    async fn connect_nats(
        connection_config: &cfg::ConnectOptions,
    ) -> Result<async_nats::Client, AnyError> {
        let connect_options = translate_connect_options(connection_config).await?;

        let client = connect_options
            .connect(&connection_config.server_url)
            .await
            .with_context(|| {
                format!(
                    "Failed to connect to NATS server at {}",
                    connection_config.server_url
                )
            })?;

        Ok(client)
    }

    /// Verifies that the specified stream exists on the JetStream server.
    ///
    /// This provides early validation during initialization.
    /// If the stream doesn't exist, we fail fast with a clear error
    /// instead of timing out later during consumer creation.
    async fn verify_stream_exists(
        jetstream: &jetstream::Context,
        stream_name: &str,
    ) -> Result<(), AnyError> {
        let _ = fetch_stream_state(jetstream, stream_name).await?;
        Ok(())
    }

    async fn verify_server_and_stream_health(
        connection_config: &cfg::ConnectOptions,
        stream_name: &str,
    ) -> Result<(), AnyError> {
        Self::initialize_jetstream(connection_config, stream_name)
            .await
            .context("health check failed")?;
        Ok(())
    }

    async fn initialize_jetstream(
        connection_config: &cfg::ConnectOptions,
        stream_name: &str,
    ) -> AnyResult<jetstream::Context> {
        let init_deadline = Duration::from(connection_config.connection_timeout())
            .saturating_add(connection_config.request_timeout().into());
        tokio::time::timeout(init_deadline, async {
            let client = Self::connect_nats(connection_config).await?;
            let js = jetstream::new(client);
            Self::verify_stream_exists(&js, stream_name).await?;
            Ok::<_, AnyError>(js)
        })
        .await
        .map_err(|_| anyhow!("NATS initialization timed out after {init_deadline:?}"))?
    }

    async fn try_start_stream_reader(
        nats_consumer_config: &NatsConsumerConfig,
        stream_ctx: &StreamContext,
        state: &ReaderState,
        io: MessagePipeline,
        reader_error_sender: UnboundedSender<ConnectorError>,
    ) -> Result<Canceller, ConnectorError> {
        let jetstream =
            Self::initialize_jetstream(&stream_ctx.connection_config, &stream_ctx.stream_name)
                .await
                .with_context(|| {
                    format!(
                        "NATS initialization failed for stream '{}' at server '{}' \
                    (connection_timeout={}, request_timeout={})",
                        stream_ctx.stream_name,
                        stream_ctx.connection_config.server_url,
                        stream_ctx.connection_config.connection_timeout(),
                        stream_ctx.connection_config.request_timeout(),
                    )
                })
                .map_err(ConnectorError::Retryable)?;

        validate_resume_position(
            &jetstream,
            &stream_ctx.stream_name,
            state.next_sequence.load(Ordering::Acquire),
        )
        .await?;

        let nats_consumer = create_nats_consumer(
            &jetstream,
            nats_consumer_config,
            stream_ctx,
            state.next_sequence.load(Ordering::Acquire),
        )
        .await
        .map_err(ConnectorError::Retryable)?;

        let consumer_name = nats_consumer.cached_info().name.clone();
        match spawn_nats_reader(
            jetstream.clone(),
            nats_consumer,
            state.clone(),
            stream_ctx.clone(),
            io,
            reader_error_sender,
        )
        .await
        {
            Ok(canceller) => Ok(canceller),
            Err(error) => {
                // The consumer exists on the server but nothing will ever read
                // from it; remove it now rather than leaving it to expire.
                delete_nats_consumer(&jetstream, stream_ctx, &consumer_name).await;
                Err(ConnectorError::Retryable(error))
            }
        }
    }

    async fn worker_task(
        endpoint: &NatsInputEndpoint,
        resume_info: Metadata,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        command_receiver: UnboundedReceiver<InputReaderCommand>,
        consumer_name_prefix: String,
        metrics: Arc<NatsInputMetrics>,
    ) -> Result<(), AnyError> {
        let config = &endpoint.config;
        let report_error = |fatal, error| {
            consumer.report_diagnostic(
                fatal,
                ConnectorDiagnostic::from_anyhow(error, &endpoint.redactor),
                Some("nats-input"),
            )
        };
        let mut retry_health = RetryHealth::new(&*consumer, &metrics, &endpoint.redactor);
        let mut state = ReaderLifecycleState::Paused;
        let mut canceller: Option<Canceller> = None;
        // Deletes detached by `cancel_and_join` (e.g. on `Pause`): the worker
        // must join these before it exits, or a consumer delete already
        // queued at the server can still be in flight after the process
        // that owns it is gone.
        let mut pending_deletes: Vec<JoinHandle<()>> = Vec::new();
        let mut next_retry_at: Option<tokio::time::Instant> = None;
        let mut retry_count: u32 = 0;
        let (mut reader_error_sender, mut reader_error_receiver) =
            unbounded_channel::<ConnectorError>();
        let queue = Arc::new(InputQueue::<u64>::new(consumer.clone()));
        let next_sequence = Arc::new(AtomicU64::new(resume_info.sequence_numbers.end));
        let nats_consumer_config = translate_consumer_options(&config.consumer_config);
        let inactivity_timeout = config.inactivity_timeout().into();
        let retry_policy = RetryPolicy::new(
            config.retry_interval().into(),
            config.retry_max_interval().into(),
            config.retry_max_attempts,
        );
        let stream_ctx = StreamContext {
            connection_config: config.connection_config.clone(),
            stream_name: config.stream_name.clone(),
            inactivity_timeout,
            consumer_name_prefix,
            metrics: metrics.clone(),
            redactor: endpoint.redactor.clone(),
            cleanup_timeout: endpoint.cleanup_timeout,
        };
        let live_state = ReaderState {
            next_sequence: next_sequence.clone(),
            queue: queue.clone(),
            healthy: Arc::new(AtomicBool::new(false)),
        };

        let mut command_receiver = InputCommandReceiver::<Metadata, ()>::new(command_receiver);

        // Handle replay commands
        while let Some((metadata, ())) = command_receiver.recv_replay().await? {
            info!("Attempt to replay: {:?}", metadata);
            if metadata.sequence_numbers.is_empty() {
                consumer.replayed(BufferSize::default(), Xxh3Default::new().finish());
                continue;
            }

            let first_message_sequence = metadata.sequence_numbers.start;
            // Since range is exclusive, last message to replay is (end - 1).
            let last_message_sequence = metadata.sequence_numbers.end - 1;
            let mut replay_failures: u32 = 0;
            let mut progress = ReplayProgress::new(first_message_sequence);

            loop {
                // Forked out here: the `async` block below would otherwise hold a reference to
                // `parser` across its awaits, which only a `Sync` parser allows.
                let replay_parser = parser.fork();
                let replay_result: Result<(), ConnectorError> = async {
                    let jetstream = Self::initialize_jetstream(&stream_ctx.connection_config, &stream_ctx.stream_name)
                        .await
                        .with_context(|| {
                            format!(
                                "NATS replay initialization failed for stream '{}' at server '{}'",
                                stream_ctx.stream_name,
                                stream_ctx.connection_config.server_url,
                            )
                        })
                        .map_err(ConnectorError::Retryable)?;

                    validate_replay_range(&jetstream, &stream_ctx.stream_name, &metadata.sequence_numbers)
                        .await?;

                    let nats_consumer = create_nats_consumer(
                        &jetstream,
                        &nats_consumer_config,
                        &stream_ctx,
                        progress.next_sequence,
                    )
                    .await
                    .map_err(ConnectorError::Retryable)?;
                    let consumer_name = nats_consumer.cached_info().name.clone();

                    let result = consume_nats_messages_until(
                        &jetstream,
                        nats_consumer,
                        last_message_sequence,
                        &stream_ctx,
                        MessagePipeline {
                            consumer: consumer.clone(),
                            parser: replay_parser,
                        },
                        &mut progress,
                    )
                    .await;

                    // A replay consumer is single-use: whether the replay
                    // succeeded or not, the next attempt creates a fresh one.
                    delete_consumer_family(&jetstream, &stream_ctx, &consumer_name).await;

                    result.map_err(|error| {
                        error.with_context(format!(
                            "While attempting to replay sequences {first_message_sequence}..{last_message_sequence}"
                        ))
                    })
                }
                .await;

                match replay_result {
                    Ok(()) => {
                        consumer.replayed(progress.buffer_size, progress.hasher.finish());
                        next_sequence.store(last_message_sequence + 1, Ordering::Release);
                        retry_health.healthy();
                        break;
                    }
                    Err(ConnectorError::Retryable(error)) => {
                        replay_failures += 1;
                        if retry_policy.exhausted(replay_failures) {
                            metrics.set_retry_state(RetryState::Stopped);
                            report_error(
                                true,
                                retry_exhausted_error(
                                    &retry_policy,
                                    replay_failures,
                                    "replay",
                                    error,
                                ),
                            );
                            return Ok(());
                        }
                        let retry_delay = retry_policy.delay(replay_failures);
                        metrics.retry_attempt(replay_failures);
                        retry_health.retrying(anyhow!(
                            "NATS replay failed (failure #{replay_failures}), retrying in {retry_delay:?}: {error:#}"
                        ));
                        // Wait out the backoff, but notice a Disconnect
                        // during it instead of only checking once up front:
                        // the wait can now reach retry_max_interval
                        // (300s by default), long enough that waiting it out
                        // unconditionally would make the connector
                        // unresponsive to a stop request for most of that
                        // time. Any other command is buffered and still
                        // waits out the full delay: an acknowledged replay
                        // step must run to completion, and honoring a
                        // control command here would abandon the step before
                        // `replayed()`, leaving replay/checkpoint state
                        // divergent. Keep reading past buffered commands, so
                        // that a Disconnect behind them is still seen.
                        let deadline = tokio::time::Instant::now() + retry_delay;
                        let mut pending_commands = Vec::new();
                        loop {
                            select! {
                                _ = tokio::time::sleep_until(deadline) => break,
                                result = command_receiver.recv() => {
                                    match result? {
                                        InputReaderCommand::Disconnect => return Ok(()),
                                        other => pending_commands.push(other),
                                    }
                                }
                            }
                        }
                        for command in pending_commands.into_iter().rev() {
                            command_receiver.put_back(command);
                        }
                    }
                    Err(ConnectorError::Fatal(error)) => {
                        metrics.set_retry_state(RetryState::Stopped);
                        report_error(true, error);
                        return Ok(());
                    }
                }
            }
        }

        // All command-loop exits must join reader and delete work, including
        // errors and a dropped command sender, not just explicit Disconnect.
        let result = loop {
            // Pause/retry cleanup runs concurrently with command handling. Do
            // not retain completed tasks for the lifetime of a long-lived input.
            pending_deletes.retain(|handle| !handle.is_finished());
            let command = match state {
                ReaderLifecycleState::Running => {
                    select! {
                        maybe_error = reader_error_receiver.recv() => {
                            match maybe_error {
                                Some(error) => {
                                    if let Some(canceller) = canceller.take() {
                                        pending_deletes.push(canceller.cancel_and_join().await);
                                    }
                                    // Drain any additional errors queued before cancellation
                                    // to prevent stale errors from affecting the next reader.
                                    while reader_error_receiver.try_recv().is_ok() {}
                                    match error.with_context("NATS reader task failed") {
                                        ConnectorError::Retryable(error) => {
                                            // A reader that started (its consumer
                                            // create succeeded) and then failed
                                            // right away is still a failure to
                                            // deliver, not a recovery: keep
                                            // counting consecutive failures across
                                            // these cycles rather than resetting to
                                            // 1, and check retry_max_attempts here
                                            // too, or a cluster that always accepts
                                            // the create but never lets a reader
                                            // succeed can retry forever regardless
                                            // of the configured limit. A
                                            // reader that passed a health check
                                            // did recover, so its failure
                                            // starts a new count.
                                            if live_state.healthy.swap(false, Ordering::AcqRel) {
                                                retry_count = 0;
                                            }
                                            retry_count += 1;
                                            if retry_policy.exhausted(retry_count) {
                                                state = ReaderLifecycleState::Stopped;
                                                next_retry_at = None;
                                                metrics.set_retry_state(RetryState::Stopped);
                                                report_error(true, retry_exhausted_error(&retry_policy, retry_count, "input", error));
                                            } else {
                                                state = ReaderLifecycleState::ErrorRetrying;
                                                let retry_delay = retry_policy.delay(retry_count);
                                                next_retry_at = Some(tokio::time::Instant::now() + retry_delay);
                                                retry_health.retrying(anyhow!("NATS input failed, will retry in {retry_delay:?}: {error:#}"));
                                            }
                                        }
                                        ConnectorError::Fatal(error) => {
                                            state = ReaderLifecycleState::Stopped;
                                            next_retry_at = None;
                                            metrics.set_retry_state(RetryState::Stopped);
                                            report_error(true, error);
                                        }
                                    }
                                }
                                None => {
                                    // Error channel closed unexpectedly (reader task
                                    // dropped the sender without sending an error,
                                    // e.g. due to a panic). Treat as retryable.
                                    if let Some(canceller) = canceller.take() {
                                        pending_deletes.push(canceller.cancel_and_join().await);
                                    }
                                    retry_count += 1;
                                    if retry_policy.exhausted(retry_count) {
                                        state = ReaderLifecycleState::Stopped;
                                        next_retry_at = None;
                                        metrics.set_retry_state(RetryState::Stopped);
                                        report_error(true, retry_exhausted_error(&retry_policy, retry_count, "input", anyhow!("NATS reader task exited unexpectedly without reporting an error")));
                                    } else {
                                        state = ReaderLifecycleState::ErrorRetrying;
                                        let retry_delay = retry_policy.delay(retry_count);
                                        next_retry_at = Some(tokio::time::Instant::now() + retry_delay);
                                        retry_health.retrying(anyhow!("NATS reader task exited unexpectedly without reporting an error, will retry in {retry_delay:?}"));
                                    }
                                }
                            }
                            continue;
                        }
                        command = command_receiver.recv() => match command {
                            Ok(command) => command,
                            Err(error) => break Err(error.into()),
                        },
                    }
                }
                ReaderLifecycleState::ErrorRetrying => {
                    select! {
                        maybe_error = reader_error_receiver.recv() => {
                            match maybe_error {
                                Some(ConnectorError::Retryable(_)) => {
                                    // A stale error from the reader that was
                                    // already cancelled; keep the current
                                    // backoff step instead of shortening it.
                                    next_retry_at = Some(tokio::time::Instant::now() + retry_policy.delay(retry_count));
                                }
                                Some(ConnectorError::Fatal(error)) => {
                                    metrics.set_retry_state(RetryState::Stopped);
                                    report_error(true, error);
                                    state = ReaderLifecycleState::Stopped;
                                    next_retry_at = None;
                                }
                                None => {
                                    // Error channel closed (all senders dropped).
                                    // We are already in ErrorRetrying so just reset
                                    // the channel and let the retry timer recreate
                                    // the reader with a fresh sender.
                                    let (new_sender, new_receiver) = unbounded_channel();
                                    reader_error_sender = new_sender;
                                    reader_error_receiver = new_receiver;
                                }
                            }
                            continue;
                        }
                        _ = tokio::time::sleep_until(next_retry_at.expect("retry deadline should be set")) => {
                            metrics.retry_attempt(retry_count);
                            match Self::try_start_stream_reader(
                                &nats_consumer_config,
                                &stream_ctx,
                                &live_state,
                                MessagePipeline {
                                    consumer: consumer.clone(),
                                    parser: parser.fork(),
                                },
                                reader_error_sender.clone(),
                            ).await {
                                Ok(new_canceller) => {
                                    info!("NATS input recovered after {retry_count} retries, resuming from {:?}", next_sequence.load(Ordering::Acquire));
                                    // Drain stale errors from the previous (failed) reader
                                    // before entering Running with a fresh reader.
                                    while reader_error_receiver.try_recv().is_ok() {}
                                    canceller = Some(new_canceller);
                                    state = ReaderLifecycleState::Running;
                                    // retry_count is deliberately not reset here: a
                                    // successful create is not yet a recovery if
                                    // the new reader immediately fails again (see
                                    // the Running-state error handling above).
                                    // Real forward progress (a non-empty Queue
                                    // flush or a passed health check) resets
                                    // it instead.
                                    next_retry_at = None;
                                    retry_health.healthy();
                                }
                                Err(ConnectorError::Retryable(error)) => {
                                    let failed_attempt = retry_count;
                                    retry_count += 1;
                                    if retry_policy.exhausted(retry_count) {
                                        state = ReaderLifecycleState::Stopped;
                                        next_retry_at = None;
                                        metrics.set_retry_state(RetryState::Stopped);
                                        report_error(
                                            true,
                                            retry_exhausted_error(&retry_policy, failed_attempt, "input", error),
                                        );
                                    } else {
                                        let retry_delay = retry_policy.delay(retry_count);
                                        retry_health.retrying(anyhow!("NATS input retry #{failed_attempt} failed, next attempt in {retry_delay:?}: {}", error.root_cause()));
                                        next_retry_at = Some(tokio::time::Instant::now() + retry_delay);
                                    }
                                }
                                Err(ConnectorError::Fatal(error)) => {
                                    metrics.set_retry_state(RetryState::Stopped);
                                    report_error(
                                        true,
                                        anyhow!("NATS input encountered a non-retryable startup error: {error:#}"),
                                    );
                                    state = ReaderLifecycleState::Stopped;
                                    next_retry_at = None;
                                }
                            }
                            continue;
                        }
                        command = command_receiver.recv() => match command {
                            Ok(command) => command,
                            Err(error) => break Err(error.into()),
                        },
                    }
                }
                ReaderLifecycleState::Paused => match command_receiver.recv().await {
                    Ok(command) => command,
                    Err(error) => break Err(error.into()),
                },
                ReaderLifecycleState::Stopped => break Ok(()),
            };

            match command {
                command @ InputReaderCommand::Replay { .. } => {
                    unreachable!("{command:?} must be at the beginning of the command stream")
                }
                InputReaderCommand::Queue { .. } => {
                    let (buffer_size, hasher, batches) = queue.flush_with_aux();
                    let sequence_number_range = match (batches.first(), batches.last()) {
                        (Some((_, first)), Some((_, last))) => *first..*last + 1,
                        _ => {
                            // If no batches were queued, create an empty range [pos, pos).
                            let pos = next_sequence.load(Ordering::Acquire);
                            pos..pos
                        }
                    };
                    if buffer_size.records > 0 {
                        debug!(
                            "Queued {:?} records ({sequence_number_range:?})",
                            buffer_size
                        );
                        // Real forward progress: messages actually reached
                        // the circuit, so whatever got the connector here
                        // worked. This is what clears the breaker's memory
                        // of consecutive failures, not merely creating a
                        // consumer (see the Running-state error handling).
                        retry_count = 0;
                    } else {
                        trace!("Queued 0 records ({sequence_number_range:?})");
                    }
                    let metadata_json = match serde_json::to_value(&Metadata {
                        sequence_numbers: sequence_number_range,
                    }) {
                        Ok(metadata) => metadata,
                        Err(error) => break Err(error.into()),
                    };
                    let timestamp = batches
                        .last()
                        .map(|(ts, _)| *ts)
                        .unwrap_or_else(Timestamp::now);
                    let hash = hasher.map(|h| h.finish()).unwrap_or(0);
                    let resume = Resume::Replay {
                        hash,
                        seek: metadata_json.clone(),
                        replay: rmpv::Value::Nil,
                    };

                    consumer.extended(
                        buffer_size,
                        Some(resume),
                        vec![Watermark::new(timestamp, Some(metadata_json))],
                    );
                }
                InputReaderCommand::Pause => {
                    if let Some(canceller) = canceller.take() {
                        pending_deletes.push(canceller.cancel_and_join().await);
                    }
                    // Drain errors sent by the reader before/during cancellation
                    // so they don't leak into the next Extend cycle.
                    while reader_error_receiver.try_recv().is_ok() {}
                    state = ReaderLifecycleState::Paused;
                    retry_count = 0;
                    next_retry_at = None;
                    retry_health.healthy();
                }
                InputReaderCommand::Extend => {
                    info!("Extend from {:?}", next_sequence.load(Ordering::Acquire));
                    if matches!(state, ReaderLifecycleState::Running) {
                        continue;
                    }
                    // Drain stale errors from a previous reader so they don't
                    // immediately trigger ErrorRetrying for the new reader.
                    while reader_error_receiver.try_recv().is_ok() {}
                    match Self::try_start_stream_reader(
                        &nats_consumer_config,
                        &stream_ctx,
                        &live_state,
                        MessagePipeline {
                            consumer: consumer.clone(),
                            parser: parser.fork(),
                        },
                        reader_error_sender.clone(),
                    )
                    .await
                    {
                        Ok(new_canceller) => {
                            state = ReaderLifecycleState::Running;
                            // Not reset here, for the same reason as the
                            // ErrorRetrying case above: a create succeeding is
                            // not yet a recovery. Pause and real forward
                            // progress are what clear the breaker's memory.
                            canceller = Some(new_canceller);
                            next_retry_at = None;
                            retry_health.healthy();
                        }
                        Err(ConnectorError::Retryable(error)) => {
                            retry_count += 1;
                            if retry_policy.exhausted(retry_count) {
                                state = ReaderLifecycleState::Stopped;
                                next_retry_at = None;
                                metrics.set_retry_state(RetryState::Stopped);
                                report_error(
                                    true,
                                    retry_exhausted_error(
                                        &retry_policy,
                                        retry_count,
                                        "input",
                                        error,
                                    ),
                                );
                            } else {
                                state = ReaderLifecycleState::ErrorRetrying;
                                let retry_delay = retry_policy.delay(retry_count);
                                next_retry_at = Some(tokio::time::Instant::now() + retry_delay);
                                retry_health.retrying(anyhow!(
                                    "NATS input failed, will retry in {retry_delay:?}: {error:#}"
                                ));
                            }
                        }
                        Err(ConnectorError::Fatal(error)) => {
                            metrics.set_retry_state(RetryState::Stopped);
                            report_error(
                                true,
                                anyhow!(
                                    "NATS input encountered a non-retryable startup error: {error:#}"
                                ),
                            );
                            state = ReaderLifecycleState::Stopped;
                            next_retry_at = None;
                        }
                    }
                }
                InputReaderCommand::Disconnect => {
                    state = ReaderLifecycleState::Stopped;
                    next_retry_at = None;
                    retry_health.healthy();
                }
            }
        };
        if let Some(canceller) = canceller.take() {
            canceller.cancel_join_and_delete().await;
        }
        // Join deletes detached by an earlier Pause/retry cycle too: the
        // worker must not exit, and so must not close the reader's command
        // channel, while one of its own deletes is still in flight.
        for pending_delete in pending_deletes {
            let _ = pending_delete.await;
        }
        result
    }
}

/// Builds the prefix for the names of the consumers a connector creates.
///
/// Uses the configured consumer name when present, otherwise the table name.
/// Every consumer gets this prefix plus a unique suffix (see
/// [`create_nats_consumer`]), so consumers are always named by us rather than
/// by the server. Server-assigned names are opaque, which makes it impossible
/// to attribute a consumer to a pipeline from the NATS side. The client
/// library names its own recreations of a consumer after it, see
/// [`list_consumer_family`].
fn consumer_name_prefix(consumer_config: &cfg::ConsumerConfig, table_name: &str) -> String {
    let base = consumer_config
        .name
        .as_deref()
        .filter(|name| !name.is_empty())
        .unwrap_or(table_name);
    sanitize_consumer_name(base)
}

/// Replaces characters that JetStream rejects in consumer names.
///
/// JetStream forbids whitespace, `.`, `*`, `>`, `/`, and `\`. Feldera table
/// names may be quoted identifiers containing any of these, so anything
/// outside `[A-Za-z0-9_-]` is mapped to `_`. An input with no usable
/// characters yields `feldera`.
fn sanitize_consumer_name(name: &str) -> String {
    let sanitized: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.trim_matches('_').is_empty() {
        "feldera".to_string()
    } else {
        sanitized
    }
}

fn retry_exhausted_error(
    retry_policy: &RetryPolicy,
    failures: u32,
    context: &str,
    last_error: AnyError,
) -> AnyError {
    anyhow!(
        "NATS {context} gave up after {failures} consecutive failed attempts (retry_max_attempts={}); last error: {:#}",
        retry_policy.max_attempts().unwrap_or(0),
        last_error,
    )
}

async fn create_nats_consumer(
    jetstream: &jetstream::Context,
    consumer_config: &NatsConsumerConfig,
    stream_ctx: &StreamContext,
    message_start_sequence: u64,
) -> AnyResult<NatsConsumer> {
    let mut consumer_config = consumer_config.clone();
    let stream_name = stream_ctx.stream_name.as_str();

    // For 0, use the deliver policy configured by the user.
    // For >0, override with ByStartSequence to resume from a checkpoint position.
    if message_start_sequence > 0 {
        consumer_config.deliver_policy = jetstream::consumer::DeliverPolicy::ByStartSequence {
            start_sequence: message_start_sequence,
        };
    }

    // Every consumer gets a unique name: the connector's prefix plus a
    // time-ordered UUID. The unique suffix avoids "consumer already exists"
    // errors on rapid restarts/replays before the previous consumer expires
    // (inactive_threshold); the prefix keeps the consumer attributable to its
    // connector from the NATS side.
    let consumer_name = format!(
        "{}_{}",
        stream_ctx.consumer_name_prefix,
        uuid::Uuid::now_v7()
    );
    consumer_config.name = Some(consumer_name.clone());

    let create_result = jetstream
        .create_consumer_strict_on_stream(consumer_config.clone(), stream_name)
        .await;
    if let Err(error) = &create_result
        && create_may_have_succeeded(&error.kind())
    {
        // On an overloaded cluster, consumer creation can take minutes and
        // still succeed long after the client gave up, leaving a consumer
        // that nobody reads but that scans the stream to compute its pending
        // count. The server may have created it, so count it as created
        // before cleaning it up, or consumers_deleted_total runs permanently
        // ahead of consumers_created_total.
        stream_ctx.metrics.consumer_created();
        delete_nats_consumer(jetstream, stream_ctx, &consumer_name).await;
        clean_up_delayed_create(jetstream, stream_ctx, &consumer_name);
    }
    let consumer = create_result.with_context(|| {
        format!(
            "Failed to create consumer '{consumer_name}' on stream '{stream_name}' \
             (start_sequence={message_start_sequence}, deliver_policy={:?}, filter_subjects={:?})",
            consumer_config.deliver_policy, consumer_config.filter_subjects,
        )
    })?;
    stream_ctx.metrics.consumer_created();
    debug!(
        "Created consumer '{}' on stream '{}' (start_sequence={message_start_sequence})",
        stream_ctx.redactor.redact(&consumer.cached_info().name),
        stream_ctx.redactor.redact(stream_name)
    );
    Ok(consumer)
}

/// Whether the server may have created the consumer despite the error.
///
/// A timeout or a failed request leaves the outcome unknown. `Other` means
/// the server accepted the create but the client could not interpret the
/// reply, so the consumer exists. The remaining kinds are server rejections.
fn create_may_have_succeeded(kind: &ConsumerCreateStrictErrorKind) -> bool {
    matches!(
        kind,
        ConsumerCreateStrictErrorKind::TimedOut
            | ConsumerCreateStrictErrorKind::Request
            | ConsumerCreateStrictErrorKind::Other
    )
}

/// Best-effort deletion of a consumer this connector created.
///
/// Ephemeral consumers expire on their own after the server's
/// `inactive_threshold`, but on a struggling cluster that cleanup lags far
/// behind, and every consumer the connector abandons adds to the load that
/// made it abandon the consumer in the first place. Deleting explicitly keeps
/// the server-side consumer count equal to the number of live readers.
///
/// Failure is logged at `warn!` and counted in
/// `input_connector_nats_consumer_delete_failures_total`, not propagated: the
/// caller is already tearing down or retrying, and the consumer will still
/// expire eventually. The metric exists so a cluster that is failing deletes
/// under load is visible without a log search.
async fn delete_nats_consumer(
    jetstream: &jetstream::Context,
    stream_ctx: &StreamContext,
    consumer_name: &str,
) {
    let stream_name = stream_ctx.stream_name.as_str();
    match tokio::time::timeout(
        stream_ctx.cleanup_timeout,
        jetstream.delete_consumer_from_stream(consumer_name, stream_name),
    )
    .await
    {
        Ok(Ok(_)) => {
            stream_ctx.metrics.consumer_deleted();
            debug!(
                "Deleted consumer '{}' on stream '{}'",
                stream_ctx.redactor.redact(consumer_name),
                stream_ctx.redactor.redact(stream_name)
            );
        }
        Ok(Err(error)) => {
            stream_ctx.metrics.consumer_delete_failed();
            warn!(
                "Failed to delete consumer '{}' on stream '{}', it will expire on its own: {}",
                stream_ctx.redactor.redact(consumer_name),
                stream_ctx.redactor.redact(stream_name),
                ConnectorDiagnostic::from_anyhow(anyhow!("{error}"), &stream_ctx.redactor)
            );
        }
        Err(_) => {
            stream_ctx.metrics.consumer_delete_failed();
            warn!(
                "Timed out after {:?} deleting consumer '{}' on stream '{}', it will expire on its own",
                stream_ctx.cleanup_timeout,
                stream_ctx.redactor.redact(consumer_name),
                stream_ctx.redactor.redact(stream_name)
            );
        }
    }
}

/// Names the consumers on the stream that descend from `consumer_name`: the
/// consumer itself and the `{consumer_name}_{n}` ones the client library
/// creates when it recreates an ordered consumer after a gap, a lost
/// heartbeat or an external deletion. The library deletes the consumer it
/// replaces, so at most one of them normally exists. The unique suffix of
/// our own names (see [`create_nats_consumer`]) keeps one connector's
/// consumers out of another's family.
async fn list_consumer_family(
    jetstream: &jetstream::Context,
    stream_name: &str,
    consumer_name: &str,
) -> AnyResult<Vec<String>> {
    use futures::TryStreamExt;
    let stream = jetstream.get_stream_no_info(stream_name).await?;
    let recreated_prefix = format!("{consumer_name}_");
    let mut names = stream.consumer_names();
    let mut family = Vec::new();
    while let Some(name) = names.try_next().await? {
        if name == consumer_name || name.starts_with(&recreated_prefix) {
            family.push(name);
        }
    }
    Ok(family)
}

/// Deletes the consumer and every recreation of it, see
/// [`list_consumer_family`]. Falls back to deleting `consumer_name` alone
/// when the listing fails.
async fn delete_consumer_family(
    jetstream: &jetstream::Context,
    stream_ctx: &StreamContext,
    consumer_name: &str,
) {
    let stream_name = stream_ctx.stream_name.as_str();
    match tokio::time::timeout(
        stream_ctx.cleanup_timeout,
        list_consumer_family(jetstream, stream_name, consumer_name),
    )
    .await
    {
        Ok(Ok(family)) => {
            if family.is_empty() {
                debug!(
                    "No consumer named '{}' or recreated from it is left on stream '{}'",
                    stream_ctx.redactor.redact(consumer_name),
                    stream_ctx.redactor.redact(stream_name)
                );
            }
            for name in family {
                delete_nats_consumer(jetstream, stream_ctx, &name).await;
            }
        }
        Ok(Err(error)) => {
            warn!(
                "Failed to list the consumers of stream '{}', deleting only '{}': {}",
                stream_ctx.redactor.redact(stream_name),
                stream_ctx.redactor.redact(consumer_name),
                ConnectorDiagnostic::from_anyhow(error, &stream_ctx.redactor)
            );
            delete_nats_consumer(jetstream, stream_ctx, consumer_name).await;
        }
        Err(_) => {
            warn!(
                "Timed out after {:?} listing the consumers of stream '{}', deleting only '{}'",
                stream_ctx.cleanup_timeout,
                stream_ctx.redactor.redact(stream_name),
                stream_ctx.redactor.redact(consumer_name)
            );
            delete_nats_consumer(jetstream, stream_ctx, consumer_name).await;
        }
    }
}

/// Grace period before re-checking whether a consumer we just deleted has
/// reappeared.
const DELAYED_CREATE_RECHECK_DELAY: Duration = Duration::from_secs(2);

/// Catches a create that a JetStream meta-leader change applies after a
/// delete meant to clean it up, undoing that delete.
///
/// Deleting after a create assumes the two requests land on the server in
/// that order. They usually do, but a meta-leader change between them can
/// apply the create after the delete, leaving an orphan that nobody will
/// ever read and that scans the stream on the server's behalf. A delete
/// sent immediately after would race the same reordering, so this instead
/// waits out a grace period, then deletes the consumer and any recreation
/// of it (see [`list_consumer_family`]) that exists by then.
///
/// Spawned rather than awaited: the caller (a create path, or a pause
/// tearing down a reader) should not block on this best-effort cleanup.
fn clean_up_delayed_create(
    jetstream: &jetstream::Context,
    stream_ctx: &StreamContext,
    consumer_name: &str,
) {
    let jetstream = jetstream.clone();
    let stream_ctx = stream_ctx.clone();
    let consumer_name = consumer_name.to_string();
    tokio::spawn(async move {
        tokio::time::sleep(DELAYED_CREATE_RECHECK_DELAY).await;
        delete_consumer_family(&jetstream, &stream_ctx, &consumer_name).await;
    });
}

/// Runs a health check after an inactivity timeout fires.
///
/// Returns `Ok(())` if the server and stream are healthy (caller should
/// continue its loop), or an error describing the stall and the failed check.
///
/// If the primary probe fails but the fallback reconnect succeeds, we still
/// return `Ok(())`. This is safe because the ordered consumer will detect the
/// lost heartbeats and automatically recreate its subscription on the
/// reconnected client, so messages will resume without intervention.
async fn check_inactivity_health(
    jetstream: &jetstream::Context,
    stream_ctx: &StreamContext,
    context: &str,
) -> Result<(), AnyError> {
    // First try a cheap probe against the existing JetStream context.
    // This avoids reconnect churn on quiet-but-healthy streams.
    if let Err(primary_error) = fetch_stream_state(jetstream, &stream_ctx.stream_name).await {
        // If the in-place probe fails, run a full reconnect + stream lookup as
        // a fallback check before surfacing a fatal error.
        NatsReader::verify_server_and_stream_health(
            &stream_ctx.connection_config,
            &stream_ctx.stream_name,
        )
        .await
        .map_err(|fallback_error| {
            anyhow!(
                "NATS {context} stalled for {:?}. Health check failed: {}; reconnect failed: {}",
                stream_ctx.inactivity_timeout,
                primary_error.root_cause(),
                fallback_error.root_cause(),
            )
        })?;
    }

    Ok(())
}

/// Reports the retries of the input connector, through its health and the
/// `retry_state` metric.
///
/// A problem that the connector retries loses no data, so it is not an error:
/// the connector is unhealthy until it recovers.
struct RetryHealth<'a> {
    consumer: &'a dyn InputConsumer,
    metrics: &'a NatsInputMetrics,
    redactor: &'a SecretRedactor,
    /// Whether the last health report was unhealthy.
    unhealthy: bool,
}

impl<'a> RetryHealth<'a> {
    fn new(
        consumer: &'a dyn InputConsumer,
        metrics: &'a NatsInputMetrics,
        redactor: &'a SecretRedactor,
    ) -> Self {
        Self {
            consumer,
            metrics,
            redactor,
            unhealthy: false,
        }
    }

    /// The connector retries after `problem`.
    fn retrying(&mut self, problem: AnyError) {
        self.metrics.set_retry_state(RetryState::Retrying);
        self.unhealthy = true;
        self.consumer
            .update_connector_health(ConnectorHealth::unhealthy(
                &self.redactor.redact(&format!("{problem:#}")),
            ));
    }

    /// The connector reads normally again.
    fn healthy(&mut self) {
        self.metrics.set_retry_state(RetryState::Healthy);
        if std::mem::take(&mut self.unhealthy) {
            self.consumer
                .update_connector_health(ConnectorHealth::healthy());
        }
    }
}

/// What a replay has sent to the circuit so far.
///
/// The replay keeps this across its retries, so that a retry continues after
/// the last message that it sent, and does not send messages twice.
struct ReplayProgress {
    /// The sequence number of the next message to replay.
    next_sequence: u64,
    hasher: Xxh3Default,
    buffer_size: BufferSize,
}

impl ReplayProgress {
    fn new(first_sequence: u64) -> Self {
        Self {
            next_sequence: first_sequence,
            hasher: Xxh3Default::new(),
            buffer_size: BufferSize::default(),
        }
    }
}

/// Replays messages from `nats_consumer` through `last_message_sequence`, and
/// adds each one to `progress`.
async fn consume_nats_messages_until(
    jetstream: &jetstream::Context,
    nats_consumer: NatsConsumer,
    last_message_sequence: u64,
    stream_ctx: &StreamContext,
    io: MessagePipeline,
    progress: &mut ReplayProgress,
) -> Result<(), ConnectorError> {
    let MessagePipeline {
        consumer,
        mut parser,
    } = io;
    let mut nats_messages = nats_consumer
        .messages()
        .await
        .map_err(|error| ConnectorError::Retryable(error.into()))?;

    loop {
        let next_result =
            tokio::time::timeout(stream_ctx.inactivity_timeout, nats_messages.next()).await;
        match next_result {
            // Outer timeout fired while waiting for the next stream item.
            Err(_timeout_elapsed) => {
                check_inactivity_health(jetstream, stream_ctx, "replay")
                    .await
                    .map_err(ConnectorError::Retryable)?;
                continue;
            }
            Ok(None) => {
                return Err(ConnectorError::Retryable(anyhow!(
                    "Unexpected end of NATS stream"
                )));
            }
            Ok(Some(Err(error))) => {
                return Err(ConnectorError::Retryable(anyhow!("NATS error: {error}")));
            }
            Ok(Some(Ok(message))) => {
                let info = match message.info() {
                    Ok(info) => info,
                    Err(error) => {
                        consumer.report_diagnostic(
                            false,
                            ConnectorDiagnostic::from_anyhow(
                                anyhow!("Failed to get NATS message info: {error}"),
                                &stream_ctx.redactor,
                            ),
                            Some("nats-input"),
                        );
                        continue;
                    }
                };
                let data = &message.payload;
                let (buffer, errors) = parser.parse(data, None);
                consumer.parse_errors(errors);
                if let Some(mut buffer) = buffer {
                    buffer.hash(&mut progress.hasher);
                    // The caller reports the error as fatal.
                    buffer.flush().map_err(|e| {
                        ConnectorError::Fatal(e.context(format!(
                            "NATS replay failed to flush message {}",
                            info.stream_sequence
                        )))
                    })?;
                }
                let amt = BufferSize {
                    records: 1,
                    bytes: data.len(),
                };
                consumer.buffered(amt);
                progress.buffer_size += amt;
                progress.next_sequence = info.stream_sequence + 1;
                debug!("Replay got message #{}", info.stream_sequence);

                match info.stream_sequence.cmp(&last_message_sequence) {
                    cmp::Ordering::Less => (),     // Still more messages to consume
                    cmp::Ordering::Equal => break, // This was the final message we wanted
                    cmp::Ordering::Greater => {
                        return Err(ConnectorError::Fatal(anyhow!(
                            "Received unexpected message with offset {}; maybe the requested messages have been deleted?",
                            info.stream_sequence
                        )));
                    }
                }
            }
        }
    }

    Ok(())
}

/// Spawns a background task that continuously reads from an ordered consumer
/// and queues parsed messages.
///
/// Messages are tagged with their stream sequence number for checkpoint tracking.
/// The ordered consumer ensures no gaps occur; if one is detected, it automatically
/// recreates itself and resumes from the last known position.
async fn spawn_nats_reader(
    jetstream: jetstream::Context,
    nats_consumer: NatsConsumer,
    state: ReaderState,
    stream_ctx: StreamContext,
    io: MessagePipeline,
    reader_error_sender: UnboundedSender<ConnectorError>,
) -> AnyResult<Canceller> {
    let MessagePipeline {
        consumer,
        mut parser,
    } = io;
    let consumer_name = nats_consumer.cached_info().name.clone();
    let teardown_ctx = stream_ctx.clone();
    let teardown_jetstream = jetstream.clone();
    let mut nats_messages = nats_consumer.messages().await?;

    let cancel_token = CancellationToken::new();
    let join_handle = tokio::spawn({
        let cancel_token_copy = cancel_token.clone();
        async move {
            loop {
                select! {
                    _ = cancel_token_copy.cancelled() => {
                        break;
                    }
                    result = tokio::time::timeout(stream_ctx.inactivity_timeout, nats_messages.next()) => {
                        match result {
                            // Outer timeout fired while waiting for the next stream item.
                            Err(_timeout_elapsed) => {
                                if let Err(error) = check_inactivity_health(
                                    &jetstream,
                                    &stream_ctx,
                                    "input",
                                ).await {
                                    let _ = reader_error_sender.send(ConnectorError::Retryable(error));
                                    return;
                                }
                                state.healthy.store(true, Ordering::Release);
                            }
                            Ok(None) => {
                                let _ = reader_error_sender.send(ConnectorError::Retryable(anyhow!("Unexpected end of NATS stream")));
                                return;
                            }
                            Ok(Some(Err(error))) => {
                                let _ = reader_error_sender.send(ConnectorError::Retryable(anyhow!("NATS message stream error: {error}")));
                                return;
                            }
                            Ok(Some(Ok(message))) => {
                                let info = match message.info() {
                                    Ok(info) => info,
                                    Err(error) => {
                                        consumer.report_diagnostic(false, ConnectorDiagnostic::from_anyhow(anyhow!("Failed to get NATS message info: {error}"), &stream_ctx.redactor), Some("nats-input"));
                                        continue;
                                    }
                                };
                                // The ordered consumer can recreate itself
                                // with DeliverPolicy::All on a detected gap
                                // or lost heartbeat if it has not yet
                                // delivered a message (e.g. its consumer was
                                // deleted externally before anything arrived
                                // at a checkpointed, already-positioned
                                // start). That rescans the whole stream from
                                // the beginning, redelivering messages we
                                // have already processed. Skip anything at or
                                // behind our own tracked position instead of
                                // re-ingesting it.
                                if info.stream_sequence < state.next_sequence.load(Ordering::Acquire) {
                                    trace!("Skipping already-processed message #{} (redelivered)", info.stream_sequence);
                                    continue;
                                }
                                trace!("Got message #{}", info.stream_sequence);
                                // Store the checkpoint position (the next sequence).
                                state.next_sequence.store(info.stream_sequence + 1, Ordering::Release);
                                let data = &message.payload;
                                state.queue.push_with_aux(parser.parse(data, None), Timestamp::now(), info.stream_sequence);
                            }
                        }
                    }
                }
            }
        }
    });

    Ok(Canceller {
        cancel_token,
        join_handle,
        jetstream: teardown_jetstream,
        stream_ctx: teardown_ctx,
        consumer_name,
    })
}

struct StreamState {
    messages: u64,
    first_sequence: u64,
    last_sequence: u64,
}

async fn fetch_stream_state(
    jetstream: &jetstream::Context,
    stream_name: &str,
) -> AnyResult<StreamState> {
    let stream = jetstream
        .get_stream(stream_name)
        .await
        .with_context(|| format!("Failed to get stream '{stream_name}'"))?;
    let stream_info = stream.cached_info();

    Ok(StreamState {
        messages: stream_info.state.messages,
        first_sequence: stream_info.state.first_sequence,
        last_sequence: stream_info.state.last_sequence,
    })
}

async fn validate_replay_range(
    jetstream: &jetstream::Context,
    stream_name: &str,
    requested_range: &std::ops::Range<u64>,
) -> Result<(), ConnectorError> {
    validate_sequence_bounds(
        jetstream,
        stream_name,
        SequenceValidationMode::Replay {
            requested_range: requested_range.clone(),
        },
    )
    .await
}

async fn validate_resume_position(
    jetstream: &jetstream::Context,
    stream_name: &str,
    resume_cursor: u64,
) -> Result<(), ConnectorError> {
    validate_sequence_bounds(
        jetstream,
        stream_name,
        SequenceValidationMode::Resume { resume_cursor },
    )
    .await
}

enum SequenceValidationMode {
    Replay {
        requested_range: std::ops::Range<u64>,
    },
    Resume {
        resume_cursor: u64,
    },
}

async fn validate_sequence_bounds(
    jetstream: &jetstream::Context,
    stream_name: &str,
    mode: SequenceValidationMode,
) -> Result<(), ConnectorError> {
    match &mode {
        SequenceValidationMode::Replay { requested_range } if requested_range.is_empty() => {
            return Ok(());
        }
        SequenceValidationMode::Resume { resume_cursor: 0 } => {
            // Fresh starts use `0` and should always be allowed.
            return Ok(());
        }
        _ => {}
    }

    // Fetching stream state is an I/O operation that can fail transiently
    // (e.g., timeout, temporary network issues). These should be retryable.
    let stream_state = fetch_stream_state(jetstream, stream_name)
        .await
        .map_err(ConnectorError::Retryable)?;
    let available_first = stream_state.first_sequence;
    let available_last = stream_state.last_sequence;

    // Logical validation errors (data out of bounds, stream empty) are fatal
    // because retrying won't change the outcome.
    match mode {
        SequenceValidationMode::Replay { requested_range } => {
            if stream_state.messages == 0 {
                return Err(ConnectorError::Fatal(anyhow!(
                    "Replay requested sequences {:?} from stream '{stream_name}', but the stream is empty",
                    requested_range
                )));
            }

            let requested_first = requested_range.start;
            let requested_last = requested_range.end - 1;

            if requested_first < available_first || requested_first > available_last {
                return Err(ConnectorError::Fatal(anyhow!(
                    "Replay start sequence {requested_first} is outside available stream range [{available_first}, {available_last}] for stream '{stream_name}'"
                )));
            }

            if requested_last > available_last {
                return Err(ConnectorError::Fatal(anyhow!(
                    "Replay end sequence {requested_last} exceeds available stream tail {available_last} for stream '{stream_name}'"
                )));
            }
        }
        SequenceValidationMode::Resume { resume_cursor } => {
            if stream_state.messages == 0 {
                return Err(ConnectorError::Fatal(anyhow!(
                    "Resume sequence {resume_cursor} is invalid for stream '{stream_name}': stream is empty"
                )));
            }

            let valid_upper = available_last.saturating_add(1);

            if resume_cursor < available_first {
                return Err(ConnectorError::Fatal(anyhow!(
                    "Resume sequence {resume_cursor} is before earliest available sequence {available_first} for stream '{stream_name}'"
                )));
            }

            if resume_cursor > valid_upper {
                return Err(ConnectorError::Fatal(anyhow!(
                    "Resume sequence {resume_cursor} is after valid upper bound {valid_upper} for stream '{stream_name}'"
                )));
            }
        }
    }

    Ok(())
}

/// Used to instruct a reader task to shut down, wait for it to end, and
/// remove the JetStream consumer it was reading from.
struct Canceller {
    cancel_token: CancellationToken,
    join_handle: JoinHandle<()>,
    jetstream: jetstream::Context,
    stream_ctx: StreamContext,
    consumer_name: String,
}

impl Canceller {
    /// Cancels the reader task and waits for it to stop. Bounded by actual
    /// task shutdown, not by anything server-side: the consumer delete runs
    /// in the background (see below) so a slow server cannot stall whoever
    /// is awaiting this, such as the worker's command loop after a `Pause`.
    ///
    /// The caller must hold onto the returned handle and join it before the
    /// worker task exits: the delete it spawned still has to reach the
    /// server, and nothing else is tracking it once it is detached here.
    async fn cancel_and_join(self) -> JoinHandle<()> {
        tokio::spawn(self.cancel_and_join_reader().await)
    }

    /// Like [Self::cancel_and_join], but also waits for the consumer delete,
    /// which is bounded by `cleanup_timeout`. Used when the worker
    /// exits, so that no consumer stays on the server after a disconnect.
    async fn cancel_join_and_delete(self) {
        self.cancel_and_join_reader().await.await;
    }

    /// Cancels the reader task, waits for it to stop, and returns the cleanup
    /// of its consumer.
    async fn cancel_and_join_reader(self) -> impl Future<Output = ()> + Send + 'static {
        self.cancel_token.cancel();
        let _ = self.join_handle.await;
        // The reader task is gone, but the client library may have already
        // sent its own recreate of this consumer (on a detected gap or lost
        // heartbeat) before cancellation reached it. That recreate can still
        // land after the cleanup below has looked for it, the same
        // reordering `clean_up_delayed_create` exists for, so check for it
        // too.
        let Canceller {
            jetstream,
            stream_ctx,
            consumer_name,
            ..
        } = self;
        async move {
            delete_consumer_family(&jetstream, &stream_ctx, &consumer_name).await;
            clean_up_delayed_create(&jetstream, &stream_ctx, &consumer_name);
        }
    }
}

impl InputReader for NatsReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        let _ = self.command_sender.send(command);
    }

    fn is_closed(&self) -> bool {
        self.command_sender.is_closed()
    }

    fn take_completion(&self) -> Option<futures::future::BoxFuture<'static, ()>> {
        let worker = self.worker.lock().unwrap().take()?;
        let redactor = self.redactor.clone();
        Some(Box::pin(async move {
            if let Err(error) = worker.await {
                warn!(
                    "NATS input worker failed during shutdown: {}",
                    ConnectorDiagnostic::from_anyhow(anyhow!("{error}"), &redactor)
                );
            }
        }))
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod naming_tests {
    use super::{consumer_name_prefix, sanitize_consumer_name};
    use feldera_types::transport::nats as cfg;
    use proptest::prelude::*;

    fn consumer_config(name: Option<&str>) -> cfg::ConsumerConfig {
        serde_json::from_value(serde_json::json!({
            "name": name,
            "deliver_policy": "All",
        }))
        .unwrap()
    }

    #[test]
    fn sanitize_keeps_valid_names_unchanged() {
        assert_eq!(sanitize_consumer_name("orders"), "orders");
        assert_eq!(sanitize_consumer_name("Orders_v1-a"), "Orders_v1-a");
    }

    #[test]
    fn sanitize_replaces_characters_jetstream_rejects() {
        assert_eq!(sanitize_consumer_name("a.b*c>d/e\\f g"), "a_b_c_d_e_f_g");
        assert_eq!(sanitize_consumer_name("\"Quoted Table\""), "_Quoted_Table_");
        assert_eq!(sanitize_consumer_name("tåble"), "t_ble");
    }

    #[test]
    fn sanitize_falls_back_when_nothing_usable_remains() {
        assert_eq!(sanitize_consumer_name(""), "feldera");
        assert_eq!(sanitize_consumer_name("..."), "feldera");
        assert_eq!(sanitize_consumer_name("___"), "feldera");
    }

    #[test]
    fn prefix_prefers_configured_name_over_table_name() {
        assert_eq!(
            consumer_name_prefix(&consumer_config(Some("my.consumer")), "orders"),
            "my_consumer"
        );
    }

    #[test]
    fn prefix_uses_table_name_when_name_is_absent_or_empty() {
        assert_eq!(
            consumer_name_prefix(&consumer_config(None), "orders"),
            "orders"
        );
        assert_eq!(
            consumer_name_prefix(&consumer_config(Some("")), "orders"),
            "orders"
        );
        assert_eq!(consumer_name_prefix(&consumer_config(None), ""), "feldera");
    }

    proptest! {
        /// Whatever the input, the result is a non-empty name made only of
        /// characters JetStream accepts, and valid names pass through as-is.
        #[test]
        fn sanitized_names_are_always_valid(name in any::<String>()) {
            let sanitized = sanitize_consumer_name(&name);
            prop_assert!(!sanitized.is_empty());
            prop_assert!(sanitized
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'));
            prop_assert_eq!(sanitize_consumer_name(&sanitized), sanitized.clone());
        }

        #[test]
        fn valid_names_are_unchanged(name in "[A-Za-z0-9-][A-Za-z0-9_-]{0,31}") {
            prop_assert_eq!(sanitize_consumer_name(&name), name);
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod create_error_tests {
    use super::create_may_have_succeeded;
    use async_nats::jetstream::stream::ConsumerCreateStrictErrorKind as Kind;

    #[test]
    fn unanswered_or_misread_creates_may_have_succeeded() {
        assert!(create_may_have_succeeded(&Kind::TimedOut));
        assert!(create_may_have_succeeded(&Kind::Request));
        assert!(create_may_have_succeeded(&Kind::Other));
    }

    #[test]
    fn server_rejections_did_not_create_a_consumer() {
        assert!(!create_may_have_succeeded(&Kind::AlreadyExists));
        assert!(!create_may_have_succeeded(&Kind::InvalidName));
        assert!(!create_may_have_succeeded(&Kind::InvalidConsumerType));
    }
}
