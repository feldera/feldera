use super::{HealthTracker, open_s2_stream, report_retry};
use crate::{
    InputConsumer, InputEndpoint, InputReader, Parser, TransportInputEndpoint,
    format::InputBuffer,
    transport::{InputQueue, InputReaderCommand},
};
use anyhow::{Context, Error as AnyError, Result as AnyResult, anyhow};
use chrono::Utc;
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::format::BufferSize;
use feldera_adapterlib::transport::{
    InputCommandReceiver, InputCommandReceiverError, Resume, Watermark, parse_resume_info,
};
use feldera_storage::tokio::TOKIO;
use feldera_types::{
    config::FtModel,
    program_schema::Relation,
    secret_redaction::SecretRedactor,
    transport::s2::{S2InputConfig, S2StartFrom},
};
use s2_sdk::{
    S2Stream,
    error::ReadError,
    session::{ReadEvent, ReadSession},
    types::{ReadInput, ReadRetryPolicy, ReadStart, RetryConfig, SequencedRecord},
};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::future::Future;
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::{
    select,
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};
use tracing::{Instrument, debug, error, info_span, trace};
use xxhash_rust::xxh3::Xxh3Default;

/// Checkpoint metadata persisted by `s2_input`.
///
/// `seq_num_range` is the half-open `[start, end)` range of sequence numbers in
/// the step (`pos..pos` when empty); `end` is the resume position.
/// `position_resolved` distinguishes an anchored sequence number (including 0)
/// from an unanchored start that must still apply `config.start_from`; it
/// defaults to `false` for older checkpoints that predate the field.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct S2CheckpointMetadata {
    pub(crate) seq_num_range: std::ops::Range<u64>,
    #[serde(default)]
    pub(crate) position_resolved: bool,
}

impl S2CheckpointMetadata {
    pub(crate) fn from_resume_info(resume_info: Option<JsonValue>) -> Result<Self, AnyError> {
        Ok(resume_info
            .as_ref()
            .map(parse_resume_info)
            .transpose()?
            .unwrap_or(Self {
                seq_num_range: 0..0,
                position_resolved: false,
            }))
    }
}

#[derive(Clone)]
pub struct S2InputEndpoint {
    config: Arc<S2InputConfig>,
    redactor: Arc<SecretRedactor>,
}

impl S2InputEndpoint {
    pub fn new(config: S2InputConfig, redactor: Arc<SecretRedactor>) -> Result<Self, AnyError> {
        Ok(Self {
            config: Arc::new(config),
            redactor,
        })
    }
}

impl InputEndpoint for S2InputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        Some(FtModel::ExactlyOnce)
    }
}

impl TransportInputEndpoint for S2InputEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        schema: Relation,
        resume_info: Option<JsonValue>,
    ) -> AnyResult<Box<dyn InputReader>> {
        let reader = S2Reader::new(
            self.clone(),
            resume_info,
            consumer,
            parser,
            &schema.name.name(),
        )
        .map_err(|e| {
            if e.is::<ConnectorDiagnostic>() {
                e
            } else {
                AnyError::new(ConnectorDiagnostic::from_anyhow(e, &self.redactor))
            }
        })?;
        Ok(Box::new(reader))
    }
}

fn read_input_for_position(
    config: &S2InputConfig,
    next_seq: u64,
    position_resolved: bool,
) -> ReadInput {
    let start = if position_resolved {
        ReadStart::SeqNum(next_seq)
    } else {
        match config.start_from {
            S2StartFrom::SeqNum(n) => ReadStart::SeqNum(n),
            S2StartFrom::Timestamp(ts) => ReadStart::Timestamp(ts),
            S2StartFrom::TailOffset(n) => ReadStart::TailOffset(n),
            S2StartFrom::Beginning => ReadStart::SeqNum(0),
            S2StartFrom::Tail => ReadStart::TAIL,
        }
    };
    ReadInput::new(start).with_retry_policy(ReadRetryPolicy::Unbounded)
}

trait S2ReadSession: Send {
    fn next_event(&mut self) -> impl Future<Output = Option<Result<ReadEvent, ReadError>>> + Send;
}

impl S2ReadSession for ReadSession {
    fn next_event(&mut self) -> impl Future<Output = Option<Result<ReadEvent, ReadError>>> + Send {
        ReadSession::next_event(self)
    }
}

trait S2StreamClient: Send + Sync {
    type Session: S2ReadSession;

    fn read_session(&self, input: ReadInput) -> Result<Self::Session, ReadError>;
}

impl S2StreamClient for S2Stream {
    type Session = ReadSession;

    fn read_session(&self, input: ReadInput) -> Result<Self::Session, ReadError> {
        S2Stream::read_session(self, input)
    }
}

struct ReaderState {
    queue: InputQueue<u64>,
    next_seq: u64,
    flushed_seq: u64,
    position_resolved: bool,
}

pub(crate) struct S2Reader {
    command_sender: UnboundedSender<InputReaderCommand>,
    paused: Arc<AtomicBool>,
}

impl S2Reader {
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    fn new(
        endpoint: S2InputEndpoint,
        resume_info: Option<JsonValue>,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        table_name: &str,
    ) -> AnyResult<Self> {
        let resume_info = S2CheckpointMetadata::from_resume_info(resume_info)?;
        let config = &endpoint.config;
        let redactor = endpoint.redactor.clone();
        let span = info_span!(
            "s2_input",
            table = %table_name,
            basin = %redactor.redact(&config.basin),
            stream = %redactor.redact(&config.stream),
        );
        let (command_sender, command_receiver) = unbounded_channel();
        let health = Arc::new(HealthTracker::default());
        let paused = Arc::new(AtomicBool::new(true));

        let (client, s2_stream) = {
            let _entered = span.enter();
            debug!("Resume info: {:?}", resume_info);
            let (client, s2_stream) = open_s2_stream(
                &config.basin,
                &config.stream,
                &config.auth_token,
                config.endpoint.as_deref(),
            )
            .map_err(|e| {
                let error = e.context(format!(
                    "S2 initialization failed for stream '{}' in basin '{}'",
                    config.stream, config.basin,
                ));
                let diag = ConnectorDiagnostic::from_anyhow(error, &redactor);
                error!("{diag}");
                AnyError::new(diag)
            })?;

            let retry_consumer = consumer.clone();
            let retry_redactor = redactor.clone();
            let retry_health = health.clone();
            let s2_stream = s2_stream
                .with_retry(RetryConfig::new().with_on_retry(move |event| {
                    report_retry(event, &retry_redactor, &retry_health, |h| {
                        retry_consumer.update_connector_health(h);
                    });
                }))
                .map_err(|e| anyhow!("{e}"))?;

            (client, s2_stream)
        };

        TOKIO.spawn(
            Self::run_worker(
                endpoint,
                resume_info,
                s2_stream,
                consumer,
                parser,
                command_receiver,
                health,
                paused.clone(),
                move || client.close(),
            )
            .instrument(span),
        );

        Ok(Self {
            command_sender,
            paused,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_worker<S: S2StreamClient>(
        endpoint: S2InputEndpoint,
        resume_info: S2CheckpointMetadata,
        s2_stream: S,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        command_receiver: UnboundedReceiver<InputReaderCommand>,
        health: Arc<HealthTracker>,
        paused: Arc<AtomicBool>,
        on_stop: impl FnOnce(),
    ) {
        let mut command_receiver =
            InputCommandReceiver::<S2CheckpointMetadata, ()>::new(command_receiver);
        let result = Self::worker_loop(
            &endpoint,
            resume_info,
            &s2_stream,
            consumer.clone(),
            parser,
            &mut command_receiver,
            health.as_ref(),
            paused.as_ref(),
        )
        .await;
        on_stop();
        if let Err(err) = result {
            consumer.report_diagnostic(
                true,
                ConnectorDiagnostic::from_anyhow(err, &endpoint.redactor),
                Some("s2-input"),
            );
        }
        // `command_receiver` drops here so `is_closed()` flips strictly after
        // `on_stop` and any fatal diagnostic report.
    }

    #[allow(clippy::too_many_arguments)]
    async fn worker_loop<S: S2StreamClient>(
        endpoint: &S2InputEndpoint,
        resume_info: S2CheckpointMetadata,
        s2_stream: &S,
        consumer: Box<dyn InputConsumer>,
        mut parser: Box<dyn Parser>,
        command_receiver: &mut InputCommandReceiver<S2CheckpointMetadata, ()>,
        health: &HealthTracker,
        paused: &AtomicBool,
    ) -> Result<(), AnyError> {
        let config = &endpoint.config;
        let mut state = ReaderState {
            queue: InputQueue::<u64>::new(consumer.clone()),
            next_seq: resume_info.seq_num_range.end,
            flushed_seq: resume_info.seq_num_range.end,
            position_resolved: resume_info.position_resolved,
        };

        loop {
            let metadata = match command_receiver.recv_replay().await {
                Ok(Some((metadata, ()))) => metadata,
                Ok(None) => break,
                Err(InputCommandReceiverError::Disconnected) => return Ok(()),
                Err(err) => return Err(err.into()),
            };
            debug!("Replay: {:?}", metadata);
            match replay_checkpoint(
                s2_stream,
                consumer.as_ref(),
                parser.fork(),
                command_receiver,
                &metadata,
                health,
            )
            .await?
            {
                ReplayOutcome::Completed => {
                    state.next_seq = metadata.seq_num_range.end;
                    state.flushed_seq = metadata.seq_num_range.end;
                    // Preserve `position_resolved` so an empty unanchored checkpoint
                    // still applies `config.start_from` instead of reading from seq 0.
                    state.position_resolved = metadata.position_resolved;
                }
                ReplayOutcome::Disconnected => return Ok(()),
            }
        }

        let mut session: Option<S::Session> = None;

        loop {
            let command = match &mut session {
                None => match command_receiver.recv().await {
                    Ok(cmd) => cmd,
                    Err(_) => break,
                },
                Some(active) => {
                    select! {
                        biased;
                        cmd = command_receiver.recv() => match cmd {
                            Ok(cmd) => cmd,
                            Err(_) => break,
                        },
                        item = active.next_event() => {
                            match item {
                                Some(Ok(event)) => {
                                    health.mark_healthy(|h| consumer.update_connector_health(h));
                                    handle_live_event(
                                        event,
                                        &mut state,
                                        parser.as_mut(),
                                        consumer.as_ref(),
                                    )?;
                                }
                                Some(Err(err)) => return Err(anyhow!("S2 stream error: {err}")),
                                None => {
                                    return Err(anyhow!(
                                        "S2 read session for stream '{}' in basin '{}' ended unexpectedly; check that the stream exists and restart the pipeline",
                                        config.stream, config.basin
                                    ));
                                }
                            }
                            continue;
                        }
                    }
                }
            };

            match command {
                command @ InputReaderCommand::Replay { .. } => {
                    unreachable!("{command:?} must be at the beginning of the command stream")
                }
                InputReaderCommand::Queue { .. } => {
                    flush_queue(&mut state, consumer.as_ref())?;
                }
                InputReaderCommand::Pause => {
                    session = None;
                    paused.store(true, Ordering::Release);
                }
                InputReaderCommand::Extend => {
                    if session.is_none() {
                        let read_input = read_input_for_position(
                            config,
                            state.next_seq,
                            state.position_resolved,
                        );
                        session = Some(s2_stream.read_session(read_input).map_err(|err| {
                            anyhow!(
                                "failed to create S2 read session from {}: {err}",
                                state.next_seq
                            )
                        })?);
                        paused.store(false, Ordering::Release);
                    }
                }
                InputReaderCommand::Disconnect => break,
            }
        }

        Ok(())
    }
}

fn flush_queue(state: &mut ReaderState, consumer: &dyn InputConsumer) -> Result<(), AnyError> {
    let (buffer_size, hasher, batches) = state.queue.flush_with_aux();
    let seq_range = match (batches.first(), batches.last()) {
        (Some((_, first)), Some((_, last))) => {
            state.flushed_seq = *last + 1;
            *first..*last + 1
        }
        _ => state.flushed_seq..state.flushed_seq,
    };
    debug!("Queued {:?} records ({seq_range:?})", buffer_size);
    let metadata_json = serde_json::to_value(&S2CheckpointMetadata {
        seq_num_range: seq_range,
        position_resolved: state.position_resolved,
    })?;
    let timestamp = batches.last().map(|(ts, _)| *ts).unwrap_or_else(Utc::now);
    let resume = Resume::new_metadata_only(metadata_json.clone(), hasher.map(|h| h.finish()));
    consumer.extended(
        buffer_size,
        Some(resume),
        vec![Watermark::new(timestamp, Some(metadata_json))],
    );
    Ok(())
}

fn handle_live_event(
    event: ReadEvent,
    state: &mut ReaderState,
    parser: &mut dyn Parser,
    consumer: &dyn InputConsumer,
) -> Result<(), AnyError> {
    match event {
        ReadEvent::Record(record) => process_live_record(record, state, parser),
        ReadEvent::Heartbeat(tail) => {
            if state.position_resolved {
                if tail.seq_num != state.next_seq {
                    return Err(anyhow!(
                        "S2 live read cursor jumped from expected sequence number {} to {}",
                        state.next_seq,
                        tail.seq_num
                    ));
                }
            } else {
                state.next_seq = tail.seq_num;
                state.flushed_seq = tail.seq_num;
                state.position_resolved = true;
                // Trigger a step so checkpoints persist the anchor before new records arrive.
                consumer.request_step();
            }
            Ok(())
        }
    }
}

fn process_live_record(
    record: SequencedRecord,
    state: &mut ReaderState,
    parser: &mut dyn Parser,
) -> Result<(), AnyError> {
    trace!("Got record #{}", record.seq_num);
    if state.position_resolved && record.seq_num != state.next_seq {
        return Err(anyhow!(
            "S2 live read expected sequence number {}, but received {}",
            state.next_seq,
            record.seq_num
        ));
    }
    let next_seq = record.seq_num.checked_add(1).ok_or_else(|| {
        anyhow!("S2 record sequence number u64::MAX has no representable successor")
    })?;
    if !state.position_resolved {
        state.flushed_seq = record.seq_num;
        state.position_resolved = true;
    }
    state.next_seq = next_seq;

    // Advance the cursor for S2 command records (fence, trim) without parsing their payload.
    let parsed = if record.is_command() {
        trace!("Skipping S2 command record #{}", record.seq_num);
        (None, Vec::new())
    } else {
        parser.parse(&record.body, None)
    };
    state
        .queue
        .push_with_aux(parsed, Utc::now(), record.seq_num);
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplayOutcome {
    Completed,
    Disconnected,
}

/// Stashes non-`Disconnect` commands arriving during replay and restores them
/// to the front of `command_receiver` in original order on drop.
struct DeferredCommands<'a> {
    receiver: &'a mut InputCommandReceiver<S2CheckpointMetadata, ()>,
    deferred: Vec<InputReaderCommand>,
}

impl<'a> DeferredCommands<'a> {
    fn new(receiver: &'a mut InputCommandReceiver<S2CheckpointMetadata, ()>) -> Self {
        Self {
            receiver,
            deferred: Vec::new(),
        }
    }

    async fn run_until_disconnect<F: Future>(&mut self, fut: F) -> Option<F::Output> {
        tokio::pin!(fut);
        loop {
            select! {
                biased;
                cmd = self.receiver.recv() => match cmd {
                    Ok(InputReaderCommand::Disconnect) | Err(_) => return None,
                    Ok(other) => self.deferred.push(other),
                },
                output = &mut fut => return Some(output),
            }
        }
    }
}

impl Drop for DeferredCommands<'_> {
    fn drop(&mut self) {
        for cmd in self.deferred.drain(..).rev() {
            self.receiver.put_back(cmd);
        }
    }
}

async fn replay_checkpoint<S: S2StreamClient>(
    s2_stream: &S,
    consumer: &dyn InputConsumer,
    mut parser: Box<dyn Parser>,
    command_receiver: &mut InputCommandReceiver<S2CheckpointMetadata, ()>,
    metadata: &S2CheckpointMetadata,
    health: &HealthTracker,
) -> Result<ReplayOutcome, AnyError> {
    let mut commands = DeferredCommands::new(command_receiver);
    let mut buffer_size = BufferSize::empty();
    let mut hasher = Xxh3Default::new();
    let mut expected_seq = metadata.seq_num_range.start;
    let end = metadata.seq_num_range.end;

    if expected_seq > end {
        return Err(anyhow!(
            "S2 replay checkpoint has invalid sequence range {expected_seq}..{end}"
        ));
    }

    if expected_seq < end {
        let read_input = ReadInput::new(ReadStart::SeqNum(expected_seq))
            .with_count(end - expected_seq)
            .with_retry_policy(ReadRetryPolicy::Unbounded);
        let mut session = s2_stream
            .read_session(read_input)
            .map_err(|e| anyhow!("failed to open S2 replay session from {expected_seq}: {e}"))?;

        while expected_seq < end {
            let Some(item) = commands.run_until_disconnect(session.next_event()).await else {
                return Ok(ReplayOutcome::Disconnected);
            };
            match item {
                Some(Ok(ReadEvent::Record(record))) => {
                    health.mark_healthy(|h| consumer.update_connector_health(h));
                    if record.seq_num != expected_seq {
                        return Err(anyhow!(
                            "S2 replay expected sequence number {expected_seq}, but received {}",
                            record.seq_num
                        ));
                    }
                    if !record.is_command() {
                        let (mut buffer, errors) = parser.parse(&record.body, None);
                        consumer.parse_errors(errors);
                        let amt = buffer.len();
                        consumer.buffered(amt);
                        buffer_size += amt;
                        buffer.hash(&mut hasher);
                        buffer.flush().with_context(|| {
                            format!("S2 replay failed to flush record {expected_seq}")
                        })?;
                    }
                    expected_seq += 1;
                }
                Some(Ok(ReadEvent::Heartbeat(tail))) => {
                    health.mark_healthy(|h| consumer.update_connector_health(h));
                    if tail.seq_num != expected_seq {
                        return Err(anyhow!(
                            "S2 replay cursor jumped from expected sequence number {expected_seq} to {}; the checkpointed records may have been trimmed",
                            tail.seq_num
                        ));
                    }
                }
                Some(Err(error)) => {
                    return Err(anyhow!(
                        "S2 read error during replay from {expected_seq}: {error}"
                    ));
                }
                None => {
                    return Err(anyhow!(
                        "S2 replay ended at sequence number {expected_seq}, before expected end {end}; the checkpointed records may have been trimmed"
                    ));
                }
            }
        }
    }

    consumer.replayed(buffer_size, hasher.finish());
    Ok(ReplayOutcome::Completed)
}

impl InputReader for S2Reader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        let _ = self.command_sender.send(command);
    }

    fn is_closed(&self) -> bool {
        self.command_sender.is_closed()
    }
}

#[cfg(test)]
mod tests;
