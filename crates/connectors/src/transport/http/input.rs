use super::idempotency::{
    CheckpointedKey, Claim, Fingerprint, FlushedKeys, IdempotencyKey, IdempotencyKeys, KeyClaim,
    Outcome,
};
use crate::format::StreamSplitter;
use crate::transport::{InputEndpoint, InputQueue, InputReaderCommand};
use crate::{
    ControllerError, InputConsumer, PipelineState, TransportInputEndpoint,
    server::{MAX_REPORTED_PARSE_ERRORS, PipelineError},
    transport::InputReader,
};
use crate::{InputBuffer, ParseError, Parser};
use actix_web::error::PayloadError;
use actix_web::web::Bytes;
use anyhow::{Error as AnyError, Result as AnyResult, anyhow};
use atomic::Atomic;
use circular_queue::CircularQueue;
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::errors::controller::QuotesData;
use feldera_adapterlib::format::BufferSize;
use feldera_adapterlib::transport::{Resume, Watermark, parse_resume_info};
use feldera_adapterlib::{ConnectorMetadata, JsonMetadataError};
use feldera_storage::tokio::TOKIO;
use feldera_types::config::FtModel;
use feldera_types::program_schema::Relation;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::http::{
    HTTP_INPUT_MAX_PAUSED_WAIT, HTTP_INPUT_MAX_REFUSAL_DRAIN, HttpInputConfig,
};
use futures_util::{Stream, StreamExt};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use std::{
    hash::Hasher,
    iter::{repeat, repeat_with},
    ops::ControlFlow,
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::{
    sync::watch,
    time::{Instant, timeout, timeout_at},
};
use tracing::{debug, info_span};
use xxhash_rust::xxh3::Xxh3Default;

/// HTTP input transport.
///
/// HTTP endpoints are instantiated via the REST API, so this type doesn't
/// implement `trait InputTransport`.  It is only used to
/// collect static functions related to HTTP.
pub(crate) struct HttpInputTransport;

impl HttpInputTransport {
    /// Default data format assumed by API endpoints when not explicit
    /// "?format=" argument provided.
    // TODO: json is a better default, once we support it.
    pub(crate) fn default_format() -> String {
        String::from("csv")
    }

    pub(crate) fn default_max_buffered_records() -> u64 {
        100_000
    }

    // pub(crate) fn default_mode() -> HttpIngressMode {
    //    HttpIngressMode::Stream
    // }
}

/// Connector metadata that a client attaches to an `/ingress` request.
///
/// The connector passes the metadata to the parser with every chunk of the
/// request, so `CONNECTOR_METADATA()` returns it for every record of the
/// request.
#[derive(Clone, Debug)]
pub(crate) struct RequestMetadata {
    /// The JSON object as the client sent it.  The exactly-once journal
    /// stores it with each chunk of the request, and a replay decodes it
    /// again.
    json: Arc<str>,
    metadata: ConnectorMetadata,
}

impl RequestMetadata {
    /// Decodes the `connector_metadata` query parameter.
    pub(crate) fn parse(json: &str) -> Result<Self, String> {
        let metadata = ConnectorMetadata::from_json_object(json).map_err(|error| match error {
            JsonMetadataError::Json(e) => format!("'connector_metadata' is not valid JSON: {e}"),
            JsonMetadataError::Unrepresentable(e) => format!(
                "'connector_metadata' holds a value that connector metadata cannot represent: {e}"
            ),
            JsonMetadataError::NotAnObject => {
                "'connector_metadata' must be a JSON object".to_string()
            }
        })?;
        Ok(Self {
            json: Arc::from(json),
            metadata,
        })
    }
}

/// One queue entry: one chunk of a request without an idempotency key, or
/// all of the chunks of a request with one.
///
/// `chunks` and `connector_metadata` hold the raw input for the journal.
/// They are empty unless exactly-once fault tolerance is on.
///
/// `key` is set for every request with an idempotency key, with or without
/// fault tolerance.
#[derive(Default)]
struct QueuedEntry {
    chunks: Vec<Vec<u8>>,
    /// The `connector_metadata` of the entry's request, as the client sent it.
    connector_metadata: Option<Arc<str>>,
    /// The idempotency key of the entry's request, with its outcome.
    key: Option<(IdempotencyKey, Outcome)>,
}

/// What the journal keeps about the idempotency key of a request.  The
/// journal puts it on an extra chunk, with no data, after the chunks of the
/// request.
#[derive(Serialize, Deserialize)]
struct JournaledKey {
    key: String,
    /// When the endpoint queued the request, in milliseconds since the epoch.
    at_ms: i64,
    outcome: Outcome,
}

struct HttpInputEndpointDetails {
    consumer: Box<dyn InputConsumer>,
    parser: Box<dyn Parser>,
    queue: InputQueue<QueuedEntry>,
    /// The idempotency keys whose data reached the circuit.
    flushed: FlushedKeys,
}

/// The `resume_info` of an HTTP input endpoint, which a checkpoint records.
#[derive(Default, Serialize, Deserialize)]
struct HttpResumeInfo {
    #[serde(default)]
    idempotency_keys: Vec<CheckpointedKey>,
}

impl HttpInputEndpointDetails {
    fn exactly_once(&self) -> bool {
        self.consumer.pipeline_fault_tolerance() == Some(FtModel::ExactlyOnce)
    }

    /// Parses `chunk` into `parsed`, and adds its parse errors to `errors`.
    /// Returns the number of parse errors.
    fn parse(
        &mut self,
        chunk: &[u8],
        connector_metadata: Option<&RequestMetadata>,
        parsed: &mut Parsed,
        errors: &mut CircularQueue<ParseError>,
    ) -> usize {
        let (buffer, new_errors) = self.parser.parse(
            chunk,
            connector_metadata.map(|metadata| metadata.metadata.clone()),
        );
        parsed.buffers.extend(buffer);
        if self.exactly_once() {
            parsed.chunks.push(Vec::from(chunk));
        }
        let num_errors = new_errors.len();
        for error in &new_errors {
            errors.push(error.clone());
        }
        parsed.errors.extend(new_errors);
        num_errors
    }

    /// Queues `parsed` as one entry, so that one step flushes all of it,
    /// with the idempotency `key` of its request and the request's outcome.
    fn queue(
        &mut self,
        parsed: Parsed,
        connector_metadata: Option<&RequestMetadata>,
        key: Option<(IdempotencyKey, Outcome)>,
        timestamp: Timestamp,
    ) {
        let Parsed {
            mut buffers,
            errors,
            chunks,
        } = parsed;
        let buffer: Option<Box<dyn InputBuffer>> = if buffers.len() <= 1 {
            buffers.pop()
        } else {
            Some(Box::new(buffers))
        };
        let aux = QueuedEntry {
            chunks,
            connector_metadata: connector_metadata
                .filter(|_| self.exactly_once())
                .map(|metadata| metadata.json.clone()),
            key,
        };
        self.queue.push_with_aux((buffer, errors), timestamp, aux);
    }
}

/// Parsed chunks of a request, not queued yet.
#[derive(Default)]
struct Parsed {
    buffers: Vec<Box<dyn InputBuffer>>,
    errors: Vec<ParseError>,
    /// The chunks, for the exactly-once journal.
    chunks: Vec<Vec<u8>>,
}

/// Test hooks that hold the replay of the HTTP input endpoint with a given
/// name. The endpoint's background task calls the hook before it parses and
/// flushes the replayed input.
#[cfg(any(test, feature = "testing"))]
pub(crate) static REPLAY_GATES: std::sync::LazyLock<
    Mutex<std::collections::HashMap<String, ReplayGate>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(any(test, feature = "testing"))]
pub(crate) type ReplayGate = Box<dyn FnOnce() + Send>;

struct HttpInputEndpointInner {
    redactor: Arc<SecretRedactor>,
    name: String,
    state: Atomic<PipelineState>,
    status_notifier: watch::Sender<()>,
    details: Mutex<Option<HttpInputEndpointDetails>>,
    /// The idempotency keys of the requests to this endpoint.
    keys: Arc<Mutex<IdempotencyKeys>>,
}

impl HttpInputEndpointInner {
    fn new(
        config: HttpInputConfig,
        receiver: UnboundedReceiver<InputReaderCommand>,
        redactor: Arc<SecretRedactor>,
    ) -> Arc<Self> {
        let inner = Arc::new(Self {
            redactor,
            name: config.name,
            state: Atomic::new(PipelineState::Paused),
            status_notifier: watch::channel(()).0,
            details: Mutex::new(None),
            keys: Arc::default(),
        });

        TOKIO.spawn(HttpInputEndpointInner::background_task(
            inner.clone(),
            receiver,
        ));

        inner
    }

    async fn background_task(self: Arc<Self>, mut receiver: UnboundedReceiver<InputReaderCommand>) {
        let input_span = info_span!("http_input");
        while let Some(message) = receiver.recv().await {
            // A fatal error ends the task, which closes the endpoint, so that
            // the controller stops waiting for it.
            let flow = input_span.in_scope(|| match message {
                InputReaderCommand::Replay { data, .. } => {
                    #[cfg(any(test, feature = "testing"))]
                    {
                        // Release the lock, and this worker thread, before the
                        // gate waits, so that other endpoints can replay
                        // meanwhile.
                        let gate = REPLAY_GATES.lock().unwrap().remove(&self.name);
                        if let Some(gate) = gate {
                            tokio::task::block_in_place(gate);
                        }
                    }
                    let Data {
                        chunks,
                        connector_metadata,
                        keys,
                    } = rmpv::ext::from_value(data).unwrap();
                    let mut guard = self.details.lock().unwrap();
                    let details = guard.as_mut().unwrap();
                    let mut total = BufferSize::empty();
                    let mut hasher = Xxh3Default::new();
                    // A journal written before `connector_metadata` existed holds no
                    // entries for its chunks.
                    let mut connector_metadata = connector_metadata.into_iter().chain(repeat(None));
                    // Likewise for `keys`.
                    let mut keys = keys.into_iter().chain(repeat_with(|| None));
                    for chunk in chunks {
                        if let Some(JournaledKey {
                            key,
                            at_ms,
                            outcome,
                        }) = keys.next().flatten()
                        {
                            // The chunk that holds a key holds no data.
                            connector_metadata.next();
                            let key = IdempotencyKey::parse(key.as_bytes())
                                .expect("the journal holds a valid key");
                            let at = Timestamp::from_millisecond(at_ms).unwrap_or_default();
                            self.keys.lock().unwrap().restore(&key, outcome.clone(), at);
                            details.flushed.insert(&key, outcome, at);
                            continue;
                        }
                        // The replay parses
                        // each chunk with the metadata of its request to reproduce the
                        // records and their hash.
                        let metadata = match connector_metadata
                            .next()
                            .flatten()
                            .map(|json| RequestMetadata::parse(&json))
                            .transpose()
                        {
                            Ok(request) => request.map(|request| request.metadata),
                            // A journal that an older version wrote can hold metadata that
                            // this version refuses, such as a number with more digits than a
                            // VARIANT decimal holds.
                            // Its error text can quote a metadata value, which is data:
                            // `QuotesData` keeps it out of the log.
                            Err(error) => {
                                details.consumer.error(
                                    true,
                                    QuotesData::wrap(ConnectorDiagnostic::from_anyhow(
                                        anyhow!("Cannot replay a journaled request: {error}"),
                                        &self.redactor,
                                    )),
                                    Some("http-input"),
                                );
                                return ControlFlow::Break(());
                            }
                        };
                        let (mut buffer, errors) = details.parser.parse(&chunk, metadata);
                        let len = buffer.len();
                        details.consumer.buffered(len);
                        details.consumer.parse_errors(errors);
                        total += len;
                        buffer.hash(&mut hasher);
                        if let Err(error) = buffer.flush() {
                            details.consumer.report_diagnostic(
                                true,
                                ConnectorDiagnostic::from_anyhow(error, &self.redactor),
                                None,
                            );
                        }
                    }
                    details.consumer.replayed(total, hasher.finish());
                    ControlFlow::Continue(())
                }
                InputReaderCommand::Extend => {
                    self.set_state(PipelineState::Running);
                    ControlFlow::Continue(())
                }
                InputReaderCommand::Pause => {
                    self.set_state(PipelineState::Paused);
                    ControlFlow::Continue(())
                }
                InputReaderCommand::Queue { .. } => {
                    let mut guard = self.details.lock().unwrap();
                    let details = guard.as_mut().unwrap();
                    let (num_records, hasher, entries) = details.queue.flush_with_aux();
                    for (timestamp, entry) in &entries {
                        if let Some((key, outcome)) = &entry.key {
                            details.flushed.insert(key, outcome.clone(), *timestamp);
                        }
                    }
                    let (timestamps, entries) = entries.into_iter().unzip::<_, _, Vec<_>, Vec<_>>();
                    let data_timestamps = timestamps.clone();
                    let resume = Resume::new_data_only(
                        || rmpv::ext::to_value(Data::new(entries, &data_timestamps)).unwrap(),
                        hasher.map(|h| h.finish()),
                    );
                    details.consumer.extended(
                        num_records,
                        Some(resume),
                        timestamps
                            .into_iter()
                            .map(|t| Watermark::new(t, None))
                            .collect(),
                    );
                    ControlFlow::Continue(())
                }
                InputReaderCommand::Disconnect => {
                    self.set_state(PipelineState::Terminated);
                    ControlFlow::Continue(())
                }
            });
            if flow.is_break() {
                break;
            }
        }
    }

    fn notify(&self) {
        self.status_notifier.send_replace(());
    }

    fn set_state(&self, state: PipelineState) {
        self.state.store(state, Ordering::Release);
        self.notify();
    }
}

/// Input endpoint that streams input data via HTTP.
#[derive(Clone)]
pub(crate) struct HttpInputEndpoint {
    inner: Arc<HttpInputEndpointInner>,
    sender: UnboundedSender<InputReaderCommand>,
}

impl HttpInputEndpoint {
    /// Builds an endpoint with an empty redactor for tests.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn new(config: HttpInputConfig) -> Self {
        Self::with_redactor(config, Arc::default())
    }

    pub(crate) fn with_redactor(config: HttpInputConfig, redactor: Arc<SecretRedactor>) -> Self {
        let (sender, receiver) = unbounded_channel();
        Self {
            inner: HttpInputEndpointInner::new(config, receiver, redactor),
            sender,
        }
    }

    fn state(&self) -> PipelineState {
        self.inner.state.load(Ordering::Acquire)
    }

    pub(crate) fn name(&self) -> &str {
        &self.inner.name
    }

    fn report_error(&self, fatal: bool, error: AnyError, tag: Option<&'static str>) {
        self.inner
            .details
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .consumer
            .report_diagnostic(
                fatal,
                ConnectorDiagnostic::from_anyhow(error, &self.inner.redactor),
                tag,
            );
    }

    fn _queue_len(&self) -> usize {
        self.inner
            .details
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .queue
            .len()
    }

    /// Read the `payload` stream and push it to the pipeline.
    ///
    /// Returns on reaching the end of the `payload` stream
    /// (if any) or when the pipeline terminates.
    ///
    /// The API server gives up on a request when no data of it moves for some
    /// time, and the endpoint cannot see that. A request that the endpoint then
    /// applies has no one to report to, and the client can send it a second
    /// time. So a paused endpoint treats a request, which started at `started`,
    /// as [`PausedLimits`] says.
    ///
    /// With an idempotency `key`, the endpoint pushes the data of the key at
    /// most once, as one queue entry at the end of the body. A request with a
    /// key that another request is pushing reads its body and answers that
    /// the key is in progress. A request with a key that a request already
    /// pushed reads its body and answers with the outcome of that request.
    pub(crate) async fn complete_request<S>(
        &self,
        payload: S,
        force: bool,
        connector_metadata: Option<RequestMetadata>,
        started: Instant,
        key: Option<IdempotencyKey>,
    ) -> Result<(), PipelineError>
    where
        S: Stream<Item = Result<Bytes, PayloadError>> + Unpin,
    {
        self.complete_request_within(
            payload,
            force,
            connector_metadata,
            started,
            key,
            PausedLimits::DEFAULT,
        )
        .await
    }

    /// [`Self::complete_request`] for any limits.
    async fn complete_request_within<S>(
        &self,
        mut payload: S,
        force: bool,
        connector_metadata: Option<RequestMetadata>,
        started: Instant,
        key: Option<IdempotencyKey>,
        limits: PausedLimits,
    ) -> Result<(), PipelineError>
    where
        S: Stream<Item = Result<Bytes, PayloadError>> + Unpin,
    {
        let Some(key) = key else {
            return self
                .push_body(
                    &mut payload,
                    force,
                    connector_metadata.as_ref(),
                    started,
                    limits,
                    None,
                )
                .await;
        };
        match IdempotencyKeys::claim(&self.inner.keys, &key, std::time::Instant::now()) {
            Claim::New(claim) => {
                self.push_body(
                    &mut payload,
                    force,
                    connector_metadata.as_ref(),
                    started,
                    limits,
                    Some(claim),
                )
                .await
            }
            Claim::InProgress => {
                debug!(
                    "HTTP input endpoint '{}': a request with idempotency key '{}' is still running",
                    self.name(),
                    key.as_str()
                );
                // An HTTP client can read the answer only after it sent
                // the body.
                while let Some(Ok(_)) = payload.next().await {}
                Err(PipelineError::IdempotencyKeyInProgress {
                    key: key.as_str().to_string(),
                })
            }
            Claim::Done(outcome) => {
                self.repeat_outcome(payload, connector_metadata.as_ref(), &key, outcome)
                    .await
            }
        }
    }

    /// Answers a request whose key a request already used, with the outcome
    /// of that request. Reads the whole body first, because an HTTP client
    /// can read the answer only after it sent the body, and to check that
    /// the data is the same.
    async fn repeat_outcome<S>(
        &self,
        mut payload: S,
        connector_metadata: Option<&RequestMetadata>,
        key: &IdempotencyKey,
        outcome: Outcome,
    ) -> Result<(), PipelineError>
    where
        S: Stream<Item = Result<Bytes, PayloadError>> + Unpin,
    {
        debug!(
            "HTTP input endpoint '{}': request with idempotency key '{}' was already applied",
            self.name(),
            key.as_str()
        );
        let mut fingerprint = Fingerprint::new(connector_metadata.map(|m| &*m.json));
        while let Some(bytes) = payload.next().await {
            let bytes = bytes.map_err(|e| {
                ControllerError::input_transport_error(self.name(), false, anyhow!(e))
            })?;
            fingerprint.update(&bytes);
        }
        if outcome.fingerprint != fingerprint.finish() {
            Err(PipelineError::IdempotencyKeyMismatch {
                key: key.as_str().to_string(),
            })
        } else if outcome.errors.is_empty() {
            Ok(())
        } else {
            Err(PipelineError::parse_errors(
                outcome.num_errors,
                outcome.errors.iter(),
            ))
        }
    }

    /// Reads the `payload` stream and pushes it to the pipeline.
    ///
    /// Without a `claim`, pushes each chunk when it arrives.  With a `claim`,
    /// pushes all of the data as one entry at the end of the body, then
    /// records the outcome in `claim`.  If the request fails before that,
    /// dropping `claim` frees the key.  Such a request pushes nothing before
    /// the end of its body, so a paused endpoint can always refuse it.
    async fn push_body<S>(
        &self,
        payload: &mut S,
        force: bool,
        connector_metadata: Option<&RequestMetadata>,
        started: Instant,
        limits: PausedLimits,
        claim: Option<KeyClaim>,
    ) -> Result<(), PipelineError>
    where
        S: Stream<Item = Result<Bytes, PayloadError>> + Unpin,
    {
        debug!("HTTP input endpoint '{}': start of request", self.name());

        // The last time that the endpoint took data of the request. The API server
        // measures its idle time from about the same moment.
        let mut last_read = started;
        // True after the first push: from then on the pipeline holds part of the request.
        let mut pushed = false;
        let mut paused_tail_bytes = limits.tail_bytes;
        let mut eoi = false;
        let mut timestamp = Timestamp::now();
        let mut num_bytes = 0;
        let mut errors = CircularQueue::with_capacity(MAX_REPORTED_PARSE_ERRORS);
        let mut num_errors = 0;
        let mut status_watch = self.inner.status_notifier.subscribe();
        let mut fingerprint = claim
            .as_ref()
            .map(|_| Box::new(Fingerprint::new(connector_metadata.map(|m| &*m.json))));
        let mut pending = claim.as_ref().map(|_| Parsed::default());

        let mut splitter = StreamSplitter::new(
            self.inner
                .details
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .parser
                .splitter(),
        );
        loop {
            let paused = match self.state() {
                PipelineState::Terminated => return Err(PipelineError::Terminating),
                PipelineState::Paused => !force,
                PipelineState::Running => false,
            };
            if paused && !pushed {
                // Nothing was pushed, so the refusal is exact. The deadline wins over a
                // resume that comes too late.
                let refusal_deadline = last_read + limits.max_wait;
                let resumed = timeout_at(refusal_deadline, status_watch.changed())
                    .await
                    .is_ok();
                if !resumed || Instant::now() >= refusal_deadline {
                    // An HTTP client reads the answer only after it sent the body, so
                    // take the rest of the body off the wire.
                    let rest = async { while let Some(Ok(_)) = payload.next().await {} };
                    let _ = timeout(limits.refusal_drain, rest).await;
                    return Err(PipelineError::IngressPaused {
                        waited_seconds: limits.max_wait.as_secs(),
                    });
                }
                continue;
            }
            if paused && !eoi && paused_tail_bytes == 0 {
                let _ = status_watch.changed().await;
                continue;
            }

            // The state is checked between a read and its push, so the first push never
            // goes to an endpoint that was paused at that time.
            {
                let mut guard = self.inner.details.lock().unwrap();
                let details = guard.as_mut().unwrap();
                while let Some(chunk) = splitter.next(eoi) {
                    match &mut pending {
                        Some(pending) => {
                            num_errors +=
                                details.parse(chunk, connector_metadata, pending, &mut errors);
                        }
                        None => {
                            pushed = true;
                            let mut parsed = Parsed::default();
                            num_errors +=
                                details.parse(chunk, connector_metadata, &mut parsed, &mut errors);
                            details.queue(parsed, connector_metadata, None, timestamp);
                        }
                    }
                }
            }
            if eoi {
                break;
            }

            // Use the time when we started reading the next chunk of the payload as the
            // ingestion timestamp.
            timestamp = Timestamp::now();

            // Check pipeline status at least every second.
            match timeout(Duration::from_millis(1_000), payload.next()).await {
                Err(_elapsed) => continue,
                Ok(Some(Err(e))) => {
                    // A broken request body, for example a client that
                    // hangs up, fails this request only. The endpoint is
                    // shared by later requests to the same table, so a
                    // fatal error here would stay in `/stats` while the
                    // endpoint keeps accepting data.
                    self.report_error(false, anyhow!(e.to_string()), None);
                    Err(ControllerError::input_transport_error(
                        self.name(),
                        false,
                        anyhow!(e),
                    ))?
                }
                Ok(Some(Ok(bytes))) => {
                    last_read = Instant::now();
                    num_bytes += bytes.len();
                    if let Some(fingerprint) = &mut fingerprint {
                        fingerprint.update(&bytes);
                    }
                    if !force && self.state() == PipelineState::Paused {
                        paused_tail_bytes = paused_tail_bytes.saturating_sub(bytes.len());
                    }
                    splitter.append(&bytes);
                }
                Ok(None) => eoi = true,
            }
        }

        debug!(
            "HTTP input endpoint '{}': end of request, {num_bytes} received",
            self.name()
        );
        if let (Some(claim), Some(pending), Some(fingerprint)) = (claim, pending, fingerprint) {
            let outcome = Outcome {
                fingerprint: fingerprint.finish(),
                num_errors,
                errors: errors.asc_iter().cloned().collect(),
            };
            self.inner.details.lock().unwrap().as_mut().unwrap().queue(
                pending,
                connector_metadata,
                Some((claim.key().clone(), outcome.clone())),
                Timestamp::now(),
            );
            claim.finish(outcome);
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(PipelineError::parse_errors(num_errors, errors.asc_iter()))
        }
    }
}

/// How a paused endpoint treats a request.
#[derive(Clone, Copy)]
struct PausedLimits {
    /// A request that pushed no data is refused when the endpoint is paused
    /// and took no data of the request for this long. The time counts from
    /// the last read of the body, or from the start of the request.
    max_wait: Duration,
    /// How long the endpoint reads and discards the rest of the body of a
    /// request that it refuses.
    refusal_drain: Duration,
    /// A request that pushed data cannot be refused. It can still read this
    /// many bytes, so that a request with a short rest ends and the client
    /// gets its answer. A longer request waits for the endpoint.
    tail_bytes: usize,
}

impl PausedLimits {
    const DEFAULT: Self = Self {
        max_wait: HTTP_INPUT_MAX_PAUSED_WAIT,
        refusal_drain: HTTP_INPUT_MAX_REFUSAL_DRAIN,
        tail_bytes: 1 << 20,
    };
}

impl InputEndpoint for HttpInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        Some(FtModel::ExactlyOnce)
    }
}

impl TransportInputEndpoint for HttpInputEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        _schema: Relation,
        resume_info: Option<serde_json::Value>,
    ) -> AnyResult<Box<dyn InputReader>> {
        // A checkpoint from a version without idempotency keys holds `null`.
        let resume_info = match resume_info {
            None | Some(serde_json::Value::Null) => HttpResumeInfo::default(),
            Some(info) => parse_resume_info::<HttpResumeInfo>(&info)?,
        };
        let mut flushed = FlushedKeys::default();
        {
            let mut keys = self.inner.keys.lock().unwrap();
            for CheckpointedKey {
                key,
                ended_ms,
                outcome,
            } in resume_info.idempotency_keys
            {
                let key = IdempotencyKey::parse(key.as_bytes()).map_err(|e| anyhow!(e))?;
                let ended = Timestamp::from_millisecond(ended_ms).unwrap_or_default();
                keys.restore(&key, outcome.clone(), ended);
                flushed.insert(&key, outcome, ended);
            }
        }
        let queue = InputQueue::new(consumer.clone());
        *self.inner.details.lock().unwrap() = Some(HttpInputEndpointDetails {
            consumer,
            parser,
            queue,
            flushed,
        });
        Ok(Box::new(self.clone()))
    }
}

impl InputReader for HttpInputEndpoint {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        let _ = self.sender.send(command);
    }

    fn is_closed(&self) -> bool {
        // The background task exits after a fatal error or a panic.
        self.sender.is_closed()
    }

    /// Adds the idempotency keys whose data is in the circuit to `seek`, which
    /// is `null` for an HTTP input endpoint.
    fn checkpoint_seek(&self, seek: serde_json::Value) -> serde_json::Value {
        let keys = match self.inner.details.lock().unwrap().as_mut() {
            Some(details) => details.flushed.checkpoint(Timestamp::now()),
            None => Vec::new(),
        };
        if keys.is_empty() {
            return seek;
        }
        serde_json::to_value(HttpResumeInfo {
            idempotency_keys: keys,
        })
        .unwrap()
    }
}

#[derive(Serialize, Deserialize)]
struct Data {
    chunks: Vec<ByteBuf>,
    /// The `connector_metadata` of each chunk's request.
    /// Empty in a journal written before the parameter existed.
    #[serde(default)]
    connector_metadata: Vec<Option<String>>,
    /// For each chunk, `None` for a chunk of data, or the idempotency key of
    /// the request whose data precedes it, for a chunk with no data.  Empty
    /// in a journal written before idempotency keys existed.
    #[serde(default)]
    keys: Vec<Option<JournaledKey>>,
}

impl Data {
    /// The journal entry for `entries`, which the endpoint queued at
    /// `timestamps`.
    fn new(entries: Vec<QueuedEntry>, timestamps: &[Timestamp]) -> Self {
        let mut data = Self {
            chunks: Vec::new(),
            connector_metadata: Vec::new(),
            keys: Vec::new(),
        };
        for (entry, timestamp) in entries.into_iter().zip(timestamps) {
            for chunk in entry.chunks {
                data.chunks.push(ByteBuf::from(chunk));
                data.connector_metadata
                    .push(entry.connector_metadata.as_deref().map(str::to_string));
                data.keys.push(None);
            }
            if let Some((key, outcome)) = entry.key {
                data.chunks.push(ByteBuf::new());
                data.connector_metadata.push(None);
                data.keys.push(Some(JournaledKey {
                    key: key.as_str().to_string(),
                    at_ms: timestamp.as_millisecond(),
                    outcome,
                }));
            }
        }
        data
    }
}

#[cfg(test)]
mod test {
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::Poll;
    use std::time::Duration;

    use actix_web::error::PayloadError;
    use actix_web::web::Bytes;
    use feldera_adapterlib::ConnectorMetadata;
    use feldera_adapterlib::catalog::StagedBuffers;
    use feldera_adapterlib::format::{BufferSize, InputBuffer, ParseError, Parser, Splitter};
    use feldera_sqllib::FlatVariant;
    use feldera_types::program_schema::Relation;
    use feldera_types::transport::http::HttpInputConfig;
    use feldera_types::variant::VariantValue;
    use futures_util::{Stream, StreamExt, stream};
    use proptest::prelude::*;
    use serde_bytes::ByteBuf;
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
    use tokio::time::{Instant, sleep, timeout};

    use super::{
        CheckpointedKey, Data, HttpInputEndpoint, HttpResumeInfo, Outcome, PausedLimits,
        REPLAY_GATES, RequestMetadata,
    };
    use crate::format::{LineSplitter, SpongeSplitter};
    use crate::server::PipelineError;
    use crate::test::{MockInputConsumer, wait};
    use crate::transport::http::IdempotencyKey;
    use crate::transport::{InputReader, InputReaderCommand};
    use crate::{PipelineState, TransportInputEndpoint};

    /// Returns what the VARIANT JSON parser of `feldera-sqllib` reads from
    /// `json`, with the errors that `RequestMetadata::parse` reports: the
    /// oracle for the decoder of the connector metadata.
    fn variant_json_parser(json: &str) -> Result<VariantValue, String> {
        let value: FlatVariant = serde_json::from_str(json)
            .map_err(|e| format!("'connector_metadata' is not valid JSON: {e}"))?;
        let value = VariantValue::try_from(&value).map_err(|e| {
            format!(
                "'connector_metadata' holds a value that connector metadata cannot represent: {e}"
            )
        })?;
        match value {
            VariantValue::Object(_) => Ok(value),
            _ => Err("'connector_metadata' must be a JSON object".to_string()),
        }
    }

    /// JSON numbers in the forms that take different paths: integers that fit
    /// `i64`, `u64`, or neither, fractions, exponents, and texts with leading
    /// zeros, which are not JSON.
    fn number() -> impl Strategy<Value = String> {
        prop_oneof![
            any::<i64>().prop_map(|n| n.to_string()),
            any::<u64>().prop_map(|n| n.to_string()),
            any::<i128>().prop_map(|n| n.to_string()),
            "-?[0-9]{1,45}",
            "-?[0-9]{1,20}\\.[0-9]{1,25}",
            "-?[0-9]{1,5}(\\.[0-9]{1,5})?[eE][+-]?[0-9]{1,3}",
        ]
    }

    /// JSON objects of up to 4 fields of `value`, whose names repeat and
    /// include serde_json's private number key.
    fn object(value: impl Strategy<Value = String>) -> impl Strategy<Value = String> {
        let name = prop_oneof![
            Just("a".to_string()),
            Just("b".to_string()),
            Just("$serde_json::private::Number".to_string()),
            "\\PC{0,4}",
        ]
        .prop_map(|name| serde_json::to_string(&name).unwrap());
        prop::collection::vec((name, value), 0..4).prop_map(|fields| {
            let fields: Vec<String> = fields
                .into_iter()
                .map(|(name, value)| format!("{name}:{value}"))
                .collect();
            format!("{{{}}}", fields.join(","))
        })
    }

    /// Texts for `RequestMetadata::parse`: objects of nested values, other
    /// JSON values, and texts that are not JSON.
    fn json_text() -> impl Strategy<Value = String> {
        let leaf = prop_oneof![
            Just("null".to_string()),
            Just("true".to_string()),
            Just("false".to_string()),
            number(),
            "\\PC{0,6}".prop_map(|text| serde_json::to_string(&text).unwrap()),
        ];
        let value = leaf.prop_recursive(4, 24, 4, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..4)
                    .prop_map(|items| format!("[{}]", items.join(","))),
                object(inner),
            ]
        });
        prop_oneof![
            6 => object(value.clone()),
            1 => value.clone(),
            1 => (value, prop_oneof![Just("x"), Just("]"), Just(",")])
                .prop_map(|(json, garbage)| format!("{json}{garbage}")),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        /// `RequestMetadata::parse` reads every text as the VARIANT JSON parser
        /// of `feldera-sqllib` does, value for value and error for error.
        #[test]
        fn request_metadata_matches_the_variant_json_parser(json in json_text()) {
            let parsed = RequestMetadata::parse(&json)
                .map(|request| VariantValue::from(request.metadata));
            prop_assert_eq!(parsed, variant_json_parser(&json), "{}", json);
        }
    }

    /// Each field of the `connector_metadata` object becomes one attribute,
    /// converted the way any JSON value converts to a VARIANT.
    #[test]
    fn request_metadata_holds_one_attribute_per_field() {
        let metadata = RequestMetadata::parse(
            r#"{"kafka_topic": "events", "kafka_offset": 42, "kafka_headers": {"h": null}}"#,
        )
        .unwrap()
        .metadata;
        assert_eq!(
            metadata.get_by_name("kafka_topic"),
            Some(&VariantValue::String("events".into()))
        );
        // JSON reads a non-negative integer as unsigned, which widens to a BIGINT.
        assert_eq!(
            metadata.get_by_name("kafka_offset"),
            Some(&VariantValue::Int64(42))
        );
        assert_eq!(
            metadata.get_by_name("kafka_headers"),
            Some(&VariantValue::Object(BTreeMap::from([(
                "h".to_string(),
                VariantValue::Null
            )])))
        );
    }

    /// An endpoint whose background task died is closed, so that the
    /// controller stops waiting for it to answer a command.
    #[test]
    fn endpoint_is_closed_after_its_task_dies() {
        let endpoint = HttpInputEndpoint::new(HttpInputConfig {
            name: "closed".into(),
        });
        assert!(!endpoint.is_closed());

        // Replay data that does not decode makes the task panic.
        endpoint.request(InputReaderCommand::Replay {
            metadata: serde_json::Value::Null,
            data: rmpv::Value::Nil,
        });
        wait(|| endpoint.is_closed(), 10_000).expect("the endpoint never closed");
    }

    /// Of two fields with one name, the last one counts, as in a JSON object.
    #[test]
    fn request_metadata_keeps_the_last_of_two_fields() {
        let metadata = RequestMetadata::parse(r#"{"a": 1, "a": "two"}"#)
            .unwrap()
            .metadata;
        assert_eq!(
            metadata.get_by_name("a"),
            Some(&VariantValue::String("two".into()))
        );
    }

    /// A number with more digits than a VARIANT decimal holds is refused.
    #[test]
    fn request_metadata_refuses_a_value_it_cannot_represent() {
        let error = RequestMetadata::parse(r#"{"x": 123456789012345678901234567890123456789}"#)
            .unwrap_err();
        assert!(
            error.contains("'connector_metadata' holds a value"),
            "{error}"
        );
    }

    /// A parameter that is not a JSON object is refused, and the error names
    /// the parameter.
    #[test]
    fn request_metadata_must_be_a_json_object() {
        for invalid in ["not json", "[1, 2]", "\"text\"", "7", "null"] {
            let error = RequestMetadata::parse(invalid).unwrap_err();
            assert!(error.contains("'connector_metadata'"), "{invalid}: {error}");
        }
    }

    /// The parser of a replay that fails before it parses a chunk.
    struct UnusedParser;

    impl Parser for UnusedParser {
        fn parse(
            &mut self,
            _data: &[u8],
            _metadata: Option<ConnectorMetadata>,
        ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
            unreachable!("the replay fails before it parses a chunk")
        }

        fn stage(&self, _buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
            unreachable!("the replay fails before it stages a chunk")
        }

        fn splitter(&self) -> Box<dyn Splitter> {
            unreachable!("a replay needs no splitter")
        }

        fn fork(&self) -> Box<dyn Parser> {
            unreachable!("the endpoint parses on one thread")
        }
    }

    /// The errors that an endpoint reports, with whether each is fatal.
    type Errors = Arc<Mutex<Vec<(bool, String)>>>;

    /// Opens an HTTP input endpoint named `name` and has it replay a request
    /// whose connector metadata it refuses.  Returns the reader and the errors
    /// that the replay reports.
    fn replay_refused_metadata(name: &str) -> (Box<dyn InputReader>, Errors) {
        let consumer = MockInputConsumer::new();
        let errors = Arc::new(Mutex::new(Vec::new()));
        consumer.on_error(Some(Box::new({
            let errors = errors.clone();
            move |fatal, error| errors.lock().unwrap().push((fatal, error.to_string()))
        })));
        let endpoint = HttpInputEndpoint::new(HttpInputConfig {
            name: name.to_string(),
        });
        let reader = endpoint
            .open(
                Box::new(consumer),
                Box::new(UnusedParser),
                Relation::empty(),
                None,
            )
            .unwrap();
        let data = Data {
            chunks: vec![ByteBuf::from(b"{}".to_vec())],
            connector_metadata: vec![Some(
                r#"{"x": 123456789012345678901234567890123456789}"#.to_string(),
            )],
            keys: Vec::new(),
        };
        reader.request(InputReaderCommand::Replay {
            metadata: serde_json::Value::Null,
            data: rmpv::ext::to_value(data).unwrap(),
        });
        (reader, errors)
    }

    /// A replay gate that waits for another endpoint's replay must not keep
    /// that replay from running.
    #[test]
    fn replay_gate_does_not_block_other_endpoints() {
        let entered = Arc::new(AtomicBool::new(false));
        let other_replayed = Arc::new(AtomicBool::new(false));
        let other_errors = Arc::new(Mutex::new(None::<(Box<dyn InputReader>, Errors)>));
        REPLAY_GATES.lock().unwrap().insert(
            "gated-replay".into(),
            Box::new({
                let entered = entered.clone();
                let other_replayed = other_replayed.clone();
                let other_errors = other_errors.clone();
                move || {
                    entered.store(true, Ordering::Release);
                    let replayed = wait(
                        || {
                            other_errors
                                .lock()
                                .unwrap()
                                .as_ref()
                                .is_some_and(|(_, errors)| !errors.lock().unwrap().is_empty())
                        },
                        10_000,
                    );
                    other_replayed.store(replayed.is_ok(), Ordering::Release);
                }
            }),
        );
        let (_gated_reader, gated_errors) = replay_refused_metadata("gated-replay");
        wait(|| entered.load(Ordering::Acquire), 10_000).expect("the gate never ran");
        *other_errors.lock().unwrap() = Some(replay_refused_metadata("other-replay"));
        wait(|| !gated_errors.lock().unwrap().is_empty(), 20_000)
            .expect("the gated replay never finished");
        assert!(
            other_replayed.load(Ordering::Acquire),
            "the other endpoint could not replay while the gate waited"
        );
    }

    /// A replay of a journal that holds connector metadata this version refuses, as a journal
    /// of an older version can, fails the endpoint instead of panicking.
    #[test]
    fn replay_of_refused_metadata_fails_the_endpoint() {
        let (reader, errors) = replay_refused_metadata("replay");

        wait(|| !errors.lock().unwrap().is_empty(), 10_000).unwrap();

        // The endpoint closes, so that the controller does not wait forever
        // for the replay to finish.
        wait(|| reader.is_closed(), 10_000).expect("the endpoint never closed");

        let errors = errors.lock().unwrap();
        let (fatal, error) = &errors[0];
        assert!(*fatal, "{error}");
        assert!(
            error.starts_with(
                "Cannot replay a journaled request: 'connector_metadata' holds a value"
            ),
            "{error}"
        );
    }

    /// A parser that counts the chunks that an endpoint pushes: one for each
    /// line, or one for the whole body when `sponge` is set, as for Parquet
    /// or Avro.
    struct CountingParser {
        pushed: Arc<AtomicUsize>,
        sponge: bool,
    }

    impl Parser for CountingParser {
        fn parse(
            &mut self,
            _data: &[u8],
            _metadata: Option<ConnectorMetadata>,
        ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
            self.pushed.fetch_add(1, Ordering::AcqRel);
            (None, Vec::new())
        }

        fn stage(&self, _buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
            unreachable!("the test does not flush the queue")
        }

        fn splitter(&self) -> Box<dyn Splitter> {
            if self.sponge {
                Box::new(SpongeSplitter)
            } else {
                Box::new(LineSplitter)
            }
        }

        fn fork(&self) -> Box<dyn Parser> {
            unreachable!("the endpoint parses on one thread")
        }
    }

    /// Opens an HTTP input endpoint named `name`, which starts paused. Returns
    /// it with the number of chunks that it pushed.
    fn open_counting(name: &str) -> (HttpInputEndpoint, Arc<AtomicUsize>) {
        open_counting_with(name, false)
    }

    fn open_counting_with(name: &str, sponge: bool) -> (HttpInputEndpoint, Arc<AtomicUsize>) {
        let pushed = Arc::new(AtomicUsize::new(0));
        let endpoint = HttpInputEndpoint::new(HttpInputConfig {
            name: name.to_string(),
        });
        endpoint
            .open(
                Box::new(MockInputConsumer::new()),
                Box::new(CountingParser {
                    pushed: pushed.clone(),
                    sponge,
                }),
                Relation::empty(),
                None,
            )
            .unwrap();
        (endpoint, pushed)
    }

    fn line(text: &'static str) -> Result<Bytes, PayloadError> {
        Ok(Bytes::from_static(text.as_bytes()))
    }

    /// The limits of the tests, which run on the paused clock of Tokio.
    const LIMITS: PausedLimits = PausedLimits {
        max_wait: Duration::from_secs(20),
        refusal_drain: Duration::from_secs(5),
        tail_bytes: 4,
    };

    /// A request body that the test sends item by item. `read` counts the
    /// items that the endpoint took.
    fn body<'a>(
        mut receiver: UnboundedReceiver<Result<Bytes, PayloadError>>,
        read: &'a Cell<usize>,
    ) -> impl Stream<Item = Result<Bytes, PayloadError>> + Unpin + 'a {
        stream::poll_fn(move |cx| {
            let item = receiver.poll_recv(cx);
            if matches!(item, Poll::Ready(Some(_))) {
                read.set(read.get() + 1);
            }
            item
        })
    }

    /// Waits until `condition` holds.
    async fn until(condition: impl Fn() -> bool) {
        timeout(Duration::from_secs(600), async {
            while !condition() {
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the condition never held");
    }

    /// Waits for `request` to end. On the paused clock, a request that waits
    /// with no limit fails here at once.
    async fn ended<T>(request: impl Future<Output = T>) -> T {
        timeout(Duration::from_secs(24 * 3600), request)
            .await
            .expect("the request never ended")
    }

    /// An endpoint that stays paused refuses a request at the limit and pushes
    /// none of its data, so the client can send the request again (#8233).
    #[tokio::test(start_paused = true)]
    async fn paused_endpoint_refuses_a_request_before_its_first_push() {
        let (endpoint, pushed) = open_counting("refuses");

        let started = Instant::now();
        let result = ended(endpoint.complete_request_within(
            stream::iter([line("1\n")]),
            false,
            None,
            started,
            None,
            LIMITS,
        ))
        .await;

        assert!(
            matches!(result, Err(PipelineError::IngressPaused { .. })),
            "{result:?}"
        );
        let waited = started.elapsed();
        assert!(
            waited >= LIMITS.max_wait && waited < LIMITS.max_wait + Duration::from_secs(1),
            "{waited:?}"
        );
        assert_eq!(pushed.load(Ordering::Acquire), 0);
    }

    /// A refusal drops the data that the request read before the endpoint
    /// paused: a first push does not go to a paused endpoint.
    #[tokio::test(start_paused = true)]
    async fn refusal_drops_the_data_that_the_request_read() {
        let (endpoint, pushed) = open_counting("drops");
        endpoint.inner.set_state(PipelineState::Running);

        let (sender, receiver) = unbounded_channel();
        let read = Cell::new(0);
        let request = endpoint.complete_request_within(
            body(receiver, &read),
            false,
            None,
            Instant::now(),
            None,
            LIMITS,
        );
        let client = async {
            // Half a record, which the endpoint cannot push.
            sender.send(line("1")).unwrap();
            until(|| read.get() == 1).await;
            endpoint.inner.set_state(PipelineState::Paused);
            sender.send(line("\n2\n")).unwrap();
            drop(sender);
        };
        let (result, ()) = ended(async { tokio::join!(request, client) }).await;

        assert!(
            matches!(result, Err(PipelineError::IngressPaused { .. })),
            "{result:?}"
        );
        assert_eq!(read.get(), 2);
        assert_eq!(pushed.load(Ordering::Acquire), 0);
    }

    /// A client reads the answer only after it sent the body. So the endpoint
    /// takes the body of a request that it refuses off the wire, for a
    /// limited time, and pushes none of it.
    #[tokio::test(start_paused = true)]
    async fn refusal_reads_and_discards_the_rest_of_the_body() {
        let (endpoint, pushed) = open_counting("discards");

        // The sender stays open: the body does not end.
        let (sender, receiver) = unbounded_channel();
        sender.send(line("1\n")).unwrap();
        sender.send(line("2\n")).unwrap();
        let read = Cell::new(0);
        let started = Instant::now();
        let result = ended(endpoint.complete_request_within(
            body(receiver, &read),
            false,
            None,
            started,
            None,
            LIMITS,
        ))
        .await;

        assert!(
            matches!(result, Err(PipelineError::IngressPaused { .. })),
            "{result:?}"
        );
        assert_eq!(read.get(), 2);
        assert_eq!(pushed.load(Ordering::Acquire), 0);
        let waited = started.elapsed();
        let limit = LIMITS.max_wait + LIMITS.refusal_drain;
        assert!(
            waited >= limit && waited < limit + Duration::from_secs(1),
            "{waited:?}"
        );
    }

    /// A request waits for a paused endpoint that resumes within the limit.
    #[tokio::test(start_paused = true)]
    async fn request_waits_for_an_endpoint_that_resumes() {
        let (endpoint, pushed) = open_counting("resumes");

        let request = endpoint.complete_request_within(
            stream::iter([line("1\n")]),
            false,
            None,
            Instant::now(),
            None,
            LIMITS,
        );
        let resume = async {
            sleep(LIMITS.max_wait / 2).await;
            assert_eq!(pushed.load(Ordering::Acquire), 0);
            endpoint.inner.set_state(PipelineState::Running);
        };
        let (result, ()) = ended(async { tokio::join!(request, resume) }).await;

        result.unwrap();
        assert_eq!(pushed.load(Ordering::Acquire), 1);
    }

    /// A request that pushed data cannot be refused. When the endpoint pauses,
    /// the request still reads a short rest and ends, so the client gets its
    /// answer while the endpoint is paused.
    #[tokio::test(start_paused = true)]
    async fn request_that_pushed_data_ends_while_the_endpoint_is_paused() {
        let (endpoint, pushed) = open_counting("ends");
        endpoint.inner.set_state(PipelineState::Running);

        let (sender, receiver) = unbounded_channel();
        let read = Cell::new(0);
        let request = endpoint.complete_request_within(
            body(receiver, &read),
            false,
            None,
            Instant::now(),
            None,
            LIMITS,
        );
        let client = async {
            sender.send(line("1\n")).unwrap();
            until(|| pushed.load(Ordering::Acquire) == 1).await;
            endpoint.inner.set_state(PipelineState::Paused);
            sender.send(line("2\n")).unwrap();
            drop(sender);
        };
        let (result, ()) = ended(async { tokio::join!(request, client) }).await;

        result.unwrap();
        assert_eq!(pushed.load(Ordering::Acquire), 2);
        assert_eq!(endpoint.state(), PipelineState::Paused);
    }

    /// A request that pushed data and has a long rest waits for the paused
    /// endpoint, with no refusal: a refusal would claim that nothing was
    /// applied.
    #[tokio::test(start_paused = true)]
    async fn request_with_a_long_rest_waits_for_the_paused_endpoint() {
        let (endpoint, pushed) = open_counting("waits");
        endpoint.inner.set_state(PipelineState::Running);

        let (sender, receiver) = unbounded_channel();
        let read = Cell::new(0);
        let finished = Cell::new(false);
        let request = async {
            let result = endpoint
                .complete_request_within(
                    body(receiver, &read),
                    false,
                    None,
                    Instant::now(),
                    None,
                    LIMITS,
                )
                .await;
            finished.set(true);
            result
        };
        let client = async {
            sender.send(line("1\n")).unwrap();
            until(|| pushed.load(Ordering::Acquire) == 1).await;
            endpoint.inner.set_state(PipelineState::Paused);
            // These 6 bytes are more than `LIMITS.tail_bytes`.
            sender.send(line("22\n")).unwrap();
            sender.send(line("33\n")).unwrap();
            drop(sender);
            until(|| read.get() == 3).await;
            sleep(10 * LIMITS.max_wait).await;
            assert!(!finished.get(), "the request ended during the pause");
            assert_eq!(pushed.load(Ordering::Acquire), 2);
            endpoint.inner.set_state(PipelineState::Running);
        };
        let (result, ()) = ended(async { tokio::join!(request, client) }).await;

        result.unwrap();
        assert_eq!(pushed.load(Ordering::Acquire), 3);
    }

    /// A pipeline that stops during the wait ends the request with
    /// `Terminating`, not with a refusal that asks the client to send it again.
    #[tokio::test(start_paused = true)]
    async fn termination_during_the_wait_is_not_a_refusal() {
        let (endpoint, pushed) = open_counting("terminates");

        let started = Instant::now();
        let request = endpoint.complete_request_within(
            stream::iter([line("1\n")]),
            false,
            None,
            started,
            None,
            LIMITS,
        );
        let stop = async {
            sleep(LIMITS.max_wait / 2).await;
            endpoint.inner.set_state(PipelineState::Terminated);
        };
        let (result, ()) = ended(async { tokio::join!(request, stop) }).await;

        assert!(
            matches!(result, Err(PipelineError::Terminating)),
            "{result:?}"
        );
        assert!(
            started.elapsed() < LIMITS.max_wait,
            "{:?}",
            started.elapsed()
        );
        assert_eq!(pushed.load(Ordering::Acquire), 0);
    }

    /// `force=true` pushes to a paused endpoint at once, with no refusal.
    #[tokio::test(start_paused = true)]
    async fn forced_request_is_not_refused() {
        let (endpoint, pushed) = open_counting("forced");

        let started = Instant::now();
        ended(endpoint.complete_request_within(
            stream::iter([line("1\n")]),
            true,
            None,
            started,
            None,
            LIMITS,
        ))
        .await
        .unwrap();

        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(pushed.load(Ordering::Acquire), 1);
    }

    /// An endpoint that resumes and pauses again before the request pushes
    /// data does not restart the wait: the refusal comes at the first deadline.
    #[tokio::test(start_paused = true)]
    async fn pause_again_before_the_first_push_refuses_at_the_deadline() {
        let (endpoint, pushed) = open_counting("pauses again");

        let started = Instant::now();
        let request = endpoint.complete_request_within(
            stream::iter([line("1\n")]),
            false,
            None,
            started,
            None,
            LIMITS,
        );
        let flap = async {
            sleep(LIMITS.max_wait / 2).await;
            endpoint.inner.set_state(PipelineState::Running);
            endpoint.inner.set_state(PipelineState::Paused);
        };
        let (result, ()) = ended(async { tokio::join!(request, flap) }).await;

        assert!(
            matches!(result, Err(PipelineError::IngressPaused { .. })),
            "{result:?}"
        );
        let waited = started.elapsed();
        assert!(
            waited >= LIMITS.max_wait && waited < LIMITS.max_wait + Duration::from_secs(1),
            "{waited:?}"
        );
        assert_eq!(pushed.load(Ordering::Acquire), 0);
    }

    /// A format such as Parquet or Avro pushes only at the end of the body.
    /// The limit counts from the last read, not from the start of the request,
    /// so an upload that takes longer than the limit still waits for a short
    /// pause near its end.
    #[tokio::test(start_paused = true)]
    async fn long_upload_that_pushes_at_the_end_waits_for_a_short_pause() {
        let (endpoint, pushed) = open_counting_with("sponge", true);
        endpoint.inner.set_state(PipelineState::Running);

        let (sender, receiver) = unbounded_channel();
        let read = Cell::new(0);
        let request = endpoint.complete_request_within(
            body(receiver, &read),
            false,
            None,
            Instant::now(),
            None,
            LIMITS,
        );
        let client = async {
            sender.send(line("1\n")).unwrap();
            sleep(LIMITS.max_wait + Duration::from_secs(5)).await;
            sender.send(line("2\n")).unwrap();
            until(|| read.get() == 2).await;
            endpoint.inner.set_state(PipelineState::Paused);
            sender.send(line("3\n")).unwrap();
            drop(sender);
            sleep(LIMITS.max_wait / 2).await;
            assert_eq!(pushed.load(Ordering::Acquire), 0);
            endpoint.inner.set_state(PipelineState::Running);
        };
        let (result, ()) = ended(async { tokio::join!(request, client) }).await;

        result.unwrap();
        assert_eq!(read.get(), 3);
        assert_eq!(pushed.load(Ordering::Acquire), 1);
    }

    /// The limit counts from the last read of the body: a request that the
    /// endpoint read from for a long time is refused one limit after the
    /// endpoint stopped, and not at once.
    #[tokio::test(start_paused = true)]
    async fn refusal_comes_one_limit_after_the_last_read() {
        let (endpoint, pushed) = open_counting_with("last read", true);
        endpoint.inner.set_state(PipelineState::Running);

        let (sender, receiver) = unbounded_channel();
        let read = Cell::new(0);
        let started = Instant::now();
        let request = async {
            let result = endpoint
                .complete_request_within(body(receiver, &read), false, None, started, None, LIMITS)
                .await;
            (result, started.elapsed())
        };
        let upload = LIMITS.max_wait + Duration::from_secs(5);
        let client = async {
            sleep(upload).await;
            sender.send(line("1\n")).unwrap();
            until(|| read.get() == 1).await;
            endpoint.inner.set_state(PipelineState::Paused);
            drop(sender);
        };
        let ((result, waited), ()) = ended(async { tokio::join!(request, client) }).await;

        assert!(
            matches!(result, Err(PipelineError::IngressPaused { .. })),
            "{result:?}"
        );
        let limit = upload + LIMITS.max_wait;
        assert!(
            waited >= limit && waited < limit + Duration::from_secs(2),
            "{waited:?}"
        );
        assert_eq!(pushed.load(Ordering::Acquire), 0);
    }

    /// A parser that counts the lines that the endpoint flushes, and reports
    /// a parse error for each line `bad`.
    struct LineCounter {
        lines: Arc<AtomicUsize>,
    }

    /// The lines of one chunk.  Flushing them adds them to `lines`.
    struct Lines {
        count: usize,
        lines: Arc<AtomicUsize>,
    }

    impl InputBuffer for Lines {
        fn flush(&mut self) -> anyhow::Result<()> {
            self.lines
                .fetch_add(std::mem::take(&mut self.count), Ordering::AcqRel);
            Ok(())
        }

        fn len(&self) -> BufferSize {
            BufferSize {
                records: self.count,
                bytes: 0,
            }
        }

        fn hash(&self, _hasher: &mut dyn std::hash::Hasher) {}

        fn take_some(&mut self, _n: usize) -> Option<Box<dyn InputBuffer>> {
            unreachable!("the queue does not split entries")
        }
    }

    impl Parser for LineCounter {
        fn parse(
            &mut self,
            data: &[u8],
            _metadata: Option<ConnectorMetadata>,
        ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
            let mut errors = Vec::new();
            let mut count = 0;
            for line in data.split(|c| *c == b'\n').filter(|line| !line.is_empty()) {
                count += 1;
                if line == b"bad" {
                    errors.push(ParseError::text_envelope_error(
                        "bad line".into(),
                        "bad",
                        None,
                    ));
                }
            }
            let buffer = (count > 0).then(|| {
                Box::new(Lines {
                    count,
                    lines: self.lines.clone(),
                }) as Box<dyn InputBuffer>
            });
            (buffer, errors)
        }

        fn stage(&self, _buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
            unreachable!("the test does not flush the queue")
        }

        fn splitter(&self) -> Box<dyn Splitter> {
            Box::new(LineSplitter)
        }

        fn fork(&self) -> Box<dyn Parser> {
            unreachable!("the endpoint parses on one thread")
        }
    }

    /// Opens an HTTP input endpoint named `name`, which starts paused.
    /// Returns it with the number of lines that it flushed, which
    /// [flushed_lines] updates.
    fn open_line_counter(name: &str) -> (HttpInputEndpoint, Arc<AtomicUsize>) {
        open_line_counter_with(name, None)
    }

    /// Like [open_line_counter], with the `resume_info` of a checkpoint.
    fn open_line_counter_with(
        name: &str,
        resume_info: Option<serde_json::Value>,
    ) -> (HttpInputEndpoint, Arc<AtomicUsize>) {
        let lines = Arc::new(AtomicUsize::new(0));
        let endpoint = HttpInputEndpoint::new(HttpInputConfig {
            name: name.to_string(),
        });
        // A broken body reports an error that is not fatal.
        let consumer = MockInputConsumer::new();
        consumer.on_error(Some(Box::new(|fatal, error| assert!(!fatal, "{error}"))));
        endpoint
            .open(
                Box::new(consumer),
                Box::new(LineCounter {
                    lines: lines.clone(),
                }),
                Relation::empty(),
                resume_info,
            )
            .unwrap();
        (endpoint, lines)
    }

    /// Flushes the queue of `endpoint`, as a step would, and returns the
    /// number of lines that it flushed so far.
    fn flushed_lines(endpoint: &HttpInputEndpoint, lines: &AtomicUsize) -> usize {
        let guard = endpoint.inner.details.lock().unwrap();
        let queue = &guard.as_ref().unwrap().queue;
        while !queue.is_empty() {
            queue.flush_with_aux();
        }
        lines.load(Ordering::Acquire)
    }

    /// A request body made of `parts`.
    fn parts_body(
        parts: &[&str],
    ) -> impl Stream<Item = Result<Bytes, PayloadError>> + Unpin + use<> {
        stream::iter(
            parts
                .iter()
                .map(|part| Ok(Bytes::from(part.to_string())))
                .collect::<Vec<_>>(),
        )
    }

    /// A request body made of `parts` that then breaks, as when the client
    /// hangs up.
    fn broken_body(
        parts: &[&str],
    ) -> impl Stream<Item = Result<Bytes, PayloadError>> + Unpin + use<> {
        parts_body(parts).chain(stream::iter([Err(PayloadError::Incomplete(None))]))
    }

    fn key(key: &str) -> Option<IdempotencyKey> {
        Some(IdempotencyKey::parse(key.as_bytes()).unwrap())
    }

    /// A second request with the key of an applied request is not applied,
    /// and gets the answer of the first one.
    #[tokio::test]
    async fn idempotency_key_applies_data_once() {
        let (endpoint, lines) = open_line_counter("key-once");
        for _ in 0..2 {
            endpoint
                .complete_request(
                    parts_body(&["a\nb\n", "c\n"]),
                    true,
                    None,
                    Instant::now(),
                    key("k"),
                )
                .await
                .unwrap();
            assert_eq!(flushed_lines(&endpoint, &lines), 3);
        }

        // The same data in other pieces is the same request.
        endpoint
            .complete_request(
                parts_body(&["a\n", "b\nc\n"]),
                true,
                None,
                Instant::now(),
                key("k"),
            )
            .await
            .unwrap();
        assert_eq!(flushed_lines(&endpoint, &lines), 3);

        // Another key, or no key, applies the data again.
        endpoint
            .complete_request(
                parts_body(&["a\nb\nc\n"]),
                true,
                None,
                Instant::now(),
                key("other"),
            )
            .await
            .unwrap();
        endpoint
            .complete_request(parts_body(&["a\nb\nc\n"]), true, None, Instant::now(), None)
            .await
            .unwrap();
        assert_eq!(flushed_lines(&endpoint, &lines), 9);
    }

    /// A second request with the key of an applied request, but other data or
    /// other connector metadata, is refused.
    #[tokio::test]
    async fn idempotency_key_with_other_data_is_refused() {
        let (endpoint, lines) = open_line_counter("key-other-data");
        let metadata = || Some(RequestMetadata::parse(r#"{"a": 1}"#).unwrap());
        endpoint
            .complete_request(
                parts_body(&["a\n"]),
                true,
                metadata(),
                Instant::now(),
                key("k"),
            )
            .await
            .unwrap();
        for (data, metadata) in [("b\n", metadata()), ("a\n", None)] {
            let error = endpoint
                .complete_request(
                    parts_body(&[data]),
                    true,
                    metadata,
                    Instant::now(),
                    key("k"),
                )
                .await
                .unwrap_err();
            assert!(
                matches!(error, PipelineError::IdempotencyKeyMismatch { .. }),
                "{error}"
            );
        }
        assert_eq!(flushed_lines(&endpoint, &lines), 1);
    }

    /// A second request with the key of a request that had parse errors gets
    /// the same errors, and is not applied.
    #[tokio::test]
    async fn idempotency_key_repeats_parse_errors() {
        let (endpoint, lines) = open_line_counter("key-parse-errors");
        for _ in 0..2 {
            let error = endpoint
                .complete_request(
                    parts_body(&["a\nbad\n"]),
                    true,
                    None,
                    Instant::now(),
                    key("k"),
                )
                .await
                .unwrap_err();
            let PipelineError::ParseErrors { num_errors, errors } = error else {
                panic!("{error}")
            };
            assert_eq!((num_errors, errors.len()), (1, 1));
            assert_eq!(flushed_lines(&endpoint, &lines), 2);
        }
    }

    /// A request that fails before it pushes data leaves its key free, so
    /// that a retry applies the data.
    #[tokio::test]
    async fn idempotency_key_of_failed_request_is_free() {
        let (endpoint, lines) = open_line_counter("key-failed");
        // The body breaks before the end of its first line.
        endpoint
            .complete_request(broken_body(&["a"]), true, None, Instant::now(), key("k"))
            .await
            .unwrap_err();
        assert_eq!(flushed_lines(&endpoint, &lines), 0);
        endpoint
            .complete_request(parts_body(&["a\n"]), true, None, Instant::now(), key("k"))
            .await
            .unwrap();
        assert_eq!(flushed_lines(&endpoint, &lines), 1);
    }

    /// A request with a key pushes its data as one queue entry at the end of
    /// its body.  So a request whose body breaks pushes nothing and frees its
    /// key, and a retry applies all of the data.
    #[tokio::test]
    async fn idempotency_key_pushes_all_or_nothing() {
        let (endpoint, lines) = open_line_counter("key-atomic");
        endpoint
            .complete_request(
                broken_body(&["a\n", "b\n", "c"]),
                true,
                None,
                Instant::now(),
                key("k"),
            )
            .await
            .unwrap_err();
        assert_eq!(endpoint._queue_len(), 0);
        assert_eq!(flushed_lines(&endpoint, &lines), 0);

        endpoint
            .complete_request(
                parts_body(&["a\n", "b\n", "c\n"]),
                true,
                None,
                Instant::now(),
                key("k"),
            )
            .await
            .unwrap();
        assert_eq!(endpoint._queue_len(), 1);
        assert_eq!(flushed_lines(&endpoint, &lines), 3);

        // Without a key, each chunk is an entry of its own.
        endpoint
            .complete_request(
                parts_body(&["a\n", "b\n", "c\n"]),
                true,
                None,
                Instant::now(),
                None,
            )
            .await
            .unwrap();
        assert!(endpoint._queue_len() > 1);
        assert_eq!(flushed_lines(&endpoint, &lines), 6);
    }

    /// A key from a checkpoint expires 24 h after its request ended, even on
    /// a host that booted since then.
    #[tokio::test]
    async fn checkpointed_key_expires_by_its_end_time() {
        let checkpointed = |key: &str, ended_ms: i64| CheckpointedKey {
            key: key.to_string(),
            ended_ms,
            // Matches no body, so a request with a key that is still there
            // is refused.
            outcome: Outcome {
                fingerprint: 0,
                num_errors: 0,
                errors: Vec::new(),
            },
        };
        let resume_info = serde_json::to_value(HttpResumeInfo {
            idempotency_keys: vec![
                checkpointed("old", 0),
                checkpointed("new", jiff::Timestamp::now().as_millisecond() - 3_600_000),
            ],
        })
        .unwrap();
        let (endpoint, lines) = open_line_counter_with("key-expiry", Some(resume_info));

        let error = endpoint
            .complete_request(parts_body(&["a\n"]), true, None, Instant::now(), key("new"))
            .await
            .unwrap_err();
        assert!(
            matches!(error, PipelineError::IdempotencyKeyMismatch { .. }),
            "{error}"
        );
        endpoint
            .complete_request(parts_body(&["a\n"]), true, None, Instant::now(), key("old"))
            .await
            .unwrap();
        assert_eq!(flushed_lines(&endpoint, &lines), 1);
    }

    /// A request that is dropped, as when actix drops the handler of a
    /// client that went away, leaves its key free.
    #[tokio::test]
    async fn idempotency_key_of_dropped_request_is_free() {
        let (endpoint, lines) = open_line_counter("key-dropped");
        // The endpoint is paused, so the request waits until the timeout
        // drops it.
        tokio::time::timeout(
            Duration::from_millis(100),
            endpoint.complete_request(parts_body(&["a\n"]), false, None, Instant::now(), key("k")),
        )
        .await
        .unwrap_err();
        endpoint
            .complete_request(parts_body(&["a\n"]), true, None, Instant::now(), key("k"))
            .await
            .unwrap();
        assert_eq!(flushed_lines(&endpoint, &lines), 1);
    }

    /// A second request with the key of a request that waits for the paused
    /// endpoint is refused as in progress, without pushing data.  After the
    /// first request ends, a request with the key gets its outcome.
    #[tokio::test(flavor = "multi_thread")]
    async fn idempotency_key_of_running_request_is_in_progress() {
        let (endpoint, lines) = open_line_counter("key-in-progress");
        let first = tokio::spawn({
            let endpoint = endpoint.clone();
            async move {
                endpoint
                    .complete_request(parts_body(&["a\n"]), false, None, Instant::now(), key("k"))
                    .await
            }
        });
        // Let the first request claim the key.
        wait(|| endpoint.inner.keys.lock().unwrap().len() == 1, 10_000).unwrap();

        // Even with `force`, the second request does not push.
        let error = endpoint
            .complete_request(parts_body(&["a\n"]), true, None, Instant::now(), key("k"))
            .await
            .unwrap_err();
        assert!(
            matches!(error, PipelineError::IdempotencyKeyInProgress { .. }),
            "{error}"
        );
        assert_eq!(flushed_lines(&endpoint, &lines), 0);

        endpoint.request(InputReaderCommand::Extend);
        first.await.unwrap().unwrap();
        endpoint
            .complete_request(parts_body(&["a\n"]), true, None, Instant::now(), key("k"))
            .await
            .unwrap();
        assert_eq!(flushed_lines(&endpoint, &lines), 1);
    }
}
