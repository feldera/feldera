use crate::{OutputEndpoint, OutputEndpointCallbacks};
use actix_web::{HttpResponse, http::header::ContentType, web::Bytes};
use anyhow::{Result as AnyResult, anyhow};
use async_stream::stream;
use crossbeam::sync::ShardedLock;
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::transport::{OutputBatchType, Step};
use feldera_storage::tokio::TOKIO;
use feldera_types::error::debug_detail;
use feldera_types::secret_redaction::{SecretRedactor, secret_redactor};
use serde::{Deserialize, Serializer, ser::SerializeStruct};
use serde_json::value::RawValue;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info_span};

// TODO: make this configurable via endpoint config.
const MAX_BUFFERS: usize = 100;

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HttpOutputFormat {
    #[default]
    Csv,
    Json,
}

/// HTTP output transport.
///
/// HTTP endpoints are instantiated via the REST API, so this type doesn't
/// implement `trait OutputTransport`.  It is only used to
/// collect static functions related to HTTP.
pub(crate) struct HttpOutputTransport;

impl HttpOutputTransport {
    pub(crate) fn default_max_buffered_records() -> u64 {
        100_000
    }
}

#[derive(Clone)]
struct Buffer {
    pub sequence_number: u64,
    pub data: Bytes,
}

impl Buffer {
    fn new(sequence_number: u64, data: Bytes) -> Self {
        Self {
            sequence_number,
            data,
        }
    }
}

type SendRequest = (Buffer, Option<oneshot::Sender<()>>);

pub(crate) struct HttpOutputReceiver {
    receiver: mpsc::Receiver<SendRequest>,
}

struct HttpOutputEndpointInner {
    name: String,
    format: HttpOutputFormat,

    // Apply backpressure on the pipeline when the client or the network
    // are not keeping up.
    //
    // When `false`, the connector buffers up to `MAX_BUFFERS` chunks and
    // drops chunks on the floor when the buffer is full.  When `true`, the
    // connector sends one chunk at a time, eventually forcing the pipeline
    // to wait for the slow client to receive the data.
    backpressure: bool,
    total_buffers: AtomicU64,
    snapshot: AtomicBool,
    sender: ShardedLock<Option<mpsc::Sender<SendRequest>>>,
    /// `ControllerInner::shutdown_token`, which releases a
    /// `backpressure` wait that the client is not going to end.  See
    /// [HttpOutputEndpointInner::wait_for_ack].
    shutdown: CancellationToken,
}

impl HttpOutputEndpointInner {
    pub(crate) fn new(
        name: &str,
        format: HttpOutputFormat,
        backpressure: bool,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            name: name.to_string(),
            format,
            backpressure,
            total_buffers: AtomicU64::new(0),
            snapshot: AtomicBool::new(false),
            sender: ShardedLock::new(None),
            shutdown,
        }
    }

    /// Waits for the client to receive chunk `seq_number`, which is what
    /// `backpressure` mode promises, and gives that up if the pipeline tears
    /// down first.
    ///
    /// The ack comes from the actix streaming body, which stays suspended at
    /// its `yield` for as long as the client does not read.  This runs on the
    /// controller's output thread, a DBSP aux thread that
    /// `RuntimeHandle::kill` joins, so waiting out a stalled client would hang
    /// the teardown.
    ///
    /// The chunk is queued either way, so abandoning the wait leaves it where
    /// a non-blocking push leaves one: delivered if the client reads again
    /// before the request ends, dropped with the request otherwise.
    async fn wait_for_ack(&self, ack_receiver: oneshot::Receiver<()>, seq_number: u64) {
        // Whichever of the two wins a tie is fine: an acked chunk reached the
        // client, and a shutdown means nothing waits on the chunk any more.
        if self
            .shutdown
            .run_until_cancelled(ack_receiver)
            .await
            .is_none()
        {
            debug!(
                "HTTP output endpoint '{}': abandoning the wait for chunk #{} because \
                 the pipeline is shutting down",
                self.name, seq_number,
            );
        }
    }

    /// Pushes one chunk: a payload, a step count that closes a step, or a keep-alive.
    fn push_buffer(
        &self,
        buffer: Option<&[u8]>,
        processed_steps: Option<Step>,
        blocking: bool,
    ) -> AnyResult<()> {
        let seq_number = self.total_buffers.fetch_add(1, Ordering::AcqRel);

        let json_buf = Vec::with_capacity(buffer.map(|b| b.len()).unwrap_or(0) + 1024);
        let mut serializer = serde_json::Serializer::new(json_buf);
        let num_fields = 2 + usize::from(buffer.is_some()) + usize::from(processed_steps.is_some());
        let mut struct_serializer = serializer
            .serialize_struct("Chunk", num_fields)
            .map_err(|e| anyhow!("error serializing 'Chunk' struct: '{e}'"))?;
        struct_serializer
            .serialize_field("sequence_number", &seq_number)
            .map_err(|e| anyhow!("error serializing 'sequence_number' field: '{e}'"))?;
        struct_serializer
            .serialize_field("snapshot", &self.snapshot.load(Ordering::Acquire))
            .map_err(|e| anyhow!("error serializing 'snapshot' field: '{e}'"))?;
        if let Some(processed_steps) = processed_steps {
            struct_serializer
                .serialize_field("processed_steps", &processed_steps)
                .map_err(|e| anyhow!("error serializing 'processed_steps' field: '{e}'"))?;
        }

        if let Some(buffer) = buffer {
            match self.format {
                HttpOutputFormat::Csv => {
                    let data_str = std::str::from_utf8(buffer).map_err(|e| {
                        anyhow!("received an invalid UTF8 string from encoder: {e}")
                    })?;
                    struct_serializer
                        .serialize_field("text_data", data_str)
                        .map_err(|e| anyhow!("error serializing 'text_data' field: {e}"))?;
                }
                HttpOutputFormat::Json => {
                    let data_str = std::str::from_utf8(buffer).map_err(|e| {
                        anyhow!("received an invalid UTF8 string from encoder: {e}")
                    })?;
                    let json_value =
                        serde_json::from_str::<Box<RawValue>>(data_str).map_err(|e| {
                            // The buffer holds output records.
                            error!(
                                "HTTP output endpoint '{}': the encoder produced invalid JSON \
                                 ({:?} error at line {}, column {}); the start of the output is \
                                 in the log at the debug level",
                                self.name,
                                e.classify(),
                                e.line(),
                                e.column()
                            );
                            // Redact before the cut: a cut secret no longer matches.
                            debug!(
                                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                                "Invalid JSON: {}",
                                debug_detail(&secret_redactor().redact(data_str))
                            );
                            anyhow!("received an invalid JSON string from encoder: {e}")
                        })?;
                    struct_serializer
                        .serialize_field("json_data", &json_value)
                        .map_err(|e| anyhow!("error serializing 'json_data' field: {e}"))?;
                }
            }
        }
        struct_serializer
            .end()
            .map_err(|e| anyhow!("error serializing chunk: '{e}'"))?;

        let mut json_buf = serializer.into_inner();
        json_buf.push(b'\r');
        json_buf.push(b'\n');

        // In blocking mode, create a one-shot acknowledgement channel for the sender thread
        // to notify us when it's done sending the chunk.
        let (ack_sender, ack_receiver) = if blocking {
            let (sender, receiver) = oneshot::channel();
            (Some(sender), Some(receiver))
        } else {
            (None, None)
        };
        // A failure simply means that there are no receivers.
        if let Some(Ok(_)) = self.sender.read().unwrap().as_ref().map(|sender| {
            sender.try_send((Buffer::new(seq_number, Bytes::from(json_buf)), ack_sender))
        }) && let Some(ack_receiver) = ack_receiver
        {
            // Panic safety: `block_on` panics inside a tokio async context.  This
            // runs on the output thread (`output_thread_func`), which is not one.
            TOKIO.block_on(self.wait_for_ack(ack_receiver, seq_number));
        }

        Ok(())
    }
}

struct RequestGuard {
    finalizer: Box<dyn FnMut()>,
}

impl RequestGuard {
    fn new(finalizer: Box<dyn FnMut()>) -> Self {
        Self { finalizer }
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        (self.finalizer)();
    }
}

/// Output endpoint that sends a data stream to the client as a response to an
/// HTTP request.
///
/// This implementation provides no support for reliable delivery
/// and is mostly intended for browser-based testing.
#[derive(Clone)]
pub(crate) struct HttpOutputEndpoint {
    redactor: Arc<SecretRedactor>,
    inner: Arc<HttpOutputEndpointInner>,
}

impl HttpOutputEndpoint {
    pub(crate) fn new(
        name: &str,
        format: HttpOutputFormat,
        backpressure: bool,
        shutdown: CancellationToken,
        redactor: Arc<SecretRedactor>,
    ) -> Self {
        Self {
            redactor,
            inner: Arc::new(HttpOutputEndpointInner::new(
                name,
                format,
                backpressure,
                shutdown,
            )),
        }
    }

    fn name(&self) -> &str {
        self.inner.name.as_str()
    }

    fn connect(&self) -> mpsc::Receiver<SendRequest> {
        let (sender, receiver) = mpsc::channel(MAX_BUFFERS);
        *self.inner.sender.write().unwrap() = Some(sender);

        receiver
    }

    pub(crate) fn connect_stream(&self) -> HttpOutputReceiver {
        HttpOutputReceiver {
            receiver: self.connect(),
        }
    }

    /// Create an HTTP response object with a streaming body that
    /// will continue sending output updates until the circuit
    /// terminates or the client disconnects.
    ///
    /// This method returns instantly.  The resulting `HttpResponse`
    /// object can be returned to the actix framework, which will
    /// run its streaming body and invoke `finalizer` upon completion.
    pub(crate) fn request(
        &self,
        receiver: Option<HttpOutputReceiver>,
        finalizer: Box<dyn FnMut()>,
    ) -> HttpResponse {
        let mut receiver = receiver
            .map(|receiver| receiver.receiver)
            .unwrap_or_else(|| self.connect());
        let name = self.name().to_string();
        let guard = RequestGuard::new(finalizer);

        let inner = self.inner.clone();

        HttpResponse::Ok()
            .insert_header(ContentType::json())
            .streaming(stream! {
                let _guard = guard;
                loop {
                    // There is a bug in actix (https://github.com/actix/actix-web/issues/1313)
                    // that prevents it from dropping HTTP connections on client disconnect
                    // unless the endpoint periodically sends some data.  As a workaround,
                    // if there is no real payload to send for more than 3 seconds, we will
                    // generate an empty chunk.  Note that it takes 6s, i.e., 2x the timeout
                    // period for actix to actually drop the connection.
                    match timeout(Duration::from_millis(3_000), receiver.recv()).await {
                        Err(_) => {
                            // Send the empty chunk via the `push_buffer` method to
                            // make sure it gets assigned correct sequence number.
                            let _ = inner.push_buffer(None, None, false);
                        }
                        Ok(None) => break,
                        Ok(Some((buffer, ack_sender))) => {
                            debug!(
                                "HTTP output endpoint '{}': sending chunk #{} ({} bytes)",
                                name,
                                buffer.sequence_number,
                                buffer.data.len(),
                            );
                            yield <AnyResult<_>>::Ok(buffer.data);
                            if let Some(ack_sender) = ack_sender {
                                let _ = ack_sender.send(());
                            }
                        },
                    }
                }
            })
    }
}

impl OutputEndpoint for HttpOutputEndpoint {
    fn connect(&mut self, _callbacks: Arc<dyn OutputEndpointCallbacks>) -> AnyResult<()> {
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    /// Records whether the current batch is a snapshot or a delta so that
    /// each serialized chunk carries the correct `"snapshot"` flag in the
    /// JSON sent to the HTTP client.
    fn batch_start(&mut self, _step: Step, batch_type: OutputBatchType) -> AnyResult<()> {
        self.inner
            .snapshot
            .store(batch_type == OutputBatchType::Snapshot, Ordering::Release);
        Ok(())
    }

    fn push_buffer(&mut self, buffer: &[u8]) -> AnyResult<()> {
        let _guard = info_span!("http_output").entered();
        self.inner
            .push_buffer(Some(buffer), None, self.inner.backpressure)
            .map_err(|e| ConnectorDiagnostic::from_anyhow(e, &self.redactor).into())
    }

    /// Marks the end of the step's output with an empty chunk that carries
    /// `count`, so that a client that has received the chunk is guaranteed
    /// to have received the output of every step below `count`.  Under
    /// backpressure the chunk waits for the client like a standard payload.
    fn steps_processed(&mut self, count: Step) {
        if let Err(e) = self
            .inner
            .push_buffer(None, Some(count), self.inner.backpressure)
        {
            error!(
                "HTTP output endpoint '{}': failed to send the chunk that ends step {count}: {}",
                self.inner.name,
                self.redactor.redact(&e.to_string())
            );
        }
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> AnyResult<()> {
        Err(ConnectorDiagnostic::fixed(
            "HTTP output transport does not support key-value pairs. \
This output endpoint was configured with a data format that produces outputs as key-value pairs; \
however the HTTP transport does not support this representation.",
        )
        .into())
    }

    /// Clears the snapshot flag so that subsequent chunks default to delta
    /// until the next `batch_start` says otherwise.
    fn batch_end(&mut self) -> AnyResult<()> {
        self.inner.snapshot.store(false, Ordering::Release);
        Ok(())
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::test::wait;
    use futures::FutureExt;
    use std::{pin::pin, thread};

    fn endpoint(backpressure: bool, shutdown: CancellationToken) -> HttpOutputEndpoint {
        HttpOutputEndpoint::new(
            "test_endpoint",
            HttpOutputFormat::Json,
            backpressure,
            shutdown,
            Arc::default(),
        )
    }

    /// The wait for a client that does not read ends with the pipeline, and not before.
    #[test]
    fn only_a_shutdown_ends_the_wait_for_a_stalled_client() {
        let shutdown = CancellationToken::new();
        let endpoint = endpoint(true, shutdown.clone());
        let (_ack, ack_receiver) = oneshot::channel();
        let mut wait = pin!(endpoint.inner.wait_for_ack(ack_receiver, 0));
        assert!(wait.as_mut().now_or_never().is_none());
        shutdown.cancel();
        assert!(wait.now_or_never().is_some());
    }

    /// In `backpressure` mode a push waits for the client to receive its chunk, and a shutdown
    /// releases it without an error.
    #[test]
    fn a_shutdown_releases_a_backpressure_wait() {
        let shutdown = CancellationToken::new();
        let mut endpoint = endpoint(true, shutdown.clone());
        let mut chunks = HttpOutputEndpoint::connect(&endpoint);
        let pusher = thread::spawn({
            let shutdown = shutdown.clone();
            move || {
                endpoint
                    .push_buffer(br#"[{"insert": {"id": 1}}]"#)
                    .expect("the chunk stays queued");
                assert!(shutdown.is_cancelled(), "the push did not wait for the ack");
            }
        });

        let (_chunk, ack) = chunks.blocking_recv().unwrap();
        // Held, and never sent.
        let _ack = ack.expect("a push in `backpressure` mode asks for an ack");
        shutdown.cancel();
        wait("a shutdown to release the push", || pusher.is_finished()).unwrap();
        pusher.join().unwrap();
    }

    /// Output that is not JSON stays out of the log lines at `info` and above.
    #[test]
    fn invalid_json_is_logged_at_debug_only() {
        let mut endpoint = endpoint(false, CancellationToken::new());
        let log = crate::test::log_capture::Log::default();
        let _guard = log.set_default();
        assert!(endpoint.push_buffer(b"[{\"secret\": 42").is_err());
        let (info, debug) = (log.info_and_above(), log.debug());
        assert!(info.contains("invalid JSON"), "{info}");
        assert!(!info.contains("secret"), "{info}");
        assert!(debug.contains("secret"), "{debug}");
    }
}
