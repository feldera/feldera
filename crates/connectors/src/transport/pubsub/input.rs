use crate::{
    InputConsumer, InputEndpoint, InputReader, Parser, PipelineState, TransportInputEndpoint,
    transport::{InputQueue, InputReaderCommand, NonFtInputReaderCommand},
};
use anyhow::{Error as AnyError, Result as AnyResult, anyhow, bail};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_datetime::OffsetDateTime;
use feldera_storage::tokio::TOKIO;
use feldera_types::{
    config::FtModel, config_diagnostics::deserialization_error, program_schema::Relation,
    secret::Secret, secret_redaction::SecretRedactor, transport::pubsub::PubSubInputConfig,
};
use futures::{Stream, StreamExt};
use google_cloud_gax::conn::Environment;
use google_cloud_gax::grpc::Status;
use google_cloud_pubsub::{
    client::{Client, ClientConfig, google_cloud_auth::credentials::CredentialsFile},
    subscriber::ReceivedMessage,
    subscription::{SeekTo, Subscription},
};
use jiff::Timestamp;
use std::{fmt::Display, sync::Arc, thread, time::SystemTime};
use tokio::{
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, info_span, warn};

pub struct PubSubInputEndpoint {
    config: Arc<PubSubInputConfig>,
    redactor: Arc<SecretRedactor>,
}

impl PubSubInputEndpoint {
    pub fn new(config: PubSubInputConfig, redactor: Arc<SecretRedactor>) -> Result<Self, AnyError> {
        // Validation.
        if config.snapshot.is_some() && config.timestamp.is_some() {
            return Err(AnyError::new(ConnectorDiagnostic::fixed(
                "'snapshot' and 'timestamp' config options cannot be set at the same time",
            )));
        }
        Ok(Self {
            config: Arc::new(config),
            redactor,
        })
    }
}

impl InputEndpoint for PubSubInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        None
    }
}

impl TransportInputEndpoint for PubSubInputEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        _schema: Relation,
        _seek: Option<serde_json::Value>,
    ) -> AnyResult<Box<dyn InputReader>> {
        let reader =
            PubSubReader::new(self.config.clone(), self.redactor.clone(), consumer, parser)
                .map_err(|e| AnyError::new(ConnectorDiagnostic::from_anyhow(e, &self.redactor)))?;
        Ok(Box::new(reader))
    }
}

struct PubSubReader {
    state_sender: UnboundedSender<NonFtInputReaderCommand>,
}

impl PubSubReader {
    fn new(
        config: Arc<PubSubInputConfig>,
        redactor: Arc<SecretRedactor>,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
    ) -> AnyResult<Self> {
        let span = info_span!(
            "pub_sub_input",
            subscription = redactor.redact(&config.subscription).as_ref()
        );
        let (state_sender, state_receiver) = unbounded_channel();
        let subscription =
            TOKIO.block_on(Self::subscribe(&config, &redactor).instrument(span.clone()))?;
        thread::Builder::new()
            .name("pubsub-input-tokio-wrapper".to_string())
            .spawn({
                move || {
                    let consumer_clone = consumer.clone();
                    TOKIO.block_on(async {
                        Self::worker_task(
                            subscription,
                            consumer_clone,
                            parser,
                            state_receiver,
                            &redactor,
                        )
                        .instrument(span)
                        .await
                        .unwrap_or_else(|e| {
                            consumer.report_diagnostic(
                                true,
                                ConnectorDiagnostic::from_anyhow(e, &redactor),
                                None,
                            )
                        });
                    })
                }
            })
            .expect("failed to spawn PubSub input tokio wrapper thread");

        Ok(Self { state_sender })
    }

    async fn subscribe(
        config: &PubSubInputConfig,
        redactor: &SecretRedactor,
    ) -> Result<Subscription, AnyError> {
        let client_config = pubsub_config(config).await?;

        let client = Client::new(client_config)
            .await
            .map_err(|e| anyhow!("error connecting to the Pub/Sub service: {e}"))?;

        debug!(
            "Pub/Sub input endpoint: connecting to subscription {}",
            redactor.redact(&config.subscription)
        );

        let subscription = client.subscription(&config.subscription);
        if !subscription.exists(None).await? {
            bail!("subscription '{}' does not exist", config.subscription);
        }

        if let Some(snapshot) = &config.snapshot {
            subscription
                .seek(SeekTo::Snapshot(snapshot.to_string()), None)
                .await
                .map_err(|e| anyhow!("error retrieving Pub/Sub snapshot '{snapshot}': {e}"))?;
        } else if let Some(timestamp) = &config.timestamp {
            let ts = OffsetDateTime::parse_rfc3339(timestamp)
                .map_err(|e| anyhow!("not a valid ISO 8601 date-time string '{timestamp}' {e}"))?;
            subscription
                .seek(SeekTo::Timestamp(SystemTime::from(ts.utc())), None)
                .await
                .map_err(|e| anyhow!("error seeking to timestamp '{timestamp}': {e}"))?;
        }

        Ok(subscription)
    }

    async fn worker_task(
        subscription: Subscription,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        mut state_receiver: UnboundedReceiver<NonFtInputReaderCommand>,
        redactor: &Arc<SecretRedactor>,
    ) -> Result<(), AnyError> {
        let mut cancel: Option<(CancellationToken, JoinHandle<()>)> = None;
        let queue = Arc::new(InputQueue::new(consumer.clone()));
        while let Some(command) = state_receiver.recv().await {
            match command {
                NonFtInputReaderCommand::Queue => queue.queue(),
                NonFtInputReaderCommand::Transition(state) => {
                    match state {
                        PipelineState::Paused => {
                            if let Some((token, handle)) = cancel.take() {
                                token.cancel();
                                let _ = handle.await;
                            }
                        }
                        PipelineState::Running => {
                            if cancel.is_none() {
                                // TODO: Do we need to tune the config (the parameter to subscribe)?
                                let stream = subscription
                                    .subscribe(None)
                                    .await
                                    .map_err(|e| anyhow!("error subscribing to messages: {e}"))?;

                                let token = CancellationToken::new();
                                let handle = tokio::spawn(read_messages(
                                    subscription.fully_qualified_name().to_string(),
                                    stream,
                                    token.clone(),
                                    queue.clone(),
                                    parser.fork(),
                                    consumer.clone(),
                                    redactor.clone(),
                                ));
                                cancel = Some((token, handle));
                            }
                        }
                        PipelineState::Terminated => break,
                    }
                }
            }
        }
        if let Some((token, handle)) = cancel.take() {
            token.cancel();
            let _ = handle.await;
        }
        Ok(())
    }
}

/// A message of a subscription.  A test substitutes its own type for the
/// message of the service.
trait Message: Send + Sync {
    type AckError: Display + Send;

    fn data(&self) -> &[u8];

    fn ack(&self) -> impl Future<Output = Result<(), Self::AckError>> + Send;
}

impl Message for ReceivedMessage {
    type AckError = Status;

    fn data(&self) -> &[u8] {
        &self.message.data
    }

    fn ack(&self) -> impl Future<Output = Result<(), Status>> + Send {
        ReceivedMessage::ack(self)
    }
}

/// Queues and acknowledges the messages of `stream`, which reads
/// `subscription`, until `token` is cancelled.  Reports a fatal error if
/// `stream` ends before that.
async fn read_messages<M: Message>(
    subscription: String,
    mut stream: impl Stream<Item = M> + Unpin,
    token: CancellationToken,
    queue: Arc<InputQueue>,
    mut parser: Box<dyn Parser>,
    consumer: Box<dyn InputConsumer>,
    redactor: Arc<SecretRedactor>,
) {
    // None if the stream is cancelled
    while let Some(message) = tokio::select! {
        message = stream.next() => message,
        _ = token.cancelled() => None,
    } {
        // Use the time when we start processing the message as the ingestion timestamp,
        // since we don't have a way to get the time we _start_ reading the message.
        let timestamp = Timestamp::now();
        queue.push(parser.parse(message.data(), None), timestamp);
        // Pub/Sub delivers a message that is not acknowledged again, so a
        // failed ack loses nothing.  It can duplicate the message, which
        // at-least-once delivery allows.
        if let Err(e) = message.ack().await {
            warn!(
                "{}",
                redactor.redact(&format!(
                    "Pub/Sub may deliver a message again, because acknowledging it failed: {e}"
                ))
            );
        }
    }
    if !token.is_cancelled() {
        // Nothing reads the subscription any more.
        consumer.report_diagnostic(
            true,
            ConnectorDiagnostic::from_anyhow(
                anyhow!(
                    "the message stream of Pub/Sub subscription '{subscription}' ended, so the \
                     connector receives no more messages; make sure that the subscription \
                     exists and that the credentials can read it, then restart the pipeline"
                ),
                &redactor,
            ),
            Some("pubsub"),
        );
    }
}

impl InputReader for PubSubReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        let _ = self.state_sender.send(command.as_nonft().unwrap());
    }

    fn is_closed(&self) -> bool {
        self.state_sender.is_closed()
    }
}

/// How the connector authenticates with Pub/Sub.
#[derive(Debug, PartialEq, Eq)]
enum Auth<'a> {
    Emulator(&'a str),
    Credentials(&'a Secret),
    ApplicationDefault,
}

impl<'a> Auth<'a> {
    fn new(config: &'a PubSubInputConfig) -> Self {
        match (&config.emulator, &config.credentials) {
            (Some(emulator), _) => Self::Emulator(emulator),
            (None, Some(credentials)) => Self::Credentials(credentials),
            (None, None) => Self::ApplicationDefault,
        }
    }
}

/// Create `ClientConfig` from connector config.
async fn pubsub_config(config: &PubSubInputConfig) -> Result<ClientConfig, AnyError> {
    let mut client_config = ClientConfig::default();

    if let Some(project_id) = &config.project_id {
        client_config.project_id = Some(project_id.to_string());
    }

    if let Some(pool_size) = config.pool_size {
        client_config.pool_size = pool_size as usize;
    }

    if let Some(endpoint) = &config.endpoint {
        client_config.endpoint = endpoint.to_string();
    }

    if let Some(connect_timeout) = config.connect_timeout {
        client_config.connection_option.connect_timeout = Some(connect_timeout.into());
    }

    if let Some(timeout) = config.timeout {
        client_config.connection_option.timeout = Some(timeout.into());
    }

    // `with_credentials` and `with_auth` each replace the client's token
    // source, so call at most one of them.
    let result = match Auth::new(config) {
        Auth::Emulator(emulator) => {
            client_config.environment = Environment::Emulator(emulator.to_string());
            Ok(client_config)
        }
        Auth::Credentials(credentials) => {
            let credentials_file = serde_json::from_str::<CredentialsFile>(
                credentials.expose_secret(),
            )
            .map_err(|e| anyhow!("error parsing credentials: {}", deserialization_error(&e)))?;

            debug!("Pub/Sub input endpoint: authenticating using provided credentials");
            client_config.with_credentials(credentials_file).await
        }
        Auth::ApplicationDefault => {
            debug!("Pub/Sub input endpoint: authenticating using Application Default Credentials");
            client_config.with_auth().await
        }
    };
    result.map_err(|e| anyhow!("authentication error: {e}"))
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{Auth, Message, PubSubInputConfig, read_messages};
    use crate::{
        InputConsumer, Parser,
        format::{InputBuffer, ParseError, Splitter},
        transport::InputQueue,
    };
    use feldera_adapterlib::{ConnectorMetadata, catalog::StagedBuffers, test::MockInputConsumer};
    use feldera_types::{secret::Secret, secret_redaction::SecretRedactor};
    use futures::{FutureExt, StreamExt, future, stream};
    use serde_json::json;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio_util::sync::CancellationToken;

    /// A message whose acknowledgment gives a fixed result.
    struct FakeMessage {
        data: &'static [u8],
        ack: Result<(), &'static str>,
        /// Counts the acknowledgments that the reader requests.
        acks: Arc<AtomicUsize>,
    }

    impl Message for FakeMessage {
        type AckError = &'static str;

        fn data(&self) -> &[u8] {
            self.data
        }

        async fn ack(&self) -> Result<(), &'static str> {
            self.acks.fetch_add(1, Ordering::Relaxed);
            self.ack
        }
    }

    /// Records the data that the reader gives it.
    #[derive(Clone, Default)]
    struct RecordingParser(Arc<Mutex<Vec<u8>>>);

    impl Parser for RecordingParser {
        fn parse(
            &mut self,
            data: &[u8],
            _metadata: Option<ConnectorMetadata>,
        ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
            self.0.lock().unwrap().extend_from_slice(data);
            (None, Vec::new())
        }
        fn stage(&self, _buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
            panic!("stage not used")
        }
        fn splitter(&self) -> Box<dyn Splitter> {
            panic!("splitter not used")
        }
        fn fork(&self) -> Box<dyn Parser> {
            Box::new(self.clone())
        }
    }

    /// What `read_messages` did with a stream.
    struct Outcome {
        parsed: Vec<u8>,
        acks: usize,
        /// Each error that the reader reported: whether it was fatal, and its
        /// text.
        errors: Vec<(bool, String)>,
    }

    /// Runs `read_messages` over the messages `(data, ack result)`.  After
    /// them, the stream ends if `ends`, and otherwise stays open until the
    /// reader asks for one more message, which cancels the read as a pause
    /// does.
    fn read(messages: &[(&'static [u8], Result<(), &'static str>)], ends: bool) -> Outcome {
        let acks = Arc::new(AtomicUsize::new(0));
        let messages: Vec<_> = messages
            .iter()
            .map(|&(data, ack)| FakeMessage {
                data,
                ack,
                acks: acks.clone(),
            })
            .collect();
        let token = CancellationToken::new();
        let tail = if ends {
            stream::empty().boxed()
        } else {
            let token = token.clone();
            async move {
                token.cancel();
                future::pending::<FakeMessage>().await
            }
            .into_stream()
            .boxed()
        };

        let errors = Arc::new(Mutex::new(Vec::new()));
        let consumer = MockInputConsumer::new();
        consumer.on_error(Some(Box::new({
            let errors = errors.clone();
            move |fatal, error| errors.lock().unwrap().push((fatal, error.to_string()))
        })));
        let consumer: Box<dyn InputConsumer> = Box::new(consumer);
        let parser = RecordingParser::default();

        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(read_messages(
                "projects/p/subscriptions/s".to_string(),
                stream::iter(messages).chain(tail),
                token,
                Arc::new(InputQueue::new(consumer.clone())),
                Box::new(parser.clone()),
                consumer,
                Arc::new(SecretRedactor::default()),
            ));

        let parsed = parser.0.lock().unwrap().clone();
        let errors = errors.lock().unwrap().clone();
        Outcome {
            parsed,
            acks: acks.load(Ordering::Relaxed),
            errors,
        }
    }

    /// A failed ack loses nothing, because Pub/Sub delivers the message
    /// again, so the reader reports no error and reads on.  A pause that
    /// stops the read is not an error either.
    #[test]
    fn a_failed_ack_is_not_an_error() {
        let outcome = read(
            &[
                (b"first,", Err("the service is unavailable")),
                (b"second", Ok(())),
            ],
            false,
        );
        assert_eq!(outcome.parsed, b"first,second");
        assert_eq!(outcome.acks, 2);
        assert!(outcome.errors.is_empty(), "{:?}", outcome.errors);
    }

    /// Nothing reads the subscription after the message stream ends, so the
    /// reader reports a fatal error.  It queues the messages that came before.
    #[test]
    fn the_end_of_the_stream_is_a_fatal_error() {
        let outcome = read(&[(b"last", Ok(()))], true);
        assert_eq!(outcome.parsed, b"last");
        assert!(
            matches!(&outcome.errors[..], [(true, error)]
                if error.contains("'projects/p/subscriptions/s' ended")),
            "{:?}",
            outcome.errors
        );
    }

    /// `emulator` wins over `credentials`, which win over Application
    /// Default Credentials.
    #[test]
    fn auth_precedence() {
        const EMULATOR: &str = "localhost:8681";
        const CREDENTIALS: &str = r#"{"type": "service_account"}"#;
        let secret = Secret::new(CREDENTIALS);
        for (emulator, credentials, expected) in [
            (None, None, Auth::ApplicationDefault),
            (None, Some(CREDENTIALS), Auth::Credentials(&secret)),
            (Some(EMULATOR), None, Auth::Emulator(EMULATOR)),
            (Some(EMULATOR), Some(CREDENTIALS), Auth::Emulator(EMULATOR)),
        ] {
            let config: PubSubInputConfig = serde_json::from_value(json!({
                "subscription": "test_subscription",
                "emulator": emulator,
                "credentials": credentials,
            }))
            .unwrap();
            assert_eq!(
                Auth::new(&config),
                expected,
                "emulator {emulator:?}, credentials {credentials:?}"
            );
        }
    }
}
