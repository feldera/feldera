use crate::{
    InputConsumer, InputEndpoint, InputReader, Parser, PipelineState, TransportInputEndpoint,
    transport::{InputQueue, InputReaderCommand, NonFtInputReaderCommand},
};
use anyhow::{Error as AnyError, Result as AnyResult, anyhow, bail};
use chrono::{DateTime, Utc};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_storage::tokio::TOKIO;
use feldera_types::{
    config::FtModel, config_diagnostics::deserialization_error, program_schema::Relation,
    secret::Secret, secret_redaction::SecretRedactor, transport::pubsub::PubSubInputConfig,
};
use futures::StreamExt;
use google_cloud_gax::conn::Environment;
use google_cloud_pubsub::{
    client::{Client, ClientConfig, google_cloud_auth::credentials::CredentialsFile},
    subscription::{SeekTo, Subscription},
};
use std::{sync::Arc, thread, time::SystemTime};
use tokio::{
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, info_span};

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
            let ts = DateTime::parse_from_rfc3339(timestamp)
                .map_err(|e| anyhow!("not a valid ISO 8601 date-time string '{timestamp}' {e}"))?;
            subscription
                .seek(SeekTo::Timestamp(SystemTime::from(ts)), None)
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
                                let mut stream = subscription
                                    .subscribe(None)
                                    .await
                                    .map_err(|e| anyhow!("error subscribing to messages: {e}"))?;

                                let consumer = consumer.clone();
                                let mut parser = parser.fork();
                                let token = CancellationToken::new();
                                let token_clone = token.clone();
                                let handle = tokio::spawn({
                                    let queue = queue.clone();
                                    let redactor = redactor.clone();
                                    async move {
                                        // None if the stream is cancelled
                                        while let Some(message) = tokio::select! {
                                            message = stream.next() => message,
                                            _ = token_clone.cancelled() => None,
                                        } {
                                            let data = message.message.data.as_slice();
                                            // Use the time when we start processing the message as the ingestion timestamp,
                                            // since we don't have a way to get the time we _start_ reading the message.
                                            let timestamp = Utc::now();
                                            queue.push(parser.parse(data, None), timestamp);
                                            message.ack().await.unwrap_or_else(|e| {
                                                let error = anyhow!(
                                                    "gRPC error acknowledging Pub/Sub message: {e}"
                                                );
                                                consumer.report_diagnostic(
                                                    false,
                                                    ConnectorDiagnostic::from_anyhow(
                                                        error, &redactor,
                                                    ),
                                                    Some("pubsub"),
                                                )
                                            });
                                        }
                                    }
                                });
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
mod tests {
    use super::{Auth, PubSubInputConfig};
    use feldera_types::secret::Secret;
    use serde_json::json;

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
