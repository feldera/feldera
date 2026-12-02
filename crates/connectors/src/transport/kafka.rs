use anyhow::{Error as AnyError, Result as AnyResult, anyhow, bail};
use aws_msk_iam_sasl_signer::generate_auth_token;
use base64::{Engine as _, prelude::BASE64_URL_SAFE_NO_PAD};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_storage::tokio::TOKIO;
use feldera_types::display_url::REDACTED;
use feldera_types::library_error::LibraryError;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::kafka::{KafkaHeader, KafkaLogLevel, KafkaOauthProvider};
use google_cloud_auth::project::{
    Config as GcpAuthConfig, Project as GcpProject, create_token_source_from_project,
    project as gcp_project,
};
use google_cloud_auth::token_source::TokenSource as GcpTokenSource;
use parquet::data_type::AsBytes;
use rdkafka::Statistics;
use rdkafka::client::OAuthToken;
use rdkafka::message::{Header, OwnedHeaders, ToBytes};
use rdkafka::producer::{BaseRecord, ProducerContext, ThreadedProducer};
use rdkafka::{
    client::{Client as KafkaClient, ClientContext},
    config::RDKafkaLogLevel,
    error::KafkaError,
    types::RDKafkaErrorCode,
};
use sha2::Digest;
use std::cmp::min;
use std::collections::BTreeMap;
use std::error::Error;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(any(test, feature = "testing"))]
use std::sync::Mutex;
use std::thread::sleep;
use std::time::SystemTime;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tracing::warn;

pub use ft::{KafkaFtInputEndpoint, KafkaFtOutputEndpoint};
pub use nonft::KafkaOutputEndpoint;

pub(crate) mod ft;
pub(crate) mod metrics;
mod nonft;

fn diagnostic(error: AnyError, redactor: &SecretRedactor) -> ConnectorDiagnostic {
    ConnectorDiagnostic::from_library(&LibraryError::from(error), redactor)
}

/// Describes a client creation error without `value`, the rejected option's
/// value, which can be a credential such as `sasl.password`. librdkafka
/// repeats the value in its description, so the description is masked as
/// well.
pub(crate) fn client_creation_error(error: KafkaError) -> AnyError {
    match error {
        KafkaError::ClientConfig(_, description, key, value) => {
            // Only the rejected option's value is replaced; no other option
            // is in this error. librdkafka quotes the value, so the quoted
            // copy is always replaced. A bare copy is replaced only from 4
            // bytes: replacing every bare `on` would mangle `configuration`.
            let description = description.replace(&format!("\"{value}\""), REDACTED);
            let description = if value.len() < 4 {
                description
            } else {
                description.replace(&value, REDACTED)
            };
            anyhow!("invalid Kafka client option '{key}': {description}")
        }
        other => other.into(),
    }
}

/// The error of a failed producer creation, with its cause in the message:
/// a serialized error keeps the outermost text only.
pub(crate) fn producer_creation_error(error: KafkaError) -> AnyError {
    anyhow!(
        "error creating Kafka producer: {:#}",
        client_creation_error(error)
    )
}

const MAX_POLLING_INTERVAL: Duration = Duration::from_millis(5000);

pub(crate) fn rdkafka_loglevel_from(level: KafkaLogLevel) -> RDKafkaLogLevel {
    match level {
        KafkaLogLevel::Emerg => RDKafkaLogLevel::Emerg,
        KafkaLogLevel::Alert => RDKafkaLogLevel::Alert,
        KafkaLogLevel::Critical => RDKafkaLogLevel::Critical,
        KafkaLogLevel::Error => RDKafkaLogLevel::Error,
        KafkaLogLevel::Warning => RDKafkaLogLevel::Warning,
        KafkaLogLevel::Notice => RDKafkaLogLevel::Notice,
        KafkaLogLevel::Info => RDKafkaLogLevel::Info,
        KafkaLogLevel::Debug => RDKafkaLogLevel::Debug,
    }
}

/// If `e` is an error of type `RDKafkaErrorCode::Fatal`, replace
/// it with the result of calling `client.fatal_error()` (which
/// should return the actual cause of the failure).  Otherwise,
/// returns `e`.  The first element of the returned tuple is
/// `true` if `e` is a fatal error.
///
/// The [rd_kafka_fatal_error] documentation says:
///
///    This function is to be used with the Idempotent Producer and `error_cb`
///    to detect fatal errors.
///
///    Generally all errors raised by `error_cb` are to be considered
///    informational and temporary, the client will try to recover from all
///    errors in a graceful fashion (by retrying, etc).
///
///    However, some errors should logically be considered fatal to retain
///    consistency; in particular a set of errors that may occur when using the
///    Idempotent Producer and the in-order or exactly-once producer guarantees
///    can't be satisfied.
///
/// [rd_kafka_fatal_error]: https://docs.confluent.io/platform/current/clients/librdkafka/html/rdkafka_8h.html#a44c976534da6f3877cc514826c71607c
pub(crate) fn refine_kafka_error<C>(client: &KafkaClient<C>, e: KafkaError) -> (bool, AnyError)
where
    C: ClientContext,
{
    match e.rdkafka_error_code() {
        Some(RDKafkaErrorCode::Fatal) => {
            if let Some((_errcode, errstr)) = client.fatal_error() {
                (true, AnyError::msg(errstr))
            } else {
                (true, AnyError::from(e))
            }
        }
        None | Some(_) => (false, AnyError::from(e)),
    }
}

/// Saves the PEM file to `current_dir()/[FILE-HASH-suffix].pem`
fn save_pem_file(pem: &str, suffix: &str) -> AnyResult<PathBuf> {
    let mut path = std::env::current_dir()?;

    // hash the pem key for file name
    let hash = sha2::Sha256::new().chain_update(pem).finalize();
    let s = format!("{hash:x}-{suffix}");

    path.push(&s);
    path.set_extension("pem");

    let file = std::fs::File::create(&path)?;
    let mut buf = std::io::BufWriter::new(file);

    // write the pem keys to the file
    buf.write_all(pem.as_bytes())?;
    buf.flush()?;

    Ok(path)
}

/// A workaround against <https://github.com/confluentinc/librdkafka/issues/3225>
pub(crate) trait PemToLocation {
    fn pem_to_location(&mut self, endpoint_name: &str) -> AnyResult<()>;
}

impl PemToLocation for rdkafka::ClientConfig {
    fn pem_to_location(&mut self, endpoint_name: &str) -> AnyResult<()> {
        const KEY: &str = "ssl.certificate.pem";

        let Some(ssl_cert_pem) = self.get(KEY) else {
            return Ok(());
        };

        let file = save_pem_file(ssl_cert_pem, endpoint_name)?;
        self.remove(KEY);

        self.set(
            "ssl.certificate.location",
            file.to_str().expect(
                "failed to convert file name to str while saving \
ssl.certificate.pem to file, this should not happen, \
please create an issue at: https://github.com/feldera/feldera/issues",
            ),
        );

        Ok(())
    }
}

/// Captures and redirect log messages during tests.
///
/// The Rust unit test framework captures log messages during tests and, in some
/// cases, prints them later associated with the particular test.  It does this
/// OK in most cases, but one of the cases it does not handle is output from
/// threads created by anything other than `std::thread` primitives.  This
/// includes the thread created by librdkafka.  If we log anything from a
/// context callback, then it goes directly to stderr, bypassing the unit test
/// framework.  This makes it hard to read the unit test output and hard to
/// attribute messages to particular tests.
///
/// `DeferredLogging` provides a way to capture log messages emitted by the unit
/// tests.  A context can instantiate `DeferredLogging` and use
/// `DeferredLogging::with_deferred_logging` to wrap calls to librdkafka
/// functions that are likely to emit log messages.  This can be specific calls
/// instead of every call, since we know what message the unit tests actually
/// provoke.
///
/// When tests are disabled, this framework compiles to nothing.
#[cfg(any(test, feature = "testing"))]
pub(crate) struct DeferredLogging(Mutex<Option<Vec<(RDKafkaLogLevel, String, String)>>>);

#[cfg(any(test, feature = "testing"))]
impl DeferredLogging {
    pub fn new() -> Self {
        Self(Mutex::new(None))
    }

    /// Calls `f`, capturing log messages that occur during the call, and then
    /// logging them in the current thread.
    pub fn with_deferred_logging<F, R>(&self, f: F) -> R
    where
        F: Fn() -> R,
    {
        *self.0.lock().unwrap() = Some(Vec::new());
        let r = f();
        for (level, fac, message) in self.0.lock().unwrap().take().unwrap().drain(..) {
            tracing::info!("{level:?} {fac} {message}");
        }
        r
    }

    /// Logs the message in the usual way, or captures it for later logging if
    /// we're running inside `Self::with_deferred_logging`.
    ///
    /// This is meant to be used to implement `ClientContext::log()`.
    pub fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        if let Some(ref mut deferred_logging) = self.0.lock().unwrap().as_mut() {
            deferred_logging.push((level, fac.into(), log_message.into()))
        } else {
            Self::default_log(level, fac, log_message)
        }
    }
}

#[cfg(not(any(test, feature = "testing")))]
pub(crate) struct DeferredLogging;

#[cfg(not(any(test, feature = "testing")))]
impl DeferredLogging {
    pub fn new() -> Self {
        Self
    }

    pub fn with_deferred_logging<F, R>(&self, f: F) -> R
    where
        F: Fn() -> R,
    {
        f()
    }

    pub fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        Self::default_log(level, fac, log_message)
    }
}

impl DeferredLogging {
    // This is a copy of the default implementation of [`ClientContext::log`].
    fn default_log(level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        match level {
            RDKafkaLogLevel::Emerg
            | RDKafkaLogLevel::Alert
            | RDKafkaLogLevel::Critical
            | RDKafkaLogLevel::Error => {
                tracing::error!(target: "librdkafka", "librdkafka: {} {}", fac, log_message)
            }
            RDKafkaLogLevel::Warning => {
                tracing::warn!(target: "librdkafka", "librdkafka: {} {}", fac, log_message)
            }
            RDKafkaLogLevel::Notice => {
                tracing::info!(target: "librdkafka", "librdkafka: {} {}", fac, log_message)
            }
            RDKafkaLogLevel::Info => {
                tracing::info!(target: "librdkafka", "librdkafka: {} {}", fac, log_message)
            }
            RDKafkaLogLevel::Debug => {
                tracing::debug!(target: "librdkafka", "librdkafka: {} {}", fac, log_message)
            }
        }
    }
}

pub fn build_headers(headers: &Vec<KafkaHeader>) -> OwnedHeaders {
    let mut result = OwnedHeaders::new_with_capacity(headers.len());

    for header in headers {
        result = result.insert(Header {
            key: &header.key,
            value: header.value.as_ref().map(|val| val.0.as_bytes()),
        });
    }

    result
}

/// A produce call that librdkafka refused for a reason other than a full
/// queue. The exactly-once sink reads the Kafka error to decide whether the
/// open transaction must be aborted.
#[derive(Debug)]
pub(crate) struct SendError {
    pub topic: String,
    pub error: KafkaError,
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "error sending Kafka message to topic '{}': {}",
            self.topic, self.error
        )
    }
}

impl std::error::Error for SendError {
    // `Display` prints the Kafka error already. Returning it here too would
    // make `{:#}` print it twice.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        None
    }
}

/// Hands `record` to `producer`, waiting out a full producer queue.
///
/// The wait is unbounded, so it ends on `shutdown`: this runs on the
/// controller's output thread, a DBSP aux thread that `RuntimeHandle::kill`
/// joins, and a queue that a down broker keeps full would otherwise hold the
/// teardown open for as long as the broker stays down.
///
/// Returns the time spent waiting, zero when the queue had room. `on_wait`
/// receives the cumulative wait after each attempt, including the final
/// attempt on success or failure, so metrics include interrupted waits.
pub fn kafka_send<T1, T2, C>(
    producer: &ThreadedProducer<C>,
    topic: &str,
    mut record: BaseRecord<T1, T2, C::DeliveryOpaque>,
    shutdown: &CancellationToken,
    on_wait: &mut dyn FnMut(Duration),
) -> AnyResult<Duration>
where
    T1: ToBytes + ?Sized,
    T2: ToBytes + ?Sized,
    C: ProducerContext,
{
    let mut polling_interval = Duration::from_micros(10);
    let mut start: Option<Instant> = None;

    loop {
        let result = producer.send(record);
        if let Some(start) = start {
            on_wait(start.elapsed());
        }
        match result {
            Ok(()) => return Ok(start.map(|start| start.elapsed()).unwrap_or_default()),
            Err((e, r)) => match e {
                KafkaError::MessageProduction(e) if is_retriable_send_error(e) => {
                    // Start timing after the first error.
                    let start = *start.get_or_insert_with(Instant::now);
                    record = r;

                    if shutdown.is_cancelled() {
                        bail!(
                            "gave up sending a message to Kafka topic '{topic}' after {:?} because the pipeline is shutting down (error: {e})",
                            start.elapsed()
                        );
                    }

                    // Start warning after hitting max polling interval
                    if polling_interval >= MAX_POLLING_INTERVAL {
                        warn!(
                            "Attempts to send a message to Kafka topic '{}' have failed for {:?}, will keep retrying (error: {e})",
                            &topic,
                            start.elapsed()
                        );
                    }

                    sleep(polling_interval);
                    if polling_interval < MAX_POLLING_INTERVAL {
                        polling_interval = min(polling_interval * 2, MAX_POLLING_INTERVAL);
                    }
                }
                _ => {
                    return Err(SendError {
                        topic: topic.to_owned(),
                        error: e,
                    }
                    .into());
                }
            },
        }
    }
}

fn is_retriable_send_error(error: RDKafkaErrorCode) -> bool {
    error == RDKafkaErrorCode::QueueFull
}

fn is_oauthbearer(config: &BTreeMap<String, String>) -> bool {
    config
        .get("sasl.mechanism")
        .is_some_and(|s| s.eq_ignore_ascii_case("OAUTHBEARER"))
}

/// Which identity provider mints SASL/OAUTHBEARER tokens for a Kafka client,
/// as determined by the connector configuration alone.
///
/// Kept separate from [`OauthbearerAuth`] so that validating a configuration
/// needs no credentials and no network access.
#[derive(Debug, Eq, PartialEq)]
enum OauthbearerProvider {
    /// No OAUTHBEARER configuration.
    None,
    /// Mint an AWS Signature V4 token for AWS MSK.
    AwsMsk {
        /// Region to mint for.
        region: String,
    },
    /// Mint a Google OAuth2 access token for GCP Managed Service for Apache
    /// Kafka, from Application Default Credentials.
    Gcp,
}

/// An OAUTHBEARER identity provider together with the credentials it needs,
/// resolved once when the connector starts.
enum OauthbearerAuth {
    /// No OAUTHBEARER configuration.
    None,
    /// Mint an AWS Signature V4 token for AWS MSK.
    AwsMsk {
        /// Region to mint for.
        region: String,
    },
    /// Mint a Google OAuth2 access token for GCP Managed Service for Apache
    /// Kafka.
    Gcp {
        /// Identity to advertise in the token's `sub` claim.
        principal: String,

        /// Source of access tokens. It hands back an unexpired token without
        /// contacting Google, so refreshes are usually cheap.
        token_source: Arc<dyn GcpTokenSource>,
    },
}

/// Decides which OAUTHBEARER identity provider a Kafka client should use, and
/// validates that its required configuration is present.
fn resolve_oauthbearer_provider(
    kafka_options: &BTreeMap<String, String>,
    oauth_provider: Option<KafkaOauthProvider>,
    region: Option<String>,
) -> AnyResult<OauthbearerProvider> {
    if !is_oauthbearer(kafka_options) {
        return Ok(OauthbearerProvider::None);
    }

    match oauth_provider.unwrap_or_default() {
        KafkaOauthProvider::Gcp => Ok(OauthbearerProvider::Gcp),
        KafkaOauthProvider::Aws => {
            // Try to load the region from the environment, but if it isn't set,
            // load it from the configuration.
            // If both are none, return an error.
            let region = TOKIO
                .block_on(async {
                    aws_config::load_from_env().await.region().and_then(|r| {
                        let s = r.to_string();
                        if s.trim().is_empty() { None } else { Some(s) }
                    })
                })
                .or(region)
                .ok_or_else(|| anyhow!(
                    "sasl.mechanism is set to OAUTHBEARER, but no AWS region is set and no other \
                     `oauth_provider` is configured. Consider setting the environment variable \
                     `AWS_REGION` or the `region` field to authenticate to AWS MSK, or setting \
                     `oauth_provider` to `gcp` to authenticate to GCP Managed Service for Apache \
                     Kafka using Application Default Credentials."
                ))?;

            if region.trim().is_empty() {
                bail!("region is empty, region must be set to connect to AWS MSK");
            }

            Ok(OauthbearerProvider::AwsMsk { region })
        }
    }
}

/// Resolves which OAUTHBEARER identity provider a Kafka client should use,
/// and acquires the credentials it needs.
fn resolve_oauthbearer_auth(
    kafka_options: &BTreeMap<String, String>,
    oauth_provider: Option<KafkaOauthProvider>,
    region: Option<String>,
) -> AnyResult<OauthbearerAuth> {
    match resolve_oauthbearer_provider(kafka_options, oauth_provider, region)? {
        OauthbearerProvider::None => Ok(OauthbearerAuth::None),
        OauthbearerProvider::AwsMsk { region } => Ok(OauthbearerAuth::AwsMsk { region }),
        OauthbearerProvider::Gcp => TOKIO.block_on(resolve_gcp_auth()),
    }
}

/// OAuth2 scope requested when minting a Google OAuth2 access token for GCP
/// Managed Service for Apache Kafka.
const GCP_OAUTH_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";

/// Header segment of the token envelope built by [`gcp_kafka_token`].
const GCP_TOKEN_HEADER: &str = r#"{"typ":"JWT","alg":"GOOG_OAUTH2_TOKEN"}"#;

/// `scope` claim in the token envelope.  It names the service being accessed,
/// so it is this fixed string rather than [`GCP_OAUTH_SCOPE`].
const GCP_TOKEN_SCOPE_CLAIM: &str = "kafka";

/// Environment variable that supplies the principal to authenticate as,
/// overriding the one derived from the credentials.  Google's own Kafka client
/// reads the same variable.
const GCP_PRINCIPAL_ENV_VAR: &str = "GOOGLE_MANAGED_KAFKA_AUTH_PRINCIPAL";

/// Resolves Application Default Credentials into a token source and a
/// principal, so that bad credentials fail when the connector starts rather
/// than at the first token refresh.
///
/// Credentials come from a service account key or user credentials file (e.g.
/// as set up by `gcloud auth application-default login`), or, failing that,
/// the GKE metadata server (which supplies credentials automatically under
/// Workload Identity).
async fn resolve_gcp_auth() -> AnyResult<OauthbearerAuth> {
    let project = gcp_project()
        .await
        .map_err(|e| anyhow!("failed to resolve Google Application Default Credentials: {e}"))?;
    // Build the token source before resolving the principal, so that
    // credentials this build cannot use at all report that, rather than the
    // missing-principal error they would also provoke.
    let config = GcpAuthConfig::default().with_scopes(&[GCP_OAUTH_SCOPE]);
    let token_source = create_token_source_from_project(&project, config)
        .await
        .map_err(|e| anyhow!("failed to create Google OAuth2 token source: {e}"))?;
    let principal = resolve_gcp_principal(&project).await?;

    Ok(OauthbearerAuth::Gcp {
        principal,
        token_source: Arc::from(token_source),
    })
}

/// Determines the principal to authenticate as.  GCP Managed Service for
/// Apache Kafka requires one, and rejects a token whose `sub` claim is empty.
///
/// Only service account credentials and the metadata server name their
/// principal; for anything else, including the user credentials written by
/// `gcloud auth application-default login`, the caller must supply it through
/// [`GCP_PRINCIPAL_ENV_VAR`].
async fn resolve_gcp_principal(project: &GcpProject) -> AnyResult<String> {
    if let Ok(principal) = std::env::var(GCP_PRINCIPAL_ENV_VAR)
        && !principal.trim().is_empty()
    {
        return Ok(principal);
    }

    match project {
        GcpProject::FromFile(credentials) => credentials
            .client_email
            .clone()
            .filter(|email| !email.trim().is_empty())
            .ok_or_else(|| {
                anyhow!(
                    "Google Application Default Credentials of type `{}` do not name a principal, \
                     which GCP Managed Service for Apache Kafka requires. Set the \
                     `{GCP_PRINCIPAL_ENV_VAR}` environment variable to the principal to \
                     authenticate as, or use service account credentials.",
                    credentials.tp
                )
            }),
        GcpProject::FromMetadataServer(_) => {
            let email = google_cloud_metadata::email("default").await.map_err(|e| {
                anyhow!(
                    "failed to read the default service account email from the GCE metadata \
                     server, which GCP Managed Service for Apache Kafka requires as a principal: \
                     {e}. Consider setting the `{GCP_PRINCIPAL_ENV_VAR}` environment variable \
                     instead."
                )
            })?;
            if email.trim().is_empty() {
                bail!(
                    "the GCE metadata server reported an empty default service account email, \
                     but GCP Managed Service for Apache Kafka requires a principal. Consider \
                     setting the `{GCP_PRINCIPAL_ENV_VAR}` environment variable instead."
                );
            }
            Ok(email)
        }
    }
}

/// Wraps a Google OAuth2 access token in the envelope that GCP Managed Service
/// for Apache Kafka requires: three dot-joined base64url segments, shaped like
/// a JWT but carrying the access token where a signature would go.  The broker
/// rejects a bare access token.
///
/// `expires_at` and `issued_at` are Unix timestamps in seconds.
///
/// Google's own Kafka client builds the same string; see
/// <https://github.com/googleapis/managedkafka/blob/main/kafka-java-auth/src/main/java/com/google/cloud/hosted/kafka/auth/GcpLoginCallbackHandler.java>.
fn gcp_kafka_token(access_token: &str, principal: &str, expires_at: i64, issued_at: i64) -> String {
    let claims = serde_json::json!({
        "exp": expires_at,
        "iat": issued_at,
        "scope": GCP_TOKEN_SCOPE_CLAIM,
        "sub": principal,
    })
    .to_string();

    format!(
        "{}.{}.{}",
        BASE64_URL_SAFE_NO_PAD.encode(GCP_TOKEN_HEADER),
        BASE64_URL_SAFE_NO_PAD.encode(claims),
        BASE64_URL_SAFE_NO_PAD.encode(access_token)
    )
}

/// Number of seconds since the Unix epoch.
fn unix_now_secs() -> AnyResult<i64> {
    Ok(SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(|e| anyhow!("system clock is set before the Unix epoch: {e}"))?
        .as_secs() as i64)
}

/// Mints a token for GCP Managed Service for Apache Kafka.
async fn fetch_gcp_oauthbearer_token(
    principal: &str,
    token_source: &Arc<dyn GcpTokenSource>,
) -> AnyResult<OAuthToken> {
    let token = token_source
        .token()
        .await
        .map_err(|e| anyhow!("failed to obtain Google OAuth2 access token: {e}"))?;
    let expires_at = token
        .expiry
        .ok_or_else(|| anyhow!("Google OAuth2 access token response is missing an expiry time"))?
        .unix_timestamp();

    Ok(OAuthToken {
        token: gcp_kafka_token(&token.access_token, principal, expires_at, unix_now_secs()?),
        principal_name: principal.to_string(),
        lifetime_ms: expires_at * 1000,
    })
}

fn generate_oauthbearer_token(auth: &OauthbearerAuth) -> Result<OAuthToken, Box<dyn Error>> {
    match auth {
        OauthbearerAuth::None => Ok(OAuthToken {
            token: "".to_string(),
            principal_name: "".to_string(),
            lifetime_ms: i64::MAX,
        }),
        OauthbearerAuth::AwsMsk { region } => {
            let (token, expiration_time_ms) = TOKIO.block_on(async {
                generate_auth_token(aws_types::region::Region::new(region.clone())).await
            })?;

            Ok(OAuthToken {
                token,
                principal_name: "".to_string(),
                lifetime_ms: expiration_time_ms,
            })
        }
        OauthbearerAuth::Gcp {
            principal,
            token_source,
        } => Ok(TOKIO.block_on(fetch_gcp_oauthbearer_token(principal, token_source))?),
    }
}

fn buffered_bytes(statistics: &Statistics) -> u64 {
    let mut bytes = 0;
    for topic in statistics.topics.values() {
        for partition in topic.partitions.values() {
            bytes += partition.msgq_bytes + partition.xmit_msgq_bytes + partition.fetchq_size;
        }
    }
    bytes
}

/// The output endpoints refuse an option that runs a command or loads code,
/// before they create a Kafka client.
#[cfg(test)]
mod forbidden_option_tests {
    use super::{KafkaFtOutputEndpoint, KafkaOutputEndpoint};
    use feldera_types::transport::kafka::{KafkaOutputConfig, KafkaOutputFtConfig};
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    /// An output configuration for a topic and a broker that does not answer,
    /// with GSSAPI, so that librdkafka runs the kinit command when it creates
    /// a client.
    ///
    /// Deserialization refuses the options under test, so the test sets them
    /// on the deserialized configuration, to reach the endpoints' own checks.
    fn config() -> KafkaOutputConfig {
        serde_json::from_value(json!({
            "topic": "t",
            "bootstrap.servers": "127.0.0.1:1",
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanisms": "GSSAPI",
        }))
        .unwrap()
    }

    /// Each option that the endpoints must refuse, with a value.
    fn refused_options(marker: &str) -> Vec<(&'static str, String)> {
        // The list is written out, so that dropping an option from
        // `FORBIDDEN_KAFKA_OPTIONS` fails the test.
        let mut options: Vec<_> = [
            "sasl.kerberos.kinit.cmd",
            "plugin.library.paths",
            "ssl.engine.location",
            "ssl.engine.id",
            "ssl.providers",
            "ut_handle_ProduceResponse",
        ]
        .into_iter()
        .map(|option| (option, "x".to_string()))
        .collect();
        // librdkafka's default `sasl.kerberos.kinit.cmd` puts these values into
        // a shell command.
        options.push(("sasl.kerberos.principal", format!("x; touch {marker} #")));
        options.push(("sasl.kerberos.keytab", format!("$(touch {marker})")));
        options
    }

    #[test]
    fn output_endpoints_reject_forbidden_options() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("ran").display().to_string();
        // Without GSSAPI, client creation fails before librdkafka runs a
        // command, and the marker check below proves nothing.
        let features = rdkafka::ClientConfig::new()
            .create_native_config()
            .unwrap()
            .get("builtin.features")
            .unwrap();
        assert!(
            features.split(',').any(|f| f == "sasl_gssapi"),
            "{features}"
        );
        for (option, value) in refused_options(&marker) {
            let option_map = BTreeMap::from([(option.to_string(), value)]);
            let mut nonft = config();
            nonft.kafka_options.extend(option_map.clone());
            let error =
                KafkaOutputEndpoint::new(nonft, "o", CancellationToken::new(), Arc::default())
                    .err()
                    .unwrap_or_else(|| panic!("{option} accepted"));
            assert!(
                format!("{error:#}").contains(&format!("Kafka option {option:?}")),
                "{option}: {error:#}"
            );

            let mut in_options = config();
            in_options.kafka_options.extend(option_map.clone());
            let mut in_producer = config();
            in_producer.fault_tolerance = Some(KafkaOutputFtConfig {
                producer_options: option_map.clone(),
                ..Default::default()
            });
            let mut in_consumer = config();
            in_consumer.fault_tolerance = Some(KafkaOutputFtConfig {
                consumer_options: option_map,
                ..Default::default()
            });
            for config in [in_options, in_producer, in_consumer] {
                let error = KafkaFtOutputEndpoint::new(
                    config,
                    CancellationToken::new(),
                    None,
                    Arc::default(),
                )
                .err()
                .unwrap_or_else(|| panic!("{option} accepted"));
                assert!(
                    format!("{error:#}").contains(&format!("Kafka option {option:?}")),
                    "{option}: {error:#}"
                );
            }
        }
        // librdkafka runs the kinit command once, synchronously, while it
        // creates a GSSAPI client, so a value that got through would already
        // have made the marker.
        assert!(!std::path::Path::new(&marker).exists(), "a command ran");
    }
}

#[cfg(test)]
mod send_tests {
    use super::{MAX_POLLING_INTERVAL, kafka_send};
    use rdkafka::ClientConfig;
    use rdkafka::producer::{BaseRecord, DefaultProducerContext, ThreadedProducer};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, mpsc};
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    /// `kafka_send` gives up its wait on a full producer queue once the
    /// pipeline goes down.
    ///
    /// The wait is otherwise unbounded, and it runs on the controller's output
    /// thread, a DBSP aux thread that `RuntimeHandle::kill` joins.  A broker
    /// that stays down keeps the queue full, so waiting it out holds the
    /// teardown open for as long as the broker is gone.
    ///
    /// No broker is involved: nothing listens on the configured address, so
    /// the one message the queue holds never leaves it.
    #[test]
    fn a_shutdown_ends_a_full_queue_wait() {
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", "127.0.0.1:1");
        config.set("queue.buffering.max.messages", "1");
        let producer: Arc<ThreadedProducer<DefaultProducerContext>> =
            Arc::new(config.create().expect("failed to create Kafka producer"));

        let shutdown = CancellationToken::new();
        kafka_send(
            &producer,
            "test_topic",
            BaseRecord::<(), [u8], ()>::to("test_topic").payload(b"first".as_slice()),
            &shutdown,
            &mut |_| {},
        )
        .expect("the first message must fit in the queue");

        // Send from a thread of its own, so that a regression fails this test
        // rather than hanging the whole run.
        let sending_producer = producer.clone();
        let sending_shutdown = shutdown.clone();
        let (done, send_returned) = mpsc::channel();
        let reported_wait = Arc::new(AtomicU64::new(0));
        let sending_wait = reported_wait.clone();
        let sender = std::thread::spawn(move || {
            let result = kafka_send(
                &sending_producer,
                "test_topic",
                BaseRecord::<(), [u8], ()>::to("test_topic").payload(b"second".as_slice()),
                &sending_shutdown,
                &mut |waited| {
                    sending_wait.store(waited.as_micros() as u64, Ordering::Release);
                },
            );
            let _ = done.send(result.err());
        });

        assert!(
            send_returned.recv_timeout(MAX_POLLING_INTERVAL).is_err(),
            "a full queue must make `kafka_send` wait"
        );
        assert!(
            reported_wait.load(Ordering::Acquire) > 0,
            "report an active wait"
        );

        shutdown.cancel();
        let error = send_returned
            .recv_timeout(Duration::from_secs(30))
            .expect("a shutdown must end the wait")
            .expect("a send that gave up must report an error");
        sender.join().unwrap();
        assert!(
            reported_wait.load(Ordering::Acquire) >= MAX_POLLING_INTERVAL.as_micros() as u64,
            "report the entire wait even when shutdown interrupts it"
        );

        assert!(
            error.to_string().contains("shutting down"),
            "unexpected error: {error}"
        );
    }
}

#[cfg(test)]
mod oauthbearer_tests {
    use super::{
        GCP_PRINCIPAL_ENV_VAR, GCP_TOKEN_HEADER, GcpProject, KafkaOauthProvider,
        OauthbearerProvider, TOKIO, gcp_kafka_token, resolve_gcp_principal,
        resolve_oauthbearer_provider,
    };
    use base64::{Engine as _, prelude::BASE64_URL_SAFE_NO_PAD};
    use std::collections::BTreeMap;

    fn oauthbearer_options() -> BTreeMap<String, String> {
        BTreeMap::from([("sasl.mechanism".to_string(), "OAUTHBEARER".to_string())])
    }

    /// Isolates the AWS region lookup from the environment: clears
    /// `AWS_REGION` and points the profile-file variables at paths that
    /// don't exist, so a developer's or CI machine's `~/.aws/config` can't
    /// make these tests flaky.
    fn clear_aws_region_env() {
        unsafe {
            std::env::remove_var("AWS_REGION");
            std::env::remove_var("AWS_DEFAULT_REGION");
            std::env::remove_var("AWS_PROFILE");
            std::env::set_var("AWS_CONFIG_FILE", "/nonexistent-feldera-test-aws-config");
            std::env::set_var(
                "AWS_SHARED_CREDENTIALS_FILE",
                "/nonexistent-feldera-test-aws-credentials",
            );
        }
    }

    #[test]
    fn non_oauthbearer_mechanism_is_ignored() {
        let options = BTreeMap::from([("sasl.mechanism".to_string(), "PLAIN".to_string())]);
        let provider =
            resolve_oauthbearer_provider(&options, Some(KafkaOauthProvider::Aws), None).unwrap();
        assert_eq!(provider, OauthbearerProvider::None);
    }

    #[test]
    fn gcp_provider_does_not_require_a_region() {
        let provider = resolve_oauthbearer_provider(
            &oauthbearer_options(),
            Some(KafkaOauthProvider::Gcp),
            None,
        )
        .unwrap();
        assert_eq!(provider, OauthbearerProvider::Gcp);
    }

    #[test]
    #[serial_test::serial]
    fn aws_provider_uses_the_configured_region_when_no_env_var_is_set() {
        clear_aws_region_env();

        let provider = resolve_oauthbearer_provider(
            &oauthbearer_options(),
            Some(KafkaOauthProvider::Aws),
            Some("us-east-1".to_string()),
        )
        .unwrap();
        assert_eq!(
            provider,
            OauthbearerProvider::AwsMsk {
                region: "us-east-1".to_string()
            }
        );
    }

    #[test]
    #[serial_test::serial]
    fn missing_provider_defaults_to_aws_for_backward_compatibility() {
        clear_aws_region_env();

        let provider = resolve_oauthbearer_provider(
            &oauthbearer_options(),
            None,
            Some("eu-west-1".to_string()),
        )
        .unwrap();
        assert_eq!(
            provider,
            OauthbearerProvider::AwsMsk {
                region: "eu-west-1".to_string()
            }
        );
    }

    #[test]
    #[serial_test::serial]
    fn aws_provider_without_a_region_is_an_error() {
        clear_aws_region_env();

        let result = resolve_oauthbearer_provider(
            &oauthbearer_options(),
            Some(KafkaOauthProvider::Aws),
            None,
        );
        assert!(result.is_err());
    }

    fn decode_segment(segment: &str) -> String {
        String::from_utf8(BASE64_URL_SAFE_NO_PAD.decode(segment).unwrap()).unwrap()
    }

    /// GCP Managed Kafka rejects a bare access token; it must arrive wrapped
    /// in a JWT-shaped envelope whose third segment is the access token.
    /// Reverting `gcp_kafka_token` to return `access_token` fails this test.
    #[test]
    fn gcp_token_wraps_the_access_token_in_an_envelope() {
        let token = gcp_kafka_token(
            "ya29.the-access-token",
            "svc@proj.iam.gserviceaccount.com",
            1_700_000_060,
            1_700_000_000,
        );

        let segments: Vec<&str> = token.split('.').collect();
        assert_eq!(segments.len(), 3, "expected three dot-joined segments");

        assert_eq!(decode_segment(segments[0]), GCP_TOKEN_HEADER);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&decode_segment(segments[1])).unwrap(),
            serde_json::json!({
                "exp": 1_700_000_060,
                "iat": 1_700_000_000,
                "scope": "kafka",
                "sub": "svc@proj.iam.gserviceaccount.com",
            })
        );
        assert_eq!(decode_segment(segments[2]), "ya29.the-access-token");
    }

    /// The segments must be base64url without padding: the standard alphabet
    /// and `=` padding both make the broker reject the token.  The UTF-8 bytes
    /// of this access token are `c3bfc3bf`, which standard base64 renders as
    /// `w7/Dvw==` -- differing from the expected value in both respects.
    #[test]
    fn gcp_token_segments_are_unpadded_base64url() {
        let token = gcp_kafka_token("\u{ff}\u{ff}", "svc@proj.iam.gserviceaccount.com", 1, 2);
        let access_token_segment = token.split('.').nth(2).unwrap();

        assert_eq!(access_token_segment, "w7_Dvw");
        assert!(!token.contains('='), "padding must be stripped: {token}");
    }

    /// The `sub` claim carries the principal, which the broker requires.
    #[test]
    fn gcp_token_carries_the_principal_in_the_sub_claim() {
        let token = gcp_kafka_token("access-token", "someone@example.com", 1, 2);
        let claims: serde_json::Value =
            serde_json::from_str(&decode_segment(token.split('.').nth(1).unwrap())).unwrap();
        assert_eq!(claims["sub"], "someone@example.com");
    }

    fn service_account_credentials(client_email: Option<&str>) -> GcpProject {
        let mut json = serde_json::json!({"type": "service_account"});
        if let Some(client_email) = client_email {
            json["client_email"] = client_email.into();
        }
        GcpProject::FromFile(Box::new(serde_json::from_value(json).unwrap()))
    }

    fn clear_gcp_principal_env() {
        unsafe { std::env::remove_var(GCP_PRINCIPAL_ENV_VAR) };
    }

    #[test]
    #[serial_test::serial]
    fn principal_comes_from_the_service_account_email() {
        clear_gcp_principal_env();

        let project = service_account_credentials(Some("svc@proj.iam.gserviceaccount.com"));
        let principal = TOKIO.block_on(resolve_gcp_principal(&project)).unwrap();
        assert_eq!(principal, "svc@proj.iam.gserviceaccount.com");
    }

    /// User credentials, as written by `gcloud auth application-default
    /// login`, name no principal, so the broker's requirement can only be met
    /// through the environment variable.
    #[test]
    #[serial_test::serial]
    fn credentials_without_a_principal_are_an_error_naming_the_env_var() {
        clear_gcp_principal_env();

        let project = GcpProject::FromFile(Box::new(
            serde_json::from_value(serde_json::json!({"type": "authorized_user"})).unwrap(),
        ));
        let error = TOKIO
            .block_on(resolve_gcp_principal(&project))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(GCP_PRINCIPAL_ENV_VAR),
            "error should name the environment variable: {error}"
        );
    }

    #[test]
    #[serial_test::serial]
    fn env_var_overrides_the_credentials_principal() {
        unsafe { std::env::set_var(GCP_PRINCIPAL_ENV_VAR, "override@example.com") };

        let project = service_account_credentials(Some("svc@proj.iam.gserviceaccount.com"));
        let principal = TOKIO.block_on(resolve_gcp_principal(&project)).unwrap();

        clear_gcp_principal_env();
        assert_eq!(principal, "override@example.com");
    }

    /// An empty variable must not shadow a principal the credentials name.
    #[test]
    #[serial_test::serial]
    fn empty_env_var_falls_back_to_the_credentials_principal() {
        unsafe { std::env::set_var(GCP_PRINCIPAL_ENV_VAR, "") };

        let project = service_account_credentials(Some("svc@proj.iam.gserviceaccount.com"));
        let principal = TOKIO.block_on(resolve_gcp_principal(&project)).unwrap();

        clear_gcp_principal_env();
        assert_eq!(principal, "svc@proj.iam.gserviceaccount.com");
    }
}

#[cfg(test)]
mod client_creation_error_tests {
    use super::{client_creation_error, producer_creation_error};
    use rdkafka::ClientConfig;
    use rdkafka::consumer::BaseConsumer;

    /// A rejected option is named, its value is not: it can be a credential.
    #[test]
    fn rejected_option_value_stays_out_of_the_error() {
        let error = ClientConfig::new()
            .set("security.protocol", "hunter2-not-a-protocol")
            .create::<BaseConsumer>()
            .err()
            .expect("librdkafka rejects the value");
        let text = client_creation_error(error).to_string();
        assert!(!text.contains("hunter2"), "value in error: {text}");
        assert!(text.contains("security.protocol"), "option missing: {text}");
    }

    /// A rejected value of a few bytes, common in development setups, is
    /// quoted by librdkafka and stays out as well.
    #[test]
    fn short_rejected_value_stays_out_of_the_error() {
        for value in ["pw", "on", "1"] {
            let error = ClientConfig::new()
                .set("security.protocol", value)
                .create::<BaseConsumer>()
                .err()
                .expect("librdkafka rejects the value");
            let text = client_creation_error(error).to_string();
            assert!(
                !text.contains(&format!("\"{value}\"")),
                "value in error: {text}"
            );
            assert!(text.contains("security.protocol"), "option missing: {text}");
        }
    }

    /// The producer error keeps its cause in its own text, which is what a
    /// serialized error carries.
    #[test]
    fn producer_error_keeps_the_rejected_option_name() {
        let error = ClientConfig::new()
            .set("security.protocol", "hunter2-not-a-protocol")
            .create::<BaseConsumer>()
            .err()
            .expect("librdkafka rejects the value");
        let text = producer_creation_error(error).to_string();
        assert!(
            text.starts_with("error creating Kafka producer: "),
            "{text}"
        );
        assert!(text.contains("security.protocol"), "option missing: {text}");
        assert!(!text.contains("hunter2"), "value in error: {text}");
    }
}
