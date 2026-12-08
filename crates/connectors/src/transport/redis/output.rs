use crate::tls::{
    parse_certs, parse_private_key, resolve_ca_pem, resolve_chain_pem, resolve_client_cert_pem,
    resolve_client_key_pem,
};
use anyhow::{Result as AnyResult, anyhow};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::transport::{OutputBatchType, OutputEndpoint, OutputEndpointCallbacks};
use feldera_adapterlib::utils::backoff::calculate_backoff_delay;
use feldera_types::adapter_stats::ConnectorHealth;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::{redis::RedisOutputConfig, tls::TlsConfig};
use redis::{
    Client, ClientTlsConfig, Connection, ConnectionInfo, Pipeline, RedisError, RetryMethod,
    TlsCertificates,
};
use std::str::FromStr;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{info_span, span::EnteredSpan, warn};

/// How often a wait between retries checks for shutdown.
const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Handles output to Redis.
///
/// The endpoint writes each batch as one transaction on one long-lived
/// connection, and opens a new connection only after an error. A pool would
/// not help: the controller calls the endpoint from one thread, one batch at a
/// time.
///
/// Waits between retries end when the pipeline stops. An attempt that is in
/// progress can delay the stop by up to the configured `timeout`.
pub struct RedisOutputEndpoint {
    /// Redacts secrets in the errors that the endpoint reports.
    redactor: Arc<SecretRedactor>,
    client: Client,
    max_retries: Option<u32>,
    timeout: Duration,
    /// `ControllerInner::shutdown_token`, which ends the retries when the
    /// pipeline stops.
    shutdown: CancellationToken,
    /// `None` before `connect` and after an error.
    connection: Option<Connection>,
    pipeline: Option<Pipeline>,
    callbacks: Option<Arc<dyn OutputEndpointCallbacks>>,
    /// Whether the last health report was unhealthy.
    unhealthy: bool,
}

impl RedisOutputEndpoint {
    pub fn new(
        config: RedisOutputConfig,
        endpoint_name: &str,
        shutdown: CancellationToken,
        redactor: Arc<SecretRedactor>,
    ) -> AnyResult<Self> {
        let diagnostic = |e| ConnectorDiagnostic::from_anyhow(e, &redactor);
        config
            .validate()
            .map_err(|e| anyhow!("invalid Redis output configuration: {e}"))
            .map_err(diagnostic)?;
        let info = ConnectionInfo::from_str(&config.connection_string)
            .map_err(|e| anyhow!("error parsing Redis connection string: {e}"))
            .map_err(diagnostic)?;
        // The certificates are read and checked once, when the endpoint is
        // made, and the client keeps them for each connection.
        let certificates = tls_certificates(&config.tls, endpoint_name).map_err(diagnostic)?;
        let client = match certificates {
            Some(certificates) => Client::build_with_tls(info, certificates),
            None => Client::open(info),
        }
        .map_err(|e| anyhow!("error creating the Redis client: {e}"))
        .map_err(diagnostic)?;
        let timeout = config.timeout();
        if timeout.is_zero() {
            return Err(ConnectorDiagnostic::fixed(
                "redis_output: `timeout` must be greater than 0",
            )
            .into());
        }
        Ok(Self {
            redactor,
            client,
            max_retries: config.max_retries,
            timeout,
            shutdown,
            connection: None,
            pipeline: None,
            callbacks: None,
            unhealthy: false,
        })
    }

    /// The client of the endpoint, for tests that connect as it does.
    #[cfg(test)]
    fn client(&self) -> &Client {
        &self.client
    }

    pub fn span(&self) -> EnteredSpan {
        info_span!(
            "redis_output",
            ft = false,
            config = self.client.get_connection_info().addr.to_string()
        )
        .entered()
    }

    /// Opens a connection with the configured time limits.
    fn open(&self) -> Result<Connection, RedisError> {
        let connection = self.client.get_connection_with_timeout(self.timeout)?;
        // redis-rs removes the time limits after it connects. Without them, a
        // connection that a network device dropped without notice blocks a
        // read for as long as the operating system keeps the socket open.
        connection.set_read_timeout(Some(self.timeout))?;
        connection.set_write_timeout(Some(self.timeout))?;
        Ok(connection)
    }

    /// Makes one attempt to run `pipeline`, and connects first if necessary.
    fn write(&mut self, pipeline: &Pipeline) -> Result<(), RedisError> {
        let connection = match self.connection.take() {
            Some(connection) => connection,
            None => self.open()?,
        };
        pipeline.exec(self.connection.insert(connection))
    }

    /// Reports `failure` as unhealthy, or `None` as healthy. Does not report
    /// healthy again if it is already the last report.
    fn report_health(&mut self, failure: Option<&str>) {
        if failure.is_none() && !self.unhealthy {
            return;
        }
        if let Some(callbacks) = &self.callbacks {
            callbacks.update_connector_health(match failure {
                Some(description) => ConnectorHealth::unhealthy(description),
                None => ConnectorHealth::healthy(),
            });
        }
        self.unhealthy = failure.is_some();
    }
}

/// Returns whether to write the batch again on a new connection can succeed.
fn is_retryable(error: &RedisError) -> bool {
    match error.retry_method() {
        RetryMethod::Reconnect | RetryMethod::RetryImmediately | RetryMethod::WaitAndRetry => true,
        // The redirects come from Redis Cluster, which this connector does not
        // support. A retry gets the same redirect.
        _ => false,
    }
}

/// Waits `delay`, but stops early if the pipeline stops. Returns `false` if
/// the pipeline stops.
fn wait_unless_shutdown(shutdown: &CancellationToken, delay: Duration) -> bool {
    let mut remaining = delay;
    loop {
        if shutdown.is_cancelled() {
            return false;
        }
        if remaining.is_zero() {
            return true;
        }
        let slice = remaining.min(SHUTDOWN_POLL_INTERVAL);
        thread::sleep(slice);
        remaining -= slice;
    }
}

impl OutputEndpoint for RedisOutputEndpoint {
    fn connect(&mut self, callbacks: Arc<dyn OutputEndpointCallbacks>) -> anyhow::Result<()> {
        let _guard = self.span();
        self.callbacks = Some(callbacks);
        let connection = self
            .open()
            .map_err(|e| anyhow!("error connecting to the Redis server: {e}"))
            .map_err(|e| ConnectorDiagnostic::from_anyhow(e, &self.redactor))?;
        self.connection = Some(connection);
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    // Creates a [`redis::Pipeline`] that is atomic, so that every batch is
    // committed as a transaction.
    fn batch_start(
        &mut self,
        _step: feldera_adapterlib::transport::Step,
        _batch_type: OutputBatchType,
    ) -> AnyResult<()> {
        let mut pipeline = Pipeline::new();
        pipeline.atomic();
        self.pipeline = Some(pipeline);
        Ok(())
    }

    fn push_buffer(&mut self, _: &[u8]) -> anyhow::Result<()> {
        Err(ConnectorDiagnostic::fixed("redis: invalid format selected for redis connector").into())
    }

    fn push_key(
        &mut self,
        key: Option<&[u8]>,
        val: Option<&[u8]>,
        _: &[(&str, Option<&[u8]>)],
    ) -> anyhow::Result<()> {
        let _guard = self.span();

        let key =
            key.ok_or_else(|| ConnectorDiagnostic::fixed("cannot push empty key to redis"))?;

        let pipeline = self.pipeline.as_mut().ok_or_else(|| {
            ConnectorDiagnostic::fixed(
                "redis: trying to push data before pipeline is initialized: unreachable",
            )
        })?;

        if let Some(val) = val {
            pipeline.set(key, val);
        } else {
            pipeline.del(key);
        }

        Ok(())
    }

    // Executes the transaction, and retries it on a new connection after an
    // error that a retry can fix.
    fn batch_end(&mut self) -> AnyResult<()> {
        let _guard = self.span();

        let pipeline = self.pipeline.take().ok_or_else(|| {
            ConnectorDiagnostic::fixed("redis: batch_end called before batch_start: unreachable")
        })?;

        let count = pipeline.cmd_iter().count();
        if count == 0 {
            return Ok(());
        }

        let mut retries = 0;
        loop {
            let error = match self.write(&pipeline) {
                Ok(()) => {
                    self.report_health(None);
                    return Ok(());
                }
                Err(error) => error,
            };

            // After an error, the state of the connection is not known.
            self.connection = None;

            if !is_retryable(&error) {
                let message = format!(
                    "redis: failed to write a transaction of {count} updates with an error that a retry cannot fix; the updates are lost: {error}"
                );
                self.report_health(Some(&message));
                return Err(
                    ConnectorDiagnostic::from_anyhow(anyhow!(message), &self.redactor).into(),
                );
            }
            if self
                .max_retries
                .is_some_and(|max_retries| retries >= max_retries)
            {
                let message = format!(
                    "redis: failed to write a transaction of {count} updates after {retries} retries; the updates are lost. Make sure that the Redis server is available, or increase `max_retries`. Last error: {error}"
                );
                self.report_health(Some(&message));
                return Err(
                    ConnectorDiagnostic::from_anyhow(anyhow!(message), &self.redactor).into(),
                );
            }

            retries += 1;
            // The first retry usually only replaces a connection that the
            // server closed, so it does not wait.
            let delay = match retries {
                1 => Duration::ZERO,
                n => calculate_backoff_delay(n - 2),
            };
            let of_limit = self
                .max_retries
                .map_or_else(String::new, |max| format!(" of {max}"));
            warn!(
                "redis: failed to write a transaction of {count} updates: {error}; retry {retries}{of_limit} in {delay:?}"
            );
            if retries > 1 {
                self.report_health(Some(&format!(
                    "writing to Redis fails; retry {retries}{of_limit} starts in {delay:?}. Last error: {error}"
                )));
            }
            if !wait_unless_shutdown(&self.shutdown, delay) {
                return Err(ConnectorDiagnostic::from_anyhow(
                    anyhow!(
                        "redis: stopped writing a transaction of {count} updates because the pipeline is shutting down; the updates are lost"
                    ),
                    &self.redactor,
                )
                .into());
            }
        }
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

/// Reads and checks the certificates of the TLS options, which the redis
/// crate takes as PEM text.
///
/// Returns `None` if no option is set.
fn tls_certificates(tls: &TlsConfig, endpoint_name: &str) -> AnyResult<Option<TlsCertificates>> {
    if !tls.is_set() {
        return Ok(None);
    }

    let root_cert = resolve_ca_pem(tls, endpoint_name)?;
    if let Some(pem) = &root_cert {
        // The redis crate accepts a CA PEM without certificates.
        parse_certs(pem, "CA certificate")?;
    }

    let client_tls = match (
        resolve_client_cert_pem(tls, endpoint_name)?,
        resolve_client_key_pem(tls, endpoint_name)?,
    ) {
        (Some(mut cert), Some(key)) => {
            parse_certs(&cert, "client certificate")?;
            if let Some(chain) = resolve_chain_pem(tls, endpoint_name)? {
                parse_certs(&chain, "certificate chain")?;
                cert.push('\n');
                cert.push_str(&chain);
            }
            parse_private_key(&key)?;
            Some(ClientTlsConfig {
                client_cert: cert.into_bytes(),
                // The redis crate parses the key again when it connects.
                client_key: key.expose_secret().as_bytes().to_vec(),
            })
        }
        // `RedisOutputConfig::validate` rejects a certificate without a key.
        _ => None,
    };

    Ok(Some(TlsCertificates {
        client_tls,
        root_cert: root_cert.map(String::into_bytes),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::tls::TestPki;
    use crate::transport::redis::test::{Backend, TlsServer};
    use serde_json::{Value, json};
    use std::io::Write;
    use std::time::Duration;
    use tempfile::NamedTempFile;

    fn endpoint(config: Value) -> AnyResult<RedisOutputEndpoint> {
        RedisOutputEndpoint::new(
            serde_json::from_value(config).unwrap(),
            "redis-test",
            CancellationToken::new(),
            Arc::new(SecretRedactor::new()),
        )
    }

    /// Returns a temporary file that holds `contents`.
    fn file(contents: &str) -> NamedTempFile {
        let file = NamedTempFile::new().unwrap();
        file.as_file().write_all(contents.as_bytes()).unwrap();
        file
    }

    /// Connects with `config`, as the connector does, and runs `PING`.
    fn ping(config: Value) -> AnyResult<String> {
        let mut conn = endpoint(config)?
            .client()
            .get_connection_with_timeout(Duration::from_secs(10))?;
        Ok(redis::cmd("PING").query(&mut conn)?)
    }

    /// Returns a server with a private CA that answers each command with `+OK`.
    fn server(pki: &TestPki, require_client_cert: bool) -> TlsServer {
        TlsServer::start(pki.server_config(require_client_cert), Backend::Ok)
    }

    #[test]
    fn inline_ca_certificate() {
        let pki = TestPki::generate();
        let server = server(&pki, false);
        let config = json!({"connection_string": server.url(), "ssl_ca_pem": pki.ca_pem});
        assert_eq!(ping(config).unwrap(), "OK");
    }

    #[test]
    fn ca_certificate_file() {
        let pki = TestPki::generate();
        let server = server(&pki, false);
        let ca = file(&pki.ca_pem);
        let config = json!({"connection_string": server.url(), "ssl_ca_location": ca.path()});
        assert_eq!(ping(config).unwrap(), "OK");
    }

    /// Without a CA certificate, the system root certificates do not trust a
    /// private CA.
    #[test]
    fn system_roots_reject_private_ca() {
        let pki = TestPki::generate();
        let server = server(&pki, false);
        let err = ping(json!({"connection_string": server.url()})).unwrap_err();
        assert!(
            err.to_string().contains("invalid peer certificate"),
            "{err:#}"
        );
    }

    #[test]
    fn other_ca_is_rejected() {
        let pki = TestPki::generate();
        let server = server(&pki, false);
        let config =
            json!({"connection_string": server.url(), "ssl_ca_pem": TestPki::generate().ca_pem});
        let err = ping(config).unwrap_err();
        assert!(
            err.to_string().contains("invalid peer certificate"),
            "{err:#}"
        );
    }

    #[test]
    fn client_certificate() {
        let pki = TestPki::generate();
        let server = server(&pki, true);
        let with_ca = json!({"connection_string": server.url(), "ssl_ca_pem": pki.ca_pem});
        let mut with_cert = with_ca.clone();
        with_cert["ssl_client_pem"] = json!(pki.client_cert_pem);
        with_cert["ssl_client_key"] = json!(pki.client_key_pem);
        assert_eq!(ping(with_cert).unwrap(), "OK");

        // The server refuses a client without a certificate.
        let err = ping(with_ca).unwrap_err();
        assert!(err.to_string().contains("CertificateRequired"), "{err:#}");
    }

    /// The client certificate, its key, and the chain come from files. An
    /// intermediate CA signed the certificate, so the server accepts it only
    /// with the chain.
    #[test]
    fn client_certificate_files() {
        let pki = TestPki::generate();
        let server = server(&pki, true);
        let (cert, key, chain) = (
            file(&pki.chained_client_cert_pem),
            file(&pki.chained_client_key_pem),
            file(&pki.intermediate_pem),
        );
        let mut config = json!({
            "connection_string": server.url(),
            "ssl_ca_pem": pki.ca_pem,
            "ssl_client_location": cert.path(),
            "ssl_client_key_location": key.path(),
            "ssl_certificate_chain_location": chain.path(),
        });
        assert_eq!(ping(config.clone()).unwrap(), "OK");

        config
            .as_object_mut()
            .unwrap()
            .remove("ssl_certificate_chain_location");
        // Without the intermediate certificate, the server cannot verify the
        // client certificate.
        let err = ping(config).unwrap_err();
        assert!(err.to_string().contains("UnknownCA"), "{err:#}");
    }

    /// The connector rejects `#insecure` when the endpoint is made, before it
    /// connects.
    #[test]
    fn insecure_is_rejected() {
        let err = endpoint(json!({"connection_string": "rediss://127.0.0.1:6379/0#insecure"}))
            .err()
            .unwrap();
        assert!(
            err.to_string().contains("does not support `#insecure`"),
            "{err:#}"
        );
    }

    #[test]
    fn tls_options_need_rediss() {
        let err = endpoint(json!({
            "connection_string": "redis://127.0.0.1:6379/0",
            "ssl_ca_pem": TestPki::generate().ca_pem,
        }))
        .err()
        .unwrap();
        assert!(
            err.to_string()
                .starts_with("invalid Redis output configuration"),
            "{err:#}"
        );
    }

    #[test]
    fn missing_file_names_the_option() {
        let err = endpoint(json!({
            "connection_string": "rediss://127.0.0.1:6379/0",
            "ssl_ca_location": "/nonexistent/ca.pem",
        }))
        .err()
        .unwrap();
        assert_eq!(
            err.to_string(),
            "redis-test: failed to read `ssl_ca_location` file '/nonexistent/ca.pem': No such file or directory (os error 2)"
        );
    }

    #[test]
    fn ca_without_certificate_is_rejected() {
        let err = endpoint(json!({
            "connection_string": "rediss://127.0.0.1:6379/0",
            "ssl_ca_pem": "not a certificate",
        }))
        .err()
        .unwrap();
        assert!(
            err.to_string()
                .contains("CA certificate contains no certificates"),
            "{err:#}"
        );
    }

    #[test]
    fn bad_client_key_is_not_in_the_error() {
        let pki = TestPki::generate();
        let err = endpoint(json!({
            "connection_string": "rediss://127.0.0.1:6379/0",
            "ssl_client_pem": pki.client_cert_pem,
            "ssl_client_key": "redis-key-secret-2136",
        }))
        .err()
        .unwrap();
        let message = format!("{err:#}");
        assert!(message.contains("contains no key"), "{message}");
        assert!(!message.contains("redis-key-secret-2136"), "{message}");
    }
}
