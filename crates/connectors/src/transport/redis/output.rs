use crate::tls::{
    parse_certs, parse_private_key, resolve_ca_pem, resolve_chain_pem, resolve_client_cert_pem,
    resolve_client_key_pem,
};
use anyhow::{Result as AnyResult, anyhow};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::transport::{OutputBatchType, OutputEndpoint, OutputEndpointCallbacks};
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::{redis::RedisOutputConfig, tls::TlsConfig};
use redis::{ClientTlsConfig, ConnectionInfo, Pipeline, TlsCertificates};
use std::str::FromStr;
use std::sync::Arc;
use tracing::{info_span, span::EnteredSpan};

/// Handles output to Redis.
///
/// This connector sets the output pair.
pub struct RedisOutputEndpoint {
    redactor: Arc<SecretRedactor>,
    config: ConnectionInfo,
    /// The certificates from the TLS options, or `None` to use the system
    /// root certificates and no client certificate.
    certificates: Option<TlsCertificates>,
    pool: Option<r2d2::Pool<redis::Client>>,
    pipeline: Option<redis::Pipeline>,
}

impl RedisOutputEndpoint {
    pub fn new(
        config: RedisOutputConfig,
        endpoint_name: &str,
        redactor: Arc<SecretRedactor>,
    ) -> AnyResult<Self> {
        let diagnostic = |e| ConnectorDiagnostic::from_anyhow(e, &redactor);
        config
            .validate()
            .map_err(|e| anyhow!("invalid Redis output configuration: {e}"))
            .map_err(diagnostic)?;
        let connection_info = ConnectionInfo::from_str(&config.connection_string)
            .map_err(|e| anyhow!("error parsing Redis connection string: {e}"))
            .map_err(diagnostic)?;
        let certificates = tls_certificates(&config.tls, endpoint_name).map_err(diagnostic)?;
        Ok(Self {
            redactor,
            config: connection_info,
            certificates,
            pool: None,
            pipeline: None,
        })
    }

    /// Returns a client for the configured server, with the configured TLS
    /// certificates.
    fn client(&self) -> AnyResult<redis::Client> {
        match &self.certificates {
            Some(certificates) => {
                redis::Client::build_with_tls(self.config.clone(), certificates.clone())
            }
            None => redis::Client::open(self.config.clone()),
        }
        .map_err(|e| anyhow!("error connecting to the Redis server: {e}"))
    }

    fn open_connection_pool(&mut self) -> AnyResult<()> {
        let _guard = self.span();
        let client = self.client()?;
        let pool = r2d2::Pool::builder()
            .build(client)
            .map_err(|e| anyhow!("error opening a connection pool to the Redis server: {e}"))?;

        self.pool = Some(pool);

        Ok(())
    }

    fn execute_pipeline(&mut self) -> AnyResult<()> {
        let mut conn = self
            .pool
            .clone()
            .ok_or_else(|| anyhow!(
                "redis: trying to get connection from pool before the pool is initialized: unreachable"
            ))?
            .get().map_err(|e| anyhow!("redis: error trying to get a connection from redis connection pool: {e}"))?;

        let pipeline = std::mem::take(&mut self.pipeline);

        let pipeline = pipeline
            .ok_or_else(|| anyhow!("redis: batch_end called before batch_start: unreachable"))?;

        let count = pipeline.cmd_iter().count();

        pipeline
            .exec(&mut conn)
            .map_err(|e| anyhow!("redis: error committing Redis transaction; {count} uncommitted updates will be lost: {e}"))?;

        Ok(())
    }

    pub fn span(&self) -> EnteredSpan {
        info_span!(
            "redis_output",
            ft = false,
            config = self.config.addr.to_string()
        )
        .entered()
    }
}

impl OutputEndpoint for RedisOutputEndpoint {
    fn connect(&mut self, _: Arc<dyn OutputEndpointCallbacks>) -> anyhow::Result<()> {
        self.open_connection_pool()
            .map_err(|e| ConnectorDiagnostic::from_anyhow(e, &self.redactor).into())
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

    // Executes the transaction.
    fn batch_end(&mut self) -> AnyResult<()> {
        self.execute_pipeline()
            .map_err(|e| ConnectorDiagnostic::from_anyhow(e, &self.redactor).into())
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
            .client()?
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
