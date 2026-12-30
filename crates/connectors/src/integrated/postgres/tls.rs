use crate::tls::{
    parse_certs, parse_private_key, resolve_ca_pem, resolve_chain_pem, resolve_client_cert_pem,
    resolve_client_key_pem,
};
use anyhow::{Context, Result as AnyResult};
use feldera_types::transport::postgres::PostgresTlsConfig;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use std::sync::Arc;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Builds a [`MakeRustlsConnect`] from the given TLS configuration.
///
/// Returns `None` if no TLS configuration is provided, meaning the caller
/// should use `NoTls` instead.
pub(crate) fn make_tls_connector(
    tls: &PostgresTlsConfig,
    endpoint_name: &str,
) -> AnyResult<Option<MakeRustlsConnect>> {
    if !tls.has_tls()
        && (tls.ssl_client_pem.is_some()
            || tls.ssl_client_location.is_some()
            || tls.ssl_client_key.is_some()
            || tls.ssl_client_key_location.is_some())
    {
        tracing::warn!(
            "postgres: TLS client certificate fields are set but no CA certificate \
             was provided; connecting without TLS. Set `ssl_ca_pem` or \
             `ssl_ca_location` to enable TLS."
        );
    }

    if !tls.has_tls() {
        return Ok(None);
    }

    let Some(ca_pem) = resolve_ca_pem(tls, endpoint_name)? else {
        return Ok(None);
    };

    let mut roots = RootCertStore::empty();
    for cert in parse_certs(&ca_pem, "CA certificate")? {
        roots
            .add(cert)
            .context("failed to add CA certificate to the trust store")?;
    }

    // `verify_hostname: false` keeps its openssl-connector semantics: the
    // chain is verified against the CA, but the server name need not appear
    // in the certificate.
    let builder = if tls.verify_hostname == Some(false) {
        tracing::warn!(
            "postgres: TLS hostname verification is disabled in endpoint '{endpoint_name}'; \
             the server certificate is still verified against the configured CA."
        );
        let verifier = WebPkiServerVerifier::builder(Arc::new(roots))
            .build()
            .context("failed to build the TLS certificate verifier")?;
        ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(SkipHostnameVerification(verifier)))
    } else {
        ClientConfig::builder().with_root_certificates(roots)
    };

    // A client certificate needs its key, and the chain file extends it.
    let config = match (
        resolve_client_cert_pem(tls, endpoint_name)?,
        resolve_client_key_pem(tls, endpoint_name)?,
    ) {
        (Some(cert_pem), Some(key_pem)) => {
            let mut chain = parse_certs(&cert_pem, "client certificate")?;
            if let Some(chain_pem) = resolve_chain_pem(tls, endpoint_name)? {
                chain.extend(parse_certs(&chain_pem, "certificate chain")?);
            }
            let key = parse_private_key(&key_pem)?;
            builder
                .with_client_auth_cert(chain, key)
                .context("failed to configure client certificate authentication")?
        }
        (Some(_), None) => {
            anyhow::bail!("postgres: a client certificate was provided without a private key")
        }
        (None, Some(_)) => {
            anyhow::bail!("postgres: a client private key was provided without a certificate")
        }
        (None, None) => builder.with_no_client_auth(),
    };

    Ok(Some(MakeRustlsConnect::new(config)))
}

/// Verifies the certificate chain but tolerates a name mismatch,
/// the semantics for the `verify_hostname: false` setting.
#[derive(Debug)]
struct SkipHostnameVerification(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for SkipHostnameVerification {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
        {
            Err(rustls::Error::InvalidCertificate(CertificateError::NotValidForName))
            | Err(rustls::Error::InvalidCertificate(CertificateError::NotValidForNameContext {
                ..
            })) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// Extracts the trusted root certificates from [`PostgresTlsConfig`]
/// into [`etl::config::TlsConfig`], used by the Postgres CDC connector.
///
/// The etl crate doesn't support client-certificate TLS options.
#[cfg(feature = "with-postgres-cdc")]
pub(crate) fn make_etl_tls_config(
    tls: &PostgresTlsConfig,
    endpoint_name: &str,
) -> AnyResult<etl::config::TlsConfig> {
    use etl::config::TlsConfig;

    match resolve_ca_pem(tls, endpoint_name)? {
        Some(trusted_root_certs) => Ok(TlsConfig {
            trusted_root_certs,
            enabled: true,
        }),
        None => Ok(TlsConfig::disabled()),
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::test::tls::TestPki;

    #[cfg(feature = "with-postgres-cdc")]
    #[test]
    fn test_etl_tls_disabled_by_default() {
        let tls = make_etl_tls_config(&PostgresTlsConfig::default(), "test").unwrap();
        assert!(!tls.enabled);
        assert!(tls.trusted_root_certs.is_empty());
    }

    #[cfg(feature = "with-postgres-cdc")]
    #[test]
    fn test_etl_tls_enabled_with_ca() {
        let tls = make_etl_tls_config(
            &PostgresTlsConfig {
                ssl_ca_pem: Some(
                    "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----".to_string(),
                ),
                ..Default::default()
            },
            "test",
        )
        .unwrap();
        assert!(tls.enabled);
        assert!(tls.trusted_root_certs.contains("BEGIN CERTIFICATE"));
    }

    /// CA plus a leaf certificate whose only SAN is `san`.
    fn ca_and_leaf(san: &str) -> (String, CertificateDer<'static>) {
        let mut ca_params = rcgen::CertificateParams::default();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let ca_pem = ca_params.clone().self_signed(&ca_key).unwrap().pem();

        let mut leaf_params = rcgen::CertificateParams::default();
        leaf_params.subject_alt_names = vec![rcgen::SanType::DnsName(san.try_into().unwrap())];
        let leaf_key = rcgen::KeyPair::generate().unwrap();
        let issuer = rcgen::Issuer::new(ca_params, ca_key);
        let leaf = leaf_params.signed_by(&leaf_key, &issuer).unwrap();
        (ca_pem, leaf.der().clone())
    }

    fn webpki_verifier(ca_pem: &str) -> Arc<WebPkiServerVerifier> {
        // The binary installs the process-level provider at startup; tests
        // must do it themselves.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let mut roots = RootCertStore::empty();
        for cert in parse_certs(ca_pem, "CA certificate").unwrap() {
            roots.add(cert).unwrap();
        }
        WebPkiServerVerifier::builder(Arc::new(roots))
            .build()
            .unwrap()
    }

    fn verify(
        verifier: &dyn ServerCertVerifier,
        leaf: &CertificateDer<'static>,
        host: &str,
    ) -> Result<ServerCertVerified, rustls::Error> {
        verifier.verify_server_cert(
            leaf,
            &[],
            &ServerName::try_from(host.to_string()).unwrap(),
            &[],
            UnixTime::now(),
        )
    }

    /// `verify_hostname: false` semantics: a name mismatch passes, but only a
    /// name mismatch.
    #[test]
    fn test_skip_hostname_tolerates_name_mismatch_only() {
        let (ca_pem, leaf) = ca_and_leaf("server.example");
        let inner = webpki_verifier(&ca_pem);

        assert!(matches!(
            verify(inner.as_ref(), &leaf, "other.example"),
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. }
            ))
        ));

        let skip = SkipHostnameVerification(inner);
        assert!(verify(&skip, &leaf, "other.example").is_ok());
        assert!(verify(&skip, &leaf, "server.example").is_ok());
    }

    /// Connects with `tls`, as the Postgres connectors do, to a TLS server
    /// that requires a client certificate. Returns the length of the client
    /// certificate chain that the server accepted, or the server's error.
    async fn client_cert_handshake(
        tls: &PostgresTlsConfig,
        server: Arc<rustls::ServerConfig>,
    ) -> Result<usize, String> {
        use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || -> Result<usize, String> {
            let (mut tcp, _) = listener.accept().map_err(|e| e.to_string())?;
            let mut conn = rustls::ServerConnection::new(server).map_err(|e| e.to_string())?;
            while conn.is_handshaking() {
                conn.complete_io(&mut tcp).map_err(|e| e.to_string())?;
            }
            Ok(conn.peer_certificates().map_or(0, |chain| chain.len()))
        });

        let mut connector = make_tls_connector(tls, "test").unwrap().unwrap();
        let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let connect =
            MakeTlsConnect::<tokio::net::TcpStream>::make_tls_connect(&mut connector, "localhost")
                .unwrap();
        // In TLS 1.3 the client finishes before the server checks the client
        // certificate, so the server reports the result. Keep the stream open
        // until then.
        let _stream = connect.connect(tcp).await;
        server.join().unwrap()
    }

    /// The client certificate, its key, and the chain come from files. An
    /// intermediate CA signed the certificate, so the server accepts it only
    /// with the chain.
    #[tokio::test]
    async fn test_client_certificate_files_and_chain() {
        let pki = TestPki::generate();
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, contents: &str| {
            let path = dir.path().join(name);
            std::fs::write(&path, contents).unwrap();
            Some(path.to_string_lossy().into_owned())
        };
        let mut tls = PostgresTlsConfig {
            ssl_ca_pem: Some(pki.ca_pem.clone()),
            ssl_client_location: file("client.pem", &pki.chained_client_cert_pem),
            ssl_client_key_location: file("client.key", &pki.chained_client_key_pem),
            ssl_certificate_chain_location: file("chain.pem", &pki.intermediate_pem),
            ..Default::default()
        };
        assert_eq!(
            client_cert_handshake(&tls, pki.server_config(true)).await,
            Ok(2)
        );

        tls.ssl_certificate_chain_location = None;
        assert!(
            client_cert_handshake(&tls, pki.server_config(true))
                .await
                .is_err()
        );
    }

    /// Inline values win over files, which the connector then does not read.
    #[tokio::test]
    async fn test_client_certificate_inline_wins_over_files() {
        let pki = TestPki::generate();
        let tls = PostgresTlsConfig {
            ssl_ca_pem: Some(pki.ca_pem.clone()),
            ssl_client_pem: Some(pki.client_cert_pem.clone()),
            ssl_client_location: Some("/nonexistent/client.pem".to_string()),
            ssl_client_key: Some(pki.client_key_pem.clone().into()),
            ssl_client_key_location: Some("/nonexistent/client.key".to_string()),
            ..Default::default()
        };
        assert_eq!(
            client_cert_handshake(&tls, pki.server_config(true)).await,
            Ok(1)
        );
    }

    /// A client certificate, key, or chain file that cannot be read fails,
    /// and the error names the option.
    #[test]
    fn test_unreadable_client_files_name_the_option() {
        let pki = TestPki::generate();
        let missing = || Some("/nonexistent/file.pem".to_string());
        let inline = PostgresTlsConfig {
            ssl_ca_pem: Some(pki.ca_pem.clone()),
            ssl_client_pem: Some(pki.client_cert_pem.clone()),
            ssl_client_key: Some(pki.client_key_pem.clone().into()),
            ..Default::default()
        };
        let cases = [
            (
                PostgresTlsConfig {
                    ssl_client_pem: None,
                    ssl_client_location: missing(),
                    ..inline.clone()
                },
                "ssl_client_location",
            ),
            (
                PostgresTlsConfig {
                    ssl_client_key: None,
                    ssl_client_key_location: missing(),
                    ..inline.clone()
                },
                "ssl_client_key_location",
            ),
            (
                PostgresTlsConfig {
                    ssl_certificate_chain_location: missing(),
                    ..inline.clone()
                },
                "ssl_certificate_chain_location",
            ),
        ];
        for (tls, option) in cases {
            let err = make_tls_connector(&tls, "test").err().unwrap();
            assert!(format!("{err:#}").contains(option), "{option}: {err:#}");
        }
    }

    /// The chain is still verified: a certificate from an untrusted CA fails
    /// even with hostname verification disabled.
    #[test]
    fn test_skip_hostname_rejects_untrusted_ca() {
        let (trusted_ca_pem, _) = ca_and_leaf("server.example");
        let (_, other_leaf) = ca_and_leaf("server.example");

        let skip = SkipHostnameVerification(webpki_verifier(&trusted_ca_pem));
        assert!(matches!(
            verify(&skip, &other_leaf, "server.example"),
            Err(rustls::Error::InvalidCertificate(_))
        ));
    }
}
