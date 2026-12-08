//! Certificates that the TLS tests of the connectors generate at run time.

use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;

/// Certificates for the TLS tests: a CA, and a server certificate for
/// `127.0.0.1` and a client certificate that the CA signed. A second client
/// certificate is signed by an intermediate CA, so that a server accepts it
/// only with the intermediate certificate in the chain.
pub struct TestPki {
    pub ca_pem: String,
    pub client_cert_pem: String,
    pub client_key_pem: String,
    pub intermediate_pem: String,
    pub chained_client_cert_pem: String,
    pub chained_client_key_pem: String,
    ca_cert: CertificateDer<'static>,
    server_cert: CertificateDer<'static>,
    server_key_der: Vec<u8>,
}

/// Returns the parameters of a CA certificate named `name`.
fn ca_params(name: &str) -> rcgen::CertificateParams {
    let mut params = rcgen::CertificateParams::default();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params.distinguished_name = rcgen::DistinguishedName::new();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, name);
    params
}

/// Returns a client certificate that `issuer` signed, and its key, in PEM.
fn client_cert(issuer: &rcgen::Issuer<'_, rcgen::KeyPair>) -> (String, String) {
    let mut params = rcgen::CertificateParams::default();
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, issuer).unwrap();
    (cert.pem(), key.serialize_pem())
}

impl TestPki {
    pub fn generate() -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        let root_params = ca_params("Redis test CA");
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let ca = root_params.clone().self_signed(&ca_key).unwrap();
        let issuer = rcgen::Issuer::new(root_params, ca_key);

        let intermediate_params = ca_params("Redis test intermediate CA");
        let intermediate_key = rcgen::KeyPair::generate().unwrap();
        let intermediate = intermediate_params
            .clone()
            .signed_by(&intermediate_key, &issuer)
            .unwrap();
        let intermediate_issuer = rcgen::Issuer::new(intermediate_params, intermediate_key);
        let (chained_client_cert_pem, chained_client_key_pem) = client_cert(&intermediate_issuer);

        let mut server_params = rcgen::CertificateParams::default();
        server_params.subject_alt_names = vec![
            rcgen::SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            rcgen::SanType::DnsName("localhost".try_into().unwrap()),
        ];
        server_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        let server_key = rcgen::KeyPair::generate().unwrap();
        let server = server_params.signed_by(&server_key, &issuer).unwrap();

        let (client_cert_pem, client_key_pem) = client_cert(&issuer);

        Self {
            ca_pem: ca.pem(),
            client_cert_pem,
            client_key_pem,
            intermediate_pem: intermediate.pem(),
            chained_client_cert_pem,
            chained_client_key_pem,
            ca_cert: ca.der().clone(),
            server_cert: server.der().clone(),
            server_key_der: server_key.serialize_der(),
        }
    }

    /// Returns a server configuration with the server certificate. With
    /// `require_client_cert`, the server accepts only clients with a
    /// certificate that the CA signed.
    pub fn server_config(&self, require_client_cert: bool) -> Arc<ServerConfig> {
        let builder = ServerConfig::builder();
        let builder = if require_client_cert {
            let mut roots = RootCertStore::empty();
            roots.add(self.ca_cert.clone()).unwrap();
            builder.with_client_cert_verifier(
                WebPkiClientVerifier::builder(Arc::new(roots))
                    .build()
                    .unwrap(),
            )
        } else {
            builder.with_no_client_auth()
        };
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.server_key_der.clone()));
        Arc::new(
            builder
                .with_single_cert(vec![self.server_cert.clone()], key)
                .unwrap(),
        )
    }
}
