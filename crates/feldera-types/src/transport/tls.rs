use crate::secret::Secret;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// TLS/SSL configuration of the Postgres and Redis connectors.
///
/// Each connector page in the documentation says which options it supports.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema, Default)]
pub struct TlsConfig {
    /// A sequence of CA certificates in PEM format.
    pub ssl_ca_pem: Option<String>,

    /// Path to a file containing a sequence of CA certificates in PEM format.
    pub ssl_ca_location: Option<String>,

    /// The client certificate in PEM format.
    pub ssl_client_pem: Option<String>,

    /// Path to the client certificate.
    pub ssl_client_location: Option<String>,

    /// The client certificate key in PEM format.
    #[schema(value_type = Option<String>)]
    pub ssl_client_key: Option<Secret>,

    /// Path to the client certificate key.
    pub ssl_client_key_location: Option<String>,

    /// The path to the certificate chain file.
    /// The file must contain a sequence of PEM-formatted certificates,
    /// the first being the leaf certificate, and the remainder forming
    /// the chain of certificates up to and including the trusted root certificate.
    pub ssl_certificate_chain_location: Option<String>,

    /// True to enable hostname verification when using TLS. True by default.
    ///
    /// When false, the certificate chain is still verified against the
    /// trusted CA; only the requirement that the server name appears in the
    /// certificate is lifted.
    pub verify_hostname: Option<bool>,
}

impl TlsConfig {
    /// Returns `true` if a CA certificate is set.
    pub fn has_tls(&self) -> bool {
        self.ssl_ca_pem.is_some() || self.ssl_ca_location.is_some()
    }

    /// Returns `true` if any option is set.
    pub fn is_set(&self) -> bool {
        self != &Self::default()
    }

    /// Returns `true` if a client certificate is set, inline or in a file.
    pub fn has_client_cert(&self) -> bool {
        self.ssl_client_pem.is_some() || self.ssl_client_location.is_some()
    }

    /// Returns `true` if a client key is set, inline or in a file.
    pub fn has_client_key(&self) -> bool {
        self.ssl_client_key.is_some() || self.ssl_client_key_location.is_some()
    }
}
