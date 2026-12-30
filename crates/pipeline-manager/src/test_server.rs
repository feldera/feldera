//! Time limits for the unit tests that talk to a server of their own. They replace the limits of
//! production, which a busy machine exceeds.

use feldera_test::default_timeout;
use std::sync::Arc;
use std::time::Duration;

/// The limit of the shared waits, for a time limit that the tested code takes.
pub(crate) fn test_timeout() -> Duration {
    default_timeout()
}

/// A client that waits [`test_timeout`] for a connection, a TLS handshake and a response.
pub(crate) fn test_client(tls: Option<rustls::ClientConfig>) -> awc::Client {
    let mut connector = awc::Connector::new()
        .timeout(test_timeout())
        .handshake_timeout(test_timeout());
    if let Some(tls) = tls {
        connector = connector.rustls_0_23(Arc::new(tls));
    }
    awc::Client::builder()
        .timeout(test_timeout())
        .connector(connector)
        .finish()
}

/// A server that waits for a request without a limit.
pub(crate) fn test_server_config() -> actix_test::TestServerConfig {
    actix_test::config().client_request_timeout(Duration::ZERO)
}
