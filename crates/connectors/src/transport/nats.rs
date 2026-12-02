//! Transport adapter for NATS

use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_types::display_url::url_without_credentials;
use feldera_types::library_error::LibraryError;
use feldera_types::secret_redaction::SecretRedactor;
use std::borrow::Cow;

pub mod input;
pub mod output;

pub use input::NatsInputEndpoint;
pub use output::NatsOutputEndpoint;

fn diagnostic(error: anyhow::Error, redactor: &SecretRedactor) -> ConnectorDiagnostic {
    ConnectorDiagnostic::from_library(&LibraryError::from(error), redactor)
}

/// Shows the endpoint reference or strips credentials from the server URL.
fn display_server_url<'a>(url: &'a str, redactor: &SecretRedactor) -> Cow<'a, str> {
    let url = redactor.redact(url);
    if url.contains(['@', '?', '#']) {
        url_without_credentials(&url).into()
    } else {
        url
    }
}
