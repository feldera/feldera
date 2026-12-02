use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_types::library_error::LibraryError;
use feldera_types::secret_redaction::SecretRedactor;

fn diagnostic(error: anyhow::Error, redactor: &SecretRedactor) -> ConnectorDiagnostic {
    ConnectorDiagnostic::from_library(&LibraryError::from(error), redactor)
}

mod input;
mod output;

pub use feldera_types::transport::http::Chunk;

#[cfg(any(test, feature = "testing"))]
pub(crate) use input::REPLAY_GATES;
pub(crate) use input::{HttpInputEndpoint, HttpInputTransport, RequestMetadata};
pub(crate) use output::{HttpOutputEndpoint, HttpOutputFormat, HttpOutputTransport};
