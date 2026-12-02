//! Native S2 input and output transports.

use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_types::{library_error::LibraryError, secret_redaction::SecretRedactor};

mod input;
mod output;
#[cfg(test)]
mod test;

pub use input::S2InputEndpoint;
#[cfg(test)]
pub(crate) use input::{S2CheckpointMetadata as S2Metadata, make_replay_read_input};
pub use output::S2OutputEndpoint;

fn diagnostic(error: anyhow::Error, redactor: &SecretRedactor) -> ConnectorDiagnostic {
    ConnectorDiagnostic::from_library(&LibraryError::from(error), redactor)
}

/// Redacts a copy of the chain for the log so the caller can return the error.
fn log_diagnostic(error: &anyhow::Error, redactor: &SecretRedactor) -> ConnectorDiagnostic {
    diagnostic(anyhow::anyhow!("{error:#}"), redactor)
}
