//! The [`ConnectorDiagnostic`] type, with which a connector reports an error.

use feldera_types::library_error::LibraryError;
use feldera_types::secret_redaction::SecretRedactor;
use serde::Serialize;
use std::fmt::{self, Write};

/// A connector error message for the controller.
///
/// A diagnostic is built from safe parts only: a fixed message, counts,
/// codes, configuration values and library errors. The last two go through
/// the redactor of the endpoint, which replaces known secret values.
/// Use [`Self::from_library`] for a library error that needs no prefix.
///
/// ```
/// use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
/// use feldera_types::secret_redaction::SecretRedactor;
///
/// let redactor = SecretRedactor::new();
/// let diagnostic = ConnectorDiagnostic::fixed("cannot read")
///     .config_value("table", "orders", &redactor);
/// assert_eq!(diagnostic.message(), "cannot read table 'orders'");
/// ```
///
/// No constructor takes a formatted string. [`Self::from_anyhow`] requires the
/// endpoint redactor and always redacts the error text.
///
/// ```compile_fail,E0308
/// use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
/// ConnectorDiagnostic::fixed(format!("x {}", 1));
/// ```
///
/// ```compile_fail,E0277
/// use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
/// let d: ConnectorDiagnostic = anyhow::anyhow!("x").into();
/// ```
#[derive(Clone, Serialize)]
#[serde(transparent)]
pub struct ConnectorDiagnostic {
    message: String,
}

impl ConnectorDiagnostic {
    /// Starts a diagnostic from a library error. Its text goes through `redactor`.
    pub fn from_library(error: &LibraryError, redactor: &SecretRedactor) -> Self {
        Self {
            message: error.text_for_endpoint(redactor),
        }
    }

    /// Starts a diagnostic from an `anyhow` error. The error and its causes go
    /// through the credential scrub and `redactor`.
    pub fn from_anyhow(error: anyhow::Error, redactor: &SecretRedactor) -> Self {
        Self::from_library(&LibraryError::from(error), redactor)
    }

    /// Starts a diagnostic with a fixed message.
    pub fn fixed(message: &'static str) -> Self {
        Self {
            message: message.to_owned(),
        }
    }

    /// Appends a label and a quoted, redacted configuration value.
    pub fn config_value(
        mut self,
        label: &'static str,
        value: &str,
        redactor: &SecretRedactor,
    ) -> Self {
        write!(self.message, " {label} '{}'", redactor.redact(value)).unwrap();
        self
    }

    /// Appends a labeled code, such as an SQLSTATE. Postgres returns this
    /// five-character SQL standard code with each error. For example, `42P01`
    /// means undefined table. A code that is not 1 to 32 ASCII letters,
    /// digits, underscores, hyphens or dots is left out.
    pub fn code(mut self, label: &'static str, code: &str) -> Self {
        if (1..=32).contains(&code.len())
            && code
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        {
            write!(self.message, " ({label} {code})").unwrap();
        }
        self
    }

    /// Appends a labeled count in parentheses.
    pub fn count(mut self, label: &'static str, count: u64) -> Self {
        write!(self.message, " ({label} {count})").unwrap();
        self
    }

    /// Appends the redacted library error and its causes.
    pub fn library(mut self, error: &LibraryError, redactor: &SecretRedactor) -> Self {
        self.message.push_str(": ");
        self.message
            .push_str(Self::from_library(error, redactor).message());
        self
    }

    /// Returns the message built so far. You can still call builder methods.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ConnectorDiagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl fmt::Debug for ConnectorDiagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for ConnectorDiagnostic {}

#[cfg(test)]
mod tests {
    use super::*;

    /// A library error keeps its context and uses the endpoint reference.
    #[test]
    fn from_library_redacts_the_endpoint_value() {
        let value = "diagnostic-library-start-token";
        let reference = "${secret:kubernetes:library/option}";
        let redactor = SecretRedactor::new();
        redactor.register(reference, value);
        let error = LibraryError::from(anyhow::anyhow!(value).context("unknown option"));
        let diagnostic = ConnectorDiagnostic::from_library(&error, &redactor);
        assert_eq!(diagnostic.message(), format!("unknown option: {reference}"));
    }

    /// An anyhow error keeps its context and uses the endpoint reference for its cause.
    #[test]
    fn from_anyhow_redacts_the_endpoint_value() {
        let value = "diagnostic-anyhow-only-token";
        let reference = "${secret:kubernetes:anyhow/option}";
        let redactor = SecretRedactor::new();
        redactor.register(reference, value);
        let error = anyhow::anyhow!(value).context("unknown option");
        let diagnostic = ConnectorDiagnostic::from_anyhow(error, &redactor);
        assert_eq!(diagnostic.message(), format!("unknown option: {reference}"));
    }

    #[test]
    fn config_value_redacts_the_endpoint_value() {
        let value = "diagnostic-config-only-token";
        let reference = "${secret:kubernetes:config/stream}";
        let redactor = SecretRedactor::new();
        redactor.register(reference, value);
        let diagnostic =
            ConnectorDiagnostic::fixed("cannot open").config_value("stream", value, &redactor);
        assert_eq!(
            diagnostic.message(),
            format!("cannot open stream '{reference}'")
        );
    }

    #[test]
    fn library_redacts_the_endpoint_value_in_all_renderings() {
        let value = "diagnostic-library-only-token";
        let reference = "${secret:kubernetes:driver/option}";
        let redactor = SecretRedactor::new();
        redactor.register(reference, value);
        let error = LibraryError::from(anyhow::anyhow!(value).context("unknown option"));
        let diagnostic = ConnectorDiagnostic::fixed("cannot connect").library(&error, &redactor);
        let expected = format!("cannot connect: unknown option: {reference}");
        assert_eq!(diagnostic.message(), expected);
        assert_eq!(diagnostic.to_string(), expected);
        assert_eq!(format!("{diagnostic:?}"), expected);
        assert_eq!(serde_json::to_value(&diagnostic).unwrap(), expected);
        assert!(std::error::Error::source(&diagnostic).is_none());
        assert_eq!(
            format!("{:#}", anyhow::Error::new(diagnostic).context("ctx")),
            format!("ctx: {expected}")
        );
    }

    #[test]
    fn code_and_count_append_labeled_values() {
        let diagnostic = ConnectorDiagnostic::fixed("retry")
            .code("code", "A1_b-c.d")
            .count("attempts", 3);
        assert_eq!(diagnostic.message(), "retry (code A1_b-c.d) (attempts 3)");
        for code in ["x", &"z".repeat(32)] {
            assert_eq!(
                ConnectorDiagnostic::fixed("retry")
                    .code("code", code)
                    .message(),
                format!("retry (code {code})")
            );
        }
        for code in ["", &"z".repeat(33), "two words", "é", "a/b"] {
            assert_eq!(
                ConnectorDiagnostic::fixed("retry")
                    .code("code", code)
                    .message(),
                "retry"
            );
        }
    }
}
