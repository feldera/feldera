//! A library error as the pipeline may show it.

use crate::credential_scrub::redact_connection_credentials;
use crate::secret_redaction::{SecretRedactor, secret_redactor};
use std::error::Error;
use std::fmt;

/// The raw error. An `anyhow::Error` is kept as is: boxed into a
/// `dyn Error`, it would hide the original error from a downcast.
enum Inner {
    Std(Box<dyn Error + Send + Sync + 'static>),
    Anyhow(anyhow::Error),
}

/// An error from a driver or client library, shown without credentials.
///
/// A library can echo the connection string or the option value it was
/// given, and a log line or a message can interpolate the error anywhere.
/// `Display` and `Debug` replace registered values in the error and its sources
/// before they scrub connection credentials. `text_for_endpoint` uses the endpoint
/// redactor before the process registry. The raw error stays available for classification.
/// This type has no `source()`, so a chain walker cannot reach it.
///
/// Wrap a library error where it enters our code, so that the raw type does
/// not cross a function signature:
///
/// ```ignore
/// let client = connect(uri).await.map_err(LibraryError::wrap)?;
/// ```
pub struct LibraryError {
    inner: Inner,
}

impl LibraryError {
    /// Wraps `error`, keeping it for classification.
    pub fn wrap<E: Error + Send + Sync + 'static>(error: E) -> Self {
        Self {
            inner: Inner::Std(Box::new(error)),
        }
    }

    /// The raw error, for classification by kind or code only. Its text can
    /// hold credentials: never format it.
    pub fn raw(&self) -> &(dyn Error + Send + Sync + 'static) {
        match &self.inner {
            Inner::Std(error) => &**error,
            Inner::Anyhow(error) => error.as_ref(),
        }
    }

    /// The raw error as `E`, for classification only; see [`Self::raw`].
    pub fn downcast_ref<E: Error + Send + Sync + 'static>(&self) -> Option<&E> {
        match &self.inner {
            Inner::Std(error) => error.downcast_ref::<E>(),
            Inner::Anyhow(error) => error.downcast_ref::<E>(),
        }
    }

    /// The sanitized text: the error and its sources, joined by `: `.
    pub fn text(&self) -> String {
        self.redacted_text(None)
    }

    /// Redacts the error and its sources using endpoint references first.
    pub fn text_for_endpoint(&self, redactor: &SecretRedactor) -> String {
        self.redacted_text(Some(redactor))
    }

    /// Applies the endpoint and process redactors, then scrubs the remaining credentials.
    fn redacted_text(&self, endpoint_redactor: Option<&SecretRedactor>) -> String {
        let raw = self.raw();
        let mut text = raw.to_string();
        let mut source = raw.source();
        while let Some(cause) = source {
            let cause_text = cause.to_string();
            // Some errors print their source in their own text.
            let already_printed = text
                .strip_suffix(&cause_text)
                .is_some_and(|prefix| prefix.is_empty() || prefix.ends_with(' '));
            if !cause_text.is_empty() && !already_printed {
                text.push_str(": ");
                text.push_str(&cause_text);
            }
            source = cause.source();
        }
        let text = match endpoint_redactor {
            Some(redactor) => redactor.redact(&text),
            None => text.as_str().into(),
        };
        let text = secret_redactor().redact(&text);
        redact_connection_credentials(&text).into_owned()
    }
}

impl fmt::Display for LibraryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text())
    }
}

impl fmt::Debug for LibraryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text())
    }
}

/// No `source()`: the chain ends in the sanitized text.
impl Error for LibraryError {}

impl From<anyhow::Error> for LibraryError {
    fn from(error: anyhow::Error) -> Self {
        Self {
            inner: Inner::Anyhow(error),
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::LibraryError;
    use crate::secret_redaction::{SecretRedactor, secret_redactor};
    use std::fmt;

    /// A library error with a source, shaped like a driver's.
    #[derive(Debug)]
    struct Driver {
        message: String,
        cause: Option<Box<Driver>>,
    }

    impl fmt::Display for Driver {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(&self.message)
        }
    }

    impl std::error::Error for Driver {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.cause.as_deref().map(|cause| cause as _)
        }
    }

    fn driver(message: &str, cause: Option<&str>) -> Driver {
        Driver {
            message: message.to_string(),
            cause: cause.map(|cause| Box::new(driver(cause, None))),
        }
    }

    /// The connection string a library echoes loses its password, in
    /// `Display` and in `Debug` alike.
    #[test]
    fn the_text_has_no_credentials() {
        let error = LibraryError::wrap(driver(
            "cannot open postgres://u:library-pw-2136@db.example/app",
            None,
        ));
        assert_eq!(
            error.to_string(),
            "cannot open postgres://u:[REDACTED]@db.example/app"
        );
        assert_eq!(format!("{error:?}"), error.to_string());
    }

    const NATS_URL: &str = "nats://user:pw-secret-123@host.example:4222?token=private-query-token";

    fn connection_error(url: &str) -> LibraryError {
        LibraryError::wrap(driver(
            &format!("error connecting to the server at {url}: connection refused"),
            None,
        ))
    }

    /// A registered URL shows as its endpoint reference.
    #[test]
    fn endpoint_url_shows_as_a_reference() {
        let redactor = SecretRedactor::new();
        let reference = "${secret:kubernetes:nats/url}";
        redactor.register(reference, NATS_URL);
        assert_eq!(
            connection_error(NATS_URL).text_for_endpoint(&redactor),
            format!("error connecting to the server at {reference}: connection refused")
        );
    }

    /// A declared credential hides the whole URL.
    #[test]
    fn inline_url_is_hidden() {
        let redactor = SecretRedactor::new();
        redactor.register_credential(NATS_URL);
        assert_eq!(
            connection_error(NATS_URL).text_for_endpoint(&redactor),
            "error connecting to the server at [REDACTED]: connection refused"
        );
    }

    /// A URL registered in the process shows as its reference in plain text.
    #[test]
    fn text_shows_the_global_url_reference() {
        let url = "postgres://u:global-library-password@global.example/db";
        let reference = "${secret:kubernetes:global-library/url}";
        secret_redactor().register(reference, url);
        assert_eq!(
            connection_error(url).text(),
            format!("error connecting to the server at {reference}: connection refused")
        );
    }

    /// The text after a URL stays when only its password is registered.
    #[test]
    fn url_password_keeps_the_rest_of_the_message() {
        let redactor = SecretRedactor::new();
        redactor.register("${secret:kubernetes:database/key}", "private url password");
        for password in [
            "private url password",
            "private%20url%20password",
            "unregistered",
        ] {
            let url = format!("postgres://u:{password}@host/db");
            assert_eq!(
                connection_error(&url).text_for_endpoint(&redactor),
                "error connecting to the server at postgres://u:[REDACTED]@host/db: connection refused"
            );
        }
    }

    /// A libpq password leaves the next keyword intact.
    #[test]
    fn keyword_password_keeps_the_next_field() {
        let redactor = SecretRedactor::new();
        redactor.register("${secret:kubernetes:libpq/key}", "keyword private");
        for password in ["'keyword private'", "keyword%20private", "unregistered"] {
            let error = LibraryError::wrap(driver(
                &format!("host=h password={password} dbname=db"),
                None,
            ));
            assert_eq!(
                error.text_for_endpoint(&redactor),
                "host=h password=[REDACTED] dbname=db"
            );
        }
    }

    /// A registered secret value in the text shows as its reference.
    #[test]
    fn a_registered_value_shows_as_its_reference() {
        let reference = "${secret:kubernetes:library/token}";
        secret_redactor().register(reference, "library-token-value-2136");
        let error = LibraryError::wrap(driver(
            "unauthorized: token library-token-value-2136 rejected",
            None,
        ));
        assert_eq!(
            error.to_string(),
            format!("unauthorized: token {reference} rejected")
        );
    }

    #[test]
    fn the_endpoint_reference_is_preferred() {
        let value = "library-shared-endpoint-token";
        let global_reference = "${secret:kubernetes:global/token}";
        let endpoint_reference = "${secret:kubernetes:local/token}";
        secret_redactor().register(global_reference, value);
        let redactor = SecretRedactor::new();
        redactor.register(endpoint_reference, value);

        let error = LibraryError::wrap(driver("rejected", Some(value)));
        assert_eq!(error.text(), format!("rejected: {global_reference}"));
        assert_eq!(
            error.text_for_endpoint(&redactor),
            format!("rejected: {endpoint_reference}")
        );
    }

    /// A source that the error already prints at its end is not repeated.
    #[test]
    fn a_source_that_the_error_prints_is_not_repeated() {
        let error = LibraryError::wrap(driver(
            "Message production error: MessageSizeTooLarge",
            Some("MessageSizeTooLarge"),
        ));
        assert_eq!(
            error.to_string(),
            "Message production error: MessageSizeTooLarge"
        );
    }

    /// A source that matches only the end of a word is kept.
    #[test]
    fn a_source_that_matches_part_of_a_word_is_kept() {
        let error = LibraryError::wrap(driver("cannot connect to broker-5", Some("5")));
        assert_eq!(error.to_string(), "cannot connect to broker-5: 5");
    }

    /// The sources of the error stay in the text, sanitized, and a chain
    /// walker finds no raw source behind the wrapper.
    #[test]
    fn sources_are_joined_and_hidden_from_chain_walkers() {
        let error = LibraryError::wrap(driver(
            "query failed",
            Some("connect to host=h password=library-kw-2136 dbname=db refused"),
        ));
        assert_eq!(
            error.to_string(),
            "query failed: connect to host=h password=[REDACTED] dbname=db refused"
        );
        assert!(std::error::Error::source(&error).is_none());
        let chained = anyhow::Error::new(error).context("reading orders");
        let walked = format!("{chained:#}");
        assert!(!walked.contains("library-kw-2136"), "{walked}");
        assert!(
            walked.starts_with("reading orders: query failed: "),
            "{walked}"
        );
    }

    /// The raw error is there for classification.
    #[test]
    fn the_raw_error_is_available_for_classification() {
        let error = LibraryError::wrap(driver("kind 42", None));
        assert_eq!(error.downcast_ref::<Driver>().unwrap().message, "kind 42");
        assert_eq!(error.raw().to_string(), "kind 42");
    }

    /// An `anyhow` chain wraps too, with its contexts kept.
    #[test]
    fn an_anyhow_error_wraps_with_its_contexts() {
        let error: LibraryError = anyhow::Error::new(driver(
            "Invalid value \"hunter2x\" for configuration property \"sasl.password\"",
            None,
        ))
        .context("creating the Kafka client")
        .into();
        assert_eq!(
            error.to_string(),
            "creating the Kafka client: Invalid value \"[REDACTED]\" for configuration property \"sasl.password\""
        );
    }

    /// The original error behind an `anyhow` chain is there for
    /// classification too.
    #[test]
    fn an_anyhow_error_keeps_its_original_for_classification() {
        let error: LibraryError = anyhow::Error::new(driver("kind 7", None))
            .context("connecting")
            .into();
        assert_eq!(error.downcast_ref::<Driver>().unwrap().message, "kind 7");
        assert_eq!(error.raw().to_string(), "connecting");
    }
}
