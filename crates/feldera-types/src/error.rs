use crate::constants::USER_DATA_LOG_TARGET;
use crate::secret_redaction::secret_redactor;
use actix_web::ResponseError;
use actix_web::http::StatusCode;
use log::{error, info};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::{borrow::Cow, error::Error as StdError};
use tracing::Level;
use utoipa::ToSchema;
pub const MAX_REPORTED_PARSE_ERRORS: usize = 1_000;

/// Information returned by REST API endpoints on error.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct ErrorResponse {
    /// Human-readable error message.
    #[schema(example = "Explanation of the error that occurred.")]
    pub message: String,
    /// Error code is a string that specifies this error type.
    #[schema(example = "CodeSpecifyingErrorType")]
    pub error_code: Cow<'static, str>,
    /// Detailed error metadata.
    /// The contents of this field is determined by `error_code`.
    #[schema(value_type = Value)]
    pub details: JsonValue,
}

/// Error trait which internal errors must implement such that it
/// can be transformed to a complete JSON error response.
///
/// An error that is also an HTTP response, an actix `ResponseError`, converts to an
/// [`ErrorResponse`] that is logged by its status code.
pub trait DetailedError: StdError + Serialize {
    /// Identifying name of the error.
    fn error_code(&self) -> Cow<'static, str>;

    /// The level to log the error at.
    fn log_level(&self) -> Level {
        Level::ERROR
    }

    /// The text of the error for a log line at the `info` level or above.
    ///
    /// A log at these levels must not hold pipeline data: the content of a
    /// record, a value of a column, the text of a query. An error whose text
    /// can quote pipeline data gives a text without it here, and its full
    /// text only to the API and to the `debug` level. The default is the full
    /// text, for an error that holds no pipeline data.
    fn log_message(&self) -> String {
        self.to_string()
    }
}

/// How many bytes of a text [`debug_detail`] keeps. The log line can be
/// longer: it also has a note that says how many bytes were cut, and the
/// escapes of the line breaks.
pub const MAX_DEBUG_DETAIL_BYTES: usize = 512;

/// The full text of an error for a log line at the `debug` level: with the
/// registered secrets replaced, then cut to [`MAX_DEBUG_DETAIL_BYTES`]. The
/// full text can quote pipeline data, and the `debug` level must have only
/// the minimum: for example the start of the first of many parse errors, and
/// not all of them. The redaction comes first: the log formatter cannot find
/// a secret that the cut has split.
///
/// The last step escapes backslashes and line breaks, so that the text is
/// one log line. Write it with [`crate::log_debug_data!`], or on a `debug`
/// line with the target [`USER_DATA_LOG_TARGET`], so that a support bundle
/// with `no_user_data` can leave out the line.
///
/// ```
/// use feldera_types::error::debug_detail;
/// assert_eq!(debug_detail("short"), "short");
/// let long = "x".repeat(600);
/// assert!(debug_detail(&long).ends_with("... (88 more bytes)"));
/// ```
pub fn debug_detail(text: &str) -> Cow<'_, str> {
    one_line_detail(secret_redactor().redact(text))
}

/// As [`debug_detail`], for the hook of a panic: it does not wait for the
/// secret registry, which the thread that panics can hold. If the registry is
/// held, the text is left out.
pub fn debug_detail_of_panic(text: &str) -> String {
    one_line_detail(secret_redactor().redact_for_panic(text)).into_owned()
}

/// Writes one line at the `debug` level that can hold pipeline data. The text
/// goes through [`debug_detail`], and the line has the target
/// [`USER_DATA_LOG_TARGET`]:
/// the runner removes such a line from a log that a client requests with
/// `no_user_data`. The first argument is the logging crate of the caller,
/// `log` or `tracing`.
#[macro_export]
macro_rules! log_debug_data {
    ($logger:ident, $($arg:tt)+) => {
        $logger::debug!(
            target: $crate::constants::USER_DATA_LOG_TARGET,
            "{}",
            $crate::error::debug_detail(&format!($($arg)+))
        )
    };
}

/// What a log line at the `info` level or above has in the place of a text
/// that can hold pipeline data. Use it only where a line at the `debug` level
/// has the text: [`log_debug_detail`] writes that line.
pub const DATA_WITHHELD: &str =
    "the error text can hold pipeline data, so the log has it only at the debug level";

/// What a log line at the `info` level or above has in the place of a panic
/// message.
pub const PANIC_MESSAGE_WITHHELD: &str =
    "the panic message can hold pipeline data, so the log has it only at the debug level";

/// Writes the full text of `error` at the `debug` level, with
/// [`crate::log_debug_data!`], when it is not its log text. Call it after a
/// log line at a higher level that has [`DetailedError::log_message`], so
/// that the line can say that the `debug` level has the error text.
pub fn log_debug_detail<E: DetailedError + ?Sized>(error: &E) {
    if log::log_enabled!(target: USER_DATA_LOG_TARGET, log::Level::Debug) {
        let full = error.to_string();
        if full != error.log_message() {
            crate::log_debug_data!(log, "{full}");
        }
    }
}

fn one_line_detail(mut text: Cow<'_, str>) -> Cow<'_, str> {
    if text.len() > MAX_DEBUG_DETAIL_BYTES {
        let end = text.floor_char_boundary(MAX_DEBUG_DETAIL_BYTES);
        text = Cow::Owned(format!(
            "{}... ({} more bytes)",
            &text[..end],
            text.len() - end
        ));
    }
    if text.contains(['\\', '\n', '\r']) {
        text = Cow::Owned(
            text.replace('\\', "\\\\")
                .replace('\n', "\\n")
                .replace('\r', "\\r"),
        );
    }
    text
}

/// An error from the engine that runs a pipeline's circuit, where the engine's own error type
/// is unknown: inside the pipeline controller's errors. It reports what a [`DetailedError`]
/// reports, and it serializes behind a pointer.
pub trait EngineError: StdError + erased_serde::Serialize + Send + Sync + 'static {
    /// Identifying name of the error, as [`DetailedError::error_code`] gives it.
    fn error_code(&self) -> Cow<'static, str>;

    /// The kind of the I/O error that caused this error, if an I/O error did.
    fn io_error_kind(&self) -> Option<std::io::ErrorKind> {
        None
    }

    /// The text of the error for a log line at the `info` level or above, as
    /// [`DetailedError::log_message`] gives it. The default is the error code:
    /// an engine lists the errors whose text has no pipeline data.
    fn log_message(&self) -> String {
        format!("{}: {DATA_WITHHELD}", self.error_code())
    }
}

erased_serde::serialize_trait_object!(EngineError);

impl<E> From<&E> for ErrorResponse
where
    E: DetailedError + ResponseError,
{
    /// Transform the detailed error to a complete JSON error response.
    /// - The message is retrieved using `to_string()` (available due to trait `StdError`)
    /// - The status code determines the level of the log statement during this function
    ///   (available due to trait `ResponseError`)
    /// - The details are retrieved by serializing to JSON (available due to trait `Serialize`)
    fn from(error: &E) -> ErrorResponse {
        Self::from_error(error)
    }
}

impl ErrorResponse {
    pub fn from_error<E>(error: &E) -> Self
    where
        E: DetailedError + ResponseError,
    {
        // Transform the error into a response
        let response = Self::from_error_nolog(error);
        // The log gets the text without pipeline data. The response has the
        // full text. A resolved secret value shows as its reference in both.
        let log_message = secret_redactor().redact(&error.log_message()).into_owned();
        if log_message != response.message {
            crate::log_debug_data!(
                log,
                "[HTTP error] {} {}: {}",
                error.status_code(),
                response.error_code,
                response.message
            );
        }

        // Log based on the status code
        if error.status_code().is_success() {
            // The status code should not be successful for an error response
            error!(
                "[HTTP error (caused by implementation)] expected error but got success status code {} {}: {}",
                error.status_code(),
                response.error_code,
                log_message
            );
        } else if error.status_code().is_client_error() {
            // Client-caused error responses
            info!(
                "[HTTP error (caused by client)] {} {}: {}",
                error.status_code(),
                response.error_code,
                log_message
            );
        } else if error.status_code() == StatusCode::SERVICE_UNAVAILABLE {
            info!(
                "[HTTP error] {} {}: {}",
                error.status_code(),
                response.error_code,
                log_message
            );
        } else {
            // All other status responses should not occur in the implementation,
            // and thus are logged as errors. Many of the implementation errors are
            // represented as Internal Server Errors (500).
            error!(
                "[HTTP error (caused by implementation)] {} {}: {}",
                error.status_code(),
                response.error_code,
                log_message
            );
        }

        // Print error backtrace if available for an internal server error
        if error.status_code() == StatusCode::INTERNAL_SERVER_ERROR
            && let Some(backtrace) = response
                .details
                .get("backtrace")
                .and_then(JsonValue::as_str)
        {
            error!("Error backtrace:\n{backtrace}");
        }

        response
    }

    pub fn from_error_nolog<E>(error: &E) -> Self
    where
        E: DetailedError,
    {
        // A resolved secret value that the error copied shows as its reference.
        let redactor = secret_redactor();
        let message = redactor.redact(&error.to_string()).into_owned();
        let error_code = error.error_code();
        let mut details = serde_json::to_value(error).unwrap_or_else(|e| {
            JsonValue::String(format!("Failed to serialize error. Details: '{e}'"))
        });
        redactor.redact_json(&mut details);

        Self {
            message,
            error_code,
            details,
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{DetailedError, ErrorResponse};
    use crate::secret_redaction::secret_redactor;
    use actix_web::ResponseError;
    use actix_web::http::StatusCode;
    use serde::Serialize;
    use serde_json::json;
    use std::borrow::Cow;
    use std::sync::{Mutex, Once};
    use thiserror::Error as ThisError;

    /// Keeps each line that the `log` macros of this process write.
    struct Capture(Mutex<Vec<String>>);

    impl log::Log for Capture {
        fn enabled(&self, _: &log::Metadata) -> bool {
            true
        }
        fn log(&self, record: &log::Record) {
            let line = format!("{} {}: {}", record.level(), record.target(), record.args());
            self.0.lock().unwrap().push(line);
        }
        fn flush(&self) {}
    }

    static CAPTURE: Capture = Capture(Mutex::new(Vec::new()));

    /// The captured log lines that hold `marker`.
    fn log_lines_with(marker: &str, f: impl FnOnce()) -> Vec<String> {
        static INSTALL: Once = Once::new();
        INSTALL.call_once(|| {
            log::set_logger(&CAPTURE).unwrap();
            log::set_max_level(log::LevelFilter::Debug);
        });
        f();
        let lines = CAPTURE.0.lock().unwrap();
        lines
            .iter()
            .filter(|l| l.contains(marker))
            .cloned()
            .collect()
    }

    /// An error of the server (500), with a text for the log that leaves out `record`.
    #[derive(Debug, Serialize, ThisError)]
    #[error("{code}: cannot store {record} at {uri}")]
    struct StoreError {
        code: &'static str,
        record: String,
        uri: String,
    }

    impl DetailedError for StoreError {
        fn error_code(&self) -> Cow<'static, str> {
            Cow::from(self.code)
        }
        fn log_message(&self) -> String {
            format!("{}: cannot store a record at {}", self.code, self.uri)
        }
    }

    impl ResponseError for StoreError {
        fn status_code(&self) -> StatusCode {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }

    /// The log line of an error response has the text for the log: no
    /// pipeline data at the `error` level, and no resolved secret at any
    /// level. The response has the full text.
    #[test]
    fn the_log_of_a_response_has_no_record_and_no_secret() {
        let uri = "postgres://feldera:log-line-test-secret@db:5432/app";
        secret_redactor().register("${secret:kubernetes:log/uri}", uri);
        let error = StoreError {
            code: "StoreErrorLogTest",
            record: "record-value-2136".to_string(),
            uri: uri.to_string(),
        };
        let mut response = None;
        let lines = log_lines_with("StoreErrorLogTest", || {
            response = Some(ErrorResponse::from_error(&error));
        });
        let response = response.unwrap();
        assert!(response.message.contains("record-value-2136"));
        assert!(!response.message.contains("log-line-test-secret"));

        assert!(!lines.is_empty());
        for line in &lines {
            assert!(!line.contains("log-line-test-secret"), "{line}");
            assert!(line.contains("${secret:kubernetes:log/uri}"), "{line}");
        }
        let (debug, others): (Vec<_>, Vec<_>) =
            lines.iter().partition(|line| line.starts_with("DEBUG"));
        assert_eq!(others.len(), 1, "{lines:?}");
        assert!(others[0].starts_with("ERROR"), "{lines:?}");
        assert!(!others[0].contains("record-value-2136"), "{lines:?}");
        assert_eq!(debug.len(), 1, "{lines:?}");
        assert!(debug[0].contains("record-value-2136"), "{lines:?}");
    }

    /// `log_debug_detail` writes the full text at `debug`, only when it is not
    /// the log text.
    #[test]
    fn the_debug_detail_of_an_error_is_written_once() {
        use super::log_debug_detail;
        let error = StoreError {
            code: "StoreErrorDebugDetail",
            record: "record-value-4242".to_string(),
            uri: "db".to_string(),
        };
        let lines = log_lines_with("StoreErrorDebugDetail", || log_debug_detail(&error));
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].starts_with("DEBUG"), "{lines:?}");
        assert!(lines[0].contains("record-value-4242"), "{lines:?}");
    }

    #[test]
    fn debug_detail_is_one_marked_line() {
        let secret = "line-detail-secret-8267";
        let reference = "${secret:kubernetes:detail/key}";
        secret_redactor().register(reference, secret);
        let prefix = format!("line-detail-8267\n\r\\{reference} ");
        let fill = "x".repeat(super::MAX_DEBUG_DETAIL_BYTES - prefix.len());
        let lines = log_lines_with("line-detail-8267", || {
            crate::log_debug_data!(log, "line-detail-8267\n\r\\{secret} {fill}tail");
        });
        assert_eq!(
            lines,
            [format!(
                r"DEBUG feldera_user_data: line-detail-8267\n\r\\{reference} {fill}... (4 more bytes)"
            )]
        );
    }

    #[derive(Debug, Serialize, ThisError)]
    #[error("connection to {uri} refused")]
    struct ConnectError {
        uri: String,
    }

    impl DetailedError for ConnectError {
        fn error_code(&self) -> Cow<'static, str> {
            Cow::from("ConnectError")
        }
    }

    /// The message and the details of a response show a resolved secret as
    /// its reference.
    #[test]
    fn response_shows_the_secret_reference_not_the_value() {
        let uri = "postgres://feldera:response-test-secret@db:5432/app";
        secret_redactor().register("${secret:kubernetes:pg/uri}", uri);

        let response = ErrorResponse::from_error_nolog(&ConnectError {
            uri: uri.to_string(),
        });

        assert_eq!(
            response.message,
            "connection to ${secret:kubernetes:pg/uri} refused"
        );
        assert_eq!(
            response.details,
            json!({"uri": "${secret:kubernetes:pg/uri}"})
        );
    }

    /// A secret that crosses the cut is replaced before the cut, so no part
    /// of it is in the detail.
    #[test]
    fn the_debug_detail_redacts_before_it_cuts() {
        use super::{MAX_DEBUG_DETAIL_BYTES, debug_detail};
        let secret = "cut-secret-2136-abcdefghijklmnopqrstuvwxyz";
        secret_redactor().register("${secret:kubernetes:cut/secret}", secret);
        let text = format!("{} {secret} tail", "x".repeat(MAX_DEBUG_DETAIL_BYTES - 10));
        let detail = debug_detail(&text);
        assert!(!detail.contains("cut-sec"), "{detail}");
    }
}
