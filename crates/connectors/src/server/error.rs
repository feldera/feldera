//! Error type returned by HTTP endpoints of the pipeline runner server.
//!
//! [`PipelineError`] is the top-level error type returned by HTTP endpoints of
//! the pipeline runner server.  Other error types, defined by the controller,
//! by various transport and format adapters, and by the engine, are returned as
//! variants of this type.
//!
//! ## Error hierarchy
//!
//! At a high level, the error hierarchy looks like this:
//!
//! * [`PipelineError`], in this module, include errors related to interacting
//!   with the client via HTTP endpoints (e.g., invalid API arguments).  In some
//!   variants, it embeds:
//!
//!    * [`controller::ControllerError`](ControllerError), for errors that arise
//!      from operating a streaming pipeline consisting of input adapters, output adapters,
//!      and a DBSP circuit, via the controller API.  In some variants, it embeds:
//!
//!      * The engine's error, an [`EngineError`](feldera_types::error::EngineError)
//!        in [`ControllerError::DbspError`], which indicates invalid pipeline or
//!        endpoint configuration.
//!      * [`ConfigError`](feldera_adapterlib::errors::controller::ConfigError)
//!      * [`ControllerError::InputTransportError`]<br>
//!        [`ControllerError::OutputTransportError`]<br>
//!        [`ControllerError::ParseError`]<br>
//!        [`ControllerError::EncodeError`]<br> Errors that transport and format
//!        adapters return as dynamically typed [`anyhow::Error`] instances.
//!
//! ## [`struct ErrorResponse`](`ErrorResponse`)
//!
//! This type represents the body of an HTTP error response returned by all
//! endpoints in this crate and in the manager crate.  An instance of
//! [`ErrorResponse`] can be generated from any type that implements `trait
//! DetailedError`, including all types in our error hierarchy.
//!
//! ## Implementing `trait ResponseError`
//!
//! Finally, we implement the `actix-web` `ResponseError` trait for
//! [`PipelineError`], which allows [`PipelineError`] to be returned as an error
//! type by HTTP endpoints.

use crate::{ControllerError, ParseError, dyn_event};
use actix_web::{
    HttpResponse, HttpResponseBuilder, ResponseError,
    body::BoxBody,
    http::{StatusCode, header::RETRY_AFTER},
};
use anyhow::Error as AnyError;
use arrow::error::ArrowError;
use datafusion::error::DataFusionError;
use feldera_adapterlib::format::DATA_WITHHELD;
use feldera_types::error::DetailedError;
use feldera_types::log_debug_data;
use feldera_types::runtime_status::RuntimeDesiredStatus;
use feldera_types::secret_redaction::secret_redactor;
use parquet::errors::ParquetError;
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use std::{
    borrow::Cow,
    error::Error as StdError,
    fmt::{Display, Error as FmtError, Formatter},
    sync::Arc,
};
use tracing::{Level, error, warn};
use utoipa::ToSchema;
use uuid::Uuid;

pub const MAX_REPORTED_PARSE_ERRORS: usize = 1_000;

/// Information returned by REST API endpoints on error.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct ErrorResponse {
    /// Human-readable error message.
    #[schema(example = "Unknown input format 'xml'.")]
    pub message: String,
    /// Error code is a string that specifies this error type.
    #[schema(example = "UnknownInputFormat")]
    pub error_code: Cow<'static, str>,
    /// Detailed error metadata.
    /// The contents of this field is determined by `error_code`.
    #[schema(value_type=Value)]
    pub details: JsonValue,
}

impl<E> From<&E> for ErrorResponse
where
    E: DetailedError,
{
    fn from(error: &E) -> ErrorResponse {
        Self::from_error(error)
    }
}

impl ErrorResponse {
    pub fn from_anyerror(error: &AnyError) -> Self {
        let message = secret_redactor().redact(&error.to_string()).into_owned();
        let error_code = Cow::from("UnknownError");

        error!("[HTTP error response] {error_code}: {message}");
        warn!("Backtrace: {:#?}", error.backtrace());

        Self {
            message,
            error_code,
            details: json!(null),
        }
    }

    pub fn from_error<E>(error: &E) -> Self
    where
        E: DetailedError,
    {
        let result = Self::from_error_nolog(error);

        // The log gets the text without pipeline data. The response has the
        // full text.
        let log_message = secret_redactor().redact(&error.log_message()).into_owned();
        if log_message != result.message {
            log_debug_data!(
                tracing,
                "[HTTP error response] {}: {}",
                result.error_code,
                result.message
            );
        }
        dyn_event!(
            error.log_level(),
            "[HTTP error response] {}: {}",
            result.error_code,
            log_message
        );
        // Uncomment this when all pipeline manager errors implement `ResponseError`
        // if error.status_code() == StatusCode::INTERNAL_SERVER_ERROR {
        if let Some(backtrace) = result.details.get("backtrace").and_then(JsonValue::as_str) {
            error!("Error backtrace:\n{backtrace}");
        }
        // }

        result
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

/// Seconds that a client waits before it sends again an `/ingress` request that
/// [`PipelineError::IngressPaused`] refused.
const INGRESS_PAUSED_RETRY_AFTER_SECONDS: u32 = 5;

/// Top-level error type returned by the pipeline server.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum PipelineError {
    Initializing,
    AwaitingApproval,
    Terminating,
    InitializationError {
        error: Arc<ControllerError>,
    },
    PrometheusError {
        error: String,
    },
    MissingUrlEncodedParam {
        param: &'static str,
    },
    InvalidParam {
        error: String,
    },
    ApiConnectionLimit,
    /// An `/ingress` request found the table's HTTP input endpoint paused and
    /// was refused before the endpoint accepted any of its data.
    IngressPaused {
        /// How long the request waited for the endpoint.
        waited_seconds: u64,
    },
    ControllerError {
        // Fold `ControllerError` directly into `PipelineError` to simplify
        // the error hierarchy from the user's perspective.
        #[serde(flatten)]
        error: Arc<ControllerError>,
    },
    ParseErrors {
        num_errors: u64,
        errors: Vec<ParseError>,
    },
    HeapProfilerError {
        error: String,
    },
    AdHocQueryError {
        error: String,
        #[serde(skip)]
        df: Option<Box<DataFusionError>>,
    },
    Suspended,
    InvalidActivateStatus(RuntimeDesiredStatus),
    InvalidTransition(&'static str, RuntimeDesiredStatus),
    IncarnationUuidMismatch {
        /// The UUID in the request.
        requested: Uuid,
        /// The incarnation UUID of the running pipeline.
        expected: Uuid,
    },
    /// A request for a `/coordination` route to a pipeline that has no coordinator.
    NoCoordinator,
    /// An `/ingress` request has the idempotency key of an earlier request
    /// with other data.
    IdempotencyKeyMismatch {
        key: String,
    },
    /// An `/ingress` request has the idempotency key of a request that is
    /// still running.
    IdempotencyKeyInProgress {
        key: String,
    },
}

impl PipelineError {
    /// The seconds in the `Retry-After` header of an answer with
    /// [PipelineError::IdempotencyKeyInProgress].  The pipeline cannot know
    /// when the other request ends, so this is a hint.
    pub const IDEMPOTENCY_KEY_RETRY_AFTER_SECS: u64 = 5;
}

impl From<ControllerError> for PipelineError {
    fn from(error: ControllerError) -> Self {
        Self::ControllerError {
            error: Arc::new(error),
        }
    }
}

impl From<Arc<ControllerError>> for PipelineError {
    fn from(error: Arc<ControllerError>) -> Self {
        Self::ControllerError { error }
    }
}

impl From<DataFusionError> for PipelineError {
    fn from(error: DataFusionError) -> Self {
        Self::AdHocQueryError {
            // Until https://github.com/apache/datafusion/issues/14080 is fixed, we'll
            // remove the `DataFusionError::External` strings of the error message
            //
            // Tracking issue: https://github.com/feldera/feldera/issues/3215
            error: error.to_string().replace("External error: ", ""),
            df: Some(Box::new(error)),
        }
    }
}

impl From<ArrowError> for PipelineError {
    fn from(error: ArrowError) -> Self {
        Self::AdHocQueryError {
            error: error.to_string(),
            df: None,
        }
    }
}

impl From<ParquetError> for PipelineError {
    fn from(error: ParquetError) -> Self {
        Self::AdHocQueryError {
            error: error.to_string(),
            df: None,
        }
    }
}

impl StdError for PipelineError {}

impl Display for PipelineError {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), FmtError> {
        match self {
            Self::Initializing => {
                f.write_str("Operation failed because the pipeline has not finished initializing.")
            }
            Self::AwaitingApproval => {
                f.write_str("Operation failed: the pipeline is waiting for approval to bootstrap modified components.")
            }
            Self::Terminating => {
                f.write_str("Operation failed because the pipeline is shutting down.")
            }
            Self::InitializationError{error} => {
                write!(f, "Operation failed because the pipeline failed to initialize. Error details: {error}.")
            }
            Self::PrometheusError{error} => {
                write!(f, "Error retrieving Prometheus metrics: {error}.")
            }
            Self::MissingUrlEncodedParam { param } => {
                write!(f, "Missing URL-encoded parameter '{param}'.")
            }
            Self::InvalidParam { error } => {
                write!(f, "Invalid parameter: {error}.")
            }
            Self::ApiConnectionLimit => {
                f.write_str("The API connections limit has been exceded. Close some of the existing connections before opening new ones.")
            }
            Self::IngressPaused { waited_seconds } => {
                write!(
                    f,
                    "The pipeline accepted no data from this request in {waited_seconds} s, because input to the table is on hold. \
                     Possible causes: the pipeline or the HTTP input connector of the table is paused, the pipeline is bootstrapping, \
                     or the input buffer of the connector is full because the pipeline cannot keep up with its input. \
                     No part of the request was applied. Send the request again when input resumes. \
                     To push data to a pipeline that you paused on purpose, set 'force=true'."
                )
            }
            Self::ControllerError{ error } => {
                error.fmt(f)
            }
            Self::ParseErrors{ num_errors, errors } => {
                if *num_errors > errors.len() as u64 {
                    write!(f, "Errors parsing input data (reporting {} out of {} total errors):", errors.len(), num_errors)?;
                    for error in errors.iter() {
                        write!(f, "\n    {error}")?;
                    }
                    Ok(())
                } else {
                    write!(f, "Errors parsing input data ({} errors):", errors.len())?;
                    for error in errors.iter() {
                        write!(f, "\n    {error}")?;
                    }
                    Ok(())
                }
            }
            Self::HeapProfilerError {error} => {
                write!(f, "Heap profiler error: {error}.")
            }
            Self::AdHocQueryError {error, df: _} => {
                write!(f, "Error during query processing: {error}.")
            }
            Self::Suspended => {
                write!(f, "Operation failed because the pipeline has been suspended.")
            }
            Self::InvalidActivateStatus(status) => {
                write!(
                    f,
                    "Invalid activation status {status:?} (only running and paused are valid)"
                )
            }
            Self::InvalidTransition(transition, status) => {
                write!(f, "Cannot execute {transition} transition starting from {status:?}")
            }
            Self::IncarnationUuidMismatch { requested, expected } => write!(f, "Incarnation UUID mismatch ({requested} in request, expected {expected})"),
            Self::NoCoordinator => f.write_str("This pipeline has no coordinator, so it does not serve the /coordination routes. Only a host of a multihost pipeline serves them."),
            Self::IdempotencyKeyMismatch { key } => write!(f, "An earlier request with idempotency key '{key}' had other data. Use a new key for new data."),
            Self::IdempotencyKeyInProgress { key } => write!(f, "A request with idempotency key '{key}' is still running. Send the request again later."),
        }
    }
}

impl DetailedError for PipelineError {
    fn error_code(&self) -> Cow<'static, str> {
        match self {
            Self::Initializing => Cow::from("Initializing"),
            Self::AwaitingApproval => Cow::from("AwaitingApproval"),
            Self::Terminating => Cow::from("Terminating"),
            Self::InitializationError { .. } => Cow::from("InitializationError"),
            Self::PrometheusError { .. } => Cow::from("PrometheusError"),
            Self::MissingUrlEncodedParam { .. } => Cow::from("MissingUrlEncodedParam"),
            Self::InvalidParam { .. } => Cow::from("InvalidParam"),
            Self::ApiConnectionLimit => Cow::from("ApiConnectionLimit"),
            Self::IngressPaused { .. } => Cow::from("IngressPaused"),
            Self::ParseErrors { .. } => Cow::from("ParseErrors"),
            Self::ControllerError { error } => error.error_code(),
            Self::HeapProfilerError { .. } => Cow::from("HeapProfilerError"),
            Self::AdHocQueryError { .. } => Cow::from("AdHocQueryError"),
            Self::Suspended => Cow::from("Suspended"),
            Self::InvalidActivateStatus(_) => Cow::from("InvalidActivateStatus"),
            Self::InvalidTransition(_, _) => Cow::from("InvalidTransition"),
            Self::IncarnationUuidMismatch { .. } => Cow::from("IncarnationUuidMismatch"),
            Self::NoCoordinator => Cow::from("NoCoordinator"),
            Self::IdempotencyKeyMismatch { .. } => Cow::from("IdempotencyKeyMismatch"),
            Self::IdempotencyKeyInProgress { .. } => Cow::from("IdempotencyKeyInProgress"),
        }
    }

    fn log_level(&self) -> Level {
        match self {
            Self::Initializing => Level::INFO,
            Self::Terminating => Level::INFO,
            // Normal operation of a pipeline under backpressure.
            Self::IngressPaused { .. } => Level::INFO,
            Self::ControllerError { error } => error.log_level(),
            _ => Level::ERROR,
        }
    }

    /// The text for a log at the `info` level and above. Each variant is listed:
    /// a new variant needs a decision.
    ///
    /// | Error | Text for the log |
    /// |---|---|
    /// | Controller error | What the controller error gives |
    /// | Parse errors of `/ingress` | Their number. Each one can quote its record |
    /// | Ad hoc query error | No query engine text: it can quote the query and values of rows |
    /// | Invalid parameter | No text: a parameter can be a value of the data, such as `/ingress` metadata |
    /// | Idempotency key errors | No key: the client chooses it, and it can be a value of the data |
    /// | Other errors | The full text |
    fn log_message(&self) -> String {
        match self {
            Self::InitializationError { error } => format!(
                "Operation failed because the pipeline failed to initialize. Error details: {}.",
                error.log_message()
            ),
            Self::ControllerError { error } => error.log_message(),
            Self::ParseErrors { num_errors, .. } => format!(
                "Errors parsing input data ({num_errors} errors): {DATA_WITHHELD}. \
                 The response has the full text"
            ),
            Self::AdHocQueryError { .. } => format!(
                "Error during query processing: {DATA_WITHHELD}. The response has the full text"
            ),
            Self::InvalidParam { .. } => {
                format!("Invalid parameter: {DATA_WITHHELD}. The response has the full text")
            }
            Self::IdempotencyKeyMismatch { .. } => format!(
                "An earlier request with the same idempotency key had other data: \
                 {DATA_WITHHELD}. The response has the full text"
            ),
            Self::IdempotencyKeyInProgress { .. } => format!(
                "A request with the same idempotency key is still running: \
                 {DATA_WITHHELD}. The response has the full text"
            ),
            Self::Initializing
            | Self::AwaitingApproval
            | Self::Terminating
            | Self::PrometheusError { .. }
            | Self::MissingUrlEncodedParam { .. }
            | Self::ApiConnectionLimit
            | Self::IngressPaused { .. }
            | Self::HeapProfilerError { .. }
            | Self::Suspended
            | Self::InvalidActivateStatus(_)
            | Self::InvalidTransition(..)
            | Self::IncarnationUuidMismatch { .. }
            | Self::NoCoordinator => self.to_string(),
        }
    }
}

// Implement `ResponseError`, so that `PipelineError` can be returned as error
// type by HTTP endpoint handlers.
impl ResponseError for PipelineError {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::Initializing => StatusCode::SERVICE_UNAVAILABLE,
            Self::AwaitingApproval => StatusCode::SERVICE_UNAVAILABLE,
            Self::Terminating => StatusCode::GONE,
            Self::InitializationError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::PrometheusError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::MissingUrlEncodedParam { .. } => StatusCode::BAD_REQUEST,
            Self::InvalidParam { .. } => StatusCode::BAD_REQUEST,
            Self::ApiConnectionLimit => StatusCode::TOO_MANY_REQUESTS,
            Self::IngressPaused { .. } => StatusCode::TOO_MANY_REQUESTS,
            Self::ParseErrors { .. } => StatusCode::BAD_REQUEST,
            Self::HeapProfilerError { .. } => StatusCode::BAD_REQUEST,
            Self::ControllerError { error } => error.status_code(),
            Self::AdHocQueryError { .. } => StatusCode::BAD_REQUEST,
            Self::Suspended => StatusCode::SERVICE_UNAVAILABLE,
            Self::InvalidActivateStatus(_) => StatusCode::BAD_REQUEST,
            Self::InvalidTransition(_, _) => StatusCode::BAD_REQUEST,
            Self::IncarnationUuidMismatch { .. } => StatusCode::BAD_REQUEST,
            Self::NoCoordinator => StatusCode::BAD_REQUEST,
            Self::IdempotencyKeyMismatch { .. } => StatusCode::UNPROCESSABLE_ENTITY,
            Self::IdempotencyKeyInProgress { .. } => StatusCode::CONFLICT,
        }
    }

    fn error_response(&self) -> HttpResponse<BoxBody> {
        let mut builder = HttpResponseBuilder::new(self.status_code());
        match self {
            Self::IngressPaused { .. } => {
                builder
                    .insert_header((RETRY_AFTER, INGRESS_PAUSED_RETRY_AFTER_SECONDS.to_string()));
            }
            Self::IdempotencyKeyInProgress { .. } => {
                builder.insert_header((RETRY_AFTER, Self::IDEMPOTENCY_KEY_RETRY_AFTER_SECS));
            }
            _ => {}
        }
        builder.json(ErrorResponse::from_error(self))
    }
}

impl PipelineError {
    pub fn parse_errors<'a, I: IntoIterator<Item = &'a ParseError>>(
        num_errors: usize,
        errors: I,
    ) -> Self {
        Self::ParseErrors {
            num_errors: num_errors as u64,
            errors: errors.into_iter().cloned().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ErrorResponse, INGRESS_PAUSED_RETRY_AFTER_SECONDS, PipelineError};
    use actix_web::ResponseError;
    use actix_web::http::{StatusCode, header::RETRY_AFTER};

    /// A request whose idempotency key is in progress gets 409 with
    /// `Retry-After`, which the Python SDK obeys.
    #[test]
    fn idempotency_key_in_progress_has_retry_after() {
        let response = PipelineError::IdempotencyKeyInProgress { key: "k".into() }.error_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(response.headers().get(RETRY_AFTER).unwrap(), "5");
    }

    use feldera_types::error::DetailedError;
    use feldera_types::secret_redaction::secret_redactor;
    use serde::Serialize;
    use serde_json::json;
    use std::borrow::Cow;

    /// The Python SDK sends a non-idempotent request again only after a 408
    /// or a 429, and it waits as `Retry-After` says.
    #[test]
    fn ingress_paused_is_a_429_with_retry_after() {
        let error = PipelineError::IngressPaused { waited_seconds: 20 };
        let response = error.error_response();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            response.headers().get(RETRY_AFTER).unwrap(),
            &INGRESS_PAUSED_RETRY_AFTER_SECONDS.to_string()
        );
        assert_eq!(error.error_code(), "IngressPaused");
    }

    /// Exercise the production JSON formatter with the real registry. Serde
    /// escapes rejected strings, and JSON adds another escaping layer.
    #[test]
    fn json_logs_redact_escaped_secret_values() {
        use crate::server::SecretLineRedactor;
        use feldera_observability::json_logging::{JsonPipelineFormat, LogIdentity};
        use feldera_types::format::avro::AvroEncoderConfig;
        use std::sync::{Arc, Mutex};
        use tracing_subscriber::layer::SubscriberExt;

        #[derive(Clone, Default)]
        struct Buffer(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buffer {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl tracing_subscriber::fmt::MakeWriter<'_> for Buffer {
            type Writer = Self;
            fn make_writer(&self) -> Self {
                self.clone()
            }
        }

        for secret in ["json-log-quote\"secret2136", "json-log-back\\slash2136"] {
            let reference = "${secret:kubernetes:logging/password}";
            secret_redactor().register(reference, secret);
            let cause =
                serde_json::from_value::<AvroEncoderConfig>(json!({"registry_urls": secret}))
                    .unwrap_err();
            let buffer = Buffer::default();
            let subscriber = tracing_subscriber::registry().with(
                tracing_subscriber::fmt::layer()
                    .event_format(
                        JsonPipelineFormat::new(LogIdentity::Pipeline {
                            pipeline_name: None,
                            pipeline_id: None,
                        })
                        .with_redaction(SecretLineRedactor(secret_redactor())),
                    )
                    .with_writer(buffer.clone()),
            );
            tracing::subscriber::with_default(subscriber, || {
                tracing::error!("Error initializing the pipeline: {cause}.");
            });
            let line = buffer.0.lock().unwrap();
            let log: serde_json::Value = serde_json::from_slice(&line).unwrap();
            let message = log["fields"]["message"].as_str().unwrap();
            assert!(message.contains(reference), "{message}");
            assert!(!message.contains("json-log-"), "{message}");
            assert!(message.contains("expected a sequence"), "{message}");
        }
    }

    /// Exercise both transport construction entry points, then the production
    /// log/response sinks with a dependency diagnostic that repeats credentials.
    #[cfg(feature = "with-kafka")]
    #[test]
    fn transport_registration_precedes_diagnostics() {
        use crate::server::SecretLineRedactor;
        use crate::transport::{
            input_transport_config_to_endpoint, output_transport_config_to_endpoint,
        };
        use feldera_observability::json_logging::{JsonPipelineFormat, LogIdentity};
        use feldera_observability::log_redaction::RedactingMakeWriter;
        use feldera_types::config::TransportConfig;
        use std::sync::{Arc, Mutex};
        use tokio_util::sync::CancellationToken;
        use tracing_subscriber::layer::SubscriberExt;

        #[derive(Clone, Default)]
        struct Buffer(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buffer {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl tracing_subscriber::fmt::MakeWriter<'_> for Buffer {
            type Writer = Self;
            fn make_writer(&self) -> Self {
                self.clone()
            }
        }
        for json_logs in [false, true] {
            let secrets = tempfile::tempdir().unwrap();
            let directory = secrets.path().join("kubernetes/registration");
            std::fs::create_dir_all(&directory).unwrap();
            let topic = format!("private-topic-registration-{json_logs}-2136");
            let free_form = format!("freeform-registration-{json_logs}-2136");
            let password = format!("inline-registration-{json_logs}-quote\"2136");
            std::fs::write(directory.join("topic"), &topic).unwrap();
            std::fs::write(directory.join("free"), &free_form).unwrap();
            let buffer = Buffer::default();
            let json_layer = json_logs.then(|| {
                tracing_subscriber::fmt::layer()
                    .event_format(
                        JsonPipelineFormat::new(LogIdentity::Pipeline {
                            pipeline_name: None,
                            pipeline_id: None,
                        })
                        .with_redaction(SecretLineRedactor(secret_redactor())),
                    )
                    .with_writer(buffer.clone())
            });
            let text_layer = (!json_logs).then(|| {
                tracing_subscriber::fmt::layer()
                    .with_ansi(false)
                    .with_writer(RedactingMakeWriter::new(
                        SecretLineRedactor(secret_redactor()),
                        buffer.clone(),
                    ))
            });
            let subscriber = tracing_subscriber::registry()
                .with(json_layer)
                .with(text_layer);
            tracing::subscriber::with_default(subscriber, || {
                for (name, field_password) in [
                    ("kafka_input", format!("input-{password}")),
                    ("kafka_output", password.clone()),
                ] {
                    let config: TransportConfig = serde_json::from_value(json!({"name":name,"config":{
                        "topic":"${secret:kubernetes:registration/topic}", "sasl.password":field_password,
                        "invalid.option":"${secret:kubernetes:registration/free}", "bootstrap.servers":"127.0.0.1:1"
                    }})).unwrap();
                    let original = config.clone();
                    let redactor = Arc::default();
                    if name == "kafka_input" {
                        // This constructor only validates/stores the config; it
                        // does not contact Kafka until its reader is opened.
                        assert!(
                            input_transport_config_to_endpoint(
                                &config,
                                "registered",
                                secrets.path(),
                                None,
                                &redactor,
                            )
                            .unwrap()
                            .is_some()
                        );
                    } else {
                        // An unknown librdkafka option fails before any I/O.
                        let error = output_transport_config_to_endpoint(
                            &config,
                            "registered",
                            false,
                            secrets.path(),
                            None,
                            CancellationToken::new(),
                            &redactor,
                        )
                        .err()
                        .expect("invalid option must fail");
                        assert!(error.to_string().contains("invalid.option"), "{error}");
                    }
                    assert_eq!(config, original);
                    assert_eq!(redactor.redact(&field_password), "[REDACTED]");
                    let error = ConnectError {
                        uri: format!("{field_password} {topic} {free_form}"),
                    };
                    let response = ErrorResponse::from_error_nolog(&error);
                    let serialized = serde_json::to_string(&response).unwrap();
                    assert!(!serialized.contains("inline-registration"), "{serialized}");
                    assert!(
                        !serialized.contains("private-topic-registration"),
                        "{serialized}"
                    );
                    assert!(
                        !serialized.contains("freeform-registration"),
                        "{serialized}"
                    );
                    assert!(serialized.contains("${secret:kubernetes:registration/topic}"));
                    assert!(serialized.contains("${secret:kubernetes:registration/free}"));
                    assert!(serialized.contains("[REDACTED]"));
                    tracing::error!("dependency diagnostic: {error}");
                }
            });
            let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
            assert!(!output.contains("inline-registration"), "{output}");
            assert!(!output.contains("private-topic-registration"), "{output}");
            assert!(!output.contains("freeform-registration"), "{output}");
            assert!(
                output.contains("${secret:kubernetes:registration/topic}"),
                "{output}"
            );
            assert!(output.contains("[REDACTED]"), "{output}");
            if json_logs {
                for line in output.lines() {
                    serde_json::from_str::<serde_json::Value>(line).unwrap();
                }
            }
        }
    }

    #[derive(Debug, Serialize)]
    struct ConnectError {
        uri: String,
    }

    impl std::fmt::Display for ConnectError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "connection to {} refused", self.uri)
        }
    }

    impl std::error::Error for ConnectError {}

    impl DetailedError for ConnectError {
        fn error_code(&self) -> Cow<'static, str> {
            Cow::from("ConnectError")
        }
    }

    /// `/status` builds this response type, not the shared one: it redacts
    /// the same way.
    #[test]
    fn response_shows_the_secret_reference_not_the_value() {
        let uri = "postgres://feldera:server-response-secret@db:5432/app";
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

        let error = anyhow::anyhow!("connect {uri} failed");
        assert_eq!(
            ErrorResponse::from_anyerror(&error).message,
            "connect ${secret:kubernetes:pg/uri} failed"
        );
    }
}

#[cfg(test)]
mod log_message_tests {
    use super::{ErrorResponse, PipelineError};
    use crate::{ControllerError, ParseError};
    use anyhow::anyhow;
    use feldera_types::error::DetailedError;
    use std::sync::{Arc, Mutex};
    use tracing::Level;

    /// A value that stands for the content of a record.
    const RECORD: &str = "record-value-2136";

    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl tracing_subscriber::fmt::MakeWriter<'_> for Buffer {
        type Writer = Self;
        fn make_writer(&self) -> Self {
            self.clone()
        }
    }

    /// What `f` logs at `level` and above.
    fn log_of(level: Level, f: impl FnOnce()) -> String {
        let buffer = Buffer::default();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(level)
            .with_writer(buffer.clone())
            .finish();
        // `tracing` keeps a global maximum level and a cache of which events each subscriber
        // wants; tests on other threads can leave `debug` off. A subscriber that wants `debug`
        // and lives for the whole test binary, and a cache rebuild, keep the `debug` events.
        static KEEP: std::sync::LazyLock<tracing::Dispatch> = std::sync::LazyLock::new(|| {
            tracing::Dispatch::new(
                tracing_subscriber::fmt()
                    .with_max_level(tracing::Level::DEBUG)
                    .with_writer(std::io::sink)
                    .finish(),
            )
        });
        std::sync::LazyLock::force(&KEEP);
        tracing::subscriber::with_default(subscriber, || {
            tracing::callsite::rebuild_interest_cache();
            f()
        });
        let bytes = buffer.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    fn parse_error() -> ParseError {
        ParseError::new(
            format!("invalid type: string \"{RECORD}\", expected i64"),
            Some(3),
            Some("price".to_string()),
            Some(&format!("{{\"price\": \"{RECORD}\"}}")),
            None,
            None,
            None,
        )
    }

    /// The errors that can quote a record, each with a text that is in its log line.
    fn errors_with_a_record() -> Vec<(PipelineError, &'static str)> {
        let parse = ControllerError::parse_error("orders.kafka", parse_error());
        let encode =
            ControllerError::encode_error("totals.http", anyhow!("cannot encode {RECORD}"));
        vec![
            (PipelineError::from(parse), "orders.kafka"),
            (PipelineError::from(encode), "totals.http"),
            (
                PipelineError::ParseErrors {
                    num_errors: 7,
                    errors: vec![parse_error()],
                },
                "7 errors",
            ),
            (
                PipelineError::AdHocQueryError {
                    error: format!("Cannot cast string '{RECORD}' to value of Int64 type"),
                    df: None,
                },
                "Error during query processing",
            ),
            (
                PipelineError::IdempotencyKeyMismatch { key: RECORD.into() },
                "other data",
            ),
            (
                PipelineError::IdempotencyKeyInProgress { key: RECORD.into() },
                "still running",
            ),
        ]
    }

    /// The response of an error has the full text. The log line of the
    /// response has no content of a record at the `info` level and above, and
    /// has it at the `debug` level.
    #[test]
    fn the_log_of_an_error_response_has_no_record() {
        for (error, in_log) in errors_with_a_record() {
            let mut response = None;
            let log = log_of(Level::INFO, || {
                response = Some(ErrorResponse::from_error(&error));
            });
            let response = response.unwrap();
            assert!(response.message.contains(RECORD), "{}", response.message);
            assert!(!log.contains(RECORD), "{log}");
            assert!(log.contains("[HTTP error response]"), "{log}");
            assert!(log.contains(in_log), "{log}");
            assert!(log.contains(&*error.error_code()), "{log}");

            let log = log_of(Level::DEBUG, || {
                ErrorResponse::from_error(&error);
            });
            assert!(log.contains(RECORD), "{log}");
        }
    }

    /// The `debug` level has the start of the full text only: one request
    /// with many bad records does not put all of them in the log.
    #[test]
    fn the_debug_log_of_many_parse_errors_is_bounded() {
        let errors: Vec<ParseError> = (0..1000)
            .map(|i| {
                ParseError::new(
                    format!("invalid value record-{i}-2136"),
                    Some(i),
                    None,
                    Some(&format!("{{\"price\": \"record-{i}-2136\"}}")),
                    None,
                    None,
                    None,
                )
            })
            .collect();
        let error = PipelineError::ParseErrors {
            num_errors: 1000,
            errors,
        };
        let log = log_of(Level::DEBUG, || {
            ErrorResponse::from_error(&error);
        });
        assert!(log.contains("record-0-2136"), "{log}");
        assert!(!log.contains("record-999-2136"), "{log}");
        assert!(log.contains("more bytes)"), "{log}");
        assert!(
            log.len() < 2 * feldera_types::error::MAX_DEBUG_DETAIL_BYTES,
            "{}",
            log.len()
        );
    }

    /// An error without pipeline data keeps its full text in the log, in one line.
    #[test]
    fn the_log_of_an_error_without_a_record_is_complete() {
        let error = PipelineError::MissingUrlEncodedParam { param: "format" };
        let log = log_of(Level::DEBUG, || {
            ErrorResponse::from_error(&error);
        });
        assert!(
            log.contains("Missing URL-encoded parameter 'format'."),
            "{log}"
        );
        assert_eq!(log.matches("[HTTP error response]").count(), 1, "{log}");
    }

    /// The error callback of the controller logs each connector error and
    /// each error of the circuit.
    #[test]
    fn the_log_of_a_controller_error_has_no_record() {
        let parse = ControllerError::parse_error("orders.kafka", parse_error());
        let log = log_of(Level::INFO, || super::super::log_controller_error(&parse));
        assert!(!log.contains(RECORD), "{log}");
        assert!(log.contains("ERROR"), "{log}");
        assert!(log.contains("orders.kafka"), "{log}");
        assert!(log.contains("event #3"), "{log}");

        let log = log_of(Level::DEBUG, || super::super::log_controller_error(&parse));
        assert!(log.contains(RECORD), "{log}");

        // One line, at `error`, for an error of a transport whose errors can
        // go to the log.
        let transport =
            ControllerError::input_transport_error("orders.kafka", true, anyhow!("unreachable"))
                .with_text_in_log(true);
        let log = log_of(Level::DEBUG, || {
            super::super::log_controller_error(&transport)
        });
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 1, "{log}");
        assert!(lines[0].contains("ERROR"), "{log}");
        assert!(lines[0].contains("unreachable"), "{log}");
    }

    #[test]
    fn output_transport_logs_record_only_on_one_marked_debug_line() {
        let inner = feldera_adapterlib::format::ErrorWithUserData::new(
            "cannot write key 'customer-42'",
            "first row\nsecond row",
            None,
        );
        let error = ControllerError::output_transport_error(
            "orders_out",
            false,
            anyhow::Error::new(inner).context("writing a batch"),
        )
        .with_text_in_log(true);
        let log = log_of(Level::DEBUG, || super::super::log_controller_error(&error));
        let lines: Vec<_> = log.lines().collect();
        assert_eq!(lines.len(), 2, "{log}");
        assert!(
            lines[0].contains("ERROR") && lines[0].contains("orders_out"),
            "{log}"
        );
        for data in ["customer-42", "first row", "second row"] {
            assert!(!lines[0].contains(data), "{log}");
        }
        assert!(lines[1].contains("DEBUG feldera_user_data:"), "{log}");
        assert!(lines[1].contains(r"first row\nsecond row"), "{log}");
    }
}
