use feldera_types::size::ConfigSize;
use std::{
    backtrace::Backtrace,
    borrow::Cow,
    error::Error as StdError,
    fmt::{Display, Error as FmtError, Formatter},
    io::{Error as IoError, ErrorKind},
    string::ToString,
};

use crate::bootstrap::BootstrapInfo;
use actix_web::body::BoxBody;
use actix_web::http::StatusCode;
use actix_web::{HttpResponse, HttpResponseBuilder, ResponseError};
use anyhow::Error as AnyError;
use feldera_storage::error::StorageError;
use feldera_types::circuit::LayoutError;
use feldera_types::{
    error::{DetailedError, EngineError, ErrorResponse},
    runtime_status::RuntimeDesiredStatus,
    suspend::SuspendError,
    transaction::TransactionId,
};
use serde::{Serialize, Serializer, ser::SerializeStruct};

use super::journal::StepError;
use crate::{
    format::{DATA_WITHHELD, ParseError, find_first_error_with_user_data},
    transport::Step,
};
pub use feldera_types::display_url::REDACTED;

/// Controller configuration error.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum ConfigError {
    /// Failed to parse pipeline configuration.
    PipelineConfigParseError {
        error: String,
    },

    /// Failed to parse parser configuration for an endpoint. The error
    /// names the category, the expected values and the field, never the
    /// configuration, which can hold credentials.
    ParserConfigParseError {
        endpoint_name: String,
        error: String,
    },

    /// Failed to parse encoder configuration for an endpoint, see
    /// `ParserConfigParseError`.
    EncoderConfigParseError {
        endpoint_name: String,
        error: String,
    },

    /// Input endpoint with this name already exists.
    DuplicateInputEndpoint {
        endpoint_name: String,
    },

    /// Input table with this name already exists.
    DuplicateInputStream {
        stream_name: String,
    },

    /// Output endpoint with this name already exists.
    DuplicateOutputEndpoint {
        endpoint_name: String,
    },

    /// Output view with this name already exists.
    DuplicateOutputStream {
        stream_name: String,
    },

    /// Endpoint configuration specifies unknown input format name.
    UnknownInputFormat {
        endpoint_name: String,
        format_name: String,
    },

    /// Endpoint configuration specifies unknown output format name.
    UnknownOutputFormat {
        endpoint_name: String,
        format_name: String,
    },

    /// Endpoint configuration specifies unknown input transport name.
    UnknownInputTransport {
        endpoint_name: String,
        transport_name: String,
    },

    /// Endpoint configuration specifies unknown output transport name.
    UnknownOutputTransport {
        endpoint_name: String,
        transport_name: String,
    },

    /// Endpoint configuration specifies an input stream name
    /// that is not found in the circuit catalog.
    UnknownInputStream {
        endpoint_name: String,
        stream_name: String,
    },

    /// Endpoint configuration specifies an output stream name
    /// that is not found in the circuit catalog.
    UnknownOutputStream {
        endpoint_name: String,
        stream_name: String,
    },

    /// Endpoint configuration specifies an index name
    /// that is not found in the circuit catalog.
    UnknownIndex {
        endpoint_name: String,
        index_name: String,
    },

    NotAnIndex {
        endpoint_name: String,
        index_name: String,
    },

    InputFormatNotSupported {
        endpoint_name: String,
        error: String,
    },

    OutputFormatNotSupported {
        endpoint_name: String,
        error: String,
    },

    InputFormatNotSpecified {
        endpoint_name: String,
    },

    OutputFormatNotSpecified {
        endpoint_name: String,
    },

    InvalidEncoderConfig {
        endpoint_name: String,
        error: String,
    },

    InvalidParserConfig {
        endpoint_name: String,
        error: String,
    },

    InvalidTransportConfig {
        endpoint_name: String,
        error: String,
    },

    InvalidOutputBufferConfig {
        endpoint_name: String,
        error: String,
    },

    InvalidSoftDeleteConfig {
        endpoint_name: String,
        error: String,
    },

    InvalidQueueLimits {
        endpoint_name: String,
        error: String,
    },

    CyclicDependency {
        cycle: Vec<(String, String)>,
    },

    EmptyStartAfter {
        endpoint_name: String,
    },

    FtRequiresStorage,
    FtRequiresFtInput,

    /// `datafusion_memory` was set to a value greater than or equal to the
    /// pipeline's effective memory budget, which would leave no memory for
    /// the DBSP circuit.
    DatafusionMemoryExceedsBudget {
        datafusion_memory: ConfigSize,
        max_rss: ConfigSize,
    },

    /// A `dev_tweaks` setting is outside the range it accepts.
    InvalidDevTweaks {
        error: String,
    },

    /// The checkpoint sync configuration of the storage backend is not valid.
    InvalidSyncConfig {
        error: String,
    },

    InvalidLayout(LayoutError),
}

impl StdError for ConfigError {}

impl DetailedError for ConfigError {
    fn error_code(&self) -> Cow<'static, str> {
        match self {
            Self::PipelineConfigParseError { .. } => Cow::from("PipelineConfigParseError"),
            Self::ParserConfigParseError { .. } => Cow::from("ParserConfigParseError"),
            Self::EncoderConfigParseError { .. } => Cow::from("EncoderConfigParseError"),
            Self::DuplicateInputEndpoint { .. } => Cow::from("DuplicateInputEndpoint"),
            Self::DuplicateInputStream { .. } => Cow::from("DuplicateInputStream"),
            Self::DuplicateOutputEndpoint { .. } => Cow::from("DuplicateOutputEndpoint"),
            Self::DuplicateOutputStream { .. } => Cow::from("DuplicateOutputStream"),
            Self::UnknownInputFormat { .. } => Cow::from("UnknownInputFormat"),
            Self::UnknownOutputFormat { .. } => Cow::from("UnknownOutputFormat"),
            Self::UnknownInputTransport { .. } => Cow::from("UnknownInputTransport"),
            Self::UnknownOutputTransport { .. } => Cow::from("UnknownOutputTransport"),
            Self::UnknownInputStream { .. } => Cow::from("UnknownInputStream"),
            Self::UnknownOutputStream { .. } => Cow::from("UnknownOutputStream"),
            Self::UnknownIndex { .. } => Cow::from("UnknownIndex"),
            Self::NotAnIndex { .. } => Cow::from("NotAnIndex"),
            Self::InputFormatNotSupported { .. } => Cow::from("InputFormatNotSupported"),
            Self::OutputFormatNotSupported { .. } => Cow::from("OutputFormatNotSupported"),
            Self::InputFormatNotSpecified { .. } => Cow::from("InputFormatNotSpecified"),
            Self::OutputFormatNotSpecified { .. } => Cow::from("OutputFormatNotSpecified"),
            Self::InvalidEncoderConfig { .. } => Cow::from("InvalidEncoderConfig"),
            Self::InvalidParserConfig { .. } => Cow::from("InvalidParserConfig"),
            Self::InvalidTransportConfig { .. } => Cow::from("InvalidTransportConfig"),
            Self::InvalidOutputBufferConfig { .. } => Cow::from("InvalidOutputBufferConfig"),
            Self::InvalidSoftDeleteConfig { .. } => Cow::from("InvalidSoftDeleteConfig"),
            Self::InvalidQueueLimits { .. } => Cow::from("InvalidQueueLimits"),
            Self::FtRequiresStorage => Cow::from("FtRequiresStorage"),
            Self::FtRequiresFtInput => Cow::from("FtWithNonFtInput"),
            Self::CyclicDependency { .. } => Cow::from("CyclicDependency"),
            Self::EmptyStartAfter { .. } => Cow::from("EmptyStartAfter"),
            Self::DatafusionMemoryExceedsBudget { .. } => {
                Cow::from("DatafusionMemoryExceedsBudget")
            }
            Self::InvalidDevTweaks { .. } => Cow::from("InvalidDevTweaks"),
            Self::InvalidSyncConfig { .. } => Cow::from("InvalidSyncConfig"),
            Self::InvalidLayout(_) => Cow::from("LayoutError"),
        }
    }
}

impl Display for ConfigError {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), FmtError> {
        match self {
            Self::PipelineConfigParseError { error } => {
                write!(f, "Failed to parse pipeline configuration: {error}")
            }
            Self::ParserConfigParseError {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "Error parsing format configuration for input endpoint '{endpoint_name}': {error}"
                )
            }
            Self::EncoderConfigParseError {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "Error parsing format configuration for output endpoint '{endpoint_name}': {error}"
                )
            }
            Self::DuplicateInputEndpoint { endpoint_name } => {
                write!(f, "Input endpoint '{endpoint_name}' already exists")
            }
            Self::DuplicateInputStream { stream_name } => {
                write!(f, "Duplicate table name '{stream_name}'")
            }
            Self::UnknownInputFormat {
                endpoint_name,
                format_name,
            } => {
                write!(
                    f,
                    "Input endpoint '{endpoint_name}' specifies unknown input format '{format_name}'"
                )
            }
            Self::UnknownInputTransport {
                endpoint_name,
                transport_name,
            } => {
                write!(
                    f,
                    "Input endpoint '{endpoint_name}' specifies unknown input transport '{transport_name}'"
                )
            }
            Self::DuplicateOutputEndpoint { endpoint_name } => {
                write!(f, "Output endpoint '{endpoint_name}' already exists")
            }
            Self::DuplicateOutputStream { stream_name } => {
                write!(f, "Duplicate table or view name '{stream_name}'")
            }
            Self::UnknownOutputFormat {
                endpoint_name,
                format_name,
            } => {
                write!(
                    f,
                    "Output endpoint '{endpoint_name}' specifies unknown output format '{format_name}'"
                )
            }
            Self::UnknownOutputTransport {
                endpoint_name,
                transport_name,
            } => {
                write!(
                    f,
                    "Output endpoint '{endpoint_name}' specifies unknown output transport '{transport_name}'"
                )
            }
            Self::UnknownInputStream {
                endpoint_name,
                stream_name,
            } => {
                write!(
                    f,
                    "Input endpoint '{endpoint_name}' specifies unknown table '{stream_name}'"
                )
            }
            Self::UnknownOutputStream {
                endpoint_name,
                stream_name,
            } => {
                write!(
                    f,
                    "Output endpoint '{endpoint_name}' specifies unknown output table or view '{stream_name}'"
                )
            }
            Self::UnknownIndex {
                endpoint_name,
                index_name,
            } => {
                write!(
                    f,
                    "Output endpoint '{endpoint_name}' specifies index name '{index_name}'; however, the '{index_name}' relation is not an index"
                )
            }

            Self::NotAnIndex {
                endpoint_name,
                index_name,
            } => {
                write!(
                    f,
                    "Output endpoint '{endpoint_name}' specifies unknown index '{index_name}'"
                )
            }

            Self::InputFormatNotSupported {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "Format not supported on input endpoint '{endpoint_name}': {error}"
                )
            }
            Self::OutputFormatNotSupported {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "Format not supported on output endpoint '{endpoint_name}': {error}"
                )
            }
            Self::InputFormatNotSpecified { endpoint_name } => {
                write!(
                    f,
                    "Data format is not specified for input endpoint '{endpoint_name}' (set the 'format' field inside connector configuration)"
                )
            }
            Self::OutputFormatNotSpecified { endpoint_name } => {
                write!(
                    f,
                    "Data format is not specified for output endpoint '{endpoint_name}' (set the 'format' field inside connector configuration)"
                )
            }
            Self::InvalidEncoderConfig {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "invalid format configuration for output endpoint '{endpoint_name}': {error}"
                )
            }
            Self::InvalidParserConfig {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "invalid format configuration for input endpoint '{endpoint_name}': {error}"
                )
            }
            Self::InvalidTransportConfig {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "invalid transport configuration for endpoint '{endpoint_name}': {error}"
                )
            }
            Self::InvalidOutputBufferConfig {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "invalid output buffer configuration for endpoint '{endpoint_name}': {error}"
                )
            }
            Self::InvalidSoftDeleteConfig {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "endpoint '{endpoint_name}' cannot use the 'soft_delete' property: {error}"
                )
            }
            Self::InvalidQueueLimits {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "invalid backpressure configuration for endpoint '{endpoint_name}': {error}"
                )
            }
            Self::CyclicDependency { cycle } => {
                let mut cycle = cycle.clone();
                cycle.push(cycle[0].clone());
                let tail = cycle[1..]
                    .iter()
                    .map(|(endpoint, label)| {
                        format!("waits for endpoint '{endpoint}' with label '{label}'")
                    })
                    .collect::<Vec<_>>()
                    .join(", which ");
                write!(
                    f,
                    "cyclic 'start_after' dependency detected: endpoint '{}' with label '{}' {}",
                    cycle[0].0, cycle[0].1, tail
                )
            }
            Self::EmptyStartAfter { endpoint_name } => {
                write!(
                    f,
                    "empty 'start_after' field for input endpoint '{}'",
                    endpoint_name
                )
            }
            Self::FtRequiresStorage => write!(
                f,
                "Fault tolerance is configured, which requires storage, but storage is not enabled"
            ),
            Self::FtRequiresFtInput => write!(
                f,
                "Fault tolerance is configured, but it cannot be enabled because the pipeline has at least one non-fault-tolerant input adapter"
            ),
            Self::DatafusionMemoryExceedsBudget {
                datafusion_memory,
                max_rss,
            } => write!(
                f,
                "'datafusion_memory' ({datafusion_memory}) must be less than the pipeline's memory budget ({max_rss}); the difference is the budget available to the DBSP circuit"
            ),
            Self::InvalidDevTweaks { error } => write!(f, "invalid dev_tweaks: {error}"),
            // The messages of `SyncConfig::validate` name the config themselves.
            Self::InvalidSyncConfig { error } => f.write_str(error),
            Self::InvalidLayout(e) => write!(f, "Multihost layout error: {e}"),
        }
    }
}

impl ConfigError {
    pub fn pipeline_config_parse_error<E>(error: &E) -> Self
    where
        E: ToString,
    {
        Self::PipelineConfigParseError {
            error: error.to_string(),
        }
    }

    pub fn parser_config_parse_error<E>(endpoint_name: &str, error: &E) -> Self
    where
        E: ToString,
    {
        Self::ParserConfigParseError {
            endpoint_name: endpoint_name.to_owned(),
            error: feldera_types::config_diagnostics::deserialization_error(&error.to_string())
                .to_string(),
        }
    }

    pub fn encoder_config_parse_error<E>(endpoint_name: &str, error: &E) -> Self
    where
        E: ToString,
    {
        Self::EncoderConfigParseError {
            endpoint_name: endpoint_name.to_owned(),
            error: feldera_types::config_diagnostics::deserialization_error(&error.to_string())
                .to_string(),
        }
    }

    /// [`Self::parser_config_parse_error`] for an error that carries the
    /// path of the field, which is schema-defined and names what to fix.
    pub fn parser_config_field_error(
        endpoint_name: &str,
        error: &serde_json_path_to_error::Error,
    ) -> Self {
        Self::ParserConfigParseError {
            endpoint_name: endpoint_name.to_owned(),
            error: field_error_text(error),
        }
    }

    /// [`Self::encoder_config_parse_error`] for an error that carries the
    /// path of the field.
    pub fn encoder_config_field_error(
        endpoint_name: &str,
        error: &serde_json_path_to_error::Error,
    ) -> Self {
        Self::EncoderConfigParseError {
            endpoint_name: endpoint_name.to_owned(),
            error: field_error_text(error),
        }
    }

    pub fn duplicate_input_endpoint(endpoint_name: impl Into<String>) -> Self {
        Self::DuplicateInputEndpoint {
            endpoint_name: endpoint_name.into(),
        }
    }

    pub fn duplicate_input_stream(stream_name: &str) -> Self {
        Self::DuplicateInputStream {
            stream_name: stream_name.to_owned(),
        }
    }

    pub fn unknown_input_format(endpoint_name: &str, format_name: &str) -> Self {
        Self::UnknownInputFormat {
            endpoint_name: endpoint_name.to_owned(),
            format_name: format_name.to_owned(),
        }
    }

    pub fn unknown_input_transport(endpoint_name: &str, transport_name: &str) -> Self {
        Self::UnknownInputTransport {
            endpoint_name: endpoint_name.to_owned(),
            transport_name: transport_name.to_owned(),
        }
    }

    pub fn duplicate_output_endpoint(endpoint_name: &str) -> Self {
        Self::DuplicateOutputEndpoint {
            endpoint_name: endpoint_name.to_owned(),
        }
    }

    pub fn duplicate_output_stream(stream_name: &str) -> Self {
        Self::DuplicateOutputStream {
            stream_name: stream_name.to_owned(),
        }
    }

    pub fn unknown_output_format(endpoint_name: &str, format_name: &str) -> Self {
        Self::UnknownOutputFormat {
            endpoint_name: endpoint_name.to_owned(),
            format_name: format_name.to_owned(),
        }
    }

    pub fn unknown_output_transport(endpoint_name: &str, transport_name: &str) -> Self {
        Self::UnknownOutputTransport {
            endpoint_name: endpoint_name.to_owned(),
            transport_name: transport_name.to_owned(),
        }
    }

    pub fn unknown_input_stream(endpoint_name: &str, stream_name: &str) -> Self {
        Self::UnknownInputStream {
            endpoint_name: endpoint_name.to_owned(),
            stream_name: stream_name.to_owned(),
        }
    }

    pub fn unknown_output_stream(endpoint_name: &str, stream_name: &str) -> Self {
        Self::UnknownOutputStream {
            endpoint_name: endpoint_name.to_owned(),
            stream_name: stream_name.to_owned(),
        }
    }

    pub fn unknown_index(endpoint_name: &str, index_name: &str) -> Self {
        Self::UnknownIndex {
            endpoint_name: endpoint_name.to_owned(),
            index_name: index_name.to_owned(),
        }
    }

    pub fn not_an_index(endpoint_name: &str, index_name: &str) -> Self {
        Self::NotAnIndex {
            endpoint_name: endpoint_name.to_owned(),
            index_name: index_name.to_owned(),
        }
    }

    pub fn input_format_not_supported(endpoint_name: &str, error: &str) -> Self {
        Self::InputFormatNotSupported {
            endpoint_name: endpoint_name.to_owned(),
            error: error.to_owned(),
        }
    }

    pub fn output_format_not_supported(endpoint_name: &str, error: &str) -> Self {
        Self::OutputFormatNotSupported {
            endpoint_name: endpoint_name.to_owned(),
            error: error.to_owned(),
        }
    }

    pub fn input_format_not_specified(endpoint_name: &str) -> Self {
        Self::InputFormatNotSpecified {
            endpoint_name: endpoint_name.to_owned(),
        }
    }

    pub fn output_format_not_specified(endpoint_name: &str) -> Self {
        Self::OutputFormatNotSpecified {
            endpoint_name: endpoint_name.to_owned(),
        }
    }

    pub fn invalid_encoder_configuration(endpoint_name: &str, error: &str) -> Self {
        Self::InvalidEncoderConfig {
            endpoint_name: endpoint_name.to_string(),
            error: error.to_string(),
        }
    }

    pub fn invalid_parser_configuration(endpoint_name: &str, error: &str) -> Self {
        Self::InvalidParserConfig {
            endpoint_name: endpoint_name.to_string(),
            error: error.to_string(),
        }
    }

    pub fn invalid_transport_configuration(endpoint_name: &str, error: &str) -> Self {
        Self::InvalidTransportConfig {
            endpoint_name: endpoint_name.to_string(),
            error: error.to_string(),
        }
    }

    pub fn invalid_output_buffer_configuration(endpoint_name: &str, error: &str) -> Self {
        Self::InvalidOutputBufferConfig {
            endpoint_name: endpoint_name.to_string(),
            error: error.to_string(),
        }
    }

    pub fn invalid_soft_delete_configuration(endpoint_name: &str, error: &str) -> Self {
        Self::InvalidSoftDeleteConfig {
            endpoint_name: endpoint_name.to_string(),
            error: error.to_string(),
        }
    }

    pub fn invalid_queue_limits(endpoint_name: &str, error: &str) -> Self {
        Self::InvalidQueueLimits {
            endpoint_name: endpoint_name.to_string(),
            error: error.to_string(),
        }
    }

    pub fn cyclic_dependency(cycle: Vec<(String, String)>) -> Self {
        Self::CyclicDependency { cycle }
    }

    pub fn empty_start_after(endpoint_name: &str) -> Self {
        Self::EmptyStartAfter {
            endpoint_name: endpoint_name.to_string(),
        }
    }
}

/// Controller error.
///
/// Reports all errors that arise from operating a streaming pipeline consisting
/// of input adapters, output adapters, and a DBSP circuit, via the controller
/// API.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum ControllerError {
    /// I/O error.
    #[serde(serialize_with = "serialize_io_error")]
    IoError {
        /// Describes the context where the error occurred.
        context: String,
        io_error: IoError,
        backtrace: Backtrace,
    },

    /// Error parsing program schema.
    SchemaParseError {
        error: String,
    },

    /// Error validating program schema.
    SchemaValidationError {
        error: String,
    },

    /// Error parsing the checkpoint.
    CheckpointParseError {
        error: String,
    },

    CheckpointDoesNotMatchPipeline,

    /// Operation cannot be initiated now because the pipeline is being restored
    /// from a checkpoint.
    RestoreInProgress,

    /// Operation cannot be initiated now because the pipeline is bootstrapping new/modified views.
    BootstrapInProgress,

    /// Error in journal metadata.
    StepError(StepError),

    /// Unexpected step number.
    UnexpectedStep {
        actual: Step,
        expected: Step,
    },

    /// Step replay failure.
    ReplayFailure {
        error: String,
    },

    /// Feature is not supported.
    NotSupported {
        error: String,
    },

    /// Error parsing program IR file.
    IrParseError {
        error: String,
    },

    /// The program's UDF library (its Rust UDFs compiled to a shared library) does not load.
    UdfLibraryError {
        error: String,
    },

    /// Error parsing CLI arguments.
    CliArgsError {
        error: String,
    },

    /// Invalid controller configuration.
    Config {
        config_error: Box<ConfigError>,
    },

    /// Unknown input endpoint name.
    UnknownInputEndpoint {
        endpoint_name: String,
    },

    /// Error creating a user-defined preprocessor
    PreprocessorCreateError {
        endpoint_name: String,
        error: String,
    },

    /// Error creating a user-defined postprocessor
    PostprocessorCreateError {
        endpoint_name: String,
        error: String,
    },

    /// Unknown output endpoint name.
    UnknownOutputEndpoint {
        endpoint_name: String,
    },

    /// Error parsing input data.
    ///
    /// Parser errors are expected to be
    /// recoverable, i.e., the parser should be able to successfully parse
    /// new valid inputs after an error.
    ParseError {
        endpoint_name: String,
        error: Box<ParseError>,
    },

    /// Encode error.
    ///
    /// Error encoding the last output batch.  Encoder errors are expected to
    /// be recoverable, i.e., the encoder should be able to successfully parse
    /// new valid inputs after an error.
    #[serde(serialize_with = "serialize_encode_error")]
    EncodeError {
        endpoint_name: String,
        error: AnyError,
    },

    /// Input transport endpoint error.
    #[serde(serialize_with = "serialize_input_transport_error")]
    InputTransportError {
        endpoint_name: String,
        fatal: bool,
        error: AnyError,
        /// The text of `error` can go to a log at the `info` level and
        /// above: the transport never puts pipeline data in its errors (see
        /// [`Self::with_text_in_log`]). Not in the API.
        text_in_log: bool,
    },

    /// Output transport endpoint error.
    #[serde(serialize_with = "serialize_output_transport_error")]
    OutputTransportError {
        endpoint_name: String,
        fatal: bool,
        error: AnyError,
        /// As for [`Self::InputTransportError`].
        text_in_log: bool,
    },

    CommandError {
        endpoint_name: String,
        error: String,
    },

    /// An output endpoint reported `error`, and the pipeline is configured to
    /// fail on an error from that endpoint (see `fail_on_output_error` and
    /// `fail_pipeline_on_error`).  The pipeline cannot continue.
    OutputEndpointFailure {
        endpoint_name: String,
        error: String,
        /// The text of `error` for a log at the `info` level and above (see
        /// [`DetailedError::log_message`]). Not in the API.
        #[serde(skip_serializing)]
        log_error: String,
    },

    /// Error evaluating the DBSP circuit, from the engine that runs it.
    DbspError {
        error: Box<dyn EngineError>,
    },

    /// Error inside the Prometheus module.
    PrometheusError {
        error: String,
    },

    // TODO: we currently don't have a way to include more info about the panic.
    /// Panic inside the DBSP runtime.
    DbspPanic,

    /// Panic inside the DBSP controller.
    ControllerPanic,

    /// Controller terminated before the command completed.
    ControllerExit,

    /// Storage error.
    #[serde(serialize_with = "serialize_storage_error")]
    StorageError {
        /// Describes the context where the error occurred.
        context: String,
        error: StorageError,
        backtrace: Box<Backtrace>,
    },

    /// Enterprise-only feature.
    EnterpriseFeature(&'static str),

    /// A recognized operation whose subsystem is not implemented in this
    /// runtime. Maps to HTTP 501 Not Implemented.
    NotImplemented(&'static str),

    /// Cannot checkpoint or suspend.
    SuspendError(SuspendError),

    /// An unexpected JSON serialized structure was encountered while processing the /stats endpoint.
    UnexpectedJsonStructure {
        reason: String,
    },

    /// The request relates to an old incarnation of the pipeline.
    PipelineRestarted {
        error: String,
    },

    /// Completion token specified non-existing endpoint id. This indicates that the endpoint was removed
    /// or the token is invalid.
    UnknownEndpointInCompletionToken {
        endpoint_id: u64,
    },

    /// Error fetching checkpoint from remote object storage.
    CheckpointFetchError {
        error: String,
    },

    /// Error pushing checkpoint to remote object storage.
    CheckpointPushError {
        error: String,
    },

    TransactionInProgress,
    NoTransactionInProgress,

    /// `/commit_transaction?transaction_id=<requested>` failed because
    /// `requested` is not the open transaction that `/start_transaction`
    /// started, and it is not the last transaction that `/commit_transaction`
    /// committed, which a retry names.  `open` is the ID of
    /// the open transaction that `/start_transaction` started, if any.
    TransactionIdMismatch {
        requested: TransactionId,
        open: Option<TransactionId>,
    },

    /// Invalid initial desired status.
    InvalidInitialStatus(RuntimeDesiredStatus),

    /// Invalid standby configuration,
    InvalidStandby(&'static str),

    /// Invalid startup status transition.
    InvalidStartupTransition {
        from: RuntimeDesiredStatus,
        to: RuntimeDesiredStatus,
    },

    BootstrapRejectedByUser,

    BootstrapNotAllowed {
        error: String,
    },

    UnexpectedBootstrap {
        bootstrap_info: Option<BootstrapInfo>,
    },

    /// Unexpected runtime version
    UnexpectedRuntimeVersion {
        error: String,
    },
}

impl ResponseError for ControllerError {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::Config { config_error }
                if matches!(**config_error, ConfigError::UnknownInputStream { .. }) =>
            {
                StatusCode::NOT_FOUND
            }
            Self::Config { config_error }
                if matches!(**config_error, ConfigError::UnknownOutputStream { .. }) =>
            {
                StatusCode::NOT_FOUND
            }
            Self::Config { .. } => StatusCode::BAD_REQUEST,
            Self::UnknownInputEndpoint { .. } => StatusCode::NOT_FOUND,
            Self::UnknownOutputEndpoint { .. } => StatusCode::NOT_FOUND,
            Self::ParseError { .. } => StatusCode::BAD_REQUEST,
            Self::NotSupported { .. } => StatusCode::BAD_REQUEST,
            Self::EnterpriseFeature(_) => StatusCode::NOT_IMPLEMENTED,
            Self::NotImplemented(_) => StatusCode::NOT_IMPLEMENTED,
            Self::RestoreInProgress => StatusCode::SERVICE_UNAVAILABLE,
            Self::BootstrapInProgress => StatusCode::SERVICE_UNAVAILABLE,
            Self::PipelineRestarted { .. } => StatusCode::GONE,
            Self::UnknownEndpointInCompletionToken { .. } => StatusCode::GONE,
            Self::TransactionInProgress => StatusCode::CONFLICT,
            Self::NoTransactionInProgress => StatusCode::BAD_REQUEST,
            Self::TransactionIdMismatch { .. } => StatusCode::CONFLICT,
            Self::InvalidInitialStatus(_) => StatusCode::GONE,
            Self::BootstrapRejectedByUser => StatusCode::CONFLICT,
            Self::UnexpectedBootstrap { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::UnexpectedRuntimeVersion { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn error_response(&self) -> HttpResponse<BoxBody> {
        HttpResponseBuilder::new(self.status_code()).json(ErrorResponse::from_error(self))
    }
}

fn serialize_io_error<S>(
    context: &String,
    io_error: &IoError,
    backtrace: &Backtrace,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("IoError", 4)?;
    ser.serialize_field("context", context)?;
    ser.serialize_field("kind", &io_error.kind().to_string())?;
    ser.serialize_field("os_error", &io_error.raw_os_error())?;
    ser.serialize_field("backtrace", &backtrace.to_string())?;
    ser.end()
}

fn serialize_storage_error<S>(
    context: &String,
    error: &StorageError,
    backtrace: &Backtrace,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("StorageError", 4)?;
    ser.serialize_field("context", context)?;
    ser.serialize_field("error", &error.to_string())?;
    ser.serialize_field("backtrace", &backtrace.to_string())?;
    ser.end()
}

fn serialize_encode_error<S>(
    endpoint: &String,
    error: &AnyError,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("EncodeError", 3)?;
    ser.serialize_field("endpoint_name", endpoint)?;
    ser.serialize_field("error", &error.to_string())?;
    ser.serialize_field("backtrace", &error.backtrace().to_string())?;
    ser.end()
}

fn serialize_input_transport_error<S>(
    endpoint: &String,
    fatal: &bool,
    error: &AnyError,
    _text_in_log: &bool,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("InputTransportError", 4)?;
    ser.serialize_field("endpoint_name", endpoint)?;
    ser.serialize_field("fatal", fatal)?;
    ser.serialize_field("error", &error.to_string())?;
    ser.serialize_field("backtrace", &error.backtrace().to_string())?;
    ser.end()
}

fn serialize_output_transport_error<S>(
    endpoint: &String,
    fatal: &bool,
    error: &AnyError,
    _text_in_log: &bool,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("OutputTransportError", 4)?;
    ser.serialize_field("endpoint_name", endpoint)?;
    ser.serialize_field("fatal", fatal)?;
    ser.serialize_field("error", &error.to_string())?;
    ser.serialize_field("backtrace", &error.backtrace().to_string())?;
    ser.end()
}

impl DetailedError for ControllerError {
    /// The text for a log at the `info` level and above. Each variant is listed:
    /// a new variant needs a decision.
    ///
    /// | Error | Text for the log |
    /// |---|---|
    /// | Parse error | The endpoint and the event number ([`ParseError::log_message`]) |
    /// | Encode error, command error | The endpoint |
    /// | Transport error | The endpoint; the text only if the transport allows it ([`Self::with_text_in_log`]) |
    /// | Output endpoint failure | The endpoint; the text of the endpoint's error as that error gives it for the log |
    /// | Circuit error | What the engine gives ([`EngineError::log_message`]) |
    /// | Errors that decode stored state (checkpoint, step file, JSON in storage) | The kind of error: the decoder can quote the state |
    /// | Errors of the checkpoint synchronizer, and free texts of unknown origin | The kind of error |
    /// | Other errors | The full text: names, configuration, program, I/O, states |
    fn log_message(&self) -> String {
        let withheld = |what: &str| format!("{what}: {DATA_WITHHELD}");
        match self {
            Self::ParseError {
                endpoint_name,
                error,
            } => format!(
                "parse error on input endpoint '{endpoint_name}': {}. \
                 The status of the connector has the full text",
                error.log_message()
            ),
            Self::EncodeError { endpoint_name, .. } => format!(
                "encoder error on output endpoint '{endpoint_name}': {DATA_WITHHELD}. \
                 The status of the connector has the full text"
            ),
            Self::CommandError { endpoint_name, .. } => withheld(&format!(
                "error executing command on output endpoint '{endpoint_name}'"
            )),
            Self::InputTransportError {
                text_in_log: true, ..
            }
            | Self::OutputTransportError {
                text_in_log: true, ..
            } => self.to_string(),
            Self::InputTransportError {
                endpoint_name,
                fatal,
                error,
                ..
            } => withheld_transport_error("input", endpoint_name, *fatal, error),
            Self::OutputTransportError {
                endpoint_name,
                fatal,
                error,
                ..
            } => withheld_transport_error("output", endpoint_name, *fatal, error),
            Self::OutputEndpointFailure {
                endpoint_name,
                log_error,
                ..
            } => format!(
                "the pipeline failed because output endpoint '{endpoint_name}' reported an error, and the pipeline is configured to fail on errors from this endpoint ('fail_on_output_error' or 'fail_pipeline_on_error'): {log_error}"
            ),
            Self::DbspError { error } => format!("DBSP error: {}", error.log_message()),
            Self::CheckpointParseError { .. } => withheld("Error parsing checkpoint file"),
            Self::StepError(error) => match error {
                StepError::EncodeError { path, .. } => {
                    withheld(&format!("{path}: error writing step"))
                }
                StepError::DecodeError { path, .. } => {
                    withheld(&format!("{path}: error parsing step"))
                }
                StepError::StorageError { path, error, .. } => {
                    format!(
                        "Error with persistent input steps: {path}: {}",
                        error.log_message()
                    )
                }
                StepError::WrongStep { .. } => self.to_string(),
            },
            Self::StorageError { context, error, .. } => {
                format!("I/O error {context}: {}", error.log_message())
            }
            Self::CheckpointFetchError { .. } => {
                withheld("Error fetching checkpoint from object store")
            }
            Self::CheckpointPushError { .. } => {
                withheld("Error pushing checkpoint to object store")
            }
            Self::UnexpectedJsonStructure { .. } => withheld("Unexpected JSON structure"),
            Self::PipelineRestarted { .. } => withheld("The pipeline restarted"),
            Self::IoError { .. }
            | Self::SchemaParseError { .. }
            | Self::SchemaValidationError { .. }
            | Self::CheckpointDoesNotMatchPipeline
            | Self::RestoreInProgress
            | Self::BootstrapInProgress
            | Self::UnexpectedStep { .. }
            | Self::ReplayFailure { .. }
            | Self::NotSupported { .. }
            | Self::IrParseError { .. }
            | Self::UdfLibraryError { .. }
            | Self::CliArgsError { .. }
            | Self::Config { .. }
            | Self::UnknownInputEndpoint { .. }
            | Self::PreprocessorCreateError { .. }
            | Self::PostprocessorCreateError { .. }
            | Self::UnknownOutputEndpoint { .. }
            | Self::PrometheusError { .. }
            | Self::DbspPanic
            | Self::ControllerPanic
            | Self::ControllerExit
            | Self::EnterpriseFeature(_)
            | Self::NotImplemented(_)
            | Self::SuspendError(_)
            | Self::UnknownEndpointInCompletionToken { .. }
            | Self::TransactionInProgress
            | Self::NoTransactionInProgress
            | Self::TransactionIdMismatch { .. }
            | Self::InvalidInitialStatus(_)
            | Self::InvalidStandby(_)
            | Self::InvalidStartupTransition { .. }
            | Self::BootstrapRejectedByUser
            | Self::BootstrapNotAllowed { .. }
            | Self::UnexpectedBootstrap { .. }
            | Self::UnexpectedRuntimeVersion { .. } => self.to_string(),
        }
    }

    // TODO: attempts to cast `AnyError` to `DetailedError`.
    fn error_code(&self) -> Cow<'static, str> {
        match self {
            Self::PreprocessorCreateError { .. } => Cow::from("PreprocessorCreateError"),
            Self::PostprocessorCreateError { .. } => Cow::from("PostprocessorCreateError"),
            Self::IoError { .. } => Cow::from("ControllerIoError"),
            Self::NotSupported { .. } => Cow::from("NotSupported"),
            Self::SchemaParseError { .. } => Cow::from("SchemaParseError"),
            Self::SchemaValidationError { .. } => Cow::from("SchemaParseError"),
            Self::CheckpointParseError { .. } => Cow::from("CheckpointParseError"),
            Self::CheckpointDoesNotMatchPipeline => Cow::from("CheckpointDoesNotMatchPipeline"),
            Self::RestoreInProgress => Cow::from("RestoreInProgress"),
            Self::BootstrapInProgress => Cow::from("BootstrapInProgress"),
            Self::StepError { .. } => Cow::from("StepError"),
            Self::UnexpectedStep { .. } => Cow::from("UnexpectedStep"),
            Self::ReplayFailure { .. } => Cow::from("ReplayFailure"),
            Self::IrParseError { .. } => Cow::from("IrParseError"),
            Self::UdfLibraryError { .. } => Cow::from("UdfLibraryError"),
            Self::CliArgsError { .. } => Cow::from("ControllerCliArgsError"),
            Self::Config { config_error } => {
                Cow::from(format!("ConfigError.{}", config_error.error_code()))
            }
            Self::UnknownInputEndpoint { .. } => Cow::from("UnknownInputEndpoint"),
            Self::UnknownOutputEndpoint { .. } => Cow::from("UnknownOutputEndpoint"),
            Self::ParseError { .. } => Cow::from("ParseError"),
            Self::EncodeError { .. } => Cow::from("EncodeError"),
            Self::InputTransportError { .. } => Cow::from("InputTransportError"),
            Self::OutputTransportError { .. } => Cow::from("OutputTransportError"),
            Self::CommandError { .. } => Cow::from("CommandError"),
            Self::OutputEndpointFailure { .. } => Cow::from("OutputEndpointFailure"),
            Self::PrometheusError { .. } => Cow::from("PrometheusError"),
            Self::DbspError { error } => error.error_code(),
            Self::DbspPanic => Cow::from("DbspPanic"),
            Self::ControllerPanic => Cow::from("ControllerPanic"),
            Self::ControllerExit => Cow::from("ControllerExit"),
            Self::EnterpriseFeature(_) => Cow::from("EnterpriseFeature"),
            Self::NotImplemented(_) => Cow::from("NotImplemented"),
            Self::StorageError { .. } => Cow::from("StorageError"),
            Self::SuspendError(_) => Cow::from("SuspendError"),
            Self::UnexpectedJsonStructure { .. } => Cow::from("UnexpectedJsonStructure"),
            Self::PipelineRestarted { .. } => Cow::from("PipelineRestarted"),
            Self::UnknownEndpointInCompletionToken { .. } => {
                Cow::from("UnknownEndpointInCompletionToken")
            }
            Self::CheckpointFetchError { .. } => Cow::from("CheckpointFetchError"),
            Self::CheckpointPushError { .. } => Cow::from("CheckpointPushError"),
            Self::TransactionInProgress => Cow::from("TransactionInProgress"),
            Self::NoTransactionInProgress => Cow::from("NoTransactionInProgress"),
            Self::TransactionIdMismatch { .. } => Cow::from("TransactionIdMismatch"),
            Self::InvalidInitialStatus(_) => Cow::from("InvalidInitialStatus"),
            Self::InvalidStandby(_) => Cow::from("InvalidStandby"),
            Self::InvalidStartupTransition { .. } => Cow::from("InvalidStartupTransition"),
            Self::BootstrapRejectedByUser => Cow::from("BootstrapRejected"),
            Self::BootstrapNotAllowed { .. } => Cow::from("BootstrapNotAllowed"),
            Self::UnexpectedBootstrap { .. } => Cow::from("UnexpectedBootstrap"),
            Self::UnexpectedRuntimeVersion { .. } => Cow::from("UnexpectedRuntimeVersion"),
        }
    }
}

impl StdError for ControllerError {}

impl Display for ControllerError {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), FmtError> {
        match self {
            Self::PreprocessorCreateError {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "Error creating preprocessor for endpoint {endpoint_name}: {error}"
                )
            }
            Self::PostprocessorCreateError {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "Error creating postprocessor for endpoint {endpoint_name}: {error}"
                )
            }
            Self::IoError {
                context, io_error, ..
            } => {
                write!(f, "I/O error {context}: {io_error}")
            }
            Self::NotSupported { error } => {
                write!(f, "Not supported: {error}")
            }
            Self::SchemaParseError { error } => {
                write!(f, "Error parsing program schema: {error}")
            }
            Self::SchemaValidationError { error } => {
                write!(f, "Error validating program schema: {error}")
            }
            Self::CheckpointParseError { error } => {
                write!(f, "Error parsing checkpoint file: {error}")
            }
            Self::CheckpointDoesNotMatchPipeline => {
                write!(
                    f,
                    "Recovery failed: the pipeline has been recovered from a checkpoint, but the checkpoint does not match the current pipeline definition. This can be caused by a corrupted checkpoint or an internal error."
                )
            }
            Self::RestoreInProgress => {
                write!(
                    f,
                    "Operation cannot be initiated now because the pipeline is restoring from a checkpoint."
                )
            }
            Self::BootstrapInProgress => {
                write!(
                    f,
                    "Operation cannot be initiated while the pipeline is bootstrapping."
                )
            }
            Self::StepError(error) => write!(f, "Error with persistent input steps: {error}"),
            Self::UnexpectedStep { actual, expected } => {
                write!(f, "Read step {actual}, expected {expected}")
            }
            Self::ReplayFailure { error } => {
                write!(f, "{error}")
            }
            Self::IrParseError { error } => {
                write!(f, "Error parsing program IR: {error}")
            }
            Self::UdfLibraryError { error } => {
                write!(f, "Error loading the program's UDFs: {error}")
            }
            Self::CliArgsError { error } => {
                write!(f, "Error parsing command line arguments: {error}")
            }
            Self::Config { config_error } => {
                write!(f, "invalid controller configuration: {config_error}")
            }
            Self::UnknownInputEndpoint { endpoint_name } => {
                write!(f, "unknown input endpoint name '{endpoint_name}'")
            }
            Self::UnknownOutputEndpoint { endpoint_name } => {
                write!(f, "unknown output endpoint name '{endpoint_name}'")
            }
            Self::InputTransportError {
                endpoint_name,
                fatal,
                error,
                ..
            } => {
                write!(
                    f,
                    "{}error on input endpoint '{endpoint_name}': {}",
                    if *fatal { "FATAL " } else { "" },
                    error.root_cause()
                )
            }
            Self::OutputTransportError {
                endpoint_name,
                fatal,
                error,
                ..
            } => {
                write!(
                    f,
                    "{}error on output endpoint '{endpoint_name}': {}",
                    if *fatal { "FATAL " } else { "" },
                    error.root_cause()
                )
            }
            Self::CommandError {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "error executing command on output endpoint '{endpoint_name}': {error}"
                )
            }
            Self::ParseError {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "parse error on input endpoint '{endpoint_name}': {error}"
                )
            }
            Self::OutputEndpointFailure {
                endpoint_name,
                error,
                ..
            } => {
                write!(
                    f,
                    "the pipeline failed because output endpoint '{endpoint_name}' reported an error, and the pipeline is configured to fail on errors from this endpoint ('fail_on_output_error' or 'fail_pipeline_on_error'): {error}"
                )
            }
            Self::EncodeError {
                endpoint_name,
                error,
            } => {
                write!(
                    f,
                    "encoder error on output endpoint '{endpoint_name}': {error}"
                )
            }
            Self::PrometheusError { error } => {
                write!(f, "Error in the Prometheus metrics module: '{error}'")
            }
            Self::DbspError { error } => {
                write!(f, "DBSP error: {error}")
            }
            Self::DbspPanic => {
                write!(f, "Panic inside the DBSP runtime")
            }
            Self::ControllerPanic => {
                write!(f, "Panic inside the DBSP controller")
            }
            Self::ControllerExit => {
                write!(
                    f,
                    "The pipeline stopped before the command completed. If the command is still necessary after the pipeline starts again, send it again."
                )
            }
            Self::EnterpriseFeature(feature) => {
                write!(
                    f,
                    "Cannot use enterprise-only feature ({feature}) in Feldera community edition."
                )
            }
            Self::NotImplemented(feature) => {
                write!(f, "{feature} is not implemented in this runtime.")
            }
            Self::StorageError { context, error, .. } => {
                write!(f, "I/O error {context}: {error}")
            }
            Self::SuspendError(error) => write!(f, "{error}"),
            Self::UnexpectedJsonStructure { reason } => {
                write!(f, "An unexpected JSON structure was detected: {reason}")
            }
            Self::PipelineRestarted { error } => {
                write!(f, "{error}")
            }
            Self::UnknownEndpointInCompletionToken { endpoint_id } => {
                write!(
                    f,
                    "completion token specifies input endpoint id {endpoint_id}, which doesn't exist; this indicates that the input connector was deleted after the completion token was generated"
                )
            }
            Self::CheckpointFetchError { error } => {
                write!(f, "Error fetching checkpoint from object store: {error}")
            }
            Self::CheckpointPushError { error } => {
                write!(f, "Error pushing checkpoint to object store: {error}")
            }
            Self::TransactionInProgress => {
                write!(
                    f,
                    "Cannot perform this operation while there is a transaction in progress"
                )
            }
            Self::NoTransactionInProgress => {
                write!(
                    f,
                    "This operation requires an active transaction, but none is currently in progress"
                )
            }
            Self::TransactionIdMismatch { requested, open } => match open {
                Some(open) => write!(
                    f,
                    "Cannot commit transaction {requested}: the open transaction that /start_transaction started is {open}"
                ),
                None => write!(
                    f,
                    "Cannot commit transaction {requested}: no transaction that /start_transaction started is open"
                ),
            },
            Self::InvalidInitialStatus(status) => {
                write!(
                    f,
                    "Invalid initial status {status:?} provided on command line or read from storage (only coordination, running, paused, and standby are valid)"
                )
            }
            Self::InvalidStandby(standby) => {
                write!(f, "Cannot enter standby mode: {standby}")
            }
            Self::InvalidStartupTransition { from, to } => {
                write!(
                    f,
                    "Invalid pipeline startup transition from {from:?} to {to:?}"
                )
            }
            Self::BootstrapRejectedByUser => {
                write!(
                    f,
                    "Bootstrapping of the modified pipeline was rejected by the user."
                )
            }
            Self::BootstrapNotAllowed { error } => {
                write!(
                    f,
                    "The pipeline has been modified since the last checkpoint; however it cannot be bootstrapped due to the following reasons:\n{error}"
                )
            }
            Self::UnexpectedBootstrap { bootstrap_info } => {
                write!(
                    f,
                    "The pipeline's query plan was modified since the last checkpoint and requires bootstrapping; however we were not able to detect the changes in the pipeline metadata. This is a bug; please report to the developers. Bootstrap info: {bootstrap_info:?}"
                )
            }
            Self::UnexpectedRuntimeVersion { error } => {
                write!(f, "{error}")
            }
        }
    }
}

impl ControllerError {
    pub fn io_error(context: impl Display, io_error: IoError) -> Self {
        Self::IoError {
            context: context.to_string(),
            io_error,
            backtrace: Backtrace::capture(),
        }
    }

    pub fn not_supported(error: &str) -> Self {
        Self::NotSupported {
            error: error.to_string(),
        }
    }

    pub fn schema_parse_error(error: &str) -> Self {
        Self::SchemaParseError {
            error: error.to_string(),
        }
    }

    pub fn checkpoint_does_not_match_pipeline() -> Self {
        Self::CheckpointDoesNotMatchPipeline
    }

    pub fn checkpoint_fetch_error(error: String) -> Self {
        Self::CheckpointFetchError { error }
    }

    pub fn checkpoint_push_error(error: String) -> Self {
        Self::CheckpointPushError { error }
    }

    pub fn schema_validation_error(error: &str) -> Self {
        Self::SchemaValidationError {
            error: error.to_string(),
        }
    }

    pub fn ir_parse_error(error: &str) -> Self {
        Self::IrParseError {
            error: error.to_string(),
        }
    }

    pub fn udf_library_error(error: &str) -> Self {
        Self::UdfLibraryError {
            error: error.to_string(),
        }
    }

    pub fn cli_args_error<E>(error: &E) -> Self
    where
        E: ToString,
    {
        Self::CliArgsError {
            error: error.to_string(),
        }
    }

    pub fn unknown_input_endpoint(endpoint_name: &str) -> Self {
        Self::UnknownInputEndpoint {
            endpoint_name: endpoint_name.to_string(),
        }
    }

    pub fn unknown_output_endpoint(endpoint_name: &str) -> Self {
        Self::UnknownOutputEndpoint {
            endpoint_name: endpoint_name.to_string(),
        }
    }

    pub fn pipeline_config_parse_error<E>(error: &E) -> Self
    where
        E: ToString,
    {
        Self::Config {
            config_error: Box::new(ConfigError::pipeline_config_parse_error(error)),
        }
    }

    pub fn parser_config_parse_error<E>(endpoint_name: &str, error: &E) -> Self
    where
        E: ToString,
    {
        Self::Config {
            config_error: Box::new(ConfigError::parser_config_parse_error(endpoint_name, error)),
        }
    }

    pub fn encoder_config_parse_error<E>(endpoint_name: &str, error: &E) -> Self
    where
        E: ToString,
    {
        Self::Config {
            config_error: Box::new(ConfigError::encoder_config_parse_error(
                endpoint_name,
                error,
            )),
        }
    }

    pub fn parser_config_field_error(
        endpoint_name: &str,
        error: &serde_json_path_to_error::Error,
    ) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::parser_config_field_error(endpoint_name, error)),
        }
    }

    pub fn encoder_config_field_error(
        endpoint_name: &str,
        error: &serde_json_path_to_error::Error,
    ) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::encoder_config_field_error(
                endpoint_name,
                error,
            )),
        }
    }

    pub fn duplicate_input_endpoint(endpoint_name: impl Into<String>) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::duplicate_input_endpoint(endpoint_name)),
        }
    }

    pub fn duplicate_input_stream(stream_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::duplicate_input_stream(stream_name)),
        }
    }

    pub fn unknown_input_format(endpoint_name: &str, format_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::unknown_input_format(
                endpoint_name,
                format_name,
            )),
        }
    }

    pub fn unknown_input_transport(endpoint_name: &str, transport_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::unknown_input_transport(
                endpoint_name,
                transport_name,
            )),
        }
    }

    pub fn duplicate_output_endpoint(endpoint_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::duplicate_output_endpoint(endpoint_name)),
        }
    }

    pub fn duplicate_output_stream(stream_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::duplicate_output_stream(stream_name)),
        }
    }

    pub fn unknown_output_format(endpoint_name: &str, format_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::unknown_output_format(
                endpoint_name,
                format_name,
            )),
        }
    }

    pub fn unknown_output_transport(endpoint_name: &str, transport_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::unknown_output_transport(
                endpoint_name,
                transport_name,
            )),
        }
    }

    pub fn unknown_input_stream(endpoint_name: &str, stream_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::unknown_input_stream(
                endpoint_name,
                stream_name,
            )),
        }
    }

    pub fn unknown_output_stream(endpoint_name: &str, stream_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::unknown_output_stream(
                endpoint_name,
                stream_name,
            )),
        }
    }

    pub fn unknown_index(endpoint_name: &str, index_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::unknown_index(endpoint_name, index_name)),
        }
    }

    pub fn not_an_index(endpoint_name: &str, index_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::not_an_index(endpoint_name, index_name)),
        }
    }

    pub fn input_format_not_supported(endpoint_name: &str, error: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::input_format_not_supported(
                endpoint_name,
                error,
            )),
        }
    }

    pub fn output_format_not_supported(endpoint_name: &str, error: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::output_format_not_supported(
                endpoint_name,
                error,
            )),
        }
    }

    pub fn input_format_not_specified(endpoint_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::input_format_not_specified(endpoint_name)),
        }
    }

    pub fn output_format_not_specified(endpoint_name: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::output_format_not_specified(endpoint_name)),
        }
    }

    pub fn invalid_encoder_configuration(endpoint_name: &str, error: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::invalid_encoder_configuration(
                endpoint_name,
                error,
            )),
        }
    }

    pub fn invalid_parser_configuration(endpoint_name: &str, error: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::invalid_parser_configuration(
                endpoint_name,
                error,
            )),
        }
    }

    pub fn invalid_transport_configuration(endpoint_name: &str, error: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::invalid_transport_configuration(
                endpoint_name,
                error,
            )),
        }
    }

    pub fn invalid_output_buffer_configuration(endpoint_name: &str, error: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::invalid_output_buffer_configuration(
                endpoint_name,
                error,
            )),
        }
    }

    pub fn invalid_soft_delete_configuration(endpoint_name: &str, error: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::invalid_soft_delete_configuration(
                endpoint_name,
                error,
            )),
        }
    }

    pub fn invalid_queue_limits(endpoint_name: &str, error: &str) -> Self {
        Self::Config {
            config_error: Box::new(ConfigError::invalid_queue_limits(endpoint_name, error)),
        }
    }

    /// The text of `error` is not in a log at the `info` level and above,
    /// unless [`Self::with_text_in_log`] allows it.
    pub fn input_transport_error(endpoint_name: &str, fatal: bool, error: AnyError) -> Self {
        Self::InputTransportError {
            endpoint_name: endpoint_name.to_owned(),
            fatal,
            error,
            text_in_log: false,
        }
    }

    /// As [`Self::input_transport_error`].
    pub fn output_transport_error(endpoint_name: &str, fatal: bool, error: AnyError) -> Self {
        Self::OutputTransportError {
            endpoint_name: endpoint_name.to_owned(),
            fatal,
            error,
            text_in_log: false,
        }
    }

    /// Allows the text of a transport error in a log at the `info` level and
    /// above, if `allowed`. Give `true` only for a transport whose errors never
    /// hold pipeline data. Other errors keep their setting.
    /// An error that holds a [`QuotesData`] or an
    /// [`ErrorWithUserData`](crate::format::ErrorWithUserData) keeps its text
    /// out of the log in all cases.
    pub fn with_text_in_log(mut self, allowed: bool) -> Self {
        if let Self::InputTransportError {
            text_in_log, error, ..
        }
        | Self::OutputTransportError {
            text_in_log, error, ..
        } = &mut self
        {
            *text_in_log = allowed
                && !QuotesData::is_in(error)
                && find_first_error_with_user_data(error).is_none();
        }
        self
    }

    pub fn output_endpoint_failure(endpoint_name: &str, error: &ControllerError) -> Self {
        Self::OutputEndpointFailure {
            endpoint_name: endpoint_name.to_owned(),
            error: error.to_string(),
            log_error: error.log_message(),
        }
    }

    pub fn command_error(endpoint_name: &str, error: &str) -> Self {
        Self::CommandError {
            endpoint_name: endpoint_name.to_owned(),
            error: error.to_string(),
        }
    }

    pub fn parse_error(endpoint_name: &str, error: ParseError) -> Self {
        Self::ParseError {
            endpoint_name: endpoint_name.to_owned(),
            error: Box::new(error),
        }
    }

    pub fn encode_error(endpoint_name: &str, error: AnyError) -> Self {
        Self::EncodeError {
            endpoint_name: endpoint_name.to_owned(),
            error,
        }
    }

    pub fn prometheus_error<E>(error: &E) -> Self
    where
        E: ToString,
    {
        Self::PrometheusError {
            error: error.to_string(),
        }
    }

    pub fn dbsp_error(error: impl EngineError) -> Self {
        Self::DbspError {
            error: Box::new(error),
        }
    }

    pub fn dbsp_panic() -> Self {
        Self::DbspPanic
    }

    pub fn controller_panic() -> Self {
        Self::ControllerPanic
    }

    pub fn storage_error(context: impl Display, error: StorageError) -> Self {
        Self::StorageError {
            context: context.to_string(),
            error,
            backtrace: Box::new(Backtrace::capture()),
        }
    }

    pub fn pipeline_restarted(error: &str) -> Self {
        Self::PipelineRestarted {
            error: error.to_string(),
        }
    }

    pub fn unknown_endpoint_in_completion_token(endpoint_id: u64) -> Self {
        Self::UnknownEndpointInCompletionToken { endpoint_id }
    }

    pub fn kind(&self) -> ErrorKind {
        match self {
            Self::IoError { io_error, .. } => io_error.kind(),
            Self::StorageError { error, .. } => error.kind(),
            Self::StepError(error) => error.kind(),
            Self::RestoreInProgress
            | Self::BootstrapInProgress
            | Self::SuspendError(SuspendError::Temporary(_))
            | Self::TransactionInProgress => ErrorKind::ResourceBusy,
            Self::NotSupported { .. } | Self::SuspendError(SuspendError::Permanent(_)) => {
                ErrorKind::Unsupported
            }
            Self::DbspError { error } => error.io_error_kind().unwrap_or(ErrorKind::Other),
            Self::SchemaParseError { .. }
            | Self::SchemaValidationError { .. }
            | Self::CheckpointParseError { .. }
            | Self::CheckpointDoesNotMatchPipeline
            | Self::UnexpectedStep { .. }
            | Self::ReplayFailure { .. }
            | Self::IrParseError { .. }
            | Self::UdfLibraryError { .. }
            | Self::CliArgsError { .. }
            | Self::Config { .. }
            | Self::UnknownInputEndpoint { .. }
            | Self::UnknownOutputEndpoint { .. }
            | Self::ParseError { .. }
            | Self::EncodeError { .. }
            | Self::InputTransportError { .. }
            | Self::OutputTransportError { .. }
            | Self::OutputEndpointFailure { .. }
            | Self::CommandError { .. }
            | Self::PrometheusError { .. }
            | Self::DbspPanic
            | Self::ControllerPanic
            | Self::ControllerExit
            | Self::EnterpriseFeature(_)
            | Self::NotImplemented(_)
            | Self::UnexpectedJsonStructure { .. }
            | Self::UnknownEndpointInCompletionToken { .. }
            | Self::CheckpointFetchError { .. }
            | Self::CheckpointPushError { .. }
            | Self::PipelineRestarted { .. }
            | Self::NoTransactionInProgress
            | Self::TransactionIdMismatch { .. }
            | Self::InvalidInitialStatus(_)
            | Self::BootstrapRejectedByUser
            | Self::BootstrapNotAllowed { .. }
            | Self::UnexpectedBootstrap { .. }
            | Self::InvalidStandby(_)
            | Self::InvalidStartupTransition { .. }
            | Self::PreprocessorCreateError { .. }
            | Self::PostprocessorCreateError { .. }
            | Self::UnexpectedRuntimeVersion { .. } => ErrorKind::Other,
        }
    }
}

impl From<ConfigError> for ControllerError {
    fn from(config_error: ConfigError) -> Self {
        Self::Config {
            config_error: Box::new(config_error),
        }
    }
}

impl From<SuspendError> for ControllerError {
    fn from(error: SuspendError) -> Self {
        Self::SuspendError(error)
    }
}

impl From<feldera_types::pipeline_diff::PipelineDiffError> for ControllerError {
    fn from(error: feldera_types::pipeline_diff::PipelineDiffError) -> Self {
        match error {
            feldera_types::pipeline_diff::PipelineDiffError::BootstrapNotAllowed { error } => {
                Self::BootstrapNotAllowed { error }
            }
        }
    }
}

/// The log text of a transport error whose text can hold pipeline data. It
/// keeps the kind of an I/O error in the cause, which holds no data. The
/// full text is in the status of the connector, or in the status of the
/// pipeline when the connector did not start.
fn withheld_transport_error(
    direction: &str,
    endpoint_name: &str,
    fatal: bool,
    error: &AnyError,
) -> String {
    let fatal = if fatal { "FATAL " } else { "" };
    let kind = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<std::io::Error>())
        .map(|io| format!(" ({})", io.kind()))
        .unwrap_or_default();
    format!(
        "{fatal}error on {direction} endpoint '{endpoint_name}'{kind}: {DATA_WITHHELD}. \
         The status of the connector or of the pipeline has the full text"
    )
}

/// A transport error whose text can quote pipeline data, for a transport
/// whose other errors can go to the log: for example a decode error that
/// quotes a stored position. Its text is the text of the inner error, so the
/// API and the connector status do not change; the log at the `info` level
/// and above leaves it out (see [`ControllerError::with_text_in_log`]).
#[derive(Debug)]
pub struct QuotesData(pub AnyError);

impl QuotesData {
    /// Wraps `error`.
    pub fn wrap(error: impl Into<AnyError>) -> AnyError {
        AnyError::new(Self(error.into()))
    }

    /// Whether `error` or one of its causes is a [`QuotesData`].
    pub fn is_in(error: &AnyError) -> bool {
        error.chain().any(|cause| cause.is::<QuotesData>())
    }
}

impl Display for QuotesData {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(&self.0, f)
    }
}

impl StdError for QuotesData {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.0.source()
    }
}

#[cfg(test)]
mod test {
    use std::borrow::Cow;
    use std::error::Error as StdError;
    use std::fmt::{Display, Formatter, Result as FmtResult};
    use std::io::ErrorKind;

    use actix_web::ResponseError;
    use actix_web::http::StatusCode;
    use feldera_types::error::{DetailedError, EngineError};
    use serde::Serialize;
    use serde_json::json;

    use super::ControllerError;

    #[test]
    fn format_errors_do_not_echo_rejected_secret_values() {
        use feldera_types::format::avro::AvroEncoderConfig;
        for config in [
            json!("hunter2"),
            json!({"registry_urls": "hunter2"}),
            json!({"update_format": "hunter2"}),
            // An unknown field is named; the value under it is not echoed.
            json!({"regitry_urls": "hunter2"}),
        ] {
            let cause = serde_json::from_value::<AvroEncoderConfig>(config).unwrap_err();
            for error in [
                ControllerError::parser_config_parse_error("avro_in", &cause),
                ControllerError::encoder_config_parse_error("avro_out", &cause),
            ] {
                for text in [error.to_string(), serde_json::to_string(&error).unwrap()] {
                    assert!(!text.contains("hunter2"), "{text}");
                    assert!(!text.contains("\"config\""), "{text}");
                    assert!(text.contains("avro_"), "{text}");
                    // The category stays, with serde's expected part when it has one.
                    assert!(
                        text.contains("expected") || text.contains("documented"),
                        "{text}"
                    );
                }
            }
        }
    }

    #[derive(Debug, Serialize)]
    struct StalledEngine {
        reason: &'static str,
    }

    impl Display for StalledEngine {
        fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
            write!(f, "{}", self.reason)
        }
    }

    impl StdError for StalledEngine {}

    impl EngineError for StalledEngine {
        fn error_code(&self) -> Cow<'static, str> {
            Cow::from("StalledEngine")
        }

        fn io_error_kind(&self) -> Option<ErrorKind> {
            Some(ErrorKind::TimedOut)
        }
    }

    /// An engine that lacks a subsystem reports it with HTTP 501, in the wording and with the
    /// code that customers see.
    #[test]
    fn not_implemented_names_the_feature() {
        let error = ControllerError::NotImplemented("checkpoints");
        assert_eq!(
            error.to_string(),
            "checkpoints is not implemented in this runtime."
        );
        assert_eq!(DetailedError::error_code(&error), "NotImplemented");
        assert_eq!(
            ResponseError::status_code(&error),
            StatusCode::NOT_IMPLEMENTED
        );
        assert_eq!(error.kind(), ErrorKind::Other);
    }

    /// A UDF library that does not load is reported in the wording and with the code that
    /// customers see.
    #[test]
    fn a_udf_library_error_names_the_cause() {
        let error = ControllerError::udf_library_error("checksum mismatch");
        assert_eq!(
            error.to_string(),
            "Error loading the program's UDFs: checksum mismatch"
        );
        assert_eq!(DetailedError::error_code(&error), "UdfLibraryError");
        assert_eq!(
            ResponseError::status_code(&error),
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(error.kind(), ErrorKind::Other);
    }

    /// An engine's error keeps its code, its I/O kind, its message, and its JSON inside a
    /// controller error.
    #[test]
    fn an_engine_error_keeps_what_it_reports() {
        let error = ControllerError::dbsp_error(StalledEngine { reason: "stalled" });
        assert_eq!(DetailedError::error_code(&error), "StalledEngine");
        assert_eq!(error.kind(), ErrorKind::TimedOut);
        assert_eq!(error.to_string(), "DBSP error: stalled");
        assert_eq!(
            serde_json::to_value(&error).unwrap(),
            json!({"error": {"reason": "stalled"}})
        );
    }
}

/// Describes `error` by its category, serde's expected part and the field
/// path, which all come from the schema. The rejected value is never copied:
/// it can be a credential.
fn field_error_text(error: &serde_json_path_to_error::Error) -> String {
    let text = feldera_types::config_diagnostics::deserialization_error(error.inner());
    let path = error.path().to_string();
    if path == "." {
        text
    } else {
        format!("{text} (field `{path}`)")
    }
}

#[cfg(test)]
mod field_error_tests {
    use super::ControllerError;
    use serde_json::json;

    /// The field is named, the rejected value is not.
    #[test]
    fn the_failing_field_is_named_and_its_value_is_not() {
        #[derive(Debug, serde::Deserialize)]
        #[allow(dead_code)]
        struct Options {
            threads: Option<usize>,
        }
        let error = serde_json_path_to_error::from_value::<Options>(json!({"threads": "hunter2"}))
            .unwrap_err();
        let text = ControllerError::parser_config_field_error("ep", &error).to_string();
        assert!(text.contains("(field `threads`)"), "{text}");
        assert!(text.contains("expected usize"), "{text}");
        assert!(!text.contains("hunter2"), "{text}");
    }
}

#[cfg(test)]
mod log_message_test {
    use super::{ControllerError, QuotesData};
    use crate::format::{ErrorWithUserData, ParseError};
    use anyhow::anyhow;
    use feldera_types::error::DetailedError;

    /// A value that stands for the content of a record.
    const RECORD: &str = "record-value-2136";

    /// A parse error whose description, invalid text and field all hold the
    /// record: the field is read from the text of the parser.
    fn parse_error() -> ParseError {
        ParseError::new(
            format!("invalid type: string \"{RECORD}\", expected i64"),
            Some(3),
            Some(format!("price {RECORD}")),
            Some(&format!("{{\"price\": \"{RECORD}\"}}")),
            None,
            Some(std::borrow::Cow::Borrowed("Use the `raw` update format.")),
            None,
        )
    }

    /// The log text of a parse error has the number of its event and a fixed
    /// suggestion. It has no text of the parser, no invalid input and no
    /// field, which can all quote the record.
    #[test]
    fn the_log_text_of_a_parse_error_has_no_record() {
        let error = parse_error();
        assert!(error.to_string().contains(RECORD));
        let text = error.log_message();
        assert!(!text.contains(RECORD), "{text}");
        assert!(text.contains("event #3"), "{text}");
        assert!(text.contains("debug level"), "{text}");
        assert!(text.contains("Use the `raw` update format."), "{text}");

        // A suggestion that the code built can quote the input.
        let built = ParseError::new(
            "bad input".to_string(),
            None,
            None,
            None,
            None,
            Some(std::borrow::Cow::Owned(format!("Did you mean {RECORD}?"))),
            None,
        );
        assert!(!built.log_message().contains(RECORD));
    }

    #[test]
    fn the_log_text_of_a_controller_error_has_no_record() {
        let parse = ControllerError::parse_error("orders.kafka", parse_error());
        let encode = ControllerError::encode_error(
            "totals.http",
            anyhow!("cannot encode the record {RECORD}"),
        );
        for (error, endpoint) in [(parse, "orders.kafka"), (encode, "totals.http")] {
            // The API keeps the full text.
            assert!(error.to_string().contains(RECORD));
            let text = error.log_message();
            assert!(!text.contains(RECORD), "{text}");
            assert!(text.contains(endpoint), "{text}");
            assert!(text.contains("status of the connector"), "{text}");
        }

        // A transport error has no text in the log by default.
        let transport = ControllerError::input_transport_error(
            "orders.pg",
            true,
            anyhow!("duplicate key ({RECORD})"),
        );
        let text = transport.log_message();
        assert!(!text.contains(RECORD), "{text}");
        assert!(
            text.contains("FATAL error on input endpoint 'orders.pg'"),
            "{text}"
        );
        // A transport whose errors have no data allows its text.
        let transport = ControllerError::output_transport_error(
            "orders.kafka",
            false,
            anyhow!("broker unreachable"),
        )
        .with_text_in_log(true);
        assert_eq!(transport.log_message(), transport.to_string());
        assert!(transport.log_message().contains("broker unreachable"));
        // The API keeps the full text and does not show the flag.
        let json = serde_json::to_value(&transport).unwrap();
        assert!(json.get("text_in_log").is_none(), "{json}");
        assert_eq!(json["error"], "broker unreachable");
    }

    /// An output endpoint failure gives the log only what the endpoint's error
    /// gives it.  The API keeps the full text.
    #[test]
    fn output_endpoint_failure_keeps_data_out_of_the_log() {
        let transport = ControllerError::output_transport_error(
            "orders.kafka",
            true,
            anyhow!("could not write {RECORD}"),
        );
        let failure = ControllerError::output_endpoint_failure("orders.kafka", &transport);
        let text = failure.log_message();
        assert!(!text.contains(RECORD), "{text}");
        assert!(text.contains(crate::format::DATA_WITHHELD), "{text}");
        assert!(text.contains("'orders.kafka'"), "{text}");
        assert!(failure.to_string().contains(RECORD));
        let json = serde_json::to_value(&failure).unwrap();
        assert!(json.get("log_error").is_none(), "{json}");
        assert!(json["error"].as_str().unwrap().contains(RECORD), "{json}");

        // A transport that allows its text gives it to the log.
        let transport = ControllerError::output_transport_error(
            "orders.kafka",
            true,
            anyhow!("broker unreachable"),
        )
        .with_text_in_log(true);
        let failure = ControllerError::output_endpoint_failure("orders.kafka", &transport);
        assert!(failure.log_message().contains("broker unreachable"));
    }

    /// The errors whose text decodes stored state or comes from a client
    /// have no text in the log. Errors of names and states keep their text.
    #[test]
    fn other_errors_with_data_have_no_text_in_the_log() {
        for error in [
            ControllerError::CommandError {
                endpoint_name: "totals.pg".to_string(),
                error: format!("expected a column name, found {RECORD}"),
            },
            ControllerError::CheckpointParseError {
                error: format!("invalid type: string \"{RECORD}\""),
            },
            ControllerError::StorageError {
                context: "reading the catalog".to_string(),
                error: feldera_storage::error::StorageError::JsonError(RECORD.to_string()),
                backtrace: Box::new(std::backtrace::Backtrace::disabled()),
            },
        ] {
            assert!(error.to_string().contains(RECORD));
            let text = error.log_message();
            assert!(!text.contains(RECORD), "{text}");
            assert!(text.contains("debug level"), "{text}");
        }
        let unknown = ControllerError::UnknownInputEndpoint {
            endpoint_name: "orders.kafka".to_string(),
        };
        assert_eq!(unknown.log_message(), unknown.to_string());
    }

    /// An engine that lists no error gives its error code only.
    #[test]
    fn an_engine_error_has_only_its_code_by_default() {
        #[derive(Debug, serde::Serialize)]
        struct Opaque(String);
        impl std::fmt::Display for Opaque {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }
        impl std::error::Error for Opaque {}
        impl feldera_types::error::EngineError for Opaque {
            fn error_code(&self) -> std::borrow::Cow<'static, str> {
                "OpaqueEngineError".into()
            }
        }
        let error = ControllerError::dbsp_error(Opaque(RECORD.to_string()));
        let text = error.log_message();
        assert!(!text.contains(RECORD), "{text}");
        assert!(text.contains("OpaqueEngineError"), "{text}");
    }

    /// A `QuotesData` error keeps its text in the API and out of the log,
    /// also for a transport whose other errors go to the log.
    #[test]
    fn quoted_data_stays_out_of_the_log_on_an_allowed_transport() {
        let inner = anyhow!("invalid value '{RECORD}' in the stored position");
        let error = ControllerError::input_transport_error(
            "kafka_in",
            true,
            QuotesData::wrap(inner).context("restoring the position"),
        )
        .with_text_in_log(true);
        assert!(error.to_string().contains(RECORD), "{error}");
        let log = error.log_message();
        assert!(!log.contains(RECORD), "{log}");
        assert!(log.contains("kafka_in"), "{log}");
    }

    #[test]
    fn output_record_stays_out_of_the_log_on_an_allowed_transport() {
        let description = "cannot write key 'customer-42'";
        let inner = ErrorWithUserData::new(description, RECORD, None);
        let error = ControllerError::output_transport_error(
            "orders_out",
            false,
            anyhow::Error::new(inner).context("writing a batch"),
        )
        .with_text_in_log(true);
        assert_eq!(
            error.to_string(),
            format!(
                "error on output endpoint 'orders_out': {description}\nInvalid fragment: '{RECORD}'"
            )
        );
        let log = error.log_message();
        assert!(log.contains("orders_out"), "{log}");
        assert!(!log.contains("customer-42"), "{log}");
        assert!(!log.contains(RECORD), "{log}");
    }

    /// The log text of a withheld transport error keeps the kind of an I/O
    /// error in its causes, and names the statuses that have the full text.
    #[test]
    fn a_withheld_transport_error_keeps_the_io_kind() {
        let io = std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("/exports/{RECORD}/orders.csv"),
        );
        let error = ControllerError::output_transport_error(
            "file_out",
            true,
            anyhow::Error::from(io).context("creating the output file"),
        );
        let log = error.log_message();
        assert!(!log.contains(RECORD), "{log}");
        assert!(log.contains("(permission denied)"), "{log}");
        assert!(log.contains("of the connector or of the pipeline"), "{log}");
    }
}
