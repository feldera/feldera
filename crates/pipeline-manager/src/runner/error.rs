use crate::db::types::program::RUST_UDFS_NOT_ALLOWED;
use crate::db::types::resources_status::{ResourcesDesiredStatus, ResourcesStatus};
use crate::db::types::utils::ValidationError;
use actix_web::{HttpResponse, ResponseError, body::BoxBody, http::StatusCode};
use feldera_types::error::{DetailedError, ErrorResponse};
use indoc::writedoc;
use serde::Serialize;
use std::{borrow::Cow, error::Error as StdError, fmt, fmt::Display, time::Duration};

/// The [`RunnerError`] encompasses runner-related errors, which primarily will show up
/// in the runner, but are also used by the API server in interaction with runner-internal API
/// to provide meaningful errors.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum RunnerError {
    // Automaton encountered an error during one of its own operations
    AutomatonMissingProgramInfo,
    AutomatonCannotConstructProgramBinaryUrl {
        error: String,
    },
    AutomatonCannotConstructProgramInfoUrl {
        error: String,
    },
    AutomatonMissingDeploymentId,
    AutomatonMissingDeploymentConfig,
    AutomatonMissingDeploymentLocation,
    AutomatonMissingDeploymentInitial,
    AutomatonInvalidRuntimeConfig {
        value: serde_json::Value,
        error: ValidationError,
    },
    AutomatonInvalidProgramInfo {
        value: serde_json::Value,
        error: ValidationError,
    },
    AutomatonInvalidDeploymentConfig {
        value: serde_json::Value,
        error: ValidationError,
    },
    AutomatonFailedToSerializeDeploymentConfig {
        error: String,
    },
    AutomatonCannotProvisionUnsupportedPlatformVersion {
        pipeline_platform_version: String,
        runner_platform_version: String,
    },
    AutomatonProvisioningTimeout {
        timeout: Duration,
    },
    AutomatonSuspendingComputeTimeout {
        timeout: Duration,
    },
    AutomatonAfterInitializationBecameRunning,
    AutomatonImpossibleDesiredStatus {
        current_status: ResourcesStatus,
        desired_status: ResourcesDesiredStatus,
    },
    AutomatonGen2MultihostUnsupported {
        hosts: usize,
    },
    AutomatonRustUdfsNotAllowed,

    // The pipeline runner implementation encounters an error
    RunnerProvisionError {
        error: String,
    },
    RunnerCheckError {
        error: String,
    },
    RunnerStopError {
        error: String,
    },
    RunnerClearError {
        error: String,
    },
    RunnerConfigError {
        error: String,
    },
    Gen2BinaryNotConfigured,
    Gen2BinaryNotFound {
        path: String,
    },
    Gen2EngineBuildNotSelectable {
        runtime_version: String,
    },

    // Interaction with the pipeline runner
    RunnerInteractionUnreachable {
        error: String,
    },
    RunnerInteractionLogFollowRequestChannelFull,
    RunnerInteractionLogFollowRequestChannelClosed,
    RunnerInteractionLogPositionTimeout,
    RunnerInteractionLogFilterUnsupported,

    // Interaction with the pipeline
    PipelineInteractionNotDeployed {
        /// Pipeline name or UUID if name is not available.
        pipeline_name: String,
        status: ResourcesStatus,
        desired_status: ResourcesDesiredStatus,
    },
    PipelineUnavailable {
        /// Pipeline name or UUID if name is not available.
        pipeline_name: String,
    },
    PipelineMissingDeploymentLocation {
        /// Pipeline name or UUID if name is not available.
        pipeline_name: String,
    },
    PipelineInteractionUnreachable {
        /// Pipeline name or UUID if name is not available.
        pipeline_name: String,
        request: String,
        error: String,
    },
    /// The connection to the pipeline could not be opened, so the request
    /// was not sent and a retry cannot apply it twice.
    PipelineInteractionConnectFailed {
        /// Pipeline name or UUID if name is not available.
        pipeline_name: String,
        request: String,
        error: String,
    },
    PipelineInteractionInvalidResponse {
        /// Pipeline name or UUID if name is not available.
        pipeline_name: String,
        error: String,
    },

    /// Error using OpenSSL for certificate management
    OpenSSL {
        /// OpenSSL errors.
        errors: String,
    },
}

impl DetailedError for RunnerError {
    fn error_code(&self) -> Cow<'static, str> {
        match self {
            RunnerError::AutomatonMissingProgramInfo => Cow::from("AutomatonMissingProgramInfo"),
            RunnerError::AutomatonCannotConstructProgramBinaryUrl { .. } => {
                Cow::from("AutomatonCannotConstructProgramBinaryUrl")
            }
            RunnerError::AutomatonCannotConstructProgramInfoUrl { .. } => {
                Cow::from("AutomatonCannotConstructProgramInfoUrl")
            }
            RunnerError::AutomatonMissingDeploymentId => Cow::from("AutomatonMissingDeploymentId"),
            RunnerError::AutomatonMissingDeploymentConfig => {
                Cow::from("AutomatonMissingDeploymentConfig")
            }
            RunnerError::AutomatonMissingDeploymentLocation => {
                Cow::from("AutomatonMissingDeploymentLocation")
            }
            RunnerError::AutomatonMissingDeploymentInitial => {
                Cow::from("AutomatonMissingDeploymentInitial")
            }
            RunnerError::AutomatonInvalidRuntimeConfig { .. } => {
                Cow::from("AutomatonInvalidRuntimeConfig")
            }
            RunnerError::AutomatonInvalidProgramInfo { .. } => {
                Cow::from("AutomatonInvalidProgramInfo")
            }
            RunnerError::AutomatonInvalidDeploymentConfig { .. } => {
                Cow::from("AutomatonInvalidDeploymentConfig")
            }
            RunnerError::AutomatonFailedToSerializeDeploymentConfig { .. } => {
                Cow::from("AutomatonFailedToSerializeDeploymentConfig")
            }
            RunnerError::AutomatonCannotProvisionUnsupportedPlatformVersion { .. } => {
                Cow::from("AutomatonCannotProvisionUnsupportedPlatformVersion")
            }
            RunnerError::AutomatonProvisioningTimeout { .. } => {
                Cow::from("AutomatonProvisioningTimeout")
            }
            RunnerError::AutomatonSuspendingComputeTimeout { .. } => {
                Cow::from("AutomatonSuspendingComputeTimeout")
            }
            RunnerError::AutomatonAfterInitializationBecameRunning => {
                Cow::from("AutomatonAfterInitializationBecameRunning")
            }
            RunnerError::AutomatonImpossibleDesiredStatus { .. } => {
                Cow::from("AutomatonImpossibleDesiredStatus")
            }
            RunnerError::AutomatonGen2MultihostUnsupported { .. } => {
                Cow::from("AutomatonGen2MultihostUnsupported")
            }
            RunnerError::AutomatonRustUdfsNotAllowed => Cow::from("AutomatonRustUdfsNotAllowed"),
            RunnerError::RunnerProvisionError { .. } => Cow::from("RunnerProvisionError"),
            RunnerError::RunnerCheckError { .. } => Cow::from("RunnerCheckError"),
            RunnerError::RunnerStopError { .. } => Cow::from("RunnerStopError"),
            RunnerError::RunnerClearError { .. } => Cow::from("RunnerClearError"),
            RunnerError::RunnerConfigError { .. } => Cow::from("RunnerConfigError"),
            RunnerError::Gen2BinaryNotConfigured => Cow::from("Gen2BinaryNotConfigured"),
            RunnerError::Gen2BinaryNotFound { .. } => Cow::from("Gen2BinaryNotFound"),
            RunnerError::Gen2EngineBuildNotSelectable { .. } => {
                Cow::from("Gen2EngineBuildNotSelectable")
            }
            RunnerError::RunnerInteractionUnreachable { .. } => {
                Cow::from("RunnerInteractionUnreachable")
            }
            RunnerError::RunnerInteractionLogFollowRequestChannelFull => {
                Cow::from("RunnerInteractionLogFollowRequestChannelFull")
            }
            RunnerError::RunnerInteractionLogFollowRequestChannelClosed => {
                Cow::from("RunnerInteractionLogFollowRequestChannelClosed")
            }
            RunnerError::RunnerInteractionLogFilterUnsupported => {
                Cow::from("RunnerInteractionLogFilterUnsupported")
            }
            RunnerError::RunnerInteractionLogPositionTimeout => {
                Cow::from("RunnerInteractionLogPositionTimeout")
            }
            RunnerError::PipelineInteractionNotDeployed { .. } => {
                Cow::from("PipelineInteractionNotDeployed")
            }
            RunnerError::PipelineUnavailable { .. } => Cow::from("PipelineUnavailable"),
            RunnerError::PipelineMissingDeploymentLocation { .. } => {
                Cow::from("PipelineMissingDeploymentLocation")
            }
            RunnerError::PipelineInteractionUnreachable { .. } => {
                Cow::from("PipelineInteractionUnreachable")
            }
            RunnerError::PipelineInteractionConnectFailed { .. } => {
                Cow::from("PipelineInteractionConnectFailed")
            }
            RunnerError::PipelineInteractionInvalidResponse { .. } => {
                Cow::from("PipelineInteractionInvalidResponse")
            }
            RunnerError::OpenSSL { .. } => Cow::from("OpenSSL"),
        }
    }

    /// A request to a pipeline can carry an ad hoc query in its query string
    /// (`/query?sql=...`), with literals of the data. The log gets the request
    /// without its query string.
    fn log_message(&self) -> String {
        match self {
            Self::PipelineInteractionUnreachable {
                pipeline_name,
                request,
                error,
            }
            | Self::PipelineInteractionConnectFailed {
                pipeline_name,
                request,
                error,
            } => format!(
                "Error sending HTTP request to pipeline: {error} Failed request: {}{}",
                without_query(request),
                pipeline_suffix(pipeline_name)
            ),
            // The text can quote the body of the response, for example a fatal
            // error of the pipeline that quotes a record.
            Self::PipelineInteractionInvalidResponse { pipeline_name, .. } => format!(
                "Encountered an unexpected invalid response when interacting with pipeline \
                 (the text is in the log at the debug level){}",
                pipeline_suffix(pipeline_name)
            ),
            _ => self.to_string(),
        }
    }
}

/// `request` without its query string, which can hold an ad hoc query.
///
/// ```text
/// "GET http://10.0.0.5:8080/query?sql=SELECT+1"  =>  "GET http://10.0.0.5:8080/query?[query withheld]"
/// ```
pub(crate) fn without_query(request: &str) -> std::borrow::Cow<'_, str> {
    match request.split_once('?') {
        Some((before, _)) => std::borrow::Cow::Owned(format!("{before}?[query withheld]")),
        None => std::borrow::Cow::Borrowed(request),
    }
}

impl Display for RunnerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AutomatonMissingProgramInfo => {
                write!(
                    f,
                    "Unable to provision pipeline because its program information is missing, which is necessary to construct the deployment configuration"
                )
            }
            Self::AutomatonCannotConstructProgramBinaryUrl { error } => {
                write!(f, "Cannot construct program binary URL due to: {error}")
            }
            Self::AutomatonCannotConstructProgramInfoUrl { error } => {
                write!(f, "Cannot construct program info URL due to: {error}")
            }
            Self::AutomatonMissingDeploymentId => {
                write!(
                    f,
                    "Unable to provision pipeline because its deployment identifier is missing"
                )
            }
            Self::AutomatonMissingDeploymentConfig => {
                write!(
                    f,
                    "Unable to provision pipeline because its deployment configuration is missing"
                )
            }
            Self::AutomatonMissingDeploymentLocation => {
                write!(
                    f,
                    "Unable to status check the pipeline because its deployment location is missing"
                )
            }
            Self::AutomatonMissingDeploymentInitial => {
                write!(
                    f,
                    "The deployment initial desired runtime status is missing"
                )
            }
            Self::AutomatonInvalidRuntimeConfig { value, error } => {
                write!(
                    f,
                    "The runtime configuration:\n{value:#}\n\n... is not valid due to: {error}.\n\n\
                    This indicates a backward-incompatible platform upgrade occurred. \
                    Stop and update the 'runtime_config' field of the pipeline to resolve this."
                )
            }
            Self::AutomatonInvalidProgramInfo { value, error } => {
                write!(
                    f,
                    "The program information:\n{value:#}\n\n... is not valid due to: {error}.\n\n\
                    This indicates a backward-incompatible platform upgrade occurred. \
                    Stop and recompile the pipeline to resolve this."
                )
            }
            Self::AutomatonInvalidDeploymentConfig { value, error } => {
                write!(
                    f,
                    "The deployment configuration:\n{value:#}\n\n... is not valid due to: {error}.\n\n\
                    This indicates a backward-incompatible platform upgrade occurred. \
                    Stop and restart the pipeline to resolve this."
                )
            }
            Self::AutomatonFailedToSerializeDeploymentConfig { error } => {
                write!(
                    f,
                    "Failed to serialize deployment configuration due to: {error}"
                )
            }
            Self::AutomatonCannotProvisionUnsupportedPlatformVersion {
                pipeline_platform_version,
                runner_platform_version,
            } => {
                write!(
                    f,
                    "Unable to provision pipeline because the pipeline platform version ({pipeline_platform_version}) \
                    is not supported by the installed Feldera platform version ({runner_platform_version}) -- recompile the pipeline with the current platform version to resolve this"
                )
            }
            Self::AutomatonProvisioningTimeout { timeout } => {
                writedoc! {
                    f,
                    "
                    Pipeline could not be provisioned within the timeout of {}s. Possible reasons:

                    1) It takes too long to bring up the pipeline (e.g., cloud resources) compared to the timeout.
                       If so, try increasing `provisioning_timeout` (for example `20m`) in the Pipeline settings.

                    2) Your cloud environment could not provision some required resources like volumes or containers.
                       The pipeline logs might provide more insight if this is the case.
                    ",
                    timeout.as_secs()
                }
            }
            Self::AutomatonSuspendingComputeTimeout { timeout } => {
                writedoc! {
                    f,
                    "
                    The pipeline could not suspend its compute resources within the timeout of {}s.
                    This can happen if Kubernetes takes too long to scale down these resources.
                    ",
                    timeout.as_secs()
                }
            }
            Self::AutomatonAfterInitializationBecameRunning => {
                write!(
                    f,
                    "Pipeline immediately became running rather than paused after initialization"
                )
            }
            Self::AutomatonImpossibleDesiredStatus {
                current_status,
                desired_status,
            } => {
                write!(
                    f,
                    "
                    Current deployment status {current_status} cannot reach desired status {desired_status}
                    "
                )
            }
            Self::AutomatonRustUdfsNotAllowed => write!(f, "{RUST_UDFS_NOT_ALLOWED}"),
            Self::AutomatonGen2MultihostUnsupported { hosts } => {
                write!(
                    f,
                    "The Gen-2 engine does not support multihost pipelines yet. \
                    Set 'runtime_config.hosts' to 1 or select a different runtime version \
                    to start this pipeline (requested {hosts} hosts)."
                )
            }
            Self::RunnerProvisionError { error } => {
                write!(f, "Pipeline provision failed: {error}")
            }
            Self::RunnerCheckError { error } => {
                write!(
                    f,
                    "Pipeline check failed: compute and/or storage resources encountered a fatal error.\n\n{error}"
                )
            }
            Self::RunnerStopError { error } => {
                write!(f, "Pipeline stop failed (will retry): {error}")
            }
            Self::RunnerClearError { error } => {
                write!(f, "Pipeline storage clear failed (will retry): {error}")
            }
            Self::RunnerConfigError { error } => {
                write!(f, "Pipeline runner configuration error: {error}")
            }
            Self::Gen2BinaryNotConfigured => {
                write!(
                    f,
                    "The Gen-2 engine executable is not configured. Set the GEN2_BINARY \
                    environment variable to the executable's location to start a Gen-2 pipeline."
                )
            }
            Self::Gen2BinaryNotFound { path } => {
                write!(
                    f,
                    "Gen-2 engine executable '{path}' not found. Point the GEN2_BINARY \
                    environment variable at the executable, or place it on PATH under that name."
                )
            }
            Self::Gen2EngineBuildNotSelectable { runtime_version } => {
                write!(
                    f,
                    "The runtime version '{runtime_version}' pins a Gen2 engine build, which this \
                    runner cannot select: it runs the engine at GEN2_BINARY. Set \
                    'program_config.runtime_version' to 'gen2' to start this pipeline."
                )
            }
            Self::RunnerInteractionUnreachable { error } => {
                write!(
                    f,
                    "Unable to reach pipeline runner to interact due to: {error}"
                )
            }
            Self::RunnerInteractionLogFollowRequestChannelFull => {
                write!(
                    f,
                    "Log follow request channel is full -- this indicates that the runner logging is overwhelmed"
                )
            }
            Self::RunnerInteractionLogFollowRequestChannelClosed => {
                write!(
                    f,
                    "Log follow request channel is closed -- this indicates that the runner crashed unexpectedly"
                )
            }
            Self::RunnerInteractionLogFilterUnsupported => f.write_str(
                "The runner did not confirm the log filter. Upgrade the runner and try again.",
            ),
            Self::RunnerInteractionLogPositionTimeout => {
                write!(
                    f,
                    "Logs thread did not report the position to resume from in time -- retry the request"
                )
            }
            Self::PipelineInteractionNotDeployed {
                pipeline_name,
                status,
                desired_status: _,
            } => {
                write!(
                    f,
                    "Unable to interact with pipeline because the deployment status ({status}) indicates it is not (yet) fully provisioned{}",
                    pipeline_suffix(pipeline_name)
                )
            }
            Self::PipelineUnavailable { pipeline_name } => {
                write!(
                    f,
                    "Unable to interact with pipeline because its status is currently 'unavailable'{}",
                    pipeline_suffix(pipeline_name)
                )
            }
            Self::PipelineMissingDeploymentLocation { pipeline_name } => {
                write!(
                    f,
                    "Unable to interact with pipeline because its deployment location is missing despite it being fully provisioned{}",
                    pipeline_suffix(pipeline_name)
                )
            }
            Self::PipelineInteractionUnreachable {
                pipeline_name,
                request,
                error,
            }
            | Self::PipelineInteractionConnectFailed {
                pipeline_name,
                request,
                error,
            } => {
                write!(
                    f,
                    "Error sending HTTP request to pipeline: {error} Failed request: {request}{}",
                    pipeline_suffix(pipeline_name)
                )
            }
            Self::PipelineInteractionInvalidResponse {
                pipeline_name,
                error,
            } => {
                write!(
                    f,
                    "Encountered an unexpected invalid response when interacting with pipeline: {error}{}",
                    pipeline_suffix(pipeline_name)
                )
            }
            Self::OpenSSL { errors } => {
                write!(
                    f,
                    "Error using OpenSSL for certificate management: {errors}"
                )
            }
        }
    }
}

fn pipeline_suffix(name: &str) -> String {
    let display_name = if name.is_empty() { "N/A" } else { name };
    format!(" pipeline-id=N/A pipeline-name=\"{display_name}\"")
}

impl From<RunnerError> for ErrorResponse {
    fn from(val: RunnerError) -> Self {
        ErrorResponse::from_error_nolog(&val)
    }
}

impl StdError for RunnerError {}

impl ResponseError for RunnerError {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::AutomatonMissingProgramInfo => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonCannotConstructProgramBinaryUrl { .. } => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
            Self::AutomatonCannotConstructProgramInfoUrl { .. } => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
            Self::AutomatonMissingDeploymentId => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonMissingDeploymentConfig => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonMissingDeploymentLocation => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonMissingDeploymentInitial => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonInvalidRuntimeConfig { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonInvalidProgramInfo { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonInvalidDeploymentConfig { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonFailedToSerializeDeploymentConfig { .. } => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
            Self::AutomatonCannotProvisionUnsupportedPlatformVersion { .. } => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
            Self::AutomatonProvisioningTimeout { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonSuspendingComputeTimeout { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonAfterInitializationBecameRunning => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonImpossibleDesiredStatus { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonGen2MultihostUnsupported { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::AutomatonRustUdfsNotAllowed => StatusCode::BAD_REQUEST,
            Self::RunnerProvisionError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::RunnerCheckError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::RunnerStopError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::RunnerClearError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::RunnerConfigError { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Gen2BinaryNotConfigured => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Gen2BinaryNotFound { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Gen2EngineBuildNotSelectable { .. } => StatusCode::BAD_REQUEST,
            Self::RunnerInteractionUnreachable { .. } => StatusCode::SERVICE_UNAVAILABLE,
            Self::RunnerInteractionLogFollowRequestChannelFull { .. } => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            Self::RunnerInteractionLogFollowRequestChannelClosed { .. } => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
            Self::RunnerInteractionLogPositionTimeout
            | Self::RunnerInteractionLogFilterUnsupported => StatusCode::SERVICE_UNAVAILABLE,
            Self::PipelineInteractionNotDeployed { .. } => StatusCode::SERVICE_UNAVAILABLE,
            Self::PipelineUnavailable { .. } => StatusCode::SERVICE_UNAVAILABLE,
            Self::PipelineMissingDeploymentLocation { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::PipelineInteractionUnreachable { .. } => StatusCode::SERVICE_UNAVAILABLE,
            Self::PipelineInteractionConnectFailed { .. } => StatusCode::SERVICE_UNAVAILABLE,
            Self::PipelineInteractionInvalidResponse { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::OpenSSL { .. } => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn error_response(&self) -> HttpResponse<BoxBody> {
        crate::error::json_error_response(self)
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use super::RunnerError;

    /// The Gen-2 multihost refusal is customer-facing; pin its wording.
    #[test]
    fn gen2_multihost_error_wording() {
        let message = RunnerError::AutomatonGen2MultihostUnsupported { hosts: 3 }.to_string();
        assert!(
            message.contains("Gen-2 engine does not support multihost pipelines"),
            "unexpected wording: {message}"
        );
        assert!(
            message.contains("runtime_config.hosts"),
            "should name the field to change: {message}"
        );
        assert!(
            message.contains('3'),
            "should report the requested host count: {message}"
        );
    }

    /// The missing-executable error is customer-facing; pin its wording.
    #[test]
    fn gen2_binary_not_found_wording() {
        let message = RunnerError::Gen2BinaryNotFound {
            path: "gen2-engine".to_string(),
        }
        .to_string();
        assert!(message.contains("Gen-2 engine executable"), "{message}");
        assert!(message.contains("not found"), "{message}");
        assert!(
            message.contains("gen2-engine"),
            "names the value that failed: {message}"
        );
        assert!(
            message.contains("GEN2_BINARY"),
            "should point at the env var that names it: {message}"
        );
    }

    /// The pinned-build refusal is customer-facing; pin its wording and the setting it names.
    #[test]
    fn gen2_engine_build_not_selectable_wording() {
        let message = RunnerError::Gen2EngineBuildNotSelectable {
            runtime_version: "gen2:d0b45d8f87056c9d2c89c6f63b2531b0c5905f9b".to_string(),
        }
        .to_string();
        for named in [
            "'gen2:d0b45d8f87056c9d2c89c6f63b2531b0c5905f9b'",
            "GEN2_BINARY",
            "'program_config.runtime_version'",
        ] {
            assert!(message.contains(named), "names {named}: {message}");
        }
    }

    /// The unconfigured-engine error is customer-facing; pin its wording. It must name
    /// `GEN2_BINARY`, since that variable is the only way to reach the engine.
    #[test]
    fn gen2_binary_not_configured_wording() {
        let message = RunnerError::Gen2BinaryNotConfigured.to_string();
        assert!(message.contains("not configured"), "{message}");
        assert!(
            message.contains("GEN2_BINARY"),
            "should name the variable to set: {message}"
        );
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod log_message_test {
    use super::{RunnerError, without_query};
    use crate::error::ManagerError;
    use feldera_types::error::DetailedError;

    /// The query string of a request to a pipeline can hold an ad hoc query.
    /// The log text of a failed request does not have it; the API does.
    #[test]
    fn a_failed_request_has_no_query_in_the_log() {
        let request =
            "GET http://10.0.0.5:8080/query?sql=SELECT+*+FROM+t+WHERE+k%3D%27record-2136%27";
        let error = RunnerError::PipelineInteractionUnreachable {
            pipeline_name: "p1".to_string(),
            request: request.to_string(),
            error: "connection refused".to_string(),
        };
        assert!(error.to_string().contains("record-2136"));
        let text = error.log_message();
        assert!(!text.contains("record-2136"), "{text}");
        assert!(
            text.contains("http://10.0.0.5:8080/query?[query withheld]"),
            "{text}"
        );
        assert!(text.contains("connection refused"), "{text}");
        // Through the manager error, as the HTTP error logger sees it.
        let error = ManagerError::from(error);
        assert!(!error.log_message().contains("record-2136"));

        assert_eq!(without_query("GET http://h/stats"), "GET http://h/stats");
        assert_eq!(
            without_query("GET http://h/q?"),
            "GET http://h/q?[query withheld]"
        );
        assert_eq!(
            without_query("GET http://h/q?a=1?b=2"),
            "GET http://h/q?[query withheld]"
        );
        assert_eq!(without_query(""), "");
    }

    /// As for a request that got no answer: a refused connection.
    #[test]
    fn a_refused_connection_has_no_query_in_the_log() {
        let error = RunnerError::PipelineInteractionConnectFailed {
            pipeline_name: "p1".to_string(),
            request: "GET http://h/query?sql=SELECT+'record-2136'".to_string(),
            error: "refused".to_string(),
        };
        assert!(error.to_string().contains("record-2136"));
        let text = error.log_message();
        assert!(!text.contains("record-2136"), "{text}");
        assert!(text.contains("http://h/query?[query withheld]"), "{text}");
    }

    /// An invalid response can quote the body that the pipeline sent, for
    /// example its fatal error with a record in it.
    #[test]
    fn an_invalid_response_has_no_body_in_the_log() {
        let error = RunnerError::PipelineInteractionInvalidResponse {
            pipeline_name: "p1".to_string(),
            error: "Response was: {\"message\": \"cannot cast record-2136\"}".to_string(),
        };
        assert!(error.to_string().contains("record-2136"));
        let text = error.log_message();
        assert!(!text.contains("record-2136"), "{text}");
        assert!(text.contains("invalid response"), "{text}");
        assert!(text.contains("p1"), "{text}");
    }
}
