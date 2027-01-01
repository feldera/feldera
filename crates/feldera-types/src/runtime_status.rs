use crate::checkpoint::CheckpointMetadata;
use crate::error::ErrorResponse;
use crate::size::ConfigSize;
use actix_web::body::BoxBody;
use actix_web::http::StatusCode;
use actix_web::{HttpRequest, HttpResponse, HttpResponseBuilder, Responder, ResponseError};
use bytemuck::NoUninit;
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::fmt;
use std::fmt::Display;
use std::str::FromStr;
use utoipa::ToSchema;

/// Runtime status of the pipeline.
///
/// Of the statuses, only `Unavailable` is determined by the runner. All other statuses are
/// determined by the pipeline and taken over by the runner.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize, ToSchema, NoUninit)]
#[cfg_attr(feature = "testing", derive(proptest_derive::Arbitrary))]
#[repr(u8)]
pub enum RuntimeStatus {
    /// The runner was unable to determine the pipeline runtime status. This status is never
    /// returned by the pipeline endpoint itself, but only determined by the runner.
    ///
    /// It can notably occur in two scenarios:
    /// 1. The runner is unable to (in time) receive a response for its sent request to the
    ///    pipeline `/status` endpoint, or it is unable to parse the response.
    /// 2. The runner received back a `503 Service Unavailable` as a response to the request.
    ///    This can occur for example if the pipeline is unable to acquire a lock necessary to
    ///    determine whether it is in any of the other runtime statuses.
    Unavailable,

    /// The pipeline is waiting for initialization instructions from the
    /// coordinator.
    Coordination,

    /// The pipeline is constantly pulling the latest checkpoint from S3 but not processing any inputs.
    Standby,

    /// The input and output connectors are establishing connections to their data sources and sinks
    /// respectively.
    Initializing,

    /// The pipeline was modified since the last checkpoint. User approval is required before
    /// bootstrapping can proceed.
    AwaitingApproval,

    /// The pipeline was modified since the last checkpoint, and is currently bootstrapping modified
    /// views.
    Bootstrapping,

    /// Input records that were stored in the journal but were not yet processed, are being
    /// processed first.
    Replaying,

    /// The input connectors are paused.
    Paused,

    /// The input connectors are running.
    Running,

    /// The pipeline finished checkpointing and pausing.
    Suspended,

    /// A concurrent bootstrap is in progress: the pre-existing views are live
    /// and serving while new/modified views backfill in the background.
    ConcurrentBootstrapping,

    /// A concurrent bootstrap is in its cutover window: inputs are briefly
    /// paused while the backfilled views are synchronized and brought online.
    Synchronizing,
}

/// Parses the snake_case name; serde uses the PascalCase name instead.
impl FromStr for RuntimeStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "unavailable" => Ok(Self::Unavailable),
            "coordination" => Ok(Self::Coordination),
            "standby" => Ok(Self::Standby),
            "awaiting_approval" => Ok(Self::AwaitingApproval),
            "initializing" => Ok(Self::Initializing),
            "bootstrapping" => Ok(Self::Bootstrapping),
            "concurrent_bootstrapping" => Ok(Self::ConcurrentBootstrapping),
            "synchronizing" => Ok(Self::Synchronizing),
            "replaying" => Ok(Self::Replaying),
            "paused" => Ok(Self::Paused),
            "running" => Ok(Self::Running),
            "suspended" => Ok(Self::Suspended),
            _ => Err(format!("unknown runtime status: {s}")),
        }
    }
}

impl From<RuntimeDesiredStatus> for RuntimeStatus {
    fn from(value: RuntimeDesiredStatus) -> Self {
        match value {
            RuntimeDesiredStatus::Unavailable => Self::Unavailable,
            RuntimeDesiredStatus::Coordination => Self::Coordination,
            RuntimeDesiredStatus::Standby => Self::Standby,
            RuntimeDesiredStatus::Paused => Self::Paused,
            RuntimeDesiredStatus::Running => Self::Running,
            RuntimeDesiredStatus::Suspended => Self::Suspended,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Deserialize, Serialize, ToSchema, ValueEnum)]
#[cfg_attr(feature = "testing", derive(proptest_derive::Arbitrary))]
pub enum RuntimeDesiredStatus {
    Unavailable,
    Coordination,
    Standby,
    Paused,
    Running,
    Suspended,
}

/// Parses the snake_case name; serde uses the PascalCase name instead.
impl FromStr for RuntimeDesiredStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "unavailable" => Ok(Self::Unavailable),
            "coordination" => Ok(Self::Coordination),
            "standby" => Ok(Self::Standby),
            "paused" => Ok(Self::Paused),
            "running" => Ok(Self::Running),
            "suspended" => Ok(Self::Suspended),
            _ => Err(format!("unknown runtime desired status: {s}")),
        }
    }
}

impl RuntimeDesiredStatus {
    pub fn may_transition_to(&self, target: Self) -> bool {
        match (*self, target) {
            (old, new) if old == new => true,
            (Self::Standby, Self::Paused | Self::Running) => true,
            (Self::Paused, Self::Running | Self::Suspended) => true,
            (Self::Running, Self::Paused | Self::Suspended) => true,
            _ => false,
        }
    }

    pub fn may_transition_to_at_startup(&self, target: Self) -> bool {
        match (*self, target) {
            (_, Self::Coordination) => true,
            (Self::Suspended, _) => {
                // A suspended pipeline must transition to "paused" or
                // "running".
                matches!(target, Self::Paused | Self::Running)
            }
            (old, new) if old.may_transition_to(new) => true,
            _ => false,
        }
    }
}

/// Some of our JSON interface uses capitalized status names, like `Paused`, but
/// other parts use snake-case names, like `paused`.  To support the latter with
/// `serde`, use this module in the field declaration, e.g.:
///
/// ```ignore
/// #[serde(with = "feldera_types::runtime_status::snake_case_runtime_desired_status")]
/// ```
pub mod snake_case_runtime_desired_status {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use crate::runtime_status::RuntimeDesiredStatus;

    #[derive(Debug, Clone, Copy, Eq, PartialEq, Deserialize, Serialize)]
    #[serde(rename_all = "snake_case")]
    enum SnakeRuntimeDesiredStatus {
        Unavailable,
        Coordination,
        Standby,
        Paused,
        Running,
        Suspended,
    }

    impl From<RuntimeDesiredStatus> for SnakeRuntimeDesiredStatus {
        fn from(value: RuntimeDesiredStatus) -> Self {
            match value {
                RuntimeDesiredStatus::Unavailable => SnakeRuntimeDesiredStatus::Unavailable,
                RuntimeDesiredStatus::Coordination => SnakeRuntimeDesiredStatus::Coordination,
                RuntimeDesiredStatus::Standby => SnakeRuntimeDesiredStatus::Standby,
                RuntimeDesiredStatus::Paused => SnakeRuntimeDesiredStatus::Paused,
                RuntimeDesiredStatus::Running => SnakeRuntimeDesiredStatus::Running,
                RuntimeDesiredStatus::Suspended => SnakeRuntimeDesiredStatus::Suspended,
            }
        }
    }

    impl From<SnakeRuntimeDesiredStatus> for RuntimeDesiredStatus {
        fn from(value: SnakeRuntimeDesiredStatus) -> Self {
            match value {
                SnakeRuntimeDesiredStatus::Unavailable => RuntimeDesiredStatus::Unavailable,
                SnakeRuntimeDesiredStatus::Coordination => RuntimeDesiredStatus::Coordination,
                SnakeRuntimeDesiredStatus::Standby => RuntimeDesiredStatus::Standby,
                SnakeRuntimeDesiredStatus::Paused => RuntimeDesiredStatus::Paused,
                SnakeRuntimeDesiredStatus::Running => RuntimeDesiredStatus::Running,
                SnakeRuntimeDesiredStatus::Suspended => RuntimeDesiredStatus::Suspended,
            }
        }
    }

    pub fn serialize<S>(value: &RuntimeDesiredStatus, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        SnakeRuntimeDesiredStatus::from(*value).serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<RuntimeDesiredStatus, D::Error>
    where
        D: Deserializer<'de>,
    {
        SnakeRuntimeDesiredStatus::deserialize(deserializer).map(|status| status.into())
    }
}

#[derive(
    Debug, Default, Clone, Copy, Eq, PartialEq, Deserialize, Serialize, ToSchema, NoUninit,
)]
#[repr(u8)]
#[serde(rename_all = "snake_case")]
pub enum BootstrapPolicy {
    Allow,
    Reject,
    #[default]
    AwaitApproval,
}

impl TryFrom<Option<String>> for BootstrapPolicy {
    type Error = ();

    fn try_from(value: Option<String>) -> Result<Self, Self::Error> {
        match value.as_deref() {
            Some("allow") => Ok(Self::Allow),
            Some("reject") => Ok(Self::Reject),
            Some("await_approval") | None => Ok(Self::AwaitApproval),
            _ => Err(()),
        }
    }
}

impl From<String> for BootstrapPolicy {
    fn from(value: String) -> Self {
        match value.as_str() {
            "allow" => Self::Allow,
            "reject" => Self::Reject,
            "await_approval" => Self::AwaitApproval,
            _ => panic!("Invalid 'bootstrap_policy' value: {value}"),
        }
    }
}

impl Display for BootstrapPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            BootstrapPolicy::Allow => "allow",
            BootstrapPolicy::Reject => "reject",
            BootstrapPolicy::AwaitApproval => "await_approval",
        };
        write!(f, "{s}")
    }
}

/// Bootstrap-related configuration for a deployment start request.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, ToSchema, Default)]
pub struct BootstrapConfig {
    /// Bootstrap policy.
    #[serde(default)]
    pub bootstrap_policy: Option<BootstrapPolicy>,
    /// Bootstrap the pipeline with output connectors disabled.
    #[serde(default)]
    pub silent_bootstrap: bool,
    /// Bootstrap new and modified views concurrently, keeping the pre-existing
    /// views live while the new ones backfill in the background.
    ///
    /// Mutually exclusive with `silent_bootstrap`. When set, a circuit that
    /// cannot be bootstrapped concurrently fails the pipeline instead of
    /// falling back to a stop-the-world bootstrap.
    #[serde(default)]
    pub concurrent_bootstrap: bool,
}

impl From<BootstrapPolicy> for BootstrapConfig {
    fn from(bootstrap_policy: BootstrapPolicy) -> Self {
        Self {
            bootstrap_policy: Some(bootstrap_policy),
            silent_bootstrap: false,
            concurrent_bootstrap: false,
        }
    }
}

impl BootstrapConfig {
    pub fn with_silent_bootstrap(self, silent_bootstrap: bool) -> Self {
        Self {
            silent_bootstrap,
            ..self
        }
    }

    pub fn with_concurrent_bootstrap(self, concurrent_bootstrap: bool) -> Self {
        Self {
            concurrent_bootstrap,
            ..self
        }
    }

    /// Validates that the bootstrap options are mutually consistent.
    ///
    /// `silent_bootstrap` and `concurrent_bootstrap` cannot both be set:
    /// silent bootstrap suppresses outputs during a stop-the-world bootstrap,
    /// whereas concurrent bootstrap keeps the old views (and their outputs)
    /// live, so the two requests contradict each other.
    pub fn validate(&self) -> Result<(), String> {
        if self.silent_bootstrap && self.concurrent_bootstrap {
            return Err(
                "`silent_bootstrap` and `concurrent_bootstrap` are mutually exclusive; \
                 set at most one"
                    .to_string(),
            );
        }
        Ok(())
    }

    /// Returns the bootstrap policy for an active deployment.
    pub fn active_bootstrap_policy(&self) -> BootstrapPolicy {
        self.bootstrap_policy
            .expect("bootstrap policy must be set for an active deployment")
    }
}

/// Details about pipeline storage, which are returned as part of the regular runtime status polling
/// by the runner.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct StorageStatusDetails {
    /// Present checkpoints.
    pub checkpoints: Vec<CheckpointMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExtendedRuntimeStatus {
    /// Runtime status of the pipeline.
    pub runtime_status: RuntimeStatus,

    /// Human-readable details about the runtime status. Its content can contain for instance an
    /// explanation why it is in this status and any other additional information about it (e.g.,
    /// progress).
    pub runtime_status_details: serde_json::Value,

    /// Runtime desired status of the pipeline.
    pub runtime_desired_status: RuntimeDesiredStatus,

    /// Details about the pipeline persistent storage.
    ///
    /// `None` indicates that the pipeline in its current runtime status is unable to check the
    /// storage status details. Returning `None` _does not_ override the already existing storage
    /// status details in the database of the runner.
    pub storage_status_details: Option<StorageStatusDetails>,
}

impl Responder for ExtendedRuntimeStatus {
    type Body = BoxBody;

    fn respond_to(self, _req: &HttpRequest) -> HttpResponse<Self::Body> {
        HttpResponseBuilder::new(StatusCode::OK).json(self)
    }
}

impl From<ExtendedRuntimeStatus> for HttpResponse<BoxBody> {
    fn from(value: ExtendedRuntimeStatus) -> Self {
        HttpResponseBuilder::new(StatusCode::OK).json(value)
    }
}

/// Error returned by the pipeline `/status` endpoint.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExtendedRuntimeStatusError {
    /// Status code. Returning anything except `503 Service Unavailable` will cause the runner to
    /// forcefully stop the pipeline.
    #[serde(with = "status_code")]
    pub status_code: StatusCode,

    /// Error response.
    pub error: ErrorResponse,
}

mod status_code {
    use actix_web::http::StatusCode;
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

    pub fn serialize<S>(value: &StatusCode, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        value.as_u16().serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<StatusCode, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = u16::deserialize(deserializer)?;
        StatusCode::from_u16(value).map_err(D::Error::custom)
    }
}

impl Display for ExtendedRuntimeStatusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {:?}", self.status_code, self.error)
    }
}

impl ResponseError for ExtendedRuntimeStatusError {
    fn status_code(&self) -> StatusCode {
        self.status_code
    }

    fn error_response(&self) -> HttpResponse<BoxBody> {
        HttpResponseBuilder::new(self.status_code()).json(self.error.clone())
    }
}

/// Details about the current runtime status. The fields in this struct should all be **optional**
/// and set only by a runtime status when they are known. Otherwise, they can just be set `None`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default, Eq, ToSchema)]
pub struct RuntimeStatusDetails {
    /// Free form text giving an explanation why it is currently in this runtime status.
    ///
    /// Specifically useful for: `Unavailable`, `Initializing`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,

    /// Statistics across all connectors.
    ///
    /// Specifically useful for: `Paused`, `Running`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connector_stats: Option<ConnectorStats>,

    /// The `resources.memory_max` the pipeline uses, which a resize changes.
    ///
    /// Specifically useful for: `Paused`, `Running`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub memory_max: Option<ConfigSize>,

    /// The diff which is awaiting approval.
    ///
    /// Specifically useful for: `AwaitingApproval`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_diff: Option<serde_json::Value>,
    // Backward compatibility: in older versions, the approval diff was the runtime status details
    // value itself. To distinguish between the old and new version, clients can check if the
    // `program_diff` field (one of the fields within the `approval_diff`) is present if they
    // expect there to be a diff (i.e., when the runtime status is `AwaitingApproval`). As such,
    // `program_diff` is a reserved field name that cannot be added here in the future.
}

impl RuntimeStatusDetails {
    pub fn new_only_reason(reason: &str) -> Self {
        Self {
            reason: Some(reason.to_string()),
            ..Self::default()
        }
    }

    /// Serializes the runtime status details to JSON. If the serialization errors, an error JSON
    /// is returned instead. This makes sure this method does not panic unexpectedly and that the
    /// error bubbles up. The details are only supplementary information, and as such are not
    /// critical to operation.
    pub fn serialize_guaranteed(self) -> serde_json::Value {
        serde_json::to_value(self).unwrap_or_else(|e| {
            json!({
                "reason": format!("unable to serialize runtime status details due to: {e}")
            })
        })
    }
}

/// Statistics across all connectors.
#[derive(Serialize, Deserialize, ToSchema, Eq, PartialEq, Debug, Clone, Default)]
pub struct ConnectorStats {
    /// Total number of errors across all connectors.
    ///
    /// - `num_transport_errors` from all input connectors
    /// - `num_parse_errors` from all input connectors
    /// - `num_encode_errors` from all output connectors
    /// - `num_transport_errors` from all output connectors
    pub num_errors: u64,

    /// Names of the input and output connectors that have a fatal error, in
    /// sorted order.  A connector with a fatal error has stopped, but the
    /// pipeline continues to run.
    ///
    /// Each name is the connector's `endpoint_name`, as in `/stats`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed: Vec<String>,

    /// Names of the input and output connectors that report `Unhealthy`
    /// health and have no fatal error, in sorted order.  Such a connector
    /// cannot send or receive data now, but it retries.
    ///
    /// Each name is the connector's `endpoint_name`, as in `/stats`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unhealthy: Vec<String>,
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use super::ConnectorStats;
    use serde_json::json;

    /// Status from a pipeline that does not report failed or unhealthy
    /// connectors reads as empty lists, and empty lists are not written.
    #[test]
    fn connector_stats_without_failed_or_unhealthy() {
        let stats: ConnectorStats = serde_json::from_value(json!({"num_errors": 5})).unwrap();
        assert_eq!(
            stats,
            ConnectorStats {
                num_errors: 5,
                ..ConnectorStats::default()
            }
        );
        assert_eq!(
            serde_json::to_value(&stats).unwrap(),
            json!({"num_errors": 5})
        );
    }

    #[test]
    fn connector_stats_with_failed_and_unhealthy() {
        let stats = ConnectorStats {
            num_errors: 5,
            failed: vec!["t.a".to_string()],
            unhealthy: vec!["v.b".to_string()],
        };
        let value = serde_json::to_value(&stats).unwrap();
        assert_eq!(
            value,
            json!({"num_errors": 5, "failed": ["t.a"], "unhealthy": ["v.b"]})
        );
        assert_eq!(
            serde_json::from_value::<ConnectorStats>(value).unwrap(),
            stats
        );
    }
}
