use crate::config::CommonConfig;
use crate::db::error::DBError;
use crate::db::storage::{ExtendedPipelineDescrRunner, Storage};
use crate::db::storage_postgres::StoragePostgres;
use crate::db::types::deployment::{deployment_config_view, merge_deployment_config};
use crate::db::types::pipeline::{
    ExtendedPipelineDescr, ExtendedPipelineDescrMonitoring, PipelineId,
    runtime_desired_status_to_string, runtime_status_to_string,
};
use crate::db::types::program::{
    ProgramStatus, RuntimeSelector, generate_pipeline_config, has_rust_udfs,
};
use crate::db::types::resources_status::{ResourcesDesiredStatus, ResourcesStatus};
use crate::db::types::storage::StorageStatus;
use crate::db::types::tenant::TenantId;
use crate::db::types::utils::{
    validate_deployment_config, validate_program_config, validate_program_info,
    validate_runtime_config,
};
use crate::error::source_error;
use crate::is_supported_runtime;
use crate::runner::error::RunnerError;
use crate::runner::interaction::format_timeout_error_message;
use crate::runner::pipeline_executor::{PipelineExecutor, ProvisionStatus};
use crate::runner::pipeline_logs::{
    FollowRequest, LogMessage, LogsSender, start_thread_pipeline_logs,
};
use chrono::{DateTime, Utc};
use feldera_types::config::LegacySpelling;
use feldera_types::config::{DynamicConfig, DynamicResources, PipelineConfig};
use feldera_types::error::DetailedError;
use feldera_types::error::{ErrorResponse, debug_detail};
use feldera_types::runtime_status::{
    ExtendedRuntimeStatus, RuntimeDesiredStatus, RuntimeStatus, RuntimeStatusDetails,
    StorageStatusDetails,
};
use reqwest::{Method, StatusCode};
use semver::Version;
use serde_json::json;
use std::sync::Arc;
use thiserror::Error as ThisError;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Duration;
use tokio::time::Instant;
use tokio::{sync::Notify, time::timeout};
use tracing::{Level, debug, error, info, warn};
use uuid::Uuid;

/// Every cycle, the automaton decides one of these actions to undertake.
#[derive(Debug, PartialEq)]
enum Action {
    /// No action needs to be taken and the automata remains in the same status.
    /// No additional detail fields are updated.
    Remain,
    TransitionToProvisioning {
        deployment_id: Uuid,
        deployment_config: serde_json::Value,
    },
    RemainProvisioningUpdateDetails {
        deployment_resources_status_details: serde_json::Value,
    },
    TransitionToProvisioned {
        deployment_location: String,
        deployment_resources_status_details: serde_json::Value,
        extended_runtime_status: ExtendedRuntimeStatus,
    },
    RemainProvisionedUpdateDetails {
        deployment_resources_status_details: serde_json::Value,
        extended_runtime_status: ExtendedRuntimeStatus,
        storage_status_details: Option<serde_json::Value>,
    },
    TransitionToStopping {
        error: Option<ErrorResponse>,
        storage_status_details: Option<serde_json::Value>,
    },
    RemainStoppingUpdateDetails {
        deployment_resources_status_details: serde_json::Value,
    },
    TransitionToStopped,
    RemainStoppedUpdateError {
        error: ErrorResponse,
    },
    StorageTransitionToCleared,
}

#[derive(ThisError, Debug)]
enum InternalRequestError {
    /// Unable to get a response because the timeout occurred before a response was returned.
    #[error("{}", format_timeout_error_message(*timeout, error))]
    Timeout { timeout: Duration, error: String },
    /// Unable to get a response for a different reason than timeout (e.g., connection refused).
    #[error("{error}")]
    Unreachable { error: String },
    /// The response body could not be parsed (e.g., incorrect format).
    #[error("{error}")]
    InvalidResponseBody { error: String },
}

impl<T: PipelineExecutor> Drop for PipelineAutomaton<T> {
    fn drop(&mut self) {
        if let Some((terminate_sender, join_handle)) =
            self.logs_thread_terminate_sender_and_join_handle.take()
        {
            let _ = terminate_sender.send(());
            join_handle.abort();
        }
    }
}

/// The runtime the program configuration selects. A configuration that fails to
/// parse selects the platform's runtime.
fn program_runtime_selector(program_config: &serde_json::Value) -> RuntimeSelector {
    validate_program_config(program_config, false)
        .map(|config| config.runtime_version())
        .unwrap_or_default()
}

/// Whether the program configuration selects the Gen-2 engine, which runs the
/// pipeline directly and so compiles no pipeline binary (only program info is
/// delivered). A configuration that fails to parse is treated as not Gen-2.
fn program_config_is_gen2(program_config: &serde_json::Value) -> bool {
    program_runtime_selector(program_config).is_gen2()
}

/// Whether more than `duration` has passed between `since` and `now`. A
/// duration longer than `i64::MAX` milliseconds never passes; cast to `i64` it
/// would go negative and pass at once.
fn elapsed_exceeds(since: DateTime<Utc>, now: DateTime<Utc>, duration: Duration) -> bool {
    let elapsed = now
        .timestamp_millis()
        .saturating_sub(since.timestamp_millis());
    i64::try_from(duration.as_millis()).is_ok_and(|duration| elapsed > duration)
}

/// The release that renamed the duration settings. A binary compiled by an
/// earlier platform reads only the older spelling.
const DURATION_RENAME_VERSION: Version = Version::new(0, 366, 0);

/// The release that renamed the size settings, likewise.
const SIZE_RENAME_VERSION: Version = Version::new(0, 367, 0);

/// Whether a pipeline compiled by `platform_version` predates the `rename`
/// release, in which case the executor hands it the settings that release
/// renamed in their older spelling. A pipeline keeps the binary it was compiled
/// with until its runtime is updated, so after an upgrade it may still run an
/// older one. A version that does not parse is taken to predate the rename:
/// every Feldera release so far reads the older spelling, so writing it is
/// safe either way.
fn platform_version_predates(platform_version: &str, rename: Version) -> bool {
    !Version::parse(platform_version).is_ok_and(|version| version >= rename)
}

/// Whether the program configuration pins, with `runtime_version`, a runtime
/// that may predate the `rename` release. The executor hands such a runtime
/// the renamed settings in their older spelling, which every Feldera release
/// so far accepts. A tagged version is compared with the release; a commit
/// hash tells nothing about its age, so it gets the older spelling. The
/// platform's own runtime and the Gen-2 engine read the current spelling. A
/// configuration that fails to parse is treated as not pinning.
fn pinned_runtime_predates(program_config: &serde_json::Value, rename: Version) -> bool {
    validate_program_config(program_config, false)
        .map(|config| match config.runtime_version() {
            RuntimeSelector::Platform(_) | RuntimeSelector::Gen2(_) => false,
            RuntimeSelector::Version(tag) => {
                platform_version_predates(tag.trim_start_matches('v'), rename)
            }
            RuntimeSelector::Sha(_) => true,
        })
        .unwrap_or(false)
}

const USER_DATA_LOG_VERSION: Version = Version::new(0, 402, 0);

fn runtime_marks_user_data(program_config: &serde_json::Value, platform_version: &str) -> bool {
    !platform_version_predates(platform_version, USER_DATA_LOG_VERSION)
        && validate_program_config(program_config, false).is_ok_and(|config| {
            match config.runtime_version {
                None | Some(RuntimeSelector::Platform(_)) => true,
                Some(RuntimeSelector::Version(tag)) => {
                    !platform_version_predates(tag.trim_start_matches('v'), USER_DATA_LOG_VERSION)
                }
                Some(RuntimeSelector::Sha(_) | RuntimeSelector::Gen2(_)) => false,
            }
        })
}

/// Which settings the runtime of a pipeline reads only in their older
/// spelling: those of each rename that the runtime, whether pinned by the
/// program configuration or the one the pipeline was compiled with, predates.
fn legacy_spelling_for(
    program_config: &serde_json::Value,
    platform_version: &str,
) -> LegacySpelling {
    let predates = |rename: Version| {
        pinned_runtime_predates(program_config, rename.clone())
            || platform_version_predates(platform_version, rename)
    };
    LegacySpelling {
        durations: predates(DURATION_RENAME_VERSION),
        sizes: predates(SIZE_RENAME_VERSION),
    }
}

/// Pipeline automaton monitors the runtime state of a single pipeline and continually reconciles
/// actual with desired state. The automaton runs as a separate tokio task.
pub struct PipelineAutomaton<T>
where
    T: PipelineExecutor,
{
    /// Current platform version. The runner is only able to start pipelines that were compiled on
    /// this platform version.
    platform_version: String,

    /// Common configuration.
    common_config: CommonConfig,

    /// Identifier of the pipeline this runner manages.
    pipeline_id: PipelineId,
    /// Optional human-friendly pipeline name.
    pipeline_name: Option<String>,

    /// Identifier of the tenant that owns the pipeline.
    tenant_id: TenantId,

    /// Handle to the pipeline executor.
    pipeline_handle: T,

    /// Database connection.
    db: Arc<StoragePostgres>,

    /// Notifier which notifies when the table row in the pipeline table corresponding to this
    /// pipeline was added, updated or deleted.
    notifier: Arc<Notify>,

    /// HTTP client which is reused.
    client: reqwest::Client,

    /// Deployment whose log setting the automaton sent to the log thread.
    log_deployment_id: Option<Uuid>,

    /// Set when the pipeline executor `provision()` is called in the `Provisioning` stage.
    /// Content is the provisioning timeout.
    provision_called: Option<Duration>,

    /// Default maximum time to wait for the pipeline resources to be provisioned.
    /// This can differ significantly between the type of runner.
    default_provisioning_timeout: Duration,

    /// Start of the grace period of provisioned during which the pipeline does not become
    /// `Unavailable` because the pipeline cannot be reached.
    provisioned_grace_period_start: Option<Instant>,

    /// Counter for how many database errors were encountered in succession.
    database_error_counter: u64,

    /// Sender to the pipeline logs.
    logs_sender: LogsSender,

    /// Terminate sender and join handle for the logs thread.
    logs_thread_terminate_sender_and_join_handle: Option<(oneshot::Sender<()>, JoinHandle<()>)>,

    /// Last time the resources/runtime details were updated.
    prev_details_update: Option<Instant>,

    /// Last time a failed `PATCH /dynamic_config` was logged.
    prev_dynamic_config_warning: Option<Instant>,

    /// Previously observed resources status details.
    prev_resources_status_details: Option<serde_json::Value>,

    /// Previously observed runtime status details.
    prev_runtime_status_details: Option<serde_json::Value>,

    /// Previously observed storage status details.
    prev_storage_status_details: Option<StorageStatusDetails>,

    /// A cycle that takes at least this long is logged. Tests set it.
    slow_cycle_threshold: Duration,
}

impl<T: PipelineExecutor> PipelineAutomaton<T> {
    /// Polling period while `Stopped`. The database notification that occurs when the user changes
    /// the desired status or storage status will likely preempt this.
    const POLL_PERIOD_STOPPED: Duration = Duration::from_millis(2_500);

    /// Polling period while `Provisioning`. It will not be preempted by a database notification
    /// usually unless the user decides to prematurely stop the pipeline.
    const POLL_PERIOD_PROVISIONING: Duration = Duration::from_millis(1_000);

    /// Polling period while `Provisioned`. During normal operation, changes will likely be caused
    /// by the user changing the desired status, and as such database notification will occur. If
    /// something goes wrong with the pipeline (e.g., it can't be reached anymore, or worse, it
    /// encounters a runtime or resource error), this poll period will impact the delay until this
    /// is discovered.
    const POLL_PERIOD_PROVISIONED: Duration = Duration::from_millis(2_500);

    /// Polling period while `Stopping`. The stop operation is done synchronously, as such this
    /// period is for how long to wait to retry if it failed.
    const POLL_PERIOD_STOPPING: Duration = Duration::from_millis(1_000);

    /// Timeout for an HTTP request to the pipeline `/status` endpoint.
    const PIPELINE_STATUS_HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

    /// Timeout for an HTTP request to the pipeline `/dynamic_config` endpoint. It is
    /// short because the request runs inside the poll of the pipeline status.
    const PIPELINE_DYNAMIC_CONFIG_HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

    /// When the pipeline becomes `Provisioned`, it will provide the first runtime status in
    /// advance (`Initializing`). It will take some time before the pipeline HTTP server actually
    /// becomes responsive and is able to provide its own runtime status. This is the grace period
    /// during which even if the status check comes back `Unavailable`, the runtime status remains
    /// `Initializing`. If it comes back one time something different, the grace period ends.
    const PROVISIONED_GRACE_PERIOD: Duration = Duration::from_secs(20);

    /// The details can potentially change very frequently (especially if some counters or
    /// a timestamp is part of it). This is the minimum bound for them getting updated in the
    /// database, unless the status itself changed.
    const DETAILS_UPDATE_MIN_INTERVAL: Duration = Duration::from_secs(10);

    /// If nothing changes, this will create the same event.
    const DETAILS_UPDATE_MAX_INTERVAL: Duration = Duration::from_secs(600);

    /// Minimum time between two logged failures of `PATCH /dynamic_config`, which is retried on
    /// every poll.
    const DYNAMIC_CONFIG_WARNING_INTERVAL: Duration = Duration::from_secs(60);

    /// A cycle slower than this is logged, because the automaton cannot act on
    /// a new desired status, such as a stop, until the cycle finishes. It is
    /// above [Self::PIPELINE_STATUS_HTTP_REQUEST_TIMEOUT], which an unreachable
    /// pipeline uses up in every cycle.
    const SLOW_CYCLE_THRESHOLD: Duration = Duration::from_secs(10);

    /// Creates a new automaton for a given pipeline.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        common_config: CommonConfig,
        pipeline_id: PipelineId,
        pipeline_name: Option<String>,
        tenant_id: TenantId,
        db: Arc<StoragePostgres>,
        notifier: Arc<Notify>,
        client: reqwest::Client,
        pipeline_handle: T,
        default_provisioning_timeout: Duration,
        follow_request_receiver: mpsc::Receiver<FollowRequest>,
        logs_sender: LogsSender,
        logs_receiver: mpsc::Receiver<LogMessage>,
    ) -> Self {
        let pipeline_name_for_logs = pipeline_name.clone();
        // Start the thread which composes the pipeline logs and serves them
        let logs_thread_terminate_sender_and_join_handle = start_thread_pipeline_logs(
            pipeline_id.to_string(),
            pipeline_name_for_logs.unwrap_or_else(|| "N/A".to_string()),
            follow_request_receiver,
            logs_receiver,
        );

        Self {
            platform_version: common_config.platform_version.clone(),
            common_config,
            pipeline_id,
            pipeline_name,
            tenant_id,
            pipeline_handle,
            db,
            notifier,
            client,
            log_deployment_id: None,
            provision_called: None,
            default_provisioning_timeout,
            provisioned_grace_period_start: None,
            logs_sender,
            logs_thread_terminate_sender_and_join_handle: Some(
                logs_thread_terminate_sender_and_join_handle,
            ),
            database_error_counter: 0,
            prev_details_update: None,
            prev_dynamic_config_warning: None,
            prev_resources_status_details: None,
            prev_runtime_status_details: None,
            prev_storage_status_details: None,
            slow_cycle_threshold: Self::SLOW_CYCLE_THRESHOLD,
        }
    }

    /// Runs until the pipeline is deleted or an unexpected error occurs.
    pub async fn run(mut self) {
        let pipeline_id = self.pipeline_id;
        let pipeline_name = self.pipeline_name.as_deref().unwrap_or("N/A");
        debug!(
            pipeline = pipeline_name,
            pipeline_id = %pipeline_id,
            "Automaton started"
        );
        let mut poll_timeout = Duration::from_secs(0);
        loop {
            // Wait until the timeout expires, or we get notified that the
            // pipeline has been updated
            let _ = timeout(poll_timeout, self.notifier.notified()).await;
            let cycle_start = Instant::now();
            match self.do_run().await {
                Ok(new_poll_timeout) => {
                    poll_timeout = new_poll_timeout;
                    self.database_error_counter = 0; // Cycle succeeded
                }
                Err(e) => {
                    // Only database errors can bubble up here. The database itself
                    // is used to update the pipeline status and communication failures
                    // to the user, as such it does not have a way to communicate the
                    // database errors here. There are two categories of database errors:
                    // not being able to reach the database (e.g., due to temporary outage),
                    // or a database operation is expected to succeed but is not.
                    //
                    // As we cannot communicate the errors, instead we log the error and
                    // backoff before trying again. In the case of a temporary outage,
                    // it should again be reachable eventually. In the case of a failing
                    // database operation, it might be that the user can change the operation
                    // by setting a different desired state (e.g., shutting it down).
                    // In the latter case, it needs to still be investigated why a database
                    // operation did not work, and the relevant operation fixed.
                    match &e {
                        // Pipeline deletions should not lead to errors in the logs.
                        DBError::UnknownPipeline { pipeline_id } => {
                            info!(
                                pipeline = self.pipeline_name.as_deref().unwrap_or("N/A"),
                                pipeline_id = %pipeline_id,
                                "Automaton ended"
                            );

                            // By leaving the run loop, the automaton will consume itself.
                            // As such, the pipeline_handle it owns will be dropped,
                            // which in turn will terminate itself as a consequence.
                            return;
                        }
                        e => {
                            let backoff_timeout = match self.database_error_counter {
                                0 => Duration::from_secs(5),
                                1..=5 => Duration::from_secs(10),
                                6..=10 => Duration::from_secs(30),
                                11..=15 => Duration::from_secs(60),
                                16..=20 => Duration::from_secs(120),
                                21..=25 => Duration::from_secs(300),
                                26..=30 => Duration::from_secs(600),
                                _ => Duration::from_secs(1200),
                            };
                            self.database_error_counter += 1;
                            error!(
                                pipeline_id = %pipeline_id,
                                pipeline = self.pipeline_name.as_deref().unwrap_or("N/A"),
                                "Automaton encountered a database error after {:.1}s, retrying in {} seconds (retry no. {})... Error was: {}",
                                cycle_start.elapsed().as_secs_f64(),
                                backoff_timeout.as_secs(),
                                self.database_error_counter,
                                e.log_message()
                            );
                            poll_timeout = backoff_timeout;
                        }
                    };
                }
            }
        }
    }

    /// Executes one run cycle.
    async fn do_run(&mut self) -> Result<Duration, DBError> {
        // Depending on the upcoming transition, it either retrieves the smaller monitoring
        // descriptor, or the larger complete descriptor. It needs the complete descriptor when it
        // needs to construct the `deployment_config` (when transitioning to Provisioning) or
        // to access it (when calling `provision()` during the Provisioning phase).
        //
        // - Stopped but wanting to be provisioned and is compiled at correct platform version:
        //   * status = Stopped
        //   * AND desired_status = Provisioned
        //   * AND program_status = Success AND is_supported_runtime(self.platform_version, platform_version)
        //
        // - Provisioning but wanting to be provisioned:
        //   * status = Provisioning
        //   * AND desired_status = Provisioned
        //   * AND `provision()` is not yet called
        //
        // The complete descriptor can be converted into the monitoring one, which is done to avoid
        // checking which one was returned in the general flow.
        let cycle_start = Instant::now();
        let pipeline_monitoring_or_complete = &self
            .db
            .get_pipeline_by_id_for_runner(
                self.tenant_id,
                self.pipeline_id,
                &self.platform_version,
                self.provision_called.is_some(),
            )
            .await?;
        let pipeline = &pipeline_monitoring_or_complete.only_monitoring();
        let read_time = cycle_start.elapsed();

        // Set the log filter before the executor starts or reconnects to a deployment.
        if self.log_deployment_id != pipeline.deployment_id {
            let marks = pipeline.deployment_id.is_some()
                && runtime_marks_user_data(&pipeline.program_config, &pipeline.platform_version);
            self.logs_sender
                .send(LogMessage::RuntimeMarksUserData(marks))
                .await;
            self.log_deployment_id = pipeline.deployment_id;
        }

        // Determine transition
        let transition: Action = match (
            pipeline.storage_status,
            pipeline.deployment_resources_status,
            pipeline.deployment_resources_desired_status,
        ) {
            // Stopped
            (
                StorageStatus::Cleared | StorageStatus::InUse,
                ResourcesStatus::Stopped,
                ResourcesDesiredStatus::Stopped,
            ) => Action::Remain,
            (
                StorageStatus::Clearing,
                ResourcesStatus::Stopped,
                ResourcesDesiredStatus::Stopped,
            ) => self.transit_storage_clearing_to_cleared(pipeline).await,
            (
                StorageStatus::Cleared | StorageStatus::InUse,
                ResourcesStatus::Stopped,
                ResourcesDesiredStatus::Provisioned,
            ) => {
                self.transit_stopped_towards_provisioned(pipeline_monitoring_or_complete)
                    .await?
            }

            // Provisioning
            (
                StorageStatus::InUse,
                ResourcesStatus::Provisioning,
                ResourcesDesiredStatus::Provisioned,
            ) => {
                self.transit_provisioning_towards_provisioned(pipeline_monitoring_or_complete)
                    .await
            }

            // Provisioned
            (
                StorageStatus::InUse,
                ResourcesStatus::Provisioned,
                ResourcesDesiredStatus::Provisioned,
            ) => {
                self.observe_provisioned_pipeline_and_enforce_runtime_status(pipeline)
                    .await
            }

            // Stopping: as a fail-safe, all storage and desired pipeline statuses are viable
            (_, ResourcesStatus::Stopping, _) => {
                self.transit_stopping_towards_stopped(pipeline).await
            }

            // Any statuses except Stopping will transition to Stopping when going towards Stopped
            (
                StorageStatus::InUse,
                ResourcesStatus::Provisioning | ResourcesStatus::Provisioned,
                ResourcesDesiredStatus::Stopped,
            ) => Action::TransitionToStopping {
                error: None,
                storage_status_details: None,
            },

            // All other combinations are explicitly listed here, and should not occur.
            // As a fail-safe, they transition towards `Stopped`.
            (
                StorageStatus::Clearing,
                ResourcesStatus::Stopped,
                ResourcesDesiredStatus::Provisioned,
            ) => Action::RemainStoppedUpdateError {
                error: ErrorResponse::from(&RunnerError::AutomatonImpossibleDesiredStatus {
                    current_status: pipeline.deployment_resources_status,
                    desired_status: pipeline.deployment_resources_desired_status,
                }),
            },
            (
                StorageStatus::Cleared | StorageStatus::Clearing,
                ResourcesStatus::Provisioning,
                _,
            )
            | (StorageStatus::Cleared | StorageStatus::Clearing, ResourcesStatus::Provisioned, _) => {
                Action::TransitionToStopping {
                    error: Some(ErrorResponse::from(
                        &RunnerError::AutomatonImpossibleDesiredStatus {
                            current_status: pipeline.deployment_resources_status,
                            desired_status: pipeline.deployment_resources_desired_status,
                        },
                    )),
                    storage_status_details: None,
                }
            }
        };
        let decide_time = cycle_start.elapsed() - read_time;

        // Store the transition in the database
        let version_guard = pipeline.version;
        let (new_resources_status, new_runtime_status, new_runtime_desired_status) =
            match &transition {
                Action::Remain => (
                    pipeline.deployment_resources_status,
                    pipeline.deployment_runtime_status,
                    pipeline.deployment_runtime_desired_status,
                ),
                Action::TransitionToProvisioning {
                    deployment_id,
                    deployment_config,
                } => {
                    match self
                        .db
                        .transit_deployment_resources_status_to_provisioning(
                            self.tenant_id,
                            pipeline.id,
                            version_guard,
                            *deployment_id,
                            deployment_config.clone(),
                        )
                        .await
                    {
                        Ok(_) => (ResourcesStatus::Provisioning, None, None),
                        Err(e) => match e {
                            DBError::OutdatedPipelineVersion {
                                outdated_version,
                                latest_version,
                            } => {
                                // This can happen in the following concurrency scenario:
                                // (1) Automaton is (current: Stopped, desired: Stopped)
                                // (2) User issues /start on pipeline (v1)
                                // (3) Automaton picks up (current: Stopped, desired: Provisioned) and
                                //     generates the deployment_config for v1, but has not yet stored
                                //     it in the database
                                // (4) User issues /stop on pipeline, makes an edit to for example
                                //     the runtime_config (making it v2), and issues /start on the
                                //     pipeline again
                                // (5) Only now the automaton gets to store the transition in the
                                //     database, which would have the deployment_config of v1 whereas
                                //     the current on which /start was called is v2
                                //
                                // The solution is to retry again the next cycle, in which a new
                                // deployment_config will be generated which corresponds to v2.
                                //
                                // For all other transitions, the version guard should always match,
                                // and as such will cause a database error to bubble up if it does not.
                                info!(
                                    pipeline_id = %self.pipeline_id,
                                    pipeline = self.pipeline_name.as_deref().unwrap_or("N/A"),
                                    "Pipeline automaton: version initially intended to be started ({}) is outdated by latest ({})",
                                    outdated_version,
                                    latest_version
                                );
                                if pipeline.deployment_resources_status != ResourcesStatus::Stopped
                                {
                                    error!(
                                        pipeline_id = %self.pipeline_id,
                                        pipeline = self.pipeline_name.as_deref().unwrap_or("N/A"),
                                        "Outdated pipeline version occurred when transitioning from {} to Provisioning (not Stopped)",
                                        pipeline.deployment_resources_status
                                    );
                                }
                                (ResourcesStatus::Stopped, None, None)
                            }
                            DBError::UnnecessaryResourcesStatusTransition { .. } => {
                                info!(
                                    pipeline_id = %pipeline.id,
                                    pipeline = %pipeline.name,
                                    "Unnecessary to transition from Stopped to Provisioning as desired is already Stopped"
                                );
                                (ResourcesStatus::Stopped, None, None)
                            }
                            e => {
                                return Err(e);
                            }
                        },
                    }
                }
                Action::RemainProvisioningUpdateDetails {
                    deployment_resources_status_details,
                } => {
                    self.db
                        .remain_deployment_resources_status_provisioning(
                            self.tenant_id,
                            pipeline.id,
                            version_guard,
                            deployment_resources_status_details.clone(),
                        )
                        .await?;
                    (
                        pipeline.deployment_resources_status,
                        pipeline.deployment_runtime_status,
                        pipeline.deployment_runtime_desired_status,
                    )
                }
                Action::TransitionToProvisioned {
                    deployment_location,
                    deployment_resources_status_details,
                    extended_runtime_status,
                } => {
                    self.db
                        .transit_deployment_resources_status_to_provisioned(
                            self.tenant_id,
                            pipeline.id,
                            version_guard,
                            deployment_location,
                            deployment_resources_status_details.clone(),
                            extended_runtime_status.runtime_status,
                            extended_runtime_status.runtime_status_details.clone(),
                            extended_runtime_status.runtime_desired_status,
                        )
                        .await?;
                    // Start the grace period if it is the initial transition to `Provisioned`
                    self.provisioned_grace_period_start = Some(Instant::now());
                    (
                        ResourcesStatus::Provisioned,
                        Some(extended_runtime_status.runtime_status),
                        Some(extended_runtime_status.runtime_desired_status),
                    )
                }
                Action::RemainProvisionedUpdateDetails {
                    deployment_resources_status_details,
                    extended_runtime_status,
                    storage_status_details,
                } => {
                    self.db
                        .remain_deployment_resources_status_provisioned(
                            self.tenant_id,
                            pipeline.id,
                            version_guard,
                            deployment_resources_status_details.clone(),
                            extended_runtime_status.runtime_status,
                            extended_runtime_status.runtime_status_details.clone(),
                            extended_runtime_status.runtime_desired_status,
                            storage_status_details.clone(),
                        )
                        .await?;
                    // Any update to the runtime status means we can end the grace period
                    if pipeline.deployment_runtime_status
                        != Some(extended_runtime_status.runtime_status)
                    {
                        self.provisioned_grace_period_start = None;
                    }
                    (
                        ResourcesStatus::Provisioned,
                        Some(extended_runtime_status.runtime_status),
                        Some(extended_runtime_status.runtime_desired_status),
                    )
                }
                Action::TransitionToStopping {
                    error,
                    storage_status_details,
                } => {
                    if let Err(e) = self
                        .db
                        .transit_deployment_resources_status_to_stopping(
                            self.tenant_id,
                            pipeline.id,
                            version_guard,
                            error.clone(),
                            storage_status_details.clone(),
                        )
                        .await
                    {
                        if matches!(e, DBError::UnnecessaryResourcesStatusTransition { .. }) {
                            info!(
                                pipeline_id = %pipeline.id,
                                pipeline = %pipeline.name,
                                "Unnecessary to transition from Stopped to Stopping as desired is already Stopped"
                            );
                            (ResourcesStatus::Stopped, None, None)
                        } else {
                            return Err(e);
                        }
                    } else {
                        (ResourcesStatus::Stopping, None, None)
                    }
                }
                Action::RemainStoppingUpdateDetails {
                    deployment_resources_status_details,
                } => {
                    self.db
                        .remain_deployment_resources_status_stopping(
                            self.tenant_id,
                            pipeline.id,
                            version_guard,
                            deployment_resources_status_details.clone(),
                        )
                        .await?;
                    (ResourcesStatus::Stopping, None, None)
                }
                Action::TransitionToStopped => {
                    self.db
                        .transit_deployment_resources_status_to_stopped(
                            self.tenant_id,
                            pipeline.id,
                            version_guard,
                        )
                        .await?;
                    (ResourcesStatus::Stopped, None, None)
                }
                Action::RemainStoppedUpdateError { error } => {
                    self.db
                        .remain_deployment_resources_status_stopped(
                            self.tenant_id,
                            pipeline.id,
                            version_guard,
                            error.clone(),
                        )
                        .await?;
                    (ResourcesStatus::Stopped, None, None)
                }
                Action::StorageTransitionToCleared => {
                    self.db
                        .transit_storage_status_to_cleared(self.tenant_id, pipeline.id)
                        .await?;
                    (
                        pipeline.deployment_resources_status,
                        pipeline.deployment_runtime_status,
                        pipeline.deployment_runtime_desired_status,
                    )
                }
            };

        // Log the transition that occurred
        if transition != Action::Remain {
            if transition == Action::StorageTransitionToCleared {
                let message = format!(
                    "Storage transition: {} -> {}",
                    pipeline.storage_status,
                    StorageStatus::Cleared
                );
                info!(
                    pipeline_id = %pipeline.id,
                    pipeline = %pipeline.name,
                    "{message}"
                );
                self.logs_sender
                    .send(LogMessage::new_from_control_plane(
                        module_path!(),
                        "runner",
                        pipeline.name.clone(),
                        pipeline.id.to_string(),
                        Level::INFO,
                        &message,
                    ))
                    .await;
            } else {
                if pipeline.deployment_resources_status != new_resources_status {
                    let message = format!(
                        "Resources transition: {} -> {} (desired: {})",
                        pipeline.deployment_resources_status,
                        new_resources_status,
                        pipeline.deployment_resources_desired_status,
                    );
                    info!(
                        pipeline_id = %pipeline.id,
                        pipeline = %pipeline.name,
                        "{message}"
                    );
                    self.logs_sender
                        .send(LogMessage::new_from_control_plane(
                            module_path!(),
                            "runner",
                            pipeline.name.clone(),
                            pipeline.id.to_string(),
                            Level::INFO,
                            &message,
                        ))
                        .await;
                };
                if pipeline.deployment_runtime_status != new_runtime_status
                    || pipeline.deployment_runtime_desired_status != new_runtime_desired_status
                {
                    let message = format!(
                        "Runtime transition: {} -> {} (desired: {})",
                        pipeline
                            .deployment_runtime_status
                            .map(runtime_status_to_string)
                            .unwrap_or("(none)".to_string()),
                        new_runtime_status
                            .map(runtime_status_to_string)
                            .unwrap_or("(none)".to_string()),
                        new_runtime_desired_status
                            .map(runtime_desired_status_to_string)
                            .unwrap_or("(none)".to_string())
                    );
                    info!(
                        pipeline_id = %pipeline.id,
                        pipeline = %pipeline.name,
                        "{message}"
                    );
                    self.logs_sender
                        .send(LogMessage::new_from_control_plane(
                            module_path!(),
                            "runner",
                            pipeline.name.clone(),
                            pipeline.id.to_string(),
                            Level::INFO,
                            &message,
                        ))
                        .await;
                }
            }
        }

        let cycle_time = cycle_start.elapsed();
        if cycle_time >= self.slow_cycle_threshold {
            let parts = format!(
                "database read {:.1}s, pipeline operations {:.1}s, database write {:.1}s",
                read_time.as_secs_f64(),
                decide_time.as_secs_f64(),
                (cycle_time - read_time - decide_time).as_secs_f64(),
            );
            warn!(
                pipeline_id = %pipeline.id,
                pipeline = %pipeline.name,
                "Runner cycle was slow: {:.1}s in total ({parts}) with resources status {} (desired: {}) and storage status {}",
                cycle_time.as_secs_f64(),
                pipeline.deployment_resources_status,
                pipeline.deployment_resources_desired_status,
                pipeline.storage_status,
            );
            self.logs_sender
                .send(LogMessage::new_from_control_plane(
                    module_path!(),
                    "runner",
                    pipeline.name.clone(),
                    pipeline.id.to_string(),
                    Level::WARN,
                    &format!(
                        "The control plane took {:.1}s to update the pipeline status, so a status change such as a stop can be delayed ({parts})",
                        cycle_time.as_secs_f64(),
                    ),
                ))
                .await;
        }

        // Determine the poll timeout based on the pipeline status it has stayed or become.
        // This timeout can be preempted by a database notification.
        let poll_timeout = match new_resources_status {
            ResourcesStatus::Stopped => Self::POLL_PERIOD_STOPPED,
            ResourcesStatus::Provisioning => Self::POLL_PERIOD_PROVISIONING,
            ResourcesStatus::Provisioned => Self::POLL_PERIOD_PROVISIONED,
            ResourcesStatus::Stopping => Self::POLL_PERIOD_STOPPING,
        };
        Ok(poll_timeout)
    }

    /// Sends HTTP request from the automaton to the pipeline and parses response as a JSON object.
    /// The automaton uses a `reqwest::Client` rather than an `awc::Client` because the latter does
    /// not support being sent across async worker threads.
    async fn http_request_pipeline_json(
        &self,
        method: Method,
        location: &str,
        endpoint: &str,
        timeout: Duration,
    ) -> Result<(StatusCode, serde_json::Value), InternalRequestError> {
        let url = self.common_config.pipeline_url(location, endpoint, "");
        let response = self
            .client
            .request(method, &url)
            .timeout(timeout)
            .send()
            .await
            .map_err(|e| {
                if e.is_timeout() {
                    InternalRequestError::Timeout {
                        timeout,
                        error: e.to_string(),
                    }
                } else {
                    InternalRequestError::Unreachable {
                        error: format!("{e}; source: {}", source_error(&e)),
                    }
                }
            })?;
        let status_code = response.status();
        match response.json::<serde_json::Value>().await {
            Ok(value) => Ok((status_code, value)),
            Err(e) => Err(InternalRequestError::InvalidResponseBody {
                error: format!("unable to deserialize response as JSON due to: {e}"),
            }),
        }
    }

    /// Makes the pipeline's `memory_max` match the deployment config: when the
    /// `memory_max` in the pipeline status differs, sends the deployment's with
    /// `PATCH /dynamic_config`. This also covers a restarted pipeline process.
    /// A failed request is tried again on the next poll. Multihost pipelines
    /// cannot be resized.
    async fn reconcile_dynamic_config(
        &mut self,
        deployment_config: &serde_json::Value,
        location: &str,
        status_details: &serde_json::Value,
    ) {
        if !deployment_config["multihost"].is_null() {
            return;
        }
        let Ok(desired) =
            serde_json::from_value::<DynamicConfig>(deployment_config_view(deployment_config))
        else {
            return;
        };
        // Without `memory_max` there is nothing to apply. A resize always sets it.
        let Some(desired) = desired.resources.memory_max else {
            return;
        };
        // A pipeline reports `memory_max` only once it runs.
        let Some(applied) = serde_json::from_value::<RuntimeStatusDetails>(status_details.clone())
            .ok()
            .and_then(|details| details.memory_max)
        else {
            return;
        };
        if applied == desired {
            return;
        }
        let url = self
            .common_config
            .pipeline_url(location, "dynamic_config", "");
        let update = DynamicConfig {
            resources: DynamicResources {
                memory_max: Some(desired),
                ..Default::default()
            },
        };
        let failure = match self
            .client
            .patch(&url)
            .json(&update)
            .timeout(Self::PIPELINE_DYNAMIC_CONFIG_HTTP_REQUEST_TIMEOUT)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => return,
            Ok(response) => format!("returned {}", response.status()),
            Err(e) => format!("failed: {e}"),
        };
        if self
            .prev_dynamic_config_warning
            .is_none_or(|t| t.elapsed() >= Self::DYNAMIC_CONFIG_WARNING_INTERVAL)
        {
            self.prev_dynamic_config_warning = Some(Instant::now());
            warn!(
                pipeline_id = %self.pipeline_id,
                pipeline = self.pipeline_name.as_deref().unwrap_or("N/A"),
                "Pipeline PATCH /dynamic_config {failure}; trying again on the next poll"
            );
        }
    }

    /// Serializes the storage status details as JSON.
    ///
    /// This conversion is not critical for pipeline functioning, as such it only logs an error if it
    /// fails instead of stopping the pipeline outright.
    fn serialize_storage_status_details(
        &self,
        details: &Option<StorageStatusDetails>,
    ) -> Option<serde_json::Value> {
        if let Some(details) = details {
            match serde_json::to_value(details) {
                Ok(storage_status_details) => Some(storage_status_details),
                Err(e) => {
                    error!(
                        "Automaton of pipeline {} is unable to serialize storage status details due to: {e}",
                        self.pipeline_id
                    );
                    None
                }
            }
        } else {
            None
        }
    }

    /// Transits from `Stopped` towards `Provisioned`.
    async fn transit_stopped_towards_provisioned(
        &mut self,
        pipeline_monitoring_or_complete: &ExtendedPipelineDescrRunner,
    ) -> Result<Action, DBError> {
        let pipeline = pipeline_monitoring_or_complete.only_monitoring();

        match pipeline.program_status {
            ProgramStatus::Success
                if !is_supported_runtime(&self.platform_version, &pipeline.platform_version) =>
            {
                info!(
                    "Runner cannot start pipeline {} because its runtime version ({}) is incompatible with current ({})",
                    pipeline.id, pipeline.platform_version, self.platform_version
                );

                Ok(Action::RemainStoppedUpdateError {
                    error: ErrorResponse::from_error_nolog(
                        &RunnerError::AutomatonCannotProvisionUnsupportedPlatformVersion {
                            runner_platform_version: self.platform_version.clone(),
                            pipeline_platform_version: pipeline.platform_version.clone(),
                        },
                    ),
                })
            }
            ProgramStatus::Success => {
                let ExtendedPipelineDescrRunner::Complete(pipeline) =
                    pipeline_monitoring_or_complete
                else {
                    panic!(
                        "For the transit of Stopped towards Running/Paused \
                    (program successfully compiled at a compatible platform version), \
                    the complete pipeline descriptor should have been retrieved"
                    );
                };

                // Before moving to provisioning, ensure the compilation artifacts exist in the compiler.
                // If they do not, request recompilation by transitioning the program status to
                // `Pending` such that compiler workers will pick it up and avoid attempting to
                // provision a pipeline with no binary.
                if !self
                    .check_compilation_artifacts_and_request_recompile_if_missing(pipeline)
                    .await?
                {
                    return Ok(Action::Remain);
                };

                let state = self
                    .perform_checks_and_transit_towards_provisioned(pipeline)
                    .await;
                Ok(state)
            }
            ProgramStatus::SqlError | ProgramStatus::RustError | ProgramStatus::SystemError => {
                Ok(Action::RemainStoppedUpdateError {
                    error: ErrorResponse::from_error_nolog(
                        &DBError::StartFailedDueToFailedCompilation {
                            compiler_error: format!(
                                "{:?} occurred (see `program_error` for more information)",
                                pipeline.program_status
                            ),
                        },
                    ),
                })
            }
            _ => Ok(Action::Remain),
        }
    }

    /// Transits from `Stopped` towards `Provisioned` when it has successfully compiled at a
    /// compatible platform version.
    /// It performs all necessary checks and constructs the deployment configuration.
    async fn perform_checks_and_transit_towards_provisioned(
        &mut self,
        pipeline: &ExtendedPipelineDescr,
    ) -> Action {
        assert_eq!(pipeline.program_status, ProgramStatus::Success);
        assert!(is_supported_runtime(
            &self.platform_version,
            &pipeline.platform_version
        ));

        // Required runtime_config
        let runtime_config = match validate_runtime_config(&pipeline.runtime_config, true) {
            Ok(runtime_config) => runtime_config,
            Err(e) => {
                return Action::RemainStoppedUpdateError {
                    error: RunnerError::AutomatonInvalidRuntimeConfig {
                        value: pipeline.runtime_config.clone(),
                        error: e,
                    }
                    .into(),
                };
            }
        };

        // A binary compiled while Rust UDFs were allowed must not start once they are not.
        if !self.common_config.allow_rust_udfs
            && has_rust_udfs(&pipeline.udf_rust, &pipeline.udf_toml)
        {
            return Action::RemainStoppedUpdateError {
                error: RunnerError::AutomatonRustUdfsNotAllowed.into(),
            };
        }

        // The Gen-2 engine does not support multihost pipelines yet; refuse before provisioning
        // rather than attempting a launch that cannot succeed. The multihost start path
        // stays intact for other runtimes.
        if runtime_config.hosts > 1 && program_config_is_gen2(&pipeline.program_config) {
            return Action::RemainStoppedUpdateError {
                error: RunnerError::AutomatonGen2MultihostUnsupported {
                    hosts: runtime_config.hosts,
                }
                .into(),
            };
        }

        // Validate the required program_info which includes input and output connectors
        let _program_info = match &pipeline.program_info {
            None => {
                return Action::RemainStoppedUpdateError {
                    error: RunnerError::AutomatonMissingProgramInfo.into(),
                };
            }
            Some(program_info) => match validate_program_info(program_info) {
                Ok(program_info) => program_info,
                Err(e) => {
                    return Action::RemainStoppedUpdateError {
                        error: RunnerError::AutomatonInvalidProgramInfo {
                            value: program_info.clone(),
                            error: e,
                        }
                        .into(),
                    };
                }
            },
        };

        // Deployment identifier
        let deployment_id = Uuid::now_v7();

        // Deployment configuration
        let mut deployment_config =
            generate_pipeline_config(pipeline.id, &pipeline.name, &runtime_config);
        // A resize lasts until storage is cleared.
        if let Some(previous_deployment_config) = &pipeline.deployment_config
            && pipeline.storage_status != StorageStatus::Cleared
            && let Ok(previous) =
                serde_json::from_value::<PipelineConfig>(previous_deployment_config.clone())
        {
            merge_deployment_config(&mut deployment_config, &previous.global);
        }
        deployment_config.storage_config =
            Some(self.pipeline_handle.generate_storage_config().await);
        let deployment_config_json = match serde_json::to_value(&deployment_config) {
            Ok(deployment_config) => deployment_config,
            Err(error) => {
                return Action::RemainStoppedUpdateError {
                    error: RunnerError::AutomatonFailedToSerializeDeploymentConfig {
                        error: error.to_string(),
                    }
                    .into(),
                };
            }
        };

        // Validate that the backing compute and storage resources, if they were attempted to be
        // provisioned, can be managed
        if let Err(e) = self.pipeline_handle.can_provision(&deployment_config).await {
            return Action::RemainStoppedUpdateError { error: e.into() };
        }

        Action::TransitionToProvisioning {
            deployment_id,
            deployment_config: deployment_config_json,
        }
    }

    /// Check compilation artifacts and request recompilation if missing.
    ///
    /// Returns `Ok(true)` when artifacts exist;
    /// `Ok(false)` to indicate artifacts are missing;
    async fn check_compilation_artifacts_and_request_recompile_if_missing(
        &mut self,
        pipeline: &ExtendedPipelineDescr,
    ) -> Result<bool, DBError> {
        let program_version = pipeline.program_version;

        let engine_is_gen2 = program_config_is_gen2(&pipeline.program_config);

        // The program info integrity checksum names the delivered program info
        // artifact and is checked for both engines.
        let program_info_integrity_checksum = pipeline
            .program_info_integrity_checksum
            .as_deref()
            .unwrap_or("none");

        // A normal pipeline verifies the binary and the program info. A Gen-2
        // pipeline compiles no binary, so it verifies only the program info (named
        // by its own integrity checksum) and passes "none" for the binary.
        let (source_checksum, binary_integrity_checksum): (&str, &str) = if engine_is_gen2 {
            if program_info_integrity_checksum == "none" {
                info!(
                    "Cannot verify artifacts for Gen-2 pipeline {}: program info integrity checksum is missing. This may indicate that the program has not been compiled yet, will retry later.",
                    self.pipeline_id
                );
                return Ok(false);
            }
            (program_info_integrity_checksum, "none")
        } else {
            // Cannot check for binary existence if source/integrity checksum is missing.
            // Return Ok(false) to indicate binary is not present or cannot be verified.
            let Some(source_checksum) = pipeline.program_binary_source_checksum.as_ref() else {
                info!(
                    "Failed to perform binary existence check for pipeline {}: source checksum is missing. This may indicate that the program has not been compiled yet, will retry later.",
                    self.pipeline_id
                );
                return Ok(false);
            };
            let Some(binary_integrity_checksum) =
                pipeline.program_binary_integrity_checksum.as_ref()
            else {
                info!(
                    "Failed to perform binary existence check for pipeline {}: binary integrity checksum is missing. This may indicate that the program has not been compiled yet, will retry later.",
                    self.pipeline_id,
                );
                return Ok(false);
            };
            (source_checksum.as_str(), binary_integrity_checksum.as_str())
        };

        let binary_check_url = self.common_config.compiler_artifacts_url(
            self.pipeline_id,
            program_version,
            source_checksum,
            binary_integrity_checksum,
            program_info_integrity_checksum,
        );

        match self
            .client
            .get(&binary_check_url)
            .timeout(Self::PIPELINE_STATUS_HTTP_REQUEST_TIMEOUT)
            .send()
            .await
        {
            Ok(resp) => {
                match resp.status() {
                    StatusCode::OK => {
                        // Binary exists
                        Ok(true)
                    }
                    StatusCode::NOT_FOUND => {
                        // extract body to find whether binary or program info is missing
                        let resp: serde_json::Value = resp.json().await.unwrap_or_default();
                        let binary_exists = resp
                            .get("binary_exists")
                            .and_then(|v| v.as_bool())
                            .map_or("<unknown>", |v| if v { "true" } else { "false" });

                        let program_info_exists = if program_info_integrity_checksum != "none" {
                            resp.get("program_info_exists")
                                .and_then(|v| v.as_bool())
                                .map_or("<unknown>", |v| if v { "true" } else { "false" })
                        } else {
                            "<not applicable>"
                        };

                        // Binary missing: set program status to Pending so compiler workers will recompile.
                        // NOTE: Missing binaries with older platform versions would be recompiled with the
                        // current platform version.
                        // The runner only marks the program status as Pending; it does NOT modify the
                        // pipeline's recorded platform version.
                        // Compiler workers, when they see Pending (or CompilingSql) pipelines from
                        // older platform versions, will automatically bump the pipeline's platform
                        // version to the current platform and recompile.
                        match self
                            .db
                            .transit_program_status_to_pending(
                                self.tenant_id,
                                self.pipeline_id,
                                program_version,
                            )
                            .await
                        {
                            Ok(()) => {
                                let message = format!(
                                    "Compilation artifacts missing for pipeline {}: binary_exists={}, program_info_exists={}. Transited program status to Pending for recompilation.",
                                    self.pipeline_id, binary_exists, program_info_exists
                                );
                                self.logs_sender
                                    .send(LogMessage::new_from_control_plane(
                                        module_path!(),
                                        "runner",
                                        pipeline.name.clone(),
                                        self.pipeline_id.to_string(),
                                        Level::INFO,
                                        &message,
                                    ))
                                    .await;
                                warn!(message)
                            }
                            Err(e) => error!(
                                "Failed to set program status to Pending for pipeline {}: {}",
                                self.pipeline_id,
                                e.log_message()
                            ),
                        }

                        Ok(false)
                    }
                    status => {
                        // Other unexpected status code
                        warn!(
                            "Binary existence check for pipeline {} returned unexpected status code {}: will retry later",
                            self.pipeline_id, status
                        );
                        Ok(false)
                    }
                }
            }
            Err(e) => {
                warn!(
                    "Binary existence check for pipeline {} failed: {e}; will retry later",
                    self.pipeline_id
                );
                // Treat network errors as transient; retry later.
                Ok(false)
            }
        }
    }

    /// Transits from `Provisioning` towards `Provisioned`.
    async fn transit_provisioning_towards_provisioned(
        &mut self,
        pipeline_monitoring_or_complete: &ExtendedPipelineDescrRunner,
    ) -> Action {
        if self.provision_called.is_none() {
            if let ExtendedPipelineDescrRunner::Complete(pipeline) = pipeline_monitoring_or_complete
            {
                self.transit_provisioning_towards_provisioned_phase_call(pipeline)
                    .await
            } else {
                panic!(
                    "For the transit of Provisioning towards Provisioned (provision not yet called), \
                    the complete pipeline descriptor should have been retrieved"
                );
            }
        } else {
            self.transit_provisioning_towards_provisioned_phase_await(
                &pipeline_monitoring_or_complete.only_monitoring(),
            )
            .await
        }
    }

    /// Transits from `Provisioning` towards `Provisioned` when it has not yet called `provision()`
    /// (which is idempotent).
    async fn transit_provisioning_towards_provisioned_phase_call(
        &mut self,
        pipeline: &ExtendedPipelineDescr,
    ) -> Action {
        assert!(self.provision_called.is_none());

        // The runner is only able to provision a pipeline of the current platform version.
        // If in the meanwhile (e.g., due to runner restart during upgrade) the platform
        // version has changed, provisioning will fail.
        if !is_supported_runtime(&self.platform_version, &pipeline.platform_version) {
            return Action::TransitionToStopping {
                error: Some(
                    RunnerError::AutomatonCannotProvisionUnsupportedPlatformVersion {
                        pipeline_platform_version: pipeline.platform_version.clone(),
                        runner_platform_version: self.platform_version.clone(),
                    }
                    .into(),
                ),
                storage_status_details: None,
            };
        }

        // Deployment initial runtime desired status is expected
        let deployment_initial = match &pipeline.deployment_initial {
            None => {
                return Action::TransitionToStopping {
                    error: Some(RunnerError::AutomatonMissingDeploymentInitial.into()),
                    storage_status_details: None,
                };
            }
            Some(deployment_initial) => *deployment_initial,
        };

        // Deployment identifier is expected
        let deployment_id = match &pipeline.deployment_id {
            None => {
                return Action::TransitionToStopping {
                    error: Some(RunnerError::AutomatonMissingDeploymentId.into()),
                    storage_status_details: None,
                };
            }
            Some(deployment_id) => *deployment_id,
        };

        // Deployment configuration is expected
        let deployment_config = match &pipeline.deployment_config {
            None => {
                return Action::TransitionToStopping {
                    error: Some(RunnerError::AutomatonMissingDeploymentConfig.into()),
                    storage_status_details: None,
                };
            }
            Some(deployment_config) => match validate_deployment_config(deployment_config) {
                Ok(deployment_config) => deployment_config,
                Err(e) => {
                    return Action::TransitionToStopping {
                        error: Some(
                            RunnerError::AutomatonInvalidDeploymentConfig {
                                value: deployment_config.clone(),
                                error: e,
                            }
                            .into(),
                        ),
                        storage_status_details: None,
                    };
                }
            },
        };

        // The program info integrity checksum names the delivered program info
        // artifact and is required for both engines.
        let Some(program_info_integrity_checksum) =
            pipeline.program_info_integrity_checksum.as_ref()
        else {
            return Action::TransitionToStopping {
                error: Some(
                    RunnerError::AutomatonCannotConstructProgramInfoUrl {
                        error: "integrity checksum is missing".to_string(),
                    }
                    .into(),
                ),
                storage_status_details: None,
            };
        };

        // A Gen-2 pipeline compiles no binary: pass an empty binary URL (the runner
        // then launches the engine) and name the program info artifact by its own
        // integrity checksum. A normal pipeline builds a binary URL and names the
        // program info by the binary source checksum.
        let runtime_selector = program_runtime_selector(&pipeline.program_config);
        let (program_binary_url, program_info_source_checksum) = if runtime_selector.is_gen2() {
            (String::new(), program_info_integrity_checksum.clone())
        } else {
            let Some(source_checksum) = pipeline.program_binary_source_checksum.as_ref() else {
                return Action::TransitionToStopping {
                    error: Some(
                        RunnerError::AutomatonCannotConstructProgramBinaryUrl {
                            error: "source checksum is missing".to_string(),
                        }
                        .into(),
                    ),
                    storage_status_details: None,
                };
            };
            let Some(integrity_checksum) = pipeline.program_binary_integrity_checksum.as_ref()
            else {
                return Action::TransitionToStopping {
                    error: Some(
                        RunnerError::AutomatonCannotConstructProgramBinaryUrl {
                            error: "integrity checksum is missing".to_string(),
                        }
                        .into(),
                    ),
                    storage_status_details: None,
                };
            };
            let program_binary_url = self.common_config.compiler_binary_url(
                self.pipeline_id,
                pipeline.program_version,
                source_checksum,
                integrity_checksum,
            );
            (program_binary_url, source_checksum.clone())
        };

        // URL where the program info can be downloaded from
        let program_info_url = self.common_config.compiler_program_info_url(
            self.pipeline_id,
            pipeline.program_version,
            &program_info_source_checksum,
            program_info_integrity_checksum,
        );

        let bootstrap_config =
            if Self::platform_version_requires_bootstrap_policy(&pipeline.platform_version) {
                Some(pipeline.bootstrap_policy.unwrap_or_default())
            } else {
                None
            };

        let program_info = match &pipeline.program_info {
            None => {
                return Action::TransitionToStopping {
                    error: Some(RunnerError::AutomatonMissingProgramInfo.into()),
                    storage_status_details: None,
                };
            }
            Some(program_info) => program_info,
        };

        // A runtime from before a rename, whether pinned or the one this
        // pipeline was compiled with, reads only the older spelling.
        let legacy_spelling =
            legacy_spelling_for(&pipeline.program_config, &pipeline.platform_version);

        match self
            .pipeline_handle
            .provision(
                deployment_initial,
                bootstrap_config,
                &deployment_id,
                &deployment_config,
                program_info,
                &program_binary_url,
                &program_info_url,
                pipeline.program_version,
                &runtime_selector,
                legacy_spelling,
            )
            .await
        {
            Ok(()) => {
                // Keep the configured value whole: truncating to seconds would
                // turn a sub-second timeout into no timeout at all.
                self.provision_called = Some(
                    deployment_config
                        .global
                        .provisioning_timeout
                        .map_or(self.default_provisioning_timeout, Into::into),
                );
                info!(
                    pipeline_id = %pipeline.id,
                    pipeline = %pipeline.name,
                    tenant = %self.tenant_id.0,
                    "Provisioning pipeline"
                );
                Action::Remain
            }
            Err(e) => Action::TransitionToStopping {
                error: Some(e.into()),
                storage_status_details: None,
            },
        }
    }

    /// Older versions of Feldera do not support the `bootstrap_policy` parameter.
    /// Pipelines compiled with these versions will fail when starting with the `--bootstrap-policy` parameter.
    ///
    /// TODO: remove this check when v0.161.0 is no longer supported.
    fn platform_version_requires_bootstrap_policy(platform_version: &str) -> bool {
        let Ok(version) = Version::parse(platform_version) else {
            // If we cannot parse it, err on the side of caution and assume it requires the `bootstrap_policy` parameter.
            return true;
        };

        if version >= Version::parse("0.164.0").unwrap() {
            return true;
        }

        false
    }

    /// Transits from `Provisioning` towards `Provisioned` when it has called `provision()` and is
    /// now awaiting `is_provisioned()` to return success before the timeout.
    async fn transit_provisioning_towards_provisioned_phase_await(
        &mut self,
        pipeline: &ExtendedPipelineDescrMonitoring,
    ) -> Action {
        assert!(self.provision_called.is_some());
        let provisioning_timeout = self
            .provision_called
            .expect("Provision must have been called");

        // Deployment initial runtime desired state is expected
        let deployment_initial = match &pipeline.deployment_initial {
            None => {
                return Action::TransitionToStopping {
                    error: Some(RunnerError::AutomatonMissingDeploymentInitial.into()),
                    storage_status_details: None,
                };
            }
            Some(deployment_initial) => *deployment_initial,
        };

        // Check whether the pipeline has finished provisioning the resources
        let Some(deployment_config) = &pipeline.deployment_config else {
            return Action::TransitionToStopping {
                error: Some(RunnerError::AutomatonMissingDeploymentConfig.into()),
                storage_status_details: None,
            };
        };
        let provision_status = match self.pipeline_handle.is_provisioned(deployment_config).await {
            Ok(provision_status) => provision_status,
            Err(e) => {
                error!(
                    pipeline_id = %pipeline.id,
                    pipeline = %pipeline.name,
                    "Pipeline provisioning: error occurred: {e}"
                );
                return Action::TransitionToStopping {
                    error: Some(e.into()),
                    storage_status_details: None,
                };
            }
        };

        // Transition based on how it is provisioned
        match provision_status {
            ProvisionStatus::Ongoing { details } => {
                debug!(
                    pipeline_id = %pipeline.id,
                    pipeline = %pipeline.name,
                    "Pipeline provisioning: not yet provisioned"
                );

                // Provisioning can time out if it takes too long
                if elapsed_exceeds(
                    pipeline.deployment_resources_status_since,
                    Utc::now(),
                    provisioning_timeout,
                ) {
                    error!(
                        pipeline_id = %pipeline.id,
                        pipeline = %pipeline.name,
                        "Pipeline provisioning: timed out"
                    );
                    return Action::TransitionToStopping {
                        error: Some(
                            RunnerError::AutomatonProvisioningTimeout {
                                timeout: provisioning_timeout,
                            }
                            .into(),
                        ),
                        storage_status_details: None,
                    };
                }

                // Action only if the details changed
                if Some(&details) != self.prev_resources_status_details.as_ref()
                    && self
                        .prev_details_update
                        .is_none_or(|t| t.elapsed() >= Self::DETAILS_UPDATE_MIN_INTERVAL)
                {
                    self.prev_details_update = Some(Instant::now());
                    self.prev_resources_status_details = Some(details.clone());
                    Action::RemainProvisioningUpdateDetails {
                        deployment_resources_status_details: details,
                    }
                } else {
                    Action::Remain
                }
            }
            ProvisionStatus::Provisioned { location, details } => Action::TransitionToProvisioned {
                deployment_location: location,
                deployment_resources_status_details: details,
                extended_runtime_status: ExtendedRuntimeStatus {
                    runtime_status: RuntimeStatus::Initializing,
                    runtime_status_details: RuntimeStatusDetails::new_only_reason(
                        "initializing set by the runner",
                    )
                    .serialize_guaranteed(),
                    runtime_desired_status: deployment_initial,
                    storage_status_details: None,
                },
            },
        }
    }

    fn parse_status_result(
        &mut self,
        deployment_initial: RuntimeDesiredStatus,
        result: Result<(StatusCode, serde_json::Value), InternalRequestError>,
    ) -> Result<ExtendedRuntimeStatus, ErrorResponse> {
        let pipeline_id = self.pipeline_id;
        match result {
            Ok((status_code, body)) => {
                // Able to reach the pipeline HTTP(S) server and get a response
                if status_code == StatusCode::OK {
                    if let Some(response_str) = body.as_str() {
                        // Backward compatibility: a JSON string is returned with 200 OK
                        match response_str {
                            "Paused" => Ok(ExtendedRuntimeStatus {
                                runtime_status: RuntimeStatus::Paused,
                                runtime_status_details: RuntimeStatusDetails::default().serialize_guaranteed(),
                                runtime_desired_status: RuntimeDesiredStatus::Paused,
                                storage_status_details: None,
                            }),
                            "Running" => Ok(ExtendedRuntimeStatus {
                                runtime_status: RuntimeStatus::Running,
                                runtime_status_details: RuntimeStatusDetails::default().serialize_guaranteed(),
                                runtime_desired_status: RuntimeDesiredStatus::Running,
                                storage_status_details: None,
                            }),
                            "Initializing" => Ok(ExtendedRuntimeStatus { // Backward compatibility: in anticipation of recent change of 503 to 200
                                runtime_status: RuntimeStatus::Initializing,
                                runtime_status_details: RuntimeStatusDetails::default().serialize_guaranteed(),
                                runtime_desired_status: RuntimeDesiredStatus::Paused,
                                storage_status_details: None,
                            }),
                            "Terminated" => Err(ErrorResponse::from(&RunnerError::PipelineInteractionInvalidResponse {
                                pipeline_name: self.pipeline_id.to_string(),
                                error: "Pipeline responded that it is Terminated".to_string(),
                            })),
                            _ => Ok(ExtendedRuntimeStatus {
                                runtime_status: RuntimeStatus::Unavailable,
                                runtime_status_details: RuntimeStatusDetails::new_only_reason(&format!("Pipeline status response (200 OK) is an unexpected JSON string: '{response_str}'")).serialize_guaranteed(),
                                runtime_desired_status: RuntimeDesiredStatus::Unavailable,
                                storage_status_details: None,
                            }),
                        }
                    } else if body.is_object() {
                        // JSON-serialized RuntimeStatusResponse is returned with 200 OK
                        match serde_json::from_value::<ExtendedRuntimeStatus>(body) {
                            Ok(response) => Ok(response),
                            Err(e) => Ok(ExtendedRuntimeStatus {
                                runtime_status: RuntimeStatus::Unavailable,
                                runtime_status_details: RuntimeStatusDetails::new_only_reason(&format!("Pipeline status response (200 OK) cannot be deserialized due to: {e}")).serialize_guaranteed(),
                                runtime_desired_status: RuntimeDesiredStatus::Unavailable,
                                storage_status_details: None,
                            }),
                        }
                    } else {
                        // JSON response must be either a string or an object.
                        Ok(ExtendedRuntimeStatus {
                            runtime_status: RuntimeStatus::Unavailable,
                            runtime_status_details: RuntimeStatusDetails::new_only_reason(&format!("Pipeline status response (200 OK) is not a string or an object:\n{body:#}")).serialize_guaranteed(),
                            runtime_desired_status: RuntimeDesiredStatus::Unavailable,
                            storage_status_details: None,
                        })
                    }
                } else if status_code == StatusCode::SERVICE_UNAVAILABLE {
                    match serde_json::from_value::<ErrorResponse>(body.clone()) {
                        Ok(error_response) => {
                            match error_response.error_code.as_ref() {
                                "Initializing" => Ok(ExtendedRuntimeStatus { // For backward compatibility
                                    runtime_status: RuntimeStatus::Initializing,
                                    runtime_status_details: RuntimeStatusDetails::default().serialize_guaranteed(),
                                    runtime_desired_status: RuntimeDesiredStatus::Paused,
                                    storage_status_details: None,
                                }),
                                "Suspended" => Ok(ExtendedRuntimeStatus { // For backward compatibility
                                    runtime_status: RuntimeStatus::Suspended,
                                    runtime_status_details: RuntimeStatusDetails::default().serialize_guaranteed(),
                                    runtime_desired_status: RuntimeDesiredStatus::Suspended,
                                    storage_status_details: None,
                                }),
                                _ => {
                                    log_unavailable_status(pipeline_id, self.pipeline_name.as_deref(), &error_response);
                                    Ok(ExtendedRuntimeStatus {
                                        runtime_status: RuntimeStatus::Unavailable,
                                        runtime_status_details: RuntimeStatusDetails::new_only_reason(&format!("Pipeline status response (503 Service Unavailable) is an error:\n{error_response:?}")).serialize_guaranteed(),
                                        runtime_desired_status: RuntimeDesiredStatus::Unavailable,
                                        storage_status_details: None,
                                    })
                                },
                            }
                        }
                        Err(e) => Ok(ExtendedRuntimeStatus {
                            runtime_status: RuntimeStatus::Unavailable,
                            runtime_status_details: RuntimeStatusDetails::new_only_reason(&format!("Pipeline status response (503 Service Unavailable) cannot be deserialized due to: {e}. Response was:\n{body:#}")).serialize_guaranteed(),
                            runtime_desired_status: RuntimeDesiredStatus::Unavailable,
                            storage_status_details: None,
                        })
                    }
                } else {
                    // All other status codes indicate a fatal error, where the HTTP server is still
                    // running, but the circuit has failed
                    let error_response = serde_json::from_value(body.clone()).unwrap_or_else(|e| {
                        ErrorResponse::from(&RunnerError::PipelineInteractionInvalidResponse {
                            pipeline_name: self.pipeline_id.to_string(),
                            error: format!("Error response cannot be deserialized due to: {e}. Response was:\n{body:#}"),
                        })
                    });
                    log_fatal_runtime_error(
                        pipeline_id,
                        self.pipeline_name.as_deref(),
                        &error_response,
                    );
                    Err(error_response)
                }
            }
            Err(e) => {
                if self
                    .provisioned_grace_period_start
                    .is_some_and(|t| t.elapsed() <= Self::PROVISIONED_GRACE_PERIOD)
                {
                    Ok(ExtendedRuntimeStatus {
                        runtime_status: RuntimeStatus::Initializing,
                        runtime_status_details: RuntimeStatusDetails::new_only_reason(
                            &format!("Still in the grace period for initializing. Pipeline status endpoint cannot yet be reached due to: {e}")
                        ).serialize_guaranteed(),
                        runtime_desired_status: deployment_initial,
                        storage_status_details: None,
                    })
                } else {
                    warn!(
                        pipeline_id = %pipeline_id,
                        pipeline = self.pipeline_name.as_deref().unwrap_or("N/A"),
                        "Pipeline status endpoint could not be reached: {e}"
                    );
                    Ok(ExtendedRuntimeStatus {
                        runtime_status: RuntimeStatus::Unavailable,
                        runtime_status_details: RuntimeStatusDetails::new_only_reason(&format!(
                            "Pipeline status endpoint could not be reached: {e}"
                        ))
                        .serialize_guaranteed(),
                        runtime_desired_status: RuntimeDesiredStatus::Unavailable,
                        storage_status_details: None,
                    })
                }
            }
        }
    }

    /// While in `Provisioned` status, probe the pipeline for its latest runtime status.
    async fn observe_provisioned_pipeline_and_enforce_runtime_status(
        &mut self,
        pipeline: &ExtendedPipelineDescrMonitoring,
    ) -> Action {
        // Retrieve latest resources status details
        let Some(deployment_config) = &pipeline.deployment_config else {
            return Action::TransitionToStopping {
                error: Some(RunnerError::AutomatonMissingDeploymentConfig.into()),
                storage_status_details: None,
            };
        };
        let latest_resources_status_details =
            match self.pipeline_handle.check(deployment_config).await {
                Ok(details) => details,
                Err(e) => {
                    return Action::TransitionToStopping {
                        error: Some(e.into()),
                        storage_status_details: None,
                    };
                }
            };

        // Determine deployment location
        let deployment_location = match pipeline.deployment_location.as_ref() {
            Some(deployment_location) => deployment_location,
            None => {
                return Action::TransitionToStopping {
                    error: Some(RunnerError::AutomatonMissingDeploymentLocation.into()),
                    storage_status_details: None,
                };
            }
        };

        // Determine deployment initial
        let deployment_initial = match pipeline.deployment_initial.as_ref() {
            Some(deployment_initial) => *deployment_initial,
            None => {
                return Action::TransitionToStopping {
                    error: Some(RunnerError::AutomatonMissingDeploymentInitial.into()),
                    storage_status_details: None,
                };
            }
        };

        // Retrieve latest runtime status
        let latest_runtime_extended_status = match self.parse_status_result(
            deployment_initial,
            self.http_request_pipeline_json(
                Method::GET,
                deployment_location,
                "status",
                Self::PIPELINE_STATUS_HTTP_REQUEST_TIMEOUT,
            )
            .await,
        ) {
            Ok(status) => status,
            Err(e) => {
                return Action::TransitionToStopping {
                    error: Some(e),
                    storage_status_details: None,
                };
            }
        };

        // If the pipeline reports it is suspended, it will subsequently be stopped by the runner
        if latest_runtime_extended_status.runtime_status == RuntimeStatus::Suspended {
            info!(
                pipeline_id = %self.pipeline_id,
                pipeline = self.pipeline_name.as_deref().unwrap_or("N/A"),
                "Pipeline reported it has suspended the circuit and done its last checkpoint -- stopping it"
            );
            return Action::TransitionToStopping {
                error: None,
                storage_status_details: self.serialize_storage_status_details(
                    &latest_runtime_extended_status.storage_status_details,
                ),
            };
        }

        self.reconcile_dynamic_config(
            deployment_config,
            deployment_location,
            &latest_runtime_extended_status.runtime_status_details,
        )
        .await;

        // The pipeline status needs to substantially change for it to be updated
        let resources_status_details_changed = self
            .prev_resources_status_details
            .as_ref()
            .is_none_or(|status_details| status_details != &latest_resources_status_details);
        let runtime_status_changed = pipeline.deployment_runtime_status
            != Some(latest_runtime_extended_status.runtime_status)
            || pipeline.deployment_runtime_desired_status
                != Some(latest_runtime_extended_status.runtime_desired_status);
        let runtime_status_details_changed =
            Some(&latest_runtime_extended_status.runtime_status_details)
                != self.prev_runtime_status_details.as_ref();
        let storage_status_details_changed =
            if let Some(current_details) = &latest_runtime_extended_status.storage_status_details {
                self.prev_storage_status_details
                    .as_ref()
                    .is_none_or(|prev| prev != current_details)
            } else {
                // If the pipeline storage status is `None`, it indicates it was unable to retrieve the
                // details in the current runtime status. As such, whichever was reported before
                // is retained.
                false
            };
        if runtime_status_changed
            || ((resources_status_details_changed
                || runtime_status_details_changed
                || storage_status_details_changed)
                && self
                    .prev_details_update
                    .is_none_or(|t| t.elapsed() >= Self::DETAILS_UPDATE_MIN_INTERVAL))
            || self
                .prev_details_update
                .is_none_or(|t| t.elapsed() >= Self::DETAILS_UPDATE_MAX_INTERVAL)
        {
            self.prev_details_update = Some(Instant::now());
            self.prev_resources_status_details = Some(latest_resources_status_details.clone());
            self.prev_runtime_status_details = Some(
                latest_runtime_extended_status
                    .runtime_status_details
                    .clone(),
            );
            self.prev_storage_status_details
                .clone_from(&latest_runtime_extended_status.storage_status_details);
            Action::RemainProvisionedUpdateDetails {
                deployment_resources_status_details: latest_resources_status_details,
                extended_runtime_status: latest_runtime_extended_status.clone(),
                storage_status_details: self.serialize_storage_status_details(
                    &latest_runtime_extended_status.storage_status_details,
                ),
            }
        } else {
            Action::Remain
        }
    }

    /// Transits from `Stopping` towards `Stopped` by deprovisioning the compute resources.
    ///
    /// The runner should always be able to eventually delete compute resources, as they are under
    /// its control. As such, it does not return an error upon failure to stop, but instead does not
    /// change the state such that it is retried.
    async fn transit_stopping_towards_stopped(
        &mut self,
        pipeline: &ExtendedPipelineDescrMonitoring,
    ) -> Action {
        // A missing deployment config must not block stopping. The runtime config fields are at
        // the top level of both, which is all the runner reads.
        let deployment_config = pipeline
            .deployment_config
            .as_ref()
            .unwrap_or(&pipeline.runtime_config);
        if let Err(e) = self.pipeline_handle.stop(deployment_config).await {
            let message = format!("Pipeline could not be stopped (will retry): {e}");
            error!(
                pipeline_id = %pipeline.id,
                pipeline = %pipeline.name,
                message
            );
            self.logs_sender
                .send(LogMessage::new_from_control_plane(
                    module_path!(),
                    "runner",
                    pipeline.name.clone(),
                    pipeline.id.to_string(),
                    Level::ERROR,
                    &message,
                ))
                .await;
            let latest_details = json!(format!("Unable to stop (will retry) due to: {e}"));
            if (Some(&latest_details) != self.prev_resources_status_details.as_ref()
                && self
                    .prev_details_update
                    .is_none_or(|t| t.elapsed() >= Self::DETAILS_UPDATE_MIN_INTERVAL))
                || self
                    .prev_details_update
                    .is_none_or(|t| t.elapsed() >= Self::DETAILS_UPDATE_MAX_INTERVAL)
            {
                self.prev_details_update = Some(Instant::now());
                self.prev_resources_status_details = Some(latest_details.clone());
                Action::RemainStoppingUpdateDetails {
                    deployment_resources_status_details: latest_details,
                }
            } else {
                Action::Remain
            }
        } else {
            self.prev_details_update = None;
            self.prev_resources_status_details = None;
            self.prev_runtime_status_details = None;
            self.provision_called = None;
            Action::TransitionToStopped
        }
    }

    /// Transits storage status from `Clearing` towards `Cleared` by deprovisioning the storage
    /// resources.
    ///
    /// The runner should always be able to eventually delete storage resources, as they are under
    /// its control. As such, it does not return an error upon failure to stop, but instead does not
    /// change the state such that it is retried.
    async fn transit_storage_clearing_to_cleared(
        &mut self,
        pipeline: &ExtendedPipelineDescrMonitoring,
    ) -> Action {
        // Pipelines stopped before `deployment_config` was kept after stop have none.
        // The runtime config fields are at the top level of both, which is all the runner reads.
        // TODO: remove this fallback once no pipeline stopped before that change remains.
        let deployment_config = pipeline
            .deployment_config
            .as_ref()
            .unwrap_or(&pipeline.runtime_config);
        if let Err(e) = self.pipeline_handle.clear(deployment_config).await {
            error!(
                pipeline_id = %pipeline.id,
                pipeline = %pipeline.name,
                "Pipeline storage could not be cleared (will retry): {e}"
            );
            Action::Remain
        } else {
            Action::StorageTransitionToCleared
        }
    }
}

/// Logs a 503 answer of the pipeline to a status request. The message and the
/// details can quote a value of the data, so only the `debug` level has them:
/// the pipeline status has them in full.
fn log_unavailable_status(
    pipeline_id: PipelineId,
    pipeline_name: Option<&str>,
    error_response: &ErrorResponse,
) {
    warn!(
        pipeline_id = %pipeline_id,
        pipeline = pipeline_name.unwrap_or("N/A"),
        "Pipeline status is unavailable because the endpoint responded with 503 Service Unavailable. Error code: {} (message withheld, see the debug level)",
        error_response.error_code
    );
    debug!(
        pipeline_id = %pipeline_id,
        "503 Service Unavailable from the pipeline: {}",
        debug_detail(&format!("{error_response:?}"))
    );
}

/// Logs the fatal error of the pipeline. Its message can quote a value of the
/// data, so only the `debug` level has it: the pipeline status has it in full.
fn log_fatal_runtime_error(
    pipeline_id: PipelineId,
    pipeline_name: Option<&str>,
    error_response: &ErrorResponse,
) {
    error!(
        pipeline_id = %pipeline_id,
        pipeline = pipeline_name.unwrap_or("N/A"),
        "Pipeline has fatal runtime error and will be stopped. Error code: {}. \
         The pipeline status has the message",
        error_response.error_code
    );
    debug!(
        pipeline_id = %pipeline_id,
        "Fatal runtime error of the pipeline: {}",
        debug_detail(&error_response.message)
    );
}

/// The log of an error answer of the pipeline has its error code at the
/// `info` level and above, and the start of its text at `debug`.
#[cfg(test)]
mod log_test {
    use super::{log_fatal_runtime_error, log_unavailable_status};
    use crate::db::types::pipeline::PipelineId;
    use crate::test_log_capture::Capture;
    use feldera_types::error::ErrorResponse;
    use uuid::Uuid;

    fn error_response() -> ErrorResponse {
        ErrorResponse {
            message: "cannot cast 'record-2136' to INTEGER".to_string(),
            error_code: "RuntimeError".into(),
            details: serde_json::json!({ "row": "detail-2136" }),
        }
    }

    #[test]
    fn an_unavailable_status_is_logged_by_its_code() {
        let log = Capture::start();
        log_unavailable_status(PipelineId(Uuid::nil()), Some("p1"), &error_response());
        let other = log.info_and_above();
        assert!(other.contains("Error code: RuntimeError"), "{other}");
        assert!(other.contains("message withheld"), "{other}");
        assert!(!other.contains("2136"), "{other}");
        assert!(log.debug().contains("record-2136"), "{}", log.debug());
    }

    #[test]
    fn a_fatal_runtime_error_is_logged_by_its_code() {
        let log = Capture::start();
        log_fatal_runtime_error(PipelineId(Uuid::nil()), Some("p1"), &error_response());
        let other = log.info_and_above();
        assert!(other.contains("Error code: RuntimeError"), "{other}");
        assert!(!other.contains("2136"), "{other}");
        assert!(log.debug().contains("record-2136"), "{}", log.debug());
    }
}

#[cfg(test)]
mod test {
    use crate::auth::TenantRecord;
    use crate::config::CommonConfig;
    use crate::db::storage::Storage;
    use crate::db::storage_postgres::StoragePostgres;
    use crate::db::types::pipeline::{ExtendedPipelineDescr, PipelineDescr, PipelineId};
    use crate::db::types::program::{
        ProgramInfo, ProgramStatus, RuntimeSelector, RustCompilationInfo, SqlCompilationInfo,
    };
    use crate::db::types::resources_status::ResourcesStatus;
    use crate::db::types::storage::StorageStatus;
    use crate::db::types::version::Version;
    use crate::error::ManagerError;
    use crate::logging;
    use crate::runner::main::MAXIMUM_OUTSTANDING_LOG_FOLLOW_REQUESTS;
    use crate::runner::pipeline_automata::PipelineAutomaton;
    use crate::runner::pipeline_executor::{PipelineExecutor, ProvisionStatus};
    use crate::runner::pipeline_logs::{
        FollowMode, FollowRequest, FollowerMessage, LogMessage, LogsSender,
    };
    use async_trait::async_trait;
    use feldera_types::config::LegacySpelling;
    use feldera_types::config::{PipelineConfig, StorageConfig};
    use feldera_types::error::ErrorResponse;
    use feldera_types::program_schema::ProgramSchema;
    use feldera_types::runtime_status::{BootstrapConfig, RuntimeDesiredStatus, RuntimeStatus};
    use feldera_types::size::ConfigSize;
    use serde_json::json;
    use std::str::FromStr;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Notify;
    use tokio::sync::mpsc::{Receiver, Sender, channel};
    use uuid::Uuid;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate, http};

    #[test]
    fn only_known_runtimes_mark_user_data() {
        use super::runtime_marks_user_data;
        let platform = "0.402.0";
        let sha = "0123456789012345678901234567890123456789";
        assert!(runtime_marks_user_data(&json!({}), platform));
        assert!(runtime_marks_user_data(
            &json!({"runtime_version":"v0.403.0"}),
            platform
        ));
        for (config, version) in [
            (json!({}), "0.401.0"),
            (json!({}), "0.402.0-alpha"),
            (json!({}), "unknown"),
            (json!({"runtime_version":"v0.401.0"}), platform),
            (json!({"runtime_version":"v0.403.0"}), "0.401.0"),
            (json!({"runtime_version":sha}), platform),
            (json!({"runtime_version":"gen2"}), platform),
            (json!({"runtime_version":format!("gen2:{sha}")}), platform),
            (json!({"runtime_version":"unknown"}), platform),
            (json!(null), platform),
        ] {
            assert!(
                !runtime_marks_user_data(&config, version),
                "{config} {version}"
            );
        }
    }

    /// A pipeline compiled by a platform before the duration rename runs a
    /// binary that reads only the older spelling, however it is pinned. One
    /// compiled by that release or a later one reads the current spelling.
    #[test]
    fn a_platform_before_the_rename_gets_the_older_duration_spelling() {
        use super::DURATION_RENAME_VERSION;
        let predates = |version| super::platform_version_predates(version, DURATION_RENAME_VERSION);
        assert!(predates("0.365.0"));
        assert!(predates("0.365.9+enterprise"));
        assert!(predates("0.357.0+enterprise-dev.abc123"));
        assert!(!predates("0.366.0"));
        assert!(!predates("0.366.0+enterprise"));
        assert!(!predates("0.367.1"));
        assert!(!predates("1.0.0"));
        // A version that does not parse is treated as predating the rename:
        // the older spelling is safe for every runtime.
        assert!(predates("v0"));
        assert!(predates(""));
    }

    /// Each rename has its own gate: a platform from between the duration and
    /// the size rename reads the current durations and the older sizes, and a
    /// pinned tag is gated the same way, whatever the platform.
    #[test]
    fn each_rename_is_gated_on_its_own_release() {
        crate::enable_test_unstable_features();
        use super::legacy_spelling_for;
        use feldera_types::config::LegacySpelling;
        let both = LegacySpelling {
            durations: true,
            sizes: true,
        };
        let sizes_only = LegacySpelling {
            durations: false,
            sizes: true,
        };
        let unpinned = serde_json::json!({});
        assert_eq!(legacy_spelling_for(&unpinned, "0.365.0"), both);
        assert_eq!(legacy_spelling_for(&unpinned, "0.366.0"), sizes_only);
        assert_eq!(
            legacy_spelling_for(&unpinned, "0.366.3+enterprise"),
            sizes_only
        );
        assert_eq!(
            legacy_spelling_for(&unpinned, "0.367.0"),
            LegacySpelling::NONE
        );
        let pinned = |tag: &str| serde_json::json!({"runtime_version": tag});
        assert_eq!(legacy_spelling_for(&pinned("v0.365.0"), "0.367.0"), both);
        assert_eq!(
            legacy_spelling_for(&pinned("v0.366.0"), "0.367.0"),
            sizes_only
        );
        assert_eq!(
            legacy_spelling_for(&pinned("v0.367.0"), "0.367.0"),
            LegacySpelling::NONE
        );
    }

    /// One case per kind of runtime selector. The platform's own runtime and
    /// the Gen-2 engine read the current spelling; a tag is compared with the
    /// rename, whose boundary the test above covers; a commit hash tells
    /// nothing about its age, so it gets the older spelling.
    #[test]
    fn only_a_pinned_older_runtime_gets_the_older_duration_spelling() {
        crate::enable_test_unstable_features();
        use super::DURATION_RENAME_VERSION;
        let predates = |config: &serde_json::Value| {
            super::pinned_runtime_predates(config, DURATION_RENAME_VERSION)
        };
        assert!(!predates(&serde_json::json!({})));
        assert!(!predates(&serde_json::json!({"runtime_version": "gen2"})));
        assert!(predates(
            &serde_json::json!({"runtime_version": "v0.357.0"})
        ));
        assert!(!predates(
            &serde_json::json!({"runtime_version": "v0.366.0"})
        ));
        assert!(predates(
            &serde_json::json!({"runtime_version": "d0b45d8f87056c9d2c89c6f63b2531b0c5905f9b"})
        ));
        // A configuration that does not parse pins nothing.
        assert!(!predates(&serde_json::json!({"runtime_version": 7})));
    }

    /// A provisioning timeout longer than `i64::MAX` milliseconds, which a
    /// duration setting can now say, never passes rather than passing at once.
    #[test]
    fn a_huge_provisioning_timeout_never_passes() {
        use super::elapsed_exceeds;
        use chrono::{TimeDelta, Utc};
        use std::time::Duration;
        let since = Utc::now();
        let later = since + TimeDelta::seconds(2);
        assert!(elapsed_exceeds(since, later, Duration::from_secs(1)));
        assert!(!elapsed_exceeds(since, later, Duration::from_secs(3)));
        assert!(!elapsed_exceeds(
            since,
            later,
            Duration::from_secs(u64::MAX)
        ));
        assert!(!elapsed_exceeds(since, later, Duration::MAX));
    }

    struct MockRunner {
        deployment_location: String,
        /// The config each of `is_provisioned`, `check`, `stop` and `clear` received.
        received: Arc<std::sync::Mutex<Vec<(&'static str, serde_json::Value)>>>,
        /// The runtime selector each `provision` received.
        provisioned_runtimes: Arc<std::sync::Mutex<Vec<RuntimeSelector>>>,
    }

    #[async_trait]
    impl PipelineExecutor for MockRunner {
        type Config = ();
        const DEFAULT_PROVISIONING_TIMEOUT: Duration = Duration::from_millis(1);

        fn new(
            _pipeline_id: PipelineId,
            _common_config: CommonConfig,
            _config: Self::Config,
            _client: reqwest::Client,
            _logs_sender: LogsSender,
        ) -> Self {
            unimplemented!()
        }

        async fn generate_storage_config(&self) -> StorageConfig {
            StorageConfig {
                path: "".to_string(),
                cache: Default::default(),
            }
        }

        async fn can_provision(&self, _: &PipelineConfig) -> Result<(), ManagerError> {
            Ok(())
        }

        async fn provision(
            &mut self,
            _: RuntimeDesiredStatus,
            _: Option<BootstrapConfig>,
            _: &Uuid,
            _: &PipelineConfig,
            _: &serde_json::Value,
            _: &str,
            _: &str,
            _: Version,
            runtime_selector: &RuntimeSelector,
            _legacy_spelling: LegacySpelling,
        ) -> Result<(), ManagerError> {
            self.provisioned_runtimes
                .lock()
                .unwrap()
                .push(runtime_selector.clone());
            Ok(())
        }

        async fn is_provisioned(
            &mut self,
            deployment_config: &serde_json::Value,
        ) -> Result<ProvisionStatus, ManagerError> {
            self.received
                .lock()
                .unwrap()
                .push(("is_provisioned", deployment_config.clone()));
            Ok(ProvisionStatus::Provisioned {
                location: self.deployment_location.clone(),
                details: json!(""),
            })
        }

        async fn check(
            &mut self,
            deployment_config: &serde_json::Value,
        ) -> Result<serde_json::Value, ManagerError> {
            self.received
                .lock()
                .unwrap()
                .push(("check", deployment_config.clone()));
            Ok(json!(""))
        }

        async fn stop(
            &mut self,
            deployment_config: &serde_json::Value,
        ) -> Result<(), ManagerError> {
            self.received
                .lock()
                .unwrap()
                .push(("stop", deployment_config.clone()));
            Ok(())
        }

        async fn clear(
            &mut self,
            deployment_config: &serde_json::Value,
        ) -> Result<(), ManagerError> {
            self.received
                .lock()
                .unwrap()
                .push(("clear", deployment_config.clone()));
            Ok(())
        }
    }

    struct AutomatonTest {
        db: Arc<StoragePostgres>,
        automaton: PipelineAutomaton<MockRunner>,
        _follow_request_sender: Sender<FollowRequest>,
        received: Arc<std::sync::Mutex<Vec<(&'static str, serde_json::Value)>>>,
        provisioned_runtimes: Arc<std::sync::Mutex<Vec<RuntimeSelector>>>,
    }

    impl AutomatonTest {
        async fn desire_start(&self, initial: RuntimeDesiredStatus) {
            let automaton = &self.automaton;
            let pipeline = self
                .db
                .get_pipeline_by_id(automaton.tenant_id, automaton.pipeline_id)
                .await
                .unwrap();
            self.db
                .set_deployment_resources_desired_status_provisioned(
                    automaton.tenant_id,
                    &pipeline.name,
                    initial,
                    BootstrapConfig::default(),
                    true,
                )
                .await
                .unwrap();
        }

        async fn desire_stopped(&self) {
            let automaton = &self.automaton;
            let pipeline = self
                .db
                .get_pipeline_by_id(automaton.tenant_id, automaton.pipeline_id)
                .await
                .unwrap();
            self.db
                .set_deployment_resources_desired_status_stopped(
                    automaton.tenant_id,
                    &pipeline.name,
                )
                .await
                .unwrap();
        }

        async fn resources_status(&self) -> ResourcesStatus {
            let automaton = &self.automaton;
            self.db
                .get_pipeline_by_id(automaton.tenant_id, automaton.pipeline_id)
                .await
                .unwrap()
                .deployment_resources_status
        }

        async fn runtime_status(&self) -> Option<RuntimeStatus> {
            let automaton = &self.automaton;
            self.db
                .get_pipeline_by_id(automaton.tenant_id, automaton.pipeline_id)
                .await
                .unwrap()
                .deployment_runtime_status
        }

        async fn program_status(&self) -> ProgramStatus {
            let automaton = &self.automaton;
            self.db
                .get_pipeline_by_id(automaton.tenant_id, automaton.pipeline_id)
                .await
                .unwrap()
                .program_status
        }

        async fn deployment_error(&self) -> Option<ErrorResponse> {
            let automaton = &self.automaton;
            self.db
                .get_pipeline_by_id(automaton.tenant_id, automaton.pipeline_id)
                .await
                .unwrap()
                .deployment_error
        }

        async fn tick(&mut self) {
            self.automaton.do_run().await.unwrap();
        }

        /// Follows the pipeline log, starting with the lines it already has.
        async fn follow_log(&self) -> Receiver<FollowerMessage> {
            let (sender, receiver) = channel(1000);
            self._follow_request_sender
                .send(FollowRequest {
                    sender,
                    mode: FollowMode::Full,
                })
                .await
                .unwrap();
            receiver
        }

        async fn pipeline(&self) -> ExtendedPipelineDescr {
            let automaton = &self.automaton;
            self.db
                .get_pipeline_by_id(automaton.tenant_id, automaton.pipeline_id)
                .await
                .unwrap()
        }

        async fn tick_until(
            &mut self,
            resources_status: ResourcesStatus,
            storage_status: StorageStatus,
        ) {
            for _ in 0..10 {
                let pipeline = self.pipeline().await;
                if pipeline.deployment_resources_status == resources_status
                    && pipeline.storage_status == storage_status
                {
                    return;
                }
                self.tick().await;
            }
            panic!("did not reach {resources_status:?} with storage {storage_status:?}");
        }

        /// Adds an environment variable the current version reserves, as an older version could
        /// have stored it.
        async fn reserve_env_in(&self, column: &str) {
            let statement = format!(
                "UPDATE pipeline SET {column} = jsonb_set({column}::jsonb, '{{env}}', '{{\"RUST_LOG\": \"debug\"}}')::varchar WHERE id = $1"
            );
            self.db
                .pool
                .get()
                .await
                .unwrap()
                .execute(&statement, &[&self.automaton.pipeline_id.0])
                .await
                .unwrap();
        }

        async fn clear_storage(&self) {
            let automaton = &self.automaton;
            let name = self.pipeline().await.name;
            self.db
                .transit_storage_status_to_clearing_if_not_cleared(automaton.tenant_id, &name)
                .await
                .unwrap();
        }
    }

    async fn setup(
        db: Arc<StoragePostgres>,
        deployment_location: String,
        runtime_config: serde_json::Value,
        program_config: serde_json::Value,
        udf_rust: &str,
    ) -> AutomatonTest {
        // Create a pipeline and a corresponding automaton
        let tenant_id = TenantRecord::default().id;
        let pipeline_id = PipelineId(Uuid::now_v7());
        let _ = db
            .new_pipeline(
                tenant_id,
                pipeline_id.0,
                "v0",
                PipelineDescr {
                    name: "example1".to_string(),
                    description: "Description of example1".to_string(),
                    tags: vec![],
                    runtime_config,
                    program_code: "CREATE TABLE example1 ( col1 INT );".to_string(),
                    udf_rust: udf_rust.to_string(),
                    udf_toml: "".to_string(),
                    program_config,
                },
            )
            .await
            .unwrap();

        // Transition the pipeline program to success
        db.transit_program_status_to_compiling_sql(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();
        db.transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline_id,
            Version(1),
            &SqlCompilationInfo {
                exit_code: 0,
                messages: vec![],
            },
            &serde_json::to_value(ProgramInfo {
                schema: serde_json::to_value(ProgramSchema {
                    inputs: vec![],
                    outputs: vec![],
                })
                .unwrap(),
                main_rust: "".to_string(),
                udf_stubs: "".to_string(),
                input_connectors: Default::default(),
                output_connectors: Default::default(),
                circuit_ir: None,
                dataflow: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();
        db.transit_program_status_to_compiling_rust(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();
        db.transit_program_status_to_success(
            tenant_id,
            pipeline_id,
            Version(1),
            &RustCompilationInfo::from_process_output_streams(0, "".to_string(), "".to_string()),
            "not-used-program-binary-source-checksum",
            "not-used-program-binary-integrity-checksum",
            "not-used-program-info-integrity-checksum",
        )
        .await
        .unwrap();

        // Construct the automaton
        let (_follow_request_sender, follow_request_receiver) =
            channel::<FollowRequest>(MAXIMUM_OUTSTANDING_LOG_FOLLOW_REQUESTS);
        let (logs_sender, logs_receiver) =
            channel::<LogMessage>(MAXIMUM_OUTSTANDING_LOG_FOLLOW_REQUESTS);
        let logs_sender = LogsSender::new(logs_sender);
        let notifier = Arc::new(Notify::new());
        let client = reqwest::Client::new();

        // Extract host and port from mock server address to simulate the compiler service
        // for testing compilation artifact existence checks
        let (compiler_host, compiler_port) = deployment_location
            .as_str()
            .split_once(':')
            .map(|(host, port)| (host.to_string(), port.parse().unwrap_or(8085)))
            .unwrap_or_else(|| ("127.0.0.1".to_string(), 8085));

        let received = Arc::new(std::sync::Mutex::new(vec![]));
        let provisioned_runtimes = Arc::new(std::sync::Mutex::new(vec![]));
        let automaton = PipelineAutomaton::new(
            CommonConfig {
                platform_version: "v0".to_string(),
                bind_address: "127.0.0.1".to_string(),
                api_host: "127.0.0.1".to_string(),
                api_port: 8080,
                compiler_host,
                compiler_port,
                sql_compilation_timeout_secs: 120,
                runner_host: "127.0.0.1".to_string(),
                runner_port: 8089,
                http_workers: 1,
                unstable_features: None,
                fips: false,
                enable_https: false,
                https_tls_cert_path: None,
                https_tls_key_path: None,
                private_ca_cert_path: None,
                https_client_cert_path: None,
                https_client_key_path: None,
                require_client_certificates: false,
                pipeline_monitor_events_retention: 720,
                disable_cluster_monitor_resources: false,
                allow_rust_udfs: true,
            },
            pipeline_id,
            Some("test-pipeline".to_string()),
            tenant_id,
            db.clone(),
            notifier.clone(),
            client,
            MockRunner {
                deployment_location,
                received: received.clone(),
                provisioned_runtimes: provisioned_runtimes.clone(),
            },
            Duration::from_secs(1),
            follow_request_receiver,
            logs_sender,
            logs_receiver,
        );
        AutomatonTest {
            db: db.clone(),
            automaton,
            _follow_request_sender,
            received,
            provisioned_runtimes,
        }
    }

    struct MockEndpoint {
        http_method: String,
        path: String,
        response_code: u16,
        response_body: serde_json::Value,
    }

    impl MockEndpoint {
        fn new(
            http_method: &str,
            path: &str,
            response_code: u16,
            response_body: serde_json::Value,
        ) -> Self {
            Self {
                http_method: http_method.to_string(),
                path: path.to_string(),
                response_code,
                response_body,
            }
        }
    }

    /// Mocks for the server the provided endpoints.
    /// Prior mocked endpoints are cleared.
    async fn mock_endpoints(server: &mut MockServer, endpoints: Vec<MockEndpoint>) {
        server.reset().await;
        for endpoint in endpoints {
            let template =
                ResponseTemplate::new(endpoint.response_code).set_body_json(endpoint.response_body);
            Mock::given(method(
                http::Method::from_str(&endpoint.http_method).unwrap(),
            ))
            .and(path(endpoint.path))
            .respond_with(template)
            .mount(server)
            .await;
        }
    }

    #[cfg(feature = "postgresql_embedded")]
    type SetupResult = (MockServer, tempfile::TempDir, AutomatonTest);
    #[cfg(not(feature = "postgresql_embedded"))]
    type SetupResult = (MockServer, tokio_postgres::Config, AutomatonTest);

    async fn setup_complete() -> SetupResult {
        setup_complete_with(
            json!({}),
            json!({ "profile": "unoptimized", "cache": false }),
        )
        .await
    }

    async fn setup_complete_with(
        runtime_config: serde_json::Value,
        program_config: serde_json::Value,
    ) -> SetupResult {
        logging::init_logging("foo".into());
        let (db, temp_dir) = crate::db::test::setup_pg().await;
        let db = Arc::new(db);
        // Start a background HTTP server on a random local port
        let mock_server = MockServer::start().await;
        let addr = mock_server.address().to_string();
        (
            mock_server,
            temp_dir,
            setup(db.clone(), addr, runtime_config, program_config, "").await,
        )
    }

    fn artifacts_path(pipeline_id: PipelineId) -> String {
        format!(
            "/artifacts/{}/{}/{}/{}/{}",
            pipeline_id,
            1,
            "not-used-program-binary-source-checksum",
            "not-used-program-binary-integrity-checksum",
            "not-used-program-info-integrity-checksum",
        )
    }

    /// The Gen-2 engine does not support multihost pipelines yet: a Gen-2 pipeline
    /// with `runtime_config.hosts > 1` is refused at the provisioning gate, staying
    /// Stopped with a clear error rather than launching.
    #[tokio::test]
    #[rustfmt::skip]
    async fn gen2_multihost_refused_before_provisioning() {
        // Without the gate the runtime selector falls back to the platform runtime,
        // the pipeline is not a Gen-2 pipeline, and there is nothing to refuse.
        crate::enable_test_unstable_features();
        assert!(crate::has_unstable_feature("runtime_version"));

        let (mut server, _temp, mut test) = setup_complete_with(
            json!({ "hosts": 2 }),
            json!({ "runtime_version": "gen2", "profile": "unoptimized", "cache": false }),
        ).await;

        // Artifacts present so the flow reaches the provisioning gate. The Gen-2 engine
        // names the program info artifact by its own checksum and passes "none" for the
        // binary.
        let artifacts_path = format!(
            "/artifacts/{}/1/{}/none/{}",
            test.automaton.pipeline_id,
            "not-used-program-info-integrity-checksum",
            "not-used-program-info-integrity-checksum",
        );
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))]).await;

        test.desire_start(RuntimeDesiredStatus::Paused).await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        test.tick().await;

        // Refused: stays Stopped with the Gen-2 multihost error instead of provisioning.
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        let error = test.deployment_error().await.expect("a deployment error is set");
        assert!(
            error.message.contains("Gen-2 engine does not support multihost pipelines"),
            "unexpected error: {}", error.message
        );
    }

    /// A compiled pipeline with Rust UDFs stays stopped once the instance no longer allows them.
    #[tokio::test]
    #[rustfmt::skip]
    async fn rust_udfs_refused_before_provisioning() {
        logging::init_logging("foo".into());
        let (db, _temp_dir) = crate::db::test::setup_pg().await;
        let db = Arc::new(db);
        let mut server = MockServer::start().await;
        let mut test = setup(
            db, server.address().to_string(), json!({}),
            json!({ "profile": "unoptimized", "cache": false }), "pub fn f() {}",
        ).await;
        test.automaton.common_config.allow_rust_udfs = false;
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))]).await;

        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick().await;
        test.tick().await;

        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        assert!(test.provisioned_runtimes.lock().unwrap().is_empty());
        let error = test.deployment_error().await.expect("a deployment error is set");
        assert!(error.message.contains("Rust UDFs are not allowed"), "unexpected error: {}", error.message);
    }

    /// A program pinned to a Gen2 engine build hands that pin to the executor.
    #[tokio::test]
    #[rustfmt::skip]
    async fn gen2_engine_pin_reaches_provision() {
        crate::enable_test_unstable_features();
        let sha = "d0b45d8f87056c9d2c89c6f63b2531b0c5905f9b";
        let (mut server, _temp, mut test) = setup_complete_with(
            json!({}),
            json!({ "runtime_version": format!("gen2:{sha}"), "profile": "unoptimized", "cache": false }),
        ).await;
        let artifacts_path = format!(
            "/artifacts/{}/1/{}/none/{}",
            test.automaton.pipeline_id,
            "not-used-program-info-integrity-checksum",
            "not-used-program-info-integrity-checksum",
        );
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))]).await;

        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick().await;
        test.tick().await; // provision()
        assert_eq!(
            *test.provisioned_runtimes.lock().unwrap(),
            vec![RuntimeSelector::Gen2(Some(sha.to_string()))]
        );
    }

    #[tokio::test]
    #[rustfmt::skip]
    async fn starting() {
        let (mut server, _temp, mut test) = setup_complete().await;

        // Mock compiler artifacts check to succeed
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))]).await;

        test.desire_start(RuntimeDesiredStatus::Paused).await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioning);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await; // provision()
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioning);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await; // is_provisioned()
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioned);
        assert_eq!(test.runtime_status().await, Some(RuntimeStatus::Initializing));
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", "/status", 200, json!("Initializing"))]).await;
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioned);
        assert_eq!(test.runtime_status().await, Some(RuntimeStatus::Initializing));
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", "/status", 200, json!("Paused"))]).await;
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioned);
        assert_eq!(test.runtime_status().await, Some(RuntimeStatus::Paused));
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", "/status", 200, json!("Running"))]).await;
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioned);
        assert_eq!(test.runtime_status().await, Some(RuntimeStatus::Running));
        test.desire_stopped().await;
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopping);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        assert_eq!(test.runtime_status().await, None);
    }

    #[tokio::test]
    #[rustfmt::skip]
    async fn stop_provisioning() {
        let (mut server, _temp, mut test) = setup_complete().await;
        // Mock compiler artifacts check to succeed
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))]).await;
        test.desire_start(RuntimeDesiredStatus::Paused).await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioning);
        assert_eq!(test.runtime_status().await, None);
        test.desire_stopped().await;
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopping);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        assert_eq!(test.runtime_status().await, None);
    }

    /// `stop()` and `clear()` receive the stored deployment config, which is kept after stop and
    /// after storage is cleared, and a restart builds the same one again.
    #[tokio::test]
    async fn runner_receives_the_stored_deployment_config() {
        let (mut server, _temp, mut test) = setup_complete().await;
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(
            &mut server,
            vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))],
        )
        .await;
        assert_eq!(test.pipeline().await.deployment_config, None);

        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick_until(ResourcesStatus::Provisioning, StorageStatus::InUse)
            .await;
        let deployment_config = test.pipeline().await.deployment_config.unwrap();
        assert_ne!(deployment_config, test.pipeline().await.runtime_config);

        test.desire_stopped().await;
        test.tick_until(ResourcesStatus::Stopped, StorageStatus::InUse)
            .await;
        assert_eq!(
            test.pipeline().await.deployment_config.as_ref(),
            Some(&deployment_config)
        );

        test.clear_storage().await;
        test.tick_until(ResourcesStatus::Stopped, StorageStatus::Cleared)
            .await;
        assert_eq!(
            test.pipeline().await.deployment_config.as_ref(),
            Some(&deployment_config)
        );

        let received = test.received.lock().unwrap().clone();
        let names: Vec<_> = received.iter().map(|(name, _)| *name).collect();
        assert!(
            names.contains(&"stop") && names.contains(&"clear"),
            "{names:?}"
        );
        for (name, config) in &received {
            assert_eq!(config, &deployment_config, "{name}");
        }

        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick_until(ResourcesStatus::Provisioning, StorageStatus::InUse)
            .await;
        assert_eq!(
            test.pipeline().await.deployment_config,
            Some(deployment_config)
        );
    }

    /// Returns the `memory_max` of each `PATCH /dynamic_config` the mock pipeline received.
    async fn dynamic_config_patches(server: &MockServer) -> Vec<Option<ConfigSize>> {
        server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|request| request.url.path() == "/dynamic_config")
            .map(|request| {
                assert_eq!(request.method, http::Method::PATCH);
                request
                    .body_json::<feldera_types::config::DynamicConfig>()
                    .unwrap()
                    .resources
                    .memory_max
            })
            .collect()
    }

    /// The pipeline gets the deployment's `memory_max` whenever the value in its status differs:
    /// after a resize, and after its process starts again with its old value, even if no poll saw
    /// it initializing. Nothing is sent while the deployment sets no `memory_max`, for a CPU-only
    /// resize, or while the pipeline reports no `memory_max`. A failed `PATCH` is sent again on the
    /// next poll.
    #[tokio::test]
    async fn resize_reconciles_the_pipeline_dynamic_config() {
        let (mut server, _temp, mut test) = setup_complete().await;
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(
            &mut server,
            vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))],
        )
        .await;
        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick_until(ResourcesStatus::Provisioned, StorageStatus::InUse)
            .await;
        let (db, tenant_id, pipeline_id) = (
            test.db.clone(),
            test.automaton.tenant_id,
            test.automaton.pipeline_id,
        );
        let resize = |field: &'static str, value: serde_json::Value| {
            let db = db.clone();
            async move {
                let pipeline = db.get_pipeline_by_id(tenant_id, pipeline_id).await.unwrap();
                let mut resized = pipeline.deployment_config.unwrap();
                resized["resources"][field] = value;
                db.pool
                    .get()
                    .await
                    .unwrap()
                    .execute(
                        "UPDATE pipeline SET deployment_config = $1 WHERE id = $2",
                        &[&resized.to_string(), &pipeline_id.0],
                    )
                    .await
                    .unwrap();
            }
        };
        // A pipeline whose status reports `memory_max`, and that answers
        // `PATCH /dynamic_config` with `patch_code`.
        let mock_pipeline = |memory_max: Option<ConfigSize>, patch_code: u16| {
            vec![
                MockEndpoint::new(
                    "GET",
                    "/status",
                    200,
                    json!({
                        "runtime_status": "Paused",
                        "runtime_status_details": {"memory_max": memory_max},
                        "runtime_desired_status": "Paused",
                        "storage_status_details": null,
                    }),
                ),
                MockEndpoint::new("PATCH", "/dynamic_config", patch_code, json!({})),
            ]
        };
        let mb_4000 = ConfigSize::from_mb(4_000);
        let mb_16000 = ConfigSize::from_mb(16_000);

        // The deployment sets no `memory_max`, so nothing is sent, even though the pipeline
        // reports the `memory_max` it derived from the available memory.
        mock_endpoints(&mut server, mock_pipeline(Some(mb_16000), 200)).await;
        test.tick().await;
        assert_eq!(dynamic_config_patches(&server).await, vec![]);

        // CPU means nothing to the pipeline, so a CPU-only resize sends nothing.
        resize("cpu_cores_max", json!(16.0)).await;
        test.tick().await;
        assert_eq!(dynamic_config_patches(&server).await, vec![]);

        // A resize is sent until the pipeline reports it.
        resize("memory_max", json!(mb_4000)).await;
        test.tick().await;
        assert_eq!(dynamic_config_patches(&server).await, vec![Some(mb_4000)]);
        mock_endpoints(&mut server, mock_pipeline(Some(mb_4000), 200)).await;
        test.tick().await;
        assert_eq!(dynamic_config_patches(&server).await, vec![]);

        // A process that started again reports its old value and gets the resize again.
        mock_endpoints(&mut server, mock_pipeline(Some(mb_16000), 200)).await;
        test.tick().await;
        assert_eq!(dynamic_config_patches(&server).await, vec![Some(mb_4000)]);

        // A failed `PATCH` is sent again on the next poll.
        mock_endpoints(&mut server, mock_pipeline(Some(mb_16000), 503)).await;
        test.tick().await;
        test.tick().await;
        assert_eq!(
            dynamic_config_patches(&server).await,
            vec![Some(mb_4000), Some(mb_4000)]
        );

        // A pipeline that reports no `memory_max`, for example while it initializes, gets no
        // `PATCH`.
        mock_endpoints(&mut server, mock_pipeline(None, 200)).await;
        test.tick().await;
        assert_eq!(dynamic_config_patches(&server).await, vec![]);
    }

    /// A resize stored in the deployment config is kept by a restart and reset once storage is
    /// cleared.
    #[tokio::test]
    async fn restart_keeps_a_resize_until_storage_is_cleared() {
        let (mut server, _temp, mut test) = setup_complete().await;
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(
            &mut server,
            vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))],
        )
        .await;
        let cpu_cores_min = |test_pipeline: &ExtendedPipelineDescr| {
            test_pipeline.deployment_config.as_ref().unwrap()["resources"]["cpu_cores_min"].clone()
        };

        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick_until(ResourcesStatus::Provisioning, StorageStatus::InUse)
            .await;
        let initial = cpu_cores_min(&test.pipeline().await);
        let mut resized = test.pipeline().await.deployment_config.unwrap();
        resized["resources"]["cpu_cores_min"] = json!(0.25);
        test.db
            .pool
            .get()
            .await
            .unwrap()
            .execute(
                "UPDATE pipeline SET deployment_config = $1 WHERE id = $2",
                &[&resized.to_string(), &test.automaton.pipeline_id.0],
            )
            .await
            .unwrap();

        test.desire_stopped().await;
        test.tick_until(ResourcesStatus::Stopped, StorageStatus::InUse)
            .await;
        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick_until(ResourcesStatus::Provisioning, StorageStatus::InUse)
            .await;
        assert_eq!(cpu_cores_min(&test.pipeline().await), json!(0.25));

        test.desire_stopped().await;
        test.tick_until(ResourcesStatus::Stopped, StorageStatus::InUse)
            .await;
        test.clear_storage().await;
        test.tick_until(ResourcesStatus::Stopped, StorageStatus::Cleared)
            .await;
        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick_until(ResourcesStatus::Provisioning, StorageStatus::InUse)
            .await;
        assert_eq!(cpu_cores_min(&test.pipeline().await), initial);
    }

    /// Without a stored deployment config, `stop()` and `clear()` receive the runtime config
    /// instead of blocking the pipeline in `Stopping` or `Clearing`.
    #[tokio::test]
    async fn stop_and_clear_fall_back_to_the_runtime_config() {
        let (mut server, _temp, mut test) = setup_complete().await;
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(
            &mut server,
            vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))],
        )
        .await;
        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick_until(ResourcesStatus::Provisioning, StorageStatus::InUse)
            .await;
        test.db
            .pool
            .get()
            .await
            .unwrap()
            .execute(
                "UPDATE pipeline SET deployment_config = NULL WHERE id = $1",
                &[&test.automaton.pipeline_id.0],
            )
            .await
            .unwrap();

        test.desire_stopped().await;
        test.tick_until(ResourcesStatus::Stopped, StorageStatus::InUse)
            .await;
        test.clear_storage().await;
        test.tick_until(ResourcesStatus::Stopped, StorageStatus::Cleared)
            .await;

        let runtime_config = test.pipeline().await.runtime_config;
        let received = test.received.lock().unwrap().clone();
        assert!(
            received.contains(&("stop", runtime_config.clone())),
            "{received:?}"
        );
        assert!(
            received.contains(&("clear", runtime_config)),
            "{received:?}"
        );
    }

    /// A stored deployment config that the current version rejects does not block stopping.
    #[tokio::test]
    async fn invalid_stored_deployment_config_does_not_block_stopping() {
        let (mut server, _temp, mut test) = setup_complete().await;
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(
            &mut server,
            vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))],
        )
        .await;
        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick_until(ResourcesStatus::Provisioning, StorageStatus::InUse)
            .await;
        test.desire_stopped().await;
        test.tick_until(ResourcesStatus::Stopping, StorageStatus::InUse)
            .await;
        test.reserve_env_in("deployment_config").await;
        test.tick_until(ResourcesStatus::Stopped, StorageStatus::InUse)
            .await;
    }

    /// A stored deployment config that the current version rejects does not hide why a start
    /// failed.
    #[tokio::test]
    async fn invalid_stored_deployment_config_does_not_hide_start_error() {
        let (mut server, _temp, mut test) = setup_complete().await;
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(
            &mut server,
            vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))],
        )
        .await;
        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick_until(ResourcesStatus::Provisioning, StorageStatus::InUse)
            .await;
        test.desire_stopped().await;
        test.tick_until(ResourcesStatus::Stopped, StorageStatus::InUse)
            .await;
        test.reserve_env_in("deployment_config").await;
        test.reserve_env_in("runtime_config").await;

        test.desire_start(RuntimeDesiredStatus::Paused).await;
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        let error = test
            .deployment_error()
            .await
            .expect("the start error is recorded");
        assert!(error.message.contains("RUST_LOG"), "{}", error.message);
    }

    #[tokio::test]
    #[rustfmt::skip]
    async fn stop_initializing() {
        let (mut server, _temp, mut test) = setup_complete().await;
        // Mock compiler artifacts check to succeed
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))]).await;
        test.desire_start(RuntimeDesiredStatus::Paused).await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioning);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await; // provision()
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioning);
        assert_eq!(test.runtime_status().await, None);
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", "/status", 200, json!("Initializing"))]).await;
        test.tick().await; // is_provisioned()
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioned);
        assert_eq!(test.runtime_status().await, Some(RuntimeStatus::Initializing));
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", "/status", 200, json!("Paused"))]).await;
        test.desire_stopped().await;
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopping);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        assert_eq!(test.runtime_status().await, None);
    }

    #[tokio::test]
    #[rustfmt::skip]
    async fn detecting_suspended() {
        let (mut server, _temp, mut test) = setup_complete().await;
        // Mock compiler artifacts check to succeed
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", &artifacts_path, 200, json!({}))]).await;
        test.desire_start(RuntimeDesiredStatus::Paused).await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioning);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await; // provision()
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioning);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await; // is_provisioned()
        assert_eq!(test.resources_status().await, ResourcesStatus::Provisioned);
        assert_eq!(test.runtime_status().await, Some(RuntimeStatus::Initializing));
        mock_endpoints(&mut server, vec![MockEndpoint::new("GET", "/status", 200, json!({
            "runtime_status": "Suspended",
            "runtime_status_details": "",
            "runtime_desired_status": "Suspended",
            "storage_status_details": {
                "checkpoints": []
            },
        }))]).await;
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopping);
        assert_eq!(test.runtime_status().await, None);
        test.tick().await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        assert_eq!(test.runtime_status().await, None);
    }

    #[tokio::test]
    #[rustfmt::skip]
    async fn missing_artifacts_sets_pending() {
        let (mut server, _temp, mut test) = setup_complete().await;

        // Mock compiler artifacts check to fail with detailed body
        let artifacts_path = artifacts_path(test.automaton.pipeline_id);
        mock_endpoints(&mut server, vec![MockEndpoint::new(
            "GET",
            &artifacts_path,
            404,
            json!({
                "message": "Binary or program info not found",
                "binary_exists": false,
                "program_info_exists": false,
            }),
        )]).await;

        // Desire start; first tick should see missing artifacts, set program status to Pending
        test.desire_start(RuntimeDesiredStatus::Paused).await;
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        assert_eq!(test.runtime_status().await, None);
        assert_eq!(test.program_status().await, ProgramStatus::Success);

        test.tick().await; // artifact check + Pending transition

        // Remains Stopped and program status becomes Pending
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);
        assert_eq!(test.program_status().await, ProgramStatus::Pending);


        test.tick().await;
        // Remains Stopped as program is still Pending
        assert_eq!(test.resources_status().await, ResourcesStatus::Stopped);

    }

    /// Returns the lines that arrive on `follower` until it is quiet for 500 ms.
    async fn read_log_until_quiet(follower: &mut Receiver<FollowerMessage>) -> Vec<String> {
        let mut lines = Vec::new();
        while let Ok(Some(message)) =
            tokio::time::timeout(Duration::from_millis(500), follower.recv()).await
        {
            if let FollowerMessage::Line(line) = message {
                lines.push(line);
            }
        }
        lines
    }

    /// A cycle that takes at least the threshold tells the pipeline log why a
    /// status change can be delayed, with the time of each part of the cycle.
    #[tokio::test]
    async fn slow_cycle_is_logged() {
        let (_server, _temp, mut test) = setup_complete().await;
        test.automaton.slow_cycle_threshold = Duration::ZERO;
        let mut follower = test.follow_log().await;
        test.tick().await;

        let lines = read_log_until_quiet(&mut follower).await;
        let warning = lines
            .iter()
            .find(|line| line.contains("The control plane took"))
            .unwrap_or_else(|| panic!("no slow cycle warning in {lines:?}"));
        assert!(warning.contains("WARN"), "{warning}");
        assert!(
            warning.contains("so a status change such as a stop can be delayed (database read "),
            "{warning}"
        );
        assert!(warning.contains(", pipeline operations "), "{warning}");
        assert!(warning.contains(", database write "), "{warning}");
    }

    /// A cycle under the threshold logs nothing about its time.
    #[tokio::test]
    async fn fast_cycle_is_not_logged() {
        let (_server, _temp, mut test) = setup_complete().await;
        let mut follower = test.follow_log().await;
        test.tick().await;

        let lines = read_log_until_quiet(&mut follower).await;
        assert!(
            !lines
                .iter()
                .any(|line| line.contains("The control plane took")),
            "{lines:?}"
        );
    }
}
