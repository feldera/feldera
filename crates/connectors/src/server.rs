use crate::adhoc::set_snapshot;
use crate::controller::{
    CompletionToken, ConsistentSnapshot, ControllerBuilder, TransactionToCommit,
};
use crate::engine::{
    CircuitFactory, Engine, JsonProfileChunks, OpenStorageFn, PipelineStorage, ProgramLoader,
};
use crate::format::csv::CsvOutputFormat;
use crate::format::get_input_format;
use crate::format::json::JsonOutputFormat;
use crate::panic::enable_counting_panics;
use crate::server::metrics::{
    JsonFormatter, LabelStack, MetricsFormatter, MetricsWriter, PrometheusFormatter,
};
use crate::transport::http::HttpOutputFormat;
use crate::util::{
    LongOperationWarning, RateLimitCheckResult, TokenBucketRateLimiter,
    missing_pipeline_identity_message,
};
use crate::{
    Controller, ControllerError, FormatConfig, InputEndpointConfig, OutputEndpoint,
    OutputEndpointConfig, PipelineConfig, TransportInputEndpoint,
    adhoc::{adhoc_websocket, stream_adhoc_result},
    controller::ConnectorConfig,
    ensure_default_crypto_provider,
    samply::{SamplyProfile, SamplyState, SamplyStatus},
    transport::http::{
        HttpInputEndpoint, HttpInputTransport, HttpOutputEndpoint, HttpOutputTransport,
        RequestMetadata,
    },
};
use crate::{ControllerStatus, dyn_event};
use actix_web::HttpResponseBuilder;
use actix_web::body::MessageBody;
use actix_web::dev::Service;
use actix_web::http::KeepAlive;
use actix_web::{
    App, Error as ActixError, HttpRequest, HttpResponse, HttpServer, Responder, ResponseError,
    dev::{ServiceFactory, ServiceRequest, ServiceResponse},
    get,
    http::StatusCode,
    http::header,
    middleware::{Compress, Condition, Next, from_fn},
    patch, post, rt,
    web::{self, Data as WebData, Payload, Query},
};
use arrow::ipc::writer::StreamWriter;
use async_stream;
use bytes::Bytes;
use clap::Parser;
use colored::Colorize;
use feldera_adapterlib::PipelineState;
use feldera_adapterlib::errors::controller::ConfigError;
use feldera_datetime::rfc3339::Fraction;
use feldera_datetime::{DateTime, OffsetDateTime};
use feldera_mtls::{Caller, PipelineClientAuth, PipelinePeerTls};
use feldera_observability as observability;
use feldera_observability::json_logging::init_pipeline_logging_with_redaction;
use feldera_observability::log_redaction::LineRedactor;
use feldera_types::adapter_stats::{
    EndpointErrorStats, InputEndpointErrorMetrics, OutputEndpointErrorMetrics,
    PipelineStatsErrorsResponse,
};
use feldera_types::checkpoint::{
    CheckpointFailure, CheckpointPullStatus, CheckpointResponse, CheckpointStatus,
    CheckpointStatusQuery, CheckpointSyncFailure, CheckpointSyncResponse, CheckpointSyncStatus,
    HostInfo, RemoteMultihostCheckpoint,
};
use feldera_types::circuit::Layout;
use feldera_types::completion_token::{
    CompletionStatusArgs, CompletionStatusResponse, CompletionTokenResponse,
};
use feldera_types::config::{
    DynamicConfig, PipelineIdentity, SyncConfig, ignored::ignored_settings,
};
use feldera_types::constants::USER_DATA_LOG_TARGET;
use feldera_types::coordination::{
    AdHocScan, CheckpointOutputAssignment, CheckpointOutputAssignmentQuery, CoordinationActivate,
    CoordinationCapabilities, CoordinationStatus, CoordinationStatusQuery, DistributableOutput,
    InputChoices, Labels, OutputPartReport, RestartArgs, Step, StepRequest,
};
use feldera_types::error::{DetailedError, log_debug_detail};
use feldera_types::format::json::JsonEncoderConfig;
use feldera_types::log_debug_data;
use feldera_types::pipeline_diff::PipelineDiff;
use feldera_types::query_params::{
    ActivateParams, ApproveParameters, CommitTransactionParams, MetricsFormat, MetricsParameters,
    SamplyProfileGetParams, SamplyProfileParams, StatsParams,
};
use feldera_types::runtime_status::{
    BootstrapConfig, BootstrapPolicy, ConnectorStats, ExtendedRuntimeStatus,
    ExtendedRuntimeStatusError, RuntimeDesiredStatus, RuntimeStatus, RuntimeStatusDetails,
    StorageStatusDetails,
};
use feldera_types::secret_redaction::{SecretRedactor, secret_redactor};
use feldera_types::size::ConfigSize;
use feldera_types::suspend::{SuspendError, SuspendableResponse};
use feldera_types::time_series::TimeSeries;
use feldera_types::transaction::ConcurrentBootstrapPhase;
use feldera_types::transport::http::HttpOutputConfig;
use feldera_types::{
    checkpoint::CheckpointMetadata, config::TransportConfig, transport::http::HttpInputConfig,
};
use feldera_types::{query::AdhocQueryArgs, transport::http::SERVER_PORT_FILE};
use futures::StreamExt;
use futures::stream::unfold;
use futures_util::FutureExt;
use futures_util::stream::once;
use jiff::{SignedDuration, Timestamp};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::cell::RefCell;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::convert::Infallible;
use std::hash::{BuildHasherDefault, DefaultHasher, Hash, Hasher};
use std::mem::take;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{MutexGuard, OnceLock};
use std::time::{Duration, Instant};
use std::{
    borrow::Cow,
    net::TcpListener,
    sync::{Arc, Mutex, Weak},
    thread,
};
use tokio::spawn;
use tokio::sync::Notify;
use tokio::task::spawn_blocking;
use tokio::time::{sleep, timeout};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::WatchStream;
use tracing::{Instrument, Level, debug, error, info, info_span, warn};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

pub mod error;
pub mod metrics;

#[cfg(target_family = "unix")]
mod stack_overflow_backtrace;

pub use self::error::{ErrorResponse, MAX_REPORTED_PARSE_ERRORS, PipelineError};

#[derive(Debug, Clone, Default)]
pub enum InitializationState {
    #[default]
    Starting,
    DownloadingCheckpoint,
    Standby,
    AwaitingApproval(Box<PipelineDiff>),
}

/// Tracks the health of the pipeline.
///
/// Enables the server to report the state of the pipeline while it is
/// initializing, when it has failed to initialize, failed, or been suspended.
#[derive(Clone)]
pub enum PipelinePhase {
    /// Initialization in progress.
    Initializing(InitializationState),
    /// Initialization has failed.
    InitializationError(Arc<ControllerError>),

    /// Initialization completed successfully.  Current state of the
    /// pipeline can be read using `controller.status()`.
    InitializationComplete,

    /// Pipeline encountered a fatal error.
    Failed(Arc<ControllerError>),

    /// Pipeline was successfully suspended to storage.
    Suspended,
}

impl PipelinePhase {
    fn is_awaiting_approval(&self) -> bool {
        matches!(
            self,
            PipelinePhase::Initializing(InitializationState::AwaitingApproval(_))
        )
    }

    /// True if the pipeline never leaves this phase: it has failed or has been
    /// suspended, and either way it never runs again.
    fn is_terminal(&self) -> bool {
        match self {
            PipelinePhase::InitializationError(_)
            | PipelinePhase::Failed(_)
            | PipelinePhase::Suspended => true,
            PipelinePhase::Initializing(_) | PipelinePhase::InitializationComplete => false,
        }
    }
}

#[derive(Clone, Debug, Default)]
struct CheckpointState {
    /// Sequence number for the next checkpoint request.
    next_seq: u64,

    /// The UUID of the last checkpoint.
    last_checkpoint: Option<Uuid>,

    /// Status to report to user (success/failure only; `activity` is computed
    /// live from the watch channel).
    status: CheckpointStatus,
}

impl CheckpointState {
    /// Returns the sequence number to use for the next checkpoint request and
    /// records it as the in-flight checkpoint.
    fn next_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    /// Updates the state for completion of the checkpoint request with sequence
    /// number `seq` with status `result`.
    fn completed(
        &mut self,
        seq: u64,
        result: Result<Option<CheckpointMetadata>, Arc<ControllerError>>,
    ) {
        match result {
            Ok(chk) => {
                self.last_checkpoint = chk.map(|c| c.uuid);
                if self.status.success.is_none_or(|success| success < seq) {
                    self.status.success = Some(seq);
                }
            }
            Err(error) => {
                if self
                    .status
                    .failure
                    .as_ref()
                    .is_none_or(|cf| cf.sequence_number < seq)
                {
                    self.status.failure = Some(CheckpointFailure {
                        sequence_number: seq,
                        error: error.to_string(),
                        failed_at: Timestamp::now(),
                    });
                }
            }
        }
    }
}

pub(crate) struct ServerState {
    /// The other locks in this structure nest inside `desired_status`.
    desired_status: Mutex<RuntimeDesiredStatus>,

    /// Bootstrap configuration.
    bootstrap_config: Mutex<BootstrapConfig>,

    /// Notified when `desired_status` or `phase` changes.
    desired_status_change: Arc<Notify>,

    /// Leaf lock (no more locks may be taken while holding it).
    ///
    /// Use `controller()`, `phase()` and the [Lifecycle] transitions to
    /// access.
    ///
    /// This lock is only held momentarily.
    lifecycle: Mutex<Lifecycle>,

    /// Leaf lock.
    checkpoint_state: Mutex<CheckpointState>,

    /// Leaf lock.
    sync_checkpoint_status: Mutex<CheckpointSyncStatus>,

    /// Leaf lock.
    /// Samply profiling state.
    samply_state: Arc<Mutex<SamplyState>>,

    /// Deployment ID.
    ///
    /// This comes from [ServerArgs].  It remains unchanged across automatic
    /// restarts.
    deployment_id: Uuid,

    /// Identity of this pipeline (system name + given name).
    ///
    /// Used by the `/coordination/checkpoint/pull` endpoint to identify the
    /// pipeline when checking S3 bucket ownership.  `None` when the pipeline has
    /// no system-assigned name.
    pipeline_identity: Option<PipelineIdentity>,

    /// Incarnation UUID.
    ///
    /// This is randomly generated each time the process starts.
    incarnation_uuid: Uuid,

    metadata: String,

    /// The pipeline's storage, if it has any.
    storage: Option<Arc<dyn PipelineStorage>>,

    /// Sync configuration, extracted from the storage backend at startup.
    ///
    /// Used by the `/coordination/checkpoint/pull` endpoint to pull checkpoints
    /// from object storage on behalf of the multihost coordinator.
    sync_config: Option<SyncConfig>,

    /// Host identity of this pod within a multihost pipeline, derived from
    /// `--host-id` and `config.global.hosts` at startup.  `None` for solo
    /// pipelines.
    host_info: Option<HostInfo>,

    /// The most recent background checkpoint pull.
    pull_state: Mutex<PullState>,

    // rate limiter based on tags
    // NOTE: we assume that there are a finite small number
    // of tags, so using String is fine.
    rate_limiter: TokenBucketRateLimiter<String>,

    /// Whether a multihost coordinator drives this pipeline, so that the server serves the
    /// `/coordination` routes. Only a host of a multihost pipeline starts with the desired
    /// status [RuntimeDesiredStatus::Coordination].
    has_coordinator: bool,

    coordination_activate: Mutex<Option<CoordinationActivate>>,

    /// The output connectors that this host can run as distributed connectors, which it
    /// reports to the coordinator (see [CoordinationStatus::distributable_outputs]).  Set once,
    /// from the pipeline configuration, at startup.
    distributable_outputs: OnceLock<BTreeMap<String, DistributableOutput>>,

    /// Leaf lock.
    ///
    /// The values that this host's distributed input connectors chose for all
    /// the hosts to use, once the connectors have initialized.  This is set
    /// before initialization completes, because completing it needs the other
    /// hosts, which the coordinator activates only after it reads this.
    input_choices: Mutex<Option<BTreeMap<String, serde_json::Value>>>,

    /// Current collection of leases.
    leases: Mutex<HashMap<Step, Lease>>,

    /// What `POST /testing/load` needs to replace the program; set from
    /// `--enable-program-load`.
    program_load: OnceLock<ProgramLoad>,

    /// Counts the programs loaded into this process.  Per-program caches and the
    /// controller's error callback compare against it, so nothing from a
    /// replaced program reaches the current one.  Changes only while `lifecycle`
    /// is locked, together with the phase; readers that need the two to agree
    /// read it under that lock.
    program_generation: AtomicU64,
}

/// What `POST /testing/load` needs to replace the running program.
struct ProgramLoad {
    /// Builds the circuit of a program that a request sends.
    loader: Box<dyn ProgramLoader>,

    /// Opens the storage of a loaded program's controller.
    open_storage: OpenStorageFn,
}

/// Pipeline phase + controller.
///
/// `controller` and `phase` answer one question between them, so they are
/// guarded together: several threads publish them concurrently, and updating
/// them separately lets an observer see a pair that never legitimately occurs.
///
/// Every transition that changes both fields does so in one critical section
/// (see [`ServerState::complete_initialization`], [`ServerState::fail`] and
/// [`ServerState::suspended`]), so the pair is always consistent and
/// [`ServerState::lifecycle`] can read it without coordinating with the writers.
#[derive(Clone)]
struct Lifecycle {
    /// Tracks the health of the pipeline.
    phase: PipelinePhase,

    /// The controller, once initialization has produced one and before a
    /// failure or a suspend has deallocated it.
    controller: Option<Controller>,
}

impl Lifecycle {
    /// Records `phase`, unless a terminal phase was already recorded: the first
    /// terminal phase is final (see [`PipelinePhase::is_terminal`]), because a
    /// thread that reports a later phase is not necessarily better informed.
    ///
    /// Returns whether the phase was recorded.
    fn set_phase(&mut self, phase: PipelinePhase) -> bool {
        if self.phase.is_terminal() {
            return false;
        }
        self.phase = phase;
        true
    }
}

/// Leases on snapshots of particular steps.
///
/// A lease gives the coordinator the ability to read tables within a step with
/// `/coordination/adhoc/scan`, to enable multihost ad-hoc queries.
struct Lease {
    /// Number of leaseholders (usually 1).
    reference_count: usize,

    /// The snapshot held by the lease.
    snapshot: ConsistentSnapshot,
}

impl ServerState {
    #[allow(clippy::too_many_arguments)]
    fn new(
        phase: PipelinePhase,
        md: String,
        desired_status: RuntimeDesiredStatus,
        bootstrap_config: BootstrapConfig,
        deployment_id: Uuid,
        pipeline_identity: Option<PipelineIdentity>,
        storage: Option<Arc<dyn PipelineStorage>>,
        sync_config: Option<SyncConfig>,
        host_info: Option<HostInfo>,
    ) -> Self {
        // Max 10 errors per minute
        let rate_limiter = TokenBucketRateLimiter::new(10, Duration::from_secs(60));
        Self {
            lifecycle: Mutex::new(Lifecycle {
                phase,
                controller: None,
            }),
            desired_status_change: Arc::default(),
            metadata: md,
            checkpoint_state: Default::default(),
            sync_checkpoint_status: Default::default(),
            desired_status: Mutex::new(desired_status),
            bootstrap_config: Mutex::new(bootstrap_config),
            deployment_id,
            pipeline_identity,
            storage,
            sync_config,
            host_info,
            pull_state: Default::default(),
            rate_limiter,
            samply_state: Default::default(),
            has_coordinator: desired_status == RuntimeDesiredStatus::Coordination,
            coordination_activate: Default::default(),
            distributable_outputs: OnceLock::new(),
            input_choices: Default::default(),
            leases: Default::default(),
            incarnation_uuid: Uuid::now_v7(),
            program_load: OnceLock::new(),
            program_generation: AtomicU64::new(0),
        }
    }

    /// The state of a pipeline that failed to initialize. A host of a multihost pipeline
    /// (`has_coordinator`) keeps its `/coordination` routes, so the coordinator sees the error.
    fn for_error(error: ControllerError, deployment_id: Uuid, has_coordinator: bool) -> Self {
        let state = Self::new(
            PipelinePhase::InitializationError(Arc::new(error)),
            String::default(),
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::default(),
            deployment_id,
            None,
            None,
            None,
            None,
        );
        Self {
            has_coordinator,
            ..state
        }
    }

    /// Generate an appropriate error when the controller is `None`, which can
    /// mean that the pipeline is initializing, failed to initialize, has been
    /// shut down or failed.
    ///
    /// Takes `phase` rather than reading it, because the callers hold the
    /// `runtime` lock and it is not reentrant.
    fn missing_controller_error(phase: &PipelinePhase) -> PipelineError {
        match phase {
            PipelinePhase::Initializing(_) => PipelineError::Initializing,
            PipelinePhase::InitializationError(e) => {
                PipelineError::InitializationError { error: e.clone() }
            }
            PipelinePhase::InitializationComplete => PipelineError::Terminating,
            PipelinePhase::Failed(e) => PipelineError::ControllerError { error: e.clone() },
            PipelinePhase::Suspended => PipelineError::Suspended,
        }
    }

    /// Replaces `e` with a missing controller error if the controller is not set.
    ///
    /// Some endpoints can fail due to a panic that happens while the endpoint was running.
    /// This function checks for this situation  and returns a missing controller error
    /// instead of `e`.
    fn maybe_missing_controller_error(&self, e: ControllerError) -> PipelineError {
        match self.controller() {
            Err(missing_controller_error) => missing_controller_error,
            _ => e.into(),
        }
    }

    /// Grabs a clone of the controller, or an error if there isn't one.
    fn controller(&self) -> Result<Controller, PipelineError> {
        let lifecycle = self.lifecycle.lock().unwrap();
        lifecycle
            .controller
            .clone()
            .ok_or_else(|| Self::missing_controller_error(&lifecycle.phase))
    }

    /// Reads the phase and the controller together, so the caller sees a
    /// consistent pair.
    fn lifecycle(&self) -> Lifecycle {
        self.lifecycle.lock().unwrap().clone()
    }

    /// Publishes `controller` as the result of a successful initialization.
    ///
    /// Hands `controller` back without publishing it if the pipeline has already
    /// reached a terminal phase, which happens when the circuit thread reports a
    /// fatal error while `do_bootstrap` is still finishing: the circuit thread
    /// reports that initialization is complete and then starts stepping the
    /// circuit right away (see `CircuitThread::run`).  Publishing a controller
    /// that a failure has already invalidated would claim the pipeline is
    /// runnable when it is not, and the caller owns stopping the circuit that
    /// controller belongs to, because nothing else can reach it any more.
    fn complete_initialization(&self, controller: Controller) -> Result<(), Controller> {
        let published = {
            let mut lifecycle = self.lifecycle.lock().unwrap();
            if lifecycle.set_phase(PipelinePhase::InitializationComplete) {
                lifecycle.controller = Some(controller);
                Ok(())
            } else {
                Err(controller)
            }
        };
        if published.is_ok() {
            self.desired_status_change.notify_waiters();
        }
        published
    }

    /// Records that the pipeline running program `generation` failed with
    /// `error`, and returns the controller to stop if one was still allocated.
    ///
    /// Recording the failure and deallocating the controller in one step keeps
    /// `/status` from ever seeing a failed pipeline that still advertises a
    /// controller, or a controller-less pipeline that still advertises
    /// [`PipelinePhase::InitializationComplete`].
    ///
    /// An error from a program that `/testing/load` has replaced changes
    /// nothing.  The generation is checked under the `lifecycle` lock, which
    /// [`ServerState::reset_for_program_load`] also holds while it moves to the
    /// next program, so a late error cannot fail its replacement.
    fn fail(&self, generation: u64, error: Arc<ControllerError>) -> Option<Controller> {
        let (recorded, controller) = {
            let mut lifecycle = self.lifecycle.lock().unwrap();
            if self.program_generation() != generation {
                return None;
            }
            let recorded = lifecycle.set_phase(PipelinePhase::Failed(error));
            (recorded, lifecycle.controller.take())
        };
        if recorded {
            self.desired_status_change.notify_waiters();
        }
        controller
    }

    /// Records the outcome of a suspend, and returns the controller to stop if
    /// one was still allocated.
    ///
    /// `error` is the suspend's own failure, if it had one.  A pipeline that
    /// already failed keeps that failure: a suspend gives up waiting for a
    /// controller as soon as the phase turns terminal, so it arrives here with
    /// nothing of its own to report even though no checkpoint was written.
    fn suspended(&self, error: Option<Arc<ControllerError>>) -> Option<Controller> {
        let phase = match error {
            Some(error) => PipelinePhase::Failed(error),
            None => PipelinePhase::Suspended,
        };
        let (recorded, controller) = {
            let mut lifecycle = self.lifecycle.lock().unwrap();
            let recorded = lifecycle.set_phase(phase);
            (recorded, lifecycle.controller.take())
        };
        if recorded {
            self.desired_status_change.notify_waiters();
        }
        controller
    }

    /// Deallocates the controller without recording why, so that a test can
    /// simulate a pipeline process dying without reporting anything.
    ///
    /// Production code deallocates the controller only as part of recording a
    /// terminal phase, which is what keeps the two consistent; see
    /// [`Lifecycle`].
    #[cfg(any(test, feature = "testing"))]
    fn abandon_controller(&self) -> Option<Controller> {
        self.lifecycle.lock().unwrap().controller.take()
    }

    /// Lets `POST /testing/load` replace the program, with programs that `loader`
    /// builds and controllers that open their storage with `open_storage`.
    /// Only the first call has an effect.
    fn enable_program_load(&self, loader: Box<dyn ProgramLoader>, open_storage: OpenStorageFn) {
        let _ = self.program_load.set(ProgramLoad {
            loader,
            open_storage,
        });
    }

    /// Discards the current program so that `/testing/load` can bootstrap
    /// another one, and returns the controller to stop if one was allocated.
    ///
    /// This is the only transition that leaves a terminal phase: loading a new
    /// program starts a new pipeline in the same process.  It refuses while an
    /// initialization is in flight, because that bootstrap thread would publish
    /// its controller over the new program.
    fn reset_for_program_load(&self) -> Result<Option<Controller>, PipelineError> {
        let mut desired_status = self.desired_status.lock().unwrap();
        match *desired_status {
            RuntimeDesiredStatus::Running | RuntimeDesiredStatus::Paused => (),
            other => return Err(PipelineError::InvalidTransition("load a program", other)),
        }
        let controller = {
            let mut lifecycle = self.lifecycle.lock().unwrap();
            if matches!(lifecycle.phase, PipelinePhase::Initializing(_)) {
                return Err(PipelineError::Initializing);
            }
            lifecycle.phase = PipelinePhase::Initializing(InitializationState::Starting);
            // Under the same lock as the phase change: `fail` checks the
            // generation while holding it.
            self.program_generation.fetch_add(1, Ordering::AcqRel);
            lifecycle.controller.take()
        };
        *desired_status = RuntimeDesiredStatus::Running;
        drop(desired_status);
        self.desired_status_change.notify_waiters();
        Ok(controller)
    }

    /// The program that this process runs: 0 for the first, one more for each
    /// program that `/testing/load` loads.
    fn program_generation(&self) -> u64 {
        self.program_generation.load(Ordering::Acquire)
    }

    fn desired_status(&self) -> RuntimeDesiredStatus {
        *self.desired_status.lock().unwrap()
    }

    pub fn bootstrap_config(&self) -> BootstrapConfig {
        *self.bootstrap_config.lock().unwrap()
    }

    fn set_bootstrap_config(&self, config: BootstrapConfig) {
        *self.bootstrap_config.lock().unwrap() = config;
    }

    fn phase(&self) -> PipelinePhase {
        self.lifecycle.lock().unwrap().phase.clone()
    }

    /// Publishes the values that this host's distributed input connectors
    /// chose for all the hosts to use (see `/coordination/input/choices`).
    pub fn set_input_choices(&self, choices: BTreeMap<String, serde_json::Value>) {
        *self.input_choices.lock().unwrap() = Some(choices);
    }

    /// Records `phase` and leaves the controller as it is.
    ///
    /// Use this for the phases that report progress through initialization, and
    /// for an initialization failure: none of them allocate or deallocate the
    /// controller.  The transitions that do are
    /// [`Self::complete_initialization`], [`Self::fail`] and
    /// [`Self::suspended`], which update the phase and the controller together.
    ///
    /// See [`Lifecycle::set_phase`] for what happens if a terminal phase was
    /// already recorded.
    pub fn set_phase(&self, phase: PipelinePhase) {
        // Bind the result rather than testing it inline: a temporary lock guard in
        // an `if` condition lives until the end of the `if`, and `lifecycle` is a
        // leaf lock, so the notification below must not run while it is held.
        let recorded = self.lifecycle.lock().unwrap().set_phase(phase);
        if recorded {
            self.desired_status_change.notify_waiters();
        }
    }

    fn sync_checkpoint_status(&self) -> MutexGuard<'_, CheckpointSyncStatus> {
        self.sync_checkpoint_status.lock().unwrap()
    }
}

#[derive(Parser, Debug, Clone)]
#[command(author, version, about, long_about = None)]
pub struct ServerArgs {
    /// Pipeline configuration JSON file.
    #[arg(short, long)]
    config_file: String,

    /// Pipeline metadata JSON file
    #[arg(short, long)]
    metadata_file: Option<String>,

    /// Persistent Storage location.
    ///
    /// If no default is specified, a temporary directory is used.
    #[arg(short, long)]
    pub(crate) storage_location: Option<PathBuf>,

    /// TCP bind address
    #[arg(short, long, default_value = "127.0.0.1")]
    bind_address: String,

    /// Run the server on this port if it is available. If the port is in
    /// use or no default port is specified, an unused TCP port is allocated
    /// automatically
    #[arg(short = 'p', long)]
    default_port: Option<u16>,

    /// FIPS mode: exit unless the TLS of the pipeline runs on a FIPS validated cryptographic
    /// module, which a build with the `fips` feature provides.
    #[arg(long, default_value_t = false)]
    pub fips: bool,

    /// Whether to enable TLS on the HTTP server.
    /// Iff true, is it allowed and required to set `https_tls_cert_path` and `https_tls_key_path`.
    #[arg(long, default_value_t = false)]
    pub enable_https: bool,

    /// Path to the TLS x509 certificate PEM file (e.g., `/path/to/tls.crt`).
    #[arg(long)]
    pub https_tls_cert_path: Option<String>,

    /// Path to the TLS key PEM file corresponding to the x509 certificate (e.g., `/path/to/tls.key`).
    #[arg(long)]
    pub https_tls_key_path: Option<String>,

    /// Whether the HTTPS server requires client certificates, and admits only the control
    /// plane (URI SAN `urn:feldera:control-plane`), this pipeline itself, which the
    /// multihost coordinator presents, and the `--extra-client-certificate-uris`. The private
    /// CA verifies them: the runner appends its chain after the leaf in `--https-tls-cert-path`.
    /// The `/coordination` routes admit only this pipeline.
    #[arg(
        long,
        default_value_t = false,
        env = feldera_mtls::REQUIRE_CLIENT_CERTIFICATES_ENV
    )]
    pub require_client_certificates: bool,

    /// Comma-separated URI SANs of external clients, such as sidecars, that the HTTPS server
    /// also admits with `--require-client-certificates`. URIs under `urn:feldera:` are
    /// refused.
    #[arg(
        long,
        env = feldera_mtls::EXTRA_CLIENT_CERTIFICATE_URIS_ENV,
        value_delimiter = ','
    )]
    pub extra_client_certificate_uris: Vec<String>,

    /// Initial runtime desired status.
    #[arg(long)]
    pub initial: RuntimeDesiredStatus,

    /// How to handle bootstrapping when there are changes to the pipeline.
    #[arg(long, default_value_t = BootstrapPolicy::Allow)]
    pub bootstrap_policy: BootstrapPolicy,

    /// Bootstrap the pipeline with output connectors disabled.
    #[arg(long, action = clap::ArgAction::SetTrue)]
    pub silent_bootstrap: bool,

    /// Bootstrap new and modified views concurrently, keeping pre-existing
    /// views live while the new ones backfill. Mutually exclusive with
    /// `--silent-bootstrap`.
    #[arg(long, action = clap::ArgAction::SetTrue)]
    pub concurrent_bootstrap: bool,

    /// UUID generated by the runner for the compute resources that were provisioned to keep this
    /// pipeline process running. It will thus only change if the pipeline is stopped and started
    /// again. If stored in persistent storage, it can be used to determine upon initialization
    /// whether it is a new start (id changed) or an automatic restart (id remains the same).
    #[arg(long)]
    pub deployment_id: Uuid,

    /// Host identifier for this pipeline instance in multihost deployments.
    /// Helps distinguish logs originating from different hosts.
    #[arg(long)]
    pub host_id: Option<usize>,

    /// Serve `POST /testing/load`, which replaces the running program without
    /// restarting the process, so a test harness can run many programs in one
    /// process.  Only pipelines without storage, fault tolerance, or multihost
    /// can be loaded this way.
    #[arg(long, action = clap::ArgAction::SetTrue)]
    pub enable_program_load: bool,
}

/// Returns the circuit factory of the pipeline that a configuration describes.
pub type MakeCircuitFactory =
    Box<dyn FnOnce(&PipelineConfig) -> Result<CircuitFactory, ControllerError> + Send + 'static>;

/// The server's command line: its own arguments and the engine's.
#[derive(Parser, Debug, Clone)]
#[command(author, version, about, long_about = None)]
struct EngineServerArgs<A: clap::Args> {
    #[command(flatten)]
    server: ServerArgs,

    #[command(flatten)]
    engine: A,
}

/// Server main function of a pipeline that `engine` runs.
///
/// Parses the command line, with the engine's arguments, and runs the server.
///
/// # Arguments
///
/// * `engine` - the engine that runs the pipeline's circuit.
///
/// # Returns
///
/// The error that stopped the server, if any, which this function also logs.
pub fn server_main<E: Engine>(engine: E) -> Result<(), ControllerError> {
    let args = EngineServerArgs::<E::Args>::try_parse()
        .map_err(|e| ControllerError::cli_args_error(&e))?;
    let engine = Arc::new(engine);
    let open_storage: OpenStorageFn = {
        let engine = engine.clone();
        Arc::new(move |config| engine.open_storage(config))
    };
    let engine_args = args.engine;
    let program_loader = engine.program_loader(&engine_args);
    let make_factory: MakeCircuitFactory =
        Box::new(move |config| engine.circuit_factory(config, &engine_args));

    run_server(args.server, make_factory, open_storage, program_loader)
        .inspect_err(log_controller_error)
}

/// The time limit for the server to receive the first request from a new client.
const CLIENT_REQUEST_TIMEOUT: Duration = Duration::from_secs(180);

/// Accumulates log messages until logging can be initialized.
///
/// Logs the collected messages when dropped, so that they are not lost.
#[derive(Default)]
struct DeferredLogging(Vec<(Level, String)>);

impl DeferredLogging {
    fn push(&mut self, level: Level, message: impl Into<String>) {
        self.0.push((level, message.into()));
    }

    /// Logs the queued messages, or writes them to `fallback` if there is no
    /// logger (as on an early return before the logger is initialized).
    fn flush(&mut self, fallback: &mut dyn std::io::Write) {
        let has_logger = tracing::dispatcher::get_default(|dispatch| {
            !dispatch.is::<tracing::subscriber::NoSubscriber>()
        });
        for (level, message) in self.0.drain(..) {
            if has_logger {
                dyn_event!(level, "{message}");
            } else {
                let _ = writeln!(fallback, "{message}");
            }
        }
    }
}

impl Drop for DeferredLogging {
    fn drop(&mut self) {
        self.flush(&mut std::io::stderr());
    }
}

/// Shows a resolved secret value in a log line as its reference.
pub(crate) struct SecretLineRedactor(pub(crate) &'static SecretRedactor);

impl LineRedactor for SecretLineRedactor {
    fn redact<'a>(&self, line: &'a [u8]) -> Cow<'a, [u8]> {
        let redacted = self.0.redact_bytes(line);
        // Keep the public marker if a secret matches the log target.
        if let Cow::Owned(bytes) = &redacted
            && String::from_utf8_lossy(line).contains(USER_DATA_LOG_TARGET)
            && !String::from_utf8_lossy(bytes).contains(USER_DATA_LOG_TARGET)
        {
            return Cow::Owned([USER_DATA_LOG_TARGET.as_bytes(), b" ", bytes].concat());
        }
        redacted
    }

    /// Keep the public target when the registry redacts the JSON fields.
    fn redact_json(&self, value: &mut serde_json::Value) {
        // The log bridge stores the original target in a field.
        let marked = value["target"] == USER_DATA_LOG_TARGET
            || (value["target"] == "log" && value["fields"]["log.target"] == USER_DATA_LOG_TARGET);
        self.0.redact_json(value);
        if marked {
            value["target"] = USER_DATA_LOG_TARGET.into();
        }
    }
}

#[cfg(test)]
mod secret_line_redactor_tests {
    use super::*;

    /// A secret equal to the target name does not remove the user-data marker.
    #[test]
    fn keeps_marker_when_a_secret_matches_the_target() {
        // Use a separate registry so other tests can run at the same time.
        let registry: &'static SecretRedactor = Box::leak(Box::new(SecretRedactor::new()));
        registry.register("secret-ref", USER_DATA_LOG_TARGET);
        let redactor = SecretLineRedactor(registry);

        let line = format!("DEBUG {USER_DATA_LOG_TARGET}: parse error: CUSTOMER-42");
        let redacted = String::from_utf8(redactor.redact(line.as_bytes()).into_owned()).unwrap();
        assert!(redacted.starts_with(USER_DATA_LOG_TARGET), "{redacted}");
        assert!(redacted.contains("secret-ref"), "{redacted}");

        let mut event = serde_json::json!({"target": USER_DATA_LOG_TARGET, "fields": {}});
        redactor.redact_json(&mut event);
        assert_eq!(event["target"], USER_DATA_LOG_TARGET);
    }
}

// We pass the engine as trait objects to make sure that this function
// doesn't have any generics and gets generated, along with the entire web server
// as part of this crate. This reduces the size of the generated code for
// the main crate by ~300L lines of LLVM code.
pub fn run_server(
    args: ServerArgs,
    make_factory: MakeCircuitFactory,
    open_storage: OpenStorageFn,
    program_loader: Option<Box<dyn ProgramLoader>>,
) -> Result<(), ControllerError> {
    let mut deferred_logging = DeferredLogging::default();
    check_program_load_flag(&args, program_loader.is_some())?;
    ensure_default_crypto_provider();
    if args.fips {
        feldera_mtls::assert_fips_crypto_provider();
    }
    enable_counting_panics();

    let bind_address = args.bind_address.clone();
    let port = args.default_port.unwrap_or(0);
    let listener = TcpListener::bind((bind_address, port))
        .map_err(|e| ControllerError::io_error(format!("binding to TCP port {port}"), e))?;

    let port = listener
        .local_addr()
        .map_err(|e| {
            ControllerError::io_error("retrieving local socket address of the TCP listener", e)
        })?
        .port();

    let config = parse_config_with_deferred_logging(&args.config_file, &mut deferred_logging)
        .inspect_err(|e| deferred_logging.push(Level::ERROR, e.to_string()))?;

    // Initialize the logger by setting its filter and template.
    let pipeline_label = config
        .given_name
        .as_ref()
        .or(config.name.as_ref())
        .cloned()
        .unwrap_or_default();
    let pipeline_name = if let Some(host_id) = args.host_id.as_ref() {
        format!("[{} host={}]", pipeline_label, host_id).cyan()
    } else {
        format!("[{}]", pipeline_label).cyan()
    };

    let pipeline_id = config
        .name
        .as_ref()
        .and_then(|name| name.strip_prefix("pipeline-"))
        .map(|id| id.to_string());
    init_pipeline_logging_with_redaction(
        pipeline_name,
        pipeline_id,
        get_env_filter(&config, &mut deferred_logging),
        SecretLineRedactor(secret_redactor()),
    )
    .unwrap_or_else(|e| {
        // This happens in unit tests when another test has initialized logging.
        deferred_logging.push(Level::WARN, format!("Failed to initialize logging: {e}."));
    });
    crate::panic::note_log_level();
    drop(deferred_logging);
    if let Some(provider) = rustls::crypto::CryptoProvider::get_default() {
        observability::fips::log_rustls_provider_fips_status(
            "startup default provider",
            provider.fips(),
        );
    }
    if config.global.tracing {
        warn!(
            "Pipeline tracing was enabled but the 'tracing' option is deprecated and has no effect."
        );
    }

    // Install stack overflow handler early, before creating the controller and parsing DevTweaks.
    #[cfg(target_family = "unix")]
    if config.global.dev_tweaks.stack_overflow_backtrace() {
        unsafe {
            use crate::server::stack_overflow_backtrace::enable_stack_overflow_backtrace_with_limit;

            // TODO: make count configurable.
            enable_stack_overflow_backtrace_with_limit(200);
        }
    }

    /// Does all of the fallible work in creating the controller.
    fn start_controller(
        args: &ServerArgs,
        config: &PipelineConfig,
        make_factory: MakeCircuitFactory,
        open_storage: OpenStorageFn,
        runtime: &actix_web::rt::Runtime,
    ) -> Result<WebData<ServerState>, ControllerError> {
        #[cfg(not(feature = "feldera-enterprise"))]
        if config.global.fault_tolerance.is_enabled() {
            return Err(ControllerError::EnterpriseFeature("fault tolerance"));
        }

        let circuit_factory = make_factory(config)?;

        // Initiate creating the controller so that we can get access to storage,
        // which is needed to determine the initial state.
        // Every host of a deployment has the same deployment ID, so it
        // identifies the hosts of this run to each other.
        let builder = ControllerBuilder::new(config, &open_storage)?
            .with_exchange_tls(
                args.require_client_certificates
                    .then(|| pipeline_peer_tls(args)),
            )
            .with_exchange_uuid(args.deployment_id)
            .with_peer_root_certificate(pipeline_root_certificate(args));
        info!(
            "Pipeline deployment identifier from arguments: {}",
            args.deployment_id
        );
        info!("Desired status from arguments: {:?}", args.initial);
        let (initial_status, bootstrap_config) = match builder
            .storage()
            .and_then(|storage| storage.read_status())
            .inspect(|stored| {
                info!(
                    "Pipeline deployment identifier from storage: {}",
                    stored.deployment_id
                );
                info!("Desired status from storage: {:?}", stored.desired_status);
            }) {
            _ if args.initial == RuntimeDesiredStatus::Coordination => {
                // Always defer to the coordinator if there is one.
                (
                    args.initial,
                    BootstrapConfig::from(args.bootstrap_policy)
                        .with_silent_bootstrap(args.silent_bootstrap)
                        .with_concurrent_bootstrap(args.concurrent_bootstrap),
                )
            }
            Some(stored) if stored.deployment_id == args.deployment_id => {
                // This is an automatic restart (otherwise the deployment ID would
                // have changed).  Use the stored desired status.
                (
                    stored.desired_status,
                    BootstrapConfig::from(stored.bootstrap_policy)
                        .with_silent_bootstrap(stored.silent_bootstrap)
                        .with_concurrent_bootstrap(stored.concurrent_bootstrap),
                )
            }
            Some(stored) => {
                // The pipeline manager restarted us.  Use the desired status it
                // passed in (if it is a valid transition).
                if !stored
                    .desired_status
                    .may_transition_to_at_startup(args.initial)
                {
                    return Err(ControllerError::InvalidStartupTransition {
                        from: stored.desired_status,
                        to: args.initial,
                    });
                }
                (
                    args.initial,
                    BootstrapConfig::from(args.bootstrap_policy)
                        .with_silent_bootstrap(args.silent_bootstrap)
                        .with_concurrent_bootstrap(args.concurrent_bootstrap),
                )
            }
            None => {
                // Initial deployment of this pipeline.  Use the desired status
                // passed in by the pipeline manager (it's the only one we have,
                // anyway).
                (
                    args.initial,
                    BootstrapConfig::from(args.bootstrap_policy)
                        .with_silent_bootstrap(args.silent_bootstrap)
                        .with_concurrent_bootstrap(args.concurrent_bootstrap),
                )
            }
        };

        // `silent_bootstrap` and `concurrent_bootstrap` are mutually exclusive.
        bootstrap_config
            .validate()
            .map_err(|error| ControllerError::BootstrapNotAllowed { error })?;

        let md = match &args.metadata_file {
            None => String::new(),
            Some(metadata_file) => std::fs::read(metadata_file)
                .map_err(|e| {
                    ControllerError::io_error(format!("reading metadata file '{metadata_file}'"), e)
                })
                .and_then(|meta| {
                    String::from_utf8(meta).map_err(|e| {
                        ControllerError::pipeline_config_parse_error(&format!(
                            "invalid UTF8 string in the metadata file '{metadata_file}' ({e})"
                        ))
                    })
                })
                .inspect_err(|error| {
                    error!("{error}");
                })
                .unwrap_or_default(),
        };

        if !matches!(
            initial_status,
            RuntimeDesiredStatus::Coordination
                | RuntimeDesiredStatus::Running
                | RuntimeDesiredStatus::Paused
                | RuntimeDesiredStatus::Standby,
        ) {
            return Err(ControllerError::InvalidInitialStatus(initial_status));
        }

        let host_info = args.host_id.map(|host_idx| HostInfo {
            host_idx,
            n_hosts: config.global.hosts,
        });
        let state = WebData::new(ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            md,
            initial_status,
            bootstrap_config,
            args.deployment_id,
            config.pipeline_identity(),
            builder.storage(),
            builder.sync_config(),
            host_info,
        ));
        let _ = state
            .distributable_outputs
            .set(config.distributable_outputs());

        // Initialize the pipeline in a separate thread.  On success, this thread
        // will create a `Controller` instance and store it in `state.controller`.
        let storage = builder.storage();
        thread::Builder::new()
            .name("pipeline-init".to_string())
            .spawn({
                let state = state.clone();
                move || bootstrap(builder, circuit_factory, state)
            })
            .expect("failed to spawn pipeline initialization thread");

        // Spawn a task to update the stored desired state when it changes.
        if let Some(storage) = storage {
            let state = state.clone();
            runtime.spawn(async move {
                let mut prev_stored_status = None;
                loop {
                    let notify = state.desired_status_change.notified();
                    let desired_status = state.desired_status();
                    let bootstrap_config = state.bootstrap_config();
                    let stored_status = StoredStatus {
                        desired_status,
                        bootstrap_policy: bootstrap_config.active_bootstrap_policy(),
                        silent_bootstrap: bootstrap_config.silent_bootstrap,
                        concurrent_bootstrap: bootstrap_config.concurrent_bootstrap,
                        deployment_id: state.deployment_id,
                    };
                    if Some(stored_status) != prev_stored_status {
                        let storage = storage.clone();
                        let _ = spawn_blocking(move || storage.write_status(&stored_status)).await;
                    }
                    prev_stored_status = Some(stored_status);
                    notify.await;
                }
            });
        }

        Ok(state)
    }

    let system_runner = rt::System::new();

    let state = start_controller(
        &args,
        &config,
        make_factory,
        open_storage.clone(),
        system_runner.runtime(),
    )
    .unwrap_or_else(|error| {
        error!("Initialization failed: {error}");
        WebData::new(ServerState::for_error(
            error,
            args.deployment_id,
            args.initial == RuntimeDesiredStatus::Coordination,
        ))
    });
    // Also on a failed start, so a harness can load the next program.
    if let Some(loader) = program_loader
        && args.enable_program_load
    {
        state.enable_program_load(loader, open_storage);
    }

    let workers = if let Some(http_workers) = config.global.http_workers {
        http_workers as usize
    } else {
        config.global.workers as usize
    };

    #[cfg(unix)]
    let sigterm_state = state.clone();

    let client_auth = args
        .require_client_certificates
        .then(|| Arc::new(pipeline_client_auth(&args)));

    let server = HttpServer::new({
        let client_auth = client_auth.clone();
        move || {
            let state = state.clone();
            let client_auth = client_auth.clone();
            let app = App::new()
                .wrap(Condition::new(
                    client_auth.is_some(),
                    from_fn(move |req, next| {
                        authorize_pipeline_caller(client_auth.clone(), req, next)
                    }),
                ))
                .wrap_fn(|req, srv| {
                    debug!("Request: {} {}", req.method(), req.path());
                    srv.call(req).map(|res| {
                        match &res {
                            Ok(response) => {
                                let level = if response.status().is_success()
                                    || response.status().is_redirection()
                                    || response.status().is_informational()
                                {
                                    Level::DEBUG
                                } else {
                                    Level::ERROR
                                };
                                let req = response.request();
                                dyn_event!(
                                    level,
                                    "Response: {} (size: {:?}) to request {} {}",
                                    response.status(),
                                    response.response().body().size(),
                                    req.method(),
                                    req.path()
                                );
                            }
                            Err(e) => {
                                error!("Service response error: {e}");
                            }
                        }
                        res
                    })
                });
            build_app(app, state)
        }
    })
    .on_connect(Caller::record)
    // The next two settings work around the issue that std::thread::available_parallelism()
    // which is what actix uses internally can't determine the number of threads available
    // in k8s (it will yield the number of cores on the node rather than the number of
    // cores assigned to the cgroup).
    // https://github.com/rust-lang/rust/issues/74479#issuecomment-717097590
    .workers(workers)
    .worker_max_blocking_threads(std::cmp::max(512 / workers, 1))
    .keep_alive(KeepAlive::Timeout(Duration::from_secs(30)))
    .max_connection_rate(1000)
    // The client request timeout sets the time limit for the server to receive
    // the first request from a new client.  When it times out, the server sends
    // a 408 Request Timeout error (and this is the only case where it sends
    // that error).  With the default of 5 seconds, some requests time out in
    // CI.  By extending the timeout, we hope to suppress those problems.  (The
    // timeouts might be a symptom of another problem, though, such as the
    // client in some cases getting stuck and not sending its request.)
    .client_request_timeout(CLIENT_REQUEST_TIMEOUT)
    // Close the connection when the client closes it. Otherwise a streaming response that
    // writes nothing, such as `/coordination/status` while the status does not change,
    // leaks its connection until a write fails.
    .h1_allow_half_closed(false)
    // Set timeout for graceful shutdown of workers.
    // The default in actix is 30s. We may consider making this configurable.
    .shutdown_timeout(10);

    // Otherwise actix stops the server on SIGTERM before the checkpoint.
    #[cfg(unix)]
    let server = server.disable_signals();

    let server = if args.enable_https
        || args.https_tls_cert_path.is_some()
        || args.https_tls_key_path.is_some()
    {
        assert!(
            args.enable_https,
            "--enable-https is required to pass --https-tls-cert-path or --https-tls-key-path"
        );
        let https_tls_cert_path = args
            .https_tls_cert_path
            .as_ref()
            .expect("CLI argument --https-tls-cert-path is required");
        let https_tls_key_path = args
            .https_tls_key_path
            .as_ref()
            .expect("CLI argument --https-tls-key-path is required");

        // Load in certificate (public)
        let cert_chain = CertificateDer::pem_file_iter(https_tls_cert_path)
            .expect("HTTPS TLS certificate should be read")
            .flatten()
            .collect();

        // Load in key (private)
        let key_der =
            PrivateKeyDer::from_pem_file(https_tls_key_path).expect("HTTPS TLS key should be read");

        // Server configuration
        let builder = rustls::ServerConfig::builder();
        let builder = match &client_auth {
            Some(client_auth) => builder.with_client_cert_verifier(client_auth.verifier.clone()),
            None => builder.with_no_client_auth(),
        };
        let server_config = builder
            .with_single_cert(cert_chain, key_der)
            .expect("server configuration should be built");
        observability::fips::log_rustls_fips_status("HTTPS server config", server_config.fips());
        assert!(
            !args.fips || server_config.fips(),
            "--fips: the HTTPS server config is not FIPS compliant"
        );

        server
            .listen_rustls_0_23(listener, server_config)
            .map_err(|e| ControllerError::io_error("binding HTTPS server to the listener", e))?
            .run()
    } else {
        server
            .listen(listener)
            .map_err(|e| ControllerError::io_error("binding HTTP server to the listener", e))?
            .run()
    };

    system_runner.block_on(async {
        info!(
            "Started {} server on port {port}",
            if args.enable_https { "HTTPS" } else { "HTTP" }
        );

        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let sigterm = signal(SignalKind::terminate())
                .map_err(|e| ControllerError::io_error("listening for SIGTERM", e))?;
            spawn(checkpoint_on_sigterm(sigterm, sigterm_state));
        }

        // We don't want outside observers (e.g., the local runner) to observe a partially
        // written port file, so we write it to a temporary file first, and then rename the
        // temporary.
        let tmp_server_port_file = format!("{SERVER_PORT_FILE}.tmp");
        tokio::fs::write(&tmp_server_port_file, format!("{}\n", port))
            .await
            .map_err(|e| ControllerError::io_error("writing server port file", e))?;
        tokio::fs::rename(&tmp_server_port_file, SERVER_PORT_FILE)
            .await
            .map_err(|e| ControllerError::io_error("renaming server port file", e))?;
        server
            .await
            .map_err(|e| ControllerError::io_error("in the HTTP server", e))
    })?;

    Ok(())
}

/// Writes a checkpoint on SIGTERM, then exits by raising SIGTERM again.
#[cfg(unix)]
async fn checkpoint_on_sigterm(
    mut sigterm: tokio::signal::unix::Signal,
    state: WebData<ServerState>,
) {
    use signal_hook::{consts::SIGTERM, low_level::emulate_default_handler};

    sigterm.recv().await;
    info!("received SIGTERM");
    match checkpoint_before_exit(&state).await {
        Ok(true) => info!("checkpoint written, exiting"),
        Ok(false) => info!(
            "pipeline has no circuit, no fault tolerance, or more than one host, exiting without a checkpoint"
        ),
        Err(error) => {
            error!("checkpoint failed ({}), exiting", error.log_message());
            log_debug_detail(&*error);
        }
    }
    // Does not return: if raising SIGTERM fails, it aborts.
    let _ = emulate_default_handler(SIGTERM);
}

/// Writes a checkpoint.
///
/// # Returns
/// `false` if there is no circuit, if fault tolerance is disabled (Force Stop
/// also sends SIGTERM), or if the pipeline is multihost (only the coordinator
/// can checkpoint all hosts at once).
async fn checkpoint_before_exit(state: &ServerState) -> Result<bool, Arc<ControllerError>> {
    let Ok(controller) = state.controller() else {
        return Ok(false);
    };
    let ft = &controller.status().pipeline_config.global.fault_tolerance;
    if !ft.is_enabled() || controller.layout().is_multihost() {
        return Ok(false);
    }
    controller.async_checkpoint().await.map(|_| true)
}

/// Refuses `--enable-program-load` for an engine that cannot load a program at
/// run time.
///
/// # Arguments
///
/// * `args` - the server's command line.
/// * `can_load` - whether the engine has a program loader.
fn check_program_load_flag(args: &ServerArgs, can_load: bool) -> Result<(), ControllerError> {
    if args.enable_program_load && !can_load {
        return Err(ControllerError::cli_args_error(
            &"This pipeline's engine cannot load a program at run time, so it does not accept \
              '--enable-program-load'.",
        ));
    }
    Ok(())
}

fn parse_config_with_deferred_logging(
    config_file: impl AsRef<Path>,
    deferred_logging: &mut DeferredLogging,
) -> Result<PipelineConfig, ControllerError> {
    fn read_config_file_as_string(
        path: &Path,
        deferred_logging: &mut DeferredLogging,
    ) -> Result<String, ControllerError> {
        let string = std::fs::read(path).map_err(|e| {
            ControllerError::io_error(
                format!("reading configuration file '{}'", path.display()),
                e,
            )
        })?;

        let string = String::from_utf8(string).map_err(|e| {
            ControllerError::pipeline_config_parse_error(&format!(
                "invalid UTF8 string in configuration file '{}' ({e})",
                path.display()
            ))
        })?;

        deferred_logging.push(
            Level::INFO,
            format!("Pipeline configuration read from {}.", path.display()),
        );

        Ok(string)
    }

    let path = config_file.as_ref();
    let string = read_config_file_as_string(path, deferred_logging)?;
    // The rejected token can be a credential: keep the category and the
    // position, not the value.
    let mut config: PipelineConfig = feldera_types::deep_json::from_str(&string).map_err(|e| {
        ControllerError::pipeline_config_parse_error(&format!(
            "configuration file '{}' must be JSON: {} (line {}, column {})",
            path.display(),
            feldera_types::config_diagnostics::deserialization_error(&e),
            e.line(),
            e.column()
        ))
    })?;

    if let Ok(value) = feldera_types::deep_json::from_str(&string) {
        for setting in ignored_settings::<PipelineConfig>(&value) {
            deferred_logging.push(
                Level::WARN,
                format!(
                    "Ignoring pipeline configuration setting '{setting}', which this version \
of the pipeline does not recognize (it may be misspelled, or newer than this pipeline)."
                ),
            );
        }
    }

    // This is run in the pipeline process itself, so on a multihost deployment every
    // host derives the limit from its own machine.
    if config.global.effective_memory().is_none()
        && let Some(available_mb) = observability::system::total_memory_megabyte()
    {
        let available = ConfigSize::from_mb(available_mb);
        deferred_logging.push(
            Level::INFO,
            format!(
                "No memory limit configured ('max_rss' or 'resources.memory_max'); \
using this host's available memory: 'resources.memory_max' = {available}."
            ),
        );
        config.global.resources.memory_max = Some(available);
    }

    deferred_logging.push(
        Level::INFO,
        format!(
            "Pipeline configuration loaded successfully: {}",
            config.display_summary()
        ),
    );

    Ok(config)
}

#[cfg(any(test, feature = "testing"))]
fn parse_config(config_file: impl AsRef<Path>) -> Result<PipelineConfig, ControllerError> {
    let mut deferred_logging = DeferredLogging::default();
    let result = parse_config_with_deferred_logging(config_file, &mut deferred_logging);
    deferred_logging.0.clear();
    result
}

// Initialization thread function.
fn bootstrap(
    builder: ControllerBuilder,
    circuit_factory: CircuitFactory,
    state: WebData<ServerState>,
) {
    do_bootstrap(builder, circuit_factory, &state).unwrap_or_else(|e| {
        // Store error in `state.phase`, so that it can be
        // reported by the server.
        error!("Error initializing the pipeline: {}.", e.log_message());
        log_debug_detail(&e);
        state.set_phase(PipelinePhase::InitializationError(Arc::new(e)));
    })
}

/// True if the pipeline cannot operate after `error` and must be shut down.
fn is_fatal_controller_error(error: &ControllerError) -> bool {
    matches!(
        error,
        ControllerError::DbspError { .. }
            | ControllerError::DbspPanic
            | ControllerError::ControllerPanic
    )
}

/// Logs an error of the controller: the text without pipeline data at the
/// `error` level, and the full text at the `debug` level if it has more.
pub(crate) fn log_controller_error(error: &ControllerError) {
    let log_message = error.log_message();
    error!("{log_message}");
    if tracing::enabled!(target: USER_DATA_LOG_TARGET, tracing::Level::DEBUG) {
        let full = error.to_string();
        if full != log_message {
            log_debug_data!(tracing, "{full}");
        }
    }
}

/// Handle errors from the controller.
///
/// `generation` is the program the reporting controller runs; an error from a
/// program that `/testing/load` has replaced must not fail the current one.
fn error_handler(
    state: &Weak<ServerState>,
    generation: u64,
    error: Arc<ControllerError>,
    tag: Option<String>,
) {
    let state = match state.upgrade() {
        None => {
            // if we fail to upgrade state,
            // log the error anyways without checking for rate limiter
            log_controller_error(&error);
            return;
        }
        Some(state) => state,
    };
    // Keeps a replaced program's errors out of the log; `fail` makes the
    // decision that counts, under the lock a program load also holds.
    if state.program_generation() != generation {
        info!(
            "Ignoring an error from a replaced program: {}",
            error.log_message()
        );
        log_debug_detail(&*error);
        return;
    }

    // do not rate limit errors without tag
    let should_log = tag.is_none_or(|k| match state.rate_limiter.check(k.clone()) {
        RateLimitCheckResult::Suppressed => false,
        RateLimitCheckResult::Allowed => true,
        RateLimitCheckResult::AllowedAfterSuppression{   suppressed,
                     first_suppression,
                     last_suppression
        }=> {
            let now = state.rate_limiter.now_ms();
            let first_suppressed_elapsed = (now - first_suppression) as f64 / 1000.0;
            let last_suppressed_elapsed = (now - last_suppression) as f64 / 1000.0;
            info!(
                "Suppressed {suppressed} '{k}' errors in the last {first_suppressed_elapsed:.2}s (most recently, {last_suppressed_elapsed:.2}s ago) due to excessive rate."
            );
            true
        }
    });

    if should_log {
        log_controller_error(&error);
    }

    if is_fatal_controller_error(&error)
        && let Some(controller) = state.fail(generation, error)
    {
        controller.initiate_stop();
    }
}

/// Get the log filtering configuration.
/// The log filter when neither `RUST_LOG` nor the pipeline sets one. The transaction module of
/// delta-rs logs the error of a failed table maintenance at `warn`, and that error can quote a
/// data file path, so its warnings stay out of the default log.
pub(crate) const DEFAULT_LOG_FILTER: &str =
    "object_store=warn,buoyant_kernel=warn,deltalake_core::kernel::transaction=error,info";

fn get_env_filter(config: &PipelineConfig, deferred_logging: &mut DeferredLogging) -> EnvFilter {
    // The `RUST_LOG` environment variable takes precedence.  It isn't usually
    // set.
    if let Ok(env_filter) = EnvFilter::try_from_default_env() {
        return env_filter;
    }

    // Otherwise, take the configuration from the pipeline.
    if let Some(dirs) = &config.global.logging {
        match EnvFilter::try_new(dirs) {
            Ok(env_filter) => return env_filter,
            Err(error) => {
                deferred_logging.push(
                    Level::ERROR,
                    format!("Invalid pipeline `logging` configuration ({error}): {dirs}"),
                );
            }
        }
    }

    // Otherwise, fall back to `INFO`
    EnvFilter::try_new(DEFAULT_LOG_FILTER).unwrap()
}

fn do_bootstrap(
    mut builder: ControllerBuilder,
    circuit_factory: CircuitFactory,
    state: &WebData<ServerState>,
) -> Result<(), ControllerError> {
    if let Some(runtime_override) = option_env!("FELDERA_RUNTIME_OVERRIDE") {
        // - runtime_override is what the platform wants to run (it's set in an env variable
        // injected by the compiler server)
        // - actual_runtime_sha is the git SHA of the sources compiled at build-time
        //
        // If the two don't match the `runtime_version` feature isn't working properly.
        // (note that VERGEN_GIT_SHA is only set in case a custom runtime is used)
        let actual_runtime_sha = option_env!("VERGEN_GIT_SHA")
            .unwrap_or_else(|| "<unable to determine runtime git sha>");
        if runtime_override == actual_runtime_sha {
            info!(
                "Pipeline runtime version was overridden with SHA: {}",
                runtime_override,
            );
        } else {
            return Err(ControllerError::UnexpectedRuntimeVersion {
                error: format!(
                    "Pipeline runtime version was overridden but the build SHA of the binary {} does not match the requested runtime version {}",
                    actual_runtime_sha, runtime_override
                ),
            });
        }
    }

    let mut activation_warning = LongOperationWarning::new(Duration::from_secs(1));
    let mut controller_init = loop {
        match state.desired_status() {
            RuntimeDesiredStatus::Unavailable => unreachable!(),
            RuntimeDesiredStatus::Coordination => {
                if let Some(mut ca) = state.coordination_activate.lock().unwrap().take() {
                    builder = builder.with_output_assignment(take(&mut ca.output_assignment));
                    builder = builder.with_host_urls(take(&mut ca.host_urls));
                    builder = builder.with_distributed_outputs(take(&mut ca.distributed_outputs));

                    builder = builder.with_layout(
                        Layout::new_multihost(&ca.exchanges, ca.local_address).map_err(|e| {
                            ControllerError::Config {
                                config_error: Box::new(ConfigError::InvalidLayout(e)),
                            }
                        })?,
                    );

                    match ca.desired_status {
                        RuntimeDesiredStatus::Coordination
                        | RuntimeDesiredStatus::Unavailable
                        | RuntimeDesiredStatus::Suspended => {
                            return Err(ControllerError::InvalidInitialStatus(ca.desired_status));
                        }
                        RuntimeDesiredStatus::Paused
                        | RuntimeDesiredStatus::Running
                        | RuntimeDesiredStatus::Standby => (),
                    }
                    builder.config.inputs = std::mem::take(&mut ca.inputs);
                    builder.config.outputs = std::mem::take(&mut ca.outputs);
                    builder = builder.with_input_distribution(
                        take(&mut ca.input_distribution),
                        take(&mut ca.input_choices),
                        take(&mut ca.synchronized_inputs),
                    );
                    *state.desired_status.lock().unwrap() = ca.desired_status;
                    match ca.checkpoint {
                        Some(checkpoint_uuid) => {
                            break builder.open_checkpoint(checkpoint_uuid);
                        }
                        None => break builder.open_without_checkpoint(),
                    }
                }
                activation_warning.check(|elapsed| {
                    warn!(
                        "Still waiting for activation from coordinator after {} seconds.",
                        elapsed.as_secs()
                    );
                });
                std::thread::sleep(Duration::from_millis(100));
            }
            RuntimeDesiredStatus::Running
            | RuntimeDesiredStatus::Paused
            | RuntimeDesiredStatus::Suspended => {
                // First, if necessary, download the latest checkpoint from S3.
                if let Some(sync) = builder.is_pull_necessary() {
                    builder.pull_once(sync)?;
                }
                break builder.open_latest_checkpoint();
            }
            RuntimeDesiredStatus::Standby => {
                state.set_phase(PipelinePhase::Initializing(InitializationState::Standby));

                builder
                    .continuous_pull(|| state.desired_status() != RuntimeDesiredStatus::Standby)?;

                let mut desired_status = state.desired_status.lock().unwrap();
                if *desired_status == RuntimeDesiredStatus::Standby {
                    warn!(
                        "Exited standby mode without specifying a new desired state, defaulting to paused"
                    );
                    *desired_status = RuntimeDesiredStatus::Paused;
                    state.desired_status_change.notify_waiters();
                }
                break builder.open_latest_checkpoint();
            }
        }
    }?;

    controller_init.set_incarnation_uuid(state.incarnation_uuid);
    let controller = controller_init.init(
        Some((**state).clone()),
        circuit_factory,
        Box::new({
            let weak_state_ref = Arc::downgrade(state);
            let generation = state.program_generation();
            move |e, t| error_handler(&weak_state_ref, generation, e, t)
        }) as Box<dyn Fn(Arc<ControllerError>, Option<String>) + Send + Sync>,
    )?;

    let desired_status = state.desired_status.lock().unwrap();
    match *desired_status {
        RuntimeDesiredStatus::Unavailable
        | RuntimeDesiredStatus::Standby
        | RuntimeDesiredStatus::Coordination => unreachable!(),
        RuntimeDesiredStatus::Paused | RuntimeDesiredStatus::Suspended => controller.pause(),
        RuntimeDesiredStatus::Running => controller.start(),
    };
    // Publish under `desired_status` so that `/start` and `/pause` either run
    // before this and are picked up by the `match` above, or run after and find
    // the controller.
    let published = state.complete_initialization(controller);
    drop(desired_status);

    match published {
        Ok(()) => info!("Pipeline initialization complete"),
        Err(controller) => {
            // The failure that refused publication was recorded before the
            // controller existed, so `fail` had no controller to stop. A circuit
            // whose step fails keeps stepping (see `CircuitThread::step_circuit`),
            // so stop it here: this is the last reference to it, and without this
            // it runs on, holding the storage lock, after the pipeline has been
            // reported dead.
            warn!("Pipeline failed while initialization was being completed");
            controller.initiate_stop();
        }
    }

    Ok(())
}

/// Loads the client certificate verifier and own identity from the pipeline certificate.
fn pipeline_client_auth(args: &ServerArgs) -> PipelineClientAuth {
    assert!(
        args.enable_https,
        "FELDERA_REQUIRE_CLIENT_CERTIFICATES requires --enable-https"
    );
    let path = args
        .https_tls_cert_path
        .as_ref()
        .expect("CLI argument --https-tls-cert-path is required");
    let chain: Vec<_> = CertificateDer::pem_file_iter(path)
        .expect("HTTPS TLS certificate should be read")
        .flatten()
        .collect();
    PipelineClientAuth::from_chain(&chain, &args.extra_client_certificate_uris)
        .unwrap_or_else(|e| panic!("client certificates with '{path}': {e}"))
}

/// Loads the root CA of the pipeline certificate chain, which the other hosts' HTTPS
/// certificates also chain to, or `None` without HTTPS.  The coordinator trusts the
/// hosts the same way.
fn pipeline_root_certificate(args: &ServerArgs) -> Option<reqwest::Certificate> {
    if !args.enable_https {
        return None;
    }
    let path = args.https_tls_cert_path.as_ref()?;
    let pem = std::fs::read(path).expect("HTTPS TLS certificate should be read");
    let root = reqwest::Certificate::from_pem_bundle(&pem)
        .unwrap_or_else(|e| panic!("HTTPS TLS certificate '{path}': {e}"))
        .pop()
        .unwrap_or_else(|| panic!("HTTPS TLS certificate '{path}' holds no certificate"));
    Some(root)
}

/// Loads the TLS configurations for exchange with the other hosts from the pipeline
/// certificate and key.
fn pipeline_peer_tls(args: &ServerArgs) -> PipelinePeerTls {
    assert!(
        args.enable_https,
        "FELDERA_REQUIRE_CLIENT_CERTIFICATES requires --enable-https"
    );
    let cert_path = args
        .https_tls_cert_path
        .as_ref()
        .expect("CLI argument --https-tls-cert-path is required");
    let key_path = args
        .https_tls_key_path
        .as_ref()
        .expect("CLI argument --https-tls-key-path is required");
    let chain = CertificateDer::pem_file_iter(cert_path)
        .expect("HTTPS TLS certificate should be read")
        .flatten()
        .collect();
    let key = PrivateKeyDer::from_pem_file(key_path).expect("HTTPS TLS key should be read");
    let tls = PipelinePeerTls::from_chain(chain, key)
        .unwrap_or_else(|e| {
            panic!(
                "exchange TLS with certificate '{cert_path}' and key '{key_path}': {e}. The runner writes both files from the pipeline certificate, which it signs with the private CA (Helm value `caSecretRef`)"
            )
        });
    observability::fips::log_rustls_fips_status("exchange TLS server config", tls.server.fips());
    observability::fips::log_rustls_fips_status("exchange TLS client config", tls.client.fips());
    assert!(
        !args.fips || (tls.server.fips() && tls.client.fips()),
        "--fips: the exchange TLS config is not FIPS compliant"
    );
    tls
}

/// Whether `req` is for one of the `/coordination` routes.
fn is_coordination_request(req: &ServiceRequest) -> bool {
    // The router matches the path after it decodes percent-encoded characters, so check that
    // path and not the raw one, in which `/%63oordination/activate` would pass.
    let path = req.match_info().as_str();
    path == "/coordination" || path.starts_with("/coordination/")
}

/// Whether `client_auth` admits `caller` to a request, which is for a `/coordination` route if
/// `coordination`. Only this pipeline, that is, its coordinator and its hosts, may use the
/// `/coordination` routes.
fn is_pipeline_request_allowed(
    client_auth: &PipelineClientAuth,
    caller: &Caller,
    coordination: bool,
) -> bool {
    if coordination {
        client_auth.is_allowed_to_coordinate(caller)
    } else {
        client_auth.is_allowed(caller)
    }
}

/// Refuses the requests that [is_pipeline_request_allowed] does not allow.
async fn authorize_pipeline_caller(
    client_auth: Option<Arc<PipelineClientAuth>>,
    req: ServiceRequest,
    next: Next<impl MessageBody>,
) -> Result<ServiceResponse<impl MessageBody>, ActixError> {
    let coordination = is_coordination_request(&req);
    feldera_mtls::authorize(
        "pipeline",
        |caller, _, _| {
            client_auth.is_none_or(|client_auth| {
                is_pipeline_request_allowed(&client_auth, caller, coordination)
            })
        },
        req,
        next,
    )
    .await
}

/// Registers the `/coordination` routes, which only a pipeline with a coordinator serves.
fn coordination_services(cfg: &mut web::ServiceConfig) {
    cfg.service(coordination_activate_handler)
        .service(coordination_status)
        .service(coordination_step_request)
        .service(coordination_step_status)
        .service(coordination_checkpoint_status)
        .service(coordination_checkpoint_prepare)
        .service(coordination_checkpoint_release)
        .service(coordination_checkpoint_complete)
        .service(coordination_checkpoint_pull)
        .service(coordination_checkpoint_pull_status)
        .service(coordination_checkpoint_push)
        .service(coordination_transaction_status)
        .service(coordination_input_floors)
        .service(coordination_completion_status)
        .service(coordination_adhoc_catalog)
        .service(coordination_adhoc_lease)
        .service(coordination_adhoc_scan)
        .service(coordination_output_commit)
        .service(coordination_labels_incomplete)
        .service(coordination_input_choices)
        .service(coordination_checkpoint_output_assignment)
        .service(coordination_restart);
}

/// Refuses every `/coordination` route, for a pipeline without a coordinator. The coordinator
/// reads 404 as a host that predates a route, so this is a distinct error.
fn no_coordination_services(cfg: &mut web::ServiceConfig) {
    async fn no_coordinator() -> Result<HttpResponse, PipelineError> {
        Err(PipelineError::NoCoordinator)
    }
    cfg.route("/coordination", web::route().to(no_coordinator))
        .route("/coordination/{tail:.*}", web::route().to(no_coordinator));
}

fn build_app<T>(app: App<T>, state: WebData<ServerState>) -> App<T>
where
    T: ServiceFactory<ServiceRequest, Config = (), Error = ActixError, InitError = ()>,
{
    let program_load_enabled = state.program_load.get().is_some();
    let has_coordinator = state.has_coordinator;
    let app = app
        .app_data(state)
        .route(
            "/",
            web::get().to(move || async {
                HttpResponse::Ok().body("<html><head><title>DBSP server</title></head></html>")
            }),
        )
        .service(start)
        .service(pause)
        .service(activate)
        .service(approve)
        .service(status_handler)
        .service(suspendable)
        .service(start_transaction)
        .service(commit_transaction)
        .service(completion_token)
        .service(completion_status)
        .service(query)
        .service(stats)
        .service(error_stats)
        .service(metrics_handler)
        .service(time_series)
        .service(time_series_stream)
        .service(metadata)
        .service(heap_profile)
        // Compressed when the client's `Accept-Encoding` admits it. `Compress` is
        // only used for profiles; the other live streams (`/egress`,
        // `/ingress`, `/time_series_stream`) are uncompressed, because gzip
        // frame buffering stalls their readers (see PR #5626).
        .service(
            web::resource("/dump_json_profile")
                .wrap(Compress::default())
                .route(web::get().to(dump_json_profile)),
        )
        .service(samply_profile)
        .service(get_samply_profile)
        .service(lir)
        .service(checkpoint)
        .service(checkpoint_status)
        .service(checkpoints)
        .service(remote_checkpoints)
        .service(checkpoint_sync)
        .service(sync_checkpoint_status)
        .service(suspend)
        .service(input_endpoint)
        .service(output_endpoint)
        .service(pause_input_endpoint)
        .service(start_input_endpoint)
        .service(input_endpoint_status)
        .service(output_endpoint_status)
        .service(output_endpoint_command)
        .service(input_endpoint_command)
        .service(pause_output_endpoint)
        .service(start_output_endpoint)
        .service(rebalance)
        .service(start_compaction)
        .service(patch_dynamic_config)
        .service(clock_advance)
        .configure(|cfg| {
            if has_coordinator {
                coordination_services(cfg);
            } else {
                no_coordination_services(cfg);
            }
        });
    if program_load_enabled {
        app.service(load_program)
    } else {
        app
    }
}

/// Implements `/start`, `/pause`, `/activate`:
///
/// - `action` is the desired action, used in error messages.
///
/// - `new_status` must be [RuntimeDesiredStatus::Paused] or
///   [RuntimeDesiredStatus::Running], as appropriate.
///
/// - `may_activate` is true to allow transitioning out of
///   [RuntimeDesiredStatus::Standby].
async fn state_transition(
    state: WebData<ServerState>,
    action: &'static str,
    new_status: RuntimeDesiredStatus,
    may_activate: bool,
) -> Result<HttpResponse, PipelineError> {
    let mut desired_status = state.desired_status.lock().unwrap();
    let old_status = *desired_status;
    if (may_activate || old_status != RuntimeDesiredStatus::Standby)
        && desired_status.may_transition_to(new_status)
    {
        if new_status != old_status {
            info!("{action}: Transitioning from {old_status:?} to {new_status:?}");
            *desired_status = new_status;
            state.desired_status_change.notify_waiters();
            match state.controller() {
                Ok(controller) => {
                    match (old_status, new_status) {
                        (RuntimeDesiredStatus::Standby, _) => {
                            // `do_bootstrap` will set the new status.
                        }
                        (_, RuntimeDesiredStatus::Paused) => controller.pause(),
                        (_, RuntimeDesiredStatus::Running) => controller.start(),
                        _ => unreachable!(),
                    }
                }
                Err(PipelineError::Initializing) => (),
                Err(error) => return Err(error),
            }
        }
        Ok(HttpResponse::Accepted().json(format!(
            "Pipeline transitioning from {old_status:?} to {new_status:?}"
        )))
    } else {
        Err(PipelineError::InvalidTransition(action, *desired_status))
    }
}

#[get("/start")]
async fn start(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    state_transition(state, "start", RuntimeDesiredStatus::Running, false).await
}

#[get("/pause")]
async fn pause(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    state_transition(state, "pause", RuntimeDesiredStatus::Paused, false).await
}

#[post("/activate")]
async fn activate(
    state: WebData<ServerState>,
    args: Query<ActivateParams>,
) -> Result<HttpResponse, PipelineError> {
    match args.initial {
        RuntimeDesiredStatus::Running | RuntimeDesiredStatus::Paused => {
            state_transition(state, "activate", args.initial, true).await
        }
        _ => Err(PipelineError::InvalidActivateStatus(args.initial)),
    }
}

#[post("/approve")]
async fn approve(
    state: WebData<ServerState>,
    args: Query<ApproveParameters>,
) -> Result<HttpResponse, PipelineError> {
    // The values passed to `/approve` are definitive: `silent_bootstrap` and
    // `concurrent_bootstrap` are taken straight from the request (not OR-ed with
    // the startup configuration), so the two flags are handled symmetrically.
    let bootstrap_config = BootstrapConfig::from(BootstrapPolicy::Allow)
        .with_silent_bootstrap(args.silent_bootstrap)
        .with_concurrent_bootstrap(args.concurrent_bootstrap);
    bootstrap_config
        .validate()
        .map_err(|error| PipelineError::InvalidParam { error })?;
    state.set_bootstrap_config(bootstrap_config);

    // Make sure we don't return until the pipeline has moved on to the next phase
    // (InitializationStatus::Starting). This makes the API synchronous, so the user can
    // expect the pipeline to be out of the AwaitingApproval phase when this method returns.
    while state.phase().is_awaiting_approval() {
        sleep(Duration::from_millis(10)).await;
    }

    Ok(HttpResponse::Ok().json("Bootstrap approved".to_string()))
}

/// Retrieve pipeline runtime status.
///
/// This endpoint is used by the pipeline runner to observe the pipeline in order to determine
/// whether (1) it is healthy, and (2) what it is doing. The endpoint either returns:
///
/// - A `200 OK` with as body [ExtendedRuntimeStatus], containing the current pipeline runtime
///   status and details regarding it. The runner will store this as the observation.
/// - A `503 Service Unavailable` with as body `ErrorResponse`. This indicates a lock cannot be
///   acquired in order to read the runtime status. The runner will observe it as unavailable.
/// - Any other status code with as body `ErrorResponse`. The runner will forcefully stop the
///   pipeline.
///
/// This endpoint is designed to be non-blocking.
#[get("/status")]
#[allow(clippy::result_large_err)]
async fn status_handler(
    state: WebData<ServerState>,
) -> Result<ExtendedRuntimeStatus, ExtendedRuntimeStatusError> {
    get_status(&state, true)
}

#[allow(clippy::result_large_err)]
/// Reports the runtime status of a controller whose circuit has reached
/// [`PipelineState::Terminated`].
///
/// A successful suspend terminates the circuit before the server installs
/// [`PipelinePhase::Suspended`] and deallocates the controller (see `/suspend`),
/// so a status poll landing in that window observes the still-registered
/// controller in `Terminated`. Report the clean `Suspended` status the user asked
/// for rather than a spurious `PipelineTerminated` error that the pipeline
/// manager would record as a failed execution.
///
/// `suspended` must say that a suspend is what terminated the circuit (see
/// `GlobalControllerMetrics::suspended`), not merely that one was requested. A
/// circuit that dies while a suspend is pending also lands here, and reporting
/// that as a clean `Suspended` would have the pipeline manager record a
/// successful suspend for a pipeline that wrote no checkpoint, and later resume
/// from a checkpoint that does not exist.
fn terminated_status(
    suspended: bool,
    fatal_error: Option<Arc<ControllerError>>,
    runtime_desired_status: RuntimeDesiredStatus,
    storage_status_details: Option<StorageStatusDetails>,
) -> Result<ExtendedRuntimeStatus, ExtendedRuntimeStatusError> {
    if suspended {
        Ok(ExtendedRuntimeStatus {
            runtime_status: RuntimeStatus::Suspended,
            runtime_status_details: json!(""),
            runtime_desired_status,
            storage_status_details,
        })
    } else if let Some(error) = fatal_error {
        Err(controller_error_status(error))
    } else {
        Err(ExtendedRuntimeStatusError {
            status_code: StatusCode::INTERNAL_SERVER_ERROR,
            error: feldera_types::error::ErrorResponse {
                message: "Pipeline has been terminated.".to_string(),
                error_code: Cow::from("PipelineTerminated"),
                details: json!({}),
            },
        })
    }
}

/// The `/status` error for a pipeline that `error` stopped.
fn controller_error_status(error: Arc<ControllerError>) -> ExtendedRuntimeStatusError {
    let mut status_code = error.status_code();
    if status_code == StatusCode::SERVICE_UNAVAILABLE {
        error!(
            "Endpoint /status: unexpected status code {status_code} has been converted into {} for error {error}",
            StatusCode::INTERNAL_SERVER_ERROR
        );
        status_code = StatusCode::INTERNAL_SERVER_ERROR;
    }
    let e = PipelineError::ControllerError { error };
    let e = ErrorResponse::from_error(&e);
    ExtendedRuntimeStatusError {
        status_code,
        error: feldera_types::error::ErrorResponse {
            message: e.message,
            error_code: e.error_code,
            details: e.details,
        },
    }
}

#[allow(clippy::result_large_err)]
fn get_status(
    state: &ServerState,
    with_storage_status_details: bool,
) -> Result<ExtendedRuntimeStatus, ExtendedRuntimeStatusError> {
    // Runtime desired status
    let runtime_desired_status = state.desired_status();

    // Storage status details
    let storage_status_details = if with_storage_status_details
        && let Some(storage) = &state.storage
    {
        storage.checkpoints().inspect_err(|e| error!(
                    "Unable to read checkpoints; storage status details are not provided. Error: {e}"
                )).ok().map(|list_checkpoints| StorageStatusDetails {
                checkpoints: list_checkpoints.into(),
            })
    } else {
        None
    };

    // Current status.  Read the phase and the controller as one consistent pair:
    // a controller is present only while the pipeline has not reached a terminal
    // phase, so the controller's own view is authoritative whenever it is set.
    let Lifecycle { phase, controller } = state.lifecycle();
    match controller {
        Some(controller) => {
            fn inner_status(
                runtime_desired_status: RuntimeDesiredStatus,
                controller: &Controller,
                default_status: RuntimeStatus,
                storage_status_details: Option<StorageStatusDetails>,
            ) -> ExtendedRuntimeStatus {
                // Error statistics across connectors
                let (inputs, outputs) = retrieve_error_stats(controller.status());
                let mut total_errors = 0u64;
                for endpoint in inputs {
                    total_errors = total_errors
                        .saturating_add(endpoint.metrics.num_transport_errors)
                        .saturating_add(endpoint.metrics.num_parse_errors);
                }
                for endpoint in outputs {
                    total_errors = total_errors
                        .saturating_add(endpoint.metrics.num_encode_errors)
                        .saturating_add(endpoint.metrics.num_transport_errors);
                }
                let (failed, unhealthy) = controller.status().failed_and_unhealthy_connectors();
                let connector_stats = ConnectorStats {
                    num_errors: total_errors,
                    failed,
                    unhealthy,
                };

                ExtendedRuntimeStatus {
                    // Order matters: the concurrent-bootstrap phases are more
                    // specific than the (stop-the-world) `bootstrap_in_progress`
                    // flag, which stays false on the concurrent path.
                    runtime_status: match controller.status().concurrent_bootstrap_phase() {
                        ConcurrentBootstrapPhase::Synchronizing => RuntimeStatus::Synchronizing,
                        ConcurrentBootstrapPhase::ConcurrentBootstrapping => {
                            RuntimeStatus::ConcurrentBootstrapping
                        }
                        ConcurrentBootstrapPhase::Inactive => {
                            if controller.status().bootstrap_in_progress() {
                                RuntimeStatus::Bootstrapping
                            } else if controller.is_replaying() {
                                RuntimeStatus::Replaying
                            } else {
                                default_status
                            }
                        }
                    },
                    runtime_status_details: RuntimeStatusDetails {
                        connector_stats: Some(connector_stats),
                        memory_max: controller.memory_max(),
                        ..Default::default()
                    }
                    .serialize_guaranteed(),
                    runtime_desired_status,
                    storage_status_details,
                }
            }

            // `Paused` means that no step takes connector input.
            return match controller.status().global_metrics.reported_state() {
                PipelineState::Paused => Ok(inner_status(
                    runtime_desired_status,
                    &controller,
                    RuntimeStatus::Paused,
                    storage_status_details,
                )),
                PipelineState::Running => Ok(inner_status(
                    runtime_desired_status,
                    &controller,
                    RuntimeStatus::Running,
                    storage_status_details,
                )),
                PipelineState::Terminated => terminated_status(
                    controller.status().global_metrics.suspended(),
                    controller.status().global_metrics.fatal_error(),
                    runtime_desired_status,
                    storage_status_details,
                ),
            };
        }
        None => {
            // Controller isn't set.
        }
    };

    // The controller is not set, so the phase says why.
    match phase {
        PipelinePhase::Initializing(inner) => match inner {
            InitializationState::Starting => Ok(ExtendedRuntimeStatus {
                runtime_status: RuntimeStatus::Initializing,
                runtime_status_details: RuntimeStatusDetails::default().serialize_guaranteed(),
                runtime_desired_status,
                storage_status_details,
            }),
            InitializationState::DownloadingCheckpoint => Ok(ExtendedRuntimeStatus {
                runtime_status: RuntimeStatus::Initializing,
                runtime_status_details: RuntimeStatusDetails::new_only_reason(
                    "downloading checkpoint from object storage",
                )
                .serialize_guaranteed(),
                runtime_desired_status,
                storage_status_details,
            }),
            InitializationState::Standby => Ok(ExtendedRuntimeStatus {
                runtime_status: RuntimeStatus::Standby,
                runtime_status_details: RuntimeStatusDetails::default().serialize_guaranteed(),
                runtime_desired_status,
                storage_status_details,
            }),
            InitializationState::AwaitingApproval(diff) => Ok(ExtendedRuntimeStatus {
                runtime_status: RuntimeStatus::AwaitingApproval,
                runtime_status_details: RuntimeStatusDetails {
                    approval_diff: Some(serde_json::to_value(&diff).unwrap_or_default()),
                    ..Default::default()
                }
                .serialize_guaranteed(),
                runtime_desired_status,
                storage_status_details,
            }),
        },
        PipelinePhase::InitializationError(error) => {
            let status_code = error.status_code();
            let e = PipelineError::InitializationError { error };
            let e = ErrorResponse::from_error(&e);
            Err(ExtendedRuntimeStatusError {
                status_code,
                error: feldera_types::error::ErrorResponse {
                    message: e.message,
                    error_code: e.error_code,
                    details: e.details,
                },
            })
        }
        PipelinePhase::InitializationComplete => Err(ExtendedRuntimeStatusError {
            status_code: StatusCode::INTERNAL_SERVER_ERROR,
            error: feldera_types::error::ErrorResponse {
                message: "Pipeline initialization was completed but the controller was not set."
                    .to_string(),
                error_code: Cow::from("ControllerMissingAfterInitialization"),
                details: json!({}),
            },
        }),
        PipelinePhase::Failed(e) => {
            if matches!(*e, ControllerError::RestoreInProgress) {
                Ok(ExtendedRuntimeStatus {
                    runtime_status: RuntimeStatus::Replaying,
                    runtime_status_details: RuntimeStatusDetails::default().serialize_guaranteed(),
                    runtime_desired_status,
                    storage_status_details,
                })
            } else {
                Err(controller_error_status(e))
            }
        }
        PipelinePhase::Suspended => Ok(ExtendedRuntimeStatus {
            runtime_status: RuntimeStatus::Suspended,
            runtime_status_details: RuntimeStatusDetails::default().serialize_guaranteed(),
            runtime_desired_status,
            storage_status_details,
        }),
    }
}

/// Retrieve whether a pipeline is suspendable or not.
#[get("/suspendable")]
async fn suspendable(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    let reasons = match state.controller()?.can_checkpoint() {
        Err(SuspendError::Permanent(errors)) => Some(errors),
        _ => None,
    };
    Ok(HttpResponse::Ok().json(SuspendableResponse::new(
        reasons.is_none(),
        reasons.unwrap_or_default(),
    )))
}

fn request_is_websocket(request: &HttpRequest) -> bool {
    request
        .headers()
        .get(header::CONNECTION)
        .and_then(|val| val.to_str().ok())
        .is_some_and(|conn| conn.to_ascii_lowercase().contains("upgrade"))
        && request
            .headers()
            .get(header::UPGRADE)
            .and_then(|val| val.to_str().ok())
            .is_some_and(|upgrade| upgrade.eq_ignore_ascii_case("websocket"))
}

#[get("/query")]
async fn query(
    state: WebData<ServerState>,
    args: Query<AdhocQueryArgs>,
    request: HttpRequest,
    stream: web::Payload,
) -> impl Responder {
    let args = args.into_inner();
    tracing::debug!("processing adhoc query: {:?}", args.sql);
    let controller = state.controller()?;
    if !request_is_websocket(&request) {
        stream_adhoc_result(&controller, &args).await
    } else {
        adhoc_websocket(controller, request, stream).await
    }
}

#[get("/stats")]
async fn stats(
    state: WebData<ServerState>,
    params: Query<StatsParams>,
) -> Result<HttpResponse, PipelineError> {
    let include_connector_errors = params.into_inner().include_connector_errors;
    Ok(HttpResponse::Ok().json(state.controller()?.api_status(include_connector_errors)))
}

/// Retrieves the error statistics across all endpoints.
fn retrieve_error_stats(
    controller_status: &ControllerStatus,
) -> (
    Vec<EndpointErrorStats<InputEndpointErrorMetrics>>,
    Vec<EndpointErrorStats<OutputEndpointErrorMetrics>>,
) {
    let inputs: Vec<EndpointErrorStats<InputEndpointErrorMetrics>> = controller_status
        .input_status()
        .values()
        .map(|input| EndpointErrorStats {
            metrics: InputEndpointErrorMetrics {
                endpoint_name: input.endpoint_name.clone(),
                num_transport_errors: input.metrics.num_transport_errors.load(Ordering::Acquire),
                num_parse_errors: input.metrics.num_parse_errors.load(Ordering::Acquire),
            },
        })
        .collect();

    let outputs: Vec<EndpointErrorStats<OutputEndpointErrorMetrics>> = controller_status
        .output_status()
        .values()
        .map(|output| EndpointErrorStats {
            metrics: OutputEndpointErrorMetrics {
                endpoint_name: output.endpoint_name.clone(),
                num_transport_errors: output.metrics.num_transport_errors.load(Ordering::Acquire),
                num_encode_errors: output.metrics.num_encode_errors.load(Ordering::Acquire),
            },
        })
        .collect();
    (inputs, outputs)
}

/// This endpoint returns a subset of stats that don't need updating and so is more performant than /stats
#[get("/stats/errors")]
async fn error_stats(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    let controller = state.controller()?;
    let controller_status = controller.status();
    let (inputs, outputs) = retrieve_error_stats(controller_status);
    Ok(HttpResponse::Ok().json(PipelineStatsErrorsResponse { inputs, outputs }))
}

/// Retrieve circuit metrics.
#[get("/metrics")]
async fn metrics_handler(
    state: WebData<ServerState>,
    query_params: web::Query<MetricsParameters>,
) -> Result<HttpResponse, PipelineError> {
    fn serialize_metrics<F>(controller: &Controller) -> String
    where
        F: MetricsFormatter,
    {
        let controller_status = controller.status();
        let mut metrics_writer = MetricsWriter::<F>::new();
        let labels = LabelStack::new();
        let labels = labels.with(
            "pipeline",
            controller_status
                .pipeline_config
                .name
                .as_ref()
                .map_or("unnamed", |s| s.as_str()),
        );
        let labels = if let Some(given_name) = &controller_status.pipeline_config.given_name {
            labels.with("pipeline_name", given_name)
        } else {
            labels
        };
        controller.write_metrics(&mut metrics_writer, &labels, controller_status);
        metrics_writer.into_output()
    }

    let controller = state.controller()?;
    match &query_params.format {
        MetricsFormat::Prometheus => Ok(HttpResponse::Ok()
            .content_type(mime::TEXT_PLAIN)
            .body(serialize_metrics::<PrometheusFormatter>(&controller))),
        MetricsFormat::Json => Ok(HttpResponse::Ok()
            .content_type(mime::APPLICATION_JSON)
            .body(serialize_metrics::<JsonFormatter>(&controller))),
    }
}

/// Retrieve time series for basic statistics.
#[get("/time_series")]
async fn time_series(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    let time_series = TimeSeries {
        now: Timestamp::now(),
        samples: state
            .controller()?
            .status()
            .time_series
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect(),
    };
    Ok(HttpResponse::Ok().json(time_series))
}

/// Stream time series for basic statistics.
///
/// Returns a snapshot of all existing time series data followed by a stream of
/// new time series data points as they become available. Each line in the response
/// is a JSON object representing a single time series data point.
#[get("/time_series_stream")]
async fn time_series_stream(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    let controller = state.controller()?;
    let controller_status = controller.status();

    // Get existing time series data as snapshot
    let existing_samples: Vec<_> = controller_status
        .time_series
        .lock()
        .unwrap()
        .iter()
        .cloned()
        .collect();

    // Subscribe to future updates
    let receiver = controller_status.time_series_notifier.subscribe();
    let stream = BroadcastStream::new(receiver);

    let response_stream = async_stream::stream! {
        // First, yield all existing samples
        for sample in existing_samples {
            let line = format!("{}\n", serde_json::to_string(&sample).unwrap());
            yield Ok::<_, actix_web::Error>(web::Bytes::from(line));
        }

        // Then yield new samples as they arrive
        let mut stream = stream;
        while let Some(result) = stream.next().await {
            if let Ok(sample) = result {
                let line = format!("{}\n", serde_json::to_string(&sample).unwrap());
                yield Ok::<_, actix_web::Error>(web::Bytes::from(line));
            }
        }
    };

    Ok(HttpResponse::Ok()
        .content_type("application/x-ndjson")
        .streaming(response_stream))
}

/// Returns static metadata associated with the circuit.  Can contain any
/// string, but the intention is to store information about the circuit (e.g.,
/// SQL code) in JSON format.
#[get("/metadata")]
async fn metadata(state: WebData<ServerState>) -> impl Responder {
    HttpResponse::Ok()
        .content_type(mime::APPLICATION_JSON)
        .body(state.metadata.clone())
}

#[get("/heap_profile")]
async fn heap_profile() -> impl Responder {
    #[cfg(all(target_os = "linux", feature = "with-heap-profiling"))]
    {
        let mut prof_ctl = jemalloc_pprof::PROF_CTL.as_ref().unwrap().lock().await;
        if !prof_ctl.activated() {
            return Err(PipelineError::HeapProfilerError {
                error: "jemalloc profiling is disabled".to_string(),
            });
        }
        match prof_ctl.dump_pprof() {
            Ok(profile) => Ok(HttpResponse::Ok()
                .content_type("application/protobuf")
                .insert_header(header::ContentEncoding::Identity)
                .body(profile)),
            Err(e) => Err(PipelineError::HeapProfilerError {
                error: e.to_string(),
            }),
        }
    }
    #[cfg(not(all(target_os = "linux", feature = "with-heap-profiling")))]
    {
        Err::<HttpResponse, PipelineError>(PipelineError::HeapProfilerError {
            error: "heap profiling is not available in this build".to_string(),
        })
    }
}

// Profile downloads.
//
// `/dump_json_profile` delivers a circuit profile.
// The profile size is O(workers x operators).
// The data flow is:
//
//   pipeline process:  [1] workers --> [2] circuit thread --> [3] blocking pool --> [4] actix worker
//   coordinator:       --> [5] (multihost only) combines the hosts' profiles
//   manager service:   --> [6] streaming proxy, or support-data collector
//   client:            --> [7] REST client, or the profiler UI reading a support bundle
//
// [1] Profiler (`dbsp::profile::Profiler`)
//     - runs on: every worker thread of the pipeline process
//     - what it does: walks the circuit and collects each operator's metadata
//     - produces: a `WorkerProfile`, i.e., `Map<operatorId, OperatorMeta>`
//
// [2] Circuit thread (`controller.rs`, `run_commands`)
//     - runs on: the controller's circuit thread, between circuit steps
//     - what it does: `CircuitDriver::json_profile` assembles worker replies
//     - produces: the engine's chunks of the document (for the static engine, a
//       `DbspProfile`, with every worker's `WorkerProfile`, a `HostProfile`
//       for the pod, and the circuit `Graph`, which `ProfileJsonWriter`
//       writes one worker per chunk)
//
// [3] Serializer (`json_profile_body`, this file)
//     - runs on: a Tokio blocking-pool thread, one `spawn_blocking` call per chunk
//     - what it does: makes the next chunk
//     - produces: one JSON chunk per worker
//
// [4] HTTP handler (`dump_json_profile`, this file)
//     - runs on: an actix worker thread
//     - what it does: yields each chunk as the client reads; the `Compress`
//       middleware gzips them when the client's `Accept-Encoding` requires it
//     - produces: a chunked HTTP response (never whole in memory), `application/json`,
//       with `Content-Encoding: gzip` when negotiated
//
// [5] Coordinator (`feldera-coordinator`, `crates/coord` in the cloud repository)
//     - runs on: its own process, in multihost pipelines only
//     - what it does: fetches each host's profile and combines them
//     - produces: one JSON response with the hosts' `worker_profiles`
//       and `hosts` concatenated
//
// [6] Pipeline manager, one of two variants
//     - runs on: the manager service
//     - what it does:
//         - the streaming proxy (`runner/interaction.rs`) serves the
//            public `circuit_profile`, `circuit_json_profile` and
//            `heap_profile` endpoints;
//          - the support-data collector (`api/support_data_collector.rs`)
//            fetches the profile on request, or every few minutes for
//            running pipelines
//     - produces:
//          - the proxy: the body unchanged, headers included;
//          - the collector: a database row holding the gzip-compressed JSON,
//            inserted in the support bundle as `circuit_profile.json.gz`
//
// [7] Client, one of two variants
//     - runs on: outside Feldera
//     - what it does:
//          - a REST client (`fda`, `curl`) writes the body to a file;
//          - the profiler UI (`js-packages/profiler-layout`) inflates the
//            `circuit_profile.json.gz` entry of a support bundle and parses the
//            JSON in the browser
//     - produces:
//          - the REST client: a file;
//          - the profiler UI: the profile displayed in the browser
//
// Within the pipeline process:
// - The circuit thread is busy only while the workers collect metadata; the
//   handler awaits the reply and never blocks it.
// - Serialization runs on the blocking pool, one worker at a time; at most one
//   worker's JSON exists in memory, never the whole profile.
// - actix polls the stream only as the client reads, so a slow client stalls
//   the serializer, not the circuit; a disconnected client drops the stream,
//   and no further worker is serialized.

/// The JSON profile as a stream of the engine's chunks.
///
/// Each chunk is made on the blocking pool, in order, and yielded before the
/// next one is started. An error aborts the body, which the client sees as a
/// truncated transfer.
fn json_profile_body(
    mut chunks: JsonProfileChunks,
) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> {
    async_stream::try_stream! {
        loop {
            let (chunk, rest) = spawn_blocking(move || {
                let chunk = chunks.next();
                (chunk, chunks)
            })
            .await
            .map_err(std::io::Error::other)?;
            chunks = rest;
            match chunk {
                Some(chunk) => yield Bytes::from(chunk?),
                None => break,
            }
        }
    }
}

#[cfg(any(test, feature = "testing"))]
pub mod test_http_helpers {
    use std::collections::BTreeMap;

    use actix_test::{PayloadError, TestServer, TestServerConfig};
    use actix_web::{
        App,
        http::StatusCode,
        middleware::Logger,
        web::{self, Data as WebData},
    };
    use std::{
        io::Write,
        path::Path,
        sync::Arc,
        thread::{self, sleep},
        time::{Duration, Instant},
    };

    use feldera_adapterlib::test::{Updates, ZSet, async_wait};
    use feldera_types::{
        adapter_stats::{ExternalControllerStatus, ExternalOutputEndpointMetrics},
        completion_token::{CompletionStatus, CompletionStatusResponse, CompletionTokenResponse},
        config::ProgramIr,
        program_schema::Relation,
        runtime_status::{
            BootstrapConfig, BootstrapPolicy, ExtendedRuntimeStatus, RuntimeDesiredStatus,
            RuntimeStatus,
        },
        transaction::ConcurrentBootstrapPhase,
    };
    use futures::{Stream, StreamExt};

    use serde_json::json;
    use tempfile::{NamedTempFile, TempDir};

    use super::{
        CLIENT_REQUEST_TIMEOUT, InitializationState, PipelinePhase, ServerArgs, ServerState,
        bootstrap, build_app, error_handler, get_status, parse_config,
    };
    use crate::{
        Controller, ControllerError,
        controller::ControllerBuilder,
        engine::ProgramLoader,
        ensure_default_crypto_provider,
        server::test_http::{TestHttpSender, batches_zset},
        test::{
            engine_test,
            pipeline::{PipelineTestEngine, TestCircuit},
            read,
            suites::controller::{for_ids, identity, relation},
        },
        transport::http::Chunk,
    };
    use tracing::trace;
    use uuid::Uuid;

    /// Per-request timeout for the test HTTP client.
    ///
    /// awc defaults to a 5s response timeout, shorter than the harness's own 20s
    /// `async_wait`/completion budgets. Under CI load (or a k8s CPU-quota freeze)
    /// the in-process server can stall past 5s and trip that deadline, panicking an
    /// otherwise-healthy request. The `/ingress` POST is non-idempotent and cannot
    /// be retried safely, so we widen the client deadline and let the higher-level
    /// waits govern liveness.
    pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

    /// Returns actix-test's server configuration with the pipeline server's client
    /// request timeout.
    ///
    /// actix-test keeps actix's 5 s timeout, so a handler that holds the test
    /// server's only worker for 5 s fails the new connections waiting behind it
    /// with 408 Request Timeout.
    fn test_server_config() -> TestServerConfig {
        actix_test::config().client_request_timeout(CLIENT_REQUEST_TIMEOUT)
    }

    /// Writes `config` to a temporary file, as a launcher writes `config.json`.
    pub(super) fn json_config_file(config: &serde_json::Value) -> NamedTempFile {
        let mut config_file = NamedTempFile::new().unwrap();
        config_file
            .write_all(config.to_string().as_bytes())
            .unwrap();
        config_file
    }

    /// A completed suspend must read back as `Suspended` while the controller is
    /// still registered.
    ///
    /// The `/suspend` task records [`PipelinePhase::Suspended`] only after
    /// `async_suspend` returns, so a poll in between sees a live controller whose
    /// circuit is already `Terminated`. Reporting that as a fatal
    /// `PipelineTerminated` is what flaked `suspend_and_resume_demos`.
    /// Suspending the controller directly, without going through `/suspend`,
    /// leaves the state in exactly that window.
    #[engine_test(requires(Storage, Checkpoints, SuspendResume))]
    pub fn completed_suspend_is_reported_before_the_phase_is_recorded(
        engine: &dyn PipelineTestEngine,
    ) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            std::fs::create_dir(&storage_dir).unwrap();
            let config_json = json!({
                "name": "test",
                "workers": 2,
                "storage_config": {
                    "path": storage_dir,
                },
                "storage": true,
                "clock_resolution_usecs": null,
                "inputs": {},
                "outputs": {},
            });
            let (_server, state) = start_test_server_with_state(
                engine,
                &config_json,
                Uuid::now_v7(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
                None,
            )
            .await;

            state
                .controller()
                .expect("controller present")
                .async_suspend()
                .await
                .expect("suspend succeeds");

            // The window: the controller is still registered and the phase still says
            // the pipeline is initialized.
            assert!(matches!(
                state.phase(),
                PipelinePhase::InitializationComplete
            ));
            assert!(state.controller().is_ok());

            let status = get_status(&state, false).expect("a completed suspend is not an error");
            assert!(
                matches!(status.runtime_status, RuntimeStatus::Suspended),
                "a completed suspend read back as {:?}",
                status.runtime_status
            );
        })
    }

    /// `/status` must report a fatal controller error that arrives after the
    /// controller is published but before the phase is.
    ///
    /// The circuit thread reports initialization complete and then immediately
    /// enters its step loop (see `CircuitThread::run`), so a fatal error from its
    /// first steps races the tail of `do_bootstrap`, which publishes the
    /// controller and the phase in two separate steps.  An error landing between
    /// them leaves the controller deallocated, so the phase must stay `Failed`
    /// rather than being overwritten with `InitializationComplete`: `/status`
    /// reports a controller-less `InitializationComplete` as the fatal
    /// `ControllerMissingAfterInitialization`, which masks the real error and
    /// makes the pipeline manager record that instead.
    #[engine_test(requires(Storage))]
    pub fn fatal_error_during_bootstrap_tail_is_reported(engine: &dyn PipelineTestEngine) {
        ensure_default_crypto_provider();

        let tempdir = TempDir::new().unwrap();
        let storage_dir = tempdir.path().join("storage");
        std::fs::create_dir(&storage_dir).unwrap();
        let config_json = json!({
            "name": "test",
            "workers": 2,
            "storage_config": {
                "path": storage_dir,
            },
            "storage": true,
            "clock_resolution_usecs": null,
            "inputs": {},
            "outputs": {},
        });
        let config_file = json_config_file(&config_json);
        let config = parse_config(config_file.path().display().to_string()).unwrap();
        let builder = ControllerBuilder::new(&config, &engine.open_storage()).unwrap();

        let state = WebData::new(ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::default(),
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::from(BootstrapPolicy::Allow),
            Uuid::now_v7(),
            None,
            None,
            None,
            None,
        ));

        {
            let state = state.clone();
            let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
            thread::spawn(move || bootstrap(builder, factory, state))
        }
        .join()
        .unwrap();

        // Baseline: a healthy pipeline reports a status, not an error.
        assert!(get_status(&state, false).is_ok());

        // Rewind to just before the bootstrap tail publishes its result.
        let controller = state.abandon_controller().expect("controller present");

        // The circuit thread reports a fatal error, which must be recorded even
        // though there is no controller to deallocate yet.
        let weak = Arc::downgrade(&state.clone().into_inner());
        error_handler(
            &weak,
            state.program_generation(),
            Arc::new(ControllerError::DbspPanic),
            None,
        );

        // The bootstrap tail then finishes, and must not claim success.
        assert!(
            state.complete_initialization(controller).is_err(),
            "the bootstrap tail published a controller that a failure invalidated"
        );

        let error = get_status(&state, false)
            .expect_err("a pipeline that hit a fatal error must report an error");
        assert_ne!(
            error.error.error_code.as_ref(),
            "ControllerMissingAfterInitialization",
            "the bootstrap tail masked the fatal error"
        );
        assert_eq!(error.error.error_code.as_ref(), "DbspPanic");
    }

    /// Initialization whose result is refused must stop the circuit it built.
    ///
    /// The failure that refuses publication was recorded before the controller
    /// existed, so `fail` had no controller to stop, and a circuit whose step
    /// fails keeps stepping (see `CircuitThread::step_circuit`). The bootstrap() tail
    /// holds the only remaining reference to that circuit, so dropping it instead
    /// of stopping it leaves the circuit running with nobody able to reach it,
    /// still holding the storage lock that the next pipeline process needs.
    #[engine_test(requires(Storage))]
    pub fn a_refused_bootstrap_result_stops_the_circuit(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            std::fs::create_dir(&storage_dir).unwrap();
            let config_json = json!({
                "name": "test",
                "workers": 2,
                "storage_config": {
                    "path": storage_dir,
                },
                "storage": true,
                "clock_resolution_usecs": null,
                "inputs": {},
                "outputs": {},
            });
            let config_file = json_config_file(&config_json);
            let config = parse_config(config_file.path().display().to_string()).unwrap();
            let builder = ControllerBuilder::new(&config, &engine.open_storage()).unwrap();

            let state = WebData::new(ServerState::new(
                PipelinePhase::Initializing(InitializationState::Starting),
                String::default(),
                RuntimeDesiredStatus::Paused,
                BootstrapConfig::from(BootstrapPolicy::Allow),
                Uuid::now_v7(),
                None,
                None,
                None,
                None,
            ));

            // Record the failure before initialization starts, so the tail is
            // certain to refuse the controller it builds.
            let weak = Arc::downgrade(&state.clone().into_inner());
            error_handler(
                &weak,
                state.program_generation(),
                Arc::new(ControllerError::DbspPanic),
                None,
            );

            let bootstrap_state = state.clone();
            let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
            tokio::task::spawn_blocking(move || bootstrap(builder, factory, bootstrap_state))
                .await
                .unwrap();

            // Nothing was published and the failure stands.
            assert!(state.controller().is_err());
            assert!(matches!(state.phase(), PipelinePhase::Failed(_)));

            // The circuit was stopped, so it has let go of the storage lock.
            wait_for_storage_unlock(engine, &storage_dir).await;
        })
    }

    pub(crate) async fn get_stats(server: &TestServer) -> ExternalControllerStatus {
        server
            .get("/stats")
            .timeout(REQUEST_TIMEOUT)
            .send()
            .await
            .unwrap()
            .json::<ExternalControllerStatus>()
            .await
            .unwrap()
    }

    pub(crate) async fn get_completion_status(
        server: &TestServer,
        token: &str,
    ) -> CompletionStatusResponse {
        server
            .get(format!("/completion_status?token={token}"))
            .send()
            .await
            .unwrap()
            .json::<CompletionStatusResponse>()
            .await
            .unwrap()
    }

    /// A multihost pipeline of hosts in this process, each a pipeline server
    /// that runs the test circuit.  The test acts as the coordinator: it
    /// activates the hosts and requests each step, as the coordinator does.
    pub(crate) struct MultihostTestPipeline {
        pub(crate) servers: Vec<TestServer>,
        pub(crate) states: Vec<WebData<ServerState>>,

        /// The step that the hosts run next.
        step: feldera_types::coordination::Step,
    }

    impl MultihostTestPipeline {
        /// Starts `n_hosts` hosts of `workers_per_host` workers each, with
        /// pipeline configuration `config`, which needs no `workers` or
        /// `multihost`.  Each output connector in `config` goes to the host
        /// that `output_assignment` gives its stream, or host 0, except that a
        /// distributed output connector goes to every host.
        pub(crate) async fn start(
            engine: &dyn PipelineTestEngine,
            n_hosts: usize,
            workers_per_host: usize,
            config: &serde_json::Value,
            output_assignment: &[(&str, usize)],
        ) -> Self {
            Self::start_with_storage(
                engine,
                n_hosts,
                workers_per_host,
                config,
                output_assignment,
                &[],
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("{error}"))
        }

        /// Like [Self::start], but each host keeps its storage in its entry of
        /// `storage_dirs`, if there is one, and starts from its entry of
        /// `checkpoints`, if that is given.  Returns an error if a host fails
        /// to start.
        ///
        /// The view's persistent id is the one that `config`'s `program_ir`
        /// gives it, as [test_program_ir] builds it, or `v0`.
        pub(crate) async fn start_with_storage(
            engine: &dyn PipelineTestEngine,
            n_hosts: usize,
            workers_per_host: usize,
            config: &serde_json::Value,
            output_assignment: &[(&str, usize)],
            storage_dirs: &[std::path::PathBuf],
            checkpoints: Option<&[Uuid]>,
        ) -> Result<Self, String> {
            Self::serve(
                engine,
                n_hosts,
                workers_per_host,
                config,
                output_assignment,
                storage_dirs,
            )
            .activate(checkpoints)
            .await
        }

        /// The first half of [Self::start_with_storage]: starts the hosts, but does not activate
        /// them, so that a test can query them first, as the coordinator does.
        pub(crate) fn serve(
            engine: &dyn PipelineTestEngine,
            n_hosts: usize,
            workers_per_host: usize,
            config: &serde_json::Value,
            output_assignment: &[(&str, usize)],
            storage_dirs: &[std::path::PathBuf],
        ) -> MultihostTestHosts {
            Self::serve_circuit(
                engine,
                n_hosts,
                workers_per_host,
                config,
                output_assignment,
                storage_dirs,
                None,
            )
        }

        /// Like [Self::serve], but each host runs `circuit`, if it is given, instead of the
        /// identity circuit over [relation].
        pub(crate) fn serve_circuit(
            engine: &dyn PipelineTestEngine,
            n_hosts: usize,
            workers_per_host: usize,
            config: &serde_json::Value,
            output_assignment: &[(&str, usize)],
            storage_dirs: &[std::path::PathBuf],
            circuit: Option<TestCircuit>,
        ) -> MultihostTestHosts {
            let mut config = config.clone();
            let view_persistent_id = config
                .pointer("/program_ir/mir/1/persistent_id")
                .and_then(|id| id.as_str())
                .unwrap_or("v0")
                .to_string();
            config["workers"] = json!(n_hosts * workers_per_host);
            config["multihost"] = json!({"hosts": n_hosts});
            let pipeline_config: feldera_types::config::PipelineConfig =
                serde_json::from_value(config.clone()).unwrap();
            let output_assignment: BTreeMap<String, usize> = output_assignment
                .iter()
                .map(|(stream, host)| (stream.to_string(), *host))
                .collect();

            // Pick a free port for each host's exchange.
            // Bind each host's exchange socket now, and keep it for the host,
            // so that no other test can take the address in the meantime.
            let listeners: Vec<_> = (0..n_hosts)
                .map(|_| Arc::new(std::net::TcpListener::bind("127.0.0.1:0").unwrap()))
                .collect();
            let exchanges: Vec<_> = listeners
                .iter()
                .map(|listener| (listener.local_addr().unwrap(), workers_per_host))
                .collect();

            let mut servers = Vec::new();
            let mut states = Vec::new();
            for (host, listener) in listeners.into_iter().enumerate() {
                let mut config = config.clone();
                if let Some(dir) = storage_dirs.get(host) {
                    config["storage"] = json!(true);
                    config["storage_config"] = json!({"path": dir});
                }
                let config_file = json_config_file(&config);
                let config = parse_config(config_file.path().display().to_string()).unwrap();
                let builder = ControllerBuilder::new(&config, &engine.open_storage()).unwrap();
                let deployment_id = Uuid::new_v4();
                let state = WebData::new(ServerState::new(
                    PipelinePhase::Initializing(InitializationState::Starting),
                    String::default(),
                    RuntimeDesiredStatus::Coordination,
                    BootstrapConfig::from(BootstrapPolicy::Allow),
                    deployment_id,
                    None,
                    builder.storage(),
                    None,
                    None,
                ));
                let _ = state
                    .distributable_outputs
                    .set(config.distributable_outputs());
                let circuit = circuit.clone().unwrap_or_else(|| TestCircuit::Identity {
                    relation: relation(),
                    persistent_output_ids: vec![Some(view_persistent_id.clone())],
                    input_properties: Vec::new(),
                    materialized: true,
                    persistent_ids: true,
                    table_version: 0,
                    attribute_defaults: BTreeMap::new(),
                });
                let factory = engine.circuit_factory(&circuit, None).unwrap();
                let factory: crate::engine::CircuitFactory = Box::new(move |mut params| {
                    params.exchange_listener = Some(listener);
                    factory(params)
                });
                thread::spawn({
                    let state = state.clone();
                    move || bootstrap(builder, factory, state)
                });
                servers.push(actix_test::start_with(test_server_config(), {
                    let state = state.clone();
                    move || build_app(App::new().wrap(Logger::default()), state.clone())
                }));
                states.push(state);
            }

            MultihostTestHosts {
                activated: vec![false; servers.len()],
                send_host_urls: true,
                send_distributed_outputs: true,
                withheld_outputs: Default::default(),
                servers,
                states,
                exchanges,
                pipeline_config,
                output_assignment,
            }
        }
    }

    /// The hosts of a [MultihostTestPipeline] that are running but not activated yet (see
    /// [MultihostTestPipeline::serve]).
    pub(crate) struct MultihostTestHosts {
        pub(crate) servers: Vec<TestServer>,
        pub(crate) states: Vec<WebData<ServerState>>,
        exchanges: Vec<(std::net::SocketAddr, usize)>,
        pipeline_config: feldera_types::config::PipelineConfig,
        output_assignment: BTreeMap<String, usize>,

        /// Whether each host has been activated.
        activated: Vec<bool>,

        /// Whether the activations send each host's URL, as a coordinator that predates
        /// `CoordinationActivate::host_urls` does not.
        pub(crate) send_host_urls: bool,

        /// Whether the activations name the distributed output connectors, as a coordinator that
        /// predates `CoordinationActivate::distributed_outputs` does not.  Without the list, the
        /// activations distribute the connectors that `legacy_output_distribution` accepts, as
        /// such a coordinator does.
        pub(crate) send_distributed_outputs: bool,

        /// Output connectors that the activations do not distribute, as a coordinator does when
        /// some host cannot distribute them.
        pub(crate) withheld_outputs: std::collections::BTreeSet<String>,
    }

    impl MultihostTestHosts {
        /// Activates `host` alone, from its entry of `checkpoints`, if that is given, as the
        /// coordinator activates host 0 first when an input connector needs host 0's choice.
        /// Does not wait for the host to start.
        pub(crate) async fn activate_host(&mut self, host: usize, checkpoints: Option<&[Uuid]>) {
            let incarnation_uuid = self.states[host].incarnation_uuid;
            let response = self
                .try_activate_host(host, checkpoints, Some(incarnation_uuid))
                .await;
            assert!(response.status().is_success(), "activating host {host}");
            self.activated[host] = true;
        }

        /// Sends `host` the activation that [Self::activate_host] sends, but with
        /// `incarnation_uuid`, and returns the response.
        pub(crate) async fn try_activate_host(
            &self,
            host: usize,
            checkpoints: Option<&[Uuid]>,
            incarnation_uuid: Option<Uuid>,
        ) -> awc::ClientResponse<actix_web::dev::Decompress<actix_web::dev::Payload>> {
            use feldera_types::coordination::CoordinationActivate;

            let host_urls: Vec<String> = if self.send_host_urls {
                self.servers.iter().map(|server| server.url("/")).collect()
            } else {
                Vec::new()
            };
            // As the coordinator does, a distributed connector goes to every host, and any other
            // connector, including one that cannot be distributed, to the host that the stream is
            // assigned to.  Every host reports the same connectors as distributable, because they
            // have the same configuration.
            let distributed: std::collections::BTreeSet<String> = if self.send_distributed_outputs {
                self.pipeline_config
                    .distributable_outputs()
                    .into_keys()
                    .filter(|name| !self.withheld_outputs.contains(name))
                    .collect()
            } else {
                self.pipeline_config
                    .outputs
                    .iter()
                    .filter(|(_, output)| {
                        feldera_types::coordination::legacy_output_distribution(
                            &output.connector_config,
                        )
                    })
                    .map(|(name, _)| name.to_string())
                    .collect()
            };
            let outputs = self
                .pipeline_config
                .outputs
                .iter()
                .filter(|(name, output)| {
                    distributed.contains(name.as_ref())
                        || self
                            .output_assignment
                            .get(&*output.stream)
                            .copied()
                            .unwrap_or(0)
                            == host
                })
                .map(|(name, output)| (name.clone(), output.clone()))
                .collect();
            let activate = CoordinationActivate {
                exchanges: self.exchanges.clone(),
                local_address: self.exchanges[host].0,
                desired_status: RuntimeDesiredStatus::Running,
                checkpoint: checkpoints.map(|checkpoints| checkpoints[host]),
                inputs: BTreeMap::new(),
                outputs,
                output_assignment: self.output_assignment.clone(),
                input_distribution: BTreeMap::new(),
                input_choices: BTreeMap::new(),
                host_urls,
                distributed_outputs: self.send_distributed_outputs.then_some(distributed),
                synchronized_inputs: Default::default(),
                incarnation_uuid,
            };
            self.servers[host]
                .post("/coordination/activate")
                .send_json(&activate)
                .await
                .unwrap()
        }

        /// The second half of [MultihostTestPipeline::start_with_storage]: activates the hosts
        /// that are not activated yet, each from its entry of `checkpoints`, if that is given,
        /// and waits for all of them to start.
        pub(crate) async fn activate(
            mut self,
            checkpoints: Option<&[Uuid]>,
        ) -> Result<MultihostTestPipeline, String> {
            for host in 0..self.servers.len() {
                if !self.activated[host] {
                    self.activate_host(host, checkpoints).await;
                }
            }
            let Self {
                servers, states, ..
            } = self;

            // Wait for every host's controller.
            for state in &states {
                let started = tokio::time::timeout(Duration::from_secs(30), async {
                    loop {
                        if state.controller().is_ok() {
                            return Ok(());
                        }
                        if let PipelinePhase::InitializationError(error)
                        | PipelinePhase::Failed(error) = state.phase()
                        {
                            return Err(format!("a host did not start (failed: {error})"));
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| {
                    let phase = match state.phase() {
                        PipelinePhase::Initializing(state) => format!("initializing: {state:?}"),
                        _ => "other".into(),
                    };
                    Err(format!("a host did not start ({phase})"))
                });
                started?;
            }

            let mut pipeline = MultihostTestPipeline {
                servers,
                states,
                step: 0,
            };
            pipeline.step = pipeline.step_status(0).await.step;
            Ok(pipeline)
        }
    }

    impl MultihostTestPipeline {
        /// Returns the first line of `host`'s stream at `path`, as JSON.
        pub(crate) async fn first_line<T: serde::de::DeserializeOwned>(
            &self,
            host: usize,
            path: &str,
        ) -> T {
            let mut response = self.servers[host].get(path).send().await.unwrap();
            let mut line = Vec::new();
            while !line.ends_with(b"\n") {
                line.extend_from_slice(&response.next().await.unwrap().unwrap());
            }
            let end = line.iter().position(|&b| b == b'\n').unwrap();
            serde_json::from_slice(&line[..end]).unwrap()
        }

        /// Waits until every host reports checkpoint status `wanted`.
        async fn wait_checkpoint_status(
            &self,
            wanted: feldera_types::coordination::CheckpointCoordination,
        ) {
            use feldera_types::coordination::CheckpointCoordination;
            for host in 0..self.servers.len() {
                tokio::time::timeout(Duration::from_secs(30), async {
                    loop {
                        let status: CheckpointCoordination = self
                            .first_line(host, "/coordination/checkpoint/status")
                            .await;
                        match status {
                            status if status == wanted => return,
                            CheckpointCoordination::Error(error) => {
                                panic!("host {host} failed to checkpoint: {error}")
                            }
                            _ => tokio::time::sleep(Duration::from_millis(10)).await,
                        }
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("host {host} never reported {wanted:?}"));
            }
        }

        /// Takes a checkpoint on every host, as the coordinator does, and
        /// returns each host's checkpoint id.
        pub(crate) async fn checkpoint(&self) -> Vec<Uuid> {
            self.checkpoint_metadata(Some(Uuid::now_v7()))
                .await
                .into_iter()
                .map(|cpm| cpm.uuid)
                .collect()
        }

        /// Takes a checkpoint on every host, as the coordinator does, and
        /// returns each host's checkpoint.  Sends `multihost_uuid` in the
        /// prepare request, or no body if it is `None`, as a legacy
        /// coordinator does.
        pub(crate) async fn checkpoint_metadata(
            &self,
            multihost_uuid: Option<Uuid>,
        ) -> Vec<feldera_types::checkpoint::CheckpointMetadata> {
            use feldera_types::coordination::CheckpointCoordination;
            for server in &self.servers {
                let request = server.post("/coordination/checkpoint/prepare");
                let request = match multihost_uuid {
                    Some(multihost_uuid) => {
                        request.send_json(&json!({ "multihost_uuid": multihost_uuid }))
                    }
                    None => request.send(),
                };
                let response = request.await.unwrap();
                assert!(response.status().is_success());
            }
            self.wait_checkpoint_status(CheckpointCoordination::Ready)
                .await;
            for server in &self.servers {
                let response = server
                    .post("/coordination/checkpoint/release")
                    .send()
                    .await
                    .unwrap();
                assert!(response.status().is_success());
            }
            self.wait_checkpoint_status(CheckpointCoordination::Done)
                .await;
            let mut ids = Vec::new();
            for server in &self.servers {
                let checkpoints: Vec<feldera_types::checkpoint::CheckpointMetadata> = server
                    .get("/checkpoints")
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                ids.push(
                    checkpoints
                        .last()
                        .expect("the host has a checkpoint")
                        .clone(),
                );
            }
            ids
        }

        /// Stops every host and waits until each releases its entry of
        /// `storage_dirs`.
        pub(crate) async fn stop(
            self,
            engine: &dyn PipelineTestEngine,
            storage_dirs: &[std::path::PathBuf],
        ) {
            let stops: Vec<_> = self
                .states
                .iter()
                .map(|state| {
                    let controller = state.abandon_controller().expect("controller present");
                    tokio::task::spawn_blocking(move || controller.stop())
                })
                .collect();
            for stop in stops {
                stop.await.unwrap().expect("controller stops cleanly");
            }
            for dir in storage_dirs {
                wait_for_storage_unlock(engine, dir).await;
            }
        }

        /// Returns `host`'s first step status.
        async fn step_status(&self, host: usize) -> feldera_types::coordination::StepStatus {
            let mut response = self.servers[host]
                .get("/coordination/step/status")
                .send()
                .await
                .unwrap();
            let mut line = Vec::new();
            while !line.ends_with(b"\n") {
                line.extend_from_slice(&response.next().await.unwrap().unwrap());
            }
            let end = line.iter().position(|&b| b == b'\n').unwrap();
            serde_json::from_slice(&line[..end]).unwrap()
        }

        /// Runs one step on every host, as the coordinator does, and waits
        /// until every host has finished it.
        pub(crate) async fn step(&mut self) {
            use feldera_types::coordination::{StepAction, StepInputs, StepRequest};

            let request = StepRequest::new(self.step, StepAction::Step, StepInputs::All);
            for server in &self.servers {
                let response = server
                    .post("/coordination/step/request")
                    .send_json(&request)
                    .await
                    .unwrap();
                assert!(response.status().is_success());
            }
            for host in 0..self.servers.len() {
                tokio::time::timeout(Duration::from_secs(30), async {
                    while self.step_status(host).await.step <= self.step {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("host {host} did not finish step {}", self.step));
            }
            self.step += 1;
        }
    }

    pub(crate) async fn print_stats(server: &TestServer) {
        let stats = serde_json::to_string_pretty(&get_stats(server).await).unwrap();

        println!("{stats}")
    }

    pub(crate) async fn start_test_server(
        engine: &dyn PipelineTestEngine,
        config_json: &serde_json::Value,
        deployment_id: Uuid,
    ) -> TestServer {
        start_test_server_with_options(
            engine,
            config_json,
            deployment_id,
            BootstrapConfig::from(BootstrapPolicy::Allow),
            &[None],
        )
        .await
    }

    pub(crate) async fn start_test_server_with_options(
        engine: &dyn PipelineTestEngine,
        config_json: &serde_json::Value,
        deployment_id: Uuid,
        bootstrap_config: BootstrapConfig,
        persistent_output_ids: &[Option<&str>],
    ) -> TestServer {
        start_test_server_with_state(
            engine,
            config_json,
            deployment_id,
            bootstrap_config,
            persistent_output_ids,
            None,
        )
        .await
        .0
    }

    /// A `program_ir` describing one input table and one view, the shape of the
    /// test circuit. `view_persistent_id` identifies the view's state: giving
    /// two restarts different ids makes `compute_pipeline_diff` report the view
    /// as modified, exactly as a changed view definition does in a compiled
    /// pipeline.
    pub(crate) fn test_program_ir(view_persistent_id: &str) -> ProgramIr {
        ProgramIr {
            mir: serde_json::from_value(serde_json::json!({
                "0": {
                    "operation": "source",
                    "table": "test_input1",
                    "persistent_id": "test_input1",
                },
                "1": {
                    "operation": "sink",
                    "view": "test_output1",
                    "persistent_id": view_persistent_id,
                },
            }))
            .unwrap(),
            program_schema: serde_json::json!({ "inputs": [], "outputs": [] }),
            circuit_ir: None,
            udf_library: None,
        }
    }

    /// Like [start_test_server_with_options], but also returns the
    /// [ServerState] so a test can reach the controller directly (e.g. to
    /// simulate an ungraceful crash via [crash_pipeline]).
    ///
    /// `program_ir` is injected into the pipeline config. The test circuit is a
    /// Rust closure with no compiled program, so its checkpoint normally carries
    /// no program info, which makes `compute_pipeline_diff` fail and forces the
    /// journal to be discarded on restart (no replay). Injecting an identical
    /// `program_ir` makes the diff empty across a same-program restart, so the
    /// journal is replayed, as the fault-tolerant replay path needs in-process. Injecting IRs that differ makes the diff report the
    /// change, as it does for a recompiled program.
    pub(crate) async fn start_test_server_with_state(
        engine: &dyn PipelineTestEngine,
        config_json: &serde_json::Value,
        deployment_id: Uuid,
        bootstrap_config: BootstrapConfig,
        persistent_output_ids: &[Option<&str>],
        program_ir: Option<ProgramIr>,
    ) -> (TestServer, WebData<ServerState>) {
        start_test_server_for(
            engine,
            config_json,
            deployment_id,
            bootstrap_config,
            persistent_output_ids,
            program_ir,
            relation(),
            BTreeMap::new(),
        )
        .await
    }

    /// Serves `controller`, which has started, on a test server with every route of a running
    /// pipeline's server. An engine tests the programs that it builds itself through it.
    pub fn serve_running_controller(controller: Controller) -> TestServer {
        // The client that the test server makes needs the crypto provider that the server picks.
        ensure_default_crypto_provider();
        let state = WebData::new(ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::default(),
            RuntimeDesiredStatus::Running,
            BootstrapConfig::from(BootstrapPolicy::Allow),
            Uuid::new_v4(),
            None,
            None,
            None,
            None,
        ));
        assert!(
            state.complete_initialization(controller).is_ok(),
            "a new server state takes the controller"
        );
        actix_test::start_with(test_server_config(), move || {
            build_app(App::new(), state.clone())
        })
    }

    /// Like [`start_test_server_with_state`], but the tables and views of the
    /// circuit have the columns of `relation`, and the tables' columns in
    /// `attribute_defaults` read connector attributes by default.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start_test_server_for(
        engine: &dyn PipelineTestEngine,
        config_json: &serde_json::Value,
        deployment_id: Uuid,
        bootstrap_config: BootstrapConfig,
        persistent_output_ids: &[Option<&str>],
        program_ir: Option<ProgramIr>,
        relation: Relation,
        attribute_defaults: BTreeMap<String, String>,
    ) -> (TestServer, WebData<ServerState>) {
        start_test_server_with_loader(
            engine,
            config_json,
            deployment_id,
            bootstrap_config,
            persistent_output_ids,
            program_ir,
            relation,
            attribute_defaults,
            None,
        )
        .await
    }

    /// Like [`start_test_server_for`], but with `POST /testing/load` served by
    /// `program_loader`, if there is one.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start_test_server_with_loader(
        engine: &dyn PipelineTestEngine,
        config_json: &serde_json::Value,
        deployment_id: Uuid,
        bootstrap_config: BootstrapConfig,
        persistent_output_ids: &[Option<&str>],
        program_ir: Option<ProgramIr>,
        relation: Relation,
        attribute_defaults: BTreeMap<String, String>,
        program_loader: Option<Box<dyn ProgramLoader>>,
    ) -> (TestServer, WebData<ServerState>) {
        let config_file = json_config_file(config_json);

        println!("Creating HTTP server");

        let args = ServerArgs {
            config_file: config_file.path().display().to_string(),
            metadata_file: None,
            bind_address: "127.0.0.1".to_string(),
            default_port: None,
            storage_location: None,
            fips: false,
            enable_https: false,
            https_tls_cert_path: None,
            https_tls_key_path: None,
            require_client_certificates: false,
            extra_client_certificate_uris: Vec::new(),
            initial: RuntimeDesiredStatus::Paused,
            bootstrap_policy: bootstrap_config.active_bootstrap_policy(),
            silent_bootstrap: bootstrap_config.silent_bootstrap,
            concurrent_bootstrap: bootstrap_config.concurrent_bootstrap,
            deployment_id,
            host_id: None,
            enable_program_load: false,
        };

        let mut config = parse_config(&args.config_file).unwrap();
        if let Some(program_ir) = program_ir {
            config.program_ir = Some(Arc::new(program_ir));
        }
        let builder = ControllerBuilder::new(&config, &engine.open_storage()).unwrap();
        // The state reads the storage of the pipeline through the builder, as a server does.
        let state = WebData::new(ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::default(),
            RuntimeDesiredStatus::Paused,
            bootstrap_config,
            deployment_id,
            None,
            builder.storage(),
            None,
            None,
        ));
        let state_clone = state.clone();
        let circuit = TestCircuit::Identity {
            relation,
            persistent_output_ids: persistent_output_ids
                .iter()
                .map(|id| id.map(str::to_string))
                .collect(),
            input_properties: Vec::new(),
            materialized: true,
            persistent_ids: true,
            table_version: 0,
            attribute_defaults,
        };
        let factory = engine.circuit_factory(&circuit, None).unwrap();
        thread::spawn(move || bootstrap(builder, factory, state_clone));
        if let Some(loader) = program_loader {
            state.enable_program_load(loader, engine.open_storage());
        }

        let state_ret = state.clone();
        let server = actix_test::start_with(test_server_config(), move || {
            build_app(App::new().wrap(Logger::default()), state.clone())
        });

        let start = Instant::now();
        while server.get("/stats").send().await.unwrap().status() == StatusCode::SERVICE_UNAVAILABLE
        {
            assert!(start.elapsed() < Duration::from_millis(20_000));
            sleep(Duration::from_millis(200));
        }

        (server, state_ret)
    }

    /// Downloads the JSON circuit profile from a running pipeline.
    #[engine_test(requires(Profiles))]
    pub fn profiles_stream_from_running_pipeline(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            use std::io::Read;
            crate::ensure_default_crypto_provider();

            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;
            start_pipeline(&server).await;

            // Without `Accept-Encoding` the JSON profile streams uncompressed.
            let mut plain = server
                .get("/dump_json_profile")
                .no_decompress()
                .send()
                .await
                .unwrap();
            assert_eq!(plain.status(), StatusCode::OK);
            assert!(plain.headers().get("content-encoding").is_none());
            assert_eq!(
                plain.headers().get("transfer-encoding").unwrap(),
                "chunked",
                "the profile must stream rather than be buffered"
            );
            let plain_body = plain.body().limit(64 << 20).await.unwrap();
            let plain_json: serde_json::Value = serde_json::from_slice(&plain_body).unwrap();
            let workers = plain_json["worker_profiles"].as_array().unwrap().len();
            assert!(workers > 0);
            // The one host ran every worker.
            let hosts = plain_json["hosts"].as_array().unwrap();
            assert_eq!(hosts.len(), 1);
            assert_eq!(hosts[0]["ordinal"], 0);
            assert_eq!(hosts[0]["workers"], json!({"start": 0, "end": workers}));

            // With `Accept-Encoding: gzip` it arrives gzip-compressed, with the same content.
            let mut gz = server
                .get("/dump_json_profile")
                .insert_header(("accept-encoding", "gzip"))
                .no_decompress()
                .send()
                .await
                .unwrap();
            assert_eq!(gz.status(), StatusCode::OK);
            assert_eq!(gz.headers().get("content-encoding").unwrap(), "gzip");
            let gz_body = gz.body().limit(64 << 20).await.unwrap();
            let mut decoded = Vec::new();
            flate2::read::GzDecoder::new(&gz_body[..])
                .read_to_end(&mut decoded)
                .unwrap();
            let gz_json: serde_json::Value = serde_json::from_slice(&decoded).unwrap();
            assert_eq!(
                gz_json["worker_profiles"].as_array().unwrap().len(),
                workers
            );
            assert_eq!(gz_json["graph"], plain_json["graph"]);
        })
    }

    /// Simulate an ungraceful crash of a fault-tolerant pipeline: terminate the
    /// circuit without writing a checkpoint (unlike `/suspend`), so the journal
    /// tail must be replayed on the next restart, and wait for the storage lock
    /// to be released so a new server can reopen the same storage directory.
    pub(crate) async fn crash_pipeline(
        engine: &dyn PipelineTestEngine,
        state: &WebData<ServerState>,
        storage_dir: &Path,
    ) {
        let controller = state.abandon_controller().expect("controller present");
        tokio::task::spawn_blocking(move || controller.stop())
            .await
            .unwrap()
            .expect("controller stops cleanly");
        wait_for_storage_unlock(engine, storage_dir).await;
    }

    /// Returns the CSV rows of `chunk`, each of which must have weight 1.
    fn decode_chunk_records(chunk: &Chunk) -> Option<Updates> {
        let csv = chunk.text_data.as_ref()?;
        let records = read::csv_updates(&relation(), csv.as_bytes()).unwrap();
        assert!(records.weights().iter().all(|weight| *weight == 1));
        Some(records)
    }

    /// Reads chunks from `response` until they hold `num_records` rows, and returns the chunks
    /// with rows and their rows, each of which must have weight 1.
    pub(crate) async fn collect_output_chunks<S>(
        response: &mut S,
        num_records: usize,
    ) -> (Vec<Chunk>, ZSet)
    where
        S: Stream<Item = Result<web::Bytes, PayloadError>> + Unpin,
    {
        let mut chunks = Vec::new();
        let mut records = ZSet::empty(crate::test::published_schema(&relation())).unwrap();
        let mut num_received = 0;
        let mut data = Vec::new();

        while num_received < num_records {
            let bytes = response.next().await.unwrap().unwrap();
            data.extend_from_slice(&bytes);

            if data.last() != Some(&b'\n') {
                continue;
            }

            for chunk in serde_json::Deserializer::from_slice(&data).into_iter::<Chunk>() {
                let chunk = chunk.unwrap();
                trace!("collect_output_chunks: chunk {}", chunk.sequence_number);
                let Some(chunk_records) = decode_chunk_records(&chunk) else {
                    continue;
                };
                if chunk_records.is_empty() {
                    continue;
                }
                num_received += chunk_records.len();
                records.add(&chunk_records.zset().unwrap()).unwrap();
                chunks.push(chunk);
            }

            data.clear();
        }

        (chunks, records)
    }

    /// Reads chunks up to and including the first one whose `processed_steps` reaches `steps`, and
    /// returns them with the records that they carry.
    pub(crate) async fn collect_output_chunks_through_step<S>(
        response: &mut S,
        steps: u64,
    ) -> (Vec<Chunk>, ZSet)
    where
        S: Stream<Item = Result<web::Bytes, PayloadError>> + Unpin,
    {
        let mut chunks = Vec::new();
        let mut records = ZSet::empty(crate::test::published_schema(&relation())).unwrap();
        let mut data = Vec::new();

        loop {
            let bytes = response.next().await.unwrap().unwrap();
            data.extend_from_slice(&bytes);

            if data.last() != Some(&b'\n') {
                continue;
            }

            for chunk in serde_json::Deserializer::from_slice(&data).into_iter::<Chunk>() {
                let chunk = chunk.unwrap();
                if let Some(chunk_records) = decode_chunk_records(&chunk) {
                    records.add(&chunk_records.zset().unwrap()).unwrap();
                }
                let done = chunk.processed_steps.is_some_and(|count| count >= steps);
                chunks.push(chunk);
                if done {
                    return (chunks, records);
                }
            }

            data.clear();
        }
    }

    pub(crate) async fn wait_for_completion(server: &TestServer, token: &str) {
        let completed = async_wait(
            || async {
                let CompletionStatusResponse { status, .. } =
                    get_completion_status(server, token).await;
                status == CompletionStatus::Complete
            },
            20_000,
        )
        .await
        .is_ok();

        if !completed {
            // The step the token waits for, next to each connector's
            // `total_processed_steps`, names the endpoint that is holding
            // `total_completed_steps` back.
            let status = get_completion_status(server, token).await;
            print_stats(server).await;
            panic!("completion token '{token}' is still {status:?} after 20 seconds");
        }
    }

    /// Returns one batch of the rows with ids `start..start + len`.
    pub(crate) fn test_batches(start: u32, len: u32) -> Vec<Updates> {
        vec![for_ids(start as usize..(start + len) as usize)]
    }

    /// Returns the number of rows in `batches`.
    pub(crate) fn batch_num_records(batches: &[Updates]) -> u64 {
        batches.iter().map(|batch| batch.len() as u64).sum()
    }

    /// Returns the rows of the CSV file at `output_path`, each of which must have weight 1, or no
    /// rows if the file does not exist.
    fn read_file_output(output_path: &Path) -> ZSet {
        if !output_path.exists() {
            return ZSet::empty(crate::test::published_schema(&relation())).unwrap();
        }
        let actual = read::csv_updates(&relation(), &std::fs::read(output_path).unwrap()).unwrap();
        assert!(actual.weights().iter().all(|weight| *weight == 1));
        actual.zset().unwrap()
    }

    pub(crate) async fn wait_for_status(server: &TestServer, expected: RuntimeStatus) {
        async_wait(
            || async {
                let Ok(status) = server
                    .get("/status")
                    .send()
                    .await
                    .unwrap()
                    .json::<ExtendedRuntimeStatus>()
                    .await
                else {
                    return false;
                };
                status.runtime_status == expected
            },
            20_000,
        )
        .await
        .unwrap();
    }

    pub(crate) async fn start_pipeline(server: &TestServer) {
        println!("/start");
        let resp = server.get("/start").send().await.unwrap();
        assert!(resp.status().is_success());
        wait_for_status(server, RuntimeStatus::Running).await;
    }

    pub(crate) async fn pause_pipeline(server: &TestServer) {
        println!("/pause");
        let resp = server.get("/pause").send().await.unwrap();
        assert!(resp.status().is_success());
        wait_for_status(server, RuntimeStatus::Paused).await;
    }

    /// Wait until the previous pipeline runtime has released the storage in
    /// `storage_dir`.
    async fn wait_for_storage_unlock(engine: &dyn PipelineTestEngine, storage_dir: &Path) {
        async_wait(
            || async move { engine.storage_released(storage_dir) },
            20_000,
        )
        .await
        .unwrap();
    }

    /// Suspend the pipeline. When `storage_dir` is set, also wait until the
    /// previous runtime releases the storage lock before returning, so a new
    /// server can safely reopen the same storage directory.
    pub(crate) async fn suspend_pipeline(
        engine: &dyn PipelineTestEngine,
        server: &TestServer,
        storage_dir: Option<&Path>,
    ) {
        println!("/suspend");
        let resp = server.post("/suspend").send().await.unwrap();
        assert!(resp.status().is_success());
        wait_for_status(server, RuntimeStatus::Suspended).await;
        if let Some(storage_dir) = storage_dir {
            wait_for_storage_unlock(engine, storage_dir).await;
        }
    }

    pub(crate) async fn send_input_no_wait(server: &TestServer, data: &[Updates]) -> String {
        let CompletionTokenResponse { token } = TestHttpSender::send_stream_deserialize_resp::<
            CompletionTokenResponse,
        >(server.post("/ingress/test_input1"), data)
        .await;
        token
    }

    pub(crate) async fn send_input(server: &TestServer, data: &[Updates]) {
        let token = send_input_no_wait(server, data).await;
        wait_for_completion(server, &token).await;
    }

    pub(crate) async fn wait_for_file_output(output_path: &Path, expected: &[Updates]) {
        let expected = batches_zset(expected);

        async_wait(
            || std::future::ready(read_file_output(output_path) == expected),
            20_000,
        )
        .await
        .unwrap();
    }

    /// Run an ad-hoc query and return the integer value of its single `c`
    /// column (used with `SELECT COUNT(*) AS c ...`).
    pub(crate) async fn adhoc_query_count(server: &TestServer, sql: &str) -> i64 {
        let qs = form_urlencoded::Serializer::new(String::new())
            .append_pair("sql", sql)
            .append_pair("format", "json")
            .finish();
        let mut resp = server.get(format!("/query?{qs}")).send().await.unwrap();
        assert!(
            resp.status().is_success(),
            "ad-hoc query failed: {}",
            resp.status()
        );
        let body = resp.body().await.unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        // Newline-delimited JSON; `SELECT COUNT(*) AS c` yields one `{"c":N}` row.
        text.lines()
            .filter(|line| !line.trim().is_empty())
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find_map(|v| v.get("c").and_then(|c| c.as_i64()))
            .unwrap_or(0)
    }

    /// The rows of an ad-hoc query, as the `/query` endpoint returns them in
    /// its JSON format: one JSON object per line.
    pub(crate) async fn adhoc_query_rows(server: &TestServer, sql: &str) -> Vec<serde_json::Value> {
        let qs = form_urlencoded::Serializer::new(String::new())
            .append_pair("sql", sql)
            .append_pair("format", "json")
            .finish();
        let mut resp = server.get(format!("/query?{qs}")).send().await.unwrap();
        assert!(
            resp.status().is_success(),
            "ad-hoc query failed: {}",
            resp.status()
        );
        let body = resp.body().await.unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        text.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn output_metrics(stats: &ExternalControllerStatus) -> &ExternalOutputEndpointMetrics {
        stats
            .outputs
            .iter()
            .find(|output| output.endpoint_name == "test_output1")
            .map(|output| &output.metrics)
            .expect("test_output1 output endpoint")
    }

    /// `(total_processed_input_records, transmitted_records, queued_records)` of
    /// the `test_output1` endpoint, with the pipeline's concurrent-bootstrap
    /// phase.
    pub(crate) async fn output_progress(
        server: &TestServer,
    ) -> (u64, u64, u64, ConcurrentBootstrapPhase) {
        let stats = get_stats(server).await;
        let metrics = output_metrics(&stats);
        (
            metrics.total_processed_input_records,
            metrics.transmitted_records,
            metrics.queued_records,
            stats.global_metrics.concurrent_bootstrap_phase,
        )
    }

    /// After a silent-bootstrap restart, verify that backfilled records were
    /// processed but not written to the output file.
    ///
    /// Waits for bootstrap to finish and for the output connector to catch up
    /// with the checkpointed input count before asserting.
    pub(crate) async fn assert_no_file_output(
        server: &TestServer,
        output_path: &Path,
        min_processed_records: u64,
        expected_transmitted_records: u64,
    ) {
        wait_for_status(server, RuntimeStatus::Paused).await;

        async_wait(
            || async {
                output_metrics(&get_stats(server).await).total_processed_input_records
                    >= min_processed_records
            },
            20_000,
        )
        .await
        .unwrap();

        let stats = get_stats(server).await;
        let metrics = output_metrics(&stats);
        assert_eq!(
            metrics.transmitted_records,
            expected_transmitted_records,
            "silent bootstrap must not transmit backfilled records, stats: {stats:#?}\nfile contents: {:?}",
            read_file_output(output_path)
        );
        assert!(read_file_output(output_path).is_empty());
    }
}
#[cfg(all(feature = "with-kafka", any(test, feature = "testing")))]
pub mod test_with_kafka {
    use std::{thread::sleep, time::Duration};

    use feldera_adapterlib::test::async_wait;
    use feldera_types::completion_token::{CompletionStatus, CompletionTokenResponse};

    use proptest::{
        strategy::{Strategy, ValueTree},
        test_runner::TestRunner,
    };

    use serde_json::json;

    use crate::{
        ensure_default_crypto_provider,
        server::{
            test_http::{
                TestHttpReceiver, TestHttpSender, csv_messages, pause_input_endpoint,
                start_input_endpoint,
            },
            test_http_helpers::{
                get_completion_status, get_stats, pause_pipeline, print_stats, send_input_no_wait,
                start_pipeline, start_test_server, wait_for_completion,
            },
        },
        test::{engine_test, pipeline::PipelineTestEngine, rows, suites::controller::relation},
    };
    use uuid::Uuid;

    /// A pipeline between Kafka topics, with HTTP ingress and egress on the side: paused and
    /// started inputs, invalid input, many short-lived egress connections, and input forced
    /// into a paused pipeline.
    #[engine_test(services(Kafka))]
    pub fn kafka_server(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            use crate::controller::MAX_API_CONNECTIONS;
            use crate::test::kafka::{BufferConsumer, KafkaResources, TestProducer, unique_topic};

            ensure_default_crypto_provider();

            // We cannot use proptest macros in `async` context, so generate
            // some random data manually.
            let mut runner = TestRunner::default();
            let data = rows::batches(&relation(), "id", 0..=100, 1000)
                .new_tree(&mut runner)
                .unwrap()
                .current();

            //let _ = log::set_logger(&TEST_LOGGER);
            //log::set_max_level(LevelFilter::Debug);

            // Create topics.
            let input_topic = unique_topic("test_server_input_topic");
            let output_topic = unique_topic("test_server_output_topic");
            let kafka_resources =
                KafkaResources::create_topics(&[(&input_topic, 1), (&output_topic, 1)]);

            // Create buffer consumer
            let buffer_consumer =
                BufferConsumer::new(engine, &relation(), &output_topic, "csv", json!({}), None);

            // Config string
            let config_json = json!({
                "name": "test",
                "inputs": {
                    "test_input1": {
                        "stream": "test_input1",
                        "paused": true,
                        "transport": {
                            "name": "kafka_input",
                            "config": {
                                "auto.offset.reset": "earliest",
                                "topics": [&input_topic],
                                "log_level": "debug",
                            },
                        },
                        "format": {"name": "csv"},
                    },
                },
                "outputs": {
                    "test_output2": {
                        "stream": "test_output1",
                        "transport": {
                            "name": "kafka_output",
                            "config": {"topic": &output_topic},
                        },
                        "format": {"name": "csv"},
                    },
                },
            });
            let server = start_test_server(engine, &config_json, Uuid::new_v4()).await;

            // Write data to Kafka.
            println!("Send test data");
            let producer = TestProducer::new();
            producer.send_to_topic(&csv_messages(&data), &input_topic);

            sleep(Duration::from_millis(2000));
            assert!(buffer_consumer.is_empty());

            // Start pipeline.
            start_pipeline(&server).await;

            sleep(Duration::from_millis(3000));

            // Unpause input endpoint.
            start_input_endpoint(&server, "test_input1").await;

            // Wait for data.
            buffer_consumer.wait_for_output_unordered(&data);
            buffer_consumer.clear();

            println!("/stats");
            get_stats(&server).await;

            println!("/metadata");
            let resp = server.get("/metadata").send().await.unwrap();
            assert!(resp.status().is_success());

            // Pause input endpoint.
            pause_input_endpoint(&server, "test_input1").await;

            // Pause pipeline.
            pause_pipeline(&server).await;
            sleep(Duration::from_millis(1000));

            // Send more data, receive none
            producer.send_to_topic(&csv_messages(&data), &input_topic);
            sleep(Duration::from_millis(2000));
            assert_eq!(buffer_consumer.len(), 0);

            // Start pipeline; still no data because the endpoint is paused.
            start_pipeline(&server).await;

            sleep(Duration::from_millis(2000));
            assert_eq!(buffer_consumer.len(), 0);

            // Resume input endpoint, receive data.
            start_input_endpoint(&server, "test_input1").await;

            buffer_consumer.wait_for_output_unordered(&data);
            buffer_consumer.clear();

            println!("Testing invalid input");
            producer.send_string("invalid\n", &input_topic);
            loop {
                let stats = get_stats(&server).await;
                // println!("stats: {stats:#}");
                let num_errors = stats.inputs[0].metrics.num_parse_errors;
                if num_errors == 1 {
                    break;
                }
            }

            // Make sure that HTTP connections get dropped on client disconnect
            // (see comment in `HttpOutputEndpoint::request`).  We create 2x the
            // number of supported simultaneous API connections and drop the client
            // side instantly, which should cause the server side to close within
            // 6 seconds.  If everything works as intended, this should _not_
            // trigger the API connection limit error.
            for _ in 0..2 * MAX_API_CONNECTIONS {
                assert!(
                    server
                        .post("/egress/test_output1")
                        .send()
                        .await
                        .unwrap()
                        .status()
                        .is_success()
                );
                sleep(Duration::from_millis(150));
            }

            println!("Connecting to HTTP output endpoint");
            let mut resp1 = server
                .post("/egress/test_output1?backpressure=true")
                .send()
                .await
                .unwrap();

            let mut resp2 = server
                .post("/egress/test_output1?backpressure=true")
                .send()
                .await
                .unwrap();

            println!("Streaming test");
            let token = send_input_no_wait(&server, &data).await;
            println!("data sent");

            buffer_consumer.wait_for_output_unordered(&data);
            buffer_consumer.clear();

            TestHttpReceiver::wait_for_output_unordered(&mut resp1, &data).await;
            TestHttpReceiver::wait_for_output_unordered(&mut resp2, &data).await;
            wait_for_completion(&server, &token).await;

            // Force-push data in paused state.
            pause_pipeline(&server).await;
            sleep(Duration::from_millis(1000));

            println!("Force-push data via HTTP");
            let req = server.post("/ingress/test_input1?force=true");

            let CompletionTokenResponse { token } =
                TestHttpSender::send_stream_deserialize_resp::<CompletionTokenResponse>(req, &data)
                    .await;
            println!("completion token: {token}");

            tokio::join!(
                // Wait for completion.
                async {
                    async_wait(
                        || async {
                            print_stats(&server).await;

                            let status = get_completion_status(&server, &token).await.status;
                            println!("completion status: {status:?}");

                            // println!("stats {}", stats.to_str_lossy());
                            status == CompletionStatus::Complete
                        },
                        20_000,
                    )
                    .await
                    .unwrap()
                },
                // In parallel, run the HTTP client to receive outputs from the pipeline, otherwise the
                // HTTP output connector can get stuck, and the /completion_status check above will timeout.
                async {
                    TestHttpReceiver::wait_for_output_unordered(&mut resp1, &data).await;
                    TestHttpReceiver::wait_for_output_unordered(&mut resp2, &data).await;
                }
            );

            drop(resp1);
            drop(resp2);

            // Even though we checked completion status of the token, it only means that the connector
            // has sent data to Kafka, not that it has been received by the consumer.
            buffer_consumer.wait_for_output_unordered(&data);
            print_stats(&server).await;

            buffer_consumer.clear();

            start_pipeline(&server).await;

            sleep(Duration::from_millis(5000));

            pause_pipeline(&server).await;
            sleep(Duration::from_millis(1000));

            drop(buffer_consumer);
            drop(kafka_resources);
        })
    }
}

#[cfg(test)]
mod json_profile_body_tests {
    use super::*;
    use futures::TryStreamExt;

    /// The body yields the engine's chunks in order, and an error ends it after the chunks
    /// before it.
    #[tokio::test]
    async fn the_body_yields_the_chunks_until_an_error() {
        let chunks: JsonProfileChunks =
            Box::new(vec![Ok(b"{".to_vec()), Ok(b"}".to_vec())].into_iter());
        let body: Vec<Bytes> = json_profile_body(chunks).try_collect().await.unwrap();
        assert_eq!(body, vec![Bytes::from("{"), Bytes::from("}")]);

        let chunks: JsonProfileChunks = Box::new(
            vec![
                Ok(b"{".to_vec()),
                Err(std::io::Error::other("no profile")),
                Ok(b"}".to_vec()),
            ]
            .into_iter(),
        );
        let mut body = std::pin::pin!(json_profile_body(chunks));
        assert_eq!(body.try_next().await.unwrap(), Some(Bytes::from("{")));
        assert_eq!(body.try_next().await.unwrap_err().to_string(), "no profile");
    }
}

/// Registered in [`build_app`] behind a `Compress` middleware, which negotiates
/// the response encoding with the client.
async fn dump_json_profile(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    let profile = state.controller()?.async_json_profile().await?;
    Ok(HttpResponse::Ok()
        .insert_header(header::ContentType("application/json".parse().unwrap()))
        .insert_header(header::ContentDisposition::attachment("profile.json"))
        .streaming::<_, std::io::Error>(json_profile_body(profile)))
}

/// Dump the low-level IR of the circuit, or answer 501 Not Implemented if the engine keeps
/// none.
#[get("/lir")]
async fn lir(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    Ok(HttpResponse::Ok()
        .insert_header(header::ContentType("application/zip".parse().unwrap()))
        .insert_header(header::ContentDisposition::attachment("lir.zip"))
        .body(state.controller()?.lir()?.as_zip()))
}

#[post("/samply_profile")]
async fn samply_profile(
    state: WebData<ServerState>,
    query_params: web::Query<SamplyProfileParams>,
) -> Result<HttpResponse, PipelineError> {
    let duration = query_params.duration_secs;
    if !(1..=SamplyProfileParams::MAX_DURATION_SECS).contains(&duration) {
        return Err(PipelineError::InvalidParam {
            error: format!(
                "`duration_secs` must be from 1 to {}, not {duration}",
                SamplyProfileParams::MAX_DURATION_SECS
            ),
        });
    }
    let controller = state.controller()?;

    let state_samply_state = state.samply_state.clone();

    // Check if profiling is already in progress
    {
        let samply_state = state_samply_state.lock().unwrap();
        if matches!(samply_state.samply_status, SamplyStatus::InProgress { .. }) {
            return Ok(HttpResponse::Conflict().json(ErrorResponse {
                message: "samply profile collection is already in progress".to_string(),
                error_code: "SamplyProfilingInProgress".into(),
                details: serde_json::Value::Null,
            }));
        }
    }

    // Set the state to InProgress with expected completion time
    let expected_after = Timestamp::now() + SignedDuration::from_secs(duration as i64);
    state_samply_state
        .lock()
        .unwrap()
        .start_profiling(expected_after);

    let layout = controller.layout();
    let os_cpu = layout
        .is_multihost()
        .then(|| format!("host {} of {}", layout.local_host_idx(), layout.n_hosts()));
    spawn(async move {
        let result = controller
            .async_samply_profile(duration, os_cpu.as_deref())
            .await;
        state_samply_state
            .lock()
            .unwrap()
            .complete_profiling(result);
    });

    // Wait to check if it errored out immediately
    sleep(Duration::from_millis(600)).await;

    // Check if profiling is still running or failed immediately
    let samply_state = state.samply_state.lock().unwrap();
    Ok(match samply_state.samply_status {
        // Profile is still running - return success
        SamplyStatus::InProgress { .. } => HttpResponse::Accepted().finish(),
        // Profile completed during wait - check if it failed
        SamplyStatus::Idle => match &samply_state.last_profile {
            Some(Err(error)) => samply_profile_error_response(error),
            _ => HttpResponse::InternalServerError().json(ErrorResponse {
                message: "samply profiling completed unexpectedly".to_string(),
                error_code: "SamplyProfilingUnexpectedCompletion".into(),
                details: serde_json::Value::Null,
            }),
        },
    })
}

#[get("/samply_profile")]
async fn get_samply_profile(
    state: WebData<ServerState>,
    query_params: web::Query<SamplyProfileGetParams>,
) -> Result<HttpResponse, PipelineError> {
    let samply_state = state.samply_state.lock().unwrap();

    // With latest=true, 204 No Content means that there is no profile yet:
    // with Retry-After, one is in progress; without it, none was started.
    if query_params.latest {
        if let SamplyStatus::InProgress { expected_after } = samply_state.samply_status {
            let now = Timestamp::now();
            let retry_after_secs = (expected_after - now).as_secs().max(0);

            return Ok(HttpResponse::NoContent()
                .insert_header(("Retry-After", retry_after_secs.to_string()))
                .finish());
        }
        if samply_state.last_profile.is_none() {
            return Ok(HttpResponse::NoContent().finish());
        }
    }

    // Return the last profile result
    Ok(samply_profile_response(&samply_state.last_profile))
}

/// Helper function to construct error response for samply profiling failure
fn samply_profile_error_response(error: &str) -> HttpResponse {
    HttpResponse::InternalServerError().json(ErrorResponse {
        message: "failed to profile the pipeline using samply".to_string(),
        error_code: "SamplyProfilingFailure".into(),
        details: serde_json::Value::String(error.to_string()),
    })
}

/// Helper function to construct HttpResponse from SamplyProfile result
fn samply_profile_response(last_profile: &SamplyProfile) -> HttpResponse {
    match last_profile {
        Some(Ok(bytes)) => {
            let bytes = bytes.clone();
            let byte_stream = once(async move { Ok::<_, PipelineError>(web::Bytes::from(bytes)) });

            HttpResponse::Ok()
                .content_type("application/gzip")
                .insert_header((
                    "Content-Disposition",
                    format!(
                        "attachment; filename=\"{}-samply_profile.json.gz\"",
                        OffsetDateTime::now_on_this_host().to_rfc3339()
                    ),
                ))
                .streaming(byte_stream)
        }
        Some(Err(error)) => samply_profile_error_response(error),
        None => HttpResponse::BadRequest().json(json!({
            "message": "no samply profile found; trigger a samply profile by making a POST request to `/samply_profile`",
            "error_code": "NoSamplyProfile",
            "details": null
        })),
    }
}

fn get_checkpoints(state: &ServerState) -> Result<VecDeque<CheckpointMetadata>, PipelineError> {
    Ok(match &state.storage {
        Some(storage) => storage.checkpoints()?,
        None => Default::default(),
    })
}

/// Starts syncing the checkpoint named by `uuid` to object storage, in the
/// background.
///
/// A sync already running for `uuid` coalesces with it: this starts no second
/// sync and reports no error, because the sync the caller asked for is under
/// way.  Both callers answer `202 Accepted` either way, so a retried request
/// means "the sync is in progress", not "a fresh sync started".
fn sync_checkpoint(state: WebData<ServerState>, controller: Controller, uuid: Uuid) {
    /// Tracks state for an ongoing checkpoint sync.
    struct CheckpointSyncGuard {
        state: WebData<ServerState>,
        uuid: Option<Uuid>,
    }

    impl CheckpointSyncGuard {
        /// Tries to create a new `CheckpointSyncGuard` for `uuid`, and succeeds if
        /// there is not already one for that UUID.
        fn try_new(state: &WebData<ServerState>, uuid: Uuid) -> Option<Self> {
            state
                .sync_checkpoint_status()
                .running
                .insert(uuid)
                .then(|| Self {
                    state: state.clone(),
                    uuid: Some(uuid),
                })
        }

        /// Records the checkpoint sync of `uuid` as complete.
        fn completed(mut self, result: Result<(), Arc<ControllerError>>) {
            // Prevent the `Drop` implementation from trying to delete the UUID
            // again.
            let uuid = self
                .uuid
                .take()
                .expect("CheckpointSyncGuard has not yet been dropped");

            let mut status = self.state.sync_checkpoint_status();

            // Remove `uuid` from the running sync.
            if !status.running.remove(&uuid) {
                error!("checkpoint sync for {uuid} unexpectedly already completed");
            }

            // Record the outcome.
            //
            // `success` and `failure` each name the last sync to reach that
            // outcome, so re-syncing a checkpoint would otherwise leave the same
            // UUID in both with nothing to say which came last.  Recording an
            // outcome therefore clears the opposite one when it names `uuid`: the
            // newer result replaces the stale one.
            match result {
                Ok(()) => {
                    status.success = Some(uuid);
                    status.failure.take_if(|failure| failure.uuid == uuid);
                }
                Err(e) => {
                    status.failure = Some(CheckpointSyncFailure {
                        uuid,
                        error: e.to_string(),
                    });
                    if status.success == Some(uuid) {
                        status.success = None;
                    }
                }
            }
        }
    }

    impl Drop for CheckpointSyncGuard {
        fn drop(&mut self) {
            if let Some(uuid) = self.uuid.take() {
                self.state.sync_checkpoint_status().running.remove(&uuid);
            }
        }
    }

    if let Some(guard) = CheckpointSyncGuard::try_new(&state, uuid) {
        spawn(async move {
            let result = controller.async_sync_checkpoint(uuid).await;
            guard.completed(result);
        });
    }
}

#[post("/checkpoint/sync")]
async fn checkpoint_sync(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    let controller = state.controller()?;

    if controller.layout().is_multihost() {
        return Ok(HttpResponse::BadRequest().json(ErrorResponse {
            message: "checkpoint sync is not supported directly on multihost pipelines; \
                      sync requests must go through the coordinator via \
                      `/coordination/checkpoint/push`"
                .to_string(),
            error_code: "400".into(),
            details: serde_json::Value::Null,
        }));
    }

    let Some(last_checkpoint) = get_checkpoints(&state)?.back().map(|c| c.uuid) else {
        return Ok(HttpResponse::BadRequest().json(ErrorResponse {
            message: "no checkpoints found; make a POST request to `/checkpoint` to make a new checkpoint".to_string(),
            error_code: "400".into(),
            details: serde_json::Value::Null,
        }));
    };

    let incarnation_uuid = state.incarnation_uuid;
    sync_checkpoint(state, controller, last_checkpoint);

    Ok(HttpResponse::Accepted().json(CheckpointSyncResponse::new(
        last_checkpoint,
        incarnation_uuid,
    )))
}

/// Request body for `POST /coordination/checkpoint/push`.
#[derive(Deserialize)]
struct CoordinationPushBody {
    /// UUID of the local checkpoint to push to object storage.
    uuid: Uuid,
}

/// Triggers a push of a specific checkpoint to object storage.
///
/// Called by the multihost coordinator to direct each pod to sync a particular
/// checkpoint UUID.  The coordinator selects the same logical step for all pods
/// before calling this endpoint, ensuring all pods' remote catalogs converge
/// on a consistent snapshot.
#[post("/coordination/checkpoint/push")]
async fn coordination_checkpoint_push(
    state: WebData<ServerState>,
    body: web::Json<CoordinationPushBody>,
) -> Result<HttpResponse, PipelineError> {
    let uuid = body.into_inner().uuid;
    let controller = state.controller()?;

    if get_checkpoints(&state)?.iter().all(|c| c.uuid != uuid) {
        return Ok(HttpResponse::BadRequest().json(ErrorResponse {
            message: format!("checkpoint '{uuid}' not found in local storage"),
            error_code: "400".into(),
            details: serde_json::Value::Null,
        }));
    }

    let incarnation_uuid = state.incarnation_uuid;
    sync_checkpoint(state, controller, uuid);

    Ok(HttpResponse::Accepted().json(CheckpointSyncResponse::new(uuid, incarnation_uuid)))
}

/// Checks a client-supplied incarnation UUID (for example, from
/// `CheckpointStatusQuery` or `CoordinationActivate`).
///
/// `requested` is `None` for old clients that don't supply an UUID.
fn check_incarnation_uuid(
    state: &ServerState,
    requested: Option<Uuid>,
) -> Result<(), PipelineError> {
    if let Some(requested) = requested
        && requested != state.incarnation_uuid
    {
        return Err(PipelineError::IncarnationUuidMismatch {
            requested,
            expected: state.incarnation_uuid,
        });
    }
    Ok(())
}

/// Initiates a checkpoint and returns its sequence number.  The caller may poll
/// `/checkpoint_status` to determine when the checkpoint completes.
#[post("/checkpoint")]
async fn checkpoint(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    let controller = state.controller()?;
    let seq = state.checkpoint_state.lock().unwrap().next_seq();
    let incarnation_uuid = state.incarnation_uuid;
    spawn(async move {
        let result = controller.async_checkpoint().await;
        state
            .checkpoint_state
            .lock()
            .unwrap()
            .completed(seq, result.map(|c| c.circuit));
    });
    Ok(HttpResponse::Ok().json(CheckpointResponse::new(seq, incarnation_uuid)))
}

#[get("/checkpoint_status")]
async fn checkpoint_status(
    state: WebData<ServerState>,
    params: web::Query<CheckpointStatusQuery>,
) -> Result<HttpResponse, PipelineError> {
    check_incarnation_uuid(&state, params.incarnation_uuid)?;
    let status = state.checkpoint_state.lock().unwrap().status.clone();
    Ok(HttpResponse::Ok().json(status))
}

#[get("/checkpoints")]
async fn checkpoints(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    Ok(HttpResponse::Ok().json(get_checkpoints(&state)?))
}

/// List checkpoints available in the configured remote object storage.
#[get("/checkpoints/remote")]
async fn remote_checkpoints(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    // Sync is configured only with storage.
    let (Some(storage), Some(sync)) = (state.storage.clone(), state.sync_config.clone()) else {
        return Err(PipelineError::ControllerError {
            error: Arc::new(ControllerError::checkpoint_fetch_error(
                "listing remote checkpoints requires sync to be configured".to_string(),
            )),
        });
    };

    let result =
        spawn_blocking(move || crate::controller::sync::list_remote_checkpoints(&*storage, &sync))
            .await
            .map_err(|e| PipelineError::ControllerError {
                error: Arc::new(ControllerError::checkpoint_fetch_error(format!("{e}"))),
            })?
            .map_err(|e| PipelineError::ControllerError { error: Arc::new(e) })?;

    Ok(HttpResponse::Ok().json(result))
}

#[get("/checkpoint/sync_status")]
async fn sync_checkpoint_status(
    state: WebData<ServerState>,
    params: web::Query<CheckpointStatusQuery>,
) -> Result<HttpResponse, PipelineError> {
    check_incarnation_uuid(&state, params.incarnation_uuid)?;
    let mut sync_status = state.sync_checkpoint_status();

    let controller = state.controller()?;
    if let Some(chk) = controller.last_checkpoint_sync().id {
        sync_status.periodic = Some(chk);
    }

    Ok(HttpResponse::Ok().json(sync_status.clone()))
}

/// Suspends the pipeline and terminate the circuit.
///
/// This implementation is designed to be idempotent, so that any number of
/// suspend requests act like just one.
#[post("/suspend")]
async fn suspend(state: WebData<ServerState>) -> Result<impl Responder, PipelineError> {
    let mut desired_status = state.desired_status.lock().unwrap();
    match *desired_status {
        RuntimeDesiredStatus::Unavailable => unreachable!(),
        RuntimeDesiredStatus::Standby => {
            return Err(PipelineError::InvalidTransition("suspend", *desired_status));
        }
        RuntimeDesiredStatus::Coordination
        | RuntimeDesiredStatus::Running
        | RuntimeDesiredStatus::Paused => {
            info!("suspend: Transitioning from {desired_status:?} to Suspended");
            *desired_status = RuntimeDesiredStatus::Suspended;
            state.desired_status_change.notify_waiters();
            drop(desired_status);

            async fn suspend(state: WebData<ServerState>) {
                let mut suspend_error = None;
                loop {
                    if let Ok(controller) = state.controller() {
                        if let Err(error) = controller.async_suspend().await {
                            error!("controller suspend failed ({})", error.log_message());
                            log_debug_detail(&*error);
                            suspend_error = Some(error);
                        }
                        break;
                    }

                    match state.phase() {
                        PipelinePhase::Initializing(_) | PipelinePhase::InitializationComplete => {}
                        PipelinePhase::InitializationError(_)
                        | PipelinePhase::Failed(_)
                        | PipelinePhase::Suspended => break,
                    };
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                // A failed suspend leaves the pipeline unsuspended: `suspended`
                // reports it as a fatal error so the pipeline manager records the
                // failure rather than a clean suspend. The circuit is deliberately
                // left running on failure (see the `SuspendCommand` handler in
                // `controller.rs`), so `/status` never observed a `Terminated`
                // circuit to mask as `Suspended`; this phase is what the poll sees
                // once the controller is deallocated.
                if let Some(controller) = state.suspended(suspend_error)
                    && let Err(error) = controller.async_stop().await
                {
                    error!("stopping controller failed ({})", error.log_message());
                    log_debug_detail(&error);
                }
            }

            // This can only be spawned once, because we only transition to
            // [RuntimeDesiredStatus::Suspended] once and we never transition
            // out of it.
            tokio::spawn(async move { suspend(state).await });
        }
        RuntimeDesiredStatus::Suspended => (),
    };
    Ok(HttpResponse::Accepted().json("Pipeline is suspending"))
}

/// Rejects a configuration that `/testing/load` cannot swap in: anything that
/// keeps state outside the process (storage, fault tolerance) or spans hosts.
fn check_program_loadable(
    state: &ServerState,
    config: &PipelineConfig,
) -> Result<(), ControllerError> {
    let reason = if state.storage.is_some() || config.storage().is_some() {
        Some("pipelines with storage")
    } else if config.global.fault_tolerance.is_enabled() {
        Some("fault-tolerant pipelines")
    } else if config.multihost.is_some() || config.global.hosts > 1 {
        Some("multihost pipelines")
    } else {
        None
    };
    match reason {
        Some(reason) => Err(ControllerError::pipeline_config_parse_error(&format!(
            "'/testing/load' does not support {reason}"
        ))),
        None => Ok(()),
    }
}

/// The query parameters of `POST /testing/load`.
#[derive(Debug, Deserialize)]
struct LoadProgramArgs {
    /// The shared library with the program's Rust UDFs, a path on the pipeline's
    /// host, as `--udf-library` names it at startup.
    #[serde(default)]
    udf_library: Option<PathBuf>,
}

/// Replaces the running program with the one in the request's pipeline
/// configuration, without restarting the process.  Served only with
/// `--enable-program-load`.
///
/// The body is the pipeline configuration, the same document as
/// `--config-file`; the query parameter `udf_library` names the program's UDF
/// library.  A configuration that does not load leaves the current program
/// running.  Otherwise the current controller stops and the new program
/// bootstraps in the background; poll `/status` for `Running` as after a
/// process start.
#[post("/testing/load")]
async fn load_program(
    state: WebData<ServerState>,
    args: Query<LoadProgramArgs>,
    body: web::Payload,
) -> Result<HttpResponse, PipelineError> {
    // A pipeline configuration can exceed actix's 256 KiB limit for a body.
    const MAX_CONFIG_BYTES: usize = 64 << 20;
    let program_load = state.program_load.get().ok_or_else(|| {
        ControllerError::not_supported("this pipeline does not load programs at run time")
    })?;
    let Ok(body) = body.to_bytes_limited(MAX_CONFIG_BYTES).await else {
        return Ok(HttpResponse::PayloadTooLarge().body(format!(
            "a pipeline configuration may have at most {MAX_CONFIG_BYTES} bytes"
        )));
    };
    let body = body.map_err(|e| {
        ControllerError::pipeline_config_parse_error(&format!(
            "cannot read the pipeline configuration: {e}"
        ))
    })?;
    let config: PipelineConfig = serde_json::from_slice(&body).map_err(|e| {
        ControllerError::pipeline_config_parse_error(&format!(
            "invalid pipeline configuration: {e}"
        ))
    })?;
    check_program_loadable(&state, &config)?;
    let circuit_factory = program_load
        .loader
        .load(&config, args.udf_library.as_deref())?;
    let builder = ControllerBuilder::new(&config, &program_load.open_storage)?;

    if let Some(controller) = state.reset_for_program_load()?
        && let Err(error) = controller.async_stop().await
    {
        warn!(
            "Stopping the replaced program failed ({})",
            error.log_message()
        );
        log_debug_detail(&error);
    }
    let generation = state.program_generation();
    info!(
        "Loading program '{}' (generation {generation})",
        config.name.as_deref().unwrap_or_default()
    );
    thread::Builder::new()
        .name("pipeline-init".to_string())
        .spawn({
            let state = state.clone();
            move || bootstrap(builder, circuit_factory, state)
        })
        .map_err(|e| ControllerError::io_error("spawning the pipeline initialization thread", e))?;
    Ok(HttpResponse::Accepted().json(json!({ "generation": generation })))
}

#[post("/start_transaction")]
async fn start_transaction(state: WebData<ServerState>) -> Result<impl Responder, PipelineError> {
    let mut response = state.controller()?.start_transaction()?;
    response.incarnation_uuid = Some(state.incarnation_uuid);
    Ok(HttpResponse::Ok().json(response))
}

#[post("/commit_transaction")]
async fn commit_transaction(
    state: WebData<ServerState>,
    params: web::Query<CommitTransactionParams>,
) -> Result<impl Responder, PipelineError> {
    check_incarnation_uuid(&state, params.incarnation_uuid)?;
    state.controller()?.start_commit_transaction(
        params
            .transaction_id
            .map_or(TransactionToCommit::Open, TransactionToCommit::Id),
    )?;
    Ok(HttpResponse::Ok().json("Transaction commit initiated"))
}

/// Advance the externally-driven `NOW()` clock and return its new value.
///
/// Requires `dev_tweaks.now_http_driven = true`.
#[post("/clock/advance")]
async fn clock_advance(
    state: WebData<ServerState>,
    body: web::Json<feldera_types::transport::clock::ClockAdvanceRequest>,
) -> Result<impl Responder, PipelineError> {
    use feldera_types::transport::clock::ClockAdvanceResponse;
    let controller = state.controller()?;
    let reader =
        controller
            .get_input_endpoint("now")
            .ok_or_else(|| PipelineError::InvalidParam {
                error: "this pipeline's program does not reference `NOW()`; \
                        the clock connector is not active and cannot be advanced"
                    .to_string(),
            })?;
    let clock_reader = reader
        .as_any()
        .downcast::<crate::transport::clock::ClockReader>()
        .map_err(|_| PipelineError::InvalidParam {
            error: "the `now` input endpoint is not the built-in clock connector".to_string(),
        })?;

    let now_ms =
        clock_reader
            .advance(body.delta_ms)
            .await
            .map_err(|e| PipelineError::InvalidParam {
                error: e.to_string(),
            })?;

    let now = DateTime::from_epoch_millis(now_ms)
        .map(|dt| dt.to_rfc3339_z(Fraction::Millis))
        .unwrap_or_else(|| format!("{now_ms} ms since epoch"));

    Ok(HttpResponse::Ok().json(ClockAdvanceResponse { now_ms, now }))
}

#[derive(Debug, Deserialize)]
struct IngressArgs {
    #[serde(default = "HttpInputTransport::default_format")]
    format: String,
    /// Push data to the pipeline even if the pipeline is in a paused state.
    #[serde(default)]
    force: bool,
    /// Connector metadata for every record of this request: a JSON object
    /// that `CONNECTOR_METADATA()` returns for the records.
    connector_metadata: Option<String>,
}

impl IngressArgs {
    /// Names of the query parameters that the `/ingress` handler consumes.
    fn names() -> &'static [&'static str] {
        field_names::<Self>()
    }
}

/// The query string of `request` without the parameters named in
/// `handler_args`.  The remaining parameters configure the data format.
fn format_query(request: &HttpRequest, handler_args: &[&str]) -> String {
    let mut format_args = form_urlencoded::Serializer::new(String::new());
    for (name, value) in form_urlencoded::parse(request.query_string().as_bytes()) {
        if !handler_args.contains(&name.as_ref()) {
            format_args.append_pair(&name, &value);
        }
    }
    format_args.finish()
}

/// The field names that the `Deserialize` implementation of the struct `T`
/// accepts, which are the query parameters that a handler taking
/// `web::Query<T>` consumes.
///
/// `#[derive(Deserialize)]` writes the field names into the generated
/// implementation as the `fields` argument of `Deserializer::deserialize_struct`.
/// For example, for `IngressArgs` the derive generates
///
/// ```ignore
/// const FIELDS: &'static [&'static str] = &["format", "force"];
/// _serde::Deserializer::deserialize_struct(deserializer, "IngressArgs", FIELDS, visitor)
/// ```
fn field_names<T: for<'de> Deserialize<'de>>() -> &'static [&'static str] {
    use serde::de::{Error, Visitor};
    use std::fmt::{Display, Formatter};

    /// A deserializer that fails as soon as it learns the field names of the
    /// struct it is asked for, and reports them as its error.
    struct FieldNamesDeserializer;

    #[derive(Debug)]
    struct Fields(&'static [&'static str]);

    impl Display for Fields {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "{:?}", self.0)
        }
    }

    impl std::error::Error for Fields {}

    impl Error for Fields {
        fn custom<M: Display>(_: M) -> Self {
            Fields(&[])
        }
    }

    impl<'de> serde::Deserializer<'de> for FieldNamesDeserializer {
        type Error = Fields;

        fn deserialize_struct<V: Visitor<'de>>(
            self,
            _name: &'static str,
            fields: &'static [&'static str],
            _visitor: V,
        ) -> Result<V::Value, Fields> {
            Err(Fields(fields))
        }

        fn deserialize_any<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, Fields> {
            Err(Fields(&[]))
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map enum identifier ignored_any
        }
    }

    match T::deserialize(FieldNamesDeserializer) {
        Err(Fields(fields)) => fields,
        Ok(_) => unreachable!("a struct does not deserialize from the field-name deserializer"),
    }
}

/// Lookup or create an HTTP input endpoint.
fn get_or_create_http_input_endpoint(
    state: &WebData<ServerState>,
    format: FormatConfig,
    table_name: String,
    endpoint_name: String,
) -> Result<HttpInputEndpoint, PipelineError> {
    // Serialize lookup-or-create.
    //
    // Adding an input endpoint is almost atomic.  However, there's a gap in
    // [ControllerStatus::insert_input_endpoint] when the new endpoint is
    // visible but its reader is still `None`.  Until we plug that gap, it's
    // easiest to just serialize creating HTTP input endpoints.
    static SERIALIZE: Mutex<()> = Mutex::new(());
    let _guard = SERIALIZE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    let controller = state.controller()?;

    // We rely on the name to uniquely encode connector configuration.
    if let Some(reader) = controller.get_input_endpoint(&endpoint_name)
        && let Ok(endpoint) = reader.as_any().downcast::<HttpInputEndpoint>()
    {
        return Ok(endpoint.as_ref().clone());
    }

    let config = HttpInputConfig {
        name: endpoint_name.clone(),
    };

    // The endpoint takes no API connection slot. It stays until the pipeline
    // stops, so a slot would put a limit on the number of tables.
    let endpoint = HttpInputEndpoint::with_redactor(config.clone(), Arc::default());
    // Create endpoint config.
    let config = InputEndpointConfig::new(
        table_name,
        ConnectorConfig::new(TransportConfig::HttpInput(config), Some(format))
            .with_max_queued_records(HttpInputTransport::default_max_buffered_records()),
    );

    controller
        .add_input_endpoint(
            &endpoint_name,
            config,
            Box::new(endpoint.clone()) as Box<dyn TransportInputEndpoint>,
            None,
        )
        .inspect_err(|e| {
            debug!("Failed to create API endpoint: '{e}'");
        })?;

    Ok(endpoint)
}

/// The HTTP input endpoints one actix worker has created, keyed by endpoint name.
/// They feed the controller of one program generation, which `/testing/load`
/// replaces, so a newer generation empties the cache.
struct IngressEndpointCache {
    generation: u64,
    endpoints: HashMap<String, HttpInputEndpoint, BuildHasherDefault<DefaultHasher>>,
}

impl IngressEndpointCache {
    const fn new() -> Self {
        Self {
            generation: 0,
            endpoints: HashMap::with_hasher(BuildHasherDefault::new()),
        }
    }

    fn get(&mut self, generation: u64, name: &str) -> Option<HttpInputEndpoint> {
        if self.generation != generation {
            self.endpoints.clear();
            self.generation = generation;
        }
        self.endpoints.get(name).cloned()
    }

    /// Keeps `endpoint` unless another program was loaded while it was created.
    fn insert(&mut self, generation: u64, name: String, endpoint: HttpInputEndpoint) {
        if self.generation == generation {
            self.endpoints.insert(name, endpoint);
        }
    }
}

#[post("/ingress/{table_name}")]
async fn input_endpoint(
    state: WebData<ServerState>,
    path: web::Path<String>,
    req: HttpRequest,
    args: Query<IngressArgs>,
    payload: Payload,
) -> Result<HttpResponse, PipelineError> {
    let started = tokio::time::Instant::now();
    // A local cache of HTTP input endpoints. We create one endpoint per (table_name, format) pair
    // in the controller. Caching them in a thread-local variable avoids acquiring the global controller
    // lock on every HTTP request.
    thread_local! {
        static TABLE_ENDPOINTS: RefCell<IngressEndpointCache> = const {
            RefCell::new(IngressEndpointCache::new())
        };
    }
    debug!("{req:?}");

    let table_name = path.into_inner();

    let connector_metadata = args
        .connector_metadata
        .as_deref()
        .map(RequestMetadata::parse)
        .transpose()
        .map_err(|error| PipelineError::InvalidParam { error })?;

    // Generate deterministic endpoint name per (table_name, FormatConfig).
    let parser_endpoint_name = format!("{table_name}.api-ingress-{}", args.format);
    let format = parser_config_from_http_request(&parser_endpoint_name, &args.format, &req)?;

    let mut endpoint_hasher = DefaultHasher::new();
    table_name.hash(&mut endpoint_hasher);
    format.hash(&mut endpoint_hasher);
    let endpoint_hash = endpoint_hasher.finish();

    let endpoint_name = format!("{table_name}.api-ingress-{endpoint_hash:016x}");

    let generation = state.program_generation();
    let cached_endpoint =
        TABLE_ENDPOINTS.with_borrow_mut(|cache| cache.get(generation, &endpoint_name));
    let endpoint = match cached_endpoint {
        Some(endpoint) => endpoint,
        None => {
            let endpoint = get_or_create_http_input_endpoint(
                &state,
                format.clone(),
                table_name.clone(),
                endpoint_name.clone(),
            )?;
            TABLE_ENDPOINTS
                .with_borrow_mut(|cache| cache.insert(generation, endpoint_name, endpoint.clone()));
            endpoint
        }
    };

    // Call endpoint to complete request.
    endpoint
        .complete_request(payload, args.force, connector_metadata, started)
        .instrument(info_span!("http_input"))
        .await?;

    let token = state
        .controller()?
        .completion_token(endpoint.name())?
        .encode();
    Ok(HttpResponse::Ok().json(CompletionTokenResponse::new(token)))
}

/// Create an instance of `FormatConfig` from format name and
/// HTTP request using the `InputFormat::config_from_http_request` method.
pub fn parser_config_from_http_request(
    endpoint_name: &str,
    format_name: &str,
    request: &HttpRequest,
) -> Result<FormatConfig, ControllerError> {
    let format = get_input_format(format_name)
        .ok_or_else(|| ControllerError::unknown_input_format(endpoint_name, format_name))?;

    let config = format
        .config_from_http_query(endpoint_name, &format_query(request, IngressArgs::names()))?;

    // Convert config to YAML format.
    // FIXME: this is hacky. Perhaps we can parameterize `FormatConfig` with the
    // exact type stored in the `config` field, so it can be either YAML or a
    // strongly typed format-specific config.
    Ok(FormatConfig {
        name: Cow::from(format_name.to_string()),
        config: serde_json::to_value(config)
            .map_err(|e| ControllerError::parser_config_parse_error(endpoint_name, &e))?,
    })
}

/// Create an instance of `FormatConfig` from format name and
/// HTTP request using the `OutputFormat::config_from_http_query` method.
pub fn encoder_config_from_http_request(
    endpoint_name: &str,
    format: HttpOutputFormat,
    request: &HttpRequest,
) -> Result<FormatConfig, ControllerError> {
    let format = match format {
        HttpOutputFormat::Csv => {
            Box::new(CsvOutputFormat) as Box<dyn feldera_adapterlib::format::OutputFormat>
        }
        HttpOutputFormat::Json => Box::new(JsonOutputFormat),
    };

    let config = format
        .config_from_http_query(endpoint_name, &format_query(request, EgressArgs::names()))?;

    Ok(FormatConfig {
        name: format.name(),
        config: serde_json::to_value(config)
            .map_err(|e| ControllerError::encoder_config_parse_error(endpoint_name, &e))?,
    })
}

/// URL-encoded arguments to the `/egress` endpoint.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct EgressArgs {
    /// Apply backpressure on the pipeline when the HTTP client cannot receive
    /// data fast enough.
    ///
    /// When this flag is set to false (the default), the HTTP connector drops data
    /// chunks if the client is not keeping up with its output.  This prevents
    /// a slow HTTP client from slowing down the entire pipeline.
    ///
    /// When the flag is set to true, the connector waits for the client to receive
    /// each chunk and blocks the pipeline if the client cannot keep up.
    backpressure: Option<bool>,

    /// Data format used to encode the output of the query.
    format: Option<HttpOutputFormat>,

    /// When `true`, deliver a full snapshot of the materialized view before
    /// streaming incremental updates. The view must be materialized.
    #[serde(default)]
    send_snapshot: bool,
}

impl EgressArgs {
    /// Names of the query parameters that the `/egress` handler consumes.
    fn names() -> &'static [&'static str] {
        field_names::<Self>()
    }
}

#[post("/egress/{table_name}")]
async fn output_endpoint(
    state: WebData<ServerState>,
    path: web::Path<String>,
    req: HttpRequest,
    args: Query<EgressArgs>,
    body: web::Bytes,
) -> Result<HttpResponse, PipelineError> {
    debug!("/egress request:{req:?}");

    let table_name = path.into_inner();

    let connector_config = if !body.is_empty() {
        let mut json = serde_json::from_slice::<serde_json::Value>(&body).map_err(|e| {
            PipelineError::InvalidParam {
                error: e.to_string(),
            }
        })?;

        if args.format.is_some() || args.backpressure.is_some() {
            return Err(PipelineError::InvalidParam {
                error: String::from(
                    "Can't mix configuration between JSON body and query parameters",
                ),
            });
        }

        if let Some(object) = json.as_object_mut()
            && !object.contains_key("transport")
        {
            object.insert(
                String::from("transport"),
                serde_json::to_value(TransportConfig::HttpOutput(HttpOutputConfig::default()))
                    .unwrap(),
            );
        }
        serde_json::from_value(json).map_err(|e| PipelineError::InvalidParam {
            error: e.to_string(),
        })?
    } else {
        let format =
            encoder_config_from_http_request(&table_name, args.format.unwrap_or_default(), &req)?;
        let mut connector_config = ConnectorConfig::new(
            TransportConfig::HttpOutput(HttpOutputConfig {
                backpressure: args.backpressure.unwrap_or_default(),
            }),
            Some(format),
        )
        .with_max_queued_records(HttpOutputTransport::default_max_buffered_records());
        connector_config.send_snapshot = args.send_snapshot;
        connector_config
    };
    let config = OutputEndpointConfig::new(table_name, connector_config);

    let http_output_config = match &config.connector_config.transport {
        TransportConfig::HttpOutput(config) => config.clone(),
        _ => {
            return Err(PipelineError::InvalidParam {
                error: "Transport configuration must be `http_output`".to_string(),
            });
        }
    };
    let format = match &config.connector_config.format {
        Some(format) if format.name == "csv" => HttpOutputFormat::Csv,
        Some(format) if format.name == "json" => {
            let json_format: JsonEncoderConfig = serde_json::from_value(format.config.clone())
                .map_err(|e| PipelineError::InvalidParam {
                    error: format!("Invalid JSON format configuration: {e}"),
                })?;
            if !json_format.array {
                return Err(PipelineError::InvalidParam {
                    error: String::from(r#"JSON format configuration must set `"array": true`"#),
                });
            }
            HttpOutputFormat::Json
        }
        _ => {
            return Err(PipelineError::InvalidParam {
                error: "Format must be configured as `csv` or `json`".to_string(),
            });
        }
    };

    let controller = state.controller()?;

    // Create HTTP endpoint.  In `backpressure` mode it waits for the client to
    // receive each chunk, so it needs the controller's shutdown token to stop
    // waiting when the pipeline goes down.
    let endpoint_name = format!("{}.api-{}", config.stream, Uuid::new_v4());
    let endpoint = HttpOutputEndpoint::new(
        &endpoint_name,
        format,
        http_output_config.backpressure,
        controller.shutdown_token().clone(),
        Arc::default(),
    );
    // Pre-connect the streaming receiver before `add_output_endpoint` so the
    // initial snapshot (when `send_snapshot` is enabled) is captured rather
    // than racing the streaming body that drains it.
    let response_receiver = endpoint.connect_stream();

    // Connect endpoint.  The slot is given back when this handler returns,
    // not when the response stream closes.
    let _guard = controller.register_api_connection()?;

    let endpoint_id = controller.add_output_endpoint(
        &endpoint_name,
        &config,
        Box::new(endpoint.clone()) as Box<dyn OutputEndpoint>,
        None,
    )?;

    // We need to pass a callback to `request` to disconnect the endpoint when the
    // request completes.  Use a downgraded reference to `state`, so
    // this closure doesn't prevent the controller from shutting down.
    let weak_state = Arc::downgrade(&state);

    // Call endpoint to create a response with a streaming body, which will be
    // evaluated after we return the response object to actix.
    Ok(endpoint.request(
        Some(response_receiver),
        Box::new(move || {
            // Delete endpoint on completion/error.
            // We don't control the lifetime of the response object after
            // returning it to actix, so the only way to run cleanup code
            // when the HTTP request terminates is to piggyback on the
            // destructor.
            if let Some(state) = weak_state.upgrade()
                && let Ok(controller) = state.controller()
            {
                controller.disconnect_output(&endpoint_id);
            }
        }),
    ))
}

/// This service journals the paused state, but it does not wait for the journal
/// record to commit before it returns success, so there is a small race.
#[get("/input_endpoints/{endpoint_name}/pause")]
async fn pause_input_endpoint(
    state: WebData<ServerState>,
    path: web::Path<String>,
) -> Result<HttpResponse, PipelineError> {
    state.controller()?.pause_input_endpoint(&path)?;
    Ok(HttpResponse::Ok().into())
}

#[get("/input_endpoints/{endpoint_name}/stats")]
async fn input_endpoint_status(
    state: WebData<ServerState>,
    path: web::Path<String>,
) -> Result<HttpResponse, PipelineError> {
    let ep_stats = state.controller()?.input_endpoint_status(&path)?;
    Ok(HttpResponse::Ok().json(ep_stats))
}

#[get("/output_endpoints/{endpoint_name}/stats")]
async fn output_endpoint_status(
    state: WebData<ServerState>,
    path: web::Path<String>,
) -> Result<HttpResponse, PipelineError> {
    Ok(HttpResponse::Ok().json(state.controller()?.output_endpoint_status(&path)?))
}

/// Pause the output endpoint: it discards the output it receives from now on.
/// Output it has already received is still transmitted.
#[get("/output_endpoints/{endpoint_name}/pause")]
async fn pause_output_endpoint(
    state: WebData<ServerState>,
    path: web::Path<String>,
) -> Result<HttpResponse, PipelineError> {
    state.controller()?.pause_output_endpoint(&path)?;
    Ok(HttpResponse::Ok().into())
}

/// Resume the output endpoint.  Output produced while it was paused is gone;
/// the endpoint resumes with the next output the pipeline produces.
#[get("/output_endpoints/{endpoint_name}/start")]
async fn start_output_endpoint(
    state: WebData<ServerState>,
    path: web::Path<String>,
) -> Result<HttpResponse, PipelineError> {
    state.controller()?.start_output_endpoint(&path)?;
    Ok(HttpResponse::Ok().into())
}

#[post("/output_endpoints/{endpoint_name}/command")]
async fn output_endpoint_command(
    state: WebData<ServerState>,
    path: web::Path<String>,
    command: web::Json<serde_json::Value>,
) -> Result<HttpResponse, PipelineError> {
    Ok(HttpResponse::Ok().json(
        state
            .controller()?
            .output_endpoint_command(&path, command.into_inner())?,
    ))
}

/// Executes a connector-specific command on an input endpoint, and answers
/// when the connector has finished the command.
#[post("/input_endpoints/{endpoint_name}/command")]
async fn input_endpoint_command(
    state: WebData<ServerState>,
    path: web::Path<String>,
    command: web::Json<serde_json::Value>,
) -> Result<HttpResponse, PipelineError> {
    let controller = state.controller()?;
    Ok(HttpResponse::Ok().json(
        controller
            .input_endpoint_command(&path, command.into_inner())
            .await?,
    ))
}

/// This service journals the paused state, but it does not wait for the journal
/// record to commit before it returns success, so there is a small race.
#[get("/input_endpoints/{endpoint_name}/start")]
async fn start_input_endpoint(
    state: WebData<ServerState>,
    path: web::Path<String>,
) -> Result<HttpResponse, PipelineError> {
    state.controller()?.start_input_endpoint(&path)?;
    Ok(HttpResponse::Ok().into())
}

/// Generate a completion token for the endpoint.
#[get("/input_endpoints/{endpoint_name}/completion_token")]
async fn completion_token(
    state: WebData<ServerState>,
    path: web::Path<String>,
) -> Result<HttpResponse, PipelineError> {
    Ok(HttpResponse::Ok().json(CompletionTokenResponse::new(
        state.controller()?.completion_token(&path)?.encode(),
    )))
}

/// Check the status of a completion token.
#[get("/completion_status")]
async fn completion_status(
    state: WebData<ServerState>,
    args: Query<CompletionStatusArgs>,
) -> Result<HttpResponse, PipelineError> {
    let token = CompletionToken::decode(&args.token).map_err(|e| PipelineError::InvalidParam {
        error: format!("invalid completion token: {e}"),
    })?;

    let controller = state.controller()?;
    Ok(HttpResponse::Ok().json(CompletionStatusResponse::new(
        controller
            .completion_status(&token)
            .map_err(|e| state.maybe_missing_controller_error(e))?,
        controller.status().global_metrics.total_completed_steps(),
    )))
}

#[post("/rebalance")]
async fn rebalance(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    state.controller()?.rebalance().await?;

    Ok(HttpResponse::Ok().into())
}

#[post("/start_compaction")]
async fn start_compaction(state: WebData<ServerState>) -> Result<HttpResponse, PipelineError> {
    state.controller()?.start_compaction().await?;
    Ok(HttpResponse::Ok().into())
}

/// Applies a resize of the running pipeline. Only the pipeline manager calls
/// this endpoint.
#[patch("/dynamic_config")]
async fn patch_dynamic_config(
    state: WebData<ServerState>,
    args: web::Json<DynamicConfig>,
) -> Result<HttpResponse, PipelineError> {
    state.controller()?.apply_dynamic_config(args.into_inner());
    Ok(HttpResponse::Ok().finish())
}

#[post("/coordination/activate")]
async fn coordination_activate_handler(
    state: WebData<ServerState>,
    args: web::Json<CoordinationActivate>,
) -> Result<HttpResponse, PipelineError> {
    check_incarnation_uuid(&state, args.incarnation_uuid)?;
    *state.coordination_activate.lock().unwrap() = Some(args.into_inner());
    state.desired_status_change.notify_waiters();
    Ok(HttpResponse::Ok().finish())
}

/// Streams the pipeline's [CoordinationStatus] to the coordinator, as one line
/// of JSON at the start and one more each time the status changes.  The
/// response does not end.
///
/// With [CoordinationStatusQuery::heartbeat_ms], the stream also has
/// heartbeats, which are lines with no text.
#[get("/coordination/status")]
async fn coordination_status(
    state: WebData<ServerState>,
    status_query: web::Query<CoordinationStatusQuery>,
) -> Result<HttpResponse, PipelineError> {
    let heartbeat = status_query
        .heartbeat_ms
        .map(|ms| Duration::from_millis(ms).max(Duration::from_millis(100)));

    // Each item is a status, or `None` for a heartbeat.
    let stream = unfold((state, None), move |(state, prev)| async move {
        let status = match prev {
            None => get_status(&state, false),
            Some(prev) => {
                let heartbeat_deadline = heartbeat.map(|heartbeat| Instant::now() + heartbeat);
                loop {
                    let mut wait = Duration::from_secs(1);
                    if let Some(deadline) = heartbeat_deadline {
                        let now = Instant::now();
                        if now >= deadline {
                            return Some((None, (state, Some(prev))));
                        }
                        wait = wait.min(deadline - now);
                    }

                    let notify = state.desired_status_change.notified();
                    let status = get_status(&state, false);
                    if status != prev {
                        break status;
                    }

                    // Wake up at the heartbeat deadline, if there is one, and at
                    // least once a second, because the status can change without
                    // a notification of desired_status_change, for example when
                    // bootstrapping or replay completes.  Each of these happens at
                    // most once per pipeline run, so it is OK for the update to be
                    // late by up to a second.
                    let _ = timeout(wait, notify).await;
                }
            }
        };
        Some((
            Some(CoordinationStatus {
                incarnation_uuid: state.incarnation_uuid,
                status: status.clone(),
                capabilities: coordination_capabilities(state.storage.as_deref()),
                // Unset means that this host does not know, not that it can
                // distribute nothing.
                distributable_outputs: state.distributable_outputs.get().cloned(),
            }),
            (state, Some(status)),
        ))
    });
    Ok(
        HttpResponseBuilder::new(StatusCode::OK).streaming(stream.map(|value| {
            let line = match value {
                Some(status) => serde_json::to_string(&status).unwrap() + "\n",
                None => "\n".into(),
            };
            Ok::<_, Infallible>(Bytes::from(line))
        })),
    )
}

#[post("/coordination/step/request")]
async fn coordination_step_request(
    state: WebData<ServerState>,
    args: web::Json<StepRequest>,
) -> Result<HttpResponse, PipelineError> {
    state.controller()?.set_coordination_request(args.clone());
    Ok(HttpResponse::Ok().finish())
}

#[get("/coordination/step/status")]
async fn coordination_step_status(
    state: WebData<ServerState>,
) -> Result<HttpResponse, PipelineError> {
    Ok(HttpResponseBuilder::new(StatusCode::OK).streaming(
        WatchStream::new(state.controller()?.step_watcher()).map(|value| {
            Ok::<_, Infallible>(Bytes::from(serde_json::to_string(&value).unwrap() + "\n"))
        }),
    ))
}

#[get("/coordination/checkpoint/status")]
async fn coordination_checkpoint_status(
    state: WebData<ServerState>,
) -> Result<HttpResponse, PipelineError> {
    Ok(HttpResponseBuilder::new(StatusCode::OK).streaming(
        WatchStream::new(state.controller()?.checkpoint_watcher()).filter_map(|value| async {
            value.map(|value| {
                Ok::<_, Infallible>(Bytes::from(serde_json::to_string(&value).unwrap() + "\n"))
            })
        }),
    ))
}

/// Request body for `POST /coordination/checkpoint/prepare`.
///
/// The body is optional, because a legacy coordinator sends none.
#[derive(Deserialize)]
struct CoordinationCheckpointPrepareBody {
    /// The UUID of the multihost checkpoint, the same for every host.
    multihost_uuid: Option<Uuid>,
}

#[post("/coordination/checkpoint/prepare")]
async fn coordination_checkpoint_prepare(
    state: WebData<ServerState>,
    body: web::Bytes,
) -> Result<HttpResponse, PipelineError> {
    let multihost_uuid = if body.is_empty() {
        None
    } else {
        serde_json::from_slice::<CoordinationCheckpointPrepareBody>(&body)
            .map_err(|error| PipelineError::InvalidParam {
                error: format!("invalid checkpoint prepare request: {error}"),
            })?
            .multihost_uuid
    };
    state.controller()?.prepare_checkpoint(multihost_uuid);
    Ok(HttpResponse::Ok().finish())
}

#[post("/coordination/checkpoint/release")]
async fn coordination_checkpoint_release(
    state: WebData<ServerState>,
) -> Result<HttpResponse, PipelineError> {
    state.controller()?.release_checkpoint();
    Ok(HttpResponse::Ok().finish())
}

/// Request body for `POST /coordination/checkpoint/complete`.
#[derive(Deserialize)]
struct CoordinationCheckpointCompleteBody {
    /// This host's copy of the checkpoint that every host has written.
    uuid: Uuid,
}

/// Tells this host that every host has written a checkpoint, so that this host
/// can delete its checkpoints that are older than `uuid`.
#[post("/coordination/checkpoint/complete")]
async fn coordination_checkpoint_complete(
    state: WebData<ServerState>,
    body: web::Json<CoordinationCheckpointCompleteBody>,
) -> Result<HttpResponse, PipelineError> {
    state.controller()?.checkpoint_complete(body.uuid);
    Ok(HttpResponse::Ok().finish())
}

/// The capabilities that this host reports to the coordinator.  It can pull a
/// resolved multihost checkpoint only if `storage` has a checkpoint
/// synchronizer that can.
fn coordination_capabilities(storage: Option<&dyn PipelineStorage>) -> CoordinationCapabilities {
    CoordinationCapabilities {
        pull_resolved_checkpoint: storage
            .and_then(|storage| storage.sync())
            .is_some_and(|sync| sync.can_pull_multihost()),
        ..CoordinationCapabilities::current()
    }
}

/// Request body for `POST /coordination/checkpoint/pull`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct CoordinationPullBody {
    #[serde(default)]
    standby: bool,

    /// The multihost checkpoint to pull, which the coordinator resolved for
    /// every host.  If it is not set, this host resolves the latest checkpoint
    /// by itself.
    #[serde(default)]
    checkpoint: Option<RemoteMultihostCheckpoint>,
}

/// The most recent background checkpoint pull of this host.
#[derive(Default)]
struct PullState {
    /// The status of the pull.
    status: CheckpointPullStatus,

    /// What the coordinator asked the pull for, if it asked for a pull.
    request: Option<CoordinationPullBody>,
}

/// What [PullState::start] did.
#[derive(Debug, PartialEq, Eq)]
enum PullStart {
    /// It started a new pull.
    Started,

    /// The same pull is in progress already.
    InProgress,

    /// A different pull is in progress, which it did not change.
    Conflict {
        /// The request of the pull in progress.
        in_progress: CoordinationPullBody,
    },
}

impl PullState {
    /// Starts a pull for `request`, unless a pull is in progress.
    ///
    /// A different request conflicts with the pull in progress if one of the
    /// two names a checkpoint, because the host would otherwise report the
    /// result of one checkpoint for a request of another.  Two requests that
    /// name no checkpoint never conflict: a coordinator that does not know of
    /// [PullStart::Conflict] sends such requests, and it expects 200 OK for
    /// every request while a pull is in progress.
    fn start(&mut self, request: CoordinationPullBody) -> PullStart {
        if matches!(self.status, CheckpointPullStatus::InProgress)
            && let Some(in_progress) = self.request
        {
            if in_progress == request
                || (in_progress.checkpoint.is_none() && request.checkpoint.is_none())
            {
                return PullStart::InProgress;
            }
            return PullStart::Conflict { in_progress };
        }
        self.status = CheckpointPullStatus::InProgress;
        self.request = Some(request);
        PullStart::Started
    }
}

/// Pulls the latest checkpoint from object storage into local storage.
///
/// Returns 202 Accepted and starts a background pull.  If the same pull is
/// already in progress, returns 200 OK without starting a new one.  If a
/// different pull is in progress, and one of the two requests names a
/// checkpoint, returns 409 Conflict with error code `CheckpointPullConflict`,
/// so that the coordinator can wait for the pull in progress to finish and then
/// ask again.  Requests for the same checkpoint also differ if their `standby`
/// values differ.  Poll
/// `GET /coordination/checkpoint/pull_status` for the result.  Fails
/// synchronously only if the pipeline is already running or storage/sync config
/// is absent.
#[post("/coordination/checkpoint/pull")]
async fn coordination_checkpoint_pull(
    state: WebData<ServerState>,
    body: web::Json<CoordinationPullBody>,
) -> Result<HttpResponse, PipelineError> {
    if matches!(state.phase(), PipelinePhase::InitializationComplete) {
        return Err(PipelineError::ControllerError {
            error: Arc::new(ControllerError::checkpoint_fetch_error(
                "checkpoint pull is not allowed while the pipeline is already running".to_string(),
            )),
        });
    }

    let Some(storage) = state.storage.clone() else {
        return Err(PipelineError::ControllerError {
            error: Arc::new(ControllerError::checkpoint_fetch_error(
                "checkpoint pull requires storage to be configured".to_string(),
            )),
        });
    };
    let sync = state
        .sync_config
        .clone()
        .ok_or_else(|| PipelineError::ControllerError {
            error: Arc::new(ControllerError::checkpoint_fetch_error(
                "checkpoint pull requires sync to be configured".to_string(),
            )),
        })?;

    let host_info = state.host_info;
    let request = body.into_inner();
    let CoordinationPullBody {
        standby,
        checkpoint: target,
    } = request;

    let pipeline =
        state
            .pipeline_identity
            .clone()
            .ok_or_else(|| PipelineError::ControllerError {
                error: Arc::new(ControllerError::checkpoint_fetch_error(
                    missing_pipeline_identity_message("checkpoint pull requires pipeline identity"),
                )),
            })?;

    let pull_start = state.pull_state.lock().unwrap().start(request);
    match pull_start {
        PullStart::Started => (),
        PullStart::InProgress => return Ok(HttpResponse::Ok().finish()),
        PullStart::Conflict { in_progress } => {
            return Ok(HttpResponse::Conflict().json(ErrorResponse {
                message: format!(
                    "a checkpoint pull for {in_progress:?} is in progress, so this host cannot start a pull for {request:?}; send the request again after the pull in progress finishes"
                ),
                error_code: "CheckpointPullConflict".into(),
                details: json!({ "in_progress": in_progress }),
            }));
        }
    }
    info!(
        "coordination checkpoint pull: host_info={host_info:?} standby={standby} checkpoint={target:?}"
    );

    spawn(async move {
        let result = spawn_blocking(move || {
            crate::controller::sync::pull_once(
                &*storage, &sync, host_info, standby, target, &pipeline,
            )
        })
        .await
        .unwrap();

        let new_status = match result {
            Ok(()) => {
                info!("coordination checkpoint pull: done");
                CheckpointPullStatus::Ok
            }
            Err(e) => {
                error!("coordination checkpoint pull failed: {}", e.log_message());
                log_debug_data!(tracing, "coordination checkpoint pull: {e}");
                CheckpointPullStatus::Error {
                    error: e.to_string(),
                }
            }
        };
        state.pull_state.lock().unwrap().status = new_status;
    });

    Ok(HttpResponse::Accepted().finish())
}

/// Returns the status of the most recent pull that
/// `POST /coordination/checkpoint/pull` started.  A request that the host
/// refused with 409 Conflict does not change the status.
///
/// Returns one of:
/// - `{"status": "not_requested"}` — no pull has been requested yet.
/// - `{"status": "in_progress"}` — a pull is currently running.
/// - `{"status": "ok"}` — the pull completed successfully.
/// - `{"status": "error", "error": "..."}` — the pull failed.
#[get("/coordination/checkpoint/pull_status")]
async fn coordination_checkpoint_pull_status(state: WebData<ServerState>) -> HttpResponse {
    HttpResponse::Ok().json(state.pull_state.lock().unwrap().status.clone())
}

#[get("/coordination/transaction/status")]
async fn coordination_transaction_status(
    state: WebData<ServerState>,
) -> Result<HttpResponse, PipelineError> {
    Ok(HttpResponseBuilder::new(StatusCode::OK).streaming(
        WatchStream::new(state.controller()?.transaction_watcher()).map(|value| {
            Ok::<_, Infallible>(Bytes::from(serde_json::to_string(&value).unwrap() + "\n"))
        }),
    ))
}

/// Streams this host's floor for each of its synchronized input connectors
/// (see [feldera_types::coordination::InputFloors]).
#[get("/coordination/input/floors")]
async fn coordination_input_floors(
    state: WebData<ServerState>,
) -> Result<HttpResponse, PipelineError> {
    Ok(HttpResponseBuilder::new(StatusCode::OK).streaming(
        WatchStream::new(state.controller()?.input_floors_watcher()).map(|value| {
            Ok::<_, Infallible>(Bytes::from(serde_json::to_string(&value).unwrap() + "\n"))
        }),
    ))
}

#[get("/coordination/completion/status")]
async fn coordination_completion_status(
    state: WebData<ServerState>,
) -> Result<HttpResponse, PipelineError> {
    Ok(HttpResponseBuilder::new(StatusCode::OK).streaming(
        WatchStream::new(state.controller()?.completion_watcher()).map(|value| {
            Ok::<_, Infallible>(Bytes::from(serde_json::to_string(&value).unwrap() + "\n"))
        }),
    ))
}

#[get("/coordination/adhoc/catalog")]
async fn coordination_adhoc_catalog(
    state: WebData<ServerState>,
) -> Result<HttpResponse, PipelineError> {
    Ok(HttpResponse::Ok().json(state.controller()?.adhoc_catalog()))
}

#[post("/coordination/adhoc/lease")]
async fn coordination_adhoc_lease(
    state: WebData<ServerState>,
    step: web::Json<Step>,
) -> Result<HttpResponse, PipelineError> {
    let step = *step;

    // Grab the snapshot for the step.
    let controller = state.controller()?;
    let snapshot = match controller.consistent_snapshot(step).await {
        Some(snapshot) => snapshot,
        None => {
            // INSTRUMENTATION: the coordinator leased `step` (its `current_step`),
            // but our snapshot for it has already been evicted. Log which steps we
            // still retain so we can see how far `current_step` lagged this host.
            let retained = controller.available_snapshot_steps().await;
            error!(
                "adhoc lease: snapshot for step {step} is not available; \
                 retained snapshot steps = {retained:?} (this host is at step \
                 {:?})",
                retained.last()
            );
            return Err(PipelineError::AdHocQueryError {
                error: format!(
                    "snapshot for step {step} is not available (retained steps: {retained:?})"
                ),
                df: None,
            });
        }
    };

    // Add the snapshot to the table of leases.
    state
        .leases
        .lock()
        .unwrap()
        .entry(step)
        .or_insert(Lease {
            reference_count: 0,
            snapshot,
        })
        .reference_count += 1;

    // Prepare a drop guard to remove the snapshot from the table when the
    // client closes the connection.
    struct DropGuard {
        state: WebData<ServerState>,
        step: Step,
    }
    impl Drop for DropGuard {
        fn drop(&mut self) {
            if let Entry::Occupied(mut occupied) =
                self.state.leases.lock().unwrap().entry(self.step)
            {
                occupied.get_mut().reference_count -= 1;
                if occupied.get().reference_count == 0 {
                    occupied.remove();
                }
            } else {
                unreachable!()
            }
        }
    }
    let drop_guard = DropGuard {
        state: state.clone(),
        step,
    };

    // Prepare a stream to send the client.
    //
    // Really, we should only have to send a single response, then hang.
    // However, actix-web doesn't like that; it seems that it only checks for
    // connection drop when there is some data to send, which might be related
    // to [bug 1313].
    //
    // We do get prompt enough dropping if we send something once a second or
    // so.  There's not much reason to try to drop the leases faster than that,
    // since not much in the way of changes can accumulate in just a second.
    //
    // [bug 1313]: https://github.com/actix/actix-web/issues/1313
    let stream = once(async { Ok::<_, PipelineError>(Bytes::from("OK\n")) }).chain(unfold(
        drop_guard,
        move |drop_guard| async move {
            sleep(Duration::from_secs(1)).await;
            Some((Ok(Bytes::from(format!("Leased step {step}\n"))), drop_guard))
        },
    ));

    // Return a streaming response.  The client can close the stream to drop the
    // lease.
    Ok(HttpResponseBuilder::new(StatusCode::OK).streaming(stream))
}

/// Reports a part of a distributed output connector to its leader on this host, and answers once
/// the leader has committed the report's step.  See [OutputPartReport].
#[post("/coordination/output/commit")]
async fn coordination_output_commit(
    state: WebData<ServerState>,
    body: web::Payload,
) -> Result<HttpResponse, PipelineError> {
    // A report holds the Delta Lake `Add` action, with column statistics, of every file that a
    // part wrote in a step.  One large step can exceed actix's 2 MiB limit for JSON.
    const MAX_REPORT_BYTES: usize = 256 << 20;
    let Ok(body) = body.to_bytes_limited(MAX_REPORT_BYTES).await else {
        return Ok(HttpResponse::PayloadTooLarge().body(format!(
            "a report may have at most {MAX_REPORT_BYTES} bytes"
        )));
    };
    let report: OutputPartReport = match body
        .map_err(|error| error.to_string())
        .and_then(|body| serde_json::from_slice(&body).map_err(|error| error.to_string()))
    {
        Ok(report) => report,
        Err(error) => return Ok(HttpResponse::BadRequest().body(error)),
    };
    let Some(leader) = state.controller()?.output_leader(&report.endpoint) else {
        return Ok(HttpResponse::ServiceUnavailable().body(format!(
            "output connector {:?} has no leader on this host yet",
            report.endpoint
        )));
    };
    Ok(
        match leader
            .report(
                report.host,
                report.step,
                match report.error {
                    Some(error) => Err(error),
                    None => Ok(report.payload),
                },
            )
            .await
        {
            Ok(()) => HttpResponse::Ok().finish(),
            // The part retries a 503 until its own pipeline stops, so that it does not count a
            // step that the leader gave up because its pipeline stopped (issue #8218).
            Err(error) if leader.stopped() => HttpResponse::ServiceUnavailable().body(format!(
                "the pipeline on this host stopped, so the leader did not commit the step: {error}"
            )),
            Err(error) => HttpResponse::Conflict().body(error),
        },
    )
}

#[post("/coordination/adhoc/scan")]
async fn coordination_adhoc_scan(
    state: WebData<ServerState>,
    scan: web::Json<AdHocScan>,
) -> Result<HttpResponse, PipelineError> {
    // Get the snapshot for the specified step.
    let snapshot = state
        .leases
        .lock()
        .unwrap()
        .get(&scan.step)
        .ok_or_else(|| PipelineError::AdHocQueryError {
            error: format!("no lease for step {}", scan.step),
            df: None,
        })?
        .snapshot
        .clone();

    // Get the scan results as a stream.
    let controller = state.controller()?;
    let session_context = controller.session_context()?;
    let mut session_state = session_context.state();
    set_snapshot(&mut session_state, snapshot);
    let table = session_context
        .table_provider(scan.table.sql_name())
        .await?;
    let execution = table
        .scan(&session_state, scan.projection.as_deref(), &[], None)
        .await?;
    let mut stream = execution.execute(
        scan.worker - controller.layout().local_workers().start,
        session_state.task_ctx(),
    )?;

    // Take the first batch out of the stream and report an error if there was
    // one.  After the first batch, there is no way to properly report an error,
    // so this at least allows us to report errors at the point they are most
    // likely.
    //
    // Crucially, an error that occurs *after* the first batch can no longer
    // change the HTTP status (200 OK and the initial bytes are already on the
    // wire). All we can do is stop writing, which truncates the Arrow stream;
    // the coordinator then observes a generic "Unexpected End of Stream" with no
    // hint as to the real cause. To keep that cause from being lost, we log it
    // here -- with table/step/worker context -- before the stream terminates.
    let first_batch = match stream.next().await {
        Some(Err(error)) => return Err(error.into()),
        other => other.into_iter(),
    };

    let schema = stream.schema();

    // Diagnostic context, captured so it can be logged from inside the stream.
    let table = scan.table.clone();
    let step = scan.step;
    let worker = scan.worker;

    let response_stream = async_stream::stream! {
        let mut writer = match StreamWriter::try_new(Vec::new(), &schema) {
            Ok(writer) => writer,
            Err(error) => {
                error!(
                    "ad-hoc scan of {table} (step {step}, worker {worker}): failed to \
                     create the Arrow stream writer; the error text is in the log at the debug level"
                );
                log_debug_data!(tracing, "ad-hoc scan of {table}: {error}");
                yield Err(error.into());
                return;
            }
        };
        let mut stream = futures_util::stream::iter(first_batch).chain(stream);
        while let Some(batch) = stream.next().await {
            let batch = match batch {
                Ok(batch) => batch,
                Err(error) => {
                    error!(
                        "ad-hoc scan of {table} (step {step}, worker {worker}): error \
                         producing a record batch after streaming had already begun; the \
                         response will be truncated and the coordinator will report an \
                         incomplete Arrow stream; the error text is in the log at the debug level"
                    );
                    log_debug_data!(tracing, "ad-hoc scan of {table}: {error}");
                    yield Err(error.into());
                    return;
                }
            };
            if let Err(error) = writer.write(&batch) {
                error!(
                    "ad-hoc scan of {table} (step {step}, worker {worker}): error encoding \
                     a record batch into the Arrow stream; the error text is in the log at the debug level"
                );
                log_debug_data!(tracing, "ad-hoc scan of {table}: {error}");
                yield Err(error.into());
                return;
            }
            yield Ok(Bytes::copy_from_slice(writer.get_ref().as_slice()));
            writer.get_mut().clear();
        }
        match writer.into_inner() {
            Ok(buffer) => yield Ok(Bytes::from(buffer)),
            Err(error) => {
                error!(
                    "ad-hoc scan of {table} (step {step}, worker {worker}): error \
                     finalizing the Arrow stream; the error text is in the log at the debug level"
                );
                log_debug_data!(tracing, "ad-hoc scan of {table}: {error}");
                yield Err(error.into());
            }
        }
    };
    Ok(HttpResponseBuilder::new(StatusCode::OK).streaming::<_, PipelineError>(response_stream))
}

/// Reports the values that this host's distributed input connectors chose for
/// all the hosts to use.  The coordinator reads this from host 0 before it
/// activates the other hosts (see `CoordinationActivate::input_choices`).
///
/// This is available while the pipeline is still initializing, as soon as the
/// connectors have initialized.  Before that, it fails like other endpoints
/// that need a controller.
#[get("/coordination/input/choices")]
async fn coordination_input_choices(
    state: WebData<ServerState>,
) -> Result<HttpResponse, PipelineError> {
    let choices = state.input_choices.lock().unwrap().clone();
    let choices = match choices {
        Some(choices) => choices,
        None => state.controller()?.input_choices(),
    };
    Ok(HttpResponse::Ok().json(InputChoices { choices }))
}

/// Returns the output assignment that the checkpoint named in the query
/// recorded.  The host need not be activated.
///
/// The reply has no assignment if the checkpoint recorded none.  It is an
/// error if the host cannot find the checkpoint or cannot read its record.
#[get("/coordination/checkpoint/output_assignment")]
async fn coordination_checkpoint_output_assignment(
    state: WebData<ServerState>,
    args: web::Query<CheckpointOutputAssignmentQuery>,
) -> Result<HttpResponse, PipelineError> {
    let uuid = args.checkpoint;
    let unknown = || PipelineError::InvalidParam {
        error: format!("this host cannot find checkpoint {uuid}"),
    };
    let Some(storage) = state.storage.clone() else {
        return Err(unknown());
    };
    let output_assignment = spawn_blocking(move || {
        if !storage
            .checkpoints()?
            .iter()
            .any(|listed| listed.uuid == uuid)
        {
            return Ok(None);
        }
        storage
            .checkpoint(uuid)
            .map(|record| Some(record.output_assignment))
    })
    .await
    .map_err(|e| PipelineError::ControllerError {
        error: Arc::new(ControllerError::checkpoint_fetch_error(format!("{e}"))),
    })?
    .map_err(|error| PipelineError::ControllerError {
        error: Arc::new(error),
    })?
    .ok_or_else(unknown)?;
    Ok(HttpResponse::Ok().json(CheckpointOutputAssignment { output_assignment }))
}

/// Stream the set of incomplete labels.
#[get("/coordination/labels/incomplete")]
async fn coordination_labels_incomplete(
    state: WebData<ServerState>,
) -> Result<HttpResponse, PipelineError> {
    let controller = state.controller()?;
    let notify = controller.input_completion_notify();

    let response_stream = async_stream::stream! {
        loop {
            let notify = notify.notified();
            let labels = format!("{}\n", serde_json::to_string(&Labels {
                incomplete: controller.incomplete_labels()
            }).unwrap());
            yield Ok::<_, actix_web::Error>(web::Bytes::from(labels));
            notify.await;
        }
    };

    Ok(HttpResponse::Ok()
        .content_type("application/x-ndjson")
        .streaming(response_stream))
}

#[post("/coordination/restart")]
async fn coordination_restart(
    state: WebData<ServerState>,
    args: web::Json<RestartArgs>,
) -> Result<HttpResponse, PipelineError> {
    if state.incarnation_uuid != args.incarnation_uuid {
        return Err(PipelineError::IncarnationUuidMismatch {
            requested: args.incarnation_uuid,
            expected: state.incarnation_uuid,
        });
    }

    tokio::spawn(async move {
        // Sleep for a second to allow the successful reply to (usually)
        // propagate to the requester.
        sleep(Duration::from_secs(1)).await;

        // Exit the process with a special code to tell the supervisor to
        // restart us.
        std::process::exit(55);
    });

    info!("restarting pipeline due to coordinator request");
    Ok(HttpResponse::Accepted().json("Pipeline is restarting"))
}

/// The status that the server stores, so that a restarted server resumes it.
#[derive(Copy, Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoredStatus {
    /// Desired status.
    desired_status: RuntimeDesiredStatus,

    /// Bootstrap policy.
    bootstrap_policy: BootstrapPolicy,

    /// Bootstrap the pipeline with output connectors disabled.
    #[serde(default, skip_serializing_if = "is_false")]
    silent_bootstrap: bool,

    /// Bootstrap new and modified views concurrently.
    #[serde(default, skip_serializing_if = "is_false")]
    concurrent_bootstrap: bool,

    // Deployment ID.
    deployment_id: Uuid,
}

fn is_false(value: &bool) -> bool {
    !value
}

/// Helpers shared between the HTTP-only and Kafka-using server tests. Lives
/// outside `mod test_with_kafka` so it stays available when `with-kafka` is
/// off.
#[cfg(test)]
mod test_status {
    use super::test_http_helpers::json_config_file;
    use super::{
        DeferredLogging, ServerState, error_handler, get_status, parse_config,
        parse_config_with_deferred_logging, terminated_status,
    };
    use crate::{
        ControllerError,
        server::{InitializationState, PipelinePhase},
    };
    use actix_web::web::Data as WebData;
    use feldera_types::runtime_status::{
        BootstrapConfig, BootstrapPolicy, RuntimeDesiredStatus, RuntimeStatus,
    };
    use serde_json::json;
    use std::{
        io::Write,
        sync::{Arc, Mutex},
    };
    use tracing::{Level, subscriber::NoSubscriber};
    use uuid::Uuid;

    /// The configuration file is read as JSON whatever its name, and the
    /// error names the file.
    #[test]
    fn parse_config_reads_json_only() {
        let mut yaml_file = tempfile::Builder::new().suffix(".yaml").tempfile().unwrap();
        yaml_file
            .write_all(b"name: test\ninputs:\noutputs:\n")
            .unwrap();
        let error = parse_config(yaml_file.path()).unwrap_err().to_string();
        assert!(
            error.contains(&yaml_file.path().display().to_string()),
            "{error}"
        );
        assert!(error.contains("must be JSON"), "{error}");
        let json_file = json_config_file(&json!({"name": "test"}));
        let config = parse_config(json_file.path()).unwrap();
        assert_eq!(config.name.as_deref(), Some("test"));
    }

    /// A credential in a wrong-shaped field is rejected before any
    /// registration can run: the parse error must not quote it.
    #[test]
    fn parse_config_keeps_rejected_values_out_of_the_error() {
        let file = json_config_file(&json!({"name":"test", "inputs":{"n":{"stream":"s",
            "transport":{"name":"nats_input", "config":{
                "connection_config":{"server_url":"nats://h", "auth":{"credentials":"creds-text-2136"}},
                "stream_name":"s", "consumer_config":{"deliver_policy":"All"}}},
            "format":{"name":"json", "config":{}}}}}));
        let error = parse_config(file.path()).unwrap_err().to_string();
        assert!(!error.contains("creds-text-2136"), "{error}");
        assert!(error.contains("must be JSON"), "{error}");
        assert!(error.contains("line "), "{error}");
    }

    /// A `Write` that tests can read back after a subscriber writes to it.
    #[derive(Clone, Default)]
    struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedBuffer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl SharedBuffer {
        fn contents(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    /// With a logger, queued messages go to it, in order and at their levels,
    /// and nothing goes to the fallback.
    #[test]
    fn deferred_logging_uses_logger() {
        let log = SharedBuffer::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer({
                let log = log.clone();
                move || log.clone()
            })
            .with_ansi(false)
            .with_max_level(Level::INFO)
            .finish();
        let mut fallback = Vec::new();
        tracing::subscriber::with_default(subscriber, || {
            let mut deferred_logging = DeferredLogging::default();
            deferred_logging.push(Level::INFO, "first message");
            deferred_logging.push(Level::WARN, "second message");
            deferred_logging.push(Level::DEBUG, "filtered message");
            deferred_logging.flush(&mut fallback);
        });
        let log = log.contents();
        let lines = log.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 2, "{log}");
        assert!(
            lines[0].contains("INFO") && lines[0].contains("first message"),
            "{log}"
        );
        assert!(
            lines[1].contains("WARN") && lines[1].contains("second message"),
            "{log}"
        );
        assert!(fallback.is_empty());
    }

    /// Without a logger, as on an early return from `run_server`, queued
    /// messages go to the fallback instead of being lost.
    #[test]
    fn deferred_logging_falls_back_without_logger() {
        let mut fallback = Vec::new();
        tracing::subscriber::with_default(NoSubscriber::default(), || {
            let mut deferred_logging = DeferredLogging::default();
            deferred_logging.push(Level::INFO, "first message");
            deferred_logging.push(Level::ERROR, "second message");
            deferred_logging.flush(&mut fallback);
        });
        assert_eq!(
            String::from_utf8(fallback).unwrap(),
            "first message\nsecond message\n"
        );
    }

    /// An unknown configuration setting queues a warning that names it.
    #[test]
    fn parse_config_warns_about_unknown_settings() {
        let mut deferred_logging = DeferredLogging::default();
        parse_config_with_deferred_logging(
            json_config_file(&json!({"name": "test", "no_such_setting": 1})).path(),
            &mut deferred_logging,
        )
        .unwrap();
        let warnings = std::mem::take(&mut deferred_logging.0)
            .into_iter()
            .filter(|(level, _)| *level == Level::WARN)
            .map(|(_, message)| message)
            .collect::<Vec<_>>();
        assert_eq!(
            warnings,
            [
                "Ignoring pipeline configuration setting 'no_such_setting', which this version \
                 of the pipeline does not recognize (it may be misspelled, or newer than \
                 this pipeline)."
            ]
        );
    }

    /// Without a memory limit, the pipeline sets `memory_max`, not `max_rss`,
    /// from the available memory, so that a resize can change the budget.
    #[test]
    fn parse_config_sets_memory_max_without_a_limit() {
        let config = parse_config(json_config_file(&json!({"name": "test"})).path()).unwrap();
        assert_eq!(config.global.max_rss, None);
        assert_eq!(
            config.global.resources.memory_max,
            feldera_observability::system::total_memory_megabyte()
                .map(feldera_types::size::ConfigSize::from_mb)
        );
        assert!(config.global.resources.memory_max.is_some());
    }

    /// A successful suspend terminates the circuit before the server reports
    /// `PipelinePhase::Suspended`, so `terminated_status` must report a clean
    /// `Suspended` while a suspend is in progress instead of the spurious
    /// `PipelineTerminated` error that flaked `suspend_and_resume_demos`.
    #[test]
    fn terminated_status_reports_suspended_while_suspending() {
        let status = terminated_status(true, None, RuntimeDesiredStatus::Suspended, None)
            .expect("a suspending pipeline must not surface PipelineTerminated");
        assert!(matches!(status.runtime_status, RuntimeStatus::Suspended));

        // An unexpected termination stays a fatal error.
        let error = terminated_status(false, None, RuntimeDesiredStatus::Running, None)
            .expect_err("an unexpected termination must remain PipelineTerminated");
        assert_eq!(error.error.error_code.as_ref(), "PipelineTerminated");
    }

    /// A pipeline that an error stopped must report that error, not only that
    /// it terminated.
    #[test]
    fn terminated_status_reports_the_fatal_error() {
        let error = Arc::new(ControllerError::ReplayFailure {
            error: "replayed transaction 1 ingested different input".to_string(),
        });
        let status = terminated_status(false, Some(error), RuntimeDesiredStatus::Running, None)
            .expect_err("a pipeline that an error stopped must report an error");
        assert_eq!(status.error.error_code.as_ref(), "ReplayFailure");
        assert!(status.error.message.contains("ingested different input"));
    }

    /// A circuit that dies while a suspend is pending must not be reported as a
    /// clean suspend.
    ///
    /// Requesting a suspend does not make the termination a suspend: the circuit
    /// thread also terminates the pipeline when it exits with an error that
    /// `is_fatal_controller_error` does not classify as fatal, and then nothing
    /// has written a checkpoint. Reporting `Suspended` would have the pipeline
    /// manager record a successful suspend and later resume from a checkpoint
    /// that does not exist, so only the reason recorded by the `SuspendCommand`
    /// handler may produce it.
    #[test]
    fn terminated_status_reports_a_death_during_suspend_as_an_error() {
        let error = terminated_status(false, None, RuntimeDesiredStatus::Suspended, None)
            .expect_err("a pipeline that died while suspending must not report a clean suspend");
        assert_eq!(error.error.error_code.as_ref(), "PipelineTerminated");
    }

    /// `/status` must report a fatal controller error that arrives before the
    /// controller is published.
    ///
    /// The circuit thread can fail before `do_bootstrap` reaches
    /// `set_controller`, so recording the failure cannot depend on there being a
    /// controller to deallocate; otherwise the error is dropped and the pipeline
    /// goes on to report itself as initialized.
    #[test]
    fn fatal_error_before_controller_is_published_is_reported() {
        let state = WebData::new(ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::default(),
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::from(BootstrapPolicy::Allow),
            Uuid::now_v7(),
            None,
            None,
            None,
            None,
        ));

        let weak = Arc::downgrade(&state.clone().into_inner());
        error_handler(
            &weak,
            state.program_generation(),
            Arc::new(ControllerError::DbspPanic),
            None,
        );

        let error = get_status(&state, false)
            .expect_err("a pipeline that hit a fatal error must report an error");
        assert_eq!(error.error.error_code.as_ref(), "DbspPanic");
    }

    /// A panic on the controller's circuit thread must fail the pipeline.
    ///
    /// The circuit thread cannot recover from a panic, so a pipeline that kept
    /// reporting `Running` afterward would hide a dead pipeline from
    /// orchestration and monitoring.
    #[test]
    fn controller_panic_fails_the_pipeline() {
        let state = WebData::new(ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::default(),
            RuntimeDesiredStatus::Running,
            BootstrapConfig::from(BootstrapPolicy::Allow),
            Uuid::now_v7(),
            None,
            None,
            None,
            None,
        ));

        let weak = Arc::downgrade(&state.clone().into_inner());
        error_handler(
            &weak,
            state.program_generation(),
            Arc::new(ControllerError::ControllerPanic),
            None,
        );

        assert!(matches!(state.phase(), PipelinePhase::Failed(_)));
        let error = get_status(&state, false)
            .expect_err("a pipeline whose circuit thread panicked must report an error");
        assert_eq!(error.error.error_code.as_ref(), "ControllerPanic");
    }

    /// A suspend that overlaps a fatal controller error must not report a clean
    /// suspend.
    ///
    /// The `/suspend` task waits for a controller to suspend and treats a
    /// terminal phase as its cue to stop waiting.  It then reaches `suspended`
    /// with no suspend error of its own to report, so
    /// `PipelinePhase::Suspended` must not replace the recorded failure: the
    /// pipeline failed and wrote no checkpoint, and the pipeline manager would
    /// otherwise record a successful suspend and later try to resume from it.
    #[test]
    fn suspend_does_not_overwrite_a_fatal_error() {
        let state = WebData::new(ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::default(),
            RuntimeDesiredStatus::Suspended,
            BootstrapConfig::from(BootstrapPolicy::Allow),
            Uuid::now_v7(),
            None,
            None,
            None,
            None,
        ));

        let weak = Arc::downgrade(&state.clone().into_inner());
        error_handler(
            &weak,
            state.program_generation(),
            Arc::new(ControllerError::DbspPanic),
            None,
        );
        // What the `/suspend` task records once it stops waiting for a controller,
        // having no suspend error of its own to report.
        assert!(state.suspended(None).is_none());

        let error = get_status(&state, false)
            .expect_err("a pipeline that hit a fatal error must report an error");
        assert_eq!(error.error.error_code.as_ref(), "DbspPanic");
    }
}

/// Who may use the `/coordination` routes.
#[cfg(test)]
mod test_coordination_access {
    use super::{ServerState, build_app, is_coordination_request, is_pipeline_request_allowed};
    use crate::{
        ControllerError,
        server::{InitializationState, PipelinePhase},
    };
    use actix_web::body::{BoxBody, MessageBody};
    use actix_web::{
        App,
        dev::ServiceResponse,
        http::StatusCode,
        test::{TestRequest, call_service, init_service, read_body_json},
        web::Data as WebData,
    };
    use bytes::Bytes;
    use feldera_mtls::{Caller, PipelineClientAuth, pipeline_certificate_uri};
    use feldera_types::{
        coordination::CoordinationStatus,
        runtime_status::{BootstrapConfig, RuntimeDesiredStatus},
    };
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, SanType};
    use std::{future::poll_fn, pin::Pin, time::Duration};
    use uuid::Uuid;

    fn state(desired_status: RuntimeDesiredStatus) -> ServerState {
        ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::default(),
            desired_status,
            BootstrapConfig::default(),
            Uuid::new_v4(),
            None,
            None,
            None,
            None,
        )
    }

    /// Only a host of a multihost pipeline, which starts in coordination, serves the
    /// `/coordination` routes, also when it failed to initialize. Another pipeline refuses
    /// them with 400 `NoCoordinator`, not 404, which the coordinator reads as a host that
    /// predates a route.
    #[actix_web::test]
    async fn only_hosts_serve_coordination_routes() {
        let error = || ControllerError::io_error("test", std::io::Error::other("test"));
        for (state, serves) in [
            (state(RuntimeDesiredStatus::Coordination), true),
            (ServerState::for_error(error(), Uuid::new_v4(), true), true),
            (state(RuntimeDesiredStatus::Running), false),
            (state(RuntimeDesiredStatus::Paused), false),
            (state(RuntimeDesiredStatus::Standby), false),
            (
                ServerState::for_error(error(), Uuid::new_v4(), false),
                false,
            ),
        ] {
            let app = init_service(build_app(App::new(), WebData::new(state))).await;
            for path in [
                "/coordination/checkpoint/pull_status",
                "/%63oordination/checkpoint/pull_status",
            ] {
                let response = call_service(&app, TestRequest::get().uri(path).to_request()).await;
                if serves {
                    assert_eq!(response.status(), StatusCode::OK, "{path}");
                    continue;
                }
                assert_no_coordinator(response, path).await;
            }
            if !serves {
                for path in [
                    "/coordination",
                    "/coordination/activate",
                    "/coordination/x/y",
                ] {
                    let request = TestRequest::post().uri(path).to_request();
                    assert_no_coordinator(call_service(&app, request).await, path).await;
                }
            }
        }
    }

    /// Returns the next chunk of `body`, or `None` if none arrives within
    /// `wait`.
    async fn next_chunk(body: &mut BoxBody, wait: Duration) -> Option<Bytes> {
        tokio::time::timeout(wait, poll_fn(|cx| Pin::new(&mut *body).poll_next(cx)))
            .await
            .ok()
            .map(|chunk| chunk.unwrap().unwrap())
    }

    /// With `heartbeat_ms`, `/coordination/status` sends an empty line each
    /// time that much time passes without a status update.
    #[actix_web::test]
    async fn status_sends_heartbeats() {
        let app = init_service(build_app(
            App::new(),
            WebData::new(state(RuntimeDesiredStatus::Coordination)),
        ))
        .await;
        let request = TestRequest::get()
            .uri("/coordination/status?heartbeat_ms=100")
            .to_request();
        let mut body = call_service(&app, request).await.into_body();
        let first = next_chunk(&mut body, Duration::from_secs(10))
            .await
            .unwrap();
        let status: CoordinationStatus = serde_json::from_slice(&first).unwrap();
        assert!(status.capabilities.status_heartbeat);
        for _ in 0..3 {
            let heartbeat = next_chunk(&mut body, Duration::from_secs(10)).await;
            assert_eq!(heartbeat.as_deref(), Some(&b"\n"[..]));
        }
    }

    /// A `heartbeat_ms` below 100 counts as 100, so that heartbeats cannot flood
    /// the coordinator.
    #[actix_web::test]
    async fn status_heartbeats_are_at_least_100_ms_apart() {
        let app = init_service(build_app(
            App::new(),
            WebData::new(state(RuntimeDesiredStatus::Coordination)),
        ))
        .await;
        let request = TestRequest::get()
            .uri("/coordination/status?heartbeat_ms=0")
            .to_request();
        let mut body = call_service(&app, request).await.into_body();
        next_chunk(&mut body, Duration::from_secs(10))
            .await
            .unwrap();
        let start = std::time::Instant::now();
        for _ in 0..3 {
            let heartbeat = next_chunk(&mut body, Duration::from_secs(10)).await;
            assert_eq!(heartbeat.as_deref(), Some(&b"\n"[..]));
        }
        assert!(start.elapsed() >= Duration::from_millis(300));
    }

    /// Without `heartbeat_ms`, `/coordination/status` sends nothing while the
    /// status does not change, as before heartbeats.
    #[actix_web::test]
    async fn status_sends_no_heartbeats_by_default() {
        let app = init_service(build_app(
            App::new(),
            WebData::new(state(RuntimeDesiredStatus::Coordination)),
        ))
        .await;
        let request = TestRequest::get().uri("/coordination/status").to_request();
        let mut body = call_service(&app, request).await.into_body();
        let first = next_chunk(&mut body, Duration::from_secs(10))
            .await
            .unwrap();
        serde_json::from_slice::<CoordinationStatus>(&first).unwrap();
        assert_eq!(
            next_chunk(&mut body, Duration::from_millis(1500)).await,
            None
        );
    }

    async fn assert_no_coordinator(response: ServiceResponse, path: &str) {
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{path}");
        let body: serde_json::Value = read_body_json(response).await;
        assert_eq!(body["error_code"], "NoCoordinator", "{path}: {body}");
    }

    /// With client certificates, only the pipeline itself may use the `/coordination` routes,
    /// also when the path is percent-encoded. The other routes admit the control plane and
    /// the listed external clients too.
    #[test]
    fn only_the_pipeline_may_coordinate() {
        const OWN: Uuid = Uuid::from_u128(0xa);
        const SIDECAR: &str = "urn:example:sidecar";
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_key = KeyPair::generate().unwrap();
        let ca = ca_params.clone().self_signed(&ca_key).unwrap();
        let mut leaf_params = CertificateParams::default();
        leaf_params.subject_alt_names = vec![SanType::URI(
            pipeline_certificate_uri(OWN).try_into().unwrap(),
        )];
        let leaf = leaf_params
            .signed_by(
                &KeyPair::generate().unwrap(),
                &Issuer::new(ca_params, ca_key),
            )
            .unwrap();
        let auth = PipelineClientAuth::from_chain(
            &[leaf.der().clone(), ca.der().clone()],
            &[SIDECAR.to_string()],
        )
        .unwrap();

        let own = Caller::Pipeline(OWN);
        let control_plane = Caller::ControlPlane;
        let sidecar = Caller::External(SIDECAR.to_string());
        let other = Caller::Pipeline(Uuid::from_u128(0xb));
        #[rustfmt::skip]
        let table = [
            // path                              own    control sidecar other
            ("/coordination/activate",           [true, false, false, false]),
            ("/%63oordination/activate",         [true, false, false, false]),
            ("/coordination",                    [true, false, false, false]),
            ("/stats",                           [true, true,  true,  false]),
            ("/coordinationx",                   [true, true,  true,  false]),
        ];
        for (path, expected) in table {
            let req = TestRequest::post().uri(path).to_srv_request();
            for (caller, expected) in [&own, &control_plane, &sidecar, &other]
                .iter()
                .zip(expected)
            {
                assert_eq!(
                    is_pipeline_request_allowed(&auth, caller, is_coordination_request(&req)),
                    expected,
                    "{caller:?} {path}"
                );
            }
        }
    }

    /// Through the real middleware and a TLS connection with client certificates, only the
    /// pipeline itself may use the `/coordination` routes, also when the path is
    /// percent-encoded, and the control plane still reaches the other routes.
    #[actix_web::test]
    async fn middleware_admits_only_the_pipeline_to_coordination_routes() {
        use super::authorize_pipeline_caller;
        use actix_web::{HttpServer, middleware::from_fn};
        use feldera_mtls::CONTROL_PLANE_CERTIFICATE_URI;
        use rcgen::{ExtendedKeyUsagePurpose, KeyUsagePurpose};
        use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
        use std::sync::Arc;

        crate::ensure_default_crypto_provider();
        const OWN: Uuid = Uuid::from_u128(0xa);
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        let ca_key = KeyPair::generate().unwrap();
        let ca = ca_params.clone().self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);
        let issue = |san: SanType, usage: ExtendedKeyUsagePurpose| {
            let mut params = CertificateParams::default();
            params.subject_alt_names = vec![san];
            params.extended_key_usages = vec![usage];
            let key = KeyPair::generate().unwrap();
            let cert = params.signed_by(&key, &issuer).unwrap();
            (
                cert.der().clone(),
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
            )
        };
        let uri = |uri: &str| SanType::URI(uri.try_into().unwrap());

        // The server presents a certificate for `localhost` and verifies clients against the
        // CA, as a pipeline server does with its own certificate chain.
        let (own_cert, _) = issue(
            uri(&pipeline_certificate_uri(OWN)),
            ExtendedKeyUsagePurpose::ClientAuth,
        );
        let client_auth =
            Arc::new(PipelineClientAuth::from_chain(&[own_cert, ca.der().clone()], &[]).unwrap());
        let (server_cert, server_key) = issue(
            SanType::DnsName("localhost".try_into().unwrap()),
            ExtendedKeyUsagePurpose::ServerAuth,
        );
        let server_config = rustls::ServerConfig::builder()
            .with_client_cert_verifier(client_auth.verifier.clone())
            .with_single_cert(vec![server_cert, ca.der().clone()], server_key)
            .unwrap();

        let state = WebData::new(state(RuntimeDesiredStatus::Coordination));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = HttpServer::new(move || {
            let client_auth = Some(client_auth.clone());
            build_app(
                App::new().wrap(from_fn(move |req, next| {
                    authorize_pipeline_caller(client_auth.clone(), req, next)
                })),
                state.clone(),
            )
        })
        .on_connect(Caller::record)
        .workers(1)
        .listen_rustls_0_23(listener, server_config)
        .unwrap()
        .run();
        let server_handle = server.handle();
        actix_web::rt::spawn(server);

        let client = |san: SanType| {
            let (cert, key) = issue(san, ExtendedKeyUsagePurpose::ClientAuth);
            let mut roots = rustls::RootCertStore::empty();
            roots.add(ca.der().clone()).unwrap();
            let config = rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_client_auth_cert(vec![cert], key)
                .unwrap();
            reqwest::Client::builder()
                .use_preconfigured_tls(config)
                .build()
                .unwrap()
        };
        let own = client(uri(&pipeline_certificate_uri(OWN)));
        let control_plane = client(uri(CONTROL_PLANE_CERTIFICATE_URI));
        let other = client(uri(&pipeline_certificate_uri(Uuid::from_u128(0xb))));

        let pull_status = "/coordination/checkpoint/pull_status";
        let encoded = "/%63oordination/checkpoint/pull_status";
        for (client, path, expected) in [
            (&own, pull_status, 200),
            (&own, encoded, 200),
            (&control_plane, pull_status, 403),
            (&control_plane, encoded, 403),
            (&control_plane, "/", 200),
            (&other, pull_status, 403),
            (&other, "/", 403),
        ] {
            let response = client
                .get(format!("https://localhost:{port}{path}"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status().as_u16(), expected, "{path}");
        }
        server_handle.stop(false).await;
    }
}

/// The server's side of `POST /testing/load`: program generations, the flag, and the
/// ingress cache.
#[cfg(test)]
mod test_program_load {
    use super::{
        IngressEndpointCache, InitializationState, PipelineError, PipelinePhase, ServerArgs,
        ServerState, run_server,
    };
    use crate::ControllerError;
    use crate::engine::{CircuitFactory, OpenStorageFn};
    use crate::transport::http::HttpInputEndpoint;
    use feldera_types::config::PipelineConfig;
    use feldera_types::runtime_status::{BootstrapConfig, BootstrapPolicy, RuntimeDesiredStatus};
    use feldera_types::transport::http::HttpInputConfig;
    use std::sync::Arc;
    use uuid::Uuid;

    fn state(phase: PipelinePhase, desired_status: RuntimeDesiredStatus) -> ServerState {
        ServerState::new(
            phase,
            String::default(),
            desired_status,
            BootstrapConfig::from(BootstrapPolicy::Allow),
            Uuid::new_v4(),
            None,
            None,
            None,
            None,
        )
    }

    /// A fatal error from a program that `/testing/load` replaced leaves the new
    /// program alone, while an error from the current program still fails it.
    #[test]
    fn late_error_from_a_replaced_program_does_not_fail_its_replacement() {
        let state = state(
            PipelinePhase::InitializationComplete,
            RuntimeDesiredStatus::Running,
        );
        let replaced_generation = state.program_generation();
        assert!(state.reset_for_program_load().unwrap().is_none());

        assert!(
            state
                .fail(replaced_generation, Arc::new(ControllerError::DbspPanic))
                .is_none()
        );
        assert!(matches!(state.phase(), PipelinePhase::Initializing(_)));

        state.fail(
            state.program_generation(),
            Arc::new(ControllerError::DbspPanic),
        );
        assert!(matches!(state.phase(), PipelinePhase::Failed(_)));
    }

    /// A load waits for an initialization in flight, and needs a running or paused
    /// pipeline.
    #[test]
    fn program_load_needs_an_initialized_running_or_paused_pipeline() {
        let initializing = state(
            PipelinePhase::Initializing(InitializationState::Starting),
            RuntimeDesiredStatus::Running,
        );
        assert!(matches!(
            initializing.reset_for_program_load(),
            Err(PipelineError::Initializing)
        ));
        assert_eq!(initializing.program_generation(), 0);

        let suspended = state(
            PipelinePhase::InitializationComplete,
            RuntimeDesiredStatus::Suspended,
        );
        assert!(matches!(
            suspended.reset_for_program_load(),
            Err(PipelineError::InvalidTransition(
                "load a program",
                RuntimeDesiredStatus::Suspended
            ))
        ));
        assert_eq!(suspended.program_generation(), 0);
    }

    /// An engine without a program loader refuses `--enable-program-load` before the
    /// server reads its configuration.
    #[test]
    fn an_engine_without_a_loader_refuses_enable_program_load() {
        let args = ServerArgs {
            config_file: "/no/such/config.json".to_string(),
            metadata_file: None,
            bind_address: "127.0.0.1".to_string(),
            default_port: None,
            storage_location: None,
            fips: false,
            enable_https: false,
            https_tls_cert_path: None,
            https_tls_key_path: None,
            require_client_certificates: false,
            extra_client_certificate_uris: Vec::new(),
            initial: RuntimeDesiredStatus::Running,
            bootstrap_policy: BootstrapPolicy::Allow,
            silent_bootstrap: false,
            concurrent_bootstrap: false,
            deployment_id: Uuid::new_v4(),
            host_id: None,
            enable_program_load: true,
        };
        let open_storage: OpenStorageFn =
            Arc::new(|_| Err(ControllerError::not_supported("no storage")));
        let error = run_server(
            args,
            Box::new(
                |_: &PipelineConfig| -> Result<CircuitFactory, ControllerError> {
                    unreachable!("the server refuses the flag first")
                },
            ),
            open_storage,
            None,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Error parsing command line arguments: This pipeline's engine cannot load a \
             program at run time, so it does not accept '--enable-program-load'."
        );
    }

    /// A newer program generation empties the ingress endpoint cache, and an endpoint
    /// created while another program loaded is not kept.
    #[test]
    fn ingress_endpoint_cache_follows_the_program_generation() {
        let endpoint = || {
            HttpInputEndpoint::with_redactor(
                HttpInputConfig {
                    name: "t".to_string(),
                },
                Arc::default(),
            )
        };
        let mut cache = IngressEndpointCache::new();
        assert!(cache.get(0, "t").is_none());
        cache.insert(0, "t".to_string(), endpoint());
        assert!(cache.get(0, "t").is_some());

        assert!(cache.get(1, "t").is_none());
        cache.insert(0, "t".to_string(), endpoint());
        assert!(cache.get(1, "t").is_none());
        cache.insert(1, "t".to_string(), endpoint());
        assert!(cache.get(1, "t").is_some());
    }
}

/// Server tests that exercise HTTP egress/ingress only — no Kafka required.
#[cfg(any(test, feature = "testing"))]
pub mod test_http {
    use std::collections::BTreeMap;

    use actix_test::{PayloadError, TestServer};
    use actix_web::{
        http::StatusCode,
        web::{Bytes, Data as WebData},
    };
    use async_stream::stream;
    use awc::ClientRequest;
    use feldera_adapterlib::test::{Capability, Updates, ZSet, async_wait, default_timeout_ms};
    use feldera_types::{
        adapter_stats::TransactionStatus,
        checkpoint::{CheckpointResponse, CheckpointStatus},
        completion_token::{CompletionStatus, CompletionStatusResponse, CompletionTokenResponse},
        config::{PipelineConfig, ProgramIr},
        coordination::CheckpointOutputAssignment,
        program_schema::Relation,
        runtime_status::{
            BootstrapConfig, BootstrapPolicy, ExtendedRuntimeStatus, RuntimeDesiredStatus,
            RuntimeStatus, RuntimeStatusDetails,
        },
        size::ConfigSize,
        transaction::ConcurrentBootstrapPhase,
    };
    use futures::Stream;
    use proptest::{
        strategy::{Strategy, ValueTree},
        test_runner::TestRunner,
    };
    use serde::Deserialize;
    use serde_json::json;
    use std::{
        collections::HashMap,
        path::{Path, PathBuf},
        sync::{Arc, Mutex},
        thread::{self, sleep},
        time::{Duration, Instant},
    };
    use tempfile::TempDir;
    use tokio::time::timeout;

    use super::{
        InitializationState, PipelinePhase, ServerState, bootstrap, get_status, parse_config,
    };
    use crate::{
        Controller, ControllerError,
        controller::ControllerBuilder,
        engine::{CircuitFactory, ProgramLoader},
        ensure_default_crypto_provider,
        server::test_http_helpers::{
            MultihostTestPipeline, REQUEST_TIMEOUT, adhoc_query_count, adhoc_query_rows,
            assert_no_file_output, batch_num_records, collect_output_chunks,
            collect_output_chunks_through_step, crash_pipeline, get_completion_status, get_stats,
            json_config_file, output_progress, pause_pipeline, print_stats, send_input,
            send_input_no_wait, start_pipeline, start_test_server, start_test_server_for,
            start_test_server_with_loader, start_test_server_with_options,
            start_test_server_with_state, suspend_pipeline, test_batches, test_program_ir,
            wait_for_completion, wait_for_file_output, wait_for_status,
        },
        test::{
            engine_test,
            pipeline::{PipelineTestEngine, TestCircuit},
            render, rows,
            suites::{
                controller::{for_ids, identity, relation},
                json_parser,
            },
        },
    };
    use uuid::Uuid;

    /// The `/ingress` handler must not pass its own query parameters to the
    /// format.
    #[cfg(feature = "with-avro")]
    #[test]
    fn test_ingress_query_excludes_handler_args() {
        use super::{IngressArgs, format_query, parser_config_from_http_request};
        use actix_web::test::TestRequest;

        let request = TestRequest::with_uri(
            "/ingress/t?format=avro&force=true&update_format=raw&skip_schema_id=true",
        )
        .to_http_request();
        assert_eq!(
            format_query(&request, IngressArgs::names()),
            "update_format=raw&skip_schema_id=true"
        );
        parser_config_from_http_request("t", "avro", &request).unwrap();

        let request =
            TestRequest::with_uri("/ingress/t?format=avro&update_formt=raw").to_http_request();
        let error = parser_config_from_http_request("t", "avro", &request).unwrap_err();
        assert!(error.to_string().contains("update_formt"), "{error}");

        // Percent-encoded values and repeated parameters reach the format
        // unchanged.
        let request =
            TestRequest::with_uri("/ingress/t?schema=%7B%22a%22%3A1%7D&force=true&x=1&x=2")
                .to_http_request();
        let pairs: Vec<(String, String)> =
            form_urlencoded::parse(format_query(&request, IngressArgs::names()).as_bytes())
                .into_owned()
                .collect();
        assert_eq!(
            pairs,
            [("schema", "{\"a\":1}"), ("x", "1"), ("x", "2")]
                .map(|(name, value)| (name.to_string(), value.to_string()))
        );
    }

    /// The handler parameter names come from the `IngressArgs` and
    /// `EgressArgs` structs themselves.
    #[test]
    fn test_handler_arg_names() {
        use super::{EgressArgs, IngressArgs};

        assert_eq!(
            IngressArgs::names(),
            ["format", "force", "connector_metadata"]
        );
        assert_eq!(
            EgressArgs::names(),
            ["backpressure", "format", "send_snapshot"]
        );
    }

    /// The Avro schema of the rows of [`relation`].
    #[cfg(feature = "with-avro")]
    const AVRO_SCHEMA: &str = r#"{
    "type": "record",
    "name": "basic",
    "fields": [
        { "name": "id", "type": "long" },
        { "name": "b", "type": "boolean" },
        { "name": "i", "type": ["null", "long"] },
        { "name": "s", "type": "string" }
    ]
}"#;

    /// Returns each batch of `batches` as one message of CSV records.
    #[cfg(feature = "with-kafka")]
    pub(crate) fn csv_messages(batches: &[Updates]) -> Vec<Vec<u8>> {
        batches
            .iter()
            .map(|batch| render::csv(&relation(), batch.rows()))
            .collect()
    }

    /// Sends batches of rows of [`relation`] as CSV to the server.
    pub(crate) struct TestHttpSender;

    /// Receives rows of [`relation`] from the server.
    pub(crate) struct TestHttpReceiver;

    impl TestHttpSender {
        /// Serialize `data` as `csv` and send it as part of HTTP request.
        /// Returns the response as bytes. Panics if the server refuses the
        /// request, for example because input is on hold.
        pub(crate) async fn send_stream(req: ClientRequest, data: &[Updates]) -> Bytes {
            let data: Vec<Vec<u8>> = data
                .iter()
                .map(|batch| render::csv(&relation(), batch.rows()))
                .collect();

            let mut response = req
                .timeout(REQUEST_TIMEOUT)
                .send_stream(stream! {
                    for batch in data {
                        yield <Result<_, anyhow::Error>>::Ok(Bytes::from(batch));
                    }
                })
                .await
                .unwrap();

            let body = response.body().await.unwrap();
            assert!(
                response.status().is_success(),
                "{}: {}",
                response.status(),
                String::from_utf8_lossy(&body)
            );
            body
        }

        /// Serialize `data` as `csv` and send it as part of HTTP request;
        /// Deserialize JSON response.
        pub(crate) async fn send_stream_deserialize_resp<R>(
            req: ClientRequest,
            data: &[Updates],
        ) -> R
        where
            R: for<'de> Deserialize<'de>,
        {
            let resp_bytes = Self::send_stream(req, data).await;
            serde_json::from_slice::<R>(&resp_bytes).unwrap()
        }
    }

    impl TestHttpReceiver {
        /// Read from `response` until the entire contents of `data` is received.
        pub(crate) async fn wait_for_output_unordered<S>(response: &mut S, data: &[Updates])
        where
            S: Stream<Item = Result<Bytes, PayloadError>> + Unpin,
        {
            let num_records: usize = data.iter().map(Updates::len).sum();
            let (_chunks, received) = collect_output_chunks(response, num_records).await;
            assert_eq!(received, batches_zset(data));
        }
    }

    /// Returns the rows of `data`, consolidated.
    pub(crate) fn batches_zset(data: &[Updates]) -> ZSet {
        let mut zset = ZSet::empty(crate::test::published_schema(&relation())).unwrap();
        for batch in data {
            zset.add(&batch.zset().unwrap()).unwrap();
        }
        zset
    }

    async fn start_transaction(server: &TestServer) {
        println!("/start_transaction");
        let resp = server.post("/start_transaction").send().await.unwrap();
        assert!(resp.status().is_success());
    }

    async fn commit_transaction(server: &TestServer) {
        println!("/commit_transaction");
        let resp = server.post("/commit_transaction").send().await.unwrap();
        assert!(resp.status().is_success());
    }

    #[cfg(feature = "with-kafka")]
    pub(crate) async fn start_input_endpoint(server: &TestServer, endpoint_name: &str) {
        println!("/input_endpoints/{endpoint_name}/start");
        let resp = server
            .get(format!("/input_endpoints/{endpoint_name}/start"))
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success());
    }

    #[cfg(feature = "with-kafka")]
    pub(crate) async fn pause_input_endpoint(server: &TestServer, endpoint_name: &str) {
        println!("/input_endpoints/{endpoint_name}/pause");
        let resp = server
            .get(format!("/input_endpoints/{endpoint_name}/pause"))
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success());
    }

    /// `GET /lir` serves the circuit's LIR as a zip. An engine that keeps no LIR answers 501 Not
    /// Implemented, and its pipeline runs all the same.
    #[engine_test]
    pub fn lir_is_served_or_not_implemented(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            crate::ensure_default_crypto_provider();

            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;
            start_pipeline(&server).await;

            let mut response = server.get("/lir").send().await.unwrap();
            let body = response.body().limit(64 << 20).await.unwrap();
            if engine.has(Capability::Lir) {
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    response.headers().get("content-type").unwrap(),
                    "application/zip"
                );
                assert!(body.starts_with(b"PK\x03\x04"));
            } else {
                assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);
                let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(error["error_code"], "NotImplemented", "{error}");
            }

            pause_pipeline(&server).await;
        })
    }

    /// `POST /samply_profile` refuses a duration outside 1 to
    /// `SamplyProfileParams::MAX_DURATION_SECS` seconds, before it starts Samply.
    #[engine_test]
    pub fn samply_profile_rejects_out_of_range_duration(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            crate::ensure_default_crypto_provider();

            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;

            let max = feldera_types::query_params::SamplyProfileParams::MAX_DURATION_SECS;
            for duration in [0, max + 1, 2_592_000, u64::MAX] {
                let mut response = server
                    .post(format!("/samply_profile?duration_secs={duration}"))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{duration}");
                let body = response.body().await.unwrap();
                let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(error["error_code"], "InvalidParam", "{duration}: {error}");
            }

            // The boundaries pass the range check, whether or not Samply then starts.
            for duration in [1, max] {
                let response = server
                    .post(format!("/samply_profile?duration_secs={duration}"))
                    .send()
                    .await
                    .unwrap();
                assert_ne!(response.status(), StatusCode::BAD_REQUEST, "{duration}");
            }
        })
    }

    /// Before any Samply profile, `GET /samply_profile?latest=true` reports
    /// "no profile" as 204 without `Retry-After`, not as an error.
    /// Without `latest`, there is nothing to download, so it is an error.
    #[engine_test]
    pub fn samply_profile_latest_without_profile(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            crate::ensure_default_crypto_provider();

            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;

            let response = server
                .get("/samply_profile?latest=true")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
            assert!(response.headers().get("retry-after").is_none());

            let mut response = server.get("/samply_profile").send().await.unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let body = response.body().await.unwrap();
            let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(error["error_code"], "NoSamplyProfile", "{error}");
        })
    }

    /// Connector metadata that the `connector_metadata` tests attach to a
    /// request, with one attribute for each metadata column of
    /// [`json_parser::metadata_relation`].
    const CONNECTOR_METADATA: &str = r#"{"kafka_headers":{"h":"v"},"kafka_topic":"events","kafka_timestamp":"2025-01-01 10:00:00","kafka_partition":3,"kafka_offset":42}"#;

    /// Posts `body` to `/ingress/test_input1` as raw JSON with the given
    /// `connector_metadata`; returns the response status and body.
    async fn post_with_connector_metadata(
        server: &TestServer,
        connector_metadata: &str,
        body: &'static str,
    ) -> (StatusCode, String) {
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("format", "json")
            .append_pair("update_format", "raw")
            .append_pair("connector_metadata", connector_metadata)
            .finish();
        let mut response = server
            .post(format!("/ingress/test_input1?{query}"))
            .send_body(body)
            .await
            .unwrap();
        let status = response.status();
        let body = response.body().await.unwrap();
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    /// Checks that `test_output1` holds exactly the records with the given
    /// `ids`, each with the metadata columns from `CONNECTOR_METADATA`.
    async fn assert_records_carry_connector_metadata(server: &TestServer, ids: &[i64]) {
        let rows = adhoc_query_rows(
            server,
            "SELECT i, kafka_topic, kafka_partition, kafka_offset, kafka_timestamp, kafka_headers \
         FROM test_output1 ORDER BY i",
        )
        .await;
        assert_eq!(rows.len(), ids.len(), "{rows:?}");
        for (row, id) in rows.iter().zip(ids) {
            assert_eq!(row["i"], serde_json::json!(id), "{row}");
            assert_eq!(row["kafka_topic"], serde_json::json!("events"), "{row}");
            assert_eq!(row["kafka_partition"], serde_json::json!(3), "{row}");
            assert_eq!(row["kafka_offset"], serde_json::json!(42), "{row}");
            let timestamp = row["kafka_timestamp"].as_str().expect("timestamp string");
            assert!(
                timestamp.starts_with("2025-01-01") && timestamp.contains("10:00:00"),
                "{row}"
            );
            // The query engine returns a VARIANT either as a JSON value or as
            // its JSON text.
            let headers = &row["kafka_headers"];
            let headers = headers
                .as_str()
                .map(|text| serde_json::from_str::<serde_json::Value>(text).unwrap())
                .unwrap_or_else(|| headers.clone());
            assert_eq!(headers, serde_json::json!({"h": "v"}), "{row}");
        }
    }

    /// Serves `POST /testing/load` from circuit factories that a case builds in advance, by
    /// pipeline name, and records the UDF library that each request names.
    struct TestProgramLoader {
        factories: Mutex<HashMap<String, CircuitFactory>>,
        udf_libraries: Arc<Mutex<Vec<Option<PathBuf>>>>,
    }

    impl TestProgramLoader {
        /// Returns a loader of the programs in `programs`, each a pipeline name with the factory
        /// of its circuit.
        fn new(programs: impl IntoIterator<Item = (&'static str, CircuitFactory)>) -> Self {
            Self {
                factories: Mutex::new(
                    programs
                        .into_iter()
                        .map(|(name, factory)| (name.to_string(), factory))
                        .collect(),
                ),
                udf_libraries: Arc::default(),
            }
        }
    }

    impl ProgramLoader for TestProgramLoader {
        fn load(
            &self,
            config: &PipelineConfig,
            udf_library: Option<&Path>,
        ) -> Result<CircuitFactory, ControllerError> {
            self.udf_libraries
                .lock()
                .unwrap()
                .push(udf_library.map(Path::to_path_buf));
            let name = config.name.clone().unwrap_or_default();
            self.factories.lock().unwrap().remove(&name).ok_or_else(|| {
                ControllerError::not_supported(&format!("no test program is named '{name}'"))
            })
        }
    }

    /// Posts `body` to `/testing/load`, and returns the status and the body of the answer.
    async fn post_program(
        server: &TestServer,
        body: impl Into<Bytes>,
    ) -> (StatusCode, serde_json::Value) {
        let mut response = server
            .post("/testing/load")
            .insert_header(("Content-Type", "application/json"))
            .send_body(body.into())
            .await
            .unwrap();
        let body = response.body().await.unwrap();
        (response.status(), serde_json::from_slice(&body).unwrap())
    }

    /// The `connector_metadata` query parameter of `/ingress` reaches every
    /// record of the request through `CONNECTOR_METADATA()`, and an invalid
    /// parameter is rejected before any record is ingested.
    #[engine_test]
    pub fn ingress_connector_metadata(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let (server, _state) = start_test_server_for(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[None],
                None,
                json_parser::metadata_relation(),
                json_parser::metadata_options().attribute_defaults,
            )
            .await;
            start_pipeline(&server).await;

            let (status, body) =
                post_with_connector_metadata(&server, CONNECTOR_METADATA, "{\"i\": 1}\n{\"i\": 2}")
                    .await;
            assert!(status.is_success(), "{body}");
            let CompletionTokenResponse { token } = serde_json::from_str(&body).unwrap();
            wait_for_completion(&server, &token).await;
            assert_records_carry_connector_metadata(&server, &[1, 2]).await;

            for invalid in ["not json", "[1, 2]", "\"text\""] {
                let (status, body) =
                    post_with_connector_metadata(&server, invalid, "{\"i\": 3}").await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}: {body}");
                assert!(body.contains("connector_metadata"), "{body}");
            }
            assert_eq!(
                adhoc_query_count(&server, "SELECT COUNT(*) AS c FROM test_output1").await,
                2
            );
        })
    }

    /// `POST /testing/load` replaces the running program: the loader builds the new circuit,
    /// with the UDF library that the request names, and the new program starts without the
    /// rows of the old one, behind new ingress endpoints.
    #[engine_test]
    pub fn program_load_replaces_the_running_program(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let loader = TestProgramLoader::new([(
                "program_b",
                engine.circuit_factory(&identity(&[None]), None).unwrap(),
            )]);
            let udf_libraries = loader.udf_libraries.clone();
            let (server, _state) = start_test_server_with_loader(
                engine,
                &json!({"name": "program_a", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[None],
                None,
                relation(),
                BTreeMap::new(),
                Some(Box::new(loader)),
            )
            .await;
            start_pipeline(&server).await;
            let first = test_batches(0, 5);
            send_input(&server, &first).await;
            assert_eq!(
                adhoc_query_count(&server, "SELECT COUNT(*) AS c FROM test_output1").await,
                batch_num_records(&first) as i64
            );

            let mut response = server
                .post("/testing/load?udf_library=/no/such/libudf.so")
                .send_json(&json!({"name": "program_b", "inputs": {}, "outputs": {}}))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::ACCEPTED);
            assert_eq!(
                response.json::<serde_json::Value>().await.unwrap(),
                json!({"generation": 1})
            );
            assert_eq!(
                *udf_libraries.lock().unwrap(),
                [Some(PathBuf::from("/no/such/libudf.so"))]
            );

            wait_for_status(&server, RuntimeStatus::Running).await;
            let second = test_batches(100, 3);
            send_input(&server, &second).await;
            assert_eq!(
                adhoc_query_count(&server, "SELECT COUNT(*) AS c FROM test_output1").await,
                batch_num_records(&second) as i64
            );
        })
    }

    /// `/status` reports the `memory_max` the pipeline uses, and a
    /// `PATCH /dynamic_config` changes it.
    #[engine_test]
    pub fn status_reports_dynamic_config(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let server = start_test_server(
                engine,
                &json!({
                    "name": "test",
                    "resources": {"memory_max": "1000MB"},
                    "inputs": {},
                    "outputs": {},
                }),
                Uuid::new_v4(),
            )
            .await;
            start_pipeline(&server).await;
            let memory_max = || async {
                let status = server
                    .get("/status")
                    .send()
                    .await
                    .unwrap()
                    .json::<ExtendedRuntimeStatus>()
                    .await
                    .unwrap();
                serde_json::from_value::<RuntimeStatusDetails>(status.runtime_status_details)
                    .unwrap()
                    .memory_max
            };
            assert_eq!(memory_max().await, Some(ConfigSize::from_mb(1_000)));

            let response = server
                .patch("/dynamic_config")
                .send_json(&json!({"resources": {"memory_max": "600MB"}}))
                .await
                .unwrap();
            assert!(response.status().is_success());
            assert_eq!(memory_max().await, Some(ConfigSize::from_mb(600)));
        });
    }

    /// `/status` lists the connectors that have a fatal error and the
    /// connectors that are unhealthy.
    #[engine_test]
    pub fn status_reports_failed_and_unhealthy_connectors(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let tempdir = TempDir::new().unwrap();
            let input_path = tempdir.path().join("input.csv");
            std::fs::write(&input_path, "").unwrap();
            let output = |name: &str| {
                json!({
                    "stream": "test_output1",
                    "transport": {
                        "name": "file_output",
                        "config": {"path": tempdir.path().join(name)},
                    },
                    "format": {"name": "csv", "config": {}},
                })
            };
            let (server, state) = start_test_server_with_state(
                engine,
                &json!({
                    "name": "test",
                    "inputs": {
                        "in": {
                            "stream": "test_input1",
                            "transport": {
                                "name": "file_input",
                                "config": {"path": input_path},
                            },
                            "format": {"name": "csv", "config": {}},
                        },
                    },
                    "outputs": {"out_a": output("a.csv"), "out_b": output("b.csv")},
                }),
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
                None,
            )
            .await;
            start_pipeline(&server).await;

            let stats = status_connector_stats(&server).await;
            assert!(stats.failed.is_empty(), "{stats:?}");
            assert!(stats.unhealthy.is_empty(), "{stats:?}");

            let controller = state.controller().unwrap();
            let status = controller.status();
            for input in status.input_status().values() {
                *input.health.lock().unwrap() = Some(
                    feldera_types::adapter_stats::ConnectorHealth::unhealthy("retrying"),
                );
            }
            for output in status.output_status().values() {
                if output.endpoint_name == "out_b" {
                    *output.fatal_error.lock().unwrap() = Some("stopped".to_string());
                }
            }

            let stats = status_connector_stats(&server).await;
            assert_eq!(stats.failed, ["out_b"]);
            assert_eq!(stats.unhealthy, ["in"]);
        });
    }

    /// An output endpoint that hands its callbacks to the test, so that the
    /// test can report errors and health the way a real connector does.
    struct CallbackOutputEndpoint {
        callbacks:
            Arc<Mutex<Option<Arc<dyn feldera_adapterlib::transport::OutputEndpointCallbacks>>>>,
    }

    impl feldera_adapterlib::transport::OutputEndpoint for CallbackOutputEndpoint {
        fn connect(
            &mut self,
            callbacks: Arc<dyn feldera_adapterlib::transport::OutputEndpointCallbacks>,
        ) -> anyhow::Result<()> {
            *self.callbacks.lock().unwrap() = Some(callbacks);
            Ok(())
        }
        fn max_buffer_size_bytes(&self) -> usize {
            usize::MAX
        }
        fn push_buffer(&mut self, _buffer: &[u8]) -> anyhow::Result<()> {
            Ok(())
        }
        fn push_key(
            &mut self,
            _key: Option<&[u8]>,
            _val: Option<&[u8]>,
            _headers: &[(&str, Option<&[u8]>)],
        ) -> anyhow::Result<()> {
            Ok(())
        }
        fn is_fault_tolerant(&self) -> bool {
            false
        }
    }

    /// Returns `connector_stats` from `/status`.
    async fn status_connector_stats(
        server: &TestServer,
    ) -> feldera_types::runtime_status::ConnectorStats {
        let status = server
            .get("/status")
            .send()
            .await
            .unwrap()
            .json::<ExtendedRuntimeStatus>()
            .await
            .unwrap();
        serde_json::from_value::<RuntimeStatusDetails>(status.runtime_status_details)
            .unwrap()
            .connector_stats
            .unwrap()
    }

    /// A fatal error and an unhealthy status that connectors report through
    /// their callbacks appear in `/status`.
    #[engine_test]
    pub fn status_reports_connector_callbacks(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let (server, state) = start_test_server_with_state(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
                None,
            )
            .await;
            start_pipeline(&server).await;

            let controller = state.controller().unwrap();
            let config: feldera_types::config::OutputEndpointConfig =
                serde_json::from_value(json!({
                    "stream": "test_output1",
                    "transport": {"name": "file_output", "config": {"path": "unused"}},
                    "format": {"name": "csv", "config": {}},
                }))
                .unwrap();
            let mut callbacks = Vec::new();
            for name in ["test_output1.fails", "test_output1.retries"] {
                let endpoint_callbacks = Arc::new(Mutex::new(None));
                controller
                    .add_output_endpoint(
                        name,
                        &config,
                        Box::new(CallbackOutputEndpoint {
                            callbacks: endpoint_callbacks.clone(),
                        }),
                        None,
                    )
                    .unwrap();
                callbacks.push(endpoint_callbacks.lock().unwrap().clone().unwrap());
            }
            let stats = status_connector_stats(&server).await;
            assert!(stats.failed.is_empty(), "{stats:?}");
            assert!(stats.unhealthy.is_empty(), "{stats:?}");

            callbacks[0].error(true, anyhow::anyhow!("the sink is gone"), None);
            callbacks[1].update_connector_health(
                feldera_types::adapter_stats::ConnectorHealth::unhealthy("retrying"),
            );

            let stats = status_connector_stats(&server).await;
            assert_eq!(stats.failed, ["test_output1.fails"]);
            assert_eq!(stats.unhealthy, ["test_output1.retries"]);
        });
    }

    /// The endpoints of ad hoc HTTP clients do not appear in the lists of
    /// failed and unhealthy connectors, even after errors and a disconnect.
    #[engine_test]
    pub fn status_does_not_list_ad_hoc_http_connectors(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;
            start_pipeline(&server).await;

            // An `/egress` client that disconnects after the first chunk.
            let mut response = server
                .post("/egress/test_output1?format=csv")
                .send()
                .await
                .unwrap();
            assert!(response.status().is_success());
            send_input(&server, &test_batches(0, 1)).await;
            let _ = timeout(
                Duration::from_secs(10),
                futures::StreamExt::next(&mut response),
            )
            .await;
            drop(response);

            // An `/ingress` request with input that does not parse.
            let response = server
                .post("/ingress/test_input1?format=json&update_format=raw")
                .send_body("{not json")
                .await
                .unwrap();
            assert!(!response.status().is_success());

            let stats = status_connector_stats(&server).await;
            assert!(stats.num_errors > 0, "{stats:?}");
            assert!(stats.failed.is_empty(), "{stats:?}");
            assert!(stats.unhealthy.is_empty(), "{stats:?}");
        });
    }

    /// `/ingress` rejects JSON update formats that input does not support.
    /// It used to accept `redis` and `weighted` and panic in the parser while
    /// holding the endpoint's lock, after which no step could complete.
    /// `weighted` is no longer a format at all.
    #[engine_test]
    pub fn ingress_rejects_unsupported_update_formats(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;
            start_pipeline(&server).await;

            for update_format in ["redis", "weighted"] {
                let mut response = timeout(
                    Duration::from_secs(20),
                    server
                        .post(format!(
                            "/ingress/test_input1?format=json&update_format={update_format}"
                        ))
                        .send_body(r#"{"weight": 1, "data": {}}"#),
                )
                .await
                .unwrap_or_else(|_| {
                    panic!("/ingress with update_format={update_format} did not return")
                })
                .unwrap();
                assert_eq!(
                    response.status(),
                    StatusCode::BAD_REQUEST,
                    "{update_format}"
                );
                let body = response.body().await.unwrap();
                let body = String::from_utf8_lossy(&body);
                let expected = match update_format {
                    "redis" => "not supported for JSON input",
                    // The rejected value is not echoed: it can be a credential.
                    _ => "is not supported; expected one of `insert_delete`",
                };
                assert!(body.contains(expected), "{update_format}: {body}");
            }

            let token = timeout(
                Duration::from_secs(20),
                send_input_no_wait(&server, &test_batches(0, 10)),
            )
            .await
            .expect("a later /ingress did not return");
            wait_for_completion(&server, &token).await;
        })
    }

    /// A client that hangs up in the middle of an `/ingress` upload fails
    /// only its own request. The table's ingress endpoint is shared by every
    /// later request, so it keeps accepting data and `/stats` must not report
    /// it as failed.
    #[engine_test]
    pub fn ingress_aborted_upload_is_not_fatal(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            use tokio::io::AsyncWriteExt;

            ensure_default_crypto_provider();

            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;
            start_pipeline(&server).await;

            // Announce a larger body than is sent, then close the connection.
            let row = r#"{"id": 1, "b": true, "i": null, "s": "a"}"#;
            let request = format!(
                "POST /ingress/test_input1?format=json&update_format=raw HTTP/1.1\r\n\
         Host: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: 1000000\r\n\r\n{row}\n"
            );
            let mut connection = tokio::net::TcpStream::connect(server.addr()).await.unwrap();
            connection.write_all(request.as_bytes()).await.unwrap();
            drop(connection);

            // Wait until the server has read the broken body.
            let errors_seen = async_wait(
                || async {
                    get_stats(&server)
                        .await
                        .inputs
                        .iter()
                        .any(|input| input.metrics.num_transport_errors > 0)
                },
                20_000,
            )
            .await;
            assert!(errors_seen.is_ok(), "the aborted upload was never noticed");

            let mut response = server
                .post("/ingress/test_input1?format=json&update_format=raw")
                .send_body(r#"{"id": 2, "b": false, "i": 2, "s": "b"}"#)
                .await
                .unwrap();
            assert!(
                response.status().is_success(),
                "{:?}",
                response.body().await
            );

            for input in get_stats(&server).await.inputs {
                assert_eq!(
                    input.fatal_error, None,
                    "input endpoint '{}' is reported as failed",
                    input.endpoint_name
                );
            }
        })
    }

    /// `/ingress` accepts pushes to more tables than `MAX_API_CONNECTIONS`,
    /// and `/egress` works after them. Each (table, format) pair keeps its
    /// ingress endpoint until the pipeline stops, so the endpoints must not
    /// use API connection slots.
    #[engine_test]
    pub fn ingress_to_more_tables_than_api_connections(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            use crate::controller::MAX_API_CONNECTIONS;

            ensure_default_crypto_provider();

            let tables = MAX_API_CONNECTIONS as usize + 1;
            let server = start_test_server_with_options(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &vec![None; tables],
            )
            .await;
            start_pipeline(&server).await;

            for table in 1..=tables {
                let mut response = server
                    .post(format!(
                        "/ingress/test_input{table}?format=json&update_format=raw"
                    ))
                    .send_body(format!(
                        r#"{{"id": {table}, "b": true, "i": null, "s": "a"}}"#
                    ))
                    .await
                    .unwrap();
                assert!(
                    response.status().is_success(),
                    "push to table {table}: {} {:?}",
                    response.status(),
                    response.body().await
                );
            }

            let ingress_endpoints = get_stats(&server)
                .await
                .inputs
                .iter()
                .filter(|input| input.endpoint_name.contains(".api-ingress-"))
                .count();
            assert_eq!(ingress_endpoints, tables);

            let response = server.post("/egress/test_output1").send().await.unwrap();
            assert!(response.status().is_success(), "{}", response.status());
        })
    }

    /// A paused pipeline refuses an `/ingress` request with a 429 and applies
    /// none of it, so the client can send the request again (#8233). Before,
    /// the pipeline held the request for longer than the API server waits,
    /// and applied it after the client got a 503.
    #[engine_test]
    pub fn ingress_to_a_paused_pipeline_is_refused(engine: &dyn PipelineTestEngine) {
        /// How long the API server waits for the pipeline to answer `/ingress`.
        const API_SERVER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            // A new pipeline is paused.
            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;

            let ingress = "/ingress/test_input1?format=json&update_format=raw";
            let refused = |body: String| async {
                let mut response = server
                    .post(ingress)
                    .timeout(API_SERVER_TIMEOUT)
                    .send_body(body)
                    .await
                    .expect("the paused pipeline did not answer in time");
                assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
                assert!(response.headers().contains_key("retry-after"));
                let error: serde_json::Value = response.json().await.unwrap();
                assert_eq!(error["error_code"], "IngressPaused", "{error}");
            };
            // The second body does not fit the socket buffers, so the client is
            // still sending it when the pipeline answers.
            let row = r#"{"id": 1, "b": true, "i": null, "s": "a"}"#;
            let large = format!("{row}\n").repeat((8 << 20) / row.len());
            futures::join!(refused(row.to_string()), refused(large));

            start_pipeline(&server).await;
            let mut response = server
                .post(ingress)
                .timeout(REQUEST_TIMEOUT)
                .send_body(r#"{"id": 2, "b": false, "i": 2, "s": "b"}"#)
                .await
                .unwrap();
            assert!(
                response.status().is_success(),
                "{:?}",
                response.body().await
            );

            let records: u64 = get_stats(&server)
                .await
                .inputs
                .iter()
                .map(|input| input.metrics.total_records)
                .sum();
            assert_eq!(records, 1, "the pipeline applied a refused request");
        })
    }

    /// A fault-tolerant replay parses the journaled chunks with the
    /// `connector_metadata` of their requests, so the replayed records carry
    /// the same metadata columns as the original ones.
    #[engine_test(requires(Storage, Checkpoints, SuspendResume, FaultTolerance))]
    pub fn ft_replay_connector_metadata(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            std::fs::create_dir(&storage_dir).unwrap();
            let config_json = json!({
                "name": "test",
                "workers": 1,
                "storage_config": {
                    "path": storage_dir,
                },
                "storage": true,
                "fault_tolerance": "latest_checkpoint",
                "clock_resolution_usecs": null,
                "inputs": {},
                "outputs": {},
            });

            let (server, state) = start_test_server_for(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
                Some(test_program_ir("v0")),
                json_parser::metadata_relation(),
                json_parser::metadata_options().attribute_defaults,
            )
            .await;
            start_pipeline(&server).await;
            let (status, body) =
                post_with_connector_metadata(&server, CONNECTOR_METADATA, "{\"i\": 1}").await;
            assert!(status.is_success(), "{body}");
            let CompletionTokenResponse { token } = serde_json::from_str(&body).unwrap();
            wait_for_completion(&server, &token).await;
            assert_records_carry_connector_metadata(&server, &[1]).await;

            // Crash without a checkpoint, so that the restart replays the journal.
            crash_pipeline(engine, &state, &storage_dir).await;
            drop(server);

            let (server, _state) = start_test_server_for(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
                Some(test_program_ir("v0")),
                json_parser::metadata_relation(),
                json_parser::metadata_options().attribute_defaults,
            )
            .await;
            start_pipeline(&server).await;
            assert_records_carry_connector_metadata(&server, &[1]).await;

            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
        })
    }

    /// Avro over `/ingress`: the schema travels in the query string, and each
    /// request body is one datum (issue 7397).
    #[cfg(feature = "with-avro")]
    #[engine_test]
    pub fn http_ingress_avro(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            use apache_avro::{Schema as AvroSchema, to_avro_datum, types::Value as AvroValue};

            ensure_default_crypto_provider();

            let ids = [1, 2];
            let data = vec![for_ids(ids)];
            let schema = AvroSchema::parse_str(AVRO_SCHEMA).unwrap();
            let query = form_urlencoded::Serializer::new(String::new())
                .append_pair("format", "avro")
                .append_pair("update_format", "raw")
                .append_pair("skip_schema_id", "true")
                .append_pair("schema", AVRO_SCHEMA)
                .finish();

            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;
            start_pipeline(&server).await;

            // The rows of `for_ids`: `b` false, `i` NULL, and `s` empty.
            let datums: Vec<Vec<u8>> = ids
                .iter()
                .map(|id| {
                    let value = AvroValue::Record(vec![
                        ("id".to_string(), AvroValue::Long(*id as i64)),
                        ("b".to_string(), AvroValue::Boolean(false)),
                        (
                            "i".to_string(),
                            AvroValue::Union(0, Box::new(AvroValue::Null)),
                        ),
                        ("s".to_string(), AvroValue::String(String::new())),
                    ]);
                    to_avro_datum(&schema, value).unwrap()
                })
                .collect();
            for datum in &datums {
                let mut response = server
                    .post(format!("/ingress/test_input1?{query}"))
                    .send_body(datum.clone())
                    .await
                    .unwrap();
                let status = response.status();
                let body = response.body().await.unwrap();
                assert!(status.is_success(), "{}", String::from_utf8_lossy(&body));
                let CompletionTokenResponse { token } = serde_json::from_slice(&body).unwrap();
                wait_for_completion(&server, &token).await;
            }

            // A body that holds two datums is rejected instead of silently
            // dropping the second datum.
            let two_datums = [datums[0].as_slice(), datums[1].as_slice()].concat();
            let mut response = server
                .post(format!("/ingress/test_input1?{query}"))
                .send_body(two_datums)
                .await
                .unwrap();
            let status = response.status();
            let body = String::from_utf8_lossy(&response.body().await.unwrap()).into_owned();
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert!(body.contains("trailing bytes"), "{body}");

            let mut response = server
                .post("/egress/test_output1?format=csv&backpressure=true&send_snapshot=true")
                .send()
                .await
                .unwrap();
            assert!(response.status().is_success());
            let (_chunks, records) = timeout(
                Duration::from_secs(10),
                collect_output_chunks(&mut response, 2),
            )
            .await
            .unwrap();
            assert_eq!(records, batches_zset(&data));
        })
    }

    /// A multihost pipeline refuses `send_snapshot`, on a connector in its configuration and on
    /// HTTP egress, because no host might have the whole view.
    #[engine_test(requires(Multihost))]
    pub fn multihost_send_snapshot_is_refused(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let mut config = multihost_config();
            config["outputs"]["snap"] = json!({
                "stream": "test_output1",
                "send_snapshot": true,
                "transport": {"name": "null_output"},
                "format": {"name": "csv"},
            });
            let error = match MultihostTestPipeline::start_with_storage(
                engine,
                2,
                2,
                &config,
                &[("test_output1", 0)],
                &[],
                None,
            )
            .await
            {
                Ok(_) => panic!("the hosts started"),
                Err(error) => error,
            };
            assert!(
                error.contains("not supported in a multihost pipeline"),
                "{error}"
            );

            let pipeline = MultihostTestPipeline::start(
                engine,
                2,
                2,
                &multihost_config(),
                &[("test_output1", 0)],
            )
            .await;
            let mut response = pipeline.servers[0]
                .post("/egress/test_output1?format=csv&send_snapshot=true")
                .send()
                .await
                .unwrap();
            assert!(!response.status().is_success());
            let body = String::from_utf8_lossy(&response.body().await.unwrap()).into_owned();
            assert!(
                body.contains("not supported in a multihost pipeline"),
                "{body}"
            );
        });
    }

    /// A host refuses an activation for another incarnation of the host, as
    /// when the host restarted after the coordinator read its status, and it
    /// stays ready for an activation with its own incarnation UUID.
    #[engine_test(requires(Multihost))]
    pub fn multihost_activate_checks_incarnation(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let hosts = MultihostTestPipeline::serve(
                engine,
                2,
                2,
                &multihost_config(),
                &[("test_output1", 0)],
                &[],
            );
            let mut response = hosts.try_activate_host(1, None, Some(Uuid::now_v7())).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let error = response.json::<serde_json::Value>().await.unwrap();
            assert_eq!(error["error_code"], "IncarnationUuidMismatch", "{error}");
            assert!(
                hosts.states[1]
                    .coordination_activate
                    .lock()
                    .unwrap()
                    .is_none()
            );

            hosts.activate(None).await.unwrap();
        });
    }

    /// A coordinator that predates `CoordinationActivate::incarnation_uuid`
    /// sends none, and the host accepts its activation without a check.
    #[engine_test(requires(Multihost))]
    pub fn multihost_activate_without_incarnation(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let hosts = MultihostTestPipeline::serve(
                engine,
                2,
                2,
                &multihost_config(),
                &[("test_output1", 0)],
                &[],
            );
            let response = hosts.try_activate_host(1, None, None).await;
            assert!(response.status().is_success(), "{}", response.status());
            assert!(
                hosts.states[1]
                    .coordination_activate
                    .lock()
                    .unwrap()
                    .is_some()
            );
        });
    }

    /// A distributed null output on 3 hosts runs on every host, and each host
    /// writes its own share of the view: every host gets some rows, and the
    /// shares add up to the view.
    #[engine_test(requires(Multihost))]
    pub fn multihost_distributed_null_output(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let config = json!({
                "name": "test",
                "inputs": {},
                "outputs": {
                    "spread": {
                        "stream": "test_output1",
                        "distributed": true,
                        "transport": {"name": "null_output"},
                        "format": {"name": "csv"},
                    },
                },
            });
            let mut pipeline =
                MultihostTestPipeline::start(engine, 3, 2, &config, &[("test_output1", 0)]).await;
            let data = vec![for_ids(0..300)];
            TestHttpSender::send_stream(pipeline.servers[0].post("/ingress/test_input1"), &data)
                .await;
            for _ in 0..4 {
                pipeline.step().await;
            }

            let shares = output_shares(&pipeline, "spread", 300).await;
            assert!(shares.iter().all(|&share| share > 0), "{shares:?}");
            assert_eq!(shares.iter().sum::<u64>(), 300, "{shares:?}");
        });
    }

    /// The configuration of a pipeline with distributed Kafka output `spread`, which writes
    /// index `idx1` of `test_output1` to `topic` as Debezium JSON.
    #[cfg(feature = "with-kafka")]
    fn distributed_kafka_config(topic: &str) -> serde_json::Value {
        json!({
            "name": "test",
            "inputs": {},
            "outputs": {
                "spread": {
                    "stream": "test_output1",
                    "index": "idx1",
                    "distributed": true,
                    "transport": {"name": "kafka_output", "config": {
                        "topic": topic,
                        "bootstrap.servers": feldera_types::transport::kafka::default_redpanda_server(),
                    }},
                    "format": {"name": "json", "config": {"update_format": "debezium"}},
                },
            },
        })
    }

    /// The circuit of the distributed Kafka output tests: a view `test_output1` of the rows of
    /// [relation], with index `idx1` on its key.
    #[cfg(feature = "with-kafka")]
    fn indexed_circuit() -> TestCircuit {
        TestCircuit::IndexedView {
            key: crate::test::suites::controller::key_relation(),
            relation: relation(),
            index: "idx1".into(),
        }
    }

    /// A message read back from a Kafka topic.
    #[cfg(feature = "with-kafka")]
    struct TopicMessage {
        partition: i32,
        key: serde_json::Value,
        /// The Debezium operation (`c`, `u`, or `d`), or `None` for a tombstone.
        op: Option<String>,
    }

    /// Waits until `topic`, with `n_partitions` partitions, has `total` messages, checks that it
    /// has no more, and returns them, in order within each partition.  Call this after the
    /// connector has sent all of its output, so that a message too many is already there.
    #[cfg(feature = "with-kafka")]
    async fn read_topic(
        kafka: &crate::test::kafka::KafkaResources,
        topic: &str,
        n_partitions: usize,
        total: i64,
    ) -> Vec<TopicMessage> {
        let count = || {
            kafka
                .watermarks(topic, n_partitions)
                .into_iter()
                .map(|watermarks| {
                    let (low, high) = watermarks.unwrap();
                    high - low
                })
                .sum::<i64>()
        };
        timeout(Duration::from_secs(30), async {
            while count() < total {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the topic did not get all of the output");
        assert_eq!(count(), total);

        let topic = topic.to_string();
        let messages = tokio::task::spawn_blocking(move || topic_messages(&topic, n_partitions))
            .await
            .unwrap();
        assert_eq!(messages.len() as i64, total);
        messages
    }

    /// Returns the messages in `topic`, which has `n_partitions` partitions, in order within each
    /// partition.
    #[cfg(feature = "with-kafka")]
    fn topic_messages(topic: &str, n_partitions: usize) -> Vec<TopicMessage> {
        use rdkafka::{
            ClientConfig, Message, Offset, TopicPartitionList,
            consumer::{BaseConsumer, Consumer},
        };

        let consumer: BaseConsumer = ClientConfig::new()
            .set(
                "bootstrap.servers",
                feldera_types::transport::kafka::default_redpanda_server(),
            )
            .set("group.id", format!("{topic}_messages"))
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut assignment = TopicPartitionList::new();
        let mut remaining = 0;
        for partition in 0..n_partitions as i32 {
            let (low, high) = consumer
                .fetch_watermarks(topic, partition, Duration::from_secs(10))
                .unwrap();
            remaining += high - low;
            assignment
                .add_partition_offset(topic, partition, Offset::Offset(low))
                .unwrap();
        }
        consumer.assign(&assignment).unwrap();
        let mut messages = Vec::new();
        while remaining > 0 {
            let message = consumer
                .poll(Duration::from_secs(10))
                .expect("the topic has fewer messages than its watermarks say")
                .unwrap();
            let key = serde_json::from_slice(message.key().unwrap()).unwrap();
            let op = message.payload().map(|payload| {
                let value: serde_json::Value = serde_json::from_slice(payload).unwrap();
                value["payload"]["op"].as_str().unwrap().to_string()
            });
            messages.push(TopicMessage {
                partition: message.partition(),
                key,
                op,
            });
            remaining -= 1;
        }
        messages
    }

    /// Returns the Debezium operations on each key in `messages`, in order, by the key's `id`,
    /// with `t` for a tombstone, and checks that all of the messages for a key are in one
    /// partition.
    #[cfg(feature = "with-kafka")]
    fn ops_by_id(messages: &[TopicMessage]) -> BTreeMap<i64, String> {
        let mut partitions = BTreeMap::new();
        let mut ops = BTreeMap::<i64, String>::new();
        for message in messages {
            let id = message.key["payload"]["id"].as_i64().unwrap();
            assert_eq!(
                *partitions.entry(id).or_insert(message.partition),
                message.partition,
                "the messages for id {id} are in more than one partition"
            );
            ops.entry(id)
                .or_default()
                .push_str(message.op.as_deref().unwrap_or("t"));
        }
        ops
    }

    /// A distributed Kafka output of an index on 3 hosts runs on every host, and each host
    /// writes its own share of the index: every host writes some messages, the topic gets each
    /// of them once, and the updates and deletes of each key arrive in order.
    #[cfg(feature = "with-kafka")]
    #[engine_test(requires(Multihost), services(Kafka))]
    pub fn multihost_distributed_kafka_output(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let topic = &crate::test::kafka::unique_topic("multihost_distributed_kafka_output");
            let kafka = crate::test::kafka::KafkaResources::create_topics(&[(topic, 3)]);
            let config = distributed_kafka_config(topic);
            let mut pipeline = MultihostTestPipeline::serve_circuit(
                engine,
                3,
                2,
                &config,
                &[("test_output1", 0)],
                &[],
                Some(indexed_circuit()),
            )
            .activate(None)
            .await
            .unwrap();
            let data = vec![for_ids(0..300)];
            TestHttpSender::send_stream(pipeline.servers[0].post("/ingress/test_input1"), &data)
                .await;
            for _ in 0..4 {
                pipeline.step().await;
            }

            let shares = output_shares(&pipeline, "spread", 300).await;
            assert!(shares.iter().all(|&share| share > 0), "{shares:?}");
            assert_eq!(shares.iter().sum::<u64>(), 300, "{shares:?}");

            // Update ids 0..100 and delete ids 100..150, which are already in the topic.  Each
            // host writes the updates to the keys on its own workers, so each key's messages must
            // still arrive in order.
            let old = |id: usize| json!({"id": id, "b": false, "i": null, "s": ""});
            let new = |id: usize| json!({"id": id, "b": true, "i": 1, "s": "u"});
            let body = (0..100)
                .flat_map(|id| [json!({"delete": old(id)}), json!({"insert": new(id)})])
                .chain((100..150).map(|id| json!({"delete": old(id)})))
                .map(|update| update.to_string() + "\n")
                .collect::<String>();
            let response = pipeline.servers[0]
                .post("/ingress/test_input1?format=json&update_format=insert_delete")
                .send_body(body)
                .await
                .unwrap();
            assert!(response.status().is_success());
            for _ in 0..4 {
                pipeline.step().await;
            }

            // One record for each insert, update, and delete.  A record too many shows up here
            // as soon as a host sends it.
            let shares = output_shares(&pipeline, "spread", 450).await;
            assert_eq!(shares.iter().sum::<u64>(), 450, "{shares:?}");

            // Each delete is a `d` message followed by a tombstone.
            let messages = read_topic(&kafka, topic, 3, 500).await;
            let ops = ops_by_id(&messages);
            assert_eq!(ops.len(), 300);
            for (id, ops) in ops {
                let expected = match id {
                    0..100 => "cu",
                    100..150 => "cdt",
                    _ => "c",
                };
                assert_eq!(ops, expected, "id {id}");
            }
        });
    }

    /// A coordinator that predates distributed Kafka output connectors gives one to one host
    /// only.  That host runs it as a connector that is not distributed, and writes all of the
    /// output.
    #[cfg(feature = "with-kafka")]
    #[engine_test(requires(Multihost), services(Kafka))]
    pub fn multihost_distributed_kafka_output_old_coordinator(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let topic = &crate::test::kafka::unique_topic(
                "multihost_distributed_kafka_output_old_coordinator",
            );
            let kafka = crate::test::kafka::KafkaResources::create_topics(&[(topic, 3)]);
            let config = distributed_kafka_config(topic);
            let mut hosts = MultihostTestPipeline::serve_circuit(
                engine,
                3,
                2,
                &config,
                &[("test_output1", 1)],
                &[],
                Some(indexed_circuit()),
            );
            hosts.send_distributed_outputs = false;
            let mut pipeline = hosts.activate(None).await.unwrap();
            let data = vec![for_ids(0..300)];
            TestHttpSender::send_stream(pipeline.servers[0].post("/ingress/test_input1"), &data)
                .await;
            for _ in 0..4 {
                pipeline.step().await;
            }

            // `step()` does not wait for the output thread to send its records, so wait for
            // them.
            timeout(Duration::from_secs(30), async {
                loop {
                    let stats = get_stats(&pipeline.servers[1]).await;
                    let output = stats
                        .outputs
                        .iter()
                        .find(|output| output.endpoint_name == "spread")
                        .expect("host 1 runs the connector");
                    if output.metrics.transmitted_records >= 300 {
                        assert_eq!(output.metrics.transmitted_records, 300);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("host 1 did not send all of the output");
            for host in [0, 2] {
                let stats = get_stats(&pipeline.servers[host]).await;
                assert!(
                    stats
                        .outputs
                        .iter()
                        .all(|output| output.endpoint_name != "spread"),
                    "host {host} runs the connector"
                );
            }
            let messages = read_topic(&kafka, topic, 3, 300).await;
            let ops = ops_by_id(&messages);
            assert_eq!(ops.len(), 300);
            assert!(ops.values().all(|ops| ops == "c"), "{ops:?}");
        });
    }

    /// A host runs an output connector as a distributed connector only if the coordinator's list
    /// names it.  A distributed null output that the coordinator leaves out of the list runs on
    /// the one host that the coordinator gives it to, which writes all of the view.
    #[engine_test(requires(Multihost))]
    pub fn multihost_distributed_outputs_follow_the_coordinator(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let config = json!({
                "name": "test",
                "inputs": {},
                "outputs": {
                    "spread": {
                        "stream": "test_output1",
                        "distributed": true,
                        "transport": {"name": "null_output"},
                        "format": {"name": "csv"},
                    },
                },
            });
            let mut hosts =
                MultihostTestPipeline::serve(engine, 3, 2, &config, &[("test_output1", 1)], &[]);
            hosts.withheld_outputs.insert("spread".into());
            let mut pipeline = hosts.activate(None).await.unwrap();

            // Every host reports that it can distribute the connector, which is the coordinator's
            // input to its decision.
            for host in 0..3 {
                let status: feldera_types::coordination::CoordinationStatus =
                    pipeline.first_line(host, "/coordination/status").await;
                let distributable = status
                    .distributable_outputs
                    .map(|outputs| outputs.into_keys().collect::<Vec<_>>());
                assert_eq!(
                    distributable,
                    Some(vec!["spread".to_string()]),
                    "host {host}"
                );
            }
            let data = vec![for_ids(0..300)];
            TestHttpSender::send_stream(pipeline.servers[0].post("/ingress/test_input1"), &data)
                .await;
            for _ in 0..4 {
                pipeline.step().await;
            }

            timeout(Duration::from_secs(30), async {
                loop {
                    let stats = get_stats(&pipeline.servers[1]).await;
                    let output = stats
                        .outputs
                        .iter()
                        .find(|output| output.endpoint_name == "spread")
                        .expect("host 1 runs the connector");
                    if output.metrics.transmitted_records >= 300 {
                        assert_eq!(output.metrics.transmitted_records, 300);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("host 1 did not send all of the output");
            for host in [0, 2] {
                let stats = get_stats(&pipeline.servers[host]).await;
                assert!(
                    stats
                        .outputs
                        .iter()
                        .all(|output| output.endpoint_name != "spread"),
                    "host {host} runs the connector"
                );
            }
        });
    }

    /// Waits until the parts of output connector `endpoint` on all of the
    /// hosts have sent `total` records in all, and returns how many each sent.
    async fn output_shares(
        pipeline: &MultihostTestPipeline,
        endpoint: &str,
        total: u64,
    ) -> Vec<u64> {
        timeout(Duration::from_secs(30), async {
            loop {
                let mut shares = Vec::new();
                for server in &pipeline.servers {
                    let stats = get_stats(server).await;
                    let output = stats
                        .outputs
                        .iter()
                        .find(|output| output.endpoint_name == endpoint)
                        .expect("every host runs the distributed connector");
                    shares.push(output.metrics.transmitted_records);
                }
                if shares.iter().sum::<u64>() >= total {
                    return shares;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the connector did not send all of its output")
    }

    /// A distributed Delta Lake output on 3 hosts writes from every host but
    /// commits through its leader: the table is created once, each transaction
    /// is one commit, and the table holds every row of the view, once.  The
    /// leader is on host 1, so that it is not the host that ingests.
    #[cfg(feature = "with-deltalake")]
    #[engine_test(requires(Multihost))]
    pub fn multihost_distributed_delta_output(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let dir = tempfile::tempdir().unwrap();
            let table_uri = dir.path().join("table");
            let config = distributed_delta_config(&table_uri, json!({}), json!({}));
            let mut pipeline =
                MultihostTestPipeline::start(engine, 3, 2, &config, &[("test_output1", 1)]).await;
            let data = vec![for_ids(0..300)];
            TestHttpSender::send_stream(pipeline.servers[0].post("/ingress/test_input1"), &data)
                .await;
            for _ in 0..4 {
                pipeline.step().await;
            }
            let shares = output_shares(&pipeline, "spread", 300).await;
            assert!(shares.iter().all(|&share| share > 0), "{shares:?}");
            assert_eq!(shares.iter().sum::<u64>(), 300, "{shares:?}");

            // Version 0 creates the table, and version 1 commits the one transaction with output.
            let (version, ids) = read_delta_table(&table_uri).await;
            assert_eq!(version, Some(1));
            assert_eq!(ids, (0..300).collect::<Vec<i64>>());
        });
    }

    /// The configuration of a pipeline with distributed Delta Lake output
    /// `spread` on `test_output1`, writing to `table_uri`, with `connector`
    /// added to the connector's configuration and `transport` to its
    /// transport's.
    #[cfg(feature = "with-deltalake")]
    fn distributed_delta_config(
        table_uri: &std::path::Path,
        connector: serde_json::Value,
        transport: serde_json::Value,
    ) -> serde_json::Value {
        let mut transport_config = json!({
            "uri": table_uri.display().to_string(),
            "mode": "append",
        });
        transport_config
            .as_object_mut()
            .unwrap()
            .extend(transport.as_object().unwrap().clone());
        let mut spread = json!({
            "stream": "test_output1",
            "distributed": true,
            "transport": {"name": "delta_table_output", "config": transport_config},
        });
        spread
            .as_object_mut()
            .unwrap()
            .extend(connector.as_object().unwrap().clone());
        json!({"name": "test", "inputs": {}, "outputs": {"spread": spread}})
    }

    /// Returns the version of the Delta Lake table at `table_uri` and the
    /// sorted `id`s of its rows.
    #[cfg(feature = "with-deltalake")]
    async fn read_delta_table(table_uri: &std::path::Path) -> (Option<u64>, Vec<i64>) {
        use arrow::array::{Array, Int64Array};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let table = deltalake::open_table(url::Url::from_file_path(table_uri).unwrap())
            .await
            .unwrap();
        let mut ids = Vec::new();
        for file in table.get_file_uris().unwrap() {
            let file = std::fs::File::open(table_uri.join(&*file)).unwrap();
            for batch in ParquetRecordBatchReaderBuilder::try_new(file)
                .unwrap()
                .build()
                .unwrap()
            {
                let batch = batch.unwrap();
                let column = arrow::compute::cast(
                    batch.column_by_name("id").unwrap(),
                    &arrow::datatypes::DataType::Int64,
                )
                .unwrap();
                let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
                ids.extend((0..column.len()).map(|i| column.value(i)));
            }
        }
        ids.sort();
        (table.version(), ids)
    }

    /// When an input connector needs host 0's choice, the coordinator activates host 0 alone and
    /// waits for its choices before it activates the other hosts.  Host 0 must publish them
    /// before its output connectors initialize, because host 0's part of a distributed Delta
    /// Lake output to a new table waits for the leader, on host 1, to create the table.  This
    /// test has no input connector, but it activates the hosts in the same order.
    #[cfg(feature = "with-deltalake")]
    #[engine_test(requires(Multihost))]
    pub fn multihost_input_choices_before_outputs_initialize(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let dir = tempfile::tempdir().unwrap();
            let table_uri = dir.path().join("table");
            let config = distributed_delta_config(&table_uri, json!({}), json!({}));
            let mut hosts =
                MultihostTestPipeline::serve(engine, 2, 2, &config, &[("test_output1", 1)], &[]);
            hosts.activate_host(0, None).await;
            let choices = timeout(Duration::from_secs(10), async {
                loop {
                    let mut response = hosts.servers[0]
                        .get("/coordination/input/choices")
                        .send()
                        .await
                        .unwrap();
                    if response.status().is_success() {
                        return response
                            .json::<feldera_types::coordination::InputChoices>()
                            .await
                            .unwrap()
                            .choices;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("host 0 never published its input choices");
            assert!(choices.is_empty(), "{choices:?}");

            let mut pipeline = hosts.activate(None).await.unwrap();
            TestHttpSender::send_stream(
                pipeline.servers[0].post("/ingress/test_input1"),
                &[for_ids(0..300)],
            )
            .await;
            for _ in 0..3 {
                pipeline.step().await;
            }
            assert_eq!(
                output_shares(&pipeline, "spread", 300)
                    .await
                    .iter()
                    .sum::<u64>(),
                300
            );
            let ids = timeout(Duration::from_secs(30), async {
                loop {
                    let ids = read_delta_table_ids(&table_uri).await;
                    if ids.len() >= 300 {
                        return ids;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("the table never got the rows");
            assert_eq!(ids, (0..300).collect::<Vec<i64>>());
        });
    }

    /// Without the URL of each host, as from a coordinator that predates them, every part of a
    /// distributed Delta Lake output refuses to start, the leader too, instead of waiting forever
    /// for reports that the other parts cannot send.
    #[cfg(feature = "with-deltalake")]
    #[engine_test(requires(Multihost))]
    pub fn multihost_distributed_delta_needs_host_urls(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let dir = tempfile::tempdir().unwrap();
            let config = distributed_delta_config(&dir.path().join("table"), json!({}), json!({}));
            let mut hosts =
                MultihostTestPipeline::serve(engine, 2, 2, &config, &[("test_output1", 1)], &[]);
            hosts.send_host_urls = false;
            hosts.activate_host(0, None).await;
            hosts.activate_host(1, None).await;
            // Host 1 has the leader.
            let error = timeout(Duration::from_secs(30), async {
                loop {
                    if let PipelinePhase::InitializationError(error) = hosts.states[1].phase() {
                        return error.to_string();
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("the leader's host did not refuse to start");
            assert!(error.contains("URL of each host"), "{error}");
        });
    }

    /// The leader of a distributed Delta Lake output takes a part's report that is larger than
    /// actix's default 2 MiB limit for JSON, as the report of a step that writes thousands of files
    /// can be.  The report here is for a step that the leader already finished, so the leader
    /// answers it at once.
    #[cfg(feature = "with-deltalake")]
    #[engine_test(requires(Multihost))]
    pub fn multihost_distributed_delta_large_report(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let dir = tempfile::tempdir().unwrap();
            let config = distributed_delta_config(&dir.path().join("table"), json!({}), json!({}));
            let mut pipeline =
                MultihostTestPipeline::start(engine, 2, 2, &config, &[("test_output1", 1)]).await;
            for _ in 0..3 {
                pipeline.step().await;
            }
            let report = feldera_types::coordination::OutputPartReport {
                endpoint: "spread".into(),
                host: 0,
                step: 0,
                payload: json!("x".repeat(3 << 20)),
                error: None,
            };
            let response = pipeline.servers[1]
                .post("/coordination/output/commit")
                .send_json(&report)
                .await
                .unwrap();
            assert!(
                matches!(response.status(), StatusCode::OK | StatusCode::CONFLICT),
                "{}",
                response.status()
            );
        });
    }

    /// A distributed Delta Lake output on 3 hosts over many transactions,
    /// with empty steps between them: each commit after the one that creates
    /// the table holds the files of all 3 parts and the next transaction
    /// version of the leader, in order, and the table holds every row once.
    #[cfg(feature = "with-deltalake")]
    #[engine_test(requires(Multihost))]
    pub fn multihost_distributed_delta_many_transactions(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let dir = tempfile::tempdir().unwrap();
            let table_uri = dir.path().join("table");
            let config = distributed_delta_config(&table_uri, json!({}), json!({}));
            let mut pipeline =
                MultihostTestPipeline::start(engine, 3, 2, &config, &[("test_output1", 2)]).await;
            for batch in 0..5 {
                let data = vec![for_ids(batch * 60..(batch + 1) * 60)];
                TestHttpSender::send_stream(
                    pipeline.servers[0].post("/ingress/test_input1"),
                    &data,
                )
                .await;
                for _ in 0..3 {
                    pipeline.step().await;
                }
                output_shares(&pipeline, "spread", (batch as u64 + 1) * 60).await;
            }

            let (version, ids) = read_delta_table(&table_uri).await;
            assert_eq!(ids, (0..300).collect::<Vec<i64>>());
            let version = version.unwrap();
            assert!(version >= 5, "{version}");
            for v in 1..=version {
                let log =
                    std::fs::read_to_string(table_uri.join(format!("_delta_log/{v:020}.json")))
                        .unwrap();
                let actions: Vec<serde_json::Value> = log
                    .lines()
                    .map(|line| serde_json::from_str(line).unwrap())
                    .collect();
                let adds = actions.iter().filter(|a| a.get("add").is_some()).count();
                let txns: Vec<_> = actions
                    .iter()
                    .filter_map(|a| a.get("txn"))
                    .map(|txn| txn["version"].as_u64().unwrap())
                    .collect();
                assert_eq!(adds, 3, "commit {v} should hold one file from each part");
                assert_eq!(txns, [v - 1], "commit {v}");
            }
        });
    }

    /// `distributed: true` on an output transport that cannot be distributed has no effect: the
    /// connector runs on the host that the stream is assigned to, as before output connectors could
    /// be distributed, and writes every row once.
    #[cfg(feature = "with-deltalake")]
    #[engine_test(requires(Multihost))]
    pub fn multihost_unsupported_distributed_output_runs_on_one_host(
        engine: &dyn PipelineTestEngine,
    ) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let dir = tempfile::tempdir().unwrap();
            let table_uri = dir.path().join("table");
            let config =
                distributed_delta_config(&table_uri, json!({}), json!({"mode": "truncate"}));
            let mut pipeline =
                MultihostTestPipeline::start(engine, 3, 2, &config, &[("test_output1", 1)]).await;
            let data = vec![for_ids(0..300)];
            TestHttpSender::send_stream(pipeline.servers[0].post("/ingress/test_input1"), &data)
                .await;
            for _ in 0..4 {
                pipeline.step().await;
            }
            for host in [0, 2] {
                assert!(
                    pipeline.states[host]
                        .controller()
                        .unwrap()
                        .output_endpoint_status("spread")
                        .is_err(),
                    "host {host} runs the connector"
                );
            }
            tokio::time::timeout(Duration::from_secs(30), async {
                while read_delta_table_ids(&table_uri).await.len() < 300 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the connector did not write the view");
            assert_eq!(
                read_delta_table_ids(&table_uri).await,
                (0..300).collect::<Vec<i64>>()
            );
        });
    }

    /// The sorted `id`s of the rows of the Delta Lake table at `table_uri`, or none if there is no
    /// table yet.
    #[cfg(feature = "with-deltalake")]
    async fn read_delta_table_ids(table_uri: &std::path::Path) -> Vec<i64> {
        if !table_uri.join("_delta_log").exists() {
            return Vec::new();
        }
        read_delta_table(table_uri).await.1
    }

    /// When the leader's part of a distributed Delta Lake output stops, the other parts' later
    /// reports fail at once, as transport errors of those parts, instead of retrying forever for a
    /// leader that does not come back.
    #[cfg(feature = "with-deltalake")]
    #[engine_test(requires(Multihost))]
    pub fn multihost_distributed_delta_leader_stops(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let dir = tempfile::tempdir().unwrap();
            let table_uri = dir.path().join("table");
            let config = distributed_delta_config(&table_uri, json!({}), json!({}));
            let mut pipeline =
                MultihostTestPipeline::start(engine, 3, 2, &config, &[("test_output1", 1)]).await;

            let leader = pipeline.states[1].controller().unwrap();
            let leader_part = leader
                .status()
                .output_status()
                .iter()
                .find(|(_, status)| status.endpoint_name == "spread")
                .map(|(id, _)| *id)
                .unwrap();
            leader.disconnect_output(&leader_part);

            let data = vec![for_ids(0..300)];
            TestHttpSender::send_stream(pipeline.servers[0].post("/ingress/test_input1"), &data)
                .await;
            let transport_errors = |pipeline: &MultihostTestPipeline, host: usize| {
                pipeline.states[host]
                    .controller()
                    .unwrap()
                    .output_endpoint_status("spread")
                    .unwrap()
                    .metrics
                    .num_transport_errors
            };
            tokio::time::timeout(Duration::from_secs(30), async {
                while transport_errors(&pipeline, 0) == 0 || transport_errors(&pipeline, 2) == 0 {
                    pipeline.step().await;
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the other parts should report their failed commits");
        });
    }

    /// A leader whose pipeline stopped answers a failed report with 503, which the part
    /// retries until its own pipeline stops, instead of 409, after which the part would count
    /// a step that the leader did not commit (issue #8218).
    #[cfg(feature = "with-deltalake")]
    #[engine_test(requires(Multihost))]
    pub fn multihost_distributed_delta_stopped_leader_answers_503(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let dir = tempfile::tempdir().unwrap();
            let config = distributed_delta_config(&dir.path().join("table"), json!({}), json!({}));
            let pipeline =
                MultihostTestPipeline::start(engine, 2, 2, &config, &[("test_output1", 1)]).await;

            // A closed leader fails at once the report of a step that it did not finish.
            let leader = pipeline.states[1].controller().unwrap();
            let leader_part = leader
                .status()
                .output_status()
                .iter()
                .find(|(_, status)| status.endpoint_name == "spread")
                .map(|(id, _)| *id)
                .unwrap();
            leader.disconnect_output(&leader_part);

            let report = feldera_types::coordination::OutputPartReport {
                endpoint: "spread".into(),
                host: 0,
                step: 1_000_000,
                payload: json!([]),
                error: None,
            };
            let status = || async {
                pipeline.servers[1]
                    .post("/coordination/output/commit")
                    .send_json(&report)
                    .await
                    .unwrap()
                    .status()
            };
            assert_eq!(status().await, StatusCode::CONFLICT);
            leader.shutdown_token().cancel();
            assert_eq!(status().await, StatusCode::SERVICE_UNAVAILABLE);
        });
    }

    /// When the leader of a distributed Delta Lake output cannot commit, every
    /// part reports the error, and no part counts its rows as written.  The
    /// leader gives up the batch and retries nothing, so every part stays
    /// healthy, and a later step commits.
    #[cfg(all(feature = "with-deltalake", unix))]
    #[engine_test(requires(Multihost))]
    pub fn multihost_distributed_delta_commit_failure(engine: &dyn PipelineTestEngine) {
        use std::os::unix::fs::PermissionsExt;

        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let dir = tempfile::tempdir().unwrap();
            let table_uri = dir.path().join("table");
            let config = distributed_delta_config(&table_uri, json!({}), json!({"max_retries": 0}));
            let mut pipeline =
                MultihostTestPipeline::start(engine, 3, 2, &config, &[("test_output1", 1)]).await;

            // The table exists now.  Nobody can add to its log.
            let log = table_uri.join("_delta_log");
            let set_mode = |mode| {
                std::fs::set_permissions(&log, std::fs::Permissions::from_mode(mode)).unwrap()
            };
            set_mode(0o555);

            let data = vec![for_ids(0..300)];
            TestHttpSender::send_stream(pipeline.servers[0].post("/ingress/test_input1"), &data)
                .await;
            for _ in 0..4 {
                pipeline.step().await;
            }
            let errors = timeout(Duration::from_secs(30), async {
                loop {
                    let mut errors = Vec::new();
                    let mut transmitted = 0;
                    for server in &pipeline.servers {
                        let stats = get_stats(server).await;
                        let output = stats
                            .outputs
                            .iter()
                            .find(|output| output.endpoint_name == "spread")
                            .unwrap();
                        errors.push(output.metrics.num_transport_errors);
                        transmitted += output.metrics.transmitted_records;
                    }
                    assert_eq!(transmitted, 0);
                    if errors.iter().all(|&e| e > 0) {
                        return errors;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            set_mode(0o755);
            errors.expect("every part should report the failed commit");

            let healths = async |pipeline: &MultihostTestPipeline| {
                let mut healths = Vec::new();
                for server in &pipeline.servers {
                    let stats = get_stats(server).await;
                    let output = stats
                        .outputs
                        .into_iter()
                        .find(|output| output.endpoint_name == "spread")
                        .unwrap();
                    healths.push(output.health);
                }
                healths
            };
            // A given-up batch is an error only.
            let after_error = healths(&pipeline).await;
            assert!(
                after_error
                    .iter()
                    .all(|health| health.as_ref().is_some_and(|health| matches!(
                        health.status,
                        feldera_types::adapter_stats::ConnectorHealthStatus::Healthy
                    ))),
                "{after_error:?}"
            );

            // A later step commits, and every part stays healthy.
            TestHttpSender::send_stream(
                pipeline.servers[0].post("/ingress/test_input1"),
                &[for_ids(300..600)],
            )
            .await;
            timeout(Duration::from_secs(30), async {
                loop {
                    pipeline.step().await;
                    let healthy = healths(&pipeline).await.iter().all(|health| {
                        health.as_ref().is_some_and(|health| {
                            matches!(
                                health.status,
                                feldera_types::adapter_stats::ConnectorHealthStatus::Healthy
                            )
                        })
                    });
                    if healthy
                        && read_delta_table_ids(&table_uri).await
                            == (300..600).collect::<Vec<i64>>()
                    {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("a later step should commit, with every part healthy");
        });
    }

    /// Every host of a multihost pipeline records the `multihost_uuid` that the coordinator
    /// sends with the prepare request, and records none if the coordinator sends no body.
    #[engine_test(requires(Storage, Checkpoints, Multihost))]
    pub fn multihost_checkpoint_records_multihost_uuid(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let tempdir = TempDir::new().unwrap();
            let dirs: Vec<_> = (0..2)
                .map(|host| {
                    let dir = tempdir.path().join(format!("host{host}"));
                    std::fs::create_dir(&dir).unwrap();
                    dir
                })
                .collect();
            let mut pipeline = MultihostTestPipeline::start_with_storage(
                engine,
                2,
                2,
                &multihost_config(),
                &[("test_output1", 0)],
                &dirs,
                None,
            )
            .await
            .unwrap();
            pipeline.step().await;

            let multihost_uuid = Uuid::now_v7();
            let checkpoints = pipeline.checkpoint_metadata(Some(multihost_uuid)).await;
            for cpm in &checkpoints {
                assert_eq!(cpm.multihost_uuid, Some(multihost_uuid), "{checkpoints:?}");
            }
            assert_ne!(checkpoints[0].uuid, checkpoints[1].uuid);

            pipeline.step().await;
            let checkpoints = pipeline.checkpoint_metadata(None).await;
            for cpm in &checkpoints {
                assert_eq!(cpm.multihost_uuid, None, "{checkpoints:?}");
            }

            // A prepare request with a body that does not parse fails.
            let response = pipeline.servers[0]
                .post("/coordination/checkpoint/prepare")
                .send_json(&json!({ "multihost_uuid": "not a uuid" }))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);

            pipeline.stop(engine, &dirs).await;
        });
    }

    /// A 2-host pipeline restarts from its checkpoint with its state: after the restart, the
    /// hosts hold every row of the view from before it.
    #[engine_test(requires(Storage, Checkpoints, Multihost))]
    pub fn multihost_restart_from_checkpoint(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let tempdir = TempDir::new().unwrap();
            let dirs: Vec<_> = (0..2)
                .map(|host| {
                    let dir = tempdir.path().join(format!("host{host}"));
                    std::fs::create_dir(&dir).unwrap();
                    dir
                })
                .collect();
            let assignment = [("test_output1", 0)];
            let mut pipeline = MultihostTestPipeline::start_with_storage(
                engine,
                2,
                2,
                &multihost_config(),
                &assignment,
                &dirs,
                None,
            )
            .await
            .unwrap();
            let data = vec![for_ids(0..300)];
            TestHttpSender::send_stream(pipeline.servers[0].post("/ingress/test_input1"), &data)
                .await;
            for _ in 0..3 {
                pipeline.step().await;
            }
            let checkpoints = pipeline.checkpoint().await;
            pipeline.stop(engine, &dirs).await;
            // A new checkpoint records that the view's integral is spread, and the output
            // assignment.
            for (dir, checkpoint) in dirs.iter().zip(&checkpoints) {
                let state = dir.join(checkpoint.to_string()).join("state.json");
                let record: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(state).unwrap()).unwrap();
                assert_eq!(record["view_integrals"], "all_hosts");
                assert_eq!(record["output_assignment"], json!({"test_output1": 0}));
            }

            // Before the coordinator activates them, as it does, each host reports the
            // assignment that its checkpoint recorded.
            let hosts =
                MultihostTestPipeline::serve(engine, 2, 2, &multihost_config(), &assignment, &dirs);
            let recorded_assignment = Ok(Some(BTreeMap::from([("test_output1".to_string(), 0)])));
            for (host, &checkpoint) in checkpoints.iter().enumerate() {
                assert_eq!(
                    recorded_output_assignment(&hosts.servers[host], checkpoint).await,
                    recorded_assignment
                );
            }
            let mut pipeline = hosts.activate(Some(&checkpoints)).await.unwrap();
            pipeline.step().await;
            let rows = multihost_view_rows(&pipeline).await;
            assert_eq!(rows.iter().sum::<usize>(), data[0].len(), "{rows:?}");

            // A running host reports the same.  It reports none for a checkpoint whose state
            // file has no record, and an error for a checkpoint that it cannot find or whose
            // state file it cannot read.
            let recorded = |host: usize, checkpoint| {
                recorded_output_assignment(&pipeline.servers[host], checkpoint)
            };
            for (host, &checkpoint) in checkpoints.iter().enumerate() {
                assert_eq!(recorded(host, checkpoint).await, recorded_assignment);
                assert_eq!(
                    recorded(host, Uuid::new_v4()).await,
                    Err(StatusCode::BAD_REQUEST)
                );
            }
            let state = dirs[0].join(checkpoints[0].to_string()).join("state.json");
            let mut record: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&state).unwrap()).unwrap();
            record.as_object_mut().unwrap().remove("output_assignment");
            std::fs::write(&state, serde_json::to_vec(&record).unwrap()).unwrap();
            assert_eq!(recorded(0, checkpoints[0]).await, Ok(None));
            std::fs::write(&state, b"{").unwrap();
            assert_eq!(
                recorded(0, checkpoints[0]).await,
                Err(StatusCode::INTERNAL_SERVER_ERROR)
            );
            std::fs::remove_file(&state).unwrap();
            assert_eq!(
                recorded(0, checkpoints[0]).await,
                Err(StatusCode::INTERNAL_SERVER_ERROR)
            );
        });
    }

    /// The worker ranges of the integral state in checkpoint `checkpoints[i]` in `dirs[i]`, for
    /// each host `i`, as in `shard_accintegral-0-2`, and the layout of view integrals that each
    /// checkpoint records.
    #[cfg(feature = "with-deltalake")]
    fn checkpoint_view_integrals(
        dirs: &[std::path::PathBuf],
        checkpoints: &[Uuid],
    ) -> (
        std::collections::BTreeSet<String>,
        std::collections::BTreeSet<String>,
    ) {
        let mut ranges = std::collections::BTreeSet::new();
        let mut layouts = std::collections::BTreeSet::new();
        for (dir, checkpoint) in dirs.iter().zip(checkpoints) {
            let dir = dir.join(checkpoint.to_string());
            for entry in std::fs::read_dir(&dir).unwrap() {
                let name = entry.unwrap().file_name().into_string().unwrap();
                if let Some((_, rest)) = name.split_once("shard_accintegral-") {
                    let range: String = rest
                        .chars()
                        .take_while(|c| c.is_ascii_digit() || *c == '-')
                        .collect();
                    ranges.insert(range.trim_end_matches('-').to_string());
                }
            }
            let record: serde_json::Value =
                serde_json::from_slice(&std::fs::read(dir.join("state.json")).unwrap()).unwrap();
            layouts.insert(record["view_integrals"].as_str().unwrap_or("").to_string());
        }
        (ranges, layouts)
    }

    /// Removes the layout of view integrals from the record of checkpoint `checkpoints[i]` in
    /// `dirs[i]`, for each host `i`, as in a checkpoint from before the record had it.
    #[cfg(feature = "with-deltalake")]
    fn forget_view_integrals(dirs: &[std::path::PathBuf], checkpoints: &[Uuid]) {
        for (dir, checkpoint) in dirs.iter().zip(checkpoints) {
            let state = dir.join(checkpoint.to_string()).join("state.json");
            let mut record: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&state).unwrap()).unwrap();
            record.as_object_mut().unwrap().remove("view_integrals");
            std::fs::write(&state, serde_json::to_vec(&record).unwrap()).unwrap();
        }
    }

    /// A 2-host pipeline keeps the integral of its view where `dev_tweaks.view_integrals` says,
    /// and with `auto`, where its checkpoint has it:
    ///
    /// 1. With `one_host`, the integral is on host 0, the view's host.
    /// 2. From that checkpoint, without its record of the layout, as a checkpoint from before the
    ///    record had it, `auto` keeps the integral on host 0 without rebuilding it.
    /// 3. `all_hosts` moves it to all workers, which rebuilds it.
    /// 4. `one_host` moves it back.
    ///
    /// Each time, the hosts hold every row of the view, where the layout says, and the view's
    /// output connector gets no row a second time.
    #[cfg(feature = "with-deltalake")]
    #[engine_test(requires(Storage, Checkpoints, Multihost))]
    pub fn multihost_view_integrals_layout_follows_checkpoint_and_switch(
        engine: &dyn PipelineTestEngine,
    ) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let tempdir = TempDir::new().unwrap();
            let dirs: Vec<_> = (0..2)
                .map(|host| {
                    let dir = tempdir.path().join(format!("host{host}"));
                    std::fs::create_dir(&dir).unwrap();
                    dir
                })
                .collect();
            let table_uri = tempdir.path().join("table");
            // The same program information every time, as a compiled program has, so that the
            // restarts change nothing but the layout.
            let config = |view_integrals: Option<&str>| {
                let mut config = json!({
                    "name": "test",
                    "program_ir": test_program_ir("v0"),
                    "inputs": {},
                    "outputs": {
                        "sink": {
                            "stream": "test_output1",
                            "transport": {"name": "delta_table_output", "config": {
                                "uri": table_uri.display().to_string(),
                                "mode": "append",
                            }},
                        },
                    },
                });
                if let Some(view_integrals) = view_integrals {
                    config["dev_tweaks"] = json!({ "view_integrals": view_integrals });
                }
                config
            };
            let assignment = [("test_output1", 0)];
            let data = vec![for_ids(0..300)];
            let one_host = (
                std::collections::BTreeSet::from(["0-2".to_string()]),
                std::collections::BTreeSet::from(["one_host".to_string()]),
            );
            let all_hosts = (
                std::collections::BTreeSet::from(["0-4".to_string()]),
                std::collections::BTreeSet::from(["all_hosts".to_string()]),
            );

            let mut pipeline = MultihostTestPipeline::start_with_storage(
                engine,
                2,
                2,
                &config(Some("one_host")),
                &assignment,
                &dirs,
                None,
            )
            .await
            .unwrap();
            TestHttpSender::send_stream(pipeline.servers[0].post("/ingress/test_input1"), &data)
                .await;
            for _ in 0..3 {
                pipeline.step().await;
            }
            let mut checkpoints = pipeline.checkpoint().await;
            pipeline.stop(engine, &dirs).await;
            assert_eq!(checkpoint_view_integrals(&dirs, &checkpoints), one_host);
            assert_eq!(read_delta_table(&table_uri).await.1.len(), 300);
            forget_view_integrals(&dirs, &checkpoints);

            for (view_integrals, expected) in [
                (None, &one_host),
                (Some("all_hosts"), &all_hosts),
                (Some("one_host"), &one_host),
            ] {
                let mut pipeline = MultihostTestPipeline::start_with_storage(
                    engine,
                    2,
                    2,
                    &config(view_integrals),
                    &assignment,
                    &dirs,
                    Some(&checkpoints),
                )
                .await
                .unwrap();
                for _ in 0..5 {
                    pipeline.step().await;
                }
                // With one host, host 0, the view's host, holds every row.
                let rows = multihost_view_rows(&pipeline).await;
                assert_eq!(
                    rows.iter().sum::<usize>(),
                    300,
                    "{view_integrals:?}: {rows:?}"
                );
                if expected == &one_host {
                    assert_eq!(rows, [300, 0], "{view_integrals:?}");
                } else {
                    assert!(rows.iter().all(|&n| n > 0), "{view_integrals:?}: {rows:?}");
                }
                checkpoints = pipeline.checkpoint().await;
                pipeline.stop(engine, &dirs).await;
                assert_eq!(
                    &checkpoint_view_integrals(&dirs, &checkpoints),
                    expected,
                    "{view_integrals:?}"
                );
                let (_version, ids) = read_delta_table(&table_uri).await;
                assert_eq!(ids, (0..300).collect::<Vec<i64>>(), "{view_integrals:?}");
            }
        });
    }

    /// A Delta Lake output that wrote a view restarts from its checkpoint as a
    /// distributed connector.  The distributed output is new, so the restart
    /// bootstraps it and sends every row of the view to the table again.
    /// Later rows reach the table once.
    #[cfg(feature = "with-deltalake")]
    #[engine_test(requires(Storage, Checkpoints, Multihost))]
    pub fn multihost_output_becomes_distributed(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let tempdir = TempDir::new().unwrap();
            let dirs: Vec<_> = (0..2)
                .map(|host| {
                    let dir = tempdir.path().join(format!("host{host}"));
                    std::fs::create_dir(&dir).unwrap();
                    dir
                })
                .collect();
            let table_uri = tempdir.path().join("table");
            let config = |distributed: bool| {
                json!({
                    "name": "test",
                    "program_ir": test_program_ir("v0"),
                    "inputs": {},
                    "outputs": {
                        "sink": {
                            "stream": "test_output1",
                            "distributed": distributed,
                            "transport": {"name": "delta_table_output", "config": {
                                "uri": table_uri.display().to_string(),
                                "mode": "append",
                            }},
                        },
                    },
                })
            };
            let assignment = [("test_output1", 0)];
            let mut pipeline = MultihostTestPipeline::start_with_storage(
                engine,
                2,
                2,
                &config(false),
                &assignment,
                &dirs,
                None,
            )
            .await
            .unwrap();
            TestHttpSender::send_stream(
                pipeline.servers[0].post("/ingress/test_input1"),
                &[for_ids(0..300)],
            )
            .await;
            for _ in 0..3 {
                pipeline.step().await;
            }
            let checkpoints = pipeline.checkpoint().await;
            pipeline.stop(engine, &dirs).await;
            assert_eq!(read_delta_table(&table_uri).await.1.len(), 300);

            let mut pipeline = MultihostTestPipeline::start_with_storage(
                engine,
                2,
                2,
                &config(true),
                &assignment,
                &dirs,
                Some(&checkpoints),
            )
            .await
            .unwrap();
            for _ in 0..3 {
                pipeline.step().await;
            }
            TestHttpSender::send_stream(
                pipeline.servers[0].post("/ingress/test_input1"),
                &[for_ids(300..400)],
            )
            .await;
            for _ in 0..3 {
                pipeline.step().await;
            }
            let ids = timeout(Duration::from_secs(30), async {
                loop {
                    let (_version, ids) = read_delta_table(&table_uri).await;
                    if ids.len() >= 700 {
                        return ids;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("the table never got the new rows"));
            let expected: Vec<i64> = (0..300).flat_map(|id| [id, id]).chain(300..400).collect();
            assert_eq!(ids, expected);
        });
    }

    /// A changed view sends all of its rows again to a distributed Delta
    /// Lake output after the restart, exactly as to one that is not
    /// distributed: in both cases the table ends with every row twice.
    #[cfg(feature = "with-deltalake")]
    #[engine_test(requires(Storage, Checkpoints, Multihost))]
    pub fn multihost_changed_view_resends_to_distributed_output(engine: &dyn PipelineTestEngine) {
        let mut tables = Vec::new();
        for distributed in [false, true] {
            tables.push(actix_web::rt::System::new().block_on(async {
                ensure_default_crypto_provider();
                let tempdir = TempDir::new().unwrap();
                let dirs: Vec<_> = (0..2)
                    .map(|host| {
                        let dir = tempdir.path().join(format!("host{host}"));
                        std::fs::create_dir(&dir).unwrap();
                        dir
                    })
                    .collect();
                let table_uri = tempdir.path().join("table");
                let config = |view: &str| {
                    json!({
                        "name": "test",
                        "program_ir": test_program_ir(view),
                        "inputs": {},
                        "outputs": {
                            "sink": {
                                "stream": "test_output1",
                                "distributed": distributed,
                                "transport": {"name": "delta_table_output", "config": {
                                    "uri": table_uri.display().to_string(),
                                    "mode": "append",
                                }},
                            },
                        },
                    })
                };
                let assignment = [("test_output1", 0)];
                let mut pipeline = MultihostTestPipeline::start_with_storage(
                    engine,
                    2,
                    2,
                    &config("v0"),
                    &assignment,
                    &dirs,
                    None,
                )
                .await
                .unwrap();
                TestHttpSender::send_stream(
                    pipeline.servers[0].post("/ingress/test_input1"),
                    &[for_ids(0..300)],
                )
                .await;
                for _ in 0..3 {
                    pipeline.step().await;
                }
                let checkpoints = pipeline.checkpoint().await;
                pipeline.stop(engine, &dirs).await;

                // A new persistent id for the view, as for a changed view.
                let mut pipeline = MultihostTestPipeline::start_with_storage(
                    engine,
                    2,
                    2,
                    &config("v1"),
                    &assignment,
                    &dirs,
                    Some(&checkpoints),
                )
                .await
                .unwrap();
                timeout(Duration::from_secs(30), async {
                    loop {
                        pipeline.step().await;
                        if read_delta_table(&table_uri).await.1.len() >= 600 {
                            break;
                        }
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("the view never reached the table again"));
                for _ in 0..3 {
                    pipeline.step().await;
                }
                read_delta_table(&table_uri).await.1
            }));
        }
        let twice: Vec<i64> = (0..300).flat_map(|id| [id, id]).collect();
        assert_eq!(tables[0], twice, "not distributed");
        assert_eq!(tables[1], twice, "distributed");
    }

    /// A restart that changes the layout of the views' state (`dev_tweaks.view_integrals`) refuses
    /// a concurrent bootstrap.  The views' state would be rebuilt in the background, and until
    /// cutover every view would read as empty.
    #[engine_test(requires(Storage, Checkpoints, Multihost))]
    pub fn multihost_layout_switch_refuses_concurrent_bootstrap(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let tempdir = TempDir::new().unwrap();
            let dirs: Vec<_> = (0..2)
                .map(|host| {
                    let dir = tempdir.path().join(format!("host{host}"));
                    std::fs::create_dir(&dir).unwrap();
                    dir
                })
                .collect();
            // The same program information both times, so that the restart changes nothing but
            // the layout.
            let config = |view_integrals: &str| {
                json!({
                    "name": "test",
                    "program_ir": test_program_ir("v0"),
                    "inputs": {},
                    "outputs": {},
                    "dev_tweaks": { "view_integrals": view_integrals },
                })
            };
            let assignment = [("test_output1", 0)];
            let mut pipeline = MultihostTestPipeline::start_with_storage(
                engine,
                2,
                2,
                &config("one_host"),
                &assignment,
                &dirs,
                None,
            )
            .await
            .unwrap();
            TestHttpSender::send_stream(
                pipeline.servers[0].post("/ingress/test_input1"),
                &[for_ids(0..300)],
            )
            .await;
            for _ in 0..3 {
                pipeline.step().await;
            }
            let checkpoints = pipeline.checkpoint().await;
            pipeline.stop(engine, &dirs).await;

            let hosts = MultihostTestPipeline::serve(
                engine,
                2,
                2,
                &config("all_hosts"),
                &assignment,
                &dirs,
            );
            for state in &hosts.states {
                state.set_bootstrap_config(
                    BootstrapConfig::from(BootstrapPolicy::Allow).with_concurrent_bootstrap(true),
                );
            }
            let error = match hosts.activate(Some(&checkpoints)).await {
                Ok(_) => panic!("the hosts started a concurrent bootstrap of a layout switch"),
                Err(error) => error,
            };
            assert!(error.contains("concurrent_bootstrap"), "{error}");
        });
    }

    /// The configuration of a multihost test pipeline with no connectors.
    fn multihost_config() -> serde_json::Value {
        json!({"name": "test", "inputs": {}, "outputs": {}})
    }

    /// Returns how many rows of `test_output1` each host holds in its latest snapshot, which is
    /// what an ad hoc query of the view reads from each host.
    async fn multihost_view_rows(pipeline: &MultihostTestPipeline) -> Vec<usize> {
        let table = feldera_types::program_schema::SqlIdentifier::from("test_output1");
        let mut rows = Vec::new();
        for state in &pipeline.states {
            let controller = state.controller().unwrap();
            let step = *controller
                .available_snapshot_steps()
                .await
                .last()
                .expect("the host has a snapshot");
            let snapshot = controller.consistent_snapshot(step).await.unwrap();
            rows.push(snapshot.get(&table).map_or(0, |readers| {
                readers.partitions.iter().map(|part| part.len()).sum()
            }));
        }
        rows
    }

    /// Verifies the `send_snapshot` HTTP egress mode:
    /// 1. Pushes initial data, connects with `send_snapshot=true`, and
    ///    verifies the snapshot chunks carry `snapshot: true`.
    /// 2. Pushes more data and verifies incremental delta chunks arrive
    ///    with `snapshot: false`.
    /// 3. Opens a second connection and verifies it receives a full
    ///    snapshot of all data (initial + follow).
    #[engine_test]
    pub fn http_egress_send_snapshot(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let initial_data = vec![for_ids([1, 2]), for_ids([3])];
            let follow_data = vec![for_ids([10, 11])];

            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;

            start_pipeline(&server).await;

            let CompletionTokenResponse { token } =
                TestHttpSender::send_stream_deserialize_resp::<CompletionTokenResponse>(
                    server.post("/ingress/test_input1"),
                    &initial_data,
                )
                .await;
            wait_for_completion(&server, &token).await;

            let mut response = server
                .post("/egress/test_output1?format=csv&backpressure=true&send_snapshot=true")
                .send()
                .await
                .unwrap();
            assert!(response.status().is_success());

            let (snapshot_chunks, snapshot_records) = match timeout(
                Duration::from_secs(10),
                collect_output_chunks(&mut response, initial_data.iter().map(Updates::len).sum()),
            )
            .await
            {
                Ok(result) => result,
                Err(error) => {
                    print_stats(&server).await;
                    panic!("timed out waiting for snapshot output: {error:?}");
                }
            };
            assert_eq!(snapshot_records, batches_zset(&initial_data));
            assert!(!snapshot_chunks.is_empty());
            assert!(snapshot_chunks.iter().all(|chunk| chunk.snapshot));

            let CompletionTokenResponse { token } =
                TestHttpSender::send_stream_deserialize_resp::<CompletionTokenResponse>(
                    server.post("/ingress/test_input1"),
                    &follow_data,
                )
                .await;
            wait_for_completion(&server, &token).await;

            let (delta_chunks, delta_records) = timeout(
                Duration::from_secs(10),
                collect_output_chunks(&mut response, follow_data.iter().map(Updates::len).sum()),
            )
            .await
            .expect("timed out waiting for follow output");
            assert_eq!(delta_records, batches_zset(&follow_data));
            assert!(!delta_chunks.is_empty());
            assert!(delta_chunks.iter().all(|chunk| !chunk.snapshot));

            // Open a second connection: it should receive a snapshot of all data
            // (initial + follow) since the view is materialized.
            let all_data_len: usize = initial_data.iter().map(Updates::len).sum::<usize>()
                + follow_data.iter().map(Updates::len).sum::<usize>();

            let mut response2 = server
                .post("/egress/test_output1?format=csv&backpressure=true&send_snapshot=true")
                .send()
                .await
                .unwrap();
            assert!(response2.status().is_success());

            let (snapshot2_chunks, snapshot2_records) = timeout(
                Duration::from_secs(10),
                collect_output_chunks(&mut response2, all_data_len),
            )
            .await
            .expect("timed out waiting for second connection snapshot");

            let mut all_expected = batches_zset(&initial_data);
            all_expected.add(&batches_zset(&follow_data)).unwrap();

            assert_eq!(snapshot2_records, all_expected);
            assert!(!snapshot2_chunks.is_empty());
            assert!(snapshot2_chunks.iter().all(|chunk| chunk.snapshot));
        })
    }

    /// A paused pipeline still processes forced HTTP input, and it stays
    /// `Paused`.
    #[engine_test]
    pub fn paused_pipeline_processes_forced_http_input(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;
            start_pipeline(&server).await;
            send_input(&server, &test_batches(0, 10)).await;
            pause_pipeline(&server).await;
            let CompletionTokenResponse { token } =
                TestHttpSender::send_stream_deserialize_resp::<CompletionTokenResponse>(
                    server.post("/ingress/test_input1?force=true"),
                    &test_batches(10, 10),
                )
                .await;
            wait_for_completion(&server, &token).await;
            assert_eq!(
                get_stats(&server)
                    .await
                    .global_metrics
                    .total_processed_records,
                20
            );
            wait_for_status(&server, RuntimeStatus::Paused).await;
        })
    }

    /// Connecting to `/egress?send_snapshot=true` while the pipeline is
    /// Paused must still deliver the cached materialized-view snapshot.
    ///
    /// Without the fix, the snapshot stalls indefinitely: registration calls
    /// `request_snapshot_delivery`, which short-circuits when the pipeline is
    /// not `Running`, so no step fires and `push_output` never runs the
    /// `is_snapshot_pending` path. The HTTP client receives only the 3-second
    /// keepalive empties and times out.
    #[engine_test]
    pub fn http_egress_send_snapshot_while_paused(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let initial_data = vec![for_ids([1, 2]), for_ids([3])];

            let server = start_test_server(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;

            // Start, push data, wait for it to land in the materialized view so
            // `trace_snapshots` is populated before we pause.
            start_pipeline(&server).await;

            let CompletionTokenResponse { token } =
                TestHttpSender::send_stream_deserialize_resp::<CompletionTokenResponse>(
                    server.post("/ingress/test_input1"),
                    &initial_data,
                )
                .await;
            wait_for_completion(&server, &token).await;

            // Pause; subsequent egress request must still see the snapshot.
            // `pause_pipeline` waits until the circuit thread actually stops
            // stepping, so this exercises the truly-paused path.
            pause_pipeline(&server).await;

            let mut response = server
                .post("/egress/test_output1?format=csv&backpressure=true&send_snapshot=true")
                .send()
                .await
                .unwrap();
            assert!(response.status().is_success());

            let (snapshot_chunks, snapshot_records) = match timeout(
                Duration::from_secs(10),
                collect_output_chunks(&mut response, initial_data.iter().map(Updates::len).sum()),
            )
            .await
            {
                Ok(result) => result,
                Err(error) => {
                    print_stats(&server).await;
                    panic!(
                        "timed out waiting for snapshot output while paused: {error:?} \
                 (expected the snapshot to be delivered without resuming)"
                    );
                }
            };
            assert_eq!(snapshot_records, batches_zset(&initial_data));
            assert!(
                !snapshot_chunks.is_empty(),
                "expected at least one chunk with payload"
            );
            assert!(
                snapshot_chunks.iter().all(|chunk| chunk.snapshot),
                "expected all data chunks to be marked snapshot=true while paused, got: {:?}",
                snapshot_chunks
                    .iter()
                    .map(|c| c.snapshot)
                    .collect::<Vec<_>>()
            );
        })
    }

    /// A `program_ir` of one input table, whose input operator has the persistent id `table`,
    /// and one view with the persistent id `view`.
    fn program_ir_with_table(table: &str, view: &str) -> ProgramIr {
        let mut program_ir = test_program_ir(view);
        for node in program_ir.mir.values_mut() {
            if node.table.is_some() {
                node.persistent_id = Some(table.to_string());
            }
        }
        program_ir
    }

    #[engine_test(requires(Storage, Checkpoints, SuspendResume, Bootstrap))]
    pub fn silent_bootstrap(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            let output_path = tempdir.path().join("output.csv");
            std::fs::create_dir(&storage_dir).unwrap();

            let config_json = json!({
                "name": "test",
                "workers": 4,
                "storage_config": {
                    "path": storage_dir,
                },
                "storage": true,
                "clock_resolution_usecs": null,
                "inputs": {},
                "outputs": {
                    "test_output1": {
                        "stream": "test_output1",
                        "transport": {
                            "name": "file_output",
                            "config": {
                                "path": output_path,
                            },
                        },
                        "format": {
                            "name": "csv",
                            "config": {},
                        },
                    },
                },
            });

            let first_batch = test_batches(0, 10);
            let second_batch = test_batches(10, 10);
            let third_batch = test_batches(20, 10);

            let server = start_test_server_with_options(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
            )
            .await;
            start_pipeline(&server).await;
            send_input(&server, &first_batch).await;
            wait_for_file_output(&output_path, &first_batch).await;

            let stats = get_stats(&server).await;
            println!("stats before suspend: {stats:#?}");

            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
            drop(server);

            let server = start_test_server_with_options(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow).with_silent_bootstrap(true),
                &[Some("v1")],
            )
            .await;
            assert_no_file_output(
                &server,
                &output_path,
                batch_num_records(&first_batch),
                batch_num_records(&first_batch),
            )
            .await;
            start_pipeline(&server).await;
            send_input(&server, &second_batch).await;
            wait_for_file_output(&output_path, &second_batch).await;
            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
            drop(server);

            let server = start_test_server_with_options(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow).with_silent_bootstrap(true),
                &[Some("v2")],
            )
            .await;
            let cumulative_records =
                batch_num_records(&first_batch) + batch_num_records(&second_batch);
            assert_no_file_output(
                &server,
                &output_path,
                cumulative_records,
                cumulative_records,
            )
            .await;
            start_pipeline(&server).await;
            send_input(&server, &third_batch).await;
            wait_for_file_output(&output_path, &third_batch).await;
            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
        })
    }

    /// `GET /checkpoints` lists the published checkpoints.  A single-host pipeline keeps
    /// only its newest checkpoint, so after two checkpoints it lists only the second.
    #[engine_test(requires(Storage, Checkpoints))]
    pub fn checkpoints_lists_the_newest_checkpoint(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            std::fs::create_dir(&storage_dir).unwrap();
            let config_json = json!({
                "name": "test",
                "workers": 4,
                "storage_config": {
                    "path": storage_dir,
                },
                "storage": true,
                "clock_resolution_usecs": null,
                "inputs": {},
                "outputs": {},
            });
            let (server, state) = start_test_server_with_state(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
                None,
            )
            .await;
            start_pipeline(&server).await;

            let first = take_checkpoint(&server, &state).await;
            let second = take_checkpoint(&server, &state).await;
            assert_ne!(first, second);

            let listed: Vec<Uuid> = server
                .get("/checkpoints")
                .send()
                .await
                .unwrap()
                .json::<Vec<feldera_types::checkpoint::CheckpointMetadata>>()
                .await
                .unwrap()
                .into_iter()
                .map(|checkpoint| checkpoint.uuid)
                .collect();
            assert_eq!(listed, [second]);
        });
    }

    /// Concurrent bootstrap: on restart with a changed view and
    /// `concurrent_bootstrap=true`, the new view backfills from the materialized
    /// input in the background. Unlike a silent bootstrap, the new view's output
    /// IS emitted at cutover, and it reflects the full input state (the
    /// backfilled records plus any live records ingested during the backfill).
    ///
    #[engine_test(requires(Storage, Checkpoints, SuspendResume, Bootstrap))]
    pub fn concurrent_bootstrap(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            let output_path = tempdir.path().join("output.csv");
            std::fs::create_dir(&storage_dir).unwrap();

            let config_json = json!({
                "name": "test",
                "workers": 4,
                "storage_config": {
                    "path": storage_dir,
                },
                "storage": true,
                "clock_resolution_usecs": null,
                "inputs": {},
                "outputs": {
                    "test_output1": {
                        "stream": "test_output1",
                        "transport": {
                            "name": "file_output",
                            "config": {
                                "path": output_path,
                            },
                        },
                        "format": {
                            "name": "csv",
                            "config": {},
                        },
                    },
                },
            });

            let first_batch = test_batches(0, 10);
            let second_batch = test_batches(10, 10);

            // Initial deployment (view `v0`): ingest `first_batch`, then checkpoint.
            let server = start_test_server_with_options(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
            )
            .await;
            start_pipeline(&server).await;
            send_input(&server, &first_batch).await;
            wait_for_file_output(&output_path, &first_batch).await;
            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
            drop(server);

            // Restart with a changed view (`v1`) and concurrent bootstrap. The new
            // view backfills from the materialized input; its output is emitted at
            // cutover (not suppressed) and equals the full input state.
            let server = start_test_server_with_options(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow).with_concurrent_bootstrap(true),
                &[Some("v1")],
            )
            .await;
            start_pipeline(&server).await;
            send_input(&server, &second_batch).await;
            // The new view holds the full input state: the backfilled `first_batch`
            // (emitted as its first output, not suppressed) plus the live
            // `second_batch`.
            let all = [first_batch.clone(), second_batch.clone()].concat();
            wait_for_file_output(&output_path, &all).await;
            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
        })
    }

    /// `total_processed_input_records` must not reach the pipeline's record
    /// count while the concurrent-bootstrap cutover still owes the endpoint the
    /// re-emission of its view.
    ///
    /// The counter promises that the endpoint's output equals the circuit's
    /// output after that many input records, so a reader waiting on it concludes
    /// the sink is up to date. During a concurrent bootstrap the pre-existing
    /// view stays live, and the empty batches those steps push to the endpoint
    /// carry the pipeline's full record count, which advances the counter
    /// before the cutover re-emission reaches the transport.
    ///
    /// `send_snapshot` picks the path the endpoint takes to that same promise:
    /// the ordinary delta path, or `enqueue_latest_snapshot`, which hands the
    /// endpoint the pre-cutover snapshot of a view the bootstrap has yet to
    /// rebuild.
    async fn concurrent_bootstrap_output_progress_case(
        engine: &dyn PipelineTestEngine,
        send_snapshot: bool,
    ) {
        ensure_default_crypto_provider();

        let tempdir = TempDir::new().unwrap();
        let storage_dir = tempdir.path().join("storage");
        let output_path = tempdir.path().join("output.csv");
        std::fs::create_dir(&storage_dir).unwrap();

        // A one-record replay chunk stretches the background backfill over many
        // pumps, so the pre-cutover window spans several samples of the
        // endpoint's counters.
        let config_json = json!({
            "name": "test",
            "workers": 4,
            "storage_config": {
                "path": storage_dir,
            },
            "storage": true,
            "clock_resolution_usecs": null,
            "dev_tweaks": {
                "splitter_chunk_size_records": 1,
            },
            "inputs": {},
            "outputs": {
                "test_output1": {
                    "stream": "test_output1",
                    "send_snapshot": send_snapshot,
                    "transport": {
                        "name": "file_output",
                        "config": {
                            "path": output_path,
                        },
                    },
                    "format": {
                        "name": "csv",
                        "config": {},
                    },
                },
            },
        });

        let first_batch = test_batches(0, 2_000);
        let ingested = batch_num_records(&first_batch);

        let (server, _) = start_test_server_with_state(
            engine,
            &config_json,
            Uuid::new_v4(),
            BootstrapConfig::from(BootstrapPolicy::Allow),
            &[Some("v0")],
            Some(test_program_ir("v0")),
        )
        .await;
        start_pipeline(&server).await;
        send_input(&server, &first_batch).await;
        wait_for_file_output(&output_path, &first_batch).await;
        let (_, transmitted_before, _, _) = output_progress(&server).await;
        assert_eq!(transmitted_before, ingested);
        suspend_pipeline(engine, &server, Some(&storage_dir)).await;
        drop(server);

        // Restart with a changed view and concurrent bootstrap, feeding no new
        // input: every record the endpoint still owes is derived from the
        // `ingested` records the pipeline processed before the restart.
        let (server, _) = start_test_server_with_state(
            engine,
            &config_json,
            Uuid::new_v4(),
            BootstrapConfig::from(BootstrapPolicy::Allow).with_concurrent_bootstrap(true),
            &[Some("v1")],
            Some(test_program_ir("v1")),
        )
        .await;

        // Sample until the endpoint reports the pipeline's full progress. That
        // reading promises the re-emission has reached the transport, so the
        // transmitted count must already include it. Every sample before it
        // must report less than full progress: the endpoint transmits the
        // re-emission and takes its new progress reading in one move, leaving no
        // sample in between.
        let expected_transmitted = 2 * ingested;
        let mut trace = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let sample = output_progress(&server).await;
            trace.push(sample);
            let (processed, transmitted, _queued, _phase) = sample;
            if processed >= ingested {
                assert_eq!(
                    transmitted, expected_transmitted,
                    "the endpoint reported {processed} processed records with the cutover \
                 re-emission still owed; trace = {trace:?}"
                );
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the endpoint never caught up with the cutover re-emission; trace = {trace:?}"
            );
        }

        // The re-emission is also on disk: the modified connector re-truncates
        // the file, so it holds the new view's full contents.
        wait_for_file_output(&output_path, &first_batch).await;
    }

    #[engine_test(requires(Storage, Checkpoints, SuspendResume, Bootstrap))]
    pub fn concurrent_bootstrap_output_progress_waits_for_cutover(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            concurrent_bootstrap_output_progress_case(engine, false).await;
        })
    }

    /// The `send_snapshot` variant: `enqueue_latest_snapshot` must not report
    /// progress the endpoint has not earned either.
    #[engine_test(requires(Storage, Checkpoints, SuspendResume, Bootstrap))]
    pub fn concurrent_bootstrap_snapshot_progress_waits_for_cutover(
        engine: &dyn PipelineTestEngine,
    ) {
        actix_web::rt::System::new().block_on(async {
            concurrent_bootstrap_output_progress_case(engine, true).await;
        })
    }

    /// A snapshot before cutover keeps both counts at zero until the buffered re-emission reaches the sink.
    #[engine_test(requires(Storage, Checkpoints, FaultTolerance, Bootstrap))]
    pub fn buffered_output_keeps_counts_until_bootstrap_reemission(
        engine: &dyn PipelineTestEngine,
    ) {
        use crate::test::suites::controller::{
            OUTPUT_TIMEOUT_MS, checkpoint_buffered_output, output_endpoint_metrics,
        };
        use feldera_adapterlib::test::wait;

        let dir = TempDir::new().unwrap();
        let records = 64;
        let (controller, mut config) = checkpoint_buffered_output(engine, dir.path(), records);
        controller.stop().unwrap();

        config.program_ir = Some(Arc::new(test_program_ir("v1")));
        config.global.dev_tweaks.splitter_chunk_size_records = Some(1);
        let output = &mut config
            .outputs
            .get_mut("test_output1")
            .unwrap()
            .connector_config;
        output.send_snapshot = true;
        output.output_buffer_config.max_output_buffer_size_records = records + 1;
        let builder = ControllerBuilder::new(&config, &engine.open_storage()).unwrap();
        let state = ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::new(),
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::from(BootstrapPolicy::Allow).with_concurrent_bootstrap(true),
            Uuid::new_v4(),
            None,
            builder.storage(),
            None,
            None,
        );
        let factory = engine
            .circuit_factory(&identity(&[Some("v1")]), None)
            .unwrap();
        let controller = builder
            .open_latest_checkpoint()
            .unwrap()
            .init(
                Some(Arc::new(state)),
                factory,
                Box::new(|e, _| panic!("{e}")),
            )
            .unwrap();

        // The snapshot bypasses the buffer. The buffer then holds the full view from cutover.
        let metrics = || output_endpoint_metrics(&controller, "test_output1");
        wait(
            || metrics().buffered_records == records as u64,
            OUTPUT_TIMEOUT_MS,
        )
        .expect("the endpoint did not buffer the re-emission");
        let before = metrics();
        assert_eq!(before.transmitted_records, records as u64);
        assert_eq!(
            (
                before.total_processed_input_records,
                before.total_processed_steps
            ),
            (0, 0)
        );

        controller.pause_output_endpoint("test_output1").unwrap();
        wait(
            || metrics().total_processed_input_records == records as u64,
            OUTPUT_TIMEOUT_MS,
        )
        .expect("the endpoint did not report the re-emission");
        assert_eq!(metrics().transmitted_records, 2 * records as u64);
        controller.stop().unwrap();
    }

    /// Without a program loader, `POST /testing/load` does not exist.
    #[engine_test]
    pub fn program_load_route_needs_a_loader(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let server = start_test_server(
                engine,
                &json!({"name": "program_a", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
            )
            .await;
            let response = server
                .post("/testing/load")
                .send_json(&json!({"name": "b", "inputs": {}, "outputs": {}}))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
        })
    }

    /// Regression test: after a concurrent-bootstrap cutover, an ad-hoc query of
    /// the backfilled view must observe its full contents without any
    /// post-cutover input.
    ///
    /// During the background backfill the new view is excluded from the live
    /// schedule, so its queryable integral is never read into the ad-hoc
    /// snapshot. Cutover swaps the backfilled integral into the live circuit,
    /// but the snapshot is refreshed only by a circuit step (`update_snapshot`
    /// runs inside `step`). Without the post-cutover snapshot-refresh step the
    /// query keeps reading the empty pre-cutover snapshot and returns 0. This
    /// exercises the ad-hoc path specifically (no input is fed after cutover:
    /// feeding any would trigger a step and mask the bug).
    #[engine_test(requires(Storage, Checkpoints, SuspendResume, Bootstrap))]
    pub fn concurrent_bootstrap_adhoc_snapshot(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            let output_path = tempdir.path().join("output.csv");
            std::fs::create_dir(&storage_dir).unwrap();

            let config_json = json!({
                "name": "test",
                "workers": 4,
                "storage_config": {
                    "path": storage_dir,
                },
                "storage": true,
                "clock_resolution_usecs": null,
                "inputs": {},
                "outputs": {
                    "test_output1": {
                        "stream": "test_output1",
                        "transport": {
                            "name": "file_output",
                            "config": {
                                "path": output_path,
                            },
                        },
                        "format": {
                            "name": "csv",
                            "config": {},
                        },
                    },
                },
            });

            let first_batch = test_batches(0, 10);

            // Initial deployment (view `v0`): ingest 10 rows, then checkpoint.
            let server = start_test_server_with_options(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
            )
            .await;
            start_pipeline(&server).await;
            send_input(&server, &first_batch).await;
            wait_for_file_output(&output_path, &first_batch).await;
            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
            drop(server);

            // Restart with a changed view (`v1`) and concurrent bootstrap. The new
            // view backfills the 10 pre-existing rows. `start_pipeline` waits for
            // `Running`, which is reached only after cutover.
            let server = start_test_server_with_options(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow).with_concurrent_bootstrap(true),
                &[Some("v1")],
            )
            .await;
            // `start_pipeline` waits for `Running`, which a concurrent bootstrap
            // reaches only after cutover AND the post-cutover snapshot-refresh step
            // (the `Finalizing` phase). So once the pipeline is `Running` the ad-hoc
            // snapshot must already hold the 10 backfilled rows, queried once, with
            // no polling and no post-cutover input. This pins the invariant that the
            // pipeline is not reported `Running` until view snapshots are
            // initialized; reporting `Running` at cutover (before the refresh step)
            // would let this query observe the stale empty snapshot and return 0.
            start_pipeline(&server).await;
            let count = adhoc_query_count(&server, "SELECT COUNT(*) AS c FROM test_output1").await;
            assert_eq!(
                count, 10,
                "ad-hoc query observed a stale snapshot after the pipeline reported Running"
            );

            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
        })
    }

    /// A restart whose changed view needs the history of a table that is not materialized is
    /// refused: the table keeps no state for the bootstrap to replay the view from.
    #[engine_test(requires(Storage, Checkpoints, Bootstrap))]
    pub fn bootstrap_refuses_a_table_that_is_not_materialized(engine: &dyn PipelineTestEngine) {
        ensure_default_crypto_provider();

        let tempdir = TempDir::new().unwrap();
        let storage_dir = tempdir.path().join("storage");
        std::fs::create_dir(&storage_dir).unwrap();
        let config_file = json_config_file(&json!({
            "name": "test",
            "workers": 4,
            "storage_config": {
                "path": storage_dir,
            },
            "storage": true,
            "clock_resolution_usecs": null,
            "inputs": {},
            "outputs": {},
        }));
        // The IR names the table by the persistent id that the test circuit gives its input.
        let config_for = |view: &str| {
            let mut config = parse_config(config_file.path().display().to_string()).unwrap();
            config.program_ir = Some(Arc::new(program_ir_with_table("input", view)));
            config
        };
        let circuit = |view: &str| TestCircuit::Identity {
            relation: relation(),
            persistent_output_ids: vec![Some(view.to_string())],
            input_properties: Vec::new(),
            materialized: false,
            persistent_ids: true,
            table_version: 0,
            attribute_defaults: BTreeMap::new(),
        };

        let controller = engine
            .controller(
                &circuit("v0"),
                &config_for("v0"),
                Box::new(|e, _| panic!("error: {e}")),
            )
            .unwrap();
        controller.checkpoint().unwrap();
        controller.stop().unwrap();

        let builder = ControllerBuilder::new(&config_for("v1"), &engine.open_storage()).unwrap();
        let state = WebData::new(ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::default(),
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::from(BootstrapPolicy::Allow),
            Uuid::now_v7(),
            None,
            None,
            None,
            None,
        ));
        {
            let state = state.clone();
            let factory = engine.circuit_factory(&circuit("v1"), None).unwrap();
            thread::spawn(move || bootstrap(builder, factory, state))
        }
        .join()
        .unwrap();

        let PipelinePhase::InitializationError(error) = state.phase() else {
            panic!("the bootstrap was not refused");
        };
        assert!(
            matches!(*error, ControllerError::BootstrapNotAllowed { .. }),
            "{error}"
        );
        let status = get_status(&state, false).expect_err("the status does not report the refusal");
        assert_eq!(status.error.error_code.as_ref(), "InitializationError");
        assert_eq!(
            status.error.message,
            "Operation failed because the pipeline failed to initialize. Error details: The \
         pipeline has been modified since the last checkpoint; however it cannot be \
         bootstrapped due to the following reasons:\n- The following tables are not \
         materialized, but some of the views that depend on these tables require \
         bootstrapping: 'test_input1'. We recommend materializing all tables in the program to \
         avoid such errors in the future."
        );
    }

    /// An API transaction that is open when a concurrent bootstrap finishes its
    /// backfill must still commit, and the bootstrap must then finish, even
    /// if an input endpoint holds queued records when the client commits.
    ///
    /// Inputs pause for the cutover, and the cutover waits for the open
    /// transaction to commit, so the commit cannot wait for queued input that
    /// only a step that ingests input could deliver.
    #[engine_test(requires(Storage, Checkpoints, SuspendResume, Bootstrap))]
    pub fn concurrent_bootstrap_api_commit_with_queued_input(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            let output_path = tempdir.path().join("output.csv");
            std::fs::create_dir(&storage_dir).unwrap();

            // A one-record replay chunk stretches the backfill over many steps, so
            // the transaction opens before the backfill commits.  The backfill takes
            // about 20 times as long as opening the transaction.
            let config_json = json!({
                "name": "test",
                "workers": 4,
                "storage_config": {
                    "path": storage_dir,
                },
                "storage": true,
                "clock_resolution_usecs": null,
                "dev_tweaks": {
                    "splitter_chunk_size_records": 1,
                },
                "inputs": {},
                "outputs": {
                    "test_output1": {
                        "stream": "test_output1",
                        "transport": {
                            "name": "file_output",
                            "config": {
                                "path": output_path,
                            },
                        },
                        "format": {
                            "name": "csv",
                            "config": {},
                        },
                    },
                },
            });

            let first_batch = test_batches(0, 20_000);
            let (server, _) = start_test_server_with_state(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
                Some(test_program_ir("v0")),
            )
            .await;
            start_pipeline(&server).await;
            send_input(&server, &first_batch).await;
            wait_for_file_output(&output_path, &first_batch).await;
            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
            drop(server);

            let (server, _) = start_test_server_with_state(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow).with_concurrent_bootstrap(true),
                &[Some("v1")],
                Some(test_program_ir("v1")),
            )
            .await;
            start_transaction(&server).await;
            assert_eq!(
                get_stats(&server)
                    .await
                    .global_metrics
                    .concurrent_bootstrap_phase,
                ConcurrentBootstrapPhase::ConcurrentBootstrapping,
                "the backfill finished before the transaction opened"
            );

            // The cutover waits for the transaction.
            async_wait(
                || async {
                    get_stats(&server)
                        .await
                        .global_metrics
                        .concurrent_bootstrap_phase
                        == ConcurrentBootstrapPhase::Synchronizing
                },
                20_000,
            )
            .await
            .expect("the backfill never finished");
            assert_eq!(
                get_stats(&server).await.global_metrics.transaction_status,
                TransactionStatus::TransactionInProgress
            );

            // The endpoints are paused for the cutover, so input that arrives now
            // stays queued.  (`force` gets it past the pause.)
            let _: CompletionTokenResponse = TestHttpSender::send_stream_deserialize_resp(
                server.post("/ingress/test_input1?force=true"),
                &test_batches(100_000, 10),
            )
            .await;
            commit_transaction(&server).await;

            let finished = async_wait(
                || async {
                    let stats = get_stats(&server).await;
                    stats.global_metrics.transaction_status == TransactionStatus::NoTransaction
                        && stats.global_metrics.concurrent_bootstrap_phase
                            == ConcurrentBootstrapPhase::Inactive
                },
                20_000,
            )
            .await;
            if finished.is_err() {
                let stats = get_stats(&server).await;
                panic!(
                    "after 20 s, the transaction is {:?} and the bootstrap is {:?}, after {} steps",
                    stats.global_metrics.transaction_status,
                    stats.global_metrics.concurrent_bootstrap_phase,
                    stats.global_metrics.total_initiated_steps,
                );
            }

            // The input queued during the cutover goes into a later transaction.
            async_wait(
                || async {
                    adhoc_query_count(&server, "SELECT COUNT(*) AS c FROM test_output1").await
                        == 20_010
                },
                20_000,
            )
            .await
            .expect("the input queued during the cutover was lost");
        })
    }

    /// `/status` shows a resolved secret as its reference, not as its value.
    ///
    /// The Postgres input takes its URI from a Kubernetes secret, and the
    /// connection is refused, so the pipeline fails to initialize. The URI
    /// holds the password, and the error response must not.
    #[engine_test]
    pub fn status_error_shows_the_secret_reference_not_the_value(engine: &dyn PipelineTestEngine) {
        ensure_default_crypto_provider();

        let tempdir = TempDir::new().unwrap();
        let secret_dir = tempdir.path().join("kubernetes").join("pg");
        std::fs::create_dir_all(&secret_dir).unwrap();
        // A Unix socket directory that does not exist: the connection fails
        // at once, and no port is involved that another test could take.
        let no_socket_dir = tempdir.path().join("nosock").display().to_string();
        let password = "status-test-secret-2136";
        let uri = format!("postgres://feldera:{password}@/app?host={no_socket_dir}");
        std::fs::write(secret_dir.join("uri"), &uri).unwrap();

        let config_json = json!({
            "name": "test",
            "workers": 2,
            "clock_resolution_usecs": null,
            "secrets_dir": tempdir.path(),
            "inputs": {
                "pg_in": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "postgres_input",
                        "config": {
                            "uri": "${secret:kubernetes:pg/uri}",
                            "query": "SELECT * FROM t",
                        },
                    },
                },
            },
            "outputs": {},
        });
        let config_file = json_config_file(&config_json);
        let config = parse_config(config_file.path().display().to_string()).unwrap();
        let builder = ControllerBuilder::new(&config, &engine.open_storage()).unwrap();
        let state = WebData::new(ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::default(),
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::from(BootstrapPolicy::Allow),
            Uuid::now_v7(),
            None,
            None,
            None,
            None,
        ));
        {
            let state = state.clone();
            let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
            thread::spawn(move || bootstrap(builder, factory, state))
        }
        .join()
        .unwrap();

        let PipelinePhase::InitializationError(_) = state.phase() else {
            panic!("the refused connection did not fail the initialization");
        };
        let status = get_status(&state, false).expect_err("the status does not report the failure");
        let body = serde_json::to_string(&status.error).unwrap();
        assert!(body.contains("pg_in"), "{body}");
        assert!(
            body.contains("Unable to connect to postgres instance"),
            "not the connection failure: {body}"
        );
        assert!(!body.contains(password), "{body}");
    }

    /// Format type errors must omit short secrets at their source, because
    /// the runtime registry deliberately ignores values shorter than 8 bytes.
    #[engine_test]
    pub fn status_format_error_omits_short_secret(engine: &dyn PipelineTestEngine) {
        ensure_default_crypto_provider();

        let tempdir = TempDir::new().unwrap();
        let secret_dir = tempdir.path().join("kubernetes").join("pg");
        std::fs::create_dir_all(&secret_dir).unwrap();
        let password = "hunter2";
        std::fs::write(secret_dir.join("uri"), password).unwrap();
        let input_path = tempdir.path().join("input.json");
        std::fs::write(&input_path, b"").unwrap();

        let config_json = json!({
            "name": "test",
            "workers": 2,
            "clock_resolution_usecs": null,
            "secrets_dir": tempdir.path(),
            "inputs": {
                "pg_in": {
                    "stream": "test_input1",
                    "transport": {
                        "name": "file_input",
                        "config": {"path": input_path},
                    },
                    "format": {
                        "name": "json",
                        "config": {"update_format": "${secret:kubernetes:pg/uri}"},
                    },
                },
            },
            "outputs": {},
        });
        let config_file = json_config_file(&config_json);
        let config = parse_config(config_file.path().display().to_string()).unwrap();
        let builder = ControllerBuilder::new(&config, &engine.open_storage()).unwrap();
        let state = WebData::new(ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::default(),
            RuntimeDesiredStatus::Paused,
            BootstrapConfig::from(BootstrapPolicy::Allow),
            Uuid::now_v7(),
            None,
            None,
            None,
            None,
        ));
        {
            let state = state.clone();
            let factory = engine.circuit_factory(&identity(&[None]), None).unwrap();
            thread::spawn(move || bootstrap(builder, factory, state))
        }
        .join()
        .unwrap();

        let PipelinePhase::InitializationError(_) = state.phase() else {
            panic!("the invalid format did not fail the initialization");
        };
        let status = get_status(&state, false).expect_err("the status does not report the failure");
        let body = serde_json::to_string(&status.error).unwrap();
        assert!(body.contains("pg_in"), "{body}");
        assert!(
            body.contains("a configuration value is not supported"),
            "not the format failure: {body}"
        );
        assert!(!body.contains(password), "{body}");
    }

    /// Format credential registration happens while the format config is still
    /// JSON, so an invalid enum cannot bypass the visitor. The source error
    /// remains useful, and a later diagnostic also masks the inline credential.
    #[engine_test]
    pub fn format_credentials_registered_before_parse_failure(engine: &dyn PipelineTestEngine) {
        ensure_default_crypto_provider();
        let tempdir = TempDir::new().unwrap();
        let input = tempdir.path().join("input.avro");
        std::fs::write(&input, []).unwrap();
        let password = "avro-inline-registration-2136";
        let config_json = json!({
            "name":"test", "workers":2, "clock_resolution_usecs":null,
            "inputs":{"avro_in":{"stream":"test_input1",
                "transport":{"name":"file_input","config":{"path":input}},
                "format":{"name":"avro","config":{"registry_password":password,"update_format":"invalid-format"}}
            }}, "outputs":{}
        });
        let file = json_config_file(&config_json);
        let config = parse_config(file.path().display().to_string()).unwrap();
        let error = engine
            .controller(&identity(&[None]), &config, Box::new(|_, _| {}))
            .err()
            .expect("invalid Avro config must fail");
        let response = super::error::ErrorResponse::from_error_nolog(&error);
        assert!(response.message.contains("avro_in"), "{}", response.message);
        assert!(
            response.message.contains("expected"),
            "{}",
            response.message
        );
        assert!(!serde_json::to_string(&response).unwrap().contains(password));
        let later_error = anyhow::anyhow!("registry rejected {password}");
        assert_eq!(
            super::error::ErrorResponse::from_anyerror(&later_error).message,
            "registry rejected [REDACTED]"
        );
        let parsed = config
            .inputs
            .get("avro_in")
            .unwrap()
            .connector_config
            .format
            .as_ref()
            .unwrap();
        assert_eq!(parsed.config["registry_password"], password);
    }

    /// Regression test for the fault-tolerant replay path, the analogue of
    /// [concurrent_bootstrap_adhoc_snapshot]: after a restart that replays
    /// the journal, an ad-hoc query must observe the replayed state.
    ///
    /// The ad-hoc snapshot is refreshed only by a circuit step (`update_snapshot`
    /// inside `step`) and is not part of the checkpoint. If the pipeline reports
    /// `Running` (clears `restoring`) as soon as the journal is exhausted, before
    /// a step has refreshed the snapshot with the replayed state, an ad-hoc query
    /// reads the stale (empty) pre-replay snapshot and returns 0.
    ///
    /// We crash the pipeline without a checkpoint so the restart must replay,
    /// then query once right after `Running`, with no polling and no post-restart
    /// input (feeding any would trigger a step and mask the bug).
    #[engine_test(requires(Storage, Checkpoints, SuspendResume, FaultTolerance))]
    pub fn ft_replay_adhoc_snapshot(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            let output_path = tempdir.path().join("output.csv");
            std::fs::create_dir(&storage_dir).unwrap();

            let config_json = json!({
                "name": "test",
                "workers": 1,
                "storage_config": {
                    "path": storage_dir,
                },
                "storage": true,
                "fault_tolerance": "latest_checkpoint",
                "clock_resolution_usecs": null,
                "inputs": {},
                "outputs": {
                    "test_output1": {
                        "stream": "test_output1",
                        "transport": {
                            "name": "file_output",
                            "config": {
                                "path": output_path,
                            },
                        },
                        "format": {
                            "name": "csv",
                            "config": {},
                        },
                    },
                },
            });

            let batch = test_batches(0, 10);

            // Start the fault-tolerant pipeline and ingest 10 rows. The input step is
            // journaled; `send_input` waits for it to complete.
            let (server, state) = start_test_server_with_state(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
                Some(test_program_ir("v0")),
            )
            .await;
            start_pipeline(&server).await;
            send_input(&server, &batch).await;
            wait_for_file_output(&output_path, &batch).await;

            // Crash without a checkpoint: the journaled input survives and must be
            // replayed on restart (the `checkpoint_before = false` case).
            crash_pipeline(engine, &state, &storage_dir).await;
            drop(server);

            // Restart: reopen the initial (step 0) checkpoint and REPLAY the journal.
            // `start_pipeline` waits for `Running`, reached only after `restoring`
            // clears. Once `Running`, the ad-hoc snapshot must already hold the 10
            // replayed rows, queried once, with no polling and no new input.
            let (server, _state) = start_test_server_with_state(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
                Some(test_program_ir("v0")),
            )
            .await;
            start_pipeline(&server).await;
            let count = adhoc_query_count(&server, "SELECT COUNT(*) AS c FROM test_output1").await;
            assert_eq!(
                count, 10,
                "ad-hoc query observed a stale snapshot after fault-tolerant replay"
            );

            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
        })
    }

    /// Reproduces feldera/cloud#1927: a checkpoint that spans a pipeline
    /// process restart must not be mistaken for one still in progress.
    /// `success: None` looks identical whether a process is still working
    /// on the checkpoint or has simply never heard of it; `/checkpoint`
    /// hands back an `incarnation_uuid` alongside the sequence number so
    /// `/checkpoint_status` can tell the two apart.
    #[engine_test(requires(Storage, Checkpoints, SuspendResume, FaultTolerance))]
    pub fn checkpoint_status_detects_restart(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            std::fs::create_dir(&storage_dir).unwrap();

            let config_json = json!({
                "name": "test",
                "workers": 1,
                "storage_config": {
                    "path": storage_dir,
                },
                "storage": true,
                "fault_tolerance": "latest_checkpoint",
                "clock_resolution_usecs": null,
                "inputs": {},
                "outputs": {},
            });

            let (server, state) = start_test_server_with_state(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
                Some(test_program_ir("v0")),
            )
            .await;
            start_pipeline(&server).await;

            let resp = server
                .post("/checkpoint")
                .send()
                .await
                .unwrap()
                .json::<CheckpointResponse>()
                .await
                .unwrap();
            let seq = resp.checkpoint_sequence_number;
            let stale_incarnation_uuid = resp
                .incarnation_uuid
                .expect("a current-version server always stamps a real incarnation on /checkpoint");

            // Wait for the checkpoint to actually complete before crashing, so
            // the crash below can't race the in-flight checkpoint write.
            let start = Instant::now();
            loop {
                let status = server
                    .get("/checkpoint_status")
                    .send()
                    .await
                    .unwrap()
                    .json::<CheckpointStatus>()
                    .await
                    .unwrap();
                if status.success == Some(seq) {
                    break;
                }
                assert!(start.elapsed() < Duration::from_secs(20));
                sleep(Duration::from_millis(50));
            }

            // Simulate the pipeline process dying and a new one starting in its
            // place, e.g. a pod eviction; the new process gets a fresh
            // incarnation UUID.
            crash_pipeline(engine, &state, &storage_dir).await;
            drop(server);

            let (server, _state) = start_test_server_with_state(
                engine,
                &config_json,
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[Some("v0")],
                Some(test_program_ir("v0")),
            )
            .await;
            start_pipeline(&server).await;

            // A status check carrying the OLD incarnation UUID must be
            // rejected outright, not answered with an ambiguous status that
            // reads identically to "still in progress".
            let resp = server
                .get(format!(
                    "/checkpoint_status?incarnation_uuid={stale_incarnation_uuid}"
                ))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

            // Omitting the incarnation UUID preserves the old, ambiguous but
            // backward-compatible behavior for clients that don't send it.
            let status = server
                .get("/checkpoint_status")
                .send()
                .await
                .unwrap()
                .json::<CheckpointStatus>()
                .await
                .unwrap();
            assert_eq!(status.success, None);

            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
        })
    }

    /// Takes a checkpoint through `POST /checkpoint`, waits for it, and returns its uuid.
    async fn take_checkpoint(server: &TestServer, state: &ServerState) -> Uuid {
        let sequence_number = server
            .post("/checkpoint")
            .send()
            .await
            .unwrap()
            .json::<CheckpointResponse>()
            .await
            .unwrap()
            .checkpoint_sequence_number;
        let completed = async_wait(
            || async {
                let status = server
                    .get("/checkpoint_status")
                    .send()
                    .await
                    .unwrap()
                    .json::<CheckpointStatus>()
                    .await
                    .unwrap();
                status.success == Some(sequence_number)
            },
            default_timeout_ms(),
        )
        .await;
        assert!(
            completed.is_ok(),
            "checkpoint {sequence_number} never completed"
        );
        state
            .checkpoint_state
            .lock()
            .unwrap()
            .last_checkpoint
            .expect("a completed checkpoint has a uuid")
    }

    /// A failed SIGTERM checkpoint must not hang or lose the previous checkpoint.
    #[cfg(unix)]
    #[engine_test(requires(Storage, Checkpoints, SuspendResume, FaultTolerance))]
    pub fn checkpoint_before_exit(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            use super::{ControllerError, ServerState, checkpoint_before_exit};
            use std::os::unix::fs::PermissionsExt;

            async fn checkpoint(state: &ServerState) -> Result<bool, Arc<ControllerError>> {
                timeout(Duration::from_secs(20), checkpoint_before_exit(state))
                    .await
                    .expect("the SIGTERM checkpoint must not hang")
            }

            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            std::fs::create_dir(&storage_dir).unwrap();
            let config_json = json!({
                "name": "test",
                "workers": 1,
                "storage_config": {
                    "path": storage_dir,
                },
                "storage": true,
                "fault_tolerance": {"model": "exactly_once"},
                "clock_resolution_usecs": null,
                "inputs": {},
                "outputs": {},
            });
            let config: PipelineConfig = serde_json::from_value(config_json.clone()).unwrap();
            let checkpoints = || {
                engine.open_storage()(&config)
                    .unwrap()
                    .unwrap()
                    .checkpoints()
                    .unwrap()
            };
            let start = || {
                start_test_server_with_state(
                    engine,
                    &config_json,
                    Uuid::new_v4(),
                    BootstrapConfig::from(BootstrapPolicy::Allow),
                    &[Some("v0")],
                    Some(test_program_ir("v0")),
                )
            };

            let (server, state) = start().await;
            start_pipeline(&server).await;
            send_input(&server, &test_batches(0, 10)).await;
            let before = checkpoints();
            assert!(checkpoint(&state).await.unwrap());
            let saved = checkpoints();
            assert_eq!(saved.len(), before.len() + 1, "no checkpoint written");

            // Root can write to read-only storage, so skip the failure case.
            start_pipeline(&server).await;
            send_input(&server, &test_batches(10, 10)).await;
            let mode = std::fs::Permissions::from_mode;
            std::fs::set_permissions(&storage_dir, mode(0o555)).unwrap();
            if std::fs::write(storage_dir.join("probe"), b"").is_err() {
                let result = checkpoint(&state).await;
                assert!(
                    result.is_err(),
                    "checkpoint into read-only storage succeeded"
                );
            }
            std::fs::set_permissions(&storage_dir, mode(0o755)).unwrap();

            crash_pipeline(engine, &state, &storage_dir).await;
            drop(server);

            // The journal replays rows 10..20, so only the list shows the checkpoint.
            let (server, _state) = start().await;
            start_pipeline(&server).await;
            assert_eq!(checkpoints(), saved);
            let count = adhoc_query_count(&server, "SELECT COUNT(*) AS c FROM test_output1").await;
            assert_eq!(count, 20);

            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
        })
    }

    /// Without fault tolerance, SIGTERM must not write a checkpoint: on
    /// Kubernetes, Force Stop also sends SIGTERM.
    #[engine_test(requires(Storage, Checkpoints, SuspendResume))]
    pub fn checkpoint_before_exit_without_ft(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            use super::checkpoint_before_exit;

            ensure_default_crypto_provider();

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            std::fs::create_dir(&storage_dir).unwrap();
            let config_json = json!({
                "name": "test",
                "workers": 1,
                "storage_config": {"path": storage_dir},
                "storage": true,
                "clock_resolution_usecs": null,
                "inputs": {},
                "outputs": {},
            });
            let start = || {
                start_test_server_with_state(
                    engine,
                    &config_json,
                    Uuid::new_v4(),
                    BootstrapConfig::from(BootstrapPolicy::Allow),
                    &[Some("v0")],
                    Some(test_program_ir("v0")),
                )
            };

            let (server, state) = start().await;
            start_pipeline(&server).await;
            send_input(&server, &test_batches(0, 10)).await;
            assert!(!checkpoint_before_exit(&state).await.unwrap());
            crash_pipeline(engine, &state, &storage_dir).await;
            drop(server);

            let (server, _state) = start().await;
            start_pipeline(&server).await;
            let count = adhoc_query_count(&server, "SELECT COUNT(*) AS c FROM test_output1").await;
            assert_eq!(
                count, 0,
                "SIGTERM wrote a checkpoint without fault tolerance"
            );

            suspend_pipeline(engine, &server, Some(&storage_dir)).await;
        })
    }

    /// An HTTP input endpoint whose `open` returns only after the circuit has completed
    /// `min_steps_while_opening` steps, so that those steps see the endpoint registered without
    /// a reader.
    struct StepsDuringOpenEndpoint {
        inner: crate::transport::http::HttpInputEndpoint,
        controller: Controller,
        min_steps_while_opening: u64,
        has_stepped_while_opening: Arc<std::sync::atomic::AtomicBool>,
    }

    impl feldera_adapterlib::transport::InputEndpoint for StepsDuringOpenEndpoint {
        fn fault_tolerance(&self) -> Option<feldera_types::config::FtModel> {
            feldera_adapterlib::transport::InputEndpoint::fault_tolerance(&self.inner)
        }
    }

    impl feldera_adapterlib::transport::TransportInputEndpoint for StepsDuringOpenEndpoint {
        fn open(
            &self,
            consumer: Box<dyn feldera_adapterlib::transport::InputConsumer>,
            parser: Box<dyn feldera_adapterlib::format::Parser>,
            schema: Relation,
            resume_info: Option<serde_json::Value>,
        ) -> anyhow::Result<Box<dyn feldera_adapterlib::transport::InputReader>> {
            let metrics = &self.controller.status().global_metrics;
            let target_steps = metrics.total_completed_steps() + self.min_steps_while_opening;
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if metrics.total_completed_steps() >= target_steps {
                    self.has_stepped_while_opening
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                    break;
                }
                self.controller.request_step();
                sleep(Duration::from_millis(10));
            }
            self.inner.open(consumer, parser, schema, resume_info)
        }
    }

    /// Circuit steps that run while an input endpoint is still opening do not stall the
    /// pipeline: ingress afterwards still completes.
    #[engine_test]
    pub fn steps_while_input_endpoint_opens(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let (server, state) = start_test_server_with_state(
                engine,
                &json!({"name": "test", "workers": 4, "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[None],
                None,
            )
            .await;
            start_pipeline(&server).await;
            let controller = state.controller().unwrap();

            let endpoint_name = "test_input1.opening";
            let http_config = feldera_types::transport::http::HttpInputConfig {
                name: endpoint_name.to_string(),
            };
            let has_stepped_while_opening = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let endpoint_config = feldera_types::config::InputEndpointConfig::new(
                "test_input1",
                feldera_types::config::ConnectorConfig::new(
                    feldera_types::config::TransportConfig::HttpInput(http_config.clone()),
                    Some(feldera_types::config::FormatConfig {
                        name: "json".into(),
                        config: json!({ "update_format": "insert_delete" }),
                    }),
                ),
            );
            // A step already in flight when `open` starts never saw the endpoint; the second
            // step began after the registration.
            controller
                .add_input_endpoint(
                    endpoint_name,
                    endpoint_config,
                    Box::new(StepsDuringOpenEndpoint {
                        inner: crate::transport::http::HttpInputEndpoint::with_redactor(
                            http_config,
                            Arc::default(),
                        ),
                        controller: controller.clone(),
                        min_steps_while_opening: 2,
                        has_stepped_while_opening: has_stepped_while_opening.clone(),
                    }),
                    None,
                )
                .unwrap();
            assert!(
                has_stepped_while_opening.load(std::sync::atomic::Ordering::Relaxed),
                "the circuit stalled on a step that ran while the endpoint was opening"
            );

            send_input(&server, &[for_ids([1, 2])]).await;
            controller.initiate_stop();
        });
    }

    /// SIGTERM must not wait without storage or a circuit.
    #[engine_test]
    pub fn checkpoint_before_exit_without_storage(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            use super::{ControllerError, ServerState, checkpoint_before_exit};

            ensure_default_crypto_provider();

            let (server, state) = start_test_server_with_state(
                engine,
                &json!({"name": "test", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[None],
                None,
            )
            .await;
            start_pipeline(&server).await;
            let result = timeout(Duration::from_secs(20), checkpoint_before_exit(&state))
                .await
                .expect("the SIGTERM checkpoint must not hang");
            assert!(!result.unwrap());

            let error = ControllerError::io_error("test", std::io::Error::other("test"));
            let state = ServerState::for_error(error, Uuid::new_v4(), false);
            assert!(!checkpoint_before_exit(&state).await.unwrap());
        })
    }

    /// `POST /testing/load` refuses a body that is not a pipeline configuration, and pipelines
    /// with storage, fault tolerance, or several hosts, without creating their storage; the
    /// running program goes on.
    #[engine_test]
    pub fn program_load_refuses_what_it_cannot_load(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let (server, state) = start_test_server_with_loader(
                engine,
                &json!({"name": "program_a", "inputs": {}, "outputs": {}}),
                Uuid::new_v4(),
                BootstrapConfig::from(BootstrapPolicy::Allow),
                &[None],
                None,
                relation(),
                BTreeMap::new(),
                Some(Box::new(TestProgramLoader::new([]))),
            )
            .await;
            start_pipeline(&server).await;

            let tempdir = TempDir::new().unwrap();
            let storage_dir = tempdir.path().join("storage");
            let refused = [
                (
                    json!({"name": "b", "storage_config": {"path": storage_dir}, "storage": true, "inputs": {}, "outputs": {}}),
                    "pipelines with storage",
                ),
                (
                    json!({"name": "b", "fault_tolerance": {}, "inputs": {}, "outputs": {}}),
                    "fault-tolerant pipelines",
                ),
                (
                    json!({"name": "b", "hosts": 2, "inputs": {}, "outputs": {}}),
                    "multihost pipelines",
                ),
            ];
            for (config, reason) in refused {
                let (status, body) = post_program(&server, config.to_string()).await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
                assert_eq!(
                    body["message"],
                    format!(
                        "invalid controller configuration: Failed to parse pipeline configuration: \
                     '/testing/load' does not support {reason}"
                    )
                );
            }
            assert!(
                !storage_dir.exists(),
                "a refused load created the storage directory"
            );

            let (status, body) = post_program(&server, "not json").await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert!(
                body["message"].as_str().unwrap().starts_with(
                    "invalid controller configuration: Failed to parse pipeline configuration: \
                 invalid pipeline configuration: "
                ),
                "{body}"
            );

            assert_eq!(state.program_generation(), 0);
            let data = test_batches(0, 4);
            send_input(&server, &data).await;
            assert_eq!(
                adhoc_query_count(&server, "SELECT COUNT(*) AS c FROM test_output1").await,
                batch_num_records(&data) as i64
            );
        })
    }

    /// A real SIGTERM, sent to a pipeline without fault tolerance in a child
    /// process, must stop the process with SIGTERM and write no checkpoint.
    /// The restarted pipeline holds the rows of the transactions that the
    /// first process committed only if its engine keeps each committed
    /// transaction ([Capability::DurableCommits]).
    #[cfg(unix)]
    #[engine_test(requires(Storage))]
    pub fn sigterm_process_without_ft(engine: &dyn PipelineTestEngine) {
        use super::{SERVER_PORT_FILE, ServerArgs, run_server};
        use feldera_types::{config::PipelineConfig, runtime_status::RuntimeDesiredStatus};
        use nix::{sys::signal, unistd::Pid};
        use std::{
            os::unix::process::ExitStatusExt,
            path::Path,
            process::{Child, Command},
        };

        const DIR: &str = "FELDERA_SIGTERM_TEST_DIR";

        // The child process runs the pipeline.
        if let Ok(dir) = std::env::var(DIR) {
            let args = ServerArgs {
                config_file: Path::new(&dir).join("config.json").display().to_string(),
                metadata_file: None,
                bind_address: "127.0.0.1".to_string(),
                default_port: None,
                storage_location: None,
                fips: false,
                enable_https: false,
                https_tls_cert_path: None,
                https_tls_key_path: None,
                require_client_certificates: false,
                extra_client_certificate_uris: Vec::new(),
                initial: RuntimeDesiredStatus::Running,
                bootstrap_policy: BootstrapPolicy::Allow,
                silent_bootstrap: false,
                concurrent_bootstrap: false,
                deployment_id: Uuid::new_v4(),
                host_id: None,
                enable_program_load: false,
            };
            let factory = engine
                .circuit_factory(&identity(&[Some("v0")]), None)
                .unwrap();
            run_server(
                args,
                Box::new(move |_config| Ok(factory)),
                engine.open_storage(),
                None,
            )
            .unwrap();
            return;
        }

        let tempdir = TempDir::new().unwrap();
        let storage_dir = tempdir.path().join("storage");
        std::fs::create_dir(&storage_dir).unwrap();
        let mut config: PipelineConfig = serde_json::from_value(json!({
            "name": "test",
            "workers": 1,
            "storage_config": {"path": storage_dir},
            "storage": true,
            "clock_resolution_usecs": null,
            "inputs": {},
            "outputs": {},
        }))
        .unwrap();
        config.program_ir = Some(Arc::new(test_program_ir("v0")));
        std::fs::write(
            tempdir.path().join("config.json"),
            serde_json::to_vec(&config).unwrap(),
        )
        .unwrap();

        // The suites name a case by its module in this crate and its function, as
        // `EngineCase::test_name` does. Nextest runs the case on a thread without a name.
        let test_name = format!(
            "{}::sigterm_process_without_ft",
            module_path!()
                .strip_prefix("dbsp_connectors::")
                .unwrap_or(module_path!())
        );
        // Kills the child process if the test fails.
        struct KillOnDrop(Child);
        impl Drop for KillOnDrop {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        let port_file = tempdir.path().join(SERVER_PORT_FILE);
        let start = || -> (KillOnDrop, String) {
            let _ = std::fs::remove_file(&port_file);
            let child = KillOnDrop(
                Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", &test_name, "--nocapture"])
                    .env(DIR, tempdir.path())
                    .current_dir(tempdir.path())
                    .spawn()
                    .unwrap(),
            );
            let start = Instant::now();
            let port = loop {
                if let Ok(port) = std::fs::read_to_string(&port_file) {
                    break port.trim().to_string();
                }
                assert!(start.elapsed() < Duration::from_secs(60), "no port file");
                sleep(Duration::from_millis(100));
            };
            (child, format!("http://127.0.0.1:{port}"))
        };
        let client = reqwest::blocking::Client::new();
        let count = |url: &str| -> Option<i64> {
            let qs = form_urlencoded::Serializer::new(String::new())
                .append_pair("sql", "SELECT COUNT(*) AS c FROM test_output1")
                .append_pair("format", "json")
                .finish();
            let response = client.get(format!("{url}/query?{qs}")).send().ok()?;
            let text = response.error_for_status().ok()?.text().ok()?;
            let row: serde_json::Value = serde_json::from_str(text.lines().next()?).ok()?;
            row["c"].as_i64()
        };
        let wait_for = |what: &str, mut done: Box<dyn FnMut() -> bool + '_>| {
            let start = Instant::now();
            while !done() {
                assert!(start.elapsed() < Duration::from_secs(60), "{what}");
                sleep(Duration::from_millis(100));
            }
        };
        let sigterm = |mut child: KillOnDrop| {
            signal::kill(Pid::from_raw(child.0.id() as i32), signal::SIGTERM).unwrap();
            let start = Instant::now();
            let status = loop {
                if let Some(status) = child.0.try_wait().unwrap() {
                    break status;
                }
                assert!(
                    start.elapsed() < Duration::from_secs(60),
                    "the pipeline did not exit on SIGTERM"
                );
                sleep(Duration::from_millis(100));
            };
            assert_eq!(status.signal(), Some(signal::SIGTERM as i32), "{status}");
        };

        let (child, url) = start();
        wait_for(
            "the pipeline did not take the input",
            Box::new(|| {
                let rows: String = (0..10).map(|id| format!("{id},false,,\n")).collect();
                client
                    .post(format!("{url}/ingress/test_input1"))
                    .body(rows)
                    .send()
                    .is_ok_and(|r| r.status().is_success())
            }),
        );
        wait_for(
            "the input did not reach the view",
            Box::new(|| count(&url) == Some(10)),
        );
        sigterm(child);

        // No checkpoint holds the rows, so only an engine that keeps each
        // committed transaction restores them.
        let (child, url) = start();
        let mut restored = None;
        wait_for(
            "the restarted pipeline did not answer",
            Box::new(|| {
                restored = count(&url);
                restored.is_some()
            }),
        );
        sigterm(child);
        let kept = if engine.has(Capability::DurableCommits) {
            10
        } else {
            0
        };
        assert_eq!(restored, Some(kept));
    }

    #[engine_test]
    pub fn transactions(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            // We cannot use proptest macros in `async` context, so generate
            // some random data manually.
            let mut runner = TestRunner::default();
            let data = rows::batches(&relation(), "id", 0..=100, 1000)
                .new_tree(&mut runner)
                .unwrap()
                .current();

            // Config string
            let config_json = json!({"name": "test", "inputs": {}, "outputs": {}});
            let server = start_test_server(engine, &config_json, Uuid::default()).await;

            // Start pipeline.
            start_pipeline(&server).await;

            start_transaction(&server).await;

            println!("Connecting to HTTP output endpoint");
            let mut egress_resp = server
                .post("/egress/test_output1?backpressure=true")
                .send()
                .await
                .unwrap();

            let token = send_input_no_wait(&server, &data).await;
            println!("data sent");

            commit_transaction(&server).await;

            // Receive output first, otherwise the token never gets marked as complete.
            TestHttpReceiver::wait_for_output_unordered(&mut egress_resp, &data).await;
            wait_for_completion(&server, &token).await;
        })
    }

    /// `/commit_transaction?transaction_id=N` commits transaction N only, and a retry of it
    /// succeeds.  A commit that names another incarnation fails.
    #[engine_test]
    pub fn commit_transaction_by_id(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let config_json = json!({"name": "test", "inputs": {}, "outputs": {}});
            let server = start_test_server(engine, &config_json, Uuid::default()).await;
            start_pipeline(&server).await;

            let mut resp = server.post("/start_transaction").send().await.unwrap();
            assert!(resp.status().is_success());
            let started = resp.json::<serde_json::Value>().await.unwrap();
            let tid = started["transaction_id"].as_i64().unwrap();
            let incarnation = started["incarnation_uuid"].as_str().unwrap().to_string();

            let commit = |tid: i64, incarnation: &str| {
                let request = server.post(format!(
                    "/commit_transaction?transaction_id={tid}&incarnation_uuid={incarnation}"
                ));
                async move { request.send().await.unwrap() }
            };

            let mut resp = commit(tid + 1, &incarnation).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT);
            let error = resp.json::<serde_json::Value>().await.unwrap();
            assert_eq!(error["error_code"], "TransactionIdMismatch", "{error}");

            let mut resp = commit(tid, &Uuid::now_v7().to_string()).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
            let error = resp.json::<serde_json::Value>().await.unwrap();
            assert_eq!(error["error_code"], "IncarnationUuidMismatch", "{error}");

            assert!(commit(tid, &incarnation).await.status().is_success());
            assert!(commit(tid, &incarnation).await.status().is_success());
        })
    }

    /// A step that changes nothing in the view still ends with its chunk, so a client can wait for
    /// a token whose input changed nothing.
    #[engine_test]
    pub fn egress_step_chunk_without_output(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let config_json = json!({"name": "test", "inputs": {}, "outputs": {}});
            let server = start_test_server(engine, &config_json, Uuid::default()).await;
            start_pipeline(&server).await;

            let mut egress = server
                .post("/egress/test_output1?format=csv")
                .send()
                .await
                .unwrap();
            assert!(egress.status().is_success());

            // An insert and a delete of the same record in one transaction leave `test_output1`,
            // the identity of `test_input1`, as it was.
            start_transaction(&server).await;
            let record = r#"{"id": 1, "b": true, "i": 5, "s": "x"}"#;
            let mut response = server
                .post("/ingress/test_input1?format=json&update_format=insert_delete")
                .send_body(format!(
                    "{{\"insert\": {record}}}\n{{\"delete\": {record}}}"
                ))
                .await
                .unwrap();
            let status = response.status();
            let body = response.body().await.unwrap();
            assert!(status.is_success(), "{}", String::from_utf8_lossy(&body));
            let CompletionTokenResponse { token } = serde_json::from_slice(&body).unwrap();
            commit_transaction(&server).await;
            wait_for_completion(&server, &token).await;

            let step = get_completion_status(&server, &token).await.step.unwrap();
            let (chunks, records) = timeout(
                Duration::from_secs(10),
                collect_output_chunks_through_step(&mut egress, step),
            )
            .await
            .expect("the chunk that ends the step arrives although the step changed nothing");
            assert!(records.is_empty(), "{records:?}");
            assert!(chunks.iter().all(|chunk| chunk.text_data.is_none()));
        })
    }

    /// An `/egress` stream marks the end of each step's output with an empty chunk whose
    /// `processed_steps` is in the unit of the `step` that `/completion_status` reports, after the
    /// step's output; the steps of a transaction close only with the commit, after its output.
    #[engine_test]
    pub fn egress_step_chunks(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let config_json = json!({"name": "test", "inputs": {}, "outputs": {}});
            let server = start_test_server(engine, &config_json, Uuid::default()).await;
            start_pipeline(&server).await;

            let mut egress = server
                .post("/egress/test_output1?format=csv")
                .send()
                .await
                .unwrap();
            assert!(egress.status().is_success());

            let data = test_batches(0, 10);
            let token = send_input_no_wait(&server, &data).await;
            wait_for_completion(&server, &token).await;
            let step = get_completion_status(&server, &token).await.step.unwrap();
            let (chunks, records) = collect_output_chunks_through_step(&mut egress, step).await;
            assert_eq!(records, batches_zset(&data));
            assert!(chunks.last().unwrap().text_data.is_none());

            start_transaction(&server).await;
            let data = test_batches(10, 10);
            let token = send_input_no_wait(&server, &data).await;
            commit_transaction(&server).await;
            wait_for_completion(&server, &token).await;
            let step = get_completion_status(&server, &token).await.step.unwrap();
            let (_chunks, records) = collect_output_chunks_through_step(&mut egress, step).await;
            assert_eq!(records, batches_zset(&data));
        })
    }

    /// Asks `server` for the output assignment that `checkpoint` recorded.  Returns the
    /// assignment, or the status of an error.
    async fn recorded_output_assignment(
        server: &TestServer,
        checkpoint: Uuid,
    ) -> Result<Option<BTreeMap<String, usize>>, StatusCode> {
        let mut response = server
            .get(format!(
                "/coordination/checkpoint/output_assignment?checkpoint={checkpoint}"
            ))
            .send()
            .await
            .unwrap();
        if response.status().is_success() {
            Ok(response
                .json::<CheckpointOutputAssignment>()
                .await
                .unwrap()
                .output_assignment)
        } else {
            Err(response.status())
        }
    }

    /// A host without storage has no checkpoints, so it reports an error for any checkpoint.
    #[engine_test(requires(Multihost))]
    pub fn checkpoint_output_assignment_without_storage(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let config = json!({"name": "test", "inputs": {}, "outputs": {}});
            let hosts =
                MultihostTestPipeline::serve(engine, 2, 2, &config, &[("test_output1", 1)], &[]);
            assert_eq!(
                recorded_output_assignment(&hosts.servers[0], Uuid::new_v4()).await,
                Err(StatusCode::BAD_REQUEST)
            );
            let pipeline = hosts.activate(None).await.unwrap();
            pipeline.stop(engine, &[]).await;
        });
    }

    /// With the integrals of its views on all hosts, a 2-host pipeline can restart from its
    /// checkpoint with its view assigned to another host: the view's state does not depend on its
    /// host, so nothing is rebuilt, and after the restart the hosts hold every row of the view.
    #[engine_test(requires(Storage, Checkpoints, Multihost))]
    pub fn multihost_restart_with_view_on_another_host(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();
            let tempdir = TempDir::new().unwrap();
            let dirs: Vec<_> = (0..2)
                .map(|host| {
                    let dir = tempdir.path().join(format!("host{host}"));
                    std::fs::create_dir(&dir).unwrap();
                    dir
                })
                .collect();
            // The same program information both times, as a compiled program has, so that
            // the restart changes nothing but the assignment.
            let config = json!({
                "name": "test",
                "program_ir": test_program_ir("v0"),
                "inputs": {},
                "outputs": {},
                "dev_tweaks": {"view_integrals": "all_hosts"},
            });
            let data = vec![for_ids(0..300)];

            let mut pipeline = MultihostTestPipeline::start_with_storage(
                engine,
                2,
                2,
                &config,
                &[("test_output1", 0)],
                &dirs,
                None,
            )
            .await
            .unwrap();
            TestHttpSender::send_stream(pipeline.servers[0].post("/ingress/test_input1"), &data)
                .await;
            for _ in 0..3 {
                pipeline.step().await;
            }
            let checkpoints = pipeline.checkpoint().await;
            pipeline.stop(engine, &dirs).await;

            // The view moves from host 0 to host 1.
            let mut pipeline = MultihostTestPipeline::start_with_storage(
                engine,
                2,
                2,
                &config,
                &[("test_output1", 1)],
                &dirs,
                Some(&checkpoints),
            )
            .await
            .unwrap();
            pipeline.step().await;
            let rows = multihost_view_rows(&pipeline).await;
            assert_eq!(rows.iter().sum::<usize>(), data[0].len(), "{rows:?}");
            pipeline.stop(engine, &dirs).await;
        });
    }

    /// Regression test for issue #6231.
    /// In a pipeline without output connectors, the number of completed records,
    /// completed steps, and the `pipeline_complete` flag are updated before the current transaction
    /// completes.
    #[engine_test]
    pub fn transaction_completion_without_output_connectors(engine: &dyn PipelineTestEngine) {
        actix_web::rt::System::new().block_on(async {
            ensure_default_crypto_provider();

            let data = vec![for_ids([1, 2, 3])];
            let input_records = data.iter().map(Updates::len).sum::<usize>() as u64;

            // Keep the controller free of configured output connectors.  This
            // exercises the no-output path in completion accounting instead of
            // waiting for any egress connector to report progress.
            let config_json = json!({"name": "test", "inputs": {}, "outputs": {}});
            let server = start_test_server(engine, &config_json, Uuid::default()).await;

            start_pipeline(&server).await;

            start_transaction(&server).await;

            // Push input through HTTP ingress while the transaction is open.  The
            // endpoint returns a completion token for exactly the records that this
            // request placed into the pipeline.
            let req = server.post("/ingress/test_input1");
            let CompletionTokenResponse { token } =
                TestHttpSender::send_stream_deserialize_resp::<CompletionTokenResponse>(req, &data)
                    .await;
            println!("completion token: {token}");

            // Give the pipeline time to process the input inside the transaction.
            // Before commit, records must not be reported as completed.
            sleep(Duration::from_millis(5000));
            let stats = get_stats(&server).await;
            assert!(!stats.global_metrics.pipeline_complete);
            assert_eq!(stats.global_metrics.total_completed_records, 0);

            let CompletionStatusResponse { status, .. } =
                get_completion_status(&server, &token).await;
            assert_eq!(status, CompletionStatus::InProgress);

            commit_transaction(&server).await;

            // Wait for the transaction to commit.
            async_wait(
                || async {
                    let stats = get_stats(&server).await;
                    stats.global_metrics.transaction_status == TransactionStatus::NoTransaction
                },
                20_000,
            )
            .await
            .unwrap();

            async_wait(
                || async {
                    let CompletionStatusResponse { status, .. } =
                        get_completion_status(&server, &token).await;
                    status == CompletionStatus::Complete
                },
                20_000,
            )
            .await
            .unwrap();

            let stats = get_stats(&server).await;
            assert!(stats.global_metrics.pipeline_complete);
            assert_eq!(stats.global_metrics.total_completed_records, input_records,);
        })
    }
}

#[cfg(test)]
mod test_coordination_pull {
    use feldera_types::checkpoint::{
        CheckpointPullStatus, MultihostCheckpointKey, RemoteMultihostCheckpoint,
    };

    use super::{CoordinationPullBody, PullStart, PullState, coordination_capabilities};

    fn targeted(steps: u64) -> CoordinationPullBody {
        CoordinationPullBody {
            standby: true,
            checkpoint: Some(RemoteMultihostCheckpoint {
                key: MultihostCheckpointKey {
                    multihost_uuid: None,
                    steps,
                    fingerprint: 7,
                },
                read_bucket: false,
            }),
        }
    }

    fn untargeted(standby: bool) -> CoordinationPullBody {
        CoordinationPullBody {
            standby,
            checkpoint: None,
        }
    }

    /// A request for another checkpoint while a pull is in progress conflicts,
    /// so that the host does not report the result of the first checkpoint for
    /// the second.  A pull starts again after the first finishes.
    #[test]
    fn a_pull_of_another_checkpoint_conflicts() {
        let mut state = PullState::default();
        assert_eq!(state.start(targeted(5)), PullStart::Started);
        assert_eq!(state.start(targeted(5)), PullStart::InProgress);
        assert_eq!(
            state.start(targeted(6)),
            PullStart::Conflict {
                in_progress: targeted(5)
            }
        );
        assert_eq!(
            state.start(untargeted(true)),
            PullStart::Conflict {
                in_progress: targeted(5)
            }
        );

        state.status = CheckpointPullStatus::Ok;
        assert_eq!(state.start(targeted(6)), PullStart::Started);
        assert_eq!(state.request, Some(targeted(6)));
    }

    /// Storage that a request refused before it starts a pull never uses.
    struct UnusedStorage;

    impl crate::engine::PipelineStorage for UnusedStorage {
        fn read_status(&self) -> Option<crate::engine::StoredStatus> {
            unreachable!()
        }
        fn write_status(&self, _: &crate::engine::StoredStatus) {
            unreachable!()
        }
        fn checkpoints(
            &self,
        ) -> Result<
            std::collections::VecDeque<feldera_types::checkpoint::CheckpointMetadata>,
            crate::ControllerError,
        > {
            unreachable!()
        }
        fn gc_startup(&self) -> Result<(), crate::ControllerError> {
            unreachable!()
        }
        fn latest_checkpoint(
            &self,
        ) -> Result<Option<crate::controller::Checkpoint>, crate::ControllerError> {
            unreachable!()
        }
        fn checkpoint(
            &self,
            _: uuid::Uuid,
        ) -> Result<crate::controller::Checkpoint, crate::ControllerError> {
            unreachable!()
        }
        fn open_journal(
            &self,
            _: crate::engine::JournalMode<'_>,
        ) -> Result<Box<dyn crate::engine::StepJournal>, crate::ControllerError> {
            unreachable!()
        }
        fn usage_bytes(&self) -> Option<i64> {
            None
        }
        fn local_path(&self) -> Option<&std::path::Path> {
            None
        }
        fn sync(&self) -> Option<&dyn crate::engine::CheckpointSync> {
            None
        }
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    /// The route answers 200 to the request in progress, and 409 with
    /// `CheckpointPullConflict` and that request to another one.
    #[actix_web::test]
    async fn the_route_refuses_another_checkpoint() {
        use super::{
            BootstrapConfig, InitializationState, PipelinePhase, RuntimeDesiredStatus, ServerState,
            build_app,
        };
        use actix_web::{
            App,
            http::StatusCode,
            test::{TestRequest, call_service, init_service, read_body_json},
            web::Data,
        };

        let state = Data::new(ServerState::new(
            PipelinePhase::Initializing(InitializationState::Starting),
            String::default(),
            RuntimeDesiredStatus::Coordination,
            BootstrapConfig::default(),
            uuid::Uuid::new_v4(),
            Some(feldera_types::config::PipelineIdentity {
                name: "pipeline-test".into(),
                given_name: None,
            }),
            Some(std::sync::Arc::new(UnusedStorage)),
            Some(serde_json::from_value(serde_json::json!({"bucket": "b"})).unwrap()),
            None,
        ));
        state.pull_state.lock().unwrap().start(targeted(5));
        let app = init_service(build_app(App::new(), state.clone())).await;
        let post = |body: CoordinationPullBody| {
            TestRequest::post()
                .uri("/coordination/checkpoint/pull")
                .set_json(body)
                .to_request()
        };

        let response = call_service(&app, post(targeted(5))).await;
        assert_eq!(response.status(), StatusCode::OK);

        let response = call_service(&app, post(targeted(6))).await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: serde_json::Value = read_body_json(response).await;
        assert_eq!(body["error_code"], "CheckpointPullConflict");
        assert_eq!(
            body["details"]["in_progress"],
            serde_json::to_value(targeted(5)).unwrap()
        );
        assert_eq!(state.pull_state.lock().unwrap().request, Some(targeted(5)));
    }

    /// An untargeted pull in progress conflicts with a targeted request, but
    /// not with another untargeted one, as with a coordinator that sends no
    /// checkpoint.
    #[test]
    fn untargeted_pulls_do_not_conflict() {
        let mut state = PullState::default();
        assert_eq!(state.start(untargeted(false)), PullStart::Started);
        assert_eq!(state.start(untargeted(true)), PullStart::InProgress);
        assert_eq!(
            state.start(targeted(5)),
            PullStart::Conflict {
                in_progress: untargeted(false)
            }
        );
    }

    /// An older coordinator sends no `checkpoint`, so the host resolves it.
    #[test]
    fn checkpoint_is_optional() {
        let body: CoordinationPullBody = serde_json::from_str(r#"{"standby":true}"#).unwrap();
        assert!(body.standby);
        assert!(body.checkpoint.is_none());

        let body: CoordinationPullBody = serde_json::from_str(
            r#"{"checkpoint":{"key":{"multihost_uuid":null,"steps":5,"fingerprint":7}}}"#,
        )
        .unwrap();
        assert!(!body.standby);
        let checkpoint = body.checkpoint.unwrap();
        assert_eq!(checkpoint.key.steps, 5);
        assert!(!checkpoint.read_bucket);
    }

    /// A host without storage cannot pull a resolved checkpoint, and says so.
    #[test]
    fn no_storage_cannot_pull_a_resolved_checkpoint() {
        let capabilities = coordination_capabilities(None);
        assert!(!capabilities.pull_resolved_checkpoint);
        assert!(capabilities.synchronized_inputs);
    }
}

#[cfg(test)]
mod default_log_filter_test {
    use super::DEFAULT_LOG_FILTER;
    use crate::test::log_capture::Log;
    use tracing_subscriber::EnvFilter;

    /// The default filter drops the warnings of the delta-rs transaction module, which can quote
    /// a data file path, and keeps the warnings of other modules.
    #[test]
    fn the_default_filter_drops_delta_rs_transaction_warnings() {
        let log = Log::default();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_env_filter(EnvFilter::try_new(DEFAULT_LOG_FILTER).unwrap())
            .with_writer(log.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(target: "deltalake_core::kernel::transaction", "path-2136");
            tracing::warn!(target: "dbsp_adapters::server", "kept-2136");
        });
        let text = log.info_and_above();
        assert!(!text.contains("path-2136"), "{text}");
        assert!(text.contains("kept-2136"), "{text}");
    }
}
