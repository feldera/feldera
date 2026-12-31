//! An I/O controller that coordinates the creation, reconfiguration,
//! teardown of input/output adapters, and implements runtime flow control.
//!
//! # Design
//!
//! The circuit thread owns the circuit driver and calls `step()` on it whenever
//! there is some input data available for the circuit.  It can be configured
//! to improve batching by slightly delaying the `step()` call if the number of
//! available input records is below some used-defined threshold.
//!
//! The backpressure thread controls the flow of data through transport
//! endpoints, pausing the endpoints either when the amount of data buffered by
//! the endpoint exceeds a user-defined threshold or in response to an explicit
//! user request.
//!
//! Both tasks require monitoring the state of the input buffers.  To this end,
//! the controller expects transports to report the number of bytes and records
//! buffered via `InputConsumer::buffered`.

use crate::catalog::{DeCollectionHandle, InputCollectionHandle, OutputCollectionHandles};
use crate::controller::checkpoint::{
    CheckpointInputEndpointMetrics, CheckpointOutputEndpointMetrics, ViewIntegrals,
};
use crate::controller::stats::{InputEndpointMetrics, OutputEndpointMetrics};
use crate::controller::sync::{
    CHECKPOINT_SYNC_PULL_DURATION_SECONDS, CHECKPOINT_SYNC_PULL_FAILURES,
    CHECKPOINT_SYNC_PULL_SUCCESS, CHECKPOINT_SYNC_PULL_TRANSFER_SPEED,
    CHECKPOINT_SYNC_PULL_TRANSFERRED_BYTES, CHECKPOINT_SYNC_PUSH_DURATION_SECONDS,
    CHECKPOINT_SYNC_PUSH_FAILURES, CHECKPOINT_SYNC_PUSH_SUCCESS,
    CHECKPOINT_SYNC_PUSH_TRANSFER_SPEED, CHECKPOINT_SYNC_PUSH_TRANSFERRED_BYTES,
};
use crate::engine::{
    CheckpointCommitter, CircuitDriver, CircuitFactory, CircuitParams, EngineCircuit,
    EngineRuntime, FailureReporter, Initiators, JournalMode, JsonProfileChunks, NextOutput,
    OpenStorageFn, OpenTransaction, OutputBatch, OutputConnector, OutputSource, PipelineStorage,
    StepJournal, TransactionCommitMetadata,
};
use crate::panic::N_PANICS;
use crate::server::metrics::{HistogramDiv, LabelStack, MetricsFormatter, MetricsWriter, Value};
use crate::server::{InitializationState, ServerState};
use crate::transport::Step;
use crate::transport::clock::now_endpoint_config;
use crate::transport::null::NullOutputEndpoint;
use crate::transport::{
    input_transport_config_to_endpoint, output_transport_config_to_endpoint,
    transport_error_text_in_log,
};
use crate::util::{
    LongOperationWarning, MemoryUseReporter, missing_pipeline_identity_message, run_on_thread_pool,
};
use crate::{
    CircuitCatalog, Encoder, InputConsumer, OutputConsumer, OutputEndpoint, ParseError,
    PipelineError, PipelineState, TransportInputEndpoint,
};
use crate::{PipelinePhase, create_integrated_output_endpoint};
use anyhow::{Context, Error as AnyError, Result as AnyResult, anyhow};
use arrow::datatypes::Schema;
use arrow::util::pretty::pretty_format_batches;
use atomic::Atomic;
use crossbeam::{
    queue::SegQueue,
    sync::{Parker, ShardedLock, Unparker},
};
use datafusion::prelude::*;
use distribution::{
    ActivationInput, FloorSync, floor_sync, input_shard, output_is_distributed,
    resume_distribution, validate_lateness,
};
use feldera_adapterlib::bootstrap::{BootstrapInfo, ConcurrentRestoreOutcome};
use feldera_adapterlib::format::BufferSize;
use feldera_adapterlib::metrics::{ConnectorMetrics, ValueType};
use feldera_adapterlib::preprocess::PreprocessorWatchdog;
use feldera_adapterlib::soft_delete::SoftDeleteHandle;
use feldera_adapterlib::transport::{
    CommandHandler, InputCommandError, InputEndpoint, InputReader, OutputBatchType,
    OutputEndpointCallbacks, Resume, TransmittedTotals, Watermark, take_resume_features,
};
use feldera_adapterlib::utils::datafusion::{create_runtime_env, create_session_context};
use feldera_ir::LirCircuit;
use feldera_mtls::PipelinePeerTls;
use feldera_observability::system::process_rss_bytes;
use feldera_samply::{AnnotationOptions, CaptureOptions, Span};
use feldera_storage::disk::DiskUsage;
use feldera_storage::fbuf::slab::FBufSlabsStats;
use feldera_storage::histogram::{ExponentialHistogram, ExponentialHistogramSnapshot};
use feldera_storage::metrics::{
    COMMIT_ALL_LATENCY_MICROSECONDS, READ_BLOCKS_BYTES, READ_LATENCY_MICROSECONDS,
    SYNC_LATENCY_MICROSECONDS, WRITE_BLOCKS_BYTES, WRITE_LATENCY_MICROSECONDS,
};
use feldera_storage::tokio::TOKIO;
use feldera_types::adapter_stats::{
    ConnectorHealth, ExternalControllerStatus, ExternalInputEndpointStatus,
    ExternalOutputEndpointStatus,
};
use feldera_types::checkpoint::{CheckpointActivity, HostInfo};
use feldera_types::circuit::Layout;
use feldera_types::config::dev_tweaks::ViewIntegralsLayout;
use feldera_types::coordination::{
    self, AdHocCatalog, AdHocTableType, CheckpointCoordination, Completion, InputDistribution,
    InputFloor, InputFloors, StepAction, StepInputs, StepRequest, StepStatus,
    TransactionCoordination,
};
use feldera_types::error::{DetailedError, log_debug_detail};
use feldera_types::format::json::JsonLines;
use feldera_types::log_debug_data;
use feldera_types::memory_pressure::MemoryPressure;
use feldera_types::pipeline_diff::PipelineDiff;
use feldera_types::runtime_status::BootstrapPolicy;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::secret_resolver::resolve_secret_references_in_connector_config_with;
use feldera_types::sensitive::SensitiveValues;
use feldera_types::size::ConfigSize;
use feldera_types::suspend::{PermanentSuspendError, SuspendError, TemporarySuspendError};
use feldera_types::time_series::SampleStatistics;
use feldera_types::transaction::{
    ConcurrentBootstrapPhase, StartTransactionResponse, TransactionId,
};
use feldera_types::transport::delta_table::DELTA_SHARING_TOKEN_FILE;
use governor::DefaultDirectRateLimiter;
use governor::Quota;
use governor::RateLimiter;
use itertools::Itertools;
use jiff::Timestamp;
use journal::InputChecksums;
use nonzero_ext::nonzero;
use preprocessor_stalls::PreprocessorStalls;
use rmpv::Value as RmpValue;
use serde_json::Value as JsonValue;
use size_of::HumanBytes;
use stats::{RequestedRemoval, StepResults};
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::btree_map::Entry;
use std::mem::replace;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, SendError, Sender, SyncSender, channel, sync_channel};
use std::sync::{LazyLock, Mutex, Weak};
use std::thread::{self, sleep};
use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};
use tokio::sync::Notify;
use tokio::{
    sync::{
        Mutex as TokioMutex,
        oneshot::{self, error::TryRecvError},
    },
    task::spawn_blocking,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, trace, warn};
use uuid::Uuid;
use validate::validate_config;

mod checkpoint;
mod distribution;
mod error;
mod journal;
pub(crate) mod output_leader;
pub(crate) mod peer_client;
mod preprocessor_stalls;
#[cfg(target_os = "macos")]
mod samply_spawn;
use output_leader::{CommitLeader, OutputPart, OutputPartRole};
use peer_client::PeerClient;
mod stats;
pub(crate) mod sync;
mod validate;

#[cfg(any(test, feature = "testing"))]
pub mod test;

/// The step a controller that has initiated `initiated` steps is feeding.
///
/// [`CircuitThread::step`] stores `step + 1` before it collects input, so the
/// step an input reader is feeding is one less. A controller that has
/// initiated none is feeding nothing, which is what `None` says; a reader only
/// ever asks while handling a [`Queue`](crate::transport::InputReaderCommand::Queue)
/// command, which the controller issues from inside a step.
fn current_step_of(initiated: Step) -> Option<Step> {
    initiated.checked_sub(1)
}

use crate::adhoc::execute_sql;
use crate::adhoc::table::AdHocTable;
use crate::catalog::{SerBatchReader, SerTrace, SnapshotReaders};
use crate::format::parquet::{ArrowSchemaOptions, relation_to_arrow_fields};
use crate::format::{
    MessageOrientedPreprocessedParser, PostprocessedConsumer, StreamingPreprocessedParser,
};
use crate::format::{get_input_format, get_output_format};
use crate::integrated::{DistributedInput, create_integrated_input_endpoint};
pub use checkpoint::{Checkpoint, CheckpointOffsets, runtime_version};
pub use error::{ConfigError, ControllerError};
pub use feldera_types::config::{
    ConnectorConfig, FormatConfig, InputEndpointConfig, OutputEndpointConfig, PipelineConfig,
    RuntimeConfig, TransportConfig,
};
use feldera_types::config::{
    DEFAULT_MAX_WORKER_BATCH_SIZE, DevTweaks, DynamicConfig, FileBackendConfig, FtConfig, FtModel,
    OutputBufferConfig, PipelineIdentity, StorageBackendConfig, StorageOptions, SyncConfig,
};
use feldera_types::format::json::{JsonFlavor, JsonParserConfig, JsonUpdateFormat};
pub use feldera_types::pipeline_diff::compute_pipeline_diff;
use feldera_types::program_schema::{SqlIdentifier, canonical_identifier};
pub use journal::StepMetadata;
// Connectors size the payloads they embed in error messages against the bound
// the endpoint status enforces, and their tests assert they stay under it.
pub(crate) use stats::MAX_CONNECTOR_ERROR_LEN;
pub use stats::{
    CompletionToken, ControllerStatus, ControllerStatusContext, InputEndpointStatus,
    ProcessedRecords,
};

/// Maximal number of API connection slots per pipeline.
///
/// Only `/egress` takes a slot, and it gives the slot back when its handler
/// returns, before the response stream starts. So the limit does not cap the
/// number of open `/egress` streams.
///
/// HTTP ingress takes no slot. It keeps one input endpoint per (table, format)
/// until the pipeline stops, so a slot would cap the number of tables that a
/// client can push to.
// TODO: make this configurable.
pub(crate) const MAX_API_CONNECTIONS: u64 = 100;

pub type EndpointId = u64;

/// Runtime of checkpoint operations, in microseconds, including time that the
/// pipeline could continue executing while the checkpoint completed.
static CHECKPOINT_RUNTIME: ExponentialHistogram = ExponentialHistogram::new();

/// Sub-duration of [CHECKPOINT_RUNTIME] during which pipeline execution was
/// blocked.
static CHECKPOINT_DELAY: ExponentialHistogram = ExponentialHistogram::new();

/// Amount of storage written during checkpoint operations, in megabytes.
///
/// These values are approximate because they include all storage writes while a
/// checkpoint is being written, which means that they include writes from
/// ongoing background merges.
static CHECKPOINT_WRITTEN_MEGABYTES: ExponentialHistogram = ExponentialHistogram::new();

/// Duration of transaction ingest time, that is, from transaction start to
/// start of commit.
static TRANSACTION_INGEST_TIME_MICROSECONDS: ExponentialHistogram = ExponentialHistogram::new();

/// Duration of transaction commit time, that is, from starting commit to
/// finishing commit.
static TRANSACTION_COMMIT_TIME_MICROSECONDS: ExponentialHistogram = ExponentialHistogram::new();

/// Number of records successfully processed at the time of the last successful
/// checkpoint.
static CHECKPOINT_PROCESSED_RECORDS: AtomicU64 = AtomicU64::new(0);

/// Interval between updating statistics for transaction commit.
static COMMIT_UPDATE_INTERVAL: Duration = Duration::from_secs(1);

/// Interval between logging updates about transaction commit.
static COMMIT_DISPLAY_INTERVAL: Duration = Duration::from_secs(10);

/// The longest that a step of an open transaction blocks before the circuit thread checks for
/// commands again. An engine may ignore the bound.
const STEP_MAX_WAIT: Duration = Duration::from_secs(1);

/// How long a step that `stop` interrupts waits for the input that its endpoints
/// still owe it.  An endpoint answers a `Queue` before it acts on the
/// `Disconnect` that `stop` sends, so this limit applies only to an endpoint
/// that breaks that contract.
const STOP_INPUT_TIMEOUT: Duration = Duration::from_secs(10);

/// Creates a [Controller].
pub struct ControllerBuilder {
    pub config: PipelineConfig,

    /// Optionally, specifies a [Layout] to use for the circuit.  In the
    /// single-host case, `config.global.workers` is enough to create a layout,
    /// so this isn't necessary.  This is for the multihost case, where each
    /// host has a different layout (each host has a different subset of the
    /// workers).
    layout: Option<Layout>,

    /// The coordinator's instructions for distributed input connectors (see
    /// [coordination::CoordinationActivate::input_distribution]).  This is empty without a
    /// coordinator.
    input_distribution: BTreeMap<String, InputDistribution>,

    /// The values that host 0 chose for the distributed input connectors that
    /// need a choice (see
    /// [coordination::CoordinationActivate::input_choices]).
    input_choices: BTreeMap<String, JsonValue>,

    /// The distributed input connectors that the coordinator synchronizes (see
    /// [coordination::CoordinationActivate::synchronized_inputs]).
    synchronized_inputs: BTreeSet<String>,

    /// The base URL of each host of a multihost pipeline, in host order (see
    /// [coordination::CoordinationActivate::host_urls]).  This is empty without a coordinator,
    /// or with a coordinator that predates it.
    host_urls: Vec<String>,

    /// The output connectors that the coordinator runs on every host (see
    /// [coordination::CoordinationActivate::distributed_outputs]).  This is `None` without a
    /// coordinator, or with a coordinator that predates it.
    distributed_outputs: Option<BTreeSet<String>>,

    /// The root CA that the other hosts' HTTPS certificates chain to, for a pipeline that
    /// serves HTTPS without requiring client certificates (otherwise, see `exchange_tls`).
    peer_root_certificate: Option<reqwest::Certificate>,

    /// The host that writes each output relation of a multihost pipeline, as the coordinator
    /// assigns them.  This is empty without a coordinator.
    output_assignment: BTreeMap<String, usize>,

    /// The streams that distributed output connectors read (see
    /// [PipelineConfig::distributed_output_streams]), from the full configuration, before
    /// activation replaces this host's connectors, so that every host builds the same circuit.
    distributed_output_streams: BTreeSet<String>,

    /// The pipeline's storage, if it has any.
    storage: Option<Arc<dyn PipelineStorage>>,

    /// TLS for exchange with the other hosts of a multihost pipeline, if any.
    exchange_tls: Option<PipelinePeerTls>,

    /// Identifies this run of a multihost pipeline to its hosts.
    exchange_uuid: Uuid,
}

/// Controller creation is a three-step process:
/// 1. A `ControllerBuilder` object is created with the user-provided pipeline config.
///    The builder is responsble for retrieving pipeline's checkpoints in the Standby mode.
/// 2. A `ControllerInit` object is created by the builder. During initialization, it
///    opens the latest available checkpoint, computes the diff between the current and the
///    checkpointed programs and constructs the final pipeline configuration.
/// 3. The `ControllerInit::init` method instantiates the controller. As part of
///    initialization, the controller uses the computed pipeline diff along with the
///    contents of the initial checkpoint to determine whether the pipeline requires
///    bootstrapping, waits for the user to approve bootstrapping (if necessary),
///    initializes the connectors and finally starts running the circuit.
impl ControllerBuilder {
    /// Prepares to create a new [Controller] configured with `config`.
    ///
    /// If `config` includes storage configuration, this opens the storage,
    /// so that it can be used before building the controller.
    ///
    /// Use one of the `open_*` methods, such as [`Self::open_latest_checkpoint`],
    /// then [`ControllerInit::init`] to finish building the controller.
    ///
    /// # Arguments
    ///
    /// * `config` - the pipeline configuration.
    ///
    /// * `open_storage` - opens the engine's storage that `config` names.
    pub(crate) fn new(
        config: &PipelineConfig,
        open_storage: &OpenStorageFn,
    ) -> Result<Self, ControllerError> {
        validate_config(config)?;

        let storage = open_storage(config)?;
        if storage.is_none() {
            if config.global.fault_tolerance.is_enabled() {
                return Err(ControllerError::Config {
                    config_error: Box::new(ConfigError::FtRequiresStorage),
                });
            }
            info!(
                "storage not configured, so suspend-and-resume and fault tolerance will not be available"
            );
        }
        Ok(Self {
            config: config.clone(),
            layout: None,
            input_distribution: BTreeMap::new(),
            input_choices: BTreeMap::new(),
            synchronized_inputs: BTreeSet::new(),
            host_urls: Vec::new(),
            distributed_outputs: None,
            peer_root_certificate: None,
            output_assignment: BTreeMap::new(),
            distributed_output_streams: config.distributed_output_streams(),
            storage,
            exchange_tls: None,
            exchange_uuid: Uuid::nil(),
        })
    }

    /// Checks if we need to pull a checkpoint from S3.
    /// Useful to set the pipeline `InitializationState` to `DownloadingCheckpoint`.
    pub(crate) fn is_pull_necessary(&self) -> Option<&SyncConfig> {
        #[cfg(feature = "feldera-enterprise")]
        {
            self.storage_options().and_then(sync::is_pull_necessary)
        }

        #[cfg(not(feature = "feldera-enterprise"))]
        None
    }

    /// Pulls the latest checkpoint just once from S3.
    pub(crate) fn pull_once(&self, _sync: &SyncConfig) -> Result<(), ControllerError> {
        #[cfg(feature = "feldera-enterprise")]
        if let Some(storage) = &self.storage {
            let pipeline = self.config.pipeline_identity().ok_or_else(|| {
                ControllerError::checkpoint_fetch_error(missing_pipeline_identity_message(
                    "cannot pull checkpoint from object store",
                ))
            })?;
            return sync::pull_once(&**storage, _sync, None, false, None, &pipeline);
        };

        Ok(())
    }

    /// Continuously pull the latest checkpoint from S3.
    pub(crate) fn continuous_pull<F>(&self, _is_activated: F) -> Result<(), ControllerError>
    where
        F: Fn() -> bool,
    {
        #[cfg(feature = "feldera-enterprise")]
        if let Some(storage) = &self.storage
            && let Some(options) = self.storage_options()
        {
            let pipeline = self.config.pipeline_identity().ok_or_else(|| {
                ControllerError::checkpoint_fetch_error(missing_pipeline_identity_message(
                    "cannot pull checkpoint from object store",
                ))
            })?;
            sync::continuous_pull(&**storage, options, _is_activated, None, &pipeline)
        } else {
            Err(ControllerError::InvalidStandby(
                "standby mode requires storage configuration",
            ))
        }

        #[cfg(not(feature = "feldera-enterprise"))]
        Err(ControllerError::EnterpriseFeature("standby"))
    }

    /// Takes ownership of the sync bucket as the pipeline starts, if the sync
    /// config sets `take_bucket_ownership`.
    ///
    /// Every way of starting a pipeline opens it through exactly one of the
    /// `open_*` methods below: a single host after its initial pull, a
    /// standby pipeline after activation, and a multihost host after the
    /// coordinator activates it.  Calling this from them takes ownership once
    /// per run, before any push, and never mid-run.  Every host of a
    /// multihost pipeline takes ownership; the hosts share one identity, so
    /// they agree on the owner.
    ///
    /// Ownership changes before the checkpoint is opened, so a pipeline that
    /// then fails to start keeps the bucket.
    ///
    /// # Returns
    /// `Ok(())` if ownership was taken or not requested; otherwise the error
    /// that fails startup.
    fn take_bucket_ownership(&self) -> Result<(), ControllerError> {
        #[cfg(feature = "feldera-enterprise")]
        if let Some(storage) = &self.storage
            && let Some(sync) = self.sync_config()
            && sync.take_bucket_ownership
        {
            let pipeline = self.config.pipeline_identity().ok_or_else(|| {
                ControllerError::checkpoint_push_error(missing_pipeline_identity_message(
                    "cannot take ownership of object store bucket",
                ))
            })?;
            sync::take_bucket_ownership(&**storage, &sync, &pipeline)?;
        }

        Ok(())
    }

    pub(crate) fn with_layout(self, layout: Layout) -> Self {
        Self {
            layout: Some(layout),
            ..self
        }
    }

    /// Sets the host that writes each output relation of a multihost pipeline.
    pub(crate) fn with_output_assignment(self, output_assignment: BTreeMap<String, usize>) -> Self {
        Self {
            output_assignment,
            ..self
        }
    }

    pub(crate) fn with_input_distribution(
        self,
        input_distribution: BTreeMap<String, InputDistribution>,
        input_choices: BTreeMap<String, JsonValue>,
        synchronized_inputs: BTreeSet<String>,
    ) -> Self {
        Self {
            input_distribution,
            input_choices,
            synchronized_inputs,
            ..self
        }
    }

    /// Sets the base URL of each host of a multihost pipeline.
    pub(crate) fn with_host_urls(self, host_urls: Vec<String>) -> Self {
        Self { host_urls, ..self }
    }

    /// Sets the output connectors that the coordinator runs on every host.
    pub(crate) fn with_distributed_outputs(
        self,
        distributed_outputs: Option<BTreeSet<String>>,
    ) -> Self {
        Self {
            distributed_outputs,
            ..self
        }
    }

    /// Sets the root CA that the other hosts' HTTPS certificates chain to.
    pub(crate) fn with_peer_root_certificate(
        self,
        peer_root_certificate: Option<reqwest::Certificate>,
    ) -> Self {
        Self {
            peer_root_certificate,
            ..self
        }
    }

    /// Sets TLS for exchange with the other hosts of a multihost pipeline.
    pub(crate) fn with_exchange_tls(self, exchange_tls: Option<PipelinePeerTls>) -> Self {
        Self {
            exchange_tls,
            ..self
        }
    }

    /// Sets the UUID that identifies this run of a multihost pipeline to its
    /// hosts.  Every host must use the same one.
    pub(crate) fn with_exchange_uuid(self, exchange_uuid: Uuid) -> Self {
        Self {
            exchange_uuid,
            ..self
        }
    }

    /// Creates a [ControllerInit] that will open the specific
    /// `checkpoint_uuid`.
    pub(crate) fn open_checkpoint(
        self,
        checkpoint_uuid: Uuid,
    ) -> Result<ControllerInit, ControllerError> {
        self.take_bucket_ownership()?;
        ControllerInit::with_checkpoint(
            self.layout.clone(),
            self.config.clone(),
            self.storage.clone().unwrap(),
            checkpoint_uuid,
        )
        .map(|init| self.finish(init))
    }

    /// Creates a [ControllerInit] that will start fresh without using a
    /// checkpoint.
    pub(crate) fn open_without_checkpoint(self) -> Result<ControllerInit, ControllerError> {
        self.take_bucket_ownership()?;
        ControllerInit::without_checkpoint(
            self.layout.clone(),
            self.config.clone(),
            self.storage.clone(),
        )
        .map(|init| self.finish(init))
    }

    /// Creates a [ControllerInit] that will start from the latest checkpoint,
    /// if there is one, or start fresh without a checkpoint otherwise.
    pub(crate) fn open_latest_checkpoint(self) -> Result<ControllerInit, ControllerError> {
        self.take_bucket_ownership()?;
        ControllerInit::with_latest_checkpoint(
            self.layout.clone(),
            self.config.clone(),
            self.storage.clone(),
        )
        .map(|init| self.finish(init))
    }

    /// Passes the settings of this builder that `init` does not have yet to
    /// `init`.  Every `open_*` method calls this, so that they cannot differ.
    fn finish(self, init: ControllerInit) -> ControllerInit {
        init.with_input_distribution(
            self.input_distribution,
            self.input_choices,
            self.synchronized_inputs,
        )
        .with_output_assignment(self.output_assignment)
        .with_distributed_output_streams(self.distributed_output_streams)
        .with_exchange_tls(self.exchange_tls)
        .with_exchange_uuid(self.exchange_uuid)
        .with_host_urls(self.host_urls)
        .with_distributed_outputs(self.distributed_outputs)
        .with_peer_root_certificate(self.peer_root_certificate)
    }

    pub(crate) fn storage(&self) -> Option<Arc<dyn PipelineStorage>> {
        self.storage.clone()
    }

    /// The storage options that `config` sets, if the pipeline has storage.
    fn storage_options(&self) -> Option<&StorageOptions> {
        self.storage
            .as_ref()
            .and(self.config.storage())
            .map(|(_, options)| options)
    }

    /// Returns the sync configuration, if one is present in the storage backend.
    pub(crate) fn sync_config(&self) -> Option<SyncConfig> {
        self.storage_options().and_then(|options| {
            if let StorageBackendConfig::File(ref file_cfg) = options.backend {
                file_cfg.sync.clone()
            } else {
                None
            }
        })
    }
}

/// Controller that coordinates the creation, reconfiguration, teardown of
/// input/output adapters, and implements runtime flow control.
///
/// The controller instantiates the input and output pipelines according to a
/// user-provided [configuration](`PipelineConfig`) and exposes an API to
/// reconfigure and monitor the pipelines at runtime.
///
/// # Lifecycle
///
/// A pipeline process has a [PipelineState], which is the state requested by
/// the client, one of [Running], [Paused], or [Terminated]. This state is
/// initially as set by the `ControllerBuilder`, which defaults to [Paused].
/// Calls to [start], [pause], [initiate_stop], and [stop] change the
/// client-requested state.  Once the state is set to [Terminated], it can never
/// be changed back to [Running] or [Paused].
///
/// The following diagram illustrates internal pipeline process states and their
/// possible transitions:
///
/// ```text
///      ┌──Initializing──┐
///      │        │       │
///      │        │       │
///      ▼        │       ▼
///    Replaying  │  Bootstrapping
///      │        │       │
///      │        │       │
///      │        │       │
///      ▼        ▼       ▼
/// ┌───────────────────────────┐
/// │ (default)                 │
/// │  Paused◄────────►Running  │
/// │     │                │    │
/// │     │                │    │
/// │     └──►Terminated◄──┘    │
/// └───────────────────────────┘
///     client-requested state
/// ```
///
/// The following list describes states and transitions in more details:
///
/// * Initializing: Before the circuit thread starts its main loop, the pipeline
///   can be considered to be initializing. This transitions to one of
///   replaying, bootstrapping, or the client-requested state.
///
/// * Replaying (aka restoring): If fault tolerance is enabled (whether
///   [FtModel::AtLeastOnce] or [FtModel::ExactlyOnce]), the pipeline reads and
///   replay the steps in the journal. When replay is done, the pipeline
///   transitions to the client-requested state.
///
///   Adding and removing input and output connectors, and ad-hoc queries, will
///   fail while a pipeline is replaying.
///
///   [is_replaying] reports whether the pipeline is currently replaying.
///
/// * Bootstrapping: If the pipeline is resuming from a checkpoint, and the
///   circuit was modified since the checkpoint, then the pipeline process
///   "bootstrap" the circuit to adjust the results to match the new
///   circuit. When bootstrapping is done, the pipeline transitions to the
///   client-requested state.  Bootstrapping and replaying are currently
///   mutually exclusive--if both would be required, the pipeline process gives
///   up and fails the circuit.
///
///   Adding and removing input connectors will fail with an error while the
///   pipeline is bootstrapping.
///
/// * Paused: In this state, the pipeline tells input connectors to stop reading
///   new records into their input buffers. However, if accumulated records
///   already exist in their buffers, the circuit will continue to execute steps
///   until all of them are drained (for pipeline setups with deep buffers or a
///   slow circuit, this can take minutes or longer). This state transitions to
///   running or terminated in response to client request.
///
/// * Running: In this process, the pipeline tells input connectors to read new
///   records into their input buffers (up to a per-connector, configurable
///   buffer limit). When enough records accumulate or a timer expires, or when
///   the clock ticks (all of these are configurable), the circuit steps. This
///   state transitions to paused or terminated in response to client request.
///
/// * Terminated: the circuit is dead and won't come back without creating a new
///   pipeline process. This state never transitions.
///
/// [Running]: PipelineState::Running
/// [Paused]: PipelineState::Paused
/// [Terminated]: PipelineState::Terminated
/// [start]: Controller::start
/// [stop]: Controller::stop
/// [pause]: Controller::pause
/// [initiate_stop]: Controller::initiate_stop
/// [is_replaying]: Controller::is_replaying
#[derive(Clone)]
pub struct Controller {
    inner: Arc<ControllerInner>,

    /// The circuit thread handle (see module-level docs).
    #[allow(clippy::type_complexity)]
    circuit_thread_handle: Arc<Mutex<Option<JoinHandle<Result<(), ControllerError>>>>>,
}

/// Type of the callback argument to [`Controller::start_json_profile`].
pub type JsonProfileCallbackFn = Box<dyn FnOnce(Result<JsonProfileChunks, ControllerError>) + Send>;

/// Type of the callback argument to [`Controller::start_checkpoint`].
pub type CheckpointCallbackFn = Box<dyn FnOnce(Result<Checkpoint, Arc<ControllerError>>) + Send>;

/// Type of the callback argument to [`Controller::start_suspend`].
pub type SuspendCallbackFn = Box<dyn FnOnce(Result<(), Arc<ControllerError>>) + Send>;

/// Type of the callback argument to [`Controller::start_sync_checkpoint`].
pub type SyncCheckpointCallbackFn = Box<dyn FnOnce(Result<(), Arc<ControllerError>>) + Send>;

/// Rebalance callback argument to [`Controller::rebalance`].
pub type RebalanceCallbackFn = Box<dyn FnOnce(Result<(), ControllerError>) + Send>;

pub type StartCompactionCallbackFn = Box<dyn FnOnce(Result<(), ControllerError>) + Send>;

/// A command that [Controller] can send to [CircuitThread].
///
/// There is no type for a command reply.  Instead, the command implementation
/// uses a callback embedded in the command to reply.
enum Command {
    JsonProfile(JsonProfileCallbackFn),
    /// Requests a checkpoint.  `Some(uuid)` makes it part of the multihost
    /// checkpoint `uuid`.  `None` is for a single-host pipeline, or for a
    /// legacy coordinator that sends no UUID.
    Checkpoint(Option<Uuid>, CheckpointCallbackFn),
    Suspend(SuspendCallbackFn),
    SyncCheckpoint((uuid::Uuid, SyncCheckpointCallbackFn)),
    Rebalance(RebalanceCallbackFn),
    StartCompaction(StartCompactionCallbackFn),
    #[cfg(any(test, feature = "testing"))]
    InjectFatalError(RebalanceCallbackFn),
}

/// Tracks whether the initial snapshot has been delivered for an output
/// endpoint configured with `send_snapshot: true`.
///
/// The first `push_output` after pipeline startup observes
/// `is_snapshot_pending() == true` and routes the call through
/// `enqueue_latest_snapshot`, which emits a full view snapshot instead of
/// the incremental delta and then calls `mark_snapshot_delivered()` to flip
/// the flag. Subsequent `push_output` calls see `false` and fall through to
/// the regular delta path.
///
/// The flag is persisted across checkpoints via
/// `CheckpointOutputEndpointMetrics::snapshot_sent`, so a pipeline that
/// already delivered its snapshot does not re-send on resume. Modifying a
/// connector across a restart drops its stats (see
/// `Controller::with_checkpoint_inner`) so `send_snapshot=true` re-fires.
#[derive(Default)]
struct OutputEndpointControl {
    /// `true` once this endpoint has delivered its initial snapshot, or
    /// initialized to `true` when `send_snapshot` was `false` at startup.
    initial_snapshot_sent: AtomicBool,
}

impl OutputEndpointControl {
    /// Construct control state for an output endpoint.
    ///
    /// * `send_snapshot` - value of the connector's `send_snapshot` flag.
    /// * `snapshot_already_sent` - state recovered from the checkpoint; `true`
    ///   when the endpoint delivered its initial snapshot before the
    ///   checkpoint was taken. Ignored for newly added or modified connectors,
    ///   which should receive a fresh snapshot when `send_snapshot` is set.
    fn new(send_snapshot: bool, snapshot_already_sent: bool) -> Self {
        Self {
            initial_snapshot_sent: AtomicBool::new(!Self::snapshot_pending_at_startup(
                send_snapshot,
                snapshot_already_sent,
            )),
        }
    }

    /// Whether an endpoint constructed from these settings starts out owing an
    /// initial snapshot.
    ///
    /// Callers that must know this before the endpoint exists (the progress
    /// counter seeding in `add_output_endpoint`) use this rather than
    /// duplicating the rule.
    fn snapshot_pending_at_startup(send_snapshot: bool, snapshot_already_sent: bool) -> bool {
        send_snapshot && !snapshot_already_sent
    }

    /// Returns true if the next `push_output` should emit a snapshot for
    /// this endpoint. Non-mutating: the transition to "delivered" happens
    /// in `mark_snapshot_delivered` after the snapshot has actually been
    /// enqueued.
    fn is_snapshot_pending(&self) -> bool {
        !self.initial_snapshot_sent.load(Ordering::Acquire)
    }

    /// Mark the snapshot as delivered. The circuit thread calls it after
    /// `enqueue_latest_snapshot` has pushed the snapshot batch, and the
    /// endpoint's thread after the endpoint has sent a snapshot from a source
    /// that the engine supplies.
    fn mark_snapshot_delivered(&self) {
        self.initial_snapshot_sent.store(true, Ordering::Release);
    }

    /// Returns true if the endpoint has delivered its initial snapshot (or
    /// did not need one). Read at checkpoint time to persist the
    /// "already sent" signal across restarts.
    fn initial_snapshot_sent(&self) -> bool {
        self.initial_snapshot_sent.load(Ordering::Acquire)
    }
}

/// Names the output endpoints whose relation the bootstrap re-emits.
///
/// The pipeline hands these endpoints output derived from records it processed
/// before the restart, so they do not start out caught up with the pipeline's
/// output. `add_output_endpoint` consults the result to seed
/// `total_processed_input_records`.
///
/// The test is on the relation, not the connector. A connector whose own
/// definition changed while its relation did not receives no re-emission and
/// stays caught up with every input processed so far, which makes this set
/// narrower than `ControllerInner::modified_output_endpoints`.
fn bootstrapped_output_endpoints(
    outputs: &BTreeMap<Cow<'static, str>, OutputEndpointConfig>,
    pipeline_diff: Option<&PipelineDiff>,
) -> HashSet<String> {
    let Some(diff) = pipeline_diff else {
        return HashSet::new();
    };

    outputs
        .iter()
        .filter(|(_, output_config)| diff.is_affected_relation(&output_config.stream))
        .map(|(endpoint_name, _)| endpoint_name.to_string())
        .collect()
}

/// Checks that the coordinator sent one URL for each of `n_hosts` hosts, so that a part of a
/// distributed output connector can reach its leader on any host.
fn check_host_urls(host_urls: &[String], n_hosts: usize) -> Result<(), ControllerError> {
    if host_urls.len() != n_hosts {
        return Err(ControllerError::invalid_transport_configuration(
            "host URLs",
            &format!(
                "the coordinator sent {} host URLs for {n_hosts} hosts",
                host_urls.len()
            ),
        ));
    }
    Ok(())
}

/// Returns each stream that is in both `recorded` and `assigned`, on different hosts, with its host
/// in each.
fn moved_output_streams<'a>(
    recorded: &'a BTreeMap<String, usize>,
    assigned: &'a BTreeMap<String, usize>,
) -> impl Iterator<Item = (&'a str, usize, usize)> {
    recorded.iter().filter_map(|(stream, &old)| {
        let new = *assigned.get(stream)?;
        (old != new).then_some((stream.as_str(), old, new))
    })
}

fn local_file_uris_refused() -> bool {
    refused_by(std::env::var(feldera_types::config::REFUSE_LOCAL_FILE_URIS_ENV).ok())
}

/// Fails closed: only unset, empty, `false` or `0` allows local paths.
fn refused_by(value: Option<String>) -> bool {
    value.is_some_and(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "" | "0" | "false"))
}

/// Checks `config`'s queue limits, then resolves its secret references and refuses local
/// paths if `refuse_local`. The error names only the property, because the value can come
/// from a secret, and names what to configure in place of the property.
///
/// A connector that sets `process` keeps its references, because its process resolves them.
/// The pipeline still refuses its literal local paths, because a process with no address runs
/// on the pipeline's host, and registers its plain credentials for redaction, because the
/// engine can report an error that quotes one.
fn resolve_connector_config(
    secrets_dir: &Path,
    endpoint_name: &str,
    config: &ConnectorConfig,
    refuse_local: bool,
    redactor: &SecretRedactor,
) -> Result<ConnectorConfig, ControllerError> {
    config
        .validate_queue_limits()
        .map_err(|e| ControllerError::invalid_queue_limits(endpoint_name, &e))?;
    if config.process.is_some() {
        config.register_plain_sensitive_values_in(redactor);
        if refuse_local {
            refuse_local_file_uris(endpoint_name, &config.transport, false)?;
        }
        return Ok(config.clone());
    }
    let resolved =
        resolve_secret_references_in_connector_config_with(secrets_dir, config, redactor)
            .map_err(|e| ControllerError::pipeline_config_parse_error(&e))?;
    if refuse_local {
        refuse_local_file_uris(endpoint_name, &resolved.transport, true)?;
    }
    Ok(resolved)
}

/// Refuses a transport that reads or writes the local filesystem of the pipeline.
///
/// # Arguments
///
/// * `endpoint_name` - The connector's name, which the error names.
/// * `transport` - The connector's transport.
/// * `resolved` - Whether `transport`'s secret references are resolved. Before they are, a
///   reference is skipped, because its value is not known.
///
/// # Returns
///
/// `Ok(())`, or an error that names the first local property and what to use instead.
fn refuse_local_file_uris(
    endpoint_name: &str,
    transport: &TransportConfig,
    resolved: bool,
) -> Result<(), ControllerError> {
    let Some((property, _)) = transport.local_file_uris(resolved).first().copied() else {
        return Ok(());
    };
    let alternative = if property == DELTA_SHARING_TOKEN_FILE {
        "'delta_sharing_bearer_token' or 'delta_sharing_token_endpoint'"
    } else {
        "an object store URL, such as 's3://bucket/path'"
    };
    Err(ControllerError::invalid_transport_configuration(
        endpoint_name,
        &format!(
            "'{property}' is on the local filesystem of the pipeline, which is not allowed (use {alternative})"
        ),
    ))
}

/// Refuses what an input connector that runs in a process of its own does not support:
/// distribution over the hosts, soft deletes, and a preprocessor, which would run in the
/// pipeline while the process parses.
///
/// # Arguments
///
/// * `endpoint_name` - The connector's name.
/// * `config` - The connector's configuration, which sets `process`.
///
/// # Returns
///
/// `Ok(())`, or an error that names the first setting refused.
fn check_process_input(
    endpoint_name: &str,
    config: &ConnectorConfig,
) -> Result<(), ControllerError> {
    let refused = [
        (config.distributed, "'distributed'"),
        (config.soft_delete, "'soft_delete'"),
        (config.preprocessor.is_some(), "'preprocessor'"),
    ];
    match refused.into_iter().find(|(set, _)| *set) {
        Some((_, refused)) => Err(ControllerError::invalid_transport_configuration(
            endpoint_name,
            &format!("an input connector that sets 'process' cannot set {refused}"),
        )),
        None => Ok(()),
    }
}

/// Refuses what an output connector that runs in a process of its own does not support:
/// what the controller does for a connector in the pipeline, between the circuit and the
/// transport, and a commit interval, which only an input's process has.
///
/// # Arguments
///
/// * `endpoint_name` - The connector's name, for the error.
/// * `config` - The connector's configuration, which sets `process`.
///
/// # Returns
///
/// The error that names the first setting refused.
fn check_process_output(
    endpoint_name: &str,
    config: &ConnectorConfig,
) -> Result<(), ControllerError> {
    let refused = [
        (config.distributed, "'distributed'"),
        (config.index.is_some(), "'index'"),
        (config.send_snapshot, "'send_snapshot'"),
        (
            config.output_buffer_config.enable_output_buffer,
            "'enable_output_buffer'",
        ),
        (config.postprocessor.is_some(), "'postprocessor'"),
        (
            config
                .process
                .as_ref()
                .is_some_and(|process| process.commit_interval.is_some()),
            "'commit_interval' in 'process'",
        ),
    ];
    match refused.into_iter().find(|(set, _)| *set) {
        Some((_, refused)) => Err(ControllerError::invalid_transport_configuration(
            endpoint_name,
            &format!("an output connector that sets 'process' cannot set {refused}"),
        )),
        None => Ok(()),
    }
}

/// Returns a copy of `input_handle` that ingests deletions as insertions.
///
/// Fails if the table has a primary key: a deletion in such a table identifies
/// a key rather than a record, so there is nothing to insert in its place.
fn soft_delete_input_handle(
    endpoint_name: &str,
    stream: &str,
    input_handle: &InputCollectionHandle,
) -> Result<InputCollectionHandle, ControllerError> {
    if let Some(primary_key) = &input_handle.schema.primary_key {
        return Err(ControllerError::invalid_soft_delete_configuration(
            endpoint_name,
            &format!(
                "table '{stream}' has a primary key ({}); soft deletes are only supported for tables without a primary key",
                primary_key.join(", ")
            ),
        ));
    }

    // A version of Feldera that predates this property drops it silently, so
    // record that it took effect: the absence of this line in the log is how an
    // operator recognizes that case.
    info!(
        "endpoint '{endpoint_name}': ingesting deletions into table '{stream}' as insertions with is_delete = true"
    );

    Ok(InputCollectionHandle::new(
        input_handle.schema.clone(),
        SoftDeleteHandle::new(input_handle.handle.fork()),
        input_handle.persistent_id.clone(),
    ))
}

impl Command {
    pub fn flush(self) {
        match self {
            Command::JsonProfile(callback) => callback(Err(ControllerError::ControllerExit)),
            Command::Checkpoint(_, callback) => {
                callback(Err(Arc::new(ControllerError::ControllerExit)))
            }
            Command::Suspend(callback) => callback(Err(Arc::new(ControllerError::ControllerExit))),
            Command::SyncCheckpoint((_, callback)) => {
                callback(Err(Arc::new(ControllerError::ControllerExit)))
            }
            Command::Rebalance(callback) => callback(Err(ControllerError::ControllerExit)),
            Command::StartCompaction(callback) => callback(Err(ControllerError::ControllerExit)),
            #[cfg(any(test, feature = "testing"))]
            Command::InjectFatalError(callback) => callback(Err(ControllerError::ControllerExit)),
        }
    }
}

/// Returns a command's reply, or [ControllerError::ControllerExit] if the reply
/// channel closed without one.
///
/// [Command::flush] answers every command the circuit thread can still see, but
/// it cannot answer one it never sees:
///
/// - A command that arrives after `flush_commands_and_requests` has run sits in
///   the channel until [CircuitThread] is dropped, which drops the command and
///   with it the callback holding the reply channel.
///
/// - A circuit thread that unwinds on a panic drops its queued commands and
///   pending checkpoint requests without flushing them at all.
///
/// Either way the caller is left holding a channel that will never produce an
/// answer, so it must report that the controller is gone. Treating it as
/// unreachable panics the waiter instead, and for `/suspend` that panic is
/// swallowed by the task it runs in, leaving the pipeline with no outcome
/// recorded at all.
fn reply_or_controller_exit<T, E>(
    reply: Result<Result<T, E>, oneshot::error::RecvError>,
) -> Result<T, E>
where
    E: From<ControllerError>,
{
    reply.unwrap_or_else(|_| Err(E::from(ControllerError::ControllerExit)))
}

/// Returns a warning if `new` has a [StepRequest::seq] that does not follow
/// the one in `last`, the previous numbered request.
///
/// The coordinator increments the number for each new numbered request, so a
/// smaller number, or the same number on a different request, is a protocol
/// error.  The same request with the same number is a retry, which is OK.
/// The host only reports the number back, so this is only a diagnostic.
fn unexpected_step_request_seq(last: Option<&StepRequest>, new: &StepRequest) -> Option<String> {
    let last = last?;
    let (last_seq, new_seq) = (last.seq?, new.seq?);
    if new_seq < last_seq {
        Some(format!(
            "coordinator sent step request seq {new_seq} after seq {last_seq}: {new:?}"
        ))
    } else if new_seq == last_seq && new != last {
        Some(format!(
            "coordinator sent step request seq {new_seq} again with a different request \
             (was {last:?}, now {new:?})"
        ))
    } else {
        None
    }
}

impl Controller {
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn weak_inner(&self) -> Weak<ControllerInner> {
        Arc::downgrade(&self.inner)
    }

    /// Returns a controller that runs the circuit of `circuit_factory` with `config`, and
    /// reports errors to `error_cb`, as an engine's tests build one.
    ///
    /// # Arguments
    ///
    /// * `circuit_factory` - builds the circuit and its catalog.
    /// * `open_storage` - opens the engine's storage that `config` names.
    /// * `config` - the pipeline's configuration.
    /// * `error_cb` - receives each error, with the tag of the endpoint that failed.
    ///
    /// # Returns
    ///
    /// The controller, or the error that kept it from starting.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_test_config(
        circuit_factory: CircuitFactory,
        open_storage: &OpenStorageFn,
        config: &PipelineConfig,
        error_cb: Box<dyn Fn(Arc<ControllerError>, Option<String>) + Send + Sync>,
    ) -> Result<Self, ControllerError> {
        let builder = ControllerBuilder::new(config, open_storage)?;
        let mut init = builder.open_latest_checkpoint()?;
        if let Some(diff) = init.pipeline_diff.as_mut() {
            diff.clear_program_diff()
        }
        init.init(None, circuit_factory, error_cb)
    }

    fn build(
        controller_init: ControllerInit,
        state: Option<Arc<ServerState>>,
        circuit_factory: CircuitFactory,
        error_cb: Box<dyn Fn(Arc<ControllerError>, Option<String>) + Send + Sync>,
    ) -> Result<Self, ControllerError> {
        let (circuit_thread_handle, inner) = {
            // A channel to communicate circuit initialization status.
            // The `circuit_factory` closure must be invoked in the context of
            // the circuit thread, because the circuit driver it returns doesn't
            // implement `Send`.  So we need this channel to communicate circuit
            // initialization status back to this thread.  On success, the worker
            // thread adds a catalog to `inner`, and returns it wrapped in an `Arc`.
            let (init_status_sender, init_status_receiver) =
                sync_channel::<Result<Arc<ControllerInner>, ControllerError>>(0);
            let handle = thread::Builder::new()
                .name("circuit-thread".to_string())
                .spawn(move || {
                    match CircuitThread::new(controller_init, state, circuit_factory, error_cb) {
                        Err(error) => {
                            let _ = init_status_sender.send(Err(error));
                            Ok(())
                        }
                        Ok(mut circuit_thread) => {
                            let run_result = catch_unwind(AssertUnwindSafe(|| {
                                circuit_thread.run(&init_status_sender)
                            }));
                            let panicked = run_result.is_err();
                            match run_result {
                                Ok(Ok(())) => (),
                                Ok(Err(error)) => {
                                    // The circuit cannot continue.  Record the
                                    // cause before `finish` terminates the
                                    // pipeline, so that `/status` reports it.
                                    let error = Arc::new(error);
                                    circuit_thread
                                        .controller
                                        .status
                                        .global_metrics
                                        .set_fatal_error(error.clone());
                                    circuit_thread.controller.error(error, None);
                                }
                                Err(_) => {
                                    // The panic hook already logged the message
                                    // and backtrace.  Without this report, the
                                    // pipeline would keep reporting `Running`.
                                    //
                                    // Before initialization completes, `build`
                                    // is still waiting on the channel and reports
                                    // the failure itself; afterward it has dropped
                                    // the receiver, so `send` fails and the error
                                    // callback is the only way out.
                                    let error = ControllerError::controller_panic();
                                    if let Err(SendError(Err(error))) =
                                        init_status_sender.send(Err(error))
                                    {
                                        circuit_thread.controller.error(error, None);
                                    }
                                }
                            }
                            let finish_result = circuit_thread.finish().inspect_err(|error| {
                                // Log the error before returning it from the
                                // thread: otherwise, only [Controller::stop]
                                // will join the thread and report the error.
                                error!("circuit thread died with error: {error}")
                            });
                            if panicked {
                                Err(ControllerError::controller_panic())
                            } else {
                                finish_result
                            }
                        }
                    }
                })
                .expect("failed to spawn circuit-thread");
            // If `recv` fails, it indicates that the circuit thread panicked
            // while constructing the circuit.
            let inner = init_status_receiver
                .recv()
                .map_err(|_| ControllerError::dbsp_panic())??;

            (Arc::new(Mutex::new(Some(handle))), inner)
        };

        Ok(Self {
            inner,
            circuit_thread_handle,
        })
    }

    pub(crate) fn last_checkpoint_sync(&self) -> LastCheckpoint {
        self.inner.last_checkpoint_sync()
    }

    /// Returns the circuit's low-level IR, or `NotImplemented` if the engine keeps none.
    pub fn lir(&self) -> Result<&LirCircuit, ControllerError> {
        self.inner
            .lir
            .as_ref()
            .map_err(|feature| ControllerError::NotImplemented(feature))
    }

    /// Connect a new input endpoint with specified name and configuration.
    ///
    /// Creates an endpoint with data transport and format specified by
    /// `config` and starts streaming data from the endpoint if the pipeline
    /// is running.
    ///
    /// # Errors
    ///
    /// The method may fail for the following reasons:
    ///
    /// * The endpoint configuration is invalid, e.g., specifies an unknown
    ///   transport or data format.
    ///
    /// * The endpoint fails to initialize, e.g., because the network address or
    ///   filename specified in the transport config is unreachable.
    pub fn connect_input(
        &self,
        endpoint_name: &str,
        config: &InputEndpointConfig,
        resume_info: Option<(JsonValue, CheckpointInputEndpointMetrics)>,
    ) -> Result<EndpointId, ControllerError> {
        debug!("Connecting input endpoint '{endpoint_name}'; config: {config:?}");
        self.inner.fail_if_bootstrapping_or_restoring()?;
        self.inner
            .connect_input(endpoint_name, config, resume_info, None)
    }

    /// Disconnect an existing input endpoint.
    ///
    /// This method is asynchronous and may return before all endpoint
    /// threads have terminated.
    pub fn disconnect_input(&self, endpoint_id: &EndpointId) {
        self.inner.disconnect_input(endpoint_id)
    }

    pub fn session_context(&self) -> Result<SessionContext, ControllerError> {
        self.inner.fail_if_restoring()?;
        Ok(self.inner.session_ctxt.clone())
    }

    /// Connect a previously instantiated input endpoint.
    ///
    /// Used to connect an endpoint instantiated manually rather than from an
    /// [`InputEndpointConfig`].
    ///
    /// # Arguments
    ///
    /// * `endpoint_name` - endpoint name unique within the pipeline.
    ///
    /// * `endpoint_config` - endpoint config.
    ///
    /// * `endpoint` - transport endpoint object.
    pub fn add_input_endpoint(
        &self,
        endpoint_name: &str,
        endpoint_config: InputEndpointConfig,
        endpoint: Box<dyn TransportInputEndpoint>,
        resume_info: Option<(JsonValue, CheckpointInputEndpointMetrics)>,
    ) -> Result<EndpointId, ControllerError> {
        self.inner.fail_if_bootstrapping_or_restoring()?;
        self.inner
            .add_input_endpoint(endpoint_name, endpoint_config, Some(endpoint), resume_info)
    }

    pub fn get_input_endpoint(&self, endpoint_name: &str) -> Option<Arc<dyn InputReader>> {
        self.inner.get_input_endpoint(endpoint_name)
    }

    /// Disconnect an existing output endpoint.
    ///
    /// This method is asynchronous and may return before all endpoint
    /// threads have terminated.
    pub fn disconnect_output(&self, endpoint_id: &EndpointId) {
        debug!("Disconnecting output endpoint {endpoint_id}");

        self.inner.disconnect_output(endpoint_id)
    }

    /// Connect a previously instantiated output endpoint.
    ///
    /// Used to connect an endpoint instantiated manually rather than from an
    /// [`OutputEndpointConfig`].
    ///
    /// # Arguments
    ///
    /// * `endpoint_name` - endpoint name unique within the pipeline.
    ///
    /// * `endpoint_config` - Endpoint config.  The transport configuration is
    ///   not used to create an endpoint since `endpoint` already exists.
    ///
    /// * `endpoint` - transport endpoint object.
    pub fn add_output_endpoint(
        &self,
        endpoint_name: &str,
        endpoint_config: &OutputEndpointConfig,
        endpoint: Box<dyn OutputEndpoint>,
        initial_statistics: Option<&CheckpointOutputEndpointMetrics>,
    ) -> Result<EndpointId, ControllerError> {
        debug!("Adding output endpoint '{endpoint_name}'; config: {endpoint_config:?}");
        self.inner.fail_if_restoring()?;

        self.inner.add_output_endpoint(
            endpoint_name,
            endpoint_config,
            Some(endpoint),
            initial_statistics,
            Arc::default(),
        )
    }

    /// Increment the number of active API connections.
    ///
    /// API connections are created dynamically via the `ingress` and `egress`
    /// REST API endpoints.
    ///
    /// Fails if the number of connections exceeds the current limit,
    /// returning the number of existing API connections.
    pub fn register_api_connection(&self) -> Result<ApiConnectionGuard, PipelineError> {
        self.inner.clone().register_api_connection()
    }

    /// Decrement the number of active API connections.
    /// Return the number of active API connections.
    pub fn num_api_connections(&self) -> u64 {
        self.inner.num_api_connections()
    }

    /// Force the circuit to perform a step even if all of its
    /// input buffers are empty or nearly empty.
    pub fn request_step(&self) {
        self.inner.request_step();
    }

    /// Change the state of all input endpoints to running.
    ///
    /// Start streaming data through all connected input endpoints.
    pub fn start(&self) {
        debug!("Starting the pipeline");

        self.inner.start();
    }

    /// Pause all input endpoints.
    ///
    /// Sends a pause command to all input endpoints.  Upon receiving the
    /// command, the endpoints must stop pushing data to the pipeline.  This
    /// method is asynchronous and may return before all endpoints have been
    /// fully paused.
    pub fn pause(&self) {
        debug!("Pausing the pipeline");
        self.inner.pause();
    }

    /// Pause specified input endpoint.
    ///
    /// Sets `paused_by_user` flag of the endpoint to `true`.
    /// This method is asynchronous and may return before the endpoint has been
    /// fully paused.
    pub fn pause_input_endpoint(&self, endpoint_name: &str) -> Result<(), ControllerError> {
        self.inner.pause_input_endpoint(endpoint_name)
    }

    // Start or resume specified input endpoint.
    //
    // Sets `paused_by_user` flag of the endpoint to `false`.
    pub fn start_input_endpoint(&self, endpoint_name: &str) -> Result<(), ControllerError> {
        self.inner.start_input_endpoint(endpoint_name)
    }

    // Returns whether the specified input endpoint is paused by the user.
    pub fn is_input_endpoint_paused(&self, endpoint_name: &str) -> Result<bool, ControllerError> {
        self.inner.is_input_endpoint_paused(endpoint_name)
    }

    pub fn input_endpoint_status(
        &self,
        endpoint_name: &str,
    ) -> Result<ExternalInputEndpointStatus, ControllerError> {
        self.inner.input_endpoint_status(endpoint_name)
    }

    /// Lookup input endpoint by name.
    pub fn input_endpoint_id_by_name(
        &self,
        endpoint_name: &str,
    ) -> Result<EndpointId, ControllerError> {
        self.inner.input_endpoint_id_by_name(endpoint_name)
    }

    /// Returns whether the controller is replaying a fault tolerance log.
    pub fn is_replaying(&self) -> bool {
        self.inner.restoring.load(Ordering::Relaxed)
    }

    pub fn output_endpoint_status(
        &self,
        endpoint_name: &str,
    ) -> Result<ExternalOutputEndpointStatus, ControllerError> {
        self.inner.output_endpoint_status(endpoint_name)
    }

    /// Pause specified output endpoint.
    ///
    /// Sets `paused_by_user` flag of the endpoint to `true`. The endpoint
    /// discards the output the circuit produces from this point on.
    ///
    /// Output the endpoint has already been handed still goes to the sink: the
    /// batch it is writing, whatever is queued for it (up to
    /// `max_queued_records`), and the contents of its output buffer, which
    /// pausing flushes. An endpoint that has already reached the backpressure
    /// threshold therefore keeps the pipeline parked until that queue drains;
    /// pausing bounds the queue rather than emptying it.
    pub fn pause_output_endpoint(&self, endpoint_name: &str) -> Result<(), ControllerError> {
        self.inner.pause_output_endpoint(endpoint_name)
    }

    /// Start or resume specified output endpoint.
    ///
    /// Sets `paused_by_user` flag of the endpoint to `false`.  Output produced
    /// while the endpoint was paused is gone; the endpoint resumes with the
    /// next output the pipeline produces.
    pub fn start_output_endpoint(&self, endpoint_name: &str) -> Result<(), ControllerError> {
        self.inner.start_output_endpoint(endpoint_name)
    }

    /// Returns whether the specified output endpoint is paused by the user.
    pub fn is_output_endpoint_paused(&self, endpoint_name: &str) -> Result<bool, ControllerError> {
        self.inner.is_output_endpoint_paused(endpoint_name)
    }

    /// Invokes a connector-specific command on an input endpoint (see
    /// [InputReader::command]).
    ///
    /// # Arguments
    ///
    /// * `endpoint_name` - The input endpoint.
    /// * `command` - The command, whose structure the connector defines.
    ///
    /// # Returns
    ///
    /// The connector's answer.  An error if the pipeline is bootstrapping or
    /// replaying its journal, if there is no such endpoint, or if the
    /// connector did not execute the command.
    pub async fn input_endpoint_command(
        &self,
        endpoint_name: &str,
        command: serde_json::Value,
    ) -> Result<serde_json::Value, ControllerError> {
        // The lookup holds no lock while the connector works on the command.
        let answer = self.inner.input_endpoint_command(endpoint_name, command)?;
        answer
            .await
            .map_err(|error| ControllerError::input_command_error(endpoint_name, error))
    }

    /// Invoke a command on the output endpoint.
    pub fn output_endpoint_command(
        &self,
        endpoint_name: &str,
        command: serde_json::Value,
    ) -> Result<serde_json::Value, ControllerError> {
        self.inner.output_endpoint_command(endpoint_name, command)
    }

    /// Returns the current controller status.
    pub fn status(&self) -> &ControllerStatus {
        &self.inner.status
    }

    /// Returns the current controller status in the form used by the external
    /// API.
    ///
    /// When `include_connector_errors` is `true`, the response carries the
    /// recent error messages stored on each endpoint. Pollers should pass
    /// `false`; the selector is intended for the support-bundle collector.
    pub fn api_status(&self, include_connector_errors: bool) -> ExternalControllerStatus {
        let (memory_pressure, memory_pressure_epoch) =
            self.inner.runtime.memory_pressure().unwrap_or_default();

        let checkpoint_activity = self.checkpoint_activity();
        let permanent_checkpoint_errors = self.permanent_checkpoint_errors();
        let disk_usage = self
            .inner
            .storage_path
            .as_deref()
            .and_then(DiskUsage::from_path);

        self.status().to_api_type(ControllerStatusContext {
            suspend_error: self.can_checkpoint(),
            checkpoint_activity,
            permanent_checkpoint_errors,
            pipeline_complete: self.pipeline_complete(),
            transaction_info: self.inner.transaction_info.lock().unwrap().clone(),
            memory_pressure,
            memory_pressure_epoch,
            disk_usage,
            include_connector_errors,
        })
    }

    /// Returns the pipeline state.
    pub fn state(&self) -> PipelineState {
        self.inner.state()
    }

    pub fn catalog(&self) -> &Arc<Box<dyn CircuitCatalog>> {
        &self.inner.catalog
    }

    /// Triggers a profiling operation in the running pipeline. `cb` will be
    /// called with the profile (in JSON format) when it is ready, probably after this
    /// function returns.
    ///
    /// The callback-based nature of this function makes it useful in
    /// asynchronous contexts.
    pub fn start_json_profile(&self, cb: JsonProfileCallbackFn) {
        self.inner.send_command(Command::JsonProfile(cb));
    }

    /// Triggers a checkpoint operation. `cb` will be called when it completes.
    ///
    /// The callback-based nature of this function makes it useful in
    /// asynchronous contexts.
    pub fn start_checkpoint(&self, cb: CheckpointCallbackFn) {
        self.inner.send_command(Command::Checkpoint(None, cb));
    }

    /// Prepares for a checkpoint operation.  The checkpoint will not actually
    /// start until it is later released with [Self::release_checkpoint].
    ///
    /// The coordinator of a multihost pipeline gives each host the same
    /// `multihost_uuid`, which the checkpoint records.
    pub fn prepare_checkpoint(&self, multihost_uuid: Option<Uuid>) {
        self.inner
            .coordination_prepare_checkpoint
            .store(true, Ordering::Release);
        self.inner
            .send_command(Command::Checkpoint(multihost_uuid, Box::new(|_| ())));
    }

    /// Returns an object for monitoring progress of [Self::prepare_checkpoint].
    pub fn checkpoint_watcher(
        &self,
    ) -> tokio::sync::watch::Receiver<Option<CheckpointCoordination>> {
        self.inner.checkpoint_receiver.clone()
    }

    /// Returns the time when the current checkpoint delay started, or `None`
    /// if no checkpoint is delayed.
    pub fn checkpoint_delay_started(&self) -> Option<Timestamp> {
        self.checkpoint_activity().delayed_since()
    }

    /// Returns the time when the current in-progress checkpoint started, or
    /// `None` if no checkpoint is in progress.
    pub fn checkpoint_started(&self) -> Option<Timestamp> {
        match self.checkpoint_activity() {
            CheckpointActivity::InProgress { started_at } => Some(started_at),
            _ => None,
        }
    }

    /// Returns the reasons why the pipeline fundamentally cannot checkpoint
    /// (e.g. storage not configured, unsupported input endpoint), or `None` if
    /// checkpointing is possible.
    pub fn permanent_checkpoint_errors(&self) -> Option<Vec<PermanentSuspendError>> {
        match self.can_checkpoint() {
            Err(SuspendError::Permanent(reasons)) => Some(reasons),
            _ => None,
        }
    }

    /// Returns the current [CheckpointActivity].
    pub fn checkpoint_activity(&self) -> CheckpointActivity {
        self.inner.checkpoint_activity.lock().unwrap().clone()
    }

    /// Returns an object for monitoring progress of transactions.
    pub fn transaction_watcher(&self) -> tokio::sync::watch::Receiver<TransactionCoordination> {
        self.inner.transaction_receiver.clone()
    }

    /// Returns a receiver for this host's floors for its synchronized input
    /// connectors (see `/coordination/input/floors`).
    pub fn input_floors_watcher(&self) -> tokio::sync::watch::Receiver<InputFloors> {
        self.inner.input_floors.subscribe()
    }

    /// Returns an object for monitoring progress of input completion.
    pub fn completion_watcher(&self) -> tokio::sync::watch::Receiver<Completion> {
        self.inner.status.completion_notifier.subscribe()
    }

    pub fn release_checkpoint(&self) {
        self.inner
            .coordination_prepare_checkpoint
            .store(false, Ordering::Release);
        self.inner.unpark_circuit();
    }

    /// Tells a host of a multihost pipeline that every host has written a
    /// checkpoint, and that `uuid` is this host's copy.  The host then deletes
    /// its checkpoints that are older than `uuid`.
    pub fn checkpoint_complete(&self, uuid: Uuid) {
        *self.inner.coordination_checkpoint_complete.lock().unwrap() = Some(uuid);
        self.inner.unpark_circuit();
    }

    pub async fn async_checkpoint(&self) -> Result<Checkpoint, Arc<ControllerError>> {
        let (sender, receiver) = oneshot::channel();
        self.start_checkpoint(Box::new(move |profile| {
            if sender.send(profile).is_err() {
                error!("checkpoint result could not be sent");
            }
        }));
        reply_or_controller_exit(receiver.await)
    }

    pub async fn async_json_profile(&self) -> Result<JsonProfileChunks, ControllerError> {
        let (sender, receiver) = oneshot::channel();
        self.start_json_profile(Box::new(move |profile| {
            if sender.send(profile).is_err() {
                error!("`/dump_json_profile` result could not be sent");
            }
        }));
        reply_or_controller_exit(receiver.await)
    }

    pub async fn async_samply_profile(
        &self,
        duration: u64,
        os_cpu: Option<&str>,
    ) -> Result<Vec<u8>, AnyError> {
        #[cfg(not(unix))]
        {
            anyhow::bail!(
                "samply is not supported on this platform; only supported on unix platforms"
            )
        }

        let err_msg = "is Samply installed and in `$PATH`? try: `curl --proto '=https' --tlsv1.2 -LsSf https://github.com/feldera/samply/releases/download/v0.13.2/samply-installer.sh | sh`".to_string();

        let version = tokio::process::Command::new("samply")
            .arg("--version")
            .output()
            .await
            .with_context(|| format!("failed to get samply version; {err_msg}"))?;

        let version = semver::Version::parse(
            String::from_utf8(version.stdout)?
                .split_whitespace()
                .nth(1)
                .unwrap_or("0.0.0"),
        )
        .with_context(|| format!("failed to parse samply version; {err_msg}"))?;

        let req = semver::VersionReq::parse(">=0.13.2").unwrap();

        if !req.matches(&version) {
            anyhow::bail!(
                "samply version is too old (found: {}, required: >= {}); {err_msg}",
                version,
                req
            );
        }

        info!(
            "collecting samply profile for the next {} seconds",
            duration
        );

        let temp = tempfile::Builder::new()
            .prefix("samply_profile_")
            .suffix(".json.gz")
            .rand_bytes(10)
            .tempfile()
            .context("failed to create tempfile to store samply profiles")?;
        let profile_file = temp
            .path()
            .to_str()
            .context("failed to convert path to samply profile to str")?;

        // Calculate a maximum memory consumption for markers.
        //
        // In experiments, a busy worker thread can emit over 1,000 markers per
        // second.  Round that up to 2,000 to allow for expansion, then
        // quadruple it to allow for other threads.  Markers past the limit are
        // dropped, so a fixed ceiling keeps many workers from using too much.
        const MAX_MARKER_MEMORY: usize = 1 << 30;
        let markers_per_second = self.layout().local_workers().len().saturating_mul(2000 * 4);
        let memory_limit = markers_per_second
            .saturating_mul(Span::BYTES)
            .saturating_mul(duration as usize)
            .min(MAX_MARKER_MEMORY);

        let capture = CaptureOptions::new()
            .with_memory_limit(Some(memory_limit))
            .start()
            .await;

        #[cfg(target_os = "macos")]
        samply_spawn::run_detached_samply_record(std::process::id(), profile_file, duration)
            .await?;

        #[cfg(all(unix, not(target_os = "macos")))]
        {
            let mut cmd = tokio::process::Command::new("samply");
            let mut child = cmd
                .args([
                    "record",
                    "-p",
                    &std::process::id().to_string(),
                    "-o",
                    profile_file,
                    "--save-only",
                    "--presymbolicate",
                ])
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .context("failed to spawn samply process")?;

            let child_pid = child.id().context("failed to get samply process id")?;

            // Workaround as samply's `--duration` flag doesn't seem to work.
            // See: https://github.com/mstange/samply/issues/716
            //
            // As the duration flag doesn't work, we have to send a SIGINT to
            // tell samply to stop recording.
            //
            // If samply returns before the specified duration, it is likely due
            // to an error, and in such cases, we want to report it immediately.
            tokio::select! {
                    _ = child.wait() => {}
                    _ = tokio::time::sleep(Duration::from_secs(duration)) => {
                        // Send SIGINT to the samply process to stop recording.
                        nix::sys::signal::kill(
                            nix::unistd::Pid::from_raw(child_pid as i32),
                            nix::sys::signal::Signal::SIGINT,
                        )
                            .context("failed to send SIGINT to samply process")?;
                    }
            }
            let output = child
                .wait_with_output()
                .await
                .context("failed when waiting for samply process")?;

            if !output.status.success() {
                anyhow::bail!(
                    "samply process failed with status: `{}`, samply stdout: `{}`, samply stderr: `{}`",
                    output.status,
                    String::from_utf8_lossy(&output.stdout).trim(),
                    String::from_utf8_lossy(&output.stderr).trim(),
                );
            }
        }

        let annotations = capture.finish();
        let buf = tokio::fs::read(profile_file)
            .await
            .with_context(|| format!("failed to read samply profile file `{profile_file}`"))?;

        if buf.is_empty() {
            anyhow::bail!(
                "samply profile is empty; no data collected; profile file: `{profile_file}`"
            );
        }

        let options = AnnotationOptions::new()
            .with_product(self.inner.status.pipeline_config.given_name.as_ref())
            .with_os_cpu(os_cpu);
        let output = match annotations.apply(&buf, options) {
            Ok(output) => output,
            Err(error) => {
                warn!("profile annotation failed ({error})");
                buf
            }
        };

        tracing::info!("collected samply profile ({} bytes)", output.len());

        Ok(output)
    }

    /// Triggers a sync checkpoint operation. `cb` will be called when it
    /// completes.
    ///
    /// The callback-based nature of this function makes it useful in
    /// asynchronous contexts.
    pub fn start_sync_checkpoint(&self, checkpoint: uuid::Uuid, cb: SyncCheckpointCallbackFn) {
        self.inner
            .send_command(Command::SyncCheckpoint((checkpoint, cb)));
    }

    pub async fn async_sync_checkpoint(
        &self,
        checkpoint: uuid::Uuid,
    ) -> Result<(), Arc<ControllerError>> {
        let (sender, receiver) = oneshot::channel();
        self.start_sync_checkpoint(
            checkpoint,
            Box::new(move |result| {
                if sender.send(result).is_err() {
                    error!("sync_checkpoint result could not be sent");
                }
            }),
        );
        reply_or_controller_exit(receiver.await)
    }

    /// Checkpoints the pipeline.
    ///
    /// This is a blocking wrapper around [Self::start_checkpoint].
    pub fn checkpoint(&self) -> Result<Checkpoint, Arc<ControllerError>> {
        let (sender, receiver) = oneshot::channel();
        self.start_checkpoint(Box::new(move |result| {
            let _ = sender.send(result);
        }));
        reply_or_controller_exit(receiver.blocking_recv())
    }

    /// Triggers a suspend operation. `cb` will be called when it completes.
    ///
    /// The callback-based nature of this function makes it useful in
    /// asynchronous contexts.
    pub fn start_suspend(&self, cb: SuspendCallbackFn) {
        self.inner.send_command(Command::Suspend(cb));
    }

    /// Suspends the pipeline.
    ///
    /// This is a blocking wrapper around [Self::start_suspend].
    pub fn suspend(&self) -> Result<(), Arc<ControllerError>> {
        let (sender, receiver) = oneshot::channel();
        self.start_suspend(Box::new(move |result| {
            let _ = sender.send(result);
        }));
        reply_or_controller_exit(receiver.blocking_recv())
    }

    pub async fn async_suspend(&self) -> Result<(), Arc<ControllerError>> {
        let (sender, receiver) = oneshot::channel();
        self.start_suspend(Box::new(move |suspend| {
            if sender.send(suspend).is_err() {
                error!("suspend result could not be sent");
            }
        }));
        reply_or_controller_exit(receiver.await)
    }

    /// Returns whether this pipeline supports checkpointing.  The result can
    /// change over time; see [SuspendError] for details.
    pub fn can_checkpoint(&self) -> Result<(), SuspendError> {
        self.inner.can_checkpoint()
    }

    /// Initiate controller termination, but don't block waiting for it to finish.
    /// Can be used inside callbacks invoked by the controller without risking a deadlock.
    pub fn initiate_stop(&self) {
        self.inner.stop();
    }

    /// Terminate the controller, stop all input endpoints and destroy the
    /// circuit.
    pub fn stop(self) -> Result<(), ControllerError> {
        debug!("Stopping the circuit");

        self.initiate_stop();
        let circuit_result = match self.circuit_thread_handle.lock().unwrap().take() {
            Some(handle) => wait_for_circuit_stop(handle)
                .map_err(|_| ControllerError::controller_panic())
                .and_then(|result| result),
            None => Ok(()),
        };
        // Cleanup can call back into the controller, so hold no status lock
        // while waiting. Finish it even if the circuit panicked.
        //
        // The completions run on TOKIO already, so wait with a plain executor:
        // `TOKIO.block_on` panics when the caller is itself inside a runtime.
        let completions = mem::take(&mut *self.inner.input_completions.lock().unwrap());
        futures::executor::block_on(async {
            for completion in completions {
                let _ = completion.await;
            }
        });
        // In case the circuit thread did not get to clear them.
        self.inner.status.clear_stopped_inputs();
        circuit_result
    }

    /// A token that is cancelled when the pipeline goes down.
    ///
    /// Hand this to an output endpoint that waits on something outside the
    /// pipeline, so that it can stop waiting when the pipeline goes down.  See
    /// `ControllerInner::shutdown_token`.
    pub fn shutdown_token(&self) -> &CancellationToken {
        self.inner.shutdown_token()
    }

    pub fn start_transaction(&self) -> Result<StartTransactionResponse, ControllerError> {
        self.inner.fail_if_bootstrapping_or_restoring()?;

        let transaction_id = self.inner.start_transaction_from_api()?;
        Ok(StartTransactionResponse::new(transaction_id))
    }

    /// Starts to commit the transaction that the API started.  With
    /// [`TransactionToCommit::Id`], commits only that transaction, and
    /// succeeds without doing anything if this function already committed it.
    pub fn start_commit_transaction(
        &self,
        transaction: TransactionToCommit,
    ) -> Result<(), ControllerError> {
        self.inner.fail_if_bootstrapping_or_restoring()?;

        self.inner.start_commit_transaction_from_api(transaction)
    }

    pub async fn async_stop(self) -> Result<(), ControllerError> {
        spawn_blocking(|| self.stop()).await.unwrap()
    }

    /// Check whether the pipeline has processed all input data to completion.
    ///
    /// Returns `true` when the following conditions are satisfied:
    ///
    /// * All input endpoints have signalled end-of-input.
    /// * All input records received from all endpoints have been processed by
    ///   the circuit.
    /// * All output records have been sent to respective output transport
    ///   endpoints.
    ///
    /// Note that, depending on the type and configuration of the output
    /// transport, this may not guarantee that all output records have been
    /// written to a persistent storage or delivered to the recipient.
    pub fn pipeline_complete(&self) -> bool {
        self.inner.status.pipeline_complete()
    }

    pub fn write_metrics<F>(
        &self,
        metrics: &mut MetricsWriter<F>,
        labels: &LabelStack,
        status: &ControllerStatus,
    ) where
        F: MetricsFormatter,
    {
        let engine = self.inner.runtime.metrics();
        metrics.process_metrics(labels);

        metrics.counter(
            "process_panics_total",
            "Number of times the process has panicked.  Panics do not necessarily indicate a bug or a crash but they can indicate that it is worth examining the log for details.",
            labels,
            &N_PANICS,
        );
        metrics.gauge(
            "records_input_buffered",
            "Total amount of data currently buffered by all endpoints, in records.",
            labels,
            status.num_buffered_input_records(),
        );
        metrics.gauge(
            "records_input_buffered_bytes",
            "Total amount of data currently buffered by all endpoints, in bytes.",
            labels,
            status.num_buffered_input_bytes(),
        );
        metrics.counter(
            "records_input_total",
            "Total amount of data received from all connectors, in records.",
            labels,
            status.num_total_input_records(),
        );
        metrics.counter(
            "records_input_bytes_total",
            "Total amount of data received from all connectors, in bytes.",
            labels,
            status.num_total_input_bytes(),
        );
        metrics.counter(
            "records_processed_total",
            "Total amount of input processed by the pipeline, in records.",
            labels,
            status.num_total_processed_records(),
        );
        metrics.counter(
            "records_processed_bytes_total",
            "Total amount of input processed by the pipeline, in bytes.",
            labels,
            status.num_total_processed_bytes(),
        );
        metrics.counter(
            "pipeline_complete",
            "Transitions from 0 to 1 when pipeline completes.",
            labels,
            self.pipeline_complete() as u8,
        );
        metrics.counter(
            "records_late_total",
            "Number of records dropped due to LATENESS annotations.",
            labels,
            engine.late_records,
        );
        metrics.counter(
            "compaction_stall_duration_seconds",
            "Time in seconds a worker was stalled waiting for more merges to complete.",
            labels,
            engine.compaction_stall_nanoseconds as f64 / 1_000_000_000.0,
        );
        metrics.counter(
            "output_stall_seconds_total",
            "Time in seconds that the pipeline was stalled because one or more output connectors' output buffers were full.\n\nThis value is greater than or equal to `output_stall_seconds`.",
            labels,
            status.global_metrics.total_output_stall_duration().as_secs_f64());
        metrics.gauge(
            "output_stall_seconds",
            "If the pipeline is currently stalled because one or more output connectors' output buffers were full, this is the time in seconds for which it has been stalled.\n\nIf the pipeline is not currently stalled, this is zero.\n\nIf this is nonzero, then the output connectors causing the stall are among those whose `output_connector_queued_records` is greater than or equal to the configured maximum (which defaults to 1,000,000).  A connector stalls the pipeline only if these records are in two or more non-empty batches, so a connector over the maximum with one large batch does not cause a stall.",
            labels,
            status.global_metrics.current_output_stall_duration().as_secs_f64());
        metrics.counter(
            "files_created_total",
            "Total number of files created.",
            labels,
            engine.files_created,
        );
        metrics.counter(
            "files_deleted_total",
            "Total number of files deleted.",
            labels,
            engine.files_deleted,
        );
        metrics.counter(
            "files_synced_total",
            "Total number of files fsynced to stable storage individually.",
            labels,
            engine.files_synced,
        );
        metrics.gauge(
            "files_open",
            "Number of data files in storage that the pipeline has open. Each one uses a file descriptor. Storage also uses a few file descriptors that this does not count, such as its lock file.",
            labels,
            engine.files_open,
        );
        metrics.counter(
            "dbsp_steps_total",
            "Total number of DBSP steps executed.",
            labels,
            engine.steps,
        );
        metrics.counter(
            "dbsp_runtime_elapsed_seconds_total",
            "Time elapsed while the pipeline is executing a step, multiplied by the number of foreground and background threads, in seconds.",
            labels,
            status
                .global_metrics
                .runtime_elapsed_msecs
                .load(Ordering::Relaxed) as f64
                / 1000.0,
        );
        metrics.histogram(
            "dbsp_step_latency_seconds",
            "Latency of DBSP steps over the last 60 seconds or 1000 steps, whichever is less, in seconds",
            labels,
            &HistogramDiv::new(engine.step_latency_microseconds, 1_000_000.0));
        metrics.histogram(
            "dbsp_operator_checkpoint_latency_seconds",
            "The time that individual operator checkpoint operations delayed the pipeline, in seconds. (Because checkpoints run in parallel across workers, these will add up to more than `feldera_checkpoint_delay_seconds`.)",
            labels,
            &HistogramDiv::new(engine.operator_checkpoint_latency_microseconds, 1_000_000.0),
        );

        metrics.histogram(
            "feldera_checkpoint_runtime_seconds",
            "Time to run checkpoint operations, in seconds, including time that the pipeline could continue executing along with the checkpoint.",
            labels,
            &HistogramDiv::new(CHECKPOINT_RUNTIME.snapshot(), 1_000_000.0),
        );
        metrics.histogram(
            "feldera_checkpoint_delay_seconds",
            "Sub-duration of `feldera_checkpoint_runtime_seconds` during which pipeline execution was blocked.",
            labels,
            &HistogramDiv::new(CHECKPOINT_DELAY.snapshot(), 1_000_000.0),
        );
        metrics.histogram(
            "feldera_checkpoint_written_bytes",
            "Amount of data written to storage during checkpoints, in bytes.",
            labels,
            &HistogramDiv::new(CHECKPOINT_WRITTEN_MEGABYTES.snapshot(), 1.0 / 1_000_000.0),
        );
        metrics.counter(
            "feldera_checkpoint_records_processed_total",
            "Total number of records that had processed when the most recent checkpoint successfully committed.",
            labels,
            &CHECKPOINT_PROCESSED_RECORDS,
        );
        metrics.counter(
            "pipeline_start_time_seconds",
            "Start time of the pipeline in seconds since the Unix epoch.\n\nThis will be earlier than `process_start_time_seconds` if the pipeline resumed from a checkpoint.  This will be zero if the pipeline resumed from a checkpoint produced by a pipeline too old to record its start time.",
            labels,
            status.global_metrics.initial_start_time,
        );

        metrics.gauge(
            "storage_usage_bytes",
            "The number of bytes of storage currently in use",
            labels,
            &status.global_metrics.storage_bytes,
        );

        if let Some(runtime) = &engine.runtime {
            metrics.gauge(
                "storage_cache_usage_bytes",
                "The number of bytes of memory currently in use for caching data on storage.",
                labels,
                runtime.cache_used_bytes,
            );
            metrics.counter(
                "storage_cache_usage_limit_bytes_total",
                "The limit for the number of bytes of memory for caching data on storage.",
                labels,
                runtime.cache_limit_bytes,
            );

            write_fbuf_slab_metrics(metrics, labels, &runtime.fbuf_slabs);

            metrics.gauge(
                "max_rss_bytes",
                "Memory limit in bytes: the configured limit or the memory available to the process, whichever is smaller, minus memory reserved for other components. A value of 0 means there is no limit.",
                labels,
                runtime.max_rss_bytes.unwrap_or(0),
            );
            metrics.gauge(
                "memory_pressure",
                "Current memory pressure level in [0..3]: low=0, moderate=1, high=2, critical=3.",
                labels,
                runtime.memory_pressure as u8,
            );
            metrics.gauge(
                "memory_pressure_epoch",
                "Monotonic counter incremented whenever memory pressure transitions to high/critical.",
                labels,
                runtime.memory_pressure_epoch,
            );
            if let Some(max_modules) = runtime.bloom_filter_max_modules {
                metrics.gauge(
                    "bloom_filter_max_modules",
                    "Max number of Bloom filter modules a filter of 64 KiB or more may keep, from 0 (no filter) to 4. Lowered under high memory pressure. Only reported when the experimental adaptive_bloom_filter dev tweak is on.",
                    labels,
                    max_modules,
                );
            }
            metrics.gauge(
                "bloom_filter_memory_bytes",
                "Bytes of Bloom filter modules held in memory, for all filters. This value does not include modules that open cursors still hold after an eviction.",
                labels,
                runtime.bloom_filter_memory_bytes,
            );
            metrics.gauge(
                "bloom_filter_storage_bytes",
                "Bytes of Bloom filters in files on storage, with every module, for the batches that the pipeline holds open. Evictions and restores do not change this value.",
                labels,
                runtime.bloom_filter_storage_bytes,
            );
        }

        metrics.counter(
            "storage_byte_seconds_total",
            "Storage usage integrated over time during this run of the pipeline, in bytes × seconds.",
            labels,
            status
                .global_metrics
                .storage_mb_secs
                .load(Ordering::Relaxed) as f64
                * (1024.0 * 1024.0),
        );
        metrics.histogram(
            "storage_read_latency_seconds",
            "Read latency for storage blocks in seconds",
            labels,
            &HistogramDiv::new(READ_LATENCY_MICROSECONDS.snapshot(), 1_000_000.0),
        );
        metrics.histogram(
            "storage_write_latency_seconds",
            "Latency in seconds of writes to storage, each of which carries one or more blocks.",
            labels,
            &HistogramDiv::new(WRITE_LATENCY_MICROSECONDS.snapshot(), 1_000_000.0),
        );
        metrics.histogram(
            "storage_sync_latency_seconds",
            "Latency in seconds of syncing one file to stable storage.",
            labels,
            &HistogramDiv::new(SYNC_LATENCY_MICROSECONDS.snapshot(), 1_000_000.0),
        );
        metrics.histogram(
            "storage_commit_all_latency_seconds",
            "Latency in seconds of making a checkpoint's files durable, counting the whole operation however the backend performs it.",
            labels,
            &HistogramDiv::new(COMMIT_ALL_LATENCY_MICROSECONDS.snapshot(), 1_000_000.0),
        );

        metrics.histogram(
            "storage_read_block_bytes",
            "Sizes in bytes of blocks read from storage.",
            labels,
            &READ_BLOCKS_BYTES.snapshot(),
        );
        metrics.histogram(
            "storage_write_block_bytes",
            "Sizes in bytes of writes to storage, each of which carries one or more blocks.",
            labels,
            &WRITE_BLOCKS_BYTES.snapshot(),
        );

        metrics.histogram(
            "checkpoint_sync_push_transferred_bytes",
            "Bytes transferred when pushing a checkpoint.",
            labels,
            &CHECKPOINT_SYNC_PUSH_TRANSFERRED_BYTES.snapshot(),
        );
        metrics.histogram(
            "checkpoint_sync_pull_transferred_bytes",
            "Bytes transferred when pulling a checkpoint.",
            labels,
            &CHECKPOINT_SYNC_PULL_TRANSFERRED_BYTES.snapshot(),
        );
        metrics.histogram(
            "checkpoint_sync_push_duration_seconds",
            "Time taken to push a checkpoint to object store in seconds.",
            labels,
            &CHECKPOINT_SYNC_PUSH_DURATION_SECONDS.snapshot(),
        );
        metrics.histogram(
            "checkpoint_sync_pull_duration_seconds",
            "Time taken to pull a checkpoint from object store in seconds.",
            labels,
            &CHECKPOINT_SYNC_PULL_DURATION_SECONDS.snapshot(),
        );
        metrics.histogram(
            "checkpoint_sync_push_transfer_speed_bytes_per_second",
            "Transfer speed when pushing a checkpoint, in bytes per second.",
            labels,
            &CHECKPOINT_SYNC_PUSH_TRANSFER_SPEED.snapshot(),
        );
        metrics.histogram(
            "checkpoint_sync_pull_transfer_speed_bytes_per_second",
            "Transfer speed when pulling a checkpoint, in bytes per second.",
            labels,
            &CHECKPOINT_SYNC_PULL_TRANSFER_SPEED.snapshot(),
        );
        metrics.counter(
            "checkpoint_sync_push_success",
            "Number of checkpoints pushed successfully.",
            labels,
            &CHECKPOINT_SYNC_PUSH_SUCCESS,
        );
        metrics.counter(
            "checkpoint_sync_push_failures",
            "Number of failures when pushing a checkpoint.",
            labels,
            &CHECKPOINT_SYNC_PUSH_FAILURES,
        );
        metrics.counter(
            "checkpoint_sync_pull_success",
            "Number of checkpoints pulled successfully.",
            labels,
            &CHECKPOINT_SYNC_PULL_SUCCESS,
        );
        metrics.counter(
            "checkpoint_sync_pull_failures",
            "Number of failures when pulling a checkpoint.",
            labels,
            &CHECKPOINT_SYNC_PULL_FAILURES,
        );

        metrics.gauge(
            "transaction_state",
            "0 when no transaction is active, 1 when a transaction has started, 2 while a transaction is committing.",
            labels,
            match self.inner.get_transaction_state() {
                TransactionState::None => 0,
                TransactionState::Started { .. } => 1,
                TransactionState::Committing { .. } => 2,
            }
        );
        let commit_progress = self
            .inner
            .status
            .global_metrics
            .commit_progress
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_default();
        metrics.gauge(
            "transaction_completed_operators",
            "Number of operators that have been fully flushed while the current transaction is committing.  This is 0 if no transaction is active, or if a transaction is running but has not yet started committing.",
            labels,
            commit_progress.completed
        );
        metrics.gauge(
            "transaction_in_progress_operators",
            "Number of operators that are currently being flushed while the current transaction is committing.  This is 0 if no transaction is active, or if a transaction is running but has not yet started committing.",
            labels,
            commit_progress.in_progress
        );
        metrics.gauge(
            "transaction_remaining_operators",
            "Number of operators that have not started flushing while the current transaction is committing.  This is 0 if no transaction is active, or if a transaction is running but has not yet started committing.",
            labels,
            commit_progress.remaining
        );
        metrics.histogram(
            "transaction_ingest_seconds",
            "Transaction ingestion time, that is, from transaction start to start of commit.",
            labels,
            &HistogramDiv::new(TRANSACTION_INGEST_TIME_MICROSECONDS.snapshot(), 1_000_000.0),
        );
        metrics.histogram(
            "transaction_commit_seconds",
            "Transaction commit time, that is, from starting commit to finishing commit.",
            labels,
            &HistogramDiv::new(TRANSACTION_COMMIT_TIME_MICROSECONDS.snapshot(), 1_000_000.0),
        );

        fn write_input_metric<F, M, T>(
            metrics: &mut MetricsWriter<F>,
            labels: &LabelStack,
            status: &ControllerStatus,
            name: &str,
            help: &str,
            value_type: ValueType,
            func: M,
        ) where
            F: MetricsFormatter,
            M: Fn(&InputEndpointStatus) -> T,
            T: Value,
        {
            metrics.values(name, help, value_type, |w| {
                for input in status.input_status().values() {
                    w.write_value(&labels.with("endpoint", &input.endpoint_name), func(input));
                }
            });
        }
        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_bytes_total",
            "Total number of bytes received by an input connector.",
            ValueType::Counter,
            |s| s.metrics.total_bytes.load(Ordering::Relaxed),
        );
        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_records_total",
            "Total number of records received by an input connector.",
            ValueType::Counter,
            |m| m.metrics.total_records.load(Ordering::Relaxed),
        );
        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_buffered_records",
            "Amount of data currently buffered by an input connector, in records.",
            ValueType::Gauge,
            |s| s.metrics.buffered_records.load(Ordering::Relaxed),
        );
        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_buffered_records_bytes",
            "Amount of data currently buffered by an input connector, in bytes.",
            ValueType::Gauge,
            |s| s.metrics.buffered_bytes.load(Ordering::Relaxed),
        );
        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_latest_batch_records",
            "Number of records in the most recent non-empty batch that an input connector gave to the circuit.",
            ValueType::Gauge,
            |s| s.metrics.latest_batch_records.load(Ordering::Relaxed),
        );
        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_latest_batch_bytes",
            "Number of bytes in the most recent non-empty batch that an input connector gave to the circuit.",
            ValueType::Gauge,
            |s| s.metrics.latest_batch_bytes.load(Ordering::Relaxed),
        );
        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_errors_transport_total",
            "Total number of errors encountered by the input connector at the transport layer.",
            ValueType::Counter,
            |s| s.metrics.num_transport_errors.load(Ordering::Relaxed),
        );
        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_errors_parse_total",
            "Total number of errors encountered parsing records received by the input connector.",
            ValueType::Counter,
            |s| s.metrics.num_parse_errors.load(Ordering::Relaxed),
        );
        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_extra_memory_bytes",
            "Additional memory used by an input connector beyond that used for buffered records.",
            ValueType::Gauge,
            |s| s.reader.as_ref().map_or(0, |reader| reader.memory()),
        );

        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_running",
            "Whether the input connector is running (1) or paused by the user (0).",
            ValueType::Gauge,
            |s| !s.is_paused_by_user(),
        );

        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_barrier",
            "Whether the input connector is currently a barrier for checkpointing/suspend (1 for true, 0 for false).",
            ValueType::Gauge,
            |s| s.is_barrier(),
        );

        write_input_metric(
            metrics,
            labels,
            status,
            "input_connector_end_of_input",
            "Whether the input connector has reached end of input (1 for true, 0 for false).",
            ValueType::Gauge,
            |s| s.metrics.end_of_input.load(Ordering::Relaxed),
        );

        fn write_input_histogram<F, M>(
            metrics: &mut MetricsWriter<F>,
            labels: &LabelStack,
            status: &ControllerStatus,
            name: &str,
            help: &str,
            func: M,
        ) where
            F: MetricsFormatter,
            M: Fn(&InputEndpointMetrics) -> HistogramDiv<ExponentialHistogramSnapshot>,
        {
            metrics.histograms(name, help, |w| {
                for input in status.input_status().values() {
                    w.write_histogram(
                        &labels.with("endpoint", &input.endpoint_name),
                        &func(&input.metrics),
                    );
                }
            });
        }

        write_input_histogram(
            metrics,
            labels,
            status,
            "input_connector_processing_latency_seconds",
            "Time between when the connector receives new data and when the pipeline processes this data and computes output updates, over the last 600 seconds or 10,000 samples.",
            |m| {
                HistogramDiv::new(
                    m.processing_latency_micros_histogram
                        .lock()
                        .unwrap()
                        .snapshot(),
                    1_000_000.0,
                )
            },
        );

        write_input_histogram(
            metrics,
            labels,
            status,
            "input_connector_completion_latency_seconds",
            "Time between when the connector receives new data and when the pipeline processes this data, computes output updates, and sends these updates to all output connectors, over the last 600 seconds or 10,000 samples.",
            |m| {
                HistogramDiv::new(
                    m.completion_latency_micros_histogram
                        .lock()
                        .unwrap()
                        .snapshot(),
                    1_000_000.0,
                )
            },
        );

        // Export connector-specific (custom) metrics.
        write_custom_metrics(status, metrics, labels);

        fn write_output_metric<F, M>(
            metrics: &mut MetricsWriter<F>,
            labels: &LabelStack,
            status: &ControllerStatus,
            name: &str,
            help: &str,
            value_type: ValueType,
            func: M,
        ) where
            F: MetricsFormatter,
            M: Fn(&OutputEndpointMetrics) -> &AtomicU64,
        {
            metrics.values(name, help, value_type, |w| {
                for output in status.output_status().values() {
                    w.write_value(
                        &labels.with("endpoint", &output.endpoint_name),
                        func(&output.metrics),
                    );
                }
            });
        }
        write_output_metric(
            metrics,
            labels,
            status,
            "output_connector_bytes_total",
            "Total number of bytes of records sent by the output connector.",
            ValueType::Counter,
            |m| &m.transmitted_bytes,
        );
        write_output_metric(
            metrics,
            labels,
            status,
            "output_connector_records_total",
            "Total number of records sent by the output connector.",
            ValueType::Counter,
            |m| &m.transmitted_records,
        );
        write_output_metric(
            metrics,
            labels,
            status,
            "output_connector_buffered_records",
            "Number of records currently buffered by the output connector.",
            ValueType::Gauge,
            |m| &m.buffered_records,
        );
        write_output_metric(
            metrics,
            labels,
            status,
            "output_buffered_batches",
            "Number of batches of records currently buffered by the output connector.",
            ValueType::Gauge,
            |m| &m.buffered_batches,
        );
        write_output_metric(
            metrics,
            labels,
            status,
            "output_connector_queued_records",
            "Number of records currently queued by the output connector.",
            ValueType::Gauge,
            |m| &m.queued_records,
        );
        write_output_metric(
            metrics,
            labels,
            status,
            "output_connector_queued_batches",
            "Number of batches of records currently queued by the output connector.",
            ValueType::Gauge,
            |m| &m.queued_batches,
        );
        write_output_metric(
            metrics,
            labels,
            status,
            "output_connector_errors_transport_total",
            "Total number of errors encountered at the transport layer sending records.",
            ValueType::Counter,
            |m| &m.num_transport_errors,
        );
        write_output_metric(
            metrics,
            labels,
            status,
            "output_connector_errors_encode_total",
            "Total number of errors encountered encoding records to send.",
            ValueType::Counter,
            |m| &m.num_encode_errors,
        );
        write_output_metric(
            metrics,
            labels,
            status,
            "output_connector_extra_memory_bytes",
            "Additional memory used by an output connector beyond that used for buffered records.",
            ValueType::Gauge,
            |m| &m.memory,
        );

        // batch_records_written is Option<Arc<AtomicU64>> (only present for
        // connectors that support it), so it can't use write_output_metric.
        metrics.values(
            "output_connector_batch_records_written",
            "Number of records written so far in the current output batch. The count resets to 0 after commit. The count can drop, and can be 0, while the batch is still in progress: a connector can take the records of a failed write attempt out of the count.",
            ValueType::Gauge,
            |w| {
                for output in status.output_status().values() {
                    if let Some(counter) = &output.metrics.batch_records_written {
                        w.write_value(
                            &labels.with("endpoint", &output.endpoint_name),
                            counter.as_ref(),
                        );
                    }
                }
            },
        );

        metrics.counter(
            "multihost_exchange_messages_received_total",
            "Number of exchange messages received from other hosts.",
            labels,
            engine.exchange_messages_received,
        );
        metrics.counter(
            "multihost_duplicate_exchange_messages_received_total",
            "The subset of `multihost_exchange_messages_received_total` that were duplicates.  Duplicates occur when a connection between hosts drops and is reestablished.  In a healthy pipeline, this value should be zero or a tiny fraction of `multihost_exchange_messages_received_total`.",
            labels,
            engine.duplicate_exchange_messages_received,
        );
    }

    /// Execute a SQL query over materialized tables and views;
    /// return result as a text table.
    pub async fn execute_query_text(&self, query: &str) -> Result<String, AnyError> {
        Ok(pretty_format_batches(
            execute_sql(self, query)
                .await?
                .collect()
                .await
                .map_err(|e| anyhow!("error executing query '{query}': {e}"))?
                .as_slice(),
        )
        .map_err(|e| anyhow!("error formatting result of query '{query}': {e}"))?
        .to_string())
    }

    /// Like execute_query_text, but can run outside of async runtime.
    pub fn execute_query_text_sync(&self, query: &str) -> Result<String, AnyError> {
        TOKIO.block_on(async { self.execute_query_text(query).await })
    }

    /// Generate a completion token for the specified endpoint.
    ///
    /// A completion token is a bookmark that identifies the current set of records ingested
    /// by the endpoint, including records buffered in its input queue. It can be passed to
    /// `completion_status` to determine whether all these records have been processed to
    /// completion.
    pub fn completion_token(
        &self,
        endpoint_name: &str,
    ) -> Result<CompletionToken, ControllerError> {
        let endpoint_id = self.input_endpoint_id_by_name(endpoint_name)?;

        self.status().completion_token(endpoint_name, endpoint_id)
    }

    /// Check whether all records identified by the completion token
    /// have been fully processed by the pipeline.
    ///
    /// Returns `None` if the token is definitely incomplete, `Some(step)` if it
    /// is complete once `GlobalControllerMetrics::completed_steps` reaches
    /// `step`, or an error if the token is invalid.
    pub fn completion_status(
        &self,
        token: &CompletionToken,
    ) -> Result<Option<Step>, ControllerError> {
        self.status().completion_status(token)
    }

    /// Test-only: makes the circuit thread fail a circuit command with an
    /// error that kills the circuit from that thread.
    #[cfg(any(test, feature = "testing"))]
    pub fn inject_fatal_error(&self) -> Result<(), ControllerError> {
        let (sender, receiver) = oneshot::channel();
        self.inner
            .send_command(Command::InjectFatalError(Box::new(move |result| {
                let _ = sender.send(result);
            })));
        reply_or_controller_exit(receiver.blocking_recv())
    }

    pub async fn rebalance(&self) -> Result<(), ControllerError> {
        let (sender, receiver) = oneshot::channel();
        // The callback requests the step, so the step also happens when the caller stops
        // waiting for the reply (for example, the HTTP client disconnects).
        let inner = self.inner.clone();
        self.inner
            .send_command(Command::Rebalance(Box::new(move |result| {
                if result.is_ok() {
                    inner.request_step();
                }
                if sender.send(result).is_err() {
                    error!("`/rebalance` result could not be sent");
                }
            })));
        reply_or_controller_exit(receiver.await)
    }

    /// Applies a resize. The new `memory_max` becomes the memory budget, or
    /// caps it when `max_rss` sets it. Without `memory_max`, nothing changes.
    pub fn apply_dynamic_config(&self, config: DynamicConfig) {
        let Some(memory_max) = config.resources.memory_max else {
            return;
        };
        let mut global = self.inner.status.pipeline_config.global.clone();
        global.resources.memory_max = Some(memory_max);
        self.inner.runtime.set_memory_limit(
            global.effective_memory().map(ConfigSize::as_bytes),
            Some(memory_max.as_bytes()),
        );
        *self.inner.memory_max.lock().unwrap() = Some(memory_max);
    }

    /// Returns the `memory_max` the pipeline last received.
    pub fn memory_max(&self) -> Option<ConfigSize> {
        *self.inner.memory_max.lock().unwrap()
    }

    pub async fn start_compaction(&self) -> Result<(), ControllerError> {
        let (sender, receiver) = oneshot::channel();
        self.inner
            .send_command(Command::StartCompaction(Box::new(move |result| {
                if sender.send(result).is_err() {
                    error!("`/start_compaction` result could not be sent");
                }
            })));
        self.inner.circuit_thread_unparker.unpark();
        reply_or_controller_exit(receiver.await)?;
        Ok(())
    }

    /// Returns an object for monitoring the step that the controller has
    /// completed.
    pub fn step_watcher(&self) -> tokio::sync::watch::Receiver<StepStatus> {
        self.inner.step_receiver.clone()
    }

    pub fn set_coordination_request(&self, coordination_request: StepRequest) {
        if coordination_request.seq.is_some() {
            let mut last = self.inner.last_numbered_step_request.lock().unwrap();
            if let Some(warning) = unexpected_step_request_seq(last.as_ref(), &coordination_request)
            {
                // The requests hold input floors, which can be values of a timestamp column.
                warn!(
                    "coordinator sent an unexpected step request: seq {:?} after seq {:?}; the requests are in the log at the debug level",
                    coordination_request.seq,
                    last.as_ref().and_then(|last| last.seq)
                );
                log_debug_data!(tracing, "{warning}");
            }
            *last = Some(coordination_request.clone());
        }
        self.inner
            .transaction_info
            .lock()
            .unwrap()
            .set_coordinator_transaction(&coordination_request);
        self.inner
            .set_input_floors(&coordination_request.input_floors);
        *self.inner.coordination_request.lock().unwrap() = Some(coordination_request);
        self.inner.unpark_circuit();
    }

    pub async fn consistent_snapshot(&self, step: Step) -> Option<ConsistentSnapshot> {
        self.inner.trace_snapshots.lock().await.get(&step).cloned()
    }

    /// Steps for which an ad-hoc-query snapshot is currently retained, in
    /// ascending order. Used for diagnostics when a requested step's snapshot
    /// has already been evicted.
    pub async fn available_snapshot_steps(&self) -> Vec<Step> {
        self.inner
            .trace_snapshots
            .lock()
            .await
            .keys()
            .copied()
            .collect()
    }

    pub async fn latest_consistent_snapshot(&self) -> Option<ConsistentSnapshot> {
        self.inner
            .trace_snapshots
            .lock()
            .await
            .last_key_value()
            .map(|(_step, snapshot)| snapshot.clone())
    }

    /// See [ControllerInner::input_choices].
    pub fn input_choices(&self) -> BTreeMap<String, JsonValue> {
        self.inner.input_choices()
    }

    /// See [ControllerStatus::incomplete_labels].
    pub fn incomplete_labels(&self) -> HashSet<String> {
        self.inner.status.incomplete_labels()
    }

    pub fn input_completion_notify(&self) -> Arc<Notify> {
        self.inner.input_completion_notify.clone()
    }

    pub fn adhoc_catalog(&self) -> AdHocCatalog {
        let mut tables = Vec::new();
        for (name, clh) in self.inner.catalog.output_iter() {
            tables.push(coordination::AdHocTable {
                name: name.clone(),
                materialized: clh.integrate_handle.is_some(),
                indexed: clh.is_indexed(),
                schema: Schema::new(relation_to_arrow_fields(
                    &clh.value_schema.fields,
                    ArrowSchemaOptions::new(false),
                )),
                table_type: if self.inner.catalog.input_collection_handle(name).is_some() {
                    AdHocTableType::Table
                } else {
                    AdHocTableType::View
                },
            });
        }
        AdHocCatalog { tables }
    }

    pub fn adhoc_table(&self, name: &SqlIdentifier) -> Option<Arc<AdHocTable>> {
        self.inner.adhoc_tables.get(name).cloned()
    }

    pub fn layout(&self) -> &Layout {
        &self.inner.layout
    }

    /// Returns the leader of distributed output connector `endpoint_name`, if it is on this host.
    pub(crate) fn output_leader(&self, endpoint_name: &str) -> Option<Arc<CommitLeader>> {
        self.inner.output_leader(endpoint_name)
    }
}

pub struct ApiConnectionGuard(Arc<ControllerInner>);

impl Drop for ApiConnectionGuard {
    fn drop(&mut self) {
        self.0.num_api_connections.fetch_sub(1, Ordering::AcqRel);
    }
}

fn slab_served_percent(served_by_slab: u64, total: u64) -> f64 {
    if total == 0 {
        0.0
    } else {
        100.0 * (served_by_slab as f64) / (total as f64)
    }
}

fn write_fbuf_slab_metrics<F>(
    metrics: &mut MetricsWriter<F>,
    labels: &LabelStack,
    stats: &FBufSlabsStats,
) where
    F: MetricsFormatter,
{
    let alloc_total = stats.alloc_requests();
    let free_total = stats.recycle_requests();

    metrics.counter(
        "storage_fbuf_slab_alloc_total",
        "The total number of `FBuf` allocation requests across all slab size classes and fallbacks.",
        labels,
        alloc_total,
    );
    metrics.gauge(
        "storage_fbuf_slab_alloc_served_by_slab_percent",
        "The percentage of `FBuf` allocation requests served by slab pools.",
        labels,
        slab_served_percent(stats.mallocs_saved(), alloc_total),
    );
    metrics.counter(
        "storage_fbuf_slab_free_total",
        "The total number of `FBuf` deallocation requests across all slab size classes and fallbacks.",
        labels,
        free_total,
    );
    metrics.gauge(
        "storage_fbuf_slab_free_served_by_slab_percent",
        "The percentage of `FBuf` deallocation requests served by slab pools.",
        labels,
        slab_served_percent(stats.frees_saved(), free_total),
    );

    metrics.counters(
        "storage_fbuf_slab_size_class_alloc_total",
        "The total number of `FBuf` allocation requests for each slab size class.",
        |w| {
            for class in &stats.classes {
                let size_class = class.size.to_string();
                w.write_value(
                    &labels.with("size_class_bytes", &size_class),
                    class.alloc_requests,
                );
            }
        },
    );
    metrics.gauges(
        "storage_fbuf_slab_size_class_alloc_served_by_slab_percent",
        "The percentage of `FBuf` allocation requests served by each slab size class.",
        |w| {
            for class in &stats.classes {
                let size_class = class.size.to_string();
                w.write_value(
                    &labels.with("size_class_bytes", &size_class),
                    slab_served_percent(class.alloc_hits, class.alloc_requests),
                );
            }
        },
    );
    metrics.counters(
        "storage_fbuf_slab_size_class_free_total",
        "The total number of `FBuf` deallocation requests for each slab size class.",
        |w| {
            for class in &stats.classes {
                let size_class = class.size.to_string();
                w.write_value(
                    &labels.with("size_class_bytes", &size_class),
                    class.recycle_requests,
                );
            }
        },
    );
    metrics.gauges(
        "storage_fbuf_slab_size_class_free_served_by_slab_percent",
        "The percentage of `FBuf` deallocation requests served by each slab size class.",
        |w| {
            for class in &stats.classes {
                let size_class = class.size.to_string();
                w.write_value(
                    &labels.with("size_class_bytes", &size_class),
                    slab_served_percent(class.recycle_hits, class.recycle_requests),
                );
            }
        },
    );
}

/// Write connector-specific metrics into `metrics`.
///
/// Groups values by `(name, help, ValueType)` so that all endpoints' values
/// for the same metric are emitted in a single Prometheus block (the
/// Prometheus exposition format requires that all values for a given metric
/// appear together under one `# TYPE` header).
pub(crate) fn write_custom_metrics<F>(
    status: &ControllerStatus,
    metrics: &mut MetricsWriter<F>,
    labels: &LabelStack,
) where
    F: MetricsFormatter,
{
    type MetricKey = (&'static str, &'static str, ValueType);
    type EndpointValues = Vec<(String, f64)>;

    let mut grouped: BTreeMap<MetricKey, EndpointValues> = BTreeMap::new();
    for input in status.input_status().values() {
        if let Some(cm) = &input.custom_metrics {
            for (name, help, vtype, value) in cm.metrics() {
                grouped
                    .entry((name, help, vtype))
                    .or_default()
                    .push((input.endpoint_name.clone(), value));
            }
        }
    }
    for output in status.output_status().values() {
        if let Some(cm) = &output.custom_metrics {
            for (name, help, vtype, value) in cm.metrics() {
                grouped
                    .entry((name, help, vtype))
                    .or_default()
                    .push((output.endpoint_name.clone(), value));
            }
        }
    }
    for ((name, help, vtype), entries) in &grouped {
        metrics.values(name, help, *vtype, |w| {
            for (endpoint_name, value) in entries {
                w.write_value(&labels.with("endpoint", endpoint_name), *value);
            }
        });
    }

    // Histograms are grouped and emitted the same way: all endpoints' values for
    // a given histogram appear together under one `# TYPE` header.
    type HistogramKey = (&'static str, &'static str);
    type HistogramValues = Vec<(String, ExponentialHistogramSnapshot)>;
    let mut grouped_histograms: BTreeMap<HistogramKey, HistogramValues> = BTreeMap::new();
    for input in status.input_status().values() {
        if let Some(cm) = &input.custom_metrics {
            for histogram in cm.histograms() {
                grouped_histograms
                    .entry((histogram.name, histogram.help))
                    .or_default()
                    .push((input.endpoint_name.clone(), histogram.snapshot));
            }
        }
    }
    for output in status.output_status().values() {
        if let Some(cm) = &output.custom_metrics {
            for histogram in cm.histograms() {
                grouped_histograms
                    .entry((histogram.name, histogram.help))
                    .or_default()
                    .push((output.endpoint_name.clone(), histogram.snapshot));
            }
        }
    }
    for ((name, help), entries) in grouped_histograms {
        metrics.histograms(name, help, |w| {
            for (endpoint_name, snapshot) in entries {
                w.write_histogram(&labels.with("endpoint", &endpoint_name), &snapshot);
            }
        });
    }
}

/// Represents a background thread that pushes checkpoints to object storage.
struct CheckpointSyncThread {
    uuid: uuid::Uuid,
    storage: Arc<dyn PipelineStorage>,
    config: SyncConfig,
    host_info: Option<HostInfo>,
    /// Identity of this pipeline, used to enforce S3 bucket ownership on push.
    pipeline: PipelineIdentity,
}

impl CheckpointSyncThread {
    fn run(self) -> Result<(), Arc<ControllerError>> {
        match sync::checkpoint_sync(&*self.storage).and_then(|checkpoint_sync| {
            checkpoint_sync.push(self.uuid, self.config, self.host_info, self.pipeline)
        }) {
            Err(err) => {
                CHECKPOINT_SYNC_PUSH_FAILURES.fetch_add(1, Ordering::Relaxed);
                Err(Arc::new(ControllerError::checkpoint_push_error(
                    err.to_string(),
                )))
            }
            Ok(metrics) => {
                CHECKPOINT_SYNC_PUSH_SUCCESS.fetch_add(1, Ordering::Relaxed);
                if let Some(metrics) = metrics {
                    CHECKPOINT_SYNC_PUSH_TRANSFER_SPEED.record(metrics.speed);
                    CHECKPOINT_SYNC_PUSH_DURATION_SECONDS.record(metrics.duration.as_secs());
                    CHECKPOINT_SYNC_PUSH_TRANSFERRED_BYTES.record(metrics.bytes);
                }
                Ok(())
            }
        }
    }
}

/// Represents a running checkpoint sync operation.
enum RunningCheckpointSync {
    Error(uuid::Uuid, Arc<ControllerError>),
    Waiting(
        uuid::Uuid,
        JoinHandle<()>,
        oneshot::Receiver<Result<(), Arc<ControllerError>>>,
    ),
    Done(uuid::Uuid),
}

impl RunningCheckpointSync {
    fn new(circuit: &mut CircuitThread, uuid: uuid::Uuid) -> Self {
        Span::new("fg-checkpoint-sync")
            .in_scope(|| Self::start(circuit, uuid))
            .unwrap_or_else(|e| Self::Error(uuid, e))
    }

    fn uuid(&self) -> uuid::Uuid {
        match self {
            Self::Error(uuid, _) => *uuid,
            Self::Waiting(uuid, _, _) => *uuid,
            Self::Done(uuid) => *uuid,
        }
    }

    fn start(circuit: &mut CircuitThread, uuid: uuid::Uuid) -> Result<Self, Arc<ControllerError>> {
        let pipeline = circuit
            .controller
            .status
            .pipeline_config
            .pipeline_identity()
            .ok_or_else(|| {
                Arc::new(ControllerError::checkpoint_push_error(
                    missing_pipeline_identity_message("cannot push checkpoints to object store"),
                ))
            })?;

        let Some((_, options)) = circuit.controller.status.pipeline_config.storage() else {
            return Err(Arc::new(ControllerError::storage_error(
                "cannot sync checkpoints when storage is disabled",
                feldera_storage::error::StorageError::StorageDisabled,
            )));
        };

        let feldera_types::config::StorageBackendConfig::File(ref file_cfg) = options.backend
        else {
            return Err(Arc::new(ControllerError::storage_error(
                "syncing checkpoint is only supported with file backend",
                feldera_storage::error::StorageError::BackendNotSupported(Box::new(
                    options.backend.clone(),
                )),
            )));
        };

        let FileBackendConfig {
            sync: Some(ref sync),
            ..
        } = **file_cfg
        else {
            return Err(Arc::new(ControllerError::storage_error(
                "sync config is not set; cannot push checkpoints",
                feldera_storage::error::StorageError::BackendNotSupported(Box::new(
                    options.backend.clone(),
                )),
            )));
        };

        let (sender, receiver) = oneshot::channel();
        let thread = CheckpointSyncThread {
            uuid,
            storage: circuit.storage.as_ref().cloned().ok_or(Arc::new(
                ControllerError::checkpoint_push_error(
                    "cannot push checkpoints to object store: storage is set to None".to_owned(),
                ),
            ))?,
            config: sync.to_owned(),
            host_info: circuit.controller.layout.host_info(),
            pipeline,
        };
        let unparker = circuit.parker.unparker().clone();
        let join_handle = std::thread::Builder::new()
            .name(String::from("feldera-checkpoint-sync"))
            .spawn(move || {
                let result = Span::new("bg-checkpoint-sync").in_scope(|| thread.run());
                let _ = sender.send(result);
                unparker.unpark();
            })
            .unwrap();
        Ok(Self::Waiting(uuid, join_handle, receiver))
    }

    fn poll(&mut self, circuit: &mut CircuitThread) -> Option<Result<(), Arc<ControllerError>>> {
        let uuid = self.uuid();

        match replace(self, Self::Done(uuid)) {
            Self::Error(_, error) => Some(Err(error)),
            Self::Waiting(uuid, join_handle, mut receiver) => match receiver.try_recv() {
                Ok(result) => {
                    join_handle.join().unwrap();

                    // Only update last_sync if the checkpoint sync succeeded.
                    if result.is_ok() {
                        let mut last_sync = circuit.controller.last_checkpoint_sync.lock().unwrap();
                        *last_sync = LastCheckpoint {
                            timestamp: Instant::now(),
                            id: Some(uuid),
                        };
                    }

                    Some(result)
                }
                Err(TryRecvError::Empty) => {
                    *self = Self::Waiting(uuid, join_handle, receiver);
                    None
                }
                Err(TryRecvError::Closed) => unreachable!(
                    "RunningCheckpointSync::Waiting should have been replaced by RunningCheckpointSync::Done"
                ),
            },
            Self::Done(_) => Some(Ok(())),
        }
    }
}

enum SyncCheckpointRequest {
    Scheduled(uuid::Uuid),
    Requested {
        uuid: uuid::Uuid,
        cb: SyncCheckpointCallbackFn,
    },
}

impl SyncCheckpointRequest {
    fn uuid(&self) -> uuid::Uuid {
        match self {
            Self::Scheduled(uuid) => *uuid,
            Self::Requested { uuid, .. } => *uuid,
        }
    }
}

#[derive(Clone)]
pub(crate) struct LastCheckpoint {
    pub(crate) timestamp: Instant,
    pub(crate) id: Option<uuid::Uuid>,
}

impl Default for LastCheckpoint {
    fn default() -> Self {
        Self {
            timestamp: Instant::now(),
            id: None,
        }
    }
}

struct CircuitThread {
    controller: Arc<ControllerInner>,
    circuit: Box<dyn CircuitDriver>,
    command_receiver: Receiver<Command>,
    backpressure_thread: BackpressureThread,
    _statistics_thread: StatisticsThread,
    ft: Option<FtState>,
    parker: Parker,

    /// Whether to suppress output connector records during bootstrapping.
    silent_bootstrap: bool,

    checkpoint_delay_warning: Option<LongOperationWarning>,
    checkpoint_requests: Vec<CheckpointRequest>,
    running_checkpoint: Option<RunningCheckpoint>,
    /// How many of the first `checkpoint_requests` the running checkpoint
    /// answers: the ones that arrived before it started.  A later request waits
    /// for the next checkpoint, because the steps after the start are not in
    /// the running one.  Never more than `checkpoint_requests.len()`, because
    /// only `finish` removes requests other than these.
    covered_checkpoint_requests: usize,

    /// For a driver that stores the controller's state with each transaction
    /// ([CircuitDriver::takes_commit_state]): the state of the transaction
    /// whose commit is under way.
    committing_state: Option<Arc<Checkpoint>>,

    /// For such a driver: the state of the last transaction that committed in
    /// this run, which is what a restart resumes from.
    committed_state: Option<Arc<Checkpoint>>,

    sync_checkpoint_requests: Vec<SyncCheckpointRequest>,

    /// Active checkpoint sync.
    running_checkpoint_sync: Option<RunningCheckpointSync>,

    /// The pipeline's storage, if it has any.
    storage: Option<Arc<dyn PipelineStorage>>,

    /// The step currently running or replaying.
    step: Step,

    /// Used to notify watchers when a step has been completed.
    ///
    /// This is updated to match `step` whenever it changes.
    step_sender: tokio::sync::watch::Sender<StepStatus>,

    /// [StepRequest::seq] of the latest coordination request that the main
    /// loop saw.  Reported in [StepStatus::request_seq].
    step_request_seq: Option<u64>,

    /// Used to notify watchers of checkpoint status for coordination.
    checkpoint_sender: tokio::sync::watch::Sender<Option<CheckpointCoordination>>,

    /// Metadata for `step - 1`; that is, the metadata that would be part of a
    /// [Checkpoint] for `step`, to allow the input endpoints to seek to the
    /// starting point for reading data for `step`.
    ///
    /// This is empty if `step` is 0, which means that we can't checkpoint at
    /// step 0 if there is going to be a journal, because to replay a journal
    /// record into an endpoint we first need to seek that endpoint.
    input_metadata: HashMap<String, Option<Resume>>,

    /// Where each input endpoint that has reported input can resume, by the
    /// endpoint's name, for a driver that takes the controller's state
    /// ([CircuitDriver::takes_commit_state]); empty for any other driver.
    /// Unlike `input_metadata`, it keeps the position of an endpoint that is
    /// at a barrier, and it loses the entry of an endpoint at the endpoint's
    /// removal.
    input_positions: HashMap<String, InputPosition>,

    commit_updates: Option<CommitUpdates>,

    /// Whether a call of the circuit's driver has failed.  The start of the pipeline then
    /// does not wait for the first transaction to commit, because the commit may never end.
    driver_failed: bool,

    /// Throttles concurrent-bootstrap progress logging/metric updates, reusing
    /// the same cadence as regular transaction-commit progress.
    concurrent_bootstrap_updates: Option<CommitUpdates>,

    /// Set to true on startup if the circuit requires bootstrapping.
    /// Cleared when the circuit completes bootstrapping.
    bootstrapping: bool,

    /// Input metadata collected by [Self::input_step] for the step in progress,
    /// to be journaled by [FtState::write_step] *after* [Self::step_circuit] has
    /// run, so that the journal entry can be stamped with the transaction id
    /// that the step's circuit evaluation belongs to. `None` when the current
    /// step produced nothing to journal (e.g. while bootstrapping or committing
    /// a transaction).
    pending_step_metadata: Option<HashMap<EndpointId, (String, StepResults)>>,

    /// The name, configuration, and paused state of each input endpoint that
    /// `input_step` polled and that the journal has not recorded yet, so that
    /// the step's journal entry can add it even if `stop` removes it in the
    /// meantime.
    pending_new_inputs: HashMap<EndpointId, (String, InputEndpointConfig, bool)>,

    /// What [Self::input_step] fed this step from each input endpoint that it
    /// polled, or `None` if it did not poll all of them.
    /// See [CommitTarget::drained].
    step_feed: Option<StepFeed>,

    /// Whether [Self::input_step] fed a replay step to the circuit this step.
    /// Used by [FtState::next_step] to decide whether to advance the replay
    /// cursor (it must not advance on steps that only commit the open replay
    /// transaction).
    replay_consumed: bool,

    /// Phase of an in-progress concurrent bootstrap.
    ///
    /// `Inactive` for a normal run or a classic stop-the-world bootstrap;
    /// `Backfill` while new/modified views replay in the background and the
    /// pre-existing views stay live; `Synchronize` during the brief
    /// stop-the-world cutover window.
    concurrent_phase: ConcurrentPhase,

    /// Set when journal replay has just finished but the ad-hoc snapshot has not
    /// yet been refreshed with the replayed state, so `restoring` must stay set
    /// (the pipeline keeps reporting `Replaying` and rejecting ad-hoc queries)
    /// until a step runs [Self::update_snapshot]. The step that exhausts the
    /// journal is usually mid-transaction, so it cannot refresh the snapshot
    /// itself; this defers clearing `restoring` to the next transaction-boundary
    /// step. Analogous to the concurrent-bootstrap `Finalizing` phase.
    replay_finalize: bool,
}

/// Phase of a concurrent bootstrap driven by [`CircuitThread`].
///
/// The engine's own `ConcurrentBootstrapPhase` is private, so the controller
/// tracks its phase separately and drives the transitions off the boolean
/// returned by [`CircuitDriver::step_bootstrap_circuit`].
///
/// ```text
///               step until bootstrap                         step until sync
///                transaction commits                         transaction commits
///                    ┌────┐                                     ┌────┐
//                     │    ▼                    primary circuit  │    ▼
/// ┌────────┐       ┌─┴──────┐     ┌────────────┐  is idle     ┌─┴─────────┐     ┌───────────┐
/// │Inactive├──────►│Backfill├────►│AwaitingSync├─────────────►│Synchronize├────►│Finalizing │
/// └────────┘       └────────┘     └────────────┘              └───────────┘     └─────┬─────┘
///     ▲                                                                               │
///     └───────────────────────────────────────────────────────────────────────────────┘
///                  extra transaction output full contents of modified views
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConcurrentPhase {
    /// No concurrent bootstrap in progress.
    Inactive,
    /// New/modified views backfill in the background; pre-existing views live.
    Backfill,
    /// Backfill is done and inputs are paused; waiting for the primary circuit
    /// to finish any in-flight transaction before starting synchronization
    /// (`sync_concurrent_bootstrap` requires no open main transaction).
    AwaitingSync,
    /// Cutover window: inputs paused, draining recorded deltas into the new
    /// views before the state transfer.
    Synchronize,
    /// State has been transferred but the pipeline is not yet reported as
    /// `Running`: a post-cutover transaction must commit so the new views'
    /// freshly swapped-in integrals are read into the ad-hoc snapshot. The new
    /// views were excluded from the live schedule during the backfill, so until
    /// then the snapshot still serves the empty pre-cutover view; reporting
    /// `Running` before the transaction commits would let ad-hoc queries
    /// observe the stale snapshot. The snapshot is refreshed only at a
    /// transaction boundary (`update_snapshot` runs when `transaction_state`
    /// returns to `None`), and that transaction can span several steps (e.g.
    /// rebalancing), so this phase persists -- forcing steps via
    /// `concurrent_active`, inputs paused -- until the commit. The analogue of
    /// the `bootstrap_in_progress` off-by-one for a stop-the-world bootstrap.
    Finalizing,
}

struct CommitUpdates {
    /// Next time we should update global_status.commit_progress.
    status_update: Instant,

    /// Next time we should display a progress update.
    display_update: Instant,
}

impl Default for CommitUpdates {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            status_update: now,
            display_update: now + COMMIT_DISPLAY_INTERVAL,
        }
    }
}

impl CommitUpdates {
    fn should_update_status(&mut self) -> bool {
        let now = Instant::now();
        if now >= self.status_update {
            self.status_update = now + COMMIT_UPDATE_INTERVAL;
            true
        } else {
            false
        }
    }

    fn should_display_status(&mut self) -> bool {
        let now = Instant::now();
        if now >= self.display_update {
            self.display_update = now + COMMIT_DISPLAY_INTERVAL;
            true
        } else {
            false
        }
    }
}

/// Detect the following situation:
///
/// - A table has _NOT_ been modified since the last checkpoint. This means that
///   potentially some of the views that depend on it have not been modified either
///   and will not be recomputed as part of the backfill (NOTE: we don't actually
///   check whether such views exist).
/// - The table is marked as needing backfill in `bootstrap_info`. This is possible
///   if at least one view that depends on this tables _HAS_ changed, however the
///   table is not materialized, and so the only way to reconstruct that view is to
///   ingest the contents of the table again.
///
/// In this situation we need to reject the pipeline bootstrap, as we don't currently
/// have a way to replay input connectors UPTO the checkpointed state (we can fast
/// forward them to this state, but not replay upto it) and then activate the rest of
/// the circuit.
///
/// Is there another way? Yes. We could improve the algorithm that computes BootstrapInfo
/// to traverse the graph forward from such a table and mark all views derived from it
/// for backfill, regardless of whether they have changed or not. This would ensure that
/// the table is re-ingested, and all views derived from it are recomputed. We may want
/// to add this later, but it seems like a good idea to push users towards materializing
/// all tables. In fact I'm wondering if this should become the default.
fn non_materialized_replay_sources(
    bootstrap_info: &BootstrapInfo,
    pipeline_config: &PipelineConfig,
    diff: &PipelineDiff,
) -> Vec<String> {
    // No IR during testing or for old checkpoints.
    let Some(program_ir) = &pipeline_config.program_ir else {
        return vec![];
    };

    // All table names and their persistent IDs.
    let tables: BTreeMap<String, String> = program_ir
        .mir
        .values()
        .filter_map(|node| {
            if let (Some(table), Some(persistent_id)) = (&node.table, &node.persistent_id) {
                Some((persistent_id.clone(), table.clone()))
            } else {
                None
            }
        })
        .collect();

    let mut need_backfill_persistent_ids = Vec::new();

    // If this table is in need_backfill but is not in diff (i.e., its persistent ID hasn't changed), return it.
    for persistent_id in &bootstrap_info.backfill_persistent_ids {
        if let Some(table_name) = tables.get(persistent_id)
            && !diff
                .program_diff()
                .as_ref()
                .map(|diff| diff.is_affected_relation(table_name))
                .unwrap_or(false)
        {
            need_backfill_persistent_ids.push(table_name.clone());
        }
    }

    need_backfill_persistent_ids
}

/// Resumes each input endpoint that an open transaction holds input of just after that input:
/// at the position after it, which replaces the endpoint's position in the checkpoint that the
/// controller starts from, with the records that the transaction holds added to the endpoint's
/// statistics.
///
/// # Arguments
///
/// * `open` - The open transaction.
/// * `input_metadata` - The position of each input endpoint, if the controller starts from a
///   checkpoint.
/// * `input_statistics` - The statistics of each input endpoint.
fn resume_open_input(
    open: &OpenTransaction,
    input_metadata: &mut Option<HashMap<String, JsonValue>>,
    input_statistics: &mut HashMap<String, CheckpointInputEndpointMetrics>,
) {
    for (name, input) in &open.inputs {
        if let Some(position) = &input.position {
            input_metadata
                .get_or_insert_with(HashMap::new)
                .insert(name.clone(), position.clone());
        }
        input_statistics
            .entry(name.clone())
            .or_default()
            .circuit_input_records += input.records;
    }
}

impl CircuitThread {
    /// Circuit thread function: holds the handle to the circuit, calls `step`
    /// on it whenever input data is available, pushes output batches
    /// produced by the circuit to output pipelines.
    fn new(
        controller_init: ControllerInit,
        state: Option<Arc<ServerState>>,
        circuit_factory: CircuitFactory,
        error_cb: Box<dyn Fn(Arc<ControllerError>, Option<String>) + Send + Sync>,
    ) -> Result<Self, ControllerError> {
        let ft_model = controller_init.pipeline_config.global.fault_tolerance.model;
        let ControllerInit {
            pipeline_config,
            mut circuit_params,
            processed_records,
            transaction_number,
            initial_start_time,
            step,
            input_metadata,
            input_statistics,
            output_statistics,
            modified_output_endpoints,
            pipeline_diff,
            incarnation_uuid,
            input_distribution,
            checkpointed_input_distribution: _,
            checkpointed_output_assignment: _,
            input_choices,
            synchronized_inputs,
            host_urls,
            distributed_outputs,
            peer_root_certificate,
            view_integrals,
            #[cfg(any(test, feature = "testing"))]
            feed_replay_early,
        } = controller_init;

        let storage = circuit_params.storage.clone();

        // Concurrent bootstrap is opt-in via the startup `BootstrapConfig`.
        // When requested, suppress the automatic stop-the-world restore so the
        // controller can drive `start_concurrent_bootstrap` instead; the base
        // checkpoint is the same one the automatic restore would have used.
        let concurrent_bootstrap = state
            .as_ref()
            .map(|state| state.bootstrap_config().concurrent_bootstrap)
            .unwrap_or(false);
        // A change of layout rebuilds the state of every materialized view, and a concurrent
        // bootstrap leaves the views that it rebuilds out of the live circuit until cutover, so
        // every view would read as empty until then.
        if concurrent_bootstrap
            && pipeline_diff
                .as_ref()
                .is_some_and(|diff| diff.view_integrals_moved())
        {
            return Err(ControllerError::BootstrapNotAllowed {
                error: "the checkpoint keeps the state of materialized views in another layout \
                        than the pipeline uses (see `dev_tweaks.view_integrals`), and rebuilding \
                        it concurrently would leave every view empty until the rebuild ends. \
                        Restart with `concurrent_bootstrap=false` for a stop-the-world \
                        bootstrap."
                    .into(),
            });
        }
        let concurrent_base = circuit_params.init_checkpoint;
        if concurrent_bootstrap && circuit_params.storage.is_some() {
            circuit_params.defer_restore = true;
        }

        let layout = circuit_params.layout.clone();
        let peer_client = if layout.is_multihost() && !host_urls.is_empty() {
            check_host_urls(&host_urls, layout.n_hosts())?;
            Some(
                PeerClient::new(
                    &host_urls,
                    circuit_params.exchange_tls.as_ref(),
                    peer_root_certificate,
                )
                .map_err(|error| {
                    ControllerError::invalid_transport_configuration(
                        "host URLs",
                        &format!("cannot call the other hosts: {error:#}"),
                    )
                })?,
            )
        } else {
            None
        };
        let output_assignment = circuit_params.output_assignment.clone();
        // An error that the engine reports between the calls of its driver goes where an
        // error of such a call goes.
        let error_cb: Arc<dyn Fn(Arc<ControllerError>, Option<String>) + Send + Sync> =
            Arc::from(error_cb);
        circuit_params.failure_reporter = FailureReporter::new({
            let error_cb = error_cb.clone();
            move |error| error_cb(Arc::new(error), None)
        });
        let EngineCircuit {
            driver: mut circuit,
            runtime,
            catalog,
        } = circuit_factory(circuit_params)?;

        let lir = optional_lir(circuit.lir())?;

        if let Some(state) = &state
            && let Some(diff) = &pipeline_diff
        {
            // Check for tables that need to be materialized but they aren't. This check is the reason
            // we have to check if we need to bootstrap (and get user approval) here and not earlier,
            // in open_checkpoint().
            if let Some(bootstrap_info) = circuit.bootstrap_info() {
                let non_materialized_tables =
                    non_materialized_replay_sources(&bootstrap_info, &pipeline_config, diff);
                if !non_materialized_tables.is_empty() {
                    return Err(ControllerError::BootstrapNotAllowed {
                        error: format!(
                            "- The following tables are not materialized, but some of the views that depend on these tables require bootstrapping: {}. We recommend materializing all tables in the program to avoid such errors in the future",
                            non_materialized_tables
                                .iter()
                                .map(|t| format!("'{t}'"))
                                .collect::<Vec<_>>()
                                .join(", ")
                        ),
                    });
                }
            }

            if !diff.is_empty() {
                info!("Pipeline changes detected: {diff}");
                let bootstrap_policy = state.bootstrap_config().active_bootstrap_policy();
                if bootstrap_policy == BootstrapPolicy::Reject {
                    return Err(ControllerError::BootstrapRejectedByUser);
                } else if bootstrap_policy == BootstrapPolicy::AwaitApproval {
                    info!("Awaiting user approval before bootstrapping modified pipeline.");
                    state.set_phase(PipelinePhase::Initializing(
                        InitializationState::AwaitingApproval(Box::new(diff.clone())),
                    ));
                }

                loop {
                    match state.bootstrap_config().active_bootstrap_policy() {
                        BootstrapPolicy::Allow => {
                            info!(
                                "User approved pipeline changes. Proceeding with initialization."
                            );

                            // Next, we are going to call ControllerInner::new(), which will initialize connectors.
                            // Go back to `InitializationState::Starting` in the meantime.
                            state.set_phase(PipelinePhase::Initializing(
                                InitializationState::Starting,
                            ));
                            break;
                        }
                        BootstrapPolicy::Reject => {
                            return Err(ControllerError::BootstrapRejectedByUser);
                        }
                        BootstrapPolicy::AwaitApproval => {
                            sleep(Duration::from_millis(10));
                        }
                    }
                }
            }
        }

        // Concurrent bootstrap: the automatic stop-the-world restore was
        // suppressed (`defer_restore`), so we drive the restore ourselves. This
        // also performs an ordinary restore when the checkpoint matches the
        // circuit (`UpToDate`). A circuit that cannot be bootstrapped
        // concurrently fails the pipeline (no fallback): the user restarts with
        // `concurrent_bootstrap=false` for a stop-the-world bootstrap.
        let mut concurrent_phase = ConcurrentPhase::Inactive;
        if concurrent_bootstrap && let Some(base) = concurrent_base {
            match circuit.start_concurrent_bootstrap(base)? {
                ConcurrentRestoreOutcome::UpToDate => {}
                ConcurrentRestoreOutcome::FellBack { reason, .. } => {
                    return Err(ControllerError::BootstrapNotAllowed {
                        error: format!(
                            "the pipeline cannot be bootstrapped concurrently: {reason}. \
                                 Restart with `concurrent_bootstrap=false` for a stop-the-world \
                                 bootstrap."
                        ),
                    });
                }
                ConcurrentRestoreOutcome::Concurrent(info) => {
                    // The non-materialized-table check (above) was skipped
                    // because the deferred restore left `bootstrap_info()`
                    // empty; run it now against the concurrent bootstrap's
                    // own `BootstrapInfo`.
                    if let Some(diff) = &pipeline_diff {
                        let non_materialized_tables =
                            non_materialized_replay_sources(&info, &pipeline_config, diff);
                        if !non_materialized_tables.is_empty() {
                            return Err(ControllerError::BootstrapNotAllowed {
                                error: format!(
                                    "- The following tables are not materialized, but some of the views that depend on these tables require bootstrapping: {}. We recommend materializing all tables in the program to avoid such errors in the future",
                                    non_materialized_tables
                                        .iter()
                                        .map(|t| format!("'{t}'"))
                                        .collect::<Vec<_>>()
                                        .join(", ")
                                ),
                            });
                        }
                    }
                    info!("Bootstrapping new and modified views concurrently.");
                    concurrent_phase = ConcurrentPhase::Backfill;
                }
            }
        }

        // What the circuit rebuilds, if it is bootstrapping.
        let bootstrap_info = circuit.bootstrap_info();

        // An engine that keeps the progress of its transactions may hold the transaction that
        // was open at the stop, with the input that it took from each input endpoint.  The
        // controller either drops the transaction or resumes it.  To resume it, each endpoint
        // resumes after that input, and the transaction is the next one.  A transaction whose
        // input had ended takes no more input, so it commits now, before the endpoints start.
        let (mut input_metadata, mut input_statistics) = (input_metadata, input_statistics);
        let (mut step, mut transaction_number, mut processed_records) =
            (step, transaction_number, processed_records);
        let mut initial_start_time = initial_start_time;
        let mut resumed_input = BufferSize::empty();
        let mut resumed_initiators = BTreeSet::new();
        let mut committed_state = None;
        let resumed = match circuit.open_transaction() {
            // The client that started the transaction learns of the restart when its commit
            // fails, and runs the transaction again, so none of the transaction may commit.
            Some(open) if open.initiators.api => {
                info!(
                    "The pipeline stopped during a transaction that the API started: the \
                     transaction is rolled back, and each input endpoint starts at its position \
                     at the last commit"
                );
                circuit.roll_back()?;
                None
            }
            Some(open) => {
                circuit.resume()?;
                Some(open)
            }
            None => None,
        };
        if let Some(open) = resumed {
            resume_open_input(&open, &mut input_metadata, &mut input_statistics);
            if open.input_ended {
                step += 1;
                transaction_number += 1;
                processed_records += open.records();
                let started = *initial_start_time.get_or_insert_with(Timestamp::now);
                let config = PipelineConfig {
                    global: pipeline_config.global.clone(),
                    multihost: pipeline_config.multihost.clone(),
                    name: pipeline_config.name.clone(),
                    given_name: pipeline_config.given_name.clone(),
                    storage_config: pipeline_config.storage_config.clone(),
                    secrets_dir: pipeline_config.secrets_dir.clone(),
                    inputs: pipeline_config.inputs.clone(),
                    outputs: pipeline_config.outputs.clone(),
                    program_ir: None,
                };
                let state = Arc::new(Checkpoint {
                    circuit: None,
                    step,
                    config,
                    processed_records,
                    transaction_number,
                    initial_start_time: started,
                    input_metadata: CheckpointOffsets(input_metadata.clone().unwrap_or_default()),
                    input_statistics: input_statistics.clone(),
                    output_statistics: output_statistics.clone(),
                    input_distribution: input_distribution.clone(),
                    output_assignment: layout.is_multihost().then(|| output_assignment.clone()),
                    view_integrals,
                    runtime_version: Some(runtime_version().to_string()),
                });
                let commit = circuit
                    .takes_commit_state()
                    .then(|| TransactionCommitMetadata {
                        state: state.clone(),
                        repeating_inputs: open
                            .inputs
                            .iter()
                            .filter(|(_, input)| input.repeats)
                            .map(|(name, _)| name.clone())
                            .collect(),
                        skipping_outputs: BTreeSet::new(),
                    });
                circuit.transaction(&Initiators::default(), commit)?;
                committed_state = Some(state);
            } else {
                resumed_input = BufferSize {
                    records: open.records() as usize,
                    bytes: 0,
                };
                // The transaction stays open, so each input endpoint that started it can
                // continue it.
                resumed_initiators = open.initiators.connectors.into_keys().collect();
            }
        }

        // Seek each input endpoint to its initial offset.
        //
        // If we're not restoring from a checkpoint, `input_metadata` will be empty so
        // this will do nothing.
        let resume_info = if let Some(input_metadata) = &input_metadata {
            let mut resume_info = HashMap::new();

            for (endpoint_name, seek) in input_metadata.iter() {
                let Some(endpoint_config) = pipeline_config.inputs.get(endpoint_name.as_str())
                else {
                    continue;
                };

                let table = SqlIdentifier::from(&endpoint_config.stream);
                if bootstrap_info
                    .as_ref()
                    .is_some_and(|info| info.backfill_tables.contains(&table))
                {
                    info!(
                        "Found checkpointed state for input connector '{endpoint_name}', but the table that the connector is attached to has been modified and its state has been cleared; the connector will restart from scratch"
                    );
                    continue;
                }

                if let Some(pipeline_diff) = &pipeline_diff
                    && pipeline_diff.is_affected_connector(endpoint_name.as_str())
                {
                    info!(
                        "Found checkpointed state for input connector '{endpoint_name}', but connector configuration has changed; the connector will restart from scratch"
                    );
                    continue;
                }

                let initial_stats = input_statistics
                    .get(endpoint_name)
                    .cloned()
                    .unwrap_or_default();

                resume_info.insert(endpoint_name.clone(), (seek.clone(), initial_stats));
            }
            resume_info
        } else {
            HashMap::new()
        };

        let (step_sender, step_receiver) = tokio::sync::watch::channel(
            StepStatus::new(step, StepAction::Idle, None)
                .with_total_committed_records(processed_records),
        );
        let (checkpoint_sender, checkpoint_receiver) = tokio::sync::watch::channel(None);

        let bootstrapped_output_endpoints =
            bootstrapped_output_endpoints(&pipeline_config.outputs, pipeline_diff.as_ref());

        let (parker, backpressure_thread, command_receiver, controller) = ControllerInner::new(
            pipeline_config,
            runtime,
            layout,
            catalog,
            lir,
            Box::new(move |error, tag| error_cb(error, tag)),
            processed_records,
            transaction_number,
            initial_start_time,
            &resume_info,
            resumed_initiators,
            &output_statistics,
            modified_output_endpoints,
            bootstrapped_output_endpoints,
            step_receiver,
            checkpoint_receiver,
            incarnation_uuid,
            input_distribution,
            view_integrals,
            input_choices,
            synchronized_inputs,
            peer_client,
            distributed_outputs,
            output_assignment,
            storage
                .as_ref()
                .and_then(|storage| storage.local_path())
                .map(PathBuf::from),
            // The first step, below in `run`, needs the other hosts, and the coordinator
            // activates them only after it reads these choices.
            Box::new({
                let state = state.clone();
                move |choices| {
                    if let Some(state) = &state {
                        state.set_input_choices(choices);
                    }
                }
            }),
        )?;

        #[cfg(any(test, feature = "testing"))]
        controller
            .feed_replay_early
            .store(feed_replay_early, Ordering::Release);

        // The next step counts the input of the resumed transaction as processed.
        controller.status.credit_input(resumed_input);

        let bootstrapping = circuit.bootstrap_in_progress();

        controller.status.set_bootstrap_in_progress(bootstrapping);

        // Only the state of a commit reads the positions.
        let input_positions = if circuit.takes_commit_state() {
            input_metadata
                .iter()
                .flatten()
                .map(|(name, seek)| (name.clone(), InputPosition::at(seek.clone())))
                .collect()
        } else {
            HashMap::new()
        };
        let input_metadata = input_metadata.map(|input_metadata| {
            input_metadata
                .into_iter()
                .map(|(name, seek)| (name, Some(Resume::Seek { seek })))
                .collect()
        });

        let can_replay = pipeline_diff
            .as_ref()
            .map(|diff| diff.is_empty())
            .unwrap_or(false);

        // The pipeline hasn't changed based on input and output persistent id values,
        // yet the circuit is bootstrapping. This is a bug.
        if can_replay && bootstrapping {
            return Err(ControllerError::UnexpectedBootstrap { bootstrap_info });
        }

        let ft = match ft_model {
            Some(FtModel::ExactlyOnce) => {
                let storage = storage.as_deref().unwrap();
                let mut ft = if input_metadata.is_some() && can_replay {
                    FtState::open(storage, step, controller.clone())
                } else if input_metadata.is_some() {
                    warn!(
                        "Pipeline has been modified since the checkpoint was taken; replay journal will be discarded"
                    );
                    FtState::open_and_truncate(storage, controller.clone())
                } else {
                    FtState::create(storage, controller.clone())
                }?;

                // The above code ensures that replay and bootstrapping cannot happen at the same time.
                assert!(!(ft.is_replaying() && bootstrapping));

                // Disable journaling while we're bootstrapping the circuit
                // (stop-the-world or concurrent).
                if bootstrapping || concurrent_phase == ConcurrentPhase::Backfill {
                    ft.disable();
                }

                // Replay disconnects them when it finishes.
                if !ft.is_replaying() {
                    ft.disconnect_adhoc_inputs();
                }

                Some(ft)
            }
            Some(FtModel::AtLeastOnce) | None => {
                controller.disconnect_adhoc_inputs();
                None
            }
        };

        Ok(Self {
            _statistics_thread: StatisticsThread::new(&controller, storage.clone()),
            controller,
            ft,
            circuit,
            command_receiver,
            backpressure_thread,
            storage,
            parker,
            silent_bootstrap: state
                .map(|state| state.bootstrap_config().silent_bootstrap)
                .unwrap_or(false),
            checkpoint_delay_warning: None,
            checkpoint_requests: Vec::new(),
            running_checkpoint: None,
            covered_checkpoint_requests: 0,
            committing_state: None,
            committed_state,
            running_checkpoint_sync: None,
            sync_checkpoint_requests: Vec::new(),
            step,
            step_sender,
            step_request_seq: None,
            checkpoint_sender,
            input_metadata: input_metadata.unwrap_or_default(),
            input_positions,
            commit_updates: None,
            driver_failed: false,
            concurrent_bootstrap_updates: None,
            bootstrapping,
            pending_step_metadata: None,
            pending_new_inputs: HashMap::new(),
            step_feed: None,
            replay_consumed: false,
            concurrent_phase,
            replay_finalize: false,
        })
    }

    /// Main loop of the circuit thread.
    ///
    /// # Arguments
    ///
    /// * `init_status_sender` - A channel sender to report the result of the initialization.
    ///   The circuit is considered fully initialized when the transaction of the first
    ///   step has committed.
    fn run(
        &mut self,
        init_status_sender: &SyncSender<Result<Arc<ControllerInner>, ControllerError>>,
    ) -> Result<(), ControllerError> {
        let config = &self.controller.status.pipeline_config;

        // Disable auto-rebalancing during the first step. This makes sure that the
        // first step doesn't trigger an expensive rebalancing operation. We don't
        // want to be stuck in the initialization state, when none of the monitoring
        // features are enabled, for a long time.
        if let Err(error) = self.circuit.set_auto_rebalance(false) {
            let _ = init_status_sender.send(Err(error));
            return Ok(());
        }

        // Initialize the step trigger with the bootstraping state,
        // so that if the first step() we perform below before entering the loop
        // ends up finishing bootstrapping, we will still perform an extra step to initialize
        // the output table snapshots inside the loop.
        let mut trigger = StepTrigger::new(self.controller.clone());
        if config.global.cpu_profiler {
            self.circuit.enable_cpu_profiler().unwrap_or_else(|e| {
                error!("Failed to enable CPU profiler: {e}");
            });
        }

        self.finish_replaying();

        // If we came up into a concurrent backfill, reflect it in the status;
        // the trigger keeps the loop stepping while it is active.
        if self.concurrent_phase == ConcurrentPhase::Backfill {
            self.controller
                .status
                .set_concurrent_bootstrap_phase(ConcurrentBootstrapPhase::ConcurrentBootstrapping);
        }

        // Run the first transaction, which is probably empty, before reporting that
        // initialization is complete.  This is needed to make ad-hoc snapshots
        // up-to-date before making them available to the user.
        //
        // Skip this during bootstrap to avoid a slow first step. We don't guarantee
        // that view snapshots are up-to-date until bootstrap is complete.
        if !self.bootstrapping
            && let Err(error) = self.run_first_transaction()
        {
            let _ = init_status_sender.send(Err(error));
            return Ok(());
        }

        // Enable auto-rebalancing after the first step.
        if let Err(error) = self.circuit.set_auto_rebalance(true) {
            let _ = init_status_sender.send(Err(error));
            return Ok(());
        }

        let _ = init_status_sender.send(Ok(self.controller.clone()));

        let mut output_backpressure_warning: Option<LongOperationWarning> = None;

        loop {
            // No step is in progress, so the reported state can change: the
            // next steps select their input by it.
            self.controller
                .status
                .global_metrics
                .update_reported_state();

            self.remove_requested_inputs();

            // Run received commands.  Commands can initiate checkpoint
            // requests, so attempt to execute those afterward.  Executing a
            // checkpoint request can then terminate the pipeline, so check for
            // that right afterward.
            self.run_commands();
            // Defer all checkpoints while a concurrent bootstrap is active: the
            // engine blocks checkpoints until cutover. Scheduled checkpoints are
            // already withheld by the trigger; this also defers command-driven
            // ones (manual checkpoint / suspend), which are queued and processed
            // after cutover.
            if self.checkpoint_requested() {
                self.checkpoint();
            }

            self.gc_after_coordinated_checkpoint();

            self.poll_running_checkpoint_sync();

            if self.sync_checkpoint_requested() {
                self.sync_checkpoint();
            }

            if self.controller.state() == PipelineState::Terminated {
                break Ok(());
            }

            // Backpressure in the output pipeline: wait for room in output buffers to
            // become available.
            let stalled = self.controller.output_buffers_full();
            self.controller
                .status
                .global_metrics
                .update_output_stall_start(stalled);
            if stalled {
                debug!("circuit thread: park waiting for output buffer space");
                let warning = output_backpressure_warning
                    .get_or_insert_with(|| LongOperationWarning::new(Duration::from_secs(1)));
                let controller = &self.controller;
                warning.check(|elapsed| {
                    let full_names = controller.output_buffers_full_names();
                    let elapsed_secs = elapsed.as_secs();
                    if full_names.is_empty() {
                        info!(
                            "pipeline stalled {elapsed_secs} seconds because output buffers are full"
                        );
                    } else {
                        let names = full_names.join(", ");
                        info!(
                            "pipeline stalled {elapsed_secs} seconds because output buffers \
                             are full: {names}"
                        );
                    }
                });
                // We are not deciding from an older request while stalled,
                // so we can report the latest request as seen.
                let seq = self
                    .controller
                    .coordination_request
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(|request| request.seq);
                self.publish_step_request_seq(seq);
                self.parker.park_deadline(warning.next_warning());
                continue;
            }
            output_backpressure_warning = None;

            let coordination_request = self.controller.coordination_request.lock().unwrap().clone();
            self.step_request_seq = coordination_request
                .as_ref()
                .and_then(|request| request.seq);
            let step_selection = self.next_step_selection(coordination_request.as_ref());
            #[cfg(any(test, feature = "testing"))]
            {
                let mut hook = self.controller.step_selection_hook.lock().unwrap();
                if hook.as_mut().is_some_and(|hook| hook(&step_selection)) {
                    *hook = None;
                }
            }
            let action = trigger.trigger(
                self.last_checkpoint(),
                self.last_checkpoint_sync(),
                // `replay_finalize` keeps forcing steps after the journal is
                // exhausted until a step refreshes the ad-hoc snapshot with the
                // replayed state (see `step` and `clear_restoring`).
                self.replaying() || self.replay_finalize,
                // `status.bootstrap_in_progress` is cleared one transaction after circuit bootstrapping is complete,
                // which is required to initialize the output snapshots.
                // We want the trigger to trigger that extra transaction; therefore we pass `status.bootstrap_in_progress`
                // rather than `self.bootstrapping` here.
                self.controller.status.bootstrap_in_progress(),
                // `Finalizing` keeps `concurrent_active` true for the analogous
                // post-cutover snapshot-refresh step.
                self.concurrent_phase != ConcurrentPhase::Inactive,
                self.checkpoint_requested(),
                self.sync_checkpoint_requested(),
                &step_selection,
                coordination_request,
                self.step,
            );

            // Tell the coordinator that we saw its request.  If we start a
            // step, `step()` reports it instead.
            if action != Action::Step || self.concurrent_phase == ConcurrentPhase::Synchronize {
                self.publish_step_request_seq(self.step_request_seq);
            }
            match action {
                Action::Step => {
                    // During the synchronize (cutover) window the main circuit
                    // must not step: inputs are paused and the engine rejects
                    // main transactions. Drive only the bootstrap circuit.
                    if self.concurrent_phase == ConcurrentPhase::Synchronize {
                        self.pump_concurrent_bootstrap()?;
                    } else {
                        if !self.step()? {
                            break Ok(());
                        }
                        self.pump_concurrent_bootstrap()?;
                    }
                }
                Action::Checkpoint => self.checkpoint_requests.push(CheckpointRequest::Scheduled),
                Action::SyncCheckpoint(chk) => self
                    .sync_checkpoint_requests
                    .push(SyncCheckpointRequest::Scheduled(chk)),
                Action::Park(Some(deadline)) => self.parker.park_deadline(deadline),
                Action::Park(None) => self.parker.park(),
            }
        }
    }

    /// Advances an in-progress concurrent bootstrap by one increment.
    ///
    /// In `Backfill` this pumps one bounded chunk of the background replay while
    /// the pre-existing views stay live, and -- once the backfill commits and
    /// the main circuit is between transactions -- enters the synchronize
    /// (cutover) window. In `Synchronize` it drains the recorded deltas into the
    /// new views and cuts over. Any engine
    /// error is fatal: the bootstrap circuit is torn down and the error is
    /// propagated to fail the pipeline (there is no fallback).
    fn pump_concurrent_bootstrap(&mut self) -> Result<(), ControllerError> {
        let result = self.pump_concurrent_bootstrap_inner();
        if result.is_err() {
            // Fatal failure: tear down the bootstrap circuit best-effort (it
            // sets the sticky `concurrent_bootstrap_aborted` flag that keeps
            // checkpoints blocked) and clear our state before failing.
            let _ = self.circuit.destroy_bootstrap_circuit();
            self.concurrent_phase = ConcurrentPhase::Inactive;
            self.controller
                .status
                .set_concurrent_bootstrap_phase(ConcurrentBootstrapPhase::Inactive);
            self.clear_concurrent_bootstrap_progress();
        }
        result
    }

    fn pump_concurrent_bootstrap_inner(&mut self) -> Result<(), ControllerError> {
        match self.concurrent_phase {
            ConcurrentPhase::Inactive => {}
            ConcurrentPhase::Backfill => {
                self.report_concurrent_bootstrap_progress();
                // Advance the background backfill on every step, interleaved
                // with the primary circuit. The two circuits are independent
                // (`step_bootstrap_circuit` does not depend on the main
                // transaction state), so the backfill cannot be starved by a
                // long-running primary transaction.
                if self.circuit.step_bootstrap_circuit()? {
                    // Backfill committed. Pause inputs and enter the cutover
                    // window. The synchronization transaction itself
                    // (`sync_concurrent_bootstrap`) requires no open main
                    // transaction, so it is started from `AwaitingSync` once the
                    // primary circuit has drained any in-flight transaction.
                    self.controller
                        .status
                        .set_concurrent_bootstrap_phase(ConcurrentBootstrapPhase::Synchronizing);
                    self.controller.unpark_backpressure();
                    self.concurrent_phase = ConcurrentPhase::AwaitingSync;
                    info!(
                        "Concurrent bootstrap: backfill committed; pausing inputs and \
                         awaiting an idle primary circuit before cutover (AwaitingSync)."
                    );
                }
            }
            ConcurrentPhase::AwaitingSync => {
                self.report_concurrent_bootstrap_progress();
                // Inputs are paused; the `step()` call that precedes this pump
                // in the run loop drives the primary circuit to finish its
                // in-flight transaction. Once it is idle, start the
                // synchronization transaction.
                if self.controller.get_transaction_state() == TransactionState::None {
                    self.circuit.sync_concurrent_bootstrap()?;
                    self.concurrent_phase = ConcurrentPhase::Synchronize;
                    info!(
                        "Concurrent bootstrap: primary circuit idle; synchronizing buffered \
                         updates into the new views (Synchronize)."
                    );
                }
            }
            ConcurrentPhase::Synchronize => {
                self.report_concurrent_bootstrap_progress();
                // Drain the recorded deltas into the new views one chunk per
                // invocation (not a tight loop), so the circuit thread returns
                // to its command loop between chunks and keeps servicing
                // requests such as profiling. The trigger keeps forcing steps
                // while the concurrent bootstrap is active, so we are called
                // again until the synchronization transaction commits.
                if self.circuit.step_bootstrap_circuit()? {
                    // Synchronization complete: state has been transferred to
                    // the live circuit. Don't report `Running` yet: the new
                    // views were excluded from the live schedule during the
                    // backfill, so their queryable integrals are not yet in the
                    // ad-hoc snapshot. Enter `Finalizing`, which keeps the
                    // status non-`Running` and inputs paused
                    // (`concurrent_synchronize_in_progress` stays set) for one
                    // more step that refreshes the snapshot.
                    self.circuit.complete_concurrent_bootstrap()?;
                    self.concurrent_phase = ConcurrentPhase::Finalizing;
                    info!(
                        "Concurrent bootstrap: synchronization committed and cut over to the \
                         live circuit; finalizing and refreshing query snapshots (Finalizing)."
                    );
                }
            }
            ConcurrentPhase::Finalizing => {
                // Wait for the post-cutover transaction to COMMIT before
                // reporting `Running`. The ad-hoc snapshot is refreshed by
                // `update_snapshot`, which runs only at a transaction boundary
                // (`transaction_state == None` in `step()`), not on every step;
                // and a transaction can span several steps after the cutover
                // (e.g. rebalancing the new views into the live circuit).
                // `concurrent_active` keeps the trigger forcing steps and inputs
                // stay paused until the transaction commits. Only then has the
                // committing step run `update_snapshot` -- so the swapped-in
                // integrals are now in the snapshot -- and `Running` is safe to
                // report.
                if self.controller.get_transaction_state() == TransactionState::None {
                    self.concurrent_phase = ConcurrentPhase::Inactive;
                    self.controller
                        .status
                        .set_concurrent_bootstrap_phase(ConcurrentBootstrapPhase::Inactive);
                    self.controller.unpark_backpressure();
                    self.clear_concurrent_bootstrap_progress();
                    info!("Concurrent bootstrap complete; new views are live.");
                }
            }
        }
        Ok(())
    }

    /// Logs concurrent-bootstrap progress (throttled to every
    /// [`COMMIT_DISPLAY_INTERVAL`]) and refreshes the
    /// `concurrent_bootstrap_progress` metric (at the faster status cadence),
    /// mirroring the regular transaction-commit progress reporting. The metric
    /// holds the bootstrap circuit's commit progress while it is committing (the
    /// backfill transaction, then the synchronization transaction) and is `None`
    /// otherwise. The phase is reported separately, set atomically at each phase
    /// transition (see [`stats::GlobalControllerMetrics::concurrent_bootstrap_phase`]).
    fn report_concurrent_bootstrap_progress(&mut self) {
        let (update, display) = {
            let updates = self.concurrent_bootstrap_updates.get_or_insert_default();
            if updates.should_update_status() {
                (true, updates.should_display_status())
            } else {
                (false, false)
            }
        };
        if !update {
            return;
        }

        // The bootstrap circuit is gone once we cut over, so its commit progress
        // is only meaningful before `Finalizing`.
        let commit_progress = match self.circuit.bootstrap_commit_progress() {
            Ok(summary) => {
                // Report a commit summary only while a commit is actually in
                // progress (the bootstrap transaction is otherwise still
                // replaying its inputs).
                if summary.completed + summary.in_progress + summary.remaining > 0 {
                    Some(summary)
                } else {
                    None
                }
            }
            Err(e) => {
                error!(
                    "Concurrent bootstrap: error retrieving commit progress ({})",
                    e.log_message()
                );
                log_debug_detail(&e);
                None
            }
        };

        if display {
            let phase = self.controller.status.concurrent_bootstrap_phase();
            match &commit_progress {
                Some(progress) => info!(
                    "Concurrent bootstrap in progress ({phase}: committing bootstrap transaction ({progress}))"
                ),
                None => info!("Concurrent bootstrap in progress ({phase})"),
            }
        }
        self.controller
            .status
            .global_metrics
            .set_concurrent_bootstrap_progress(commit_progress);
    }

    /// Resets concurrent-bootstrap progress logging state and clears the metric.
    fn clear_concurrent_bootstrap_progress(&mut self) {
        self.concurrent_bootstrap_updates = None;
        self.controller
            .status
            .global_metrics
            .set_concurrent_bootstrap_progress(None);
    }

    fn finish(mut self) -> Result<(), ControllerError> {
        self.controller.set_terminated();
        self.flush_commands_and_requests();
        // No step runs from now on, so the stopped endpoints can go.
        self.controller.status.clear_stopped_inputs();
        self.circuit.kill()
    }

    /// Clears the `restoring` flag (so the pipeline reports `Running` and admits
    /// ad-hoc queries) and starts the backpressure thread so input can flow.
    /// Both operations are idempotent (`backpressure_thread.start` no-ops after
    /// the first call), so this is safe to call every step.
    fn clear_restoring(&mut self) {
        self.controller.restoring.store(false, Ordering::Release);
        self.backpressure_thread.start();
    }

    /// Steps the circuit until the transaction of the first step has committed.
    ///
    /// The step that ends a transaction updates the ad-hoc snapshots, and a commit can
    /// outlast a step: a driver may return from a step before the commit ends.  A
    /// transaction that the first step leaves open, because the API or an input endpoint
    /// started it, commits later, so the function does not wait for it.  Neither does it
    /// wait for a commit after a call of the driver has failed, because that commit may
    /// never end.
    ///
    /// # Returns
    ///
    /// An error if a step fails.
    fn run_first_transaction(&mut self) -> Result<(), ControllerError> {
        loop {
            let stepped = self.step()?;
            let committing = self.controller.transaction_commit_in_progress();
            if !stepped || !committing || self.driver_failed {
                return Ok(());
            }
        }
    }

    /// Reports an error of a call of the circuit's driver.
    ///
    /// # Arguments
    ///
    /// * `error` - The error that the call returned.
    fn driver_error(&mut self, error: ControllerError) {
        self.driver_failed = true;
        self.controller.error(Arc::new(error), None);
    }

    fn finish_replaying(&mut self) {
        // Clear `restoring` (and release backpressure) once there is nothing
        // left to replay, EXCEPT while `replay_finalize` is pending: after an
        // actual replay we keep `restoring` set until a step refreshes the
        // ad-hoc snapshot with the replayed state (see `step`); otherwise the
        // pipeline would report `Running` and admit ad-hoc queries against the
        // stale pre-replay snapshot.
        if !self.replaying() && !self.replay_finalize {
            self.clear_restoring();
        }
    }

    fn step(&mut self) -> Result<bool, ControllerError> {
        // Step number under which this step's input is journaled.
        let journal_step = self.step;
        self.controller
            .status
            .global_metrics
            .total_initiated_steps
            .store(self.step + 1, Ordering::Release);

        self.step_sender.send_replace(
            StepStatus::new(
                self.step,
                StepAction::Step,
                self.controller
                    .get_transaction_state()
                    .into_coordination_status(),
            )
            .with_request_seq(self.step_request_seq),
        );
        let total_consumed = match Span::new("input")
            .with_category("Step")
            .with_tooltip(|| format!("supply input before step {}", self.step + 1))
            .in_scope(|| self.input_step())?
        {
            Some(total_consumed) => total_consumed,
            None => return Ok(false),
        };

        // Input whose endpoint was removed before `input_step` could collect
        // its result reached the circuit all the same, so this step processes
        // it. See `ControllerStatus::orphaned_input`.
        let total_consumed = total_consumed + self.controller.status.take_orphaned_input();

        self.step += 1;

        // Wake up the backpressure thread to unpause endpoints blocked due to
        // backpressure.
        self.controller.unpark_backpressure();
        self.step_circuit(total_consumed);

        // This step's view of which output connectors are paused. The journal
        // entry below and `push_output` further down both read it, so a
        // connector paused or started in between cannot make the step do one
        // thing and record another.
        let paused_outputs = self.controller.status.paused_output_endpoints();

        // Journal the step we just executed, stamped with the
        // transaction id it belonged to.  Needs to be done after
        // `step_circuit`, because the transaction id is only assigned there.
        if let Some(step_metadata) = self.pending_step_metadata.take() {
            #[cfg(any(test, feature = "testing"))]
            {
                let names = step_metadata
                    .values()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>();
                let mut hook = self.controller.journal_step_hook.lock().unwrap();
                if hook
                    .as_mut()
                    .is_some_and(|hook| hook(&self.controller, &names))
                {
                    *hook = None;
                }
            }

            let transaction_id = self.controller.get_transaction_number() as TransactionId;
            let new_inputs = mem::take(&mut self.pending_new_inputs);
            if let Some(ft) = self.ft.as_mut() {
                ft.write_step(
                    step_metadata,
                    new_inputs,
                    journal_step,
                    transaction_id,
                    &paused_outputs,
                )?;
            }
        }

        let transaction_state = self.controller.get_transaction_state();

        // Read this before the block below clears `replay_finalize`: the step
        // that commits the last replayed transaction still carries replayed
        // output.
        let replayed_output = self.replaying() || self.replay_finalize;

        if transaction_state == TransactionState::None {
            let bootstrapping = self.circuit.bootstrap_in_progress();

            // Don't update the snapshot until bootstrapping is complete (including the additional post-bootstrap transaction).
            // This guarantees that:
            // 1. Ad hoc queries observe a consistent view of the data.
            // 2. Ad hoc snapshots are up-to-date before the pipeline is marked as running.
            if !bootstrapping && !self.bootstrapping {
                // Update `trace_snapshot` to the latest traces.
                //
                // We do this before updating `total_processed_records` so
                // that ad hoc query results always reflect all data that we have
                // reported processing.
                Span::new("update")
                    .with_category("Step")
                    .with_tooltip(|| format!("update ad-hoc tables after step {}", self.step))
                    .in_scope(|| self.update_snapshot());

                // If we just finished replaying, this transaction-boundary step
                // has now refreshed the ad-hoc snapshot with the replayed state,
                // so it is finally safe to clear `restoring` and admit ad-hoc
                // queries. Deferred from the step that exhausted the journal,
                // which is typically mid-transaction and skips `update_snapshot`.
                if self.replay_finalize {
                    self.replay_finalize = false;
                    self.clear_restoring();
                }
            }

            // If bootstrapping has completed, clear self.bootstrapping, but don't update the status flag
            // until the circuit performs an extra transaction to initialize output snapshots
            // (`StepTrigger::trigger` makes sure to force a step as long as `controller.status.bootstrap_in_progress()`
            // is true).
            if self.bootstrapping && !bootstrapping {
                self.bootstrapping = false;
            } else {
                self.controller
                    .status
                    .set_bootstrap_in_progress(bootstrapping);
            }
        }

        // Record that we've processed the records, unless there is a transaction in progress,
        // in which case records are ingested by the circuit but are not fully processed.
        //
        // Do this before we report `Idle`, so that the report carries this step's count.
        let committed_transaction_state = self.controller.get_transaction_state();
        let processed_records = self.processed_records(total_consumed, committed_transaction_state);

        self.step_sender.send_replace(
            StepStatus::new(
                self.step,
                StepAction::Idle,
                transaction_state.into_coordination_status(),
            )
            .with_total_committed_records(
                self.controller
                    .status
                    .committed()
                    .total_processed_input_records,
            )
            .with_request_seq(self.step_request_seq),
        );

        if let Some(ft) = self.ft.as_mut() {
            ft.sync_step()?;
        }
        // Push output batches to output pipelines.
        self.push_output(processed_records, &paused_outputs, replayed_output);
        let replay_consumed = self.replay_consumed;
        if let Some(ft) = self.ft.as_mut() {
            let was_replaying = ft.is_replaying();
            ft.next_step(replay_consumed)?;
            // Replay just finished this step. Keep `restoring` set until a
            // subsequent transaction-boundary step refreshes the ad-hoc
            // snapshot with the replayed state (this step is typically
            // mid-transaction and skipped `update_snapshot`).
            if was_replaying && !ft.is_replaying() {
                self.replay_finalize = true;
            }
            self.finish_replaying();
        }
        self.controller.unpark_backpressure();

        self.controller
            .status
            .global_metrics
            .runtime_elapsed_msecs
            .store(
                self.circuit.runtime_elapsed().as_millis() as u64,
                Ordering::Relaxed,
            );

        Ok(true)
    }

    /// Starts or commits a transaction in the circuit, if the controller's
    /// transaction state calls for it.  `total_consumed` is the input that
    /// this step fed.
    fn advance_transaction(&mut self, total_consumed: BufferSize) -> Result<(), ControllerError> {
        match self
            .controller
            .advance_transaction_state(self.step_feed.as_ref())
        {
            Some(AdvanceTransaction::Start(initiators)) => {
                self.circuit.start_transaction(&initiators)
            }
            Some(AdvanceTransaction::Commit) => {
                if let Some(commit) = self.get_commit_metadata_for_engine(total_consumed) {
                    self.circuit.start_commit_transaction(commit)?;
                }
                Ok(())
            }
            Some(AdvanceTransaction::StartAndCommit(initiators)) => {
                self.circuit.start_transaction(&initiators)?;
                if let Some(commit) = self.get_commit_metadata_for_engine(total_consumed) {
                    self.circuit.start_commit_transaction(commit)?;
                }
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// What the driver takes with the commit of the transaction that commits
    /// now: the controller's state after the transaction, for a driver that
    /// takes it.  The circuit thread keeps the state until the commit ends,
    /// when it becomes the pipeline's checkpoint.
    ///
    /// The commit cannot start after a stop: the stop removed the input
    /// endpoints, so the state would hold none of their positions, and a
    /// restart would read their input again.  The transaction stays open, as
    /// at any stop that comes before a commit.
    ///
    /// # Arguments
    ///
    /// * `total_consumed` - The input that this step fed, which is the last
    ///   input of the transaction.
    ///
    /// # Returns
    ///
    /// `None` if the commit cannot start, and otherwise what the commit
    /// takes: the state, or `None` if the driver does not take it.
    fn get_commit_metadata_for_engine(
        &mut self,
        total_consumed: BufferSize,
    ) -> Option<Option<TransactionCommitMetadata>> {
        if !self.circuit.takes_commit_state() {
            return Some(None);
        }
        let commit = self.get_commit_metadata(total_consumed)?;
        self.committing_state = Some(commit.state.clone());
        Some(Some(commit))
    }

    /// Records that the transaction whose state the driver took has
    /// committed.  The driver holds the state, so the transaction is what a
    /// restart resumes from, as a checkpoint is, and the connectors that wait
    /// for a checkpoint of their input go on.
    fn transaction_committed(&mut self) {
        let Some(state) = self.committing_state.take() else {
            return;
        };
        self.controller.status.notify_checkpoint(state.step);
        self.committed_state = Some(state);
    }

    /// The controller's state after the transaction whose commit starts now,
    /// in the step that fed `total_consumed`, without the program's IR, or
    /// `None` after a stop, which removed the input endpoints.
    ///
    /// The controller feeds no input while a transaction commits, so the
    /// positions and the counts of this step are those of the whole
    /// transaction.  The statistics of the output endpoints are the current
    /// readings: the endpoints have not sent the transaction's output yet.
    fn get_commit_metadata(&self, total_consumed: BufferSize) -> Option<TransactionCommitMetadata> {
        let controller = &self.controller;
        let (inputs, input_statistics) = controller.running_inputs()?;
        // Every field is named, so that the program's IR, megabytes of it, is
        // not copied at each commit.
        let pipeline_config = &controller.status.pipeline_config;
        let config = PipelineConfig {
            global: pipeline_config.global.clone(),
            multihost: pipeline_config.multihost.clone(),
            name: pipeline_config.name.clone(),
            given_name: pipeline_config.given_name.clone(),
            storage_config: pipeline_config.storage_config.clone(),
            secrets_dir: pipeline_config.secrets_dir.clone(),
            inputs,
            outputs: controller.checkpoint_outputs(),
            program_ir: None,
        };

        let mut input_metadata = HashMap::new();
        let mut repeating_inputs = BTreeSet::new();
        for name in config.inputs.keys() {
            // An endpoint with no entry has reported no input, so it has no
            // position and repeats no row.
            let Some(position) = self.input_positions.get(name.as_ref()) else {
                continue;
            };
            if let Some(last) = &position.last {
                input_metadata.insert(name.to_string(), last.clone());
            }
            if position.behind {
                repeating_inputs.insert(name.to_string());
            }
        }

        let state = Checkpoint {
            circuit: None,
            // The step is counted before it starts or commits a transaction.
            step: self.step,
            config,
            processed_records: controller
                .status
                .global_metrics
                .num_total_processed_records()
                + total_consumed.records as u64,
            transaction_number: controller.get_transaction_number(),
            initial_start_time: controller.status.global_metrics.initial_start_time,
            input_metadata: CheckpointOffsets(input_metadata),
            input_statistics,
            output_statistics: controller.checkpoint_output_statistics(),
            input_distribution: controller.input_distribution.clone(),
            output_assignment: controller.output_assignment_for_checkpoint(),
            view_integrals: controller.view_integrals,
            runtime_version: Some(runtime_version().to_string()),
        };
        Some(TransactionCommitMetadata {
            state: Arc::new(state),
            repeating_inputs,
            skipping_outputs: self.skipping_outputs(),
        })
    }

    /// The output endpoints that get none of the output of the transaction
    /// whose commit starts now.
    fn skipping_outputs(&self) -> BTreeSet<String> {
        let silent_bootstrap =
            self.silent_bootstrap && self.controller.status.bootstrap_in_progress();
        let paused = self.controller.status.paused_output_endpoints();
        let transaction = self.controller.get_transaction_number();
        let outputs = self.controller.outputs.read().unwrap();
        outputs
            .by_id
            .iter()
            .filter(|(endpoint_id, endpoint)| {
                step_output_type(
                    paused.contains(endpoint_id),
                    silent_bootstrap,
                    endpoint.created_during_transaction_number == transaction,
                    endpoint.control.is_snapshot_pending(),
                )
                .is_none()
            })
            .map(|(_, endpoint)| endpoint.endpoint_name.clone())
            .collect()
    }

    /// Evaluate the circuit for a single step or a single transaction.
    ///
    /// When processing a transaction, perform a single step within the transaction.
    /// Call `start_transaction` if this is the first step; check transaction commit
    /// status if a commit is in progress.
    ///
    /// When not processing a transaction, call `circuit.transaction` to start and
    /// instantly commit a transaction.
    fn step_circuit(&mut self, total_consumed: BufferSize) {
        // A worker that died, e.g. on a full disk, fails these calls.  Report
        // its error rather than panicking, so the pipeline fails with the
        // worker's explanation instead of a bare controller panic.
        if let Err(error) = self.advance_transaction(total_consumed) {
            self.driver_error(error);
            return;
        }

        let transaction_state = self.controller.get_transaction_state();

        if transaction_state != TransactionState::None {
            debug!("circuit thread: calling 'circuit.step'");

            let committed = Span::new("step")
                .with_category("Step")
                .with_tooltip(|| format!("step {}", self.step))
                .in_scope(|| self.circuit.step(STEP_MAX_WAIT))
                .unwrap_or_else(|e| {
                    self.driver_error(e);
                    false
                });

            debug!("circuit thread: 'circuit.step' returned");

            if let TransactionState::Committing {
                tid,
                start,
                processed_records,
            } = transaction_state
            {
                let n = self
                    .controller
                    .status
                    .global_metrics
                    .num_total_processed_records()
                    - processed_records;
                if !committed {
                    #[cfg(any(test, feature = "testing"))]
                    if let Some(hook) = self.controller.commit_step_hook.lock().unwrap().take() {
                        hook(&self.controller);
                    }

                    let commit_updates = self.commit_updates.get_or_insert_default();
                    if commit_updates.should_update_status() {
                        match self.circuit.commit_progress() {
                            Ok(summary) => {
                                if commit_updates.should_display_status() {
                                    info!(
                                        "Transaction {tid}: Commit of {n} records in progress ({summary})"
                                    );
                                }
                                self.controller
                                    .status
                                    .global_metrics
                                    .set_commit_progress(Some(summary));
                            }
                            Err(e) => {
                                error!(
                                    "Transaction {tid}: Error retrieving commit progress ({})",
                                    e.log_message()
                                );
                                log_debug_detail(&e);
                            }
                        }
                    };
                } else {
                    let duration = start.elapsed();
                    if duration >= COMMIT_DISPLAY_INTERVAL {
                        info!(
                            "Transaction {tid}: Finished committing {n} records in {:.1} seconds",
                            duration.as_secs_f64()
                        );
                    }

                    Span::new("commit")
                        .with_category("Transaction")
                        .with_tooltip(|| format!("transaction {tid} committed {n} records"))
                        .with_start(start)
                        .record();
                    TRANSACTION_COMMIT_TIME_MICROSECONDS.record_duration(duration);

                    self.controller
                        .transaction_info
                        .lock()
                        .unwrap()
                        .finish_commit();

                    self.commit_updates = None;
                    self.controller
                        .status
                        .global_metrics
                        .set_commit_progress(None);
                    self.transaction_committed();
                }
            }
        } else {
            debug!("circuit thread: calling 'circuit.transaction'");
            self.controller.increment_transaction_number();
            let committed = match self.get_commit_metadata_for_engine(total_consumed) {
                None => Ok(false),
                Some(commit) => Span::new("step")
                    .with_category("Step")
                    .with_tooltip(|| format!("step {}", self.step))
                    .in_scope(|| self.circuit.transaction(&Initiators::default(), commit))
                    .map(|()| true),
            };
            match committed {
                Ok(true) => self.transaction_committed(),
                Ok(false) => (),
                Err(e) => self.driver_error(e),
            }
            debug!("circuit thread: 'circuit.transaction' returned");
        }
    }

    /// Update `trace_snapshot` with the latest traces so ad hoc queries pick
    /// up the freshest data.
    fn update_snapshot(&mut self) {
        assert_eq!(
            self.controller.get_transaction_state(),
            TransactionState::None,
            "update_snapshot must be called when no transaction is in progress"
        );

        // Assemble a new snapshot.
        let mut snapshot = BTreeMap::new();
        for (name, clh) in self.controller.catalog.output_iter() {
            if let Some(ih) = &clh.integrate_handle {
                snapshot.insert(name.clone(), ih.take_readers());
            }
        }

        // Install the new snapshot.
        let mut snapshots = self.controller.trace_snapshots.blocking_lock();
        snapshots.insert(self.step, Arc::new(snapshot));
        let max_snapshots = if self
            .controller
            .coordination_request
            .lock()
            .unwrap()
            .is_some()
        {
            2
        } else {
            1
        };
        let old_snapshot = if snapshots.len() > max_snapshots {
            snapshots.pop_first()
        } else {
            None
        };
        drop(snapshots);

        // Drop the old snapshot.  The old values are often final references,
        // because they're snapshots of data that is now obsolete.  Dropping
        // these final references can be expensive because they can contain
        // large amounts of data or require deleting files.  Incurring that cost
        // in the circuit thread will directly delay the start of the next step,
        // so drop them in a separate thread.
        TOKIO.spawn_blocking(move || {
            let _ = std::hint::black_box(old_snapshot);
        });
    }

    /// Removes the input endpoints that [ControllerInner::disconnect_input]
    /// disconnected, except one that still holds input that no step has
    /// collected yet.  The next step collects that input, so that its journal
    /// entry records it, and a later call removes the endpoint.
    ///
    /// Called only between steps, so that the input endpoints do not change
    /// while a step runs.
    fn remove_requested_inputs(&mut self) {
        let removed = self.controller.status.remove_requested_inputs();
        if !removed.is_empty() {
            for endpoint in &removed {
                debug!("Removed input endpoint '{}'", endpoint.endpoint_name);
                // An endpoint that takes the name later starts with no position.
                self.input_positions.remove(&endpoint.endpoint_name);
            }
            self.controller.unpark_backpressure();
        }
    }

    fn checkpoint_requested(&self) -> bool {
        !self.checkpoint_requests.is_empty()
    }

    fn last_checkpoint(&self) -> LastCheckpoint {
        self.controller.last_checkpoint()
    }

    fn last_checkpoint_sync(&self) -> LastCheckpoint {
        self.controller.last_checkpoint_sync()
    }

    fn update_last_checkpoint(&self, result: &Result<Checkpoint, ControllerError>) {
        *self.controller.last_checkpoint.lock().unwrap() = LastCheckpoint {
            timestamp: Instant::now(),
            id: result
                .as_ref()
                .ok()
                .and_then(|c| c.circuit.as_ref())
                .map(|c| c.uuid),
        };
    }

    /// Reports in the step status that the main loop saw the coordination
    /// request numbered `seq`, so that it will not start a step from an older
    /// request.  Sends nothing if the status already says so.
    fn publish_step_request_seq(&mut self, seq: Option<u64>) {
        self.step_request_seq = seq;
        self.step_sender.send_if_modified(|status| {
            let changed = status.request_seq != seq;
            status.request_seq = seq;
            changed
        });
    }

    /// Sets the value in `self.checkpoint_sender` to `checkpoint_coordination`,
    /// but only if that's a real change.  This suppresses lots of duplicate
    /// sends.  Also updates the [CheckpointActivity] reported by `/status`.
    fn set_checkpoint_coordination(
        &mut self,
        checkpoint_coordination: Option<CheckpointCoordination>,
    ) {
        if *self.checkpoint_sender.borrow() != checkpoint_coordination {
            // Update the activity before publishing the new coordination state,
            // so that a coordinator that reacts to the state change already
            // sees the matching activity.
            let mut activity = self.controller.checkpoint_activity.lock().unwrap();
            let delayed_since = activity.delayed_since().unwrap_or_else(Timestamp::now);
            *activity = match &checkpoint_coordination {
                Some(
                    CheckpointCoordination::Delayed(reasons)
                    | CheckpointCoordination::Barriers(reasons),
                ) => CheckpointActivity::Delayed {
                    reasons: reasons.clone(),
                    delayed_since,
                },
                // `Ready` is still "delayed" — waiting for the coordinator.
                Some(CheckpointCoordination::Ready) => CheckpointActivity::Delayed {
                    reasons: vec![TemporarySuspendError::Coordination],
                    delayed_since,
                },
                Some(CheckpointCoordination::InProgress) => CheckpointActivity::InProgress {
                    started_at: Timestamp::now(),
                },
                // `None`, `Done`, `Error`.
                _ => CheckpointActivity::Idle,
            };
            drop(activity);

            self.checkpoint_sender.send_replace(checkpoint_coordination);
        }
    }

    /// Deletes the checkpoints of a multihost host that are older than the
    /// one that the coordinator says every host has.  Waits until no
    /// checkpoint is running on this host.
    fn gc_after_coordinated_checkpoint(&mut self) {
        if self.running_checkpoint.is_some() {
            return;
        }
        let Some(uuid) = self
            .controller
            .coordination_checkpoint_complete
            .lock()
            .unwrap()
            .take()
        else {
            return;
        };
        let keep = self.synced_checkpoints();
        if let Err(error) = self.circuit.gc_checkpoints_before(keep, uuid) {
            error!("error removing old checkpoints: {error}");
        }
    }

    /// The checkpoints that a checkpoint sync still needs, which garbage
    /// collection must keep.
    fn synced_checkpoints(&self) -> HashSet<Uuid> {
        self.sync_checkpoint_requests
            .iter()
            .map(|c| c.uuid())
            .collect()
    }

    fn checkpoint(&mut self) {
        if self.circuit.takes_commit_state() {
            self.checkpoint_at_last_commit();
            return;
        }

        // A checkpoint that starts now answers every request so far.
        if self.running_checkpoint.is_none() {
            self.covered_checkpoint_requests = self.checkpoint_requests.len();
        }

        // Take the currently running checkpoint or try to start a new one.
        let running_checkpoint = if let Some(running_checkpoint) = self.running_checkpoint.take() {
            Ok(running_checkpoint)
        } else if let Err(error) = self.controller.can_checkpoint() {
            Err(error)
        } else {
            // Let the coordinator (and anyone else) know that a checkpoint is
            // in progress.
            //
            // We should do this as early as we can, because the first phase of
            // checkpoint can take a while, but only after `can_checkpoint()`
            // succeeds, because otherwise we'd immediately flip back to some
            // other status below if the checkpoint is delayed e.g. due to a
            // barrier.
            self.set_checkpoint_coordination(Some(CheckpointCoordination::InProgress));

            // Leave disconnected endpoints out of the checkpoint where we can.
            // One that still holds input that a step has not collected, or that
            // is disconnected from now on, is in the checkpoint, and the journal
            // entry of the first step after its removal records the removal.
            self.remove_requested_inputs();

            // Start the checkpoint.
            //
            // This function can take a long time to run.  It calls into all the
            // operators to checkpoint their state.
            Ok(RunningCheckpoint::start(self))
        };

        let result = match running_checkpoint {
            Ok(mut running_checkpoint) => match running_checkpoint.poll(self) {
                None => {
                    self.running_checkpoint = Some(running_checkpoint);
                    return;
                }
                Some(result) => {
                    // Temporary reasons are only allowed to delay the start of
                    // a checkpoint, not fail one that actually started.
                    // (Otherwise, we could have a single requested checkpoint
                    // start and fail and go back and forth to the InProgress
                    // state multiple times, which would be confusing.)
                    debug_assert!(!matches!(
                        result,
                        Err(ControllerError::SuspendError(SuspendError::Temporary(_)))
                    ));

                    result
                }
            },
            Err(error) => Err(ControllerError::from(error)),
        };

        // If the checkpoint failed for some temporary reason, then just defer
        // it instead of canceling it.  (We don't clear
        // `self.checkpoint_requests`, so we'll try again the next time through
        // the main loop.)
        if let Err(ControllerError::SuspendError(SuspendError::Temporary(reasons))) = result {
            // "Temporary" reasons can take an indefinite amount of time to resolve,
            // so log warnings after some time.
            self.checkpoint_delay_warning
                .get_or_insert_with(|| LongOperationWarning::new(Duration::from_secs(1)))
                .check(|elapsed| {
                    info!(
                        "checkpoint delayed {} seconds because of: {}",
                        elapsed.as_secs(),
                        reasons.iter().format(", ").to_string()
                    )
                });

            // Let the coordinator know what's going on.
            let mut delayed = false;
            let mut barriers = false;
            for reason in &reasons {
                match reason {
                    TemporarySuspendError::Replaying | TemporarySuspendError::Bootstrapping => {
                        delayed = true
                    }
                    TemporarySuspendError::TransactionInProgress => {
                        // An ongoing transaction means different things
                        // depending on the transaction state:
                        //
                        // - If the transaction hasn't started committing, then
                        //   the coordinator needs to commit the transaction
                        //   before it can consider checkpointing.
                        //
                        // - If the transaction is committing, then the
                        //   coordinator needs to step the pipeline until commit
                        //   is complete.
                        match self.controller.get_transaction_state() {
                            TransactionState::None => {
                                warn!("Reached unreachable code in checkpoint()");

                                // Seems like the best of some bad choices.
                                delayed = true;
                            }
                            TransactionState::Started { .. } => delayed = true,
                            TransactionState::Committing { .. } => barriers = true,
                        }
                    }
                    TemporarySuspendError::InputEndpointBarrier(_) => barriers = true,
                    TemporarySuspendError::Coordination => (),
                }
            }
            let checkpoint_coordination = Some(if delayed {
                CheckpointCoordination::Delayed(reasons)
            } else if barriers {
                CheckpointCoordination::Barriers(reasons)
            } else {
                // [TemporarySuspendError::Coordination] must be the holdup.
                CheckpointCoordination::Ready
            });
            self.set_checkpoint_coordination(checkpoint_coordination);

            return;
        }
        self.checkpoint_delay_warning = None;

        // Log a warning if the checkpoint failed permanently.
        if let Err(error) = &result {
            warn!("checkpoint failed: {}", error.log_message());
            log_debug_detail(error);
        }

        // Update the coordinator and, on success, advance the checkpointed-step
        // counter so that connectors blocking on `checkpoint_watcher()` can
        // release their pending acknowledgments.
        if let Ok(checkpoint) = &result {
            self.controller.status.notify_checkpoint(checkpoint.step);
        }
        self.set_checkpoint_coordination(Some(match &result {
            Ok(_) => CheckpointCoordination::Done,
            Err(error) => CheckpointCoordination::Error(error.to_string()),
        }));

        // Update the last checkpoint time *after* executing the checkpoint, so
        // that if the checkpoint takes a long time and we have a short
        // checkpoint interval, we get to do other work too.
        //
        // We always update `last_checkpoint`, even if there was an error,
        // because we do not want to spend all our time checkpointing if there's
        // a problem and a short checkpoint interval.
        self.update_last_checkpoint(&result);

        // Apply the result to the requests that it covers.  A request that
        // arrived while it ran stays, and starts the next checkpoint on the
        // next pass of the main loop, which nothing else would wake.
        assert!(
            self.covered_checkpoint_requests <= self.checkpoint_requests.len(),
            "{} checkpoint requests remain, but the checkpoint answers {}",
            self.checkpoint_requests.len(),
            self.covered_checkpoint_requests
        );
        if self.checkpoint_requests.len() > self.covered_checkpoint_requests {
            self.parker.unparker().unpark();
        }
        let result = result.map_err(Arc::new);
        for request in self
            .checkpoint_requests
            .drain(..self.covered_checkpoint_requests)
        {
            match request {
                CheckpointRequest::Scheduled => (),
                CheckpointRequest::CheckpointCommand(_, callback) => callback(result.clone()),
                CheckpointRequest::SuspendCommand(callback) => {
                    // Terminate the circuit only on a *successful* suspend, and
                    // record that the suspend is the reason: that is what lets
                    // `/status` tell a completed suspend apart from a pipeline
                    // that died (see `terminated_status`). A failed suspend
                    // leaves the circuit intact and running; the `/suspend`
                    // handler reports it as `PipelinePhase::Failed` and stops the
                    // pipeline.
                    match &result {
                        Ok(_) => self.controller.status.set_suspended(),
                        Err(e) => self.controller.error(e.clone(), None),
                    }
                    callback(result.clone().map(|_| ()))
                }
            }
        }

        // We may have disabled FT during backfill. Re-enable it after
        // reaching a checkpoint.
        if let Some(ft) = &mut self.ft {
            ft.enable();
        }
    }

    /// Serves the checkpoint requests of a driver that stores the controller's
    /// state with each transaction.
    ///
    /// The last transaction that committed is the checkpoint of such a
    /// pipeline.  A request is answered with the state of that transaction,
    /// at once and with nothing written, also while a transaction is open.  A
    /// scheduled checkpoint has nothing to do.  A request waits for the first
    /// transaction of this run to commit.
    fn checkpoint_at_last_commit(&mut self) {
        let requests = self.checkpoint_requests.len();
        self.checkpoint_requests
            .retain(|request| !matches!(request, CheckpointRequest::Scheduled));
        if self.checkpoint_requests.len() < requests {
            // The next scheduled checkpoint is one interval from now.
            self.controller.last_checkpoint.lock().unwrap().timestamp = Instant::now();
        }
        if self.checkpoint_requests.is_empty() {
            return;
        }

        let result = match self.controller.can_checkpoint_at_commit() {
            Err(error) => Err(Arc::new(ControllerError::from(error))),
            Ok(()) => match &self.committed_state {
                Some(state) => Ok(Checkpoint::clone(state)),
                None => {
                    // The step commits a transaction, and its state answers.
                    self.controller.request_step();
                    return;
                }
            },
        };
        for request in self.checkpoint_requests.drain(..) {
            match request {
                CheckpointRequest::Scheduled => (),
                CheckpointRequest::CheckpointCommand(_, callback) => callback(result.clone()),
                CheckpointRequest::SuspendCommand(callback) => {
                    match &result {
                        Ok(_) => self.controller.status.set_suspended(),
                        Err(e) => self.controller.error(e.clone(), None),
                    }
                    callback(result.clone().map(|_| ()))
                }
            }
        }
    }

    /// Reads and executes all the commands pending from
    /// `self.command_receiver`.
    fn run_commands(&mut self) {
        while let Ok(command) = self.command_receiver.try_recv() {
            match command {
                Command::JsonProfile(reply_callback) => reply_callback(self.circuit.json_profile()),
                Command::Checkpoint(multihost_uuid, reply_callback) => {
                    self.checkpoint_requests
                        .push(CheckpointRequest::CheckpointCommand(
                            multihost_uuid,
                            reply_callback,
                        ));
                }
                Command::Suspend(reply_callback) => {
                    self.checkpoint_requests
                        .push(CheckpointRequest::SuspendCommand(reply_callback));
                }
                Command::SyncCheckpoint((uuid, reply_callback)) => {
                    self.sync_checkpoint_requests
                        .push(SyncCheckpointRequest::Requested {
                            uuid,
                            cb: reply_callback,
                        });
                }
                Command::Rebalance(reply_callback) => reply_callback(self.circuit.rebalance()),
                #[cfg(any(test, feature = "testing"))]
                Command::InjectFatalError(reply_callback) => {
                    reply_callback(self.circuit.inject_fatal_error())
                }
                Command::StartCompaction(reply_callback) => {
                    reply_callback(self.circuit.start_compaction())
                }
            }
        }
    }

    /// Reads and replies to all of the commands pending from
    /// `self.command_receiver` and all of the pending checkpoints in
    /// `self.checkpoint_requests`, without executing them.
    fn flush_commands_and_requests(&mut self) {
        for request in self.checkpoint_requests.drain(..) {
            request.flush();
        }
        for command in self.command_receiver.try_iter() {
            command.flush();
        }
    }

    /// The endpoints that the next step polls, used both to decide whether to
    /// take a step and to execute it. See [StepSelection].
    fn next_step_selection(&self, coordination_request: Option<&StepRequest>) -> StepSelection {
        let inputs = if let Some(coordination_request) = coordination_request {
            coordination_request.inputs
        } else if self.checkpoint_requested()
            && self.ft.is_none()
            && (self
                .checkpoint_requests
                .iter()
                .any(|x| matches!(x, CheckpointRequest::SuspendCommand(_)))
                || self.running_checkpoint.is_none())
            && self.controller.get_transaction_state() == TransactionState::None
        {
            tracing::debug!(
                "checkpoint requested: only CheckpointBarrier inputs will be processed"
            );
            StepInputs::CheckpointBarriers
        } else if self.controller.status.global_metrics.has_run()
            && self.controller.status.global_metrics.reported_state() == PipelineState::Paused
            && !self.controller.commit_waits_for_input()
        {
            // A paused pipeline stops polling the input that connectors
            // buffered, so that a pause is a clear stop point.  (With a
            // coordinator, the coordinator requests the same inputs.)
            //
            // Select by the reported state, not by the requested state, so
            // that when the server reports a pause, no step takes connector
            // input.
            //
            // An API commit includes the input queued at its request, so it
            // waits until all the endpoints are polled (see
            // [CommitTarget::drained]).  Until then, poll them all, even
            // though the pipeline is paused.
            StepInputs::Paused
        } else {
            StepInputs::All
        };

        let committed = if coordination_request.is_none() {
            self.controller
                .transaction_info
                .lock()
                .unwrap()
                .committed_connectors()
        } else {
            // When there is a coordinator, the coordinator decides which input
            // connectors to use.
            HashSet::new()
        };

        StepSelection { inputs, committed }
    }

    /// Requests all of the input adapters to flush their input to the circuit,
    /// and waits for them to finish doing it.
    ///
    /// Returns:
    ///
    /// - `Ok(Some(total_consumed))` if successful.
    /// - `Ok(None)` if the pipeline was terminated before all the input could
    ///   be flushed.  The pipeline is in an inconsistent state (some input
    ///   adapters are still flushing data to the circuit) that can't be
    ///   recovered, so the pipeline process should exit as soon as it can.
    /// - `Err(error)` if there was an error.
    fn input_step(&mut self) -> Result<Option<BufferSize>, ControllerError> {
        #[cfg(any(test, feature = "testing"))]
        if let Some(hook) = self.controller.input_step_hook.lock().unwrap().take() {
            hook(&mut self.input_metadata);
        }
        // Reset; set again at the end only if this step fed input. Early returns
        // below leave them as is, so those steps neither journal nor
        // advance the replay cursor.
        self.pending_step_metadata = None;
        self.pending_new_inputs.clear();
        self.step_feed = None;
        self.replay_consumed = false;
        // No ingestion during bootstrap, while committing a transaction, or at a
        // replay transaction boundary.
        // No ingestion during a stop-the-world bootstrap, a committing
        // transaction, or the concurrent-bootstrap synchronize/finalize window
        // (inputs flow normally during a concurrent backfill). The finalize
        // step -- which refreshes the ad-hoc snapshot after cutover -- keeps the
        // phase at `Synchronizing` so it runs empty here.
        let at_replay_boundary = self.replay_at_boundary();
        if at_replay_boundary && let Some(ft) = self.ft.as_ref() {
            ft.check_unfed_at_boundary()?;
        }
        if self.controller.status.bootstrap_in_progress()
            || self.controller.status.concurrent_bootstrap_phase()
                == ConcurrentBootstrapPhase::Synchronizing
            || self.controller.transaction_commit_in_progress()
            || at_replay_boundary
        {
            return Ok(Some(BufferSize::empty()));
        }
        if let Some(ft) = self.ft.as_mut() {
            ft.feed_replay_step()?;
        }
        let mut step_metadata = HashMap::new();
        if let Some(replay_step) = self.ft.as_ref().and_then(|ft| ft.replay_step.as_ref()) {
            // Reuse input logs from the original step.  Usually, these logs are
            // not used for anything, since we're replaying, but in the corner
            // case where this is the final step to replay and we immediately
            // checkpoint, the checkpoint must have the log records so that, on
            // resume, it can seek the input connectors to the proper location.
            for (name, log) in replay_step.input_logs.iter() {
                let endpoint_id = self.controller.input_endpoint_id_by_name(name).unwrap();
                step_metadata.insert(
                    endpoint_id,
                    (
                        name.clone(),
                        StepResults {
                            resume: Some(Resume::Replay {
                                seek: log.metadata.clone(),
                                replay: log.data.clone(),
                                hash: log.checksums.hash,
                            }),
                            amt: BufferSize {
                                records: log.checksums.num_records as usize,
                                bytes: 0, // XXX
                            },
                        },
                    ),
                );
            }
        }

        // If `checkpoint_requests` is nonempty, then a client has requested a
        // checkpoint, but we haven't been able to write that checkpoint yet.
        // The reasons we haven't written depends on whether exactly-once fault
        // tolerance is enabled:
        //
        // - If exactly once fault tolerance is enabled, then replay has to
        //   complete before we can write the checkpoint
        //   ([TemporarySuspendError::Replaying]).  No special action is needed.
        //
        // - If exactly once fault tolerance is not enabled, then the delay may
        //   be due to [TemporarySuspendError::InputEndpointBarrier], in which
        //   an input endpoint is between possible checkpoint steps.  We will
        //   only flush input for the barrier endpoints (otherwise, it's
        //   possible non-barrier endpoints will become barriers and we
        //   definitely don't want that).
        //
        // - Other causes of [TemporarySuspendError] may occur independent of
        //   fault tolerance configuration.
        //
        // Don't pause inputs during transactions: finishing a transaction may
        // involve ingesting some inputs from connectors. By pausing those inputs
        // we may prevent the transaction from ever completing.
        //
        // Don't pause inputs if a checkpoint has already started, unless a suspend
        // is requested:  once it has started, the checkpoint may be processing in a
        // background thread but this shouldn't stop the pipeline from processing inputs.
        //
        // On suspend, we only allow barrier inputs as the pipeline will just checkpoint and stop.
        //
        // FIXME: the last point means that checkpoints can get delayed indefinitely
        // if the user runs end-to-end transactions. One possible way to solve this
        // in the future is to remove the notion of barriers altogether, making input
        // connectors always checkpointable.
        let coordination_request = self.controller.coordination_request.lock().unwrap().clone();
        let selection = self.next_step_selection(coordination_request.as_ref());

        // Begin the poll before listing the endpoints, so that a poll that
        // begins after a commit request lists every endpoint that the request
        // counted (see [CommitTarget::drained]).
        let poll = self.controller.begin_poll();

        // Only newly reported input belongs in this step's journal. An
        // unpolled endpoint keeps its checkpoint cursor in `input_metadata`,
        // but that cursor may be Seek-only and is not a replayable input log.
        // Collect the ids of the endpoints that we'll flush to the circuit.
        //
        // The set of endpoint ids could change while we're waiting, because
        // adapters can be hot-added and hot-removed (and this really happens
        // with HTTP and ad-hoc input adapters). We only wait for the ones that
        // exist when we start flushing input. New ones will be processed in
        // future steps.
        let statuses = self.controller.status.input_status();
        let mut waiting = HashMap::with_capacity(statuses.len());

        for (&endpoint_id, status) in statuses.iter() {
            let polled = if self.replaying() {
                // Wait for exactly the readers sent Replay for this journal
                // entry, even if one closed without answering. Other readers
                // consumed no input in the recorded step and owe no response.
                step_metadata.contains_key(&endpoint_id)
            } else if status.is_removal_requested() {
                // Don't ask a disconnected endpoint for more input, but collect
                // what it already handed to the circuit.  `disconnect_input`
                // marks an endpoint under the write lock, so an endpoint that
                // we find unmarked gets our `Queue` before its `Disconnect`.
                if status.progress.lock().unwrap().is_some() {
                    waiting.insert(endpoint_id, status.endpoint_name.clone());
                }
                continue;
            } else {
                selection.polls(status)
            };
            if polled {
                if !self.replaying() {
                    // `polls` only selects endpoints that have a reader.
                    let reader = status.reader.as_ref().unwrap();

                    // Don't request a checkpoint if we're processing a
                    // transaction. The `checkpoint_requested` flag requires the
                    // connector to get to a checkpointable state as fast as
                    // possible, which may cause connector's performance to
                    // drop, e.g., some connectors may return 1 record per step.
                    reader.queue(
                        self.checkpoint_requested()
                            && self.controller.get_transaction_state() == TransactionState::None,
                    );
                    if self
                        .ft
                        .as_ref()
                        .is_some_and(|ft| ft.is_new_input(endpoint_id))
                    {
                        self.pending_new_inputs.insert(
                            endpoint_id,
                            (
                                status.endpoint_name.clone(),
                                status.config.clone(),
                                status.is_paused_by_user(),
                            ),
                        );
                    }
                } else {
                    // We already started the input adapters replaying. The set of
                    // input adapters can't change during replay (because we disable
                    // the APIs that could do that during replay).
                }
                waiting.insert(endpoint_id, status.endpoint_name.clone());
            }
        }
        drop(statuses);

        #[cfg(any(test, feature = "testing"))]
        {
            let names = waiting.values().map(String::as_str).collect::<Vec<_>>();
            let mut hook = self.controller.collect_input_hook.lock().unwrap();
            if hook
                .as_mut()
                .is_some_and(|hook| hook(&self.controller, &names))
            {
                *hook = None;
            }
        }

        let mut total_consumed = BufferSize::empty();

        let mut long_op_warning = LongOperationWarning::new(Duration::from_secs(10));
        let mut stop_deadline = None;
        loop {
            // Process input and check for failed input adapters.
            let statuses = self.controller.status.input_status();
            let stopped = self.controller.status.stopped_input_status();
            let mut failed = Vec::new();
            let mut failed_replay = None;
            waiting.retain(|&endpoint_id, _| {
                let Some(status) = statuses.get(&endpoint_id) else {
                    // Only `stop` removes an endpoint while a step runs.  It
                    // keeps the endpoint, which still answers our `Queue`
                    // before its `Disconnect`, so collect the input as usual.
                    let Some(status) = stopped.as_ref().and_then(|s| s.get(&endpoint_id)) else {
                        return false;
                    };
                    if let Some(results) = status.progress.lock().unwrap().take() {
                        total_consumed += results.amt;
                        step_metadata.insert(endpoint_id, (status.endpoint_name.clone(), results));
                        return false;
                    }
                    return status
                        .reader
                        .as_ref()
                        .is_some_and(|reader| !reader.is_closed());
                };
                let Some(results) = mem::take(&mut *status.progress.lock().unwrap()) else {
                    // Check for failure.
                    //
                    // We check for results first, because if an input adapter
                    // queues its last input batch and then exits, we want to
                    // take the input.
                    if status
                        .reader
                        .as_ref()
                        .map(|reader| reader.is_closed())
                        .unwrap_or(false)
                    {
                        if self.replaying() {
                            // A missing replay response means this input was
                            // never ingested. Do not advance the journal cursor
                            // or run the circuit with its recorded checksums.
                            failed_replay = Some(ControllerError::input_transport_error(
                                &status.endpoint_name,
                                true,
                                anyhow!("input reader closed before completing replay"),
                            ));
                            return false;
                        }
                        if status.is_removal_requested() {
                            failed.push(endpoint_id);
                            return false;
                        }
                        if status.metrics.end_of_input.load(Ordering::Acquire) {
                            warn!("Input endpoint {} exited", status.endpoint_name);
                        } else {
                            warn!("Input endpoint {} failed", status.endpoint_name);
                        }
                        // A fatal error (e.g. a circuit breaker giving up)
                        // closes the reader deliberately, but the endpoint
                        // must stay visible in pipeline status with that
                        // error attached, so an operator can find it and
                        // decide when to resume, and so checkpointing keeps
                        // tracking its last position instead of dropping it
                        // (which would otherwise make a restart re-ingest
                        // the connector's input from the start). Only a
                        // close with no fatal error -- a deliberate
                        // disconnect, or a clean end of input -- actually
                        // removes the endpoint here.
                        if status.fatal_error.lock().unwrap().is_none() {
                            failed.push(endpoint_id);
                        }
                        return false;
                    } else {
                        // Keep waiting even if the endpoint was disconnected
                        // since we asked it for input: it acts on our `Queue`
                        // before the `Disconnect`, so it answers or closes.
                        return true;
                    }
                };

                // Input received.
                total_consumed += results.amt;
                step_metadata.insert(endpoint_id, (status.endpoint_name.clone(), results));
                false
            });
            drop(stopped);
            drop(statuses);
            if let Some(error) = failed_replay {
                return Err(error);
            }
            for endpoint_id in failed {
                // An endpoint that takes the name later starts with no position.
                if let Some(status) = self.controller.status.input_status().get(&endpoint_id) {
                    self.input_positions.remove(&status.endpoint_name);
                }
                self.controller.remove_input_endpoint(&endpoint_id);
            }

            // Are we done?
            if waiting.is_empty() {
                break;
            }

            // Warn if we've waited a long time.
            long_op_warning.check(|elapsed| {
                warn!(
                    "still waiting to complete input step after {} seconds, waiting for: {:?}",
                    elapsed.as_secs(),
                    waiting.values().collect::<Vec<_>>()
                )
            });

            // Wait for something to change.
            self.parker.park_timeout(Duration::from_secs(1));
            if self.controller.state() == PipelineState::Terminated {
                // Finish the step with the input that the stopped endpoints
                // still owe, so that it journals all the input that it
                // processes.  Replay, which journals nothing, can stop at once.
                let deadline =
                    *stop_deadline.get_or_insert_with(|| Instant::now() + STOP_INPUT_TIMEOUT);
                if self.replaying() || Instant::now() >= deadline {
                    if !self.replaying() {
                        warn!(
                            "stopping without the input of {:?}, which did not answer within {} seconds",
                            waiting.values().collect::<Vec<_>>(),
                            STOP_INPUT_TIMEOUT.as_secs()
                        );
                    }
                    return Ok(None);
                }
            }
        }

        // Save metadata for checkpointing this step.
        self.input_metadata = match self.ft.as_ref().and_then(|ft| ft.replay_step.as_ref()) {
            None => {
                // Common case: We just completed a normal step. Update each
                // endpoint's recorded resume position as it reports in, but
                // keep the existing entries for endpoints that are not
                // reporting this particular step (e.g. one currently
                // retrying or that has given up with a fatal error):
                // starting from a fresh map here would otherwise drop a
                // connector's last known checkpoint position the moment it
                // stops reporting progress on some step, discarding it from
                // every checkpoint from then on, and making a restart
                // re-ingest it from the beginning.
                let mut input_metadata = std::mem::take(&mut self.input_metadata);

                let statuses = self.controller.status.input_status();
                // Drop the entries of removed endpoints: a checkpoint cannot
                // seek a barrier entry.
                input_metadata.retain(|name, _| {
                    statuses
                        .values()
                        .any(|status| status.endpoint_name == *name)
                });
                // Likewise the positions, whichever way their endpoints left.
                self.input_positions.retain(|name, _| {
                    statuses
                        .values()
                        .any(|status| status.endpoint_name == *name)
                });
                let keeps_positions = self.circuit.takes_commit_state();
                for (&endpoint_id, (_name, results)) in step_metadata.iter() {
                    let Some(endpoint) = statuses.get(&endpoint_id) else {
                        // The endpoint has been removed, so there's nothing to record
                        // in the checkpoint.
                        continue;
                    };
                    if keeps_positions {
                        self.input_positions
                            .entry(endpoint.endpoint_name.clone())
                            .or_default()
                            .report(results.resume.as_ref());
                    }
                    input_metadata.insert(endpoint.endpoint_name.clone(), results.resume.clone());
                    let barrier = results
                        .resume
                        .as_ref()
                        .is_some_and(|resume| resume.is_barrier());
                    endpoint.set_barrier(barrier);
                }
                drop(statuses);

                input_metadata
            }
            Some(replay_step) => {
                // Special case: We just replayed a step.  Make a copy of the
                // metadata to handle the corner case where we execute a
                // checkpoint immediately after we finish replaying but before
                // we execute our first non-replayed step.  See the
                // `ft_immediate_checkpoints` test.
                replay_step
                    .input_logs
                    .iter()
                    .map(|(name, log)| {
                        (
                            name.clone(),
                            Some(Resume::Seek {
                                seek: log.metadata.clone(),
                            }),
                        )
                    })
                    .collect()
            }
        };

        if !self.replaying() && selection.inputs == StepInputs::All {
            self.step_feed = Some(StepFeed {
                poll,
                records: step_metadata
                    .iter()
                    .map(|(&endpoint_id, (_name, results))| {
                        (endpoint_id, results.amt.records as u64)
                    })
                    .collect(),
            });
        }

        // Defer journaling to `step()`, after `step_circuit` assigns the
        // transaction id that this step's circuit evaluation belongs to.
        if self.ft.is_some() {
            self.pending_step_metadata = Some(step_metadata);
        }
        // We fed the current replay step (if any), so the replay cursor may
        // advance after this step.
        if self.replaying() {
            self.replay_consumed = true;
        }

        Ok(Some(total_consumed))
    }

    /// Reports that `total_consumed` has been consumed.
    ///
    /// Returns what the circuit committed, or `None` if a transaction is in
    /// progress: its records are in the circuit but are not committed until it
    /// ends.
    fn processed_records(
        &mut self,
        total_consumed: BufferSize,
        transaction_state: TransactionState,
    ) -> Option<ProcessedRecords> {
        let processed_records = self.controller.status.processed_data(total_consumed);

        let committed = (transaction_state == TransactionState::None).then_some(ProcessedRecords {
            total_processed_input_records: processed_records,
            total_processed_steps: self.step,
        });
        if let Some(committed) = committed {
            self.controller.status.set_committed(committed);
        }

        self.controller.status.update_total_completed_records();

        committed
    }

    /// Pushes all of the records to the output.
    ///
    /// # Arguments
    ///
    /// * `processed_records` is the records processed by the pipeline *before*
    ///   this step. If `processed_records` is `None`, we're in the middle of a
    ///   transaction and the records are not fully processed yet.
    /// * `replayed` is true if this step ran a transaction from the journal.
    fn push_output(
        &mut self,
        processed_records: Option<ProcessedRecords>,
        paused_outputs: &HashSet<EndpointId>,
        replayed: bool,
    ) {
        let silent_bootstrap =
            self.silent_bootstrap && self.controller.status.bootstrap_in_progress();

        // Whether the bootstrap still owes a re-emission to the endpoints whose
        // relations it rebuilds. Until it arrives, those endpoints receive only
        // empty batches: a concurrent bootstrap keeps the pre-existing views
        // live and steps the primary circuit throughout the backfill. Reporting
        // the pipeline's progress on those batches would claim output the
        // endpoint never received, so `processed_records` is withheld from them
        // until the step that carries the re-emission.
        //
        // A silent bootstrap owes nothing: it suppresses the re-emission, and
        // discarding it is what progress means for those endpoints.
        //
        // The step that carries the re-emission is excluded. For a concurrent
        // bootstrap that is the `Finalizing` step: cutover has installed the new
        // views, and the transaction that commits during this phase drains
        // their full contents. `self.bootstrapping` is the stop-the-world
        // analogue, cleared earlier in `step` on the step that completes the
        // bootstrap.
        let bootstrap_owes_reemission = !silent_bootstrap
            && (self.bootstrapping
                || matches!(
                    self.concurrent_phase,
                    ConcurrentPhase::Backfill
                        | ConcurrentPhase::AwaitingSync
                        | ConcurrentPhase::Synchronize
                ));

        let outputs = self.controller.outputs.read().unwrap();
        for (_stream, (output_handles, endpoints)) in outputs.iter_by_stream() {
            let (mut delta_batch, num_delta_records) = if silent_bootstrap {
                let _ = output_handles.delta_handle.take_readers();
                (None, 0)
            } else {
                let delta_batch = output_handles.delta_handle.take_readers().whole;
                let num_delta_records = delta_batch.len();

                (Some(delta_batch), num_delta_records)
            };

            for (i, endpoint_id) in endpoints.iter().enumerate() {
                let endpoint = outputs.lookup_by_id(endpoint_id).unwrap();
                // The engine's source decides what this endpoint sends.
                if endpoint.engine_source {
                    continue;
                }
                let transaction = self.controller.get_transaction_number();

                let owed_reemission = bootstrap_owes_reemission
                    && self
                        .controller
                        .bootstrapped_output_endpoints
                        .contains(&endpoint.endpoint_name);
                let processed_records = if owed_reemission {
                    None
                } else {
                    processed_records
                };

                let created_in_transaction =
                    endpoint.created_during_transaction_number == transaction;
                let output = step_output_type(
                    paused_outputs.contains(endpoint_id),
                    silent_bootstrap,
                    created_in_transaction,
                    endpoint.control.is_snapshot_pending(),
                );
                match output {
                    // The entry carries `processed_records` and no records, so
                    // that the endpoint's progress keeps up with the pipeline.
                    None => {
                        if created_in_transaction {
                            trace!(
                                "Output endpoint '{}' was created during the current transaction (seq. number {}) and will not receive any outputs until the next transaction.",
                                endpoint.endpoint_name, endpoint.created_during_transaction_number
                            );
                        }
                        self.controller.enqueue_empty_batch(
                            *endpoint_id,
                            endpoint,
                            self.step,
                            transaction,
                            processed_records,
                        );
                    }
                    Some(OutputBatchType::Snapshot) => {
                        // A snapshot reflects the state as of the last committed
                        // transaction, so an endpoint that receives one is up to
                        // date with the pipeline's own count even mid-transaction,
                        // where the delta path has no figure to report. An endpoint
                        // still owed a re-emission is the exception: it gets the
                        // pre-cutover snapshot, so its counter has to keep waiting.
                        let processed_records = if owed_reemission {
                            None
                        } else {
                            processed_records.or_else(|| Some(self.controller.status.committed()))
                        };

                        self.controller.enqueue_latest_snapshot(
                            *endpoint_id,
                            &endpoint.stream_name,
                            &endpoint.queue,
                            &endpoint.control,
                            &endpoint.unparker,
                            processed_records,
                            Some(self.step),
                        );
                    }
                    Some(OutputBatchType::Delta) => {
                        self.controller
                            .status
                            .enqueue_batch(*endpoint_id, num_delta_records);

                        let batch = if i == endpoints.len() - 1 {
                            delta_batch.take().unwrap()
                        } else {
                            delta_batch.as_ref().unwrap().clone()
                        };

                        endpoint.queue.push(BatchQueueEntry {
                            step: self.step,
                            transaction,
                            batch_type: OutputBatchType::Delta,
                            data: Some(batch),
                            processed_records,
                            replayed,
                        });

                        // Wake up the output thread.  We're not trying to be smart here and
                        // wake up the thread conditionally if it was previously idle, as I
                        // don't expect this to make any real difference.
                        endpoint.unparker.unpark();
                    }
                }
            }
        }
        drop(outputs);
    }

    fn replaying(&self) -> bool {
        self.ft.as_ref().is_some_and(|ft| ft.is_replaying())
    }

    /// True while replaying when the next journaled step belongs to a
    /// different transaction than the one currently open — meaning the open
    /// transaction must commit (with no new input) before that step is fed.
    /// `input_step` suppresses input on such steps and
    /// `advance_transaction_state` commits the open transaction.
    fn replay_at_boundary(&self) -> bool {
        let Some(next) = self
            .ft
            .as_ref()
            .and_then(|ft| ft.replay_step.as_ref())
            .map(|r| r.transaction_id)
        else {
            return false;
        };
        matches!(
            self.controller.get_transaction_state(),
            TransactionState::Started { .. }
        ) && self.controller.replay_open_transaction_id() != Some(next)
    }

    fn sync_checkpoint_requested(&self) -> bool {
        !self.sync_checkpoint_requests.is_empty()
    }

    fn poll_running_checkpoint_sync(&mut self) {
        fn process_sync_requests(
            requests: &mut Vec<SyncCheckpointRequest>,
            uuid: uuid::Uuid,
            result: Result<(), Arc<ControllerError>>,
        ) {
            for request in requests.extract_if(.., |x| x.uuid() == uuid) {
                if let SyncCheckpointRequest::Requested { cb, .. } = request {
                    (cb)(result.clone());
                }
            }
        }

        let Some(mut running_sync) = self.running_checkpoint_sync.take() else {
            return;
        };

        match running_sync {
            RunningCheckpointSync::Waiting(uuid, _, _) => {
                let Some(result) = running_sync.poll(self) else {
                    self.running_checkpoint_sync = Some(running_sync);
                    return;
                };

                process_sync_requests(&mut self.sync_checkpoint_requests, uuid, result);
            }
            RunningCheckpointSync::Error(uuid, result) => {
                process_sync_requests(&mut self.sync_checkpoint_requests, uuid, Err(result));
            }
            RunningCheckpointSync::Done(uuid) => {
                process_sync_requests(&mut self.sync_checkpoint_requests, uuid, Ok(()));
            }
        };
    }

    fn sync_checkpoint(&mut self) {
        let Some(req) = self.sync_checkpoint_requests.first() else {
            return;
        };

        if self.running_checkpoint_sync.is_none() {
            self.running_checkpoint_sync = Some(RunningCheckpointSync::new(self, req.uuid()));
        }
    }
}

enum CheckpointRequest {
    Scheduled,
    /// A checkpoint command, as part of the multihost checkpoint with the given
    /// UUID if it is `Some`.
    CheckpointCommand(Option<Uuid>, CheckpointCallbackFn),
    SuspendCommand(SuspendCallbackFn),
}

impl CheckpointRequest {
    pub fn flush(self) {
        match self {
            CheckpointRequest::Scheduled => (),
            CheckpointRequest::CheckpointCommand(_, callback) => {
                callback(Err(Arc::new(ControllerError::ControllerExit)))
            }
            CheckpointRequest::SuspendCommand(callback) => {
                callback(Err(Arc::new(ControllerError::ControllerExit)))
            }
        }
    }
}

/// Per-endpoint aggregate of a replayed transaction's input checksums.
///
/// During fault-tolerance replay we verify that re-ingesting the journaled
/// input reproduces what was recorded. The check is done per transaction, not
/// per step: a transaction's commit can take a different number of physical
/// steps on replay than during recording (e.g. under a streaming exchange with
/// several workers), so the individual per-step record counts and hashes are
/// not reproducible, but their per-transaction aggregate is.
///
/// `num_records` is summed and `hash` is XORed across the transaction's steps,
/// which makes the aggregate independent of how the input was split across
/// steps. A divergence is overwhelmingly likely to be detected: replay would
/// have to reproduce both the exact total record count and the XOR of every
/// per-step 64-bit hash while still ingesting different data.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
struct ReplayChecksumAggregate {
    num_records: u64,
    hash: u64,
}

impl ReplayChecksumAggregate {
    fn add(&mut self, checksums: &InputChecksums) {
        self.num_records = self.num_records.wrapping_add(checksums.num_records);
        self.hash ^= checksums.hash;
    }
}

/// Accumulates the recorded and replayed input checksums of the transaction
/// currently being replayed, so the two can be compared when the transaction
/// boundary is reached (see [FtState::verify_replay_transaction]).
struct ReplayTransactionCheck {
    /// Journaled id of the transaction being accumulated.
    transaction_id: TransactionId,

    /// Checksums read from the journal, aggregated per input endpoint.
    recorded: HashMap<String, ReplayChecksumAggregate>,

    /// Checksums actually re-ingested during replay, aggregated per input
    /// endpoint.
    replayed: HashMap<String, ReplayChecksumAggregate>,
}

impl ReplayTransactionCheck {
    fn new(transaction_id: TransactionId) -> Self {
        Self {
            transaction_id,
            recorded: HashMap::new(),
            replayed: HashMap::new(),
        }
    }
}

/// Tracks fault-tolerant state in a controller [CircuitThread].
struct FtState {
    /// Used to temporarily disable journaling.
    enabled: bool,

    /// The controller.
    controller: Arc<ControllerInner>,

    /// The journal.
    journal: Box<dyn StepJournal>,

    /// The journal record currently being replayed (fed to the circuit), if
    /// we're replaying.
    replay_step: Option<StepMetadata>,

    /// Whether `replay_step`'s endpoint changes and input have been handed to
    /// the endpoints.  `input_step` does that only when the step will consume
    /// the input, so no input reaches the circuit while it commits the
    /// previous replayed transaction.
    replay_fed: bool,

    /// Journaled step numbers to replay, in recorded order. Replay iterates
    /// these (decoupled from the physical step counter, which can diverge when
    /// a transaction's commit takes a different number of steps on replay).
    /// `replay_cursor` indexes the current `replay_step`.
    replay_steps: Vec<Step>,
    replay_cursor: usize,

    /// Accumulates the current replay transaction's recorded and replayed input
    /// checksums, verified at each transaction boundary. `None` while not
    /// replaying or before the first replayed step of a transaction.
    replay_check: Option<ReplayTransactionCheck>,

    /// Input endpoint ids, names, and whether the endpoints are paused, at the
    /// time we wrote the last step, so that we can log changes for the replay
    /// log.
    input_endpoints: HashMap<EndpointId, (String, bool)>,

    /// The same for the output endpoints, so that replay drops the output of a
    /// paused endpoint exactly as the recorded run did.
    output_endpoints: HashMap<EndpointId, (String, bool)>,
}

impl FtState {
    /// Initializes fault tolerance state from storage.
    fn open(
        storage: &dyn PipelineStorage,
        step: Step,
        controller: Arc<ControllerInner>,
    ) -> Result<Self, ControllerError> {
        let journal = storage.open_journal(JournalMode::Open(step))?;
        let replay_steps = journal.list_steps(step)?;
        let replay_step = match replay_steps.first() {
            Some(&first) => journal.read(first)?,
            None => None,
        };
        controller.set_replay_transaction_id(replay_step.as_ref().map(|r| r.transaction_id));
        let last_replay_step = match replay_steps.last() {
            Some(&last) => journal.read(last)?,
            None => None,
        };
        controller.set_last_replay_transaction_id(last_replay_step.map(|r| r.transaction_id));
        Ok(Self {
            enabled: true,
            input_endpoints: Self::initial_input_endpoints(&controller),
            output_endpoints: Self::initial_output_endpoints(&controller),
            controller,
            replay_step,
            replay_fed: false,
            replay_steps,
            replay_cursor: 0,
            replay_check: None,
            journal,
        })
    }

    /// Initializes fault tolerance state from storage, truncating any existing
    /// journal instead of replaying recorded steps.
    fn open_and_truncate(
        storage: &dyn PipelineStorage,
        controller: Arc<ControllerInner>,
    ) -> Result<Self, ControllerError> {
        let journal = storage.open_journal(JournalMode::Truncate)?;
        Ok(Self {
            enabled: true,
            input_endpoints: Self::initial_input_endpoints(&controller),
            output_endpoints: Self::initial_output_endpoints(&controller),
            controller,
            replay_step: None,
            replay_fed: false,
            replay_steps: Vec::new(),
            replay_cursor: 0,
            replay_check: None,
            journal,
        })
    }

    /// Creates new fault tolerance state on storage.
    fn create(
        storage: &dyn PipelineStorage,
        controller: Arc<ControllerInner>,
    ) -> Result<Self, ControllerError> {
        let config = controller.status.pipeline_config.clone();
        let checkpoint = Checkpoint {
            circuit: None,
            step: 0,
            config,
            processed_records: 0,
            transaction_number: 0,
            initial_start_time: controller.status.global_metrics.initial_start_time,
            input_metadata: CheckpointOffsets::default(),
            input_statistics: HashMap::new(),
            output_statistics: HashMap::new(),
            input_distribution: controller.input_distribution.clone(),
            output_assignment: controller.output_assignment_for_checkpoint(),
            view_integrals: controller.view_integrals,
            runtime_version: Some(runtime_version().to_string()),
        };
        let journal = storage.open_journal(JournalMode::Create(&checkpoint))?;

        Ok(Self {
            enabled: true,
            input_endpoints: Self::initial_input_endpoints(&controller),
            output_endpoints: Self::initial_output_endpoints(&controller),
            controller,
            replay_step: None,
            replay_fed: false,
            replay_steps: Vec::new(),
            replay_cursor: 0,
            replay_check: None,
            journal,
        })
    }

    fn disable(&mut self) {
        self.enabled = false;
    }

    /// Returns true if journaling this step must record `endpoint_id` as a new
    /// input endpoint.
    fn is_new_input(&self, endpoint_id: EndpointId) -> bool {
        self.enabled && !self.is_replaying() && !self.input_endpoints.contains_key(&endpoint_id)
    }

    /// Disconnects the ad hoc INSERT endpoints that a restart restored (see
    /// [ControllerInner::disconnect_adhoc_inputs]), once replay no longer needs
    /// them, and forgets them so that the journal does not record removing
    /// them.
    fn disconnect_adhoc_inputs(&mut self) {
        self.controller.disconnect_adhoc_inputs();
        self.input_endpoints = Self::initial_input_endpoints(&self.controller);
    }

    fn enable(&mut self) {
        self.enabled = true;
    }

    fn initial_input_endpoints(
        controller: &ControllerInner,
    ) -> HashMap<EndpointId, (String, bool)> {
        controller
            .status
            .input_status()
            .iter()
            .map(|(id, status)| {
                (
                    *id,
                    (status.endpoint_name.clone(), status.is_paused_by_user()),
                )
            })
            .collect()
    }

    fn initial_output_endpoints(
        controller: &ControllerInner,
    ) -> HashMap<EndpointId, (String, bool)> {
        controller
            .status
            .output_status()
            .iter()
            .map(|(id, status)| {
                (
                    *id,
                    (status.endpoint_name.clone(), status.is_paused_by_user()),
                )
            })
            .collect()
    }

    fn replay_step(
        step: Step,
        metadata: &StepMetadata,
        controller: &Arc<ControllerInner>,
    ) -> Result<(), ControllerError> {
        if metadata.step != step {
            return Err(ControllerError::UnexpectedStep {
                actual: metadata.step,
                expected: step,
            });
        }
        info!("replaying input step {}", step);
        for endpoint_name in &metadata.remove_inputs {
            // An endpoint removed just before a checkpoint is not in the
            // checkpoint, but the journal records its removal in the next
            // step, which is the first step that replay runs.  Ignore it.
            if let Ok(endpoint_id) = controller.input_endpoint_id_by_name(endpoint_name) {
                controller.remove_input_endpoint(&endpoint_id);
            }
        }
        for (endpoint_name, config) in &metadata.add_inputs {
            // An endpoint added just before a checkpoint is already in the
            // checkpoint, but the journal records its addition in the next
            // step, which is the first step that replay runs.  Skip it if the
            // checkpoint restored it with the same config.
            if let Ok(endpoint_id) = controller.input_endpoint_id_by_name(endpoint_name)
                && controller.status.input_status()[&endpoint_id].config == *config
            {
                continue;
            }
            controller.connect_input(endpoint_name, config, None, None)?;
        }
        for (endpoint_name, pause) in &metadata.changed_inputs {
            if *pause {
                controller.pause_input_endpoint(endpoint_name)?;
            } else {
                controller.start_input_endpoint(endpoint_name)?;
            }
        }
        for (endpoint_name, pause) in &metadata.changed_outputs {
            let result = if *pause {
                controller.pause_output_endpoint(endpoint_name)
            } else {
                controller.start_output_endpoint(endpoint_name)
            };
            // Unlike the input endpoints, which `add_inputs`/`remove_inputs`
            // reconstruct exactly as the recorded run had them, output
            // endpoints are rebuilt from the pipeline configuration. An
            // endpoint that only ever existed outside it, such as an `/egress`
            // stream the API created, is legitimately gone by now, and the
            // state recorded for it is moot. Failing the replay over it would
            // leave the pipeline unable to start at all.
            if let Err(ControllerError::UnknownOutputEndpoint { .. }) = &result {
                warn!(
                    "ignoring the recorded paused state of output endpoint '{endpoint_name}', which no longer exists"
                );
            } else {
                result?;
            }
        }
        for (endpoint_name, log) in &metadata.input_logs {
            let endpoint_id = controller.input_endpoint_id_by_name(endpoint_name)?;
            let status = &controller.status.input_status()[&endpoint_id];
            if let Some(reader) = status.reader.as_ref() {
                // A step that a newer version journaled can need a feature
                // that the checkpoint did not need.
                let metadata =
                    take_resume_features(Some(log.metadata.clone()), status.resume_features)
                        .map_err(|e| {
                            ControllerError::input_transport_error(endpoint_name, true, e)
                        })?
                        .unwrap_or_default();
                reader.replay(metadata, log.data.clone())
            }
        }
        Ok(())
    }

    /// Hands the current replay step's endpoint changes and input to the
    /// endpoints, if that has not happened yet.
    fn feed_replay_step(&mut self) -> Result<(), ControllerError> {
        if let Some(record) = &self.replay_step
            && !self.replay_fed
        {
            Self::replay_step(
                self.replay_steps[self.replay_cursor],
                record,
                &self.controller,
            )?;
            self.replay_fed = true;
        }
        Ok(())
    }

    /// Fails if the next journaled step, which belongs to a later transaction
    /// than the open one, was already handed to the input endpoints.
    ///
    /// Its input could then reach the circuit before the open transaction
    /// commits, and the open transaction would commit with it.  The checksums
    /// that [Self::verify_replay_transaction] compares would still match,
    /// because they cover what the endpoints read, not the transaction their
    /// input entered.  An exactly-once output would then skip the shifted
    /// transaction as already written, and lose its changes.
    fn check_unfed_at_boundary(&self) -> Result<(), ControllerError> {
        if let Some(record) = &self.replay_step
            && self.replay_fed
        {
            let error = format!(
                "replay handed journaled step {} of transaction {} to the input endpoints before the previous transaction committed",
                record.step, record.transaction_id
            );
            error!("{error}");
            return Err(ControllerError::ReplayFailure { error });
        }
        Ok(())
    }

    /// Writes `step_metadata` to the step writer.
    fn write_step(
        &mut self,
        step_metadata: HashMap<u64, (String, StepResults)>,
        new_inputs: HashMap<EndpointId, (String, InputEndpointConfig, bool)>,
        step: Step,
        transaction_id: TransactionId,
        paused_outputs: &HashSet<EndpointId>,
    ) -> Result<(), ControllerError> {
        if !self.enabled {
            return Ok(());
        }
        match &self.replay_step {
            None => {
                let mut remove_inputs = HashSet::new();
                let mut add_inputs = HashMap::new();
                let mut changed_inputs = HashMap::new();
                let live_inputs = self.controller.status.input_status();

                // `stop` removes every endpoint, which must not go into the
                // journal: replay would remove endpoints that were live.  It
                // moves them to the stopped list with `live_inputs`
                // write-locked, so if there is a stopped list, it holds the
                // endpoints as they were at the stop.  Compute the diff
                // against that.
                let stopped_inputs = self.controller.status.stopped_input_status();
                let inputs = stopped_inputs.as_ref().unwrap_or(&live_inputs);

                // Replay feeds each endpoint its logged input after it applies
                // the entry's endpoint additions and removals, so every
                // endpoint whose input this entry logs must exist then.  The
                // circuit thread removes endpoints only between steps, so
                // they are all still in `inputs`.
                let logged = step_metadata.keys().copied().collect::<HashSet<_>>();

                // Compute the endpoint lifecycle diff (added/removed/paused since
                // the previous step) that this step's journal entry records.
                self.input_endpoints
                    .retain(|endpoint_id, (endpoint_name, paused)| {
                        if let Some(endpoint) = inputs.get(endpoint_id) {
                            let now_paused = endpoint.is_paused_by_user();
                            if *paused != now_paused {
                                changed_inputs.insert(endpoint_name.clone(), now_paused);
                                *paused = now_paused;
                            }
                            true
                        } else {
                            remove_inputs.insert(endpoint_name.clone());
                            false
                        }
                    });
                for (endpoint_id, status) in inputs.iter() {
                    self.input_endpoints.entry(*endpoint_id).or_insert_with(|| {
                        add_inputs.insert(status.endpoint_name.clone(), status.config.clone());
                        (status.endpoint_name.clone(), status.is_paused_by_user())
                    });
                }
                drop(stopped_inputs);
                drop(live_inputs);

                // Each endpoint whose input this entry logs is in the diff
                // above.  Make sure, as replay cannot apply the entry without it.
                for (endpoint_id, (endpoint_name, config, paused)) in new_inputs {
                    if logged.contains(&endpoint_id) {
                        self.input_endpoints.entry(endpoint_id).or_insert_with(|| {
                            add_inputs.insert(endpoint_name.clone(), config);
                            (endpoint_name, paused)
                        });
                    }
                }

                let changed_outputs = self.changed_outputs(paused_outputs);

                let input_logs = step_metadata
                    .into_values()
                    .map(|(name, result)| (name, result.try_into().unwrap()))
                    .collect();
                let step_metadata = StepMetadata {
                    step,
                    transaction_id,
                    remove_inputs,
                    add_inputs,
                    changed_inputs,
                    input_logs,
                    changed_outputs,
                };
                self.journal.write(&step_metadata)?;
            }
            Some(_) => {
                // We're replaying, so there's nothing to record in the journal.
                // Instead, accumulate this step's input checksums so we can
                // verify that the transaction re-ingested the recorded input
                // once it reaches its boundary. We check per transaction, not
                // per step, because a transaction's commit can take a different
                // number of physical steps on replay than during recording (see
                // `ReplayChecksumAggregate`).
                self.accumulate_replay_check(&step_metadata)?;
            }
        };
        Ok(())
    }

    /// Output endpoints whose paused state changed since the previous step,
    /// and their new state.  Updates the recorded state to match.
    ///
    /// Only the paused state is journaled: unlike an input endpoint, an output
    /// endpoint added or removed during the recorded run does not change what
    /// the circuit computes, and replay reconstructs the endpoints from the
    /// pipeline configuration.
    fn changed_outputs(&mut self, paused_outputs: &HashSet<EndpointId>) -> HashMap<String, bool> {
        let mut changed_outputs = HashMap::new();

        // Skip while the controller is shutting down: the diff would record
        // what the shutdown does to the endpoints, which replay must not do.
        if self.controller.state() == PipelineState::Terminated {
            return changed_outputs;
        }

        let outputs = self.controller.status.output_status();
        self.output_endpoints
            .retain(|endpoint_id, (endpoint_name, paused)| {
                if !outputs.contains_key(endpoint_id) {
                    return false;
                }
                let now_paused = paused_outputs.contains(endpoint_id);
                if *paused != now_paused {
                    changed_outputs.insert(endpoint_name.clone(), now_paused);
                    *paused = now_paused;
                }
                true
            });
        for (endpoint_id, status) in outputs.iter() {
            self.output_endpoints
                .entry(*endpoint_id)
                .or_insert_with(|| {
                    (
                        status.endpoint_name.clone(),
                        paused_outputs.contains(endpoint_id),
                    )
                });
        }

        changed_outputs
    }

    /// Accumulates one replayed step's recorded and re-ingested input checksums
    /// into the current transaction's [ReplayTransactionCheck]. When the step
    /// begins a new transaction, the previous one is first verified (see
    /// [Self::verify_replay_transaction]).
    fn accumulate_replay_check(
        &mut self,
        step_metadata: &HashMap<u64, (String, StepResults)>,
    ) -> Result<(), ControllerError> {
        // Recorded checksums for this step, copied out so the borrow of
        // `self.replay_step` ends before we touch `self.replay_check`.
        let (transaction_id, recorded) = match &self.replay_step {
            Some(record) => (
                record.transaction_id,
                record
                    .input_logs
                    .iter()
                    .map(|(name, log)| (name.clone(), log.checksums))
                    .collect::<Vec<_>>(),
            ),
            None => return Ok(()),
        };

        // A change of transaction id marks a boundary: the transaction we were
        // accumulating is complete, so verify it before starting the next one.
        if self
            .replay_check
            .as_ref()
            .is_some_and(|check| check.transaction_id != transaction_id)
        {
            self.verify_replay_transaction()?;
        }

        let check = self
            .replay_check
            .get_or_insert_with(|| ReplayTransactionCheck::new(transaction_id));
        for (name, checksums) in &recorded {
            check
                .recorded
                .entry(name.clone())
                .or_default()
                .add(checksums);
        }
        for (name, results) in step_metadata.values() {
            if let Some(checksums) = Self::replayed_checksums(results) {
                check
                    .replayed
                    .entry(name.clone())
                    .or_default()
                    .add(&checksums);
            }
        }
        Ok(())
    }

    /// Verifies that the transaction just replayed re-ingested the same input
    /// that was recorded for it, comparing the per-endpoint aggregates
    /// collected by [Self::accumulate_replay_check]. Returns
    /// [ControllerError::ReplayFailure] on any divergence. A no-op when no
    /// transaction is currently accumulated.
    fn verify_replay_transaction(&mut self) -> Result<(), ControllerError> {
        let Some(check) = self.replay_check.take() else {
            return Ok(());
        };
        if check.replayed != check.recorded {
            let error = format!(
                "replayed transaction {} ingested different input than was recorded:\n\
                 recorded: {:?}\nreplayed: {:?}",
                check.transaction_id, check.recorded, check.replayed
            );
            error!("{error}");
            return Err(ControllerError::ReplayFailure { error });
        }
        Ok(())
    }

    /// Extracts the input record count and hash from a replayed step's results,
    /// or `None` if the results carry no replay checksums.
    fn replayed_checksums(results: &StepResults) -> Option<InputChecksums> {
        match &results.resume {
            Some(Resume::Replay { hash, .. }) => Some(InputChecksums {
                num_records: results.amt.records as u64,
                hash: *hash,
            }),
            _ => None,
        }
    }

    /// Waits for the step writer to commit the step (written by
    /// [Self::write_step]) to stable storage.
    fn sync_step(&mut self) -> Result<(), ControllerError> {
        //self.journal.wait()?;
        Ok(())
    }

    /// Advance to the next journaled step to replay, but only if the current
    /// one was actually fed to the circuit this step (`consumed`). When the
    /// current step was instead suppressed — e.g. to commit the open
    /// transaction at a recorded boundary — we keep it so it is fed once the
    /// commit completes.
    fn next_step(&mut self, consumed: bool) -> Result<(), ControllerError> {
        if !self.enabled {
            return Ok(());
        }

        if self.is_replaying() && consumed {
            self.replay_cursor += 1;
            // `.copied()` ends the borrow of `self.replay_steps` so the `None`
            // arm can take `&mut self` to verify the final transaction.
            match self.replay_steps.get(self.replay_cursor).copied() {
                Some(step) => {
                    self.replay_step = self.journal.read(step)?;
                    self.replay_fed = false;
                    // Reproduces a past bug, for testing
                    // `check_unfed_at_boundary`.
                    #[cfg(any(test, feature = "testing"))]
                    if self.controller.feed_replay_early.load(Ordering::Acquire) {
                        self.feed_replay_step()?;
                    }
                }
                None => {
                    // No more steps to replay. The boundary check in
                    // `accumulate_replay_check` only fires when a later
                    // transaction begins, so verify the last one here.
                    self.verify_replay_transaction()?;
                    info!("replay complete, starting pipeline");
                    self.disconnect_adhoc_inputs();
                    self.replay_step = None;
                }
            };
            self.controller
                .set_replay_transaction_id(self.replay_step.as_ref().map(|r| r.transaction_id));
        }
        Ok(())
    }

    /// Delete journal entries up to, but not including, `step`, because we just
    /// checkpointed `step`.
    ///
    /// We don't delete entries for `step` and beyond because further steps
    /// might have carried on while the checkpoint was committing.
    fn checkpointed(&mut self, step: Step) -> Result<(), ControllerError> {
        self.journal.delete(0..step)?;
        Ok(())
    }

    fn is_replaying(&self) -> bool {
        self.replay_step.is_some()
    }
}

/// Determines the input endpoints that the next step will poll.
///
/// [StepTrigger] and [CircuitThread::input_step] must agree on this set. The
/// trigger decides to step from the amount of input those endpoints have
/// buffered, and `input_step` then consumes exactly those endpoints. Counting
/// an endpoint that `input_step` will not poll sends the circuit in a busy
/// loop, stepping on empty inputs.
struct StepSelection {
    /// Which endpoints the coordinator, or a pending checkpoint, allows.
    inputs: StepInputs,

    /// Connectors that have committed the in-progress transaction.
    ///
    /// They are not polled until the transaction commits.
    committed: HashSet<String>,
}

impl StepSelection {
    /// True if the next step polls `status`.
    fn polls(&self, status: &InputEndpointStatus) -> bool {
        // An endpoint whose `open()` has not returned yet has no reader, so it
        // cannot be queued and would never report progress.  Nothing it
        // buffered can be consumed yet, so leave it for a future step.
        let Some(reader) = status.reader.as_ref() else {
            return false;
        };
        // A disconnected endpoint is not asked for input; see `input_step`.
        if status.is_removal_requested() {
            return false;
        }
        // A closed reader cannot consume its abandoned buffers, but it may
        // have reported a final batch before closing. Collect that progress
        // before excluding it from polling and step-trigger accounting.
        if reader.is_closed() && status.progress.lock().unwrap().is_none() {
            return false;
        }
        if self.committed.contains(&status.endpoint_name) {
            return false;
        }
        match self.inputs {
            StepInputs::All => true,
            StepInputs::Paused => status.config.connector_config.transport.is_http_input(),
            StepInputs::CheckpointBarriers => status.is_barrier(),
            StepInputs::None => false,
        }
    }

    /// Records buffered by the endpoints that the next step polls.
    ///
    /// Input buffered by any other endpoint stays buffered across the step, so
    /// it must not enter the decision to take one.
    fn buffered_records(&self, statuses: &BTreeMap<EndpointId, InputEndpointStatus>) -> u64 {
        statuses
            .values()
            .filter(|status| self.polls(status))
            .map(|status| status.metrics.buffered_records.load(Ordering::Relaxed))
            .sum()
    }
}

/// Decides when to trigger a step.
struct StepTrigger {
    /// Time when `max_buffering_delay` expires.
    buffer_timeout: Option<Instant>,

    controller: Arc<ControllerInner>,

    /// Maximum time to wait before stepping after receiving at least one record
    /// but fewer than `min_batch_size_records`.
    max_buffering_delay: Duration,

    /// Minimum number of records to receive before unconditionally triggering a
    /// step.
    min_batch_size_records: u64,

    /// Time between automatic checkpoints.
    checkpoint_interval: Option<Duration>,

    /// Time between automatic checkpoint syncs.
    sync_interval: Option<Duration>,
}

/// Action for the controller to take.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Action {
    /// Park until time `.0`, or forever if `None`.
    Park(Option<Instant>),

    /// Write a checkpoint.
    Checkpoint,

    /// Step the circuit.
    Step,

    /// Synchronize a checkpoint to object storage.
    SyncCheckpoint(uuid::Uuid),
}

/// The push that the push timer of a pipeline makes next.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct TimedPush {
    /// The checkpoint to push.
    checkpoint: uuid::Uuid,

    /// When the timer pushes it.
    at: Instant,
}

impl TimedPush {
    /// Returns the push that the push timer makes next, if any.
    ///
    /// [StepTrigger::trigger] decides both whether to push and how long to
    /// park from this value, so that it never parks until a push that it will
    /// not make: a deadline in the past makes the park return at once, and
    /// the circuit thread spins until something else changes. A host of a
    /// multihost pipeline makes no timed pushes, because its coordinator
    /// starts the pushes of all hosts.
    ///
    /// # Arguments
    ///
    /// * `interval` - the time between automatic pushes, if any.
    /// * `last_checkpoint` - the newest checkpoint of the pipeline.
    /// * `last_sync` - the newest checkpoint that the pipeline pushed.
    /// * `push_requested` - whether a push has been requested already.
    /// * `coordinated` - whether a coordinator steps the pipeline.
    ///
    /// # Returns
    ///
    /// The newest checkpoint and when to push it, or `None` if the timer has
    /// nothing to push.
    fn next(
        interval: Option<Duration>,
        last_checkpoint: &LastCheckpoint,
        last_sync: &LastCheckpoint,
        push_requested: bool,
        coordinated: bool,
    ) -> Option<Self> {
        let interval = interval?;
        let checkpoint = last_checkpoint.id?;
        if coordinated || push_requested || checkpoint.is_nil() || last_sync.id == Some(checkpoint)
        {
            return None;
        }
        Some(Self {
            checkpoint,
            at: last_sync.timestamp + interval,
        })
    }
}

impl StepTrigger {
    /// Returns a new [StepTrigger].
    fn new(controller: Arc<ControllerInner>) -> Self {
        let config = &controller.status.pipeline_config.global;
        let max_buffering_delay = config.max_buffering_delay().into();
        let min_batch_size_records = config.min_batch_size_records;
        let checkpoint_interval = config.fault_tolerance.checkpoint_interval();
        let sync_interval = config.storage.as_ref().and_then(|s| match &s.backend {
            StorageBackendConfig::File(file) => file
                .sync
                .as_ref()
                .and_then(|s| s.checkpoint_push_interval)
                .map(Into::into),
            _ => None,
        });

        Self {
            controller,
            buffer_timeout: None,
            max_buffering_delay,
            min_batch_size_records,
            checkpoint_interval,
            sync_interval,
        }
    }

    /// Determines when to trigger the next step, given:
    ///
    /// - The metadata about the last checkpoint.
    /// - The metadata about the last sync checkpoint.
    /// - Whether we're currently `replaying`.
    /// - Whether the pipeline is currently `bootstrapping`.
    /// - Whether a checkpoint has already been requested.
    /// - The current [StepRequest] and the current step.
    ///
    /// Returns the action for the controller to take.
    #[allow(clippy::too_many_arguments)]
    fn trigger(
        &mut self,
        last_checkpoint: LastCheckpoint,
        last_sync: LastCheckpoint,
        replaying: bool,
        bootstrapping: bool,
        concurrent_active: bool,
        checkpoint_requested: bool,
        sync_checkpoint_requested: bool,
        step_selection: &StepSelection,
        coordination_request: Option<StepRequest>,
        step: Step,
    ) -> Action {
        // Time of the next checkpoint. Suppressed while a concurrent bootstrap
        // is active: the engine blocks checkpoints until cutover.
        let next_checkpoint = if let Some(checkpoint_interval) = self.checkpoint_interval
            && coordination_request.is_none()
            && !concurrent_active
            && !checkpoint_requested
        {
            Some(last_checkpoint.timestamp + checkpoint_interval)
        } else {
            None
        };

        // The push that the push timer makes next. One value decides both
        // whether to push and how long to park; see [TimedPush::next].
        let timed_push = TimedPush::next(
            self.sync_interval,
            &last_checkpoint,
            &last_sync,
            sync_checkpoint_requested,
            coordination_request.is_some(),
        );

        let now = Instant::now();

        fn timer_expired(timer: Option<Instant>, now: Instant) -> bool {
            timer.is_some_and(|timer| now >= timer)
        }

        // Decide what to do, or choose `None` to trigger a step based on
        // whether there is buffered data.
        let result = if let Some(request) = &coordination_request {
            match request.action {
                StepAction::Step if request.step >= step => Some(Action::Step),
                StepAction::Trigger if request.step >= step => {
                    if self
                        .controller
                        .status
                        .unset_step_requested(step_selection.inputs)
                    {
                        // The `clock` connector requests steps explicitly.
                        Some(Action::Step)
                    } else {
                        None
                    }
                }
                _ => Some(Action::Park(None)),
            }
        } else if replaying
            || self.controller.transaction_commit_requested()
            || bootstrapping
            || concurrent_active
        {
            Some(Action::Step)
        } else if timer_expired(next_checkpoint, now) {
            Some(Action::Checkpoint)
        } else if let Some(push) = timed_push
            && now >= push.at
        {
            Some(Action::SyncCheckpoint(push.checkpoint))
        } else if self
            .controller
            .status
            .unset_step_requested(step_selection.inputs)
        {
            // This is after checking the checkpoint timer so that step requests
            // can't indefinitely delay a checkpoint.
            Some(Action::Step)
        } else {
            None
        };

        // Implement triggering a step based on buffered data.
        let result = if let Some(result) = result {
            result
        } else {
            // Count buffered records, over exactly the endpoints that
            // `input_step()` will poll if this trigger decides to run a step.
            // Counting any other endpoint spins the circuit thread on empty
            // steps; see [StepSelection].
            let buffered_records =
                step_selection.buffered_records(&self.controller.status.input_status());

            if buffered_records > self.min_batch_size_records
                || timer_expired(self.buffer_timeout, now)
            {
                Action::Step
            } else {
                if buffered_records > 0 && self.buffer_timeout.is_none() {
                    // A delay too long for an `Instant` to hold never expires,
                    // so the step waits for `min_batch_size_records`.
                    self.buffer_timeout = now.checked_add(self.max_buffering_delay);
                }
                // A checkpoint that waits for the push timer needs a wakeup of
                // its own: the next checkpoint can be far away, and an idle
                // pipeline has no other reason to wake up.
                let next_push = timed_push.map(|push| push.at);
                let wakeup = [self.buffer_timeout, next_checkpoint, next_push]
                    .into_iter()
                    .flatten()
                    .min();
                Action::Park(wakeup)
            }
        };

        if result == Action::Step {
            self.buffer_timeout = None;
        }

        result
    }
}

/// Returns where a pipeline keeps the integrals of its materialized views, from
/// `dev_tweaks.view_integrals` in `config` and, for `auto`, from `checkpoint`, the layout of the
/// checkpoint that the pipeline restarts from, if any.  With `auto`, a pipeline keeps the layout
/// of its checkpoint, so that an upgrade does not move its state, and a new pipeline spreads them.
fn choose_view_integrals(
    config: &PipelineConfig,
    checkpoint: Option<ViewIntegrals>,
) -> ViewIntegrals {
    match config.global.dev_tweaks.view_integrals() {
        ViewIntegralsLayout::OneHost => ViewIntegrals::OneHost,
        ViewIntegralsLayout::AllHosts => ViewIntegrals::AllHosts,
        ViewIntegralsLayout::Auto => checkpoint.unwrap_or(ViewIntegrals::AllHosts),
    }
}

/// Controller initialization.
///
/// When we start a controller, we do one of:
///
/// - Start from an existing checkpoint.
///
/// - Start a new pipeline with a new initial checkpoint.
///
/// - Start a new pipeline without any checkpoint support.
///
/// This structure handles all these cases.
pub struct ControllerInit {
    /// What the controller passes to the circuit factory.
    circuit_params: CircuitParams,

    /// The pipeline configuration.
    ///
    /// This will differ from the one passed into [`ControllerBuilder::new`] if a
    /// checkpoint is read, in which case this field is computed by combining both configs.
    pipeline_config: PipelineConfig,

    /// Initial counter for `total_processed_records`.
    processed_records: u64,

    /// Initial value for the engine's per-transaction counter, restored from the
    /// checkpoint so transaction ids (and thus fault-tolerant output dedup) are
    /// reproduced across replay.
    transaction_number: u64,

    /// Value for `initial_start_time`.
    initial_start_time: Option<Timestamp>,

    /// The first step that the circuit will execute.
    step: Step,

    /// Metadata for seeking to input endpoint initial positions.
    ///
    /// This is `Some` iff we read a checkpoint.
    input_metadata: Option<HashMap<String, JsonValue>>,

    /// Initial values for input endpoint statistics.
    ///
    /// These will ordinarily be supplied if `input_metadata.is_some()` but old
    /// checkpoints don't have statistics.
    input_statistics: HashMap<String, CheckpointInputEndpointMetrics>,

    /// Initial values for input endpoint statistics.
    ///
    /// These will ordinarily be supplied if `input_metadata.is_some()` but old
    /// checkpoints don't have statistics.
    output_statistics: HashMap<String, CheckpointOutputEndpointMetrics>,

    /// Output endpoints whose definition or associated relation changed
    /// across the checkpoint restart. Stats are preserved (so cumulative
    /// counters survive), but `add_output_endpoint` treats these endpoints
    /// as fresh: `continue_previous_state = false` and
    /// `snapshot_already_sent = false`.
    modified_output_endpoints: HashSet<String>,

    /// When starting from a checkpoint, contains the diff between the checkpointed and the
    /// current pipeline config computed using `compute_pipeline_diff`
    pub pipeline_diff: Option<PipelineDiff>,

    /// Where a multihost pipeline keeps the integrals of its materialized views (see
    /// [choose_view_integrals]).
    view_integrals: ViewIntegrals,

    /// The incarnation UUID to report in controller statistics.
    pub incarnation_uuid: Uuid,

    /// See [ControllerBuilder::input_distribution].
    input_distribution: BTreeMap<String, InputDistribution>,

    /// The input distribution recorded in the checkpoint, if one was read.
    checkpointed_input_distribution: BTreeMap<String, InputDistribution>,

    /// The output assignment recorded in the checkpoint, if one was read and it has one.
    checkpointed_output_assignment: Option<BTreeMap<String, usize>>,

    /// See [ControllerBuilder::input_choices].
    input_choices: BTreeMap<String, JsonValue>,

    /// See [ControllerBuilder::synchronized_inputs].
    synchronized_inputs: BTreeSet<String>,

    /// See [ControllerBuilder::host_urls].
    host_urls: Vec<String>,

    /// See [ControllerBuilder::distributed_outputs].
    distributed_outputs: Option<BTreeSet<String>>,

    /// See [ControllerBuilder::peer_root_certificate].
    peer_root_certificate: Option<reqwest::Certificate>,

    /// See [ControllerInner::feed_replay_early].
    #[cfg(any(test, feature = "testing"))]
    feed_replay_early: bool,
}

impl ControllerInit {
    /// Sets the coordinator's input distribution.  For connectors that the
    /// checkpoint distributed, the checkpoint's distribution wins (see
    /// [resume_distribution]).
    fn with_input_distribution(
        self,
        input_distribution: BTreeMap<String, InputDistribution>,
        input_choices: BTreeMap<String, JsonValue>,
        synchronized_inputs: BTreeSet<String>,
    ) -> Self {
        Self {
            input_distribution: resume_distribution(
                input_distribution,
                &self.checkpointed_input_distribution,
            ),
            input_choices,
            synchronized_inputs,
            ..self
        }
    }

    /// Sets the base URL of each host of a multihost pipeline.
    fn with_host_urls(self, host_urls: Vec<String>) -> Self {
        Self { host_urls, ..self }
    }

    /// Sets the output connectors that the coordinator runs on every host.
    fn with_distributed_outputs(self, distributed_outputs: Option<BTreeSet<String>>) -> Self {
        Self {
            distributed_outputs,
            ..self
        }
    }

    /// Sets the root CA that the other hosts' HTTPS certificates chain to.
    fn with_peer_root_certificate(
        self,
        peer_root_certificate: Option<reqwest::Certificate>,
    ) -> Self {
        Self {
            peer_root_certificate,
            ..self
        }
    }

    /// Sets [ControllerInner::feed_replay_early] before the circuit thread
    /// starts to replay.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn with_feed_replay_early(self, feed_replay_early: bool) -> Self {
        Self {
            feed_replay_early,
            ..self
        }
    }

    fn without_checkpoint(
        layout: Option<Layout>,
        config: PipelineConfig,
        storage: Option<Arc<dyn PipelineStorage>>,
    ) -> Result<Self, ControllerError> {
        let view_integrals = choose_view_integrals(&config, None);
        Ok(Self {
            circuit_params: CircuitParams {
                spread_view_integrals: view_integrals == ViewIntegrals::AllHosts,
                ..Self::circuit_params(layout, &config, storage)?
            },
            view_integrals,
            pipeline_config: config,
            processed_records: 0,
            transaction_number: 0,
            initial_start_time: None,
            step: 0,
            input_metadata: None,
            input_statistics: HashMap::new(),
            output_statistics: HashMap::new(),
            modified_output_endpoints: HashSet::new(),
            pipeline_diff: None,
            incarnation_uuid: Uuid::nil(),
            input_distribution: BTreeMap::new(),
            checkpointed_input_distribution: BTreeMap::new(),
            checkpointed_output_assignment: None,
            input_choices: BTreeMap::new(),
            synchronized_inputs: BTreeSet::new(),
            host_urls: Vec::new(),
            distributed_outputs: None,
            peer_root_certificate: None,
            #[cfg(any(test, feature = "testing"))]
            feed_replay_early: false,
        })
    }

    fn with_checkpoint(
        layout: Option<Layout>,
        config: PipelineConfig,
        storage: Arc<dyn PipelineStorage>,
        checkpoint_uuid: Uuid,
    ) -> Result<Self, ControllerError> {
        let checkpoint = storage.checkpoint(checkpoint_uuid)?;
        Self::with_checkpoint_inner(layout, config, storage, checkpoint)
    }

    /// Open the latest checkpoint in `storage`, if any, and compute the final
    /// pipeline config to use based on the new `config` supplied by the user
    /// and the checkpointed config.
    fn with_latest_checkpoint(
        layout: Option<Layout>,
        config: PipelineConfig,
        storage: Option<Arc<dyn PipelineStorage>>,
    ) -> Result<Self, ControllerError> {
        let Some(storage) = storage else {
            return Self::without_checkpoint(layout, config, None);
        };

        match storage.latest_checkpoint()? {
            Some(checkpoint) => Self::with_checkpoint_inner(layout, config, storage, checkpoint),
            None => {
                info!("starting fresh pipeline without resuming from checkpoint");
                Self::without_checkpoint(layout, config, Some(storage))
            }
        }
    }

    fn with_checkpoint_inner(
        layout: Option<Layout>,
        mut config: PipelineConfig,
        storage: Arc<dyn PipelineStorage>,
        checkpoint: Checkpoint,
    ) -> Result<Self, ControllerError> {
        let checkpoint_summary = checkpoint.display_summary();

        let Checkpoint {
            circuit,
            step,
            config: checkpoint_config,
            processed_records,
            transaction_number,
            initial_start_time,
            input_metadata,
            input_statistics,
            output_statistics,
            input_distribution: checkpointed_input_distribution,
            output_assignment: checkpointed_output_assignment,
            view_integrals,
            runtime_version: checkpoint_runtime_version,
        } = checkpoint;
        info!("Resuming from checkpoint:\n{checkpoint_summary}");
        match checkpoint_runtime_version {
            Some(version) if version != runtime_version() => info!(
                "checkpoint was written by runtime version {version}, but this is runtime version {}",
                runtime_version()
            ),
            Some(_) => (),
            None => info!(
                "checkpoint does not record the runtime version that wrote it (this is runtime version {})",
                runtime_version()
            ),
        }

        let init_checkpoint = circuit.map(|circuit| circuit.uuid);

        let mut pipeline_diff = compute_pipeline_diff(
            &checkpoint_config.program_info_subset(),
            &config.program_info_subset(),
        )?;
        // The circuit stores each view's integral under a name that includes its workers, so a
        // pipeline that keeps it elsewhere than the checkpoint finds no state for it and rebuilds
        // it, which the diff must report.
        let checkpoint_view_integrals = view_integrals;
        let view_integrals = choose_view_integrals(&config, Some(checkpoint_view_integrals));
        if layout.as_ref().is_some_and(Layout::is_multihost)
            && view_integrals != checkpoint_view_integrals
        {
            info!(
                "the checkpoint keeps the state of materialized views {checkpoint_view_integrals:?}, but the pipeline keeps it {view_integrals:?}, so it rebuilds that state"
            );
            pipeline_diff = pipeline_diff.with_view_integrals_moved();
        }

        // Record which surviving output connectors changed across the
        // restart. The cumulative `transmitted_records` counter is preserved
        // for these connectors; `add_output_endpoint` consults
        // `modified_output_endpoints` to force `continue_previous_state =
        // false` (so truncate-mode integrated sinks re-truncate) and to clear
        // `snapshot_already_sent` (so `send_snapshot: true` re-fires).
        let modified_output_endpoints: HashSet<String> = output_statistics
            .keys()
            .filter(|name| {
                config
                    .outputs
                    .get(name.as_str())
                    .is_some_and(|output_config| {
                        pipeline_diff.is_affected_connector(name)
                            || pipeline_diff.is_affected_relation(&output_config.stream)
                    })
            })
            .cloned()
            .collect();

        // Drop output statistics for connectors that no longer exist in the
        // new config; resurrecting their stats would have no endpoint to
        // attach to.
        let output_statistics: HashMap<_, _> = output_statistics
            .into_iter()
            .filter(|(name, _)| config.outputs.contains_key(name.as_str()))
            .collect();

        // For any input connectors that have not been modified, and whose associated table hasn't been modified,
        // pick up paused status from the checkpoint.
        for (connector_name, connector_config) in config.inputs.iter_mut() {
            let connector_name = connector_name.to_string();
            if !pipeline_diff.is_affected_connector(connector_name.as_str())
                && pipeline_diff
                    .program_diff()
                    .as_ref()
                    .is_none_or(|diff| !diff.is_affected_relation(&connector_config.stream))
                && let Some(checkpointed_connector_config) =
                    checkpoint_config.inputs.get(connector_name.as_str())
            {
                connector_config.connector_config.paused =
                    checkpointed_connector_config.connector_config.paused;
            }
        }

        // Same for the output connectors: a connector whose definition and
        // whose view both survived the restart unchanged resumes in the state
        // the user left it in.  A modified connector starts from its
        // configuration instead, like a connector the pipeline has never seen.
        //
        // A checkpoint written before output connectors could be paused has no
        // `paused` field in its output connector configurations; it
        // deserializes as `false`, which is how those pipelines behaved.
        for (connector_name, connector_config) in config.outputs.iter_mut() {
            let connector_name = connector_name.to_string();
            if !pipeline_diff.is_affected_connector(connector_name.as_str())
                && !pipeline_diff.is_affected_relation(&connector_config.stream)
                && let Some(checkpointed_connector_config) =
                    checkpoint_config.outputs.get(connector_name.as_str())
            {
                connector_config.connector_config.paused =
                    checkpointed_connector_config.connector_config.paused;
            }
        }

        let modified = !pipeline_diff.is_empty();

        if modified {
            info!(
                "Pipeline has been modified since the last checkpoint. Summary of changes:\n{pipeline_diff}"
            )
        }

        if config.global.clock_timezone_offset != checkpoint_config.global.clock_timezone_offset {
            warn!(
                "`clock_timezone_offset` cannot be changed when resuming from a checkpoint; \
                 keeping the checkpointed value {:?} and ignoring the new value {:?}",
                checkpoint_config.global.clock_timezone_offset, config.global.clock_timezone_offset,
            );
        }

        // Merge `config` (the configuration provided by the pipeline manager)
        // with `checkpoint_config` (the configuration read from the
        // checkpoint).
        //
        // We want to take each setting from `config` if we can, or from
        // `checkpoint_config` if we're not prepared to handle changes.
        //
        // This is intentionally written without using `..default` syntax, so
        // that we get a compiler error for new fields.  That's because it's
        // hard to guess whether any new settings are ones that we can adopt
        // without change elsewhere.
        let config = PipelineConfig {
            global: RuntimeConfig {
                // Can't change number of workers or hosts yet.
                hosts: checkpoint_config.global.hosts,
                workers: checkpoint_config.global.workers,
                max_rss: config.global.max_rss,
                datafusion_memory: checkpoint_config.global.datafusion_memory,

                // The checkpoint determines the fault tolerance model, but the
                // pipeline manager can override the details of the
                // configuration (so far just the checkpoint interval).
                fault_tolerance: FtConfig {
                    model: checkpoint_config.global.fault_tolerance.model,
                    checkpoint_interval: config.global.fault_tolerance.checkpoint_interval,
                },

                // Take all the other settings from the pipeline manager.
                storage: config.global.storage,
                cpu_profiler: config.global.cpu_profiler,
                tracing: config.global.tracing,
                tracing_endpoint_jaeger: config.global.tracing_endpoint_jaeger,
                min_batch_size_records: config.global.min_batch_size_records,
                max_buffering_delay: config.global.max_buffering_delay,
                resources: config.global.resources,
                clock_resolution: config.global.clock_resolution,
                // `NOW()` values shifted by the offset are baked into
                // journaled steps and materialized state; adopting a new
                // offset on resume would make `NOW()` jump.
                clock_timezone_offset: checkpoint_config.global.clock_timezone_offset,
                pin_cpus: config.global.pin_cpus,
                provisioning_timeout: config.global.provisioning_timeout,
                max_parallel_connector_init: config.global.max_parallel_connector_init,
                init_containers: config.global.init_containers,
                checkpoint_during_suspend: config.global.checkpoint_during_suspend,
                http_workers: config.global.http_workers,
                io_workers: config.global.io_workers,
                env: config.global.env.clone(),
                dev_tweaks: config.global.dev_tweaks.clone(),
                logging: config.global.logging,
                pipeline_template_configmap: config.global.pipeline_template_configmap.clone(),
            },

            inputs: Self::inputs_for_checkpoint_replay(
                config.inputs,
                checkpoint_config.inputs,
                &pipeline_diff,
            ),
            outputs: if !modified {
                checkpoint_config.outputs
            } else {
                config.outputs
            },

            // Other settings from the pipeline manager.
            multihost: config.multihost,
            secrets_dir: config.secrets_dir,
            name: config.name,
            given_name: config.given_name,
            storage_config: config.storage_config,
            program_ir: config.program_ir.clone(),
        };

        Ok(Self {
            circuit_params: CircuitParams {
                init_checkpoint,
                spread_view_integrals: view_integrals == ViewIntegrals::AllHosts,
                ..Self::circuit_params(layout, &config, Some(storage))?
            },
            view_integrals,
            pipeline_config: config,
            step,
            input_metadata: Some(input_metadata.0),
            input_statistics,
            output_statistics,
            modified_output_endpoints,
            processed_records,
            transaction_number,
            initial_start_time: Some(initial_start_time),
            pipeline_diff: Some(pipeline_diff),
            incarnation_uuid: Uuid::nil(),
            input_distribution: BTreeMap::new(),
            checkpointed_input_distribution,
            checkpointed_output_assignment,
            input_choices: BTreeMap::new(),
            synchronized_inputs: BTreeSet::new(),
            host_urls: Vec::new(),
            distributed_outputs: None,
            peer_root_certificate: None,
            #[cfg(any(test, feature = "testing"))]
            feed_replay_early: false,
        })
    }

    fn inputs_for_checkpoint_replay(
        mut config_inputs: BTreeMap<Cow<'static, str>, InputEndpointConfig>,
        checkpoint_inputs: BTreeMap<Cow<'static, str>, InputEndpointConfig>,
        pipeline_diff: &feldera_types::pipeline_diff::PipelineDiff,
    ) -> BTreeMap<Cow<'static, str>, InputEndpointConfig> {
        // Preserve the pipeline manager's input configs before HTTP input
        // endpoints are transferred from the checkpoint below.  The final
        // replay config still needs replay-safe limits from the new config.
        let new_inputs = config_inputs.clone();

        // Transfer HTTP input endpoints that are not affected by the program
        // diff from the checkpoint to the new configuration.
        checkpoint_inputs
            .iter()
            .filter(|(_connector_name, connector_config)| {
                connector_config.connector_config.transport.is_http_input()
                    && !pipeline_diff.is_affected_relation(&connector_config.stream)
            })
            .for_each(|(connector_name, connector_config)| {
                config_inputs.insert(connector_name.clone(), connector_config.clone());
            });

        if pipeline_diff.is_empty() {
            // If the pipeline is unmodified, we may need to replay journaled
            // inputs. We therefore use connector configuration from the
            // checkpoint, including transient HTTP and adhoc connectors, so
            // that we can use them to replay journaled inputs. Input
            // flow-control settings are safe to adopt from the new config
            // without invalidating checkpointed state.
            Self::checkpoint_inputs_with_replay_safe_config(checkpoint_inputs, &new_inputs)
        } else {
            // Otherwise, keep the new pipeline-manager config, including
            // transferred HTTP and adhoc inputs needed to replay journaled
            // inputs after a program-diff bootstrap.
            config_inputs
        }
    }

    fn checkpoint_inputs_with_replay_safe_config(
        mut checkpoint_inputs: BTreeMap<Cow<'static, str>, InputEndpointConfig>,
        new_inputs: &BTreeMap<Cow<'static, str>, InputEndpointConfig>,
    ) -> BTreeMap<Cow<'static, str>, InputEndpointConfig> {
        for (connector_name, checkpoint_input) in checkpoint_inputs.iter_mut() {
            if let Some(new_input) = new_inputs.get(connector_name) {
                checkpoint_input
                    .connector_config
                    .apply_input_checkpoint_replay_config_from(&new_input.connector_config);
            }
        }

        checkpoint_inputs
            .into_iter()
            .filter(|(_, config)| {
                // The clock input connector will be automatically recreated and initialized
                // with the clock resolution from the pipeline config.
                !matches!(
                    config.connector_config.transport,
                    TransportConfig::ClockInput(_)
                )
            })
            .collect()
    }

    pub fn set_incarnation_uuid(&mut self, incarnation_uuid: Uuid) {
        self.incarnation_uuid = incarnation_uuid
    }

    fn circuit_params(
        layout: Option<Layout>,
        pipeline_config: &PipelineConfig,
        storage: Option<Arc<dyn PipelineStorage>>,
    ) -> Result<CircuitParams, ControllerError> {
        let dev_tweaks = pipeline_config.global.dev_tweaks.clone();
        if dev_tweaks != DevTweaks::default() {
            info!("using non-default `dev_tweaks`: {dev_tweaks:#?}")
        }
        dev_tweaks
            .validate()
            .map_err(|error| ControllerError::Config {
                config_error: Box::new(ConfigError::InvalidDevTweaks { error }),
            })?;

        let max_rss = pipeline_config.global.effective_memory();
        if max_rss.is_none() {
            warn!(
                "RSS memory limit ('max_rss') is not set, and no deployment memory limit \
('resources.memory_max') is configured. We recommend configuring at least one of these settings to avoid out-of-memory failures."
            );
        }

        // Carve out a slice of the pipeline's memory budget for DataFusion's
        // memory pool (see `RuntimeConfig::datafusion_memory`) and have the
        // DBSP circuit reserve it, so the circuit only uses the remainder.
        // Without this, the circuit and DataFusion would each independently
        // grow to the full budget, which would double-book RAM.
        if let Some((datafusion_memory, max_rss)) =
            pipeline_config.global.datafusion_memory_exceeding_budget()
        {
            return Err(ControllerError::Config {
                config_error: Box::new(ConfigError::DatafusionMemoryExceedsBudget {
                    datafusion_memory,
                    max_rss,
                }),
            });
        }
        let datafusion_memory = pipeline_config.global.resolved_datafusion_memory();
        if let (Some(rss), Some(df)) = (max_rss, datafusion_memory) {
            info!(
                "memory budget split: circuit RSS {}, datafusion {df} (total {rss})",
                rss.saturating_sub(df)
            );
        }

        let layout =
            layout.unwrap_or_else(|| Layout::new_solo(pipeline_config.global.workers as usize));
        Ok(CircuitParams {
            layout,
            output_assignment: BTreeMap::new(),
            distributed_output_streams: BTreeSet::new(),
            storage,
            init_checkpoint: None,
            defer_restore: false,
            max_rss_bytes: max_rss.map(ConfigSize::as_bytes),
            reserved_memory_bytes: datafusion_memory.map_or(0, ConfigSize::as_bytes),
            pin_cpus: pipeline_config.global.pin_cpus.clone(),
            dev_tweaks,
            exchange_tls: None,
            exchange_uuid: Uuid::nil(),
            exchange_listener: None,
            spread_view_integrals: true,
            // The circuit thread sets the reporter of the pipeline before it builds the
            // circuit.
            failure_reporter: FailureReporter::default(),
        })
    }

    /// Sets the host that writes each output relation of a multihost pipeline.
    ///
    /// Warns about each stream that the assignment moves away from the host that the checkpoint
    /// recorded, because the restart then rebuilds that stream's state.  With view integrals on
    /// all hosts, no host has a stream's state, so a move rebuilds nothing.
    fn with_output_assignment(mut self, output_assignment: BTreeMap<String, usize>) -> Self {
        if let Some(recorded) = &self.checkpointed_output_assignment
            && !self.circuit_params.spread_view_integrals
        {
            for (stream, old, new) in moved_output_streams(recorded, &output_assignment) {
                warn!(
                    "the coordinator moved output stream {stream:?} from host {old}, where the checkpoint has its state, to host {new}, so the pipeline rebuilds that state"
                );
            }
        }
        self.circuit_params.output_assignment = output_assignment;
        self
    }

    /// Sets the streams that distributed output connectors read.
    fn with_distributed_output_streams(
        mut self,
        distributed_output_streams: BTreeSet<String>,
    ) -> Self {
        self.circuit_params.distributed_output_streams = distributed_output_streams;
        self
    }

    /// Sets TLS for exchange with the other hosts of a multihost pipeline.
    fn with_exchange_tls(mut self, exchange_tls: Option<PipelinePeerTls>) -> Self {
        self.circuit_params.exchange_tls = exchange_tls;
        self
    }

    /// Sets the UUID that identifies this run of a multihost pipeline to its
    /// hosts.
    fn with_exchange_uuid(mut self, exchange_uuid: Uuid) -> Self {
        self.circuit_params.exchange_uuid = exchange_uuid;
        self
    }

    /// Create a new I/O controller using config in `self`.
    ///
    /// Creates a new instance of [`Controller`] using `circuit_factory`, with input
    /// and output endpoints specified by [`Self::pipeline_config`]. The controller
    /// is created with all endpoints in a paused state. Call [`Controller::start`]
    /// to unpause the endpoints and start ingesting data.
    ///
    /// # Arguments
    ///
    /// * `state` - The server state, used to update pipeline phase.
    ///
    /// * `circuit_factory` - A function that instantiates the circuit that this
    ///   controller will run.
    ///
    /// * `error_cb` - Error callback.  The controller doesn't implement its own
    ///   error handling policy, but simply forwards most errors to this
    ///   callback.
    ///
    /// # Errors
    ///
    /// The method may fail for the following reasons:
    ///
    /// * The input configuration is invalid, e.g., specifies an unknown
    ///   transport or data format.
    ///
    /// * One or more of the endpoints fails to initialize.
    pub fn init(
        self,
        state: Option<Arc<ServerState>>,
        circuit_factory: CircuitFactory,
        error_cb: Box<dyn Fn(Arc<ControllerError>, Option<String>) + Send + Sync>,
    ) -> Result<Controller, ControllerError> {
        Controller::build(self, state, circuit_factory, error_cb)
    }
}

struct BackpressureThread {
    exit: Arc<AtomicBool>,
    join_handle: Option<JoinHandle<()>>,
    controller: Arc<ControllerInner>,
    parker: Option<Parker>,
    unparker: Unparker,
}

impl BackpressureThread {
    /// Prepares to start a backpressure thread, but doesn't start it yet.
    fn new(controller: Arc<ControllerInner>, parker: Parker) -> Self {
        let exit = Arc::new(AtomicBool::new(false));
        let unparker = parker.unparker().clone();
        Self {
            exit,
            controller,
            parker: Some(parker),
            unparker,
            join_handle: None,
        }
    }

    /// Starts the backpressure thread.
    ///
    /// This only has an effect once.
    fn start(&mut self) {
        if let Some(parker) = self.parker.take() {
            let exit = self.exit.clone();
            let controller = self.controller.clone();
            self.join_handle = Some(
                thread::Builder::new()
                    .name("backpressure-thread".to_string())
                    .spawn(move || Self::backpressure_thread(controller, parker, exit))
                    .expect("failed to spawn backpressure-thread"),
            );
        }
    }

    fn backpressure_thread(
        controller: Arc<ControllerInner>,
        parker: Parker,
        exit: Arc<AtomicBool>,
    ) {
        let mut running_endpoints = HashSet::new();

        while !exit.load(Ordering::Acquire) {
            let globally_running = match controller.state() {
                PipelineState::Paused => false,
                PipelineState::Running => true,
                PipelineState::Terminated => return,
            };

            let bootstrap_in_progress = controller.status.bootstrap_in_progress();
            // Inputs keep flowing during a concurrent backfill (old views stay
            // live); they pause only during the brief synchronize/cutover
            // window.
            let concurrent_synchronize = controller.status.concurrent_bootstrap_phase()
                == ConcurrentBootstrapPhase::Synchronizing;

            for (epid, ep) in controller.status.input_status().iter() {
                // `add_input_endpoint` registers an endpoint before `open`
                // hands back its reader, so an endpoint can show up here with
                // no reader yet.  Skip it: recording the id in
                // `running_endpoints` now would swallow the endpoint's one and
                // only `extend()` and leave it paused forever.
                let Some(reader) = ep.reader.as_ref() else {
                    continue;
                };
                if ep.is_removal_requested() {
                    continue;
                }
                let should_run = globally_running
                    && !bootstrap_in_progress
                    && !concurrent_synchronize
                    && !ep.is_paused_by_user()
                    && !ep.is_full();
                match should_run {
                    true => {
                        if running_endpoints.insert(*epid) {
                            reader.extend()
                        }
                    }
                    false => {
                        if running_endpoints.remove(epid) {
                            reader.pause()
                        }
                    }
                }
            }

            parker.park();
        }
    }
}

impl Drop for BackpressureThread {
    fn drop(&mut self) {
        self.exit.store(true, Ordering::Release);
        self.unparker.unpark();
        if let Some(join_handle) = self.join_handle.take() {
            let _ = join_handle.join();
        }
    }
}

/// Time with no step before [IdleStepTimer] requests a step.
const IDLE_STEP_INTERVAL: Duration = Duration::from_secs(5);

/// Timer for a step of an idle circuit.
struct IdleStepTimer {
    /// `total_initiated_steps` at the last check.
    steps: Step,

    /// When `steps` changed or the timer expired.
    since: Instant,
}

impl IdleStepTimer {
    fn new(now: Instant) -> Self {
        Self {
            steps: 0,
            since: now,
        }
    }

    /// True if `steps` did not change for [IDLE_STEP_INTERVAL]. Then restarts,
    /// so at most once in each interval.
    fn due(&mut self, now: Instant, steps: Step) -> bool {
        if steps != self.steps {
            self.steps = steps;
            self.since = now;
            false
        } else if now.duration_since(self.since) >= IDLE_STEP_INTERVAL {
            self.since = now;
            true
        } else {
            false
        }
    }
}

/// Statistics thread.
///
/// This wakes up once a second to update time series and storage statistics,
/// and to run checks that no event triggers: paused transactions, preprocessor
/// stalls, and idle steps.
struct StatisticsThread {
    exit: Arc<AtomicBool>,
    join_handle: Option<JoinHandle<()>>,
}

impl StatisticsThread {
    /// Starts a statistics thread.
    fn new(controller: &Arc<ControllerInner>, storage: Option<Arc<dyn PipelineStorage>>) -> Self {
        let exit = Arc::new(AtomicBool::new(false));
        let controller_status = controller.status.clone();
        let controller = Arc::downgrade(controller);
        let join_handle = thread::Builder::new()
            .name("dbsp-storage".into())
            .spawn({
                let exit = exit.clone();
                move || Self::statistics_thread(controller, controller_status, storage, exit)
            })
            .unwrap();
        Self {
            exit,
            join_handle: Some(join_handle),
        }
    }

    /// Thread function.
    fn statistics_thread(
        controller: Weak<ControllerInner>,
        controller_status: Arc<ControllerStatus>,
        storage: Option<Arc<dyn PipelineStorage>>,
        exit: Arc<AtomicBool>,
    ) {
        let mut last = Instant::now();
        let mut storage_byte_msecs = 0;
        let mut memory_use_reporter = MemoryUseReporter::new("RSS", 512 * 1024 * 1024);
        let mut paused_transaction_warning = None;
        let mut preprocessor_stalls = PreprocessorStalls::default();
        let mut idle_step_timer = IdleStepTimer::new(Instant::now());
        while !exit.load(Ordering::Acquire) {
            if let Some(controller) = controller.upgrade() {
                Self::warn_about_paused_transaction(&controller, &mut paused_transaction_warning);
                preprocessor_stalls.check(&controller);

                // The ad-hoc snapshot keeps the last step's batches in memory,
                // even after a merge or a spill replaces them. Under memory
                // pressure, step an idle circuit to update the snapshot. Idle
                // means that no step runs and no transaction is open.
                let metrics = &controller.status.global_metrics;
                let initiated_steps = metrics.total_initiated_steps();
                if let Some((pressure, _)) = controller.runtime.memory_pressure()
                    && pressure >= MemoryPressure::High
                    && metrics.total_committed_steps() == initiated_steps
                    && idle_step_timer.due(Instant::now(), initiated_steps)
                {
                    controller.request_step();
                }
            }

            let storage_bytes = if let Some(usage_bytes) =
                storage.as_ref().and_then(|storage| storage.usage_bytes())
            {
                // Measure.
                let elapsed_msecs = last.elapsed().as_millis();
                let usage_bytes = usage_bytes.max(0) as u128;
                last = Instant::now();

                // Update internal statistic.
                storage_byte_msecs += usage_bytes * elapsed_msecs;

                // Update published statistics.
                controller_status
                    .global_metrics
                    .storage_bytes
                    .store(usage_bytes as u64, Ordering::Relaxed);
                controller_status.global_metrics.storage_mb_secs.store(
                    (storage_byte_msecs / (1024 * 1024 * 1000))
                        .try_into()
                        .unwrap(),
                    Ordering::Relaxed,
                );
                usage_bytes as u64
            } else {
                0
            };

            // Update time series.
            let memory_bytes = process_rss_bytes().unwrap_or_default();
            let sample = SampleStatistics {
                time: Timestamp::now(),
                total_processed_records: controller_status
                    .global_metrics
                    .num_total_processed_records(),
                memory_bytes,
                storage_bytes,
            };
            let mut time_series = controller_status.time_series.lock().unwrap();
            if time_series.len() >= 60 {
                time_series.pop_front();
            }
            time_series.push_back(sample);
            drop(time_series);

            // Log RSS growth.
            memory_use_reporter.update(memory_bytes);

            // Notify subscribers about the new time series data
            let _ = controller_status.time_series_notifier.send(sample);

            std::thread::park_timeout(Duration::from_secs(1));
        }
    }
}

impl StatisticsThread {
    /// Warns, at growing intervals, while the open transaction waits for input
    /// connectors that are paused (see
    /// [ControllerInner::paused_transaction_connectors]).  `warning` tracks
    /// the connectors and how long the transaction has waited for them.
    fn warn_about_paused_transaction(
        controller: &ControllerInner,
        warning: &mut Option<(BTreeSet<String>, LongOperationWarning)>,
    ) {
        let connectors = controller.paused_transaction_connectors();
        if connectors.is_empty() {
            *warning = None;
            return;
        }
        if warning
            .as_ref()
            .is_none_or(|(previous, _long_wait)| *previous != connectors)
        {
            *warning = Some((
                connectors,
                LongOperationWarning::new(Duration::from_secs(60)),
            ));
        }
        let (connectors, long_wait) = warning.as_mut().unwrap();
        long_wait.check(|elapsed| {
            warn!(
                "The open transaction has waited {} seconds for input connectors that are paused, and it cannot commit until they are started: {}",
                elapsed.as_secs(),
                connectors.iter().join(", ")
            );
        });
    }
}

impl Drop for StatisticsThread {
    fn drop(&mut self) {
        self.exit.store(true, Ordering::Release);
        if let Some(join_handle) = self.join_handle.take() {
            join_handle.thread().unpark();
            let _ = join_handle.join();
        }
    }
}

/// Where an input endpoint can resume, as its reports said so far.
#[derive(Clone, Debug, Default)]
struct InputPosition {
    /// The last position that the endpoint recorded, if any.
    last: Option<JsonValue>,

    /// Whether the endpoint reported input after `last` with no position: it
    /// is at a barrier, or it records no position at all.  A restart reads
    /// that input again.
    behind: bool,
}

impl InputPosition {
    /// An endpoint that is at `position`.
    fn at(position: JsonValue) -> Self {
        Self {
            last: Some(position),
            behind: false,
        }
    }

    /// Takes the endpoint's report of one step, which names where the
    /// endpoint can resume after the step, if anywhere.
    fn report(&mut self, resume: Option<&Resume>) {
        match resume.and_then(Resume::seek) {
            Some(position) => *self = Self::at(position.clone()),
            None => self.behind = true,
        }
    }
}

/// Decides what an output endpoint gets for one step of the circuit.
///
/// The first rule that holds decides: a paused endpoint, an endpoint during
/// a bootstrap that sends no output, and an endpoint created during the
/// step's transaction get no records; an endpoint that awaits a snapshot of
/// its stream gets the snapshot; any other endpoint gets the step's changes.
/// An endpoint that gets no records still moves its progress.
///
/// # Arguments
///
/// * `paused` - The endpoint is paused.
/// * `silent_bootstrap` - A bootstrap that sends no output is in progress.
/// * `created_in_transaction` - The endpoint was created during the
///   transaction that the step is part of.
/// * `snapshot_pending` - The endpoint asked for a snapshot of its stream and
///   has not received it.
///
/// # Returns
///
/// `None` if the endpoint gets no records,
/// `Some(OutputBatchType::Snapshot)` if it gets the contents of its stream
/// as of the last committed transaction in place of the step's changes, and
/// `Some(OutputBatchType::Delta)` if it gets the step's changes.
fn step_output_type(
    paused: bool,
    silent_bootstrap: bool,
    created_in_transaction: bool,
    snapshot_pending: bool,
) -> Option<OutputBatchType> {
    // A paused endpoint drops this step's output on the floor.
    // The empty entry marks it processed all the same: the endpoint
    // owes the pipeline nothing once it has discarded the batch.
    //
    // An endpoint that still owes its initial snapshot keeps owing
    // it: dropping the snapshot would leave the endpoint with no
    // way to ever learn the state it is supposed to start from, so
    // the snapshot waits here until the endpoint is started.
    //
    // The transaction that creates an endpoint might lack some workers'
    // rows for it; see `OutputEndpointDescr::created_during_transaction_number`.
    if paused || silent_bootstrap || created_in_transaction {
        return None;
    }

    // The connector was configured with `send_snapshot: true` and has
    // not yet delivered its initial snapshot. Deliver the snapshot and
    // skip the normal delta path.
    if snapshot_pending {
        Some(OutputBatchType::Snapshot)
    } else {
        Some(OutputBatchType::Delta)
    }
}

struct BatchQueueEntry {
    /// The step in which the output was produced.
    step: Step,

    /// The transaction whose output this batch carries. Fault-tolerant output
    /// connectors key their exactly-once dedup on this (it is reproduced
    /// deterministically across replay, unlike the physical step).
    transaction: u64,

    /// Whether this batch contains a delta or a full snapshot.
    batch_type: OutputBatchType,

    /// The output batch.
    ///
    /// This is `None` if the step produced no output.  We still create an entry
    /// to allow for progress tracking.
    data: Option<Arc<dyn SerBatchReader>>,

    /// The records processed by the pipeline *before* this step.
    ///
    /// This is `None` if we're in the middle of a transaction and the records
    /// are not fully processed yet.
    processed_records: Option<ProcessedRecords>,

    /// True if the batch is the output of a transaction replayed from the
    /// journal.  The output thread sends such a batch without the output
    /// buffer.
    replayed: bool,
}

/// A lock-free queue used to send output batches from the circuit thread
/// to output endpoint threads.
///
/// Each entry is labeled with information about the records processed by DBSP
/// before emitting this batch of outputs or `None` if the circuit is executing
/// a transaction.  The label increases monotonically over time.
type BatchQueue = SegQueue<BatchQueueEntry>;

/// State tracked by the controller for each output endpoint.
struct OutputEndpointDescr {
    /// Endpoint name.
    endpoint_name: String,

    /// Name of the output handles the endpoint reads from: the name of the
    /// stream, or of the index for an endpoint on an index with handles of
    /// its own.  See [`OutputEndpoints`].
    stream_name: String,

    /// True if the endpoint is this host's part of a distributed output
    /// connector, which reads [OutputCollectionHandles::distributed].
    distributed: bool,

    /// Transaction number when the endpoint was created.
    /// 0 - the endpoint was created before the first transaction performed by the controller.
    ///
    /// The endpoint skips this transaction's output.  Each worker samples its
    /// stream's enable count once per transaction, so this transaction
    /// might have missed the enable that created the endpoint, and its output
    /// could lack some workers' rows.  [OutputEndpoints::insert] reads it
    /// after that enable, so that every later transaction sees the enable.
    created_during_transaction_number: u64,

    /// FIFO queue of batches read from the stream.
    queue: Arc<BatchQueue>,

    /// The engine supplies the source of the endpoint's output, so the
    /// circuit thread queues nothing for the endpoint.
    engine_source: bool,

    /// Command handler for the endpoint.
    command_handler: Option<Arc<dyn CommandHandler>>,

    /// Cross-thread control flags for this endpoint.
    control: Arc<OutputEndpointControl>,

    /// Used to notify the endpoint thread that the endpoint is being
    /// disconnected.
    disconnect_flag: Arc<AtomicBool>,

    /// Unparker for the endpoint thread.
    unparker: Unparker,
}

impl OutputEndpointDescr {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        endpoint_name: &str,
        stream_name: &str,
        distributed: bool,
        send_snapshot: bool,
        snapshot_already_sent: bool,
        engine_source: bool,
        command_handler: Option<Arc<dyn CommandHandler>>,
        unparker: Unparker,
    ) -> Self {
        Self {
            endpoint_name: endpoint_name.to_string(),
            stream_name: canonical_identifier(stream_name),
            distributed,
            queue: Arc::new(SegQueue::new()),
            engine_source,
            command_handler,
            control: Arc::new(OutputEndpointControl::new(
                send_snapshot,
                snapshot_already_sent,
            )),
            disconnect_flag: Arc::new(AtomicBool::new(false)),
            // A placeholder: [OutputEndpoints::insert] sets the real value before it
            // publishes the endpoint, so `push_output` never sees this one.
            created_during_transaction_number: 0,
            unparker,
        }
    }
}

/// Deferred constructor for an input endpoint's reader.
type OpenInputReaderFn<'a> = Box<dyn FnOnce() -> Result<Box<dyn InputReader>, AnyError> + 'a>;

/// The key of a group in [OutputEndpoints].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct GroupKey {
    /// The name of the output handles, in canonical form.
    stream: String,

    /// Whether the handles are the ones for distributed output connectors.
    distributed: bool,
}

impl GroupKey {
    /// The key of the group that `endpoint` reads from.
    fn of(endpoint: &OutputEndpointDescr) -> Self {
        Self {
            stream: endpoint.stream_name.clone(),
            distributed: endpoint.distributed,
        }
    }
}

type StreamEndpointMap = BTreeMap<GroupKey, (OutputCollectionHandles, BTreeSet<EndpointId>)>;

/// The controller's output endpoints.
///
/// `push_output` reads the delta handle of each group in `by_stream` once per
/// step and hands the batch to every endpoint in the group.  Reading a handle
/// removes the batch from it, so no two groups may share a handle: the group
/// read second would find it empty, and its endpoints would never receive
/// output.  The first index of a materialized view shares the view's handles,
/// so endpoints on that index join the view's group.  Distributed output
/// connectors read [OutputCollectionHandles::distributed], so they have groups
/// of their own.
///
/// Every output handle in the catalog has a group from the start, so
/// `push_output` reads every handle after every step, whether or not the
/// handle has endpoints.  A handle keeps its output until someone reads it,
/// and the handle of a materialized view receives output even without
/// endpoints, so a handle that nobody read could pass stale output to the
/// first endpoint attached to it.
struct OutputEndpoints {
    by_id: BTreeMap<EndpointId, OutputEndpointDescr>,

    /// The endpoints of each output handle in the catalog, keyed by the
    /// handle's name in canonical form and whether it is the handle for
    /// distributed output connectors.
    by_stream: StreamEndpointMap,
}

impl OutputEndpoints {
    /// Creates a group with no endpoints for each output handle in `catalog`.
    ///
    /// # Arguments
    ///
    /// * `catalog` - The circuit's catalog.
    ///
    /// # Returns
    ///
    /// Output endpoints with no endpoint attached.
    fn new(catalog: &dyn CircuitCatalog) -> Self {
        let by_stream = catalog
            .output_iter()
            .flat_map(|(name, handles)| {
                let key = |distributed| GroupKey {
                    stream: name.name(),
                    distributed,
                };
                let distributed = handles
                    .distributed
                    .as_deref()
                    .map(|distributed| (key(true), distributed.clone()));
                std::iter::once((key(false), handles.clone())).chain(distributed)
            })
            .map(|(key, handles)| (key, (handles, BTreeSet::new())))
            .collect();

        Self {
            by_id: BTreeMap::new(),
            by_stream,
        }
    }

    fn iter_by_stream(
        &self,
    ) -> impl Iterator<
        Item = (
            &'_ GroupKey,
            &'_ (OutputCollectionHandles, BTreeSet<EndpointId>),
        ),
    > {
        self.by_stream.iter()
    }

    fn lookup_by_id(&self, endpoint_id: &EndpointId) -> Option<&OutputEndpointDescr> {
        self.by_id.get(endpoint_id)
    }

    fn lookup_by_name(&self, endpoint_name: &str) -> Option<&OutputEndpointDescr> {
        self.by_id
            .values()
            .find(|ep| ep.endpoint_name == endpoint_name)
    }

    /// Adds an endpoint to the group of the output handles it reads from.
    ///
    /// # Arguments
    ///
    /// * `endpoint_id` - Id of the endpoint.
    /// * `endpoint_descr` - The endpoint.  Its `stream_name` names the group.
    /// * `transaction_number` - Reads the current transaction number, which
    ///   becomes the endpoint's
    ///   [OutputEndpointDescr::created_during_transaction_number].  This is
    ///   called after the endpoint enables its handles, and it must read the
    ///   number in a way that is ordered after that enable; see
    ///   [ControllerInner::transaction_number_after_enable].
    ///
    /// # Returns
    ///
    /// An error if no group has that name.  The endpoint's handles then came
    /// from the catalog under another name, and reading them in a new group
    /// would starve the group that already reads them.
    fn insert(
        &mut self,
        endpoint_id: EndpointId,
        mut endpoint_descr: OutputEndpointDescr,
        transaction_number: impl FnOnce() -> u64,
    ) -> Result<(), ControllerError> {
        let Some((handles, endpoints)) = self.by_stream.get_mut(&GroupKey::of(&endpoint_descr))
        else {
            return Err(ControllerError::unknown_output_stream(
                &endpoint_descr.endpoint_name,
                &endpoint_descr.stream_name,
            ));
        };
        handles.enable_count.enable();
        endpoint_descr.created_during_transaction_number = transaction_number();
        endpoints.insert(endpoint_id);
        self.by_id.insert(endpoint_id, endpoint_descr);
        Ok(())
    }

    fn remove(&mut self, endpoint_id: &EndpointId) -> Option<OutputEndpointDescr> {
        self.by_id.remove(endpoint_id).inspect(|descr| {
            self.by_stream
                .get_mut(&GroupKey::of(descr))
                .map(|(handles, endpoints)| {
                    handles.enable_count.disable();
                    endpoints.remove(endpoint_id)
                });
        })
    }

    fn unpark_all(&self) {
        for endpoint in self.by_id.values() {
            endpoint.unparker.unpark();
        }
    }
}

/// Returns the output buffer configuration to use for an output endpoint.
///
/// An exactly-once sink drops a batch whose transaction it already wrote, so
/// each batch must hold the same transactions on every run. The output buffer
/// flushes on a timer and a size limit, so a replay can join transactions in a
/// different way, and the sink then writes rows two times and loses deletes
/// (see issue #8145). Thus, for `exactly_once_sink`, this turns the buffer off.
fn exactly_once_output_buffer_config(
    endpoint_name: &str,
    config: &OutputBufferConfig,
    exactly_once_sink: bool,
) -> OutputBufferConfig {
    if exactly_once_sink && config.enable_output_buffer {
        warn!(
            "{endpoint_name}: 'enable_output_buffer' is ignored because the connector gives exactly-once output, which the output buffer does not support"
        );
        OutputBufferConfig {
            enable_output_buffer: false,
            ..config.clone()
        }
    } else {
        config.clone()
    }
}

/// Buffer used by the output endpoint thread to accumulate outputs.
struct OutputBuffer {
    #[allow(unused)]
    endpoint_name: String,

    buffer: Option<Box<dyn SerTrace>>,

    /// Step number of the last update in the buffer.
    ///
    /// The endpoint will wait for this step to commit before sending the buffer
    /// out.
    buffered_step: Step,

    /// Transaction of the last update in the buffer, used to key fault-tolerant
    /// output dedup when the buffer is flushed.
    buffered_transaction: u64,

    /// Time when the first batch was pushed to the buffer.
    buffer_since: Instant,

    /// Records that will be fully processed after the buffer is flushed.
    ///
    /// This is a part of the progress tracking mechanism, which tracks the
    /// number of inputs to the pipeline that have been processed to completion.
    /// It is used for watermarks, completion tokens, and to determine when the
    /// circuit has run to completion.
    buffered_processed_records: ProcessedRecords,
}

impl OutputBuffer {
    /// Create an empty buffer.
    fn new(endpoint_name: &str) -> Self {
        Self {
            endpoint_name: endpoint_name.to_string(),
            buffer: None,
            buffered_step: 0,
            buffered_transaction: 0,
            buffer_since: Instant::now(),
            buffered_processed_records: ProcessedRecords::default(),
        }
    }

    fn len(&self) -> usize {
        self.buffer.as_ref().map_or(0, |b| b.len())
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Records counts that the endpoint has without the buffer, so that the
    /// buffer cannot report older counts.
    fn record_unbuffered(&mut self, processed_records: Option<ProcessedRecords>) {
        if let Some(records) = processed_records {
            self.buffered_processed_records = records;
        }
    }

    /// Insert `batch` into the buffer.
    ///
    /// `processed_records` is the number of records fully processed by the circuit
    /// before this batch was produced or `None` if the circuit is executing a transaction.
    fn insert(
        &mut self,
        batch: Option<Arc<dyn SerBatchReader>>,
        step: Step,
        transaction: u64,
        processed_records: Option<ProcessedRecords>,
    ) {
        if let Some(batch) = batch {
            if let Some(buffer) = &mut self.buffer {
                buffer.backpressure_wait();

                // Insert all batches at once without blocking. This will help trigger fewer
                // larger merges when producing a large output batch. In addition, we postpone
                // waiting for backpressure until the next iteration. This increases the likelihood
                // that a large batch will be sent to the connector without stalling for backpressure.
                for batch in batch.batches() {
                    buffer.insert_without_blocking(batch);
                }
            } else {
                for batch in batch.batches() {
                    if let Some(buffer) = self.buffer.as_mut() {
                        buffer.insert_without_blocking(batch);
                    } else {
                        self.buffer = Some(batch.into_trace());
                    };
                }
                self.buffer_since = Instant::now();
            }
        }
        self.buffered_step = step;
        self.buffered_transaction = transaction;
        if let Some(records) = processed_records {
            self.buffered_processed_records = records;
        }
    }

    /// Returns `true` when it is time to flush the buffer either because it's full or
    /// because the max buffering timeout has expired.
    fn flush_needed(&self, config: &OutputBufferConfig) -> bool {
        if let Some(buffer) = &self.buffer {
            let buffer = buffer.as_ref();
            if buffer.len() >= config.max_output_buffer_size_records {
                return true;
            }

            if self.buffer_since.elapsed() > Duration::from(config.max_output_buffer_time()) {
                return true;
            }
        }

        false
    }

    /// Time when the oldest data was inserted in the buffer.
    fn buffer_since(&self) -> Option<Instant> {
        if self.buffer.is_some() {
            Some(self.buffer_since)
        } else {
            None
        }
    }

    /// Return the contents of the buffer leaving it empty.
    fn take_buffer(&mut self) -> Option<Box<dyn SerTrace>> {
        self.buffer.take()
    }
}

/// The batch that a [`QueuedOutput`] handed out, as far as the endpoint's
/// statistics need it once the endpoint has sent the batch.
enum InFlight {
    /// The contents of the output buffer, with the progress that the buffer
    /// had reached.  `flushed` is `false` for a buffer that held no record,
    /// whose progress moves with nothing to send.
    Buffer {
        flushed: bool,
        processed_records: ProcessedRecords,
    },

    /// One entry of the queue, with its number of records and its progress.
    Entry {
        num_records: usize,
        processed_records: Option<ProcessedRecords>,
    },
}

/// The output source of an endpoint whose output the circuit thread queues
/// step by step: the queue, and the output buffer that folds the queued
/// changes when the endpoint's configuration asks for it.
struct QueuedOutput {
    /// The endpoint that the output is for.
    endpoint_id: EndpointId,

    /// The endpoint's settings for the output buffer.
    buffer_config: OutputBufferConfig,

    /// The batches that the circuit thread queued for the endpoint.
    queue: Arc<BatchQueue>,

    /// The changes that wait for the buffer's size or age condition.
    buffer: OutputBuffer,

    /// The batch that the endpoint is sending, from [`OutputSource::next`]
    /// to [`OutputSource::delivered`] or [`OutputSource::interrupted`].
    in_flight: Option<InFlight>,

    /// The endpoint's statistics, which follow its output through the queue
    /// and the buffer.
    status: Arc<ControllerStatus>,

    /// Wakes the circuit thread, which waits while the endpoints hold more
    /// output than their limits allow.
    circuit_thread_unparker: Unparker,
}

impl QueuedOutput {
    /// Creates the source of endpoint `endpoint_id`, named `endpoint_name`,
    /// over `queue`, with an empty output buffer that follows `buffer_config`.
    fn new(
        endpoint_id: EndpointId,
        endpoint_name: &str,
        buffer_config: OutputBufferConfig,
        queue: Arc<BatchQueue>,
        status: Arc<ControllerStatus>,
        circuit_thread_unparker: Unparker,
    ) -> Self {
        let mut buffer = OutputBuffer::new(endpoint_name);
        // The buffer must not report older counts than the endpoint status.
        buffer.record_unbuffered(status.output_processed_records(&endpoint_id));
        Self {
            endpoint_id,
            buffer_config,
            queue,
            buffer,
            in_flight: None,
            status,
            circuit_thread_unparker,
        }
    }
}

impl OutputSource for QueuedOutput {
    fn next(&mut self) -> NextOutput {
        // A paused endpoint receives no more output, so nothing will ever
        // satisfy the buffer's size condition, and its time condition may
        // not be configured at all. Flush what the buffer holds instead of
        // stranding it there: those updates were produced before the pause
        // and are still owed to the sink, and the pipeline's progress waits
        // on them.
        let paused = self
            .status
            .is_output_endpoint_paused(&self.endpoint_id)
            .unwrap_or(false);

        if self.buffer.flush_needed(&self.buffer_config) || (paused && !self.buffer.is_empty()) {
            // One of the triggering conditions for flushing the output buffer is satisfied:
            // go ahead and flush the buffer; we will check for more messages at the next call.
            // There is no point in continue to merge batches in the output buffer at this point,
            // so we convert the spine to a snapshot to avoid wasting CPU, I/O, and memory on
            // background merging.
            let processed_records = self.buffer.buffered_processed_records;
            self.in_flight = Some(InFlight::Buffer {
                flushed: true,
                processed_records,
            });
            return NextOutput::Batch(OutputBatch {
                data: Some(self.buffer.take_buffer().unwrap().snapshot()),
                batch_type: OutputBatchType::Delta,
                transaction: self.buffer.buffered_transaction,
                processed_records: Some(processed_records),
            });
        }

        let Some(BatchQueueEntry {
            step,
            transaction,
            batch_type,
            data,
            processed_records,
            replayed,
        }) = self.queue.pop()
        else {
            trace!(
                "Queue is empty -- wait for the circuit thread to wake us up when more data is available"
            );
            let Some(buffer_since) = self.buffer.buffer_since() else {
                return NextOutput::Wait(None);
            };
            // Buffering is enabled: wake us up when the buffer timeout has expired.
            let timeout = self.buffer_config.max_output_buffer_time().as_millis() as i128
                - buffer_since.elapsed().as_millis() as i128;
            if timeout <= 0 {
                return NextOutput::Again;
            }
            let timeout = u64::try_from(timeout).unwrap_or(u64::MAX);
            return NextOutput::Wait(Some(Duration::from_millis(timeout)));
        };

        // The next queued batch. If output buffering is enabled, it goes into the
        // buffer; the next call checks if the buffer needs to be flushed.  If buffering
        // is disabled, the batch goes straight to the endpoint.
        let num_records = data.as_ref().map_or(0, |b| b.len());

        // Replayed output does not use the buffer (issue #8318).  The sink
        // can already have a part of it, so it must get each replayed
        // transaction again as it is: the buffer would cancel a delete with
        // an insert that the sink already has.  Replayed batches come before
        // all other deltas that have data, so the buffer is empty while they
        // pass.  If it was not, a replayed batch would pass the buffered
        // output and change the order at the sink.
        debug_assert!(!replayed || self.buffer.is_empty());
        if self.buffer_config.enable_output_buffer
            && batch_type == OutputBatchType::Delta
            && !replayed
        {
            self.buffer
                .insert(data, step, transaction, processed_records);
            self.status
                .buffer_batch(self.endpoint_id, num_records, &self.circuit_thread_unparker);

            // If the buffer is empty, report it as flushed to update processed record count
            // on the endpoint without actually flushing it.
            if !self.buffer.is_empty() {
                return NextOutput::Again;
            }
            let processed_records = self.buffer.buffered_processed_records;
            self.in_flight = Some(InFlight::Buffer {
                flushed: false,
                processed_records,
            });
            return NextOutput::Batch(OutputBatch {
                data: None,
                batch_type,
                transaction,
                processed_records: Some(processed_records),
            });
        }

        // Skip empty batches: each transaction must open exactly one
        // output batch, because fault-tolerant output dedup keys on
        // the transaction and requires strictly increasing ids. Empty
        // in-progress steps of a transaction produce no output.
        self.in_flight = Some(InFlight::Entry {
            num_records,
            processed_records,
        });
        NextOutput::Batch(OutputBatch {
            data: data.filter(|_| num_records > 0),
            batch_type,
            transaction,
            processed_records,
        })
    }

    fn delivered(&mut self) {
        match self.in_flight.take() {
            Some(InFlight::Buffer {
                flushed,
                processed_records,
            }) => {
                self.status
                    .output_buffered_batches(self.endpoint_id, processed_records);
                if flushed {
                    self.circuit_thread_unparker.unpark()
                }
            }
            // `num_records` output records have been transmitted --
            // update output stats, wake up the circuit thread if the
            // number of queued records drops below high watermark.
            Some(InFlight::Entry {
                num_records,
                processed_records,
            }) => {
                self.status.output_batch(
                    self.endpoint_id,
                    processed_records,
                    num_records,
                    &self.circuit_thread_unparker,
                );
                self.buffer.record_unbuffered(processed_records);
            }
            None => {}
        }
    }

    /// Does not count the batch.  The destination may not have it, so the
    /// endpoint's progress stays before it, and a checkpoint that waits for
    /// the batch is not published (issue #8218).
    fn interrupted(&mut self) {
        self.in_flight = None;
    }
}

/// The output source of an endpoint that the controller is adding.  If the
/// controller refuses or fails to add the endpoint, dropping the holder tells
/// the source, so that the engine lets go of what it keeps for the endpoint.
struct SourceToStart(Option<Box<dyn OutputSource>>);

impl SourceToStart {
    /// Takes the source out of the holder, for the endpoint's thread or for a
    /// wrapper.
    fn take(&mut self) -> Option<Box<dyn OutputSource>> {
        self.0.take()
    }
}

impl Drop for SourceToStart {
    fn drop(&mut self) {
        if let Some(source) = &mut self.0 {
            source.disconnected();
        }
    }
}

/// The output source that the engine supplies for an endpoint, with the
/// endpoint's state in the controller, which follows what the endpoint sends.
struct EngineOutput {
    /// The endpoint that the output is for.
    endpoint_id: EndpointId,

    /// The engine's source.
    source: Box<dyn OutputSource>,

    /// The progress of the batch that the endpoint is sending, from
    /// [`OutputSource::next`] to [`OutputSource::delivered`].
    in_flight: Option<ProcessedRecords>,

    /// The endpoint's statistics.
    status: Arc<ControllerStatus>,
}

impl EngineOutput {
    /// Wraps `source`, which the engine supplied for endpoint `endpoint_id`.
    fn new(
        endpoint_id: EndpointId,
        source: Box<dyn OutputSource>,
        status: Arc<ControllerStatus>,
    ) -> Self {
        Self {
            endpoint_id,
            source,
            in_flight: None,
            status,
        }
    }
}

impl OutputSource for EngineOutput {
    fn next(&mut self) -> NextOutput {
        let next = self.source.next();
        if let NextOutput::Batch(batch) = &next {
            self.in_flight = batch.processed_records;
        }
        next
    }

    fn delivered(&mut self) {
        // The engine's source first, so that the endpoint's progress never
        // runs ahead of what the source has recorded.
        self.source.delivered();
        if let Some(processed_records) = self.in_flight.take() {
            self.status
                .output_progress(self.endpoint_id, processed_records);
        }
    }

    fn interrupted(&mut self) {
        self.source.interrupted();
    }

    fn disconnected(&mut self) {
        self.source.disconnected();
    }
}

pub type ConsistentSnapshot = Arc<BTreeMap<SqlIdentifier, SnapshotReaders>>;

/// Current state of transaction processing.
#[derive(Default, Debug, Clone, PartialEq, Eq, Copy)]
pub enum TransactionState {
    /// No transaction in progress.
    #[default]
    None,

    /// A transaction is running. New inputs ingested in this state become part of the transaction.
    /// No outputs are produced until the state changes to committing.
    Started {
        /// Transaction ID of the ongoing transaction.
        tid: TransactionId,
        /// When the transaction started.
        start: Instant,
        /// Number of records processed when this transaction started.
        processed_records: u64,
    },

    /// A transaction is committing. In this state the pipeline doesn't accept new inputs from
    /// connectors and computes all outputs for the inputs received in the Started state.
    Committing {
        /// Transaction ID of the committing transaction.
        tid: TransactionId,
        /// When the commit started.
        start: Instant,
        /// Number of records processed when this transaction started.
        processed_records: u64,
    },
}

impl TransactionState {
    fn is_committing(&self) -> bool {
        matches!(self, TransactionState::Committing { .. })
    }

    #[cfg(any(test, feature = "testing"))]
    fn is_started(&self) -> bool {
        matches!(self, TransactionState::Started { .. })
    }

    pub fn tid(&self) -> Option<TransactionId> {
        match self {
            TransactionState::None => None,
            TransactionState::Started { tid, .. } | TransactionState::Committing { tid, .. } => {
                Some(*tid)
            }
        }
    }

    /// Returns when this phase of the transaction started.
    pub fn start_time(&self) -> Option<Instant> {
        match self {
            TransactionState::None => None,
            TransactionState::Started { start, .. }
            | TransactionState::Committing { start, .. } => Some(*start),
        }
    }

    /// Returns the number of processed records when the transaction started.
    pub fn processed_records(&self) -> Option<u64> {
        match self {
            TransactionState::None => None,
            TransactionState::Started {
                processed_records, ..
            }
            | TransactionState::Committing {
                processed_records, ..
            } => Some(*processed_records),
        }
    }

    /// Returns this transaction status in the format used in [StepStatus] and
    /// [TransactionCoordination].
    pub fn into_coordination_status(self) -> Option<bool> {
        match self {
            TransactionState::None => None,
            TransactionState::Started { .. } => Some(true),
            TransactionState::Committing { .. } => Some(false),
        }
    }
}

enum AdvanceTransaction {
    /// Start a new transaction, which these initiators started.
    Start(Initiators),

    /// Commit the current transaction.
    Commit,

    /// Start and instantly commit a new transaction, which these initiators
    /// started.
    StartAndCommit(Initiators),
}

/// Phase of a transaction.
///
/// When a transaction is initiated by the user via the API or by a connector, it can
/// be in one of these two states:
///
/// The initiator cannot start another transaction until the current transaction is committed.
// Keep in sync with feldera_types::ExternalTransactionPhase
#[derive(Clone, PartialEq, Eq, Copy, Debug)]
enum TransactionPhase {
    /// The initiator can push more data as part of the transaction.
    Started,

    /// The initiator is done pushing data and is ready to commit the transaction.
    Committed,
}

impl TransactionPhase {
    /// Convert to the public API type in `feldera_types`.
    fn to_api_type(self) -> feldera_types::adapter_stats::ExternalTransactionPhase {
        use feldera_types::adapter_stats;
        match self {
            TransactionPhase::Started => adapter_stats::ExternalTransactionPhase::Started,
            TransactionPhase::Committed => adapter_stats::ExternalTransactionPhase::Committed,
        }
    }
}

/// Connection phase with an additional label used for debugging.
// Keep in sync with feldera_types::ExternalConnectorTransactionPhase
#[derive(Clone, PartialEq, Eq, Debug)]
struct ConnectorTransactionPhase {
    phase: TransactionPhase,
    label: Option<String>,

    /// True if the transaction must contain the input of every host of this
    /// distributed connector (see [TransactionCoordination::all_hosts]).
    all_hosts: bool,
}

impl ConnectorTransactionPhase {
    /// Convert to the public API type in `feldera_types`.
    fn to_api_type(&self) -> feldera_types::adapter_stats::ExternalConnectorTransactionPhase {
        use feldera_types::adapter_stats;
        adapter_stats::ExternalConnectorTransactionPhase {
            phase: self.phase.to_api_type(),
            label: self.label.clone(),
        }
    }
}

/// Information about entities that initiated the current transaction.
///
/// A transaction can be initiated either by the user via the API or by one or more connectors.
/// All simultaneous transaction initiation requests are grouped into a single transaction,
/// which starts when the first initiator requests the transaction, and commits when the last
/// initiator commits the transaction.
#[derive(Clone, Debug, Default)]
pub struct TransactionInitiators {
    /// ID assigned to the transaction.
    ///
    /// This is `None` if no transaction is in progress. This field must be set to `Some` when a transaction is initiated.
    transaction_id: Option<TransactionId>,

    /// Transaction phase initiated by the API.
    initiated_by_api: Option<TransactionPhase>,

    /// Transaction phases initiated by connectors.
    ///
    /// The map is indexed by the endpoint name.
    initiated_by_connectors: BTreeMap<String, ConnectorTransactionPhase>,
}

impl TransactionInitiators {
    /// Convert to the public API type in `feldera_types`.
    pub fn to_api_type(&self) -> feldera_types::adapter_stats::ExternalTransactionInitiators {
        use feldera_types::adapter_stats;

        adapter_stats::ExternalTransactionInitiators {
            transaction_id: self.transaction_id,
            initiated_by_api: self.initiated_by_api.map(|phase| phase.to_api_type()),
            initiated_by_connectors: self
                .initiated_by_connectors
                .iter()
                .map(|(name, connector_phase)| (name.clone(), connector_phase.to_api_type()))
                .collect(),
        }
    }

    /// The initiators as the engine records them ([`Initiators`]).
    fn engine_initiators(&self) -> Initiators {
        Initiators {
            api: self.initiated_by_api.is_some(),
            connectors: self
                .initiated_by_connectors
                .iter()
                .map(|(name, phase)| (name.clone(), phase.label.clone()))
                .collect(),
        }
    }

    /// Clear the transaction requested state.
    ///
    /// Must be invoked when a transaction starts committing.
    fn clear(&mut self, is_multihost: bool) {
        self.transaction_id = None;
        self.initiated_by_api = None;
        if !is_multihost {
            self.initiated_by_connectors.clear();
        }
    }

    /// Returns true if at least one participant has started a transaction and
    /// can push more data as part of it.
    ///
    /// `is_multihost` indicates whether the pipeline is multihost.  In
    /// multihost pipelines, we track which connectors have requested a
    /// transaction but only the coordinator actually initiates and commits
    /// them, so we ignore connector-initiated transactions for the purpose of
    /// whether a transaction is ongoing.
    fn is_ongoing(&self, is_multihost: bool) -> bool {
        self.initiated_by_api == Some(TransactionPhase::Started)
            || (!is_multihost
                && self.initiated_by_connectors.values().any(
                    |ConnectorTransactionPhase { phase, .. }| *phase == TransactionPhase::Started,
                ))
    }

    /// Returns true if there is an active transaction, which means that there
    /// is at least one participant that has started a transaction, regardless
    /// of whether that participant has requested that the transaction commit.
    ///
    /// `is_multihost` indicates whether the pipeline is multihost.  In
    /// multihost pipelines, we track which connectors have requested a
    /// transaction but only the coordinator actually initiates and commits
    /// them, so we ignore connector-initiated transactions for the purpose of
    /// whether a transaction is active.
    fn is_active(&self, is_multihost: bool) -> bool {
        self.initiated_by_api.is_some()
            || (!is_multihost && !self.initiated_by_connectors.is_empty())
    }

    /// Return true if a transaction has been initiated and is ready to commit.
    ///
    /// `is_multihost` indicates whether the pipeline is multihost.  In
    /// multihost pipelines, we track which connectors have requested a
    /// transaction but only the coordinator actually initiates and commits
    /// them, so we ignore connector-initiated transactions for the purpose of
    /// whether a transaction is ready to commit.
    fn is_ready_to_commit(&self, is_multihost: bool) -> bool {
        self.is_active(is_multihost) && !self.is_ongoing(is_multihost)
    }

    /// Number of active participants in the transaction.
    ///
    /// An active participant is a participant that has not committed the transaction and
    /// can push more data as part of the transaction.
    fn num_active_participants(&self) -> usize {
        let mut num_active_participants = 0;
        if self.initiated_by_api == Some(TransactionPhase::Started) {
            num_active_participants += 1;
        }
        num_active_participants += self
            .initiated_by_connectors
            .values()
            .filter(|phase| phase.phase == TransactionPhase::Started)
            .count();

        num_active_participants
    }
}

/// The transaction that [`Controller::start_commit_transaction`] commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionToCommit {
    /// The transaction that the API started, whatever its ID.
    Open,

    /// Only the transaction with this ID.
    Id(TransactionId),
}

#[derive(Clone, Default, Debug)]
pub struct TransactionInfo {
    /// Is this a multihost pipeline?
    ///
    /// In a single-host pipeline, connectors can initiate and commit
    /// transactions directly.  In a multihost pipelines, when a connector tries
    /// to initiate or commit a transaction, the pipeline passes this
    /// information up to the coordinator, which initiates and commits
    /// transactions, using the API, across all the hosts.
    is_multihost: bool,

    /// Used to assign the next transaction id.
    last_transaction_id: TransactionId,

    /// The last transaction that `/commit_transaction` asked to commit.  A
    /// retry of that request succeeds without doing anything.  A request that
    /// names any other transaction, except the one that the API has open,
    /// fails, including an older API commit, because only the last one is
    /// kept.  We can't accept every ID up to `last_transaction_id`, because
    /// that ID can belong to an automatic or connector transaction, or to one
    /// that a restart lost.
    last_api_commit: Option<TransactionId>,

    /// Entities that initiated the current transaction.
    ///
    /// This field is modified by each transaction initiator: the REST API and connectors.
    initiators: TransactionInitiators,

    /// In a multihost pipeline, the connectors that need every host in the
    /// transaction, and that this host has finished in the current transaction
    /// (see [TransactionCoordination::all_hosts_done]).
    all_hosts_done: HashMap<String, Option<TransactionId>>,

    /// The connectors that have committed their parts of a transaction that
    /// has not committed completely yet.  Such a connector cannot start
    /// another part on request (see
    /// [Self::try_start_transaction_from_connector]).
    finished_parts: BTreeSet<String>,

    /// Actual pipeline state, set by the circuit thread.
    transaction_state: TransactionState,

    /// Journaled transaction id of the replay step the circuit thread is about
    /// to feed during fault-tolerance replay, or `None` once the journal is
    /// exhausted (or when not replaying). Set by the circuit thread before each
    /// step; read by [ControllerInner::advance_transaction_state] to drive
    /// transaction-aligned replay.
    replay_transaction_id: Option<TransactionId>,

    /// Journaled transaction id of the transaction currently open during
    /// replay: set when it is started, cleared when it commits. Replay commits
    /// the open transaction (and starts the next) when `replay_transaction_id`
    /// differs from this — reproducing the recorded transaction boundaries.
    replay_open_transaction_id: Option<TransactionId>,

    /// Journaled transaction id of the last step that fault-tolerance replay
    /// feeds, or `None` if the pipeline replays nothing. Set once at startup,
    /// before any output, and kept after replay ends. Fault-tolerant sinks
    /// read it through [OutputEndpointCallbacks::last_replay_transaction].
    last_replay_transaction_id: Option<TransactionId>,

    /// In a multihost pipeline, the input connectors that the coordinator
    /// counts in the open transaction, from its latest step request (see
    /// [StepRequest::transaction_members]).  `None` if the coordinator does
    /// not say, because it predates this.
    coordinator_members: Option<BTreeSet<String>>,

    /// In a multihost pipeline, the coordinator's id for the open transaction,
    /// from its latest step request (see [StepRequest::transaction_id]).
    coordinator_transaction_id: Option<TransactionId>,

    /// In a single-host pipeline, the input that the API committed the current
    /// transaction with.  The transaction does not start to commit until the
    /// circuit has it.  `None` if the API has not committed the transaction.
    commit_target: Option<CommitTarget>,

    /// The number of steps that have begun to poll the input endpoints (see
    /// [ControllerInner::begin_poll]).
    polls_begun: u64,

    /// For sending updates to the coordination status to the coordinator.
    sender: tokio::sync::watch::Sender<TransactionCoordination>,
}

impl TransactionInfo {
    fn new(
        is_multihost: bool,
        sender: tokio::sync::watch::Sender<TransactionCoordination>,
    ) -> Self {
        TransactionInfo {
            is_multihost,
            last_transaction_id: 0,
            last_api_commit: None,
            initiators: TransactionInitiators::default(),
            all_hosts_done: HashMap::new(),
            finished_parts: BTreeSet::new(),
            transaction_state: TransactionState::None,
            replay_transaction_id: None,
            replay_open_transaction_id: None,
            last_replay_transaction_id: None,
            coordinator_members: None,
            coordinator_transaction_id: None,
            commit_target: None,
            polls_begun: 0,
            sender,
        }
    }

    /// Records what the coordinator's step request says about the open
    /// transaction.
    ///
    /// A connector in `all_hosts_done` without a transaction id finished
    /// outside any transaction that the coordinator counted it in, for
    /// example because it failed before it joined one (see
    /// [Self::finished_in]).  The coordinator counts such a report in any
    /// transaction.  Once the coordinator lists the connector as a member of
    /// the open transaction, it counts this host's report in that one, so
    /// this fills in that transaction's id.
    fn set_coordinator_transaction(&mut self, request: &StepRequest) {
        self.coordinator_members
            .clone_from(&request.transaction_members);
        self.coordinator_transaction_id = request.transaction_id;
        if let (Some(id), Some(members)) = (request.transaction_id, &request.transaction_members) {
            let mut changed = false;
            for (connector, done_in) in &mut self.all_hosts_done {
                if done_in.is_none() && members.contains(connector) {
                    *done_in = Some(id);
                    changed = true;
                }
            }
            if changed {
                self.update_transaction_status();
            }
        }
    }

    /// Returns the coordinator's id for the transaction that connector
    /// `endpoint_name` finishes its part of now, for
    /// [TransactionCoordination::all_hosts_done]: the open transaction, if
    /// the coordinator counts the connector in it, and otherwise `None`.
    ///
    /// A connector that stops, because it failed or was disconnected, can
    /// finish without joining a transaction.  It gets no id then, because the
    /// coordinator may commit the open transaction without it.
    fn finished_in(&self, endpoint_name: &str) -> Option<TransactionId> {
        let member = self
            .coordinator_members
            .as_ref()
            .is_some_and(|members| members.contains(endpoint_name));
        let open = self.initiators.initiated_by_api == Some(TransactionPhase::Started);
        if member && open {
            self.coordinator_transaction_id
        } else {
            None
        }
    }

    /// Returns the transaction that connector `endpoint_name`'s input
    /// flushed now lands in, if the coordinator counts the connector in it
    /// (see [InputConsumer::joined_transaction]).  Returns `None` in a
    /// single-host pipeline.
    fn joined_transaction(&self, endpoint_name: &str) -> Option<Option<TransactionId>> {
        self.is_multihost.then(|| {
            let open = (self.initiators.initiated_by_api == Some(TransactionPhase::Started))
                .then_some(self.initiators.transaction_id)
                .flatten();
            match &self.coordinator_members {
                Some(members) if !members.contains(endpoint_name) => None,
                _ => open,
            }
        })
    }

    /// Returns the initiators of the transaction that the engine has started, which a join
    /// must record ([`EngineRuntime::record_join`]); `None` while no such transaction is open,
    /// because the engine records the initiators of a transaction when it starts, and in a
    /// multihost pipeline.
    fn started_initiators(&self) -> Option<Initiators> {
        (!self.is_multihost && matches!(self.transaction_state, TransactionState::Started { .. }))
            .then(|| self.initiators.engine_initiators())
    }

    /// Start a new transaction from the API.
    fn start_transaction_from_api(&mut self) -> Result<TransactionId, ControllerError> {
        if self.initiators.initiated_by_api.is_some() {
            return Err(ControllerError::TransactionInProgress);
        }

        let transaction_id = if let Some(transaction_id) = self.initiators.transaction_id {
            transaction_id
        } else {
            self.last_transaction_id += 1;
            self.initiators.transaction_id = Some(self.last_transaction_id);
            self.last_transaction_id
        };

        self.initiators.initiated_by_api = Some(TransactionPhase::Started);

        Ok(transaction_id)
    }

    /// Commit the current transaction from the API.
    ///
    /// With [`TransactionToCommit::Id`], commits only that transaction.
    /// Returns false, without doing anything, if that is the last transaction
    /// that this function committed, so that a retried request succeeds.
    fn start_commit_transaction_from_api(
        &mut self,
        transaction: TransactionToCommit,
    ) -> Result<bool, ControllerError> {
        let open = if self.initiators.initiated_by_api == Some(TransactionPhase::Started) {
            self.initiators.transaction_id
        } else {
            None
        };
        match transaction {
            TransactionToCommit::Open if open.is_none() => {
                return Err(ControllerError::NoTransactionInProgress);
            }
            TransactionToCommit::Id(requested) if open != Some(requested) => {
                return if self.last_api_commit == Some(requested) {
                    Ok(false)
                } else {
                    Err(ControllerError::TransactionIdMismatch { requested, open })
                };
            }
            _ => (),
        }
        self.initiators.initiated_by_api = Some(TransactionPhase::Committed);
        self.last_api_commit = open;
        Ok(true)
    }

    /// Initiate a new transaction from a connector.
    fn start_transaction_from_connector(
        &mut self,
        endpoint_name: &str,
        label: Option<&str>,
        all_hosts: bool,
    ) -> Result<(), ControllerError> {
        if !self.is_multihost && self.transaction_state.is_committing() {
            return Err(ControllerError::TransactionInProgress);
        }
        self.add_initiating_connector(endpoint_name, label, all_hosts)
    }

    /// Initiates a new transaction from a connector that asks for it outside
    /// of a `Queue` command (see [InputConsumer::try_start_transaction]).
    ///
    /// Unlike [Self::start_transaction_from_connector], this accepts a request
    /// while a transaction commits: like a request from the API, it is for
    /// the next transaction, because the initiators of a transaction are
    /// cleared when its commit starts.
    ///
    /// # Arguments
    ///
    /// * `endpoint_name` - The connector.
    /// * `label` - An optional label for the transaction.
    /// * `all_hosts` - True if the transaction must contain the input of every
    ///   host of a distributed connector.
    ///
    /// # Returns
    ///
    /// [ControllerError::TransactionInProgress], with nothing done, if the
    /// connector has a part in a transaction that has not committed
    /// completely yet.
    fn try_start_transaction_from_connector(
        &mut self,
        endpoint_name: &str,
        label: Option<&str>,
        all_hosts: bool,
    ) -> Result<(), ControllerError> {
        if self.finished_parts.contains(endpoint_name) {
            return Err(ControllerError::TransactionInProgress);
        }
        self.add_initiating_connector(endpoint_name, label, all_hosts)
    }

    /// Adds connector `endpoint_name` to the initiators of the current
    /// transaction, or of the next one if there is none.  Fails if the
    /// connector is one of them already.
    fn add_initiating_connector(
        &mut self,
        endpoint_name: &str,
        label: Option<&str>,
        all_hosts: bool,
    ) -> Result<(), ControllerError> {
        if self.is_multihost {
            match self
                .initiators
                .initiated_by_connectors
                .entry(endpoint_name.to_string())
            {
                Entry::Vacant(entry) => {
                    entry.insert(ConnectorTransactionPhase {
                        phase: TransactionPhase::Started,
                        label: label.map(String::from),
                        all_hosts,
                    });
                    debug!("Connector {endpoint_name} initiated request for transaction");
                    return Ok(());
                }
                Entry::Occupied(_entry) => {
                    error!("Connector {endpoint_name} had already requested transaction");
                    return Err(ControllerError::TransactionInProgress);
                }
            }
        }

        let mut initiated = false;

        if self.initiators.transaction_id.is_none() {
            self.last_transaction_id += 1;
            self.initiators.transaction_id = Some(self.last_transaction_id);
            initiated = true;
        };

        let num_active_participants = self.initiators.num_active_participants();

        match self
            .initiators
            .initiated_by_connectors
            .entry(endpoint_name.to_string())
        {
            Entry::Vacant(entry) => {
                entry.insert(ConnectorTransactionPhase {
                    phase: TransactionPhase::Started,
                    label: label.map(String::from),
                    all_hosts,
                });
                debug!(
                    "Connector {endpoint_name} {} transaction {}{} ({} participants)",
                    if initiated { "initiated" } else { "joined" },
                    self.last_transaction_id,
                    if let Some(label) = label {
                        format!(" [label: {label}]")
                    } else {
                        "".to_string()
                    },
                    num_active_participants + 1
                );
            }
            Entry::Occupied(_entry) => {
                return Err(ControllerError::TransactionInProgress);
            }
        }

        Ok(())
    }

    /// Commit the current transaction from a connector.
    fn commit_transaction_from_connector(
        &mut self,
        endpoint_name: &str,
    ) -> Result<(), ControllerError> {
        if self.is_multihost {
            debug!("Connector {endpoint_name} requests transaction commit");
            return match self
                .initiators
                .initiated_by_connectors
                .remove(endpoint_name)
            {
                Some(phase) => {
                    if phase.all_hosts {
                        let done_in = self.finished_in(endpoint_name);
                        self.all_hosts_done
                            .insert(endpoint_name.to_string(), done_in);
                    }
                    // The coordinator commits the open transaction later.  A
                    // request made before no transaction opened has no part
                    // in one.
                    if self.initiators.initiated_by_api == Some(TransactionPhase::Started) {
                        self.finished_parts.insert(endpoint_name.to_string());
                    }
                    Ok(())
                }
                None => Err(ControllerError::NoTransactionInProgress),
            };
        }

        let num_active_participants = self.initiators.num_active_participants();

        match self
            .initiators
            .initiated_by_connectors
            .entry(endpoint_name.to_string())
        {
            Entry::Vacant(_entry) => {
                return Err(ControllerError::NoTransactionInProgress);
            }
            Entry::Occupied(mut entry) => {
                assert!(self.initiators.transaction_id.is_some());
                if entry.get().phase != TransactionPhase::Started {
                    return Err(ControllerError::NoTransactionInProgress);
                }
                entry.get_mut().phase = TransactionPhase::Committed;
                self.finished_parts.insert(endpoint_name.to_string());
                debug!(
                    "Connector {endpoint_name} committed transaction {}{} ({} participants remaining)",
                    self.initiators.transaction_id.unwrap(),
                    if let Some(label) = &entry.get().label {
                        format!(" [label: {label}]")
                    } else {
                        "".to_string()
                    },
                    num_active_participants - 1
                );
            }
        }

        Ok(())
    }

    /// Connectors that are part of the current transaction and have committed the transaction.
    fn committed_connectors(&self) -> HashSet<String> {
        self.initiators
            .initiated_by_connectors
            .iter()
            .filter_map(|(endpoint_name, status)| {
                if status.phase == TransactionPhase::Committed {
                    Some(endpoint_name.clone())
                } else {
                    None
                }
            })
            .collect()
    }

    /// Records that the transaction that was committing has committed
    /// completely.
    fn finish_commit(&mut self) {
        self.transaction_state = TransactionState::None;
        // A replay transaction just committed; clear the open id so the next
        // replayed transaction can start.
        self.replay_open_transaction_id = None;
        self.finished_parts.clear();
    }

    fn clear_initiators(&mut self) {
        self.initiators.clear(self.is_multihost);
        self.commit_target = None;
        // A report without an id was not counted in the transaction that is
        // committing (see [Self::set_coordinator_transaction]), so it stays
        // for a later transaction.
        let before = self.all_hosts_done.len();
        self.all_hosts_done
            .retain(|_connector, done_in| done_in.is_none());
        if self.all_hosts_done.len() != before {
            self.update_transaction_status();
        }
    }

    /// Sends an update to the transaction coordination status, if it has
    /// changed.
    fn update_transaction_status(&self) {
        let started = || {
            self.initiators
                .initiated_by_connectors
                .iter()
                .filter(|(_name, phase)| phase.phase == TransactionPhase::Started)
        };
        let coordination = TransactionCoordination {
            requests: started()
                .map(|(name, phase)| (name.clone(), phase.label.clone()))
                .collect(),
            all_hosts: started()
                .filter(|(_name, phase)| phase.all_hosts)
                .map(|(name, _phase)| name.clone())
                .collect(),
            all_hosts_done: self.all_hosts_done.clone(),
        };
        if *self.sender.borrow() != coordination {
            self.sender.send_replace(coordination);
        }
    }
}

/// Controller state sharable across threads.
///
/// A reference to this struct is held by each input probe and by both
/// controller threads.
pub struct ControllerInner {
    pub status: Arc<ControllerStatus>,
    last_checkpoint: Mutex<LastCheckpoint>,
    last_checkpoint_sync: Mutex<LastCheckpoint>,
    secrets_dir: PathBuf,
    /// Directory holding the pipeline's storage, or `None` when the backend
    /// keeps its data in an object store or in memory.
    storage_path: Option<PathBuf>,
    num_api_connections: AtomicU64,
    command_sender: Sender<Command>,
    catalog: Arc<Box<dyn CircuitCatalog>>,
    /// The circuit's low-level IR, or the feature that the engine's `NotImplemented` error
    /// names if the engine keeps none.
    lir: Result<LirCircuit, &'static str>,
    // Always lock this after the catalog is locked to avoid deadlocks
    trace_snapshots: TokioMutex<BTreeMap<Step, ConsistentSnapshot>>,
    next_input_id: Atomic<EndpointId>,
    outputs: ShardedLock<OutputEndpoints>,
    next_output_id: Atomic<EndpointId>,
    /// The engine's services. They do not keep the engine alive, so that it goes away once
    /// its threads end, without waiting for the controller to be dropped.
    runtime: Arc<dyn EngineRuntime>,
    /// The `memory_max` last received, which `/status` reports.
    memory_max: Mutex<Option<ConfigSize>>,
    /// Canceled when the pipeline starts going down.
    ///
    /// A child of the runtime's kill token, so the runtime cancels it too.
    shutdown: CancellationToken,
    circuit_thread_unparker: Unparker,
    backpressure_thread_unparker: Unparker,
    error_cb: Box<dyn Fn(Arc<ControllerError>, Option<String>) + Send + Sync>,
    session_ctxt: SessionContext,
    /// Shared datafusion runtime environment. Owns the pipeline-wide
    /// `FairSpillPool` and spill-to-disk path so that every `SessionContext`
    /// (ad-hoc + integrated connectors) draws from a single bounded budget.
    datafusion_runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    adhoc_tables: HashMap<SqlIdentifier, Arc<AdHocTable>>,
    fault_tolerance: Option<FtModel>,
    step_receiver: tokio::sync::watch::Receiver<StepStatus>,
    checkpoint_receiver: tokio::sync::watch::Receiver<Option<CheckpointCoordination>>,
    transaction_receiver: tokio::sync::watch::Receiver<TransactionCoordination>,

    /// This host's floor for each of its synchronized input connectors that
    /// the coordinator synchronizes (see [coordination::InputFloors]).
    input_floors: tokio::sync::watch::Sender<InputFloors>,
    coordination_request: Mutex<Option<StepRequest>>,
    /// The latest [StepRequest] that had a [StepRequest::seq], to log a
    /// sequence number that does not increase.
    last_numbered_step_request: Mutex<Option<StepRequest>>,
    coordination_prepare_checkpoint: AtomicBool,
    /// This host's checkpoint that, according to the coordinator, every host
    /// has written.  This host may delete the checkpoints older than it.
    coordination_checkpoint_complete: Mutex<Option<Uuid>>,
    input_completion_notify: Arc<Notify>,
    // The mutex is acquired from async context by actix and
    // from the sync context by the circuit thread.
    transaction_info: Mutex<TransactionInfo>,

    /// The input endpoints that started the transaction that the engine
    /// resumed and that is still open ([CircuitDriver::open_transaction]),
    /// until each asks to continue it ([InputConsumer::resume_transaction]).
    /// Empty if the engine resumed no transaction.
    resumed_initiators: Mutex<BTreeSet<String>>,

    /// Layout of the circuit's workers.
    layout: Layout,

    /// The client for the other hosts, in a multihost pipeline whose coordinator sent each
    /// host's URL (see [ControllerBuilder::host_urls]).  The parts of a distributed output
    /// connector use it to report to their leader (see [output_leader]).
    peer_client: Option<PeerClient>,

    /// See [ControllerBuilder::distributed_outputs].
    distributed_outputs: Option<BTreeSet<String>>,

    /// The host that writes each output relation of a multihost pipeline, as the coordinator
    /// assigns them.  The part of a distributed output connector on its stream's host is the
    /// connector's leader (see [output_leader]).  Each checkpoint records it (see
    /// [Self::output_assignment_for_checkpoint]).
    output_assignment: BTreeMap<String, usize>,

    /// The leader of each distributed output connector on this host, by connector name.
    output_leaders: Mutex<BTreeMap<String, Arc<CommitLeader>>>,

    /// The input distribution that this host used at activation, which each
    /// checkpoint records.  Only connector initialization applies it (see
    /// [ControllerInner::connect_input]).
    input_distribution: BTreeMap<String, InputDistribution>,

    /// Where this pipeline keeps the integrals of its materialized views, which each checkpoint
    /// records (see [choose_view_integrals]).
    view_integrals: ViewIntegrals,

    /// Current transaction number.
    ///
    /// This is not the same as transaction ID. We increment this counter
    /// on each call to `circuit.transaction()` when not running a user-initiated transaction
    /// or on each start_transaction() call when running a user-initiated transaction.
    ///
    /// The counter is 0 before the first transaction, 1 during the first transaction, etc.
    transaction_number: AtomicU64,

    /// Is the circuit thread still restoring from a checkpoint (this includes the journal replay phase)?
    restoring: AtomicBool,

    /// Checkpoint activity, including the wall-clock time when the current
    /// delay or checkpoint started.  Set by the circuit thread in
    /// `set_checkpoint_coordination`, read by the HTTP thread.
    checkpoint_activity: Mutex<CheckpointActivity>,

    /// Output endpoint names whose definition or associated relation
    /// changed across the checkpoint restart. `add_output_endpoint` uses
    /// this to force a fresh snapshot (`snapshot_already_sent = false`)
    /// and to treat the target as new (`continue_previous_state = false`)
    /// without discarding the carried-over counters in
    /// `initial_statistics`.
    modified_output_endpoints: HashSet<String>,

    /// Output endpoint names whose relation the bootstrap re-emits.
    /// `add_output_endpoint` uses this to decide whether the endpoint starts
    /// out caught up with the pipeline's output, which seeds its
    /// `total_processed_input_records` counter.
    bootstrapped_output_endpoints: HashSet<String>,

    /// Worker completion, including readers removed before controller shutdown.
    input_completions: Mutex<Vec<tokio::task::JoinHandle<()>>>,

    /// Runs after capturing the checkpoint's input snapshot.
    #[cfg(any(test, feature = "testing"))]
    checkpoint_snapshot_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,

    /// Runs on the checkpoint thread, with the result of the checkpoint's
    /// background phase.
    #[cfg(any(test, feature = "testing"))]
    checkpoint_result_hook: Mutex<Option<CheckpointResultHook>>,
    #[cfg(any(test, feature = "testing"))]
    input_step_hook: Mutex<Option<InputStepHook>>,

    /// Runs on the circuit thread after a step that left a commit unfinished.
    #[cfg(any(test, feature = "testing"))]
    commit_step_hook: Mutex<Option<CommitStepHook>>,

    /// Runs on the circuit thread just before a step is journaled, with the
    /// names of the input endpoints whose input the step consumed.  Removed
    /// once it returns true.
    #[cfg(any(test, feature = "testing"))]
    journal_step_hook: Mutex<Option<JournalStepHook>>,

    /// Runs on the circuit thread after `input_step` asks the polled input
    /// endpoints for input and before it collects their replies, with the
    /// names of the endpoints it waits for.  Removed once it returns true.
    #[cfg(any(test, feature = "testing"))]
    collect_input_hook: Mutex<Option<JournalStepHook>>,

    /// Runs on the circuit thread after it selects the inputs of the next step
    /// and before it decides whether to take that step.  Removed once it
    /// returns true.
    #[cfg(any(test, feature = "testing"))]
    step_selection_hook: Mutex<Option<StepSelectionHook>>,

    /// Makes replay hand each journaled step to the input endpoints as soon as
    /// the previous step is done, as it did before a bug fix.
    ///
    /// Set it through [ControllerInit::with_feed_replay_early], because replay
    /// starts before [Controller::start].
    #[cfg(any(test, feature = "testing"))]
    feed_replay_early: AtomicBool,
}

#[cfg(any(test, feature = "testing"))]
type InputStepHook = Box<dyn FnOnce(&mut HashMap<String, Option<Resume>>) + Send>;

#[cfg(any(test, feature = "testing"))]
type CommitStepHook = Box<dyn FnOnce(&ControllerInner) + Send>;

#[cfg(any(test, feature = "testing"))]
type JournalStepHook = Box<dyn FnMut(&ControllerInner, &[&str]) -> bool + Send>;

#[cfg(any(test, feature = "testing"))]
type StepSelectionHook = Box<dyn FnMut(&StepSelection) -> bool + Send>;

/// The configuration and the statistics of the input endpoints, by name, as a
/// [Checkpoint] records them.
type CheckpointInputs = (
    BTreeMap<Cow<'static, str>, InputEndpointConfig>,
    HashMap<String, CheckpointInputEndpointMetrics>,
);

/// Returns `lir`, the result of [`CircuitDriver::lir`], as the controller keeps it: an engine
/// that keeps no LIR returns `NotImplemented`, which leaves the controller without one, so that
/// `GET /lir` reports the error and the pipeline still starts. Fails on any other error.
fn optional_lir(
    lir: Result<LirCircuit, ControllerError>,
) -> Result<Result<LirCircuit, &'static str>, ControllerError> {
    match lir {
        Ok(lir) => Ok(Ok(lir)),
        Err(ControllerError::NotImplemented(feature)) => Ok(Err(feature)),
        Err(error) => Err(error),
    }
}

impl Drop for ControllerInner {
    fn drop(&mut self) {
        debug!("ControllerInner is being dropped");
    }
}

impl ControllerInner {
    /// The output assignment that a checkpoint records (see
    /// [Checkpoint::output_assignment]): this host's, if the pipeline is
    /// multihost, and otherwise `None`.
    fn output_assignment_for_checkpoint(&self) -> Option<BTreeMap<String, usize>> {
        self.layout
            .is_multihost()
            .then(|| self.output_assignment.clone())
    }

    /// The configuration and the statistics of the input endpoints, as a
    /// [Checkpoint] records them: those of the current endpoints, because
    /// HTTP input connectors come and go, each with its paused state.
    fn checkpoint_inputs(&self) -> CheckpointInputs {
        Self::checkpoint_inputs_of(&self.status.input_status())
    }

    /// The configuration and the statistics of the input endpoints, as
    /// [ControllerInner::checkpoint_inputs] returns them, unless the pipeline
    /// has stopped.
    ///
    /// Returns `None` after a stop, which removes the endpoints.
    fn running_inputs(&self) -> Option<CheckpointInputs> {
        let input_status = self.status.input_status();
        // A stop marks the pipeline terminated before it takes this lock to
        // remove the endpoints, so under the lock a pipeline that is not
        // terminated still has all of them.
        if self.state() == PipelineState::Terminated {
            return None;
        }
        Some(Self::checkpoint_inputs_of(&input_status))
    }

    /// The configuration and the statistics of the input endpoints in
    /// `input_status`, as a [Checkpoint] records them.
    fn checkpoint_inputs_of(
        input_status: &BTreeMap<EndpointId, InputEndpointStatus>,
    ) -> CheckpointInputs {
        let inputs = input_status
            .values()
            .map(|status| {
                (Cow::from(status.endpoint_name.clone()), {
                    let mut config = status.config.clone();
                    config.connector_config.paused = status.is_paused_by_user();
                    config
                })
            })
            .collect();
        let statistics = input_status
            .values()
            .map(|status| {
                (
                    status.endpoint_name.clone(),
                    CheckpointInputEndpointMetrics::from_endpoint_status(status),
                )
            })
            .collect();
        (inputs, statistics)
    }

    /// The statistics of the output endpoints, as a [Checkpoint] records
    /// them, with whether each endpoint has sent its initial snapshot.
    fn checkpoint_output_statistics(&self) -> HashMap<String, CheckpointOutputEndpointMetrics> {
        let outputs_by_name: HashMap<String, bool> = self
            .outputs
            .read()
            .unwrap()
            .by_id
            .values()
            .map(|descr| {
                (
                    descr.endpoint_name.clone(),
                    descr.control.initial_snapshot_sent(),
                )
            })
            .collect();
        self.status
            .output_status()
            .values()
            .map(|endpoint| {
                let snapshot_sent = outputs_by_name
                    .get(&endpoint.endpoint_name)
                    .copied()
                    .unwrap_or(false);
                (
                    endpoint.endpoint_name.clone(),
                    CheckpointOutputEndpointMetrics::from_endpoint_status(endpoint, snapshot_sent),
                )
            })
            .collect()
    }

    /// The configuration of the output endpoints, as a [Checkpoint] records
    /// it.
    ///
    /// Unlike the inputs, the outputs are taken from the pipeline
    /// configuration rather than from the live endpoints, so that an output
    /// endpoint created through the API (an `/egress` stream) is not written
    /// into the checkpoint and resurrected by a restart. The live endpoints
    /// supply only the paused state, so that the checkpoint restores the
    /// state the user left each connector in.
    fn checkpoint_outputs(&self) -> BTreeMap<Cow<'static, str>, OutputEndpointConfig> {
        let output_status = self.status.output_status();
        let output_paused: HashMap<&str, bool> = output_status
            .values()
            .map(|status| (status.endpoint_name.as_str(), status.is_paused_by_user()))
            .collect();

        self.status
            .pipeline_config
            .outputs
            .iter()
            .map(|(endpoint_name, config)| {
                let mut config = config.clone();
                if let Some(paused) = output_paused.get(endpoint_name.as_ref()) {
                    config.connector_config.paused = *paused;
                }
                (endpoint_name.clone(), config)
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn new(
        config: PipelineConfig,
        runtime: Arc<dyn EngineRuntime>,
        layout: Layout,
        catalog: Box<dyn CircuitCatalog>,
        lir: Result<LirCircuit, &'static str>,
        error_cb: Box<dyn Fn(Arc<ControllerError>, Option<String>) + Send + Sync>,
        processed_records: u64,
        transaction_number: u64,
        initial_start_time: Option<Timestamp>,
        resume_info: &HashMap<String, (JsonValue, CheckpointInputEndpointMetrics)>,
        resumed_initiators: BTreeSet<String>,
        output_statistics: &HashMap<String, CheckpointOutputEndpointMetrics>,
        modified_output_endpoints: HashSet<String>,
        bootstrapped_output_endpoints: HashSet<String>,
        step_receiver: tokio::sync::watch::Receiver<StepStatus>,
        checkpoint_receiver: tokio::sync::watch::Receiver<Option<CheckpointCoordination>>,
        incarnation_uuid: Uuid,
        input_distribution: BTreeMap<String, InputDistribution>,
        view_integrals: ViewIntegrals,
        input_choices: BTreeMap<String, JsonValue>,
        synchronized_inputs: BTreeSet<String>,
        peer_client: Option<PeerClient>,
        distributed_outputs: Option<BTreeSet<String>>,
        output_assignment: BTreeMap<String, usize>,
        storage_path: Option<PathBuf>,
        publish_input_choices: Box<dyn FnOnce(BTreeMap<String, JsonValue>) + Send>,
    ) -> Result<(Parker, BackpressureThread, Receiver<Command>, Arc<Self>), ControllerError> {
        let status = Arc::new(ControllerStatus::new(
            config.clone(),
            processed_records,
            initial_start_time,
            incarnation_uuid,
        ));
        let circuit_thread_parker = Parker::new();
        let backpressure_thread_parker = Parker::new();
        let is_multihost = config.multihost.is_some();
        let input_completion_notify = status.input_completion_notify.clone();
        let (command_sender, command_receiver) = channel();
        let (transaction_sender, transaction_receiver) =
            tokio::sync::watch::channel(TransactionCoordination::default());
        let datafusion_runtime_env = create_runtime_env(&config)?;
        let session_ctxt = create_session_context(&config, datafusion_runtime_env.clone());
        let controller = Arc::new_cyclic(|weak| {
            let adhoc_tables = Self::initialize_adhoc_queries(&session_ctxt, &*catalog, weak);
            let outputs = OutputEndpoints::new(&*catalog);
            Self {
                status,
                secrets_dir: config.secrets_dir().to_path_buf(),
                storage_path,
                num_api_connections: AtomicU64::new(0),
                command_sender,
                catalog: Arc::new(catalog),
                last_checkpoint: Default::default(),
                last_checkpoint_sync: Default::default(),
                lir,
                trace_snapshots: Default::default(),
                next_input_id: Atomic::new(0),
                outputs: ShardedLock::new(outputs),
                next_output_id: Atomic::new(0),
                layout,
                peer_client,
                distributed_outputs,
                output_assignment,
                output_leaders: Mutex::new(BTreeMap::new()),
                input_distribution: input_distribution.clone(),
                view_integrals,
                shutdown: runtime.shutdown_token().child_token(),
                runtime,
                memory_max: Mutex::new(config.global.resources.memory_max),
                circuit_thread_unparker: circuit_thread_parker.unparker().clone(),
                backpressure_thread_unparker: backpressure_thread_parker.unparker().clone(),
                error_cb,
                session_ctxt,
                datafusion_runtime_env,
                adhoc_tables,
                fault_tolerance: config.global.fault_tolerance.model,
                transaction_info: Mutex::new(TransactionInfo::new(
                    is_multihost,
                    transaction_sender,
                )),
                resumed_initiators: Mutex::new(resumed_initiators),
                restoring: AtomicBool::new(config.global.fault_tolerance.is_enabled()),
                transaction_number: AtomicU64::new(transaction_number),
                step_receiver,
                checkpoint_receiver,
                transaction_receiver,
                input_floors: tokio::sync::watch::Sender::new(InputFloors::default()),
                coordination_request: Mutex::new(is_multihost.then_some(StepRequest::new_idle(0))),
                last_numbered_step_request: Mutex::new(None),
                coordination_prepare_checkpoint: AtomicBool::new(false),
                coordination_checkpoint_complete: Mutex::new(None),
                input_completion_notify,
                checkpoint_activity: Mutex::new(CheckpointActivity::Idle),
                #[cfg(any(test, feature = "testing"))]
                commit_step_hook: Mutex::new(None),
                #[cfg(any(test, feature = "testing"))]
                journal_step_hook: Mutex::new(None),
                #[cfg(any(test, feature = "testing"))]
                collect_input_hook: Mutex::new(None),
                #[cfg(any(test, feature = "testing"))]
                step_selection_hook: Mutex::new(None),
                #[cfg(any(test, feature = "testing"))]
                feed_replay_early: AtomicBool::new(false),
                modified_output_endpoints,
                bootstrapped_output_endpoints,
                input_completions: Mutex::new(Vec::new()),
                #[cfg(any(test, feature = "testing"))]
                checkpoint_snapshot_hook: Mutex::new(None),
                #[cfg(any(test, feature = "testing"))]
                checkpoint_result_hook: Mutex::new(None),
                #[cfg(any(test, feature = "testing"))]
                input_step_hook: Mutex::new(None),
            }
        });

        // Initialize input and output endpoints using a thread pool to initialize multiple connectors in parallel.
        let source_tasks =
            controller
                .status
                .pipeline_config
                .inputs
                .iter()
                .map(|(input_name, input_config)| {
                    let controller = controller.clone();
                    let input_name = input_name.clone();
                    let input_config = input_config.clone();

                    let resume_info = resume_info.get(&*input_name).cloned();
                    let activation =
                        input_distribution
                            .get(&*input_name)
                            .map(|distribution| ActivationInput {
                                distribution: *distribution,
                                choice: input_choices.get(&*input_name).cloned(),
                                synchronized: synchronized_inputs.contains(&*input_name),
                            });

                    (
                        format!("'{input_name}' input connector initialization"),
                        Box::new(move || {
                            catch_unwind(AssertUnwindSafe(|| {
                                controller.connect_input(
                                    &input_name,
                                    &input_config,
                                    resume_info,
                                    activation.as_ref(),
                                )
                            }))
                            .unwrap_or_else(|_| Err(ControllerError::ControllerPanic))
                        })
                            as Box<dyn FnOnce() -> Result<_, ControllerError> + Send>,
                    )
                });

        let sink_tasks =
            controller
                .status
                .pipeline_config
                .outputs
                .iter()
                .map(|(output_name, output_config)| {
                    let controller = controller.clone();
                    let output_name = output_name.clone();
                    let output_config = output_config.clone();
                    let initial_statistics = output_statistics.get(&*output_name).cloned();
                    (
                        format!("'{output_name}' output connector initialization"),
                        Box::new(move || {
                            catch_unwind(AssertUnwindSafe(|| {
                                controller.connect_output(
                                    &output_name,
                                    &output_config,
                                    initial_statistics.as_ref(),
                                )
                            }))
                            .unwrap_or_else(|_| Err(ControllerError::ControllerPanic))
                        })
                            as Box<dyn FnOnce() -> Result<_, ControllerError> + Send>,
                    )
                });

        let pool_size = config.max_parallel_connector_init() as usize;
        let init_connectors = |tasks: Vec<_>| {
            run_on_thread_pool("connector-init", pool_size, tasks).inspect_err(|_e| {
                // Set the state to terminated to make sure that when we later unpark auxiliary
                // threads, they will exit.
                controller.set_terminated();
            })
        };
        if controller.layout.is_multihost() {
            // Publish the input choices as soon as the input connectors have initialized,
            // before the output connectors initialize.  The coordinator activates the other
            // hosts only after it reads the choices.  No connector may wait for another host
            // while it initializes (see `OutputEndpoint`), but publishing first keeps an output
            // connector that breaks that rule from holding back the other hosts.
            init_connectors(source_tasks.collect())?;
            publish_input_choices(controller.input_choices());
            init_connectors(sink_tasks.collect())?;
        } else {
            init_connectors(source_tasks.chain(sink_tasks).collect())?;
            publish_input_choices(controller.input_choices());
        }

        if controller.layout.local_host_idx() == 0 && controller.runtime.has_wall_clock() {
            let _ = controller.connect_input("now", &now_endpoint_config(&config), None, None);
        }

        let backpressure_thread =
            BackpressureThread::new(controller.clone(), backpressure_thread_parker);
        Ok((
            circuit_thread_parker,
            backpressure_thread,
            command_receiver,
            controller,
        ))
    }

    /// Compute max_batch_size for a connector.
    ///
    /// `max_batch_size` is a (soft) bound on the number of records ingested in one step from
    /// the connector.
    ///
    /// If the connector config specifies a `max_batch_size`, it is used as is.
    ///
    /// Otherwise, `max_batch_size` is computed as the number of workers times `config.max_worker_batch_size` (if specified)
    /// or `DEFAULT_MAX_WORKER_BATCH_SIZE` otherwise.
    pub fn max_connector_batch_size(&self, connector_config: &ConnectorConfig) -> usize {
        if let Some(max_batch_size) = connector_config.max_batch_size {
            return max_batch_size as usize;
        };

        let num_local_workers = std::cmp::max(self.layout.local_workers().len(), 1);

        let max_worker_batch_size =
            if let Some(max_worker_batch_size) = connector_config.max_worker_batch_size {
                max_worker_batch_size as usize
            } else {
                DEFAULT_MAX_WORKER_BATCH_SIZE as usize
            };

        max_worker_batch_size * num_local_workers
    }

    fn last_checkpoint(&self) -> LastCheckpoint {
        self.last_checkpoint.lock().unwrap().clone()
    }

    fn last_checkpoint_sync(&self) -> LastCheckpoint {
        self.last_checkpoint_sync.lock().unwrap().clone()
    }

    // Both use `SeqCst` to pair with `EnableCount` (see [OutputEndpoints::insert]).
    fn get_transaction_number(&self) -> u64 {
        self.transaction_number.load(Ordering::SeqCst)
    }

    /// Returns the current transaction number, ordered after the caller's
    /// earlier write to an accumulator's enable count.
    ///
    /// The caller enables an accumulator and then reads the transaction
    /// number, while the circuit thread increments the transaction number
    /// and then its workers read the enable count.  With plain loads, both
    /// reads could see the old values, so that the next transaction misses
    /// the enable although this read claims it sees it.  A read-modify-write
    /// takes a place in the transaction number's modification order: if it
    /// reads the old number, then the circuit thread's increment reads from
    /// it and so happens after the enable.
    fn transaction_number_after_enable(&self) -> u64 {
        self.transaction_number.fetch_add(0, Ordering::AcqRel)
    }

    fn increment_transaction_number(&self) {
        self.transaction_number.fetch_add(1, Ordering::SeqCst);
    }

    /// Sets the journaled transaction id of the replay step the circuit thread
    /// is about to feed (`None` once the journal is exhausted). Drives
    /// transaction-aligned replay in [Self::advance_transaction_state].
    fn set_replay_transaction_id(&self, tid: Option<TransactionId>) {
        self.transaction_info.lock().unwrap().replay_transaction_id = tid;
    }

    /// Sets the journaled transaction id of the last step that replay feeds
    /// (`None` if there is no replay). See
    /// [TransactionInfo::last_replay_transaction_id].
    fn set_last_replay_transaction_id(&self, tid: Option<TransactionId>) {
        self.transaction_info
            .lock()
            .unwrap()
            .last_replay_transaction_id = tid;
    }

    /// Journaled transaction id of the last step that replay feeds.
    fn last_replay_transaction_id(&self) -> Option<TransactionId> {
        self.transaction_info
            .lock()
            .unwrap()
            .last_replay_transaction_id
    }

    /// Journaled transaction id of the transaction currently open during replay.
    fn replay_open_transaction_id(&self) -> Option<TransactionId> {
        self.transaction_info
            .lock()
            .unwrap()
            .replay_open_transaction_id
    }

    fn input_endpoint_id_by_name(
        &self,
        endpoint_name: &str,
    ) -> Result<EndpointId, ControllerError> {
        self.status.input_endpoint_id_by_name(endpoint_name)
    }

    fn output_endpoint_id_by_name(
        &self,
        endpoint_name: &str,
    ) -> Result<EndpointId, ControllerError> {
        self.status.output_endpoint_id_by_name(endpoint_name)
    }

    fn initialize_adhoc_queries(
        session_ctxt: &SessionContext,
        catalog: &dyn CircuitCatalog,
        weak: &Weak<Self>,
    ) -> HashMap<SqlIdentifier, Arc<AdHocTable>> {
        // Sync feldera catalog with datafusion catalog
        let mut tables = HashMap::new();
        for (name, clh) in catalog.output_iter() {
            let arrow_fields =
                relation_to_arrow_fields(&clh.value_schema.fields, ArrowSchemaOptions::new(false));
            let input_handle = catalog
                .input_collection_handle(name)
                .map(|ich| ich.handle.fork());

            let adhoc_tbl = Arc::new(AdHocTable::new(
                clh.integrate_handle.is_some(),
                clh.is_indexed(),
                weak.clone(),
                input_handle,
                name.clone(),
                Arc::new(Schema::new(arrow_fields)),
            ));
            tables.insert(name.clone(), adhoc_tbl.clone());

            // This should never fail (we're not registering the same table twice).
            let r = session_ctxt
                .register_table(name.sql_name(), adhoc_tbl)
                .expect("table registration failed");
            assert!(r.is_none(), "table {name} already registered");
        }
        tables
    }

    /// Creates input endpoint `endpoint_name` from `endpoint_config`.
    ///
    /// `activation` is the coordinator's instructions for a distributed
    /// connector.  Only connector initialization at activation passes `Some`: a
    /// connector added at runtime is not distributed, even if it reuses the
    /// name of a connector that was.
    fn connect_input(
        self: &Arc<Self>,
        endpoint_name: &str,
        endpoint_config: &InputEndpointConfig,
        resume_info: Option<(JsonValue, CheckpointInputEndpointMetrics)>,
        activation: Option<&ActivationInput>,
    ) -> Result<EndpointId, ControllerError> {
        let shard = input_shard(
            endpoint_name,
            &endpoint_config.connector_config,
            &self.layout,
            activation.map(|activation| &activation.distribution),
        )?;
        let sync = floor_sync(
            endpoint_name,
            &endpoint_config.connector_config,
            shard.as_ref(),
            activation.is_some_and(|activation| activation.synchronized),
        )?;
        // An unknown table is reported when the endpoint is added.
        if let Some(table) = self
            .catalog
            .input_collection_handle(&SqlIdentifier::from(&endpoint_config.stream))
        {
            validate_lateness(endpoint_name, shard.as_ref(), sync, &table.schema)?;
        }
        let mut transport_config = endpoint_config.connector_config.transport.clone();
        if let Some(metadata) = transport_config.transport_metadata_mut()
            && let Some(ref name) = self.status.pipeline_config.given_name
        {
            metadata
                .entry("pipeline".to_string())
                .or_insert_with(|| name.clone());
        }
        let redactor = Arc::new(SecretRedactor::new());
        // A connector in a process of its own has no transport in the pipeline: the engine
        // makes its endpoint, as for an integrated connector.
        let endpoint = if endpoint_config.connector_config.process.is_some() {
            None
        } else {
            input_transport_config_to_endpoint(
                &transport_config,
                endpoint_name,
                &self.secrets_dir,
                shard,
                &redactor,
            )
            .map_err(|e| {
                ControllerError::input_transport_error(endpoint_name, true, e)
                    .with_text_in_log(transport_error_text_in_log(&transport_config))
            })?
        };

        // If `endpoint` is `None`, it means that the endpoint config specifies an integrated
        // input connector.  Such endpoints are instantiated inside `add_input_endpoint`.
        let distributed = shard.map(|shard| DistributedInput {
            shard,
            choice: activation.and_then(|activation| activation.choice.clone()),
        });
        self.add_input_endpoint_inner(
            endpoint_name,
            endpoint_config.clone(),
            endpoint,
            resume_info,
            distributed,
            sync,
            redactor,
        )
    }

    /// Passes the coordinator's global floor for each synchronized input
    /// connector to its reader (see [coordination::StepRequest::input_floors]).
    fn set_input_floors(&self, floors: &BTreeMap<String, InputFloor>) {
        if floors.is_empty() {
            return;
        }
        for endpoint in self.status.input_status().values() {
            if let Some(floor) = floors.get(&endpoint.endpoint_name)
                && let Some(reader) = endpoint.reader.as_ref()
            {
                reader.set_input_floor(floor.clone());
            }
        }
    }

    /// Returns the values that this host's distributed input connectors chose
    /// for all the hosts to use (see
    /// [coordination::CoordinationActivate::input_choices]).
    pub fn input_choices(&self) -> BTreeMap<String, JsonValue> {
        self.status
            .input_status()
            .values()
            .filter_map(|endpoint| {
                let choice = endpoint.reader.as_ref()?.startup_choice()?;
                Some((endpoint.endpoint_name.clone(), choice))
            })
            .collect()
    }

    /// Disconnects every ad hoc INSERT input endpoint.
    ///
    /// A checkpoint records every input endpoint, and a restart restores them
    /// all, including the endpoint of an ad hoc INSERT that was in progress.
    /// Replay may need such an endpoint to feed it journaled input, but after
    /// that, nothing can use it: each INSERT creates an endpoint of its own.
    fn disconnect_adhoc_inputs(self: &Arc<Self>) {
        let endpoints = self
            .status
            .input_status()
            .iter()
            .filter(|(_, status)| {
                matches!(
                    status.config.connector_config.transport,
                    TransportConfig::AdHocInput(_)
                )
            })
            .map(|(endpoint_id, status)| (*endpoint_id, status.endpoint_name.clone()))
            .collect::<Vec<_>>();
        for (endpoint_id, endpoint_name) in endpoints {
            info!("disconnecting restored ad hoc input endpoint '{endpoint_name}'");
            self.remove_input_endpoint(&endpoint_id);
        }
    }

    /// Disconnects an input endpoint, and has the circuit thread remove it.
    ///
    /// Only the circuit thread changes which input endpoints exist, between
    /// steps, so that a step's journal entry always records the endpoints that
    /// supplied its input.  The endpoint stays in the input status until the
    /// circuit thread has collected its last input (see
    /// `CircuitThread::remove_requested_inputs`).
    pub fn disconnect_input(self: &Arc<Self>, endpoint_id: &EndpointId) {
        debug!("Disconnecting input endpoint {endpoint_id}");

        let Some(RequestedRemoval {
            reader,
            endpoint_name,
            has_progress,
        }) = self.status.request_input_removal(endpoint_id)
        else {
            return;
        };
        if let Some(reader) = reader {
            reader.disconnect();
        }
        if has_progress {
            // Collect the input it already reported, so that it can be removed.
            self.status.request_step(&self.circuit_thread_unparker);
        }
        self.end_transaction_for_stopped_connector(&endpoint_name, "was disconnected");
        self.unpark_circuit();
        self.unpark_backpressure();
    }

    /// Disconnects and removes an input endpoint at once.  Only the circuit
    /// thread may call this, between steps or for an endpoint that supplied no
    /// input to the current step.
    fn remove_input_endpoint(self: &Arc<Self>, endpoint_id: &EndpointId) {
        debug!("Removing input endpoint {endpoint_id}");

        if let Some(ep) = self
            .status
            .remove_input(endpoint_id, &self.circuit_thread_unparker)
        {
            if let Some(reader) = ep.reader.as_ref() {
                reader.disconnect();
            }
            // `disconnect_input` already ended a requested removal's transaction.
            if !ep.is_removal_requested() {
                self.end_transaction_for_stopped_connector(&ep.endpoint_name, "was disconnected");
            }
            self.unpark_backpressure();
        }
    }

    pub fn add_input_endpoint(
        self: &Arc<Self>,
        endpoint_name: &str,
        endpoint_config: InputEndpointConfig,
        endpoint: Option<Box<dyn TransportInputEndpoint>>,
        resume_info: Option<(JsonValue, CheckpointInputEndpointMetrics)>,
    ) -> Result<EndpointId, ControllerError> {
        // A connector added at runtime is not distributed, so it decides its
        // floor alone.
        let sync = floor_sync(
            endpoint_name,
            &endpoint_config.connector_config,
            None,
            false,
        )?;
        self.add_input_endpoint_inner(
            endpoint_name,
            endpoint_config,
            endpoint,
            resume_info,
            None,
            sync,
            Arc::default(),
        )
    }

    /// Like [Self::add_input_endpoint], with `distributed` passed to an
    /// integrated connector.
    #[allow(clippy::too_many_arguments)]
    fn add_input_endpoint_inner(
        self: &Arc<Self>,
        endpoint_name: &str,
        endpoint_config: InputEndpointConfig,
        endpoint: Option<Box<dyn TransportInputEndpoint>>,
        resume_info: Option<(JsonValue, CheckpointInputEndpointMetrics)>,
        distributed: Option<DistributedInput>,
        sync: Option<FloorSync>,
        redactor: Arc<SecretRedactor>,
    ) -> Result<EndpointId, ControllerError> {
        let (seek, initial_statistics) = resume_info.unzip();

        // The number of hosts that share this connector's backpressure
        // thresholds: all of them for a connector that the coordinator
        // distributed, otherwise just this one.
        let queue_hosts = distributed
            .as_ref()
            .map_or(1, |distributed| distributed.shard.n_hosts());

        debug!("Adding input endpoint '{endpoint_name}'; config: {endpoint_config:?}");

        let in_process = endpoint_config.connector_config.process.is_some();
        if in_process {
            check_process_input(endpoint_name, &endpoint_config.connector_config)?;
        }
        let resolved_connector_config = resolve_connector_config(
            &self.secrets_dir,
            endpoint_name,
            &endpoint_config.connector_config,
            local_file_uris_refused(),
            &redactor,
        )?;

        // Create preprocessor if specified by the configuration
        let mut preprocessor = None;
        let mut preprocessor_watchdog = None;
        let mut streaming_preprocessor = false;
        if let Some(vec) = &endpoint_config.connector_config.preprocessor {
            if vec.len() != 1 {
                return Err(ControllerError::PreprocessorCreateError {
                    endpoint_name: endpoint_name.to_string(),
                    error: "Currently exactly one preprocessor can be specified".to_string(),
                });
            }
            let config = &vec[0];
            if let Some(factory) = self
                .catalog
                .preprocessor_registry()
                .lock()
                .unwrap()
                .get(&config.name)
            {
                debug!(
                    "Endpoint {0} creating preprocessor for {1}",
                    endpoint_name, config.name
                );
                match factory.create(config) {
                    Err(e) => {
                        return Err(ControllerError::PreprocessorCreateError {
                            endpoint_name: endpoint_name.to_string(),
                            error: format!("Error parsing preprocessor configuration: {e}"),
                        });
                    }
                    Ok(pre) => {
                        preprocessor = Some(pre);
                        preprocessor_watchdog = Some(PreprocessorWatchdog::new(config));
                        streaming_preprocessor = !config.message_oriented;
                    }
                }
            } else {
                return Err(ControllerError::PreprocessorCreateError {
                    endpoint_name: endpoint_name.to_string(),
                    error: format!(
                        "Could not locate factory for preprocessor named '{}'",
                        config.name
                    ),
                });
            }
        }

        // Create input pipeline, consisting of a transport endpoint and parser.

        let table_handle = self
            .catalog
            .input_collection_handle(&SqlIdentifier::from(&endpoint_config.stream))
            .ok_or_else(|| {
                ControllerError::unknown_input_stream(endpoint_name, &endpoint_config.stream)
            })?;

        // The endpoint feeds the table through a handle of its own, through
        // which the controller reports each of the endpoint's flushes to the
        // engine.
        let connector_handle = InputCollectionHandle {
            schema: table_handle.schema.clone(),
            handle: table_handle.handle.connector_handle(endpoint_name),
            persistent_id: table_handle.persistent_id.clone(),
        };

        // With soft deletes enabled, the endpoint pushes records through a
        // wrapper that turns deletions into insertions.  Wrapping the endpoint's
        // handle covers every data format as well as integrated connectors,
        // which bypass the parser.
        let soft_delete_handle = if resolved_connector_config.soft_delete {
            Some(soft_delete_input_handle(
                endpoint_name,
                &endpoint_config.stream,
                &connector_handle,
            )?)
        } else {
            None
        };
        let input_handle = soft_delete_handle.as_ref().unwrap_or(&connector_handle);

        let endpoint_id = self.next_input_id.fetch_add(1, Ordering::AcqRel);

        let probe = Box::new(InputProbe::new(
            endpoint_id,
            endpoint_name,
            &endpoint_config.connector_config,
            sync,
            self.clone(),
            input_handle.handle.fork(),
        ));
        // Refuses resume info that requires a feature that the endpoint does
        // not know, for example one that a newer version wrote.
        let check_features = |seek, endpoint: &dyn InputEndpoint| {
            take_resume_features(seek, endpoint.resume_features())
                .map_err(|e| ControllerError::input_transport_error(endpoint_name, true, e))
        };
        let (fault_tolerance, resume_features, open): (_, _, OpenInputReaderFn<'_>) = match endpoint
        {
            Some(endpoint) => {
                let seek = check_features(seek, endpoint.as_ref())?;

                // Create parser.
                let format_config = match (
                    &resolved_connector_config.transport,
                    &resolved_connector_config.format,
                ) {
                    (TransportConfig::Datagen(_), None) => FormatConfig {
                        name: Cow::from("json"),
                        config: serde_json::to_value(JsonParserConfig {
                            update_format: JsonUpdateFormat::Raw,
                            json_flavor: JsonFlavor::Datagen,
                            array: true,
                            lines: JsonLines::Multiple,
                        })
                        .unwrap(),
                    },
                    (TransportConfig::Datagen(_), Some(_)) => {
                        return Err(ControllerError::input_format_not_supported(
                            endpoint_name,
                            "datagen endpoints do not support custom formats: remove the 'format' section from connector specification",
                        ));
                    }
                    (_, Some(format)) => format.clone(),
                    (_, None) => {
                        return Err(ControllerError::input_format_not_specified(endpoint_name));
                    }
                };

                let format = get_input_format(&format_config.name).ok_or_else(|| {
                    ControllerError::unknown_input_format(endpoint_name, &format_config.name)
                })?;

                let mut parser =
                    format.new_parser(endpoint_name, input_handle, &format_config.config)?;

                // If a preprocessor exists, combine it with the parser
                if let Some((pre, watchdog)) = preprocessor.zip(preprocessor_watchdog.clone()) {
                    if streaming_preprocessor {
                        warn!(
                            "Preprocessor is not message-oriented; fault tolerance unavailable for {}",
                            endpoint_name
                        );
                        parser = Box::new(StreamingPreprocessedParser::new(pre, parser, watchdog));
                    } else {
                        parser = Box::new(MessageOrientedPreprocessedParser::new(
                            pre, parser, watchdog,
                        ));
                    }
                }

                (
                    endpoint.fault_tolerance(),
                    endpoint.resume_features(),
                    Box::new(move || {
                        endpoint.open(probe, parser, input_handle.schema.clone(), seek)
                    }),
                )
            }
            None => {
                if preprocessor.is_some() {
                    return Err(ControllerError::PreprocessorCreateError {
                        endpoint_name: endpoint_name.to_string(),
                        error: "Preprocessors cannot be used with integrated input endpoints"
                            .to_string(),
                    });
                }
                let endpoint = if in_process {
                    input_handle
                        .handle
                        .process_endpoint(endpoint_name, &resolved_connector_config, probe)
                        .ok_or_else(|| {
                            ControllerError::invalid_transport_configuration(
                                endpoint_name,
                                "'process' is set, but this pipeline runs no input connector in a process of its own; \
                                 remove 'process' from the connector's configuration to run the connector in the \
                                 pipeline",
                            )
                        })?
                        .map_err(|e| ControllerError::input_transport_error(endpoint_name, true, e))?
                } else {
                    create_integrated_input_endpoint(
                        endpoint_name,
                        &resolved_connector_config,
                        &self.status.pipeline_config,
                        self.datafusion_runtime_env.clone(),
                        probe,
                        distributed,
                        redactor.clone(),
                    )?
                };
                let seek = check_features(seek, endpoint.as_ref())?;

                (
                    endpoint.fault_tolerance(),
                    endpoint.resume_features(),
                    Box::new(|| endpoint.open(input_handle, seek)),
                )
            }
        };

        if fault_tolerance < self.fault_tolerance {
            return Err(ControllerError::input_transport_error(
                endpoint_name,
                true,
                anyhow!(
                    "pipeline requires {} fault tolerance but endpoint only supplies {} fault tolerance",
                    FtModel::option_as_str(self.fault_tolerance),
                    FtModel::option_as_str(fault_tolerance)
                ),
            ));
        }

        self.status.insert_input_endpoint(
            endpoint_id,
            InputEndpointStatus::new(
                endpoint_name,
                endpoint_config,
                fault_tolerance,
                initial_statistics.as_ref(),
                preprocessor_watchdog,
                redactor,
            )
            .with_resume_features(resume_features)
            .share_queue(queue_hosts),
            || {
                let reader = open()?;
                if let Some(completion) = reader.take_completion() {
                    let mut completions = self.input_completions.lock().unwrap();
                    completions.retain(|handle| !handle.is_finished());
                    completions.push(TOKIO.spawn(completion));
                }
                Ok(reader)
            },
        )?;

        self.unpark_backpressure();
        Ok(endpoint_id)
    }

    fn get_input_endpoint(&self, endpoint_name: &str) -> Option<Arc<dyn InputReader>> {
        let endpoint_id = self.status.input_endpoint_id_by_name(endpoint_name).ok()?;
        self.status
            .inputs
            .read()
            .get(&endpoint_id)
            .and_then(|ep| ep.reader.as_ref().cloned())
    }

    fn register_api_connection(self: Arc<Self>) -> Result<ApiConnectionGuard, PipelineError> {
        fn update(count: u64) -> Option<u64> {
            (count < MAX_API_CONNECTIONS).then_some(count + 1)
        }

        match self
            .num_api_connections
            .try_update(Ordering::SeqCst, Ordering::SeqCst, update)
        {
            Ok(_) => Ok(ApiConnectionGuard(self)),
            Err(_) => Err(PipelineError::ApiConnectionLimit),
        }
    }

    fn num_api_connections(&self) -> u64 {
        self.num_api_connections.load(Ordering::Acquire)
    }

    pub fn request_step(&self) {
        self.status.request_step(&self.circuit_thread_unparker);
    }

    /// Unpark the circuit thread.
    fn unpark_circuit(&self) {
        self.circuit_thread_unparker.unpark();
    }

    /// Unpark the backpressure thread.
    fn unpark_backpressure(&self) {
        self.backpressure_thread_unparker.unpark();
    }

    fn connect_output(
        self: &Arc<Self>,
        endpoint_name: &str,
        endpoint_config: &OutputEndpointConfig,
        initial_statistics: Option<&CheckpointOutputEndpointMetrics>,
    ) -> Result<EndpointId, ControllerError> {
        let redactor = Arc::new(SecretRedactor::new());
        // A connector in a process of its own has no transport in the pipeline: the engine's
        // source drives the process, and the endpoint receives nothing.
        let endpoint: Option<Box<dyn OutputEndpoint>> =
            if endpoint_config.connector_config.process.is_some() {
                Some(Box::new(NullOutputEndpoint))
            } else {
                output_transport_config_to_endpoint(
                    &endpoint_config.connector_config.transport,
                    endpoint_name,
                    self.fault_tolerance == Some(FtModel::ExactlyOnce),
                    &self.secrets_dir,
                    self.storage_path.as_deref(),
                    self.shutdown_token().clone(),
                    &redactor,
                )
                .map_err(|e| {
                    ControllerError::output_transport_error(endpoint_name, true, e)
                        .with_text_in_log(transport_error_text_in_log(
                            &endpoint_config.connector_config.transport,
                        ))
                })?
            };

        // If `endpoint` is `None`, it means that the endpoint config specifies an integrated
        // output connector.  Such endpoints are instantiated inside `add_output_endpoint`.
        self.add_output_endpoint(
            endpoint_name,
            endpoint_config,
            endpoint,
            initial_statistics,
            redactor,
        )
    }

    fn disconnect_output(&self, endpoint_id: &EndpointId) {
        let mut outputs = self.outputs.write().unwrap();

        if let Some(ep) = outputs.remove(endpoint_id) {
            // Keep the closed leader, so that the other parts' later reports fail at once with
            // the leader's error, instead of retrying forever for a leader that does not come
            // back.  A new part for the same connector replaces it (see `output_part`).
            if let Some(leader) = self.output_leaders.lock().unwrap().get(&ep.endpoint_name) {
                leader.close();
            }
            ep.disconnect_flag.store(true, Ordering::Release);
            ep.unparker.unpark();
            self.status.remove_output(endpoint_id);
            // The circuit thread may be waiting for output buffer space.
            self.unpark_circuit();
        }
    }

    /// Returns this host's part of distributed output connector `endpoint_name`, if its transport
    /// commits through a leader, and registers the part as the leader on the leader's host.
    ///
    /// The leader is the part on the host that the coordinator assigned to the connector's
    /// stream, the same host that would gather the stream for a connector that is not
    /// distributed.
    fn output_part(
        &self,
        endpoint_name: &str,
        endpoint_config: &OutputEndpointConfig,
    ) -> Result<Option<OutputPart>, ControllerError> {
        if !matches!(
            endpoint_config.connector_config.transport,
            TransportConfig::DeltaTableOutput(_)
        ) {
            return Ok(None);
        }
        // Every part needs the other hosts: the parts that are not the leader send their reports
        // to the leader, and the leader waits for them, so a leader that started without them
        // would wait forever.
        let client = self.peer_client.clone().ok_or_else(|| {
            ControllerError::invalid_transport_configuration(
                endpoint_name,
                "a distributed output connector with this transport commits through the part on one host, which needs the URL of each host from the coordinator, which this coordinator does not send",
            )
        })?;
        let host = self.layout.local_host_idx();
        let leader_host = self
            .output_assignment
            .get(&SqlIdentifier::from(&endpoint_config.stream).name())
            .copied()
            .unwrap_or_default();
        let role = if host == leader_host {
            let leader = Arc::new(
                CommitLeader::new(self.layout.n_hosts(), leader_host)
                    .with_shutdown(self.shutdown_token().clone()),
            );
            self.output_leaders
                .lock()
                .unwrap()
                .insert(endpoint_name.to_string(), leader.clone());
            OutputPartRole::Leader(leader)
        } else {
            OutputPartRole::Follower(client)
        };
        Ok(Some(OutputPart {
            endpoint: endpoint_name.to_string(),
            host,
            leader_host,
            role,
        }))
    }

    /// Returns the leader of distributed output connector `endpoint_name`, if it is on this host.
    pub(crate) fn output_leader(&self, endpoint_name: &str) -> Option<Arc<CommitLeader>> {
        self.output_leaders
            .lock()
            .unwrap()
            .get(endpoint_name)
            .cloned()
    }

    fn add_output_endpoint(
        self: &Arc<Self>,
        endpoint_name: &str,
        endpoint_config: &OutputEndpointConfig,
        endpoint: Option<Box<dyn OutputEndpoint>>,
        initial_statistics: Option<&CheckpointOutputEndpointMetrics>,
        redactor: Arc<SecretRedactor>,
    ) -> Result<EndpointId, ControllerError> {
        let in_process = endpoint_config.connector_config.process.is_some();
        if in_process {
            check_process_output(endpoint_name, &endpoint_config.connector_config)?;
        }
        let resolved_connector_config = resolve_connector_config(
            &self.secrets_dir,
            endpoint_name,
            &endpoint_config.connector_config,
            local_file_uris_refused(),
            &redactor,
        )?;

        if resolved_connector_config.soft_delete {
            return Err(ControllerError::invalid_soft_delete_configuration(
                endpoint_name,
                "soft deletes apply to the records a connector ingests, so the property is only valid for input connectors",
            ));
        }

        let output_buffer_config = exactly_once_output_buffer_config(
            endpoint_name,
            &endpoint_config.connector_config.output_buffer_config,
            self.fault_tolerance == Some(FtModel::ExactlyOnce)
                && endpoint.as_ref().is_some_and(|e| e.is_fault_tolerant()),
        );

        // Create output pipeline, consisting of an encoder, output probe and
        // transport endpoint; run the pipeline in a separate thread.
        //
        // ┌───────┐   ┌───────────┐   ┌────────┐
        // │encoder├──►│OutputProbe├──►│endpoint├──►
        // └───────┘   └───────────┘   └────────┘

        // Lookup output handle in catalog.
        let (handles, stream_name) = if let Some(index) = &endpoint_config.connector_config.index {
            let handles = self.catalog.index_handles(
                endpoint_name,
                &SqlIdentifier::from(&endpoint_config.stream),
                &SqlIdentifier::from(index),
            )?;

            // The first index of a materialized view shares the view's output
            // handles (see `alias_as_index`), so the endpoint joins the view's
            // group in `OutputEndpoints`.
            let stream_name = if handles.alias_as_index.is_some() {
                endpoint_config.stream.to_string()
            } else {
                index.clone()
            };

            (handles, stream_name)
        } else {
            (
                self.catalog
                    .output_handles(&SqlIdentifier::from(&endpoint_config.stream))
                    .ok_or_else(|| {
                        ControllerError::unknown_output_stream(
                            endpoint_name,
                            &endpoint_config.stream,
                        )
                    })?,
                endpoint_config.stream.to_string(),
            )
        };

        // On multihost, a distributed connector reads this host's shard of the stream.
        let connector_config = &endpoint_config.connector_config;
        let distributed = output_is_distributed(
            endpoint_name,
            connector_config,
            self.layout.is_multihost(),
            self.distributed_outputs.as_ref(),
        )?;
        if connector_config.distributed && !distributed && self.layout.is_multihost() {
            let reason = connector_config
                .output_distribution_refusal()
                .unwrap_or_else(|| "the coordinator does not run it on every host".into());
            warn!("{endpoint_name}: {reason}, so this connector runs on one host");
        }
        let handles = if distributed {
            handles.distributed.as_deref().ok_or_else(|| {
                ControllerError::invalid_transport_configuration(
                    endpoint_name,
                    &format!(
                        "the circuit has no shards of '{stream_name}' for distributed output connectors, because the pipeline configuration had no distributed connector on it at startup"
                    ),
                )
            })?
        } else {
            handles
        };

        if endpoint_config.connector_config.send_snapshot && handles.integrate_handle.is_none() {
            return Err(ControllerError::invalid_transport_configuration(
                endpoint_name,
                "'send_snapshot: true' requires a materialized output view",
            ));
        }
        // A multihost pipeline may spread a view's state over all of its hosts, so that no host has
        // a whole snapshot of it.
        if endpoint_config.connector_config.send_snapshot && self.layout.is_multihost() {
            return Err(ControllerError::invalid_transport_configuration(
                endpoint_name,
                "'send_snapshot: true' is not supported in a multihost pipeline",
            ));
        }
        // The engine's source of an endpoint sends no initial snapshot.
        let endpoint_id = self.next_output_id.fetch_add(1, Ordering::AcqRel);
        let endpoint_name_str = endpoint_name.to_string();
        let self_weak = Arc::downgrade(self);
        let parker = Parker::new();
        let mut engine_source = SourceToStart(self.runtime.output_source(&OutputConnector {
            endpoint_name,
            stream: &canonical_identifier(&stream_name),
            wake: parker.unparker().clone(),
            config: &endpoint_config.connector_config,
            callbacks: Arc::new(OutputCallbacks {
                controller: self_weak.clone(),
                endpoint_id,
                endpoint_name: endpoint_name_str.clone(),
            }),
        })?);
        if engine_source.0.is_some() && endpoint_config.connector_config.send_snapshot {
            return Err(ControllerError::invalid_transport_configuration(
                endpoint_name,
                "'send_snapshot: true' is not supported by this pipeline's engine",
            ));
        }
        if in_process && engine_source.0.is_none() {
            return Err(ControllerError::invalid_transport_configuration(
                endpoint_name,
                "'process' is set, but this pipeline runs no output connector in a process of its own; \
                 remove 'process' from the connector's configuration to run the connector in the \
                 pipeline",
            ));
        }

        // `connector_definition_changed` is true when the endpoint's config or
        // associated relation changed across this checkpoint restart. It feeds
        // the integrated-sink lifecycle decision (re-truncate vs reopen), the
        // `send_snapshot` re-fire decision, and the progress counter seeding
        // below.
        let connector_definition_changed = self.modified_output_endpoints.contains(endpoint_name);

        // Recover "snapshot already delivered" state from the checkpoint so a
        // `send_snapshot: true` connector does not re-send its snapshot on a
        // checkpoint restart. When the connector or its relation has changed
        // across the restart, clear the flag so the fresh snapshot fires;
        // cumulative counters in `initial_statistics` are preserved
        // independently.
        let snapshot_already_sent = !connector_definition_changed
            && initial_statistics
                .map(|stats| stats.snapshot_sent)
                .unwrap_or(false);

        // The endpoint starts out caught up with the pipeline's output unless it is
        // still owed output derived from records the pipeline has already processed.
        // Two cases owe such output: the bootstrap re-emits the endpoint's relation,
        // and an initial snapshot is still pending. A changed connector definition
        // owes nothing by itself, since an unchanged relation produces no new output
        // for inputs already processed.
        let caught_up = !self.bootstrapped_output_endpoints.contains(endpoint_name)
            && !OutputEndpointControl::snapshot_pending_at_startup(
                endpoint_config.connector_config.send_snapshot,
                snapshot_already_sent,
            );

        // Initialize endpoint stats early so that connectors can register
        // batch-progress counters (or other metrics) during construction.
        self.status.add_output(
            &endpoint_id,
            endpoint_name,
            endpoint_config,
            initial_statistics,
            caught_up,
            redactor.clone(),
        );

        /// A guard to remove `endpoint` from `status` unless canceled.
        ///
        /// We're in the midst of adding an output endpoint, which can fail, and
        /// if it fails we need to rollback adding the endpoint.
        struct RemoveEndpointGuard<'a> {
            status: &'a ControllerStatus,
            endpoint_id: Option<EndpointId>,
        }
        impl<'a> RemoveEndpointGuard<'a> {
            fn new(status: &'a ControllerStatus, endpoint_id: EndpointId) -> Self {
                Self {
                    status,
                    endpoint_id: Some(endpoint_id),
                }
            }
            /// Cancels the removal of the endpoint guard.
            fn commit(mut self) {
                self.endpoint_id = None;
            }
        }
        impl<'a> Drop for RemoveEndpointGuard<'a> {
            fn drop(&mut self) {
                if let Some(endpoint_id) = self.endpoint_id {
                    self.status.remove_output(&endpoint_id);
                }
            }
        }
        let guard = RemoveEndpointGuard::new(&self.status, endpoint_id);

        let (encoder, command_handler) = if let Some(mut endpoint) = endpoint {
            endpoint
                .connect(Arc::new(OutputCallbacks {
                    controller: self_weak,
                    endpoint_id,
                    endpoint_name: endpoint_name_str,
                }))
                .map_err(|e| {
                    ControllerError::output_transport_error(endpoint_name, true, e)
                        .with_text_in_log(transport_error_text_in_log(
                            &endpoint_config.connector_config.transport,
                        ))
                })?;

            let command_handler = endpoint.command_handler();

            // Create probe.
            let probe = Box::new(OutputProbe::new(
                endpoint_id,
                endpoint_name,
                endpoint,
                self.clone(),
            ));

            // Wrap probe with a postprocessor when the connector specifies one.
            let consumer: Box<dyn feldera_adapterlib::format::OutputConsumer> = if let Some(vec) =
                &endpoint_config.connector_config.postprocessor
            {
                if vec.len() != 1 {
                    return Err(ControllerError::PostprocessorCreateError {
                        endpoint_name: endpoint_name.to_string(),
                        error: "Currently exactly one postprocessor can be specified".to_string(),
                    });
                }
                let config = &vec[0];
                if let Some(factory) = self
                    .catalog
                    .postprocessor_registry()
                    .lock()
                    .unwrap()
                    .get(&config.name)
                {
                    debug!(
                        "Endpoint {0} creating postprocessor for {1}",
                        endpoint_name, config.name
                    );
                    match factory.create(config) {
                        Err(e) => {
                            return Err(ControllerError::PostprocessorCreateError {
                                endpoint_name: endpoint_name.to_string(),
                                error: format!("Error creating postprocessor configuration: {e}"),
                            });
                        }
                        Ok(post) => {
                            let controller = self.clone();
                            let endpoint_name_owned = endpoint_name.to_string();
                            Box::new(PostprocessedConsumer::new(
                                probe,
                                post,
                                Box::new(move |e| {
                                    // A postprocessor sees the encoded records, so its
                                    // errors can quote them, whatever the transport.
                                    controller.output_transport_error_with_log(
                                        endpoint_id,
                                        &endpoint_name_owned,
                                        false,
                                        e,
                                        Some("postprocessor"),
                                        false,
                                    );
                                }),
                            ))
                        }
                    }
                } else {
                    return Err(ControllerError::PostprocessorCreateError {
                        endpoint_name: endpoint_name.to_string(),
                        error: format!(
                            "Could not locate factory for postprocessor named '{}'",
                            config.name
                        ),
                    });
                }
            } else {
                probe
            };

            // A connector in a process of its own encodes there, from its own configuration,
            // so the pipeline needs no format for it: some transports, such as Delta Lake,
            // have none.
            let encoder: Box<dyn Encoder> = if in_process {
                Box::new(UnencodedOutput { consumer })
            } else {
                let format_config = resolved_connector_config
                    .format
                    .as_ref()
                    .ok_or_else(|| ControllerError::output_format_not_specified(endpoint_name))?;
                let format = get_output_format(&format_config.name).ok_or_else(|| {
                    ControllerError::unknown_output_format(endpoint_name, &format_config.name)
                })?;
                format.new_encoder(
                    endpoint_name,
                    &resolved_connector_config,
                    &handles.key_schema,
                    &handles.value_schema,
                    consumer,
                    endpoint_config.connector_config.index.is_some(),
                )?
            };

            (encoder, command_handler)
        } else {
            // `endpoint` is `None` - instantiate an integrated endpoint.
            if endpoint_config.connector_config.postprocessor.is_some() {
                return Err(ControllerError::PostprocessorCreateError {
                    endpoint_name: endpoint_name.to_string(),
                    error: format!(
                        "Postprocessors are not supported for endpoints of type '{}'",
                        endpoint_config.connector_config.transport.name()
                    ),
                });
            }

            // Resume the previous incarnation only when there is one and its
            // definition has not changed; otherwise the integrated sink is
            // treated as fresh (delta-table truncate mode re-truncates rather
            // than preserving stale data).
            let continue_previous_state =
                initial_statistics.is_some() && !connector_definition_changed;
            let part = if distributed {
                self.output_part(endpoint_name, endpoint_config)?
            } else {
                None
            };
            let endpoint = create_integrated_output_endpoint(
                endpoint_id,
                endpoint_name,
                &resolved_connector_config,
                &handles.key_schema,
                &handles.value_schema,
                self_weak,
                self.shutdown_token().clone(),
                continue_previous_state,
                endpoint_config.connector_config.index.is_some(),
                part,
                redactor,
            )?;

            let command_handler = endpoint.command_handler();

            (endpoint.into_encoder(), command_handler)
        };

        let endpoint_descr = OutputEndpointDescr::new(
            endpoint_name,
            &stream_name,
            distributed,
            endpoint_config.connector_config.send_snapshot,
            snapshot_already_sent,
            engine_source.0.is_some(),
            command_handler,
            parker.unparker().clone(),
        );
        let source: Box<dyn OutputSource> = match engine_source.take() {
            Some(source) => Box::new(EngineOutput::new(endpoint_id, source, self.status.clone())),
            None => Box::new(QueuedOutput::new(
                endpoint_id,
                endpoint_name,
                output_buffer_config,
                endpoint_descr.queue.clone(),
                self.status.clone(),
                self.circuit_thread_unparker.clone(),
            )),
        };
        let mut source = SourceToStart(Some(source));
        let disconnect_flag = endpoint_descr.disconnect_flag.clone();
        let controller = self.clone();

        let mut outputs = self.outputs.write().unwrap();
        if outputs.lookup_by_name(endpoint_name).is_some() {
            Err(ControllerError::duplicate_output_endpoint(endpoint_name))?;
        }
        outputs.insert(endpoint_id, endpoint_descr, || {
            self.transaction_number_after_enable()
        })?;
        drop(outputs);

        // We succeeded, cancel removal of the endpoint.
        guard.commit();

        let endpoint_name_string = endpoint_name.to_string();
        let source = source
            .take()
            .expect("the source waits for the endpoint's thread");

        // Thread to run the output pipeline. We run it as an aux thread of the engine, so that it
        // can use the storage backend to maintain the output buffer. This fails only after the
        // runtime stops, so the endpoint can stay registered without a thread.
        self.runtime.spawn_aux_thread(
            &format!("{endpoint_name_string}-output"),
            parker,
            Box::new(move |parker| {
                Self::output_thread_func(
                    endpoint_id,
                    endpoint_name_string,
                    source,
                    encoder,
                    parker,
                    disconnect_flag,
                    controller,
                )
            }),
        )?;

        if endpoint_config.connector_config.send_snapshot && !snapshot_already_sent {
            self.request_snapshot_delivery();
        }

        Ok(endpoint_id)
    }

    /// Pushes the most recent cached snapshot for `stream_name` into the
    /// endpoint's batch queue. Returns `true` if a snapshot was found and
    /// enqueued, `false` if no cached snapshot exists yet (e.g., the pipeline
    /// hasn't completed its first step).
    ///
    /// `processed_records` means the same here as everywhere else on the batch
    /// queue: `None` leaves the endpoint's progress counter alone. The caller
    /// decides what to report; it is the one that knows whether the endpoint is
    /// still owed output.
    #[allow(clippy::too_many_arguments)]
    fn enqueue_latest_snapshot(
        &self,
        endpoint_id: EndpointId,
        stream_name: &str,
        queue: &Arc<BatchQueue>,
        control: &Arc<OutputEndpointControl>,
        unparker: &Unparker,
        processed_records: Option<ProcessedRecords>,
        step: Option<Step>,
    ) -> bool {
        // Look up the most recent cached snapshot for this stream. Return early
        // if no snapshot has been produced yet (pipeline hasn't completed a step).
        // This method is only called from the circuit thread (via `push_output`),
        // so blocking_lock is safe.
        let snapshot_readers = {
            let snapshots = self.trace_snapshots.blocking_lock();
            snapshots
                .last_key_value()
                .and_then(|(_, snapshot)| snapshot.get(&SqlIdentifier::from(stream_name)).cloned())
        };

        let Some(snapshot_readers) = snapshot_readers else {
            // No cached snapshot yet (pipeline hasn't completed a step or bootstrapping is in progress).
            // Leave the state as `Pending` and let the next step retry.
            return false;
        };

        let step = step.unwrap_or_else(|| {
            processed_records
                .as_ref()
                .map(|processed| processed.total_processed_steps)
                .unwrap_or_default()
        });
        let transaction = self.get_transaction_number();
        // Flip the "snapshot delivered" flag for this endpoint before
        // pushing so subsequent `push_output` calls take the regular delta
        // path.
        control.mark_snapshot_delivered();

        // Push the snapshot whole so downstream encoders see one self-consistent
        // view of the stream. Streaming the parts one by one would let the
        // encoder emit mutually cancelling updates between consecutive parts.
        if snapshot_readers.partitions.is_empty() {
            self.status.enqueue_batch(endpoint_id, 0);
            queue.push(BatchQueueEntry {
                step,
                transaction,
                batch_type: OutputBatchType::Snapshot,
                data: None,
                processed_records,
                replayed: false,
            });
        } else {
            let merged = snapshot_readers.whole;
            self.status.enqueue_batch(endpoint_id, merged.len());
            queue.push(BatchQueueEntry {
                step,
                transaction,
                batch_type: OutputBatchType::Snapshot,
                data: Some(merged),
                processed_records,
                replayed: false,
            });
        }

        // Wake the output thread so it drains the newly enqueued snapshot batches.
        unparker.unpark();
        true
    }

    /// Request a step so `push_output` delivers the pending snapshot; fires even when paused.
    fn request_snapshot_delivery(&self) {
        self.request_step();
    }

    /// Hands `endpoint` an entry that carries no data.
    ///
    /// The endpoint has nothing to send for this step, but the entry still
    /// carries `processed_records`, so that the endpoint's progress counter
    /// keeps up with the pipeline, and it does so in order, behind whatever the
    /// endpoint has yet to transmit.
    fn enqueue_empty_batch(
        &self,
        endpoint_id: EndpointId,
        endpoint: &OutputEndpointDescr,
        step: Step,
        transaction: u64,
        processed_records: Option<ProcessedRecords>,
    ) {
        self.status.enqueue_batch(endpoint_id, 0);
        endpoint.queue.push(BatchQueueEntry {
            step,
            transaction,
            batch_type: OutputBatchType::Delta,
            data: None,
            processed_records,
            replayed: false,
        });
        endpoint.unparker.unpark();
    }

    fn push_batch_to_encoder(
        batch: &Arc<dyn SerBatchReader>,
        batch_type: OutputBatchType,
        endpoint_id: EndpointId,
        endpoint_name: &str,
        encoder: &mut dyn Encoder,
        transaction: u64,
        controller: &ControllerInner,
    ) {
        encoder.consumer().batch_start(transaction, batch_type);
        // Clone, so this function never frees the batch.  A large free can take
        // seconds, and a free here can stop the circuit from making progress.
        encoder.encode(batch.clone()).unwrap_or_else(|e| {
            // An encoder that a shutdown cut short reports the abort as an
            // error, and a teardown is not an endpoint fault: reporting it
            // would log at ERROR and bump the endpoint's error count on every
            // stop of a busy sink.  A genuine error that arrives in the same
            // window is lost, which costs nothing on the way down.
            if controller.shutdown_token().is_cancelled() {
                log_debug_data!(
                    tracing,
                    "{endpoint_name}: encoder gave up on the shutdown: {e}"
                );
            } else {
                controller.encode_error(endpoint_id, endpoint_name, e, Some("encoder_error"));
            }
        });
        encoder.consumer().batch_end();
    }

    /// Main loop for the output thread. Takes each batch that is due from the
    /// endpoint's output source, encodes it via the endpoint's encoder, and
    /// tells the source that the endpoint has sent it.
    ///
    /// This runs as an aux thread of the DBSP runtime, which a teardown joins,
    /// so nothing it calls may wait past [ControllerInner::shutdown_token].  See the
    /// rule on `OutputEndpoint`, which is where a connector author meets it.
    fn output_thread_func(
        endpoint_id: EndpointId,
        endpoint_name: String,
        mut source: Box<dyn OutputSource>,
        mut encoder: Box<dyn Encoder>,
        parker: Parker,
        disconnect_flag: Arc<AtomicBool>,
        controller: Arc<ControllerInner>,
    ) {
        loop {
            // A removal comes before a stop, so that the source hears of it
            // even when the pipeline stops at the same time.
            if disconnect_flag.load(Ordering::Acquire) {
                source.disconnected();
                return;
            }

            // This thread is an aux thread of the engine, which joins its aux
            // threads when the circuit stops, so it has to exit on a stop as
            // well as on `Terminated`.  The token covers both.  Waiting for
            // `Terminated` alone would deadlock: a worker error stops the
            // circuit from the circuit thread, the thread that would otherwise
            // set `Terminated`.
            if controller.shutdown_token().is_cancelled() {
                return;
            }

            controller
                .status
                .update_output_memory(endpoint_id, encoder.consumer().memory());

            let batch = match source.next() {
                NextOutput::Batch(batch) => batch,
                NextOutput::Again => continue,
                NextOutput::Wait(Some(timeout)) => {
                    parker.park_timeout(timeout);
                    continue;
                }
                NextOutput::Wait(None) => {
                    parker.park();
                    continue;
                }
            };
            if let Some(data) = &batch.data {
                Self::push_batch_to_encoder(
                    data,
                    batch.batch_type,
                    endpoint_id,
                    &endpoint_name,
                    encoder.as_mut(),
                    batch.transaction,
                    &controller,
                );
            }
            // After the output and before the count that completes tokens
            // moves.  The steps of an open transaction carry no count; they
            // are reported with the commit, after its output.  A stop may
            // have cut the send short, and then the endpoint must not hear
            // that the steps are complete (issue #8218).
            if let Some(processed) = &batch.processed_records
                && !controller.shutdown_token().is_cancelled()
            {
                encoder
                    .consumer()
                    .steps_processed(processed.total_processed_steps);
            }

            // A stop may have cut the send short, or the commit that a
            // distributed endpoint does in `steps_processed`.  The token is
            // never reset, so one read after both calls covers both.  An
            // error of the encoder or of the endpoint does not hold the
            // batch back.
            if controller.shutdown_token().is_cancelled() {
                source.interrupted();
            } else {
                source.delivered();
            }

            // Guard (no effect): fails to compile if `batch` is moved
            // earlier.  Free the batch after the progress update.
            drop(batch);
        }
    }

    fn state(&self) -> PipelineState {
        self.status.state()
    }

    /// Moves the pipeline to [PipelineState::Terminated] and cancels
    /// [ControllerInner::shutdown].
    ///
    /// The only way to reach `Terminated`, so that the state and the token
    /// cannot disagree.
    fn set_terminated(&self) {
        self.status.set_state(PipelineState::Terminated);
        self.shutdown.cancel();
    }

    /// Cancellation token for indicating that the pipeline is going down.
    ///
    /// Every thread that a DBSP thread waits for has to stop waiting when this
    /// holds, however long the chain between them: `RuntimeHandle::kill` joins
    /// the runtime's aux threads, and the controller's output threads are aux
    /// threads.  A thread that instead waits for something the teardown itself
    /// is responsible for producing deadlocks the teardown.
    ///
    /// Two things put the pipeline in this state, and neither implies the
    /// other:
    ///
    /// - The controller reaches [PipelineState::Terminated].  This is the
    ///   ordinary shutdown path, where the circuit thread sets the state
    ///   before killing the circuit.
    ///
    /// - The DBSP runtime is killed.  A worker that answers a command with an
    ///   error kills the circuit from the circuit thread itself, so nothing
    ///   sets `Terminated` on that path.
    pub(crate) fn shutdown_token(&self) -> &CancellationToken {
        &self.shutdown
    }

    fn start(&self) {
        self.status.set_state(PipelineState::Running);

        // Usually, it is sufficient to unpark the backpressure thread,
        // which will unpause connectors, which will in turn produce new
        // inputs, which will wake up the circuit thread. We unpark
        // the circuit thread manually to address the corner case where
        // the pipeline doesn't yet have any inputs, yet the circuit needs
        // to make the first step to initialize view snapshots used for
        // ad hoc queries (see `trigger()`).
        self.unpark_circuit();
        self.unpark_backpressure();
    }

    fn pause(&self) {
        self.status.set_state(PipelineState::Paused);
        // Wake the circuit thread so that it applies the pause (see
        // `GlobalControllerMetrics::reported_state`).
        self.unpark_circuit();
        self.unpark_backpressure();
    }

    fn stop(&self) {
        // We need to disconnect endpoints to make sure the controller gets deallocated;
        // otherwise circular referenced between endpoints and the controller will leave
        // a cycle of garbage.

        // Mark pipeline as terminated as the endpoints move to the stopped
        // list, in one step, so that the endpoint removal doesn't end up
        // getting recorded in the journal, and so that a step in progress
        // still collects and journals the input that the endpoints report.
        for reader in self.status.remove_all_inputs(|| self.set_terminated()) {
            reader.disconnect();
        }

        self.unpark_circuit();
        self.unpark_backpressure();
        let _ = self.outputs.write().map(|outputs| outputs.unpark_all());
    }

    fn set_input_endpoint_paused(
        &self,
        endpoint_name: &str,
        paused: bool,
    ) -> Result<(), ControllerError> {
        let was_paused = self
            .status
            .set_input_endpoint_paused(&self.input_endpoint_id_by_name(endpoint_name)?, paused)
            .ok_or_else(|| ControllerError::unknown_input_endpoint(endpoint_name))?;

        // If this was a real change, then we need to write this to the journal,
        // if we have one.
        if paused != was_paused && self.fault_tolerance == Some(FtModel::ExactlyOnce) {
            self.request_step();
        }

        self.unpark_backpressure();

        Ok(())
    }

    fn pause_input_endpoint(&self, endpoint_name: &str) -> Result<(), ControllerError> {
        self.set_input_endpoint_paused(endpoint_name, true)
    }

    fn start_input_endpoint(&self, endpoint_name: &str) -> Result<(), ControllerError> {
        self.set_input_endpoint_paused(endpoint_name, false)
    }

    fn is_input_endpoint_paused(&self, endpoint_name: &str) -> Result<bool, ControllerError> {
        self.status
            .is_input_endpoint_paused(&self.input_endpoint_id_by_name(endpoint_name)?)
            .ok_or_else(|| ControllerError::unknown_input_endpoint(endpoint_name))
    }

    fn set_output_endpoint_paused(
        &self,
        endpoint_name: &str,
        paused: bool,
    ) -> Result<(), ControllerError> {
        let endpoint_id = self.output_endpoint_id_by_name(endpoint_name)?;
        let was_paused = self
            .status
            .set_output_endpoint_paused(&endpoint_id, paused)
            .ok_or_else(|| ControllerError::unknown_output_endpoint(endpoint_name))?;

        if paused == was_paused {
            return Ok(());
        }

        // The circuit thread reads the flag in `push_output`, so the change
        // takes effect on the next step.  Two things still need a nudge.
        //
        // The endpoint's own thread: a paused endpoint receives nothing more,
        // so it has to flush what its output buffer already holds rather than
        // park on a flush condition that nothing can satisfy any more.
        let snapshot_pending = {
            let outputs = self.outputs.read().unwrap();
            let Some(endpoint) = outputs.lookup_by_id(&endpoint_id) else {
                return Ok(());
            };
            endpoint.unparker.unpark();
            !paused && endpoint.control.is_snapshot_pending()
        };

        // And a step, which an idle pipeline would not otherwise take: it
        // journals the change, and delivers the initial snapshot to an endpoint
        // that was started before it received one.
        if snapshot_pending || self.fault_tolerance == Some(FtModel::ExactlyOnce) {
            self.request_step();
        }

        Ok(())
    }

    fn pause_output_endpoint(&self, endpoint_name: &str) -> Result<(), ControllerError> {
        self.set_output_endpoint_paused(endpoint_name, true)
    }

    fn start_output_endpoint(&self, endpoint_name: &str) -> Result<(), ControllerError> {
        self.set_output_endpoint_paused(endpoint_name, false)
    }

    fn is_output_endpoint_paused(&self, endpoint_name: &str) -> Result<bool, ControllerError> {
        self.status
            .is_output_endpoint_paused(&self.output_endpoint_id_by_name(endpoint_name)?)
            .ok_or_else(|| ControllerError::unknown_output_endpoint(endpoint_name))
    }

    fn input_endpoint_status(
        &self,
        endpoint_name: &str,
    ) -> Result<ExternalInputEndpointStatus, ControllerError> {
        let endpoint_id = self.input_endpoint_id_by_name(endpoint_name)?;
        Ok(self.status.input_status()[&endpoint_id].to_api_type(true))
    }

    fn output_endpoint_status(
        &self,
        endpoint_name: &str,
    ) -> Result<ExternalOutputEndpointStatus, ControllerError> {
        let endpoint_id = self.output_endpoint_id_by_name(endpoint_name)?;
        Ok(self.status.output_status()[&endpoint_id].to_api_type(true))
    }

    /// Passes `command` to input endpoint `endpoint_name`, and returns the
    /// future that yields the connector's answer.
    ///
    /// A command can start a transaction, so, like
    /// [Controller::start_transaction], this fails while the pipeline is
    /// bootstrapping or replaying its journal.
    fn input_endpoint_command(
        &self,
        endpoint_name: &str,
        command: serde_json::Value,
    ) -> Result<
        futures::future::BoxFuture<'static, Result<serde_json::Value, InputCommandError>>,
        ControllerError,
    > {
        self.fail_if_bootstrapping_or_restoring()?;
        let endpoint_id = self.status.input_endpoint_id_by_name(endpoint_name)?;
        let reader = self
            .status
            .inputs
            .read()
            .get(&endpoint_id)
            .and_then(|endpoint| endpoint.reader.clone())
            .ok_or_else(|| ControllerError::unknown_input_endpoint(endpoint_name))?;
        Ok(reader.command(command))
    }

    fn output_endpoint_command(
        &self,
        endpoint_name: &str,
        command: serde_json::Value,
    ) -> Result<serde_json::Value, ControllerError> {
        let command_handler = self
            .outputs
            .read()
            .unwrap()
            .lookup_by_name(endpoint_name)
            .ok_or_else(|| ControllerError::unknown_output_endpoint(endpoint_name))?
            .command_handler
            .clone();

        let Some(command_handler) = command_handler else {
            return Err(ControllerError::command_error(
                endpoint_name,
                "this connector does not support custom commands",
            ));
        };

        command_handler
            .command(command)
            .map_err(|e| ControllerError::command_error(endpoint_name, &format!("{e:#}")))
    }

    fn send_command(&self, command: Command) {
        match self.command_sender.send(command) {
            Ok(()) => self.unpark_circuit(),
            Err(SendError(command)) => command.flush(),
        }
    }

    fn error(&self, error: impl Into<Arc<ControllerError>>, tag: Option<String>) {
        (self.error_cb)(error.into(), tag);
    }

    /// Process an input transport error.
    ///
    /// Update endpoint stats and notify the error callback.
    pub fn input_transport_error(
        &self,
        endpoint_id: EndpointId,
        endpoint_name: &str,
        fatal: bool,
        error: AnyError,
        tag: Option<&str>,
    ) {
        self.status
            .input_transport_error(endpoint_id, fatal, tag, &error);
        let tag = tag.map(|tag| format!("{endpoint_name}-{tag}"));
        let text_in_log = self
            .status
            .input_status()
            .get(&endpoint_id)
            .is_some_and(|status| {
                transport_error_text_in_log(&status.config.connector_config.transport)
            });
        self.error(
            Arc::new(
                ControllerError::input_transport_error(endpoint_name, fatal, error)
                    .with_text_in_log(text_in_log),
            ),
            tag,
        );
    }

    pub fn parse_error(&self, endpoint_id: EndpointId, endpoint_name: &str, error: ParseError) {
        let tag = error.get_error_tag();
        self.status.parse_error(endpoint_id, tag.as_deref(), &error);

        let tag = error
            .get_error_tag()
            .map(|tag| format!("{endpoint_name}-{tag}"));

        self.error(
            Arc::new(ControllerError::parse_error(endpoint_name, error)),
            tag,
        );
    }

    pub fn encode_error(
        &self,
        endpoint_id: EndpointId,
        endpoint_name: &str,
        error: AnyError,
        tag: Option<&str>,
    ) {
        self.status.encode_error(endpoint_id, tag, &error);
        let tag = tag.map(|tag| format!("{endpoint_name}-{tag}"));
        self.error(
            Arc::new(ControllerError::encode_error(endpoint_name, error)),
            tag,
        );
    }

    /// Process an output transport error.
    ///
    /// Update endpoint stats and notify the error callback.
    pub fn output_transport_error(
        &self,
        endpoint_id: EndpointId,
        endpoint_name: &str,
        fatal: bool,
        error: AnyError,
        tag: Option<&str>,
    ) {
        let text_in_log = self
            .status
            .output_status()
            .get(&endpoint_id)
            .is_some_and(|status| {
                transport_error_text_in_log(&status.config.connector_config.transport)
            });
        self.output_transport_error_with_log(
            endpoint_id,
            endpoint_name,
            fatal,
            error,
            tag,
            text_in_log,
        );
    }

    /// Like [`Self::output_transport_error`], with `text_in_log` given by the
    /// caller instead of the transport.
    fn output_transport_error_with_log(
        &self,
        endpoint_id: EndpointId,
        endpoint_name: &str,
        fatal: bool,
        error: AnyError,
        tag: Option<&str>,
        text_in_log: bool,
    ) {
        self.status
            .output_transport_error(endpoint_id, fatal, tag, &error);
        let tag = tag.map(|tag| format!("{endpoint_name}-{tag}"));
        self.error(
            Arc::new(
                ControllerError::output_transport_error(endpoint_name, fatal, error)
                    .with_text_in_log(text_in_log),
            ),
            tag,
        );
    }

    pub fn update_input_connector_health(&self, endpoint_id: EndpointId, health: ConnectorHealth) {
        self.status
            .update_input_connector_health(endpoint_id, health);
    }

    pub fn update_output_connector_health(&self, endpoint_id: EndpointId, health: ConnectorHealth) {
        self.status
            .update_output_connector_health(endpoint_id, health);
    }

    /// Update counters after receiving a new input batch.
    ///
    /// See `ControllerStatus::input_batch`.
    pub fn input_batch(&self, endpoint_id: Option<EndpointId>, amt: BufferSize) {
        // We update the individual endpoint metrics, then the global metrics.
        // The order is important because global metrics updates can unpark the
        // circuit thread, and the circuit thread reads the endpoint metrics.
        // Updating in the wrong order can cause the circuit thread to park
        // itself indefinitely.
        if let Some(endpoint_id) = endpoint_id {
            self.status.input_batch_from_endpoint(
                endpoint_id,
                amt,
                &self.backpressure_thread_unparker,
            );
        }

        if !amt.is_empty() {
            self.status
                .input_batch_global(amt, &self.circuit_thread_unparker);
        }
    }

    /// Update counters after receiving an end-of-input event on an input
    /// endpoint.
    ///
    /// See [`ControllerStatus::eoi`].
    pub fn eoi(&self, endpoint_id: EndpointId) {
        self.status.eoi(
            endpoint_id,
            &self.circuit_thread_unparker,
            &self.backpressure_thread_unparker,
        );
        self.input_completion_notify.notify_waiters();
    }

    fn output_buffers_full(&self) -> bool {
        self.status.output_buffers_full()
    }

    fn output_buffers_full_names(&self) -> Vec<String> {
        self.status.output_buffers_full_names()
    }

    fn warn_restoring() -> ControllerError {
        static RATE_LIMIT: LazyLock<DefaultDirectRateLimiter> =
            LazyLock::new(|| RateLimiter::direct(Quota::per_minute(nonzero!(10u32))));
        if RATE_LIMIT.check().is_ok() {
            warn!("Failing request because restore from checkpoint is in progress");
        }
        ControllerError::RestoreInProgress
    }

    fn warn_bootstrapping() -> ControllerError {
        static RATE_LIMIT: LazyLock<DefaultDirectRateLimiter> =
            LazyLock::new(|| RateLimiter::direct(Quota::per_minute(nonzero!(10u32))));
        if RATE_LIMIT.check().is_ok() {
            warn!("Failing request while bootstrapping is in progress");
        }
        ControllerError::BootstrapInProgress
    }

    fn fail_if_restoring(&self) -> Result<(), ControllerError> {
        if self.restoring.load(Ordering::Acquire) {
            Err(Self::warn_restoring())
        } else {
            Ok(())
        }
    }

    fn fail_if_bootstrapping(&self) -> Result<(), ControllerError> {
        if self.status.bootstrap_in_progress() {
            Err(Self::warn_bootstrapping())
        } else {
            Ok(())
        }
    }

    /// Some operations are not allowed while the pipeline is either bootstrapping or restoring
    /// from a checkpoint.
    fn fail_if_bootstrapping_or_restoring(&self) -> Result<(), ControllerError> {
        self.fail_if_bootstrapping()?;
        self.fail_if_restoring()?;
        Ok(())
    }

    /// The reasons for which this pipeline can never checkpoint that do not
    /// depend on its input endpoints.
    fn pipeline_suspend_errors(&self) -> Vec<PermanentSuspendError> {
        let mut permanent = Vec::new();
        #[cfg(not(feature = "feldera-enterprise"))]
        #[cfg(not(any(test, feature = "testing")))]
        permanent.push(PermanentSuspendError::EnterpriseFeature);
        if self.status.pipeline_config.global.storage.is_none() {
            permanent.push(PermanentSuspendError::StorageRequired);
        }
        permanent
    }

    /// Returns whether a pipeline whose driver stores the controller's state
    /// with each transaction can answer a checkpoint request.
    ///
    /// Of the reasons of [Self::can_checkpoint], only those that depend
    /// neither on the input endpoints nor on the moment apply: the state of
    /// such a pipeline needs no position from an endpoint, and its last
    /// committed transaction is its checkpoint.
    fn can_checkpoint_at_commit(&self) -> Result<(), SuspendError> {
        let permanent = self.pipeline_suspend_errors();
        if permanent.is_empty() {
            Ok(())
        } else {
            Err(SuspendError::Permanent(permanent))
        }
    }

    /// Returns whether this pipeline supports checkpointing.
    pub fn can_checkpoint(&self) -> Result<(), SuspendError> {
        // First, check for reasons we can't checkpoint.
        let mut permanent = self.pipeline_suspend_errors();
        for endpoint_stats in self.status.input_status().values() {
            if endpoint_stats.fault_tolerance.is_none() {
                permanent.push(PermanentSuspendError::UnsupportedInputEndpoint(
                    endpoint_stats.endpoint_name.clone(),
                ));
            }
            // A failed endpoint stays in the status but never steps again, so
            // its barrier never clears.
            if endpoint_stats.is_barrier() && endpoint_stats.fatal_error.lock().unwrap().is_some() {
                permanent.push(PermanentSuspendError::FailedInputEndpointBarrier(
                    endpoint_stats.endpoint_name.clone(),
                ));
            }
        }
        if !permanent.is_empty() {
            return Err(SuspendError::Permanent(permanent));
        }

        // Second, check for reasons for the checkpoint to be delayed.
        let mut temporary = Vec::new();
        if self.restoring.load(Ordering::Acquire) {
            temporary.push(TemporarySuspendError::Replaying);
        }
        if self.status.bootstrap_in_progress() || self.status.concurrent_bootstrap_in_progress() {
            temporary.push(TemporarySuspendError::Bootstrapping);
        }
        if self.get_transaction_state() != TransactionState::None {
            temporary.push(TemporarySuspendError::TransactionInProgress);
        }
        for endpoint_stats in self.status.input_status().values() {
            if endpoint_stats.is_barrier() {
                temporary.push(TemporarySuspendError::InputEndpointBarrier(
                    endpoint_stats.endpoint_name.clone(),
                ));
            }
        }
        if self.coordination_prepare_checkpoint.load(Ordering::Acquire) {
            temporary.push(TemporarySuspendError::Coordination);
        }
        if !temporary.is_empty() {
            Err(SuspendError::Temporary(temporary))
        } else {
            Ok(())
        }
    }

    /// Initiate a new transaction.
    ///
    /// Fails if there is already a transaction in progress.
    ///
    /// Returns new transaction id on success.
    pub fn start_transaction_from_api(&self) -> Result<TransactionId, ControllerError> {
        let (transaction_id, joined) = {
            let transaction_info = &mut *self.transaction_info.lock().unwrap();
            let transaction_id = transaction_info.start_transaction_from_api()?;
            (transaction_id, transaction_info.started_initiators())
        };
        // The API joined a transaction that the engine started: the engine records the join
        // before the client's input can reach the transaction, or the API leaves it.
        if let Some(initiators) = joined
            && let Err(error) = self.runtime.record_join(&initiators)
        {
            let transaction_info = &mut *self.transaction_info.lock().unwrap();
            transaction_info.initiators.initiated_by_api = None;
            transaction_info.update_transaction_status();
            return Err(error);
        }
        Ok(transaction_id)
    }

    /// Start committing the current transaction by setting desired state to None.
    ///
    /// Fails if transaction_requested is already None, i.e., there is no transaction in
    /// progress or commit has already been initiated for the current transaction.
    pub fn start_commit_transaction_from_api(
        &self,
        transaction: TransactionToCommit,
    ) -> Result<(), ControllerError> {
        // Lock the input statuses first, like `input_step`.
        let statuses = self.status.input_status();
        let transaction_info = &mut *self.transaction_info.lock().unwrap();

        if !transaction_info.start_commit_transaction_from_api(transaction)? {
            return Ok(());
        }

        // The input queued now belongs to the transaction.  In a multihost
        // pipeline, the coordinator commits with steps that feed no input.
        if !transaction_info.is_multihost {
            transaction_info.commit_target =
                Some(CommitTarget::new(&statuses, transaction_info.polls_begun));
        }
        transaction_info.update_transaction_status();
        self.unpark_circuit();

        Ok(())
    }

    /// In a multihost pipeline, returns the transaction that input flushed now
    /// lands in, if any (see [InputConsumer::open_transaction]).  That is the
    /// transaction that the coordinator has started and not yet committed: a
    /// step flushes its input before it starts or commits the circuit's
    /// transaction, so input flushed now lands in the transaction that the
    /// next step runs in.  Returns `None` in a single-host pipeline, which
    /// acts on connectors' requests at once.
    pub fn open_transaction_for_inputs(&self) -> Option<Option<TransactionId>> {
        let transaction_info = self.transaction_info.lock().unwrap();
        transaction_info.is_multihost.then(|| {
            let initiators = &transaction_info.initiators;
            if initiators.initiated_by_api == Some(TransactionPhase::Started) {
                initiators.transaction_id
            } else {
                None
            }
        })
    }

    /// Starts a transaction, or joins the one that is open, for connector
    /// `endpoint_name`.  `all_hosts` is true if the transaction must contain
    /// the input of every host of this distributed connector (see
    /// [TransactionCoordination::all_hosts]).
    pub fn start_transaction_from_connector(
        &self,
        endpoint_name: &str,
        label: Option<&str>,
        all_hosts: bool,
    ) -> Result<(), ControllerError> {
        self.add_connector_to_transaction(endpoint_name, |transaction_info| {
            transaction_info.start_transaction_from_connector(endpoint_name, label, all_hosts)
        })
    }

    /// Like [Self::start_transaction_from_connector], for a connector that
    /// asks for the transaction outside of a `Queue` command (see
    /// [InputConsumer::try_start_transaction]).  Fails, with nothing done, if
    /// the connector has a part in a transaction that has not committed
    /// completely yet.
    pub fn try_start_transaction_from_connector(
        &self,
        endpoint_name: &str,
        label: Option<&str>,
        all_hosts: bool,
    ) -> Result<(), ControllerError> {
        self.add_connector_to_transaction(endpoint_name, |transaction_info| {
            transaction_info.try_start_transaction_from_connector(endpoint_name, label, all_hosts)
        })
    }

    /// Makes connector `endpoint_name` an initiator of a transaction with
    /// `start`, and has the engine record it if the transaction has started.
    fn add_connector_to_transaction(
        &self,
        endpoint_name: &str,
        start: impl FnOnce(&mut TransactionInfo) -> Result<(), ControllerError>,
    ) -> Result<(), ControllerError> {
        let joined = {
            let transaction_info = &mut *self.transaction_info.lock().unwrap();
            start(transaction_info)?;
            transaction_info.update_transaction_status();
            transaction_info.started_initiators()
        };
        // The endpoint joined a transaction that the engine started: the engine records the
        // join before the endpoint's input can reach the transaction, or the endpoint leaves
        // it.
        if let Some(initiators) = joined
            && let Err(error) = self.runtime.record_join(&initiators)
        {
            let transaction_info = &mut *self.transaction_info.lock().unwrap();
            transaction_info
                .initiators
                .initiated_by_connectors
                .remove(endpoint_name);
            transaction_info.update_transaction_status();
            return Err(error);
        }
        Ok(())
    }

    pub fn commit_transaction_from_connector(
        &self,
        endpoint_name: &str,
    ) -> Result<(), ControllerError> {
        let transaction_info = &mut *self.transaction_info.lock().unwrap();

        transaction_info.commit_transaction_from_connector(endpoint_name)?;
        transaction_info.update_transaction_status();

        self.unpark_circuit();
        Ok(())
    }

    /// Returns the input connectors that are paused and that the open
    /// transaction waits for, because they have not committed their parts of
    /// it.  The transaction cannot commit until they are started.
    fn paused_transaction_connectors(&self) -> BTreeSet<String> {
        let started = self
            .transaction_info
            .lock()
            .unwrap()
            .initiators
            .initiated_by_connectors
            .iter()
            .filter(|(_name, phase)| phase.phase == TransactionPhase::Started)
            .map(|(name, _phase)| name.clone())
            .collect::<BTreeSet<_>>();
        if started.is_empty() {
            return started;
        }
        self.status
            .input_status()
            .values()
            .filter(|status| status.is_paused_by_user() && started.contains(&status.endpoint_name))
            .map(|status| status.endpoint_name.clone())
            .collect()
    }

    /// Ends connector `endpoint_name`'s part of the open transaction, if it has
    /// one, because the connector stopped (`why`) and so can never commit it.
    /// Otherwise, the transaction would stay open forever: in a single-host
    /// pipeline, because it commits only after every connector in it commits,
    /// and in a multihost pipeline, because the coordinator waits for every
    /// host to finish a connector that needs every host.
    ///
    /// This commits the connector's part, so the transaction contains whatever
    /// input the connector sent before it stopped.
    fn end_transaction_for_stopped_connector(&self, endpoint_name: &str, why: &str) {
        if self
            .commit_transaction_from_connector(endpoint_name)
            .is_ok()
        {
            warn!(
                "Input endpoint {endpoint_name} {why} during a transaction, so its part of the transaction is committed with the input that it sent before"
            );
        }
    }

    /// Counts a step that begins to poll the input endpoints, and returns the
    /// step's number among such steps (see [StepFeed::poll]).
    fn begin_poll(&self) -> u64 {
        let mut transaction_info = self.transaction_info.lock().unwrap();
        transaction_info.polls_begun += 1;
        transaction_info.polls_begun
    }

    /// Read the current value of transaction_info.transaction_state.
    pub fn get_transaction_state(&self) -> TransactionState {
        self.transaction_info.lock().unwrap().transaction_state
    }

    /// Returns true if a transaction is committing, or if its initiators have
    /// asked to commit a transaction, whether or not a step has started it.
    ///
    /// Used to decide whether the circuit needs to perform a step in order to advance
    /// commit processing.
    pub fn transaction_commit_requested(&self) -> bool {
        let TransactionInfo {
            is_multihost,
            initiators: transaction_requested,
            transaction_state,
            ..
        } = &*self.transaction_info.lock().unwrap();

        match transaction_state {
            TransactionState::None => transaction_requested.is_ready_to_commit(*is_multihost),
            TransactionState::Started { .. } => !transaction_requested.is_ongoing(*is_multihost),
            // The API can start the next transaction during a commit, which
            // makes the initiators ongoing again, but the commit still
            // advances only when the circuit steps.
            TransactionState::Committing { .. } => true,
        }
    }

    /// Returns true if an API commit request waits for the input that was
    /// queued at the request (see [CommitTarget]).
    fn commit_waits_for_input(&self) -> bool {
        self.transaction_info
            .lock()
            .unwrap()
            .commit_target
            .is_some()
    }

    /// Returns true if (transaction_state == Committing).
    ///
    /// Used to prevent the pipeline from ingesting new inputs while committing a transaction.
    pub fn transaction_commit_in_progress(&self) -> bool {
        self.transaction_info
            .lock()
            .unwrap()
            .transaction_state
            .is_committing()
    }

    /// Advances the transaction state before a step, by applying two rules in
    /// order:
    ///
    /// - Start: in state None, start a transaction if the API or a connector
    ///   asked for one, or otherwise an automatic transaction (if
    ///   [DevTweaks::enable_auto_transaction]).
    ///
    /// - Commit: in state Started, start to commit once no initiator still
    ///   adds input to the transaction and the input queued at the API's
    ///   commit request is in the circuit (see [CommitTarget]).  The cutover
    ///   of a concurrent bootstrap pauses ingestion, so then the commit does
    ///   not wait for queued input.  An automatic transaction has no
    ///   initiators, so it commits in the step that starts it.
    ///
    /// During fault-tolerance replay, a single-host pipeline instead
    /// reproduces the journaled transaction boundaries.
    ///
    /// The start of a transaction increments the transaction number under the
    /// lock of the state, so a thread that sees the transaction open also sees
    /// its number.
    ///
    /// `feed` is what this step fed from each input endpoint that it polled,
    /// or `None` if it did not poll all of them (see [CommitTarget::drained]).
    ///
    /// Returns how the transaction is advancing (if it is).
    fn advance_transaction_state(&self, feed: Option<&StepFeed>) -> Option<AdvanceTransaction> {
        // Lock the input statuses first, like `input_step`.
        let statuses = self.status.input_status();
        let transaction_info = &mut *self.transaction_info.lock().unwrap();

        let is_multihost = transaction_info.is_multihost;
        // Gated on `!is_multihost`: in a multihost pipeline the coordinator
        // centrally starts and commits transactions on every host via the API
        // and requires all hosts to report the same transaction state each
        // step, so a host must not open a transaction on its own. Fixing
        // multihost FT replay the same way needs the coordinator to drive one
        // replay transaction across all hosts -- a separate change (multihost +
        // fault tolerance is currently untested).
        let result = if self.restoring.load(Ordering::Acquire) && !is_multihost {
            // Transaction-aligned fault-tolerance replay (single-host).
            //
            // We reproduce the *recorded* transaction boundaries:
            // `replay_transaction_id` is the journaled transaction id of the
            // step the circuit thread is about to feed (`None` once the journal
            // is exhausted), and `replay_open_transaction_id` is the journaled
            // id of the transaction currently open. We keep feeding the open
            // transaction while the two match, and commit it (then start the
            // next) when they differ or the journal ends.
            //
            // The journal cursor is iterated in recorded order, decoupled from
            // the physical step counter (see `FtState` / `StepJournal::list_steps`),
            // so a commit taking a different number of steps on replay than
            // during recording cannot shift logged input onto the wrong step.
            // Reproducing the boundaries also reproduces the per-transaction
            // output structure that fault-tolerant output connectors (e.g. Kafka
            // exactly-once) rely on for dedup.
            let next = transaction_info.replay_transaction_id;
            let open = transaction_info.replay_open_transaction_id;
            match transaction_info.transaction_state {
                TransactionState::None => {
                    if let Some(tid) = next {
                        // Start the next recorded transaction. There is no
                        // API/connector initiator to take an engine transaction
                        // id from, so allocate one like the auto-transaction
                        // path does.
                        transaction_info.replay_open_transaction_id = Some(tid);
                        transaction_info.last_transaction_id += 1;
                        let engine_tid = transaction_info.last_transaction_id;
                        info!("Transaction {engine_tid}: replaying journaled transaction {tid}");
                        self.increment_transaction_number();
                        transaction_info.transaction_state = TransactionState::Started {
                            tid: engine_tid,
                            start: Instant::now(),
                            processed_records: self
                                .status
                                .global_metrics
                                .num_total_processed_records(),
                        };
                        Some(AdvanceTransaction::Start(Initiators::default()))
                    } else {
                        // Journal exhausted and nothing open: replay is done.
                        None
                    }
                }
                TransactionState::Started {
                    tid,
                    start: _,
                    processed_records,
                } if next.is_none() || next != open => {
                    // The next step belongs to a different transaction, or the
                    // journal is exhausted: commit the open replay transaction.
                    info!("Transaction {tid}: committing replayed transaction");
                    transaction_info.transaction_state = TransactionState::Committing {
                        tid,
                        start: Instant::now(),
                        processed_records,
                    };
                    Some(AdvanceTransaction::Commit)
                }
                // Same transaction: keep feeding it; or a commit is in progress.
                TransactionState::Started { .. } | TransactionState::Committing { .. } => None,
            }
        } else {
            let processed_records = self.status.global_metrics.num_total_processed_records();

            // Start rule.
            let initiators = &transaction_info.initiators;
            let started = transaction_info.transaction_state == TransactionState::None
                && (initiators.is_active(is_multihost)
                    || self
                        .status
                        .pipeline_config
                        .global
                        .dev_tweaks
                        .enable_auto_transaction());
            // Who starts the transaction, before the commit rule clears them.
            let started_by = transaction_info.initiators.engine_initiators();
            if started {
                let tid = match transaction_info.initiators.transaction_id {
                    Some(tid) => {
                        info!("Transaction {tid}: Starting");
                        tid
                    }
                    None => {
                        transaction_info.last_transaction_id += 1;
                        transaction_info.last_transaction_id
                    }
                };
                self.increment_transaction_number();
                transaction_info.transaction_state = TransactionState::Started {
                    tid,
                    start: Instant::now(),
                    processed_records,
                };
            }

            // Commit rule.  Ingestion stays paused while the cutover of a
            // concurrent bootstrap waits for the transaction to commit (see
            // [CircuitThread::input_step]).
            let ingestion_paused =
                self.status.concurrent_bootstrap_phase() == ConcurrentBootstrapPhase::Synchronizing;
            if let TransactionState::Started {
                tid,
                start,
                processed_records,
            } = transaction_info.transaction_state
                && !transaction_info.initiators.is_ongoing(is_multihost)
                && transaction_info
                    .commit_target
                    .as_ref()
                    .is_none_or(|target| ingestion_paused || target.drained(&statuses, feed))
            {
                if !started {
                    let duration = start.elapsed();
                    TRANSACTION_INGEST_TIME_MICROSECONDS.record_duration(duration);
                    let n = self.status.global_metrics.num_total_processed_records()
                        - processed_records;
                    info!(
                        "Transaction {tid}: Starting commit of {n} records after {:.1} seconds",
                        duration.as_secs_f64()
                    );
                    Span::new("ingested")
                        .with_category("Transaction")
                        .with_tooltip(|| format!("transaction {tid} ingested {n} records"))
                        .with_start(start)
                        .record();
                }
                transaction_info.transaction_state = TransactionState::Committing {
                    tid,
                    start: Instant::now(),
                    processed_records,
                };
                transaction_info.clear_initiators();
                Some(if started {
                    AdvanceTransaction::StartAndCommit(started_by)
                } else {
                    AdvanceTransaction::Commit
                })
            } else {
                started.then_some(AdvanceTransaction::Start(started_by))
            }
        };

        transaction_info.update_transaction_status();
        result
    }
}

/// The input that an API commit includes.
#[derive(Clone, Debug)]
struct CommitTarget {
    /// Each input endpoint's [InputEndpointMetrics::total_records] at the
    /// commit request.
    records: BTreeMap<EndpointId, u64>,

    /// [TransactionInfo::polls_begun] at the commit request.
    polls_begun: u64,
}

impl CommitTarget {
    /// Returns the input that the endpoints in `statuses` have received.
    /// `polls_begun` is [TransactionInfo::polls_begun] at the commit request.
    fn new(statuses: &BTreeMap<EndpointId, InputEndpointStatus>, polls_begun: u64) -> Self {
        Self {
            records: statuses
                .iter()
                .map(|(endpoint_id, status)| {
                    (
                        *endpoint_id,
                        status.metrics.total_records.load(Ordering::Acquire),
                    )
                })
                .collect(),
            polls_begun,
        }
    }

    /// Returns true if the endpoints in `statuses` have fed the target input
    /// to the circuit.
    ///
    /// An endpoint also counts as drained if it has no input buffered, if it
    /// was removed, or if `feed`, what this step fed from each endpoint that
    /// it polled, has no records from it and the step began to poll after the
    /// commit request.  The last case covers an endpoint that this step did
    /// not poll, and one that holds its input back.  Thus, each step that
    /// polls all endpoints after the commit request either feeds more of the
    /// queued input or ends the wait, even if other clients keep sending.
    fn drained(
        &self,
        statuses: &BTreeMap<EndpointId, InputEndpointStatus>,
        feed: Option<&StepFeed>,
    ) -> bool {
        // A poll that began before the commit request can predate input that
        // the commit includes.
        let feed = feed
            .filter(|feed| feed.poll > self.polls_begun)
            .map(|feed| &feed.records);
        self.records.iter().all(|(endpoint_id, target)| {
            let Some(status) = statuses.get(endpoint_id) else {
                return true;
            };
            status.metrics.circuit_input_records.load(Ordering::Acquire) >= *target
                || status.metrics.buffered_records.load(Ordering::Acquire) == 0
                || feed
                    .is_some_and(|feed| feed.get(endpoint_id).is_none_or(|&records| records == 0))
        })
    }
}

/// What a step fed to the circuit from each input endpoint that it polled.
#[derive(Debug)]
struct StepFeed {
    /// The step's number among the steps that began to poll the input
    /// endpoints (see [TransactionInfo::polls_begun]).
    poll: u64,

    /// The number of records that the step fed from each endpoint that it
    /// polled.
    records: HashMap<EndpointId, u64>,
}

/// An [InputConsumer] for an input adapter to use.
struct InputProbe {
    endpoint_id: EndpointId,
    endpoint_name: String,
    controller: Arc<ControllerInner>,
    max_batch_size: usize,
    transaction_in_progress: AtomicBool,

    /// How the endpoint synchronizes its input, if it does.
    sync: Option<FloorSync>,
    /// The endpoint's handle to its table, through which the probe reports the
    /// endpoint's flushes to the engine.
    input_handle: Box<dyn DeCollectionHandle>,
}

impl Clone for InputProbe {
    fn clone(&self) -> Self {
        Self {
            endpoint_id: self.endpoint_id,
            endpoint_name: self.endpoint_name.clone(),
            controller: self.controller.clone(),
            max_batch_size: self.max_batch_size,
            transaction_in_progress: AtomicBool::new(false),
            sync: self.sync,
            input_handle: self.input_handle.fork(),
        }
    }
}

impl InputProbe {
    fn new(
        endpoint_id: EndpointId,
        endpoint_name: &str,
        connector_config: &ConnectorConfig,
        sync: Option<FloorSync>,
        controller: Arc<ControllerInner>,
        input_handle: Box<dyn DeCollectionHandle>,
    ) -> Self {
        let max_batch_size = controller.max_connector_batch_size(connector_config);

        Self {
            endpoint_id,
            endpoint_name: endpoint_name.to_owned(),
            controller,
            max_batch_size,
            transaction_in_progress: AtomicBool::new(false),
            sync,
            input_handle,
        }
    }
}

impl Drop for InputProbe {
    fn drop(&mut self) {
        // Wake up [CircuitThread::flush_input_to_circuit] so that it recognizes
        // that the input adapter has failed.
        self.controller.circuit_thread_unparker.unpark();
    }
}

impl InputProbe {
    fn start_transaction_from_connector(&self, label: Option<&str>, all_hosts: bool) {
        match self.controller.start_transaction_from_connector(
            &self.endpoint_name,
            label,
            all_hosts,
        ) {
            Err(error) => {
                self.controller.input_transport_error(
                    self.endpoint_id,
                    &self.endpoint_name,
                    false,
                    anyhow!(format!(
                        "connector attempted to initiate a transaction, but failed: {error}"
                    )),
                    Some("connector_start_transaction"),
                );
            }
            _ => {
                self.transaction_in_progress.store(true, Ordering::Release);
            }
        }
    }
}

impl InputConsumer for InputProbe {
    fn max_batch_size(&self) -> usize {
        self.max_batch_size
    }

    fn pipeline_fault_tolerance(&self) -> Option<FtModel> {
        Some(
            self.controller
                .fault_tolerance
                .unwrap_or(FtModel::AtLeastOnce),
        )
    }

    fn parse_errors(&self, errors: Vec<ParseError>) {
        for error in errors {
            self.controller
                .parse_error(self.endpoint_id, &self.endpoint_name, error);
        }
    }

    fn buffered(&self, amt: BufferSize) {
        self.controller.input_batch(Some(self.endpoint_id), amt);
    }

    fn replayed(&self, amt: BufferSize, hash: u64) {
        self.controller.status.extended(
            self.endpoint_id,
            StepResults {
                amt,
                resume: Some(Resume::Replay {
                    // These values for `seek` and `replay` are bogus, but they
                    // will not be written to the journal (because they were
                    // read from the journal).
                    seek: JsonValue::Null,
                    replay: RmpValue::Nil,
                    hash,
                }),
            },
            vec![],
            &self.controller.circuit_thread_unparker,
            &self.controller.backpressure_thread_unparker,
        );
        self.controller.unpark_circuit();
    }

    fn extended(&self, amt: BufferSize, resume: Option<Resume>, watermarks: Vec<Watermark>) {
        #[cfg(debug_assertions)]
        {
            let resume_ft = resume.as_ref().map(Resume::fault_tolerance);
            let pipeline_ft = self.controller.fault_tolerance;
            debug_assert!(
                resume_ft >= self.controller.fault_tolerance,
                "endpoint {} produced input at fault tolerance level {resume_ft:?} in pipeline with fault tolerance level {pipeline_ft:?}",
                self.endpoint_name
            );
        }
        // The engine hears of the flush before the controller counts it, so
        // that a step that waits for this flush finds the report delivered.
        // An engine that cannot take the report fails the endpoint.
        self.check_flush(
            self.input_handle
                .flushed(amt.records as u64, resume.as_ref()),
        );
        self.controller.status.extended(
            self.endpoint_id,
            StepResults { amt, resume },
            watermarks,
            &self.controller.circuit_thread_unparker,
            &self.controller.backpressure_thread_unparker,
        );
        self.controller.unpark_circuit();
    }

    fn eoi(&self) {
        self.controller.eoi(self.endpoint_id);
    }

    fn request_step(&self) {
        self.controller.request_step();
    }

    fn start_transaction(&self, label: Option<&str>) {
        self.start_transaction_from_connector(label, false);
    }

    fn start_transaction_on_all_hosts(&self, label: Option<&str>) {
        self.start_transaction_from_connector(label, true);
    }

    fn try_start_transaction(&self, label: Option<&str>, on_all_hosts: bool) -> AnyResult<()> {
        self.controller.try_start_transaction_from_connector(
            &self.endpoint_name,
            label,
            on_all_hosts,
        )?;
        self.transaction_in_progress.store(true, Ordering::Release);
        Ok(())
    }

    fn resume_transaction(&self, label: Option<&str>) -> bool {
        // Only an engine that resumed a transaction which this endpoint
        // started has it open.  A pipeline that restarts from a checkpoint
        // has none, whatever the endpoint's position says.
        let resumed = self
            .controller
            .resumed_initiators
            .lock()
            .unwrap()
            .remove(&self.endpoint_name);
        if !resumed {
            return false;
        }
        self.start_transaction_from_connector(label, false);
        self.transaction_in_progress.load(Ordering::Acquire)
    }

    fn resumes_open_transactions(&self) -> bool {
        self.controller.runtime.resumes_open_transactions()
    }

    fn open_transaction(&self) -> Option<Option<TransactionId>> {
        self.controller.open_transaction_for_inputs()
    }

    fn joined_transaction(&self) -> Option<Option<TransactionId>> {
        self.controller
            .transaction_info
            .lock()
            .unwrap()
            .joined_transaction(&self.endpoint_name)
    }

    fn paused_by_user(&self) -> bool {
        self.controller
            .status
            .input_status()
            .get(&self.endpoint_id)
            .is_some_and(|status| status.is_paused_by_user())
    }

    fn commit_transaction(&self) {
        if let Err(error) = self
            .controller
            .commit_transaction_from_connector(&self.endpoint_name)
        {
            self.controller.input_transport_error(
                self.endpoint_id,
                &self.endpoint_name,
                false,
                anyhow!(format!(
                    "connector attempted to commit a transaction, but failed: {error}"
                )),
                Some("connector_commit_transaction"),
            );
        }

        self.transaction_in_progress.store(false, Ordering::Release);
    }

    fn completion_watcher(&self) -> Option<tokio::sync::watch::Receiver<Completion>> {
        Some(self.controller.status.completion_notifier.subscribe())
    }

    fn checkpoint_watcher(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        if self
            .controller
            .status
            .pipeline_config
            .global
            .fault_tolerance
            .is_enabled()
        {
            Some(self.controller.status.checkpoint_notifier.subscribe())
        } else {
            None
        }
    }

    fn current_step(&self) -> Option<Step> {
        current_step_of(
            self.controller
                .status
                .global_metrics
                .total_initiated_steps(),
        )
    }

    fn error(&self, fatal: bool, error: AnyError, tag: Option<&str>) {
        self.controller.input_transport_error(
            self.endpoint_id,
            &self.endpoint_name,
            fatal,
            error,
            tag,
        );
        if fatal {
            self.controller
                .end_transaction_for_stopped_connector(&self.endpoint_name, "failed");
        }
    }

    fn set_custom_metrics(&self, metrics: Arc<dyn ConnectorMetrics>) {
        self.controller
            .status
            .set_input_custom_metrics(self.endpoint_id, metrics);
    }

    fn set_input_share(&self, mine: usize, total: usize) {
        self.controller
            .status
            .set_input_share(self.endpoint_id, mine, total);
        // A larger share can unblock an endpoint that backpressure paused.
        self.controller.unpark_backpressure();
    }

    fn report_input_floor(
        &self,
        unflushed: InputFloor,
        unadmitted: InputFloor,
    ) -> Option<InputFloor> {
        match self.sync {
            // The reader does not synchronize, as far as the controller
            // knows, so let it go ahead alone.
            None | Some(FloorSync::Local) => Some(unadmitted),
            Some(FloorSync::Coordinated) => {
                // A host's floor never goes down, so keep the highest one.
                // Otherwise, a report that the reader computed before a
                // higher one, but that arrives after it, would lower the
                // floor, and nothing might report it again.
                self.controller.input_floors.send_if_modified(|floors| {
                    match floors.floors.get(&self.endpoint_name) {
                        Some(current) if *current >= unflushed => false,
                        _ => {
                            floors.floors.insert(self.endpoint_name.clone(), unflushed);
                            true
                        }
                    }
                });
                None
            }
        }
    }

    fn set_held(&self, held: BufferSize) {
        self.controller.status.set_held(
            self.endpoint_id,
            held,
            &self.controller.backpressure_thread_unparker,
        );
    }

    fn update_connector_health(&self, health: ConnectorHealth) {
        self.controller
            .update_input_connector_health(self.endpoint_id, health);
    }
}

/// The controller side of a transport output endpoint, handed to
/// [`OutputEndpoint::connect`].
///
/// Holds a weak reference, since the endpoint may call it from a transport
/// thread after the controller is gone.
struct OutputCallbacks {
    controller: Weak<ControllerInner>,
    endpoint_id: EndpointId,
    endpoint_name: String,
}

impl OutputEndpointCallbacks for OutputCallbacks {
    fn error(&self, fatal: bool, error: AnyError, tag: Option<&'static str>) {
        if let Some(controller) = self.controller.upgrade() {
            controller.output_transport_error(
                self.endpoint_id,
                &self.endpoint_name,
                fatal,
                error,
                tag,
            );
        }
    }

    fn update_connector_health(&self, health: ConnectorHealth) {
        if let Some(controller) = self.controller.upgrade() {
            controller.update_output_connector_health(self.endpoint_id, health);
        }
    }

    fn set_custom_metrics(&self, metrics: Arc<dyn ConnectorMetrics>) {
        if let Some(controller) = self.controller.upgrade() {
            controller
                .status
                .set_output_custom_metrics(self.endpoint_id, metrics);
        }
    }

    fn last_replay_transaction(&self) -> Option<u64> {
        self.controller
            .upgrade()
            .and_then(|controller| controller.last_replay_transaction_id())
            .map(|tid| tid as u64)
    }

    fn transmitted(&self, num_bytes: usize, num_records: usize) {
        if let Some(controller) = self.controller.upgrade() {
            controller
                .status
                .output_buffer(self.endpoint_id, num_bytes, num_records);
        }
    }

    fn total_transmitted(&self) -> Option<TransmittedTotals> {
        let controller = self.controller.upgrade()?;
        let outputs = controller.status.output_status();
        Some(outputs.get(&self.endpoint_id)?.transmitted_totals())
    }
}

/// The encoder of an output connector that runs in a process of its own: the process
/// encodes, so the pipeline encodes nothing, and the batches reach the consumer empty.
struct UnencodedOutput {
    /// The endpoint's consumer.
    consumer: Box<dyn OutputConsumer>,
}

impl Encoder for UnencodedOutput {
    fn consumer(&mut self) -> &mut dyn OutputConsumer {
        self.consumer.as_mut()
    }

    fn encode(&mut self, _batch: Arc<dyn SerBatchReader>) -> Result<(), AnyError> {
        Ok(())
    }
}

/// An output probe inserted between the encoder and the output transport
/// endpoint to track stats.
struct OutputProbe {
    endpoint_id: EndpointId,
    endpoint_name: String,
    endpoint: Box<dyn OutputEndpoint>,
    controller: Arc<ControllerInner>,
}

impl OutputProbe {
    pub fn new(
        endpoint_id: EndpointId,
        endpoint_name: &str,
        endpoint: Box<dyn OutputEndpoint>,
        controller: Arc<ControllerInner>,
    ) -> Self {
        Self {
            endpoint_id,
            endpoint_name: endpoint_name.to_owned(),
            endpoint,
            controller,
        }
    }

    /// Reports an error from the endpoint, unless the pipeline is shutting
    /// down.  An endpoint that a shutdown cuts short fails its current
    /// batch, which is not an endpoint fault: see `push_batch_to_encoder`.
    fn endpoint_error(&self, error: AnyError, tag: &str) {
        if self.controller.shutdown_token().is_cancelled() {
            debug!(
                "{}: endpoint gave up on the shutdown: {error}",
                self.endpoint_name
            );
        } else {
            self.controller.output_transport_error(
                self.endpoint_id,
                &self.endpoint_name,
                false,
                error,
                Some(tag),
            );
        }
    }
}

impl OutputConsumer for OutputProbe {
    fn max_buffer_size_bytes(&self) -> usize {
        self.endpoint.max_buffer_size_bytes()
    }

    fn batch_start(&mut self, step: Step, batch_type: OutputBatchType) {
        self.endpoint
            .batch_start(step, batch_type)
            .unwrap_or_else(|e| {
                self.endpoint_error(e, "outprobe_batch_start");
            })
    }

    fn steps_processed(&mut self, count: Step) {
        self.endpoint.steps_processed(count);
    }

    fn push_buffer(&mut self, buffer: &[u8], num_records: usize) {
        let num_bytes = buffer.len();

        match self.endpoint.push_buffer(buffer) {
            Ok(()) => {
                self.controller
                    .status
                    .output_buffer(self.endpoint_id, num_bytes, num_records);
            }
            Err(error) => {
                self.endpoint_error(error, "outprobe_push_buf");
            }
        }
    }

    fn push_key(
        &mut self,
        key: Option<&[u8]>,
        val: Option<&[u8]>,
        headers: &[(&str, Option<&[u8]>)],
        num_records: usize,
    ) {
        let num_bytes =
            key.map(|k| k.len()).unwrap_or_default() + val.map(|v| v.len()).unwrap_or_default();

        match self.endpoint.push_key(key, val, headers) {
            Ok(()) => {
                self.controller
                    .status
                    .output_buffer(self.endpoint_id, num_bytes, num_records);
            }
            Err(error) => {
                self.endpoint_error(error, "outprobe_push_key");
            }
        }
    }

    fn batch_end(&mut self) {
        self.endpoint.batch_end().unwrap_or_else(|e| {
            self.endpoint_error(e, "outprobe_batch_end");
        })
    }

    fn memory(&self) -> usize {
        self.endpoint.memory()
    }
}

/// An in-progress checkpoint.
///
/// Checkpoints proceed in three phases:
///
/// 1. Initial phase, in [RunningCheckpoint::start].  This does everything that
///    needs to block the pipeline execution.  It writes the checkpoint data to
///    storage but it does not wait for it to become stable on storage.
///
/// 2. Background phase.  This runs in a separate [CheckpointThread].
///    [RunningCheckpoint::Waiting] waits to receive the result.
///
/// 3. Finalization phase, in [RunningCheckpoint::finish].  This also blocks
///    pipeline execution but there isn't much to do so it should not be for
///    long.
enum RunningCheckpoint {
    Error(ControllerError),
    Waiting(
        JoinHandle<()>,
        oneshot::Receiver<Result<Checkpoint, ControllerError>>,
    ),
    Done,
}

impl RunningCheckpoint {
    /// Starts checkpointing `circuit`, and returns a [RunningCheckpoint].  The
    /// caller should use [RunningCheckpoint::poll] to find out the result,
    /// which can be available immediately (e.g. if the checkpoint fails as soon
    /// as it starts) or after a long time (e.g. if it takes a long time to
    /// write out the checkpoint).
    ///
    /// This function can take a long time to run.  It calls into all the
    /// operators to checkpoint their state.
    fn start(circuit: &mut CircuitThread) -> Self {
        Span::new("fg-checkpoint")
            .in_scope(|| Self::start_inner(circuit))
            .unwrap_or_else(Self::Error)
    }

    fn start_inner(circuit: &mut CircuitThread) -> Result<Self, ControllerError> {
        // Check that we already said that the checkpoint is in progress.
        debug_assert_eq!(
            *circuit.checkpoint_sender.borrow(),
            Some(CheckpointCoordination::InProgress)
        );

        // Build both connector maps before the pipeline configuration, so that
        // neither status lock is held while the other is taken.

        // Replace the input connector configuration in the pipeline
        // configuration by the current inputs.  (HTTP input connectors might
        // have been added or removed.)
        let (inputs, input_statistics) = circuit.controller.checkpoint_inputs();
        #[cfg(any(test, feature = "testing"))]
        if let Some(hook) = circuit
            .controller
            .checkpoint_snapshot_hook
            .lock()
            .unwrap()
            .take()
        {
            hook();
        }

        let outputs = circuit.controller.checkpoint_outputs();

        let config = PipelineConfig {
            inputs,
            outputs,
            ..circuit.controller.status.pipeline_config.clone()
        };

        // Removal need not trigger an input step that prunes stale metadata.
        // Use this checkpoint's input snapshot, not a second live-status read:
        // removal between the two would retain config but lose its seek cursor.
        let input_metadata = circuit
            .input_metadata
            .iter()
            .filter(|(name, _)| config.inputs.contains_key(name.as_str()))
            .map(|(name, resume)| {
                (
                    name.clone(),
                    resume.as_ref().unwrap().seek().unwrap().clone(),
                )
            })
            .collect();
        let processed_records = circuit
            .controller
            .status
            .global_metrics
            .num_total_processed_records();
        let initial_start_time = circuit.controller.status.global_metrics.initial_start_time;
        // Ask the output endpoints to record what they have transmitted once
        // they catch up with this checkpoint. `CheckpointThread` waits for
        // them and collects the readings.
        circuit
            .controller
            .status
            .arm_output_checkpoint(processed_records);

        let output_statistics = circuit.controller.checkpoint_output_statistics();
        let written_before = WRITE_BLOCKS_BYTES.sum();
        let start_checkpoint = Instant::now();
        // One checkpoint satisfies all the pending requests.  The newest
        // coordinator request names the multihost checkpoint.
        let multihost_uuid = circuit
            .checkpoint_requests
            .iter()
            .rev()
            .find_map(|request| match request {
                CheckpointRequest::CheckpointCommand(multihost_uuid, _) => *multihost_uuid,
                _ => None,
            });
        let committer =
            circuit
                .circuit
                .prepare_checkpoint(circuit.step, processed_records, multihost_uuid)?;
        let checkpoint = Checkpoint {
            circuit: None,
            step: circuit.step,
            config,
            processed_records,
            transaction_number: circuit.controller.get_transaction_number(),
            initial_start_time,
            input_metadata: CheckpointOffsets(input_metadata),
            input_statistics,
            output_statistics,
            input_distribution: circuit.controller.input_distribution.clone(),
            output_assignment: circuit.controller.output_assignment_for_checkpoint(),
            view_integrals: circuit.controller.view_integrals,
            runtime_version: Some(runtime_version().to_string()),
        };
        Span::new("blocking")
            .with_category("Checkpoint")
            .with_start(start_checkpoint)
            .with_tooltip(|| {
                String::from("Time during which checkpointing blocked pipeline execution")
            })
            .record();
        let delay = start_checkpoint.elapsed();

        let (sender, receiver) = oneshot::channel();
        let thread = CheckpointThread {
            status: circuit.controller.status.clone(),
            shutdown: circuit.controller.shutdown_token().clone(),
            checkpoint,
            committer,
            written_before,
            start_checkpoint,
            delay,
        };
        let unparker = circuit.parker.unparker().clone();
        #[cfg(any(test, feature = "testing"))]
        let controller = circuit.controller.clone();
        let join_handle = std::thread::Builder::new()
            .name(String::from("feldera-checkpoint"))
            .spawn(move || {
                let result = Span::new("bg-checkpoint").in_scope(|| thread.run());
                #[cfg(any(test, feature = "testing"))]
                if let Some(hook) = controller.checkpoint_result_hook.lock().unwrap().take() {
                    hook(&result);
                }
                let _ = sender.send(result);
                unparker.unpark();
            })
            .unwrap();
        Ok(Self::Waiting(join_handle, receiver))
    }

    fn finish(
        checkpoint: Checkpoint,
        circuit: &mut CircuitThread,
    ) -> Result<Checkpoint, ControllerError> {
        let multihost = circuit
            .controller
            .status
            .pipeline_config
            .multihost
            .is_some();
        let keep = circuit.synced_checkpoints();
        if let Err(error) = circuit.circuit.gc_checkpoint(keep, multihost) {
            error!("error removing old checkpoints: {error}");
        }

        if let Some(ft) = &mut circuit.ft
            && let Err(error) = ft.checkpointed(checkpoint.step)
        {
            warn!("Error truncating journal following checkpoint ({error})");
        }
        Ok(checkpoint)
    }

    /// Polls the checkpoint to see if it's finished.  Returns:
    ///
    /// - `None`, if the checkpoint is not finished.
    ///
    /// - `Some(Ok(checkpoint))` if the checkpoint finished successfully.
    ///
    /// - `Some(Err(error))` if the checkpoint failed.
    fn poll(&mut self, circuit: &mut CircuitThread) -> Option<Result<Checkpoint, ControllerError>> {
        match replace(self, Self::Done) {
            Self::Error(error) => Some(Err(error)),
            Self::Waiting(join_handle, mut receiver) => match receiver.try_recv() {
                Ok(result) => {
                    join_handle.join().unwrap();
                    Some(result.and_then(|checkpoint| {
                        Span::new("end-checkpoint").in_scope(|| Self::finish(checkpoint, circuit))
                    }))
                }
                Err(TryRecvError::Empty) => {
                    *self = Self::Waiting(join_handle, receiver);
                    None
                }
                Err(TryRecvError::Closed) => unreachable!(
                    "RunningCheckpoint::Waiting should have been replaced by RunningCheckpoint::Done"
                ),
            },
            Self::Done => unreachable!("already reported final status"),
        }
    }
}

/// Waits for the circuit thread to exit.  Logs a message if the wait is long,
/// because a slow checkpoint or a large state can make stop slow.
fn wait_for_circuit_stop<T>(handle: JoinHandle<T>) -> thread::Result<T> {
    let mut long_wait = LongOperationWarning::new(Duration::from_secs(10));
    while !handle.is_finished() {
        sleep(Duration::from_millis(10));
        long_wait.check(|elapsed| {
            info!(
                "pipeline stop: waiting for the circuit to stop after {} seconds",
                elapsed.as_secs()
            )
        });
    }
    if long_wait.elapsed() >= Duration::from_secs(10) {
        info!(
            "pipeline stop: circuit stopped after {} seconds",
            long_wait.elapsed().as_secs()
        );
    }
    handle.join()
}

/// A test hook that takes the result of a checkpoint's background phase.
#[cfg(any(test, feature = "testing"))]
type CheckpointResultHook = Box<dyn FnOnce(&Result<Checkpoint, ControllerError>) + Send>;

struct CheckpointThread {
    checkpoint: Checkpoint,
    status: Arc<ControllerStatus>,
    /// [ControllerInner::shutdown_token], which ends the wait for the output.
    shutdown: CancellationToken,
    committer: Box<dyn CheckpointCommitter>,
    written_before: u64,
    start_checkpoint: Instant,
    delay: Duration,
}

impl CheckpointThread {
    /// Waits until the output connectors have transmitted the output of the
    /// first `threshold` records that the pipeline ingested.
    ///
    /// # Errors
    ///
    /// [ControllerError::ControllerExit], if `shutdown` is cancelled first.
    /// The connectors then give up the output that they have not transmitted
    /// (see `OutputEndpoint`), so the wait cannot end, and a checkpoint
    /// published without that output loses it on a restart (issue #8218).
    fn wait_for_output(
        status: &ControllerStatus,
        threshold: u64,
        shutdown: &CancellationToken,
    ) -> Result<(), ControllerError> {
        // Wait to complete outputs for all the records processed at the time
        // the checkpoint started.
        let mut long_wait = LongOperationWarning::new(Duration::from_secs(10));
        loop {
            // Read the token before the count, so that output that an endpoint
            // counted before the stop does not cancel the checkpoint.
            let stopped = shutdown.is_cancelled();
            let completed = status.num_total_completed_records();
            if completed >= threshold {
                if long_wait.elapsed() > Duration::from_secs(10) {
                    info!(
                        "Checkpoint unblocked after {} seconds",
                        long_wait.elapsed().as_secs()
                    );
                }
                break;
            }
            // After the count: the stop does not cancel a checkpoint whose
            // output is all transmitted.
            if stopped {
                info!(
                    "Checkpoint cancelled: the pipeline stopped before the output connectors transmitted all the output of the {threshold} records that the checkpoint covers ({completed} records are complete). The checkpoint is not published; the last published checkpoint, if there is one, stays the one that a restart uses."
                );
                return Err(ControllerError::ControllerExit);
            }
            let processed = status.num_total_processed_records();
            sleep(Duration::from_millis(100));
            long_wait.check(|elapsed| {
                if processed < threshold {
                    // The circuit is still computing on the inputs.
                    info!(
                        "Cannot complete checkpoint until all {threshold} records ingested before the checkpoint started have been processed and the derived outputs have been transmitted to output connectors. After {} seconds, only {processed} records have been processed. Continuing to wait for completion...",
                        elapsed.as_secs()
                    );
                } else {
                    // Computation is complete; we're waiting for the outputs to be transmitted.
                    let pending_output_descr = status.pending_output_records().iter().filter_map(|(endpoint_name, (queued_records, queued_batches, buffered_records))| {
                        if *queued_records > 0 || *buffered_records > 0 {
                            let queued_descr = if *queued_records > 0 {
                                format!("{queued_records} queued records in {queued_batches} batches")
                            } else {
                                String::new()
                            };
                            let buffered_descr = if *buffered_records > 0 {
                                format!("{buffered_records} buffered records")
                            } else {
                                String::new()
                            };
                            Some(format!("{endpoint_name}: {}", [queued_descr, buffered_descr].join(" and ")))
                        } else {
                            None
                        }
                    }).collect::<Vec<_>>().join("; ");

                    info!(
                        "Cannot complete checkpoint until all {threshold} records ingested before the checkpoint started have been processed and the derived outputs have been transmitted to output connectors. After {} seconds, all ingested records have been processed, but not all outputs have been transmitted. The following outputs are still being processed by output connectors: {pending_output_descr}. Continuing to wait for completion...",
                        elapsed.as_secs()
                    );
                }
            });
        }
        Ok(())
    }

    fn run(mut self) -> Result<Checkpoint, ControllerError> {
        // Commit all the operator checkpoints to stable storage.
        let publisher = self.committer.commit()?;
        let bytes_written = WRITE_BLOCKS_BYTES.sum() - self.written_before;

        Self::wait_for_output(
            &self.status,
            self.checkpoint.processed_records,
            &self.shutdown,
        )?;

        // Every endpoint has now transmitted the output this checkpoint covers
        // and recorded what that came to. Those readings are the endpoint
        // statistics the checkpoint stores: taken by the endpoint itself at
        // the moment it caught up, they neither miss what it was still
        // transmitting when the checkpoint started nor count what it went on
        // to transmit afterwards.
        for (endpoint_name, transmitted) in self.status.take_output_checkpoint_totals() {
            if let Some(metrics) = self.checkpoint.output_statistics.get_mut(&endpoint_name) {
                metrics.transmitted_records = transmitted.records;
                metrics.transmitted_bytes = transmitted.bytes;
            }
        }

        // Finalize the checkpoint on storage. [CheckpointPublisher::metadata]
        // reports the circuit's metadata before publication, so that the
        // state stored with the checkpoint can record it.
        let publisher_uuid = publisher.metadata().uuid;
        self.checkpoint.circuit = Some(publisher.metadata().clone());
        publisher.publish(&self.checkpoint)?;

        // Record statistics.
        Span::new("runtime")
            .with_category("Checkpoint")
            .with_tooltip(|| format!("Wrote {} checkpoint", HumanBytes::from(bytes_written)))
            .with_start(self.start_checkpoint)
            .record();
        CHECKPOINT_RUNTIME.record_elapsed(self.start_checkpoint);
        CHECKPOINT_DELAY.record(self.delay.as_micros());
        CHECKPOINT_WRITTEN_MEGABYTES.record(bytes_written / 1_000_000);
        CHECKPOINT_PROCESSED_RECORDS.store(self.checkpoint.processed_records, Ordering::Relaxed);

        // Tell the user about a slow checkpoint.  Fast checkpoints log nothing.
        let elapsed = self.start_checkpoint.elapsed();
        if elapsed >= Duration::from_secs(10) {
            info!(
                "checkpoint {} completed in {} seconds ({} written, pipeline blocked for {} seconds)",
                publisher_uuid,
                elapsed.as_secs(),
                HumanBytes::from(bytes_written),
                self.delay.as_secs()
            );
        }

        Ok(self.checkpoint)
    }
}

#[cfg(test)]
mod output_buffer_tests {
    use super::{OutputBuffer, ProcessedRecords};

    #[test]
    fn empty_delta_keeps_unbuffered_counts() {
        let mut buffer = OutputBuffer::new("out");
        let snapshot = ProcessedRecords {
            total_processed_input_records: 17,
            total_processed_steps: 3,
        };
        buffer.record_unbuffered(Some(snapshot));
        buffer.record_unbuffered(None);
        buffer.insert(None, 4, 2, None);

        assert!(buffer.is_empty());
        let counts = buffer.buffered_processed_records;
        assert_eq!(
            (
                counts.total_processed_input_records,
                counts.total_processed_steps
            ),
            (17, 3)
        );
    }
}

#[cfg(test)]
mod controller_init_tests {
    use super::{ControllerBuilder, ControllerInit};
    use crate::ControllerError;
    use feldera_adapterlib::errors::controller::ConfigError;
    use feldera_types::config::{
        DevTweaks, InputEndpointConfig, PipelineConfig, ResourceConfig, RuntimeConfig,
    };
    use feldera_types::pipeline_diff::PipelineDiff;
    use feldera_types::size::ConfigSize;
    use serde_json::json;
    use std::{borrow::Cow, collections::BTreeMap};

    /// A part reaches its leader by the leader's host URL, so a list with a URL for each host
    /// passes, and a list that is short or long fails.
    #[test]
    fn check_host_urls() {
        let urls = |n| vec!["http://h/".to_string(); n];
        assert!(super::check_host_urls(&urls(3), 3).is_ok());
        for n in [2, 4] {
            let error = super::check_host_urls(&urls(n), 3).unwrap_err().to_string();
            assert!(
                error.contains(&format!("{n} host URLs for 3 hosts")),
                "{error}"
            );
        }
    }

    /// A stream moves if both maps have it, on different hosts.  A stream that only one of them
    /// has, because it is new or gone, does not move.
    #[test]
    fn moved_output_streams() {
        let recorded = BTreeMap::from([
            ("same".to_string(), 0),
            ("moved".to_string(), 0),
            ("gone".to_string(), 1),
        ]);
        let assigned = BTreeMap::from([
            ("same".to_string(), 0),
            ("moved".to_string(), 1),
            ("new".to_string(), 0),
        ]);
        let moved: Vec<_> = super::moved_output_streams(&recorded, &assigned).collect();
        assert_eq!(moved, [("moved", 0, 1)]);
    }

    fn pipeline_config(global: RuntimeConfig) -> PipelineConfig {
        PipelineConfig {
            global,
            multihost: None,
            name: None,
            given_name: None,
            storage_config: None,
            secrets_dir: None,
            inputs: Default::default(),
            outputs: Default::default(),
            program_ir: None,
        }
    }

    /// Exchange TLS for a pipeline, from a new CA.
    fn peer_tls() -> feldera_mtls::PipelinePeerTls {
        use rcgen::{
            BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
            SanType,
        };
        use rustls::pki_types::PrivatePkcs8KeyDer;

        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);

        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::default();
        let uri = feldera_mtls::pipeline_certificate_uri(uuid::Uuid::from_u128(1));
        params.subject_alt_names = vec![SanType::URI(uri.as_str().try_into().unwrap())];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let leaf = params.signed_by(&key, &issuer).unwrap();
        feldera_mtls::PipelinePeerTls::from_chain(
            vec![leaf.der().clone(), ca_cert.der().clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap()
    }

    /// Opening a controller passes the builder's exchange TLS on to the
    /// circuit.  Opening from a given checkpoint needs storage, but it shares
    /// `ControllerBuilder::finish` with these.
    #[test]
    fn open_passes_exchange_tls() {
        let open_storage: crate::engine::OpenStorageFn = std::sync::Arc::new(|_| Ok(None));
        let config = pipeline_config(RuntimeConfig {
            workers: 1,
            ..Default::default()
        });
        let opens: [fn(ControllerBuilder) -> Result<ControllerInit, ControllerError>; 2] = [
            ControllerBuilder::open_without_checkpoint,
            ControllerBuilder::open_latest_checkpoint,
        ];
        for open in opens {
            let builder = ControllerBuilder::new(&config, &open_storage)
                .unwrap()
                .with_exchange_tls(Some(peer_tls()));
            let init = open(builder).unwrap();
            assert!(init.circuit_params.exchange_tls.is_some());
        }
    }

    /// `circuit_config` must reject an explicit `datafusion_memory`
    /// that meets or exceeds the pipeline's RSS budget — otherwise the
    /// DBSP circuit would be carved down to zero.
    #[test]
    fn circuit_config_rejects_datafusion_memory_equal_to_rss() {
        let config = pipeline_config(RuntimeConfig {
            workers: 1,
            max_rss: Some(ConfigSize::from_mb(2_000)),
            datafusion_memory: Some(ConfigSize::from_mb(2_000)),
            ..Default::default()
        });
        let result = ControllerInit::circuit_params(None, &config, None);
        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("config with df==max_rss should fail"),
        };
        match err {
            ControllerError::Config { config_error } => match *config_error {
                ConfigError::DatafusionMemoryExceedsBudget {
                    datafusion_memory,
                    max_rss,
                } => {
                    assert_eq!(datafusion_memory, ConfigSize::from_mb(2_000));
                    assert_eq!(max_rss, ConfigSize::from_mb(2_000));
                }
                other => panic!("expected DatafusionMemoryExceedsBudget, got {other:?}"),
            },
            other => panic!("expected ControllerError::Config, got {other:?}"),
        }
    }

    /// A merge threshold past its bound is rejected before the circuit is
    /// built, naming the field.
    #[test]
    fn circuit_config_rejects_a_merge_threshold_past_its_bound() {
        let config = pipeline_config(RuntimeConfig {
            workers: 1,
            dev_tweaks: DevTweaks {
                accumulator_merge_threshold_batches: Some(16),
                ..Default::default()
            },
            ..Default::default()
        });
        let err = match ControllerInit::circuit_params(None, &config, None) {
            Err(e) => e,
            Ok(_) => panic!("a threshold of 16 must be rejected"),
        };
        match err {
            ControllerError::Config { config_error } => match *config_error {
                ConfigError::InvalidDevTweaks { error } => {
                    assert!(
                        error.contains("accumulator_merge_threshold_batches"),
                        "{error}"
                    );
                }
                other => panic!("expected InvalidDevTweaks, got {other:?}"),
            },
            other => panic!("expected ControllerError::Config, got {other:?}"),
        }
    }

    /// The circuit gets the full budget and reserves DataFusion's share, even
    /// when only `datafusion_memory` is set.
    #[test]
    fn circuit_config_reserves_datafusion_memory() {
        let cases = [
            (
                Some(10_000),
                Some(2_000),
                Some(10_000_000_000),
                2_000_000_000,
            ),
            (None, Some(2_000), None, 2_000_000_000),
            (Some(10_000), None, Some(10_000_000_000), 500_000_000),
            (None, None, None, 0),
        ];
        for (max_rss_mb, datafusion_memory_mb, max_rss_bytes, reserved_memory_bytes) in cases {
            let config = pipeline_config(RuntimeConfig {
                workers: 1,
                max_rss: max_rss_mb.map(ConfigSize::from_mb),
                datafusion_memory: datafusion_memory_mb.map(ConfigSize::from_mb),
                ..Default::default()
            });
            let circuit_config = ControllerInit::circuit_params(None, &config, None).unwrap();
            assert_eq!(circuit_config.max_rss_bytes, max_rss_bytes);
            assert_eq!(circuit_config.reserved_memory_bytes, reserved_memory_bytes);
        }
    }

    /// `df > rss` must also error; the resolver doesn't silently shrink
    /// the user's explicit value.
    #[test]
    fn circuit_config_rejects_datafusion_memory_above_rss() {
        let config = pipeline_config(RuntimeConfig {
            workers: 1,
            max_rss: Some(ConfigSize::from_mb(1_000)),
            datafusion_memory: Some(ConfigSize::from_mb(4_000)),
            ..Default::default()
        });
        let result = ControllerInit::circuit_params(None, &config, None);
        assert!(matches!(
            result,
            Err(ControllerError::Config { config_error })
                if matches!(
                    *config_error,
                    ConfigError::DatafusionMemoryExceedsBudget { .. },
            ),
        ));
    }

    /// The budget is the smaller of `max_rss` and `memory_max`, so a
    /// `datafusion_memory` below `max_rss` but not below `memory_max` fails.
    #[test]
    fn circuit_config_checks_datafusion_memory_against_memory_max() {
        let config = pipeline_config(RuntimeConfig {
            workers: 1,
            max_rss: Some(ConfigSize::from_mb(10_000)),
            resources: ResourceConfig {
                memory_max: Some(ConfigSize::from_mb(8_000)),
                ..Default::default()
            },
            datafusion_memory: Some(ConfigSize::from_mb(9_000)),
            ..Default::default()
        });
        let result = ControllerInit::circuit_params(None, &config, None);
        assert!(matches!(
            result,
            Err(ControllerError::Config { config_error })
                if matches!(
                    *config_error,
                    ConfigError::DatafusionMemoryExceedsBudget { max_rss, .. }
                        if max_rss == ConfigSize::from_mb(8_000),
            ),
        ));
    }

    #[test]
    fn checkpoint_inputs_adopt_replay_safe_config() {
        let mut checkpoint_inputs = BTreeMap::new();
        checkpoint_inputs.insert(
            Cow::Borrowed("test_input.connector"),
            input_config(json!({"name": "empty_input"}), 100),
        );

        let mut new_inputs = BTreeMap::new();
        new_inputs.insert(
            Cow::Borrowed("test_input.connector"),
            input_config(json!({"name": "empty_input"}), 200),
        );

        let merged = ControllerInit::checkpoint_inputs_with_replay_safe_config(
            checkpoint_inputs,
            &new_inputs,
        );
        let connector_config = &merged["test_input.connector"].connector_config;

        assert_eq!(connector_config.max_queued_records, 200);
        assert_eq!(
            connector_config.max_queued_size,
            Some(ConfigSize::from_bytes(400))
        );
        assert_eq!(connector_config.max_batch_size, Some(201));
        assert_eq!(connector_config.max_worker_batch_size, Some(202));
    }

    #[test]
    fn checkpoint_http_input_replay_uses_pre_transfer_config() {
        let mut checkpoint_inputs = BTreeMap::new();
        checkpoint_inputs.insert(
            Cow::Borrowed("test_input.connector"),
            input_config(
                json!({
                    "name": "http_input",
                    "config": {"name": "test_input.connector"}
                }),
                100,
            ),
        );

        let mut config_inputs = BTreeMap::new();
        config_inputs.insert(
            Cow::Borrowed("test_input.connector"),
            input_config(
                json!({
                    "name": "http_input",
                    "config": {"name": "test_input.connector"}
                }),
                200,
            ),
        );

        let merged = ControllerInit::inputs_for_checkpoint_replay(
            config_inputs,
            checkpoint_inputs,
            &PipelineDiff::new_with_program_diff(Default::default()),
        );
        let connector_config = &merged["test_input.connector"].connector_config;

        assert!(connector_config.transport.is_http_input());
        assert_eq!(connector_config.max_queued_records, 200);
        assert_eq!(
            connector_config.max_queued_size,
            Some(ConfigSize::from_bytes(400))
        );
        assert_eq!(connector_config.max_batch_size, Some(201));
        assert_eq!(connector_config.max_worker_batch_size, Some(202));
    }

    fn input_config(transport: serde_json::Value, max_queued_records: u64) -> InputEndpointConfig {
        serde_json::from_value(json!({
            "stream": "test_input",
            "transport": transport,
            "max_queued_records": max_queued_records,
            "max_queued_bytes": max_queued_records * 2,
            "max_batch_size": max_queued_records + 1,
            "max_worker_batch_size": max_queued_records + 2,
        }))
        .unwrap()
    }
}

#[cfg(test)]
mod all_hosts_transaction_tests {
    use std::collections::{HashMap, HashSet};

    use feldera_types::coordination::{
        StepAction, StepInputs, StepRequest, TransactionCoordination,
    };

    use super::TransactionInfo;

    fn names(names: &[&str]) -> HashSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    /// A multihost host reports a request that every host makes, and after
    /// the connector commits, reports that it finished until the transaction
    /// commits.
    #[test]
    fn host_reports_all_hosts_requests() {
        let (sender, receiver) = tokio::sync::watch::channel(TransactionCoordination::default());
        let mut info = TransactionInfo::new(true, sender);

        info.start_transaction_from_connector("d", Some("snapshot-0"), true)
            .unwrap();
        info.start_transaction_from_connector("x", None, false)
            .unwrap();
        info.update_transaction_status();
        let status = receiver.borrow().clone();
        assert_eq!(status.requests.len(), 2);
        assert_eq!(status.all_hosts, names(&["d"]));
        assert!(status.all_hosts_done.is_empty());

        // The host reports the coordinator's id for the transaction in which
        // it finished `d`, which counts `d` in.
        info.start_transaction_from_api().unwrap();
        info.set_coordinator_transaction(
            &StepRequest::new(0, StepAction::Idle, StepInputs::All)
                .with_transaction_members(names(&["d", "x"]).into_iter().collect())
                .with_transaction_id(Some(7)),
        );
        info.commit_transaction_from_connector("d").unwrap();
        info.commit_transaction_from_connector("x").unwrap();
        info.update_transaction_status();
        let status = receiver.borrow().clone();
        assert!(status.requests.is_empty());
        assert!(status.all_hosts.is_empty());
        assert_eq!(
            status.all_hosts_done,
            HashMap::from([("d".to_string(), Some(7))])
        );

        // The transaction starts committing.
        info.clear_initiators();
        assert!(receiver.borrow().all_hosts_done.is_empty());
    }

    /// A connector that stops before the coordinator counts it in a
    /// transaction is reported without an id, which keeps counting until the
    /// coordinator counts the connector in a transaction: across commits of
    /// transactions without it, and in particular across the commit of the
    /// transaction that was open when it stopped.  Then the report gets that
    /// transaction's id, and that transaction's commit clears it.
    #[test]
    fn stopped_connector_report_waits_to_be_counted() {
        let (sender, receiver) = tokio::sync::watch::channel(TransactionCoordination::default());
        let mut info = TransactionInfo::new(true, sender);
        let request = |members: &[&str], id| {
            StepRequest::new(0, StepAction::Idle, StepInputs::All)
                .with_transaction_members(names(members).into_iter().collect())
                .with_transaction_id(id)
        };
        let done = |id| HashMap::from([("d".to_string(), id)]);

        // Transaction 5 is open without `d` when `d` makes its request, and
        // `d` stops before the coordinator counts it in.
        info.start_transaction_from_api().unwrap();
        info.set_coordinator_transaction(&request(&["x"], Some(5)));
        info.start_transaction_from_connector("d", Some("snapshot-0"), true)
            .unwrap();
        info.commit_transaction_from_connector("d").unwrap();
        info.update_transaction_status();
        assert_eq!(receiver.borrow().all_hosts_done, done(None));

        // Transaction 5 commits without `d`.  The report stays.
        info.set_coordinator_transaction(&request(&[], None));
        info.clear_initiators();
        assert_eq!(receiver.borrow().all_hosts_done, done(None));

        // A transaction that does not count `d` in leaves the report alone.
        info.start_transaction_from_api().unwrap();
        info.set_coordinator_transaction(&request(&["x"], Some(6)));
        assert_eq!(receiver.borrow().all_hosts_done, done(None));

        // Once the coordinator counts `d` in, the report has that
        // transaction's id, and its commit clears the report.
        info.set_coordinator_transaction(&request(&["d"], Some(6)));
        assert_eq!(receiver.borrow().all_hosts_done, done(Some(6)));
        info.set_coordinator_transaction(&request(&["d"], Some(7)));
        assert_eq!(receiver.borrow().all_hosts_done, done(Some(6)));
        info.clear_initiators();
        assert!(receiver.borrow().all_hosts_done.is_empty());
    }

    /// A connector joins the open transaction only once the coordinator counts
    /// it in, unless the coordinator does not say which connectors it counts.
    #[test]
    fn connectors_join_as_members() {
        let (sender, _receiver) = tokio::sync::watch::channel(TransactionCoordination::default());
        let mut info = TransactionInfo::new(true, sender);
        assert_eq!(info.joined_transaction("c"), Some(None));

        let id = info.start_transaction_from_api().unwrap();
        // A coordinator that predates membership says nothing about it.
        assert_eq!(info.joined_transaction("c"), Some(Some(id)));

        info.coordinator_members = Some(["a".to_string()].into());
        assert_eq!(info.joined_transaction("a"), Some(Some(id)));
        assert_eq!(info.joined_transaction("c"), Some(None));

        info.coordinator_members = Some(["a".to_string(), "c".to_string()].into());
        assert_eq!(info.joined_transaction("c"), Some(Some(id)));

        // A single-host pipeline acts on requests at once.
        let (sender, _receiver) = tokio::sync::watch::channel(TransactionCoordination::default());
        assert_eq!(
            TransactionInfo::new(false, sender).joined_transaction("c"),
            None
        );
    }
}

#[cfg(test)]
mod wait_for_circuit_stop_tests {
    use super::wait_for_circuit_stop;
    use std::thread;
    use std::time::Duration;

    /// The wait returns the thread's result, also when the thread panics.
    #[test]
    fn returns_thread_result() {
        let handle = thread::spawn(|| {
            thread::sleep(Duration::from_millis(50));
            7
        });
        assert_eq!(wait_for_circuit_stop(handle).unwrap(), 7);

        let handle = thread::spawn(|| -> u32 { panic!("circuit thread panic") });
        assert!(wait_for_circuit_stop(handle).is_err());
    }
}

#[cfg(test)]
mod local_file_uri_tests {
    use super::{SecretRedactor, refused_by, resolve_connector_config};
    use serde_json::json;

    #[test]
    fn env_value() {
        for value in [None, Some(""), Some("0"), Some("false"), Some("FALSE")] {
            assert!(!refused_by(value.map(str::to_string)), "{value:?}");
        }
        for value in ["true", "TRUE", "1", "yes", "ture"] {
            assert!(refused_by(Some(value.to_string())), "{value}");
        }
    }

    /// A secret that holds a local path fails, also when the path looks like a reference.
    #[test]
    fn refuses_local_locations_after_resolution() {
        let secrets = tempfile::tempdir().unwrap();
        let dir = secrets.path().join("kubernetes").join("t");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("uri"), "/etc").unwrap();
        std::fs::write(dir.join("ref"), "${env:a/../../etc}").unwrap();

        let check = |uri: &str, refuse: bool| {
            let config = serde_json::from_value(json!({"transport": {"name": "delta_table_output",
                "config": {"uri": uri, "mode": "append"}}}))
            .unwrap();
            resolve_connector_config(secrets.path(), "c", &config, refuse, &SecretRedactor::new())
        };
        for uri in ["${secret:kubernetes:t/uri}", "${secret:kubernetes:t/ref}"] {
            let error = check(uri, true).unwrap_err().to_string();
            assert!(
                error.contains("'uri' is on the local filesystem"),
                "{error}"
            );
            assert!(!error.contains("/etc"), "{error}");
            assert!(check(uri, false).is_ok());
        }
        assert!(check("s3://b/t", true).is_ok());
    }

    /// The token file of a Delta Sharing table fails, also when a secret holds its path.
    /// The error names the authentication methods that read no file.
    #[test]
    fn refuses_a_delta_sharing_token_file() {
        let secrets = tempfile::tempdir().unwrap();
        let dir = secrets.path().join("kubernetes").join("t");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("path"), "/run/token").unwrap();

        let check = |authentication: serde_json::Value, refuse: bool| {
            let mut transport = json!({"uri": "delta-sharing://s.c.t", "mode": "snapshot",
                "delta_sharing_endpoint": "https://sharing.example.com/api"});
            transport
                .as_object_mut()
                .unwrap()
                .extend(authentication.as_object().unwrap().clone());
            let config = serde_json::from_value(
                json!({"transport": {"name": "delta_table_input", "config": transport}}),
            )
            .unwrap();
            resolve_connector_config(secrets.path(), "c", &config, refuse, &SecretRedactor::new())
        };
        for path in ["/run/token", "${secret:kubernetes:t/path}"] {
            let token_file = json!({"delta_sharing_token_file": path});
            let error = check(token_file.clone(), true).unwrap_err().to_string();
            assert!(
                error.contains("'delta_sharing_token_file' is on the local filesystem")
                    && error.contains("use 'delta_sharing_bearer_token'"),
                "{error}"
            );
            assert!(!error.contains("/run/token"), "{error}");
            assert!(check(token_file, false).is_ok());
        }
        assert!(check(json!({"delta_sharing_bearer_token": "token"}), true).is_ok());
    }

    /// A connector with a backpressure threshold of 0 never runs, so the
    /// controller refuses to add it.
    #[test]
    fn refuses_zero_queue_limits() {
        let secrets = tempfile::tempdir().unwrap();
        let check = |extra: serde_json::Value| {
            let mut value = json!({"transport": {"name": "empty_input"}});
            value
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            let config = serde_json::from_value(value).unwrap();
            resolve_connector_config(secrets.path(), "c", &config, false, &SecretRedactor::new())
        };
        let error = check(json!({"max_queued_records": 0}))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("'max_queued_records' must be greater than 0"),
            "{error}"
        );
        let error = check(json!({"max_queued_size": "0"}))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("'max_queued_size' must be greater than 0"),
            "{error}"
        );
        assert!(check(json!({"max_queued_records": 1})).is_ok());
    }
}

#[cfg(test)]
mod commit_transaction_id_tests {
    use super::{
        ControllerError, TransactionCoordination, TransactionInfo, TransactionState,
        TransactionToCommit::{Id, Open},
    };
    use std::time::Instant;

    fn single_host() -> TransactionInfo {
        let (sender, _receiver) = tokio::sync::watch::channel(TransactionCoordination::default());
        TransactionInfo::new(false, sender)
    }

    /// Checks that a commit that names the API's transaction commits it, and
    /// that a retry of that commit succeeds and does nothing: while the
    /// transaction commits, after it commits, and after the API starts the
    /// next transaction.
    #[test]
    fn retried_commit_succeeds() {
        let mut info = single_host();
        let first = info.start_transaction_from_api().unwrap();
        assert!(info.start_commit_transaction_from_api(Id(first)).unwrap());
        assert!(!info.start_commit_transaction_from_api(Id(first)).unwrap());

        info.transaction_state = TransactionState::Committing {
            tid: first,
            start: Instant::now(),
            processed_records: 0,
        };
        info.clear_initiators();
        assert!(!info.start_commit_transaction_from_api(Id(first)).unwrap());

        info.transaction_state = TransactionState::None;
        assert!(!info.start_commit_transaction_from_api(Id(first)).unwrap());

        let second = info.start_transaction_from_api().unwrap();
        assert!(!info.start_commit_transaction_from_api(Id(first)).unwrap());
        assert!(info.start_commit_transaction_from_api(Id(second)).unwrap());

        // Only the last commit can be retried.
        assert!(matches!(
            info.start_commit_transaction_from_api(Id(first)),
            Err(ControllerError::TransactionIdMismatch { open: None, .. })
        ));
    }

    /// Checks that a commit fails if it names a transaction that the API did
    /// not start.
    #[test]
    fn commit_of_another_transaction_fails() {
        let mut info = single_host();
        assert!(matches!(
            info.start_commit_transaction_from_api(Id(1)),
            Err(ControllerError::TransactionIdMismatch {
                requested: 1,
                open: None
            })
        ));

        // A connector's transaction, which the API did not join.
        info.start_transaction_from_connector("c", None, false)
            .unwrap();
        let connector = info.initiators.transaction_id.unwrap();
        assert!(matches!(
            info.start_commit_transaction_from_api(Id(connector)),
            Err(ControllerError::TransactionIdMismatch { open: None, .. })
        ));

        let api = info.start_transaction_from_api().unwrap();
        assert_eq!(api, connector);
        assert!(matches!(
            info.start_commit_transaction_from_api(Id(api + 1)),
            Err(ControllerError::TransactionIdMismatch { open: Some(open), .. }) if open == api
        ));
        assert!(matches!(
            info.start_commit_transaction_from_api(Id(0)),
            Err(ControllerError::TransactionIdMismatch { .. })
        ));
    }

    /// Checks that, while a connector's transaction runs after the API's
    /// transaction committed, a retry of the API's commit succeeds, and a
    /// commit of the connector's transaction fails.
    #[test]
    fn connector_transaction_running_after_api_commit() {
        let mut info = single_host();
        let api = info.start_transaction_from_api().unwrap();
        assert!(info.start_commit_transaction_from_api(Id(api)).unwrap());
        info.clear_initiators();

        info.start_transaction_from_connector("c", None, false)
            .unwrap();
        let connector = info.initiators.transaction_id.unwrap();
        info.transaction_state = TransactionState::Started {
            tid: connector,
            start: Instant::now(),
            processed_records: 0,
        };
        assert!(!info.start_commit_transaction_from_api(Id(api)).unwrap());
        assert!(matches!(
            info.start_commit_transaction_from_api(Id(connector)),
            Err(ControllerError::TransactionIdMismatch { open: None, .. })
        ));

        // The connector asked to commit, but the transaction still runs.
        info.clear_initiators();
        assert!(matches!(
            info.start_commit_transaction_from_api(Id(connector)),
            Err(ControllerError::TransactionIdMismatch { open: None, .. })
        ));
    }

    /// Checks that a commit fails if it names a transaction that
    /// `/commit_transaction` did not commit: one that a connector committed,
    /// or one that a restart lost while later transactions reused its ID.
    #[test]
    fn commit_of_unrequested_transaction_fails() {
        let mut info = single_host();
        info.start_transaction_from_connector("c", None, false)
            .unwrap();
        let connector = info.initiators.transaction_id.unwrap();
        info.transaction_state = TransactionState::Committing {
            tid: connector,
            start: Instant::now(),
            processed_records: 0,
        };
        info.clear_initiators();
        assert!(matches!(
            info.start_commit_transaction_from_api(Id(connector)),
            Err(ControllerError::TransactionIdMismatch { open: None, .. })
        ));
        info.transaction_state = TransactionState::None;
        assert!(matches!(
            info.start_commit_transaction_from_api(Id(connector)),
            Err(ControllerError::TransactionIdMismatch { open: None, .. })
        ));

        // After a restart, automatic transactions reached ID 7, so the
        // API's transaction 5 from before the restart is lost.
        let mut info = single_host();
        info.last_transaction_id = 7;
        assert!(matches!(
            info.start_commit_transaction_from_api(Id(5)),
            Err(ControllerError::TransactionIdMismatch {
                requested: 5,
                open: None
            })
        ));
    }

    /// Checks that a commit without a transaction ID needs an open API
    /// transaction.
    #[test]
    fn commit_without_id() {
        let mut info = single_host();
        assert!(matches!(
            info.start_commit_transaction_from_api(Open),
            Err(ControllerError::NoTransactionInProgress)
        ));
        info.start_transaction_from_api().unwrap();
        assert!(info.start_commit_transaction_from_api(Open).unwrap());
        assert!(matches!(
            info.start_commit_transaction_from_api(Open),
            Err(ControllerError::NoTransactionInProgress)
        ));
    }
}

/// Tests of when a connector can start a transaction on request, outside of a
/// `Queue` command.
#[cfg(test)]
mod try_start_transaction_tests {
    use super::{
        ControllerError, TransactionCoordination, TransactionInfo, TransactionPhase,
        TransactionState, TransactionToCommit::Open,
    };
    use std::time::Instant;

    fn info(is_multihost: bool) -> TransactionInfo {
        let (sender, _receiver) = tokio::sync::watch::channel(TransactionCoordination::default());
        TransactionInfo::new(is_multihost, sender)
    }

    /// Moves a single-host pipeline from an open transaction to its commit,
    /// as the step does that finds no initiator left.
    fn start_commit(info: &mut TransactionInfo) {
        info.transaction_state = TransactionState::Committing {
            tid: 1,
            start: Instant::now(),
            processed_records: 0,
        };
        info.clear_initiators();
    }

    fn try_start(info: &mut TransactionInfo, connector: &str) -> Result<(), ControllerError> {
        info.try_start_transaction_from_connector(connector, Some("window"), false)
    }

    fn refused(result: Result<(), ControllerError>) -> bool {
        matches!(result, Err(ControllerError::TransactionInProgress))
    }

    /// A connector cannot have two parts in one transaction: after it commits
    /// its part, it starts the next one only when the transaction has
    /// committed completely.
    #[test]
    fn a_connector_starts_again_after_its_transaction_commits() {
        let mut info = info(false);
        try_start(&mut info, "c").unwrap();
        assert!(refused(try_start(&mut info, "c")));

        // The API keeps the transaction open after the connector's part.
        info.start_transaction_from_api().unwrap();
        info.commit_transaction_from_connector("c").unwrap();
        assert!(refused(try_start(&mut info, "c")));

        assert!(info.start_commit_transaction_from_api(Open).unwrap());
        start_commit(&mut info);
        assert!(refused(try_start(&mut info, "c")));

        info.finish_commit();
        try_start(&mut info, "c").unwrap();
    }

    /// A connector with no part in the transaction that commits starts the
    /// next transaction at once, unlike a connector that asks at a flush.
    #[test]
    fn another_connector_starts_during_a_commit() {
        let mut info = info(false);
        try_start(&mut info, "c").unwrap();
        info.commit_transaction_from_connector("c").unwrap();
        start_commit(&mut info);

        assert!(refused(
            info.start_transaction_from_connector("flushing", None, false)
        ));
        try_start(&mut info, "d").unwrap();
        assert!(refused(try_start(&mut info, "c")));

        // The next transaction has the connector that asked during the commit.
        info.finish_commit();
        assert!(info.initiators.is_ongoing(false));
        try_start(&mut info, "c").unwrap();
    }

    /// A connector joins the transaction that the API has open.
    #[test]
    fn a_connector_joins_the_transaction_of_the_api() {
        let mut info = info(false);
        let id = info.start_transaction_from_api().unwrap();
        try_start(&mut info, "c").unwrap();
        try_start(&mut info, "d").unwrap();
        assert_eq!(info.initiators.transaction_id, Some(id));
    }

    /// In a multihost pipeline, a host only records the request, and it
    /// refuses a second part in the transaction that the coordinator has
    /// open.
    #[test]
    fn a_multihost_connector_starts_again_after_its_transaction_commits() {
        let mut info = info(true);
        try_start(&mut info, "c").unwrap();
        assert!(refused(try_start(&mut info, "c")));

        // The coordinator opens the transaction on this host.
        info.start_transaction_from_api().unwrap();
        info.commit_transaction_from_connector("c").unwrap();
        assert!(refused(try_start(&mut info, "c")));

        assert!(info.start_commit_transaction_from_api(Open).unwrap());
        start_commit(&mut info);
        assert!(refused(try_start(&mut info, "c")));

        info.finish_commit();
        try_start(&mut info, "c").unwrap();
    }

    /// A multihost connector that withdraws a request before the coordinator
    /// opens a transaction has no part in one, so it can ask again.
    #[test]
    fn a_withdrawn_multihost_request_leaves_no_part() {
        let mut info = info(true);
        try_start(&mut info, "c").unwrap();
        info.commit_transaction_from_connector("c").unwrap();
        assert_eq!(info.initiators.initiated_by_api, None::<TransactionPhase>);
        try_start(&mut info, "c").unwrap();
    }
}

#[cfg(all(test, feature = "with-kafka"))]
mod credential_registration_tests {
    use super::{input_transport_config_to_endpoint, resolve_connector_config};
    use feldera_types::config::{ConnectorConfig, TransportConfig};
    use serde_json::json;
    use std::sync::Arc;

    #[test]
    fn controller_and_transport_preserve_short_values_and_public_references() {
        for password in ["on", "1"] {
            let secrets = tempfile::tempdir().unwrap();
            let directory = secrets.path().join("kubernetes/controller-registration");
            std::fs::create_dir_all(&directory).unwrap();
            let topic = format!("controller-public-topic-{password}-2136");
            std::fs::write(directory.join(password), &topic).unwrap();
            let reference = format!("${{secret:kubernetes:controller-registration/{password}}}");
            let config: ConnectorConfig = serde_json::from_value(json!({
                "transport":{"name":"kafka_input","config":{
                    "topic":reference,"sasl.password":password,"bootstrap.servers":"127.0.0.1:1"
                }},"format":{"name":"json","config":{}}
            }))
            .unwrap();
            let original = config.clone();
            let redactor = Arc::default();
            let resolved =
                resolve_connector_config(secrets.path(), "input", &config, false, &redactor)
                    .unwrap();
            // Kafka input construction validates/stores the config without I/O.
            assert!(
                input_transport_config_to_endpoint(
                    &resolved.transport,
                    "input",
                    secrets.path(),
                    None,
                    &redactor,
                )
                .unwrap()
                .is_some()
            );
            let TransportConfig::KafkaInput(kafka) = &resolved.transport else {
                panic!("expected Kafka input");
            };
            assert_eq!(kafka.topic, topic);
            assert_eq!(kafka.kafka_options["sasl.password"], password);
            assert_eq!(config, original);
            let error = anyhow::anyhow!("mode on slot 1 topic {topic}");
            let response = crate::server::error::ErrorResponse::from_anyerror(&error);
            assert_eq!(
                response.message,
                format!("mode on slot 1 topic {reference}")
            );
        }
    }
}

#[cfg(test)]
mod process_config_tests {
    use super::resolve_connector_config;
    use feldera_types::config::ConnectorConfig;
    use feldera_types::secret_redaction::SecretRedactor;
    use serde_json::{Value, json};
    use std::path::Path;

    /// The configuration of a connector in a process of its own with `transport`.
    fn process_config(transport: Value) -> ConnectorConfig {
        serde_json::from_value(json!({"transport": transport, "process": {}})).unwrap()
    }

    /// A connector in a process of its own keeps its secret references, and its plain
    /// credentials are registered for redaction, but not the names of its references.
    #[test]
    fn a_process_connector_registers_only_its_plain_credentials() {
        let password = "process-password-8396";
        let reference = "${secret:kubernetes:kafka/key-password}";
        let config = process_config(json!({"name": "kafka_input", "config": {
            "topic": "orders",
            "sasl.password": password,
            "ssl.key.password": reference,
            "bootstrap.servers": "127.0.0.1:1"
        }}));
        let redactor = SecretRedactor::new();
        let resolved =
            resolve_connector_config(Path::new("/absent"), "input", &config, false, &redactor)
                .unwrap();
        assert_eq!(resolved, config);
        assert_eq!(
            redactor.redact(&format!("{password} for {reference}")),
            format!("[REDACTED] for {reference}")
        );
    }

    /// A connector in a process of its own with a literal local path is refused when local
    /// paths are, because a process with no address runs on the pipeline's host. A path that
    /// is a secret reference is the process's to check.
    #[test]
    fn a_process_connector_with_a_local_path_is_refused() {
        let delta = |uri: &str| {
            process_config(json!({"name": "delta_table_input", "config": {
                "uri": uri,
                "mode": "snapshot"
            }}))
        };
        let resolve = |config: &ConnectorConfig, refuse_local: bool| {
            resolve_connector_config(
                Path::new("/absent"),
                "input",
                config,
                refuse_local,
                &SecretRedactor::new(),
            )
        };
        let local = delta("file:///tmp/orders");
        assert_eq!(
            resolve(&local, true).unwrap_err().to_string(),
            "invalid controller configuration: invalid transport configuration for endpoint \
             'input': 'uri' is on the local filesystem of the pipeline, which is not allowed \
             (use an object store URL, such as 's3://bucket/path')"
        );
        assert!(resolve(&local, false).is_ok());
        assert!(resolve(&delta("${secret:kubernetes:delta/uri}"), true).is_ok());
        assert!(resolve(&delta("s3://bucket/orders"), true).is_ok());
    }
}
