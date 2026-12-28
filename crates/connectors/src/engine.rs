//! The engine, as the controller and the server see it.
//!
//! The controller and the server reach the engine that runs a pipeline's circuit only through
//! these traits, as trait objects, so this crate builds once for every engine. An engine
//! implements [`Engine`], and only the server's entry point,
//! [`server_main`](crate::server::server_main), is generic over it.

use feldera_types::error::DetailedError;
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::fmt::Debug;
use std::io;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result as AnyResult;
use crossbeam::sync::{Parker, Unparker};
use feldera_adapterlib::bootstrap::{BootstrapInfo, ConcurrentRestoreOutcome};
use feldera_adapterlib::catalog::{CircuitCatalog, SerBatchReader};
use feldera_adapterlib::errors::journal::StepError;
use feldera_adapterlib::transport::{OutputBatchType, OutputEndpointCallbacks, Step};
use feldera_ir::LirCircuit;
use feldera_mtls::PipelinePeerTls;
use feldera_storage::fbuf::slab::FBufSlabsStats;
use feldera_storage::histogram::ExponentialHistogramSnapshot;
use feldera_types::checkpoint::{
    CheckpointMetadata, CheckpointSyncMetrics, HostInfo, RemoteCheckpoint,
    RemoteMultihostCheckpoint,
};
use feldera_types::circuit::Layout;
use feldera_types::config::{
    ConnectorConfig, DevTweaks, PipelineConfig, PipelineIdentity, SyncConfig,
};
use feldera_types::memory_pressure::MemoryPressure;
use feldera_types::transaction::CommitProgressSummary;
use tokio_util::sync::CancellationToken;
use tracing::error;
use uuid::Uuid;

use crate::ControllerError;
pub use crate::controller::{Checkpoint, CheckpointOffsets, ProcessedRecords, StepMetadata};
pub use crate::server::StoredStatus;

/// What the controller passes to the circuit factory.
#[derive(Clone, Debug)]
pub struct CircuitParams {
    /// The workers of this host, and of the other hosts of a multihost pipeline.
    pub layout: Layout,

    /// The host that writes each output relation of a multihost pipeline.
    pub output_assignment: BTreeMap<String, usize>,

    /// The streams and indexes, in canonical form, that distributed output connectors read.  On
    /// multihost, the circuit shards each of them over all workers for those connectors.
    pub distributed_output_streams: BTreeSet<String>,

    /// Whether a multihost pipeline shards the integrals of its materialized
    /// views and indexes over all workers of all hosts, instead of keeping
    /// each on the host that writes its output.
    pub spread_view_integrals: bool,

    /// The pipeline's storage, if it has any.
    pub storage: Option<Arc<dyn PipelineStorage>>,

    /// The checkpoint to restore, or `None` to start fresh.
    pub init_checkpoint: Option<Uuid>,

    /// Leaves the restore of `init_checkpoint` to the concurrent bootstrap that
    /// [`CircuitDriver::start_concurrent_bootstrap`] starts, so that the circuit starts empty.
    pub defer_restore: bool,

    /// The memory limit of the circuit, in bytes.
    pub max_rss_bytes: Option<u64>,

    /// The memory, in bytes, that the circuit leaves to other components, such as the ad-hoc
    /// query engine.
    pub reserved_memory_bytes: u64,

    /// The CPUs to pin the workers to.
    pub pin_cpus: Vec<usize>,

    /// The developer settings of the pipeline that the engine reads.
    pub dev_tweaks: DevTweaks,

    /// TLS for exchange with the other hosts of a multihost pipeline, or `None` for
    /// plaintext.
    pub exchange_tls: Option<PipelinePeerTls>,

    /// Identifies this run of a multihost pipeline to its hosts (see
    /// `dbsp::circuit::CircuitConfig::exchange_uuid`).
    pub exchange_uuid: Uuid,

    /// A socket already bound to this host's exchange address, for the circuit to listen on
    /// instead of binding the address itself.  Tests that run several hosts in one process use
    /// it, so that no other test can take the address between choosing and binding it.
    pub exchange_listener: Option<Arc<std::net::TcpListener>>,

    /// Takes an error that stops the circuit while no call of the driver runs.
    pub failure_reporter: FailureReporter,
}

/// Reports an error that stops the circuit while no call of the driver runs.
///
/// A driver returns its errors from the calls that the controller makes.  An engine that
/// also works between those calls, for example one that writes the input of an open
/// transaction to storage, has no call to return such an error from, and reports it here.
/// The controller passes the error to the error callback of the pipeline, as it does with
/// an error that a call of the driver returns.
#[derive(Clone)]
pub struct FailureReporter(Arc<dyn Fn(ControllerError) + Send + Sync>);

impl FailureReporter {
    /// Creates a reporter that passes each error to `report`.
    ///
    /// # Arguments
    ///
    /// * `report` - Takes each error.  The engine calls it on any of its threads, so it
    ///   must not wait for the circuit.
    ///
    /// # Returns
    ///
    /// The reporter.
    pub fn new(report: impl Fn(ControllerError) + Send + Sync + 'static) -> Self {
        Self(Arc::new(report))
    }

    /// Reports `error`.
    ///
    /// # Arguments
    ///
    /// * `error` - The error that stopped the circuit.
    pub fn report(&self, error: ControllerError) {
        (self.0)(error)
    }
}

/// The reporter of a circuit that no controller runs: it logs each error.
impl Default for FailureReporter {
    fn default() -> Self {
        Self::new(|error| {
            error!("{}", error.log_message());
            feldera_types::error::log_debug_detail(&error);
        })
    }
}

impl Debug for FailureReporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FailureReporter")
    }
}

/// What the circuit factory returns.
pub struct EngineCircuit {
    /// Drives the circuit, on the circuit thread.
    pub driver: Box<dyn CircuitDriver>,

    /// The services of the engine that runs the circuit.
    pub runtime: Arc<dyn EngineRuntime>,

    /// The circuit's input and output streams, by relation.
    pub catalog: Box<dyn CircuitCatalog>,
}

/// Builds a pipeline's circuit. The controller calls it once, on the circuit thread.
pub type CircuitFactory =
    Box<dyn FnOnce(CircuitParams) -> Result<EngineCircuit, ControllerError> + Send + 'static>;

/// An engine that runs pipelines: one per pipeline binary.
pub trait Engine: Send + Sync + 'static {
    /// The engine's command-line arguments, which the server parses with its own.
    type Args: clap::Args + Clone + Debug + Send + Sync + 'static;

    /// Returns the factory of the circuit of the pipeline that `config` describes.
    fn circuit_factory(
        &self,
        config: &PipelineConfig,
        args: &Self::Args,
    ) -> Result<CircuitFactory, ControllerError>;

    /// Opens the storage that `config` names, or returns `None` if it names none. The server
    /// opens storage before any circuit exists.
    fn open_storage(
        &self,
        config: &PipelineConfig,
    ) -> Result<Option<Arc<dyn PipelineStorage>>, ControllerError>;

    /// Returns the loader that builds the circuits of programs at run time, or `None` if the
    /// engine cannot load a program at run time.
    fn program_loader(&self, args: &Self::Args) -> Option<Box<dyn ProgramLoader>>;
}

/// Builds the circuit of a program at run time, so that one process can run many programs.
pub trait ProgramLoader: Send + Sync + 'static {
    /// Returns the factory of the circuit of the program in `config`, whose Rust UDFs, if any,
    /// are in the shared library `udf_library`, which the engine links at run time.
    fn load(
        &self,
        config: &PipelineConfig,
        udf_library: Option<&Path>,
    ) -> Result<CircuitFactory, ControllerError>;
}

/// Drives a circuit.
pub trait CircuitDriver {
    /// Runs a transaction that starts and commits at once.
    ///
    /// # Arguments
    ///
    /// * `initiators` - Who starts the transaction, as for [`Self::start_transaction`].
    /// * `commit` - The controller's state after the transaction, for a driver whose
    ///   [`Self::takes_commit_state`] is true, and `None` for any other driver.
    fn transaction(
        &mut self,
        initiators: &Initiators,
        commit: Option<TransactionCommitMetadata>,
    ) -> Result<(), ControllerError>;

    /// Opens a transaction, which spans steps until its commit ends.
    ///
    /// An engine that resumes the transaction that was open when the pipeline stopped records
    /// `initiators`, so that it can report them ([`OpenTransaction::initiators`]). It records
    /// them before any of the transaction's input can reach its stable storage.
    ///
    /// # Arguments
    ///
    /// * `initiators` - Who starts the transaction: no initiator for a transaction that the
    ///   controller starts on its own.
    fn start_transaction(&mut self, initiators: &Initiators) -> Result<(), ControllerError>;

    /// Starts the commit of the open transaction, which the following steps carry out.
    ///
    /// # Arguments
    ///
    /// * `commit` - The controller's state after the transaction, for a driver whose
    ///   [`Self::takes_commit_state`] is true, and `None` for any other driver.
    fn start_commit_transaction(
        &mut self,
        commit: Option<TransactionCommitMetadata>,
    ) -> Result<(), ControllerError>;

    /// Whether the driver stores the controller's state with each transaction that it commits,
    /// so that a restart resumes from the last one. The controller hands such a driver the
    /// state with each call that starts a commit: [`Self::start_commit_transaction`] and
    /// [`Self::transaction`]. The last transaction that committed is then the pipeline's
    /// checkpoint: the controller answers a checkpoint request with its state, and never calls
    /// [`Self::prepare_checkpoint`].
    fn takes_commit_state(&self) -> bool {
        false
    }

    /// Whether the circuit holds the state of the last transaction that an earlier process of
    /// the pipeline committed, and the handles of the materialized tables and views read it
    /// before the first transaction of this process. The controller then answers ad hoc queries
    /// from that state until a transaction commits.
    ///
    /// # Returns
    ///
    /// `false` by default: the handles read nothing before the first transaction.
    fn starts_with_contents(&self) -> bool {
        false
    }

    /// The transaction that was open when an earlier process of the pipeline stopped, with the
    /// input that the process had made durable; `None` if there is none that the engine can
    /// resume. The controller asks once, when the circuit is built. If there is one, it then
    /// calls either [`Self::resume`] or [`Self::roll_back`], once, before any input endpoint
    /// starts and before any other call that starts a transaction.
    fn open_transaction(&self) -> Option<OpenTransaction> {
        None
    }

    /// Goes on with the transaction that was open at the stop ([`Self::open_transaction`]). It
    /// becomes the controller's next transaction, and each input endpoint resumes just after
    /// the input that the transaction holds of it. A pipeline that has committed state
    /// ([`Self::starts_with_contents`]) answers requests while the transaction commits,
    /// however long that takes. The transaction gets a new id, and its durations count from
    /// the restart.
    ///
    /// By default it does nothing, for an engine that is ready to go on before the call.
    fn resume(&mut self) -> Result<(), ControllerError> {
        Ok(())
    }

    /// Drops the transaction that was open at the stop ([`Self::open_transaction`]), with all of
    /// its input, and goes back to the last transaction that committed: the next transaction
    /// starts with no input. The controller calls it for a transaction that the API started,
    /// and then starts each input endpoint at its position in the checkpoint.
    ///
    /// By default it fails: an engine that resumes a transaction can also drop it.
    fn roll_back(&mut self) -> Result<(), ControllerError> {
        Err(ControllerError::NotImplemented(
            "Dropping the transaction that was open at a stop",
        ))
    }

    /// Runs a step of the open transaction. Blocks until the engine makes progress or
    /// `max_wait` passes, and returns whether the transaction committed. An engine may
    /// ignore `max_wait` and block until its step ends.
    fn step(&mut self, max_wait: Duration) -> Result<bool, ControllerError>;

    /// The progress of the commit in progress.
    fn commit_progress(&mut self) -> Result<CommitProgressSummary, ControllerError>;

    /// The time that the engine spent in steps, multiplied by the number of its threads.
    fn runtime_elapsed(&self) -> Duration;

    /// Starts a checkpoint of the circuit after `steps` steps and `processed_records`
    /// records, as part of multihost checkpoint `multihost_uuid` if that is `Some`.
    /// The controller commits and publishes it on another thread.
    fn prepare_checkpoint(
        &mut self,
        steps: u64,
        processed_records: u64,
        multihost_uuid: Option<Uuid>,
    ) -> Result<Box<dyn CheckpointCommitter>, ControllerError>;

    /// Deletes the checkpoints that the pipeline no longer needs after it
    /// writes a checkpoint, except those in `keep`.  `multihost` says whether
    /// the pipeline is multihost, which can need more checkpoints.
    fn gc_checkpoint(
        &mut self,
        keep: HashSet<Uuid>,
        multihost: bool,
    ) -> Result<(), ControllerError>;

    /// Deletes the checkpoints that are older than `uuid`, except those in
    /// `keep`.  A host of a multihost pipeline does this when the coordinator
    /// says that every host has `uuid`.
    fn gc_checkpoints_before(
        &mut self,
        keep: HashSet<Uuid>,
        uuid: Uuid,
    ) -> Result<(), ControllerError>;

    /// Whether the circuit is bootstrapping.
    fn bootstrap_in_progress(&self) -> bool;

    /// What the circuit rebuilds, if it is bootstrapping.
    fn bootstrap_info(&self) -> Option<BootstrapInfo>;

    /// Restores checkpoint `base`, and bootstraps the new and modified parts of the circuit
    /// beside the live ones, if it can.
    fn start_concurrent_bootstrap(
        &mut self,
        base: Uuid,
    ) -> Result<ConcurrentRestoreOutcome, ControllerError>;

    /// Runs a step of the concurrent bootstrap, and returns whether its transaction committed.
    fn step_bootstrap_circuit(&mut self) -> Result<bool, ControllerError>;

    /// Starts the transaction that moves the concurrent bootstrap's state into the live
    /// circuit.
    fn sync_concurrent_bootstrap(&mut self) -> Result<(), ControllerError>;

    /// Ends the concurrent bootstrap once its state is in the live circuit.
    fn complete_concurrent_bootstrap(&mut self) -> Result<(), ControllerError>;

    /// Drops the circuit copy that ran the concurrent bootstrap.
    fn destroy_bootstrap_circuit(&mut self) -> Result<(), ControllerError>;

    /// The progress of the concurrent bootstrap's commit.
    fn bootstrap_commit_progress(&mut self) -> Result<CommitProgressSummary, ControllerError>;

    /// The low-level form of the circuit.
    fn lir(&mut self) -> Result<LirCircuit, ControllerError>;

    /// The profile of the circuit as JSON.
    fn json_profile(&mut self) -> Result<JsonProfileChunks, ControllerError>;

    /// Starts the engine's CPU profiler, whose readings the profiles then include.
    fn enable_cpu_profiler(&mut self) -> Result<(), ControllerError>;

    /// Turns the automatic rebalancing of work among the workers on or off.
    fn set_auto_rebalance(&mut self, enable: bool) -> Result<(), ControllerError>;

    /// Rebalances the work among the workers now.
    fn rebalance(&mut self) -> Result<(), ControllerError>;

    /// Starts compacting the circuit's stored state.
    fn start_compaction(&mut self) -> Result<(), ControllerError>;

    /// Test-only: fails a circuit command with an error that kills the
    /// circuit from the calling thread.
    #[cfg(any(test, feature = "testing"))]
    fn inject_fatal_error(&mut self) -> Result<(), ControllerError> {
        unimplemented!("this engine cannot inject a fatal error")
    }

    /// Stops the circuit and waits for its threads.
    fn kill(self: Box<Self>) -> Result<(), ControllerError>;
}

/// The transaction that was open when an earlier process of a pipeline stopped, as an engine
/// can resume it ([`CircuitDriver::open_transaction`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OpenTransaction {
    /// What the transaction holds of the input of each input endpoint that wrote into it, by
    /// the endpoint's name.
    pub inputs: BTreeMap<String, OpenInput>,

    /// Whether the transaction's input had ended: its commit had started. The transaction
    /// takes no more input, so the controller starts the commit again before it feeds the
    /// circuit any input.
    pub input_ended: bool,

    /// Who started the transaction or joined it, as the engine recorded it in every process
    /// that ran the transaction ([`CircuitDriver::start_transaction`],
    /// [`EngineRuntime::record_join`]). The controller drops a transaction that the API
    /// started ([`CircuitDriver::roll_back`]): the client that started it learns of the
    /// restart when its commit fails, and runs the transaction again. Only an input endpoint
    /// that is named here can continue the transaction
    /// ([`InputConsumer::resume_transaction`](feldera_adapterlib::transport::InputConsumer::resume_transaction)).
    pub initiators: Initiators,
}

/// Who started a transaction or joined it: the API, and each input endpoint, with the label
/// that the endpoint gave. A transaction that the controller starts on its own has none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Initiators {
    /// Whether the API started the transaction or joined it.
    pub api: bool,

    /// Each input endpoint that started the transaction or joined it, by the endpoint's name,
    /// with the label that the endpoint gave, if any.
    pub connectors: BTreeMap<String, Option<String>>,
}

impl Initiators {
    /// Returns whether the transaction has no initiator: the controller started it on its
    /// own.
    ///
    /// # Examples
    ///
    /// ```
    /// use dbsp_connectors::engine::Initiators;
    ///
    /// assert!(Initiators::default().is_empty());
    /// assert!(!Initiators { api: true, ..Initiators::default() }.is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        !self.api && self.connectors.is_empty()
    }

    /// Adds the initiators of `other`, as the records of one transaction add up; a label of
    /// `other` replaces the label of the same endpoint.
    ///
    /// # Examples
    ///
    /// ```
    /// use dbsp_connectors::engine::Initiators;
    ///
    /// let mut all = Initiators { api: true, ..Initiators::default() };
    /// all.merge(&Initiators {
    ///     connectors: [("delta".to_string(), Some("snapshot-0".to_string()))].into(),
    ///     ..Initiators::default()
    /// });
    /// assert!(all.api);
    /// assert_eq!(all.connectors["delta"].as_deref(), Some("snapshot-0"));
    /// ```
    pub fn merge(&mut self, other: &Initiators) {
        self.api |= other.api;
        for (name, label) in &other.connectors {
            self.connectors.insert(name.clone(), label.clone());
        }
    }
}

impl OpenTransaction {
    /// Returns the records that the transaction holds of all its input endpoints.
    ///
    /// # Examples
    ///
    /// ```
    /// use dbsp_connectors::engine::{OpenInput, OpenTransaction};
    ///
    /// let mut open = OpenTransaction::default();
    /// open.inputs.insert("a".into(), OpenInput { records: 2, ..OpenInput::default() });
    /// open.inputs.insert("b".into(), OpenInput { records: 3, ..OpenInput::default() });
    /// assert_eq!(open.records(), 5);
    /// ```
    pub fn records(&self) -> u64 {
        self.inputs.values().map(|input| input.records).sum()
    }
}

/// What an open transaction holds of the input of one input endpoint.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OpenInput {
    /// The position that the endpoint resumes from, just after the last of its rows that the
    /// transaction holds with a position, as the endpoint reported it (`Resume::Seek`);
    /// `None` if the transaction holds none of its rows with a position.
    pub position: Option<serde_json::Value>,

    /// The records of the endpoint that the transaction holds.
    pub records: u64,

    /// Whether the transaction holds rows of the endpoint after its position, such as the
    /// rows that the end of the transaction's input took. The endpoint reads them again from
    /// its position, so they may repeat.
    pub repeats: bool,
}

/// What the controller knows when the commit of a transaction starts, for a driver that stores
/// it with the transaction ([`CircuitDriver::takes_commit_state`]).
#[derive(Clone, Debug)]
pub struct TransactionCommitMetadata {
    /// The controller's state after the transaction, as a checkpoint records it, with two
    /// parts left out. It names no checkpoint of the circuit: the driver has its own record of
    /// the circuit's state. Its configuration holds no program IR: the IR is large, and it
    /// stays the same while the pipeline runs.
    pub state: Arc<Checkpoint>,

    /// The input endpoints for which `state` has no position after their last rows of the
    /// transaction: such an endpoint is at a barrier, or reports no position at all. `state`
    /// holds the last position that the endpoint recorded, if any, so a restart from the
    /// transaction reads what follows that position again, and the endpoint's rows may repeat.
    pub repeating_inputs: BTreeSet<String>,

    /// The output endpoints that send none of the transaction's output.
    pub skipping_outputs: BTreeSet<String>,
}

/// Writes the circuit's prepared checkpoint to stable storage.
pub trait CheckpointCommitter: Send {
    /// Writes the checkpoint to stable storage.
    fn commit(self: Box<Self>) -> Result<Box<dyn CheckpointPublisher>, ControllerError>;
}

/// Makes a checkpoint on stable storage the one that a restart uses.
pub trait CheckpointPublisher: Send {
    /// The checkpoint's metadata, which the controller records in its state before publication.
    fn metadata(&self) -> &CheckpointMetadata;

    /// Stores `state`, the controller's state at the checkpoint, with the checkpoint, makes the
    /// checkpoint the one that a restart uses, and records `state` as the state to resume
    /// from, in the order that the engine's storage needs.
    fn publish(self: Box<Self>, state: &Checkpoint) -> Result<CheckpointMetadata, ControllerError>;
}

/// Opens a pipeline's storage, as [`Engine::open_storage`] does, for the server, which is not
/// generic over the engine.
pub type OpenStorageFn = Arc<
    dyn Fn(&PipelineConfig) -> Result<Option<Arc<dyn PipelineStorage>>, ControllerError>
        + Send
        + Sync,
>;

/// A pipeline's persistent state, in the engine's own storage. The controller and the server
/// reach storage only through it.
pub trait PipelineStorage: Send + Sync {
    /// The status that the server stored, or `None` if there is none or it cannot be read.
    fn read_status(&self) -> Option<StoredStatus>;

    /// Stores the server's status. A failure is logged, not returned.
    fn write_status(&self, status: &StoredStatus);

    /// The published checkpoints, oldest first.
    fn checkpoints(&self) -> Result<VecDeque<CheckpointMetadata>, ControllerError>;

    /// Deletes the files that no published checkpoint uses.
    fn gc_startup(&self) -> Result<(), ControllerError>;

    /// The controller's state at the checkpoint to resume from, or `None` to start fresh.
    fn latest_checkpoint(&self) -> Result<Option<Checkpoint>, ControllerError>;

    /// The controller's state at checkpoint `uuid`.
    fn checkpoint(&self, uuid: Uuid) -> Result<Checkpoint, ControllerError>;

    /// Opens the journal of a fault-tolerant pipeline, as `mode` says.
    fn open_journal(&self, mode: JournalMode<'_>) -> Result<Box<dyn StepJournal>, ControllerError>;

    /// The bytes of storage in use, or `None` if the engine does not count them.
    fn usage_bytes(&self) -> Option<i64>;

    /// The local directory that holds the storage, if there is one.
    fn local_path(&self) -> Option<&Path>;

    /// Copies checkpoints to and from object storage, or `None` if the engine cannot.
    fn sync(&self) -> Option<&dyn CheckpointSync>;

    /// The engine's own type, which only its circuit factory reads.
    fn as_any(&self) -> &dyn Any;
}

impl Debug for dyn PipelineStorage {
    /// Names the storage by its local path, if it has one.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineStorage")
            .field("local_path", &self.local_path())
            .finish_non_exhaustive()
    }
}

/// How [`PipelineStorage::open_journal`] opens the journal.
#[derive(Clone, Copy, Debug)]
pub enum JournalMode<'a> {
    /// Opens the journal to replay it from the given step.
    Open(Step),

    /// Empties the journal.
    Truncate,

    /// Starts fault tolerance: empties the journal and records the given state as the one to
    /// resume from.
    Create(&'a Checkpoint),
}

/// The journal of the steps of a fault-tolerant pipeline.
pub trait StepJournal: Send {
    /// The record of `step`, or `None` if the journal has none.
    fn read(&self, step: Step) -> Result<Option<StepMetadata>, StepError>;

    /// Records a step, durably.
    fn write(&self, record: &StepMetadata) -> Result<(), StepError>;

    /// Deletes the records of the steps in `steps`.
    fn delete(&self, steps: Range<Step>) -> Result<(), StepError>;

    /// The steps from `start` on that the journal records, in increasing order.
    fn list_steps(&self, start: Step) -> Result<Vec<Step>, StepError>;
}

/// Copies checkpoints between a pipeline's storage and object storage, an enterprise feature.
pub trait CheckpointSync: Send + Sync {
    /// Pushes checkpoint `checkpoint` to the object storage that `sync` names.
    fn push(
        &self,
        checkpoint: Uuid,
        sync: SyncConfig,
        host_info: Option<HostInfo>,
        pipeline: PipelineIdentity,
    ) -> AnyResult<Option<CheckpointSyncMetrics>>;

    /// Pulls the checkpoint that `sync` names into the pipeline's storage. A standby pipeline
    /// always pulls, and fails if there is no checkpoint.
    fn pull(
        &self,
        sync: SyncConfig,
        host_info: Option<HostInfo>,
        standby: bool,
        pipeline: PipelineIdentity,
    ) -> AnyResult<(CheckpointMetadata, Option<CheckpointSyncMetrics>)>;

    /// Makes `pipeline` the owner of the bucket that `sync` names.
    fn take_ownership(&self, sync: SyncConfig, pipeline: PipelineIdentity) -> AnyResult<()>;

    /// The checkpoints in the object storage that `sync` names.
    fn list_remote(&self, sync: SyncConfig) -> AnyResult<Vec<RemoteCheckpoint>>;

    /// Whether [Self::pull_multihost] works.
    fn can_pull_multihost(&self) -> bool;

    /// Pulls this host's part of multihost checkpoint `checkpoint`, which the coordinator
    /// resolved for every host, into the pipeline's storage. Unless `standby` is set, a checkpoint in the pipeline's
    /// storage takes priority.
    fn pull_multihost(
        &self,
        sync: SyncConfig,
        host_info: HostInfo,
        standby: bool,
        checkpoint: RemoteMultihostCheckpoint,
        pipeline: PipelineIdentity,
    ) -> AnyResult<(CheckpointMetadata, Option<CheckpointSyncMetrics>)>;

    /// `Some` if a standby pipeline was activated before, with the checkpoint it was activated
    /// from, if any.
    fn read_activation(&self) -> Option<Option<CheckpointMetadata>>;

    /// Records that a standby pipeline was activated from `checkpoint`.
    fn write_activation(&self, checkpoint: &Option<CheckpointMetadata>) -> AnyResult<()>;
}

/// The services of the engine that runs a circuit, for the threads of the controller. They
/// work after the circuit stops, and report nothing then.
pub trait EngineRuntime: Send + Sync {
    /// A token that the engine cancels when the circuit stops.
    fn shutdown_token(&self) -> CancellationToken;

    /// Runs `f` on a thread named `name`, which the engine joins when the circuit stops. The
    /// engine unparks `parker` then, so that a parked `f` sees the stop. Returns
    /// [ControllerError::ControllerExit], and does not run `f`, if the circuit has stopped.
    fn spawn_aux_thread(
        &self,
        name: &str,
        parker: Parker,
        f: Box<dyn FnOnce(Parker) + Send>,
    ) -> Result<(), ControllerError>;

    /// The memory pressure level, and the number of times it reached high or critical.
    fn memory_pressure(&self) -> Option<(MemoryPressure, u64)>;

    /// Changes the process memory budget, in bytes, while the circuit runs. With
    /// `container_limit`, also drops page cache until the container's memory limit is at most
    /// that, so that a resize can lower the limit while the circuit runs.
    fn set_memory_limit(&self, max_rss: Option<u64>, container_limit: Option<u64>);

    /// A snapshot of the engine's metrics.
    fn metrics(&self) -> EngineMetrics;

    /// Whether `NOW()` follows the wall clock, so that the controller connects its clock to
    /// the table `now`. An engine without a wall clock leaves `now` to the pipeline's other
    /// inputs.
    fn has_wall_clock(&self) -> bool {
        true
    }

    /// Whether a restart resumes the transaction that was open when the pipeline stopped
    /// ([`CircuitDriver::open_transaction`]). Then a position that an input connector reports
    /// inside a transaction is a point that a restart can resume from. By default the engine
    /// resumes no open transaction.
    fn resumes_open_transactions(&self) -> bool {
        false
    }

    /// Records that the API or an input endpoint joined the transaction that started last
    /// ([`CircuitDriver::start_transaction`]), which is still open: `initiators` holds every
    /// initiator of the transaction now. The controller calls it on the thread of the API
    /// request or of the endpoint, before the joiner's input can reach the transaction. An
    /// error makes the controller refuse the join.
    ///
    /// By default it records nothing.
    fn record_join(&self, _initiators: &Initiators) -> Result<(), ControllerError> {
        Ok(())
    }

    /// Returns the source of the output of `connector`, if the engine keeps the output of its
    /// transactions for the output connectors to read.
    ///
    /// With a source from the engine, the controller queues none of the circuit's output for
    /// the connector, and the source alone decides what the connector sends and when: the
    /// controller applies none of the connector's output buffer settings, and does not tell the
    /// source when the connector is paused. The controller refuses a connector that asks for an
    /// initial snapshot, because the source sends none. If the controller refuses or fails to
    /// add the connector, it calls [`OutputSource::disconnected`] and nothing else on the
    /// source, so the engine can record the connector when it supplies the source.
    ///
    /// By default the engine supplies no source, and the controller queues the output of each
    /// step for the connector, from the handles of the connector's stream.
    ///
    /// A connector that sets [`ConnectorConfig::process`] runs in a process of its own, which
    /// the engine's source drives: the controller makes no transport for it, does not resolve
    /// its secret references, and encodes nothing, so each batch of the source carries no
    /// data. The controller refuses such a connector if the engine supplies no source.
    ///
    /// An error, such as a failure to record the connector, makes the controller refuse the
    /// connector.
    fn output_source(
        &self,
        _connector: &OutputConnector<'_>,
    ) -> Result<Option<Box<dyn OutputSource>>, ControllerError> {
        Ok(None)
    }
}

/// An output connector, as the engine sees it when the controller asks for the source of the
/// connector's output.
#[non_exhaustive]
pub struct OutputConnector<'a> {
    /// The name of the connector's endpoint.
    pub endpoint_name: &'a str,

    /// The name of the handles that the connector reads, in canonical form: its stream, or its
    /// index for a connector on an index with handles of its own.
    pub stream: &'a str,

    /// Wakes the connector's thread. The engine calls it when a source that told the thread
    /// to wait has something for it.
    pub wake: Unparker,

    /// The connector's configuration, with its secret references unresolved.
    pub config: &'a ConnectorConfig,

    /// Reports the connector's errors and health from any thread, as the transport of a
    /// connector in the pipeline does.
    ///
    /// The controller adds the connector's endpoint only after
    /// [`EngineRuntime::output_source`] returns, so what the engine reports before the first
    /// call to [`OutputSource::next`] is lost.
    pub callbacks: Arc<dyn OutputEndpointCallbacks>,
}

/// One batch that the thread of an output connector sends, and the progress that the connector
/// reports after it.
pub struct OutputBatch {
    /// The records to send; `None` when the connector has nothing to send and only its
    /// progress moves.
    pub data: Option<Arc<dyn SerBatchReader>>,

    /// Whether `data` holds changes or a snapshot.
    pub batch_type: OutputBatchType,

    /// The last transaction that the batch covers. Fault-tolerant output connectors key their
    /// exactly-once dedup on it.
    pub transaction: u64,

    /// The records that the pipeline had processed when it produced the last output of the
    /// batch; `None` while a transaction is open, when the connector's count does not move.
    pub processed_records: Option<ProcessedRecords>,
}

/// What an [`OutputSource`] has for the thread of its connector.
pub enum NextOutput {
    /// A batch to send.
    Batch(OutputBatch),

    /// No batch is due at this call, and the thread calls again at once: the source has moved
    /// output forward on its own, or output that it holds back has just fallen due.
    Again,

    /// No batch is due. The thread waits for a wakeup, and then calls again. With a time, it
    /// waits no longer than that, because output that the source holds back falls due then.
    Wait(Option<Duration>),
}

/// API that the output connector thread uses to obtain output batches and to acknowledge
/// batches that have been delivered to the destination.
///
/// The thread calls [`Self::next`] in a loop. It sends each batch that the source returns, and
/// then calls [`Self::delivered`], so one batch is on its way at a time; or
/// [`Self::interrupted`], if the pipeline stopped while the connector sent it. A source does not
/// wait: it tells the thread to, so that the thread checks between any two calls whether it
/// must exit. When the controller removes the connector, the thread calls
/// [`Self::disconnected`] before it exits.
///
/// The controller has a source of its own, for the output that the circuit thread queues after
/// each step. An engine supplies another from [`EngineRuntime::output_source`].
pub trait OutputSource: Send {
    /// Does the next piece of the source's work, and says what the thread does next.
    fn next(&mut self) -> NextOutput;

    /// Records that the connector has sent the batch that [`Self::next`] returned last. For a
    /// batch with records, the connector's
    /// [`OutputEndpoint::batch_end`](feldera_adapterlib::transport::OutputEndpoint::batch_end)
    /// has returned: the destination holds the batch, unless the connector reported that it
    /// could not send it.
    fn delivered(&mut self);

    /// Records that the pipeline stopped while the connector sent the batch that [`Self::next`]
    /// returned last, so the stop may have cut the send short; the thread exits next. The batch
    /// does not count as sent: a source keeps its cursor for the connector before the batch, so
    /// that the connector sends the batch again after a restart, and a checkpoint that waits for
    /// the batch is not published. An error of the encoder or of the endpoint does not hold a
    /// batch back.
    ///
    /// By default it does nothing.
    fn interrupted(&mut self) {}

    /// Records that the controller removed the connector, or refused or failed to add it, so
    /// that the source can let go of what it keeps for the connector. It is the last call to
    /// the source. A thread that exits because the pipeline stops does not call it, so the
    /// source keeps what the connector resumes from after a restart.
    ///
    /// By default it does nothing.
    fn disconnected(&mut self) {}
}

/// A JSON profile, in order, one chunk at a time.
pub type JsonProfileChunks = Box<dyn Iterator<Item = io::Result<Vec<u8>>> + Send>;

/// The engine's metrics, which the controller writes under the names that `/metrics` reports.
pub struct EngineMetrics {
    /// Records that lateness annotations dropped.
    pub late_records: u64,

    /// The time that a worker waited for merges, in nanoseconds.
    pub compaction_stall_nanoseconds: u64,

    /// Files that the engine created in storage.
    pub files_created: u64,

    /// Files that the engine deleted from storage.
    pub files_deleted: u64,

    /// Files synced to stable storage one by one.
    pub files_synced: u64,

    /// Storage files that are open now.
    pub files_open: u64,

    /// Steps that the circuit took.
    pub steps: u64,

    /// The latency of a step, in microseconds.
    pub step_latency_microseconds: ExponentialHistogramSnapshot,

    /// The time an operator took to write its part of a checkpoint, in microseconds.
    pub operator_checkpoint_latency_microseconds: ExponentialHistogramSnapshot,

    /// Messages that the workers received from each other.
    pub exchange_messages_received: u64,

    /// Exchange messages received more than once.
    pub duplicate_exchange_messages_received: u64,

    /// `None` once the circuit stops.
    pub runtime: Option<RuntimeGauges>,
}

/// Gauges of a running circuit.
#[derive(Clone, Debug)]
pub struct RuntimeGauges {
    /// The bytes in the engine's storage cache.
    pub cache_used_bytes: usize,

    /// The size limit of the storage cache, in bytes.
    pub cache_limit_bytes: usize,

    /// The statistics of the slab allocator of I/O buffers.
    pub fbuf_slabs: FBufSlabsStats,

    /// The memory limit, after other components take their share.
    pub max_rss_bytes: Option<u64>,

    /// The memory pressure level.
    pub memory_pressure: MemoryPressure,

    /// The number of times the memory pressure reached high or critical.
    pub memory_pressure_epoch: u64,

    /// Max number of Bloom filter modules a large filter may keep, or `None`
    /// when the experimental `adaptive_bloom_filter` dev tweak is off.
    pub bloom_filter_max_modules: Option<u32>,

    /// Bytes of the Bloom filter modules held in memory, for all filters in
    /// the process. Modules that open cursors still hold after an eviction
    /// are not counted.
    pub bloom_filter_memory_bytes: usize,

    /// Bytes of the Bloom filters in files on storage, with every module, for
    /// all filters that batches in the process hold open. Evictions and
    /// restores do not change this value.
    pub bloom_filter_storage_bytes: usize,
}
