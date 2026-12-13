use super::runtime_pool::{RuntimePool, unsupported};
use crate::circuit::GlobalNodeId;
use crate::circuit::checkpointer::{
    Checkpointer, CommitProgressLog, RestoredBatchVersions, take_restored_batch_versions,
};
use crate::circuit::metrics::{DBSP_STEP, DBSP_STEP_LATENCY_MICROSECONDS};
use crate::circuit::operator_traits::OperatorCheckpoint;
use crate::circuit::schedule::CommitProgress;
use crate::circuit::{bootstrap::ConcurrentRestoreOutcome, circuit_builder::CircuitHandle};
use crate::operator::communication::ExchangeTls;
use crate::operator::dynamic::balance::{BalancerHint, PartitioningPolicy};
use crate::storage::backend::StorageError;
use crate::storage::file::RuntimeVersion;
use crate::trace::spine_async::MAX_LEVEL0_BATCH_SIZE_RECORDS;
use crate::{
    Error as DbspError, RootCircuit, Runtime, RuntimeError, circuit::runtime::RuntimeHandle,
    profile::Profiler,
};
use anyhow::Error as AnyError;
use crossbeam::channel::{Receiver, RecvTimeoutError, Select, Sender, TryRecvError, bounded};
use feldera_buffer_cache::ThreadType;
use feldera_ir::LirCircuit;
use feldera_storage::metrics::WRITE_BLOCKS_BYTES;
use feldera_storage::{StorageBackend, StoragePath};
use feldera_types::checkpoint::CheckpointMetadata;
use feldera_types::circuit_profile::Graph;
use feldera_types::config::DevTweaks;
use feldera_types::config::dev_tweaks::{
    BufferCacheAllocationStrategy, BufferCacheStrategy, MAX_MERGE_THRESHOLD_BATCHES,
};
pub use feldera_types::config::{StorageCacheConfig, StorageConfig, StorageOptions};
use feldera_types::transaction::CommitProgressSummary;
use futures::task::AtomicWaker;
use itertools::Itertools as _;
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;
use std::{
    collections::HashSet,
    fmt::{self, Debug, Formatter},
    thread::Result as ThreadResult,
    time::Instant,
};
use tracing::{debug, info, warn};
use uuid::Uuid;

#[cfg(doc)]
use crate::circuit::circuit_builder::Stream;
use crate::profile::{DbspProfile, HostProfile, WorkerProfile};

use super::SchedulerError;
use super::bootstrap::BootstrapInfo;
use super::runtime::WorkerPanicInfo;

/// Default ratio of merger threads to worker threads.
const DEFAULT_MERGER_THREAD_RATIO: usize = 1;

pub use feldera_types::circuit::{Host, Layout, LayoutError};

/// DBSP circuit execution mode.
#[derive(Copy, Clone, Default, PartialEq, Eq, Debug)]
pub enum Mode {
    /// Operators in the circuit have persistent id's.
    ///
    /// In this mode, operators are assigned persistent id's by the compiler. These id's
    /// are preserved across circuit restarts for parts of the circuit that remain
    /// unmodified.  This allows the circuit to partially or completely restore its state from
    /// a checkpoint.
    ///
    /// In persistent mode, the circuit may fail to start if not all operators are assigned
    /// persistent id's.
    Persistent,

    /// Circuit operators are assigned ephemeral id's.
    ///
    /// In this mode, operators are not assigned persistent id's. The circuit can only
    /// restore its state from a checkpoint if the entire circuit is unmodified.
    #[default]
    Ephemeral,
}

/// Whether the circuit runs with microsteps or full steps.
#[derive(Copy, Clone, Default, PartialEq, Eq, Debug)]
pub enum StepSize {
    /// The circuit supports microsteps.
    ///
    /// Microsteps break large batches that flow between operators into smaller
    /// batches, which increases performance.  The common case for DBSP is
    /// incremental circuits that support microsteps.
    #[default]
    Microsteps,

    /// The circuit does not support microsteps.
    ///
    /// This setting disables breaking large batches into smaller ones for
    /// performance.  It also disables optimizations in the ShardAccumulate
    /// operator that can cause batches of any size to be processed in multiple
    /// microsteps.
    ///
    /// Nonincremental circuits need this setting because their steps cannot be
    /// divided into microsteps without changing the results.
    FullSteps,
}

/// A config for instantiating a multithreaded/multihost runtime to execute
/// circuits.
///
/// As opposed to `RuntimeConfig`, this struct stores state about which hosts
/// run the circuit and where they store data, e.g., state typically not
/// tunable/exposed by the user.
pub struct CircuitConfig {
    /// Attach this single-worker circuit to shared execution resources.
    pub runtime_pool: Option<RuntimePool>,
    /// How the circuit is laid out across one or multiple machines.
    pub layout: Layout,

    /// The maximum amount of memory, in bytes, that the process is allowed to use.
    /// Used to calculate the memory pressure level.
    pub max_rss_bytes: Option<u64>,

    /// Part of the process memory, in bytes, that other parts of the process
    /// (such as DataFusion) use outside the circuit. The circuit's memory
    /// limit is `max_rss_bytes`, or the memory available to the process if
    /// lower, minus this amount.
    pub reserved_memory_bytes: u64,

    /// Optionally, CPU numbers for pinning the worker threads.
    pub pin_cpus: Vec<usize>,

    pub mode: Mode,

    /// Whether the circuit can use microsteps.
    pub step_size: StepSize,

    /// Whether to support inserting input during transaction commit.
    ///
    /// For transactions to have their full performance benefit, data should be
    /// input into the circuit only before starting commit.  Client code that
    /// does this can enable further optimizations by setting this field to
    /// false.  Simple DBSP users (such as the `nexmark` benchmark) that
    /// decouple input from running steps and might insert data during commit
    /// should set this to true.
    pub allow_input_during_commit: bool,

    /// Storage configuration. If present, then storage is enabled.
    pub storage: Option<CircuitStorageConfig>,

    /// Parsed from `RuntimeConfig` for use by the circuit.
    pub dev_tweaks: DevTweaks,

    /// Optionally, the TCP socket on which to listen for exchange.  This is
    /// relevant only if `layout` is multihost.  If it is provided, then the
    /// socket must be listening on the port indicated for this host in
    /// `layout`.
    pub exchange_listener: Option<TcpListener>,

    /// Optionally, TLS for exchange.  This is relevant only if `layout` is
    /// multihost.  If it is provided, then every host must use TLS.
    pub exchange_tls: Option<ExchangeTls>,

    /// Identifies this run of a multihost circuit.  Every host of the circuit
    /// must have the same value.  A host accepts exchange connections only from
    /// hosts with the same value, so that a client left over from another run,
    /// which connects to a reused address, cannot deliver to this one.  The nil
    /// UUID by default.
    pub exchange_uuid: Uuid,
}

/// Returns the chunk size for splitter operators, in records.
///
/// Operators that split their output into multiple chunks, such as joins,
/// distinct, and aggregation, should attempt to limit their output to this
/// chunk size.
pub fn splitter_output_chunk_size() -> usize {
    Runtime::with_dev_tweaks(|d| d.splitter_chunk_size_records() as usize)
}

/// Returns how many keys a lazy input map resolves before it yields.
///
/// The `LazyUpsert` operator yields after scanning
/// `lazy_input_map_keys_per_step` keys, regardless of the number of output
/// updates it has produced.
///
/// # Returns
///
/// Keys, or the default when no runtime or no tweak sets it.
pub fn lazy_input_map_keys_per_step() -> usize {
    Runtime::with_dev_tweaks(|d| d.lazy_input_map_keys_per_step() as usize)
}

/// Returns the minimum size of the key blocks in the accumulator used by the lazy
/// upsert operator.
///
/// # Returns
///
/// Bytes, or the default when no runtime or no tweak sets it.
pub fn lazy_input_map_key_block_bytes() -> usize {
    Runtime::with_dev_tweaks(|d| d.lazy_input_map_key_block_bytes() as usize)
}

/// Returns the number of records to preallocate in the first iteration of loops
/// that break records into groups by the chunk size.
///
/// Operators that split their output into multiple chunks, such as joins,
/// distinct, and aggregation, should attempt to limit their output to the chunk
/// size returned by [splitter_output_chunk_size].  However,
/// [splitter_output_chunk_size] can return an arbitrarily large value, even
/// [usize::MAX].  This means that blindly allocating enough memory for the
/// specified number of records can panic.  Instead, code should allocate at
/// most `splitter_output_first_chunk_size` records in the first iteration of a
/// loop that splits records by the chunk size.  In later iterations, after the
/// configured chunk size has been reached once (and thus one knows that the
/// given number of records fits in memory), the code can use the configured
/// chunk size directly.
pub fn splitter_output_first_chunk_size() -> usize {
    splitter_output_chunk_size().min(MAX_FIRST_CHUNK_SIZE)
}

/// The chunk size returned by [splitter_output_chunk_size] can be arbitrarily
/// large, even [usize::MAX].  This means that blindly allocating enough memory
/// for the specified number of records can panic.  Instead, code should
/// allocate at most memory for `MAX_FIRST_CHUNK_SIZE` records in the first
/// iteration of a loop that splits records by the chunk size.  In later
/// iterations, after the configured chunk size has been reached once (and thus
/// one knows that the given number of records fits in memory), the code can use
/// the configured chunk size directly.
pub const MAX_FIRST_CHUNK_SIZE: usize = 50_000;

pub fn balancer_min_absolute_improvement_threshold() -> u64 {
    Runtime::with_dev_tweaks(|d| d.balancer_min_absolute_improvement_threshold())
}

pub fn balancer_min_relative_improvement_threshold() -> f64 {
    Runtime::with_dev_tweaks(|d| d.balancer_min_relative_improvement_threshold())
}

pub fn balancer_balance_tax() -> f64 {
    Runtime::with_dev_tweaks(|d| d.balancer_balance_tax())
}

pub fn balancer_key_distribution_refresh_threshold() -> f64 {
    Runtime::with_dev_tweaks(|d| d.balancer_key_distribution_refresh_threshold())
}

pub fn adaptive_joins_enabled() -> bool {
    Runtime::with_dev_tweaks(|d| d.adaptive_joins())
}

pub fn max_level0_batch_size_records() -> usize {
    let max_level0_batch_size_records = Runtime::with_dev_tweaks(|d| {
        d.max_level0_batch_size_records
            .unwrap_or(MAX_LEVEL0_BATCH_SIZE_RECORDS)
    }) as usize;
    assert!(
        max_level0_batch_size_records > 0,
        "max_level0_batch_size_records must be greater than 0"
    );
    assert!(
        max_level0_batch_size_records <= 99_999,
        "max_level0_batch_size_records must be less than or equal to 99_999"
    );
    max_level0_batch_size_records
}

/// Merge threshold of an accumulator's spine: how many batches each level
/// above level 1 waits for before it merges them; zero means the built-in
/// minimum.
///
/// Configurable via `dev_tweaks.accumulator_merge_threshold_batches`.
pub fn accumulator_merge_threshold_batches() -> usize {
    static WARNED: AtomicBool = AtomicBool::new(false);
    checked_merge_threshold_batches(
        Runtime::with_dev_tweaks(|d| d.accumulator_merge_threshold_batches()),
        "accumulator_merge_threshold_batches",
        &WARNED,
    )
}

/// Merge threshold of an integral's spine: how many batches each level above
/// level 1 waits for before it merges them; zero means the built-in minimum.
///
/// Configurable via `dev_tweaks.integral_merge_threshold_batches`.
pub fn integral_merge_threshold_batches() -> usize {
    static WARNED: AtomicBool = AtomicBool::new(false);
    checked_merge_threshold_batches(
        Runtime::with_dev_tweaks(|d| d.integral_merge_threshold_batches()),
        "integral_merge_threshold_batches",
        &WARNED,
    )
}

/// Clamps a value that slipped past `DevTweaks::validate`, warning once per
/// setting.  This function runs on worker threads, where a panic would abort
/// the pipeline, so it does not assert.
fn checked_merge_threshold_batches(batches: u16, name: &str, warned: &AtomicBool) -> usize {
    if batches > MAX_MERGE_THRESHOLD_BATCHES && !warned.swap(true, Ordering::Relaxed) {
        warn!(
            "dev_tweaks.{name} is {batches}, past the largest value accepted, {MAX_MERGE_THRESHOLD_BATCHES}; using {MAX_MERGE_THRESHOLD_BATCHES}"
        );
    }
    usize::from(batches.min(MAX_MERGE_THRESHOLD_BATCHES))
}

pub fn negative_weight_multiplier() -> u16 {
    Runtime::with_dev_tweaks(|d| d.negative_weight_multiplier())
}

/// The share of the records at a spine's highest level with negative weights
/// above which the level merges its batches.
///
/// Configurable via `dev_tweaks.top_level_negative_weight_fraction`.  A value
/// that slipped past `DevTweaks::validate` is brought into range with a
/// warning rather than asserted, because this runs on worker threads, where a
/// panic aborts the pipeline.
pub fn top_level_negative_weight_fraction() -> f64 {
    static WARNED: AtomicBool = AtomicBool::new(false);
    let fraction = Runtime::with_dev_tweaks(|d| d.top_level_negative_weight_fraction());
    if (0.0..=1.0).contains(&fraction) {
        return fraction;
    }
    let used = if fraction.is_nan() {
        1.0
    } else {
        fraction.clamp(0.0, 1.0)
    };
    if !WARNED.swap(true, Ordering::Relaxed) {
        warn!(
            "dev_tweaks.top_level_negative_weight_fraction is {fraction}, outside 0 through 1; using {used}"
        );
    }
    used
}

/// Configuration for storage in a [Runtime]-hosted circuit.
#[derive(Clone, derive_more::Debug)]
pub struct CircuitStorageConfig {
    /// Runner configuration.
    pub config: StorageConfig,

    /// User options.
    pub options: StorageOptions,

    /// Storage backend.
    ///
    /// Presumably opened according to `config` and `options`.
    #[debug(skip)]
    pub backend: Arc<dyn StorageBackend>,

    /// The initial checkpoint to start the circuit from, or `None` to start
    /// fresh from a new circuit.
    pub init_checkpoint: Option<Uuid>,

    /// Suppress the automatic stop-the-world restore from `init_checkpoint`
    /// during [`Runtime::init_circuit`], so the caller can drive a concurrent
    /// bootstrap via [`DBSPHandle::start_concurrent_bootstrap`] instead.
    ///
    /// `init_checkpoint` is still carried (the caller needs it as the
    /// concurrent-bootstrap base), but the circuit comes up un-restored.
    pub defer_restore: bool,
}

impl CircuitStorageConfig {
    /// Opens a backend with `config` and `options` and returns a
    /// [CircuitStorageConfig] with that backend.
    pub fn for_config(
        config: StorageConfig,
        options: StorageOptions,
    ) -> Result<Self, StorageError> {
        let backend = <dyn StorageBackend>::new(&config, &options)?;
        Ok(Self {
            config,
            options,
            backend,
            init_checkpoint: None,
            defer_restore: false,
        })
    }

    pub fn with_init_checkpoint(self, init_checkpoint: Option<Uuid>) -> Self {
        Self {
            init_checkpoint,
            ..self
        }
    }

    pub fn with_defer_restore(self, defer_restore: bool) -> Self {
        Self {
            defer_restore,
            ..self
        }
    }
}

impl Default for CircuitConfig {
    fn default() -> Self {
        Self::with_workers(1)
    }
}

impl CircuitConfig {
    pub fn with_workers(n: usize) -> Self {
        Self {
            runtime_pool: None,
            layout: Layout::new_solo(n),
            max_rss_bytes: None,
            reserved_memory_bytes: 0,
            pin_cpus: Vec::new(),
            mode: Mode::Ephemeral,
            step_size: StepSize::default(),
            allow_input_during_commit: true,
            storage: None,
            dev_tweaks: DevTweaks::default(),
            exchange_listener: None,
            exchange_tls: None,
            exchange_uuid: Uuid::nil(),
        }
    }

    /// Run this circuit on shared threads, pinned to one pool worker.
    pub fn with_runtime_pool(mut self, pool: RuntimePool) -> Self {
        self.runtime_pool = Some(pool);
        self
    }

    pub fn with_max_rss_bytes(mut self, max_rss: Option<u64>) -> Self {
        self.max_rss_bytes = max_rss;
        self
    }

    pub fn with_reserved_memory_bytes(mut self, reserved: u64) -> Self {
        self.reserved_memory_bytes = reserved;
        self
    }

    pub fn with_mode(mut self, mode: Mode) -> Self {
        self.mode = mode;
        self
    }

    pub fn with_step_size(mut self, step_size: StepSize) -> Self {
        self.step_size = step_size;
        self
    }

    pub fn with_allow_input_during_commit(mut self, allow_input_during_commit: bool) -> Self {
        self.allow_input_during_commit = allow_input_during_commit;
        self
    }

    pub fn with_pin_cpus(mut self, pin_cpus: Vec<usize>) -> Self {
        self.pin_cpus = pin_cpus;
        self
    }

    pub fn with_storage(mut self, storage: Option<CircuitStorageConfig>) -> Self {
        self.storage = storage;
        self
    }

    pub fn with_dev_tweaks(mut self, dev_tweaks: DevTweaks) -> Self {
        self.dev_tweaks = dev_tweaks;
        self
    }

    pub fn with_streaming_exchange(mut self, enabled: bool) -> Self {
        self.dev_tweaks.streaming_exchange = Some(enabled);
        self
    }

    pub fn with_splitter_chunk_size_records(mut self, records: u64) -> Self {
        self.dev_tweaks.splitter_chunk_size_records = Some(records);
        self
    }

    pub fn with_lazy_input_map_keys_per_step(mut self, keys: u64) -> Self {
        self.dev_tweaks.lazy_input_map_keys_per_step = Some(keys);
        self
    }

    pub fn with_buffer_cache_strategy(mut self, strategy: BufferCacheStrategy) -> Self {
        self.dev_tweaks.buffer_cache_strategy = Some(strategy);
        self
    }

    pub fn with_buffer_max_buckets(mut self, max_buckets: Option<usize>) -> Self {
        self.dev_tweaks.buffer_max_buckets = max_buckets;
        self
    }

    pub fn with_buffer_cache_allocation_strategy(
        mut self,
        strategy: BufferCacheAllocationStrategy,
    ) -> Self {
        self.dev_tweaks.buffer_cache_allocation_strategy = Some(strategy);
        self
    }

    #[cfg(test)]
    pub fn with_fbuf_slab_bytes_per_class(mut self, bytes_per_class: usize) -> Self {
        self.dev_tweaks.fbuf_slab_size_per_class = Some(
            feldera_types::size::ConfigSize::from_bytes(bytes_per_class as u64),
        );
        self
    }

    pub fn with_balancer_min_relative_improvement_threshold(mut self, threshold: f64) -> Self {
        self.dev_tweaks.balancer_min_relative_improvement_threshold = Some(threshold);
        self
    }

    pub fn with_balancer_min_absolute_improvement_threshold(mut self, threshold: u64) -> Self {
        self.dev_tweaks.balancer_min_absolute_improvement_threshold = Some(threshold);
        self
    }

    pub fn with_balancer_balance_tax(mut self, tax: f64) -> Self {
        self.dev_tweaks.balancer_balance_tax = Some(tax);
        self
    }

    #[cfg(test)]
    pub fn with_temporary_storage(self, path: impl AsRef<std::path::Path>) -> Self {
        Self {
            storage: Some(
                CircuitStorageConfig::for_config(
                    StorageConfig {
                        path: path.as_ref().to_string_lossy().into_owned(),
                        cache: Default::default(),
                    },
                    Default::default(),
                )
                .unwrap(),
            ),
            ..self
        }
    }

    /// The number of merger threads per host.
    pub(crate) fn num_merger_threads(&self) -> usize {
        let num_workers = self.layout.local_workers().len();
        match self.dev_tweaks.merger_threads {
            Some(threads) => threads as usize,
            None => num_workers * DEFAULT_MERGER_THREAD_RATIO,
        }
    }

    pub fn with_exchange_listener(mut self, exchange_listener: TcpListener) -> Self {
        self.exchange_listener = Some(exchange_listener);
        self
    }

    pub fn with_exchange_tls(mut self, exchange_tls: Option<ExchangeTls>) -> Self {
        self.exchange_tls = exchange_tls;
        self
    }

    pub fn with_exchange_uuid(mut self, exchange_uuid: Uuid) -> Self {
        self.exchange_uuid = exchange_uuid;
        self
    }
}

impl From<usize> for CircuitConfig {
    fn from(n_workers: usize) -> Self {
        Self::with_workers(n_workers)
    }
}

impl From<NonZeroUsize> for CircuitConfig {
    fn from(n_workers: NonZeroUsize) -> Self {
        Self::with_workers(n_workers.get())
    }
}

impl From<Layout> for CircuitConfig {
    fn from(layout: Layout) -> Self {
        Self {
            layout,
            ..Self::default()
        }
    }
}

impl Runtime {
    /// Instantiate a circuit in a multithreaded runtime.
    ///
    /// Creates a multithreaded runtime with the given `layout`, instantiates
    /// an identical circuit in each worker, by calling `constructor` once per
    /// worker.  `init_circuit` passes each call of `constructor` a new
    /// [`RootCircuit`], in which it should create input operators by calling
    /// [`RootCircuit::dyn_add_input_zset`] and related methods.  Each of these
    /// calls returns an input handle and a `Stream`.  The `constructor` can
    /// call [`Stream`] methods to construct more operators, each of which
    /// yields further `Stream`s.  It can also use [`Stream::output`] to obtain
    /// an output handle.
    ///
    /// The `layout` may be specified as a number of worker threads or as a
    /// [`Layout`].
    ///
    /// Returns a [`DBSPHandle`] that the caller can use to control the circuit
    /// and a user-defined value returned by the constructor.  The
    /// `constructor` should use the latter to return the input and output
    /// handles it obtains, because these allow the caller to feed input into
    /// the circuit and read output from the circuit.
    ///
    /// To ensure that the multithreaded runtime has identical input/output
    /// behavior to a single-threaded circuit, the `constructor` closure
    /// must satisfy certain constraints.  Most importantly, it must create
    /// identical circuits in all worker threads, adding and connecting
    /// operators in the same order.  This ensures that operators that shard
    /// their inputs across workers, e.g.,
    /// [`Stream::join`](`crate::Stream::join`), work correctly.
    /// The closure should return the same value in each worker thread; this
    /// function returns one of these values arbitrarily.
    ///
    /// TODO: Document other requirements.  Not all operators are currently
    /// thread-safe.
    pub fn init_circuit<F, T>(
        config: impl Into<CircuitConfig>,
        constructor: F,
    ) -> Result<(DBSPHandle, T), DbspError>
    where
        F: FnOnce(&mut RootCircuit) -> Result<T, AnyError> + Clone + Send + 'static,
        T: Send + 'static,
    {
        let mut config: CircuitConfig = config.into();
        if let Some(pool) = config.runtime_pool.take() {
            return pool.init(config, constructor);
        }
        let nworkers = config.layout.local_workers().len();

        // When a worker finishes building the circuit, it sends completion status back
        // to us via this channel.  The function returns after receiving a
        // notification from each worker.
        let (init_senders, init_receivers): (Vec<_>, Vec<_>) =
            (0..nworkers).map(|_| bounded(0)).unzip();

        // Channels used to send commands to workers.
        let (command_senders, command_receivers): (Vec<_>, Vec<_>) =
            (0..nworkers).map(|_| bounded(1)).unzip();

        // Channels used to signal command completion to the client.
        let status_waker = Arc::new(AtomicWaker::new());
        let (status_senders, status_receivers): (Vec<_>, Vec<_>) = (0..nworkers)
            .map(|_| {
                let (sender, receiver) = bounded(1);
                (StatusSender::new(sender, status_waker.clone()), receiver)
            })
            .unzip();

        let storage = config.storage.clone();

        let runtime = Self::run(config, move |parker| {
            let worker_index = Runtime::local_worker_offset();

            // Drop all but one channels.  This makes sure that if one of the worker panics
            // or exits, its channel will become disconnected.
            let init_sender = init_senders.into_iter().nth(worker_index).unwrap();
            let status_sender = status_senders.into_iter().nth(worker_index).unwrap();
            let command_receiver = command_receivers.into_iter().nth(worker_index).unwrap();

            // Retain a copy of the constructor: `Command::CreateBootstrapCircuit`
            // re-runs it to build a structurally identical second circuit.
            let bootstrap_constructor = constructor.clone();

            let circuit_fn = |circuit: &mut RootCircuit| {
                let profiler = Profiler::new(circuit);
                constructor(circuit).map(|res| (res, profiler))
            };
            let (mut circuit, profiler) = match RootCircuit::build(circuit_fn) {
                Ok((circuit, (res, profiler))) => {
                    if init_sender.send(Ok((res, circuit.fingerprint()))).is_err() {
                        return;
                    }
                    (circuit, profiler)
                }
                Err(e) => {
                    let _ = init_sender.send(Err(e));
                    return;
                }
            };

            // The bootstrap circuit (the second copy of the circuit used by
            // concurrent bootstrapping), when one exists.  All workers
            // create, step, and destroy their bootstrap circuits in lockstep
            // through broadcast commands; this keeps the per-worker
            // `Runtime::sequence_next` counters, which assign exchange ids,
            // identical across workers.
            let mut bootstrap_circuit: Option<CircuitHandle> = None;

            while !Runtime::kill_in_progress() {
                // Wait for command.
                match command_receiver.try_recv() {
                    Ok(Command::Transaction) => {
                        let status = circuit.transaction().map(|_| Response::Unit);
                        // Send response.
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::StartTransaction) => {
                        let status = circuit.start_transaction().map(|_| Response::Unit);
                        // Send response.
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::CommitTransaction) => {
                        let status = circuit.start_commit_transaction().map(|_| Response::Unit);
                        // Send response.
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::CommitProgress) => {
                        let status = Ok(Response::CommitProgress(circuit.commit_progress()));
                        // Send response.
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::Step) => {
                        let status = circuit
                            .step()
                            .map(|_| Response::CommitComplete(circuit.is_commit_complete()));
                        // Send response.
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::IsBootstrapComplete) => {
                        let complete = circuit.is_replay_complete();
                        if status_sender
                            .send(Ok(Response::BootstrapComplete(complete)))
                            .is_err()
                        {
                            return;
                        };
                    }
                    Ok(Command::CompleteBootstrap) => {
                        let status = circuit.complete_replay().map(|_| Response::Unit);
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::EnableProfiler) => {
                        profiler.enable_cpu_profiler(circuit.runtime_idle());
                        // Send response.
                        if status_sender.send(Ok(Response::Unit)).is_err() {
                            return;
                        }
                    }
                    Ok(Command::RetrieveGraph) => {
                        if status_sender
                            .send(Ok(Response::Graph(profiler.dump_graph())))
                            .is_err()
                        {
                            return;
                        }
                    }
                    Ok(Command::RetrieveProfile { runtime_elapsed }) => {
                        if status_sender
                            .send(Ok(Response::Profile(profiler.profile(runtime_elapsed))))
                            .is_err()
                        {
                            return;
                        }
                    }
                    Ok(Command::PrepareCheckpoint) => {
                        let response = circuit.checkpoint().map(Response::CheckpointPrepared);
                        if status_sender.send(response).is_err() {
                            return;
                        }
                    }
                    Ok(Command::Restore(base)) => {
                        let result = circuit
                            .restore(&base, false)
                            .map(Response::CheckpointRestored);
                        if status_sender.send(result).is_err() {
                            return;
                        }
                    }
                    Ok(Command::GetLir) => {
                        let lir = circuit.lir();
                        if status_sender.send(Ok(Response::Lir(lir))).is_err() {
                            return;
                        }
                    }
                    Ok(Command::SetAutoRebalance(enable)) => {
                        let result = circuit.set_auto_rebalance(enable).map(|_| Response::Unit);
                        if status_sender.send(result).is_err() {
                            return;
                        }
                    }
                    Ok(Command::SetBalancerHintsByGlobalId(hints)) => {
                        let results = hints
                            .into_iter()
                            .map(|(global_node_id, hint)| {
                                circuit.set_balancer_hint_by_global_id(&global_node_id, hint)
                            })
                            .collect::<Vec<Result<(), DbspError>>>();
                        if status_sender
                            .send(Ok(Response::SetBalancerHints(results)))
                            .is_err()
                        {
                            return;
                        }
                    }
                    Ok(Command::SetBalancerHints(hints)) => {
                        let results = hints
                            .into_iter()
                            .map(|(persistent_id, hint)| {
                                circuit.set_balancer_hint(&persistent_id, hint)
                            })
                            .collect::<Vec<Result<(), DbspError>>>();
                        if status_sender
                            .send(Ok(Response::SetBalancerHints(results)))
                            .is_err()
                        {
                            return;
                        }
                    }
                    Ok(Command::GetCurrentBalancerPolicies) => {
                        let policy = circuit.get_current_balancer_policies();
                        if status_sender
                            .send(Ok(Response::CurrentBalancerPolicies(policy)))
                            .is_err()
                        {
                            return;
                        }
                    }
                    Ok(Command::GetCurrentBalancerPolicy(persistent_id)) => {
                        let policy = circuit.get_current_balancer_policy(&persistent_id);
                        if status_sender
                            .send(Ok(Response::CurrentBalancerPolicy(policy)))
                            .is_err()
                        {
                            return;
                        }
                    }
                    #[cfg(any(test, feature = "testing"))]
                    Ok(Command::InjectFatalError) => {
                        let error = DbspError::IO(std::io::Error::other("injected fatal error"));
                        if status_sender.send(Err(error)).is_err() {
                            return;
                        }
                    }
                    Ok(Command::Rebalance) => {
                        circuit.rebalance();
                        if status_sender.send(Ok(Response::Unit)).is_err() {
                            return;
                        }
                    }
                    Ok(Command::StartCompaction) => {
                        circuit.start_compaction();
                        if status_sender.send(Ok(Response::Unit)).is_err() {
                            return;
                        }
                    }
                    Ok(Command::IsCompactionComplete) => {
                        let complete = circuit.is_compaction_complete();
                        if status_sender
                            .send(Ok(Response::IsCompactionComplete(complete)))
                            .is_err()
                        {
                            return;
                        }
                    }
                    Ok(Command::CreateBootstrapCircuit(checkpoint)) => {
                        let status = if bootstrap_circuit.is_some() {
                            Err(DbspError::Runtime(RuntimeError::BootstrapCircuit(
                                "a bootstrap circuit already exists".to_string(),
                            )))
                        } else {
                            // Re-running the constructor produces a circuit
                            // whose nodes have the same `NodeId`s as the main
                            // circuit's, which is what lets bootstrapped
                            // state move between the copies.  The input and
                            // output handles it creates are fresh objects
                            // that the runtime's local store retains but
                            // nothing feeds or drains; the bootstrap
                            // circuit's inputs are driven by replay sources
                            // instead.  No profiler is attached: profiler
                            // hooks are circuit event handlers and do not
                            // affect node ids.
                            let constructor = bootstrap_constructor.clone();
                            RootCircuit::build(move |circuit| constructor(circuit)).and_then(
                                |(mut handle, _catalog)| {
                                    // A fingerprint mismatch means the
                                    // constructor is nondeterministic, which
                                    // also desyncs the per-worker sequence
                                    // counters; fail (fatally, by the
                                    // command protocol) rather than letting
                                    // the exchanges deadlock or cross-wire.
                                    if handle.fingerprint() != circuit.fingerprint() {
                                        return Err(DbspError::Runtime(
                                            RuntimeError::BootstrapCircuit(
                                                "the bootstrap circuit's fingerprint differs \
                                                 from the main circuit's: the circuit \
                                                 constructor is nondeterministic"
                                                    .to_string(),
                                            ),
                                        ));
                                    }
                                    // This handle is the bootstrap copy
                                    // (copy 2): its backfilled output
                                    // operators cache their output for
                                    // transfer at cutover.
                                    let replay_info = match &checkpoint {
                                        Some(base) => handle.restore(base, true)?,
                                        None => None,
                                    };
                                    bootstrap_circuit = Some(handle);
                                    Ok(Response::CheckpointRestored(replay_info))
                                },
                            )
                        };
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::StartBootstrapTransaction) => {
                        let status = match bootstrap_circuit.as_mut() {
                            Some(circuit) => circuit.start_transaction().map(|_| Response::Unit),
                            None => Err(no_bootstrap_circuit()),
                        };
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::CommitBootstrapTransaction) => {
                        let status = match bootstrap_circuit.as_mut() {
                            Some(circuit) => {
                                circuit.start_commit_transaction().map(|_| Response::Unit)
                            }
                            None => Err(no_bootstrap_circuit()),
                        };
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::StepBootstrapCircuit) => {
                        let status = match bootstrap_circuit.as_mut() {
                            Some(circuit) => circuit
                                .step()
                                .map(|_| Response::CommitComplete(circuit.is_commit_complete())),
                            None => Err(no_bootstrap_circuit()),
                        };
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::BootstrapCommitProgress) => {
                        let status = match bootstrap_circuit.as_ref() {
                            Some(circuit) => {
                                Ok(Response::CommitProgress(circuit.commit_progress()))
                            }
                            None => Err(no_bootstrap_circuit()),
                        };
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::DestroyBootstrapCircuit) => {
                        // Dropping the handle runs the circuit's teardown
                        // (`clock_end` plus breaking `Rc` cycles).
                        let status = match bootstrap_circuit.take() {
                            Some(_circuit) => {
                                // If this destroy aborts a concurrent
                                // bootstrap, disarm the main circuit's
                                // recorders so they stop accumulating.
                                circuit.abort_concurrent_bootstrap();
                                Ok(Response::Unit)
                            }
                            None => Err(no_bootstrap_circuit()),
                        };
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::RestoreConcurrent(base)) => {
                        let result = circuit
                            .restore_concurrent(&base)
                            .map(Response::ConcurrentRestore);
                        if status_sender.send(result).is_err() {
                            return;
                        }
                    }
                    Ok(Command::SyncBootstrapCircuit) => {
                        let status = match bootstrap_circuit.as_mut() {
                            Some(bootstrap) => circuit.drain_recorders().and_then(|recorded| {
                                bootstrap.start_sync_replay(recorded)?;
                                bootstrap.start_transaction()?;
                                bootstrap.start_commit_transaction()?;
                                Ok(Response::Unit)
                            }),
                            None => Err(no_bootstrap_circuit()),
                        };
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    Ok(Command::CutoverBootstrapCircuit) => {
                        let status = match bootstrap_circuit.take() {
                            Some(bootstrap) => {
                                // Dropping `bootstrap` after the state
                                // transfer runs the bootstrap circuit's
                                // teardown.
                                circuit.cutover_from(&bootstrap).map(|_| Response::Unit)
                            }
                            None => Err(no_bootstrap_circuit()),
                        };
                        if status_sender.send(status).is_err() {
                            return;
                        }
                    }
                    // Nothing to do: do some housekeeping and relinquish the CPU if there's none
                    // left.
                    Err(TryRecvError::Empty) => {
                        parker.park();
                    }
                    Err(_) => {
                        break;
                    }
                }
            }
        })?;

        // Receive initialization status from all workers and take the return
        // value and fingerprint from the first worker, or the first error among
        // all the workers.
        //
        // The return value should return be the same in all workers (we don't
        // check).
        //
        // The fingerprint might differ between workers (even if the circuit is
        // really the same, because of differing effects of e.g. the "gather"
        // operator).
        let result = init_receivers
            .into_iter()
            .map(|receiver| {
                receiver.recv().unwrap_or_else(|_| {
                    Err(DbspError::Runtime(RuntimeError::WorkerPanic {
                        panic_info: runtime.collect_panic_info(),
                    }))
                })
            })
            .reduce(|old, new| {
                if old.is_ok() && new.is_err() {
                    new
                } else {
                    old
                }
            })
            .unwrap();
        let (ret, fingerprint) = match result {
            Err(error) => {
                let _ = runtime.kill();
                return Err(error);
            }
            Ok(result) => result,
        };

        let (backend, init_checkpoint, defer_restore) = match storage {
            Some(storage) => (
                Some(storage.backend.clone()),
                storage.init_checkpoint,
                storage.defer_restore,
            ),
            None => (None, None, false),
        };
        let mut dbsp = DBSPHandle::new(
            backend,
            runtime,
            command_senders,
            status_receivers,
            fingerprint,
            status_waker,
        )?;
        // When `defer_restore` is set the caller drives a concurrent bootstrap
        // (`start_concurrent_bootstrap`) instead of the automatic stop-the-world
        // restore; the circuit comes up un-restored and the caller supplies the
        // checkpoint base itself.
        if let Some(init_checkpoint) = init_checkpoint
            && !defer_restore
        {
            dbsp.send_restore(init_checkpoint.to_string().into())?;
        }

        Ok((dbsp, ret))
    }
}

/// The error returned by bootstrap-circuit commands when no bootstrap
/// circuit exists.
fn no_bootstrap_circuit() -> DbspError {
    DbspError::Runtime(RuntimeError::BootstrapCircuit(
        "no bootstrap circuit exists".to_string(),
    ))
}

/// The phase of an in-progress concurrent bootstrap, tracked on
/// [`DBSPHandle`] to order its orchestration methods.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConcurrentBootstrapPhase {
    /// The bootstrap circuit is replaying checkpointed state in the
    /// background while the main circuit serves pre-existing views.
    Backfill,
    /// The recorders' contents are being replayed into the bootstrap
    /// circuit; the main circuit must not process new inputs.
    Synchronizing,
}

/// Coordinator-side mirror of the bootstrap circuit's lifecycle, tracked on
/// [`DBSPHandle`] to validate bootstrap-circuit commands before
/// broadcasting them.  Validation must happen on the coordinator: a worker
/// that responds with an error (e.g., `StepWithoutTransaction` from the
/// scheduler) kills the whole pipeline, including the healthy main circuit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BootstrapCircuitState {
    /// No bootstrap circuit exists.
    None,
    /// A bootstrap circuit exists, with no transaction in progress.
    Idle,
    /// A transaction is in progress on the bootstrap circuit.
    InTransaction,
    /// The bootstrap circuit's transaction is committing; stepping it
    /// returns `true` when the commit completes.
    Committing,
}

#[derive(Clone)]
pub(super) enum Command {
    StartTransaction,
    Step,
    CommitTransaction,
    CommitProgress,
    Transaction,
    IsBootstrapComplete,
    CompleteBootstrap,
    EnableProfiler,
    /// Retrieve the circuit graph
    RetrieveGraph,
    RetrieveProfile {
        runtime_elapsed: Duration,
    },
    GetLir,
    PrepareCheckpoint,
    Restore(StoragePath),
    SetBalancerHintsByGlobalId(Vec<(GlobalNodeId, BalancerHint)>),
    SetBalancerHints(Vec<(String, BalancerHint)>),
    GetCurrentBalancerPolicies,
    GetCurrentBalancerPolicy(String),
    Rebalance,
    SetAutoRebalance(bool),
    StartCompaction,
    IsCompactionComplete,
    /// Build the bootstrap circuit: a second copy of the circuit, built from
    /// the same constructor as the main one (see
    /// [`DBSPHandle::create_bootstrap_circuit`]).  When a checkpoint path is
    /// given, the bootstrap circuit is restored from it and prepared for
    /// replay (see [`CircuitHandle::restore`]).
    CreateBootstrapCircuit(Option<StoragePath>),
    StartBootstrapTransaction,
    CommitBootstrapTransaction,
    StepBootstrapCircuit,
    /// Report the bootstrap circuit's transaction-commit progress.
    BootstrapCommitProgress,
    DestroyBootstrapCircuit,
    /// Restore the main circuit from a checkpoint for concurrent
    /// bootstrapping (see [`CircuitHandle::restore_concurrent`]).
    RestoreConcurrent(StoragePath),
    /// Drain the main circuit's recorders into the bootstrap circuit's
    /// replay sources and start the synchronization transaction.
    SyncBootstrapCircuit,
    /// Install the bootstrap circuit's state into the main circuit,
    /// reactivate the full main circuit, and delete the bootstrap circuit.
    CutoverBootstrapCircuit,
    /// Test-only: every worker replies with an error that is fatal.
    #[cfg(any(test, feature = "testing"))]
    InjectFatalError,
}

impl Command {
    /// Returns true if a worker's error reply to this command can leave the
    /// workers out of step, so that the runtime must be killed.
    ///
    /// Returns false only for commands that do not change circuit state, so
    /// that the circuit stays usable after an error.
    pub(super) fn error_is_fatal(&self) -> bool {
        match self {
            // Takes in-memory snapshots of operator state.  It writes no files
            // and does no exchange between workers.
            Command::PrepareCheckpoint => false,

            Command::StartTransaction
            | Command::Step
            | Command::CommitTransaction
            | Command::CommitProgress
            | Command::Transaction
            | Command::IsBootstrapComplete
            | Command::CompleteBootstrap
            | Command::EnableProfiler
            | Command::RetrieveGraph
            | Command::RetrieveProfile { .. }
            | Command::GetLir
            | Command::Restore(_)
            | Command::SetBalancerHintsByGlobalId(_)
            | Command::SetBalancerHints(_)
            | Command::GetCurrentBalancerPolicies
            | Command::GetCurrentBalancerPolicy(_)
            | Command::Rebalance
            | Command::SetAutoRebalance(_)
            | Command::StartCompaction
            | Command::IsCompactionComplete
            | Command::CreateBootstrapCircuit(_)
            | Command::StartBootstrapTransaction
            | Command::CommitBootstrapTransaction
            | Command::StepBootstrapCircuit
            | Command::BootstrapCommitProgress
            | Command::DestroyBootstrapCircuit
            | Command::RestoreConcurrent(_)
            | Command::SyncBootstrapCircuit
            | Command::CutoverBootstrapCircuit => true,

            #[cfg(any(test, feature = "testing"))]
            Command::InjectFatalError => true,
        }
    }
}

impl Debug for Command {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Command::StartTransaction => write!(f, "StartTransaction"),
            Command::Step => write!(f, "Step"),
            Command::CommitTransaction => write!(f, "CommitTransaction"),
            Command::CommitProgress => write!(f, "CommitProgress"),
            Command::Transaction => write!(f, "Transaction"),
            Command::IsBootstrapComplete => write!(f, "IsBootstrapComplete"),
            Command::CompleteBootstrap => write!(f, "CompleteBootstrap"),
            Command::EnableProfiler => write!(f, "EnableProfiler"),
            Command::RetrieveGraph => write!(f, "RetrieveGraph"),
            Command::RetrieveProfile { runtime_elapsed } => f
                .debug_struct("RetrieveProfile")
                .field("runtime_elapsed", runtime_elapsed)
                .finish(),
            Command::GetLir => write!(f, "GetLir"),
            Command::PrepareCheckpoint => write!(f, "PrepareCheckpoint"),
            Command::Restore(path) => f.debug_tuple("Restore").field(path).finish(),
            Command::SetBalancerHintsByGlobalId(hints) => f
                .debug_tuple("SetBalancerHintsByGlobalId")
                .field(hints)
                .finish(),
            Command::SetBalancerHints(hints) => {
                f.debug_tuple("SetBalancerHints").field(hints).finish()
            }
            Command::GetCurrentBalancerPolicies => write!(f, "GetCurrentBalancerPolicies"),
            Command::GetCurrentBalancerPolicy(persistent_id) => f
                .debug_tuple("GetCurrentBalancerPolicy")
                .field(persistent_id)
                .finish(),
            Command::Rebalance => write!(f, "Rebalance"),
            Command::SetAutoRebalance(enable) => {
                f.debug_tuple("SetAutoRebalance").field(enable).finish()
            }
            Command::StartCompaction => write!(f, "StartCompaction"),
            Command::IsCompactionComplete => write!(f, "IsCompactionComplete"),
            Command::CreateBootstrapCircuit(checkpoint) => f
                .debug_tuple("CreateBootstrapCircuit")
                .field(checkpoint)
                .finish(),
            Command::StartBootstrapTransaction => write!(f, "StartBootstrapTransaction"),
            Command::CommitBootstrapTransaction => write!(f, "CommitBootstrapTransaction"),
            Command::StepBootstrapCircuit => write!(f, "StepBootstrapCircuit"),
            Command::BootstrapCommitProgress => write!(f, "BootstrapCommitProgress"),
            Command::DestroyBootstrapCircuit => write!(f, "DestroyBootstrapCircuit"),
            Command::RestoreConcurrent(path) => {
                f.debug_tuple("RestoreConcurrent").field(path).finish()
            }
            Command::SyncBootstrapCircuit => write!(f, "SyncBootstrapCircuit"),
            Command::CutoverBootstrapCircuit => write!(f, "CutoverBootstrapCircuit"),
            #[cfg(any(test, feature = "testing"))]
            Command::InjectFatalError => write!(f, "InjectFatalError"),
        }
    }
}

#[derive(Debug)]
pub(super) enum Response {
    Unit,
    CommitComplete(bool),
    BootstrapComplete(bool),
    IsCompactionComplete(bool),
    CommitProgress(CommitProgress),
    Graph(Graph),
    Profile(WorkerProfile),
    CheckpointPrepared(Vec<Box<dyn OperatorCheckpoint>>),
    CheckpointRestored(Option<BootstrapInfo>),
    ConcurrentRestore(ConcurrentRestoreOutcome),
    Lir(LirCircuit),
    SetBalancerHints(Vec<Result<(), DbspError>>),
    CurrentBalancerPolicies(BTreeMap<GlobalNodeId, PartitioningPolicy>),
    CurrentBalancerPolicy(Result<PartitioningPolicy, DbspError>),
}

#[derive(Clone, Debug)]
pub(super) struct StatusSender {
    sender: Option<Sender<Result<Response, DbspError>>>,
    waker: Arc<AtomicWaker>,
}

impl StatusSender {
    pub(super) fn new(
        sender: Sender<Result<Response, DbspError>>,
        waker: Arc<AtomicWaker>,
    ) -> Self {
        Self {
            sender: Some(sender),
            waker,
        }
    }
    pub(super) fn send(
        &self,
        result: Result<Response, DbspError>,
    ) -> Result<(), crossbeam::channel::SendError<Result<Response, DbspError>>> {
        let result = self.sender.as_ref().unwrap().send(result);
        self.waker.wake();
        result
    }
}

impl Drop for StatusSender {
    fn drop(&mut self) {
        drop(self.sender.take());
        self.waker.wake();
    }
}

// Command completion can be waited on from inside another executor, too.
pub(super) fn wait_for_command<F: std::future::Future>(future: F) -> F::Output {
    struct Wake(crossbeam::sync::Unparker);
    impl std::task::Wake for Wake {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }
    let parker = crossbeam::sync::Parker::new();
    let waker = std::task::Waker::from(Arc::new(Wake(parker.unparker().clone())));
    let mut context = std::task::Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(result) => return result,
            Poll::Pending => parker.park(),
        }
    }
}

#[derive(Debug)]
struct PendingCommand {
    transaction_start: Option<Instant>,
    error_is_fatal: bool,
    remaining: Vec<bool>,
}

enum AsyncReplyOutcome {
    Ok,
    NonFatalError(DbspError),
    WorkerError(DbspError),
    Disconnected,
    Abandoned,
}

/// A handle to control the execution of a circuit in a multithreaded runtime.
#[derive(Debug)]
pub struct DBSPHandle {
    status_waker: Arc<AtomicWaker>,
    pending_command: Option<PendingCommand>,

    /// Time elapsed while the circuit is executing a step, multiplied by the
    /// number of foreground and background threads.
    runtime_elapsed: Duration,

    /// The underlying runtime.
    ///
    /// Normally this will be some runtime, but we take it out if we need to
    /// kill the runtime.
    runtime: Option<RuntimeHandle>,

    /// Channels used to send commands to workers.
    command_senders: Vec<Sender<Command>>,

    /// Channels used to receive command completion status from workers.
    status_receivers: Vec<Receiver<Result<Response, DbspError>>>,

    /// For creating checkpoints, if we can.
    checkpointer: Option<Arc<Mutex<Checkpointer>>>,

    /// Circuit fingerprint.
    fingerprint: u64,

    /// Information about operators that participate in bootstrapping the new parts of the circuit.
    bootstrap_info: Option<BootstrapInfo>,

    /// What the most recent restore from a checkpoint read, for
    /// [`Self::restored_batch_versions`].  It has no entries if the circuit did
    /// not start from a checkpoint.
    restored_batch_versions: RestoredBatchVersions,

    /// The bootstrap circuit's lifecycle state (see
    /// [`Self::create_bootstrap_circuit`]).
    bootstrap_circuit_state: BootstrapCircuitState,

    /// Information about an in-progress *concurrent* bootstrap (see
    /// [`Self::start_concurrent_bootstrap`]).
    ///
    /// Kept separate from `bootstrap_info`, which describes a replay running
    /// in the main circuit and drives its auto-completion after every
    /// transaction; a concurrent bootstrap's replay runs in the bootstrap
    /// circuit and completes through its own commit.
    concurrent_bootstrap_info: Option<BootstrapInfo>,

    /// The phase of the in-progress concurrent bootstrap if there is one in progress.
    concurrent_bootstrap_phase: Option<ConcurrentBootstrapPhase>,

    /// While a transaction is open on the main circuit (started with
    /// [`Self::start_transaction`] and not yet committed), this is the time at
    /// which it started.
    main_transaction_start: Option<Instant>,

    /// Sticky flag set when a concurrent bootstrap is aborted (see
    /// [`Self::destroy_bootstrap_circuit`]).
    concurrent_bootstrap_aborted: bool,
}
pub struct WorkersCommitProgress(BTreeMap<u16, CommitProgress>);

impl Default for WorkersCommitProgress {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkersCommitProgress {
    pub fn new() -> Self {
        WorkersCommitProgress(BTreeMap::new())
    }

    pub fn insert(&mut self, worker_id: u16, progress: CommitProgress) {
        debug_assert!(!self.0.contains_key(&worker_id));
        self.0.insert(worker_id, progress);
    }

    pub fn summary(&self) -> CommitProgressSummary {
        let mut result = CommitProgressSummary::new();

        for worker_progress in self.0.values() {
            // println!(
            //     "{worker} in progress: {}",
            //     worker_progress
            //         .get_in_progress()
            //         .keys()
            //         .map(|k| k.to_string())
            //         .join(", ")
            // );
            result.merge(&worker_progress.summary());
        }

        result
    }
}

/// Describes `versions`, the batches restored from a checkpoint, for the log.
///
/// # Arguments
///
/// * `versions` - the number of batches, indexed by the runtime version that
///   wrote them.
/// * `current` - the version of this runtime, if known.
///
/// # Returns
///
/// One line, or `None` if no batches were restored.
fn summarize_batch_versions(
    versions: &RestoredBatchVersions,
    current: Option<&str>,
) -> Option<String> {
    let total: usize = versions.values().sum();
    if total == 0 {
        return None;
    }
    let counts = versions
        .iter()
        .map(|(version, count)| match version.as_deref() {
            None => format!("{count} by an unknown version"),
            Some(version) if Some(version) == current => {
                format!("{count} by {version} (this version)")
            }
            Some(version) => format!("{count} by {version}"),
        })
        .collect::<Vec<_>>()
        .join(", ");
    Some(format!(
        "restored {total} batches from the checkpoint, written by runtime versions: {counts}"
    ))
}

impl DBSPHandle {
    pub(super) fn new(
        backend: Option<Arc<dyn StorageBackend>>,
        runtime: RuntimeHandle,
        command_senders: Vec<Sender<Command>>,
        status_receivers: Vec<Receiver<Result<Response, DbspError>>>,
        fingerprint: u64,
        status_waker: Arc<AtomicWaker>,
    ) -> Result<Self, DbspError> {
        // TODO: We allow the circuit to change between suspend and resume in Persistent mode;
        // we therefore only validate the fingerprint in ephemeral mode; however it can sometimes
        // be useful to validate it in persistent mode too, e.g., when recovering after a crash.
        // In that case, do we need to change the checkpointer logic to only validate the
        // fingerprint of the last checkpoint (it currently checks all checkpoints in the backend
        // directory)?
        let checkpointer = backend
            .map(|backend| {
                let checkpointer = Checkpointer::new(backend)?;
                if runtime.runtime().get_mode() == Mode::Ephemeral {
                    checkpointer.verify_fingerprint(fingerprint)?;
                };
                Ok::<_, DbspError>(checkpointer)
            })
            .transpose()?
            .map(|checkpointer| Arc::new(Mutex::new(checkpointer)));
        Ok(Self {
            status_waker,
            pending_command: None,
            runtime: Some(runtime),
            command_senders,
            status_receivers,
            checkpointer,
            fingerprint,
            runtime_elapsed: Duration::ZERO,
            bootstrap_info: None,
            restored_batch_versions: RestoredBatchVersions::new(),
            bootstrap_circuit_state: BootstrapCircuitState::None,
            concurrent_bootstrap_info: None,
            concurrent_bootstrap_phase: None,
            main_transaction_start: None,
            concurrent_bootstrap_aborted: false,
        })
    }

    pub fn runtime(&self) -> &Runtime {
        self.runtime.as_ref().unwrap().runtime()
    }

    /// Returns the number of batches that the most recent restore from a
    /// checkpoint read, indexed by the runtime version that wrote them.
    ///
    /// The result has no entries if the circuit did not start from a
    /// checkpoint.
    pub fn restored_batch_versions(&self) -> &RestoredBatchVersions {
        &self.restored_batch_versions
    }

    fn kill_inner(&mut self) -> ThreadResult<()> {
        self.command_senders.clear();
        self.status_receivers.clear();
        self.pending_command = None;
        self.runtime.take().unwrap().kill()
    }

    fn kill_async(&mut self) {
        self.command_senders.clear();
        self.status_receivers.clear();
        self.pending_command = None;
        self.runtime.take().unwrap().kill_async()
    }

    fn collect_panic_info(&self) -> Option<Vec<(usize, ThreadType, WorkerPanicInfo)>> {
        self.runtime
            .as_ref()
            .map(|runtime| runtime.collect_panic_info())
    }

    fn channel_error(&self) -> DbspError {
        let panic_info = self.collect_panic_info().unwrap_or_default();
        if panic_info.is_empty()
            && self
                .runtime
                .as_ref()
                .is_some_and(|handle| handle.runtime().is_pooled())
        {
            DbspError::Runtime(RuntimeError::Terminated)
        } else {
            DbspError::Runtime(RuntimeError::WorkerPanic { panic_info })
        }
    }

    fn panicked(&self) -> bool {
        self.runtime
            .as_ref()
            .is_some_and(|runtime| runtime.panicked())
    }

    fn broadcast_command<F>(&mut self, command: Command, mut handler: F) -> Result<(), DbspError>
    where
        F: FnMut(usize, Response),
    {
        self.check_pool_command(&command)?;
        self.finish_pending_command()?;
        if self.runtime.is_none() {
            return Err(DbspError::Runtime(RuntimeError::Terminated));
        }

        // Send command.
        for (worker, sender) in self.command_senders.iter().enumerate() {
            if sender.send(command.clone()).is_err() {
                let error = self.channel_error();

                // Worker thread panicked. Exit without waiting for all workers to exit
                // to avoid deadlocks due to workers waiting for each other.
                self.kill_async();
                return Err(error);
            }
            self.runtime.as_ref().unwrap().unpark_worker(worker);
        }

        // Use `Select` to wait for responses from all workers simultaneously.
        // This way if one of the workers panics, leaving other workers waiting
        // for it in exchange operators, we won't deadlock waiting for these
        // workers.  The panic receiver covers a worker that never replies
        // because it is blocked on a background thread that panicked.
        let panic_receiver = self.runtime.as_ref().unwrap().panic_receiver();
        let mut select = Select::new();
        for receiver in self.status_receivers.iter() {
            select.recv(receiver);
        }
        let panic_index = select.recv(&panic_receiver);

        fn handle_panic(this: &mut DBSPHandle) -> Result<(), DbspError> {
            // Retrieve panic info before killing the circuit.
            let error = this.channel_error();
            this.kill_async();

            Err(error)
        }

        // Receive responses.  After a non-fatal error, keep receiving, so that
        // no stale reply is left for the next command.
        let mut error = None;
        for _ in 0..self.status_receivers.len() {
            let ready = select.select();
            let worker = ready.index();
            // A panic may preempt pending replies; the command fails either way.
            if worker == panic_index {
                let _ = ready.recv(&panic_receiver);
                return handle_panic(self);
            }

            match ready.recv(&self.status_receivers[worker]) {
                Err(_) => return handle_panic(self),
                Ok(Err(e)) if command.error_is_fatal() => {
                    let _ = self.kill_inner();
                    return Err(e);
                }
                Ok(Err(e)) => {
                    error.get_or_insert(e);
                }
                Ok(Ok(resp)) => handler(worker, resp),
            }
        }
        if self.panicked() {
            return handle_panic(self);
        }

        error.map_or(Ok(()), Err)
    }

    /// Like [`Self::broadcast_command`], but waits for the responses without
    /// blocking the calling thread.
    ///
    /// Dropping the future leaves the command in flight; the next command on
    /// this handle drains its replies before submitting new work.
    async fn broadcast_command_async<F>(
        &mut self,
        command: Command,
        handler: F,
    ) -> Result<(), DbspError>
    where
        F: FnMut(usize, Response),
    {
        self.check_pool_command(&command)?;
        if self.pending_command.is_some() {
            self.finish_pending_command_async(false).await?;
        }
        if self.runtime.is_none() {
            return Err(DbspError::Runtime(RuntimeError::Terminated));
        }

        let error_is_fatal = command.error_is_fatal();
        for (worker, sender) in self.command_senders.iter().enumerate() {
            if sender.send(command.clone()).is_err() {
                let error = self.channel_error();
                self.kill_async();
                return Err(error);
            }
            self.runtime.as_ref().unwrap().unpark_worker(worker);
        }
        self.pending_command = Some(PendingCommand {
            transaction_start: None,
            error_is_fatal,
            remaining: vec![true; self.status_receivers.len()],
        });
        self.receive_pending_command_async(false, handler).await
    }

    fn unicast_command(&mut self, worker: usize, command: Command) -> Result<Response, DbspError> {
        self.check_pool_command(&command)?;
        self.finish_pending_command()?;
        if self.runtime.is_none() {
            return Err(DbspError::Runtime(RuntimeError::Terminated));
        }

        // Send command.
        let error_is_fatal = command.error_is_fatal();
        if self.command_senders[worker].send(command).is_err() {
            let error = self.channel_error();

            // Worker thread panicked. Exit without waiting for all workers to exit
            // to avoid deadlocks due to workers waiting for each other.
            self.kill_async();
            return Err(error);
        }
        self.runtime.as_ref().unwrap().unpark_worker(worker);

        // The worker never replies if it is blocked on a background thread
        // that panicked.
        let panic_receiver = self.runtime.as_ref().unwrap().panic_receiver();
        let mut select = Select::new();
        let reply_index = select.recv(&self.status_receivers[worker]);
        select.recv(&panic_receiver);
        let ready = select.select();
        if ready.index() != reply_index {
            let _ = ready.recv(&panic_receiver);
            return handle_panic(self);
        }
        let reply = match ready.recv(&self.status_receivers[worker]) {
            Err(_) => return handle_panic(self),
            Ok(Err(e)) if error_is_fatal => {
                let _ = self.kill_inner();
                return Err(e);
            }
            Ok(Err(e)) => return Err(e),
            Ok(Ok(resp)) => resp,
        };

        // Receive responses.
        fn handle_panic(this: &mut DBSPHandle) -> Result<Response, DbspError> {
            // Retrieve panic info before killing the circuit.
            let error = this.channel_error();
            this.kill_async();

            Err(error)
        }
        if self.panicked() {
            return handle_panic(self);
        }

        Ok(reply)
    }

    /// Check if the bootstrap is complete and clear bootstrap info if it is.
    ///
    /// Should be called after a step or transaction is completed.
    fn check_bootstrap_complete(&mut self) -> Result<(), DbspError> {
        if self.bootstrap_in_progress() {
            let mut replay_complete = Vec::with_capacity(self.status_receivers.len());

            let result =
                self.broadcast_command(Command::IsBootstrapComplete, |_worker, response| {
                    let Response::BootstrapComplete(complete) = response else {
                        panic!("Expected BootstrapComplete response, got {response:?}");
                    };
                    replay_complete.push(complete);
                });

            result?;

            if replay_complete.iter().all(|complete| *complete) {
                info!("Bootstrap complete");
                self.send_complete_bootstrap()?;
            }
        }

        Ok(())
    }

    fn check_main_circuit_available(&self) -> Result<(), DbspError> {
        if self.concurrent_bootstrap_phase == Some(ConcurrentBootstrapPhase::Synchronizing) {
            return Err(DbspError::Runtime(RuntimeError::BootstrapCircuit(
                "the main circuit cannot process transactions while a concurrent bootstrap \
                 is synchronizing"
                    .to_string(),
            )));
        }
        Ok(())
    }

    /// Start and instantly commit a transaction, waiting for the commit to complete.
    /// Returns an error if the main circuit must not process transactions
    /// right now: during the synchronization phase of a concurrent
    /// bootstrap deltas applied to the boundary streams are no longer
    /// recorded, so they would be silently missing from the bootstrapped
    /// views after cutover.
    pub fn transaction(&mut self) -> Result<(), DbspError> {
        wait_for_command(self.transaction_inner(true))
    }

    /// Execute a transaction without blocking the submitting thread.
    ///
    /// Dropping the future leaves submitted work running. The next command on
    /// this handle first resolves that transaction; killing the handle cancels it.
    pub async fn transaction_async(&mut self) -> Result<(), DbspError> {
        self.transaction_inner(false).await
    }

    async fn transaction_inner(&mut self, join_on_fatal: bool) -> Result<(), DbspError> {
        self.check_pool_command(&Command::Transaction)?;
        if self.pending_command.is_some() {
            self.finish_pending_command_async(join_on_fatal).await?;
        }
        self.check_main_circuit_available()?;
        if self.runtime.is_none() {
            return Err(DbspError::Runtime(RuntimeError::Terminated));
        }
        for (worker, sender) in self.command_senders.iter().enumerate() {
            if sender.send(Command::Transaction).is_err() {
                let error = self.channel_error();
                self.kill_async();
                return Err(error);
            }
            self.runtime.as_ref().unwrap().unpark_worker(worker);
        }
        self.pending_command = Some(PendingCommand {
            transaction_start: Some(Instant::now()),
            error_is_fatal: true,
            remaining: vec![true; self.status_receivers.len()],
        });
        self.receive_pending_command_async(join_on_fatal, |_, resp| {
            let Response::Unit = resp else {
                unreachable!("transaction returned a non-unit response");
            };
        })
        .await
    }

    fn finish_pending_command(&mut self) -> Result<(), DbspError> {
        if self.pending_command.is_some() {
            wait_for_command(self.finish_pending_command_async(true))?;
        }
        Ok(())
    }

    async fn finish_pending_command_async(&mut self, join_on_fatal: bool) -> Result<(), DbspError> {
        self.receive_pending_command_async(join_on_fatal, |_, _| {})
            .await
    }

    async fn receive_pending_command_async<F>(
        &mut self,
        join_on_fatal: bool,
        mut handler: F,
    ) -> Result<(), DbspError>
    where
        F: FnMut(usize, Response),
    {
        // A worker blocked on a panicked merger never replies and never sees
        // a kill, so wake on a panic as well as on a kill.
        let runtime = self.runtime.as_ref().unwrap().runtime();
        let (cancellation, panic) = (runtime.cancellation_token(), runtime.panic_token());
        let abandoned = futures::future::select(
            Box::pin(cancellation.cancelled()),
            Box::pin(panic.cancelled()),
        );
        let mut first_error = None;
        let receive = futures::future::poll_fn(|cx| {
            self.status_waker.register(cx.waker());
            let pending = self.pending_command.as_mut().unwrap();
            for (worker, remaining) in pending.remaining.iter_mut().enumerate() {
                if !*remaining {
                    continue;
                }
                match self.status_receivers[worker].try_recv() {
                    Ok(Ok(response)) => {
                        *remaining = false;
                        handler(worker, response);
                    }
                    Ok(Err(error)) => {
                        *remaining = false;
                        if pending.error_is_fatal {
                            return Poll::Ready(AsyncReplyOutcome::WorkerError(error));
                        }
                        first_error.get_or_insert(error);
                    }
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => {
                        return Poll::Ready(AsyncReplyOutcome::Disconnected);
                    }
                }
            }
            if pending.remaining.iter().any(|remaining| *remaining) {
                Poll::Pending
            } else {
                Poll::Ready(match first_error.take() {
                    Some(error) => AsyncReplyOutcome::NonFatalError(error),
                    None => AsyncReplyOutcome::Ok,
                })
            }
        });
        let outcome = match futures::future::select(Box::pin(receive), abandoned).await {
            futures::future::Either::Left((outcome, _)) => outcome,
            futures::future::Either::Right(_) => AsyncReplyOutcome::Abandoned,
        };
        let pending = self.pending_command.take().unwrap();
        if let Some(start) = pending.transaction_start {
            DBSP_STEP.fetch_add(1, Ordering::Relaxed);
            DBSP_STEP_LATENCY_MICROSECONDS
                .lock()
                .unwrap()
                .record_elapsed(start);
            if let Some(handle) = &self.runtime {
                if let Some(elapsed) = handle.pooled_execution_elapsed() {
                    self.runtime_elapsed = elapsed;
                } else {
                    self.runtime_elapsed += start.elapsed()
                        * handle.runtime().layout().local_workers().len() as u32
                        * 2;
                }
            }
        }
        if self.panicked() {
            let error = self.channel_error();
            self.kill_async();
            return Err(error);
        }
        match outcome {
            AsyncReplyOutcome::Ok => {
                if pending.transaction_start.is_some() {
                    self.check_bootstrap_complete()?;
                }
                Ok(())
            }
            AsyncReplyOutcome::NonFatalError(error) => Err(error),
            AsyncReplyOutcome::WorkerError(error) => {
                if join_on_fatal {
                    let _ = self.kill_inner();
                } else {
                    self.kill_async();
                }
                Err(error)
            }
            AsyncReplyOutcome::Disconnected => {
                let error = self.channel_error();
                self.kill_async();
                Err(error)
            }
            AsyncReplyOutcome::Abandoned => {
                let panic_info = self.collect_panic_info().unwrap_or_default();
                let error = DbspError::Runtime(if panic_info.is_empty() {
                    RuntimeError::Terminated
                } else {
                    RuntimeError::WorkerPanic { panic_info }
                });
                self.kill_async();
                Err(error)
            }
        }
    }

    fn check_pool_command(&self, command: &Command) -> Result<(), DbspError> {
        if let Some(handle) = &self.runtime
            && handle.runtime().on_own_pool_thread()
        {
            return Err(unsupported(
                "submitting commands from a worker of the same pool",
            ));
        }
        if self
            .runtime
            .as_ref()
            .is_some_and(|handle| handle.runtime().is_pooled())
        {
            match command {
                Command::PrepareCheckpoint
                | Command::Restore(_)
                | Command::IsBootstrapComplete
                | Command::CompleteBootstrap
                | Command::CreateBootstrapCircuit(_)
                | Command::StartBootstrapTransaction
                | Command::CommitBootstrapTransaction
                | Command::StepBootstrapCircuit
                | Command::BootstrapCommitProgress
                | Command::DestroyBootstrapCircuit
                | Command::RestoreConcurrent(_)
                | Command::SyncBootstrapCircuit
                | Command::CutoverBootstrapCircuit => {
                    return Err(unsupported("checkpoint restore and bootstrap"));
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Start a transaction.
    ///
    /// A transaction consists of a sequence of steps that evaluate a set of inputs for a single logical
    /// clock tick.
    ///
    /// Transaction lifecycle:
    ///
    /// ```text
    ///                              is_commit_complete() = true
    ///    ┌────────────────────────────────────────────────────────────────────────────────────┐
    ///    ▼                                                                                    │
    /// ┌───────┐      start_transaction()      ┌───────────┐ start_commit_transaction()  ┌─────┴────┐
    /// │ idle  ├──────────────────────────────►│in progress├────────────────────────────►│committing│
    /// └───────┘                               └────────┬──┘                             └─────────┬┘
    ///                                           ▲      │                                    ▲     │
    ///                                           └──────┘                                    └─────┘
    ///                                            step()                                      step()
    /// ```
    ///
    /// The value of the circuit's logical clock remains unchanged during the transaction.
    /// The clock advances between transactions.
    pub fn start_transaction(&mut self) -> Result<(), DbspError> {
        self.check_main_circuit_available()?;
        let start = Instant::now();
        let result = self.broadcast_command(Command::StartTransaction, |_, _| {});
        if let Some(handle) = self.runtime.as_ref() {
            self.runtime_elapsed +=
                start.elapsed() * handle.runtime().layout().local_workers().len() as u32 * 2;
        }
        if result.is_ok() {
            self.main_transaction_start = Some(start);
        }
        result
    }

    /// Evaluate the circuit for a single step.
    ///
    /// In the `in progress` state of the transaction, this method always returns `false`.
    ///
    /// In the `committing` state, this method returns `true` when the commit is complete and
    /// the circuit has produced all outputs for the inputs received during the transaction.
    pub fn step(&mut self) -> Result<bool, DbspError> {
        let start = Instant::now();
        let mut commit_complete = Vec::with_capacity(self.status_receivers.len());

        let result = self.broadcast_command(Command::Step, |_worker, response| {
            let Response::CommitComplete(complete) = response else {
                panic!("Expected CommitComplete response, got {response:?}");
            };
            commit_complete.push(complete);
        });
        if let Some(handle) = self.runtime.as_ref() {
            self.runtime_elapsed +=
                start.elapsed() * handle.runtime().layout().local_workers().len() as u32 * 2;
        }

        result?;

        let commit_complete = commit_complete.iter().any(|complete| *complete);

        if commit_complete {
            debug!("Commit complete");
            if let Some(main_transaction_start) = self.main_transaction_start.take() {
                DBSP_STEP.fetch_add(1, Ordering::Relaxed);
                DBSP_STEP_LATENCY_MICROSECONDS
                    .lock()
                    .unwrap()
                    .record_elapsed(main_transaction_start);
            }
            self.check_bootstrap_complete()?;
        }

        Ok(commit_complete)
    }

    /// Start committing the current transaction by forcing all operators to process
    /// their inputs to completion.
    ///
    /// The caller must invoke `step` repeatedly until the commit is complete.
    pub fn start_commit_transaction(&mut self) -> Result<(), DbspError> {
        let start = Instant::now();
        let result = self.broadcast_command(Command::CommitTransaction, |_, _| {});
        if let Some(handle) = self.runtime.as_ref() {
            self.runtime_elapsed +=
                start.elapsed() * handle.runtime().layout().local_workers().len() as u32 * 2;
        }
        result
    }

    /// Creates the bootstrap circuit: a second copy of the circuit, built on
    /// every worker thread from the same constructor as the main circuit.
    ///
    /// Concurrent bootstrapping uses the bootstrap circuit to backfill new
    /// and modified operators from a checkpoint while the main circuit keeps
    /// updating pre-existing views.  The copy's nodes have the same `NodeId`s
    /// as the main circuit's (both are built by the same constructor), which
    /// is what lets bootstrapped state move between the copies when the
    /// backfill completes.
    ///
    /// The bootstrap circuit is driven in lockstep on all workers through
    /// [`Self::start_bootstrap_transaction`],
    /// [`Self::start_commit_bootstrap_transaction`], and
    /// [`Self::step_bootstrap_circuit`], and deleted with
    /// [`Self::destroy_bootstrap_circuit`].
    ///
    /// # Resource usage
    ///
    /// Building the copy registers its exchange, input, and output objects
    /// in the runtime's local store, which retains them until runtime
    /// teardown — they are not reclaimed by
    /// [`Self::destroy_bootstrap_circuit`].  The cost per create/destroy
    /// cycle is small (empty mailboxes and counters), and the expected use
    /// is one bootstrap circuit per process lifetime.  While the bootstrap
    /// circuit replays storage-backed state, its spines spill to storage
    /// like the main circuit's; capacity planning should expect transient
    /// disk-usage growth proportional to the bootstrapped region's state.
    ///
    /// # Errors
    ///
    /// Fails if a bootstrap circuit already exists.
    pub fn create_bootstrap_circuit(&mut self) -> Result<(), DbspError> {
        self.check_bootstrap_circuit_state(&[BootstrapCircuitState::None], "create")?;
        self.broadcast_command(Command::CreateBootstrapCircuit(None), |_, _| {})?;
        self.bootstrap_circuit_state = BootstrapCircuitState::Idle;
        Ok(())
    }

    /// Returns an error unless the bootstrap circuit's state is one of
    /// `expected`.
    fn check_bootstrap_circuit_state(
        &self,
        expected: &[BootstrapCircuitState],
        operation: &str,
    ) -> Result<(), DbspError> {
        self.check_pool_command(&Command::CreateBootstrapCircuit(None))?;
        if expected.contains(&self.bootstrap_circuit_state) {
            Ok(())
        } else {
            Err(DbspError::Runtime(RuntimeError::BootstrapCircuit(format!(
                "cannot {operation} in bootstrap-circuit state {:?} (expected one of {expected:?})",
                self.bootstrap_circuit_state,
            ))))
        }
    }

    /// Starts a concurrent bootstrap from the checkpoint at `base`.
    ///
    /// Concurrent bootstrapping populates new and modified parts of the
    /// circuit without interrupting the pre-existing parts:
    ///
    /// 1. The main circuit restores from the checkpoint, schedules only its
    ///    pre-existing region, and arms recorders that capture the changes
    ///    flowing into the bootstrapped region (see
    ///    [`CircuitHandle::restore_concurrent`]).
    /// 2. A bootstrap circuit is created and restored from the same
    ///    checkpoint, prepared to replay the bootstrapped region exactly as
    ///    a non-concurrent bootstrap would (see [`CircuitHandle::restore`]).
    /// 3. A transaction is started and committed on the bootstrap circuit;
    ///    the replay makes progress as the caller pumps
    ///    [`Self::step_bootstrap_circuit`], which returns `true` when the
    ///    replay has completed.  The main circuit processes transactions
    ///    normally throughout.
    ///
    /// Returns [`ConcurrentRestoreOutcome::UpToDate`], leaving the circuit
    /// fully active with no bootstrap circuit created, if the checkpoint
    /// matches the circuit; returns [`ConcurrentRestoreOutcome::FellBack`]
    /// if the bootstrapped region cannot be processed concurrently.
    ///
    /// On [`ConcurrentRestoreOutcome::Concurrent`], complete the bootstrap
    /// with [`Self::step_bootstrap_circuit`] (pump until `true`),
    /// [`Self::sync_concurrent_bootstrap`], pump again, and
    /// [`Self::complete_concurrent_bootstrap`].
    pub fn start_concurrent_bootstrap(
        &mut self,
        base: StoragePath,
    ) -> Result<ConcurrentRestoreOutcome, DbspError> {
        self.check_bootstrap_circuit_state(
            &[BootstrapCircuitState::None],
            "start a concurrent bootstrap",
        )?;
        if self.bootstrap_info.is_some() {
            return Err(DbspError::Runtime(RuntimeError::BootstrapCircuit(
                "cannot start a concurrent bootstrap while a non-concurrent bootstrap \
                 is in progress"
                    .to_string(),
            )));
        }

        // Restore the main circuit; all workers must report the same
        // outcome (divergence is unrecoverable, as in
        // `collect_restore_info`).
        let mut worker_outcomes = BTreeMap::<usize, ConcurrentRestoreOutcome>::new();
        take_restored_batch_versions(self.runtime());
        self.broadcast_command(Command::RestoreConcurrent(base.clone()), |worker, resp| {
            let Response::ConcurrentRestore(outcome) = resp else {
                panic!("Expected concurrent restore response, got {resp:?}");
            };
            worker_outcomes.insert(worker, outcome);
        })?;
        self.report_restored_batches();
        for i in 1..worker_outcomes.len() {
            if worker_outcomes[&i] != worker_outcomes[&0] {
                let _ = self.kill_inner();
                return Err(DbspError::Scheduler(SchedulerError::ReplayInfoConflict {
                    error: format!(
                        "worker 0 and worker {i} returned different outcomes during a \
                         concurrent restore; this can be caused by a bug or data corruption: \
                         worker 0: {:?}, worker {i}: {:?}",
                        worker_outcomes[&0], worker_outcomes[&i],
                    ),
                }));
            }
        }
        let outcome = worker_outcomes
            .remove(&0)
            .expect("at least one worker must respond");

        let main_info = match outcome {
            ConcurrentRestoreOutcome::UpToDate => {
                // The checkpoint matches the circuit: the main circuit is
                // fully active, and there is nothing to bootstrap.
                return Ok(ConcurrentRestoreOutcome::UpToDate);
            }
            ConcurrentRestoreOutcome::FellBack { reason, info } => {
                // The main circuit is running the replay itself, exactly as
                // after a non-concurrent restore; the standard
                // `check_bootstrap_complete` machinery completes it.
                info!(
                    "Concurrent bootstrap not possible ({reason}); falling back to a \
                     non-concurrent bootstrap"
                );
                self.bootstrap_info.clone_from(&info);
                return Ok(ConcurrentRestoreOutcome::FellBack { reason, info });
            }
            ConcurrentRestoreOutcome::Concurrent(info) => info,
        };

        let bootstrap_info = self.collect_restore_info(
            Command::CreateBootstrapCircuit(Some(base)),
            "bootstrap-circuit restore",
        )?;
        // The bootstrap circuit read the same checkpoint as the main circuit,
        // which already reported it.
        take_restored_batch_versions(self.runtime());
        // The workers hold bootstrap circuits from this point on; the only
        // non-fatal failure below is the cross-copy comparison, after which
        // the caller can clean up with `destroy_bootstrap_circuit`.
        self.bootstrap_circuit_state = BootstrapCircuitState::Idle;

        // Both computations analyze the same checkpoint against structurally
        // identical circuits, so they must agree.
        if bootstrap_info.as_ref() != Some(&main_info) {
            return Err(DbspError::Scheduler(SchedulerError::ReplayInfoConflict {
                error: format!(
                    "the main circuit and the bootstrap circuit returned different replay info \
                     for the same checkpoint; this can be caused by a bug or data corruption;\n  \
                     main circuit: {main_info:?}\n  bootstrap circuit: {bootstrap_info:?}"
                ),
            }));
        }

        // Run the replay as one large background transaction; each
        // `step_bootstrap_circuit` call replays a bounded chunk.
        self.start_bootstrap_transaction()?;
        self.start_commit_bootstrap_transaction()?;

        self.concurrent_bootstrap_info = Some(main_info.clone());
        self.concurrent_bootstrap_phase = Some(ConcurrentBootstrapPhase::Backfill);

        Ok(ConcurrentRestoreOutcome::Concurrent(main_info))
    }

    /// Starts the synchronization phase of a concurrent bootstrap: the
    /// changes that the main circuit recorded on the boundary streams since
    /// the bootstrap started are replayed into the bootstrap circuit.
    ///
    /// The backfill must have completed ([`Self::step_bootstrap_circuit`]
    /// returned `true`).  The main circuit must not process transactions
    /// between this call and [`Self::complete_concurrent_bootstrap`]: inputs
    /// it would apply to the boundary streams are no longer recorded.
    ///
    /// The caller pumps [`Self::step_bootstrap_circuit`] until it returns
    /// `true`, then calls [`Self::complete_concurrent_bootstrap`].
    pub fn sync_concurrent_bootstrap(&mut self) -> Result<(), DbspError> {
        if self.concurrent_bootstrap_phase != Some(ConcurrentBootstrapPhase::Backfill) {
            return Err(DbspError::Runtime(RuntimeError::BootstrapCircuit(format!(
                "cannot synchronize in concurrent-bootstrap phase {:?} (expected Backfill)",
                self.concurrent_bootstrap_phase,
            ))));
        }
        // `Idle` means the backfill transaction's commit has completed.
        self.check_bootstrap_circuit_state(
            &[BootstrapCircuitState::Idle],
            "start the synchronization transaction",
        )?;
        if self.main_transaction_start.is_some() {
            return Err(DbspError::Runtime(RuntimeError::BootstrapCircuit(
                "cannot start the synchronization transaction while the main circuit has \
                 a transaction in progress"
                    .to_string(),
            )));
        }

        self.broadcast_command(Command::SyncBootstrapCircuit, |_, _| {})?;
        self.bootstrap_circuit_state = BootstrapCircuitState::Committing;
        self.concurrent_bootstrap_phase = Some(ConcurrentBootstrapPhase::Synchronizing);
        Ok(())
    }

    /// Completes a concurrent bootstrap: installs the state the bootstrap
    /// circuit computed for the backfilled nodes into the main circuit,
    /// reactivates the full main circuit, and deletes the bootstrap circuit.
    ///
    /// The synchronization transaction must have completed
    /// ([`Self::step_bootstrap_circuit`] returned `true` after
    /// [`Self::sync_concurrent_bootstrap`]).
    pub fn complete_concurrent_bootstrap(&mut self) -> Result<(), DbspError> {
        if self.concurrent_bootstrap_phase != Some(ConcurrentBootstrapPhase::Synchronizing) {
            return Err(DbspError::Runtime(RuntimeError::BootstrapCircuit(format!(
                "cannot cut over in concurrent-bootstrap phase {:?} (expected Synchronizing)",
                self.concurrent_bootstrap_phase,
            ))));
        }
        // `Idle` means the synchronization transaction's commit has
        // completed.
        self.check_bootstrap_circuit_state(&[BootstrapCircuitState::Idle], "cut over")?;

        self.broadcast_command(Command::CutoverBootstrapCircuit, |_, _| {})?;
        self.bootstrap_circuit_state = BootstrapCircuitState::None;
        self.concurrent_bootstrap_info = None;
        self.concurrent_bootstrap_phase = None;
        Ok(())
    }

    /// Broadcasts `command`, which must produce a
    /// [`Response::CheckpointRestored`] on every worker, and checks that all
    /// workers computed identical replay info.
    fn collect_restore_info(
        &mut self,
        command: Command,
        what: &str,
    ) -> Result<Option<BootstrapInfo>, DbspError> {
        let mut worker_replay_info = BTreeMap::<usize, Option<BootstrapInfo>>::new();

        self.broadcast_command(command, |worker, resp| {
            let Response::CheckpointRestored(replay_info) = resp else {
                panic!("Expected checkpoint restore response, got {resp:?}");
            };
            worker_replay_info.insert(worker, replay_info);
        })?;

        for i in 1..worker_replay_info.len() {
            if worker_replay_info[&i] != worker_replay_info[&0] {
                let mut info = Vec::new();
                for j in 0..worker_replay_info.len() {
                    info.push(format!(
                        "  worker {j} replay info: {:?}",
                        worker_replay_info[&j]
                    ));
                }
                let info = info.join("\n");
                // Workers that disagree on the replay info have divergent
                // scheduler state; the lockstep invariants are
                // unrecoverable, so kill the pipeline.
                let _ = self.kill_inner();
                return Err(DbspError::Scheduler(SchedulerError::ReplayInfoConflict {
                    error: format!(
                        "worker 0 and worker {i} returned different replay info during {what}; \
                         this can be caused by a bug or data corruption; replay info\n{info}"
                    ),
                }));
            }
        }

        Ok(worker_replay_info.remove(&0).flatten())
    }

    /// Returns information about an in-progress concurrent bootstrap, or
    /// `None` if no concurrent bootstrap is in progress.
    pub fn concurrent_bootstrap_info(&self) -> &Option<BootstrapInfo> {
        &self.concurrent_bootstrap_info
    }

    /// Starts a transaction on the bootstrap circuit (see
    /// [`Self::create_bootstrap_circuit`]).
    ///
    /// The bootstrap circuit's transaction is independent of the main
    /// circuit's: the two circuits have separate schedulers and can be in
    /// different transaction states.
    pub fn start_bootstrap_transaction(&mut self) -> Result<(), DbspError> {
        self.check_bootstrap_circuit_state(&[BootstrapCircuitState::Idle], "start a transaction")?;
        self.broadcast_command(Command::StartBootstrapTransaction, |_, _| {})?;
        self.bootstrap_circuit_state = BootstrapCircuitState::InTransaction;
        Ok(())
    }

    /// Starts committing the bootstrap circuit's current transaction.  The
    /// caller must invoke [`Self::step_bootstrap_circuit`] repeatedly until
    /// it returns `true`.
    pub fn start_commit_bootstrap_transaction(&mut self) -> Result<(), DbspError> {
        self.check_bootstrap_circuit_state(
            &[BootstrapCircuitState::InTransaction],
            "commit a transaction",
        )?;
        self.broadcast_command(Command::CommitBootstrapTransaction, |_, _| {})?;
        self.bootstrap_circuit_state = BootstrapCircuitState::Committing;
        Ok(())
    }

    /// Evaluates the bootstrap circuit for a single step on every worker.
    ///
    /// Returns `true` when the bootstrap circuit's commit is complete (see
    /// [`Self::step`] for the transaction state machine).
    pub fn step_bootstrap_circuit(&mut self) -> Result<bool, DbspError> {
        self.check_bootstrap_circuit_state(
            &[
                BootstrapCircuitState::InTransaction,
                BootstrapCircuitState::Committing,
            ],
            "step",
        )?;
        let start = Instant::now();
        let mut commit_complete = Vec::with_capacity(self.status_receivers.len());

        let result = self.broadcast_command(Command::StepBootstrapCircuit, |_worker, response| {
            let Response::CommitComplete(complete) = response else {
                panic!("Expected CommitComplete response, got {response:?}");
            };
            commit_complete.push(complete);
        });
        if let Some(handle) = self.runtime.as_ref() {
            // Bootstrap stepping is deliberately charged to the same time
            // base as the main circuit: `runtime_elapsed` measures total
            // worker occupancy, and the workers are busy either way.
            self.runtime_elapsed +=
                start.elapsed() * handle.runtime().layout().local_workers().len() as u32 * 2;
        }

        result?;

        // Commit completion is a cross-worker consensus inside the
        // scheduler, so all workers report the same value.
        let commit_complete = commit_complete.iter().any(|complete| *complete);
        if commit_complete {
            self.bootstrap_circuit_state = BootstrapCircuitState::Idle;
        }
        Ok(commit_complete)
    }

    /// Deletes the bootstrap circuit on every worker.
    ///
    /// Aborts an in-progress concurrent bootstrap (see
    /// [`Self::start_concurrent_bootstrap`]); the main circuit continues to
    /// serve its pre-existing views, and the only way to populate the
    /// bootstrapped views afterwards is to restart from a checkpoint.
    ///
    /// # Errors
    ///
    /// Fails if no bootstrap circuit exists or if it has a transaction in
    /// progress: tearing down a circuit mid-transaction trips operators'
    /// end-of-clock invariant checks.  Pump
    /// [`Self::step_bootstrap_circuit`] until it returns `true` first.
    pub fn destroy_bootstrap_circuit(&mut self) -> Result<(), DbspError> {
        self.check_bootstrap_circuit_state(&[BootstrapCircuitState::Idle], "destroy")?;
        self.broadcast_command(Command::DestroyBootstrapCircuit, |_, _| {})?;
        self.bootstrap_circuit_state = BootstrapCircuitState::None;
        if self.concurrent_bootstrap_info.is_some() {
            // Aborting a concurrent bootstrap leaves the backfilled nodes
            // empty; see `concurrent_bootstrap_aborted`.
            self.concurrent_bootstrap_aborted = true;
        }
        self.concurrent_bootstrap_info = None;
        self.concurrent_bootstrap_phase = None;
        Ok(())
    }

    /// Convenience method that calls `start_commit_transaction` and then repeatedly calls `step`
    /// until the commit is complete.
    pub fn commit_transaction(&mut self) -> Result<(), DbspError> {
        self.start_commit_transaction()?;

        loop {
            let commit_complete = self.step()?;
            if commit_complete {
                return Ok(());
            }
        }
    }

    /// Estimated commit progress.
    pub fn commit_progress(&mut self) -> Result<WorkersCommitProgress, DbspError> {
        let mut progress = WorkersCommitProgress::new();

        self.broadcast_command(Command::CommitProgress, |worker, response| {
            let Response::CommitProgress(worker_progress) = response else {
                panic!("Expected CommitProgress response, got {response:?}");
            };
            progress.insert(worker as u16, worker_progress);
        })?;

        Ok(progress)
    }

    /// The bootstrap circuit's transaction-commit progress, aggregated across
    /// workers.
    ///
    /// Reports the commit progress of the bootstrap circuit's in-flight
    /// transaction -- the backfill transaction during a concurrent bootstrap,
    /// then the synchronization transaction. The summary is empty while no
    /// commit is in progress (e.g. inputs are still being replayed).
    pub fn bootstrap_commit_progress(&mut self) -> Result<WorkersCommitProgress, DbspError> {
        self.check_bootstrap_circuit_state(
            &[
                BootstrapCircuitState::Idle,
                BootstrapCircuitState::InTransaction,
                BootstrapCircuitState::Committing,
            ],
            "report commit progress",
        )?;

        let mut progress = WorkersCommitProgress::new();

        self.broadcast_command(Command::BootstrapCommitProgress, |worker, response| {
            let Response::CommitProgress(worker_progress) = response else {
                panic!("Expected CommitProgress response, got {response:?}");
            };
            progress.insert(worker as u16, worker_progress);
        })?;

        Ok(progress)
    }

    /// The circuit has been resumed from a checkpoint and is currently bootstrapping the modified part of the circuit.
    pub fn bootstrap_in_progress(&self) -> bool {
        self.bootstrap_info.is_some()
    }

    /// In the bootstrap mode, returns information about operators involved in bootstrapping.
    pub fn bootstrap_info(&self) -> &Option<BootstrapInfo> {
        &self.bootstrap_info
    }

    /// Returns the time elapsed while the circuit is executing a step,
    /// multiplied by the number of foreground and background threads.
    /// For a pooled circuit, returns its accumulated foreground execution time,
    /// excluding time waiting in the pool queue and asynchronous merger work.
    pub fn runtime_elapsed(&self) -> Duration {
        if let Some(elapsed) = self
            .runtime
            .as_ref()
            .and_then(RuntimeHandle::pooled_execution_elapsed)
        {
            return elapsed;
        }
        self.runtime_elapsed
    }

    /// Fingerprint of this circuit.
    pub fn fingerprint(&self) -> u64 {
        self.fingerprint
    }

    /// Reset circuit state to the point of the given Commit.
    ///
    /// If the circuit needs bootstrapping new operators, put it in the bootstrap mode.
    fn send_restore(&mut self, base: StoragePath) -> Result<(), DbspError> {
        take_restored_batch_versions(self.runtime());
        self.bootstrap_info =
            self.collect_restore_info(Command::Restore(base), "restart from a checkpoint")?;
        self.report_restored_batches();

        if let Some(bootstrap_info) = &self.bootstrap_info {
            info!(
                "Circuit restored from checkpoint, bootstrapping new parts of the circuit: {bootstrap_info:?}"
            );
        }

        Ok(())
    }

    /// Collects and logs the batches that the main circuit's restore from a
    /// checkpoint just read.
    ///
    /// The caller discards the count with [`take_restored_batch_versions`]
    /// before the restore, so that the count covers only that restore.
    fn report_restored_batches(&mut self) {
        self.restored_batch_versions = take_restored_batch_versions(self.runtime());
        if let Some(summary) = summarize_batch_versions(
            &self.restored_batch_versions,
            RuntimeVersion::current().get().as_deref(),
        ) {
            info!("{summary}");
        }
    }

    /// Notifies workers to exit the replay phase and start normal operation
    /// (during the replay phase only the operators involved in replay are scheduled).
    fn send_complete_bootstrap(&mut self) -> Result<(), DbspError> {
        self.broadcast_command(Command::CompleteBootstrap, |_, _| {})?;

        self.bootstrap_info = None;

        Ok(())
    }

    fn checkpointer(&self) -> Result<&Arc<Mutex<Checkpointer>>, DbspError> {
        self.check_pool_command(&Command::PrepareCheckpoint)?;
        self.checkpointer
            .as_ref()
            .ok_or(DbspError::Storage(StorageError::StorageDisabled))
    }

    /// Allows creating a new checkpoint by taking a consistent snapshot of the
    /// state in dbsp.
    pub fn checkpoint(&mut self) -> CheckpointBuilder<'_> {
        CheckpointBuilder::new(self)
    }

    /// List all currently available checkpoints.
    pub fn list_checkpoints(&mut self) -> Result<Vec<CheckpointMetadata>, DbspError> {
        self.checkpointer()?.lock().unwrap().list_checkpoints()
    }

    /// Removes the checkpoints that the pipeline no longer needs after it
    /// writes a checkpoint, except those whose UUID is in `except`.  See
    /// [Checkpointer::gc_checkpoint].
    ///
    /// Returns the UUIDs of the removed checkpoints.
    pub fn gc_checkpoint(
        &mut self,
        except: HashSet<uuid::Uuid>,
        multihost: bool,
    ) -> Result<HashSet<uuid::Uuid>, DbspError> {
        // Make sure we don't GC during concurrent bootstrapping. The bootstrapping
        // circuit may hold on to batches no longer used by the primary circuit.
        self.check_bootstrap_circuit_state(
            &[BootstrapCircuitState::None],
            "garbage-collect checkpoints",
        )?;
        self.checkpointer()?
            .lock()
            .unwrap()
            .gc_checkpoint(except, multihost)
    }

    /// Removes the checkpoints that are older than `uuid`, except those whose
    /// UUID is in `except`.  See [Checkpointer::gc_checkpoints_before].
    ///
    /// Returns the UUIDs of the removed checkpoints.
    pub fn gc_checkpoints_before(
        &mut self,
        except: HashSet<uuid::Uuid>,
        uuid: uuid::Uuid,
    ) -> Result<HashSet<uuid::Uuid>, DbspError> {
        // See `gc_checkpoint`.
        self.check_bootstrap_circuit_state(
            &[BootstrapCircuitState::None],
            "garbage-collect checkpoints",
        )?;
        self.checkpointer()?
            .lock()
            .unwrap()
            .gc_checkpoints_before(except, uuid)
    }

    /// Enable CPU profiler.
    ///
    /// Enable recording of CPU usage info.  When CPU profiling is enabled,
    /// [`Self::retrieve_profile`] returns CPU usage info along with memory
    /// usage and other circuit metadata.  CPU profiling introduces small
    /// runtime overhead.
    pub fn enable_cpu_profiler(&mut self) -> Result<(), DbspError> {
        self.broadcast_command(Command::EnableProfiler, |_, _| {})
    }

    pub fn retrieve_profile(&mut self) -> Result<DbspProfile, DbspError> {
        let mut profiles = vec![Default::default(); self.status_receivers.len()];
        let mut graphs = vec![Default::default(); self.status_receivers.len()];

        self.broadcast_command(
            Command::RetrieveProfile {
                runtime_elapsed: self.runtime_elapsed(),
            },
            |worker, resp| {
                if let Response::Profile(prof) = resp {
                    profiles[worker] = prof;
                }
            },
        )?;

        self.broadcast_command(Command::RetrieveGraph, |worker, resp| {
            // They are all identical, but the command returns one per worker.
            if let Response::Graph(graph) = resp {
                graphs[worker] = graph;
            }
        })?;

        Ok(DbspProfile {
            hosts: vec![HostProfile::local(self.runtime().layout())],
            ..DbspProfile::new(profiles, graphs.pop())
        })
    }

    /// Like [`Self::retrieve_profile`], but does not block the calling thread.
    pub async fn retrieve_profile_async(&mut self) -> Result<DbspProfile, DbspError> {
        let mut profiles = vec![Default::default(); self.status_receivers.len()];
        let mut graphs = vec![Default::default(); self.status_receivers.len()];

        self.broadcast_command_async(
            Command::RetrieveProfile {
                runtime_elapsed: self.runtime_elapsed(),
            },
            |worker, resp| {
                if let Response::Profile(prof) = resp {
                    profiles[worker] = prof;
                }
            },
        )
        .await?;

        self.broadcast_command_async(Command::RetrieveGraph, |worker, resp| {
            // They are all identical, but the command returns one per worker.
            if let Response::Graph(graph) = resp {
                graphs[worker] = graph;
            }
        })
        .await?;

        Ok(DbspProfile {
            hosts: vec![HostProfile::local(self.runtime().layout())],
            ..DbspProfile::new(profiles, graphs.pop())
        })
    }

    pub fn lir(&mut self) -> Result<LirCircuit, DbspError> {
        let mut lirs = vec![Default::default(); self.status_receivers.len()];

        self.broadcast_command(Command::GetLir, |worker, resp| {
            if let Response::Lir(lir) = resp {
                lirs[worker] = lir;
            }
        })?;

        Ok(lirs.remove(0))
    }

    /// Terminate the execution of the circuit, exiting all worker threads.
    ///
    /// If one or more of the worker threads panics, returns the argument the
    /// `panic!` macro was called with (see `std::thread::Result`).
    ///
    /// This is the preferred way of killing a circuit.  Simply dropping the
    /// handle will have the same effect, but without reporting the error
    /// status.
    pub fn kill(mut self) -> ThreadResult<()> {
        if self.runtime.is_none() {
            return Ok(());
        }

        self.kill_inner()
    }

    /// Enable/disable automatic rebalancing of the circuit.
    ///
    /// When enabled, the circuit will automatically rebalance skewed joins based on internal
    /// heuristics. Rebalancing can introduce pipeline stalls.
    ///
    /// When disabled, the circuit will not automatically rebalance skewed joins. Rebalancing can
    /// be triggered explicitly by calling `rebalance`.
    pub fn set_auto_rebalance(&mut self, enable: bool) -> Result<(), DbspError> {
        self.broadcast_command(Command::SetAutoRebalance(enable), |_, resp| {
            let Response::Unit = resp else {
                panic!("Expected Unit response, got {resp:?}");
            };
        })?;
        Ok(())
    }

    /// Whether adaptive joins are enabled for this circuit
    /// (`dev_tweaks.adaptive_joins`). When disabled, the circuit uses plain hash
    /// joins that never register with the balancer, so balancer hints have no effect.
    ///
    /// Compiler-generated circuit code gates its `set_balancer_hint` calls on this;
    /// when disabled it logs a warning that the hints are being skipped (the generated
    /// crate cannot log directly).
    pub fn adaptive_joins_enabled(&self) -> bool {
        let enabled = self
            .runtime
            .as_ref()
            .is_some_and(|runtime| runtime.runtime().adaptive_joins());
        if !enabled {
            warn!(
                "ignoring balancer hints: adaptive joins are disabled (dev_tweaks.adaptive_joins)"
            );
        }
        enabled
    }

    pub fn set_balancer_hint_by_global_id(
        &mut self,
        global_node_id: &GlobalNodeId,
        hint: BalancerHint,
    ) -> Result<(), DbspError> {
        let mut result =
            self.set_balancer_hints_by_global_id(vec![(global_node_id.clone(), hint)])?;
        result.pop().unwrap()
    }

    /// Set the balancer hint for the stream with the given persistent id.
    ///
    /// - `persistent_id` must exist in the circuit and belong to an input stream of a
    ///   balancing join operator. In practice, this means that the circuit should be running
    ///   in `Persistent` mode and the stream should have a persistent id assigned using
    ///   `set_persistent_id`.
    ///
    /// # Errors
    ///
    /// Fails if the above requirements are not met or the hint cannot be enforced in the current state,
    /// e.g., if the user is setting Broadcast policy on both inputs to a join.
    pub fn set_balancer_hint(
        &mut self,
        persistent_id: &str,
        hint: BalancerHint,
    ) -> Result<(), DbspError> {
        let mut result = self.set_balancer_hints(vec![(persistent_id.to_string(), hint)])?;
        result.pop().unwrap()
    }

    pub fn set_balancer_hints_by_global_id(
        &mut self,
        hints: Vec<(GlobalNodeId, BalancerHint)>,
    ) -> Result<Vec<Result<(), DbspError>>, DbspError> {
        let mut results = Vec::new();

        self.broadcast_command(Command::SetBalancerHintsByGlobalId(hints), |_, resp| {
            let Response::SetBalancerHints(worker_results) = resp else {
                panic!("Expected SetBalancerHints response, got {resp:?}");
            };
            results = worker_results;
        })?;

        Ok(results)
    }

    /// Set multiple balancer hints.
    ///
    /// Applies hints one by one.
    pub fn set_balancer_hints(
        &mut self,
        hints: Vec<(String, BalancerHint)>,
    ) -> Result<Vec<Result<(), DbspError>>, DbspError> {
        let mut results = Vec::new();

        self.broadcast_command(Command::SetBalancerHints(hints), |_, resp| {
            let Response::SetBalancerHints(worker_results) = resp else {
                panic!("Expected SetBalancerHints response, got {resp:?}");
            };
            results = worker_results;
        })?;

        Ok(results)
    }

    /// Get the current balancer policies for all operators in the circuit.
    pub fn get_current_balancer_policies(
        &mut self,
    ) -> Result<BTreeMap<GlobalNodeId, PartitioningPolicy>, DbspError> {
        let resp = self.unicast_command(0, Command::GetCurrentBalancerPolicies)?;

        let Response::CurrentBalancerPolicies(policy) = resp else {
            panic!("Expected GetCurrentBalancerPolicies response, got {resp:?}");
        };
        Ok(policy)
    }

    /// Get the current balancer policy for the operator with the given persistent id.
    pub fn get_current_balancer_policy(
        &mut self,
        persistent_id: &str,
    ) -> Result<PartitioningPolicy, DbspError> {
        let resp = self.unicast_command(
            0,
            Command::GetCurrentBalancerPolicy(persistent_id.to_string()),
        )?;

        let Response::CurrentBalancerPolicy(policy) = resp else {
            panic!("Expected GetCurrentBalancerPolicy response, got {resp:?}");
        };
        policy
    }

    pub fn rebalance(&mut self) -> Result<(), DbspError> {
        self.broadcast_command(Command::Rebalance, |_, _| {})?;
        Ok(())
    }

    /// Test-only: makes every worker fail a command with an error that is
    /// fatal, so that the runtime is killed from the calling thread, as it is
    /// for a real fatal error.
    #[cfg(any(test, feature = "testing"))]
    pub fn inject_fatal_error(&mut self) -> Result<(), DbspError> {
        self.broadcast_command(Command::InjectFatalError, |_, _| {})
    }

    pub fn start_compaction(&mut self) -> Result<(), DbspError> {
        self.broadcast_command(Command::StartCompaction, |_, _| {})?;
        Ok(())
    }

    /// Returns `true` when background compaction has fully converged on every
    /// worker: all compaction requests have been processed, no merge is in
    /// progress, and each spine has been reduced to at most one batch.
    ///
    /// This is a non-blocking point-in-time snapshot.  Callers that need to
    /// wait for compaction to finish should call
    /// [`wait_for_compaction`](Self::wait_for_compaction) or poll this method.
    pub fn is_compaction_complete(&mut self) -> Result<bool, DbspError> {
        let mut complete = true;
        self.broadcast_command(Command::IsCompactionComplete, |_, response| {
            if let Response::IsCompactionComplete(c) = response {
                complete &= c;
            }
        })?;
        Ok(complete)
    }

    /// Block until background compaction has fully converged on every worker,
    /// or until `timeout` elapses.
    ///
    /// Polls [`is_compaction_complete`](Self::is_compaction_complete) with
    /// exponential back-off, starting at 1 ms and doubling each iteration up
    /// to a cap of 1 s.
    ///
    /// Returns `Ok(())` when compaction is complete, or an error if the
    /// circuit fails or the timeout expires.
    pub fn wait_for_compaction(
        &mut self,
        timeout: std::time::Duration,
    ) -> Result<(), anyhow::Error> {
        use std::thread;
        use std::time::Instant;

        const INITIAL_SLEEP_MS: u64 = 1;
        const MAX_SLEEP_MS: u64 = 1_000;

        let deadline = Instant::now() + timeout;
        let mut sleep_ms = INITIAL_SLEEP_MS;

        loop {
            if self.is_compaction_complete()? {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                anyhow::bail!("timed out after {timeout:?} waiting for compaction to complete");
            }
            let sleep = std::time::Duration::from_millis(sleep_ms).min(remaining);
            thread::sleep(sleep);
            sleep_ms = (sleep_ms * 2).min(MAX_SLEEP_MS);
        }
    }
}

impl Drop for DBSPHandle {
    fn drop(&mut self) {
        if self.runtime.is_some() {
            let _ = self.kill_inner();
        }
    }
}

/// Checkpoint builder.
#[derive(Debug)]
pub struct CheckpointBuilder<'a> {
    handle: &'a mut DBSPHandle,
    name: Option<String>,
    steps: Option<u64>,
    processed_records: Option<u64>,
    multihost_uuid: Option<Uuid>,
}

impl<'a> CheckpointBuilder<'a> {
    fn new(handle: &'a mut DBSPHandle) -> Self {
        Self {
            handle,
            name: None,
            steps: None,
            processed_records: None,
            multihost_uuid: None,
        }
    }

    /// Gives the checkpoint a name.
    pub fn with_name(self, name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            ..self
        }
    }

    /// Adds `steps` to the checkpoint to be created.
    pub fn with_steps(self, steps: u64) -> Self {
        Self {
            steps: Some(steps),
            ..self
        }
    }

    /// Adds `processed_records` to the checkpoint to be created.
    pub fn with_processed_records(self, processed_records: u64) -> Self {
        Self {
            processed_records: Some(processed_records),
            ..self
        }
    }

    /// Marks the checkpoint to be created as part of the multihost checkpoint
    /// `multihost_uuid`, if it is `Some`.
    pub fn with_multihost_uuid(self, multihost_uuid: Option<Uuid>) -> Self {
        Self {
            multihost_uuid,
            ..self
        }
    }

    /// Prepares, commits, and publishes the checkpoint.
    ///
    /// This combines [prepare](Self::prepare) with
    /// [CheckpointCommitter::commit] and [CheckpointPublisher::publish].
    /// Callers can manually run the separate steps to do them in a separate
    /// thread or to wait between committing and publishing.
    pub fn run(self) -> Result<CheckpointMetadata, DbspError> {
        self.prepare()
            .and_then(CheckpointCommitter::commit)
            .and_then(CheckpointPublisher::publish)
    }

    /// Prepares the checkpoint and returns a committer that can be used to
    /// commit and publish it later.
    pub fn prepare(self) -> Result<CheckpointCommitter, DbspError> {
        // Don't allow checkpointing during concurrent bootstrapping.
        // Both circuit copies derive checkpoint file names from the same
        // persistent ids, so checkpointing while a bootstrap circuit exists
        // is undefined; additionally, the bootstrap circuit reads batch
        // files of the checkpoint it restores from, which checkpoint GC
        // could delete.
        self.handle
            .check_bootstrap_circuit_state(&[BootstrapCircuitState::None], "create a checkpoint")?;
        if self.handle.concurrent_bootstrap_phase.is_some()
            || self.handle.concurrent_bootstrap_aborted
        {
            return Err(DbspError::Runtime(RuntimeError::BootstrapCircuit(
                "cannot create a checkpoint while a concurrent bootstrap is in progress \
                 or after one was aborted"
                    .to_string(),
            )));
        }

        let checkpointer = self.handle.checkpointer()?.clone();

        // Write an empty catalog before the UUID directory is created by
        // operators.  This prevents read_checkpoints from seeing orphaned UUID
        // directories during the first checkpoint commit on fresh storage.
        checkpointer.lock().unwrap().ensure_catalog_exists()?;

        let mut worker_checkpoints = Vec::new();
        self.handle
            .broadcast_command(Command::PrepareCheckpoint, |_worker, resp| {
                let Response::CheckpointPrepared(r) = resp else {
                    panic!("Expected checkpoint response, got {resp:?}");
                };
                worker_checkpoints.push(r);
            })?;
        Ok(CheckpointCommitter {
            runtime: self.handle.runtime().clone(),
            checkpointer,
            worker_checkpoints,
            fingerprint: self.handle.fingerprint,
            name: self.name,
            steps: self.steps,
            processed_records: self.processed_records,
            multihost_uuid: self.multihost_uuid,
        })
    }
}

/// Size of the private buffer cache of each thread that writes a checkpoint.
///
/// A size of 0 is not a good choice because writing a batch file does read back
/// the file trailer when it transforms itself into a reader in `into_reader`.
const CHECKPOINT_THREAD_CACHE_BYTES: usize = 64 * 1024;

/// Time between log messages about the progress of a slow checkpoint commit.
const CHECKPOINT_PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

/// First phase of checkpoint commit.
///
/// The first phase writes all the data for the checkpoint into its directory.
/// It does not update the checkpoint catalog, so the checkpoint is not yet
/// visible.  This gives the client a chance to wait for output connectors to
/// complete the output corresponding to the checkpoint, and to write its own
/// state into the checkpoint directory, before publication in the second phase.
pub struct CheckpointCommitter {
    runtime: Runtime,
    checkpointer: Arc<Mutex<Checkpointer>>,
    /// For each worker, the checkpoints of its operators.
    worker_checkpoints: Vec<Vec<Box<dyn OperatorCheckpoint>>>,
    fingerprint: u64,
    name: Option<String>,
    steps: Option<u64>,
    processed_records: Option<u64>,
    multihost_uuid: Option<Uuid>,
}

impl CheckpointCommitter {
    /// Executes the first phase of checkpoint commit.
    ///
    /// Committing a checkpoint writes its data and ensures that it is on stable
    /// storage.  It can run in the background while the circuit processes more
    /// steps.
    ///
    /// This method commits the checkpoint and returns an object that carries
    /// the checkpoint's metadata and publishes it.  In between, the client can
    /// wait for output connectors to complete writing the output corresponding
    /// to the checkpoint.
    pub fn commit(self) -> Result<CheckpointPublisher, DbspError> {
        let uuid = Uuid::now_v7();

        // Spawn threads to write out all the operators' checkpoints, and then
        // wait for all of them.
        //
        // We used to populate the spine batches that we write to disk back into
        // the spines, so that any batches that are in memory before the
        // checkpoint are on storage afterward.  We don't do that anymore (it
        // would be difficult since we're not keeping the spines from doing
        // further merges while we write).  It's probably at least as valid to
        // do it this way; the batches that were spilled to disk were the
        // smallest ones in the spines and are ordinarily due to be merged soon
        // anyhow.
        //
        // We wait for all of them even if one of them fails so that we don't
        // leave any zombies.
        //
        // While we wait, log the progress of a slow commit.  Each thread holds
        // a clone of `done_sender`, so `done_receiver` disconnects when all of
        // the threads exit.
        let start = Instant::now();
        let written_before = WRITE_BLOCKS_BYTES.sum();
        let total_operators = self.worker_checkpoints.iter().map(Vec::len).sum();
        let mut progress =
            CommitProgressLog::new_at(uuid, start, CHECKPOINT_PROGRESS_INTERVAL, total_operators);
        let operators_done = Arc::new(AtomicUsize::new(0));
        let (done_sender, done_receiver) = bounded::<()>(0);

        // All of the threads add their files to one set.
        let files = self.checkpointer.lock().unwrap().backend().commit_set();
        let handles = self
            .worker_checkpoints
            .into_iter()
            .enumerate()
            .map(|(index, operators)| {
                let runtime = self.runtime.clone();
                let operators_done = operators_done.clone();
                let done_sender = done_sender.clone();
                let files = files.clone();
                std::thread::Builder::new()
                    .name(format!("dbsp-commit-{index}"))
                    .spawn(move || {
                        let _done_sender = done_sender;
                        // This thread doesn't run in the context of a dbsp
                        // foreground or background thread, which means it would
                        // by default use, and pollute, the shared auxiliary
                        // buffer cache.  Use a small private cache instead.
                        let _guard = runtime
                            .enter()
                            .with_private_cache(CHECKPOINT_THREAD_CACHE_BYTES);
                        let checkpoint_dir = Checkpointer::checkpoint_dir(uuid);
                        for operator in operators {
                            operator.write(&checkpoint_dir, &*files)?;
                            operators_done.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok::<_, DbspError>(())
                    })
                    .expect("should be able to start checkpoint thread")
            })
            .collect_vec();
        drop(done_sender);
        while let Err(RecvTimeoutError::Timeout) =
            done_receiver.recv_deadline(progress.next_report())
        {
            if let Some(message) = progress.check_at(
                Instant::now(),
                operators_done.load(Ordering::Relaxed),
                WRITE_BLOCKS_BYTES.sum().saturating_sub(written_before),
            ) {
                info!("{message}");
            }
        }
        let commit_thread_results = handles
            .into_iter()
            .map(|handle| handle.join())
            .collect_vec();
        if let Some(message) = progress.finish_at(
            Instant::now(),
            WRITE_BLOCKS_BYTES.sum().saturating_sub(written_before),
        ) {
            info!("{message}");
        }

        // Check for errors.
        commit_thread_results
            .into_iter()
            .map(|result| {
                result.unwrap_or_else(|error| {
                    #[allow(clippy::manual_map)]
                    let message = if let Some(v) = error.downcast_ref::<String>() {
                        Some(v.clone())
                    } else if let Some(v) = error.downcast_ref::<&str>() {
                        Some(v.to_string())
                    } else {
                        None
                    };

                    Err(DbspError::Runtime(RuntimeError::CheckpointPanic(message)))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        // Make the files durable.
        files.commit()?;

        let metadata = self.checkpointer.lock().unwrap().commit(
            uuid,
            self.fingerprint,
            self.name,
            self.steps,
            self.processed_records,
            self.multihost_uuid,
        )?;
        Ok(CheckpointPublisher {
            checkpointer: self.checkpointer,
            metadata,
        })
    }
}

/// Second phase of checkpoint commit.
///
/// The second phase adds the checkpoint to the checkpoint catalog, which makes
/// it visible.
///
/// A publisher that is dropped instead leaves the committed checkpoint's
/// directory on disk, costing the space of one checkpoint until the pipeline
/// restarts: the running pipeline's GC visits only the checkpoints in the
/// catalog, and this one never reached it, so `Checkpointer::gc_startup`
/// reclaims the directory at the next start.
pub struct CheckpointPublisher {
    checkpointer: Arc<Mutex<Checkpointer>>,
    metadata: CheckpointMetadata,
}

impl CheckpointPublisher {
    /// Returns the metadata for the committed checkpoint.
    ///
    /// The metadata is complete before publication, so that a client that
    /// records it elsewhere, such as in the checkpoint's own state file, can do
    /// so while the checkpoint is still invisible.
    pub fn metadata(&self) -> &CheckpointMetadata {
        &self.metadata
    }

    /// Executes the final phase of checkpoint commit.
    ///
    /// This method updates the checkpoint catalog, which publishes the
    /// checkpoint, and returns its metadata.
    pub fn publish(self) -> Result<CheckpointMetadata, DbspError> {
        self.checkpointer.lock().unwrap().publish(&self.metadata)?;
        Ok(self.metadata)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use feldera_types::size::ConfigSize;
    use std::fs::{File, create_dir_all};
    use std::io;
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use std::{fs, vec};

    use super::{CHECKPOINT_THREAD_CACHE_BYTES, CheckpointPublisher, CircuitStorageConfig};
    use crate::algebra::OrdZSet as DynOrdZSet;
    use crate::circuit::CircuitConfig;
    use crate::circuit::checkpointer::{Checkpointer, RestoredBatchVersions};
    use crate::circuit::operator_traits::OperatorCheckpoint;
    use crate::circuit::runtime::{AUXILIARY_CACHE, TOKIO_WORKER_INDEX, current_thread_type};
    use crate::dynamic::{ClonableTrait, DowncastTrait, DynData, Erase};
    use crate::operator::Generator;
    use crate::operator::TraceBound;
    use crate::storage::backend::StorageError;
    use crate::storage::buffer_cache::BufferCache;
    use crate::storage::file::RuntimeVersion;
    use crate::trace::{BatchReaderFactories, Filter, Spine, Trace, TraceRole};
    use crate::typed_batch::Batch as _;
    use crate::utils::Tup2;
    use crate::{
        Circuit, DBSPHandle, Error as DbspError, IndexedZSetHandle, InputHandle, OrdZSet,
        OutputHandle, Runtime, RuntimeError, ZSetHandle, ZWeight,
    };
    use anyhow::anyhow;
    use feldera_buffer_cache::ThreadType;
    use feldera_storage::{CommitSet, StoragePath};
    use feldera_types::config::{StorageCacheConfig, StorageConfig, StorageOptions};
    use tempfile::tempdir;
    use uuid::Uuid;

    /// Creates, drives, and destroys a bootstrap circuit while the main
    /// circuit keeps processing transactions.  `shard` puts exchange
    /// operators in both circuits, so the test also verifies that the two
    /// circuits' cross-worker rendezvous do not interfere: a mismatch in
    /// exchange-id allocation would deadlock or corrupt the outputs.
    #[test]
    fn test_bootstrap_circuit_lifecycle() {
        let (mut dbsp, (input, output)) = Runtime::init_circuit(4, |circuit| {
            let (stream, input) = circuit.add_input_zset::<u64>();
            let output = stream.shard().output();
            Ok((input, output))
        })
        .unwrap();

        let mut expected_key = 0;
        let push_and_check = |dbsp: &mut DBSPHandle, expected_key: &mut u64| {
            *expected_key += 1;
            input.push(*expected_key, 1);
            dbsp.transaction().unwrap();
            assert_eq!(output.consolidate(), crate::zset! { *expected_key => 1 });
        };

        // The main circuit works before the bootstrap circuit exists.
        push_and_check(&mut dbsp, &mut expected_key);

        // Bootstrap-circuit commands fail while no bootstrap circuit exists.
        assert!(dbsp.step_bootstrap_circuit().is_err());
        assert!(dbsp.destroy_bootstrap_circuit().is_err());

        dbsp.create_bootstrap_circuit().unwrap();
        assert!(dbsp.create_bootstrap_circuit().is_err());

        // Out-of-order transaction commands on an idle bootstrap circuit
        // are rejected by the coordinator (a worker-side scheduler error
        // would kill the pipeline).
        assert!(dbsp.step_bootstrap_circuit().is_err());
        assert!(dbsp.start_commit_bootstrap_transaction().is_err());

        // The main circuit works while an idle bootstrap circuit exists.
        push_and_check(&mut dbsp, &mut expected_key);

        // The main circuit works while the bootstrap circuit has a
        // transaction in progress; destroying the bootstrap circuit
        // mid-transaction is rejected.
        dbsp.start_bootstrap_transaction().unwrap();
        assert!(dbsp.start_bootstrap_transaction().is_err());
        assert!(dbsp.destroy_bootstrap_circuit().is_err());
        push_and_check(&mut dbsp, &mut expected_key);
        dbsp.start_commit_bootstrap_transaction().unwrap();
        assert!(dbsp.destroy_bootstrap_circuit().is_err());
        while !dbsp.step_bootstrap_circuit().unwrap() {}
        push_and_check(&mut dbsp, &mut expected_key);

        // Bootstrap steps interleave with an *open* transaction on the main
        // circuit.  The output mailbox holds one step's batch, so read the
        // delta right after the step that ingests the input.
        dbsp.start_bootstrap_transaction().unwrap();
        dbsp.start_commit_bootstrap_transaction().unwrap();
        expected_key += 1;
        input.push(expected_key, 1);
        dbsp.start_transaction().unwrap();
        dbsp.step().unwrap();
        assert_eq!(output.consolidate(), crate::zset! { expected_key => 1 });
        while !dbsp.step_bootstrap_circuit().unwrap() {}
        dbsp.commit_transaction().unwrap();
        // The commit steps process no further input.
        assert_eq!(output.consolidate(), crate::zset! {});

        dbsp.destroy_bootstrap_circuit().unwrap();
        assert!(dbsp.destroy_bootstrap_circuit().is_err());
        assert!(dbsp.step_bootstrap_circuit().is_err());

        // The main circuit works after the bootstrap circuit is destroyed,
        // and a new bootstrap circuit can be created.
        push_and_check(&mut dbsp, &mut expected_key);
        dbsp.create_bootstrap_circuit().unwrap();
        push_and_check(&mut dbsp, &mut expected_key);
        dbsp.destroy_bootstrap_circuit().unwrap();

        dbsp.kill().unwrap();
    }

    // Panic during initialization in worker thread.
    #[test]
    fn test_panic_in_worker1() {
        test_panic_in_worker(1);
    }

    #[test]
    fn test_panic_in_worker4() {
        test_panic_in_worker(4);
    }

    fn test_panic_in_worker(nworkers: usize) {
        let res = Runtime::init_circuit(nworkers, |circuit| {
            if Runtime::worker_index() == 0 {
                panic!();
            }

            circuit.add_source(Generator::new(|| 5usize));
            Ok(())
        });

        if let DbspError::Runtime(err) = res.unwrap_err() {
            // println!("error: {err}");
            assert!(matches!(err, RuntimeError::WorkerPanic { .. }));
        } else {
            panic!();
        }
    }

    // TODO: initialization error in worker thread (the `constructor` closure
    // currently does not return an error).
    // TODO: panic/error during GC.

    // Panic in `Circuit::step`.
    #[test]
    fn test_step_panic1() {
        test_step_panic(1);
    }

    #[test]
    fn test_step_panic4() {
        test_step_panic(4);
    }

    fn test_step_panic(nworkers: usize) {
        let (mut handle, _) = Runtime::init_circuit(nworkers, |circuit| {
            circuit.add_source(Generator::new(|| {
                if Runtime::worker_index() == 0 {
                    panic!()
                } else {
                    5usize
                }
            }));
            Ok(())
        })
        .unwrap();

        if let DbspError::Runtime(err) = handle.transaction().unwrap_err() {
            // println!("error: {err}");
            matches!(err, RuntimeError::WorkerPanic { .. });
        } else {
            panic!();
        }
    }

    #[test]
    fn test_panic_no_deadlock() {
        let (mut handle, _) = Runtime::init_circuit(4, |circuit| {
            circuit.add_source(Generator::new(|| {
                if Runtime::worker_index() == 1 {
                    panic!()
                } else {
                    std::thread::sleep(Duration::MAX)
                }
            }));
            Ok(())
        })
        .unwrap();

        if let DbspError::Runtime(err) = handle.transaction().unwrap_err() {
            // println!("error: {err}");
            matches!(err, RuntimeError::WorkerPanic { .. });
        } else {
            panic!();
        }
    }

    /// A background panic must fail a later `unicast_command`, not just the
    /// command that was waiting when it happened.
    #[test]
    fn test_unicast_command_after_background_panic() {
        let (panic_tx, panic_rx) = std::sync::mpsc::channel();
        let (mut handle, _) = Runtime::init_circuit(1, move |circuit| {
            let (_stream, _input_handle) = circuit.add_input_map::<u64, u64, i64, _>(|v, u| {
                *v = ((*v as i64) + *u) as u64;
            });
            if Runtime::worker_index() == 0 {
                let runtime = Runtime::runtime().unwrap();
                let panic_tx = panic_tx.clone();
                runtime.tokio_merger_runtime().unwrap().spawn(async move {
                    TOKIO_WORKER_INDEX
                        .scope(0, async move {
                            let _ =
                                std::panic::catch_unwind(|| panic!("injected background panic"));
                            let _ = panic_tx.send(());
                        })
                        .await;
                });
            }
            Ok(())
        })
        .unwrap();

        panic_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("timed out waiting for panic task to complete");

        // Call on another thread, so that a hang fails the test instead of
        // stalling it forever.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(handle.get_current_balancer_policies());
        });
        let result = rx
            .recv_timeout(Duration::from_secs(30))
            .expect("unicast_command hung after a background panic");
        assert!(
            matches!(
                result,
                Err(DbspError::Runtime(RuntimeError::WorkerPanic { .. }))
            ),
            "expected WorkerPanic, got {result:?}"
        );
    }

    /// Check that a panic in the tokio merger runtime is propagated to the client.
    #[test]
    fn test_panic_in_tokio_merger_runtime() {
        let (panic_tx, panic_rx) = std::sync::mpsc::channel();
        let (mut handle, _) = Runtime::init_circuit(1, move |circuit| {
            let (_stream, _input_handle) = circuit.add_input_map::<u64, u64, i64, _>(|v, u| {
                *v = ((*v as i64) + *u) as u64;
            });

            if Runtime::worker_index() == 0 {
                let runtime = Runtime::runtime().unwrap();
                let panic_tx = panic_tx.clone();
                runtime.tokio_merger_runtime().unwrap().spawn(async move {
                    TOKIO_WORKER_INDEX
                        .scope(0, async move {
                            let _ = std::panic::catch_unwind(|| {
                                panic!("panic from tokio merger runtime task");
                            });
                            let _ = panic_tx.send(());
                        })
                        .await;
                });
            }

            Ok(())
        })
        .unwrap();

        panic_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("timed out waiting for panic task to complete");

        if let DbspError::Runtime(err) = handle.transaction().unwrap_err() {
            println!("error: {err}");
            match err {
                RuntimeError::WorkerPanic { panic_info } => {
                    assert!(
                        panic_info
                            .iter()
                            .any(|(_worker, thread_type, _info)| *thread_type
                                == ThreadType::Background),
                        "expected WorkerPanic to include background worker panic info"
                    );
                }
                _ => panic!(),
            }
        } else {
            panic!();
        }
    }

    /// A merger that panics while a worker waits for it must fail the step
    /// instead of hanging it.
    ///
    /// The spine's key filter panics when a merge evaluates it, killing the
    /// merger in the middle of a merge.  Within the same step, the worker
    /// keeps inserting batches into the spine until backpressure blocks it on
    /// merges that will never happen, so the worker never replies.  Only the
    /// runtime's panic signal can end the wait.
    #[test]
    fn test_merger_panic_while_worker_waits_for_merges() {
        const MERGER_PANIC: &str = "injected merger panic";

        let (mut handle, _) = Runtime::init_circuit(1, |circuit| {
            let mut spine = Spine::<DynOrdZSet<DynData>>::new(
                &BatchReaderFactories::new::<u64, (), ZWeight>(),
                Arc::new(String::from("merger_panic")),
                TraceRole::Integral,
            );
            // Fail only on the merger's thread: a worker evaluates the filter
            // too, when it spills a batch to storage.
            spine.retain_keys(Filter::new(Box::new(|_key: &DynData| {
                if current_thread_type() == Some(ThreadType::Background) {
                    panic!("{MERGER_PANIC}");
                }
                true
            })));

            let mut next_key = 0u64;
            circuit.add_source(Generator::new(move || {
                // A level-0 merge takes at most 128 batches and backpressure
                // starts at 128 loose ones, so 1000 batches force the worker
                // to wait for a merge.
                for _ in 0..1000 {
                    let batch = OrdZSet::from_keys((), vec![Tup2(next_key, 1)]);
                    next_key += 1;
                    // An operator would await the insertion; blocking the
                    // thread instead withholds the reply just the same.
                    futures::executor::block_on(spine.insert(batch.into_inner()));
                }
            }));
            Ok(())
        })
        .unwrap();

        // Step on another thread, so that a hang fails the test instead of
        // stalling it forever.
        let (result_sender, result_receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = result_sender.send(handle.transaction());
        });
        let result = result_receiver
            .recv_timeout(Duration::from_secs(60))
            .expect("the step hung on a worker waiting for a panicked merger");

        let Err(DbspError::Runtime(RuntimeError::WorkerPanic { panic_info })) = result else {
            panic!("the step should fail with the merger's panic, but returned {result:?}");
        };
        assert!(
            panic_info.iter().any(|(_worker, thread_type, info)| {
                *thread_type == ThreadType::Background && info.to_string().contains(MERGER_PANIC)
            }),
            "the error should report the merger's panic: {panic_info:?}"
        );
    }

    /// Regression test for the deadlock in `RuntimeHandle::join` (commit 1 of
    /// PR #6331) where the `MutexGuard` from `tokio_merger_runtime.lock()` was
    /// held across the `drop` of the runtime, and for the panic on
    /// `.expect("tokio merger runtime has been shut down")` (commit 2 of the
    /// same PR) that the early-return in `MergeJob::run` replaced.
    ///
    /// Spawns a tokio merger task that hammers `Runtime::tokio_merger_runtime`
    /// in a tight loop, then drops the `DBSPHandle` on a side thread and
    /// asserts that:
    /// - the drop completes within a timeout (regressing commit 1 would deadlock
    ///   the blocking pool against the held mutex), and
    /// - the task exits cleanly via the `None` arm (regressing commit 2 would
    ///   panic on `.expect()` and the clean-exit signal would never arrive).
    #[test]
    fn test_drop_does_not_deadlock_with_active_merger_lookup() {
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (task_done_tx, task_done_rx) = std::sync::mpsc::channel();
        let (handle, _) = Runtime::init_circuit(1, move |circuit| {
            let (_stream, _input_handle) = circuit.add_input_map::<u64, u64, i64, _>(|v, u| {
                *v = ((*v as i64) + *u) as u64;
            });
            if Runtime::worker_index() == 0 {
                let runtime = Runtime::runtime().unwrap();
                let ready_tx = ready_tx.clone();
                let task_done_tx = task_done_tx.clone();
                runtime.tokio_merger_runtime().unwrap().spawn(async move {
                    TOKIO_WORKER_INDEX
                        .scope(0, async move {
                            let _ = ready_tx.send(());
                            // Hammer the accessor. Each batch of sync calls
                            // maximizes the chance of landing inside `lock()`
                            // when `RuntimeHandle::join` would (with the bug)
                            // hold the mutex across the runtime drop. Exits
                            // when the accessor returns `None` after `take()`.
                            'outer: loop {
                                for _ in 0..1000 {
                                    if runtime.tokio_merger_runtime().is_none() {
                                        break 'outer;
                                    }
                                }
                                tokio::task::yield_now().await;
                            }
                            let _ = task_done_tx.send(());
                        })
                        .await;
                });
            }
            Ok(())
        })
        .unwrap();

        ready_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("merger task did not start");

        let (drop_done_tx, drop_done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(handle);
            let _ = drop_done_tx.send(());
        });

        drop_done_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("DBSPHandle::drop deadlocked");
        task_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("merger task did not exit cleanly via the None arm");
    }

    // Kill the runtime.
    #[test]
    fn test_kill1() {
        test_kill(1);
    }

    #[test]
    fn test_kill4() {
        test_kill(4);
    }

    fn test_kill(nworkers: usize) {
        let (mut handle, _) = Runtime::init_circuit(nworkers, |circuit| {
            circuit.add_source(Generator::new(|| 5usize));
            Ok(())
        })
        .unwrap();

        handle.enable_cpu_profiler().unwrap();
        handle.transaction().unwrap();
        handle.retrieve_profile().unwrap();
        handle.kill().unwrap();
    }

    // Drop the runtime.
    #[test]
    fn test_drop1() {
        test_drop(1);
    }

    #[test]
    fn test_drop4() {
        test_drop(4);
    }

    fn test_drop(nworkers: usize) {
        let (mut handle, _) = Runtime::init_circuit(nworkers, |circuit| {
            circuit.add_source(Generator::new(|| 5usize));
            Ok(())
        })
        .unwrap();

        handle.transaction().unwrap();
    }

    #[test]
    fn test_failing_constructor() {
        match Runtime::init_circuit(4, |_circuit| Err::<(), _>(anyhow!("constructor failed"))) {
            Err(DbspError::Constructor(msg)) => assert_eq!(msg.to_string(), "constructor failed"),
            _ => panic!(),
        }
    }

    /// A failed checkpoint must return the error and leave the circuit
    /// running.  Only worker 0 fails, so the other workers' replies must be
    /// drained, not left for the next command.
    #[test]
    fn test_failed_checkpoint_keeps_circuit() {
        use crate::circuit::Mode;
        use crate::typed_batch::IndexedZSetReader;
        use std::sync::atomic::{AtomicI64, Ordering};

        let temp = tempdir().unwrap();
        let total = Arc::new(AtomicI64::new(0));
        let total_clone = total.clone();
        let cconf = mkconfig_with(temp.path(), 4, 0).with_mode(Mode::Persistent);
        let (mut dbsp, input) = Runtime::init_circuit(cconf, move |circuit| {
            let (stream, handle) = circuit.add_input_zset::<i32>();
            stream.set_persistent_id(Some("input"));
            let total = total_clone.clone();
            stream.inspect(move |batch: &OrdZSet<i32>| {
                total.fetch_add(batch.iter().map(|(_, _, w)| w).sum(), Ordering::SeqCst);
            });
            if Runtime::worker_index() == 0 {
                // No persistent id, so this operator cannot be checkpointed.
                stream.integrate();
            }
            Ok(handle)
        })
        .unwrap();

        for round in 1..=2 {
            let err = dbsp.checkpoint().run().unwrap_err();
            assert!(
                matches!(err, DbspError::Storage(StorageError::NoPersistentId(_))),
                "unexpected error {err:?}"
            );

            // Panics on a stale `CheckpointPrepared` reply.
            dbsp.commit_progress().unwrap();

            input.append(&mut vec![Tup2(round, 1), Tup2(round + 10, 1)]);
            dbsp.transaction().unwrap();
            assert_eq!(total.load(Ordering::SeqCst), 2 * round as i64);
        }
        dbsp.kill().unwrap();
    }

    /// A fatal error kills the runtime, so later commands fail.
    #[test]
    fn test_fatal_error_kills_circuit() {
        let temp = tempdir().unwrap();
        let (mut dbsp, ()) =
            Runtime::init_circuit(mkconfig_with(temp.path(), 4, 0), |_circuit| Ok(())).unwrap();

        let err = dbsp.inject_fatal_error().unwrap_err();
        assert!(matches!(err, DbspError::IO(_)), "unexpected error {err:?}");
        let err = dbsp.transaction().unwrap_err();
        assert!(
            matches!(err, DbspError::Runtime(RuntimeError::Terminated)),
            "unexpected error {err:?}"
        );
    }

    type CircuitHandle = (
        IndexedZSetHandle<i32, i32>,
        OutputHandle<OrdZSet<Tup2<i32, i32>>>,
        InputHandle<usize>,
    );

    fn mkcircuit(cconf: CircuitConfig) -> Result<(DBSPHandle, CircuitHandle), DbspError> {
        Runtime::init_circuit(cconf, move |circuit| {
            let (stream, handle) = circuit.add_input_indexed_zset::<i32, i32>();
            let (sample_size_stream, sample_size_handle) = circuit.add_input_stream::<usize>();
            let map_factories = BatchReaderFactories::new::<Tup2<i32, i32>, (), ZWeight>();
            let sample_handle = stream
                .integrate_trace()
                .stream_sample_unique_key_vals(&sample_size_stream)
                .inner()
                .dyn_map(
                    &map_factories,
                    Box::new(|kinput, kv| {
                        let kinput: &DynData =
                            unsafe { kinput.downcast::<Tup2<i32, i32>>() }.erase();
                        kinput.clone_to(kv.split_mut().0);
                    }),
                )
                .typed()
                .output();
            Ok((handle, sample_handle, sample_size_handle))
        })
    }

    fn mkcircuit_different(cconf: CircuitConfig) -> Result<(DBSPHandle, CircuitHandle), DbspError> {
        Runtime::init_circuit(cconf, move |circuit| {
            let map_factories = BatchReaderFactories::new::<Tup2<i32, i32>, (), ZWeight>();
            let (stream, handle) = circuit.add_input_indexed_zset::<i32, i32>();
            let (sample_size_stream, sample_size_handle) = circuit.add_input_stream::<usize>();
            let sample_handle = stream
                .integrate_trace()
                .stream_sample_unique_key_vals(&sample_size_stream)
                .inner()
                .dyn_map(
                    &map_factories,
                    Box::new(|kinput, kv| {
                        let kinput: &DynData =
                            unsafe { kinput.downcast::<Tup2<i32, i32>>() }.erase();
                        kinput.clone_to(kv.split_mut().0);
                    }),
                )
                .typed()
                .output();
            let _sample_handle2: OutputHandle<OrdZSet<Tup2<i32, i32>>> = stream
                .integrate_trace()
                .stream_sample_unique_key_vals(&sample_size_stream)
                .inner()
                .dyn_map(
                    &map_factories,
                    Box::new(|kinput, kv| {
                        let kinput: &DynData =
                            unsafe { kinput.downcast::<Tup2<i32, i32>>() }.erase();
                        kinput.clone_to(kv.split_mut().0);
                    }),
                )
                .typed()
                .output();
            Ok((handle, sample_handle, sample_size_handle))
        })
    }

    #[allow(clippy::type_complexity)]
    fn mkcircuit_with_bounds(
        cconf: CircuitConfig,
    ) -> Result<(DBSPHandle, CircuitHandle), DbspError> {
        Runtime::init_circuit(cconf, move |circuit| {
            let (stream, handle) = circuit.add_input_indexed_zset::<i32, i32>();
            let (sample_size_stream, sample_size_handle) = circuit.add_input_stream::<usize>();
            let map_factories = BatchReaderFactories::new::<Tup2<i32, i32>, (), ZWeight>();
            let tb = TraceBound::new();
            tb.set(Box::new(10).erase_box());
            let sample_handle = stream
                .integrate_trace_with_bound(tb.clone(), tb)
                .stream_sample_unique_key_vals(&sample_size_stream)
                .inner()
                .dyn_map(
                    &map_factories,
                    Box::new(|kinput, kv| {
                        let kinput: &DynData =
                            unsafe { kinput.downcast::<Tup2<i32, i32>>() }.erase();
                        kinput.clone_to(kv.split_mut().0);
                    }),
                )
                .typed()
                .output();
            Ok((handle, sample_handle, sample_size_handle))
        })
    }

    pub(crate) fn mkconfig(path: &Path) -> CircuitConfig {
        mkconfig_with(path, 1, 0)
    }

    /// Like [mkconfig], with `workers` workers, keeping batches smaller than
    /// `min_spill_size` in memory.  A step's output batches stay in memory
    /// unless `min_spill_size` is 0.
    fn mkconfig_with(path: &Path, workers: usize, min_storage_bytes: usize) -> CircuitConfig {
        CircuitConfig::with_workers(workers).with_storage(Some(
            CircuitStorageConfig::for_config(
                StorageConfig {
                    path: path.to_string_lossy().into_owned(),
                    cache: StorageCacheConfig::default(),
                },
                StorageOptions {
                    min_spill_size: Some(ConfigSize::from_bytes(min_storage_bytes as u64)),
                    min_step_spill_size: (min_storage_bytes == 0).then_some(ConfigSize::ZERO),
                    ..StorageOptions::default()
                },
            )
            .unwrap(),
        ))
    }

    /// Utility function that runs a circuit and takes a checkpoint at every
    /// step. It then restores the circuit to every checkpoint and checks that
    /// the state is consistent with what we would expect it to be at that
    /// point.
    fn generic_checkpoint_restore(
        input: Vec<Vec<Tup2<i32, Tup2<i32, i64>>>>,
        circuit_fun: fn(CircuitConfig) -> Result<(DBSPHandle, CircuitHandle), DbspError>,
    ) {
        const SAMPLE_SIZE: usize = 25; // should be bigger than #keys
        assert!(input.len() < SAMPLE_SIZE, "input should be <SAMPLE_SIZE");
        let _temp = tempdir().expect("Can't create temp dir for storage");
        let cconf = mkconfig(_temp.path());

        let mut committed = vec![];
        let mut checkpoints = vec![];

        // We create a circuit and push data into it, we also take a checkpoint at every
        // step.
        {
            let (mut dbsp, (input_handle, output_handle, sample_size_handle)) =
                circuit_fun(cconf).unwrap();
            for mut batch in input.clone() {
                let cpm = dbsp.checkpoint().run().expect("commit shouldn't fail");
                checkpoints.push(cpm);

                sample_size_handle.set_for_all(SAMPLE_SIZE);
                input_handle.append(&mut batch);
                dbsp.transaction().unwrap();

                let res = output_handle.take_from_all();
                committed.push(res[0].clone());
            }
        }
        assert_eq!(committed.len(), input.len());

        // Next, we instantiate every checkpoint and make sure the circuit state is
        // what we would expect it to be at the given point we restored it to
        let mut batches_to_insert = input.clone();
        for (i, cpm) in checkpoints.iter().enumerate() {
            let mut cconf = mkconfig(_temp.path());
            cconf.storage.as_mut().unwrap().init_checkpoint = Some(cpm.uuid);
            let (mut dbsp, (input_handle, output_handle, sample_size_handle)) =
                mkcircuit(cconf).unwrap();
            sample_size_handle.set_for_all(SAMPLE_SIZE);
            input_handle.append(&mut batches_to_insert[i]);
            dbsp.transaction().unwrap();

            let res = output_handle.take_from_all();
            let expected_zset = committed[i].clone();
            assert_eq!(expected_zset, res[0]);
        }
    }

    /// A restore counts the batches that it reads by the runtime version that
    /// wrote them, and a circuit that does not start from a checkpoint counts
    /// none.
    #[test]
    fn restore_counts_batch_versions() {
        let _temp = tempdir().expect("Can't create temp dir for storage");
        let (mut dbsp, (input_handle, _, _)) = mkcircuit(mkconfig(_temp.path())).unwrap();
        assert!(dbsp.restored_batch_versions().is_empty());
        let mut batch = vec![Tup2(1, Tup2(2, 1))];
        input_handle.append(&mut batch);
        dbsp.transaction().unwrap();
        let cpm = dbsp.checkpoint().run().expect("commit failed");
        let n_batches = dbsp
            .checkpointer
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .gather_batches_for_checkpoint(&cpm)
            .expect("failed to gather batches")
            .len();
        assert!(n_batches > 0);
        drop(dbsp);

        let mut cconf = mkconfig(_temp.path());
        cconf.storage.as_mut().unwrap().init_checkpoint = Some(cpm.uuid);
        let (dbsp, _) = mkcircuit(cconf).unwrap();
        // Other tests in this process may set the version, so expect whatever
        // it is now.
        let version = RuntimeVersion::current().get().map(|v| v.into_owned());
        assert_eq!(
            dbsp.restored_batch_versions(),
            &RestoredBatchVersions::from([(version, n_batches)])
        );
    }

    /// A checkpoint records the multihost UUID that it is given, also in the
    /// catalog that a restart reads.
    #[test]
    fn checkpoint_records_multihost_uuid() {
        let temp = tempdir().expect("Can't create temp dir for storage");
        let (mut dbsp, _) = mkcircuit(mkconfig(temp.path())).unwrap();
        dbsp.transaction().unwrap();
        let multihost_uuid = Uuid::now_v7();
        let with = dbsp
            .checkpoint()
            .with_multihost_uuid(Some(multihost_uuid))
            .run()
            .expect("commit failed");
        assert_eq!(with.multihost_uuid, Some(multihost_uuid));
        dbsp.transaction().unwrap();
        let without = dbsp.checkpoint().run().expect("commit failed");
        assert_eq!(without.multihost_uuid, None);
        drop(dbsp);

        let (mut dbsp, _) = mkcircuit(mkconfig(temp.path())).unwrap();
        let listed: Vec<_> = dbsp
            .list_checkpoints()
            .unwrap()
            .into_iter()
            .map(|cpm| (cpm.uuid, cpm.multihost_uuid))
            .collect();
        assert!(
            listed.contains(&(with.uuid, Some(multihost_uuid))),
            "{listed:?}"
        );
        assert!(listed.contains(&(without.uuid, None)), "{listed:?}");
    }

    #[test]
    fn summarize_batch_versions_text() {
        assert_eq!(
            super::summarize_batch_versions(&RestoredBatchVersions::new(), None),
            None
        );
        let versions = RestoredBatchVersions::from([
            (None, 1),
            (Some("0.383.0".to_string()), 2),
            (Some("0.384.0".to_string()), 3),
        ]);
        assert_eq!(
            super::summarize_batch_versions(&versions, Some("0.384.0")).as_deref(),
            Some(
                "restored 6 batches from the checkpoint, written by runtime versions: \
                 1 by an unknown version, 2 by 0.383.0, 3 by 0.384.0 (this version)"
            )
        );
    }

    /// Smoke test for `gather_batches_for_checkpoint`.
    #[test]
    fn can_find_batches_for_checkpoint() {
        let _temp = tempdir().expect("Can't create temp dir for storage");
        let cconf = mkconfig(_temp.path());
        let (mut dbsp, (input_handle, _, _)) = mkcircuit(cconf).unwrap();
        let mut batch = vec![Tup2(1, Tup2(2, 1))];
        input_handle.append(&mut batch);
        dbsp.transaction().unwrap();
        let cpm = dbsp.checkpoint().run().expect("commit failed");
        let batchfiles = dbsp
            .checkpointer
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .gather_batches_for_checkpoint(&cpm)
            .expect("failed to gather batches");
        assert_eq!(batchfiles.len(), 1);
    }

    /// `commit` must leave the checkpoint out of the catalog; only `publish`
    /// puts it there.
    ///
    /// The controller relies on this split: it commits operator data, waits for
    /// output connectors to transmit the output the checkpoint covers, and only
    /// then publishes.  Folding publication back into `commit` would make a
    /// checkpoint restorable before its output was transmitted
    /// (feldera/feldera#7031).
    #[test]
    fn commit_does_not_publish_checkpoint() {
        let _temp = tempdir().expect("Can't create temp dir for storage");
        let cconf = mkconfig(_temp.path());
        let backend = cconf.storage.as_ref().unwrap().backend.clone();
        let (mut dbsp, (input_handle, _, _)) = mkcircuit(cconf).unwrap();
        let mut batch = vec![Tup2(1, Tup2(2, 1))];
        input_handle.append(&mut batch);
        dbsp.transaction().unwrap();

        let publisher = dbsp
            .checkpoint()
            .prepare()
            .expect("prepare failed")
            .commit()
            .expect("commit failed");
        assert_eq!(
            Checkpointer::read_checkpoints(&*backend)
                .expect("failed to read catalog")
                .len(),
            0,
            "commit published the checkpoint; it must stay out of the catalog until publish"
        );

        let metadata_uuid = publisher.metadata().uuid;
        let cpm = publisher.publish().expect("publish failed");
        assert_eq!(
            metadata_uuid, cpm.uuid,
            "the metadata reported before publication names a different checkpoint"
        );
        let published = Checkpointer::read_checkpoints(&*backend)
            .expect("failed to read catalog")
            .iter()
            .map(|cpm| cpm.uuid)
            .collect::<Vec<_>>();
        assert_eq!(published, vec![cpm.uuid]);
    }

    /// An operator checkpoint that panics in `write`, with a payload of each
    /// kind that `commit` must handle.
    #[derive(Debug)]
    enum PanickingCheckpoint {
        Str,
        String,
        NotAString,
    }

    impl OperatorCheckpoint for PanickingCheckpoint {
        fn write(
            self: Box<Self>,
            _base: &StoragePath,
            _files: &dyn CommitSet,
        ) -> Result<(), DbspError> {
            match *self {
                Self::Str => std::panic::panic_any("str payload"),
                Self::String => std::panic::panic_any(String::from("String payload")),
                Self::NotAString => std::panic::panic_any(42u32),
            }
        }
    }

    /// A panic on a thread that writes a checkpoint in the background must
    /// come back from `commit` as an error that carries the panic message.
    /// It must not publish the checkpoint or mark the runtime as panicked,
    /// so the circuit keeps running and can take the next checkpoint.
    #[test]
    fn commit_reports_panic_while_writing_checkpoint() {
        let _temp = tempdir().expect("Can't create temp dir for storage");
        let cconf = mkconfig_with(_temp.path(), 2, 0);
        let backend = cconf.storage.as_ref().unwrap().backend.clone();
        let (mut dbsp, (input_handle, _, _)) = mkcircuit(cconf).unwrap();
        let mut batch = vec![Tup2(1, Tup2(2, 1))];
        input_handle.append(&mut batch);
        dbsp.transaction().unwrap();

        for (checkpoint, expected) in [
            (PanickingCheckpoint::Str, Some("str payload")),
            (PanickingCheckpoint::String, Some("String payload")),
            (PanickingCheckpoint::NotAString, None),
        ] {
            let mut committer = dbsp.checkpoint().prepare().expect("prepare failed");
            // A thread of its own, beside the real workers', so that the
            // real operators still write while this one panics.
            committer
                .worker_checkpoints
                .push(vec![Box::new(checkpoint)]);

            let Err(error) = committer.commit() else {
                panic!("commit succeeded although an operator panicked");
            };
            assert!(
                matches!(
                    &error,
                    DbspError::Runtime(RuntimeError::CheckpointPanic(message))
                        if message.as_deref() == expected
                ),
                "expected CheckpointPanic({expected:?}), got {error:?}"
            );
            assert!(
                !dbsp.runtime.as_ref().unwrap().panicked(),
                "a checkpoint thread's panic marked the runtime as panicked"
            );
        }
        assert!(
            Checkpointer::read_checkpoints(&*backend)
                .expect("failed to read catalog")
                .is_empty(),
            "a failed checkpoint was published"
        );

        dbsp.transaction().unwrap();
        let cpm = dbsp
            .checkpoint()
            .run()
            .expect("checkpoint after a panic failed");
        let published = Checkpointer::read_checkpoints(&*backend)
            .expect("failed to read catalog")
            .iter()
            .map(|cpm| cpm.uuid)
            .collect::<Vec<_>>();
        assert_eq!(published, vec![cpm.uuid]);
    }

    /// An operator checkpoint that records the buffer cache that `write` runs
    /// with.
    #[derive(Debug)]
    struct CacheProbe(Arc<Mutex<Option<Arc<BufferCache>>>>);

    impl OperatorCheckpoint for CacheProbe {
        fn write(
            self: Box<Self>,
            _base: &StoragePath,
            _files: &dyn CommitSet,
        ) -> Result<(), DbspError> {
            *self.0.lock().unwrap() = Runtime::buffer_cache();
            Ok(())
        }
    }

    /// Each thread that writes a checkpoint uses a small buffer cache of its
    /// own, so that writing the spines' in-memory batches does not evict the
    /// blocks that output connectors keep in the shared auxiliary cache.
    #[test]
    fn commit_threads_use_private_buffer_caches() {
        let _temp = tempdir().expect("Can't create temp dir for storage");
        let cconf = mkconfig_with(_temp.path(), 2, usize::MAX);
        let (mut dbsp, (input_handle, _, _)) = mkcircuit(cconf).unwrap();
        for i in 0..10 {
            input_handle.append(&mut vec![Tup2(i, Tup2(i, 1))]);
            dbsp.transaction().unwrap();
        }

        let mut committer = dbsp.checkpoint().prepare().expect("prepare failed");
        // Put a probe after each worker's operators, so that it runs on the
        // same thread and sees the cache that their batches were written
        // through.
        let probes = committer
            .worker_checkpoints
            .iter_mut()
            .map(|operators| {
                let probe = Arc::new(Mutex::new(None));
                operators.push(Box::new(CacheProbe(probe.clone())));
                probe
            })
            .collect::<Vec<_>>();
        assert_eq!(probes.len(), 2);
        committer
            .commit()
            .and_then(CheckpointPublisher::publish)
            .expect("checkpoint failed");

        let caches = probes
            .iter()
            .map(|probe| {
                probe
                    .lock()
                    .unwrap()
                    .take()
                    .expect("a checkpoint thread has no buffer cache")
            })
            .collect::<Vec<_>>();
        for cache in &caches {
            assert!(
                !Arc::ptr_eq(cache, &AUXILIARY_CACHE),
                "a checkpoint thread wrote through the shared auxiliary cache"
            );
            assert_eq!(cache.occupancy().1, CHECKPOINT_THREAD_CACHE_BYTES);
        }
        assert!(
            !Arc::ptr_eq(&caches[0], &caches[1]),
            "two checkpoint threads share a buffer cache"
        );
    }

    /// A checkpoint captures the circuit state at `prepare` time.  Steps that
    /// run between `prepare` and `commit` must stay out of it, and the running
    /// circuit must keep its own state after the checkpoint is written.
    ///
    /// The circuit has two workers, so `commit` writes on more than one
    /// thread.
    fn check_checkpoint_is_snapshot_at_prepare(min_storage_bytes: usize) {
        const SAMPLE_SIZE: usize = 1000;
        let temp = tempdir().expect("Can't create temp dir for storage");

        let (cpm, expected_before) = {
            let (mut dbsp, (input_handle, output_handle, sample_size_handle)) =
                mkcircuit(mkconfig_with(temp.path(), 2, min_storage_bytes)).unwrap();
            for i in 0..20 {
                sample_size_handle.set_for_all(SAMPLE_SIZE);
                input_handle.append(&mut vec![Tup2(i, Tup2(i, 1))]);
                dbsp.transaction().unwrap();
            }
            let expected_before = output_handle.take_from_all()[0].clone();

            let committer = dbsp.checkpoint().prepare().expect("prepare failed");

            // Change every spine, and give them the chance to merge, before
            // the checkpoint is written.
            for i in 20..60 {
                sample_size_handle.set_for_all(SAMPLE_SIZE);
                input_handle.append(&mut vec![
                    Tup2(i, Tup2(i, 1)),
                    Tup2(i - 20, Tup2(i - 20, -1)),
                ]);
                dbsp.transaction().unwrap();
            }
            let expected_after = output_handle.take_from_all()[0].clone();
            assert_ne!(expected_before, expected_after);

            let cpm = committer
                .commit()
                .and_then(CheckpointPublisher::publish)
                .expect("checkpoint failed");

            // Writing the checkpoint leaves the running circuit unchanged.
            sample_size_handle.set_for_all(SAMPLE_SIZE);
            dbsp.transaction().unwrap();
            assert_eq!(output_handle.take_from_all()[0], expected_after);
            (cpm, expected_before)
        };

        let mut cconf = mkconfig_with(temp.path(), 2, min_storage_bytes);
        cconf.storage.as_mut().unwrap().init_checkpoint = Some(cpm.uuid);
        let (mut dbsp, (input_handle, output_handle, sample_size_handle)) =
            mkcircuit(cconf).unwrap();
        sample_size_handle.set_for_all(SAMPLE_SIZE);
        input_handle.append(&mut vec![Tup2(1000, Tup2(1000, 1))]);
        dbsp.transaction().unwrap();
        let restored = output_handle.take_from_all()[0].filter(|Tup2(k, _), _| *k != 1000);
        assert_eq!(restored, expected_before);
    }

    /// The spines' batches are on storage before the checkpoint, so `commit`
    /// only has to sync them.
    #[test]
    fn checkpoint_is_snapshot_at_prepare_on_storage() {
        check_checkpoint_is_snapshot_at_prepare(0);
    }

    /// The spines' batches are in memory, so `commit` writes them to storage
    /// on its own threads.
    #[test]
    fn checkpoint_is_snapshot_at_prepare_in_memory() {
        check_checkpoint_is_snapshot_at_prepare(usize::MAX);
    }

    /// If we call commit, we should preserve the checkpoint list across circuit
    /// restarts.
    #[test]
    fn checkpoint_file() {
        let _temp = tempdir().expect("Can't create temp dir for storage");

        {
            let (mut dbsp, (_input_handle, _output_handle, sample_size_handle)) =
                mkcircuit(mkconfig(_temp.path())).unwrap();
            sample_size_handle.set_for_all(2);
            dbsp.transaction().unwrap();
            dbsp.checkpoint()
                .with_name("test-commit")
                .run()
                .expect("commit failed");
            dbsp.transaction().unwrap();
            dbsp.checkpoint().run().expect("commit failed");
        }

        {
            let (dbsp, _) = mkcircuit(mkconfig(_temp.path())).unwrap();
            let cpm = &dbsp
                .checkpointer
                .as_ref()
                .unwrap()
                .lock()
                .unwrap()
                .list_checkpoints()
                .unwrap()[0];
            assert_ne!(cpm.uuid, Uuid::nil());
            assert_eq!(cpm.identifier, Some(String::from("test-commit")));

            let cpm2 = &dbsp
                .checkpointer
                .as_ref()
                .unwrap()
                .lock()
                .unwrap()
                .list_checkpoints()
                .unwrap()[1];
            assert_ne!(cpm2.uuid, Uuid::nil());
            assert_ne!(cpm2.uuid, cpm.uuid);
            assert_eq!(cpm2.identifier, None);
        }
    }

    /// We should fail if we instantiate a circuit with the same storage
    /// directory twice because the directory is locked.
    #[test]
    fn circuit_takes_ownership_of_storage_dir() {
        let _temp = tempdir().expect("Can't create temp dir for storage");
        let (_dbsp, _) = mkcircuit(mkconfig(_temp.path())).unwrap();

        let r = Runtime::init_circuit(mkconfig(_temp.path()), |_circuit| Ok(()));
        assert!(matches!(
            r,
            Err(DbspError::Storage(StorageError::StorageLocked(_, _)))
        ));
    }

    /// We should fail if we revert to a checkpoint that doesn't exist.
    #[test]
    fn revert_to_unknown_checkpoint() {
        let _temp = tempdir().expect("Can't create temp dir for storage");
        let (dbsp, _) = mkcircuit(mkconfig(_temp.path())).unwrap();
        drop(dbsp); // makes sure we can take ownership of storage dir again

        let mut cconf = mkconfig(_temp.path());
        cconf.storage.as_mut().unwrap().init_checkpoint = Some(Uuid::now_v7()); // this checkpoint doesn't exist

        let res = mkcircuit(cconf);
        let Err(err) = res else {
            panic!("revert_to_unknown_checkpoint is supposed to fail");
        };

        assert!(matches!(
            err,
            DbspError::Storage(StorageError::CheckpointNotFound(_))
        ));
    }

    /// We panic if we initialize to a partially incomplete checkpoint.
    #[test]
    #[should_panic]
    fn revert_to_partial_checkpoint() {
        let temp = tempdir().expect("Can't create temp dir for storage");
        let (dbsp, _) = mkcircuit(mkconfig(temp.path())).unwrap();
        drop(dbsp); // makes sure we can take ownership of storage dir again

        let init_checkpoint = Uuid::now_v7(); // A made-up checkpoint, that does not have the necessary files
        let mut cconf = mkconfig(temp.path());
        cconf.storage.as_mut().unwrap().init_checkpoint = Some(init_checkpoint);
        let checkpoint_dir = temp.path().join(init_checkpoint.to_string());
        create_dir_all(checkpoint_dir).expect("can't create checkpoint dir");

        // Initializing this circuit again will panic because it won't find the
        // necessary files in the checkpoint directory.
        mkcircuit(cconf).unwrap();
    }

    fn init_test_tracing() {
        let _ = tracing_subscriber::fmt::try_init();
    }

    /// Keeping only the newest checkpoint must not delete any file that the
    /// newest checkpoint needs: a circuit restored from it gives the same
    /// output as the circuit that wrote it.
    #[test]
    fn gc_keep_one_then_restore() {
        const SAMPLE_SIZE: usize = 10_000;
        let temp = tempdir().expect("Can't create temp dir for storage");

        let (uuid, expected) = {
            let (mut dbsp, (input_handle, output_handle, sample_size_handle)) =
                mkcircuit(mkconfig_with(temp.path(), 2, 0)).unwrap();
            let mut uuid = None;
            let mut expected = None;
            for round in 0..5 {
                // Insert new keys and delete old ones, so that the spines
                // merge and the checkpoints have different batch files.
                for i in round * 20..(round + 1) * 20 {
                    sample_size_handle.set_for_all(SAMPLE_SIZE);
                    let mut batch = vec![Tup2(i, Tup2(i, 1))];
                    if i >= 30 {
                        batch.push(Tup2(i - 30, Tup2(i - 30, -1)));
                    }
                    input_handle.append(&mut batch);
                    dbsp.transaction().unwrap();
                }
                expected = Some(output_handle.take_from_all()[0].clone());

                // Write two checkpoints with no step between them, so that
                // they share all of their batch files.  Removing the older one
                // must keep the files that the newer one uses.
                for _ in 0..2 {
                    uuid = Some(dbsp.checkpoint().run().expect("checkpoint failed").uuid);
                    dbsp.gc_checkpoint(std::collections::HashSet::new(), false)
                        .unwrap();
                    assert_eq!(dbsp.list_checkpoints().unwrap().len(), 1);
                }
            }
            (uuid.unwrap(), expected.unwrap())
        };

        let mut cconf = mkconfig_with(temp.path(), 2, 0);
        cconf.storage.as_mut().unwrap().init_checkpoint = Some(uuid);
        let (mut dbsp, (_input_handle, output_handle, sample_size_handle)) =
            mkcircuit(cconf).unwrap();
        sample_size_handle.set_for_all(SAMPLE_SIZE);
        dbsp.transaction().unwrap();
        assert_eq!(output_handle.take_from_all()[0], expected);
    }

    /// Checks that we end up cleaning old checkpoints on disk after calling
    /// `gc_checkpoint`.
    #[test]
    fn gc_commits() {
        init_test_tracing();
        let temp = tempdir().expect("Can't create temp dir for storage");
        let cconf = mkconfig(temp.path());

        fn count_directory_entries<P: AsRef<Path>>(path: P) -> io::Result<usize> {
            let mut file_count = 0;
            let entries = fs::read_dir(path)?;
            for entry in entries {
                let _entry = entry?;
                file_count += 1;
            }
            Ok(file_count)
        }

        let (mut dbsp, (input_handle, _, _)) = mkcircuit(cconf).unwrap();

        let _cpm = dbsp.checkpoint().run().expect("commit failed");
        let mut batches: Vec<Vec<Tup2<i32, Tup2<i32, i64>>>> = vec![
            vec![Tup2(1, Tup2(2, 1))],
            vec![Tup2(2, Tup2(3, 1))],
            vec![Tup2(3, Tup2(4, 1))],
            vec![Tup2(3, Tup2(4, 1))],
            vec![Tup2(1, Tup2(2, 1))],
            vec![Tup2(2, Tup2(3, 1))],
            vec![Tup2(3, Tup2(4, 1))],
            vec![Tup2(3, Tup2(4, 1))],
        ];
        for chunk in batches.chunks_mut(2) {
            input_handle.append(&mut chunk[0]);
            input_handle.append(&mut chunk[1]);
            dbsp.transaction().unwrap();
            let _cpm = dbsp.checkpoint().run().expect("commit failed");
        }

        let prev_count = count_directory_entries(temp.path()).unwrap();
        let num_checkpoints = dbsp.list_checkpoints().unwrap().len();

        assert!(num_checkpoints > 2);

        // A multihost pipeline keeps the two newest checkpoints.
        let _r = dbsp.gc_checkpoint(std::collections::HashSet::new(), true);
        let count = count_directory_entries(temp.path()).unwrap();
        assert!(count < prev_count);
        assert!(dbsp.list_checkpoints().unwrap().len() <= 2);

        // A single-host pipeline keeps only the newest checkpoint, so this
        // removes the files of the older one.
        let newest = dbsp.list_checkpoints().unwrap().last().unwrap().uuid;
        dbsp.gc_checkpoint(std::collections::HashSet::new(), false)
            .unwrap();
        assert!(count_directory_entries(temp.path()).unwrap() < count);
        let remaining = dbsp.list_checkpoints().unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].uuid, newest);
    }

    /// Make sure that leftover files from uncompleted checkpoints that were
    /// written during a previous run are cleaned up when we start a new
    /// circuit with this storage directory.
    #[test]
    fn gc_on_startup() {
        init_test_tracing();

        let temp = tempdir().expect("Can't create temp dir for storage");
        let (mut dbsp, (input_handle, _, _)) = mkcircuit(mkconfig(temp.path())).unwrap();

        let mut batch: Vec<Tup2<i32, Tup2<i32, i64>>> = vec![Tup2(1, Tup2(2, 1))];
        input_handle.append(&mut batch);
        dbsp.checkpoint().run().expect("commit shouldn't fail");
        drop(dbsp);

        let incomplete_batch_path = temp.path().join("incomplete_batch.mut");
        let _ = File::create(&incomplete_batch_path).expect("can't create file");

        let incomplete_checkpoint_dir = temp.path().join(Uuid::now_v7().to_string());
        fs::create_dir(&incomplete_checkpoint_dir).expect("can't create checkpoint dir");
        let _ = File::create(incomplete_checkpoint_dir.join("filename.feldera"))
            .expect("can't create file");

        let complete_batch_unused = temp.path().join("complete_batch.feldera");
        let _ = File::create(&complete_batch_unused).expect("can't create file");

        // Initializing this circuit again will remove the
        // unnecessary files in the checkpoint directory.
        let (_dbsp, _) = mkcircuit(mkconfig(temp.path())).unwrap();

        assert!(!incomplete_checkpoint_dir.exists());
        assert!(!incomplete_batch_path.exists());
        assert!(!complete_batch_unused.exists());
    }

    /// Make sure we can take checkpoints of a simple spine and restore them.
    #[test]
    fn commit_restore() {
        init_test_tracing();
        let batches: Vec<Vec<Tup2<i32, Tup2<i32, i64>>>> = vec![
            vec![Tup2(1, Tup2(2, 1))],
            vec![Tup2(3, Tup2(4, 1))],
            vec![Tup2(5, Tup2(6, 1))],
            vec![Tup2(7, Tup2(8, 1))],
            vec![Tup2(9, Tup2(10, 1))],
        ];

        generic_checkpoint_restore(batches, mkcircuit);
    }

    // TODO: fix this test. The circuit uses integrate_trace_with_bounds,
    // which applied bounds lazily; however the correctness check assumes
    // that bounds are applied instantly.
    /// Make sure we can take checkpoints of a spine with a trace bound and
    /// restore them.
    #[test]
    #[ignore]
    fn commit_restore_bounds() {
        init_test_tracing();
        let batches: Vec<Vec<Tup2<i32, Tup2<i32, i64>>>> = vec![
            vec![Tup2(1, Tup2(2, 1))],
            vec![Tup2(7, Tup2(8, 1))],
            vec![Tup2(9, Tup2(10, 1))],
            vec![Tup2(12, Tup2(12, 1))],
            vec![Tup2(13, Tup2(13, 1))],
        ];

        generic_checkpoint_restore(batches, mkcircuit_with_bounds);
    }

    /// Make sure two circuits end up with a different fingerprint.
    #[test]
    fn fingerprint_is_different() {
        let _tempdir = tempdir().expect("Can't create temp dir for storage");
        let fid1 = mkcircuit(mkconfig(_tempdir.path()))
            .unwrap()
            .0
            .fingerprint();
        let fid2 = mkcircuit_different(mkconfig(_tempdir.path()))
            .unwrap()
            .0
            .fingerprint();
        assert_ne!(fid1, fid2);

        // Unfortunately, the fingerprint isn't perfect, e.g., it thinks these two
        // circuits are the same:
        let fid3 = mkcircuit_with_bounds(mkconfig(_tempdir.path()))
            .unwrap()
            .0
            .fingerprint();
        assert_eq!(fid1, fid3); // Ideally, should be assert_ne
    }

    /// Make sure if we create a new circuit with a different fingerprint in the
    /// same storage directory we don't allow it to start.
    #[test]
    #[should_panic]
    fn reject_different_fingerprint() {
        let _temp = tempdir().expect("Can't create temp dir for storage");
        let (mut dbsp, (input_handle, _, _)) = mkcircuit(mkconfig(_temp.path())).unwrap();
        let mut batch: Vec<Tup2<i32, Tup2<i32, i64>>> = vec![Tup2(1, Tup2(2, 1))];
        input_handle.append(&mut batch);
        let cpi = dbsp.checkpoint().run().expect("commit shouldn't fail");
        drop(dbsp);

        let mut cconf = mkconfig(_temp.path());
        cconf.storage.as_mut().unwrap().init_checkpoint = Some(cpi.uuid);
        let (dbsp_different, (_input_handle, _, _sample_size_handle)) =
            mkcircuit_different(cconf).unwrap();
        drop(dbsp_different);
    }

    /// This test exercises the checkpoint/restore path of the Z1 operator.
    #[test]
    #[allow(clippy::borrowed_box)]
    fn test_z1_checkpointing() {
        let _temp = tempdir().expect("Can't create temp dir for storage");

        //let expected_waterlines = vec![115, 115, 125, 145];
        let expected_waterlines = vec![115, 115, 125, 145];
        fn mkcircuit(
            cconf: CircuitConfig,
            mut expected_waterline: vec::IntoIter<i32>,
        ) -> (DBSPHandle, ZSetHandle<i32>) {
            Runtime::init_circuit(cconf, move |circuit| {
                let (stream, handle) = circuit.add_input_zset();
                stream
                    .waterline_monotonic(|| 0, |ts| ts + 5)
                    .inner_data()
                    .inspect(move |waterline: &Box<DynData>| {
                        if Runtime::worker_index() == 0 {
                            assert_eq!(
                                waterline.downcast_checked::<i32>(),
                                &expected_waterline.next().unwrap()
                            );
                        }
                    });
                Ok(handle)
            })
            .unwrap()
        }

        let batches = vec![
            vec![Tup2(100, 1), Tup2(110, 1), Tup2(50, 1)],
            vec![Tup2(90, 1), Tup2(90, 1), Tup2(50, 1)],
            vec![Tup2(110, 1), Tup2(120, 1), Tup2(100, 1)],
            vec![Tup2(130, 1), Tup2(140, 1), Tup2(0, 1)],
        ];

        let mut checkpoint = None;
        for (idx, mut batch) in batches.into_iter().enumerate() {
            let expected_waterlines = expected_waterlines.clone();
            let expected_waterlines: Vec<i32> = expected_waterlines[idx..].into();
            let mut cconf = mkconfig(_temp.path());
            cconf.storage.as_mut().unwrap().init_checkpoint = checkpoint;
            let (mut dbsp, input_handle) = mkcircuit(cconf, expected_waterlines.into_iter());
            input_handle.append(&mut batch);
            dbsp.transaction().unwrap();
            let cpm = dbsp.checkpoint().run().unwrap();
            checkpoint = Some(cpm.uuid);
            dbsp.kill().unwrap();
        }
    }

    /// `is_compaction_complete` / `wait_for_compaction` must converge after a
    /// compaction sweep and verify actual merging occurred.
    ///
    /// Uses in-memory storage so the test finishes quickly.
    #[test]
    fn test_is_compaction_complete() {
        use crate::circuit::GlobalNodeId;
        use crate::circuit::metadata::{MetaItem, SPINE_BATCHES_COUNT};
        use crate::trace::spine_async::MIN_LEVEL0_MERGE_BATCHES;
        use crate::utils::Tup2;
        use std::time::Duration;

        // Stay below the number of batches that makes a spine merge on its own,
        // so that every batch is still waiting when compaction is requested.
        // Feeding more than that races the background merger, which is free to
        // reduce a spine to a single batch and leave compaction nothing to do.
        const BATCHES: i32 = MIN_LEVEL0_MERGE_BATCHES as i32 - 1;

        // Small batches keep every batch in level 0, where
        // `MIN_LEVEL0_MERGE_BATCHES` applies.  500 records also spread over
        // both workers, so both spines hold `BATCHES` batches.
        const RECORDS_PER_BATCH: i32 = 500;

        let (mut dbsp, input_handle) =
            Runtime::init_circuit(CircuitConfig::with_workers(2), |circuit| {
                let (stream, handle) = circuit.add_input_indexed_zset::<i32, i32>();
                stream.shard().integrate_trace();
                Ok(handle)
            })
            .unwrap();

        // Feed enough batches to give each spine more than one batch to merge.
        for batch in 0..BATCHES {
            let mut tuples: Vec<_> = (0..RECORDS_PER_BATCH)
                .map(|r| Tup2(batch * RECORDS_PER_BATCH + r, Tup2(r, 1)))
                .collect();
            input_handle.append(&mut tuples);
            dbsp.transaction().unwrap();
        }

        // Collect per-operator spine batch counts from the profile.
        let batch_counts = |dbsp: &mut DBSPHandle| -> Vec<usize> {
            let root = GlobalNodeId::root();
            dbsp.retrieve_profile()
                .unwrap()
                .worker_profiles
                .iter()
                .flat_map(|p| p.attribute_profile(&SPINE_BATCHES_COUNT))
                .filter_map(|(id, value)| {
                    (id != root).then(|| match value {
                        MetaItem::Count(n) => n,
                        other => panic!("unexpected MetaItem: {other:?}"),
                    })
                })
                .collect()
        };

        // Before compaction there must be at least one spine with more than one
        // batch, confirming that actual merging work is needed.
        let counts_before = batch_counts(&mut dbsp);
        assert!(
            counts_before.iter().any(|&n| n > 1),
            "expected at least one spine with >1 batch before compaction, got {counts_before:?}"
        );

        // Request a full compaction and block until all spines converge.
        dbsp.start_compaction().unwrap();
        dbsp.wait_for_compaction(Duration::from_secs(60)).unwrap();

        // After convergence every spine must have at most one batch.
        let counts_after = batch_counts(&mut dbsp);
        assert!(
            counts_after.iter().all(|&n| n <= 1),
            "expected all spines to have <=1 batch after compaction, got {counts_after:?}"
        );

        dbsp.kill().unwrap();
    }
}
