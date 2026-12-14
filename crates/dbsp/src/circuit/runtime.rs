//! A multithreaded runtime for evaluating DBSP circuits in a data-parallel
//! fashion.

use super::CircuitConfig;
use super::dbsp_handle::{Layout, Mode};
use crate::SchedulerError;
use crate::circuit::checkpointer::Checkpointer;
use crate::circuit::dbsp_handle::StepSize;
use crate::error::Error as DbspError;
use crate::operator::communication::{Exchange, ExchangeActivity, ExchangeTls};
use crate::storage::backend::StorageBackend;
use crate::storage::bloom_filter_manager::{
    BloomFilterManager, Hold as BloomHold, Memory as BloomMemory, Tick as BloomTick,
};
use crate::storage::file::format::Compression;
use crate::storage::file::writer::Parameters;
use crate::trace::BatchLayout;
use crate::utils::{available_memory_bytes, process_rss_bytes};
use crate::{
    DetailedError,
    storage::{
        backend::StorageError,
        buffer_cache::{BufferCache, build_buffer_caches},
        dirlock::LockedDirectory,
        page_cache,
    },
};
use atomic::Atomic;
use core_affinity::{CoreId, get_core_ids};
use crossbeam::channel::{Receiver, Sender, TryRecvError, bounded};
use crossbeam::sync::{Parker, Unparker};
use enum_map::{Enum, EnumMap, enum_map};
use feldera_buffer_cache::ThreadType;
use feldera_observability::system::Cgroup;
use feldera_samply::{LongSpanBuilder, Span};
use feldera_storage::fbuf::FBuf;
use feldera_storage::fbuf::slab::{FBufSlabs, FBufSlabsStats, set_thread_slab_pool};
use feldera_types::config::{DevTweaks, StorageCompression, StorageConfig, StorageOptions};
use feldera_types::memory_pressure::{
    CRITICAL_MEMORY_PRESSURE_THRESHOLD, HIGH_MEMORY_PRESSURE_THRESHOLD,
    MODERATE_MEMORY_PRESSURE_THRESHOLD, MemoryPressure,
};
use feldera_types::size::ConfigSize;
use indexmap::IndexSet;
use once_cell::sync::Lazy;
use serde::Serialize;
use std::convert::identity;
use std::iter::repeat;
use std::marker::PhantomData;
use std::mem::{discriminant, replace};
use std::net::TcpListener;
use std::ops::{Index, Range};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use std::{
    any::Any,
    backtrace::Backtrace,
    borrow::Cow,
    cell::{Cell, RefCell},
    collections::HashSet,
    error::Error as StdError,
    fmt,
    fmt::{Debug, Display, Error as FmtError, Formatter},
    panic::{self, Location, PanicHookInfo},
    sync::{
        Arc, RwLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    thread::{Builder, JoinHandle, Result as ThreadResult},
};
use tokio::runtime::Builder as TokioBuilder;
use tokio::runtime::Runtime as TokioRuntime;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use typedmap::TypedDashMap;
use uuid::Uuid;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Error {
    /// Specified persistent id is not found in the circuit.
    UnknownPersistentId(String),
    /// Two operators in the circuit have the same persistent id.
    DuplicatePersistentId {
        persistent_id: String,
        first: String,
        second: String,
    },
    /// An operator in the circuit has an empty persistent id.
    EmptyPersistentId {
        operator: String,
    },
    /// One of the worker threads terminated unexpectedly.
    WorkerPanic {
        // Detailed panic information from all threads that
        // reported panics.
        panic_info: Vec<(usize, ThreadType, WorkerPanicInfo)>,
    },
    /// Panic while writing a checkpoint.
    CheckpointPanic(Option<String>),
    /// The storage directory supplied does not match the runtime circuit.
    IncompatibleStorage,
    /// Error deserializing checkpointed state.
    CheckpointParseError(String),
    /// A bootstrap-circuit command was issued in the wrong state, e.g.,
    /// stepping a bootstrap circuit that does not exist or creating one
    /// while another exists.
    BootstrapCircuit(String),
    Terminated,
    InvalidPoolConfig(String),
    UnsupportedPoolOperation(String),
}

impl DetailedError for Error {
    fn error_code(&self) -> Cow<'static, str> {
        match self {
            Self::UnknownPersistentId(_) => Cow::from("UnknownPersistentId"),
            Self::DuplicatePersistentId { .. } => Cow::from("DuplicatePersistentId"),
            Self::EmptyPersistentId { .. } => Cow::from("EmptyPersistentId"),
            Self::WorkerPanic { .. } => Cow::from("WorkerPanic"),
            Self::CheckpointPanic(_) => Cow::from("CheckpointPanic"),
            Self::Terminated => Cow::from("Terminated"),
            Self::InvalidPoolConfig(_) => Cow::from("InvalidPoolConfig"),
            Self::UnsupportedPoolOperation(_) => Cow::from("UnsupportedPoolOperation"),
            Self::IncompatibleStorage => Cow::from("IncompatibleStorage"),
            Self::CheckpointParseError(_) => Cow::from("CheckpointParseError"),
            Self::BootstrapCircuit(_) => Cow::from("BootstrapCircuit"),
        }
    }
}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), FmtError> {
        match self {
            Self::InvalidPoolConfig(message) => {
                write!(f, "Invalid runtime pool configuration: {message}")
            }
            Self::UnsupportedPoolOperation(message) => {
                write!(f, "Unsupported runtime pool operation: {message}")
            }
            Self::UnknownPersistentId(persistent_id) => {
                write!(f, "Unknown persistent node id: {persistent_id}")
            }
            Self::DuplicatePersistentId {
                persistent_id,
                first,
                second,
            } => {
                write!(
                    f,
                    "Operators {first} and {second} have the same persistent id {persistent_id}"
                )
            }
            Self::EmptyPersistentId { operator } => {
                write!(f, "Operator {operator} has an empty persistent id")
            }
            Self::WorkerPanic { panic_info } => {
                writeln!(f, "One or more worker threads terminated unexpectedly")?;

                for (worker, thread_type, worker_panic_info) in panic_info.iter() {
                    writeln!(f, "{thread_type} worker thread {worker} panicked")?;
                    writeln!(f, "{worker_panic_info}")?;
                }
                Ok(())
            }
            Self::CheckpointPanic(message) => {
                write!(f, "Panic while writing checkpoint")?;
                if let Some(message) = message {
                    write!(f, ": {message}")?;
                }
                Ok(())
            }
            Self::Terminated => f.write_str("circuit has been terminated"),
            Self::IncompatibleStorage => {
                f.write_str("Supplied storage directory does not fit the runtime circuit")
            }
            Self::CheckpointParseError(error) => {
                write!(f, "Error deserializing checkpointed state: {error}")
            }
            Self::BootstrapCircuit(error) => {
                write!(f, "Bootstrap circuit error: {error}")
            }
        }
    }
}

impl StdError for Error {}

// Thread-local variables set for all threads in the DBSP runtime (foreground and background).
thread_local! {
    /// Reference to the `Runtime` that manages this worker thread or `None`
    /// if the current thread is not running in a multithreaded runtime.
    static RUNTIME: RefCell<Option<Runtime>> = const { RefCell::new(None) };

    /// `None` means that this is an auxiliary thread that runs inside the runtime
    /// but is neither a DBSP foreground nor a background thread.
    static CURRENT_THREAD_TYPE: Cell<Option<ThreadType>> = const { Cell::new(None) };

}

// Background tasks can belong to different circuits on the same merger thread.
tokio::task_local! {
    pub(crate) static TOKIO_RUNTIME: RefCell<Option<Runtime>>;
}

fn try_with_runtime<T>(f: impl FnOnce(&RefCell<Option<Runtime>>) -> T) -> Option<T> {
    let mut f = Some(f);
    TOKIO_RUNTIME
        .try_with(|runtime| f.take().unwrap()(runtime))
        .ok()
        .or_else(|| RUNTIME.try_with(f.take().unwrap()).ok())
}

fn with_runtime<T>(f: impl FnOnce(&RefCell<Option<Runtime>>) -> T) -> T {
    let mut f = Some(f);
    TOKIO_RUNTIME
        .try_with(|runtime| f.take().unwrap()(runtime))
        .unwrap_or_else(|_| RUNTIME.with(f.take().unwrap()))
}

/// Installs one circuit's context for a complete foreground operation, and
/// restores the thread's previous context when dropped.
///
/// Returned by [Runtime::enter_foreground].  Unlike [RuntimeGuard], it makes
/// the thread the runtime's foreground worker 0, with that worker's buffer
/// cache, slab allocator, and active `RuntimeIdle`.
pub(super) struct ForegroundGuard {
    runtime: Option<Runtime>,
    worker: usize,
    thread_type: Option<ThreadType>,
    cache: Option<Arc<BufferCache>>,
    slabs: Option<Arc<FBufSlabs>>,
    runtime_idle: Option<crate::profile::RuntimeIdle>,
}

impl Drop for ForegroundGuard {
    fn drop(&mut self) {
        RUNTIME.set(self.runtime.take());
        WORKER_INDEX.set(self.worker);
        CURRENT_THREAD_TYPE.set(self.thread_type);
        BUFFER_CACHE.set(self.cache.take());
        set_thread_slab_pool(self.slabs.take());
        crate::profile::replace_runtime_idle(self.runtime_idle.take());
    }
}

// Thread-local variables set for all foreground worker threads.
thread_local! {
    /// 0-based index of the current worker thread within its runtime.
    /// Returns `0` if the current thread in not running in a multithreaded
    /// runtime.
    static WORKER_INDEX: Cell<usize> = const { Cell::new(0) };

    /// Buffer cache for this foreground worker thread.
    static BUFFER_CACHE: RefCell<Option<Arc<BufferCache>>> = const { RefCell::new(None) };
}

// Task-local variables set for all tasks in the tokio merger runtime.
tokio::task_local! {
    /// The WORKER_INDEX of the FOREGROUND worker thread that this task is doing compaction for.
    ///
    /// Set for tasks in the tokio merger runtime.
    pub(crate) static TOKIO_WORKER_INDEX: usize;

    /// The buffer cache for this task (this cache is shared with the foreground worker thread).
    ///
    /// Set for tasks in the tokio merger runtime.
    pub(crate) static TOKIO_BUFFER_CACHE: Arc<BufferCache>;
}

pub(crate) fn current_thread_type() -> Option<ThreadType> {
    CURRENT_THREAD_TYPE.get()
}

fn set_current_thread_type(thread_type: ThreadType) {
    CURRENT_THREAD_TYPE.set(Some(thread_type));
}

pub struct LocalStoreMarker;

/// Local data store shared by all workers in a runtime.
pub type LocalStore = TypedDashMap<LocalStoreMarker>;

// Rust source code location of a panic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PanicLocation {
    file: String,
    line: u32,
    col: u32,
}

impl Display for PanicLocation {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.file, self.line, self.col)
    }
}

impl PanicLocation {
    fn new(loc: &Location) -> Self {
        Self {
            file: loc.file().to_string(),
            line: loc.line(),
            col: loc.column(),
        }
    }
}

/// Information about a panic in a worker thread.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WorkerPanicInfo {
    // Panic message, if any.
    message: Option<String>,
    // Panic location.
    location: Option<PanicLocation>,
    // Backtrace.
    backtrace: String,
}

impl Display for WorkerPanicInfo {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if let Some(message) = &self.message {
            writeln!(f, "panic message: {message}")?;
        } else {
            writeln!(f, "panic message (none)")?;
        }

        if let Some(location) = &self.location {
            writeln!(f, "panic location: {location}")?;
        } else {
            writeln!(f, "panic location: unknown")?;
        }
        writeln!(f, "stack trace:\n{}", self.backtrace)
    }
}

impl WorkerPanicInfo {
    fn new(panic_info: &PanicHookInfo) -> Self {
        #[allow(clippy::manual_map)]
        let message = if let Some(v) = panic_info.payload().downcast_ref::<String>() {
            Some(v.clone())
        } else if let Some(v) = panic_info.payload().downcast_ref::<&str>() {
            Some(v.to_string())
        } else {
            None
        };
        let backtrace = Backtrace::force_capture().to_string();
        let location = panic_info
            .location()
            .map(|location| PanicLocation::new(location));

        Self {
            message,
            location,
            backtrace,
        }
    }

    /// Describes the panic of a task outside the runtime's threads (see
    /// [Runtime::report_task_panic]) by its payload alone.  The panic hook has
    /// already logged the panic's location.
    ///
    /// # Arguments
    ///
    /// * `task` - what the task was doing.
    /// * `payload` - the payload of the task's panic.
    fn from_task_panic(task: &str, payload: &(dyn Any + Send)) -> Self {
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .unwrap_or("(none)");
        Self {
            message: Some(format!("{task}: {message}")),
            location: None,
            backtrace: String::from("unavailable"),
        }
    }
}

#[derive(derive_more::Debug)]
struct RuntimeStorage {
    /// Runner configuration.
    pub config: StorageConfig,

    /// User options.
    pub options: StorageOptions,

    /// Backend.
    #[debug(skip)]
    pub backend: Arc<dyn StorageBackend>,

    // This is just here for the `Drop` behavior.
    #[allow(dead_code)]
    locked_directory: LockedDirectory,
}

/// Returns the circuit's memory limit: the `budget` minus the `reserved_memory`
/// outside the circuit. The reservation takes at most half of the budget, so
/// the circuit always keeps a limit.
fn circuit_max_rss(budget: Option<u64>, reserved_memory: u64) -> Option<u64> {
    budget.map(|budget| budget - reserved_memory.min(budget / 2))
}

/// The configured Bloom filter false positive rate: the storage option when it
/// is set, otherwise the deprecated dev tweak.
fn configured_bloom_false_positive_rate(
    storage_options: Option<&StorageOptions>,
    dev_tweaks: &DevTweaks,
) -> f64 {
    storage_options
        .and_then(|options| options.bloom_false_positive_rate)
        .unwrap_or_else(|| dev_tweaks.bloom_false_positive_rate())
}

/// Formats a size in bytes as the settings write it, such as `16G`, or
/// `510027367B` when no unit divides it.
fn format_size(bytes: Option<u64>) -> String {
    bytes.map_or("none".to_string(), |bytes| {
        let size = ConfigSize::from_bytes(bytes).to_string();
        if size.bytes().all(|b| b.is_ascii_digit()) {
            format!("{size}B")
        } else {
            size
        }
    })
}

/// The memory budget and the circuit's memory limit, in bytes.
struct MemoryLimit {
    /// The process memory budget from the config, if any: the circuit config
    /// at startup, then each resize through [`Runtime::set_memory_limit`].
    configured: Option<u64>,

    /// The circuit's memory limit, if any: `configured` capped by the memory
    /// available to the process, minus the reserved memory. It changes when
    /// either of them changes. See [`circuit_max_rss`].
    limit: Option<u64>,

    /// The container memory limit that a resize waits for. See
    /// [`Runtime::set_memory_limit`].
    page_cache: Option<page_cache::Target>,
}

/// Per-circuit state kept only for circuits running inside a [RuntimePool].
struct PooledState {
    parent: Runtime,
    worker: usize,
    merger_tasks: Mutex<usize>,
    mergers_done: std::sync::Condvar,
    /// Serializes `join_aux_threads` so a synchronous `join()` waits if an
    /// asynchronous cleanup task has already drained `aux_threads` and is
    /// still joining them.
    aux_join_lock: Mutex<()>,
    /// Set by a non-pool caller before stopping a pooled circuit so
    /// `Entry::drop` skips spawning asynchronous cleanup and lets `join()`
    /// complete teardown synchronously.
    caller_waits_cleanup: AtomicBool,
}

/// Role this runtime plays with respect to a [RuntimePool].
enum PoolRole {
    /// A regular standalone runtime that owns its own threads and resources.
    Standalone,
    /// The root runtime of a [RuntimePool], which owns the pool's shared
    /// threads, caches, slab allocators, RSS monitor, and panic state.
    Root,
    /// A circuit hosted inside a [RuntimePool].
    Circuit(Box<PooledState>),
}

/// Initialization arguments describing how a new [RuntimeInner] participates
/// in a [RuntimePool].
enum PoolInit {
    /// A regular standalone runtime.
    Standalone,
    /// The root runtime of a [RuntimePool], with its total shared buffer-cache
    /// budget in MiB.
    Root { cache_mib: usize },
    /// A circuit hosted inside a [RuntimePool] on `worker`.
    Circuit { parent: Runtime, worker: usize },
}

struct RuntimeInner {
    pool: PoolRole,
    layout: Layout,
    mode: Mode,
    step_size: StepSize,
    allow_input_during_commit: bool,
    dev_tweaks: DevTweaks,

    /// The RSS monitor refreshes the limit every second, so it picks up
    /// changes to the container's memory limit.
    memory_limit: Mutex<MemoryLimit>,

    /// Part of the budget used outside the circuit.
    reserved_memory: u64,

    /// Current process RSS.
    process_rss: AtomicU64,

    /// Current memory pressure updated every second as a function of process_rss, max_rss,
    /// and previous memory pressure.
    memory_pressure: Atomic<MemoryPressure>,

    /// Monotonic counter incremented whenever memory pressure transitions to high/critical.
    memory_pressure_epoch: AtomicU64,

    /// Used to notify merger threads when memory pressure changes.
    memory_pressure_notify: Arc<Notify>,

    /// Evicts Bloom filter modules under memory pressure, when the
    /// `adaptive_bloom_filter` dev tweak enables it.
    bloom_filter_manager: BloomFilterManager,

    storage: Option<RuntimeStorage>,
    store: LocalStore,
    kill_signal: KillSignal,
    aux_threads: Mutex<Vec<(JoinHandle<()>, Unparker)>>,
    buffer_caches: Vec<EnumMap<ThreadType, Arc<BufferCache>>>,

    /// Core IDs to pin foreground workers to.
    pin_cpus_fg: Vec<CoreId>,

    /// Core IDs to pin tokio merger background workers to.
    pin_cpus_bg: Vec<CoreId>,
    fbuf_slab_allocators: Vec<EnumMap<ThreadType, Arc<FBufSlabs>>>,
    worker_sequence_numbers: Vec<AtomicUsize>,
    /// Panic info collected from failed worker threads.
    panic_info: Vec<EnumMap<ThreadType, RwLock<Option<WorkerPanicInfo>>>>,
    panic_signal: PanicSignal,

    /// Tokio runtime that runs async merger tasks (see `AsyncMerger`).
    tokio_merger_runtime: Mutex<Option<TokioRuntime>>,

    /// Optional socket for exchange to listen on.
    ///
    /// When exchange initializes, it takes this socket.
    ///
    /// Passing in a socket allows the client to let the kernel pick a port
    /// number by binding to port 0.  Port numbers need to be known for all the
    /// hosts before we start the circuit, so without this feature we couldn't
    /// be sure that we'd have a set of available ports.
    exchange_listener: Mutex<Option<TcpListener>>,

    /// TLS for exchange, if any.
    exchange_tls: Option<ExchangeTls>,

    /// See [CircuitConfig::exchange_uuid].
    exchange_uuid: Uuid,
}

impl Drop for RuntimeInner {
    /// Raises the kill signal, so that a runtime that goes away without ever
    /// being killed still releases whoever waits on it.
    fn drop(&mut self) {
        debug!("dropping RuntimeInner");
        self.kill_signal.raise();
    }
}

impl Debug for RuntimeInner {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeInner")
            .field("layout", &self.layout)
            .field("storage", &self.storage)
            .finish()
    }
}

fn display_core_ids<'a>(iter: impl Iterator<Item = &'a CoreId>) -> String {
    format!(
        "{:?}",
        iter.map(|core| core.id).collect::<Vec<_>>().as_slice()
    )
}

// Map CPU IDs to core IDs for foreground and background workers.
//
// Returns a pair of vectors of core IDs, one for foreground workers and one for background workers.
fn map_pin_cpus(config: &CircuitConfig) -> (Vec<CoreId>, Vec<CoreId>) {
    if config.layout.is_multihost() {
        if !config.pin_cpus.is_empty() {
            warn!("CPU pinning not yet supported with multihost DBSP");
        }
        return (Vec::new(), Vec::new());
    }

    let merger_threads = config.num_merger_threads();

    let nworkers = config.layout.n_workers();
    let pin_cpus = config
        .pin_cpus
        .iter()
        .copied()
        .map(|id| CoreId { id })
        .collect::<IndexSet<_>>();
    let expected_cpus = nworkers + merger_threads;
    if pin_cpus.len() < expected_cpus {
        if !pin_cpus.is_empty() {
            warn!(
                "ignoring CPU pinning request because {nworkers} foreground workers and {} merger workers require {} pinned CPUs but only {} were specified",
                merger_threads,
                expected_cpus,
                pin_cpus.len()
            )
        }
        return (Vec::new(), Vec::new());
    }

    let Some(core_ids) = get_core_ids() else {
        warn!(
            "ignoring CPU pinning request because this system's core ids list could not be obtained"
        );
        return (Vec::new(), Vec::new());
    };
    let core_ids = core_ids.iter().copied().collect::<IndexSet<_>>();

    let missing_cpus = pin_cpus.difference(&core_ids).copied().collect::<Vec<_>>();
    if !missing_cpus.is_empty() {
        warn!(
            "ignoring CPU pinning request because requested CPUs {missing_cpus:?} are not available (available CPUs are: {})",
            display_core_ids(core_ids.iter())
        );
        return (Vec::new(), Vec::new());
    }

    let fg_cpus = &pin_cpus[0..nworkers];
    let bg_cpus = &pin_cpus[nworkers..expected_cpus];
    info!(
        "pinning foreground workers to CPUs {} and background workers to CPUs {}",
        display_core_ids(fg_cpus.iter()),
        display_core_ids(bg_cpus.iter())
    );
    let fg_pinning = (0..nworkers).map(|i| fg_cpus[i]).collect();

    let bg_pinning = (0..merger_threads).map(|i| bg_cpus[i]).collect();

    (fg_pinning, bg_pinning)
}

/// The runtime's "stop what you are doing" flag.
///
/// This is a [CancellationToken] paired with an [AtomicBool] shortcut, because
/// [CancellationToken::is_cancelled] locks a mutex and every operator polls
/// this flag.
///
/// If <https://github.com/tokio-rs/tokio/issues/7775> is ever fixed (e.g. by
/// <https://github.com/martin-augment/tokio/pull/59>), then this can be replaced
/// by a plain [CancellationToken].
#[derive(Debug, Default)]
struct KillSignal {
    raised: AtomicBool,
    token: CancellationToken,
}

impl KillSignal {
    /// Raises the signal.  Idempotent, and never lowered again.
    fn raise(&self) {
        self.raised.store(true, Ordering::SeqCst);
        self.token.cancel();
    }

    /// Whether the signal is raised.  Cheap enough to poll.
    fn is_raised(&self) -> bool {
        self.raised.load(Ordering::SeqCst)
    }

    /// A token that [KillSignal::raise] cancels, for awaiting the signal
    /// rather than polling it.
    fn token(&self) -> CancellationToken {
        self.token.clone()
    }

    /// A new, unraised signal whose token is cancelled when `self` is raised.
    ///
    /// Raising the child does not raise `self`.  [KillSignal::is_raised] on
    /// the child does not see the parent; a caller that needs both must check
    /// both.
    fn child(&self) -> Self {
        Self {
            raised: AtomicBool::new(false),
            token: self.token.child_token(),
        }
    }
}

/// The runtime's "a thread panicked" latch.
///
/// Unlike a flag, it can be waited on in a crossbeam [Select] next to the
/// workers' reply channels.  A panic on a thread that is not a worker, e.g. a
/// merger that a worker is blocked on, then still wakes the waiter.
///
/// Nothing is ever sent on the channel: raising the signal drops the only
/// sender, and a disconnected channel stays ready for every receiver.
///
/// [Select]: crossbeam::channel::Select
#[derive(Debug)]
struct PanicSignal {
    sender: Mutex<Option<Sender<()>>>,
    receiver: Receiver<()>,
    /// Cancelled after `sender` is dropped so an async waiter wakes up.
    token: CancellationToken,
}

impl PanicSignal {
    fn new() -> Self {
        let (sender, receiver) = bounded(0);
        Self {
            sender: Mutex::new(Some(sender)),
            receiver,
            token: CancellationToken::new(),
        }
    }

    /// Raises the signal.  Idempotent, and never lowered again.
    ///
    /// Runs in the panic hook, so it must not panic itself.
    fn raise(&self) {
        self.sender
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        self.token.cancel();
    }

    /// Whether the signal is raised.
    fn is_raised(&self) -> bool {
        matches!(self.receiver.try_recv(), Err(TryRecvError::Disconnected))
    }

    /// A receiver that is ready once the signal is raised.
    fn receiver(&self) -> Receiver<()> {
        self.receiver.clone()
    }

    /// A token that [PanicSignal::raise] cancels, for awaiting a panic.
    fn token(&self) -> CancellationToken {
        self.token.clone()
    }
}

impl RuntimeInner {
    fn pooled(&self) -> Option<&PooledState> {
        match &self.pool {
            PoolRole::Circuit(state) => Some(state),
            PoolRole::Standalone | PoolRole::Root => None,
        }
    }

    fn is_pool_root(&self) -> bool {
        matches!(self.pool, PoolRole::Root)
    }

    /// Wakes every aux thread so that it can notice the kill signal.
    fn unpark_aux_threads(&self) {
        for (_handle, unparker) in self.aux_threads.lock().unwrap().iter() {
            unparker.unpark();
        }
    }

    /// Waits for every aux thread to terminate.
    ///
    /// Callers must have signaled the kill first: an aux thread runs until
    /// then, so joining one before that never returns.
    ///
    /// The threads are taken out from under the lock before being joined.  An
    /// aux thread that reaches for `aux_threads` on its way out would
    /// otherwise deadlock against the join waiting for it.
    fn join_aux_threads(&self) {
        let _join_guard = self
            .pooled()
            .map(|pooled| pooled.aux_join_lock.lock().unwrap());
        let aux_threads: Vec<_> = self.aux_threads.lock().unwrap().drain(..).collect();
        for (handle, _unparker) in aux_threads {
            let _ = handle.join();
        }
    }

    fn new(config: CircuitConfig, pool: PoolInit) -> Result<Self, DbspError> {
        let nworkers = config.layout.local_workers().len();
        let buffer_cache_strategy = config.dev_tweaks.buffer_cache_strategy();
        let buffer_max_buckets = config.dev_tweaks.buffer_max_buckets;
        let buffer_cache_allocation_strategy = config
            .dev_tweaks
            .effective_buffer_cache_allocation_strategy();
        let fbuf_slab_bytes_per_class = config.dev_tweaks.fbuf_slab_bytes_per_class();
        let storage = if let Some(storage) = config.storage.clone() {
            let locked_directory =
                LockedDirectory::new_blocking(storage.config.path(), Duration::from_secs(60))?;
            let backend = storage.backend;

            if let Some(init_checkpoint) = storage.init_checkpoint
                && !backend
                    .exists(&Checkpointer::checkpoint_dir(init_checkpoint).join("CHECKPOINT"))?
            {
                return Err(DbspError::Storage(StorageError::CheckpointNotFound(
                    init_checkpoint,
                )));
            }

            Some(RuntimeStorage {
                config: storage.config,
                options: storage.options,
                backend,
                locked_directory,
            })
        } else {
            None
        };

        let (buffer_caches, fbuf_slab_allocators) = match &pool {
            PoolInit::Circuit { parent, worker } => (
                vec![parent.inner().buffer_caches[*worker].clone()],
                vec![parent.inner().fbuf_slab_allocators[*worker].clone()],
            ),
            PoolInit::Standalone | PoolInit::Root { .. } => {
                let total_cache_bytes = match pool {
                    PoolInit::Root { cache_mib } => cache_mib.saturating_mul(1024 * 1024),
                    PoolInit::Standalone => {
                        if let Some(storage) = &storage {
                            match storage.options.cache_size {
                                Some(cache_size) => cache_size.as_usize(),
                                None => 256usize
                                    .saturating_mul(1024 * 1024)
                                    .saturating_mul(nworkers)
                                    .saturating_mul(ThreadType::LENGTH),
                            }
                        } else {
                            // Dummy buffer cache.
                            1
                        }
                    }
                    PoolInit::Circuit { .. } => unreachable!(),
                };

                info!(
                    "Setting up buffer caches: {buffer_cache_strategy:?} {buffer_cache_allocation_strategy:?} buckets={buffer_max_buckets:?} total_size={:?} MiB",
                    total_cache_bytes / (1024 * 1024)
                );
                let buffer_caches = build_buffer_caches(
                    nworkers,
                    total_cache_bytes,
                    buffer_cache_strategy,
                    buffer_max_buckets,
                    buffer_cache_allocation_strategy,
                );

                info!(
                    "Setting up FBuf slab allocators: bytes_per_class={fbuf_slab_bytes_per_class}"
                );
                let fbuf_slab_allocators = (0..nworkers)
                    .map(|_| {
                        let allocator = Arc::new(FBufSlabs::new(fbuf_slab_bytes_per_class));
                        enum_map! {
                            ThreadType::Foreground => allocator.clone(),
                            ThreadType::Background => allocator.clone(),
                        }
                    })
                    .collect();

                (buffer_caches, fbuf_slab_allocators)
            }
        };

        let (pin_cpus_fg, pin_cpus_bg) = map_pin_cpus(&config);

        if !config.dev_tweaks.other_options.is_empty() {
            warn!(
                "Circuit dev_tweaks includes unknown options: {:?}",
                &config.dev_tweaks.other_options
            );
        }

        let bloom_filter_manager = BloomFilterManager::new(
            config.dev_tweaks.adaptive_bloom_filter(),
            configured_bloom_false_positive_rate(
                storage.as_ref().map(|storage| &storage.options),
                &config.dev_tweaks,
            ),
        );
        if config.dev_tweaks.adaptive_bloom_filter() {
            info!("dev_tweaks.adaptive_bloom_filter enabled (experimental)");
        }

        if config.dev_tweaks.streaming_exchange() {
            info!("dev_tweaks.streaming_exchange enabled");
        } else {
            info!("dev_tweaks.streaming_exchange disabled");
        }

        let exchange_tls = config.exchange_tls.filter(|_| {
            let enabled = config.dev_tweaks.tls_exchange();
            if !enabled {
                info!("dev_tweaks.tls_exchange disabled: exchanging data in plaintext");
            }
            enabled
        });

        let (kill_signal, pool) = match pool {
            PoolInit::Circuit { parent, worker } => (
                parent.inner().kill_signal.child(),
                PoolRole::Circuit(Box::new(PooledState {
                    parent,
                    worker,
                    merger_tasks: Mutex::new(0),
                    mergers_done: std::sync::Condvar::new(),
                    aux_join_lock: Mutex::new(()),
                    caller_waits_cleanup: AtomicBool::new(false),
                })),
            ),
            PoolInit::Root { .. } => (KillSignal::default(), PoolRole::Root),
            PoolInit::Standalone => (KillSignal::default(), PoolRole::Standalone),
        };

        Ok(Self {
            pool,
            kill_signal,
            pin_cpus_fg,
            pin_cpus_bg,
            layout: config.layout,
            mode: config.mode,
            step_size: config.step_size,
            allow_input_during_commit: config.allow_input_during_commit,
            dev_tweaks: config.dev_tweaks,
            memory_limit: Mutex::new(MemoryLimit {
                configured: config.max_rss_bytes,
                limit: circuit_max_rss(config.max_rss_bytes, config.reserved_memory_bytes),
                page_cache: None,
            }),
            reserved_memory: config.reserved_memory_bytes,
            process_rss: AtomicU64::new(process_rss_bytes().unwrap_or_default()),
            memory_pressure: Atomic::new(MemoryPressure::Low),
            memory_pressure_epoch: AtomicU64::new(0),
            memory_pressure_notify: Arc::new(Notify::new()),
            bloom_filter_manager,
            storage,
            store: TypedDashMap::new(),
            aux_threads: Mutex::new(Vec::new()),
            buffer_caches,
            fbuf_slab_allocators,
            worker_sequence_numbers: (0..nworkers).map(|_| AtomicUsize::new(0)).collect(),
            panic_info: (0..nworkers)
                .map(|_| EnumMap::from_fn(|_| RwLock::new(None)))
                .collect(),
            panic_signal: PanicSignal::new(),
            tokio_merger_runtime: Mutex::new(None),
            exchange_listener: Mutex::new(config.exchange_listener),
            exchange_tls,
            exchange_uuid: config.exchange_uuid,
        })
    }

    fn pin_cpu(&self) {
        match current_thread_type() {
            Some(ThreadType::Foreground) => {
                if !self.pin_cpus_fg.is_empty() {
                    let local_worker_offset = Runtime::local_worker_offset();
                    let core = self.pin_cpus_fg[local_worker_offset];
                    if !core_affinity::set_for_current(core) {
                        warn!(
                            "failed to pin foreground worker {local_worker_offset} to core {}",
                            core.id
                        );
                    }
                }
            }
            Some(ThreadType::Background) => {
                if !self.pin_cpus_bg.is_empty() {
                    let local_worker_offset = Runtime::local_worker_offset();
                    let core = self.pin_cpus_bg[local_worker_offset];
                    if !core_affinity::set_for_current(core) {
                        warn!(
                            "failed to pin background worker {local_worker_offset} to core {}",
                            core.id
                        );
                    }
                }
            }
            None => {
                panic!("pin_cpu() called outside of a runtime or on an aux thread");
            }
        }
    }

    fn memory_pressure(&self) -> MemoryPressure {
        if let Some(pooled) = self.pooled() {
            return pooled.parent.current_memory_pressure();
        }
        self.memory_pressure.load(Ordering::Relaxed)
    }

    fn memory_limit(&self) -> MutexGuard<'_, MemoryLimit> {
        self.memory_limit
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn max_rss(&self) -> Option<u64> {
        if let Some(pooled) = self.pooled() {
            return pooled.parent.max_rss_bytes();
        }
        self.memory_limit().limit
    }

    /// Lets the Bloom filter manager react to `pressure`, and logs a change
    /// of the module limit. Logs a hold only when its reason differs from
    /// `last_hold`, not on every tick.
    fn tick_bloom_filters(
        &self,
        pressure: MemoryPressure,
        process_rss: u64,
        last_hold: &mut Option<BloomHold>,
    ) {
        let memory = self.max_rss().map(|max_rss| BloomMemory {
            rss: process_rss as usize,
            max_rss: max_rss as usize,
        });
        let tick = self
            .bloom_filter_manager
            .tick(pressure, memory, Instant::now());
        *last_hold = match tick {
            BloomTick::Idle => None,
            BloomTick::Step { from, to } => {
                info!(
                    "Resizing Bloom filters from {from} to {to} modules at {pressure} memory pressure"
                );
                None
            }
            BloomTick::Held(hold) => {
                if last_hold.map(|last| discriminant(&last)) != Some(discriminant(&hold)) {
                    debug!(
                        "Bloom filters keep at most {} modules at {pressure} memory pressure: {hold:?}",
                        self.bloom_filter_manager.max_modules().unwrap_or(0)
                    );
                }
                Some(hold)
            }
        };
    }

    /// Drops page cache of the files under `dir` if a resize waits for a lower
    /// memory limit in `cgroup`.
    fn check_page_cache(&self, cgroup: &Cgroup, dir: &Path) {
        page_cache::check(
            &self.memory_limit,
            |memory_limit| &mut memory_limit.page_cache,
            cgroup,
            dir,
        );
    }

    /// Recomputes the circuit's memory limit from `available_memory`, and
    /// logs the new limit if it changed.
    fn update_max_rss(&self, available_memory: Option<u64>) {
        let mut memory_limit = self.memory_limit();
        // The memory available to the process caps the configured budget.
        let budget = memory_limit
            .configured
            .into_iter()
            .chain(available_memory)
            .min();
        let limit = circuit_max_rss(budget, self.reserved_memory);
        if replace(&mut memory_limit.limit, limit) == limit {
            return;
        }
        info!(
            "process memory limit set to {} (configured: {}, available: {}, reserved: {})",
            format_size(limit),
            format_size(memory_limit.configured),
            format_size(available_memory),
            format_size(Some(self.reserved_memory))
        );
        if budget.is_some_and(|budget| self.reserved_memory > budget / 2) {
            warn!(
                "reserved memory ({}) exceeds half of the memory budget ({}); reserving only half",
                format_size(Some(self.reserved_memory)),
                format_size(budget)
            );
        }
    }

    /// Compute memory pressure based on the current process RSS.
    ///
    /// Final memory pressure is computed taking into account the previous memory pressure level as well.
    fn raw_memory_pressure(&self, process_rss: u64) -> MemoryPressure {
        let process_rss = process_rss as f64;

        let Some(max_rss) = self.max_rss() else {
            return MemoryPressure::Low;
        };

        if process_rss >= (CRITICAL_MEMORY_PRESSURE_THRESHOLD * max_rss as f64) {
            return MemoryPressure::Critical;
        }

        if process_rss >= (HIGH_MEMORY_PRESSURE_THRESHOLD * max_rss as f64) {
            return MemoryPressure::High;
        }

        if process_rss >= (MODERATE_MEMORY_PRESSURE_THRESHOLD * max_rss as f64) {
            return MemoryPressure::Moderate;
        }

        MemoryPressure::Low
    }
}

// Panic callback used to record worker thread panic information
// in the runtime.
//
// Note: this is a global hook shared by all threads in the process.
// It is installed when a new DBSP runtime starts, possibly overriding
// a hook installed by another DBSP instance.  However it should work
// correctly for threads from different DBSP runtimes or for threads
// that don't belong to any DBSP runtime since it uses `RUNTIME`
// thread-local variable to detect a DBSP runtime.
fn panic_hook(panic_info: &PanicHookInfo<'_>, previous_panic_hook: &dyn Fn(&PanicHookInfo<'_>)) {
    // Call the previous panic hook first.
    previous_panic_hook(panic_info);

    // A thread-local destructor can panic after `RUNTIME` is gone.  Panicking
    // again here would turn a panic that the caller catches into an abort.
    let _ = try_with_runtime(|runtime| {
        if let Ok(runtime) = runtime.try_borrow()
            && let Some(runtime) = runtime.as_ref()
        {
            runtime.panic(panic_info);
        }
    });
}

/// A multithreaded runtime that hosts `N` circuits running in parallel worker
/// threads. Typically, all `N` circuits are identical, but this is not required
/// or enforced.
#[repr(transparent)]
#[derive(Clone, Debug)]
pub struct Runtime(Arc<RuntimeInner>);

/// A weak reference to a [Runtime].
#[repr(transparent)]
#[derive(Clone, Debug)]
pub struct WeakRuntime(Weak<RuntimeInner>);

impl WeakRuntime {
    pub fn upgrade(&self) -> Option<Runtime> {
        self.0.upgrade().map(Runtime)
    }
}

/// Stores the panic hook that was installed before the first DBSP runtime
/// started, so that the DBSP custom hook can call it.
///
/// This is the default Rust panic hook, unless the process installed its own,
/// such as the pipeline server's hook that counts panics for the
/// `process_panics_total` metric.  It must not be dropped, or such a hook
/// silently stops working.  It is taken only once, before DBSP installs its
/// own hook, so the DBSP hook never calls itself.
#[allow(clippy::type_complexity)]
static PREVIOUS_PANIC_HOOK: Lazy<Box<dyn Fn(&PanicHookInfo<'_>) + 'static + Sync + Send>> =
    Lazy::new(panic::take_hook);

/// Returns the panic hook that was installed before the first DBSP runtime
/// started.
fn previous_panic_hook() -> &'static (dyn Fn(&PanicHookInfo<'_>) + 'static + Sync + Send) {
    &*PREVIOUS_PANIC_HOOK
}

impl Runtime {
    /// Creates a new runtime with the specified `layout` and runs user-provided
    /// closure `circuit` in each thread, and returns a handle to the runtime. The closure
    /// takes an unparker.  The runtime will use this unparker to wake up the thread
    /// when terminating the circuit.
    ///
    /// The `layout` may be specified as a number of worker threads or as a
    /// [`Layout`].
    ///
    /// # Examples
    /// ```
    /// # #[cfg(all(windows, miri))]
    /// # fn main() {}
    ///
    /// # #[cfg(not(all(windows, miri)))]
    /// # fn main() {
    /// use dbsp::circuit::{Circuit, RootCircuit, Runtime};
    ///
    /// // Create a runtime with 4 worker threads.
    /// let hruntime = Runtime::run(4, |_parker| {
    ///     // This closure runs within each worker thread.
    ///     let root = RootCircuit::build(move |circuit| {
    ///         // Populate `circuit` with operators.
    ///         Ok(())
    ///     })
    ///     .unwrap()
    ///     .0;
    ///
    ///     // Run circuit for 100 clock cycles.
    ///     for _ in 0..100 {
    ///         root.transaction().unwrap();
    ///     }
    /// })
    /// .unwrap();
    ///
    /// // Wait for all worker threads to terminate.
    /// hruntime.join().unwrap();
    /// # }
    /// ```
    pub fn run<F>(config: impl Into<CircuitConfig>, circuit: F) -> Result<RuntimeHandle, DbspError>
    where
        F: FnOnce(Parker) + Clone + Send + 'static,
    {
        let config = config.into();
        if config.runtime_pool.is_some() {
            return Err(DbspError::Runtime(Error::UnsupportedPoolOperation(
                "Runtime::run cannot host pooled circuits".into(),
            )));
        }
        Self::run_inner(config, PoolInit::Standalone, circuit)
    }

    pub(super) fn run_pool<F>(
        config: CircuitConfig,
        cache_mib: usize,
        circuit: F,
    ) -> Result<RuntimeHandle, DbspError>
    where
        F: FnOnce(Parker) + Clone + Send + 'static,
    {
        Self::run_inner(config, PoolInit::Root { cache_mib }, circuit)
    }

    fn run_inner<F>(
        mut config: CircuitConfig,
        pool: PoolInit,
        circuit: F,
    ) -> Result<RuntimeHandle, DbspError>
    where
        F: FnOnce(Parker) + Clone + Send + 'static,
    {
        if config.step_size == StepSize::FullSteps {
            config.dev_tweaks.splitter_chunk_size_records = Some(u64::MAX);
        }

        let workers = config.layout.local_workers();
        let num_merger_threads = config.num_merger_threads();

        let runtime = Self(Arc::new(RuntimeInner::new(config, pool)?));

        // Install custom panic hook.
        let previous_hook = previous_panic_hook();
        panic::set_hook(Box::new(move |panic_info| {
            panic_hook(panic_info, previous_hook)
        }));

        // Create a tokio runtime for async merger tasks.
        let runtime_clone = runtime.clone();
        let merger_index = AtomicUsize::new(0);
        let tokio_merger_runtime: TokioRuntime = {
            info!("starting dbsp merger tokio runtime, workers: {num_merger_threads}",);

            TokioBuilder::new_multi_thread()
                .worker_threads(num_merger_threads)
                .thread_name_fn(|| {
                    use std::sync::atomic::{AtomicUsize, Ordering};
                    static ATOMIC_ID: AtomicUsize = AtomicUsize::new(0);
                    let id = ATOMIC_ID.fetch_add(1, Ordering::SeqCst);
                    format!("merger-{}", id)
                })
                .on_thread_start(move || {
                    set_current_thread_type(ThreadType::Background);
                    if runtime_clone.inner().is_pool_root() {
                        let index = merger_index.fetch_add(1, Ordering::Relaxed);
                        if let Some(core) = runtime_clone.inner().pin_cpus_bg.get(index)
                            && !core_affinity::set_for_current(*core)
                        {
                            warn!("failed to pin pool merger {index} to core {}", core.id);
                        }
                    }
                    RUNTIME.with(|rt| *rt.borrow_mut() = Some(runtime_clone.clone()));
                })
                .thread_stack_size(6 * 1024 * 1024)
                .enable_all()
                .build()
                .unwrap()
        };

        runtime
            .inner()
            .tokio_merger_runtime
            .lock()
            .unwrap()
            .replace(tokio_merger_runtime);

        // Monitor process RSS and update memory pressure. Also drop page cache
        // when a resize waits for a lower container memory limit.
        let storage_cgroup = runtime
            .storage_path()
            .map(Path::to_path_buf)
            .zip(Cgroup::own());
        let rss_monitor = runtime.spawn_aux_thread("rss-monitor", Parker::new(), move |parker| {
            let runtime = Runtime::runtime().unwrap();

            let mut pressure_span = None;
            let mut bloom_hold = None;
            while !Runtime::kill_in_progress() {
                runtime.inner().update_max_rss(available_memory_bytes());
                let process_rss = process_rss_bytes().unwrap_or_default();
                runtime
                    .inner()
                    .process_rss
                    .store(process_rss, Ordering::Relaxed);

                let previous_pressure = runtime.inner().memory_pressure();
                let current_memory_pressure = runtime.inner().raw_memory_pressure(process_rss);

                // Update effective memory pressure based on the previous and current memory pressure levels.
                //
                // Current memory pressure is computed based on the current process RSS.
                // Effective memory pressure determines how aggressively the circuit pushes batches to disk.
                // We introduce a delay between the current memory pressure decreases past the threshold of the
                // current level, and the effective memory pressure follows.
                //
                // - When memory pressure is low or medium, the effective memory pressure follows the current memory pressure.
                // - When memory pressure is high or critical, we keep the effective memory pressure at the previous level until
                //   the current memory pressure goes two levels down: high -> low or critical -> moderate.
                let new_memory_pressure = match (previous_pressure, current_memory_pressure) {
                    (MemoryPressure::Low | MemoryPressure::Moderate, _) => current_memory_pressure,
                    (MemoryPressure::High, MemoryPressure::Critical) => MemoryPressure::Critical,
                    (MemoryPressure::High, MemoryPressure::High | MemoryPressure::Moderate) => {
                        MemoryPressure::High
                    }
                    (MemoryPressure::High, MemoryPressure::Low) => MemoryPressure::Low,
                    (MemoryPressure::Critical, MemoryPressure::Critical | MemoryPressure::High) => {
                        MemoryPressure::Critical
                    }
                    (MemoryPressure::Critical, MemoryPressure::Moderate | MemoryPressure::Low) => {
                        current_memory_pressure
                    }
                };
                if pressure_span.is_none() || new_memory_pressure != previous_pressure {
                    pressure_span = Some(
                        LongSpanBuilder::new("memory-pressure")
                            .with_tooltip(new_memory_pressure.to_string())
                            .build(),
                    );
                }

                runtime
                    .inner()
                    .memory_pressure
                    .store(new_memory_pressure, Ordering::Relaxed);

                // At high and critical levels, wakeup merger threads to push all in-memory batches to disk.
                if previous_pressure < MemoryPressure::High
                    && new_memory_pressure >= MemoryPressure::High
                {
                    runtime
                        .inner()
                        .memory_pressure_epoch
                        .fetch_add(1, Ordering::Relaxed);
                    runtime.inner().memory_pressure_notify.notify_waiters();
                }
                runtime.inner().tick_bloom_filters(
                    new_memory_pressure,
                    process_rss,
                    &mut bloom_hold,
                );
                if let Some((dir, cgroup)) = &storage_cgroup {
                    runtime.inner().check_page_cache(cgroup, dir);
                }
                parker.park_timeout(Duration::from_secs(1));
            }
            drop(pressure_span);
        });
        rss_monitor.expect("nothing can kill the runtime before its workers start");

        let workers = workers
            .map(|worker_index| {
                let runtime = runtime.clone();
                let build_circuit = circuit.clone();
                let parker = Parker::new();
                let unparker = parker.unparker().clone();
                let local_worker_offset =
                    worker_index - runtime.inner().layout.local_workers().start;
                let fbuf_slab_allocator =
                    runtime.get_fbuf_slab_allocator(local_worker_offset, ThreadType::Foreground);
                let handle = Builder::new()
                    .name(format!("dbsp-worker-{worker_index}"))
                    .spawn(move || {
                        // Set the worker's runtime handle and index
                        WORKER_INDEX.set(worker_index);
                        set_current_thread_type(ThreadType::Foreground);
                        set_thread_slab_pool(Some(fbuf_slab_allocator));
                        runtime.inner().pin_cpu();
                        RUNTIME.with(|rt| *rt.borrow_mut() = Some(runtime));

                        // Build the worker's circuit
                        build_circuit(parker);
                    })
                    .unwrap_or_else(|error| {
                        panic!("failed to spawn worker thread {worker_index}: {error}");
                    });
                (handle, unparker)
            })
            .collect::<Vec<_>>();

        Ok(RuntimeHandle::new(runtime, workers))
    }

    pub(super) fn for_pool(
        mut config: CircuitConfig,
        parent: Runtime,
        worker: usize,
    ) -> Result<Self, DbspError> {
        if config.step_size == StepSize::FullSteps {
            config.dev_tweaks.splitter_chunk_size_records = Some(u64::MAX);
        }
        Ok(Self(Arc::new(RuntimeInner::new(
            config,
            PoolInit::Circuit { parent, worker },
        )?)))
    }

    pub(super) fn belongs_to_pool(&self, pool: &Runtime) -> bool {
        Arc::ptr_eq(&self.0, &pool.0)
            || self
                .inner()
                .pooled()
                .is_some_and(|pooled| Arc::ptr_eq(&pooled.parent.0, &pool.0))
    }

    pub(super) fn on_own_pool_thread(&self) -> bool {
        self.inner().pooled().is_some_and(|pooled| {
            Runtime::runtime().is_some_and(|current| current.belongs_to_pool(&pooled.parent))
        })
    }

    pub(super) fn is_pooled(&self) -> bool {
        self.inner().pooled().is_some()
    }

    pub(super) fn stop(&self) {
        self.inner().kill_signal.raise();
    }

    pub(super) fn stop_pool(&self) {
        if let Some(pooled) = self.inner().pooled() {
            pooled.parent.stop();
        } else {
            self.stop();
        }
    }

    pub(super) fn unpark_aux_threads(&self) {
        self.inner().unpark_aux_threads();
    }

    pub(crate) fn track_merger(&self) -> MergerTaskGuard {
        if let Some(pooled) = self.inner().pooled() {
            *pooled.merger_tasks.lock().unwrap() += 1;
            MergerTaskGuard(Some(self.clone()))
        } else {
            MergerTaskGuard(None)
        }
    }

    pub(super) fn wait_for_mergers(&self) {
        if let Some(pooled) = self.inner().pooled() {
            let mut count = pooled.merger_tasks.lock().unwrap();
            while *count != 0 {
                count = pooled.mergers_done.wait(count).unwrap();
            }
        }
    }

    pub(super) fn set_caller_waits_cleanup(&self) {
        if let Some(pooled) = self.inner().pooled() {
            pooled.caller_waits_cleanup.store(true, Ordering::Release);
        }
    }

    pub(super) fn caller_waits_cleanup(&self) -> bool {
        self.inner()
            .pooled()
            .is_some_and(|pooled| pooled.caller_waits_cleanup.load(Ordering::Acquire))
    }

    /// Completes pooled circuit cleanup synchronously: joins auxiliary threads,
    /// waits for in-flight merger tasks to exit, and clears the local store.
    pub(super) fn finish_pooled_cleanup(&self) {
        self.inner().join_aux_threads();
        self.wait_for_mergers();
        self.local_store().clear();
    }

    /// Completes pooled circuit cleanup without blocking a foreground worker
    /// thread. If no merger tasks or auxiliary threads remain, clears the local
    /// store immediately; otherwise runs [`Self::finish_pooled_cleanup`] on a
    /// blocking task of the shared merger runtime.
    pub(super) fn finish_pooled_cleanup_async(&self) {
        let has_mergers = self
            .inner()
            .pooled()
            .is_some_and(|pooled| *pooled.merger_tasks.lock().unwrap() != 0);
        let has_aux = !self.inner().aux_threads.lock().unwrap().is_empty();
        if !has_mergers && !has_aux {
            self.local_store().clear();
            return;
        }
        let runtime = self.clone();
        let owner = self
            .inner()
            .pooled()
            .map(|pooled| &pooled.parent)
            .unwrap_or(self);
        let handle = owner
            .inner()
            .tokio_merger_runtime
            .lock()
            .unwrap()
            .as_ref()
            .map(|rt| rt.handle().clone());
        if let Some(handle) = handle {
            let _ = handle.spawn_blocking(move || runtime.finish_pooled_cleanup());
        } else {
            let _ = std::thread::Builder::new()
                .name("dbsp-pool-cleanup".into())
                .spawn(move || runtime.finish_pooled_cleanup());
        }
    }

    pub(super) fn enter_foreground(
        &self,
        runtime_idle: Option<crate::profile::RuntimeIdle>,
    ) -> ForegroundGuard {
        let runtime = RUNTIME.replace(Some(self.clone()));
        let worker = WORKER_INDEX.replace(0);
        let thread_type = CURRENT_THREAD_TYPE.replace(Some(ThreadType::Foreground));
        let cache = BUFFER_CACHE.replace(Some(self.get_buffer_cache(0, ThreadType::Foreground)));
        let slabs = set_thread_slab_pool(Some(
            self.get_fbuf_slab_allocator(0, ThreadType::Foreground),
        ));
        let runtime_idle = crate::profile::replace_runtime_idle(runtime_idle);
        ForegroundGuard {
            runtime,
            worker,
            thread_type,
            cache,
            slabs,
            runtime_idle,
        }
    }

    pub fn downgrade(&self) -> WeakRuntime {
        WeakRuntime(Arc::downgrade(&self.0))
    }

    /// Returns a reference to the multithreaded runtime that
    /// manages the current worker thread, or `None` if the thread
    /// runs without a runtime.
    ///
    /// Worker threads created by the [`Runtime::run`] method can access
    /// the services provided by this API via an instance of `struct Runtime`,
    /// which they can obtain by calling `Runtime::runtime()`.  DBSP circuits
    /// created without a managed runtime run in the context of the client
    /// thread.  When invoked by such a thread, this method returns `None`.
    #[allow(clippy::self_named_constructors)]
    pub fn runtime() -> Option<Runtime> {
        with_runtime(|rt| rt.borrow().clone())
    }

    /// Returns this runtime's storage backend, if storage is configured.
    ///
    /// # Panic
    ///
    /// Panics if this thread is not in a [Runtime].
    pub fn storage_backend() -> Result<Arc<dyn StorageBackend>, StorageError> {
        Runtime::runtime()
            .unwrap()
            .inner()
            .storage
            .as_ref()
            .map_or(Err(StorageError::StorageDisabled), |storage| {
                Ok(storage.backend.clone())
            })
    }

    /// Returns this thread's buffer-cache handle:
    ///
    /// - If the thread is a foreground thread or a background task, returns
    ///   that thread or task's buffer cache.
    ///
    /// - If the thread's [Runtime] does not have storage configured, the cache
    ///   size is trivially small.
    ///
    /// - If the thread is not in a [Runtime], then the cache is shared among
    ///   all such threads. (Such a thread might be in a circuit that uses
    ///   storage, but there's no way to know because only [Runtime] makes that
    ///   available at a thread level.)
    ///
    /// - If the thread is a background thread, but no buffer cache is set, this
    ///   ordinarily indicates a bug.  However, this can happen when a
    ///   background task is dropped, because it's normal for task-local
    ///   variables to be unavailable in `Drop` during task shutdown.
    ///
    /// The function returns `None` in that case, and when a thread-local
    /// destructor calls it after this thread's buffer cache or runtime is gone
    /// (for example while the thread calls `std::process::exit`).  There is
    /// no cache to use in either case.
    pub fn buffer_cache() -> Option<Arc<BufferCache>> {
        // A thread-local destructor can drop a file-backed batch after this
        // thread's buffer cache, or its runtime, is gone, for example while a
        // thread calls `std::process::exit`.  There is nothing to evict from
        // then, and panicking in a thread-local destructor aborts the process.
        let Ok(buffer_cache) = BUFFER_CACHE.try_with(|bc| bc.borrow().clone()) else {
            return None;
        };
        if let Some(buffer_cache) = buffer_cache {
            // Fast path common case for foreground threads.
            Some(buffer_cache)
        } else if let Ok(buffer_cache) = TOKIO_BUFFER_CACHE.try_get() {
            // Background tasks case.
            Some(buffer_cache)
        } else if let Ok(runtime) = RUNTIME.try_with(|rt| rt.borrow().clone())
            && let Some(rt) = runtime
            && let Some(thread_type) = current_thread_type()
        {
            // Slow path for threads running in a [Runtime].
            match thread_type {
                ThreadType::Foreground => {
                    let buffer_cache =
                        rt.get_buffer_cache(Runtime::local_worker_offset(), thread_type);
                    BUFFER_CACHE.set(Some(buffer_cache.clone()));
                    Some(buffer_cache)
                }
                ThreadType::Background => {
                    // We are in a background thread in a Tokio runtime but no
                    // buffer cache is set in [TOKIO_BUFFER_CACHE].  This is
                    // probably a bug, but it can happen when a background task
                    // is canceled.  It is one of the two reasons that this
                    // function returns an `Option`; the other is thread-local
                    // teardown, above.
                    None
                }
            }
        } else {
            // Fallback path for threads outside a [Runtime].
            let buffer_cache = AUXILIARY_CACHE.clone();
            BUFFER_CACHE.set(Some(buffer_cache.clone()));
            Some(buffer_cache)
        }
    }

    /// Spawn an auxiliary thread inside the runtime.
    ///
    /// The auxiliary thread will have access to the runtime's resources,
    /// including the storage backend. The current use case for this is to be
    /// able to use spines outside of the DBSP worker threads, e.g., to maintain
    /// output buffers.
    ///
    /// This doesn't give the thread a worker index or a [ThreadType], so it
    /// won't have access to a particular worker's storage cache.  Instead, it
    /// will use the small global storage cache, which is probably sufficient
    /// for simple purposes like output buffers or writing checkpoints.
    ///
    /// `f` must return once [Runtime::kill_in_progress] holds, because
    /// [RuntimeHandle::join] joins the aux threads. An aux thread that waits
    /// for anything else deadlocks whoever kills the runtime, and a kill can
    /// come from any thread, including one the aux thread expects to hear from.
    ///
    /// The rule reaches further than `f` itself: it binds everything `f` waits
    /// for, however long the chain. The controller's output threads are aux
    /// threads, so it binds every output connector too.
    ///
    /// # Arguments
    ///
    /// * `thread_name` - The name of the thread.
    /// * `parker` - The thread will use this parker when waiting for work. The runtime
    ///   unparks the thread through it when terminating.
    /// * `f` - The function to execute in the thread.
    ///
    /// Returns [SchedulerError::Killed], and does not run `f`, if the runtime
    /// has been killed.
    pub fn spawn_aux_thread<F>(
        &self,
        thread_name: &str,
        parker: Parker,
        f: F,
    ) -> Result<(), SchedulerError>
    where
        F: FnOnce(Parker) + Send + 'static,
    {
        // [RuntimeHandle::join] raises the kill before it unparks and drains
        // `aux_threads` under this lock, so a thread added here is always
        // unparked and joined.
        let mut aux_threads = self.inner().aux_threads.lock().unwrap();
        if self.kill_requested() {
            return Err(SchedulerError::Killed);
        }

        let runtime = self.clone();
        let unparker = parker.unparker().clone();
        let handle = Builder::new()
            .name(thread_name.to_string())
            .spawn(move || {
                let _guard = runtime.enter();
                f(parker)
            })
            .expect("failed to spawn auxiliary thread");
        aux_threads.push((handle, unparker));
        Ok(())
    }

    /// Makes the current thread run in this runtime.  [Runtime::runtime] will
    /// return this runtime and [Runtime::storage_backend] will return its
    /// storage backend.  Returns a guard that, when dropped, will take this
    /// thread out of the runtime.
    ///
    /// This doesn't give the thread a worker index or a [ThreadType], so it
    /// won't have access to a particular worker's storage cache.  Instead, it
    /// will use the small global storage cache, which is probably sufficient
    /// for simple purposes like output buffers or writing checkpoints.
    ///
    /// This must not be called from a thread that is already running in a
    /// thread associated with a runtime.
    ///
    /// This is meant for short-lived uses of the runtime that will complete on
    /// their own.  For daemon threads, [Runtime::spawn_aux_thread] is a better
    /// choice.
    pub fn enter(&self) -> RuntimeGuard {
        RUNTIME.with(|rt| {
            let mut runtime = rt.borrow_mut();
            assert!(runtime.is_none());
            *runtime = Some(self.clone());
        });
        RuntimeGuard::new()
    }

    /// Returns this runtime's buffer-cache handle for thread type `thread_type`
    /// in worker with local offset `local_worker_offset`.
    ///
    /// Usually it's easier and faster to call [Runtime::buffer_cache] instead.
    pub fn get_buffer_cache(
        &self,
        local_worker_offset: usize,
        thread_type: ThreadType,
    ) -> Arc<BufferCache> {
        self.0.buffer_caches[local_worker_offset][thread_type].clone()
    }

    pub(crate) fn get_fbuf_slab_allocator(
        &self,
        local_worker_offset: usize,
        thread_type: ThreadType,
    ) -> Arc<FBufSlabs> {
        self.0.fbuf_slab_allocators[local_worker_offset][thread_type].clone()
    }

    /// Returns `(current, max)`, reporting the amount of the buffer cache
    /// that is currently used and its maximum size, both in bytes.
    pub fn cache_occupancy(&self) -> (usize, usize) {
        if self.0.storage.is_some() || self.0.is_pool_root() {
            let mut seen = HashSet::new();
            self.0
                .buffer_caches
                .iter()
                .flat_map(|map| map.values())
                .filter(|cache| seen.insert(cache.backend_id()))
                .map(|cache| cache.occupancy())
                .fold((0, 0), |(a_cur, a_max), (b_cur, b_max)| {
                    (a_cur + b_cur, a_max + b_max)
                })
        } else {
            (0, 0)
        }
    }

    /// Returns aggregate statistics for the `FBuf` slab pools used by storage.
    pub fn fbuf_slabs_stats(&self) -> FBufSlabsStats {
        if self.0.storage.is_some() || self.0.is_pool_root() {
            let mut seen = HashSet::new();
            self.0
                .fbuf_slab_allocators
                .iter()
                .flat_map(|map| map.values())
                .filter(|allocator| seen.insert(allocator.backend_id()))
                .map(|allocator| allocator.stats())
                .fold(FBufSlabsStats::default(), |mut stats, pool_stats| {
                    stats += pool_stats;
                    stats
                })
        } else {
            FBufSlabsStats::default()
        }
    }

    /// Returns 0-based index of the current worker thread within its runtime.
    /// For threads that run without a runtime, this method returns `0`.  In a
    /// multihost runtime, this is a global index across all hosts.
    ///
    /// For threads that run in the tokio merger runtime, this method returns the
    /// index of the foreground worker thread that this task is doing compaction for.
    pub fn worker_index() -> usize {
        match current_thread_type() {
            Some(ThreadType::Foreground) => WORKER_INDEX.get(),
            Some(ThreadType::Background) => TOKIO_WORKER_INDEX.try_get().unwrap_or(0),
            None => with_runtime(|runtime| match &*runtime.borrow() {
                Some(runtime) => {
                    // We are running in an auxiliary thread.  Treat it like the
                    // first thread in the local runtime.
                    runtime.layout().local_workers().start
                }
                None => {
                    // We are not running in a runtime.
                    0
                }
            }),
        }
    }

    /// Returns the 0-based index of the current worker within its local host.
    pub fn local_worker_offset() -> usize {
        // Find the lowest-numbered local worker.
        let local_workers_start =
            with_runtime(|rt| Some(rt.borrow().as_ref()?.layout().local_workers().start))
                .unwrap_or_default();
        Self::worker_index() - local_workers_start
    }

    pub fn mode() -> Mode {
        RUNTIME
            .with(|rt| Some(rt.borrow().as_ref()?.get_mode()))
            .unwrap_or_default()
    }

    pub fn with_dev_tweaks<F, T>(f: F) -> T
    where
        F: Fn(&DevTweaks) -> T,
    {
        static DEFAULT: Lazy<DevTweaks> = Lazy::new(DevTweaks::default);
        // Evicting a file that a thread-local destructor drops gets here, so
        // use the defaults if the runtime thread-local is gone.
        try_with_runtime(|rt| Some(f(&rt.borrow().as_ref()?.inner().dev_tweaks)))
            .flatten()
            .unwrap_or_else(|| f(&DEFAULT))
    }

    /// Returns the configured Bloom filter false-positive rate.
    ///
    /// Prefers `storage.bloom_false_positive_rate` when set; falls back to
    /// the deprecated `dev_tweaks.bloom_false_positive_rate`.
    pub fn bloom_false_positive_rate() -> f64 {
        with_runtime(|rt| {
            let rt = rt.borrow();
            let inner = rt.as_ref()?.inner();
            Some(configured_bloom_false_positive_rate(
                inner.storage.as_ref().map(|storage| &storage.options),
                &inner.dev_tweaks,
            ))
        })
        .unwrap_or_else(|| Self::with_dev_tweaks(|dt| dt.bloom_false_positive_rate()))
    }

    pub fn get_mode(&self) -> Mode {
        self.inner().mode
    }

    pub fn step_size(&self) -> StepSize {
        self.inner().step_size
    }

    pub fn allow_input_during_commit(&self) -> bool {
        self.inner().allow_input_during_commit
    }

    /// Whether adaptive (dynamically balanced) joins are enabled, per
    /// `dev_tweaks.adaptive_joins`. Unlike [`Self::with_dev_tweaks`], this reads the
    /// runtime's configured tweaks, so it is valid off the worker threads (e.g. on
    /// the thread that owns the `DBSPHandle`).
    pub fn adaptive_joins(&self) -> bool {
        self.inner().dev_tweaks.adaptive_joins()
    }

    /// Returns the worker index as a string.
    ///
    /// This is useful for metric labels.
    pub fn worker_index_str() -> &'static str {
        static WORKER_INDEX_STRS: Lazy<[&'static str; 256]> = Lazy::new(|| {
            let mut data: [&'static str; 256] = [""; 256];
            for (i, item) in data.iter_mut().enumerate() {
                *item = Box::leak(i.to_string().into_boxed_str());
            }
            data
        });

        WORKER_INDEX_STRS
            .get(Runtime::worker_index())
            .copied()
            .unwrap_or_else(|| {
                panic!("Limit workers to less than 256 or increase the limit in the code.")
            })
    }

    pub fn memory_pressure() -> Option<MemoryPressure> {
        with_runtime(|rt| Some(rt.borrow().as_ref()?.inner().memory_pressure()))
    }

    pub fn current_memory_pressure(&self) -> MemoryPressure {
        self.inner().memory_pressure()
    }

    /// Returns the circuit's memory limit, which is the smaller of the
    /// configured budget and the memory available to the process, minus the
    /// memory reserved outside the circuit.
    pub fn max_rss_bytes(&self) -> Option<u64> {
        self.inner().max_rss()
    }

    /// Changes the memory budget to `max_rss` while the circuit runs. The limit
    /// changes at once; the memory pressure follows on the RSS monitor's next
    /// tick.
    ///
    /// With `container_limit`, also drops storage files from the page cache
    /// until the container's memory limit is at most `container_limit`.
    /// Kubernetes lowers a running container's limit only when its memory use,
    /// page cache included, is below the new limit.
    pub fn set_memory_limit(&self, max_rss: Option<u64>, container_limit: Option<u64>) {
        if self.is_pooled() {
            warn!(
                "ignoring set_memory_limit on a pooled circuit; configure memory limits on the RuntimePool"
            );
            return;
        }
        let inner = self.inner();
        let mut memory_limit = inner.memory_limit();
        memory_limit.configured = max_rss;
        if let Some(bytes) = container_limit {
            memory_limit.page_cache = Some(page_cache::Target::new(bytes));
        }
        drop(memory_limit);
        inner.update_max_rss(available_memory_bytes());
    }

    pub fn memory_pressure_epoch(&self) -> u64 {
        if let Some(pooled) = self.inner().pooled() {
            return pooled.parent.memory_pressure_epoch();
        }
        self.inner().memory_pressure_epoch.load(Ordering::Relaxed)
    }

    /// Max number of Bloom filter modules a large filter may keep now, or
    /// `None` when the `adaptive_bloom_filter` dev tweak is off.
    pub fn bloom_filter_max_modules(&self) -> Option<u32> {
        self.bloom_filter_manager().max_modules()
    }

    /// Bytes of the Bloom filter modules held in memory, for all filters in
    /// the process. Modules that open cursors still hold after an eviction
    /// are not counted (see the Bloom filter manager's pinned bytes).
    pub fn bloom_filter_memory_bytes(&self) -> usize {
        crate::storage::tracking_bloom_filter::BLOOM_FILTER_BYTES.memory()
    }

    /// Bytes of the Bloom filters in files on storage, with every module, for
    /// all filters that batches in the process hold open. Evictions and
    /// restores do not change this value.
    pub fn bloom_filter_storage_bytes(&self) -> usize {
        crate::storage::tracking_bloom_filter::BLOOM_FILTER_BYTES.storage()
    }

    pub(crate) fn bloom_filter_manager(&self) -> &BloomFilterManager {
        if let Some(pooled) = self.inner().pooled() {
            return pooled.parent.bloom_filter_manager();
        }
        &self.inner().bloom_filter_manager
    }

    pub(crate) fn memory_pressure_notify(&self) -> Arc<Notify> {
        if let Some(pooled) = self.inner().pooled() {
            return pooled.parent.memory_pressure_notify();
        }
        self.inner().memory_pressure_notify.clone()
    }

    /// Returns the minimum number of bytes in a batch produced by a merge operator to spill it to storage.
    ///
    /// The output is determined by the current memory pressure level and the user-configured `min_spill_size` option.
    /// When memory pressure is low, the output is `min_spill_size`; when memory pressure is moderate, high or critical,
    /// the output is `0`, meaning all batches are spilled to storage.
    ///
    /// # Returns
    ///
    /// - `None` - if this thread doesn't have a Runtime or if it doesn't have storage configured.
    /// - `Some(0)` - spill all batches to storage.
    /// - `Some(N)` - spill batches with size >= N to storage.
    pub fn min_merge_storage_bytes() -> Option<usize> {
        with_runtime(|rt| {
            let rt = rt.borrow();
            let inner = rt.as_ref()?.inner();
            let storage = inner.storage.as_ref()?;

            if inner.memory_pressure() >= MemoryPressure::Moderate {
                Some(0)
            } else {
                Some(
                    storage
                        .options
                        .min_spill_size
                        .map(ConfigSize::as_usize)
                        // This reduces the files stored on disk to a reasonable number.
                        .unwrap_or(10 * 1024 * 1024),
                )
            }
        })
    }

    /// Returns the minimum number of bytes in a batch inserted into a spine by a foreground worker to spill it to storage.
    ///
    /// The output is determined by the current memory pressure level and the user-configured `min_spill_size` option.
    /// When memory pressure is low the output is `usize::MAX`, when memory pressure is moderate, the output is `min_spill_size`,
    /// when memory pressure is high or critical, the output is `0`, meaning all batches are spilled to storage.
    ///
    /// # Returns
    ///
    /// - `None` - if this `Runtime` doesn't have storage configured.
    /// - `Some(0)` - spill all batches to storage.
    /// - `Some(N)` - spill batches with size >= N to storage.
    pub fn min_insert_storage_bytes(&self) -> Option<usize> {
        let inner = &self.0;
        let storage = inner.storage.as_ref()?;

        if inner.memory_pressure() >= MemoryPressure::High {
            Some(0)
        } else if inner.memory_pressure() >= MemoryPressure::Moderate {
            // Moderate pressure: spill large batches to storage in the foreground; the merger will take care of the rest.
            Some(
                storage
                    .options
                    .min_spill_size
                    .map(ConfigSize::as_usize)
                    .unwrap_or(10 * 1024 * 1024),
            )
        } else {
            // When there is no memory pressure, we leave it to the merger to write the batches to storage
            // eventually.
            Some(usize::MAX)
        }
    }

    /// Returns the minimum number of bytes in a transient batch exchanged between DBSP operators during a step of the
    /// circuit to spill it to storage.
    ///
    /// The output is determined by the current memory pressure level and the user-configured `min_step_spill_size` option.
    /// When memory pressure is below critical, the output is `min_step_spill_size`, when memory pressure is critical,
    /// the output is `0`, meaning every batch that holds anything is spilled to storage.
    ///
    /// # Returns
    ///
    /// - `None` - if this thread doesn't have a Runtime or if it doesn't have storage configured.
    /// - `Some(0)` - spill every batch with content to storage; an empty batch has nothing to spill and stays in memory.
    /// - `Some(N)` - spill batches with size >= N to storage.
    pub fn min_step_storage_bytes() -> Option<usize> {
        with_runtime(|rt| {
            let rt = rt.borrow();
            let inner = rt.as_ref()?.inner();
            let storage = inner.storage.as_ref()?;

            if inner.memory_pressure() >= MemoryPressure::Critical {
                Some(0)
            } else {
                Some(
                    storage
                        .options
                        .min_step_spill_size
                        .map(ConfigSize::as_usize)
                        .unwrap_or(usize::MAX),
                )
            }
        })
    }

    pub fn file_writer_parameters() -> Parameters {
        let options = Runtime::runtime()
            .unwrap()
            .inner()
            .storage
            .as_ref()
            .unwrap()
            .options
            .clone();
        Parameters::default()
            .with_compression(Self::file_compression(options.compression))
            .with_compression_level(options.compression_level)
    }

    /// The parameters a layer file writer takes for a batch laid out as
    /// `layout` asks.
    ///
    /// # Arguments
    ///
    /// * `layout` - what the batch being written asks of its file.
    ///
    /// # Returns
    ///
    /// The writer's defaults with `layout` applied, which for a batch that asks nothing
    /// are the defaults themselves.
    pub fn file_writer_parameters_for(layout: BatchLayout) -> Parameters {
        let parameters = Self::file_writer_parameters();
        match layout.key_block_bytes {
            Some(bytes) => parameters.with_min_key_data_block(bytes),
            None => parameters,
        }
    }

    /// Maps the configured storage compression to the file-format algorithm.
    fn file_compression(compression: StorageCompression) -> Option<Compression> {
        match compression {
            StorageCompression::Snappy => Some(Compression::Snappy),
            StorageCompression::None => None,
            StorageCompression::Default | StorageCompression::Lz4 => Some(Compression::Lz4),
            StorageCompression::Zstd => Some(Compression::Zstd),
        }
    }

    fn inner(&self) -> &RuntimeInner {
        &self.0
    }

    /// Returns the number of workers in the runtime's [`Layout`].  In a
    /// multihost runtime, this is the total number of workers across all hosts.
    ///
    /// If this thread is not in a [Runtime], returns 1.
    pub fn num_workers() -> usize {
        with_runtime(|rt| {
            rt.borrow()
                .as_ref()
                .map_or(1, |runtime| runtime.layout().n_workers())
        })
    }

    /// Returns the number of hosts in the runtime's [`Layout`].
    ///
    /// If this thread is not in a [Runtime], returns 1.
    pub fn num_hosts() -> usize {
        RUNTIME.with(|rt| {
            rt.borrow()
                .as_ref()
                .map_or(1, |runtime| runtime.layout().n_hosts())
        })
    }

    /// Returns the 0-based index of this thread's host in the runtime's
    /// [`Layout`].
    ///
    /// If this thread is not in a [Runtime], returns 0.
    pub fn host_index() -> usize {
        RUNTIME.with(|rt| {
            rt.borrow()
                .as_ref()
                .map_or(0, |runtime| runtime.layout().local_host_idx())
        })
    }

    /// Returns the [`Layout`] for this runtime.
    pub fn layout(&self) -> &Layout {
        &self.inner().layout
    }

    /// Returns reference to the data store shared by all workers within the
    /// runtime.  In a multihost runtime, this data store is local to this
    /// particular host.
    ///
    /// This low-level mechanism can be used by various services that
    /// require common state shared across all workers on a host.
    ///
    /// The [`LocalStore`] type is an alias to [`TypedDashMap`], a
    /// concurrent map type that can store key/value pairs of different
    /// types.  See `typedmap` crate documentation for details.
    pub fn local_store(&self) -> &LocalStore {
        &self.inner().store
    }

    /// Returns the path to the storage directory for this runtime.
    pub fn storage_path(&self) -> Option<&Path> {
        self.inner()
            .storage
            .as_ref()
            .map(|storage| storage.config.path())
    }

    /// A per-worker sequential counter.
    ///
    /// This method can be used to generate unique identifiers that will be the
    /// same across all worker threads.  Repeated calls to this function
    /// from the same worker generate numbers 0, 1, 2, ...
    pub fn sequence_next(&self) -> usize {
        self.inner().worker_sequence_numbers[Self::local_worker_offset()]
            .fetch_add(1, Ordering::Relaxed)
    }

    /// `true` if the current worker thread has received a kill signal
    /// and should exit asap.  Schedulers should use this method before
    /// scheduling the next operator and after parking.
    ///
    /// This returns `false` on a thread that is not in a [Runtime], which has
    /// no runtime to ask.  Such a thread can use [Runtime::kill_requested] on
    /// a [Runtime] it carries instead.
    pub fn kill_in_progress() -> bool {
        // Only a circuit with a `Runtime` can receive a kill signal, which is
        // OK because a kill request can only be sent via a `RuntimeHandle`
        // anyway.
        with_runtime(|runtime| {
            runtime
                .borrow()
                .as_ref()
                .is_some_and(Runtime::kill_requested)
        })
    }

    /// `true` if this runtime has received a kill signal.
    ///
    /// A pooled runtime also reports a kill sent to its pool.
    pub fn kill_requested(&self) -> bool {
        self.inner().kill_signal.is_raised()
            || self
                .inner()
                .pooled()
                .is_some_and(|pooled| pooled.parent.kill_requested())
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.inner().kill_signal.token()
    }

    /// A token that is cancelled once any thread of this runtime (or its pool)
    /// panics.
    ///
    /// The panic is recorded before the token is cancelled, so a waiter that
    /// wakes on it observes the panic info.
    pub(crate) fn panic_token(&self) -> CancellationToken {
        if let Some(pooled) = self.inner().pooled() {
            return pooled.parent.panic_token();
        }
        self.inner().panic_signal.token()
    }

    /// Returns a receiver that becomes ready, as disconnected, once any thread
    /// of this runtime (or its pool) has panicked.
    pub(super) fn panic_receiver(&self) -> Receiver<()> {
        if let Some(pooled) = self.inner().pooled() {
            return pooled.parent.panic_receiver();
        }
        self.inner().panic_signal.receiver()
    }

    pub(super) fn panicked(&self) -> bool {
        if let Some(pooled) = self.inner().pooled() {
            return pooled.parent.panicked();
        }
        self.inner().panic_signal.is_raised()
    }

    pub(super) fn collect_panic_info(&self) -> Vec<(usize, ThreadType, WorkerPanicInfo)> {
        if let Some(pooled) = self.inner().pooled() {
            return pooled.parent.collect_panic_info();
        }
        let mut result = Vec::new();
        let panic_info = &self.inner().panic_info;
        for worker in 0..panic_info.len() {
            for thread_type in [ThreadType::Foreground, ThreadType::Background] {
                if let Ok(guard) = panic_info[worker][thread_type].read()
                    && let Some(info) = guard.clone()
                {
                    result.push((worker, thread_type, info));
                }
            }
        }
        result
    }

    pub fn worker_panic_info(
        &self,
        worker: usize,
        thread_type: ThreadType,
    ) -> Option<WorkerPanicInfo> {
        if let Some(pooled) = self.inner().pooled() {
            return pooled.parent.worker_panic_info(pooled.worker, thread_type);
        }
        if let Ok(guard) = self.inner().panic_info[worker][thread_type].read() {
            guard.clone()
        } else {
            warn!("poisoned panic_lock lock for {thread_type} worker {worker}");
            None
        }
    }

    // Record information about a worker thread panic in `panic_info`
    fn panic(&self, panic_info: &PanicHookInfo) {
        let local_worker_offset = Self::local_worker_offset();
        let Some(thread_type) = current_thread_type() else {
            // The panic hook is process-wide, so it also runs on aux and helper
            // threads, which have `RUNTIME` but no worker slot.  Their owners
            // report the panic through the thread's `JoinHandle`.
            debug!("panic on a runtime thread that is not a worker");
            return;
        };
        let panic_info = WorkerPanicInfo::new(panic_info);
        if let Some(pooled) = self.inner().pooled() {
            // A panic in any pooled circuit fails the whole pool.  Record the
            // first panic info before raising signals, so that a waiter woken
            // by the signal or token finds it and teardown panics cannot
            // overwrite it.
            if let Ok(mut guard) =
                pooled.parent.inner().panic_info[pooled.worker][thread_type].write()
            {
                guard.get_or_insert(panic_info.clone());
            }
            pooled.parent.inner().panic_signal.raise();
            pooled.parent.stop();
        }
        if let Ok(mut guard) = self.inner().panic_info[local_worker_offset][thread_type].write() {
            guard.get_or_insert(panic_info);
        }
        self.inner().panic_signal.raise();
        if self.inner().is_pool_root() {
            self.stop();
        }
    }

    /// Records the panic of a task that works for this runtime outside its
    /// threads, and raises the panic signal, so that the runtime's handle
    /// fails instead of waiting for work that the task left undone.
    ///
    /// The panic hook records only panics on the runtime's own threads, so a
    /// task on a shared Tokio runtime, such as one that receives exchange
    /// messages from another host, must catch its panic and report it here.
    /// The panic counts as one of the first local worker's background thread,
    /// unless that thread has already panicked.
    ///
    /// # Arguments
    ///
    /// * `task` - what the task was doing, for the panic message.
    /// * `payload` - the payload of the task's panic.
    pub(crate) fn report_task_panic(&self, task: &str, payload: &(dyn Any + Send)) {
        let panic_info = WorkerPanicInfo::from_task_panic(task, payload);
        if let Some(pooled) = self.inner().pooled() {
            if let Ok(mut guard) =
                pooled.parent.inner().panic_info[pooled.worker][ThreadType::Background].write()
            {
                guard.get_or_insert(panic_info.clone());
            }
            pooled.parent.inner().panic_signal.raise();
            pooled.parent.stop();
        }
        if let Ok(mut guard) = self.inner().panic_info[0][ThreadType::Background].write() {
            guard.get_or_insert(panic_info);
        }
        self.inner().panic_signal.raise();
        if self.inner().is_pool_root() {
            self.stop();
        }
    }

    /// Handle to the tokio merger runtime associated with this DBSP runtime.
    ///
    /// Returns `None` if the runtime has already been torn down. Callers may
    /// race `RuntimeHandle::join`, which takes the runtime out of its slot
    /// before dropping it; an in-flight merger task that reaches this accessor
    /// after the take observes `None` and should bail out of its work.
    pub(crate) fn tokio_merger_runtime(&self) -> Option<tokio::runtime::Handle> {
        if self.kill_requested() {
            return None;
        }
        if let Some(pooled) = self.inner().pooled() {
            return pooled.parent.tokio_merger_runtime();
        }
        self.inner()
            .tokio_merger_runtime
            .lock()
            .unwrap()
            .as_ref()
            .map(|rt| rt.handle().clone())
    }

    /// Takes and returns the TCP listener socket configured via
    /// [CircuitConfig], if any.
    ///
    /// [CircuitConfig]: crate::circuit::dbsp_handle::CircuitConfig
    pub(crate) fn take_exchange_listener(&self) -> Option<TcpListener> {
        self.inner().exchange_listener.lock().unwrap().take()
    }

    /// Returns the exchange TLS configuration from [CircuitConfig], if any.
    ///
    /// [CircuitConfig]: crate::circuit::dbsp_handle::CircuitConfig
    pub(crate) fn exchange_tls(&self) -> Option<ExchangeTls> {
        self.inner().exchange_tls.clone()
    }

    /// Returns the UUID that identifies this run of a multihost circuit to its
    /// hosts (see [CircuitConfig::exchange_uuid]).
    pub fn exchange_uuid(&self) -> Uuid {
        self.inner().exchange_uuid
    }

    /// Returns [DevTweaks] for this `Runtime`.
    ///
    /// Use [Runtime::with_dev_tweaks] if there's not a `Runtime` handy already.
    pub fn dev_tweaks(&self) -> &DevTweaks {
        &self.inner().dev_tweaks
    }
}

/// Buffer cache for threads that have no worker's cache.
///
/// This cache is shared by all auxiliary threads in the runtime.  In
/// particular, output connector threads use it to maintain their output
/// buffers.
///
/// FIXME: We may need a tunable strategy for aux threads. We cannot simply give
/// each of them the same cache as DBSP worker threads, as there can be dozens
/// of aux threads (currently one per output connector), which do not
/// necessarily need a large cache. OTOH, sharing the same cache across all of
/// them may potentially cause performance issues.
pub(crate) static AUXILIARY_CACHE: LazyLock<Arc<BufferCache>> =
    LazyLock::new(|| Arc::new(BufferCache::new(1024 * 1024 * 256)));

/// A guard returned by [Runtime::enter].
///
/// Dropping the guard takes the thread out of the runtime, so it must be kept
/// for as long as the thread uses the runtime.
#[must_use = "the thread leaves the runtime as soon as the guard is dropped"]
pub struct RuntimeGuard {
    /// Set to true if `with_private_cache` was used.
    has_private_cache: bool,
    /// Make this type `!Send` and `!Sync`.
    _phantom: PhantomData<*const ()>,
}

impl RuntimeGuard {
    fn new() -> Self {
        Self {
            has_private_cache: false,
            _phantom: PhantomData,
        }
    }

    /// Installs a thread-local buffer cache of `max_cost` size.  The buffer
    /// cache will be uninstalled when the guard is dropped.
    pub fn with_private_cache(mut self, max_cost: usize) -> Self {
        assert!(!self.has_private_cache);
        BUFFER_CACHE.set(Some(Arc::new(BufferCache::new(max_cost))));
        self.has_private_cache = true;
        self
    }
}

impl Drop for RuntimeGuard {
    fn drop(&mut self) {
        RUNTIME.with(|rt| {
            let mut runtime = rt.borrow_mut();
            debug_assert!(runtime.is_some());
            *runtime = None;
        });

        if self.has_private_cache {
            BUFFER_CACHE.set(None);
        }
    }
}

/// A synchronization primitive that allows multiple threads within a runtime to
/// agree when a condition is satisfied.
///
/// Each worker submits a local vote via [`check`](Self::check); the call
/// returns `true` only when every worker in the runtime votes `true`.  It is
/// the building block for combining per-worker termination decisions (for
/// example, per-worker fixed-point status) into a single, runtime-wide
/// decision when driving a nested circuit built on
/// [`Circuit::iterate`](super::circuit_builder::Circuit::iterate).
///
/// # Correctness
///
/// Callers must respect the following invariants:
///
/// 1. Every worker must call [`check`](Self::check) the same number of times
///    and in the same order relative to other ongoing `Consensus` in the same
///    subcircuit. A worker that skips a call to [`check`](Self::check) will
///    stop its peers from making progress.
/// 2. [`Consensus`] must be constructed once per logical decision and reused
///    across clock ticks.
pub struct Consensus(Broadcast<bool>);

impl Consensus {
    pub fn new(name: impl Display) -> Self {
        Self(Broadcast::new(name))
    }

    /// Returns `true` if all workers vote `true`.
    ///
    /// # Arguments
    ///
    /// * `local` - Local vote by the current worker.
    pub async fn check(&self, local: bool) -> Result<bool, SchedulerError> {
        Ok(self.0.collect(local).await?.into_iter().all(identity))
    }
}

/// A synchronization primitive that allows multiple threads within a runtime to broadcast
/// a value to all other workers.
pub(crate) enum Broadcast<T> {
    SingleThreaded,
    MultiThreaded {
        exchange: Arc<Exchange<T>>,
        identifier: Arc<String>,
    },
}

impl<T> Broadcast<T>
where
    T: Clone + Debug + Send + serde::Serialize + for<'de> serde::Deserialize<'de> + 'static,
{
    pub fn new(name: impl Display) -> Self {
        match Runtime::runtime() {
            Some(runtime) if Runtime::num_workers() > 1 => {
                let exchange_id = runtime.sequence_next().try_into().unwrap();
                let exchange =
                    Exchange::with_runtime(&runtime, exchange_id, ExchangeActivity::AllSteps);
                let identifier = Arc::new(format!("broadcast {name} (exchange {exchange_id})"));

                Self::MultiThreaded {
                    exchange,
                    identifier,
                }
            }
            _ => Self::SingleThreaded,
        }
    }

    /// Returns values broadcast by all workers (including the current worker), indexed by worker id.
    ///
    /// # Arguments
    ///
    /// * `local` - Value broadcast by the current worker.
    pub async fn collect(&self, local: T) -> Result<Vec<T>, SchedulerError> {
        match self {
            Self::SingleThreaded => Ok(vec![local]),
            Self::MultiThreaded {
                exchange,
                identifier,
            } => {
                // This span shows elapsed time from sending our broadcast to
                // getting all the others' results back.
                let _span = Span::new("broadcast")
                    .with_category("Exchange")
                    .with_tooltip(|| format!("collect for {}", identifier));

                Runtime::runtime()
                    .unwrap()
                    .cancellation_token()
                    .run_until_cancelled_owned(async {
                        exchange
                            .send_all_with_serializer(identifier, repeat(local.clone()), |local| {
                                let mut fbuf = FBuf::new();
                                serde_json::to_writer(&mut fbuf, &local).unwrap();
                                fbuf
                            })
                            .await;

                        exchange
                            .receive_all(|data| serde_json::from_slice(&data).unwrap(), None)
                            .await
                            .0
                    })
                    .await
                    .ok_or(SchedulerError::Killed)
            }
        }
    }
}

pub(crate) struct MergerTaskGuard(Option<Runtime>);
impl Drop for MergerTaskGuard {
    fn drop(&mut self) {
        if let Some(runtime) = &self.0
            && let Some(pooled) = runtime.inner().pooled()
        {
            let mut count = pooled.merger_tasks.lock().unwrap();
            *count -= 1;
            pooled.mergers_done.notify_all();
        }
    }
}

/// Handle returned by `Runtime::run`.
#[derive(Debug)]
pub struct RuntimeHandle {
    registration: Option<super::runtime_pool::Registration>,
    runtime: Runtime,
    workers: Vec<(JoinHandle<()>, Unparker)>,
}

impl RuntimeHandle {
    fn new(runtime: Runtime, workers: Vec<(JoinHandle<()>, Unparker)>) -> Self {
        Self {
            runtime,
            workers,
            registration: None,
        }
    }

    pub(super) fn pooled(
        runtime: Runtime,
        registration: super::runtime_pool::Registration,
    ) -> Self {
        Self {
            runtime,
            registration: Some(registration),
            workers: Vec::new(),
        }
    }

    /// Returns the pooled circuit's accumulated foreground execution time,
    /// or `None` if this is a standalone runtime.
    pub(super) fn pooled_execution_elapsed(&self) -> Option<Duration> {
        self.registration
            .as_ref()
            .map(super::runtime_pool::Registration::execution_elapsed)
    }

    /// Unpark worker thread.
    ///
    /// Workers release the CPU by parking when they have no work to do.
    /// This method unparks a thread after sending a command to it or
    /// when killing a circuit.
    pub(super) fn unpark_worker(&self, worker: usize) {
        if let Some(registration) = &self.registration {
            registration.wake();
        } else {
            self.workers[worker].1.unpark();
        }
    }

    /// Returns reference to the runtime.
    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// Terminate the runtime and all worker threads without waiting for any
    /// in-progress computation to complete.
    ///
    /// Signals all workers to exit.  Any operators already running are
    /// evaluated to completion, after which the worker thread terminates
    /// even if the circuit has not been fully evaluated for the current
    /// clock cycle.
    pub fn kill(self) -> ThreadResult<()> {
        if self.registration.is_some() {
            return self.join();
        }
        self.kill_async();
        self.join()
    }

    // Signals all worker threads to exit, and returns immediately without
    // waiting for them to exit.
    pub fn kill_async(&self) {
        if let Some(registration) = &self.registration {
            self.runtime.stop();
            self.runtime.inner().unpark_aux_threads();
            registration.wake();
            return;
        }
        self.runtime.inner().kill_signal.raise();
        for (_worker, unparker) in self.workers.iter() {
            unparker.unpark();
        }
        self.runtime.inner().unpark_aux_threads();
    }

    /// Wait for all workers in the runtime to terminate.
    ///
    /// The calling thread blocks until all worker threads have terminated, and
    /// then until every aux thread registered with [Runtime::spawn_aux_thread]
    /// has terminated too.
    pub fn join(self) -> ThreadResult<()> {
        if let Some(registration) = self.registration {
            let deferred = registration.on_pool_thread();
            if !deferred {
                self.runtime.set_caller_waits_cleanup();
            }
            self.runtime.stop();
            self.runtime.inner().unpark_aux_threads();
            registration.remove();
            if !deferred {
                self.runtime.finish_pooled_cleanup();
            }
            return Ok(());
        }
        // Insist on joining all threads even if some of them fail.
        #[allow(clippy::needless_collect)]
        let results: Vec<ThreadResult<()>> = self
            .workers
            .into_iter()
            .map(|(h, _unparker)| h.join())
            .collect();

        // Once all fg threads have terminated, signal the aux threads to terminate as well.
        // Normally this is not needed, since this function is usually called from `kill_async`,
        // which already signals the aux threads to terminate, but it is useful when it is called
        // directly, e.g., in some tests.
        self.runtime.inner().kill_signal.raise();
        self.runtime.inner().unpark_aux_threads();
        self.runtime.inner().join_aux_threads();

        // Terminate the tokio merger runtime.
        //
        // The `MutexGuard` returned by `lock()` must be dropped before the
        // tokio runtime: dropping the runtime blocks until every blocking-pool
        // task yields, and those tasks may call `tokio_merger_runtime()`, which
        // re-locks this same mutex. Holding the guard across the runtime drop
        // would deadlock. Binding `take()` to a `let` releases the guard at the
        // `;`, leaving an owned `Option<TokioRuntime>` whose drop runs without
        // the mutex held.
        let tokio_merger_runtime = self
            .runtime
            .inner()
            .tokio_merger_runtime
            .lock()
            .unwrap()
            .take();
        drop(tokio_merger_runtime);

        // This must happen after we wait for the background threads, because
        // they might try to initiate another merge before they exit, which
        // would require them to have access to storage, which is kept in the
        // local store.
        self.runtime.local_store().clear();

        results.into_iter().collect()
    }

    /// Retrieve panic info for a specific worker.
    pub fn worker_panic_info(
        &self,
        worker: usize,
        thread_type: ThreadType,
    ) -> Option<WorkerPanicInfo> {
        self.runtime.worker_panic_info(worker, thread_type)
    }

    /// Retrieve panic info for all workers.
    pub fn collect_panic_info(&self) -> Vec<(usize, ThreadType, WorkerPanicInfo)> {
        let mut result = Vec::new();

        if let Some(registration) = &self.registration {
            return registration.pool.panic_info();
        }
        for worker in 0..self.workers.len() {
            for thread_type in [ThreadType::Foreground, ThreadType::Background] {
                if let Some(panic_info) = self.worker_panic_info(worker, thread_type) {
                    result.push((worker, thread_type, panic_info))
                }
            }
        }
        result
    }

    /// Returns true if any worker has panicked.
    pub fn panicked(&self) -> bool {
        if let Some(registration) = &self.registration {
            return registration.pool.panicked();
        }
        self.runtime.inner().panic_signal.is_raised()
    }

    /// Returns a receiver that becomes ready, as disconnected, once any
    /// runtime thread has panicked.
    ///
    /// For a pooled circuit, this is the pool's receiver: a panic in any
    /// circuit of the pool, this one included, fails the whole pool and
    /// raises the pool's signal.
    pub(crate) fn panic_receiver(&self) -> Receiver<()> {
        if let Some(registration) = &self.registration {
            return registration.pool.panic_receiver();
        }
        self.runtime.panic_receiver()
    }
}

/// Where a worker thread is.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum WorkerLocation {
    /// In this process.
    Local,
    /// Across the network.
    Remote,
}

/// An iterator for all of the workers in a runtime.
///
/// For every worker in a [Runtime], this iterator yields its [WorkerLocation].
#[derive(Clone, Debug)]
pub struct WorkerLocations {
    workers: Range<usize>,
    local_workers: Range<usize>,
}

impl Default for WorkerLocations {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkerLocations {
    /// Constructs a new iterator for all the worker locations in the current
    /// [Runtime].  Use [Iterator::enumerate] to also obtain the associated
    /// worker indexes.
    pub fn new() -> Self {
        if let Some(runtime) = Runtime::runtime() {
            Self::for_layout(runtime.layout())
        } else {
            Self {
                workers: 0..1,
                local_workers: 0..1,
            }
        }
    }

    /// Constructs a new iterator from `layout`.
    pub fn for_layout(layout: &Layout) -> Self {
        Self {
            workers: 0..layout.n_workers(),
            local_workers: layout.local_workers(),
        }
    }

    /// Returns the location of the worker with the given index.
    pub fn get(&self, worker: usize) -> WorkerLocation {
        self[worker]
    }
}

impl Index<usize> for WorkerLocations {
    type Output = WorkerLocation;

    fn index(&self, worker: usize) -> &Self::Output {
        debug_assert!(worker < self.workers.end);
        if self.local_workers.contains(&worker) {
            &WorkerLocation::Local
        } else {
            &WorkerLocation::Remote
        }
    }
}

impl Iterator for WorkerLocations {
    type Item = WorkerLocation;

    fn next(&mut self) -> Option<Self::Item> {
        let worker = self.workers.next()?;
        Some(self.get(worker))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.workers.len();
        (len, Some(len))
    }
}

impl ExactSizeIterator for WorkerLocations {}

#[cfg(test)]
pub(crate) mod tests {
    use super::{Parker, PoolInit, Runtime, RuntimeInner};
    use crate::{
        Circuit, RootCircuit,
        circuit::{
            CircuitConfig,
            dbsp_handle::CircuitStorageConfig,
            metadata::{LOOSE_MEMORY_RECORDS_COUNT, MERGING_MEMORY_RECORDS_COUNT},
            schedule::{DynamicScheduler, Scheduler},
        },
        operator::Generator,
        profile::DbspProfile,
        storage::backend::FileId,
    };
    use enum_map::Enum;
    use feldera_buffer_cache::{CacheEntry, ThreadType};
    use feldera_storage::fbuf::{FBuf, slab::set_thread_slab_pool};
    use feldera_types::config::{
        StorageCacheConfig, StorageConfig, StorageOptions,
        dev_tweaks::{BufferCacheAllocationStrategy, BufferCacheStrategy},
    };
    use feldera_types::memory_pressure::MemoryPressure;
    use feldera_types::size::ConfigSize;
    use std::{
        cell::RefCell,
        rc::Rc,
        sync::{
            Arc, LazyLock, Mutex,
            atomic::{AtomicBool, Ordering},
        },
        thread::sleep,
        time::{Duration, Instant},
    };

    #[test]
    fn file_compression_mapping() {
        use crate::storage::file::format::Compression;
        use feldera_types::config::StorageCompression;

        for (configured, expected) in [
            (StorageCompression::Default, Some(Compression::Lz4)),
            (StorageCompression::None, None),
            (StorageCompression::Snappy, Some(Compression::Snappy)),
            (StorageCompression::Lz4, Some(Compression::Lz4)),
            (StorageCompression::Zstd, Some(Compression::Zstd)),
        ] {
            assert_eq!(
                Runtime::file_compression(configured),
                expected,
                "{configured:?}"
            );
        }
    }

    struct TestCacheEntry(usize);

    impl CacheEntry for TestCacheEntry {
        fn cost(&self) -> usize {
            self.0
        }
    }

    // Serialize all tests that use MOCK_PROCESS_RSS_BYTES so they don't race with each other.
    static MOCK_RSS_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

    /// Changes the pinned process size. Call it only inside
    /// [`with_mock_process_rss`], which holds the lock and clears it after.
    pub(crate) fn set_mock_process_rss_bytes(bytes: u64) {
        // Safety: We assume that only DBSP code accesses the environment variables.
        unsafe {
            std::env::set_var("MOCK_PROCESS_RSS_BYTES", bytes.to_string());
        }
    }

    fn set_mock_available_memory_bytes(bytes: Option<u64>) {
        // Safety: We assume that only DBSP code accesses the environment variables.
        unsafe {
            match bytes {
                Some(bytes) => std::env::set_var("MOCK_AVAILABLE_MEMORY_BYTES", bytes.to_string()),
                None => std::env::remove_var("MOCK_AVAILABLE_MEMORY_BYTES"),
            }
        }
    }

    struct MockRssVarGuard;

    impl Drop for MockRssVarGuard {
        fn drop(&mut self) {
            // Safety: We assume that only DBSP code accesses the environment variables.
            unsafe {
                std::env::remove_var("MOCK_PROCESS_RSS_BYTES");
                std::env::remove_var("MOCK_AVAILABLE_MEMORY_BYTES");
            }
        }
    }

    /// Runs `f` with the runtime's view of the process size pinned at `bytes`,
    /// serialized against the other tests that pin it.
    pub(crate) fn with_mock_process_rss<R>(bytes: u64, f: impl FnOnce() -> R) -> R {
        let _lock = MOCK_RSS_LOCK.lock().unwrap();
        let _clear = MockRssVarGuard;
        set_mock_process_rss_bytes(bytes);
        f()
    }

    fn query_runtime_memory_state(runtime: &Runtime) -> (MemoryPressure, usize, usize, usize) {
        let (sender, receiver) = std::sync::mpsc::channel();
        runtime
            .spawn_aux_thread(
                "memory-pressure-test-query",
                super::Parker::new(),
                move |_parker| {
                    let runtime =
                        Runtime::runtime().expect("query thread should run inside runtime");
                    let _ = sender.send((
                        Runtime::memory_pressure().expect("query thread should run inside runtime"),
                        Runtime::min_merge_storage_bytes().expect("runtime has storage configured"),
                        runtime
                            .min_insert_storage_bytes()
                            .expect("runtime has storage configured"),
                        Runtime::min_step_storage_bytes().expect("runtime has storage configured"),
                    ));
                },
            )
            .unwrap();
        receiver
            .recv_timeout(Duration::from_secs(5))
            .expect("failed to query memory state from runtime thread")
    }

    fn count_metric(
        profile: &DbspProfile,
        metric: &'static crate::circuit::metadata::MetricId,
    ) -> usize {
        let root_node = crate::circuit::GlobalNodeId::root();
        profile
            .worker_profiles
            .iter()
            .map(|worker| {
                worker
                    .get_node_profile(&root_node)
                    .map(|meta| {
                        meta.iter()
                            .filter_map(|((metric_id, _labels), value)| {
                                if metric_id == metric {
                                    match value {
                                        crate::circuit::metadata::MetaItem::Count(count) => {
                                            Some(*count)
                                        }
                                        _ => None,
                                    }
                                } else {
                                    None
                                }
                            })
                            .sum::<usize>()
                    })
                    .unwrap_or(0)
            })
            .sum()
    }

    fn in_memory_spine_records(profile: &DbspProfile) -> usize {
        count_metric(profile, &LOOSE_MEMORY_RECORDS_COUNT)
            + count_metric(profile, &MERGING_MEMORY_RECORDS_COUNT)
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn test_runtime_dynamic() {
        test_runtime::<DynamicScheduler>();
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn storage_no_cleanup() {
        // Case 1: storage specified, runtime should not clean up storage when exiting
        let path = tempfile::tempdir().unwrap().keep();
        let path_clone = path.clone();
        let cconf = CircuitConfig::with_workers(4).with_storage(Some(
            CircuitStorageConfig::for_config(
                StorageConfig {
                    path: path.to_string_lossy().into_owned(),
                    cache: StorageCacheConfig::default(),
                },
                StorageOptions::default(),
            )
            .unwrap(),
        ));

        let hruntime = Runtime::run(cconf, move |_parker| {
            let runtime = Runtime::runtime().unwrap();
            assert_eq!(runtime.storage_path(), Some(path_clone.as_ref()));
        })
        .expect("failed to start runtime");
        hruntime.join().unwrap();
        assert!(path.exists(), "persistent storage is not cleaned up");
    }

    fn runtime_inner(config: CircuitConfig) -> RuntimeInner {
        RuntimeInner::new(config, PoolInit::Standalone).unwrap()
    }

    #[test]
    fn s3_fifo_is_the_default_buffer_cache_strategy() {
        let inner = runtime_inner(CircuitConfig::with_workers(1));
        assert_eq!(
            inner.buffer_caches[0][ThreadType::Foreground].strategy(),
            BufferCacheStrategy::S3Fifo
        );
    }

    #[test]
    fn default_s3_fifo_cache_shares_backend_per_worker_pair() {
        let inner = runtime_inner(CircuitConfig::with_workers(2));
        assert!(
            inner.buffer_caches[0][ThreadType::Foreground]
                .shares_backend_with(&inner.buffer_caches[0][ThreadType::Background])
        );
        assert!(
            inner.buffer_caches[1][ThreadType::Foreground]
                .shares_backend_with(&inner.buffer_caches[1][ThreadType::Background])
        );
        assert!(
            !inner.buffer_caches[0][ThreadType::Foreground]
                .shares_backend_with(&inner.buffer_caches[1][ThreadType::Foreground])
        );
    }

    #[test]
    fn lru_can_still_be_selected_explicitly() {
        let inner = runtime_inner(
            CircuitConfig::with_workers(1).with_buffer_cache_strategy(BufferCacheStrategy::Lru),
        );
        assert_eq!(
            inner.buffer_caches[0][ThreadType::Foreground].strategy(),
            BufferCacheStrategy::Lru
        );
        assert!(
            !inner.buffer_caches[0][ThreadType::Foreground]
                .shares_backend_with(&inner.buffer_caches[0][ThreadType::Background])
        );
    }

    #[test]
    fn lru_uses_default_total_cache_capacity_when_cache_mib_is_unset() {
        let workers = 3usize;
        let path = tempfile::tempdir().unwrap();
        let storage = CircuitStorageConfig::for_config(
            StorageConfig {
                path: path.path().to_string_lossy().into_owned(),
                cache: StorageCacheConfig::default(),
            },
            StorageOptions::default(),
        )
        .unwrap();
        let runtime = Runtime(Arc::new(runtime_inner(
            CircuitConfig::with_workers(workers)
                .with_storage(Some(storage))
                .with_buffer_cache_strategy(BufferCacheStrategy::Lru),
        )));

        assert_eq!(
            runtime.cache_occupancy(),
            (0, workers * ThreadType::LENGTH * 256usize * 1024 * 1024)
        );
    }

    #[test]
    fn s3_fifo_cache_can_share_cache_per_worker_pair_when_requested() {
        let config = CircuitConfig::with_workers(2).with_buffer_cache_allocation_strategy(
            BufferCacheAllocationStrategy::SharedPerWorkerPair,
        );
        let inner = runtime_inner(config);
        assert!(
            inner.buffer_caches[0][ThreadType::Foreground]
                .shares_backend_with(&inner.buffer_caches[0][ThreadType::Background])
        );
        assert!(
            inner.buffer_caches[1][ThreadType::Foreground]
                .shares_backend_with(&inner.buffer_caches[1][ThreadType::Background])
        );
    }

    #[test]
    fn fbuf_slabs_are_shared_per_worker_pair() {
        let inner = runtime_inner(CircuitConfig::with_workers(2));
        assert!(Arc::ptr_eq(
            &inner.fbuf_slab_allocators[0][ThreadType::Foreground],
            &inner.fbuf_slab_allocators[0][ThreadType::Background],
        ));
        assert!(Arc::ptr_eq(
            &inner.fbuf_slab_allocators[1][ThreadType::Foreground],
            &inner.fbuf_slab_allocators[1][ThreadType::Background],
        ));
        assert!(!Arc::ptr_eq(
            &inner.fbuf_slab_allocators[0][ThreadType::Foreground],
            &inner.fbuf_slab_allocators[1][ThreadType::Foreground],
        ));
    }

    #[test]
    fn fbuf_slabs_honor_bytes_per_class_dev_tweak() {
        let inner =
            runtime_inner(CircuitConfig::with_workers(1).with_fbuf_slab_bytes_per_class(4096));
        let allocator = inner.fbuf_slab_allocators[0][ThreadType::Foreground].clone();
        let previous = set_thread_slab_pool(Some(allocator.clone()));

        let first = FBuf::with_capacity(4096);
        let second = FBuf::with_capacity(4096);
        drop(first);
        drop(second);

        set_thread_slab_pool(previous);

        assert_eq!(allocator.stats().cached_buffers, 1);
    }

    #[test]
    fn sieve_can_share_one_global_cache_when_requested() {
        let config = CircuitConfig::with_workers(2)
            .with_buffer_cache_allocation_strategy(BufferCacheAllocationStrategy::Global);
        let inner = runtime_inner(config);
        let global = inner.buffer_caches[0][ThreadType::Foreground].clone();
        assert!(global.shares_backend_with(&inner.buffer_caches[0][ThreadType::Background]));
        assert!(global.shares_backend_with(&inner.buffer_caches[1][ThreadType::Foreground]));
        assert!(global.shares_backend_with(&inner.buffer_caches[1][ThreadType::Background]));
    }

    #[test]
    fn lru_keeps_separate_foreground_and_background_caches() {
        let config = CircuitConfig::with_workers(2)
            .with_buffer_cache_strategy(BufferCacheStrategy::Lru)
            .with_buffer_cache_allocation_strategy(
                BufferCacheAllocationStrategy::SharedPerWorkerPair,
            );
        let inner = runtime_inner(config);
        assert!(
            !inner.buffer_caches[0][ThreadType::Foreground]
                .shares_backend_with(&inner.buffer_caches[0][ThreadType::Background])
        );
        assert!(
            !inner.buffer_caches[1][ThreadType::Foreground]
                .shares_backend_with(&inner.buffer_caches[1][ThreadType::Background])
        );
    }

    #[test]
    fn shared_sharded_cache_occupancy_is_not_double_counted() {
        let path = tempfile::tempdir().unwrap();
        let storage = CircuitStorageConfig::for_config(
            StorageConfig {
                path: path.path().to_string_lossy().into_owned(),
                cache: StorageCacheConfig::default(),
            },
            StorageOptions {
                cache_size: Some(ConfigSize::from_mib(8)),
                ..StorageOptions::default()
            },
        )
        .unwrap();
        let runtime = Runtime(Arc::new(runtime_inner(
            CircuitConfig::with_workers(1)
                .with_storage(Some(storage))
                .with_buffer_cache_allocation_strategy(
                    BufferCacheAllocationStrategy::SharedPerWorkerPair,
                ),
        )));

        runtime.get_buffer_cache(0, ThreadType::Foreground).insert(
            FileId::new(),
            0,
            Arc::new(TestCacheEntry(1024)),
        );

        assert_eq!(runtime.cache_occupancy(), (1024, 8 * 1024 * 1024));
    }

    #[test]
    fn global_sharded_cache_occupancy_is_not_double_counted() {
        let path = tempfile::tempdir().unwrap();
        let storage = CircuitStorageConfig::for_config(
            StorageConfig {
                path: path.path().to_string_lossy().into_owned(),
                cache: StorageCacheConfig::default(),
            },
            StorageOptions {
                cache_size: Some(ConfigSize::from_mib(8)),
                ..StorageOptions::default()
            },
        )
        .unwrap();
        let runtime = Runtime(Arc::new(runtime_inner(
            CircuitConfig::with_workers(2)
                .with_storage(Some(storage))
                .with_buffer_cache_allocation_strategy(BufferCacheAllocationStrategy::Global),
        )));

        runtime.get_buffer_cache(1, ThreadType::Background).insert(
            FileId::new(),
            0,
            Arc::new(TestCacheEntry(1024)),
        );

        assert_eq!(runtime.cache_occupancy(), (1024, 8 * 1024 * 1024));
    }

    #[test]
    fn shared_fbuf_slab_stats_are_not_double_counted() {
        let path = tempfile::tempdir().unwrap();
        let storage = CircuitStorageConfig::for_config(
            StorageConfig {
                path: path.path().to_string_lossy().into_owned(),
                cache: StorageCacheConfig::default(),
            },
            StorageOptions::default(),
        )
        .unwrap();
        let runtime = Runtime(Arc::new(runtime_inner(
            CircuitConfig::with_workers(1).with_storage(Some(storage)),
        )));

        let previous = set_thread_slab_pool(Some(
            runtime.get_fbuf_slab_allocator(0, ThreadType::Foreground),
        ));

        let first = FBuf::with_capacity(4096);
        drop(first);
        let second = FBuf::with_capacity(3000);
        drop(second);

        set_thread_slab_pool(previous);

        let stats = runtime.fbuf_slabs_stats();
        let class = stats
            .classes
            .iter()
            .find(|class| class.size == 4096)
            .unwrap();

        assert_eq!(stats.alloc_requests(), 2);
        assert_eq!(stats.mallocs_saved(), 1);
        assert_eq!(stats.frees_saved(), 2);
        assert_eq!(stats.cached_buffers, 1);
        assert_eq!(class.alloc_requests, 2);
        assert_eq!(class.alloc_hits, 1);
        assert_eq!(class.recycle_requests, 2);
        assert_eq!(class.recycle_hits, 2);
    }

    fn test_runtime<S>()
    where
        S: Scheduler + 'static,
    {
        let hruntime = Runtime::run(4, |_parker| {
            let data = Rc::new(RefCell::new(vec![]));
            let data_clone = data.clone();
            let root = RootCircuit::build_with_scheduler::<_, _, S>(move |circuit| {
                let runtime = Runtime::runtime().unwrap();
                // Generator that produces values using `sequence_next`.
                circuit
                    .add_source(Generator::new(move || runtime.sequence_next()))
                    .inspect(move |n: &usize| data_clone.borrow_mut().push(*n));
                Ok(())
            })
            .unwrap()
            .0;

            for _ in 0..100 {
                root.transaction().unwrap();
            }

            // The scheduler allocates the first value for metadata exchange; therefore the output starts from 2.
            assert_eq!(&*data.borrow(), &(2..102).collect::<Vec<usize>>());
        })
        .expect("failed to start runtime");

        hruntime.join().unwrap();
    }

    #[test]
    fn test_kill_dynamic() {
        test_kill::<DynamicScheduler>();
    }

    /// `RuntimeHandle::join` cancels the cancellation token as well as setting
    /// the kill signal, so a thread that watches either one sees a teardown.
    #[test]
    fn join_cancels_the_cancellation_token() {
        let hruntime = Runtime::run(2, |_parker| {}).expect("failed to start runtime");
        let token = hruntime.runtime().cancellation_token();
        assert!(!token.is_cancelled());

        hruntime.join().unwrap();
        assert!(token.is_cancelled());
    }

    /// An aux thread that waits for a plain helper thread must be able to
    /// release it on the kill signal alone.  `RuntimeHandle::kill` joins the
    /// aux threads, so whatever they wait for has to end when the runtime is
    /// killed, however deep the chain runs.
    ///
    /// The helper cannot ask [Runtime::kill_in_progress], which answers for
    /// the calling thread and so reports `false` on a thread the runtime did
    /// not spawn.  It carries a [Runtime] and asks
    /// [Runtime::kill_requested] instead.  This is the shape that hung the
    /// Postgres output connector, whose worker threads gave up only once the
    /// controller reached `Terminated`, which the thread doing the killing was
    /// itself the one that would have set.
    #[test]
    fn kill_releases_an_aux_thread_waiting_on_a_helper_thread() {
        let hruntime = Runtime::run(2, |_parker| {
            while !Runtime::kill_in_progress() {
                sleep(Duration::from_millis(1));
            }
        })
        .expect("failed to start runtime");

        let runtime = hruntime.runtime().clone();
        let (helper_done, helper_finished) = std::sync::mpsc::channel();
        let kill_in_progress_lied = Arc::new(AtomicBool::new(false));

        let helper_runtime = runtime.clone();
        let lied = kill_in_progress_lied.clone();
        let helper = std::thread::spawn(move || {
            while !helper_runtime.kill_requested() {
                sleep(Duration::from_millis(1));
            }

            // The trap this test guards, sampled with the kill already under
            // way: the runtime did not spawn this thread, so the thread-local
            // query does not report the kill even now.  Sampling before the
            // loop would find the flag false whatever it answers on a foreign
            // thread, and assert nothing.
            lied.store(!Runtime::kill_in_progress(), Ordering::SeqCst);

            let _ = helper_done.send(());
        });

        // Blocks for the helper's answer, the way an output endpoint blocks
        // for its connector's worker threads.
        runtime
            .spawn_aux_thread("waits-on-helper", Parker::new(), move |_parker| {
                let _ = helper_finished.recv();
            })
            .unwrap();

        // Kill from a thread of its own, so that a regression fails this test
        // rather than hanging the whole run.
        let (killed, kill_returned) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            hruntime.kill().unwrap();
            let _ = killed.send(());
        });

        kill_returned
            .recv_timeout(Duration::from_secs(30))
            .expect("`kill` must not wait for a thread that only the kill signal releases");
        helper.join().unwrap();

        assert!(
            kill_in_progress_lied.load(Ordering::SeqCst),
            "`kill_in_progress` reported a kill on a foreign thread; if it now \
             answers there, this test and `kill_requested` need revisiting"
        );
    }

    // Test `RuntimeHandle::kill`.
    fn test_kill<S>()
    where
        S: Scheduler + 'static,
    {
        let hruntime = Runtime::run(16, |_parker| {
            // Create a nested circuit that iterates forever.
            let root = RootCircuit::build_with_scheduler::<_, _, S>(move |circuit| {
                circuit
                    .iterate_with_scheduler::<_, _, _, S>(|child| {
                        let mut n: usize = 0;
                        child
                            .add_source(Generator::new(move || {
                                n += 1;
                                n
                            }))
                            .inspect(|_: &usize| {});
                        Ok((async || Ok(false), ()))
                    })
                    .unwrap();
                Ok(())
            })
            .unwrap()
            .0;

            loop {
                if root.transaction().is_err() {
                    return;
                }
            }
        })
        .expect("failed to start runtime");

        sleep(Duration::from_millis(100));
        hruntime.kill().unwrap();
    }

    /// Waits for the runtime's memory limit and memory pressure to reach the
    /// expected values.
    fn wait_for_max_rss(runtime: &Runtime, max_rss: Option<u64>, pressure: MemoryPressure) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while runtime.max_rss_bytes() != max_rss || runtime.current_memory_pressure() != pressure {
            assert!(
                Instant::now() < deadline,
                "expected memory limit {max_rss:?} and pressure {pressure:?}, got {:?} and {:?}",
                runtime.max_rss_bytes(),
                runtime.current_memory_pressure()
            );
            sleep(Duration::from_millis(100));
        }
    }

    /// The memory limit tracks the memory available to the process, for
    /// example when the container's memory limit changes at runtime.
    #[test]
    fn max_rss_follows_available_memory() {
        const GIB: u64 = 1024 * 1024 * 1024;

        let _mock_guard = MOCK_RSS_LOCK.lock().unwrap();
        let _clear_mock_rss = MockRssVarGuard;
        set_mock_process_rss_bytes(4 * GIB);

        let config = CircuitConfig::with_workers(1).with_max_rss_bytes(Some(10 * GIB));
        let (circuit, _input_handle) =
            Runtime::init_circuit(config, |circuit| Ok(circuit.add_input_zset::<u64>().1)).unwrap();
        let runtime = circuit.runtime();
        wait_for_max_rss(runtime, Some(10 * GIB), MemoryPressure::Low);

        // Available memory drops below the configured limit and becomes the
        // new limit. Using 4 GiB out of 4.3 GiB is high pressure.
        set_mock_available_memory_bytes(Some(43 * GIB / 10));
        wait_for_max_rss(runtime, Some(43 * GIB / 10), MemoryPressure::High);

        // Available memory rises above the configured limit, so the
        // configured limit applies again.
        set_mock_available_memory_bytes(Some(20 * GIB));
        wait_for_max_rss(runtime, Some(10 * GIB), MemoryPressure::Low);
    }

    /// With no configured limit, the memory available to the process becomes
    /// the limit.
    #[test]
    fn max_rss_defaults_to_available_memory() {
        const GIB: u64 = 1024 * 1024 * 1024;

        let _mock_guard = MOCK_RSS_LOCK.lock().unwrap();
        let _clear_mock_rss = MockRssVarGuard;
        set_mock_process_rss_bytes(4 * GIB);

        let config = CircuitConfig::with_workers(1);
        let (circuit, _input_handle) =
            Runtime::init_circuit(config, |circuit| Ok(circuit.add_input_zset::<u64>().1)).unwrap();
        let runtime = circuit.runtime();
        wait_for_max_rss(runtime, None, MemoryPressure::Low);

        set_mock_available_memory_bytes(Some(43 * GIB / 10));
        wait_for_max_rss(runtime, Some(43 * GIB / 10), MemoryPressure::High);
    }

    /// Memory reserved outside the circuit comes out of the budget, whether the
    /// budget is the configured limit or the available memory.
    #[test]
    fn max_rss_excludes_reserved_memory() {
        const GIB: u64 = 1024 * 1024 * 1024;

        let _mock_guard = MOCK_RSS_LOCK.lock().unwrap();
        let _clear_mock_rss = MockRssVarGuard;
        set_mock_process_rss_bytes(GIB / 10);
        set_mock_available_memory_bytes(Some(20 * GIB));

        // A 10 GiB budget with 2 GiB reserved leaves 8 GiB for the circuit.
        let config = CircuitConfig::with_workers(1)
            .with_max_rss_bytes(Some(10 * GIB))
            .with_reserved_memory_bytes(2 * GIB);
        let (circuit, _input_handle) =
            Runtime::init_circuit(config, |circuit| Ok(circuit.add_input_zset::<u64>().1)).unwrap();
        let runtime = circuit.runtime();
        wait_for_max_rss(runtime, Some(8 * GIB), MemoryPressure::Low);

        // The container shrinks to 6 GiB, and the 2 GiB stay reserved.
        set_mock_available_memory_bytes(Some(6 * GIB));
        wait_for_max_rss(runtime, Some(4 * GIB), MemoryPressure::Low);

        // The container shrinks below the reservation. The reservation takes
        // at most half, so the circuit keeps a limit and pressure stays low.
        set_mock_available_memory_bytes(Some(GIB));
        wait_for_max_rss(runtime, Some(GIB / 2), MemoryPressure::Low);

        // The same holds for a configured budget below the reservation.
        set_mock_available_memory_bytes(Some(20 * GIB));
        runtime.set_memory_limit(Some(GIB), None);
        assert_eq!(runtime.max_rss_bytes(), Some(GIB / 2));
    }

    /// A budget set while the circuit runs changes the limit at once, but only
    /// as far as the available memory.
    #[test]
    fn max_rss_follows_budget_changes() {
        const GIB: u64 = 1024 * 1024 * 1024;

        let _mock_guard = MOCK_RSS_LOCK.lock().unwrap();
        let _clear_mock_rss = MockRssVarGuard;
        set_mock_process_rss_bytes(GIB);
        set_mock_available_memory_bytes(Some(8 * GIB));

        let config = CircuitConfig::with_workers(1).with_max_rss_bytes(Some(6 * GIB));
        let (circuit, _input_handle) =
            Runtime::init_circuit(config, |circuit| Ok(circuit.add_input_zset::<u64>().1)).unwrap();
        let runtime = circuit.runtime();
        wait_for_max_rss(runtime, Some(6 * GIB), MemoryPressure::Low);

        // A smaller budget changes the limit before `set_memory_limit`
        // returns. 1 GiB of 1.1 GiB is high pressure.
        runtime.set_memory_limit(Some(GIB + GIB / 10), None);
        assert_eq!(runtime.max_rss_bytes(), Some(GIB + GIB / 10));
        wait_for_max_rss(runtime, Some(GIB + GIB / 10), MemoryPressure::High);

        // A budget larger than the container waits until the container grows.
        runtime.set_memory_limit(Some(12 * GIB), None);
        wait_for_max_rss(runtime, Some(8 * GIB), MemoryPressure::Low);
        set_mock_available_memory_bytes(Some(16 * GIB));
        wait_for_max_rss(runtime, Some(12 * GIB), MemoryPressure::Low);

        // Without a budget, the available memory is the limit.
        runtime.set_memory_limit(None, None);
        wait_for_max_rss(runtime, Some(16 * GIB), MemoryPressure::Low);
    }

    /// A container limit given to `set_memory_limit` waits in the RSS monitor's
    /// page cache check until the cgroup's limit is at most that limit.
    #[test]
    fn page_cache_check_waits_for_the_container_limit() {
        use crate::storage::page_cache::tests::write_cgroup;
        use feldera_observability::system::Cgroup;

        const GIB: u64 = 1024 * 1024 * 1024;

        let _mock_guard = MOCK_RSS_LOCK.lock().unwrap();
        let _clear_mock_rss = MockRssVarGuard;
        set_mock_process_rss_bytes(GIB);
        set_mock_available_memory_bytes(Some(8 * GIB));

        let (circuit, _input_handle) =
            Runtime::init_circuit(CircuitConfig::with_workers(1), |circuit| {
                Ok(circuit.add_input_zset::<u64>().1)
            })
            .unwrap();
        let inner = circuit.runtime().inner();
        let cgroup_dir = tempfile::tempdir().unwrap();
        let storage = tempfile::tempdir().unwrap();
        let cgroup = Cgroup::at(cgroup_dir.path().to_path_buf());
        let waiting = || inner.memory_limit().page_cache.is_some();

        // A resize down waits while the cgroup keeps the old limit.
        circuit.runtime().set_memory_limit(None, Some(4 * GIB));
        write_cgroup(cgroup_dir.path(), 8 * GIB, GIB, 0);
        inner.check_page_cache(&cgroup, storage.path());
        assert!(waiting());

        // The kubelet applied the limit.
        write_cgroup(cgroup_dir.path(), 4 * GIB, GIB, 0);
        inner.check_page_cache(&cgroup, storage.path());
        assert!(!waiting());

        // A resize up has nothing to wait for.
        circuit.runtime().set_memory_limit(None, Some(16 * GIB));
        assert!(waiting());
        inner.check_page_cache(&cgroup, storage.path());
        assert!(!waiting());
    }

    /// Test the memory pressure thresholds and how merger threads behave
    /// under different memory pressure levels.
    #[test]
    fn memory_pressure_thresholds_and_spill_behavior() {
        const GIB: u64 = 1024 * 1024 * 1024;
        const MIB: u64 = 1024 * 1024;
        const TEN_MIB: usize = 10 * 1024 * 1024;

        let _mock_guard = MOCK_RSS_LOCK.lock().unwrap();
        let _clear_mock_rss = MockRssVarGuard;
        set_mock_process_rss_bytes(0);

        let storage_dir = tempfile::tempdir().unwrap();
        let config = CircuitConfig::with_workers(1)
            .with_temporary_storage(storage_dir.path())
            .with_max_rss_bytes(Some(10 * GIB));

        // Create a circuit with a single spine.
        let (mut circuit, input_handle) = Runtime::init_circuit(config, move |circuit| {
            let (stream, input_handle) = circuit.add_input_zset::<u64>();
            stream.accumulate_integrate_trace();
            Ok(input_handle)
        })
        .unwrap();

        // Push 7 batches. This is below the merge threshold, so no batches should get merged,
        // and al of them should live in memory.
        for key in 0..7 {
            input_handle.push(key, 1);
            circuit.transaction().unwrap();
        }

        // Baseline (mock RSS = 0): no pressure and default spill thresholds.
        let (pressure, min_merge, min_insert, min_step) =
            query_runtime_memory_state(circuit.runtime());
        assert_eq!(pressure, MemoryPressure::Low);

        // Verify the spill thresholds: at low pressure, merge threshold is set to the user-configured `min_spill_size`,
        // insert threshold is set to `usize::MAX`, and step threshold is set to `usize::MAX`.
        assert_eq!(min_merge, TEN_MIB);
        assert_eq!(min_insert, usize::MAX);
        assert_eq!(min_step, usize::MAX);

        // Verify the spine currently holds in-memory tuples before pressure rises.
        let profile = circuit.retrieve_profile().unwrap();
        assert!(in_memory_spine_records(&profile) == 7);

        // Moderate pressure (8.8/10 GiB): merge threshold drops to 0, insert/step stay unchanged.
        set_mock_process_rss_bytes(8800 * MIB);
        sleep(Duration::from_secs(5));

        let (pressure, min_merge, min_insert, min_step) =
            query_runtime_memory_state(circuit.runtime());
        assert_eq!(pressure, MemoryPressure::Moderate);
        assert_eq!(min_merge, 0);
        assert_eq!(min_insert, TEN_MIB);
        assert_eq!(min_step, usize::MAX);

        // High pressure (9.4/10 GiB): insert threshold drops to 0 as well.
        set_mock_process_rss_bytes(9400 * MIB);
        sleep(Duration::from_secs(5));

        let (pressure, min_merge, min_insert, min_step) =
            query_runtime_memory_state(circuit.runtime());
        assert_eq!(pressure, MemoryPressure::High);
        assert_eq!(min_merge, 0);
        assert_eq!(min_insert, 0);
        assert_eq!(min_step, usize::MAX);

        // Under high pressure, merges should eventually spill all in-memory tuples to storage.
        // Poll profile until this converges to 0.
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let profile = circuit.retrieve_profile().unwrap();
            if in_memory_spine_records(&profile) == 0 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "in-memory spine records did not drain to zero under high memory pressure"
            );
            sleep(Duration::from_millis(250));
        }

        // Critical pressure (9.8/10 GiB): all spill thresholds must be 0.
        set_mock_process_rss_bytes(9800 * MIB);
        sleep(Duration::from_secs(3));

        let (pressure, min_merge, min_insert, min_step) =
            query_runtime_memory_state(circuit.runtime());
        assert_eq!(pressure, MemoryPressure::Critical);
        assert_eq!(min_merge, 0);
        assert_eq!(min_insert, 0);
        assert_eq!(min_step, 0);

        circuit.kill().unwrap();
    }

    /// A thread-local destructor can drop a file-backed batch after the
    /// thread's own buffer cache is gone, for example when a thread calls
    /// `std::process::exit`.  Looking up the buffer cache to evict the file
    /// must not panic then: a panic in a thread-local destructor aborts the
    /// process.
    #[test]
    fn buffer_cache_during_thread_local_destruction() {
        struct LooksUpBufferCacheOnDrop;
        impl Drop for LooksUpBufferCacheOnDrop {
            fn drop(&mut self) {
                let _ = Runtime::buffer_cache();
            }
        }
        thread_local! {
            static LATE: RefCell<Option<LooksUpBufferCacheOnDrop>> = const { RefCell::new(None) };
        }

        std::thread::spawn(|| {
            // Thread-local destructors run in the reverse order of first
            // use, so `LATE`, used first, is destroyed after the buffer cache.
            LATE.with(|late| *late.borrow_mut() = Some(LooksUpBufferCacheOnDrop));
            assert!(Runtime::buffer_cache().is_some());
        })
        .join()
        .unwrap();
    }

    /// The same holds for a value that blocks on storage while it drops, which
    /// charges the time to the thread's runtime idle accumulator.
    #[test]
    fn blocking_for_during_thread_local_destruction() {
        use crate::profile::{BlockingFor, ParkReason};

        struct BlocksOnDrop;
        impl Drop for BlocksOnDrop {
            fn drop(&mut self) {
                let _ = Runtime::buffer_cache();
                let _blocked = BlockingFor::new(ParkReason::StorageMetadata);
            }
        }
        thread_local! {
            static LATE: RefCell<Option<BlocksOnDrop>> = const { RefCell::new(None) };
        }

        std::thread::spawn(|| {
            LATE.with(|late| *late.borrow_mut() = Some(BlocksOnDrop));
            assert!(Runtime::buffer_cache().is_some());
            // Any file read on this thread uses the idle accumulator after
            // `LATE`, so it is destroyed first.
            let _blocked = BlockingFor::new(ParkReason::StorageRead);
        })
        .join()
        .unwrap();
    }

    /// Evicting a dropped file from the buffer cache reads the runtime's dev
    /// tweaks, which must not panic after the runtime thread-local is gone.
    #[test]
    fn dev_tweaks_during_thread_local_destruction() {
        struct ReadsDevTweaksOnDrop;
        impl Drop for ReadsDevTweaksOnDrop {
            fn drop(&mut self) {
                Runtime::with_dev_tweaks(|_| ());
            }
        }
        thread_local! {
            static LATE: RefCell<Option<ReadsDevTweaksOnDrop>> = const { RefCell::new(None) };
        }

        std::thread::spawn(|| {
            LATE.with(|late| *late.borrow_mut() = Some(ReadsDevTweaksOnDrop));
            Runtime::with_dev_tweaks(|_| ());
        })
        .join()
        .unwrap();
    }
}
