//! Pinned single-worker circuits sharing foreground and merger threads.

use super::CircuitConfig;
use super::async_dbsp_handle::{AsyncCommand, AsyncDBSPHandle};
use super::dbsp_handle::{Command, Mode, Response};
use super::runtime::{RuntimeHandle, WorkerPanicInfo};
use crate::profile::{Profiler, RuntimeIdle};
use crate::{DBSPHandle, Error, RootCircuit, Runtime, RuntimeError};
use crossbeam::channel::{Receiver, Select, Sender, bounded, unbounded};
use feldera_buffer_cache::ThreadType;
use feldera_types::config::dev_tweaks::{BufferCacheAllocationStrategy, BufferCacheStrategy};
use feldera_types::size::ConfigSize;
use std::collections::{HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

/// Physical resources shared by all circuits attached to a pool.
#[derive(Clone, Debug)]
pub struct PoolConfig {
    threads: usize,
    merger_threads: usize,
    cache_mib: usize,
    max_rss_bytes: Option<u64>,
    reserved_memory_bytes: u64,
    pin_cpus: Vec<usize>,
    buffer_cache_strategy: Option<BufferCacheStrategy>,
    buffer_max_buckets: Option<usize>,
    buffer_cache_allocation_strategy: Option<BufferCacheAllocationStrategy>,
    fbuf_slab_size_per_class: Option<ConfigSize>,
    adaptive_bloom_filter: bool,
}

impl PoolConfig {
    /// Create a pool configuration with `threads` foreground and merger threads.
    pub fn with_threads(threads: usize) -> Self {
        Self {
            threads,
            merger_threads: threads,
            cache_mib: 256,
            max_rss_bytes: None,
            reserved_memory_bytes: 0,
            pin_cpus: Vec::new(),
            buffer_cache_strategy: None,
            buffer_max_buckets: None,
            buffer_cache_allocation_strategy: None,
            fbuf_slab_size_per_class: None,
            adaptive_bloom_filter: false,
        }
    }
    /// Set the shared merger thread count.
    pub fn with_merger_threads(mut self, threads: usize) -> Self {
        self.merger_threads = threads;
        self
    }
    /// Set the total foreground/background buffer-cache budget in MiB.
    pub fn with_cache_mib(mut self, mib: usize) -> Self {
        self.cache_mib = mib;
        self
    }
    /// Set the process RSS limit used by the shared memory-pressure monitor.
    pub fn with_max_rss_bytes(mut self, bytes: Option<u64>) -> Self {
        self.max_rss_bytes = bytes;
        self
    }
    /// Set the memory reserved outside DBSP when computing the effective RSS limit.
    pub fn with_reserved_memory_bytes(mut self, bytes: u64) -> Self {
        self.reserved_memory_bytes = bytes;
        self
    }
    /// Pin physical foreground and merger threads using DBSP's CPU mapping.
    pub fn with_pin_cpus(mut self, cpus: Vec<usize>) -> Self {
        self.pin_cpus = cpus;
        self
    }
    /// Set the buffer-cache eviction strategy (`s3_fifo` or `lru`).
    pub fn with_buffer_cache_strategy(mut self, strategy: BufferCacheStrategy) -> Self {
        self.buffer_cache_strategy = Some(strategy);
        self
    }
    /// Set the maximum shard buckets for sharded buffer caches.
    pub fn with_buffer_max_buckets(mut self, buckets: usize) -> Self {
        self.buffer_max_buckets = Some(buckets);
        self
    }
    /// Set how buffer caches are assigned to foreground and background threads.
    pub fn with_buffer_cache_allocation_strategy(
        mut self,
        strategy: BufferCacheAllocationStrategy,
    ) -> Self {
        self.buffer_cache_allocation_strategy = Some(strategy);
        self
    }
    /// Set the target retained size per `FBuf` slab size class.
    pub fn with_fbuf_slab_size_per_class(mut self, size: ConfigSize) -> Self {
        self.fbuf_slab_size_per_class = Some(size);
        self
    }
    /// Enable or disable the shared adaptive Bloom filter manager.
    pub fn with_adaptive_bloom_filter(mut self, enabled: bool) -> Self {
        self.adaptive_bloom_filter = enabled;
        self
    }
}

/// Aggregate pool counters. Queue time and execution time are cumulative.
#[derive(Debug, Clone)]
pub struct PoolStats {
    pub registered_circuits: usize,
    pub foreground_threads: usize,
    pub merger_threads: usize,
    pub completed_steps: u64,
    pub queue_time: Duration,
    pub execution_time: Duration,
}

#[derive(Default, Debug)]
struct Counters {
    steps: AtomicU64,
    queue_nanos: AtomicU64,
    execution_nanos: AtomicU64,
}

type Constructor = Box<dyn FnOnce(&Rc<tokio::runtime::Runtime>) -> Option<Entry> + Send>;
enum Message {
    Create(u64, Constructor),
    Wake(u64),
    Remove(u64, Option<Sender<()>>),
    Shutdown,
}

struct PoolInner {
    config: PoolConfig,
    handle: Mutex<Option<RuntimeHandle>>,
    runtime: Runtime,
    senders: Vec<Sender<Message>>,
    shutdown_tx: Arc<Mutex<Option<Sender<()>>>>,
    shutdown_rx: Receiver<()>,
    loads: Arc<Vec<AtomicUsize>>,
    worker_exec_nanos: Arc<Vec<AtomicU64>>,
    placement: Mutex<()>,
    next_id: AtomicU64,
    counters: Arc<Counters>,
}

impl PoolInner {
    fn shutdown(&self) -> Result<(), Error> {
        if Runtime::runtime().is_some_and(|runtime| runtime.belongs_to_pool(&self.runtime)) {
            return Err(unsupported(
                "cannot synchronously shut down a pool from its own worker",
            ));
        }
        // Keep concurrent shutdown callers waiting until the threads are joined.
        let mut slot = self.handle.lock().unwrap();
        let Some(handle) = slot.take() else {
            return Ok(());
        };
        handle.kill_async();
        self.shutdown_tx.lock().unwrap().take();
        for sender in &self.senders {
            let _ = sender.send(Message::Shutdown);
        }
        // Tokio disallows dropping a runtime from an asynchronous executor.
        let joined = if tokio::runtime::Handle::try_current().is_ok() {
            std::thread::spawn(move || handle.join())
                .join()
                .and_then(|res| res)
        } else {
            handle.join()
        };
        if joined.is_err() {
            return Err(Error::Runtime(RuntimeError::WorkerPanic {
                panic_info: self.runtime.collect_panic_info(),
            }));
        }
        Ok(())
    }
}

impl Drop for PoolInner {
    fn drop(&mut self) {
        if Runtime::runtime().is_some_and(|runtime| runtime.belongs_to_pool(&self.runtime)) {
            if let Some(handle) = self.handle.get_mut().unwrap().take() {
                handle.kill_async();
                self.shutdown_tx.lock().unwrap().take();
                for sender in &self.senders {
                    let _ = sender.send(Message::Shutdown);
                }
                // A constructor/operator may release the last owner on a pool thread.
                std::thread::spawn(move || {
                    let _ = handle.join();
                });
            }
        } else {
            let _ = self.shutdown();
        }
    }
}

/// An owning, cloneable handle to shared DBSP execution resources.
///
/// Circuits retain the pool. Dropping the last pool/circuit handle shuts it down.
/// A circuit panic stops the entire pool; ordinary execution errors affect only
/// the circuit that failed. Scheduling is cooperative at complete step boundaries.
#[derive(Clone)]
pub struct RuntimePool(Arc<PoolInner>);

impl std::fmt::Debug for RuntimePool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimePool")
            .field("stats", &self.stats())
            .finish()
    }
}

impl RuntimePool {
    /// Start the pool. Circuits attach through `CircuitConfig::with_runtime_pool`.
    pub fn start(config: PoolConfig) -> Result<Self, Error> {
        if config.threads == 0
            || config.merger_threads == 0
            || config.merger_threads > u16::MAX as usize
        {
            return Err(invalid(
                "foreground/merger thread counts must be positive and merger threads must fit u16",
            ));
        }
        let (senders, receivers): (Vec<_>, Vec<_>) =
            (0..config.threads).map(|_| unbounded()).unzip();
        let loads = Arc::new(
            (0..config.threads)
                .map(|_| AtomicUsize::new(0))
                .collect::<Vec<_>>(),
        );
        let worker_exec_nanos = Arc::new(
            (0..config.threads)
                .map(|_| AtomicU64::new(0))
                .collect::<Vec<_>>(),
        );
        let counters = Arc::new(Counters::default());
        let mut circuit_config = CircuitConfig::with_workers(config.threads)
            .with_max_rss_bytes(config.max_rss_bytes)
            .with_reserved_memory_bytes(config.reserved_memory_bytes)
            .with_pin_cpus(config.pin_cpus.clone());
        circuit_config.dev_tweaks.merger_threads = Some(config.merger_threads as u16);
        circuit_config.dev_tweaks.buffer_cache_strategy = config.buffer_cache_strategy;
        circuit_config.dev_tweaks.buffer_max_buckets = config.buffer_max_buckets;
        circuit_config.dev_tweaks.buffer_cache_allocation_strategy =
            config.buffer_cache_allocation_strategy;
        circuit_config.dev_tweaks.fbuf_slab_size_per_class = config.fbuf_slab_size_per_class;
        if config.adaptive_bloom_filter {
            circuit_config.dev_tweaks.adaptive_bloom_filter = Some(true);
        }
        let worker_counters = counters.clone();
        let exec_nanos = worker_exec_nanos.clone();
        let handle = Runtime::run_pool(circuit_config, config.cache_mib, move |_| {
            let worker = Runtime::worker_index();
            let receiver = receivers.into_iter().nth(worker).unwrap();
            worker_loop(receiver, &worker_counters, &exec_nanos[worker]);
        })?;
        let runtime = handle.runtime().clone();
        let (shutdown_tx, shutdown_rx) = bounded(0);
        let shutdown_tx = Arc::new(Mutex::new(Some(shutdown_tx)));
        // Wake idle foreground workers and queued initializers immediately if
        // the pool stops due to a panic or shutdown, avoiding periodic polling.
        if let Some(merger_rt) = runtime.tokio_merger_runtime() {
            let shutdown_senders = senders.clone();
            let shutdown_tx = shutdown_tx.clone();
            let cancellation = runtime.cancellation_token();
            merger_rt.spawn(async move {
                cancellation.cancelled().await;
                shutdown_tx.lock().unwrap().take();
                for sender in shutdown_senders {
                    let _ = sender.send(Message::Shutdown);
                }
            });
        }
        Ok(Self(Arc::new(PoolInner {
            config,
            handle: Mutex::new(Some(handle)),
            runtime,
            senders,
            shutdown_tx,
            shutdown_rx,
            loads,
            worker_exec_nanos,
            placement: Mutex::new(()),
            next_id: AtomicU64::new(0),
            counters,
        })))
    }

    /// Stop all circuits and join pool threads. Repeated calls are harmless.
    /// An operator that never returns can prevent shutdown from completing.
    pub fn shutdown(&self) -> Result<(), Error> {
        self.0.shutdown()
    }

    /// Read aggregate scheduling counters without stopping workers.
    pub fn stats(&self) -> PoolStats {
        PoolStats {
            registered_circuits: self
                .0
                .loads
                .iter()
                .map(|load| load.load(Ordering::Relaxed))
                .sum(),
            foreground_threads: self.0.config.threads,
            merger_threads: self.0.config.merger_threads,
            completed_steps: self.0.counters.steps.load(Ordering::Relaxed),
            queue_time: Duration::from_nanos(self.0.counters.queue_nanos.load(Ordering::Relaxed)),
            execution_time: Duration::from_nanos(
                self.0.counters.execution_nanos.load(Ordering::Relaxed),
            ),
        }
    }

    /// Update the process memory limit used by the pool's shared RSS monitor.
    pub fn set_memory_limit(&self, max_rss: Option<u64>, container_limit: Option<u64>) {
        self.0.runtime.set_memory_limit(max_rss, container_limit);
    }

    pub(super) fn panic_info(&self) -> Vec<(usize, ThreadType, WorkerPanicInfo)> {
        self.0.runtime.collect_panic_info()
    }
    pub(super) fn panicked(&self) -> bool {
        self.0.runtime.panicked()
    }
    pub(super) fn panic_receiver(&self) -> Receiver<()> {
        self.0.runtime.panic_receiver()
    }

    pub(super) fn init<F, T>(
        &self,
        config: CircuitConfig,
        constructor: F,
    ) -> Result<(DBSPHandle, T), Error>
    where
        F: FnOnce(&mut RootCircuit) -> Result<T, anyhow::Error> + Clone + Send + 'static,
        T: Send + 'static,
    {
        let (commands, receiver) = bounded(1);
        let (status, responses) = bounded(1);
        let channel = EntryChannel::Sync {
            commands: receiver,
            status,
        };
        let (handle, io, fingerprint) = self.init_entry(config, channel, constructor)?;
        let dbsp = DBSPHandle::new(None, handle, vec![commands], vec![responses], fingerprint)?;
        Ok((dbsp, io))
    }

    pub(super) fn init_async<F, T>(
        &self,
        config: CircuitConfig,
        constructor: F,
    ) -> Result<(AsyncDBSPHandle, T), Error>
    where
        F: FnOnce(&mut RootCircuit) -> Result<T, anyhow::Error> + Clone + Send + 'static,
        T: Send + 'static,
    {
        let (commands, receiver) = unbounded();
        let channel = EntryChannel::Async { commands: receiver };
        let (handle, io, fingerprint) = self.init_entry(config, channel, constructor)?;
        let dbsp = AsyncDBSPHandle::new(handle, vec![commands], fingerprint);
        Ok((dbsp, io))
    }

    fn init_entry<F, T>(
        &self,
        config: CircuitConfig,
        channel: EntryChannel,
        constructor: F,
    ) -> Result<(RuntimeHandle, T, u64), Error>
    where
        F: FnOnce(&mut RootCircuit) -> Result<T, anyhow::Error> + Clone + Send + 'static,
        T: Send + 'static,
    {
        validate(&config)?;
        if Runtime::runtime().is_some_and(|runtime| runtime.belongs_to_pool(&self.0.runtime)) {
            return Err(unsupported(
                "registering a circuit from a worker of the same pool",
            ));
        }
        if self.0.runtime.kill_requested() {
            return Err(terminated());
        }
        let worker = {
            let _placement = self.0.placement.lock().unwrap();
            let worker = (0..self.0.loads.len())
                .min_by_key(|&i| {
                    (
                        self.0.loads[i].load(Ordering::Relaxed),
                        self.0.worker_exec_nanos[i].load(Ordering::Relaxed),
                        i,
                    )
                })
                .unwrap();
            self.0.loads[worker].fetch_add(1, Ordering::Relaxed);
            worker
        };
        let load = LoadLease {
            loads: self.0.loads.clone(),
            worker,
        };
        let runtime = Runtime::for_pool(config, self.0.runtime.clone(), worker)?;
        let id = self.0.next_id.fetch_add(1, Ordering::Relaxed);
        let (initialized, init_rx) = bounded(1);
        let execution_nanos = Arc::new(AtomicU64::new(0));
        let entry_execution_nanos = execution_nanos.clone();
        let context = runtime.clone();
        let build = Box::new(move |local_tokio: &Rc<tokio::runtime::Runtime>| {
            let runtime_idle = RuntimeIdle::new();
            let _guard = context.enter_foreground(Some(runtime_idle.clone()));
            let built = RootCircuit::build_with_tokio_runtime(
                local_tokio.clone(),
                runtime_idle,
                |circuit| {
                    let profiler = Profiler::new(circuit);
                    // Convert a constructor unwind to an error so RootCircuit clears its Rc cycles.
                    // The panic hook has already marked the pool failed.
                    catch_unwind(AssertUnwindSafe(|| constructor(circuit)))
                        .unwrap_or_else(|_| {
                            Err(anyhow::anyhow!(
                                "circuit constructor panicked; pool terminated"
                            ))
                        })
                        .map(|io| (io, profiler))
                },
            );
            match built {
                Ok((circuit, (io, profiler))) => {
                    let fingerprint = circuit.fingerprint();
                    let entry = Entry {
                        _load: load,
                        runtime: context.clone(),
                        circuit: Some(circuit),
                        profiler,
                        channel,
                        transaction: ActiveTransaction::None,
                        queued: None,
                        stepped: false,
                        record_execution: false,
                        execution_nanos: entry_execution_nanos,
                    };
                    if initialized.send(Ok((io, fingerprint))).is_ok() {
                        Some(entry)
                    } else {
                        None
                    }
                }
                Err(error) => {
                    let _ = initialized.send(Err(error));
                    None
                }
            }
        });
        if self.0.senders[worker]
            .send(Message::Create(id, build))
            .is_err()
        {
            return Err(terminated());
        }
        let registration = Registration {
            pool: self.clone(),
            worker,
            id,
            execution_nanos,
        };
        let panic_rx = self.panic_receiver();
        let mut select = Select::new();
        let init_index = select.recv(&init_rx);
        let panic_index = select.recv(&panic_rx);
        let shutdown_index = select.recv(&self.0.shutdown_rx);
        let ready = select.select();
        let init_result = match ready.index() {
            idx if idx == init_index => ready.recv(&init_rx).ok(),
            idx if idx == panic_index => {
                let _ = ready.recv(&panic_rx);
                None
            }
            idx if idx == shutdown_index => {
                let _ = ready.recv(&self.0.shutdown_rx);
                None
            }
            _ => unreachable!(),
        };
        let (io, fingerprint) = match init_result {
            Some(Ok(result)) => result,
            Some(Err(error)) => {
                return Err(if self.panicked() {
                    Error::Runtime(RuntimeError::WorkerPanic {
                        panic_info: self.panic_info(),
                    })
                } else {
                    error
                });
            }
            None => {
                return Err(if self.panicked() {
                    Error::Runtime(RuntimeError::WorkerPanic {
                        panic_info: self.panic_info(),
                    })
                } else {
                    terminated()
                });
            }
        };
        let handle = RuntimeHandle::pooled(runtime, registration);
        Ok((handle, io, fingerprint))
    }
}

fn invalid(message: &str) -> Error {
    Error::Runtime(RuntimeError::InvalidPoolConfig(message.into()))
}

pub(super) fn unsupported(message: &str) -> Error {
    Error::Runtime(RuntimeError::UnsupportedPoolOperation(message.into()))
}

fn terminated() -> Error {
    Error::Runtime(RuntimeError::Terminated)
}

fn validate(config: &CircuitConfig) -> Result<(), Error> {
    if config.layout.is_multihost() || config.layout.n_workers() != 1 {
        return Err(invalid(
            "pooled circuits require a single-host layout with exactly one worker",
        ));
    }
    let tweaks = &config.dev_tweaks;
    if config.max_rss_bytes.is_some()
        || config.reserved_memory_bytes != 0
        || !config.pin_cpus.is_empty()
        || config.exchange_listener.is_some()
        || config.exchange_tls.is_some()
        || tweaks.merger_threads.is_some()
        || tweaks.buffer_cache_strategy.is_some()
        || tweaks.buffer_max_buckets.is_some()
        || tweaks.buffer_cache_allocation_strategy.is_some()
        || tweaks.fbuf_slab_size_per_class.is_some()
        || tweaks.adaptive_bloom_filter.is_some()
        || config
            .storage
            .as_ref()
            .is_some_and(|storage| storage.options.cache_size.is_some())
    {
        return Err(invalid(
            "configure thread, memory, cache, allocator and Bloom filter resources on the pool",
        ));
    }
    if config.mode == Mode::Persistent
        || config
            .storage
            .as_ref()
            .is_some_and(|storage| storage.init_checkpoint.is_some() || storage.defer_restore)
    {
        return Err(unsupported("checkpoint restore and bootstrap"));
    }
    Ok(())
}

#[derive(Debug)]
pub(super) struct Registration {
    pub(super) pool: RuntimePool,
    worker: usize,
    id: u64,
    execution_nanos: Arc<AtomicU64>,
}
impl Registration {
    pub(super) fn execution_elapsed(&self) -> Duration {
        Duration::from_nanos(self.execution_nanos.load(Ordering::Relaxed))
    }
    pub(super) fn wake(&self) {
        let _ = self.pool.0.senders[self.worker].send(Message::Wake(self.id));
    }
    pub(super) fn on_pool_thread(&self) -> bool {
        Runtime::runtime().is_some_and(|runtime| runtime.belongs_to_pool(&self.pool.0.runtime))
    }
    pub(super) fn remove(&self) {
        if self.on_pool_thread() {
            let _ = self.pool.0.senders[self.worker].send(Message::Remove(self.id, None));
            return;
        }
        let (sender, receiver) = bounded(1);
        if self.pool.0.senders[self.worker]
            .send(Message::Remove(self.id, Some(sender)))
            .is_ok()
        {
            let _ = receiver.recv();
        }
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        let _ = self.pool.0.senders[self.worker].send(Message::Remove(self.id, None));
    }
}

struct LoadLease {
    loads: Arc<Vec<AtomicUsize>>,
    worker: usize,
}
impl Drop for LoadLease {
    fn drop(&mut self) {
        self.loads[self.worker].fetch_sub(1, Ordering::Relaxed);
    }
}

enum EntryChannel {
    Sync {
        commands: Receiver<Command>,
        status: Sender<Result<Response, Error>>,
    },
    Async {
        commands: Receiver<AsyncCommand>,
    },
}

enum ActiveTransaction {
    None,
    Sync,
    Async(oneshot::Sender<Result<Response, Error>>),
}

impl EntryChannel {
    fn try_recv(&self) -> Option<(Command, Option<oneshot::Sender<Result<Response, Error>>>)> {
        match self {
            Self::Sync { commands, .. } => commands.try_recv().ok().map(|cmd| (cmd, None)),
            Self::Async { commands } => commands
                .try_recv()
                .ok()
                .map(|(cmd, reply)| (cmd, Some(reply))),
        }
    }

    fn send(
        &self,
        reply: Option<oneshot::Sender<Result<Response, Error>>>,
        result: Result<Response, Error>,
    ) {
        match (self, reply) {
            (Self::Sync { status, .. }, None) => {
                let _ = status.send(result);
            }
            (Self::Async { .. }, Some(reply)) => {
                let _ = reply.send(result);
            }
            _ => unreachable!("mismatched EntryChannel and reply sender"),
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::Sync { commands, .. } => commands.is_empty(),
            Self::Async { commands } => commands.is_empty(),
        }
    }
}

struct Entry {
    _load: LoadLease,
    runtime: Runtime,
    circuit: Option<super::CircuitHandle>,
    profiler: Profiler,
    channel: EntryChannel,
    transaction: ActiveTransaction,
    queued: Option<Instant>,
    stepped: bool,
    record_execution: bool,
    execution_nanos: Arc<AtomicU64>,
}

impl Drop for Entry {
    fn drop(&mut self) {
        let runtime_idle = self.circuit.as_ref().map(|c| c.runtime_idle());
        let _guard = self.runtime.enter_foreground(runtime_idle);
        self.runtime.stop();
        self.runtime.unpark_aux_threads();
        // A panic during evaluation may leave clock-end invariants unsatisfied.
        let _ = catch_unwind(AssertUnwindSafe(|| drop(self.circuit.take())));
        // Never block a foreground pool worker on background merger or aux
        // thread teardown. Callers outside the pool wait synchronously in
        // `RuntimeHandle::join`; deferred drops and error teardowns finish
        // cleanup off the worker thread.
        if !self.runtime.caller_waits_cleanup() {
            self.runtime.finish_pooled_cleanup_async();
        }
    }
}

enum TurnResult {
    /// Re-queue this circuit for another turn (either continuing a multi-step
    /// transaction or draining another queued command).
    Continue,
    /// Circuit has no more pending work right now.
    Idle,
    /// Circuit encountered a fatal command error and must be removed.
    Remove,
}

impl Entry {
    fn next_turn(&self) -> TurnResult {
        if self.channel.is_empty() {
            TurnResult::Idle
        } else {
            TurnResult::Continue
        }
    }

    fn turn(&mut self) -> TurnResult {
        self.stepped = false;
        self.record_execution = false;
        let circuit = self.circuit.as_mut().unwrap();
        if !matches!(self.transaction, ActiveTransaction::None) {
            self.record_execution = true;
            match circuit.step() {
                Ok(()) => {
                    self.stepped = true;
                    if self.runtime.kill_requested() {
                        self.transaction = ActiveTransaction::None;
                        return TurnResult::Remove;
                    }
                    if !circuit.is_commit_complete() {
                        return TurnResult::Continue;
                    }
                    let reply = match std::mem::replace(&mut self.transaction, ActiveTransaction::None) {
                        ActiveTransaction::Sync => None,
                        ActiveTransaction::Async(reply) => Some(reply),
                        ActiveTransaction::None => unreachable!(),
                    };
                    self.channel.send(reply, Ok(Response::Unit));
                    return self.next_turn();
                }
                Err(error) => {
                    let reply = match std::mem::replace(&mut self.transaction, ActiveTransaction::None) {
                        ActiveTransaction::Sync => None,
                        ActiveTransaction::Async(reply) => Some(reply),
                        ActiveTransaction::None => unreachable!(),
                    };
                    self.channel.send(reply, Err(error));
                    return TurnResult::Remove;
                }
            }
        }
        let Some((command, reply)) = self.channel.try_recv() else {
            return TurnResult::Idle;
        };
        let error_is_fatal = command.error_is_fatal();
        let result = match command {
            Command::Transaction => {
                self.record_execution = true;
                circuit
                    .start_transaction()
                    .and_then(|()| circuit.start_commit_transaction())
                    .and_then(|()| {
                        if !circuit.is_commit_complete() {
                            circuit.step()?;
                            self.stepped = true;
                        }
                        Ok(())
                    })
                    .map(|()| {
                        if !circuit.is_commit_complete() {
                            return None;
                        }
                        Some(Response::Unit)
                    })
            }
            Command::StartTransaction => {
                self.record_execution = true;
                circuit.start_transaction().map(|()| Some(Response::Unit))
            }
            Command::CommitTransaction => {
                self.record_execution = true;
                circuit
                    .start_commit_transaction()
                    .map(|()| Some(Response::Unit))
            }
            Command::Step => {
                self.record_execution = true;
                circuit.step().map(|()| {
                    self.stepped = true;
                    Some(Response::CommitComplete(circuit.is_commit_complete()))
                })
            }
            Command::CommitProgress => Ok(Some(Response::CommitProgress(circuit.commit_progress()))),
            Command::EnableProfiler => {
                self.profiler.enable_cpu_profiler(circuit.runtime_idle());
                Ok(Some(Response::Unit))
            }
            Command::RetrieveGraph => Ok(Some(Response::Graph(self.profiler.dump_graph()))),
            Command::RetrieveProfile { runtime_elapsed } => Ok(Some(Response::Profile(
                self.profiler.profile(runtime_elapsed),
            ))),
            Command::GetLir => Ok(Some(Response::Lir(circuit.lir()))),
            Command::SetAutoRebalance(enable) => {
                circuit.set_auto_rebalance(enable).map(|()| Some(Response::Unit))
            }
            Command::SetBalancerHintsByGlobalId(hints) => Ok(Some(Response::SetBalancerHints(
                hints
                    .into_iter()
                    .map(|(id, hint)| circuit.set_balancer_hint_by_global_id(&id, hint))
                    .collect(),
            ))),
            Command::SetBalancerHints(hints) => Ok(Some(Response::SetBalancerHints(
                hints
                    .into_iter()
                    .map(|(id, hint)| circuit.set_balancer_hint(&id, hint))
                    .collect(),
            ))),
            Command::GetCurrentBalancerPolicies => Ok(Some(Response::CurrentBalancerPolicies(
                circuit.get_current_balancer_policies(),
            ))),
            Command::GetCurrentBalancerPolicy(id) => Ok(Some(Response::CurrentBalancerPolicy(
                circuit.get_current_balancer_policy(&id),
            ))),
            #[cfg(any(test, feature = "testing"))]
            Command::InjectFatalError => {
                Err(Error::IO(std::io::Error::other("injected fatal error")))
            }
            Command::Rebalance => {
                circuit.rebalance();
                Ok(Some(Response::Unit))
            }
            Command::StartCompaction => {
                circuit.start_compaction();
                Ok(Some(Response::Unit))
            }
            Command::IsCompactionComplete => Ok(Some(Response::IsCompactionComplete(
                circuit.is_compaction_complete(),
            ))),
            _ => Err(unsupported("checkpoint restore and bootstrap")),
        };
        if self.runtime.kill_requested() {
            return TurnResult::Remove;
        }
        match result {
            Ok(None) => {
                self.transaction = match reply {
                    None => ActiveTransaction::Sync,
                    Some(reply) => ActiveTransaction::Async(reply),
                };
                TurnResult::Continue
            }
            Ok(Some(response)) => {
                self.channel.send(reply, Ok(response));
                self.next_turn()
            }
            Err(error) => {
                self.channel.send(reply, Err(error));
                if error_is_fatal {
                    TurnResult::Remove
                } else {
                    self.next_turn()
                }
            }
        }
    }
}

fn worker_loop(receiver: Receiver<Message>, counters: &Counters, worker_exec_nanos: &AtomicU64) {
    let local_tokio = RootCircuit::new_shared_local_tokio_runtime()
        .expect("failed to create local Tokio runtime for pool worker");
    let mut entries: HashMap<u64, Entry> = HashMap::new();
    let mut ready = VecDeque::new();
    while !Runtime::kill_in_progress() {
        // Process up to 64 wake messages and at most one Create/Remove control
        // message per iteration so control operations cannot starve steps.
        let mut control_handled = false;
        for index in 0..64 {
            let message = if ready.is_empty() && index == 0 {
                receiver.recv().ok()
            } else {
                receiver.try_recv().ok()
            };
            let Some(message) = message else {
                break;
            };
            match message {
                Message::Create(id, build) => {
                    if Runtime::kill_in_progress() {
                        break;
                    }
                    if let Ok(Some(entry)) = catch_unwind(AssertUnwindSafe(|| build(&local_tokio)))
                    {
                        entries.insert(id, entry);
                    }
                    control_handled = true;
                }
                Message::Wake(id) => {
                    if let Some(entry) = entries.get_mut(&id) {
                        if entry.runtime.kill_requested() {
                            entries.remove(&id);
                        } else if entry.queued.is_none() {
                            entry.queued = Some(Instant::now());
                            ready.push_back(id);
                        }
                    }
                }
                Message::Remove(id, ack) => {
                    entries.remove(&id);
                    if let Some(ack) = ack {
                        let _ = ack.send(());
                    }
                    control_handled = true;
                }
                Message::Shutdown => {
                    Runtime::runtime().unwrap().stop();
                    break;
                }
            }
            if control_handled && !ready.is_empty() {
                break;
            }
        }
        if Runtime::kill_in_progress() {
            break;
        }
        if let Some(id) = ready.pop_front()
            && let Some(entry) = entries.get_mut(&id)
        {
            if let Some(queued) = entry.queued.take() {
                counters
                    .queue_nanos
                    .fetch_add(queued.elapsed().as_nanos() as u64, Ordering::Relaxed);
            }
            let (result, elapsed, stepped, record_execution) = {
                let runtime_idle = entry.circuit.as_ref().map(|c| c.runtime_idle());
                let _guard = entry.runtime.enter_foreground(runtime_idle);
                let start = Instant::now();
                let result = catch_unwind(AssertUnwindSafe(|| entry.turn()));
                let elapsed = start.elapsed();
                (result, elapsed, entry.stepped, entry.record_execution)
            };
            let elapsed_nanos = elapsed.as_nanos() as u64;
            if record_execution {
                entry
                    .execution_nanos
                    .fetch_add(elapsed_nanos, Ordering::Relaxed);
            }
            worker_exec_nanos.fetch_add(elapsed_nanos, Ordering::Relaxed);
            counters
                .execution_nanos
                .fetch_add(elapsed_nanos, Ordering::Relaxed);
            if stepped {
                counters.steps.fetch_add(1, Ordering::Relaxed);
            }
            match result {
                Ok(TurnResult::Continue) => {
                    entry.queued = Some(Instant::now());
                    ready.push_back(id);
                }
                Ok(TurnResult::Idle) => {}
                Ok(TurnResult::Remove) => {
                    entries.remove(&id);
                }
                Err(_) => {
                    entry.runtime.stop_pool();
                }
            }
        }
    }
    // Drop every graph on its owning thread before the shared merger executor exits.
    drop(entries);
    // Dropping queued constructors/reply senders releases callers waiting on initialization/removal.
}
