//! Asynchronous handle to control a DBSP circuit without blocking the calling
//! thread.

use super::dbsp_handle::{Command, Response, WorkersCommitProgress};
use super::runtime::{RuntimeHandle, WorkerPanicInfo};
use super::runtime_pool::unsupported;
use crate::circuit::metrics::{DBSP_STEP, DBSP_STEP_LATENCY_MICROSECONDS};
use crate::profile::{DbspProfile, HostProfile};
use crate::{Error as DbspError, Runtime, RuntimeError};
use crossbeam::channel::Sender;
use feldera_buffer_cache::ThreadType;
use feldera_ir::LirCircuit;
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use std::sync::atomic::Ordering;
use std::thread::Result as ThreadResult;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

/// A command paired with a per-command reply channel for [`AsyncDBSPHandle`].
///
/// Using a dedicated oneshot per command means dropping an in-flight future
/// simply discards its reply when the worker finishes, without blocking the
/// worker or leaving stale responses for subsequent commands.
pub(super) type AsyncCommand = (Command, oneshot::Sender<Result<Response, DbspError>>);

/// An asynchronous handle to control the execution of a DBSP circuit.
///
/// Created via [`Runtime::init_circuit_async`]. All command methods await worker
/// completion without blocking the calling thread, so one async task can drive
/// many pooled or dedicated circuits concurrently.
///
/// Dropping a command future leaves the submitted work running on the worker;
/// commands execute in FIFO order on each worker, and the dropped future's
/// reply is discarded cleanly.
#[derive(Debug)]
pub struct AsyncDBSPHandle {
    runtime: Option<RuntimeHandle>,
    command_senders: Vec<Sender<AsyncCommand>>,
    fingerprint: u64,
    runtime_elapsed: Duration,
    main_transaction_start: Option<Instant>,
}

impl AsyncDBSPHandle {
    pub(super) fn new(
        runtime: RuntimeHandle,
        command_senders: Vec<Sender<AsyncCommand>>,
        fingerprint: u64,
    ) -> Self {
        Self {
            runtime: Some(runtime),
            command_senders,
            fingerprint,
            runtime_elapsed: Duration::ZERO,
            main_transaction_start: None,
        }
    }

    pub fn runtime(&self) -> &Runtime {
        self.runtime.as_ref().unwrap().runtime()
    }

    pub fn fingerprint(&self) -> u64 {
        self.fingerprint
    }

    /// Returns the accumulated foreground execution time for a pooled circuit,
    /// or wall-clock step time multiplied by thread count for a dedicated
    /// circuit.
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

    fn kill_inner(&mut self) -> ThreadResult<()> {
        self.command_senders.clear();
        self.runtime.take().unwrap().kill()
    }

    fn kill_async(&mut self) {
        self.command_senders.clear();
        if let Some(runtime) = self.runtime.take() {
            runtime.kill_async();
        }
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

    async fn broadcast_command<F>(
        &mut self,
        command: Command,
        mut handler: F,
    ) -> Result<(), DbspError>
    where
        F: FnMut(usize, Response),
    {
        if let Some(handle) = &self.runtime
            && handle.runtime().on_own_pool_thread()
        {
            return Err(unsupported(
                "submitting commands from a worker of the same pool",
            ));
        }
        if self.runtime.is_none() {
            return Err(DbspError::Runtime(RuntimeError::Terminated));
        }

        let error_is_fatal = command.error_is_fatal();
        let mut pending = FuturesUnordered::new();
        for (worker, sender) in self.command_senders.iter().enumerate() {
            let (reply_tx, reply_rx) = oneshot::channel();
            if sender.send((command.clone(), reply_tx)).is_err() {
                let error = self.channel_error();
                self.kill_async();
                return Err(error);
            }
            self.runtime.as_ref().unwrap().unpark_worker(worker);
            pending.push(async move { (worker, reply_rx.await) });
        }

        // A worker blocked on an exchange or a panicked merger thread may never
        // reply, so race worker replies against panic and cancellation tokens.
        let runtime = self.runtime.as_ref().unwrap().runtime();
        let cancellation = runtime.cancellation_token();
        let panic = runtime.panic_token();

        let mut non_fatal_error = None;
        while !pending.is_empty() {
            let next = tokio::select! {
                biased;
                Some(item) = pending.next() => Some(item),
                _ = panic.cancelled() => None,
                _ = cancellation.cancelled() => None,
            };

            match next {
                None => {
                    let panic_info = self.collect_panic_info().unwrap_or_default();
                    let error = DbspError::Runtime(if panic_info.is_empty() {
                        RuntimeError::Terminated
                    } else {
                        RuntimeError::WorkerPanic { panic_info }
                    });
                    self.kill_async();
                    return Err(error);
                }
                Some((_, Err(_))) => {
                    let error = self.channel_error();
                    self.kill_async();
                    return Err(error);
                }
                Some((_, Ok(Err(error)))) if error_is_fatal => {
                    self.kill_async();
                    return Err(error);
                }
                Some((_, Ok(Err(error)))) => {
                    non_fatal_error.get_or_insert(error);
                }
                Some((worker, Ok(Ok(response)))) => handler(worker, response),
            }
        }

        if self.panicked() {
            let error = self.channel_error();
            self.kill_async();
            return Err(error);
        }

        non_fatal_error.map_or(Ok(()), Err)
    }

    fn record_dedicated_elapsed(&mut self, start: Instant) {
        if let Some(handle) = &self.runtime
            && handle.pooled_execution_elapsed().is_none()
        {
            self.runtime_elapsed +=
                start.elapsed() * handle.runtime().layout().local_workers().len() as u32 * 2;
        }
    }

    /// Start and commit a transaction without blocking the calling thread.
    pub async fn transaction(&mut self) -> Result<(), DbspError> {
        let start = Instant::now();
        let result = self
            .broadcast_command(Command::Transaction, |_, resp| {
                let Response::Unit = resp else {
                    unreachable!("transaction returned a non-unit response");
                };
            })
            .await;
        DBSP_STEP.fetch_add(1, Ordering::Relaxed);
        DBSP_STEP_LATENCY_MICROSECONDS
            .lock()
            .unwrap()
            .record_elapsed(start);
        self.record_dedicated_elapsed(start);
        result
    }

    /// Start a transaction without blocking the calling thread.
    pub async fn start_transaction(&mut self) -> Result<(), DbspError> {
        let start = Instant::now();
        let result = self
            .broadcast_command(Command::StartTransaction, |_, _| {})
            .await;
        self.record_dedicated_elapsed(start);
        if result.is_ok() {
            self.main_transaction_start = Some(start);
        }
        result
    }

    /// Evaluate the circuit for a single step without blocking the calling
    /// thread.
    pub async fn step(&mut self) -> Result<bool, DbspError> {
        let start = Instant::now();
        let mut commit_complete = Vec::with_capacity(self.command_senders.len());
        let result = self
            .broadcast_command(Command::Step, |_worker, response| {
                let Response::CommitComplete(complete) = response else {
                    panic!("Expected CommitComplete response, got {response:?}");
                };
                commit_complete.push(complete);
            })
            .await;
        self.record_dedicated_elapsed(start);
        result?;

        let commit_complete = commit_complete.into_iter().any(|complete| complete);
        if commit_complete && let Some(tx_start) = self.main_transaction_start.take() {
            DBSP_STEP.fetch_add(1, Ordering::Relaxed);
            DBSP_STEP_LATENCY_MICROSECONDS
                .lock()
                .unwrap()
                .record_elapsed(tx_start);
        }
        Ok(commit_complete)
    }

    /// Start committing the current transaction without blocking the calling
    /// thread.
    pub async fn start_commit_transaction(&mut self) -> Result<(), DbspError> {
        let start = Instant::now();
        let result = self
            .broadcast_command(Command::CommitTransaction, |_, _| {})
            .await;
        self.record_dedicated_elapsed(start);
        result
    }

    /// Retrieve commit progress from all workers without blocking the calling
    /// thread.
    pub async fn commit_progress(&mut self) -> Result<WorkersCommitProgress, DbspError> {
        let mut progress = WorkersCommitProgress::new();
        self.broadcast_command(Command::CommitProgress, |worker, response| {
            let Response::CommitProgress(worker_progress) = response else {
                panic!("Expected CommitProgress response, got {response:?}");
            };
            progress.insert(worker as u16, worker_progress);
        })
        .await?;
        Ok(progress)
    }

    /// Enable CPU profiling on all workers without blocking the calling thread.
    pub async fn enable_cpu_profiler(&mut self) -> Result<(), DbspError> {
        self.broadcast_command(Command::EnableProfiler, |_, _| {})
            .await
    }

    /// Retrieve the circuit profile without blocking the calling thread.
    pub async fn retrieve_profile(&mut self) -> Result<DbspProfile, DbspError> {
        let mut profiles = vec![Default::default(); self.command_senders.len()];
        let mut graphs = vec![Default::default(); self.command_senders.len()];

        self.broadcast_command(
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

        self.broadcast_command(Command::RetrieveGraph, |worker, resp| {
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

    /// Retrieve the circuit LIR without blocking the calling thread.
    pub async fn lir(&mut self) -> Result<LirCircuit, DbspError> {
        let mut lirs = vec![Default::default(); self.command_senders.len()];
        self.broadcast_command(Command::GetLir, |worker, resp| {
            if let Response::Lir(lir) = resp {
                lirs[worker] = lir;
            }
        })
        .await?;
        Ok(lirs.pop().unwrap())
    }

    /// Start background compaction on all workers.
    pub async fn start_compaction(&mut self) -> Result<(), DbspError> {
        self.broadcast_command(Command::StartCompaction, |_, _| {})
            .await
    }

    /// Check whether compaction has completed on all workers.
    pub async fn is_compaction_complete(&mut self) -> Result<bool, DbspError> {
        let mut complete = true;
        self.broadcast_command(Command::IsCompactionComplete, |_, resp| {
            let Response::IsCompactionComplete(worker_complete) = resp else {
                panic!("Expected IsCompactionComplete response, got {resp:?}");
            };
            complete &= worker_complete;
        })
        .await?;
        Ok(complete)
    }

    /// Trigger a rebalance on all workers.
    pub async fn rebalance(&mut self) -> Result<(), DbspError> {
        self.broadcast_command(Command::Rebalance, |_, _| {}).await
    }

    /// Enable or disable automatic rebalancing.
    pub async fn set_auto_rebalance(&mut self, enable: bool) -> Result<(), DbspError> {
        self.broadcast_command(Command::SetAutoRebalance(enable), |_, _| {})
            .await
    }

    /// Terminate the circuit and wait for its teardown to complete.
    pub fn kill(mut self) -> ThreadResult<()> {
        if self.runtime.is_some() {
            self.kill_inner()
        } else {
            Ok(())
        }
    }
}

impl Drop for AsyncDBSPHandle {
    fn drop(&mut self) {
        if self.runtime.is_some() {
            let _ = self.kill_inner();
        }
    }
}
