//! Asynchronous handle to control a pooled single-worker DBSP circuit.

use super::dbsp_handle::WorkersCommitProgress;
use super::runtime::WorkerPanicInfo;
use super::runtime_pool::{Registration, unsupported};
use crate::circuit::metrics::{DBSP_STEP, DBSP_STEP_LATENCY_MICROSECONDS};
use crate::circuit::schedule::CommitProgress;
use crate::profile::{DbspProfile, HostProfile, WorkerProfile};
use crate::{Error as DbspError, Runtime, RuntimeError};
use crossbeam::channel::Sender;
use feldera_buffer_cache::ThreadType;
use feldera_ir::LirCircuit;
use feldera_types::circuit_profile::Graph;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::Result as ThreadResult;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

#[derive(Debug)]
pub(super) enum PoolCommand {
    Transaction,
    StartTransaction,
    CommitTransaction,
    Step,
    CommitProgress,
    EnableProfiler,
    RetrieveGraph,
    RetrieveProfile,
    GetLir,
    Rebalance,
    SetAutoRebalance(bool),
    StartCompaction,
    IsCompactionComplete,
}

#[derive(Debug)]
pub(super) enum PoolResponse {
    Unit,
    CommitComplete(bool),
    IsCompactionComplete(bool),
    CommitProgress(CommitProgress),
    Graph(Graph),
    Profile(WorkerProfile),
    Lir(LirCircuit),
}

/// A command paired with a per-command reply channel for [`DBSPAsyncHandle`].
///
/// Using a dedicated oneshot per command means dropping an in-flight future
/// simply discards its reply when the worker finishes, without blocking the
/// worker or leaving stale responses for subsequent commands.
pub(super) type PoolRequest = (
    PoolCommand,
    oneshot::Sender<Result<PoolResponse, DbspError>>,
);

/// An asynchronous handle to control a single-worker circuit hosted in a
/// [`RuntimePool`](crate::RuntimePool).
///
/// Created via [`RuntimePool::init_circuit`](crate::RuntimePool::init_circuit).
/// All command methods await worker completion without blocking the calling
/// thread, so one async task can drive many pooled circuits concurrently.
///
/// Dropping a command future leaves the submitted work running on the pool
/// worker; commands execute in FIFO order, and the dropped future's reply is
/// discarded cleanly.
#[derive(Debug)]
pub struct DBSPAsyncHandle {
    registration: Option<Registration>,
    command_sender: Option<Sender<PoolRequest>>,
    fingerprint: u64,
    main_transaction_start: Option<Instant>,
    /// Foreground execution time of this circuit, accumulated by the pool
    /// worker. Held here rather than reached through `runtime` so the value
    /// survives the handle being killed after an error.
    execution_nanos: Arc<AtomicU64>,
}

impl DBSPAsyncHandle {
    pub(super) fn new(
        registration: Registration,
        command_sender: Sender<PoolRequest>,
        fingerprint: u64,
        execution_nanos: Arc<AtomicU64>,
    ) -> Self {
        Self {
            registration: Some(registration),
            command_sender: Some(command_sender),
            fingerprint,
            main_transaction_start: None,
            execution_nanos,
        }
    }

    pub fn runtime(&self) -> &Runtime {
        self.registration.as_ref().unwrap().runtime()
    }

    pub fn fingerprint(&self) -> u64 {
        self.fingerprint
    }

    /// Returns the foreground execution time of this pooled circuit,
    /// multiplied by 2 to account for background merger work.
    ///
    /// Like [`DBSPHandle::runtime_elapsed`](crate::DBSPHandle::runtime_elapsed),
    /// which multiplies by the number of foreground and background threads,
    /// the factor of 2 charges one merger thread per foreground worker. Queue
    /// wait time is excluded.
    ///
    /// Note: this may be inaccurate. Merger threads are shared across the
    /// pool, so the merger share is an estimate, not measured merger time: it
    /// overstates it for circuits that merge little and understates it for
    /// circuits whose merges outrun their foreground work.
    pub fn runtime_elapsed(&self) -> Duration {
        Duration::from_nanos(self.execution_nanos.load(Ordering::Relaxed)) * 2
    }

    fn kill_inner(&mut self) -> ThreadResult<()> {
        self.command_sender = None;
        self.registration.take().unwrap().kill();
        Ok(())
    }

    fn kill_async(&mut self) {
        self.command_sender = None;
        if let Some(registration) = self.registration.take() {
            registration.kill_async();
        }
    }

    fn collect_panic_info(&self) -> Option<Vec<(usize, ThreadType, WorkerPanicInfo)>> {
        self.registration
            .as_ref()
            .map(|registration| registration.collect_panic_info())
    }

    fn channel_error(&self) -> DbspError {
        let panic_info = self.collect_panic_info().unwrap_or_default();
        if panic_info.is_empty() {
            DbspError::Runtime(RuntimeError::Terminated)
        } else {
            DbspError::Runtime(RuntimeError::WorkerPanic { panic_info })
        }
    }

    fn panicked(&self) -> bool {
        self.registration
            .as_ref()
            .is_some_and(|registration| registration.panicked())
    }

    async fn send_command(&mut self, command: PoolCommand) -> Result<PoolResponse, DbspError> {
        let Some(registration) = &self.registration else {
            return Err(DbspError::Runtime(RuntimeError::Terminated));
        };
        if registration.on_pool_thread() {
            return Err(unsupported(
                "submitting commands from a worker of the same pool",
            ));
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .command_sender
            .as_ref()
            .unwrap()
            .send((command, reply_tx))
            .is_err()
        {
            let error = self.channel_error();
            self.kill_async();
            return Err(error);
        }
        registration.wake();

        // A worker blocked on another circuit or a panicked merger thread may
        // never reply, so race the oneshot against panic and cancellation.
        let runtime = registration.runtime();
        let cancellation = runtime.cancellation_token();
        let panic = runtime.panic_token();

        let reply = tokio::select! {
            biased;
            res = reply_rx => Some(res),
            _ = panic.cancelled() => None,
            _ = cancellation.cancelled() => None,
        };

        if self.panicked() {
            let error = self.channel_error();
            self.kill_async();
            return Err(error);
        }

        match reply {
            Some(Ok(Ok(response))) => Ok(response),
            Some(Ok(Err(error))) => {
                self.kill_async();
                Err(error)
            }
            Some(Err(_)) | None => {
                let error = self.channel_error();
                self.kill_async();
                Err(error)
            }
        }
    }

    /// Start and commit a transaction without blocking the calling thread.
    pub async fn transaction(&mut self) -> Result<(), DbspError> {
        let start = Instant::now();
        let result = self.send_command(PoolCommand::Transaction).await;
        DBSP_STEP.fetch_add(1, Ordering::Relaxed);
        DBSP_STEP_LATENCY_MICROSECONDS
            .lock()
            .unwrap()
            .record_elapsed(start);
        result.map(|resp| {
            let PoolResponse::Unit = resp else {
                unreachable!("transaction returned a non-unit response");
            };
        })
    }

    /// Start a transaction without blocking the calling thread.
    pub async fn start_transaction(&mut self) -> Result<(), DbspError> {
        let start = Instant::now();
        let result = self.send_command(PoolCommand::StartTransaction).await;
        if result.is_ok() {
            self.main_transaction_start = Some(start);
        }
        result.map(|_| ())
    }

    /// Evaluate the circuit for a single step without blocking the calling
    /// thread.
    pub async fn step(&mut self) -> Result<bool, DbspError> {
        let PoolResponse::CommitComplete(commit_complete) =
            self.send_command(PoolCommand::Step).await?
        else {
            unreachable!("step returned a non-CommitComplete response");
        };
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
        self.send_command(PoolCommand::CommitTransaction)
            .await
            .map(|_| ())
    }

    /// Retrieve commit progress without blocking the calling thread.
    pub async fn commit_progress(&mut self) -> Result<WorkersCommitProgress, DbspError> {
        let PoolResponse::CommitProgress(worker_progress) =
            self.send_command(PoolCommand::CommitProgress).await?
        else {
            unreachable!("commit_progress returned an unexpected response");
        };
        let mut progress = WorkersCommitProgress::new();
        progress.insert(0, worker_progress);
        Ok(progress)
    }

    /// Enable CPU profiling without blocking the calling thread.
    pub async fn enable_cpu_profiler(&mut self) -> Result<(), DbspError> {
        self.send_command(PoolCommand::EnableProfiler)
            .await
            .map(|_| ())
    }

    /// Retrieve the circuit profile without blocking the calling thread.
    pub async fn retrieve_profile(&mut self) -> Result<DbspProfile, DbspError> {
        let PoolResponse::Profile(profile) =
            self.send_command(PoolCommand::RetrieveProfile).await?
        else {
            unreachable!("retrieve_profile returned an unexpected response");
        };
        let PoolResponse::Graph(graph) = self.send_command(PoolCommand::RetrieveGraph).await?
        else {
            unreachable!("retrieve_graph returned an unexpected response");
        };
        Ok(DbspProfile {
            hosts: vec![HostProfile::local(self.runtime().layout())],
            ..DbspProfile::new(vec![profile], Some(graph))
        })
    }

    /// Retrieve the circuit LIR without blocking the calling thread.
    pub async fn lir(&mut self) -> Result<LirCircuit, DbspError> {
        let PoolResponse::Lir(lir) = self.send_command(PoolCommand::GetLir).await? else {
            unreachable!("lir returned an unexpected response");
        };
        Ok(lir)
    }

    /// Start background compaction.
    pub async fn start_compaction(&mut self) -> Result<(), DbspError> {
        self.send_command(PoolCommand::StartCompaction)
            .await
            .map(|_| ())
    }

    /// Check whether background compaction has completed.
    pub async fn is_compaction_complete(&mut self) -> Result<bool, DbspError> {
        let PoolResponse::IsCompactionComplete(complete) =
            self.send_command(PoolCommand::IsCompactionComplete).await?
        else {
            unreachable!("is_compaction_complete returned an unexpected response");
        };
        Ok(complete)
    }

    /// Trigger a rebalance.
    pub async fn rebalance(&mut self) -> Result<(), DbspError> {
        self.send_command(PoolCommand::Rebalance).await.map(|_| ())
    }

    /// Enable or disable automatic rebalancing.
    pub async fn set_auto_rebalance(&mut self, enable: bool) -> Result<(), DbspError> {
        self.send_command(PoolCommand::SetAutoRebalance(enable))
            .await
            .map(|_| ())
    }

    /// Terminate the circuit and wait for its teardown to complete.
    pub fn kill(mut self) -> ThreadResult<()> {
        if self.registration.is_some() {
            self.kill_inner()
        } else {
            Ok(())
        }
    }
}

impl Drop for DBSPAsyncHandle {
    fn drop(&mut self) {
        if self.registration.is_some() {
            let _ = self.kill_inner();
        }
    }
}
