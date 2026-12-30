//! A circuit whose concurrent bootstrap waits for the test.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use feldera_adapterlib::bootstrap::{BootstrapInfo, ConcurrentRestoreOutcome};
use feldera_ir::LirCircuit;
use feldera_types::transaction::CommitProgressSummary;
use uuid::Uuid;

use crate::ControllerError;
use crate::engine::{
    CheckpointCommitter, CircuitDriver, CircuitFactory, EngineCircuit, Initiators,
    JsonProfileChunks, OpenTransaction, TransactionCommitMetadata,
};

/// Returns a factory of the circuit of `factory` whose concurrent bootstrap makes no progress
/// while `is_held`. The live circuit runs on.
pub(crate) fn hold_backfill(factory: CircuitFactory, is_held: Arc<AtomicBool>) -> CircuitFactory {
    Box::new(move |params| {
        let circuit = factory(params)?;
        Ok(EngineCircuit {
            driver: Box::new(HeldBackfill {
                engine: circuit.driver,
                is_held,
            }),
            ..circuit
        })
    })
}

/// The driver of a circuit of [`hold_backfill`]. Only
/// [`step_bootstrap_circuit`](CircuitDriver::step_bootstrap_circuit) differs from the engine's.
struct HeldBackfill {
    engine: Box<dyn CircuitDriver>,
    is_held: Arc<AtomicBool>,
}

impl CircuitDriver for HeldBackfill {
    fn step_bootstrap_circuit(&mut self) -> Result<bool, ControllerError> {
        if self.is_held.load(Ordering::Acquire) {
            return Ok(false);
        }
        self.engine.step_bootstrap_circuit()
    }

    fn transaction(
        &mut self,
        initiators: &Initiators,
        commit: Option<TransactionCommitMetadata>,
    ) -> Result<(), ControllerError> {
        self.engine.transaction(initiators, commit)
    }

    fn start_transaction(&mut self, initiators: &Initiators) -> Result<(), ControllerError> {
        self.engine.start_transaction(initiators)
    }

    fn start_commit_transaction(
        &mut self,
        commit: Option<TransactionCommitMetadata>,
    ) -> Result<(), ControllerError> {
        self.engine.start_commit_transaction(commit)
    }

    fn takes_commit_state(&self) -> bool {
        self.engine.takes_commit_state()
    }

    fn open_transaction(&self) -> Option<OpenTransaction> {
        self.engine.open_transaction()
    }

    fn resume(&mut self) -> Result<(), ControllerError> {
        self.engine.resume()
    }

    fn roll_back(&mut self) -> Result<(), ControllerError> {
        self.engine.roll_back()
    }

    fn step(&mut self, max_wait: Duration) -> Result<bool, ControllerError> {
        self.engine.step(max_wait)
    }

    fn commit_progress(&mut self) -> Result<CommitProgressSummary, ControllerError> {
        self.engine.commit_progress()
    }

    fn runtime_elapsed(&self) -> Duration {
        self.engine.runtime_elapsed()
    }

    fn prepare_checkpoint(
        &mut self,
        steps: u64,
        processed_records: u64,
        multihost_uuid: Option<Uuid>,
    ) -> Result<Box<dyn CheckpointCommitter>, ControllerError> {
        self.engine
            .prepare_checkpoint(steps, processed_records, multihost_uuid)
    }

    fn gc_checkpoint(
        &mut self,
        keep: HashSet<Uuid>,
        multihost: bool,
    ) -> Result<(), ControllerError> {
        self.engine.gc_checkpoint(keep, multihost)
    }

    fn gc_checkpoints_before(
        &mut self,
        keep: HashSet<Uuid>,
        uuid: Uuid,
    ) -> Result<(), ControllerError> {
        self.engine.gc_checkpoints_before(keep, uuid)
    }

    fn bootstrap_in_progress(&self) -> bool {
        self.engine.bootstrap_in_progress()
    }

    fn bootstrap_info(&self) -> Option<BootstrapInfo> {
        self.engine.bootstrap_info()
    }

    fn start_concurrent_bootstrap(
        &mut self,
        base: Uuid,
    ) -> Result<ConcurrentRestoreOutcome, ControllerError> {
        self.engine.start_concurrent_bootstrap(base)
    }

    fn sync_concurrent_bootstrap(&mut self) -> Result<(), ControllerError> {
        self.engine.sync_concurrent_bootstrap()
    }

    fn complete_concurrent_bootstrap(&mut self) -> Result<(), ControllerError> {
        self.engine.complete_concurrent_bootstrap()
    }

    fn destroy_bootstrap_circuit(&mut self) -> Result<(), ControllerError> {
        self.engine.destroy_bootstrap_circuit()
    }

    fn bootstrap_commit_progress(&mut self) -> Result<CommitProgressSummary, ControllerError> {
        self.engine.bootstrap_commit_progress()
    }

    fn lir(&mut self) -> Result<LirCircuit, ControllerError> {
        self.engine.lir()
    }

    fn json_profile(&mut self) -> Result<JsonProfileChunks, ControllerError> {
        self.engine.json_profile()
    }

    fn enable_cpu_profiler(&mut self) -> Result<(), ControllerError> {
        self.engine.enable_cpu_profiler()
    }

    fn set_auto_rebalance(&mut self, enable: bool) -> Result<(), ControllerError> {
        self.engine.set_auto_rebalance(enable)
    }

    fn rebalance(&mut self) -> Result<(), ControllerError> {
        self.engine.rebalance()
    }

    fn start_compaction(&mut self) -> Result<(), ControllerError> {
        self.engine.start_compaction()
    }

    fn inject_fatal_error(&mut self) -> Result<(), ControllerError> {
        self.engine.inject_fatal_error()
    }

    fn kill(self: Box<Self>) -> Result<(), ControllerError> {
        self.engine.kill()
    }
}
