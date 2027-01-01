//! The engine that runs statically compiled DBSP circuits.

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crossbeam::sync::Parker;
use dbsp::circuit::metrics::{
    COMPACTION_STALL_TIME_NANOSECONDS, DBSP_OPERATOR_COMMIT_LATENCY_MICROSECONDS, DBSP_STEP,
    DBSP_STEP_LATENCY_MICROSECONDS, DUPLICATE_EXCHANGE_MESSAGES_RECEIVED,
    EXCHANGE_MESSAGES_RECEIVED, FILES_CREATED, FILES_DELETED, FILES_OPEN, FILES_SYNCED,
    TOTAL_LATE_RECORDS,
};
use dbsp::circuit::{CircuitConfig, Mode};
use dbsp::operator::communication::ExchangeTls;
use dbsp::profile::DbspProfile;
use dbsp::{DBSPHandle, Runtime, WeakRuntime};
use feldera_adapterlib::bootstrap::{BootstrapInfo, ConcurrentRestoreOutcome};
use feldera_adapterlib::catalog::CircuitCatalog;
use feldera_ir::LirCircuit;
use feldera_storage::StorageBackend;
use feldera_storage::error::StorageError;
use feldera_types::checkpoint::CheckpointMetadata;
use feldera_types::circuit_profile::ProfileChunks;
use feldera_types::config::PipelineConfig;
use feldera_types::memory_pressure::MemoryPressure;
use feldera_types::transaction::CommitProgressSummary;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::ControllerError;
use crate::bootstrap::{self, InputOperators};
use crate::catalog::{DISTRIBUTED_OUTPUT_STREAMS, OUTPUT_MAPPING, SPREAD_VIEW_INTEGRALS};
use crate::storage::{StaticStorage, publish_with_state};
use dbsp::Error as DbspError;
use dbsp_connectors::engine::{
    Checkpoint, CheckpointCommitter, CheckpointPublisher, CircuitDriver, CircuitFactory,
    CircuitParams, Engine, EngineCircuit, EngineMetrics, EngineRuntime, Initiators,
    JsonProfileChunks, OpenStorageFn, PipelineStorage, ProgramLoader, RuntimeGauges,
    TransactionCommitMetadata,
};

/// Builds the circuit of a pipeline that the SQL compiler compiled, from dbsp's configuration,
/// and returns dbsp's handle to it with its catalog.
pub type StaticCircuitFactory = Box<
    dyn FnOnce(CircuitConfig) -> Result<(DBSPHandle, Box<dyn CircuitCatalog>), ControllerError>
        + Send
        + 'static,
>;

/// The engine of a pipeline that the SQL compiler compiled to Rust.
pub struct StaticEngine {
    /// The pipeline's circuit, until the server takes its factory.
    circuit: Mutex<Option<StaticCircuitFactory>>,
}

impl StaticEngine {
    /// Returns the engine of the pipeline whose circuit `circuit` builds.
    ///
    /// # Arguments
    ///
    /// * `circuit` - builds the circuit from dbsp's configuration; the generated `main`
    ///   passes it to `server_main`.
    pub fn new(circuit: StaticCircuitFactory) -> Self {
        Self {
            circuit: Mutex::new(Some(circuit)),
        }
    }
}

/// The static engine takes no command-line arguments of its own.
#[derive(clap::Args, Clone, Debug, Default)]
pub struct StaticEngineArgs {}

impl Engine for StaticEngine {
    type Args = StaticEngineArgs;

    fn circuit_factory(
        &self,
        _config: &PipelineConfig,
        _args: &Self::Args,
    ) -> Result<CircuitFactory, ControllerError> {
        let circuit = self.circuit.lock().unwrap().take().ok_or_else(|| {
            ControllerError::not_supported(
                "the static engine builds the circuit of a pipeline only once",
            )
        })?;
        Ok(static_circuit_factory(circuit))
    }

    fn open_storage(
        &self,
        config: &PipelineConfig,
    ) -> Result<Option<Arc<dyn PipelineStorage>>, ControllerError> {
        static_open_storage()(config)
    }

    /// The circuit is compiled into the binary, so the engine cannot load another program.
    fn program_loader(&self, _args: &Self::Args) -> Option<Box<dyn ProgramLoader>> {
        None
    }
}

/// Lets [static_circuit_factory] build only one circuit at a time; see there.
static CIRCUIT_BUILD: Mutex<()> = Mutex::new(());

/// Returns the circuit factory that builds the circuit of `circuit` with dbsp.
///
/// The factory configures dbsp from the controller's parameters, as a persistent circuit that
/// takes no input during a commit, and wraps dbsp's handle and runtime in the engine traits.
///
/// # Arguments
///
/// * `circuit` - builds the circuit from dbsp's configuration.
///
/// # Returns
///
/// The factory, which records the output assignment of a multihost pipeline where the
/// catalog of the circuit reads it.
pub fn static_circuit_factory(circuit: StaticCircuitFactory) -> CircuitFactory {
    Box::new(move |params: CircuitParams| {
        let CircuitParams {
            layout,
            output_assignment,
            distributed_output_streams,
            spread_view_integrals,
            storage,
            init_checkpoint,
            defer_restore,
            max_rss_bytes,
            reserved_memory_bytes,
            pin_cpus,
            dev_tweaks,
            exchange_tls,
            exchange_uuid,
            exchange_listener,
            // The static engine returns each of its errors from a call of the driver.
            failure_reporter: _,
        } = params;
        let storage = storage.as_deref().map(|storage| {
            storage
                .as_any()
                .downcast_ref::<StaticStorage>()
                .expect("the static engine runs only on the storage that it opens")
        });
        // The catalog reads these globals while `circuit` builds the circuit, so hold
        // `CIRCUIT_BUILD` until then: a process that builds several circuits at once, as
        // tests do, must not build one with another's settings.
        let _build = CIRCUIT_BUILD
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        *OUTPUT_MAPPING.lock().unwrap() = output_assignment;
        *DISTRIBUTED_OUTPUT_STREAMS.lock().unwrap() = distributed_output_streams;
        SPREAD_VIEW_INTEGRALS.store(spread_view_integrals, Ordering::Relaxed);
        let config = CircuitConfig::from(layout)
            .with_max_rss_bytes(max_rss_bytes)
            .with_reserved_memory_bytes(reserved_memory_bytes)
            .with_pin_cpus(pin_cpus)
            .with_storage(
                storage.map(|storage| storage.circuit_config(init_checkpoint, defer_restore)),
            )
            .with_mode(Mode::Persistent)
            .with_dev_tweaks(dev_tweaks)
            .with_allow_input_during_commit(false)
            .with_exchange_uuid(exchange_uuid)
            .with_exchange_tls(exchange_tls.map(|tls| ExchangeTls {
                client: tls.client,
                server: tls.server,
            }));
        let config = match exchange_listener {
            Some(listener) => {
                config.with_exchange_listener(listener.try_clone().map_err(|error| {
                    ControllerError::io_error("cloning the exchange socket", error)
                })?)
            }
            None => config,
        };
        let (handle, catalog) = circuit(config)?;
        let inputs = InputOperators::new(catalog.as_ref());
        let runtime = Arc::new(StaticRuntime::new(handle.runtime()));
        Ok(EngineCircuit {
            driver: Box::new(StaticCircuitDriver {
                handle,
                inputs,
                backend: storage.map(|storage| storage.backend().clone()),
            }),
            runtime,
            catalog,
        })
    })
}

/// Returns the function that opens the static engine's storage, which the engine's
/// [`Engine::open_storage`] calls.
pub fn static_open_storage() -> OpenStorageFn {
    Arc::new(|config| {
        Ok(StaticStorage::open(config)?.map(|storage| storage as Arc<dyn PipelineStorage>))
    })
}

/// dbsp's handle to a circuit, with the input operators that its bootstrap info names.
struct StaticCircuitDriver {
    handle: DBSPHandle,
    inputs: InputOperators,

    /// The storage backend that the circuit's checkpoints go to, if the pipeline has storage.
    backend: Option<Arc<dyn StorageBackend>>,
}

impl CircuitDriver for StaticCircuitDriver {
    /// The static engine resumes no transaction, so it ignores `initiators`, and it takes no
    /// commit state, so `commit` is `None`.
    fn transaction(
        &mut self,
        _initiators: &Initiators,
        _commit: Option<TransactionCommitMetadata>,
    ) -> Result<(), ControllerError> {
        self.handle
            .transaction()
            .map_err(ControllerError::dbsp_error)
    }

    /// The static engine resumes no transaction, so it ignores `initiators`.
    fn start_transaction(&mut self, _initiators: &Initiators) -> Result<(), ControllerError> {
        self.handle
            .start_transaction()
            .map_err(ControllerError::dbsp_error)
    }

    /// The static engine takes no commit state, so `commit` is `None`.
    fn start_commit_transaction(
        &mut self,
        _commit: Option<TransactionCommitMetadata>,
    ) -> Result<(), ControllerError> {
        self.handle
            .start_commit_transaction()
            .map_err(ControllerError::dbsp_error)
    }

    /// A dbsp step blocks until it ends, so this ignores `max_wait`.
    fn step(&mut self, _max_wait: Duration) -> Result<bool, ControllerError> {
        self.handle.step().map_err(ControllerError::dbsp_error)
    }

    fn commit_progress(&mut self) -> Result<CommitProgressSummary, ControllerError> {
        self.handle
            .commit_progress()
            .map(|progress| progress.summary())
            .map_err(ControllerError::dbsp_error)
    }

    fn runtime_elapsed(&self) -> Duration {
        self.handle.runtime_elapsed()
    }

    fn prepare_checkpoint(
        &mut self,
        steps: u64,
        processed_records: u64,
        multihost_uuid: Option<Uuid>,
    ) -> Result<Box<dyn CheckpointCommitter>, ControllerError> {
        let committer = self
            .handle
            .checkpoint()
            .with_steps(steps)
            .with_processed_records(processed_records)
            .with_multihost_uuid(multihost_uuid)
            .prepare()
            .map_err(ControllerError::dbsp_error)?;
        // dbsp prepares a checkpoint only with storage, so this does not fail.
        let backend = self.backend.clone().ok_or_else(|| {
            ControllerError::dbsp_error(DbspError::Storage(StorageError::StorageDisabled))
        })?;
        Ok(Box::new(StaticCheckpointCommitter { committer, backend }))
    }

    fn gc_checkpoint(
        &mut self,
        keep: HashSet<Uuid>,
        multihost: bool,
    ) -> Result<(), ControllerError> {
        self.handle
            .gc_checkpoint(keep, multihost)
            .map(|_| ())
            .map_err(ControllerError::dbsp_error)
    }

    fn gc_checkpoints_before(
        &mut self,
        keep: HashSet<Uuid>,
        uuid: Uuid,
    ) -> Result<(), ControllerError> {
        self.handle
            .gc_checkpoints_before(keep, uuid)
            .map(|_| ())
            .map_err(ControllerError::dbsp_error)
    }

    fn bootstrap_in_progress(&self) -> bool {
        self.handle.bootstrap_in_progress()
    }

    fn bootstrap_info(&self) -> Option<BootstrapInfo> {
        bootstrap::bootstrap_info(&self.handle, &self.inputs)
    }

    fn start_concurrent_bootstrap(
        &mut self,
        base: Uuid,
    ) -> Result<ConcurrentRestoreOutcome, ControllerError> {
        let outcome = self
            .handle
            .start_concurrent_bootstrap(base.to_string().into())
            .map_err(ControllerError::dbsp_error)?;
        Ok(bootstrap::concurrent_restore_outcome(outcome, &self.inputs))
    }

    fn step_bootstrap_circuit(&mut self) -> Result<bool, ControllerError> {
        self.handle
            .step_bootstrap_circuit()
            .map_err(ControllerError::dbsp_error)
    }

    fn sync_concurrent_bootstrap(&mut self) -> Result<(), ControllerError> {
        self.handle
            .sync_concurrent_bootstrap()
            .map_err(ControllerError::dbsp_error)
    }

    fn complete_concurrent_bootstrap(&mut self) -> Result<(), ControllerError> {
        self.handle
            .complete_concurrent_bootstrap()
            .map_err(ControllerError::dbsp_error)
    }

    fn destroy_bootstrap_circuit(&mut self) -> Result<(), ControllerError> {
        self.handle
            .destroy_bootstrap_circuit()
            .map_err(ControllerError::dbsp_error)
    }

    fn bootstrap_commit_progress(&mut self) -> Result<CommitProgressSummary, ControllerError> {
        self.handle
            .bootstrap_commit_progress()
            .map(|progress| progress.summary())
            .map_err(ControllerError::dbsp_error)
    }

    fn lir(&mut self) -> Result<LirCircuit, ControllerError> {
        self.handle.lir().map_err(ControllerError::dbsp_error)
    }

    fn json_profile(&mut self) -> Result<JsonProfileChunks, ControllerError> {
        let profile = self
            .handle
            .retrieve_profile()
            .map_err(ControllerError::dbsp_error)?;
        let DbspProfile {
            metrics,
            worker_profiles,
            hosts,
            graph,
        } = profile;
        Ok(Box::new(ProfileChunks::new(
            metrics,
            worker_profiles,
            hosts,
            graph,
        )))
    }

    fn enable_cpu_profiler(&mut self) -> Result<(), ControllerError> {
        self.handle
            .enable_cpu_profiler()
            .map_err(ControllerError::dbsp_error)
    }

    fn set_auto_rebalance(&mut self, enable: bool) -> Result<(), ControllerError> {
        self.handle
            .set_auto_rebalance(enable)
            .map_err(ControllerError::dbsp_error)
    }

    fn rebalance(&mut self) -> Result<(), ControllerError> {
        self.handle.rebalance().map_err(ControllerError::dbsp_error)
    }

    fn start_compaction(&mut self) -> Result<(), ControllerError> {
        self.handle
            .start_compaction()
            .map_err(ControllerError::dbsp_error)
    }

    #[cfg(feature = "testing")]
    fn inject_fatal_error(&mut self) -> Result<(), ControllerError> {
        self.handle
            .inject_fatal_error()
            .map_err(ControllerError::dbsp_error)
    }

    fn kill(self: Box<Self>) -> Result<(), ControllerError> {
        self.handle
            .kill()
            .map_err(|_| ControllerError::dbsp_panic())
    }
}

/// A checkpoint that dbsp prepared, in the storage backend `backend`.
struct StaticCheckpointCommitter {
    committer: dbsp::circuit::CheckpointCommitter,
    backend: Arc<dyn StorageBackend>,
}

impl CheckpointCommitter for StaticCheckpointCommitter {
    fn commit(self: Box<Self>) -> Result<Box<dyn CheckpointPublisher>, ControllerError> {
        let publisher = self
            .committer
            .commit()
            .map_err(ControllerError::dbsp_error)?;
        Ok(Box::new(StaticCheckpointPublisher {
            publisher,
            backend: self.backend,
        }))
    }
}

/// A checkpoint that dbsp committed, in the storage backend `backend`.
struct StaticCheckpointPublisher {
    publisher: dbsp::circuit::CheckpointPublisher,
    backend: Arc<dyn StorageBackend>,
}

impl CheckpointPublisher for StaticCheckpointPublisher {
    fn metadata(&self) -> &CheckpointMetadata {
        self.publisher.metadata()
    }

    fn publish(self: Box<Self>, state: &Checkpoint) -> Result<CheckpointMetadata, ControllerError> {
        let Self { publisher, backend } = *self;
        let uuid = publisher.metadata().uuid;
        publish_with_state(&*backend, state, uuid, || {
            publisher.publish().map_err(ControllerError::dbsp_error)
        })
    }
}

/// dbsp's runtime, held weakly, so that it goes away when its threads end.
struct StaticRuntime {
    runtime: WeakRuntime,
    shutdown: CancellationToken,
}

impl StaticRuntime {
    fn new(runtime: &Runtime) -> Self {
        Self {
            runtime: runtime.downgrade(),
            shutdown: runtime.cancellation_token(),
        }
    }
}

impl EngineRuntime for StaticRuntime {
    fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    /// The thread runs inside the runtime, so that it can use the runtime's storage.
    fn spawn_aux_thread(
        &self,
        name: &str,
        parker: Parker,
        f: Box<dyn FnOnce(Parker) + Send>,
    ) -> Result<(), ControllerError> {
        // The runtime ends when another connector fails to start while this one starts.
        self.runtime
            .upgrade()
            .ok_or(ControllerError::ControllerExit)?
            .spawn_aux_thread(name, parker, f)
            .map_err(|_| ControllerError::ControllerExit)
    }

    fn memory_pressure(&self) -> Option<(MemoryPressure, u64)> {
        self.runtime.upgrade().map(|runtime| {
            (
                runtime.current_memory_pressure(),
                runtime.memory_pressure_epoch(),
            )
        })
    }

    fn set_memory_limit(&self, max_rss: Option<u64>, container_limit: Option<u64>) {
        if let Some(runtime) = self.runtime.upgrade() {
            runtime.set_memory_limit(max_rss, container_limit);
        }
    }

    fn metrics(&self) -> EngineMetrics {
        EngineMetrics {
            late_records: TOTAL_LATE_RECORDS.load(Ordering::Relaxed),
            compaction_stall_nanoseconds: COMPACTION_STALL_TIME_NANOSECONDS.load(Ordering::Relaxed),
            files_created: FILES_CREATED.load(Ordering::Relaxed),
            files_deleted: FILES_DELETED.load(Ordering::Relaxed),
            files_synced: FILES_SYNCED.load(Ordering::Relaxed),
            files_open: FILES_OPEN.load(Ordering::Relaxed),
            steps: DBSP_STEP.load(Ordering::Relaxed),
            step_latency_microseconds: DBSP_STEP_LATENCY_MICROSECONDS.lock().unwrap().snapshot(),
            operator_checkpoint_latency_microseconds: DBSP_OPERATOR_COMMIT_LATENCY_MICROSECONDS
                .snapshot(),
            exchange_messages_received: EXCHANGE_MESSAGES_RECEIVED.load(Ordering::Relaxed) as u64,
            duplicate_exchange_messages_received: DUPLICATE_EXCHANGE_MESSAGES_RECEIVED
                .load(Ordering::Relaxed) as u64,
            runtime: self.runtime.upgrade().map(|runtime| {
                let (cache_used_bytes, cache_limit_bytes) = runtime.cache_occupancy();
                RuntimeGauges {
                    cache_used_bytes,
                    cache_limit_bytes,
                    fbuf_slabs: runtime.fbuf_slabs_stats(),
                    max_rss_bytes: runtime.max_rss_bytes(),
                    memory_pressure: runtime.current_memory_pressure(),
                    memory_pressure_epoch: runtime.memory_pressure_epoch(),
                    bloom_filter_max_modules: runtime.bloom_filter_max_modules(),
                    bloom_filter_memory_bytes: runtime.bloom_filter_memory_bytes(),
                    bloom_filter_storage_bytes: runtime.bloom_filter_storage_bytes(),
                }
            }),
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use crossbeam::sync::Parker;
    use dbsp::Runtime;
    use dbsp::profile::{DbspProfile, HostProfile, WorkerProfile};
    use dbsp_connectors::engine::{Engine, EngineRuntime};

    use super::{StaticEngine, StaticEngineArgs, StaticRuntime};
    use crate::ControllerError;
    use feldera_types::circuit_profile::ProfileChunks;

    /// An output connector that finishes its start after the runtime terminated (because
    /// another connector failed to start) gets an error, not a panic (issue #8149). This
    /// holds both after the runtime is gone and while it is still alive but killed.
    #[test]
    fn spawn_aux_thread_after_termination_is_an_error() {
        for keep_alive in [false, true] {
            let handle = Runtime::run(1, |_parker| {}).unwrap();
            let runtime = StaticRuntime::new(handle.runtime());
            let _alive = keep_alive.then(|| handle.runtime().clone());
            handle.kill().unwrap();

            let ran = Arc::new(AtomicBool::new(false));
            let result = runtime.spawn_aux_thread(
                "test-output",
                Parker::new(),
                Box::new({
                    let ran = ran.clone();
                    move |_parker| ran.store(true, Ordering::Relaxed)
                }),
            );
            assert!(
                matches!(result, Err(ControllerError::ControllerExit)),
                "keep_alive={keep_alive}"
            );
            assert!(!ran.load(Ordering::Relaxed), "keep_alive={keep_alive}");
        }
    }

    /// The circuit is compiled into the binary, so the engine has no program loader, and
    /// its server refuses `--enable-program-load`.
    #[test]
    fn the_static_engine_cannot_load_programs() {
        let engine = StaticEngine::new(Box::new(|_| {
            unreachable!("the test never builds the circuit")
        }));
        assert!(
            engine
                .program_loader(&StaticEngineArgs::default())
                .is_none()
        );
    }

    /// The chunks concatenate to exactly `DbspProfile::as_json`, one chunk per worker plus the
    /// closing one.
    #[test]
    fn json_profile_chunks_concatenate_to_as_json() {
        for workers in [0, 1, 3] {
            let profile = DbspProfile {
                hosts: vec![HostProfile {
                    workers: 0..workers,
                    ..HostProfile::default()
                }],
                ..DbspProfile::new(vec![WorkerProfile::default(); workers], None)
            };
            let expected = profile.as_json();
            let DbspProfile {
                metrics,
                worker_profiles,
                hosts,
                graph,
            } = profile;
            let chunks: Vec<Vec<u8>> = ProfileChunks::new(metrics, worker_profiles, hosts, graph)
                .collect::<Result<_, _>>()
                .unwrap();
            let expected_chunks = if workers == 0 { 1 } else { workers + 1 };
            assert_eq!(chunks.len(), expected_chunks);
            assert_eq!(chunks.concat(), expected.as_bytes());
        }
    }
}
