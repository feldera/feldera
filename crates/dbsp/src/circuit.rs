//! Synchronous circuits over streams.
//!
//! A circuit consists of [operators](`operator_traits::Operator`) connected by
//! [streams](`circuit_builder::Stream`). At every clock cycle, each operator
//! consumes a single value from each of its input streams and emits a single
//! value to the output stream (except that nested circuits can execute multiple
//! operations for each outer clock tick).
//!
//! Use [`RootCircuit::build`] to create and populate an circuit that executes in
//! the calling thread, or [`Runtime::init_circuit`] to create a multi-circuit,
//! multi-worker threaded runtime.  These functions return a [`CircuitHandle`]
//! or [`DBSPHandle`], respectively, that control the circuits' execution,
//! plus, when used in the recommended way, additional input handles for
//! feeding data into the circuits and output handles for obtaining their
//! output.

mod dbsp_async_handle;
mod dbsp_handle;
mod runtime_pool;
pub use dbsp_async_handle::DBSPAsyncHandle;
pub use runtime_pool::{PoolConfig, PoolStats, RuntimePool};

pub(crate) mod runtime;

#[macro_use]
pub mod metadata;
pub mod bootstrap;
pub mod cache;
pub mod checkpointer;
pub mod circuit_builder;
mod fingerprinter;
pub mod metrics;
pub mod operator_traits;
pub mod schedule;
pub mod tokio;
pub mod trace;

#[cfg(test)]
mod replay_tests;

pub use bootstrap::ConcurrentRestoreOutcome;
pub use circuit_builder::{
    ChildCircuit, Circuit, CircuitBase, CircuitHandle, ElapsedTime, ExportId, ExportStream,
    FeedbackConnector, GlobalNodeId, NestedCircuit, NodeId, OwnershipPreference, RegionName,
    RootCircuit, Scope, Stream, ThreadCpuTime, WithClock,
};
pub use dbsp_handle::{
    CheckpointCommitter, CheckpointPublisher, CircuitConfig, CircuitStorageConfig, DBSPHandle,
    Host, Layout, LayoutError, Mode, StepSize, StorageCacheConfig, StorageConfig, StorageOptions,
    accumulator_merge_threshold_batches, adaptive_joins_enabled, balancer_balance_tax,
    balancer_key_distribution_refresh_threshold, balancer_min_absolute_improvement_threshold,
    balancer_min_relative_improvement_threshold, integral_merge_threshold_batches,
    lazy_input_map_key_block_bytes, lazy_input_map_keys_per_step, max_level0_batch_size_records,
    negative_weight_multiplier, splitter_output_chunk_size, splitter_output_first_chunk_size,
    top_level_negative_weight_fraction,
};
pub use runtime::{
    Consensus, Error as RuntimeError, LocalStore, LocalStoreMarker, Runtime, RuntimeGuard,
    RuntimeHandle, WeakRuntime, WorkerLocation, WorkerLocations,
};

pub use schedule::Error as SchedulerError;

#[cfg(test)]
pub(crate) use dbsp_handle::tests::mkconfig;
