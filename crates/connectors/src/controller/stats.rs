//! Controller statistics used for reporting and flow control.
//!
//! # Design
//!
//! We use a lock-free design to avoid blocking the datapath.  All
//! performance counters are implemented as atomics.  However, updates
//! across multiple counters are not atomic.  More importantly, performance
//! counters can be slightly out of sync with the actual state of the
//! pipeline.  Such discrepancies are bounded and do _not_ accumulate
//! over time.
//!
//! # Example
//!
//! Consider the following interleaving of three threads: transport
//! endpoint 1, transport endpoint 2, and circuit thread:
// The quotes below are needed because of
// https://github.com/rust-lang/rustfmt/issues/4210
//! ```text
//! | Thread        | Action                              | `buffered_input_records` | actual # of buffered records |
//! | ------------- | ----------------------------------- | :----------------------: | :--------------------------: |
//! | 1. endpoint 1 | enqueues 10 records                 |            10            |              10              |
//! | 2. circuit:   | `ControllerStatus::consume_counters`|             0            |              10              |
//! | 3. endpoint 2 | enqueue 10 records                  |            10            |              20              |
//! | 4. circuit    | circuit.step()                      |            10            |              0               |
//! ```
//!
//! Here endpoint 2 buffers additional records after the
//! `ControllerStatus::buffered_input_records` counter is reset to zero.  As a
//! result, all 20 records enqueued by both endpoints are processed
//! by the circuit, but the counter shows that 10 records are still
//! pending.

use super::{EndpointId, InputEndpointConfig, OutputEndpointConfig};
use crate::{
    PipelineState,
    controller::{
        TransactionInfo, TransactionState,
        checkpoint::{CheckpointInputEndpointMetrics, CheckpointOutputEndpointMetrics},
        journal::{InputChecksums, InputLog},
    },
    util::{truncate_ellipse_middle, truncate_ellipse_middle_to_fit},
};
use anyhow::Error as AnyError;
use anyhow::anyhow;
use atomic::Atomic;
use base64::{Engine, prelude::BASE64_URL_SAFE_NO_PAD};
use cpu_time::ProcessTime;
use crossbeam::sync::Unparker;
use feldera_adapterlib::{
    errors::journal::ControllerError,
    format::{BufferSize, ErrorWithUserData, ParseError, find_first_error_with_user_data},
    metrics::ConnectorMetrics,
    preprocess::PreprocessorWatchdog,
    transport::{InputReader, Resume, Step, Watermark},
    utils::truncate_with_ellipsis,
};
use feldera_observability::system::process_rss_bytes;
use feldera_samply::Event;
use feldera_storage::disk::DiskUsage;
use feldera_storage::histogram::SlidingHistogram;
use feldera_types::credential_scrub::redact_connection_credentials;
use feldera_types::secret_redaction::{SecretRedactor, secret_redactor};
use feldera_types::{
    adapter_stats::{
        CircuitInputWatermark, CompletedWatermark, ConnectorError, ConnectorHealth,
        ConnectorHealthStatus, ExternalInputEndpointMetrics, ExternalInputEndpointStatus,
        ExternalOutputEndpointMetrics, ExternalOutputEndpointStatus, INVALID_FRAGMENT_MARKER,
        ShortEndpointConfig,
    },
    checkpoint::CheckpointActivity,
    config::{FtModel, PipelineConfig},
    coordination::{Completion, StepInputs},
    memory_pressure::MemoryPressure,
    suspend::{PermanentSuspendError, SuspendError},
    time_series::SampleStatistics,
    transaction::{CommitProgressSummary, ConcurrentBootstrapPhase},
};
use jiff::Timestamp;
use parking_lot::{RwLock, RwLockReadGuard};
use serde::{Deserialize, Serialize};
use size_of::HumanBytes;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Notify, broadcast, watch};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use utoipa::ToSchema;

/// The number of the most recent errors stored for each endpoint as part of the endpoint status.
/// There are separate counters for parse and transport errors and for every tag.
pub(crate) const MAX_CONNECTOR_ERRORS: usize = 100;

/// Maximum length of an error message stored as part of the endpoint status.
///
/// An endpoint reports up to `MAX_CONNECTOR_ERRORS` messages per tag, so without
/// a per-message bound a connector that quotes its payload in an error message
/// can grow `/stats` and `/output_endpoints/{name}/stats` past the size limit
/// the pipeline manager applies while proxying the response, which turns the
/// whole request into an error. A connector is expected to bound the data it
/// quotes; this cap is the backstop for when it does not.
///
/// The bound is generous enough that a message describing a single record, its
/// error chain and a backtrace survives intact.
pub(crate) const MAX_CONNECTOR_ERROR_LEN: usize = 8 * 1024;

/// Completion token.
///
/// A completion token associated with an endpoint identifies a position in the endpoint's
/// input stream and can be used to check whether all inputs up to this position have been
/// fully processed by the pipeline, including output changes getting processed by all
/// output connectors.
#[derive(Debug, ToSchema)]
pub struct CompletionToken {
    /// Pipeline incarnation uuid. Used to reject tokens generated by previous incarnations
    /// of the pipeline (before suspend, crash, or shutdown).
    incarnation: Uuid,

    /// Endpoint id.
    endpoint_id: EndpointId,

    /// Position the input stream that this token is associated with.
    count: u64,
}

#[derive(Serialize, Deserialize)]
struct ApiCompletionToken {
    u: Uuid,
    e: EndpointId,
    c: u64,
}

impl CompletionToken {
    pub fn new(incarnation: Uuid, endpoint_id: EndpointId, count: u64) -> Self {
        Self {
            incarnation,
            endpoint_id,
            count,
        }
    }

    /// Encode token as a URL-safe based64 string.
    pub fn encode(&self) -> String {
        let api = ApiCompletionToken {
            u: self.incarnation,
            e: self.endpoint_id,
            c: self.count,
        };
        let json = serde_json::to_string(&api).unwrap();
        BASE64_URL_SAFE_NO_PAD.encode(json)
    }

    /// Decode token from a URL-safe base64 string.
    pub fn decode(token: &str) -> Result<Self, anyhow::Error> {
        let json = BASE64_URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|e| anyhow!("completion token is not a valid base64 string: {e}"))?;
        match serde_json_path_to_error::from_slice::<ApiCompletionToken>(&json) {
            Ok(api) => Ok(Self {
                incarnation: api.u,
                endpoint_id: api.e,
                count: api.c,
            }),
            Err(e) => Err(anyhow!("error parsing completion token: {e}")),
        }
    }
}

// Keep in sync with feldera_types::ExternalGlobalControllerMetrics
#[derive(Default)]
pub struct GlobalControllerMetrics {
    /// State of the pipeline: running, paused, or terminating.
    state: Atomic<PipelineState>,

    /// The state that the server reports: a copy of `state` that the circuit
    /// thread takes between steps.  Steps also select their input by this
    /// state, so a reported pause means that no step can take connector
    /// input.
    reported_state: Atomic<PipelineState>,

    /// True if a step that did not poll every input endpoint took a step
    /// request.  The next step that polls every endpoint takes the request
    /// again (see [Self::unset_step_requested]).
    deferred_step_request: AtomicBool,

    /// True once the pipeline has run.  Until then, no reader has buffered
    /// input, so a paused pipeline still polls its endpoints: the first poll
    /// records each connector's resume position, which a checkpoint needs.
    has_run: AtomicBool,

    /// Whether [PipelineState::Terminated] means "a suspend completed
    /// successfully" rather than "the pipeline died".
    ///
    /// The state alone does not say why the circuit stopped, and the two cases
    /// need opposite reports: a completed suspend is the outcome the user asked
    /// for, while any other termination is a failure.
    suspended: AtomicBool,

    /// The error that stopped the circuit thread, if one did.
    ///
    /// Lets `/status` report the cause of a [PipelineState::Terminated]
    /// pipeline, instead of only the fact that it terminated.
    fatal_error: OnceLock<Arc<ControllerError>>,

    /// The pipeline has been resumed from a checkpoint and is currently bootstrapping
    /// new and modified views.
    bootstrap_in_progress: AtomicBool,

    /// Phase of the concurrent bootstrap, or `Inactive` when none is in
    /// progress. Updated atomically at each phase transition. Old views stay
    /// live and inputs keep flowing during `ConcurrentBootstrapping`; inputs are
    /// paused during `Synchronizing` (the cutover window).
    concurrent_bootstrap_phase: Atomic<ConcurrentBootstrapPhase>,

    /// Transaction commit progress, if a transaction is committing.
    pub commit_progress: Mutex<Option<CommitProgressSummary>>,

    /// Progress of the concurrent bootstrap's transaction commit, if a commit is
    /// in progress (the backfill transaction, then the synchronization
    /// transaction). Updated periodically; `None` when no commit is in progress.
    pub concurrent_bootstrap_progress: Mutex<Option<CommitProgressSummary>>,

    /// Time at which the pipeline process started, in seconds since the epoch.
    pub start_time: Timestamp,

    /// Uniquely identifies the pipeline process that started at `start_time`.
    ///
    /// This is a v7 UUID, meaning that they will be ordered by their creation
    /// time (modulo clock skew).
    pub incarnation_uuid: Uuid,

    /// Time at which the pipeline process from which we resumed started, in
    /// seconds since the epoch.
    ///
    /// If this pipeline process was not started from a checkpoint, this is the
    /// same as `start_time`; otherwise, it is earlier.
    pub initial_start_time: Timestamp,

    /// Current storage usage in bytes.
    pub storage_bytes: AtomicU64,

    /// Storage usage integrated over time, in megabytes * seconds.
    pub storage_mb_secs: AtomicU64,

    /// Time elapsed while the pipeline is executing a step, multiplied by the
    /// number of foreground and background threads, in milliseconds.
    pub runtime_elapsed_msecs: AtomicU64,

    /// Total number of records currently buffered by all endpoints.
    pub buffered_input_records: AtomicU64,

    /// Total number of bytes currently buffered by all endpoints.
    pub buffered_input_bytes: AtomicU64,

    /// Total number of records received from all endpoints.
    pub total_input_records: AtomicU64,

    /// Total number of bytes received from all endpoints.
    pub total_input_bytes: AtomicU64,

    /// Total number of records pushed to the circuit.
    ///
    /// Equal to `total_input_records - buffered_input_records` in steady state,
    /// but can briefly get out of sync between updates to these two counters.
    /// We track this value for internal use, for when we need an accurate value
    /// and don't want to worry about races, but don't serialize it to avoid
    /// confusing the user with too many related values.
    pub total_circuit_input_records: AtomicU64,

    /// Total number of bytes pushed to the circuit.
    ///
    /// Equal to `total_input_bytes - buffered_input_bytes` in steady state.
    pub total_circuit_input_bytes: AtomicU64,

    /// Total number of input records processed by the DBSP engine.
    ///
    /// Note that some of the outputs produced for these input records
    /// may still be buffered by output connectors.
    /// Use `total_completed_records` for end-to-end progress tracking.
    pub total_processed_records: AtomicU64,

    /// Total bytes of input records processed by the DBSP engine.
    ///
    /// Note that some of the outputs produced for these input records
    /// may still be buffered by output connectors.
    pub total_processed_bytes: AtomicU64,

    /// Total number of input records committed by the DBSP engine.
    ///
    /// Equal to `total_processed_records` as of the last step that ended outside
    /// a transaction: records ingested inside an open transaction are in the
    /// circuit but are not committed until the transaction ends.
    ///
    /// This is the ceiling on `total_completed_records`, which additionally
    /// waits for the output connectors.
    pub total_committed_records: AtomicU64,

    /// Total number of input records processed to completion.
    ///
    /// A record is processed to completion if it has been processed by the DBSP engine and
    /// all outputs derived from it have been processed by all output connectors.
    pub total_completed_records: AtomicU64,

    /// If the pipeline is stalled because one or more output connectors' output
    /// buffers are full, this is the time at which the stall began.
    pub output_stall_start: Mutex<Option<Instant>>,

    /// The amount of time the pipeline has stalled due to output connectors,
    /// excluding any current stall in `output_stall_start`.
    pub accumulated_output_stall: Mutex<Duration>,

    /// Number of steps that have been initiated.
    ///
    /// # Interpretation
    ///
    /// This is a count, not a step number.  If `total_initiated_steps` is 0, no
    /// steps have been initiated.  If `total_initiated_steps > 0`, then step
    /// `total_initiated_steps - 1` has been started and all steps previous to
    /// that have been completely processed by the circuit.
    pub total_initiated_steps: Atomic<Step>,

    /// Number of steps committed by the DBSP engine.
    ///
    /// A step is committed once the circuit has evaluated it and it ended
    /// outside a transaction. Counted the same way as `total_initiated_steps`,
    /// so during a step this is `total_initiated_steps - 1`.
    ///
    /// This is the ceiling on `total_completed_steps`, which additionally waits
    /// for the output connectors.
    pub total_committed_steps: Atomic<Step>,

    /// Number of steps whose input records have been processed to completion.
    ///
    /// A record is processed to completion if it has been processed by the DBSP engine and
    /// all outputs derived from it have been processed by all output connectors.
    ///
    /// # Interpretation
    ///
    /// This is a count, not a step number.  If `total_completed_steps` is 0, no
    /// steps have been processed to completion.  If `total_completed_steps >
    /// 0`, then the last step whose input records have been processed to
    /// completion is `total_completed_steps - 1`. A record that was ingested
    /// when `total_initiated_steps` was `n` is fully processed when
    /// `total_completed_steps >= n`.
    pub total_completed_steps: Atomic<Step>,

    /// Forces the controller to perform a step regardless of the state of
    /// input buffers.
    pub step_requested: AtomicBool,
}

impl GlobalControllerMetrics {
    fn new(
        processed_records: u64,
        initial_start_time: Option<Timestamp>,
        incarnation_uuid: Uuid,
    ) -> Self {
        let start_time = Timestamp::now();
        let initial_start_time = initial_start_time.unwrap_or(start_time);
        Self {
            state: Atomic::new(PipelineState::Paused),
            reported_state: Atomic::new(PipelineState::Paused),
            deferred_step_request: AtomicBool::new(false),
            has_run: AtomicBool::new(false),
            suspended: AtomicBool::new(false),
            fatal_error: OnceLock::new(),
            bootstrap_in_progress: AtomicBool::new(false),
            concurrent_bootstrap_phase: Atomic::new(ConcurrentBootstrapPhase::Inactive),
            commit_progress: Mutex::new(None),
            concurrent_bootstrap_progress: Mutex::new(None),
            start_time,
            incarnation_uuid,
            initial_start_time,
            storage_bytes: AtomicU64::new(0),
            storage_mb_secs: AtomicU64::new(0),
            runtime_elapsed_msecs: AtomicU64::new(0),
            buffered_input_records: AtomicU64::new(0),
            buffered_input_bytes: AtomicU64::new(0),
            total_input_records: AtomicU64::new(processed_records),
            total_input_bytes: AtomicU64::new(0),
            total_circuit_input_records: AtomicU64::new(processed_records),
            total_circuit_input_bytes: AtomicU64::new(0),
            total_processed_records: AtomicU64::new(processed_records),
            total_processed_bytes: AtomicU64::new(0),
            total_committed_records: AtomicU64::new(processed_records),
            total_completed_records: AtomicU64::new(processed_records),
            output_stall_start: Mutex::new(None),
            accumulated_output_stall: Mutex::new(Duration::ZERO),
            step_requested: AtomicBool::new(false),
            total_initiated_steps: Atomic::new(0),
            total_committed_steps: Atomic::new(0),
            total_completed_steps: Atomic::new(0),
        }
    }

    pub fn get_state(&self) -> PipelineState {
        self.state.load(Ordering::Acquire)
    }

    /// Copies `state` to `reported_state`.  Only the circuit thread calls
    /// this, between steps.
    pub(crate) fn update_reported_state(&self) {
        self.reported_state
            .store(self.get_state(), Ordering::Release);
    }

    /// The state that the server reports (see `reported_state`), or
    /// [PipelineState::Terminated] once the pipeline terminates.
    pub fn reported_state(&self) -> PipelineState {
        match self.get_state() {
            PipelineState::Terminated => PipelineState::Terminated,
            _ => self.reported_state.load(Ordering::Acquire),
        }
    }

    pub(crate) fn has_run(&self) -> bool {
        self.has_run.load(Ordering::Acquire)
    }

    /// Whether the pipeline reached [PipelineState::Terminated] because a
    /// suspend completed successfully.
    pub fn suspended(&self) -> bool {
        self.suspended.load(Ordering::Acquire)
    }

    /// The error that stopped the circuit thread, if one did.
    pub fn fatal_error(&self) -> Option<Arc<ControllerError>> {
        self.fatal_error.get().cloned()
    }

    /// Records `error` as the cause of the circuit thread stopping.  Only the
    /// first error is kept.
    ///
    /// Call this before the pipeline reaches [PipelineState::Terminated], so
    /// that an observer that sees `Terminated` also sees why.
    pub(crate) fn set_fatal_error(&self, error: Arc<ControllerError>) {
        let _ = self.fatal_error.set(error);
    }

    /// Terminates the pipeline because a suspend completed successfully.
    ///
    /// Records the reason before the state, so that an observer that sees
    /// [PipelineState::Terminated] also sees why.
    fn set_suspended(&self) {
        self.suspended.store(true, Ordering::Release);
        self.state
            .store(PipelineState::Terminated, Ordering::Release);
    }

    fn input_batch(&self, amt: BufferSize) -> u64 {
        self.total_input_bytes
            .fetch_add(amt.bytes as u64, Ordering::Relaxed);
        self.buffered_input_bytes
            .fetch_add(amt.bytes as u64, Ordering::Relaxed);
        self.total_input_records
            .fetch_add(amt.records as u64, Ordering::AcqRel);
        self.buffered_input_records
            .fetch_add(amt.records as u64, Ordering::AcqRel)
    }

    /// `amt` have been pushed to the circuit (but not yet processed, i.e., the
    /// circuit hasn't performed a step yet).
    pub(crate) fn consume_buffered_inputs(&self, amt: BufferSize) {
        self.buffered_input_records
            .fetch_sub(amt.records as u64, Ordering::Release);
        self.total_circuit_input_records
            .fetch_add(amt.records as u64, Ordering::AcqRel);
        self.buffered_input_bytes
            .fetch_sub(amt.bytes as u64, Ordering::Relaxed);
        self.total_circuit_input_bytes
            .fetch_add(amt.bytes as u64, Ordering::Relaxed);
    }

    pub(crate) fn processed_data(&self, amt: BufferSize) -> u64 {
        self.total_processed_bytes
            .fetch_add(amt.bytes as u64, Ordering::AcqRel);
        self.total_processed_records
            .fetch_add(amt.records as u64, Ordering::AcqRel)
            + amt.records as u64
    }

    pub fn num_buffered_input_records(&self) -> u64 {
        self.buffered_input_records.load(Ordering::Acquire)
    }

    pub fn num_buffered_input_bytes(&self) -> u64 {
        self.buffered_input_bytes.load(Ordering::Acquire)
    }

    pub fn num_total_input_records(&self) -> u64 {
        self.total_input_records.load(Ordering::Acquire)
    }

    pub fn num_total_input_bytes(&self) -> u64 {
        self.total_input_bytes.load(Ordering::Acquire)
    }

    pub fn num_total_circuit_input_records(&self) -> u64 {
        self.total_circuit_input_records.load(Ordering::Acquire)
    }

    pub fn num_total_processed_records(&self) -> u64 {
        self.total_processed_records.load(Ordering::Acquire)
    }

    pub fn total_initiated_steps(&self) -> Step {
        self.total_initiated_steps.load(Ordering::Acquire)
    }

    pub fn num_total_committed_records(&self) -> u64 {
        self.total_committed_records.load(Ordering::Acquire)
    }

    pub fn total_committed_steps(&self) -> Step {
        self.total_committed_steps.load(Ordering::Acquire)
    }

    pub fn total_completed_steps(&self) -> Step {
        self.total_completed_steps.load(Ordering::Acquire)
    }

    pub fn num_total_processed_bytes(&self) -> u64 {
        self.total_processed_bytes.load(Ordering::Acquire)
    }

    /// Clears the step request and returns true if there was one.  The
    /// caller then takes a step that polls `inputs`.
    ///
    /// A connector requests a step so that the step polls it, but a step with
    /// any `inputs` other than [StepInputs::All] can skip that connector, for
    /// example a step of a paused pipeline or a step that waits for
    /// checkpoint barriers.  Such a step still takes the request, so this
    /// defers it to the next step with [StepInputs::All].  Without that, the
    /// clock, which ticks only when a step polls it, could stop ticking.
    fn unset_step_requested(&self, inputs: StepInputs) -> bool {
        let requested = self.step_requested.swap(false, Ordering::Acquire);
        if inputs == StepInputs::All {
            self.deferred_step_request.swap(false, Ordering::Acquire) || requested
        } else {
            if requested {
                self.deferred_step_request.store(true, Ordering::Release);
            }
            requested
        }
    }

    fn bootstrap_in_progress(&self) -> bool {
        self.bootstrap_in_progress.load(Ordering::Acquire)
    }

    fn set_bootstrap_in_progress(&self, bootstrap_in_progress: bool) {
        self.bootstrap_in_progress
            .store(bootstrap_in_progress, Ordering::Release);
    }

    fn concurrent_bootstrap_phase(&self) -> ConcurrentBootstrapPhase {
        self.concurrent_bootstrap_phase.load(Ordering::Acquire)
    }

    fn set_concurrent_bootstrap_phase(&self, phase: ConcurrentBootstrapPhase) {
        self.concurrent_bootstrap_phase
            .store(phase, Ordering::Release);
    }

    fn concurrent_bootstrap_in_progress(&self) -> bool {
        self.concurrent_bootstrap_phase() != ConcurrentBootstrapPhase::Inactive
    }

    fn set_step_requested(&self) -> bool {
        self.step_requested.swap(true, Ordering::AcqRel)
    }

    pub fn set_commit_progress(&self, commit_progress: Option<CommitProgressSummary>) {
        *self.commit_progress.lock().unwrap() = commit_progress;
    }

    pub fn set_concurrent_bootstrap_progress(&self, progress: Option<CommitProgressSummary>) {
        *self.concurrent_bootstrap_progress.lock().unwrap() = progress;
    }

    pub fn update_output_stall_start(&self, stalled: bool) {
        let mut output_stall_start = self.output_stall_start.lock().unwrap();
        if stalled != output_stall_start.is_some() {
            if let Some(start) = &*output_stall_start {
                *self.accumulated_output_stall.lock().unwrap() += start.elapsed();
            }
            *output_stall_start = stalled.then(Instant::now);
        }
    }

    pub fn current_output_stall_duration(&self) -> Duration {
        self.output_stall_start
            .lock()
            .unwrap()
            .map(|instant| instant.elapsed())
            .unwrap_or_default()
    }

    pub fn total_output_stall_duration(&self) -> Duration {
        self.current_output_stall_duration() + *self.accumulated_output_stall.lock().unwrap()
    }
}

// `ShardedLock` is a read/write lock optimized for fast reads.
// Write access is only required when adding or removing an endpoint.
// Regular stats updates only require a read lock thanks to the use of
// atomics.
type InputsStatus = RwLock<BTreeMap<EndpointId, InputEndpointStatus>>;
type OutputsStatus = RwLock<BTreeMap<EndpointId, OutputEndpointStatus>>;

/// Controller statistics.
///
/// Keep in sync with feldera_types::ExternalControllerStatus
pub struct ControllerStatus {
    /// Global controller configuration.
    pub pipeline_config: PipelineConfig,

    /// Global controller metrics.
    pub global_metrics: GlobalControllerMetrics,

    /// Statistics time series.
    pub time_series: Mutex<VecDeque<SampleStatistics>>,

    /// Broadcast channel for notifying subscribers about new time series data.
    pub time_series_notifier: broadcast::Sender<SampleStatistics>,

    /// Watch channel for notifying subscribers about [Completion] updates.
    pub completion_notifier: watch::Sender<Completion>,

    /// Watch channel for notifying input adapters when a durable checkpoint
    /// completes.  Carries the checkpointed step count (same semantics as
    /// `total_completed_steps`: value `n` means steps `0..n` are durable).
    /// Only fired when fault tolerance is enabled.
    pub checkpoint_notifier: watch::Sender<u64>,

    /// Input endpoint configs and metrics.
    pub(crate) inputs: InputsStatus,

    /// Output endpoint configs and metrics.
    outputs: OutputsStatus,

    /// Input that reached the circuit but has no endpoint left to report it.
    ///
    /// An endpoint hands records to the circuit with [`Self::extended`], which
    /// parks their size in the endpoint's own status entry for the circuit
    /// thread to pick up and count as processed. The circuit thread removes a
    /// disconnected endpoint only between steps, after it has collected that
    /// entry, and a step waits for every endpoint that it asked for input, so
    /// an endpoint that keeps to the `InputReader` contract never reports
    /// after its removal. Only `stop`, which removes every endpoint during a
    /// step, or a reader that breaks the contract, reports to an endpoint that
    /// is gone. (An endpoint that `stop` removed keeps its status entry in
    /// [`Self::stopped_inputs`] instead.) The records are in the circuit
    /// either way, so their size is stashed here instead and credited by the
    /// next step. Otherwise
    /// `total_processed_records` would stay permanently below
    /// `total_input_records`, and a client waiting for the pipeline to catch up
    /// with an ad hoc write would wait forever.
    orphaned_input: Mutex<BufferSize>,

    /// The input endpoints that `stop` removed, as they were at the stop, or
    /// `None` if no stop removed them.
    ///
    /// The step in progress collects their input from here as if they were
    /// still in [`Self::inputs`], including input that they report after the
    /// stop, so that it journals all the input that it processes.  Otherwise a
    /// restart from the journal would lose input, such as the rows of an ad
    /// hoc INSERT that already returned.  The step also journals the endpoint
    /// changes against this list if there is one.  The list itself, not the
    /// pipeline state, says whether `stop` removed the endpoints, so that
    /// terminating the pipeline any other way cannot make that step record
    /// the removal of every live endpoint.
    ///
    /// The circuit thread empties it when it finishes, which drops the readers.
    stopped_inputs: RwLock<Option<BTreeMap<EndpointId, InputEndpointStatus>>>,

    /// Notified when an input endpoint finishes (see
    /// [InputEndpointStatus::finished]), so that the labels that
    /// [Self::incomplete_labels] reports may have changed.
    pub(crate) input_completion_notify: Arc<Notify>,

    /// The error from the first output endpoint whose error failed the
    /// pipeline (see [`Self::output_error_fails_pipeline`]), or `None`.
    ///
    /// Once this is set, no checkpoint is saved, because the checkpoint could
    /// cover the output that the endpoint lost.  An endpoint sets it before
    /// the controller counts the failed batch as processed, so a checkpoint
    /// whose output wait has ended sees it.
    /// The endpoint's name, the error, and the error's text for the log.
    output_failure: Mutex<Option<(String, String, String)>>,
}

/// Context needed by [`ControllerStatus::to_api_type`] to build the public
/// API representation of pipeline status.
pub struct ControllerStatusContext {
    pub suspend_error: Result<(), SuspendError>,
    pub checkpoint_activity: CheckpointActivity,
    pub permanent_checkpoint_errors: Option<Vec<PermanentSuspendError>>,
    pub pipeline_complete: bool,
    pub transaction_info: TransactionInfo,
    pub memory_pressure: MemoryPressure,
    pub memory_pressure_epoch: u64,
    /// Usage of the disk holding the pipeline's storage, or `None` when there
    /// is no local disk or it cannot be read.
    pub disk_usage: Option<DiskUsage>,
    /// When `true`, per-endpoint error messages are serialized alongside
    /// the counters. Set by the support-bundle collector via the
    /// `?include_connector_errors=true` query parameter on `/stats`.
    pub include_connector_errors: bool,
}

impl ControllerStatus {
    pub fn new(
        pipeline_config: PipelineConfig,
        processed_records: u64,
        initial_start_time: Option<Timestamp>,
        incarnation_uuid: Uuid,
    ) -> Self {
        let (time_series_notifier, _) = broadcast::channel(1024); // Buffer for up to 1024 time series updates
        let (completion_notifier, _) = watch::channel(Completion::default());
        let (checkpoint_notifier, _) = watch::channel(0u64);
        Self {
            pipeline_config,
            global_metrics: GlobalControllerMetrics::new(
                processed_records,
                initial_start_time,
                incarnation_uuid,
            ),
            time_series: Mutex::new(VecDeque::with_capacity(60)),
            time_series_notifier,
            completion_notifier,
            checkpoint_notifier,
            inputs: RwLock::new(BTreeMap::new()),
            outputs: RwLock::new(BTreeMap::new()),
            orphaned_input: Mutex::new(BufferSize::empty()),
            stopped_inputs: RwLock::new(None),
            input_completion_notify: Arc::new(Notify::new()),
            output_failure: Mutex::new(None),
        }
    }

    /// Returns true if an error from output endpoint `endpoint_id` fails the
    /// pipeline: the endpoint's `fail_pipeline_on_error`, if it is set, and
    /// otherwise the pipeline's `fail_on_output_error`.
    pub fn output_error_fails_pipeline(&self, endpoint_id: EndpointId) -> bool {
        self.output_status()
            .get(&endpoint_id)
            .is_some_and(|endpoint| {
                endpoint
                    .config
                    .connector_config
                    .fail_pipeline_on_error
                    .unwrap_or(self.pipeline_config.global.fail_on_output_error)
            })
    }

    /// Records that `error` from output endpoint `endpoint_name` failed the
    /// pipeline.  The first such error stays recorded.
    pub fn set_output_failure(&self, endpoint_name: &str, error: &ControllerError) {
        self.output_failure.lock().unwrap().get_or_insert_with(|| {
            (
                endpoint_name.to_string(),
                error.to_string(),
                feldera_types::error::DetailedError::log_message(error),
            )
        });
    }

    /// Returns the first output endpoint error that failed the pipeline, as
    /// the endpoint's name and the error, or `None` if there is none.
    pub fn output_failure(&self) -> Option<ControllerError> {
        self.output_failure
            .lock()
            .unwrap()
            .as_ref()
            .map(
                |(endpoint_name, error, log_error)| ControllerError::OutputEndpointFailure {
                    endpoint_name: endpoint_name.clone(),
                    error: error.clone(),
                    log_error: log_error.clone(),
                },
            )
    }

    pub fn state(&self) -> PipelineState {
        self.global_metrics.state.load(Ordering::Relaxed)
    }

    /// Set the state to `desired`.
    ///
    /// Setting the state to [PipelineState::Terminated] is permanent; the state
    /// can't be re-set to any other state after that.
    /// Sets the pipeline state.
    ///
    /// Use `ControllerInner::set_terminated` for
    /// [PipelineState::Terminated]: the controller pairs that state with a
    /// [tokio_util::sync::CancellationToken] and the two must not disagree.
    pub fn set_state(&self, desired: PipelineState) {
        if desired == PipelineState::Terminated {
            self.global_metrics.state.store(desired, Ordering::Relaxed);
        } else {
            if desired == PipelineState::Running {
                self.global_metrics.has_run.store(true, Ordering::Release);
            }
            let mut current = self.state();
            while current != desired && current != PipelineState::Terminated {
                match self.global_metrics.state.compare_exchange(
                    current,
                    desired,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(changed) => current = changed,
                }
            }
        }
    }

    /// Lookup input endpoint by name.
    pub fn input_endpoint_id_by_name(
        &self,
        endpoint_name: &str,
    ) -> Result<EndpointId, ControllerError> {
        let inputs = self.input_status();

        for (endpoint_id, descr) in inputs.iter() {
            if descr.endpoint_name == endpoint_name {
                return Ok(*endpoint_id);
            }
        }

        Err(ControllerError::unknown_input_endpoint(endpoint_name))
    }

    /// Lookup output endpoint by name.
    pub fn output_endpoint_id_by_name(
        &self,
        endpoint_name: &str,
    ) -> Result<EndpointId, ControllerError> {
        let outputs = self.output_status();

        for (endpoint_id, descr) in outputs.iter() {
            if descr.endpoint_name == endpoint_name {
                return Ok(*endpoint_id);
            }
        }

        Err(ControllerError::unknown_output_endpoint(endpoint_name))
    }

    /// Sets `endpoint`'s paused state to `paused` and returns whether it was
    /// previously paused.
    pub fn set_input_endpoint_paused(&self, endpoint: &EndpointId, paused: bool) -> Option<bool> {
        Some(
            self.input_status()
                .get(endpoint)?
                .set_paused_by_user(paused),
        )
    }

    /// Pauses `endpoint` and returns whether the endpoint was previously
    /// paused.
    pub fn pause_input_endpoint(&self, endpoint: &EndpointId) -> Option<bool> {
        self.set_input_endpoint_paused(endpoint, true)
    }

    /// Unpauses `endpoint` and returns whether the endpoint was previously
    /// paused.
    pub fn start_input_endpoint(&self, endpoint: &EndpointId) -> Option<bool> {
        self.set_input_endpoint_paused(endpoint, false)
    }

    pub fn is_input_endpoint_paused(&self, endpoint: &EndpointId) -> Option<bool> {
        Some(self.input_status().get(endpoint)?.is_paused_by_user())
    }

    /// Sets `endpoint`'s paused state to `paused` and returns whether it was
    /// previously paused.
    pub fn set_output_endpoint_paused(&self, endpoint: &EndpointId, paused: bool) -> Option<bool> {
        Some(
            self.output_status()
                .get(endpoint)?
                .set_paused_by_user(paused),
        )
    }

    pub fn is_output_endpoint_paused(&self, endpoint: &EndpointId) -> Option<bool> {
        Some(self.output_status().get(endpoint)?.is_paused_by_user())
    }

    /// The output endpoints that are paused right now.
    ///
    /// The user can pause or start a connector at any moment, including
    /// between the point where a step records what its connectors were doing
    /// and the point where it acts on them. The circuit thread therefore reads
    /// this once per step and both use the result, so that what a step records
    /// and what it does cannot disagree.
    pub fn paused_output_endpoints(&self) -> HashSet<EndpointId> {
        self.output_status()
            .iter()
            .filter(|(_, endpoint_stats)| endpoint_stats.is_paused_by_user())
            .map(|(endpoint_id, _)| *endpoint_id)
            .collect()
    }

    /// Returns the labels of the input endpoints that have not finished (see
    /// `InputEndpointStatus::finished`).  An endpoint that waits for these
    /// labels with `start_after` may not start yet.
    ///
    /// An endpoint that has reached the end of its input may still have
    /// buffered records, for example records held back until a transaction
    /// opens, so this also waits for those to reach the circuit.
    pub fn incomplete_labels(&self) -> HashSet<String> {
        self.input_status()
            .values()
            .filter(|status| !status.finished())
            .flat_map(|status| status.config.connector_config.labels.iter().cloned())
            .collect()
    }

    /// Invoked when one of the input endpoints has finished processing
    /// to check if any paused endpoints have all their 'start_after'
    /// dependencies satisfied and can be started.
    ///
    /// In a multihost pipeline, this only notifies
    /// `input_completion_notify`, because the labels must be complete
    /// on every host, not only on this one.  The coordinator starts the
    /// endpoints instead, when [Self::incomplete_labels] on every host says
    /// so.
    pub fn start_dependencies(&self, backpressure_thread_unparker: &Unparker) {
        self.input_completion_notify.notify_waiters();
        if self.pipeline_config.multihost.is_some() {
            return;
        }

        let mut endpoints_to_start: Vec<EndpointId> = Vec::new();

        let inputs = self.input_status();

        let mut unfinished_labels = BTreeSet::new();
        for input in inputs.values() {
            if !input.finished() {
                unfinished_labels.extend(input.config.connector_config.labels.iter());
            }
        }

        for (endpoint_id, input) in inputs.iter() {
            if !input.is_paused_by_user() {
                continue;
            }
            if let Some(start_after) = &input.config.connector_config.start_after
                && start_after
                    .iter()
                    .all(|label| !unfinished_labels.contains(label))
            {
                info!(
                    "starting endpoint {}, whose 'start_after' dependencies have been satisfied",
                    input.endpoint_name
                );
                endpoints_to_start.push(*endpoint_id);
            }
        }

        drop(inputs);

        for endpoint_id in endpoints_to_start.iter() {
            self.start_input_endpoint(endpoint_id);
        }

        if !endpoints_to_start.is_empty() {
            backpressure_thread_unparker.unpark();
        }
    }

    pub fn remove_input(
        &self,
        endpoint_id: &EndpointId,
        circuit_thread_unparker: &Unparker,
    ) -> Option<InputEndpointStatus> {
        let endpoint = self.inputs.write().remove(endpoint_id)?;

        // The endpoint may have handed records to the circuit that the circuit
        // thread has not counted yet. That result dies with the endpoint, so
        // keep its size and request the step that credits it; see
        // `orphaned_input`.
        if let Some(results) = endpoint.progress.lock().unwrap().take() {
            self.orphan_input(results.amt, circuit_thread_unparker);
        }

        Some(endpoint)
    }

    /// Marks `endpoint_id` for removal.  Returns `None` if there is no such
    /// endpoint or it was already marked.
    ///
    /// This takes the write lock, so that any thread that saw the endpoint
    /// unmarked under a read lock, such as the circuit thread asking it for
    /// input, has finished sending it commands.  The caller sends
    /// `Disconnect` after this returns, so it comes after those commands.
    pub(super) fn request_input_removal(
        &self,
        endpoint_id: &EndpointId,
    ) -> Option<RequestedRemoval> {
        let inputs = self.inputs.write();
        let endpoint = inputs.get(endpoint_id)?;
        if endpoint.request_removal() {
            return None;
        }
        Some(RequestedRemoval {
            reader: endpoint.reader.clone(),
            endpoint_name: endpoint.endpoint_name.clone(),
            has_progress: endpoint.progress.lock().unwrap().is_some(),
        })
    }

    /// Removes the input endpoints whose removal was requested and that hold
    /// no input that the circuit thread has not collected, and returns them.
    /// Checking and removing under one lock keeps an endpoint from reporting
    /// input in between.
    pub(super) fn remove_requested_inputs(&self) -> Vec<InputEndpointStatus> {
        let mut inputs = self.inputs.write();
        let removable = inputs
            .iter()
            .filter(|(_, status)| {
                status.is_removal_requested() && status.progress.lock().unwrap().is_none()
            })
            .map(|(endpoint_id, _)| *endpoint_id)
            .collect::<Vec<_>>();
        removable
            .iter()
            .filter_map(|endpoint_id| inputs.remove(endpoint_id))
            .collect()
    }

    /// Stashes input that the circuit received from an endpoint that is no
    /// longer registered, and requests the step that credits it; see
    /// [`Self::orphaned_input`].
    fn orphan_input(&self, amt: BufferSize, circuit_thread_unparker: &Unparker) {
        if amt.is_empty() {
            return;
        }
        *self.orphaned_input.lock().unwrap() += amt;
        self.request_step(circuit_thread_unparker);
    }

    /// Credits input that the circuit held when the controller started, such as
    /// the input of a transaction that an engine resumed, to the next step,
    /// which counts it as processed; see [`Self::orphaned_input`].
    pub(super) fn credit_input(&self, amt: BufferSize) {
        *self.orphaned_input.lock().unwrap() += amt;
    }

    /// Calls `terminate`, then moves every input endpoint to
    /// [`Self::stopped_inputs`], all with [`Self::inputs`] write-locked.
    /// Returns the readers of the endpoints, for the caller to disconnect.
    ///
    /// A thread that holds [`Self::input_status`] therefore finds every
    /// endpoint either there or, with the input that it reported, in
    /// [`Self::stopped_input_status`].
    pub(super) fn remove_all_inputs(&self, terminate: impl FnOnce()) -> Vec<Arc<dyn InputReader>> {
        let mut inputs = self.inputs.write();
        terminate();
        let removed = std::mem::take(&mut *inputs);
        let readers = removed
            .values()
            .filter_map(|status| status.reader.clone())
            .collect();
        self.stopped_inputs
            .write()
            .get_or_insert_default()
            .extend(removed);
        readers
    }

    /// The input endpoints that `stop` removed, or `None` if no stop removed
    /// them; see [`Self::stopped_inputs`].
    ///
    /// To hold this and [`Self::input_status`] together, take
    /// [`Self::input_status`] first.
    pub(super) fn stopped_input_status(
        &self,
    ) -> RwLockReadGuard<'_, Option<BTreeMap<EndpointId, InputEndpointStatus>>> {
        self.stopped_inputs.read_recursive()
    }

    /// Drops the endpoints that `stop` removed, and with them the references
    /// that their readers hold to the controller.  The list stays, empty, to
    /// show that a stop removed the endpoints.
    pub(super) fn clear_stopped_inputs(&self) {
        let stopped = self.stopped_inputs.write().as_mut().map(std::mem::take);
        drop(stopped);
    }

    /// Takes the input stashed by [`Self::orphan_input`], for the caller to
    /// count as processed by the step it is about to run.
    pub(super) fn take_orphaned_input(&self) -> BufferSize {
        std::mem::take(&mut *self.orphaned_input.lock().unwrap())
    }

    pub fn remove_output(&self, endpoint_id: &EndpointId) {
        self.outputs.write().remove(endpoint_id);

        // `total_completed_records` and `total_completed_steps` are the minimum
        // over the registered output endpoints, and this endpoint may have been
        // the one holding them back: it is dropped along with everything still
        // queued for it, so it will never report the progress the others
        // already have. Republish the counters now, since the only other
        // refresh happens on a step or an output batch, and an idle pipeline
        // produces neither.
        self.update_total_completed_records();
    }

    /// Initialize stats for a new output endpoint.
    ///
    /// `caught_up` is true when the endpoint's output already agrees with the
    /// output the pipeline has produced so far, so the endpoint only has to
    /// handle future output. It is false when the endpoint is still owed output
    /// derived from records the pipeline has already processed, such as a
    /// bootstrap re-emission or a pending initial snapshot.
    pub fn add_output(
        &self,
        endpoint_id: &EndpointId,
        endpoint_name: &str,
        config: &OutputEndpointConfig,
        initial_statistics: Option<&CheckpointOutputEndpointMetrics>,
        caught_up: bool,
        redactor: Arc<SecretRedactor>,
    ) {
        // A caught-up endpoint owes nothing for what the circuit has already committed, so it
        // starts out claiming exactly that, records and steps alike. Claiming fewer steps would
        // hold `total_completed_steps` at the count this endpoint was added at until the endpoint
        // delivers its first batch, even once every other endpoint has delivered. An endpoint
        // still owed output starts at zero instead and reaches the committed figures once it has
        // processed the batch carrying that output, keeping its counters from running ahead of
        // the sink.
        //
        // An endpoint registered between the circuit committing a step and `push_output`
        // distributing it claims that step and then receives its output anyway, so the frontier
        // can count the step before this endpoint delivers it. That window is the one the record
        // count has always had, and it closes as soon as the endpoint delivers the batch.
        let committed = if caught_up {
            self.committed()
        } else {
            ProcessedRecords::default()
        };
        self.outputs.write().insert(
            *endpoint_id,
            OutputEndpointStatus::new(
                endpoint_name,
                config,
                committed,
                initial_statistics,
                redactor,
            ),
        );
    }

    /// Total number of records currently buffered by all input endpoints.
    pub fn num_buffered_input_records(&self) -> u64 {
        self.global_metrics.num_buffered_input_records()
    }

    /// Total number of bytes currently buffered by all input endpoints.
    pub fn num_buffered_input_bytes(&self) -> u64 {
        self.global_metrics.num_buffered_input_bytes()
    }

    /// Total number of records received from all input endpoints.
    pub fn num_total_input_records(&self) -> u64 {
        self.global_metrics.num_total_input_records()
    }

    /// Total number of bytes received from all input endpoints.
    pub fn num_total_input_bytes(&self) -> u64 {
        self.global_metrics.num_total_input_bytes()
    }

    pub fn num_total_circuit_input_records(&self) -> u64 {
        self.global_metrics.num_total_circuit_input_records()
    }

    pub fn num_total_processed_records(&self) -> u64 {
        self.global_metrics.num_total_processed_records()
    }

    pub fn num_total_processed_bytes(&self) -> u64 {
        self.global_metrics.num_total_processed_bytes()
    }

    /// What the circuit has processed to completion.
    ///
    /// This is the ceiling on the completion frontier, and what an output connector that owes
    /// nothing claims for itself. It is not `total_processed_records`, which counts records an
    /// open transaction has not committed, nor `total_completed_steps`, which is the frontier
    /// itself and so is held back by whichever connector is furthest behind.
    pub fn committed(&self) -> ProcessedRecords {
        ProcessedRecords {
            total_processed_input_records: self.global_metrics.num_total_committed_records(),
            total_processed_steps: self.global_metrics.total_committed_steps(),
        }
    }

    /// Record what the circuit has committed.
    ///
    /// The circuit thread calls this after a step that ends outside a
    /// transaction, with the same figures it hands to the output connectors.
    pub fn set_committed(&self, committed: ProcessedRecords) {
        self.global_metrics
            .total_committed_records
            .fetch_max(committed.total_processed_input_records, Ordering::SeqCst);
        self.global_metrics
            .total_committed_steps
            .fetch_max(committed.total_processed_steps, Ordering::SeqCst);
    }

    pub fn processed_data(&self, amt: BufferSize) -> u64 {
        let new_processed_records = self.global_metrics.processed_data(amt);
        let ts = Timestamp::now();
        self.inputs.read().values().for_each(|input| {
            input.watermarks.update_processed(new_processed_records, ts);
        });
        new_processed_records
    }

    /// Clears the step request and returns true if there was one, for a step
    /// that polls `inputs`.  See `GlobalControllerMetrics::unset_step_requested`.
    pub fn unset_step_requested(&self, inputs: StepInputs) -> bool {
        self.global_metrics.unset_step_requested(inputs)
    }

    /// Terminates the pipeline because a suspend completed successfully; see
    /// `GlobalControllerMetrics::suspended()`.
    pub fn set_suspended(&self) {
        self.global_metrics.set_suspended();
    }

    pub fn bootstrap_in_progress(&self) -> bool {
        self.global_metrics.bootstrap_in_progress()
    }

    pub fn set_bootstrap_in_progress(&self, bootstrap_in_progress: bool) {
        self.global_metrics
            .set_bootstrap_in_progress(bootstrap_in_progress);
    }

    pub fn concurrent_bootstrap_phase(&self) -> ConcurrentBootstrapPhase {
        self.global_metrics.concurrent_bootstrap_phase()
    }

    pub fn set_concurrent_bootstrap_phase(&self, phase: ConcurrentBootstrapPhase) {
        self.global_metrics.set_concurrent_bootstrap_phase(phase);
    }

    pub fn concurrent_bootstrap_in_progress(&self) -> bool {
        self.global_metrics.concurrent_bootstrap_in_progress()
    }

    pub fn request_step(&self, circuit_thread_unparker: &Unparker) {
        let old = self.global_metrics.set_step_requested();
        if !old {
            circuit_thread_unparker.unpark();
        }
    }

    /// Input endpoint stats.
    pub fn input_status(&self) -> RwLockReadGuard<'_, BTreeMap<EndpointId, InputEndpointStatus>> {
        self.inputs.read_recursive()
    }

    /// Sets the backpressure thresholds of input endpoint `endpoint_id` to its
    /// share of a distributed connector's input (see
    /// `InputEndpointStatus::set_share`).
    pub fn set_input_share(&self, endpoint_id: EndpointId, mine: usize, total: usize) {
        if let Some(status) = self.inputs.write().get_mut(&endpoint_id) {
            status.set_share(mine, total);
        }
    }

    /// Register connector-specific metrics for an input endpoint.
    pub fn set_input_custom_metrics(
        &self,
        endpoint_id: EndpointId,
        metrics: Arc<dyn ConnectorMetrics>,
    ) {
        if let Some(status) = self.inputs.write().get_mut(&endpoint_id) {
            status.custom_metrics = Some(metrics);
        }
    }

    /// Output endpoint stats.
    pub fn output_status(&self) -> RwLockReadGuard<'_, BTreeMap<EndpointId, OutputEndpointStatus>> {
        self.outputs.read_recursive()
    }

    /// Returns the names of the connectors that have a fatal error, and the
    /// names of the connectors without a fatal error that are unhealthy.  Both
    /// lists include input and output connectors and are sorted.
    pub fn failed_and_unhealthy_connectors(&self) -> (Vec<String>, Vec<String>) {
        fn is_unhealthy(health: Option<ConnectorHealth>) -> bool {
            matches!(
                health,
                Some(ConnectorHealth {
                    status: ConnectorHealthStatus::Unhealthy,
                    ..
                })
            )
        }

        let mut failed = Vec::new();
        let mut unhealthy = Vec::new();
        for input in self.input_status().values() {
            if input.fatal_error.lock().unwrap().is_some() {
                failed.push(input.endpoint_name.clone());
            } else if is_unhealthy(input.health()) {
                unhealthy.push(input.endpoint_name.clone());
            }
        }
        for output in self.output_status().values() {
            if output.fatal_error.lock().unwrap().is_some() {
                failed.push(output.endpoint_name.clone());
            } else if is_unhealthy(output.health.lock().unwrap().clone()) {
                unhealthy.push(output.endpoint_name.clone());
            }
        }
        failed.sort();
        unhealthy.sort();
        (failed, unhealthy)
    }

    /// Returns the record and step counts that the output endpoint has processed.
    pub(super) fn output_processed_records(
        &self,
        endpoint_id: &EndpointId,
    ) -> Option<ProcessedRecords> {
        let outputs = self.output_status();
        let endpoint = outputs.get(endpoint_id)?;
        Some(ProcessedRecords {
            total_processed_input_records: endpoint.num_total_processed_input_records(),
            total_processed_steps: endpoint.num_total_processed_steps(),
        })
    }

    /// Register connector-specific metrics for an output endpoint.
    pub fn set_output_custom_metrics(
        &self,
        endpoint_id: EndpointId,
        metrics: Arc<dyn ConnectorMetrics>,
    ) {
        if let Some(status) = self.outputs.write().get_mut(&endpoint_id) {
            status.custom_metrics = Some(metrics);
        }
    }

    /// Register a batch-progress counter for an output endpoint.
    ///
    /// Called by integrated connectors (e.g. Delta Lake) that create their own
    /// `Arc<AtomicU64>` progress counter.  The counter is stored in the
    /// endpoint's metrics so that snapshots include it.
    pub fn register_batch_progress_counter(
        &self,
        endpoint_id: &EndpointId,
        counter: Arc<AtomicU64>,
    ) {
        if let Some(status) = self.outputs.write().get_mut(endpoint_id) {
            status.metrics.batch_records_written = Some(counter);
        }
    }

    /// Number of records buffered by the endpoint or 0 if the endpoint
    /// doesn't exist (the latter is possible if the endpoint is being
    /// destroyed).
    pub fn num_input_endpoint_buffered_records(&self, endpoint_id: &EndpointId) -> u64 {
        match &self.input_status().get(endpoint_id) {
            None => 0,
            Some(endpoint_stats) => endpoint_stats
                .metrics
                .buffered_records
                .load(Ordering::Acquire),
        }
    }

    pub fn num_total_completed_records(&self) -> u64 {
        self.global_metrics
            .total_completed_records
            .load(Ordering::Acquire)
    }

    /// The number of input records whose output every current output endpoint
    /// has transmitted, for a checkpoint to wait on.
    ///
    /// This is [`Self::num_total_completed_records`], lowered to the progress
    /// of each output endpoint.  That count never goes down, but an endpoint
    /// that still owes an initial snapshot or a bootstrap re-emission starts
    /// at zero (see [`Self::add_output`]).  Without this, a checkpoint that
    /// covers no new input does not wait for that output, and a restart from
    /// the checkpoint does not send it again.
    pub fn num_checkpoint_completed_records(&self) -> u64 {
        self.output_status()
            .values()
            .map(|endpoint| endpoint.num_total_processed_input_records())
            .fold(self.num_total_completed_records(), u64::min)
    }

    /// Get information about outstanding output records at each output endpoint.
    ///
    /// Returns a map of output endpoint names to the number of queued records, queued batches, and buffered records.
    pub fn pending_output_records(&self) -> BTreeMap<String, (u64, u64, u64)> {
        let mut pending_output_records = BTreeMap::new();
        for endpoint_stats in self.output_status().values() {
            pending_output_records.insert(
                endpoint_stats.endpoint_name.clone(),
                (
                    endpoint_stats
                        .metrics
                        .queued_records
                        .load(Ordering::Acquire),
                    endpoint_stats
                        .metrics
                        .queued_batches
                        .load(Ordering::Acquire),
                    endpoint_stats
                        .metrics
                        .buffered_records
                        .load(Ordering::Acquire),
                ),
            );
        }

        pending_output_records
    }

    /// Update `global_metrics.total_completed_records` and `global_metrics.total_completed_steps`.
    ///
    /// Must be invoked any time these metrics can change: after every output
    /// produced by an output connector, after each step, and when an output
    /// connector is removed.
    ///
    /// What the circuit has committed is the ceiling, and each output connector
    /// lowers it to what that connector has delivered. Reading the ceiling from
    /// `total_committed_*` rather than from `total_processed_records` and
    /// `total_initiated_steps` is what makes the result independent of when this
    /// runs: the latter two count a step the circuit is still evaluating and
    /// records an open transaction has not committed, which a pipeline with no
    /// output connector left would then report as complete (issue 7169).
    ///
    /// Also updates watermark trackers in input endpoints.
    pub fn update_total_completed_records(&self) {
        // The output status lock holds the set of endpoints still, so the loop below sees each
        // endpoint exactly once. It does not make the whole computation atomic: it is a read lock,
        // so other callers compute their own minimum at the same time, and the ceiling is read
        // before the lock is taken.
        //
        // What makes that safe is that every input grows monotonically, so a stale read can only
        // produce a smaller result, and `fetch_max` below discards it. The caller that wrote the
        // input always computes again afterwards, so no change goes unpublished.
        //
        // `watermarks_update_completed` runs after the lock is dropped because it takes the input
        // status lock, and holding both would complicate reasoning about deadlocks.

        let mut total_completed_records = self.global_metrics.num_total_committed_records();
        let mut total_completed_steps = self.global_metrics.total_committed_steps();

        let output_status = self.output_status();

        for output_ep in output_status.values() {
            total_completed_records =
                total_completed_records.min(output_ep.num_total_processed_input_records());
            total_completed_steps =
                total_completed_steps.min(output_ep.num_total_processed_steps());
        }

        drop(output_status);

        // Use `fetch_max` to ensure that the biggest value wins among multiple writers.
        let old_records = self
            .global_metrics
            .total_completed_records
            .fetch_max(total_completed_records, Ordering::SeqCst);
        if total_completed_records >= old_records {
            self.watermarks_update_completed(total_completed_records);
        }

        self.global_metrics
            .total_completed_steps
            .fetch_max(total_completed_steps, Ordering::SeqCst);
        self.publish_completed_steps(total_completed_steps);
    }

    /// Announce `total_completed_steps` to the completion watchers.
    ///
    /// Only a larger count is announced. Callers race between publishing their count and
    /// announcing it, so the thread with the smaller count can announce last; watchers act on
    /// what they read here, and the Postgres CDC connector acknowledges a write one step early
    /// if it reads a count below the steps that are really complete.
    pub(super) fn publish_completed_steps(&self, total_completed_steps: Step) {
        self.completion_notifier.send_if_modified(|state| {
            if state.total_completed_steps < total_completed_steps {
                state.total_completed_steps = total_completed_steps;
                true
            } else {
                false
            }
        });
    }

    /// Notify input adapters that a checkpoint covering `step` steps has
    /// completed.  Wakes any watchers (e.g. the Postgres CDC connector when
    /// fault tolerance is enabled) that are deferring slot advancement until
    /// a durable checkpoint exists.
    pub fn notify_checkpoint(&self, step: Step) {
        self.checkpoint_notifier.send_if_modified(|current| {
            if *current < step {
                *current = step;
                true
            } else {
                false
            }
        });
    }

    /// Notify all watermark trackers about a new value for `total_completed_records`.
    pub fn watermarks_update_completed(&self, total_completed_records: u64) {
        let ts = Timestamp::now();
        self.inputs.read().values().for_each(|input| {
            input
                .watermarks
                .update_completed(total_completed_records, ts, &input.metrics);
        })
    }

    /// Generate completion token for an endpoint based on the current number of records ingested by this endpoint.
    pub fn completion_token(
        &self,
        endpoint_name: &str,
        endpoint_id: EndpointId,
    ) -> Result<CompletionToken, ControllerError> {
        if let Some(endpoint_stats) = self.input_status().get(&endpoint_id) {
            let num_input_records = endpoint_stats.completion_token(&self.global_metrics);
            Ok(CompletionToken::new(
                self.global_metrics.incarnation_uuid,
                endpoint_id,
                num_input_records,
            ))
        } else {
            Err(ControllerError::unknown_input_endpoint(endpoint_name))
        }
    }

    /// Check completion status of `completion_token`.
    ///
    /// Returns `None` if the token is definitely incomplete, `Some(step)` if it
    /// is complete once `GlobalControllerMetrics::total_completed_steps`
    /// reaches `step`, or an error if the token is invalid.
    pub fn completion_status(
        &self,
        completion_token: &CompletionToken,
    ) -> Result<Option<Step>, ControllerError> {
        if completion_token.incarnation != self.global_metrics.incarnation_uuid {
            return Err(ControllerError::pipeline_restarted(&format!(
                "Completion token was created by a previous incarnation of the pipeline (incarnation uuid: {}) and is not valid for the current incarnation ({}). This indicates that the pipeline was suspended and resumed from a checkpoint or restarted after a failure.",
                completion_token.incarnation, self.global_metrics.incarnation_uuid
            )));
        }

        if let Some(endpoint_stats) = self.input_status().get(&completion_token.endpoint_id) {
            Ok(endpoint_stats.completion_status(completion_token.count))
        } else {
            Err(ControllerError::unknown_endpoint_in_completion_token(
                completion_token.endpoint_id,
            ))
        }
    }

    /// Update the global counters after receiving a new input batch.
    ///
    /// This method is used for all input batches, including inserts that don't
    /// belong to an endpoint, e.g., happen by executing an ad-hoc INSERT query.
    pub(super) fn input_batch_global(&self, amt: BufferSize, circuit_thread_unparker: &Unparker) {
        self.global_metrics.input_batch(amt);

        // Wake the circuit thread for every batch and let [StepTrigger] decide
        // whether to step.
        circuit_thread_unparker.unpark();
    }

    /// Sets the size of the records that input endpoint `endpoint_id` holds
    /// back (see `InputConsumer::set_held`), and wakes up the backpressure
    /// thread, because that can fill or empty the endpoint.
    pub(super) fn set_held(
        &self,
        endpoint_id: EndpointId,
        held: BufferSize,
        backpressure_thread_unparker: &Unparker,
    ) {
        if let Some(endpoint_stats) = self.input_status().get(&endpoint_id) {
            *endpoint_stats.held.lock().unwrap() = held;
            backpressure_thread_unparker.unpark();
        }
    }

    /// Update counters after receiving a new input batch.
    ///
    /// # Arguments
    ///
    /// * `endpoint_id` - id of the input endpoint.
    /// * `amt` - number of bytes and records in the batch.
    /// * `backpressure_thread_unparker` - unparker used to wake up the
    ///   backpressure thread if the endpoint is full.
    pub(super) fn input_batch_from_endpoint(
        &self,
        endpoint_id: EndpointId,
        amt: BufferSize,
        backpressure_thread_unparker: &Unparker,
    ) {
        // There is a potential race condition if the endpoint is currently
        // being removed. In this case, it's safe to ignore this operation.
        if !amt.is_empty() {
            let inputs = self.input_status();
            if let Some(endpoint_stats) = inputs.get(&endpoint_id) {
                let old = endpoint_stats.add_buffered(amt);
                let threshold = endpoint_stats.max_queued();

                fn crossed(old: usize, increment: usize, threshold: usize) -> bool {
                    old < threshold && old + increment >= threshold
                }

                if crossed(old.records, amt.records, threshold.records)
                    || crossed(old.bytes, amt.bytes, threshold.bytes)
                {
                    backpressure_thread_unparker.unpark();
                }
            }
        }
    }

    /// Update counters after receiving an end-of-input event on an input
    /// endpoint.
    ///
    /// # Arguments
    ///
    /// * `endpoint_id` - id of the input endpoint.
    /// * `num_records` - number of records returned by `Parser::eoi`.
    /// * `circuit_thread_unparker` - unparker used to wake up the circuit
    ///   thread if the total number of buffered records exceeds
    ///   `min_batch_size_records`.
    pub fn eoi(
        &self,
        endpoint_id: EndpointId,
        circuit_thread_unparker: &Unparker,
        backpressure_thread_unparker: &Unparker,
    ) {
        if self.global_metrics.num_buffered_input_records() == 0 {
            circuit_thread_unparker.unpark();
        }

        let mut finished = false;

        // Update endpoint counters, no need to wake up the backpressure thread since we
        // won't see any more inputs from this endpoint.
        let inputs = self.input_status();
        if let Some(endpoint_stats) = inputs.get(&endpoint_id) {
            endpoint_stats.eoi();
            finished = endpoint_stats.finished();
        };

        drop(inputs);

        // Check if we can start any paused endpoints waiting for this endpoint to finish.
        // It's possible that the endpoint is at the end of input, but not all of its updates
        // have been processed yet. In this case, `finished` will be `false`, and we will call
        // `start_dependencies` when the endpoint is finished in the `completed()` method below.
        if finished {
            self.start_dependencies(backpressure_thread_unparker);
        }
    }

    /// Endpoint pushed additional records to the circuit.
    pub fn extended(
        &self,
        endpoint_id: EndpointId,
        step_results: StepResults,
        watermarks: Vec<Watermark>,
        circuit_thread_unparker: &Unparker,
        backpressure_thread_unparker: &Unparker,
    ) {
        let inputs = self.input_status();
        let amt = step_results.amt;
        self.global_metrics.consume_buffered_inputs(amt);

        let mut finished = false;

        let stopped = self.stopped_input_status();
        if let Some(endpoint_stats) = inputs.get(&endpoint_id) {
            endpoint_stats.extended(
                step_results,
                watermarks,
                self.num_total_circuit_input_records(),
                self.global_metrics.total_initiated_steps(),
                self.global_metrics.total_completed_steps(),
            );
            finished = endpoint_stats.finished();
            if endpoint_stats.is_removal_requested() {
                // Collect this input, so that the endpoint can be removed.
                self.request_step(circuit_thread_unparker);
            }
        } else if let Some(endpoint_stats) = stopped.as_ref().and_then(|s| s.get(&endpoint_id)) {
            // `stop` removed the endpoint.  If the step in progress waits for
            // this input, it collects it from here, so that it journals it.
            endpoint_stats.extended(
                step_results,
                watermarks,
                self.num_total_circuit_input_records(),
                self.global_metrics.total_initiated_steps(),
                self.global_metrics.total_completed_steps(),
            );
            circuit_thread_unparker.unpark();
        } else {
            // The endpoint was removed before it reported this input. Outside
            // `stop`, that means its reader broke the `InputReader` contract.
            if self.state() != PipelineState::Terminated {
                warn!(
                    "Input endpoint {endpoint_id} reported {} records after its removal",
                    amt.records
                );
            }
            self.orphan_input(amt, circuit_thread_unparker);
        }

        drop(stopped);
        drop(inputs);

        // Check if we can start any paused endpoints waiting for this endpoint to finish.
        if finished {
            self.start_dependencies(backpressure_thread_unparker);
        }
    }

    pub fn enqueue_batch(&self, endpoint_id: EndpointId, num_records: usize) {
        if let Some(endpoint_stats) = self.output_status().get(&endpoint_id) {
            endpoint_stats.enqueue_batch(num_records);
        }
    }

    pub fn buffer_batch(
        &self,
        endpoint_id: EndpointId,
        num_records: usize,
        circuit_thread_unparker: &Unparker,
    ) {
        if let Some(endpoint_stats) = self.output_status().get(&endpoint_id) {
            endpoint_stats.buffer_batch(num_records);
            endpoint_stats.wake_circuit_if_not_full(circuit_thread_unparker);
        };
    }

    /// `processed` is statistics about records processed by the circuit before
    /// this output batch was produced or `None` if the circuit is executing a
    /// transaction.
    pub fn output_batch(
        &self,
        endpoint_id: EndpointId,
        processed: Option<ProcessedRecords>,
        num_records: usize,
        circuit_thread_unparker: &Unparker,
    ) {
        if let Some(endpoint_stats) = self.output_status().get(&endpoint_id) {
            let old = endpoint_stats.output_batch(processed, num_records);

            let new = old - (num_records as u64);
            if new == 0 {
                circuit_thread_unparker.unpark();
            } else {
                endpoint_stats.wake_circuit_if_not_full(circuit_thread_unparker);
            }
        };
        self.update_total_completed_records();
    }

    pub fn update_output_memory(&self, endpoint_id: EndpointId, memory: usize) {
        if let Some(endpoint_stats) = self.output_status().get(&endpoint_id) {
            endpoint_stats
                .metrics
                .memory
                .store(memory as u64, Ordering::Release);
        }
    }

    pub fn output_buffered_batches(&self, endpoint_id: EndpointId, processed: ProcessedRecords) {
        if let Some(endpoint_stats) = self.output_status().get(&endpoint_id) {
            endpoint_stats.output_buffered_batches(processed);
        }
        self.update_total_completed_records();
    }

    /// The endpoint has sent output that neither its queue nor its buffer
    /// held: its output is now up to speed with the output of the circuit
    /// after `processed`.
    pub fn output_progress(&self, endpoint_id: EndpointId, processed: ProcessedRecords) {
        if let Some(endpoint_stats) = self.output_status().get(&endpoint_id) {
            endpoint_stats.output_progress(processed);
        }
        self.update_total_completed_records();
    }

    pub fn output_buffer(&self, endpoint_id: EndpointId, num_bytes: usize, num_records: usize) {
        if let Some(endpoint_stats) = self.output_status().get(&endpoint_id) {
            endpoint_stats.output_buffer(num_bytes, num_records);
        };
    }

    /// Ask every output endpoint to record what it has transmitted once it has
    /// transmitted everything derived from the first `threshold` records the
    /// pipeline ingested.
    ///
    /// Call from the circuit thread when a checkpoint starts;
    /// [`Self::take_output_checkpoint_totals`] collects the readings once the
    /// endpoints have got there.
    pub fn arm_output_checkpoint(&self, threshold: u64) {
        for endpoint_stats in self.output_status().values() {
            endpoint_stats.arm_checkpoint(threshold);
        }
    }

    /// Collect what each output endpoint transmitted for the armed checkpoint,
    /// keyed by endpoint name, and disarm them all.
    ///
    /// An endpoint that never caught up, because it was removed first, is
    /// absent from the result.
    pub fn take_output_checkpoint_totals(&self) -> HashMap<String, TransmittedTotals> {
        self.output_status()
            .values()
            .filter_map(|endpoint_stats| {
                Some((
                    endpoint_stats.endpoint_name.clone(),
                    endpoint_stats.take_checkpoint_totals()?,
                ))
            })
            .collect()
    }

    pub fn output_buffers_full(&self) -> bool {
        self.output_status()
            .values()
            .any(|endpoint_stats| endpoint_stats.is_buffer_full())
    }

    /// Returns the names of output connectors whose buffers are currently full.
    pub fn output_buffers_full_names(&self) -> Vec<String> {
        self.output_status()
            .values()
            .filter_map(|endpoint_stats| {
                if endpoint_stats.is_buffer_full() {
                    Some(endpoint_stats.endpoint_name.clone())
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn parse_error(&self, endpoint_id: EndpointId, tag: Option<&str>, error: &ParseError) {
        if let Some(endpoint_stats) = self.input_status().get(&endpoint_id) {
            endpoint_stats.parse_error(tag, error);
        }
    }

    pub fn encode_error(&self, endpoint_id: EndpointId, tag: Option<&str>, error: &AnyError) {
        if let Some(endpoint_stats) = self.output_status().get(&endpoint_id) {
            endpoint_stats.encode_error(tag, error);
        }
    }

    pub fn input_transport_error(
        &self,
        endpoint_id: EndpointId,
        fatal: bool,
        tag: Option<&str>,
        error: &AnyError,
    ) {
        if let Some(endpoint_stats) = self.input_status().get(&endpoint_id) {
            endpoint_stats.transport_error(fatal, tag, error);
        }
    }

    pub fn output_transport_error(
        &self,
        endpoint_id: EndpointId,
        fatal: bool,
        tag: Option<&str>,
        error: &AnyError,
    ) {
        if let Some(endpoint_stats) = self.output_status().get(&endpoint_id) {
            endpoint_stats.transport_error(fatal, tag, error);
        }
    }

    pub fn update_input_connector_health(&self, endpoint_id: EndpointId, health: ConnectorHealth) {
        if let Some(endpoint_stats) = self.input_status().get(&endpoint_id) {
            endpoint_stats.update_health(health);
        }
    }

    pub fn update_output_connector_health(&self, endpoint_id: EndpointId, health: ConnectorHealth) {
        if let Some(endpoint_stats) = self.output_status().get(&endpoint_id) {
            endpoint_stats.update_health(health);
        }
    }

    /// True if the pipeline has processed all inputs to completion.
    pub fn pipeline_complete(&self) -> bool {
        // All input endpoints (if any) are at end of input.
        for ep in self.input_status().values().filter(|ep| !ep.is_eoi()) {
            let name = &ep.endpoint_name;

            // We don't require HTTP ingress connectors to be at end of input,
            // because the user is in charge of whether more data comes in.
            //
            // We also don't require the clock connector to be at end of input
            // if it's configured to advance only when the user sends a request.
            let ignore = name.contains(".api-ingress-")
                || (name == "now" && self.pipeline_config.global.dev_tweaks.now_http_driven());

            if !ignore {
                return false;
            }
        }

        // All received records have been processed by the circuit.
        let total_input_records = self.num_total_input_records();

        self.num_total_completed_records() == total_input_records
    }

    /// Convert from internal `ControllerStatus` to the public API type in `feldera_types`.
    ///
    /// This function ensures that the "duplicate" types in `feldera_types::adapter_stats`
    /// stay correlated with the original types and won't go out of sync.
    pub fn to_api_type(
        &self,
        ctx: ControllerStatusContext,
    ) -> feldera_types::adapter_stats::ExternalControllerStatus {
        use feldera_types::adapter_stats;

        let total_processed_records = self
            .global_metrics
            .total_processed_records
            .load(Ordering::Acquire);

        #[allow(clippy::manual_unwrap_or_default)]
        #[allow(clippy::manual_unwrap_or)]
        let global_metrics = adapter_stats::ExternalGlobalControllerMetrics {
            // The same state as `/status` (see `GlobalControllerMetrics::reported_state`).
            state: match self.global_metrics.reported_state() {
                PipelineState::Paused => adapter_stats::PipelineState::Paused,
                PipelineState::Running => adapter_stats::PipelineState::Running,
                PipelineState::Terminated => adapter_stats::PipelineState::Terminated,
            },
            bootstrap_in_progress: self
                .global_metrics
                .bootstrap_in_progress
                .load(Ordering::Acquire),
            transaction_status: match ctx.transaction_info.transaction_state {
                TransactionState::None => adapter_stats::TransactionStatus::NoTransaction,
                TransactionState::Started { .. } => {
                    adapter_stats::TransactionStatus::TransactionInProgress
                }
                TransactionState::Committing { .. } => {
                    adapter_stats::TransactionStatus::CommitInProgress
                }
            },
            transaction_msecs: ctx
                .transaction_info
                .transaction_state
                .start_time()
                .and_then(|start| start.elapsed().as_millis().try_into().ok()),
            transaction_records: ctx
                .transaction_info
                .transaction_state
                .processed_records()
                .map(|n| total_processed_records - n),
            transaction_id: if let Some(tid) = ctx.transaction_info.transaction_state.tid() {
                // The current transaction ID.
                tid
            } else if let Some(tid) = ctx.transaction_info.initiators.transaction_id {
                // The transaction that will start when we execute a step.
                tid
            } else {
                // No transaction
                0
            },
            commit_progress: self.global_metrics.commit_progress.lock().unwrap().clone(),
            concurrent_bootstrap_phase: self.global_metrics.concurrent_bootstrap_phase(),
            concurrent_bootstrap_progress: self
                .global_metrics
                .concurrent_bootstrap_progress
                .lock()
                .unwrap()
                .clone(),
            transaction_initiators: ctx.transaction_info.initiators.to_api_type(),
            start_time: self.global_metrics.start_time,
            incarnation_uuid: self.global_metrics.incarnation_uuid,
            initial_start_time: self.global_metrics.initial_start_time,
            storage_bytes: self.global_metrics.storage_bytes.load(Ordering::Relaxed),
            storage_mb_secs: self.global_metrics.storage_mb_secs.load(Ordering::Relaxed),
            disk_total_bytes: ctx.disk_usage.map(|usage| usage.total_bytes),
            disk_available_bytes: ctx.disk_usage.map(|usage| usage.available_bytes),
            uptime_msecs: (Timestamp::now() - self.global_metrics.start_time)
                .as_millis()
                .try_into()
                .unwrap_or(0),
            rss_bytes: process_rss_bytes().unwrap_or_else(|| {
                error!("Failed to fetch process RSS");
                0
            }),
            memory_pressure: ctx.memory_pressure,
            memory_pressure_epoch: ctx.memory_pressure_epoch,
            cpu_msecs: match ProcessTime::try_now() {
                Ok(time) => time.as_duration().as_millis() as u64,
                Err(e) => {
                    error!("Failed to fetch process times: {e}");
                    0
                }
            },
            runtime_elapsed_msecs: self
                .global_metrics
                .runtime_elapsed_msecs
                .load(Ordering::Relaxed),
            buffered_input_records: self
                .global_metrics
                .buffered_input_records
                .load(Ordering::Acquire),
            buffered_input_bytes: self
                .global_metrics
                .buffered_input_bytes
                .load(Ordering::Acquire),
            total_input_records: self
                .global_metrics
                .total_input_records
                .load(Ordering::Acquire),
            total_input_bytes: self
                .global_metrics
                .total_input_bytes
                .load(Ordering::Acquire),
            total_processed_records,
            total_processed_bytes: self
                .global_metrics
                .total_processed_bytes
                .load(Ordering::Acquire),
            total_completed_records: self
                .global_metrics
                .total_completed_records
                .load(Ordering::Acquire),
            output_stall_msecs: self
                .global_metrics
                .current_output_stall_duration()
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
            total_initiated_steps: self.global_metrics.total_initiated_steps(),
            total_completed_steps: self.global_metrics.total_completed_steps(),
            pipeline_complete: ctx.pipeline_complete,
            platform_version: option_env!("FELDERA_PLATFORM_VERSION")
                .unwrap_or(env!("CARGO_PKG_VERSION"))
                .to_string(),
            runtime_version: crate::controller::checkpoint::runtime_version().to_string(),
        };

        // Convert input endpoints and sort by endpoint_name to match serialize_inputs behavior
        let mut inputs: Vec<_> = self
            .input_status()
            .values()
            .map(|input| input.to_api_type(ctx.include_connector_errors))
            .collect();
        inputs.sort_by(|ep1, ep2| ep1.endpoint_name.cmp(&ep2.endpoint_name));

        // Convert output endpoints and sort by endpoint_name to match serialize_outputs behavior
        let mut outputs: Vec<_> = self
            .output_status()
            .values()
            .map(|output| output.to_api_type(ctx.include_connector_errors))
            .collect();
        outputs.sort_by(|ep1, ep2| ep1.endpoint_name.cmp(&ep2.endpoint_name));

        adapter_stats::ExternalControllerStatus {
            global_metrics,
            suspend_error: ctx.suspend_error.err(),
            checkpoint_activity: Some(ctx.checkpoint_activity),
            permanent_checkpoint_errors: ctx.permanent_checkpoint_errors,
            inputs,
            outputs,
            host_metrics: Vec::new(),
        }
    }

    /// Inserts `(endpoint_id, endpoint)` into `self.inputs`, then calls
    /// `open()` and assigns the reader that it returns into the newly inserted
    /// entry.
    ///
    /// Returns an error if the new endpoint would have a duplicate name, if
    /// `open()` returns an error, or if the pipeline stops before or during
    /// `open()`.  In each case, the final state is that the endpoint is not
    /// inserted.
    pub fn insert_input_endpoint<F>(
        &self,
        endpoint_id: u64,
        endpoint: InputEndpointStatus,
        open: F,
    ) -> Result<(), ControllerError>
    where
        F: FnOnce() -> Result<Box<dyn InputReader>, AnyError>,
    {
        let endpoint_name = endpoint.endpoint_name.clone();
        let text_in_log = crate::transport::transport_error_text_in_log(
            &endpoint.config.connector_config.transport,
        );

        // Register the endpoint, so that if the the `open` call below signals
        // `eoi` to the controller, the eoi status is recorded and not dropped
        // on the floor.
        let mut status = self.inputs.write();
        // `stop` sets `Terminated` before it clears the inputs under this
        // lock, so a stop that already ran is visible here and a later one
        // removes the entry below.
        if self.state() == PipelineState::Terminated {
            return Err(Self::pipeline_stopped(&endpoint_name));
        }
        if status.values().any(|ep| ep.endpoint_name == endpoint_name) {
            return Err(ControllerError::duplicate_input_endpoint(endpoint_name));
        }
        status.insert(endpoint_id, endpoint);
        drop(status);

        match open() {
            Ok(reader) => {
                let reader: Arc<dyn InputReader> = Arc::from(reader);
                match self.inputs.write().get_mut(&endpoint_id) {
                    Some(endpoint) => {
                        endpoint.reader = Some(reader);
                        Ok(())
                    }
                    None => {
                        // `stop` removed the endpoint while `open` ran.
                        reader.disconnect();
                        Err(Self::pipeline_stopped(&endpoint_name))
                    }
                }
            }
            Err(e) => {
                self.inputs.write().remove(&endpoint_id);
                Err(
                    ControllerError::input_transport_error(&endpoint_name, true, e)
                        .with_text_in_log(text_in_log),
                )
            }
        }
    }

    fn pipeline_stopped(endpoint_name: &str) -> ControllerError {
        ControllerError::input_transport_error(
            endpoint_name,
            true,
            anyhow!("the pipeline stopped while the endpoint was being added"),
        )
    }
}

/// Keep in sync with feldera_types::ExternalInputEndpointMetrics
pub struct InputEndpointMetrics {
    /// Total bytes pushed to the endpoint since it was created.
    pub total_bytes: AtomicU64,

    /// Total records pushed to the endpoint since it was created.
    pub total_records: AtomicU64,

    /// Number of records currently buffered by the endpoint
    /// (not yet consumed by the circuit).
    pub buffered_records: AtomicU64,

    /// Number of bytes currently buffered by the endpoint
    /// (not yet consumed by the circuit).
    pub buffered_bytes: AtomicU64,

    /// Number of records pushed from the endpoint's queue to the circuit.
    ///
    /// Equal to `total_records - buffered_records` in steady state.
    pub circuit_input_records: AtomicU64,

    /// Number of bytes pushed from the endpoint's queue to the circuit.
    ///
    /// Equal to `total_bytes - buffered_bytes` in steady state.
    pub circuit_input_bytes: AtomicU64,

    /// Number of records in the most recent non-empty batch pushed from the
    /// endpoint's queue to the circuit.
    pub latest_batch_records: AtomicU64,

    /// Number of bytes in the most recent non-empty batch pushed from the
    /// endpoint's queue to the circuit.
    pub latest_batch_bytes: AtomicU64,

    pub num_transport_errors: AtomicU64,

    pub num_parse_errors: AtomicU64,

    pub end_of_input: AtomicBool,

    pub processing_latency_micros_histogram: Mutex<SlidingHistogram>,

    pub completion_latency_micros_histogram: Mutex<SlidingHistogram>,
}

impl Default for InputEndpointMetrics {
    fn default() -> Self {
        Self {
            total_bytes: AtomicU64::new(0),
            total_records: AtomicU64::new(0),
            buffered_records: AtomicU64::new(0),
            buffered_bytes: AtomicU64::new(0),
            circuit_input_records: AtomicU64::new(0),
            circuit_input_bytes: AtomicU64::new(0),
            latest_batch_records: AtomicU64::new(0),
            latest_batch_bytes: AtomicU64::new(0),
            num_transport_errors: AtomicU64::new(0),
            num_parse_errors: AtomicU64::new(0),
            end_of_input: AtomicBool::new(false),
            processing_latency_micros_histogram: Mutex::new(Self::processing_latency_histogram()),
            completion_latency_micros_histogram: Mutex::new(Self::completion_latency_histogram()),
        }
    }
}

impl InputEndpointMetrics {
    pub fn to_api_type(&self) -> ExternalInputEndpointMetrics {
        ExternalInputEndpointMetrics {
            total_bytes: self.total_bytes.load(Ordering::Relaxed),
            total_records: self.total_records.load(Ordering::Relaxed),
            buffered_records: self.buffered_records.load(Ordering::Relaxed),
            buffered_bytes: self.buffered_bytes.load(Ordering::Relaxed),
            latest_batch_records: self.latest_batch_records.load(Ordering::Relaxed),
            latest_batch_bytes: self.latest_batch_bytes.load(Ordering::Relaxed),
            num_transport_errors: self.num_transport_errors.load(Ordering::Relaxed),
            num_parse_errors: self.num_parse_errors.load(Ordering::Relaxed),
            end_of_input: self.end_of_input.load(Ordering::Relaxed),
            processing_latency_p99_micros: self.processing_latency_p99_micros(),
        }
    }

    /// 99th percentile processing latency in microseconds over the sliding
    /// histogram's window, or `None` if the endpoint has no samples. See
    /// [`ExternalInputEndpointMetrics::processing_latency_p99_micros`] for what
    /// the window covers.
    fn processing_latency_p99_micros(&self) -> Option<u64> {
        self.processing_latency_micros_histogram
            .lock()
            .ok()?
            .snapshot()
            .quantile(0.99)
    }
}

// Latency histogram creation functions.
impl InputEndpointMetrics {
    pub fn processing_latency_histogram() -> SlidingHistogram {
        SlidingHistogram::new(10_000, Duration::from_secs(600))
    }

    pub fn completion_latency_histogram() -> SlidingHistogram {
        SlidingHistogram::new(10_000, Duration::from_secs(600))
    }
}

#[derive(Debug)]
pub struct StepResults {
    pub amt: BufferSize,
    pub resume: Option<Resume>,
}

#[derive(Debug)]
pub struct MissingReplay;

impl TryFrom<StepResults> for InputLog {
    type Error = MissingReplay;

    fn try_from(results: StepResults) -> Result<Self, Self::Error> {
        match results.resume {
            Some(Resume::Replay { seek, replay, hash }) => Ok(InputLog {
                data: replay,
                metadata: seek,
                checksums: InputChecksums {
                    num_records: results.amt.records as u64,
                    hash,
                },
            }),
            _ => Err(MissingReplay),
        }
    }
}

const MAX_TOKENLIST_LEN: usize = 1_000_000;

/// Tracks the set of tokens issued by the connector and the state needed to report
/// completion status for these tokens.
///
/// # Processing
///
/// Processing a token has two phases:
///
/// 1. Initialize the token consists as just the number of records ingested *by
///    the connector* at the time it was created.  After the circuit ingests all
///    of the records associated with the token, we additionally label the token
///    with the step in which the last record was ingested.
///
/// 2. Wait until all of the records output for the labeled step have been sent
///    to the output connector, by watching the `total_completed_steps` counter.
///
/// # Garbage collection
///
/// A new token is generated on each /completion_token API call, as well as for each
/// HTTP /ingress request. We therefore need to be careful to bound the number of tokens
/// in the list.
///
/// We do this by removing all except one token whose global offset is `<= total_completed_records`
/// from the list.  This bounds the number of tokens to the size of the connectors
/// input queue + the number of inputs currently in the circuit of buffered in the output
/// connectors, which can be quite large. Therefore we additionally bound the list to `MAX_TOKENLIST_LEN`
/// tokens, dropping the oldest token when queue is full. This is safe (i.e., we can never
/// report an operation that hasn't been completed as completed), but it can delay the
/// completion notification. In the worst case, if there are always `> MAX_TOKENLIST_LEN` incomplete
/// tokens in the queue, we will never issue any completion notifications, but that's
/// probably ok, as this means that no one's waiting for these tokens.
#[repr(transparent)]
struct TokenList(Mutex<TokenListInner>);

struct TokenListInner {
    /// List of (token, step) mappings.
    token_list: VecDeque<(u64, Option<Step>)>,
}

impl TokenListInner {
    fn new() -> Self {
        Self {
            token_list: VecDeque::new(),
        }
    }

    /// Perform queue maintenance.
    ///
    /// Invoked when a new token is pushed to the queue or when additional records are pushed from
    /// the connector to the circuit.
    ///
    /// * Set `total_initiated_steps` as the step for all tokens that are <= connector_input_records
    ///   and that don't have a step yet.
    /// * GC all but one token whose step is `< total_completed_steps`.
    /// * Remove tokens that exceed queue capacity.
    ///
    /// # Arguments
    ///
    /// * `connector_circuit_input_records` - total number of inputs **from this connector** ingested by the circuit.
    /// * `total_initiated_steps` - Number of steps that have been initiated.
    /// * `total_completed_steps` - Number of steps whose output has been delivered to connectors
    fn update(
        &mut self,
        connector_circuit_input_records: u64,
        total_initiated_steps: Step,
        total_completed_steps: Step,
    ) {
        // Label all unlabeled tokens <= `connector_circuit_input_records` with `total_initiated_steps`.
        let first_unlabeled = self
            .token_list
            .partition_point(|(_token, label)| label.is_some());

        for (token, label) in self.token_list.range_mut(first_unlabeled..) {
            if *token <= connector_circuit_input_records {
                *label = Some(total_initiated_steps)
            } else {
                break;
            }
        }

        // Delete all but one token whose global offset is `<= total_completed_steps`.
        let first_completed = self.token_list.partition_point(|(_token, label)| {
            if let Some(label) = label {
                *label <= total_completed_steps
            } else {
                false
            }
        });
        if first_completed > 0 {
            self.token_list.drain(0..first_completed - 1);
        }

        // If we've overflowed, delete the newest ones so that the old ones have
        // a chance to complete.
        self.token_list.truncate(MAX_TOKENLIST_LEN);
    }

    /// Create a token to track records ingested by the connector up to now.
    ///
    /// # Arguments
    ///
    /// * `token_input_records` - the number of records queued by the connector so far
    ///   (not all of these record have been pushed to the circuit).
    fn add_token(&mut self, token_input_records: u64) {
        // Don't track more than one token for the same offset.
        if let Some((token, _label)) = self.token_list.back() {
            // The number of ingested records grows monotonically.
            debug_assert!(*token <= token_input_records);
            if *token >= token_input_records {
                return;
            }
        }

        self.token_list.push_back((token_input_records, None));
    }

    /// Check completion status of `token`, an offset in the connector's input stream.
    ///
    /// Returns `None` if the token is definitely incomplete, or `Some(step)` if
    /// it is complete once [GlobalControllerMetrics::total_completed_steps]
    /// reaches `step`.
    fn completion_status(&self, token: u64) -> Option<Step> {
        // The first queued token `>= token`.
        let nearest_index = self
            .token_list
            .partition_point(|(queue_token, _label)| *queue_token < token);

        if let Some((_token, label)) = self.token_list.get(nearest_index) {
            *label
        } else {
            warn!("Client requested completion status of unknown token {token}");
            None
        }
    }
}

impl TokenList {
    fn new() -> Self {
        Self(Mutex::new(TokenListInner::new()))
    }
    fn update(
        &self,
        connector_circuit_input_records: u64,
        total_initiated_steps: Step,
        total_completed_steps: Step,
    ) {
        self.0.lock().unwrap().update(
            connector_circuit_input_records,
            total_initiated_steps,
            total_completed_steps,
        );
    }

    fn add_token(&self, token_input_records: u64) {
        self.0.lock().unwrap().add_token(token_input_records);
    }

    /// Check completion status of `token`, an offset in the connector's input stream.
    ///
    /// Returns `None` if the token is definitely incomplete, or `Some(step)` if
    /// it is complete once [GlobalControllerMetrics::total_completed_steps]
    /// reaches `step`.
    fn completion_status(&self, token: u64) -> Option<Step> {
        self.0.lock().unwrap().completion_status(token)
    }
}

/// Tracks how records ingested by the endpoint are processed by the pipeline.
///
/// ## Watermarks
///
/// A watermark is a marker associated with a batch of records ingested by the endpoint.
/// It consists of the timestamp when the connector started receiving data from the wire
/// and optional transport-specific metadata that identifies the position in the input
/// data stream, e.g., Kafka offset.
///
/// ## Processing latency and completion latency
///
/// **Processing latency** is the time it takes the pipeline to process a batch of records from
/// when they are ingested from the wire to when the circuit completes processing these records.
/// This includes: parsing, queuing, and processing by the circuit.
///
/// **Completion latency** includes processing latency plus the time it takes the pipeline to push
/// outputs to all output endpoints (this includes output buffering delay if
/// output buffers are enabled for some endpoints).
///
/// ```text
///             ┌──────────────────────────────────────────────────────────────────────────────┐
///             │                               Feldera                                        │
///             │                                                                              │
///          ┌──│──►input connector──────┐                              ┌────►output connector─│───┐
///          │  │                        │                              │                      │   │
///          │  │                        │                              │                      │   │
///          │  │                        │                              │                      │   │
///          │  │                        ▼                              │                      │   ▼
/// data source │                   input queue ──────►circuit─────►output queue               │ data sink
///             │                                                                              │
///             │                                                                              │
///             └──────────────────────────────────────────────────────────────────────────────┘
///
///                        1. end-to-end latency
/// ────────────────────────────────────────────────────────────────────────────────────────────►
///
///                        2. processing latency
///               ──────────────────────────────────────────────────────►
///
///                        3. completion latency
///               ──────────────────────────────────────────────────────────────────────────────►
/// ```
///
/// ## Tracking
///
/// Watermark tracking starts when the connector pushes a batch of records to the circuit before
/// the circuit performs a step. It notifies the circuit about the number of ingested records
/// via `extended()` call, and provides a list of watermarks, which indicate what input data will
/// be processed when the step completes, e.g.,:
/// * 100 records ingested at time t1, that corresponds to Kafka offsets 12000
/// * 100 records ingested at time t2, that corresponds to Kafka offsets 12100
/// * ...
///
/// When the step completes, the controller marks all watermarks belonging to the data processed in this step
/// as processed and adds the processed_at timestamp to them.
///
/// Later, when the outputs produced by this step have been pushed to all output endpoints,
/// the controller marks these watermarks as completed and updates two histograms: processing latency
/// and completion latency.
///
/// In addition, the controller keeps track of two watermarks whose metadata is not `None` and
/// reports them via the `/status` API: the latest watermark that the circuit has taken in, which
/// moves during a transaction too, and the latest completed watermark. These allow clients to
/// track how far their input data has been processed by the pipeline.
#[repr(transparent)]
pub(crate) struct WatermarkTracker(Mutex<WatermarkTrackerInner>);

impl WatermarkTracker {
    fn new() -> Self {
        Self(Mutex::new(WatermarkTrackerInner::new()))
    }

    fn append(&self, watermarks: Vec<Watermark>, global_offset: u64) {
        self.0.lock().unwrap().append(watermarks, global_offset);
    }

    /// Called when `total_processed_records` changes. Updates processed_at timestamps and
    /// `circuit_input_watermark`.
    fn update_processed(&self, processed_records: u64, ts: Timestamp) {
        self.0
            .lock()
            .unwrap()
            .update_processed(processed_records, ts);
    }

    /// Called when `total_completed_records` changes. Updates histograms, `completed_watermark`,
    /// and removes completed watermarks from the list.
    fn update_completed(
        &self,
        completed_records: u64,
        ts: Timestamp,
        metrics: &InputEndpointMetrics,
    ) {
        self.0
            .lock()
            .unwrap()
            .update_completed(completed_records, ts, metrics);
    }

    #[allow(dead_code)]
    pub(crate) fn debug(&self) -> String {
        format!("{:?}", self.0.lock().unwrap())
    }

    pub fn completed_watermark(&self) -> Option<CompletedWatermark> {
        self.0.lock().unwrap().completed_watermark.clone()
    }

    /// Returns the latest watermark with metadata that the circuit has taken in, if any.
    pub fn circuit_input_watermark(&self) -> Option<CircuitInputWatermark> {
        self.0.lock().unwrap().circuit_input_watermark.clone()
    }
}

/// Bound the number of tracked watermarks to avoid unbounded memory growth.
const MAX_TRACKED_WATERMARKS: usize = 10_000;

#[derive(Debug)]
struct WatermarkTrackerInner {
    /// The furthest `total_completed_records` value reported by the controller.
    ///
    /// Whichever thread recomputes the completion frontier reports it, so reports arrive out of
    /// order and this keeps the furthest one. Nothing reads the field except the derived `Debug`
    /// that [`WatermarkTracker::debug`] prints, so this doc is its whole contract.
    total_completed_records: u64,

    /// The last `total_processed_records` value reported by the controller.
    total_processed_records: u64,

    /// Not-yet-completed watermarks with metadata=None, in the order they were added.
    watermark_list: VecDeque<WatermarkListEntry>,

    /// Not-yet-completed watermarks with metadata, in the order they were added.
    /// We keep these watermarks separate so that a large number of watermarks without
    /// metadata doesn't cause us to lose all watermarks with metadata, which are necessary
    /// to implement frontier tracking.
    ///
    /// When the list is full, a new watermark replaces the newest one.
    watermark_with_metadata_list: VecDeque<WatermarkListEntry>,

    /// The latest completed watermark with non-empty metadata, if any.
    completed_watermark: Option<CompletedWatermark>,

    /// The latest watermark with non-empty metadata that the circuit has taken in, if any.
    circuit_input_watermark: Option<CircuitInputWatermark>,
}

impl WatermarkTrackerInner {
    fn new() -> Self {
        Self {
            total_completed_records: 0,
            total_processed_records: 0,
            watermark_list: VecDeque::new(),
            watermark_with_metadata_list: VecDeque::new(),
            completed_watermark: None,
            circuit_input_watermark: None,
        }
    }

    fn append(&mut self, watermarks: Vec<Watermark>, global_offset: u64) {
        for watermark in watermarks {
            if watermark.metadata.is_some() {
                // Keep the queue bounded. When it is full, the new watermark replaces the newest
                // one, so that older watermarks keep their chance to complete and the queue keeps
                // the latest position in the input stream.
                if self.watermark_with_metadata_list.len() >= MAX_TRACKED_WATERMARKS {
                    self.watermark_with_metadata_list.pop_back();
                }

                self.watermark_with_metadata_list
                    .push_back(WatermarkListEntry {
                        watermark,
                        global_offset,
                        processed_at: None,
                    });
            } else {
                if self.watermark_list.len() >= MAX_TRACKED_WATERMARKS {
                    continue;
                }
                self.watermark_list.push_back(WatermarkListEntry {
                    watermark,
                    global_offset,
                    processed_at: None,
                });
            }
        }
    }

    fn update_processed(&mut self, processed_records: u64, ts: Timestamp) {
        self.total_processed_records = processed_records;

        mark_processed(&mut self.watermark_list, processed_records, ts);
        if let Some(entry) = mark_processed(
            &mut self.watermark_with_metadata_list,
            processed_records,
            ts,
        ) && let Some(metadata) = &entry.watermark.metadata
        {
            self.circuit_input_watermark = Some(CircuitInputWatermark {
                metadata: metadata.clone(),
                ingested_at: entry.watermark.timestamp,
                processed_at: ts,
            });
        }
    }

    fn update_completed(
        &mut self,
        completed_records: u64,
        ts: Timestamp,
        metrics: &InputEndpointMetrics,
    ) {
        // Callers race, so this can arrive out of order. Work from the furthest count reached, so
        // that the queues below and the count this reports describe the same frontier. Popping
        // against a stale smaller count would pop nothing the larger call had not already popped.
        let completed_records = self.total_completed_records.max(completed_records);
        self.total_completed_records = completed_records;

        while let Some(entry) = self.watermark_list.front() {
            if entry.global_offset <= completed_records {
                let entry = self.watermark_list.pop_front().unwrap();

                let processed_at = entry.processed_at.unwrap_or(ts);

                if let Ok(mut histogram) = metrics.processing_latency_micros_histogram.lock() {
                    histogram.record(
                        processed_at.as_microsecond() - entry.watermark.timestamp.as_microsecond(),
                    )
                };

                if let Ok(mut histogram) = metrics.completion_latency_micros_histogram.lock() {
                    histogram
                        .record(ts.as_microsecond() - entry.watermark.timestamp.as_microsecond())
                };
            } else {
                break;
            }
        }

        while let Some(entry) = self.watermark_with_metadata_list.front() {
            if entry.global_offset <= completed_records {
                let entry = self.watermark_with_metadata_list.pop_front().unwrap();

                let processed_at = entry.processed_at.unwrap_or(ts);

                if let Ok(mut histogram) = metrics.processing_latency_micros_histogram.lock() {
                    histogram.record(
                        processed_at.as_microsecond() - entry.watermark.timestamp.as_microsecond(),
                    )
                };

                if let Ok(mut histogram) = metrics.completion_latency_micros_histogram.lock() {
                    histogram
                        .record(ts.as_microsecond() - entry.watermark.timestamp.as_microsecond())
                };

                if let Some(metadata) = entry.watermark.metadata {
                    self.completed_watermark = Some(CompletedWatermark {
                        metadata,
                        ingested_at: entry.watermark.timestamp,
                        processed_at,
                        completed_at: ts,
                    })
                };
            } else {
                break;
            }
        }
    }
}

#[derive(Debug)]
struct WatermarkListEntry {
    watermark: Watermark,
    global_offset: u64,
    processed_at: Option<Timestamp>,
}

/// Sets `processed_at` to `ts` in the entries of `list` that `processed_records` covers and that
/// are not yet processed.
///
/// # Arguments
///
/// * `list` - not-yet-completed watermarks, in the order they were added.
/// * `processed_records` - the new value of `total_processed_records`.
/// * `ts` - the time when the circuit finished processing the records.
///
/// # Returns
///
/// The newest entry that this call marks, or `None` if it marks none.
fn mark_processed(
    list: &mut VecDeque<WatermarkListEntry>,
    processed_records: u64,
    ts: Timestamp,
) -> Option<&WatermarkListEntry> {
    // The processed entries come first, because entries are marked in the order they were added.
    let first_unprocessed = list.partition_point(|entry| entry.processed_at.is_some());
    let mut newest = None;
    for entry in list.range_mut(first_unprocessed..) {
        if entry.global_offset > processed_records {
            break;
        }
        entry.processed_at = Some(ts);
        newest = Some(&*entry);
    }
    newest
}

/// Input endpoint status information.
///
/// Keep in sync with [feldera_types::adapter_stats::ExternalInputEndpointStatus]
/// An input endpoint that [ControllerStatus::request_input_removal] marked.
pub(super) struct RequestedRemoval {
    pub reader: Option<Arc<dyn InputReader>>,
    pub endpoint_name: String,
    /// The endpoint holds input that the circuit thread has not collected.
    pub has_progress: bool,
}

pub struct InputEndpointStatus {
    pub endpoint_name: String,

    redactor: Arc<SecretRedactor>,

    /// Endpoint configuration (doesn't change).
    pub config: InputEndpointConfig,

    /// The backpressure thresholds that `config` sets, from its
    /// `max_queued_records` and `max_queued_size`.
    configured_max_queued: BufferSize,

    /// This host's backpressure thresholds.  These are
    /// `configured_max_queued`, except that each host of a distributed
    /// connector gets its share of them (see [Self::set_share]).
    max_queued: BufferSize,

    /// Performance metrics.
    pub metrics: InputEndpointMetrics,

    /// The first fatal error that occurred at the endpoint.
    pub fatal_error: Mutex<Option<String>>,

    /// Recent transport errors.
    pub transport_errors: Mutex<ConnectorErrorList>,

    /// Recent parse errors.
    pub parse_errors: Mutex<ConnectorErrorList>,

    /// Health status of the connector.
    pub health: Mutex<Option<ConnectorHealth>>,

    /// Watches the calls to the endpoint's preprocessor, if it has one.
    pub preprocessor_watchdog: Option<PreprocessorWatchdog>,

    /// A description of the preprocessor calls of the endpoint that are in
    /// progress for more than the maximum allowed call duration, for example
    /// `preprocessor 'decrypt': 3 of 4 instances have a call in progress for
    /// more than 10s`.  `None` if no call is late.
    pub preprocessor_stall: Mutex<Option<String>>,

    /// Progress within the latest step.
    pub progress: Mutex<Option<StepResults>>,

    /// May be None during endpoint initialization.
    pub reader: Option<Arc<dyn InputReader>>,

    /// Endpoint support for fault tolerance.
    pub fault_tolerance: Option<FtModel>,

    /// The resume features that the endpoint knows (see
    /// [InputEndpoint::resume_features]).
    ///
    /// [InputEndpoint::resume_features]: feldera_adapterlib::transport::InputEndpoint::resume_features
    pub resume_features: &'static [&'static str],

    /// Endpoint has been paused by the user.
    ///
    /// When `true`, the endpoint doesn't produce any data even when the pipeline
    /// is running.
    ///
    /// This flag is set to `true` on startup if the `paused` flag in the
    /// endpoint configuration is `true`. At runtime, the value of the flag is
    /// controlled via the `/tables/<table_name>/connectors/<connector_name>/start` and
    /// `/tables/<table_name>/connectors/<connector_name>/pause` endpoints.
    pub paused: AtomicBool,

    /// Endpoint is currently a barrier checkpointing and suspend.
    ///
    /// An endpoint blocks checkpoint and suspend if its current input position
    /// is not one where it can resume.  In such a case, the user can still
    /// request checkpoint and suspend, which will be carried out as soon as the
    /// endpoint or endpoints advance beyond the barriers.
    pub barrier: AtomicBool,

    /// The size of the records that a synchronized connector holds back,
    /// because its floor does not admit them yet (see
    /// `InputConsumer::set_held`).  They count toward the queue limits, but
    /// not toward the records buffered for a step.
    held: Mutex<BufferSize>,

    /// The endpoint has been disconnected and waits for the circuit thread to
    /// remove it, which it does between steps once it has collected the
    /// endpoint's last input.  See `ControllerInner::disconnect_input`.
    removal_requested: AtomicBool,

    /// Connector-specific metrics for Prometheus export, registered via
    /// [`crate::InputConsumer::set_custom_metrics`].
    pub custom_metrics: Option<Arc<dyn ConnectorMetrics>>,

    /// Completion tokens associated with the endpoint.
    completion_tokens: TokenList,

    /// Tracks the endpoint's watermarks, and its completed and circuit input frontiers.
    pub(crate) watermarks: WatermarkTracker,

    /// Runs inside [Self::completion_token] just before the token is added.
    #[cfg(test)]
    completion_token_hook: Mutex<Option<CompletionTokenHook>>,
}

#[cfg(test)]
type CompletionTokenHook = Box<dyn FnOnce(&InputEndpointStatus) + Send>;

impl InputEndpointStatus {
    /// Convert the endpoint status to the API type.
    ///
    /// If `full` is true, generates a full version of the endpoint status,
    /// including the list of errors. This status can be returned via the
    /// `/tables/<table_name>/connectors/<connector_name>/status` endpoint.
    ///
    /// If `full` is false, generates a trimmed version of the endpoint status,
    /// not including the list of errors. This status can be returned via the
    /// `/stats` endpoint.
    pub fn to_api_type(&self, full: bool) -> ExternalInputEndpointStatus {
        ExternalInputEndpointStatus {
            endpoint_name: self.endpoint_name.clone(),
            config: feldera_types::adapter_stats::ShortEndpointConfig {
                stream: self.config.stream.clone().into_owned(),
            },
            metrics: self.metrics.to_api_type(),
            fatal_error: self.fatal_error(),
            parse_errors: if full {
                Some(self.parse_errors.lock().unwrap().to_api_type())
            } else {
                None
            },
            transport_errors: if full {
                Some(self.transport_errors.lock().unwrap().to_api_type())
            } else {
                None
            },
            health: self.health(),
            paused: self.is_paused_by_user(),
            barrier: self.is_barrier(),
            completed_frontier: self.watermarks.completed_watermark(),
            circuit_input_frontier: self.watermarks.circuit_input_watermark(),
        }
    }

    /// Combines the health that the connector reports with the preprocessor
    /// stall information.
    pub fn health(&self) -> Option<ConnectorHealth> {
        // The stall is stored apart from `health`, so a late preprocessor call
        // does not overwrite the health that the connector reports.
        let health = self.health.lock().unwrap().clone();
        let Some(stall) = self.preprocessor_stall.lock().unwrap().clone() else {
            return health;
        };
        // An unhealthy connector keeps its own description, after the stall.
        let description = match health {
            Some(ConnectorHealth {
                status: ConnectorHealthStatus::Unhealthy,
                description: Some(description),
            }) => format!("{stall}; {description}"),
            _ => stall,
        };
        Some(ConnectorHealth::unhealthy(&description))
    }
}

impl InputEndpointStatus {
    pub fn new(
        endpoint_name: &str,
        config: InputEndpointConfig,
        fault_tolerance: Option<FtModel>,
        initial_statistics: Option<&CheckpointInputEndpointMetrics>,
        preprocessor_watchdog: Option<PreprocessorWatchdog>,
        redactor: Arc<SecretRedactor>,
    ) -> Self {
        let paused_by_user =
            config.connector_config.paused || config.connector_config.start_after.is_some();

        // When resuming from a checkpoint, restore the recent error messages
        // alongside the counters.
        let transport_errors = initial_statistics
            .map(|s| ConnectorErrorList::from_api_type(s.transport_errors.clone(), &redactor))
            .unwrap_or_default();
        let parse_errors = initial_statistics
            .map(|s| ConnectorErrorList::from_api_type(s.parse_errors.clone(), &redactor))
            .unwrap_or_default();

        let configured_max_queued = BufferSize {
            records: config.connector_config.max_queued_records() as usize,
            bytes: config.connector_config.max_queued_bytes() as usize,
        };
        Self {
            endpoint_name: endpoint_name.to_string(),
            configured_max_queued,
            max_queued: configured_max_queued,
            config,
            metrics: initial_statistics
                .map_or(InputEndpointMetrics::default(), |initial_statistics| {
                    initial_statistics.into()
                }),
            redactor,
            fatal_error: Mutex::new(None),
            transport_errors: Mutex::new(transport_errors),
            parse_errors: Mutex::new(parse_errors),
            health: Mutex::new(None),
            preprocessor_watchdog,
            preprocessor_stall: Mutex::new(None),
            progress: Mutex::new(None),
            paused: AtomicBool::new(paused_by_user),
            barrier: AtomicBool::new(false),
            held: Mutex::new(BufferSize::empty()),
            removal_requested: AtomicBool::new(false),
            reader: None,
            fault_tolerance,
            resume_features: &[],
            custom_metrics: None,
            completion_tokens: TokenList::new(),
            watermarks: WatermarkTracker::new(),
            #[cfg(test)]
            completion_token_hook: Mutex::new(None),
        }
    }

    /// Records that the endpoint knows the resume features `features`.
    pub fn with_resume_features(mut self, features: &'static [&'static str]) -> Self {
        self.resume_features = features;
        self
    }

    /// Divides the backpressure thresholds evenly among the `n_hosts` hosts of
    /// a distributed connector, until its reader reports the share it actually
    /// reads (see [Self::set_share]).  Otherwise, each host would queue up to
    /// the full thresholds, multiplying the connector's buffering by `n_hosts`.
    pub fn share_queue(mut self, n_hosts: usize) -> Self {
        self.set_share(1, n_hosts);
        self
    }

    /// Sets this host's backpressure thresholds to `mine / total` of the
    /// configured ones, rounded up, because this host reads `mine` of the
    /// `total` units that the hosts of a distributed connector divide.  Then
    /// the connector as a whole queues about as much input as it would on one
    /// host, however unevenly its input divides.
    ///
    /// A host that reads nothing gets a threshold of 1 rather than 0.
    pub fn set_share(&mut self, mine: usize, total: usize) {
        fn share(configured: usize, mine: usize, total: usize) -> usize {
            if total == 0 {
                return configured;
            }
            let share = (configured as u128 * mine.min(total) as u128).div_ceil(total as u128);
            (share as usize).max(1)
        }
        self.max_queued = BufferSize {
            records: share(self.configured_max_queued.records, mine, total),
            bytes: share(self.configured_max_queued.bytes, mine, total),
        };
    }

    /// Returns this host's backpressure thresholds.
    pub fn max_queued(&self) -> BufferSize {
        self.max_queued
    }

    /// Adds `amt` to the number of buffered bytes and records, and returns the
    /// previous counts.
    fn add_buffered(&self, amt: BufferSize) -> BufferSize {
        // We are only updating statistics here, so no need to pay for
        // strong consistency.
        self.metrics
            .total_bytes
            .fetch_add(amt.bytes as u64, Ordering::Relaxed);
        self.metrics
            .total_records
            .fetch_add(amt.records as u64, Ordering::Relaxed);

        BufferSize {
            bytes: self
                .metrics
                .buffered_bytes
                .fetch_add(amt.bytes as u64, Ordering::Relaxed) as usize,
            records: self
                .metrics
                .buffered_records
                .fetch_add(amt.records as u64, Ordering::AcqRel) as usize,
        }
    }

    fn eoi(&self) {
        debug!("endpoint {} has reached end of input", self.endpoint_name);
        self.metrics.end_of_input.store(true, Ordering::Release);
    }

    fn is_eoi(&self) -> bool {
        self.metrics.end_of_input.load(Ordering::Acquire)
    }

    /// True if the endpoint has reached end of input and doesn't have
    /// any more buffered records.
    fn finished(&self) -> bool {
        self.is_eoi() && self.metrics.buffered_records.load(Ordering::Acquire) == 0
    }

    /// Increment parser error counter.
    fn parse_error(&self, tag: Option<&str>, error: &ParseError) {
        let last_error = self.metrics.num_parse_errors.fetch_add(1, Ordering::AcqRel);

        let (before, record, after) = error.message_parts();
        let (message, record) = if let Some(record) = record {
            stored_record_error(&before, &record, &after, &self.redactor)
        } else {
            (stored_error_message(&before, &self.redactor), None)
        };
        self.parse_errors
            .lock()
            .unwrap()
            .push_error(tag, last_error + 1, false, message, record);
    }

    /// Increment transport error counter.  If this is the first fatal error,
    /// save it in `self.fatal_error`.
    pub fn transport_error(&self, fatal: bool, tag: Option<&str>, error: &AnyError) {
        let last_error = self
            .metrics
            .num_transport_errors
            .fetch_add(1, Ordering::AcqRel);

        self.transport_errors.lock().unwrap().add_error(
            tag,
            error,
            last_error + 1,
            fatal,
            &self.redactor,
        );

        if fatal {
            let mut fatal_error = self.fatal_error.lock().unwrap();
            if fatal_error.is_none() {
                *fatal_error = Some(stored_error_message(&error.to_string(), &self.redactor));
            }
        }
    }

    pub fn update_health(&self, health: ConnectorHealth) {
        *self.health.lock().unwrap() = Some(stored_health(health, &self.redactor));
    }

    /// True if the endpoint's `paused_by_user` flag is set to `true`.
    pub fn is_paused_by_user(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    /// Sets the paused-by-user flag to `paused` and returns the previous value.
    pub fn set_paused_by_user(&self, paused: bool) -> bool {
        self.paused.swap(paused, Ordering::Release)
    }

    fn is_full_of_records(&self) -> bool {
        let buffered_records = self.metrics.buffered_records.load(Ordering::Acquire);
        let held_records = self.held.lock().unwrap().records as u64;
        buffered_records + held_records >= self.max_queued.records as u64
    }

    fn is_full_of_bytes(&self) -> bool {
        let buffered_bytes = self.metrics.buffered_bytes.load(Ordering::Acquire);
        let held_bytes = self.held.lock().unwrap().bytes as u64;
        buffered_bytes + held_bytes >= self.max_queued.bytes as u64
    }

    /// True if the number of records or bytes buffered by the endpoint exceeds
    /// the configured maximum.
    pub fn is_full(&self) -> bool {
        self.is_full_of_records() || self.is_full_of_bytes()
    }

    /// Endpoint pushed additional records to the circuit.
    ///
    /// Updates:
    /// * `buffered_records`
    /// * `circuit_input_records`
    /// * `latest_batch_records` and `latest_batch_bytes`
    /// * `completion_tokens`
    ///
    /// # Arguments
    ///
    /// `total_circuit_input_records`, `total_initiated_steps`,
    /// `total_completed_steps` - current pipeline-level metrics (already
    /// updated with `step_results`) used to update `completion_tokens`.
    fn extended(
        &self,
        step_results: StepResults,
        watermarks: Vec<Watermark>,
        total_circuit_input_records: u64,
        total_initiated_steps: Step,
        total_completed_steps: Step,
    ) {
        let num_records = step_results.amt.records as u64;
        let num_bytes = step_results.amt.bytes as u64;
        if num_records > 0 {
            Event::new("input")
                .with_category("Step")
                .with_tooltip(|| {
                    format!(
                        "{} submitted {num_records} records ({} bytes) for step {total_initiated_steps}",
                        self.endpoint_name,
                        HumanBytes::from(num_bytes)
                    )
                })
                .record();
        }
        *self.progress.lock().unwrap() = Some(step_results);
        // Keep the size of the last batch that has data, so that an idle
        // connector shows its last real batch.
        if num_records > 0 || num_bytes > 0 {
            self.metrics
                .latest_batch_records
                .store(num_records, Ordering::Relaxed);
            self.metrics
                .latest_batch_bytes
                .store(num_bytes, Ordering::Relaxed);
        }
        self.metrics
            .buffered_records
            .fetch_sub(num_records, Ordering::Relaxed);
        self.metrics
            .buffered_bytes
            .fetch_sub(num_bytes, Ordering::Relaxed);
        self.metrics
            .circuit_input_bytes
            .fetch_add(num_bytes, Ordering::Relaxed);
        let old_circuit_input_records = self
            .metrics
            .circuit_input_records
            .fetch_add(num_records, Ordering::AcqRel);
        self.completion_tokens.update(
            old_circuit_input_records + num_records,
            total_initiated_steps,
            total_completed_steps,
        );
        self.watermarks
            .append(watermarks, total_circuit_input_records);
    }

    /// Push a new completion token that corresponds to the current input offset to the
    /// `completion_tokens` queue.
    ///
    /// Returns the input offset that can be used to build `CompletionToken`.
    fn completion_token(&self, global_metrics: &GlobalControllerMetrics) -> u64 {
        let token_input_records = self.metrics.total_records.load(Ordering::Acquire);

        #[cfg(test)]
        if let Some(hook) = self.completion_token_hook.lock().unwrap().take() {
            hook(self);
        }

        // To avoid a race, we add a token _before_ reading the circuit_input_records
        // metric and using it to update the token list.
        self.completion_tokens.add_token(token_input_records);

        let connector_circuit_input_records =
            self.metrics.circuit_input_records.load(Ordering::Acquire);

        // Read the step count only _after_ `circuit_input_records`.  The step
        // that ingested those records stored its number before it ingested
        // them, so an earlier read could label the token one step early.
        self.completion_tokens.update(
            connector_circuit_input_records,
            global_metrics.total_initiated_steps(),
            global_metrics.total_completed_steps(),
        );
        token_input_records
    }

    /// Check completion status of `token`, an offset in the connector's input stream.
    ///
    /// Returns `None` if the token is definitely incomplete, or `Some(step)` if
    /// it is complete once [GlobalControllerMetrics::total_completed_steps]
    /// reaches `step`.
    fn completion_status(&self, token: u64) -> Option<Step> {
        self.completion_tokens.completion_status(token)
    }

    pub fn is_barrier(&self) -> bool {
        self.barrier.load(Ordering::Relaxed)
    }

    pub fn set_barrier(&self, barrier: bool) {
        self.barrier.store(barrier, Ordering::Relaxed);
    }

    pub fn is_removal_requested(&self) -> bool {
        self.removal_requested.load(Ordering::Acquire)
    }

    /// Marks the endpoint for removal and returns whether it was already
    /// marked.  Only [ControllerStatus::request_input_removal] may call this.
    fn request_removal(&self) -> bool {
        self.removal_requested.swap(true, Ordering::AcqRel)
    }

    pub fn fatal_error(&self) -> Option<String> {
        self.fatal_error.lock().unwrap().clone()
    }
}

// Keep in sync with feldera_types::ExternalOutputEndpointMetrics
#[derive(Default)]
pub struct OutputEndpointMetrics {
    /// Records and bytes sent on the underlying transport (HTTP, Kafka, etc.)
    /// to the endpoint.
    ///
    /// These only increase.
    pub transmitted_records: AtomicU64,
    pub transmitted_bytes: AtomicU64,

    /// Number of queued records.
    ///
    /// These are the records sent by the main circuit thread to the endpoint thread.
    /// Upon dequeuing the record, it gets buffered or sent directly to the output
    /// transport.
    ///
    /// These increase as records are queued.  They decrease as records are
    /// dequeued either to be buffered (see
    /// [buffered_records](Self::buffered_records)) or to be output directly.
    pub queued_records: AtomicU64,
    pub queued_batches: AtomicU64,

    /// Number of records pushed to the output buffer.
    ///
    /// Note that this may not be equal to the current size of the
    /// buffer, since the buffer consolidates records, e.g., inserts
    /// and deletes can cancel out over time.
    ///
    /// These increase as records are moved from queues to buffers.  They then
    /// fall abruptly to 0 because the buffers are always flushed as a whole.
    pub buffered_records: AtomicU64,
    pub buffered_batches: AtomicU64,

    pub num_encode_errors: AtomicU64,
    pub num_transport_errors: AtomicU64,

    /// The number of input records processed by the circuit.
    ///
    /// This metric tracks the end-to-end progress of the pipeline: the output
    /// of this endpoint is equal to the output of the circuit after
    /// processing `total_processed_input_records` records.
    ///
    /// The counter never runs ahead of the endpoint's output. It advances to a
    /// value `N` only once the endpoint has processed every batch derived from
    /// the first `N` records received by the pipeline, which means transmitting
    /// the batch, or discarding it while silent bootstrapping suppresses the
    /// endpoint's output.
    ///
    /// In a multihost pipeline, this counts only the input records that this
    /// host received.  The coordinator replaces it, in what it reports, with
    /// the input records that all of the hosts received, as of
    /// `total_processed_steps`.
    pub total_processed_input_records: AtomicU64,

    /// The number of steps whose input records have been processed by the
    /// endpoint.
    ///
    /// In a multihost pipeline, all of the hosts run the same steps together,
    /// so a step number refers to the same step on every host.
    ///
    /// # Interpretation
    ///
    /// This is a count, not a step number.  If `total_processed_steps` is 0, no
    /// steps have been processed to completion.  If `total_processed_steps >
    /// 0`, then the last step whose input records have been processed to
    /// completion is `total_processed_steps - 1`. A record that was ingested in
    /// step `n` is fully processed when `total_processed_steps > n`.
    pub total_processed_steps: Atomic<Step>,

    /// Extra memory in use beyond that used for queuing records.  Not all
    /// output connectors report this.
    pub memory: AtomicU64,

    /// Number of records written so far in the current output batch.
    /// The count resets to 0 after commit.
    /// The count can drop, and can be 0, while the batch is still in
    /// progress: a connector can take the records of a failed write attempt
    /// out of the count.
    /// Checkpoints omit this metric.
    ///
    /// `None` when the connector does not support batch-progress reporting.
    /// Wrapped in an `Arc` so that connectors can update the counter directly
    /// without acquiring any lock on the metrics structure.
    pub batch_records_written: Option<Arc<AtomicU64>>,
}

impl OutputEndpointMetrics {
    fn new(
        committed: ProcessedRecords,
        initial_statistics: Option<&CheckpointOutputEndpointMetrics>,
    ) -> Self {
        let initial_statistics = initial_statistics.cloned().unwrap_or_default();
        Self {
            transmitted_records: AtomicU64::new(initial_statistics.transmitted_records),
            transmitted_bytes: AtomicU64::new(initial_statistics.transmitted_bytes),
            queued_records: AtomicU64::new(0),
            queued_batches: AtomicU64::new(0),
            buffered_records: AtomicU64::new(0),
            buffered_batches: AtomicU64::new(0),
            num_encode_errors: AtomicU64::new(initial_statistics.num_encode_errors),
            num_transport_errors: AtomicU64::new(initial_statistics.num_transport_errors),
            total_processed_input_records: AtomicU64::new(committed.total_processed_input_records),
            total_processed_steps: Atomic::new(committed.total_processed_steps),
            memory: AtomicU64::new(0),
            batch_records_written: None,
        }
    }

    /// Obtains a consistent snapshot of these statistics.
    pub fn snapshot(&self) -> ExternalOutputEndpointMetrics {
        // Fetch the statistics repeatedly until they don't change from one read
        // to the next.  It's pretty unlikely that they'll change at all, since
        // we're racing against I/O.
        let mut snapshot1 = self.to_api_type();
        loop {
            let snapshot2 = self.to_api_type();
            if snapshot1 == snapshot2 {
                return snapshot1;
            }
            snapshot1 = self.to_api_type();
            if snapshot1 == snapshot2 {
                return snapshot1;
            }
        }
    }

    pub fn to_api_type(&self) -> ExternalOutputEndpointMetrics {
        ExternalOutputEndpointMetrics {
            transmitted_records: self.transmitted_records.load(Ordering::Acquire),
            transmitted_bytes: self.transmitted_bytes.load(Ordering::Relaxed),
            queued_records: self.queued_records.load(Ordering::Relaxed),
            queued_batches: self.queued_batches.load(Ordering::Relaxed),
            buffered_records: self.buffered_records.load(Ordering::Relaxed),
            buffered_batches: self.buffered_batches.load(Ordering::Relaxed),
            num_encode_errors: self.num_encode_errors.load(Ordering::Relaxed),
            num_transport_errors: self.num_transport_errors.load(Ordering::Relaxed),
            total_processed_input_records: self
                .total_processed_input_records
                .load(Ordering::Relaxed),
            total_processed_steps: self.total_processed_steps.load(Ordering::Relaxed),
            memory: self.memory.load(Ordering::Relaxed),
            batch_records_written: self
                .batch_records_written
                .as_ref()
                .map(|c| c.load(Ordering::Relaxed)),
        }
    }
}

/// Statistics for a collection of records being processed by an output
/// endpoint.
#[derive(Copy, Clone, Default)]
pub struct ProcessedRecords {
    /// Total number of input records ingested by the circuit across all
    /// endpoints corresponding to these records.
    ///
    /// When the records represented by these statistics are fully processed by
    /// the output endpoint, this value becomes the output endpoint's new
    /// `OutputEndpointMetrics::total_processed_input_records`.
    pub total_processed_input_records: u64,

    /// The number of steps whose input records have been processed by the
    /// endpoint, once the endpoint has fully processed these records.
    ///
    /// When the records represented by these statistics are fully processed by
    /// the output endpoint, this value becomes the output endpoint's new
    /// `OutputEndpointMetrics::total_processed_steps`.
    pub total_processed_steps: Step,
}

/// Caps an error message at [`MAX_CONNECTOR_ERROR_LEN`] before it is stored in
/// the endpoint status.
///
/// The middle is what gets dropped: a message built from an `anyhow` error chain
/// leads with the outermost context and ends with the root cause, so keeping
/// both ends preserves the diagnosis.
pub(crate) fn bound_error_message(message: &str) -> String {
    truncate_ellipse_middle(message, MAX_CONNECTOR_ERROR_LEN).into_owned()
}

/// Prepares an error message for the endpoint status: a resolved secret value
/// becomes its reference, then the message is capped.
pub(crate) fn stored_error_message(message: &str, redactor: &SecretRedactor) -> String {
    bound_error_message(&redact_error_message(message, redactor))
}

fn redact_error_message(message: &str, redactor: &SecretRedactor) -> String {
    secret_redactor()
        .redact(&redactor.redact(message))
        .into_owned()
}

/// Builds the stored message and record of an error that quotes a record.
/// A long message loses text around the record, not the record.
fn stored_record_error(
    before: &str,
    record: &str,
    after: &str,
    redactor: &SecretRedactor,
) -> (String, Option<String>) {
    let message = redact_error_message(&format!("{before}{record}{after}"), redactor);
    let before = redact_error_message(before, redactor);
    let record = redact_error_message(record, redactor);
    let after = redact_error_message(after, redactor);
    // Keep a separate record only if redaction preserves its boundaries.
    if message
        .strip_prefix(&before)
        .and_then(|rest| rest.strip_prefix(&record))
        != Some(after.as_str())
    {
        return (bound_error_message(&message), None);
    }

    let record = truncate_with_ellipsis(&record, MAX_CONNECTOR_ERROR_LEN / 2);
    let budget = MAX_CONNECTOR_ERROR_LEN - record.len();
    let after = truncate_with_ellipsis(
        &after,
        (budget / 2).max(budget.saturating_sub(before.len())),
    );
    let before = truncate_ellipse_middle_to_fit(&before, budget - after.len());
    (
        format!("{before}{record}{after}"),
        Some(record.into_owned()),
    )
}

fn stored_health(mut health: ConnectorHealth, redactor: &SecretRedactor) -> ConnectorHealth {
    if let Some(description) = &mut health.description {
        let quotes_record = description.contains(INVALID_FRAGMENT_MARKER);
        let message = redactor.redact(description);
        let message = secret_redactor().redact(&message);
        *description = redact_connection_credentials(&message).into_owned();
        if quotes_record && !description.contains(INVALID_FRAGMENT_MARKER) {
            *description = format!("{INVALID_FRAGMENT_MARKER} {description}");
        }
    }
    health
}

/// Recent connector errors.
///
/// Stores up to MAX_CONNECTOR_ERRORS most recent errors for each tag.
/// When the number of errors for a tag exceeds MAX_CONNECTOR_ERRORS, the oldest error is removed.
#[derive(Debug)]
pub struct ConnectorErrorList {
    errors: BTreeMap<Option<String>, VecDeque<ConnectorError>>,
}

impl Default for ConnectorErrorList {
    fn default() -> Self {
        Self::new()
    }
}

impl ConnectorErrorList {
    pub fn new() -> Self {
        Self {
            errors: BTreeMap::new(),
        }
    }

    pub fn add_error(
        &mut self,
        tag: Option<&str>,
        error: &AnyError,
        index: u64,
        fatal: bool,
        redactor: &SecretRedactor,
    ) {
        let (message, record) = if let Some(quoted) = find_first_error_with_user_data(error) {
            let (prefix, record, suffix) = quoted.message_parts();
            let mut chain = error.chain();
            let mut before = String::new();
            for context in chain.by_ref() {
                if context.is::<ErrorWithUserData>() {
                    break;
                }
                before.push_str(&context.to_string());
                before.push_str(": ");
            }
            before.push_str(&prefix);
            let mut after = suffix.to_owned();
            for source in chain {
                after.push_str(": ");
                after.push_str(&source.to_string());
            }
            let (message, record) = stored_record_error(&before, record, &after, redactor);
            if record.is_none() && !message.contains(INVALID_FRAGMENT_MARKER) {
                // Keep the bundle marker if a secret or the size limit removed it.
                let budget = MAX_CONNECTOR_ERROR_LEN - INVALID_FRAGMENT_MARKER.len() - 1;
                (
                    format!(
                        "{INVALID_FRAGMENT_MARKER} {}",
                        truncate_ellipse_middle_to_fit(&message, budget)
                    ),
                    None,
                )
            } else {
                (message, record)
            }
        } else {
            (stored_error_message(&error.to_string(), redactor), None)
        };
        self.push_error(tag, index, fatal, message, record);
    }

    fn push_error(
        &mut self,
        tag: Option<&str>,
        index: u64,
        fatal: bool,
        message: String,
        record: Option<String>,
    ) {
        let tag = tag.map(str::to_owned);
        let entry = self.errors.entry(tag.clone()).or_default();
        entry.push_back(ConnectorError {
            timestamp: Timestamp::now(),
            tag,
            index,
            message,
            record,
            fatal,
        });
        if entry.len() > MAX_CONNECTOR_ERRORS {
            entry.pop_front();
        }
    }

    pub fn to_api_type(&self) -> Vec<ConnectorError> {
        let mut errors = self
            .errors
            .values()
            .flat_map(|errors| errors.iter().cloned())
            .collect::<Vec<_>>();
        errors.sort_by_key(|error| error.index);
        errors
    }

    /// Reconstruct a list from the flat representation produced by
    /// [`Self::to_api_type`]. Used when restoring from a checkpoint.
    ///
    /// Restored errors keep their pre-restart `index`; the sequence
    /// counter itself lives on [`InputEndpointMetrics`] /
    /// [`OutputEndpointMetrics`] and is restored separately, so new
    /// errors resume numbering from `counter + 1` (see
    /// `InputEndpointStatus::parse_error` and
    /// `OutputEndpointStatus::encode_error` / `transport_error`). Do not
    /// renumber on restore.
    ///
    /// The per-tag [`MAX_CONNECTOR_ERRORS`] bound and the
    /// [`MAX_CONNECTOR_ERROR_LEN`] message bound are both re-enforced so
    /// that a malformed checkpoint, or one written by a build that lacked
    /// either bound, cannot make a list grow unbounded. If the input
    /// exceeds the count bound for any tag, the excess oldest entries are
    /// dropped and a warning is logged.
    pub fn from_api_type(errors: Vec<ConnectorError>, redactor: &SecretRedactor) -> Self {
        let mut list = Self::new();
        let mut dropped: usize = 0;
        for mut error in errors {
            let entry: &mut VecDeque<ConnectorError> =
                list.errors.entry(error.tag.clone()).or_default();
            error.message = stored_error_message(&error.message, redactor);
            error.record = error.record.as_deref().filter(|r| !r.is_empty()).map(|r| {
                let record = redact_error_message(r, redactor);
                truncate_with_ellipsis(&record, MAX_CONNECTOR_ERROR_LEN / 2).into_owned()
            });
            entry.push_back(error);
            if entry.len() > MAX_CONNECTOR_ERRORS {
                entry.pop_front();
                dropped += 1;
            }
        }
        if dropped > 0 {
            warn!(
                "restored connector error list exceeded per-tag cap of \
                 {MAX_CONNECTOR_ERRORS}; dropped {dropped} oldest \
                 entr{} — checkpoint may be malformed or written by a \
                 build with a higher cap",
                if dropped == 1 { "y" } else { "ies" }
            );
        }
        list
    }
}

/// Output endpoint status information.
/// // Keep in sync with feldera_types::ExternalOutputEndpointStatus
pub struct OutputEndpointStatus {
    pub endpoint_name: String,

    redactor: Arc<SecretRedactor>,

    /// Endpoint configuration (doesn't change).
    pub config: OutputEndpointConfig,

    /// Performance metrics.
    pub metrics: OutputEndpointMetrics,

    /// The first fatal error that occurred at the endpoint.
    pub fatal_error: Mutex<Option<String>>,

    /// Recent encode errors.
    pub encode_errors: Mutex<ConnectorErrorList>,

    /// Recent transport errors.
    pub transport_errors: Mutex<ConnectorErrorList>,

    pub health: Mutex<Option<ConnectorHealth>>,

    /// Connector-specific metrics for Prometheus export.
    pub custom_metrics: Option<Arc<dyn ConnectorMetrics>>,

    /// Endpoint has been paused by the user.
    ///
    /// When `true`, the endpoint discards the output it receives instead of
    /// sending it to its sink, even when the pipeline is running.
    ///
    /// This flag is set to `true` on startup if the `paused` flag in the
    /// endpoint configuration is `true`. At runtime, the value of the flag is
    /// controlled via the `/views/<view_name>/connectors/<connector_name>/start`
    /// and `/views/<view_name>/connectors/<connector_name>/pause` endpoints.
    pub paused: AtomicBool,

    /// The checkpoint waiting on this endpoint, if one is in progress.
    ///
    /// A checkpoint needs each endpoint's [`Self::transmitted_records`] as of
    /// the moment the endpoint has transmitted the output the checkpoint
    /// covers, since that is the state the pipeline resumes from. The circuit
    /// thread cannot read it at that moment: it takes the checkpoint while the endpoints
    /// are still working, and it must not block waiting for them. So it arms
    /// this latch instead, and the endpoint takes the reading itself the
    /// moment it gets there.
    checkpoint_latch: Mutex<Option<CheckpointLatch>>,

    /// Number of queued batches that hold at least one record.
    ///
    /// Unlike [`OutputEndpointMetrics::queued_batches`], this ignores the empty
    /// batches that only carry progress. See [`Self::is_buffer_full`].
    queued_nonempty_batches: AtomicU64,
}

pub use feldera_adapterlib::transport::TransmittedTotals;

/// A checkpoint waiting for an output endpoint to catch up with it.
struct CheckpointLatch {
    /// Pipeline records the checkpoint covers. The endpoint has caught up once
    /// its [`OutputEndpointMetrics::total_processed_input_records`] reaches
    /// this, i.e., the endpoint has transmitted every batch derived from
    /// `threshold` records.
    ///
    /// The endpoint lands on this figure exactly, because the circuit hands it
    /// one batch per step and the checkpoint covers whole steps. The exception
    /// is output buffering: a flush can span the checkpoint, carrying the
    /// counter past it in one write, and the reading then covers the whole
    /// flush.
    threshold: u64,

    /// What the endpoint had transmitted when it caught up, once it does.
    transmitted_totals: Option<TransmittedTotals>,
}

impl OutputEndpointStatus {
    /// Convert the endpoint status to the API type.
    ///
    /// If `full` is true, generates a full version of the endpoint status,
    /// including the list of errors. This status can be returned via the
    /// `/tables/<table_name>/connectors/<connector_name>/status` endpoint.
    ///
    /// If `full` is false, generates a trimmed version of the endpoint status,
    /// not including the list of errors. This status can be returned via the
    /// `/stats` endpoint.
    pub fn to_api_type(&self, full: bool) -> ExternalOutputEndpointStatus {
        ExternalOutputEndpointStatus {
            endpoint_name: self.endpoint_name.clone(),
            config: ShortEndpointConfig {
                stream: self.config.stream.clone().into_owned(),
            },
            metrics: self.metrics.to_api_type(),
            fatal_error: self.fatal_error(),
            encode_errors: if full {
                Some(self.encode_errors.lock().unwrap().to_api_type())
            } else {
                None
            },
            transport_errors: if full {
                Some(self.transport_errors.lock().unwrap().to_api_type())
            } else {
                None
            },
            health: self.health.lock().unwrap().clone(),
            paused: self.is_paused_by_user(),
        }
    }

    /// True if the circuit must wait for this endpoint before it runs another
    /// step.
    ///
    /// The queue is full when it holds at least `max_queued_records` records in
    /// two or more non-empty batches. One batch alone never fills the queue, so
    /// the circuit can compute the next batch while the endpoint writes a batch
    /// that is bigger than the limit, such as the output of a large
    /// transaction.
    pub fn is_buffer_full(&self) -> bool {
        self.metrics.queued_records.load(Ordering::Acquire)
            >= self.config.connector_config.max_queued_records()
            && self.queued_nonempty_batches.load(Ordering::Acquire) >= 2
    }

    /// Wakes the circuit thread if the queue is not full, after a batch left the
    /// queue.
    ///
    /// This does not test whether the queue was full before the batch left,
    /// because [`Self::is_buffer_full`] reads two counters that the circuit
    /// thread and this thread update at the same time. The circuit can see the
    /// queue as full from a state that no single counter value here shows, so
    /// the only safe test is the state after both counters are updated. An
    /// extra wake-up costs little: the circuit thread checks the queue again
    /// and parks again.
    fn wake_circuit_if_not_full(&self, circuit_thread_unparker: &Unparker) {
        if !self.is_buffer_full() {
            circuit_thread_unparker.unpark();
        }
    }

    pub fn is_busy(&self) -> bool {
        self.metrics.buffered_records.load(Ordering::Relaxed) != 0
            || self.metrics.queued_records.load(Ordering::Relaxed) != 0
    }

    pub fn fatal_error(&self) -> Option<String> {
        self.fatal_error.lock().unwrap().clone()
    }
}

/// Public read API.
impl OutputEndpointStatus {
    pub fn transmitted_records(&self) -> u64 {
        self.metrics.transmitted_records.load(Ordering::Acquire)
    }

    /// What this endpoint has put on the transport so far.
    pub(crate) fn transmitted_totals(&self) -> TransmittedTotals {
        TransmittedTotals {
            records: self.metrics.transmitted_records.load(Ordering::Acquire),
            bytes: self.metrics.transmitted_bytes.load(Ordering::Acquire),
        }
    }

    /// Ask this endpoint to record what it has transmitted once it has
    /// transmitted everything derived from the first `threshold` records the
    /// pipeline ingested. See [`Self::checkpoint_latch`].
    ///
    /// An endpoint that is already there records it now: nothing more will
    /// reach it on an idle pipeline, so it would never take the reading
    /// otherwise.
    fn arm_checkpoint(&self, threshold: u64) {
        let mut latch = self.checkpoint_latch.lock().unwrap();
        let transmitted_totals = (self.num_total_processed_input_records() >= threshold)
            .then(|| self.transmitted_totals());
        *latch = Some(CheckpointLatch {
            threshold,
            transmitted_totals,
        });
    }

    /// Record what this endpoint has transmitted if it has just caught up with
    /// the checkpoint waiting on it. Call after advancing
    /// [`OutputEndpointMetrics::total_processed_input_records`].
    fn note_checkpoint_progress(&self) {
        let mut latch = self.checkpoint_latch.lock().unwrap();
        if let Some(latch) = latch.as_mut()
            && latch.transmitted_totals.is_none()
            && self.num_total_processed_input_records() >= latch.threshold
        {
            latch.transmitted_totals = Some(self.transmitted_totals());
        }
    }

    /// Take the reading this endpoint recorded for the checkpoint waiting on
    /// it, and disarm. `None` if it never caught up.
    fn take_checkpoint_totals(&self) -> Option<TransmittedTotals> {
        self.checkpoint_latch
            .lock()
            .unwrap()
            .take()?
            .transmitted_totals
    }
}

impl OutputEndpointStatus {
    fn new(
        endpoint_name: &str,
        config: &OutputEndpointConfig,
        committed: ProcessedRecords,
        initial_statistics: Option<&CheckpointOutputEndpointMetrics>,
        redactor: Arc<SecretRedactor>,
    ) -> Self {
        // error lists are restored from the checkpoint if present, empty otherwise
        let encode_errors = initial_statistics
            .map(|s| ConnectorErrorList::from_api_type(s.encode_errors.clone(), &redactor))
            .unwrap_or_default();
        let transport_errors = initial_statistics
            .map(|s| ConnectorErrorList::from_api_type(s.transport_errors.clone(), &redactor))
            .unwrap_or_default();

        Self {
            endpoint_name: endpoint_name.to_string(),
            config: config.clone(),
            metrics: OutputEndpointMetrics::new(committed, initial_statistics),
            redactor,
            fatal_error: Mutex::new(None),
            encode_errors: Mutex::new(encode_errors),
            transport_errors: Mutex::new(transport_errors),
            health: Mutex::new(None),
            custom_metrics: None,
            paused: AtomicBool::new(config.connector_config.paused),
            checkpoint_latch: Mutex::new(None),
            queued_nonempty_batches: AtomicU64::new(0),
        }
    }

    /// True if the endpoint's `paused_by_user` flag is set to `true`.
    pub fn is_paused_by_user(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    /// Sets the paused-by-user flag to `paused` and returns the previous value.
    pub fn set_paused_by_user(&self, paused: bool) -> bool {
        self.paused.swap(paused, Ordering::Release)
    }

    fn enqueue_batch(&self, num_records: usize) {
        self.metrics
            .queued_records
            .fetch_add(num_records as u64, Ordering::AcqRel);
        self.metrics.queued_batches.fetch_add(1, Ordering::AcqRel);
        if num_records > 0 {
            self.queued_nonempty_batches.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// A batch has been pushed to the output transport directly from the queue,
    /// bypassing the buffer.
    fn output_batch(&self, processed: Option<ProcessedRecords>, num_records: usize) -> u64 {
        if let Some(processed) = processed {
            self.output_progress(processed);
        }

        let old = self
            .metrics
            .queued_records
            .fetch_sub(num_records as u64, Ordering::AcqRel);
        self.metrics.queued_batches.fetch_sub(1, Ordering::AcqRel);
        if num_records > 0 {
            self.queued_nonempty_batches.fetch_sub(1, Ordering::AcqRel);
        }

        old
    }

    /// A batch has been read from a queue into the buffer.
    fn buffer_batch(&self, num_records: usize) {
        self.metrics
            .buffered_records
            .fetch_add(num_records as u64, Ordering::AcqRel);
        // Don't count empty batches.
        if num_records > 0 {
            self.metrics.buffered_batches.fetch_add(1, Ordering::AcqRel);
        }

        self.metrics
            .queued_records
            .fetch_sub(num_records as u64, Ordering::AcqRel);
        self.metrics.queued_batches.fetch_sub(1, Ordering::AcqRel);
        if num_records > 0 {
            self.queued_nonempty_batches.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// The content of the buffer has been pushed to the transport endpoint.
    ///
    /// # Arguments
    ///
    /// * `processed` - the output of the endpoint is now up to speed with the
    ///   output of the circuit after processing these records.
    fn output_buffered_batches(&self, processed: ProcessedRecords) {
        self.metrics.buffered_records.store(0, Ordering::Release);
        self.metrics.buffered_batches.store(0, Ordering::Release);
        self.output_progress(processed);
    }

    /// The output of the endpoint is now up to speed with the output of the
    /// circuit after `processed`.
    fn output_progress(&self, processed: ProcessedRecords) {
        self.metrics
            .total_processed_input_records
            .store(processed.total_processed_input_records, Ordering::Release);
        self.metrics
            .total_processed_steps
            .store(processed.total_processed_steps, Ordering::Release);
        self.note_checkpoint_progress();
    }

    /// A chunk of the batch the endpoint is transmitting has reached the
    /// transport.
    fn output_buffer(&self, num_bytes: usize, num_records: usize) {
        self.metrics
            .transmitted_bytes
            .fetch_add(num_bytes as u64, Ordering::Relaxed);
        self.metrics
            .transmitted_records
            .fetch_add(num_records as u64, Ordering::Relaxed);
    }

    /// Increment encoder error counter.
    fn encode_error(&self, tag: Option<&str>, error: &AnyError) {
        let last_error = self
            .metrics
            .num_encode_errors
            .fetch_add(1, Ordering::AcqRel);

        self.encode_errors.lock().unwrap().add_error(
            tag,
            error,
            last_error + 1,
            false,
            &self.redactor,
        );
    }

    /// Increment error counter.  If this is the first fatal error,
    /// save it in `self.fatal_error`.
    fn transport_error(&self, fatal: bool, tag: Option<&str>, error: &AnyError) {
        let last_error = self
            .metrics
            .num_transport_errors
            .fetch_add(1, Ordering::AcqRel);

        self.transport_errors.lock().unwrap().add_error(
            tag,
            error,
            last_error + 1,
            fatal,
            &self.redactor,
        );

        if fatal {
            let mut fatal_error = self.fatal_error.lock().unwrap();
            if fatal_error.is_none() {
                *fatal_error = Some(stored_error_message(&error.to_string(), &self.redactor));
            }
        }
    }

    fn update_health(&self, health: ConnectorHealth) {
        *self.health.lock().unwrap() = Some(stored_health(health, &self.redactor));
    }

    fn num_total_processed_input_records(&self) -> u64 {
        self.metrics
            .total_processed_input_records
            .load(Ordering::Acquire)
    }

    fn num_total_processed_steps(&self) -> u64 {
        self.metrics.total_processed_steps.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod test {
    use super::{
        CheckpointInputEndpointMetrics, CheckpointOutputEndpointMetrics, ConnectorError,
        ConnectorErrorList, ConnectorHealth, ControllerStatus, GlobalControllerMetrics,
        InputEndpointMetrics, InputEndpointStatus, MAX_CONNECTOR_ERROR_LEN, MAX_CONNECTOR_ERRORS,
        MAX_TRACKED_WATERMARKS, OutputEndpointStatus, ParseError, SecretRedactor, StepResults,
        Watermark, WatermarkTracker, bound_error_message, secret_redactor,
    };
    use crate::format::BufferSize;
    use anyhow::anyhow;
    use crossbeam::sync::Parker;
    use feldera_types::config::InputEndpointConfig;
    use feldera_types::config::PipelineConfig;
    use jiff::Timestamp;
    use serde_json::json;
    use std::sync::{Arc, atomic::Ordering};
    use uuid::Uuid;

    /// A completion token must be labeled with the step that ingests its
    /// records, even when that step starts while the token is being created.
    #[test]
    fn completion_token_is_not_labeled_before_its_step() {
        let global = Arc::new(GlobalControllerMetrics::new(0, None, Uuid::nil()));

        // Steps 0 through 4 are complete and no step is running.
        global.total_initiated_steps.store(5, Ordering::Release);
        global.total_completed_steps.store(5, Ordering::Release);

        let config: InputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_input",
            "transport": { "name": "file_input", "config": { "path": "unused" } },
        }))
        .unwrap();
        let endpoint =
            InputEndpointStatus::new("test_endpoint", config, None, None, None, Arc::default());

        // The connector buffers a request's 3 records.
        let amt = BufferSize {
            records: 3,
            bytes: 30,
        };
        endpoint.add_buffered(amt);

        // Step 5 starts and ingests the records just before the token is
        // added, so the step cannot label the token itself.
        *endpoint.completion_token_hook.lock().unwrap() = Some(Box::new({
            let global = global.clone();
            move |endpoint: &InputEndpointStatus| {
                global.total_initiated_steps.store(6, Ordering::Release);
                endpoint.extended(StepResults { amt, resume: None }, Vec::new(), 3, 6, 5);
            }
        }));

        let token = endpoint.completion_token(&global);
        assert_eq!(token, 3);

        // The records are in step 5, so the token completes only once
        // `total_completed_steps` reaches 6.
        assert_eq!(endpoint.completion_status(token), Some(6));
    }

    /// The latest batch gauges show the size of the last non-empty batch
    /// that the endpoint gave to the circuit.
    #[test]
    fn latest_batch_size() {
        let config: InputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_input",
            "transport": { "name": "file_input", "config": { "path": "unused" } },
        }))
        .unwrap();
        let endpoint =
            InputEndpointStatus::new("test_endpoint", config, None, None, None, Arc::default());
        let latest = |endpoint: &InputEndpointStatus| {
            let metrics = endpoint.metrics.to_api_type();
            (metrics.latest_batch_records, metrics.latest_batch_bytes)
        };
        let extend = |records, bytes| {
            let amt = BufferSize { records, bytes };
            endpoint.add_buffered(amt);
            endpoint.extended(StepResults { amt, resume: None }, Vec::new(), 0, 0, 0);
        };
        assert_eq!(latest(&endpoint), (0, 0));

        extend(3, 30);
        assert_eq!(latest(&endpoint), (3, 30));

        // The gauges show the latest batch, not a total.
        extend(2, 25);
        assert_eq!(latest(&endpoint), (2, 25));

        // An empty batch does not change the gauges.
        extend(0, 0);
        assert_eq!(latest(&endpoint), (2, 25));
    }

    /// Each host of a distributed connector gets its share of the
    /// backpressure thresholds, so that the connector as a whole buffers as
    /// much as one connector on one host.
    #[test]
    fn distributed_connector_shares_its_queue() {
        let config: InputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_input",
            "transport": { "name": "file_input", "config": { "path": "unused" } },
            "max_queued_records": 1000,
            "max_queued_size": 10_001,
        }))
        .unwrap();

        let solo =
            InputEndpointStatus::new("solo", config.clone(), None, None, None, Arc::default())
                .share_queue(1);
        assert_eq!(
            solo.max_queued(),
            BufferSize {
                records: 1000,
                bytes: 10_001
            }
        );

        // A share rounds up, so the hosts together allow at least the
        // configured thresholds.
        let shared = InputEndpointStatus::new("shared", config, None, None, None, Arc::default())
            .share_queue(4);
        assert_eq!(
            shared.max_queued(),
            BufferSize {
                records: 250,
                bytes: 2501
            }
        );

        // The endpoint is full at its share, not at the configured threshold.
        shared.add_buffered(BufferSize {
            records: 249,
            bytes: 249,
        });
        assert!(!shared.is_full());
        shared.add_buffered(BufferSize {
            records: 1,
            bytes: 1,
        });
        assert!(shared.is_full());
    }

    /// Once a reader reports how much of the input its host reads, the host's
    /// thresholds follow that share instead of an even split.
    #[test]
    fn reported_share_sets_the_queue() {
        let config: InputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_input",
            "transport": { "name": "file_input", "config": { "path": "unused" } },
            "max_queued_records": 1000,
            "max_queued_size": 10_000,
        }))
        .unwrap();
        let mut status =
            InputEndpointStatus::new("e", config, None, None, None, Arc::default()).share_queue(4);
        let mut share = |mine, total| {
            status.set_share(mine, total);
            status.max_queued()
        };

        // 2 of a topic's 5 partitions: 2/5 of the queue, not 1/4.
        assert_eq!(
            share(2, 5),
            BufferSize {
                records: 400,
                bytes: 4000
            }
        );

        // 1 of 2 partitions on 4 hosts: half the queue, so the 2 hosts that
        // read anything together get all of it.
        assert_eq!(
            share(1, 2),
            BufferSize {
                records: 500,
                bytes: 5000
            }
        );

        // The host that follows a table alone after its snapshot.
        assert_eq!(
            share(1, 1),
            BufferSize {
                records: 1000,
                bytes: 10_000
            }
        );

        // A host that reads nothing still has a nonzero threshold.
        assert_eq!(
            share(0, 3),
            BufferSize {
                records: 1,
                bytes: 1
            }
        );
    }

    /// A new share applies at once to input that the endpoint already holds,
    /// and a share outside `0..=total` falls back to the whole queue.
    #[test]
    fn share_change_while_buffered() {
        let config: InputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_input",
            "transport": { "name": "file_input", "config": { "path": "unused" } },
            "max_queued_records": 1000,
            "max_queued_size": 1_000_000,
        }))
        .unwrap();
        let mut status =
            InputEndpointStatus::new("e", config, None, None, None, Arc::default()).share_queue(4);
        status.add_buffered(BufferSize {
            records: 300,
            bytes: 300,
        });
        assert!(status.is_full());
        status.set_share(1, 1);
        assert!(!status.is_full());
        status.set_share(0, 5);
        assert!(status.is_full());
        status.set_share(0, 0);
        assert_eq!(status.max_queued().records, 1000);
        status.set_share(7, 3);
        assert_eq!(status.max_queued().records, 1000);
    }

    /// Returns true if endpoint `waits`, which starts after label `backfill`,
    /// starts when endpoint `labeled`, the only one with that label, reaches the
    /// end of its input on this host.
    fn starts_after_local_eoi(pipeline_config: serde_json::Value) -> bool {
        let status = ControllerStatus::new(
            serde_json::from_value::<PipelineConfig>(pipeline_config).unwrap(),
            0,
            None,
            Uuid::nil(),
        );
        for (id, name, endpoint) in [
            (0, "labeled", json!({"labels": ["backfill"]})),
            (1, "waits", json!({"start_after": "backfill"})),
        ] {
            let mut config = json!({"stream": "t", "transport": {"name": "datagen", "config": {}}});
            config
                .as_object_mut()
                .unwrap()
                .extend(endpoint.as_object().unwrap().clone());
            let config = serde_json::from_value(config).unwrap();
            status.inputs.write().insert(
                id,
                InputEndpointStatus::new(name, config, None, None, None, Arc::default()),
            );
        }
        let parker = Parker::new();
        status.eoi(0, parker.unparker(), parker.unparker());
        !status.input_status()[&1].is_paused_by_user()
    }

    /// The recorded output failure gives the log only what the endpoint's
    /// error gives it.  The API keeps the full text.
    #[test]
    fn output_failure_keeps_data_out_of_the_log() {
        use feldera_adapterlib::errors::controller::ControllerError;
        use feldera_types::error::DetailedError;

        let status = ControllerStatus::new(
            serde_json::from_value::<PipelineConfig>(json!({"inputs": {}})).unwrap(),
            0,
            None,
            Uuid::nil(),
        );
        let error = ControllerError::output_transport_error(
            "out",
            true,
            anyhow!("could not write record-value-4417"),
        );
        status.set_output_failure("out", &error);
        let failure = status.output_failure().unwrap();
        let text = failure.log_message();
        assert!(!text.contains("record-value-4417"), "{text}");
        assert!(text.contains("'out'"), "{text}");
        assert!(failure.to_string().contains("record-value-4417"));
    }

    /// The summary lists each connector with a fatal error as failed, and each
    /// other connector with an unhealthy status as unhealthy, sorted by name.
    #[test]
    fn failed_and_unhealthy_connectors() {
        let status = ControllerStatus::new(
            serde_json::from_value::<PipelineConfig>(json!({"inputs": {}})).unwrap(),
            0,
            None,
            Uuid::nil(),
        );
        let input_config: InputEndpointConfig = serde_json::from_value(json!({
            "stream": "t",
            "transport": { "name": "file_input", "config": { "path": "unused" } },
        }))
        .unwrap();
        let output_config: super::OutputEndpointConfig = serde_json::from_value(json!({
            "stream": "v",
            "transport": { "name": "file_output", "config": { "path": "unused" } },
        }))
        .unwrap();

        // (name, fatal error, health, preprocessor stall), in reverse name
        // order, to show that the lists are sorted.
        let inputs = [
            (
                "t.unhealthy",
                false,
                Some(ConnectorHealth::unhealthy("x")),
                false,
            ),
            ("t.stalled", false, None, true),
            ("t.no_health", false, None, false),
            ("t.healthy", false, Some(ConnectorHealth::healthy()), false),
            (
                "t.failed",
                true,
                Some(ConnectorHealth::unhealthy("x")),
                false,
            ),
        ];
        for (id, (name, fatal, health, stall)) in inputs.into_iter().enumerate() {
            let endpoint = InputEndpointStatus::new(
                name,
                input_config.clone(),
                None,
                None,
                None,
                Arc::default(),
            );
            if fatal {
                *endpoint.fatal_error.lock().unwrap() = Some("error".to_string());
            }
            *endpoint.health.lock().unwrap() = health;
            if stall {
                *endpoint.preprocessor_stall.lock().unwrap() = Some("stall".to_string());
            }
            status
                .inputs
                .write()
                .insert(id as super::EndpointId, endpoint);
        }

        let outputs = [
            ("v.unhealthy", false, Some(ConnectorHealth::unhealthy("x"))),
            ("v.healthy", false, Some(ConnectorHealth::healthy())),
            ("v.failed", true, None),
        ];
        for (id, (name, fatal, health)) in outputs.into_iter().enumerate() {
            let endpoint = OutputEndpointStatus::new(
                name,
                &output_config,
                Default::default(),
                None,
                Arc::default(),
            );
            if fatal {
                *endpoint.fatal_error.lock().unwrap() = Some("error".to_string());
            }
            *endpoint.health.lock().unwrap() = health;
            status
                .outputs
                .write()
                .insert(100 + id as super::EndpointId, endpoint);
        }

        let (failed, unhealthy) = status.failed_and_unhealthy_connectors();
        assert_eq!(failed, ["t.failed", "v.failed"]);
        assert_eq!(unhealthy, ["t.stalled", "t.unhealthy", "v.unhealthy"]);
    }

    /// A label stays incomplete until every endpoint with it has finished: it
    /// reached the end of its input, and its buffered records reached the
    /// circuit.  The controller notifies when an endpoint finishes, so that a
    /// multihost host reports its labels to the coordinator again.
    #[test]
    fn label_completes_when_buffered_records_reach_the_circuit() {
        use super::StepResults;
        use feldera_adapterlib::format::BufferSize;
        use futures::FutureExt;

        for config in [
            json!({"name": "test"}),
            json!({"name": "test", "multihost": {"hosts": 2}}),
        ] {
            let status = ControllerStatus::new(
                serde_json::from_value::<PipelineConfig>(config).unwrap(),
                0,
                None,
                Uuid::nil(),
            );
            let input_config = serde_json::from_value(json!({
                "stream": "t",
                "transport": {"name": "datagen", "config": {}},
                "labels": ["backfill"],
            }))
            .unwrap();
            status.inputs.write().insert(
                0,
                InputEndpointStatus::new("labeled", input_config, None, None, None, Arc::default()),
            );
            let parker = Parker::new();
            let unparker = parker.unparker();
            let notify = status.input_completion_notify.clone();
            let mut notified = std::pin::pin!(notify.notified());
            notified.as_mut().enable();
            let backfill = || std::collections::HashSet::from(["backfill".to_string()]);
            let amt = BufferSize {
                records: 3,
                bytes: 30,
            };

            // At the end of its input, the endpoint still has buffered records.
            status.input_batch_from_endpoint(0, amt, unparker);
            status.eoi(0, unparker, unparker);
            assert_eq!(status.incomplete_labels(), backfill());
            assert!(notified.as_mut().now_or_never().is_none());

            // Once they reach the circuit, the endpoint has finished.
            status.extended(
                0,
                StepResults { amt, resume: None },
                Vec::new(),
                unparker,
                unparker,
            );
            assert!(status.incomplete_labels().is_empty());
            assert!(notified.now_or_never().is_some());
        }
    }

    /// In a multihost pipeline, a host does not start an endpoint when its own
    /// part of a label completes, because other hosts may still be reading
    /// theirs.  The coordinator starts it once the label completes on every
    /// host.
    #[test]
    fn multihost_start_after_waits_for_coordinator() {
        assert!(starts_after_local_eoi(json!({"name": "test"})));
        assert!(!starts_after_local_eoi(
            json!({"name": "test", "multihost": {"hosts": 2}})
        ));
    }

    /// A watermark with metadata that arrives when the tracker already holds
    /// `MAX_TRACKED_WATERMARKS` of them replaces the newest one.  The older
    /// watermarks still complete one by one, and the completed frontier
    /// reaches the newest watermark once all of the input completes.
    #[test]
    fn full_watermark_list_keeps_the_newest_watermark() {
        let tracker = WatermarkTracker::new();
        let metrics = InputEndpointMetrics::default();

        // Watermark `i` covers the input up to record `i`.
        let newest = MAX_TRACKED_WATERMARKS as u64 + 5;
        for i in 1..=newest {
            tracker.append(vec![Watermark::new(Timestamp::now(), Some(json!(i)))], i);
        }
        assert_eq!(
            tracker.0.lock().unwrap().watermark_with_metadata_list.len(),
            MAX_TRACKED_WATERMARKS
        );

        let complete = |records| {
            tracker.update_completed(records, Timestamp::now(), &metrics);
            tracker
                .completed_watermark()
                .map(|watermark| watermark.metadata)
        };
        assert_eq!(complete(10), Some(json!(10)));
        assert_eq!(complete(newest), Some(json!(newest)));
    }

    /// In a transaction, each step takes input into the circuit, but nothing
    /// completes until the commit.  The circuit input frontier moves with every
    /// step, also once the tracker is full.  The commit completes the newest
    /// watermark, which keeps the time of the step that took it in.
    #[test]
    fn circuit_input_frontier_moves_in_a_transaction() {
        let tracker = WatermarkTracker::new();
        let metrics = InputEndpointMetrics::default();
        let time = |secs| jiff::Timestamp::from_second(secs).unwrap();
        let circuit_input = || {
            tracker
                .circuit_input_watermark()
                .map(|watermark| (watermark.metadata, watermark.processed_at))
        };
        let completed = || {
            tracker
                .completed_watermark()
                .map(|watermark| (watermark.metadata, watermark.processed_at))
        };

        // Step `i` takes in watermark `i`, which covers the input up to record
        // `i`, and finishes at time `i`.
        let steps = MAX_TRACKED_WATERMARKS as i64 + 5;
        for i in 1..=steps {
            tracker.append(vec![Watermark::new(time(0), Some(json!(i)))], i as u64);
            assert_eq!(
                circuit_input(),
                (i > 1).then(|| (json!(i - 1), time(i - 1)))
            );

            tracker.update_processed(i as u64, time(i));
            tracker.update_completed(0, time(i), &metrics);
            assert_eq!(circuit_input(), Some((json!(i), time(i))));
            assert_eq!(completed(), None);
        }

        tracker.update_completed(steps as u64, time(steps + 1), &metrics);
        assert_eq!(completed(), Some((json!(steps), time(steps))));
        assert_eq!(circuit_input(), Some((json!(steps), time(steps))));
    }

    #[test]
    fn latency_p99_absent_without_samples() {
        let metrics = InputEndpointMetrics::default();
        assert_eq!(metrics.to_api_type().processing_latency_p99_micros, None);
    }

    #[test]
    fn latency_p99_reports_uniform_bucket() {
        let metrics = InputEndpointMetrics::default();
        {
            let mut histogram = metrics.processing_latency_micros_histogram.lock().unwrap();
            for _ in 0..100 {
                histogram.record(1_500u64);
            }
        }
        // Bucket [1000, 1999] holds 1_500, and `quantile` reports its lower bound.
        assert_eq!(
            metrics.to_api_type().processing_latency_p99_micros,
            Some(1_000)
        );
    }

    /// Guards against reporting the median, which hides the slow tail the
    /// column exists to surface.
    #[test]
    fn latency_p99_reports_slow_tail_not_median() {
        let metrics = InputEndpointMetrics::default();
        {
            let mut histogram = metrics.processing_latency_micros_histogram.lock().unwrap();
            // 90 fast samples against 10 slow ones: the median sits in the fast
            // band, rank 99 (ceil(0.99 * 100)) lands in the slow one.
            for _ in 0..90 {
                histogram.record(1_500u64);
            }
            for _ in 0..10 {
                histogram.record(250_000u64);
            }
        }
        // Bucket [200000, 299999] holds 250_000, and `quantile` reports its
        // lower bound. A median would report 1_000 here.
        assert_eq!(
            metrics.to_api_type().processing_latency_p99_micros,
            Some(200_000)
        );
    }

    /// Documents the known limit of a percentile over few samples: one slow
    /// batch in a hundred stays below rank 99.
    #[test]
    fn latency_p99_misses_lone_outlier() {
        let metrics = InputEndpointMetrics::default();
        {
            let mut histogram = metrics.processing_latency_micros_histogram.lock().unwrap();
            for _ in 0..99 {
                histogram.record(1_500u64);
            }
            histogram.record(250_000u64);
        }
        assert_eq!(
            metrics.to_api_type().processing_latency_p99_micros,
            Some(1_000)
        );
    }

    /// Guards against reporting the completion histogram, which tracks a
    /// different span and would silently change the column's meaning.
    #[test]
    fn latency_p99_ignores_completion_histogram() {
        let metrics = InputEndpointMetrics::default();
        metrics
            .completion_latency_micros_histogram
            .lock()
            .unwrap()
            .record(750_000u64);
        assert_eq!(metrics.to_api_type().processing_latency_p99_micros, None);
    }

    /// An error message the size of a Postgres output batch, shaped like the
    /// `anyhow` chain the connector produces: context first, root cause last.
    fn oversized_error() -> String {
        format!(
            "while executing insert statement: [{}]\n\nCaused by:\n    \
             null value in column \"freshness_timestamp\" violates not-null constraint",
            "{\"a\":1},".repeat(150_000)
        )
    }

    #[test]
    fn transport_error_preserves_fatal_flag() {
        let config = serde_json::from_value(json!({
            "stream": "test_output",
            "transport": { "name": "file_output", "config": { "path": "unused" } },
        }))
        .unwrap();
        let endpoint = super::OutputEndpointStatus::new(
            "test",
            &config,
            Default::default(),
            None,
            Arc::default(),
        );
        endpoint.transport_error(false, None, &anyhow!("retry"));
        endpoint.transport_error(true, None, &anyhow!("stopped"));

        let errors = endpoint.to_api_type(true).transport_errors.unwrap();
        assert!(!errors[0].fatal);
        assert!(errors[1].fatal);

        let restored = ConnectorErrorList::from_api_type(errors.clone(), &SecretRedactor::new());
        assert_eq!(restored.to_api_type(), errors);
    }

    #[test]
    fn input_transport_error_preserves_fatal_flag() {
        let config: InputEndpointConfig = serde_json::from_value(json!({
            "stream": "test_input",
            "transport": { "name": "file_input", "config": { "path": "unused" } },
        }))
        .unwrap();
        let endpoint = InputEndpointStatus::new("test", config, None, None, None, Arc::default());
        endpoint.transport_error(false, None, &anyhow!("retry"));
        endpoint.transport_error(true, None, &anyhow!("stopped"));

        let errors = endpoint.transport_errors.lock().unwrap().to_api_type();
        assert!(errors.iter().all(|e| e.record.is_none()));
        assert!(!errors[0].fatal);
        assert!(errors[1].fatal);
    }

    #[test]
    fn add_error_bounds_the_message() {
        let error = oversized_error();
        assert!(error.len() > 1024 * 1024, "test needs an oversized message");

        let mut list = ConnectorErrorList::new();
        list.add_error(
            Some("pg_exec"),
            &anyhow!("{error}"),
            1,
            false,
            &SecretRedactor::new(),
        );

        let stored = list.to_api_type();
        assert_eq!(stored.len(), 1);
        assert!(
            stored[0].message.len() <= MAX_CONNECTOR_ERROR_LEN + 64,
            "stored message is {} bytes",
            stored[0].message.len()
        );
    }

    /// A stored connector error shows a resolved secret as its reference.
    #[test]
    fn stored_error_shows_the_secret_reference_not_the_value() {
        secret_redactor().register("${secret:kubernetes:pg/uri}", "stats-test-secret-value");

        let mut errors = ConnectorErrorList::new();
        errors.add_error(
            None,
            &anyhow!("connect to stats-test-secret-value refused"),
            1,
            false,
            &SecretRedactor::new(),
        );

        let stored = errors.to_api_type();
        assert_eq!(
            stored[0].message,
            "connect to ${secret:kubernetes:pg/uri} refused"
        );
    }

    /// A connector error restored from a checkpoint written before the fix
    /// can hold the resolved value; it is stored as the reference.
    #[test]
    fn restored_error_shows_the_secret_reference_not_the_value() {
        secret_redactor().register("${secret:kubernetes:pg/uri}", "stats-restore-secret-value");

        let restored = ConnectorErrorList::from_api_type(
            vec![ConnectorError {
                timestamp: Timestamp::now(),
                index: 1,
                tag: None,
                message: "connect to stats-restore-secret-value refused".to_string(),
                record: None,
                fatal: false,
            }],
            &SecretRedactor::new(),
        );
        assert_eq!(
            restored.to_api_type()[0].message,
            "connect to ${secret:kubernetes:pg/uri} refused"
        );
    }

    fn endpoint_redactor(reference: &str, value: &str) -> Arc<SecretRedactor> {
        let redactor = Arc::new(SecretRedactor::new());
        redactor.register(reference, value);
        redactor
    }

    fn input_status(
        redactor: Arc<SecretRedactor>,
        checkpoint: Option<&CheckpointInputEndpointMetrics>,
    ) -> InputEndpointStatus {
        let config = serde_json::from_value(json!({
            "stream": "input",
            "transport": { "name": "file_input", "config": { "path": "unused" } },
        }))
        .unwrap();
        InputEndpointStatus::new("input", config, None, checkpoint, None, redactor)
    }

    fn output_status(
        redactor: Arc<SecretRedactor>,
        checkpoint: Option<&CheckpointOutputEndpointMetrics>,
    ) -> OutputEndpointStatus {
        let config = serde_json::from_value(json!({
            "stream": "output",
            "transport": { "name": "file_output", "config": { "path": "unused" } },
        }))
        .unwrap();
        OutputEndpointStatus::new("output", &config, Default::default(), checkpoint, redactor)
    }

    #[test]
    fn parse_error_stores_the_redacted_record() {
        let reference = "${secret:kubernetes:parse/key}";
        let value = "parse-record-secret";
        let endpoint = input_status(endpoint_redactor(reference, value), None);
        let record = format!("row {value}");
        let error =
            ParseError::text_envelope_error("bad row".into(), &record, Some("try again".into()));
        endpoint.parse_error(None, &error);

        let errors = endpoint.parse_errors.lock().unwrap().to_api_type();
        let expected = format!("row {reference}");
        assert_eq!(errors[0].record.as_deref(), Some(expected.as_str()));
        assert_eq!(
            errors[0].message,
            format!("Parse error: bad row\nInvalid fragment: '{expected}'\ntry again")
        );
        let restored = ConnectorErrorList::from_api_type(errors.clone(), &endpoint.redactor);
        assert_eq!(restored.to_api_type(), errors);
    }

    #[test]
    fn parse_error_hides_a_secret_that_crosses_the_start_of_the_record() {
        let reference = "${secret:kubernetes:parse/boundary}";
        let value = "fragment: 'private-row";
        let endpoint = input_status(endpoint_redactor(reference, value), None);
        let error = ParseError::text_envelope_error("bad row".into(), "private-row", None);
        endpoint.parse_error(None, &error);

        let errors = endpoint.parse_errors.lock().unwrap().to_api_type();
        assert!(!errors[0].message.contains(value));
        assert!(errors[0].message.contains(reference));
        assert_eq!(errors[0].record, None);
    }

    #[test]
    fn restore_cuts_a_long_record_at_the_live_limit() {
        let error = ConnectorError {
            record: Some("r".repeat(5000)),
            ..Default::default()
        };
        let errors = ConnectorErrorList::from_api_type(vec![error], &SecretRedactor::new());
        let expected = format!("{}...", "r".repeat(MAX_CONNECTOR_ERROR_LEN / 2 - 3));
        assert_eq!(errors.to_api_type()[0].record.as_ref(), Some(&expected));
    }

    fn long_parse_error(description: &str, record: &str, suggestion: String) -> ConnectorError {
        let endpoint = input_status(Arc::default(), None);
        let error =
            ParseError::text_envelope_error(description.into(), record, Some(suggestion.into()));
        endpoint.parse_error(None, &error);
        endpoint
            .parse_errors
            .lock()
            .unwrap()
            .to_api_type()
            .pop()
            .unwrap()
    }

    #[test]
    fn long_parse_error_keeps_record() {
        let record = "r".repeat(4096);
        let error = long_parse_error(&"d".repeat(6144), &record, "s".repeat(6144));
        assert_eq!(error.record.as_deref(), Some(record.as_str()));
        assert!(
            error
                .message
                .contains(&format!("\nInvalid fragment: '{record}'\n"))
        );
        assert!(error.message.starts_with("Parse error: ddd"));
        assert!(error.message.ends_with("sss..."));
        assert!(error.message.len() <= MAX_CONNECTOR_ERROR_LEN);
    }

    #[test]
    fn long_parse_error_cuts_at_utf8_boundaries() {
        let record = "🦀".repeat(1024);
        let suggestion = format!("a{}bc", "日".repeat(2047));
        let error = long_parse_error(&"日".repeat(2048), &record, suggestion);
        assert_eq!(error.record.as_deref(), Some(record.as_str()));
        assert!(
            error
                .message
                .contains(&format!("\nInvalid fragment: '{record}'\n"))
        );
        assert!(error.message.starts_with("Parse error: 日"));
        assert!(error.message.ends_with("日..."));
        assert!(error.message.len() <= MAX_CONNECTOR_ERROR_LEN);
    }

    #[test]
    fn parse_error_bounds_an_expanded_reference() {
        let reference = "${secret:kubernetes:expanded/key}";
        let value = "expand-this-secret";
        let endpoint = input_status(endpoint_redactor(reference, value), None);
        let record = format!("{value} ").repeat(200);
        endpoint.parse_error(
            None,
            &ParseError::text_envelope_error("bad".into(), &record, None),
        );
        let errors = endpoint.parse_errors.lock().unwrap().to_api_type();
        let record = errors[0].record.as_deref().unwrap();
        assert_eq!(record.len(), MAX_CONNECTOR_ERROR_LEN / 2);
        assert!(record.starts_with(reference));
        assert!(record.ends_with("..."));
        assert!(errors[0].message.contains(record));
    }

    #[test]
    fn long_parse_error_without_record_keeps_middle_cut() {
        let endpoint = input_status(Arc::default(), None);
        let error = ParseError::new(oversized_error(), None, None, None, None, None, None);
        endpoint.parse_error(None, &error);
        let errors = endpoint.parse_errors.lock().unwrap().to_api_type();
        assert_eq!(errors[0].record, None);
        assert_eq!(errors[0].message, bound_error_message(&error.to_string()));
    }

    #[test]
    fn restore_keeps_a_record_missing_from_the_message() {
        let reference = "${secret:kubernetes:foreign/key}";
        let value = "foreign-checkpoint-secret";
        let redactor = endpoint_redactor(reference, value);
        let errors = vec![ConnectorError {
            message: format!("failure {value}"),
            record: Some(format!("row {value}")),
            ..Default::default()
        }];
        let errors = ConnectorErrorList::from_api_type(errors, &redactor).to_api_type();
        assert_eq!(errors[0].message, format!("failure {reference}"));
        assert_eq!(errors[0].record, Some(format!("row {reference}")));
    }

    #[test]
    fn binary_parse_error_stores_record() {
        let endpoint = input_status(Arc::default(), None);
        let error = ParseError::bin_event_error("bad avro".into(), 3, &[255u8; 4096], None);
        endpoint.parse_error(None, &error);
        let errors = endpoint.parse_errors.lock().unwrap().to_api_type();
        let record = errors[0].record.as_deref().unwrap();
        assert!(record.starts_with("[255, 255") && record.ends_with(", ...]"));
        assert_eq!(errors[0].message, error.to_string());
        let restored = ConnectorErrorList::from_api_type(errors.clone(), &SecretRedactor::new());
        assert_eq!(restored.to_api_type(), errors);
    }

    #[test]
    fn secret_in_description_and_record_is_redacted() {
        let (reference, value) = ("${secret:kubernetes:qa/key}", "qa-secret-value");
        let endpoint = input_status(endpoint_redactor(reference, value), None);
        let error = ParseError::text_event_error(
            "failed",
            format!("bad value {value}"),
            1,
            Some(&format!("{{\"x\":\"{value}\"}}")),
            None,
        );
        endpoint.parse_error(None, &error);
        let errors = endpoint.parse_errors.lock().unwrap().to_api_type();
        let record = errors[0].record.as_deref().unwrap();
        assert!(!errors[0].message.contains(value) && !record.contains(value));
        assert!(errors[0].message.contains(record));
    }

    /// Input transport, fatal, and parse errors show the input's reference.
    #[test]
    fn input_errors_show_endpoint_reference() {
        let reference = "${secret:kubernetes:input/key}";
        let value = "input-error-test-value";
        let input = input_status(endpoint_redactor(reference, value), None);

        input.transport_error(true, None, &anyhow!(value));
        input.parse_error(
            None,
            &ParseError::text_envelope_error(value.to_owned(), "", None),
        );

        let status = input.to_api_type(true);
        assert_eq!(
            (
                status.transport_errors.unwrap()[0].message.as_str(),
                status.fatal_error.as_deref()
            ),
            (reference, Some(reference))
        );
        assert_eq!(
            status.parse_errors.unwrap()[0].message,
            format!("Parse error: {reference}\nInvalid fragment: ''")
        );
    }

    #[test]
    fn output_record_error_reaches_status() {
        let reference = "${secret:kubernetes:output/row}";
        let value = "output-record-secret";
        let output = output_status(endpoint_redactor(reference, value), None);
        let error = anyhow::Error::new(super::ErrorWithUserData::new(
            "cannot write",
            value,
            Some(anyhow!("server quoted {value}")),
        ))
        .context("worker");
        output.transport_error(false, None, &error);
        output.encode_error(None, &error);
        output.transport_error(false, None, &anyhow!("connection closed"));

        let status = output.to_api_type(true);
        let transport = status.transport_errors.unwrap();
        for entry in [&transport[0], &status.encode_errors.unwrap()[0]] {
            assert_eq!(entry.record.as_deref(), Some(reference));
            assert_eq!(
                entry.message,
                format!(
                    "worker: cannot write\nInvalid fragment: '{reference}': server quoted {reference}"
                )
            );
        }
        assert_eq!(transport[1].record, None);
        assert_eq!(transport[1].message, "connection closed");
    }

    #[test]
    fn output_record_error_keeps_server_detail_that_fits() {
        let detail = "s".repeat(MAX_CONNECTOR_ERROR_LEN - 256);
        let error = anyhow::Error::new(super::ErrorWithUserData::new(
            "write failed",
            "row",
            Some(anyhow!("{detail}")),
        ));
        let output = output_status(Arc::default(), None);
        output.transport_error(false, None, &error);
        let entry = output.to_api_type(true).transport_errors.unwrap().remove(0);
        assert_eq!(entry.message, format!("{error:#}"));
    }

    #[test]
    fn output_record_boundary_keeps_bundle_marker() {
        let output = output_status(
            endpoint_redactor("${secret:kubernetes:output/start}", "fragment: 'private"),
            None,
        );
        let error = super::ErrorWithUserData::new(
            "cannot write",
            "private row",
            Some(anyhow!("server quoted another row")),
        );
        let error = anyhow::Error::new(error);
        output.update_health(ConnectorHealth::unhealthy(&format!("{error:#}")));
        output.transport_error(false, None, &error);
        let status = output.to_api_type(true);
        let description = status.health.unwrap().description.unwrap();
        assert!(description.contains("Invalid fragment:"));
        assert!(!description.contains("private"));
        let entry = &status.transport_errors.unwrap()[0];
        assert!(entry.record.is_none());
        assert!(entry.message.contains("Invalid fragment:"));
        assert!(entry.message.contains("${secret:kubernetes:output/start}"));
        assert!(entry.message.contains("server quoted another row"));
        assert!(!entry.message.contains("private"));
    }

    /// Output transport, fatal, and encode errors show the output's reference.
    #[test]
    fn output_errors_show_endpoint_reference() {
        let reference = "${secret:kubernetes:output/key}";
        let value = "output-error-test-value";
        let output = output_status(endpoint_redactor(reference, value), None);

        output.transport_error(true, None, &anyhow!(value));
        output.encode_error(None, &anyhow!(value));

        let status = output.to_api_type(true);
        assert_eq!(
            (
                status.transport_errors.unwrap()[0].message.as_str(),
                status.fatal_error.as_deref()
            ),
            (reference, Some(reference))
        );
        assert_eq!(status.encode_errors.unwrap()[0].message, reference);
    }

    /// Input and output health descriptions show the endpoint's reference.
    #[test]
    fn unhealthy_descriptions_show_endpoint_reference() {
        let reference = "${secret:kubernetes:health/key}";
        let value = "health-description-test-value";
        let input = input_status(endpoint_redactor(reference, value), None);
        let output = output_status(endpoint_redactor(reference, value), None);

        input.update_health(ConnectorHealth::unhealthy(value));
        output.update_health(ConnectorHealth::unhealthy(value));

        let input_health = input.to_api_type(false).health.unwrap();
        let output_health = output.to_api_type(false).health.unwrap();
        assert_eq!(
            (
                input_health.description.as_deref(),
                output_health.description.as_deref()
            ),
            (Some(reference), Some(reference))
        );
    }

    /// A health description keeps a registered URL's reference and hides other passwords.
    #[test]
    fn unhealthy_descriptions_scrub_connection_passwords() {
        let reference = "${secret:kubernetes:health/url}";
        let url = "postgres://u:health-password@health.example/db";
        let input = input_status(endpoint_redactor(reference, url), None);
        input.update_health(ConnectorHealth::unhealthy(&format!(
            "{url} or postgres://u:pw@host/db"
        )));
        let health = input.to_api_type(false).health.unwrap();
        assert_eq!(
            health.description.unwrap(),
            format!("{reference} or postgres://u:[REDACTED]@host/db")
        );
    }

    /// Restored lists show the endpoint's reference and retain both limits.
    #[test]
    fn restored_errors_show_endpoint_reference_and_obey_limits() {
        let reference = "${secret:kubernetes:checkpoint/key}";
        let value = "restore-test-value";
        let mut errors: Vec<_> = (0..=MAX_CONNECTOR_ERRORS as u64)
            .map(|index| ConnectorError {
                index,
                message: value.to_owned(),
                ..Default::default()
            })
            .collect();
        let padding = "x".repeat(MAX_CONNECTOR_ERROR_LEN - value.len() - 1);
        errors.last_mut().unwrap().message = format!("{value} {padding}");

        let input = input_status(
            endpoint_redactor(reference, value),
            Some(&CheckpointInputEndpointMetrics {
                transport_errors: errors.clone(),
                parse_errors: errors.clone(),
                ..Default::default()
            }),
        )
        .to_api_type(true);
        let output = output_status(
            endpoint_redactor(reference, value),
            Some(&CheckpointOutputEndpointMetrics {
                transport_errors: errors.clone(),
                encode_errors: errors,
                ..Default::default()
            }),
        )
        .to_api_type(true);

        let bounded = bound_error_message(&format!("{reference} {padding}"));
        assert!(bounded.contains("bytes elided"));
        for errors in [
            input.transport_errors,
            input.parse_errors,
            output.transport_errors,
            output.encode_errors,
        ] {
            let errors = errors.unwrap();
            assert_eq!(errors.len(), MAX_CONNECTOR_ERRORS);
            assert_eq!(errors[0].index, 1);
            assert_eq!(errors[0].message, reference);
            assert_eq!(errors.last().unwrap().message, bounded);
        }
    }

    /// Two endpoints that read the same value each show their own reference.
    #[test]
    fn shared_value_shows_each_endpoint_reference() {
        let value = "shared-endpoint-test-value";
        let input_ref = "${secret:kubernetes:source/key}";
        let output_ref = "${secret:kubernetes:sink/key}";
        let input = input_status(endpoint_redactor(input_ref, value), None);
        let output = output_status(endpoint_redactor(output_ref, value), None);
        input.transport_error(true, None, &anyhow!(value));
        output.transport_error(true, None, &anyhow!(value));
        assert_eq!(
            (
                input.fatal_error().as_deref(),
                output.fatal_error().as_deref()
            ),
            (Some(input_ref), Some(output_ref))
        );
    }

    /// A secret spanning the truncation point is replaced before the message is capped.
    #[test]
    fn oversized_error_shows_endpoint_reference_before_truncation() {
        let reference = "${secret:kubernetes:oversize/key}";
        let value = "oversized-error-test-value".repeat(8);
        let padding = "x".repeat((MAX_CONNECTOR_ERROR_LEN - reference.len() - 2) / 2);
        let message = format!("{padding} {value} {padding}");
        assert!(message.len() > MAX_CONNECTOR_ERROR_LEN);

        let input = input_status(endpoint_redactor(reference, &value), None);
        input.transport_error(true, None, &anyhow!(message));

        let stored = input.fatal_error().unwrap();
        assert!(
            stored.contains(reference),
            "missing reference in the middle"
        );
        assert!(!stored.contains(&value));
        assert!(stored.len() <= MAX_CONNECTOR_ERROR_LEN);
    }

    /// Truncation must keep the root cause, which sits at the end of the chain.
    #[test]
    fn bounding_keeps_both_ends_of_the_message() {
        let bounded = bound_error_message(&oversized_error());

        assert!(bounded.starts_with("while executing insert statement:"));
        assert!(bounded.ends_with("violates not-null constraint"));
        assert!(bounded.contains("bytes elided"));
    }

    #[test]
    fn bounding_leaves_a_normal_message_intact() {
        let error = "postgres error: permanent: SqlState: Some(SqlState(E23502))";
        assert_eq!(bound_error_message(error), error);
    }

    /// A checkpoint written before the bound existed must not reintroduce an
    /// unbounded message on restore.
    #[test]
    fn from_api_type_bounds_restored_messages() {
        let restored = ConnectorErrorList::from_api_type(
            vec![ConnectorError {
                timestamp: Timestamp::now(),
                index: 1,
                tag: Some("pg_exec".to_string()),
                message: oversized_error(),
                record: None,
                fatal: false,
            }],
            &SecretRedactor::new(),
        );

        let stored = restored.to_api_type();
        assert_eq!(stored.len(), 1);
        assert!(
            stored[0].message.len() <= MAX_CONNECTOR_ERROR_LEN + 64,
            "restored message is {} bytes",
            stored[0].message.len()
        );
    }
}
