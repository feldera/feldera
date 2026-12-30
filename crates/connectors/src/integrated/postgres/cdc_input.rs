use crate::transport::{
    InputEndpoint, InputQueue, InputReaderCommand, IntegratedInputEndpoint, NonFtInputReaderCommand,
};
use crate::{ControllerError, InputConsumer, InputReader, PipelineState, RecordFormat};
use anyhow::{Result as AnyResult, anyhow};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use etl::config::{
    BatchConfig, InvalidatedSlotBehavior, MemoryBackpressureConfig, PgConnectionConfig,
    PipelineConfig, TableSyncCopyConfig, TcpKeepaliveConfig,
};
use etl::data::{ArrayCell, Cell, Date, OldTableRow, PgTime, TableRow, Timestamp, UpdatedTableRow};
use etl::destination::{
    Destination, DestinationWriteStatus, DropTableForCopyResult, TableCopyBatchId,
    WriteEventsDurability, WriteEventsResult, WriteTableRowsResult,
};
use etl::error::{ErrorKind, EtlResult};
use etl::etl_error;
use etl::event::Event;
use etl::pipeline::Pipeline;
use etl::schema::{ReplicatedTableSchema, TableId};
use etl::store::{
    CachedStore, PostgresStore, SchemaStore, StateStore, TableRetryPolicy, TableState,
    TableStateType,
};
use feldera_adapterlib::catalog::{DeCollectionStream, InputCollectionHandle};
use feldera_adapterlib::format::ParseError;
use feldera_adapterlib::transport::{Resume, Step, Watermark};
use feldera_types::adapter_stats::ConnectorHealth;
use feldera_types::config::FtModel;
use feldera_types::coordination::Completion;
use feldera_types::error::debug_detail;
use feldera_types::format::json::JsonFlavor;
use feldera_types::library_error::LibraryError;
use feldera_types::transport::postgres::{
    PostgresCdcBatchConfig, PostgresCdcMemoryBackpressureConfig, PostgresCdcReaderConfig,
    PostgresTlsConfig,
};
use itertools::Itertools;
use serde_json::{Value, json};
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Debug, Formatter};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tokio::select;
use tokio::sync::mpsc;
use tokio::sync::watch::{Receiver, Sender, channel};
use tokio_postgres::NoTls;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};
use url::Url;
use xxhash_rust::xxh3::xxh3_64;

use super::tls::{make_etl_tls_config, make_tls_connector};

/// The etl pipeline the connector runs: Postgres-backed state, Feldera sink.
type EtlPipeline = Pipeline<PostgresStore, FelderaDestination>;

/// Answers one etl write. etl keeps the constructor of its result senders
/// private, so the connector boxes the answer rather than move the sender
/// around, as the copy barrier already does.
type Ack = Box<dyn FnOnce() + Send>;

/// Acknowledgments waiting for the step that holds their rows to become
/// durable.
type DeferredAcks = Vec<Ack>;

/// Acknowledgments and the step whose input holds their rows.
///
/// The step and the frontier are both step counts, so naming this one keeps a
/// call site from passing one where the other belongs.
struct HeldAcks {
    /// The step the flush that earned these acknowledgments fed.
    flush_step: Step,
    acks: DeferredAcks,
}

/// Table errors a connector older than the `drain_on_shutdown` pin left behind
/// when Feldera stopped it mid-write: the refusal it recorded itself, and the
/// error etl records for a result whose sender was dropped. etl persisted both
/// as `ManualRetry` table errors, which it never retries on its own, so a
/// start after an upgrade rolls them back (see [`reconcile_table_state`]).
/// A stop records neither any more: etl now abandons the pending write, and
/// the connector parks the results it cannot answer instead of dropping them.
/// The second text is etl's, from `destination/async_result.rs`, for a result
/// sender dropped unanswered, which only a connector bug does now.
const LEGACY_STOP_ERRORS: [&str; 2] = [
    "Postgres CDC input connector terminated before accepting batch",
    "Async result channel closed before sending",
];

/// Whether a stored table error is one an older connector left at a stop.
/// Such writes were never acknowledged, so replaying them is safe.
fn is_legacy_stop_error(reason: &str) -> bool {
    LEGACY_STOP_ERRORS
        .iter()
        .any(|marker| reason.contains(marker))
}

/// etl persists table failures as text, so use the same diagnostics for startup
/// errors and failures reported later by the table monitor. Keep unrelated
/// errors free of setup advice and retain the original PostgreSQL diagnostic.
/// Return a single-layer error so the controller's root-cause formatter shows
/// the complete message and hint without repeating etl's embedded diagnostics.
fn with_setup_hint(error: anyhow::Error, run_source_migrations: bool) -> anyhow::Error {
    let message = error.to_string();
    let diagnostic = message.to_ascii_lowercase();
    let permission_denied = [
        "permission denied",
        "must be superuser",
        "must be a superuser",
        "must be owner",
    ]
    .iter()
    .any(|text| diagnostic.contains(text));
    let missing_helper = diagnostic.contains("does not exist")
        && ["etl.describe_table_schema(", "etl.describe_table_identity("]
            .iter()
            .any(|function| diagnostic.contains(function));
    if !permission_denied && !missing_helper {
        return error;
    }

    let hint = if run_source_migrations {
        "With run_source_migrations=true, connect as a superuser to install etl's source \
         objects. To use a non-superuser role instead, have an administrator install the \
         source objects and apply the required runtime grants before setting \
         run_source_migrations=false."
    } else {
        "With run_source_migrations=false, have an administrator install or update etl's \
         source objects and grant EXECUTE on its schema helper functions, SELECT on every \
         table in the publication and USAGE on their schemas, plus the required database, \
         etl schema, and state-table privileges. The runtime role also needs the REPLICATION \
         attribute."
    };
    let message = message.trim_end();
    let separator = if message.ends_with('.') { " " } else { ". " };
    anyhow!(
        "{message}{separator}Hint: {hint} State-store migrations still run regardless of this flag. \
         See 'Running as a non-superuser': {NON_SUPERUSER_DOCS}"
    )
}

const NON_SUPERUSER_DOCS: &str =
    "https://docs.feldera.com/connectors/sources/postgresql-cdc#running-as-a-non-superuser";

/// The `ddl_command_end` event trigger that etl's source migrations install.
const DDL_EVENT_TRIGGER: &str = "supabase_etl_ddl_message_trigger";

/// Fail when etl's DDL event trigger is missing or disabled. Without it the
/// source emits no schema-change messages: a dropped column or a changed
/// column type would then be decoded silently against the stale schema.
/// `pg_event_trigger` is readable by every role, so the check needs no grant.
async fn verify_ddl_event_trigger(client: &tokio_postgres::Client) -> AnyResult<()> {
    let row = client
        .query_opt(
            "select evtenabled::text from pg_event_trigger where evtname = $1",
            &[&DDL_EVENT_TRIGGER],
        )
        .await
        .map_err(LibraryError::wrap)?;
    let problem = match row {
        None => "does not exist in the source database",
        Some(row) if row.get::<_, String>(0) == "D" => "is disabled in the source database",
        Some(_) => return Ok(()),
    };
    Err(anyhow!(
        "etl's event trigger '{DDL_EVENT_TRIGGER}' {problem}, so schema changes to the \
         published tables would go unnoticed. Have an administrator recreate or enable it \
         (see 'Running as a non-superuser': {NON_SUPERUSER_DOCS})"
    ))
}

/// Integrated input connector that reads from Postgres via logical replication (CDC).
pub struct PostgresCdcInputEndpoint {
    inner: Arc<PostgresCdcInputInner>,
}

impl PostgresCdcInputEndpoint {
    pub fn new(
        endpoint_name: &str,
        config: &PostgresCdcReaderConfig,
        consumer: Box<dyn InputConsumer>,
    ) -> Result<Self, ControllerError> {
        config
            .validate()
            .map_err(|e| ControllerError::invalid_transport_configuration(endpoint_name, &e))?;
        // A URI that does not parse fails here, where the other configuration
        // errors do, rather than once the reader starts.
        parse_pg_uri(&config.uri, &config.tls, endpoint_name).map_err(|e| {
            ControllerError::invalid_transport_configuration(
                endpoint_name,
                &format!("failed to parse Postgres URI: {e}"),
            )
        })?;

        Ok(Self {
            inner: Arc::new(PostgresCdcInputInner::new(
                endpoint_name,
                config.clone(),
                consumer,
            )),
        })
    }
}

impl InputEndpoint for PostgresCdcInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        Some(FtModel::AtLeastOnce)
    }
}

impl IntegratedInputEndpoint for PostgresCdcInputEndpoint {
    fn open(
        self: Box<Self>,
        input_handle: &InputCollectionHandle,
        resume_info: Option<serde_json::Value>,
    ) -> AnyResult<Box<dyn InputReader>> {
        Ok(Box::new(PostgresCdcInputReader::new(
            &self.inner,
            input_handle,
            resume_info,
        )?))
    }
}

pub(super) struct PostgresCdcInputReader {
    sender: Sender<PipelineState>,
    inner: Arc<PostgresCdcInputInner>,
}

#[cfg(any(test, feature = "testing"))]
impl PostgresCdcInputReader {
    /// The state last sent to the connector's worker.
    pub(super) fn state(&self) -> PipelineState {
        *self.sender.borrow()
    }

    /// The writes of etl that had to wait for the end of a pause so far, before any of their rows
    /// were queued.
    pub(super) fn writes_held(&self) -> usize {
        self.inner.writes_held.load(Ordering::Relaxed)
    }

    /// The buffers with rows of the initial copy that were queued so far.
    pub(super) fn copied_buffers(&self) -> usize {
        self.inner.copy.queued.load(Ordering::Relaxed)
    }
}

impl PostgresCdcInputReader {
    fn new(
        endpoint: &Arc<PostgresCdcInputInner>,
        input_handle: &InputCollectionHandle,
        resume_info: Option<serde_json::Value>,
    ) -> AnyResult<Self> {
        // The connector reports a barrier for every step until a complete copy
        // of the table is in the circuit, so no checkpoint and no suspended
        // state can hold a partial copy. Resuming from one therefore needs no
        // redo. Fault tolerance without any checkpoint is the case #6121
        // describes: the circuit starts empty while etl may have recorded the
        // table sync as complete, so the copy has to be read again. A restart
        // without fault tolerance keeps resuming from the replication slot
        // alone.
        let redo_snapshot = resume_info.is_none() && endpoint.strict;
        let resumed_copy = ResumedCopy::of(resume_info.as_ref());
        let (sender, receiver) = channel(PipelineState::Paused);
        let endpoint_clone = endpoint.clone();

        let (init_status_sender, init_status_receiver) =
            tokio::sync::oneshot::channel::<Result<(), ControllerError>>();

        let input_stream = input_handle
            .handle
            .configure_deserializer(RecordFormat::Json(JsonFlavor::Datagen))?;

        // Non-nullable columns of the Feldera table, in canonical form.
        // Each of them must exist in the PostgreSQL table.
        let feldera_required_columns: Vec<String> = input_handle
            .schema
            .fields
            .iter()
            .filter(|f| !f.columntype.nullable)
            .map(|f| f.name.name())
            .collect();

        let endpoint_name = endpoint.endpoint_name.clone();
        thread::Builder::new()
            .name(format!("pgcdc-{endpoint_name}"))
            .stack_size(RUNTIME_THREAD_STACK_SIZE)
            .spawn(move || {
                // etl spawns its workers onto the ambient runtime. A runtime of
                // the connector's own keeps them off the process-wide one and,
                // above all, lets a stop end them: shutting it down once the
                // worker task has returned cancels whatever etl left running
                // and closes its replication connections, so PostgreSQL
                // releases the slots however the stop went (#7170, #7201).
                let runtime = match tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(RUNTIME_WORKER_THREADS)
                    .thread_name(format!("pgcdc-rt-{endpoint_name}"))
                    .thread_stack_size(RUNTIME_THREAD_STACK_SIZE)
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(e) => {
                        let _ =
                            init_status_sender.send(Err(ControllerError::input_transport_error(
                                &endpoint_name,
                                true,
                                anyhow!("failed to start the connector's tokio runtime: {e}"),
                            )));
                        return;
                    }
                };
                block_on_then_shut_down(
                    runtime,
                    endpoint_clone.worker_task(
                        input_stream,
                        feldera_required_columns,
                        receiver,
                        init_status_sender,
                        redo_snapshot,
                        resumed_copy,
                    ),
                );
            })
            .expect("failed to create Postgres CDC input connector thread");

        init_status_receiver.blocking_recv().map_err(|_| {
            ControllerError::input_transport_error(
                &endpoint.endpoint_name,
                true,
                anyhow!("worker thread terminated unexpectedly during initialization"),
            )
        })??;

        Ok(Self {
            sender,
            inner: endpoint.clone(),
        })
    }
}

impl InputReader for PostgresCdcInputReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        if matches!(command, InputReaderCommand::Replay { .. }) {
            panic!(
                "replay command is not supported by PostgresCdcInputReader; this is a bug, please report it to Feldera developers: https://github.com/feldera/feldera/issues/"
            );
        }

        match command.as_nonft().unwrap() {
            NonFtInputReaderCommand::Queue => {
                // Flush queue to circuit, collecting timestamps for watermarks.
                let (buffer_size, _hasher, flushed) = self.inner.queue.flush_with_aux();

                let watermarks: Vec<Watermark> = flushed
                    .iter()
                    .map(|(ts, _)| Watermark::new(*ts, None))
                    .collect();
                // The flush is what puts the rows in the circuit, so it is
                // also what answers a held copy barrier.
                let snapshot_buffers = count_snapshot_buffers(&flushed);
                let barrier_held = self.inner.copy.note_buffers_flushed(snapshot_buffers);

                let copy_open = self.inner.copy.copy_open();
                // A pending checkpoint stops the controller from stepping on
                // the checkpoint timer, so with etl's copy barrier held and
                // only queued buffers left, ask for the step that clears it.
                // Queued buffers ask for a step of their own, so this is a
                // backstop.
                if copy_open && barrier_held {
                    self.inner.consumer.request_step();
                }
                let resume = resume_for(
                    copy_open,
                    self.inner.pipeline_id,
                    self.inner.copy.sync_done_lsn(),
                );

                // Report data to controller with resume metadata (must be
                // called exactly once per Queue command).
                self.inner
                    .consumer
                    .extended(buffer_size, Some(resume), watermarks);

                // The flush answers the writes it completed, and only those.
                let acks = take_acks(flushed);
                if !acks.is_empty() {
                    // After a fatal error, this stops the connector.
                    self.inner.acknowledge_after_step(acks);
                }
            }
            NonFtInputReaderCommand::Transition(state) => drop(self.sender.send_replace(state)),
        }
    }

    fn is_closed(&self) -> bool {
        self.inner.queue.is_empty() && self.sender.is_closed()
    }
}

impl Drop for PostgresCdcInputReader {
    fn drop(&mut self) {
        self.disconnect();
    }
}

/// etl result senders the connector keeps alive without answering, once it is
/// stopping.
///
/// etl's workers leave their waits when the shutdown request reaches them,
/// and with draining off the apply loop abandons the result it has pending.
/// A sender dropped before then is an error instead, which etl's table-sync
/// worker persists as a manual retry that only a rollback at the next start
/// clears. Parked senders drop with the connector, after etl has stopped.
#[derive(Default)]
struct ParkedResults(Mutex<Vec<Box<dyn Any + Send>>>);

impl ParkedResults {
    fn park(&self, result: impl Any + Send) {
        self.0.lock().unwrap().push(Box::new(result));
    }
}

/// The checkpoint barrier the connector holds while a copy of the source table
/// is on its way into the circuit.
///
/// etl issues a terminal empty `write_table_rows` once every copy worker of an
/// attempt has finished, and records the copy as finished only if that call
/// answers `Durable`. The connector therefore answers each batch of copy rows
/// with `Accepted` and holds the terminal call until the buffers it queued have
/// been flushed into the circuit. Until that happens the reader reports
/// [`Resume::Barrier`], so neither a checkpoint nor a suspended state can hold
/// a partial copy (#6121).
struct CopyBarrier {
    state: Mutex<CopyBarrierState>,
    /// Snapshot buffers queued since the connector started, never reset. etl
    /// records no state transition between the start and the end of a copy, so
    /// for a copy under way this and `flushed` are the only signs of progress
    /// [`TableProgress`] has.
    queued: AtomicUsize,
    /// Snapshot buffers flushed into the circuit since the connector started,
    /// never reset. Once etl has handed over its last batch and waits on the
    /// terminal barrier, `queued` stands still and this is what still moves.
    flushed: AtomicUsize,
    /// The `sync_done` LSN etl has recorded for the source table, as
    /// [`TableErrorMonitor`] last saw it; zero until etl records one. etl
    /// records it only after the connector answered the copy's terminal
    /// barrier, so any value seen here belongs to a copy the circuit already
    /// holds, and the reader writes it into every step's resume metadata. A
    /// start that resumes from a checkpoint compares it with etl's current
    /// LSN: a newer one means etl completed a copy after that checkpoint,
    /// whose rows are in neither the checkpoint nor the events etl replays,
    /// so the copy has to be read again.
    sync_done_lsn: AtomicU64,
}

/// The barrier proper, which the destination and the reader move in step.
struct CopyBarrierState {
    /// A copy of the source table is under way, or its rows have not all
    /// reached the circuit.
    copy_open: bool,
    /// The circuit holds the copy, but etl has not yet been seen to record it
    /// as `sync_done`. The reader keeps reporting a barrier until then, so
    /// every resumable step after a copy carries that copy's LSN in its
    /// resume metadata; see [`CopyBarrier::sync_done_lsn`].
    awaiting_sync_record: bool,
    /// Snapshot buffers queued and not yet flushed into the circuit. Streamed
    /// events share the queue, so "the queue is empty" is the wrong test.
    pending: usize,
    /// etl's terminal copy barrier, held until `pending` reaches zero. Calling
    /// it answers etl with `Durable`.
    terminal: Option<Ack>,
}

impl CopyBarrier {
    /// A barrier that is up. What etl has stored about the source table decides
    /// whether it stays up, and the connector reads that only once it has
    /// connected; see [`CopyBarrier::set_copy_open`].
    fn new() -> Self {
        Self {
            state: Mutex::new(CopyBarrierState {
                copy_open: true,
                awaiting_sync_record: false,
                pending: 0,
                terminal: None,
            }),
            queued: AtomicUsize::new(0),
            flushed: AtomicUsize::new(0),
            sync_done_lsn: AtomicU64::new(0),
        }
    }

    /// Record the `sync_done` LSN etl holds for the source table.
    fn note_sync_done_lsn(&self, lsn: u64) {
        self.sync_done_lsn.fetch_max(lsn, Ordering::AcqRel);
    }

    /// The `sync_done` LSN the monitor last saw, if etl has recorded one.
    fn sync_done_lsn(&self) -> Option<u64> {
        match self.sync_done_lsn.load(Ordering::Acquire) {
            0 => None,
            lsn => Some(lsn),
        }
    }

    /// Whether a checkpoint would hold an incomplete copy, which is what the
    /// reader reports a barrier for.
    fn copy_open(&self) -> bool {
        let state = self.state.lock().unwrap();
        state.copy_open || state.awaiting_sync_record
    }

    /// Record what etl's stored state says about the source table, before etl
    /// runs. A table whose sync etl has completed needs no barrier: etl copies
    /// it no more, so no terminal barrier would ever arrive to lower one.
    fn set_copy_open(&self, open: bool) {
        self.state.lock().unwrap().copy_open = open;
    }

    /// Note a copy of the source table, and say whether the barrier went back
    /// up. etl hands over no row of an attempt before it announces the attempt
    /// through [`Destination::drop_table_for_copy`] or the first batch of it.
    fn note_copy_batch(&self) -> bool {
        !std::mem::replace(&mut self.state.lock().unwrap().copy_open, true)
    }

    /// Account for one snapshot buffer, before it is queued, so the reader
    /// never counts a flush it has not seen queued.
    fn note_buffer_queued(&self) {
        self.queued.fetch_add(1, Ordering::AcqRel);
        self.state.lock().unwrap().pending += 1;
    }

    /// Hold etl's terminal copy barrier until every queued snapshot buffer has
    /// reached the circuit, answering it at once when none is left, as for an
    /// empty table. `confirm` answers etl with `Durable`.
    ///
    /// Reports whether the barrier came down here, away from the reader's step.
    /// The reader reports the lowered barrier only on its next step, and
    /// nothing else makes that step happen, so the caller has to ask for it.
    fn hold_terminal(&self, confirm: Ack) -> bool {
        let mut state = self.state.lock().unwrap();
        if let Some(stale) = state.terminal.take() {
            // etl awaits one copy barrier before it issues the next, so a
            // second one is a bug. Dropping the first quietly would make etl
            // record a shutdown error and the next start roll the table back
            // and re-copy it, which would hide the bug behind routine
            // behaviour. Say so, then let the stale barrier drop.
            error!(
                "postgres_cdc: a second etl copy barrier arrived while one was held; \
                 this is a bug, please report it to Feldera developers"
            );
            drop(stale);
        }
        if state.pending > 0 {
            state.terminal = Some(confirm);
            return false;
        }
        state.copy_open = false;
        state.awaiting_sync_record = true;
        drop(state);
        confirm();
        true
    }

    /// Take a held terminal barrier away when the connector stops, for the
    /// caller to park.
    ///
    /// etl's copy worker stops waiting on the barrier as soon as the shutdown
    /// reaches it, so there is nothing left to answer, and the copy is not
    /// recorded as finished: the next start reads the table again. What this
    /// guards is the flush that races the stop. A buffer the reader flushes
    /// after the stop must not find a barrier to answer, or it would take the
    /// barrier down and record as finished a copy that etl has abandoned; with
    /// the barrier gone, the copy stays open.
    fn take_terminal(&self) -> Option<Ack> {
        self.state.lock().unwrap().terminal.take()
    }

    /// Account for snapshot buffers the reader has flushed into the circuit,
    /// answering a held terminal barrier once the last of them lands, and say
    /// whether a terminal barrier is still held.
    ///
    /// Buffers of an attempt etl abandoned may still sit in the queue when the
    /// next attempt's barrier arrives. Both counts cover every attempt, so
    /// waiting for `pending` to reach zero waits for more than the current
    /// attempt, never for less.
    fn note_buffers_flushed(&self, buffers: usize) -> bool {
        self.flushed.fetch_add(buffers, Ordering::AcqRel);
        let mut state = self.state.lock().unwrap();
        state.pending = state.pending.saturating_sub(buffers);
        if state.pending > 0 {
            return state.terminal.is_some();
        }
        let Some(confirm) = state.terminal.take() else {
            return false;
        };
        state.copy_open = false;
        state.awaiting_sync_record = true;
        drop(state);
        confirm();
        false
    }

    /// Take note of etl's state for the source table, as the monitor sees it,
    /// and say whether that lowered the barrier. A `sync_done` state records
    /// the copy's LSN. Either `sync_done` or `ready` shows etl has recorded a
    /// copy the circuit holds, which is what the barrier waited for after
    /// answering the terminal barrier; `ready` needs no LSN, because etl
    /// reaches it only once its persisted progress, which under fault
    /// tolerance advances only past checkpointed steps, has passed the LSN.
    fn note_sync_state_observed(&self, state: &TableState) -> bool {
        match state {
            TableState::SyncDone { lsn, .. } => self.note_sync_done_lsn(u64::from(*lsn)),
            TableState::Ready => {}
            _ => return false,
        }
        let mut state = self.state.lock().unwrap();
        std::mem::replace(&mut state.awaiting_sync_record, false)
    }

    /// Snapshot buffers queued so far, which the monitor watches as the sign
    /// that a copy in progress is making progress.
    fn snapshot_buffers_queued(&self) -> usize {
        self.queued.load(Ordering::Acquire)
    }

    /// Snapshot buffers flushed into the circuit so far, the sign of progress
    /// a copy draining into a slow circuit gives after etl has handed over its
    /// last batch.
    fn snapshot_buffers_flushed(&self) -> usize {
        self.flushed.load(Ordering::Acquire)
    }
}

struct PostgresCdcInputInner {
    endpoint_name: String,
    config: PostgresCdcReaderConfig,
    consumer: Box<dyn InputConsumer>,
    queue: Arc<InputQueue<QueueAux>>,
    /// Deterministic pipeline ID used for replication slot naming and resume.
    pipeline_id: u64,
    /// Watcher source for the background task.  Taken once by `worker_task_inner`.
    /// `Strict` when fault tolerance is enabled (gates slot on checkpoint);
    /// `Fast` otherwise (gates slot on step completion).
    watcher_rx: Mutex<Option<WatcherReceiver>>,
    /// Sender passing acknowledgments and the step that holds their rows to the
    /// background task. Created at construction if completion tracking exists.
    completion_task_tx: Option<mpsc::UnboundedSender<HeldAcks>>,
    /// Receiver half, taken once by worker_task_inner to spawn the background task.
    completion_task_rx: Mutex<Option<mpsc::UnboundedReceiver<HeldAcks>>>,
    /// The checkpoint barrier of the initial copy, which the destination, this
    /// reader and [`TableErrorMonitor`] share; see [`CopyBarrier`].
    copy: Arc<CopyBarrier>,
    /// Fault tolerance is enabled: the slot advances only past checkpoints.
    strict: bool,
    /// The connector is shutting etl down. A write that starts afterwards
    /// queues nothing and parks its result; see
    /// [`FelderaDestination::wait_unpaused`].
    stopping: Arc<AtomicBool>,
    /// Results the stop could not answer; see [`ParkedResults`].
    parked: Arc<ParkedResults>,
    /// See [`FelderaDestination::writes_held`].
    #[cfg(any(test, feature = "testing"))]
    writes_held: Arc<AtomicUsize>,
    /// Cancelled after a fatal error that the reader found, which stops the
    /// connector.  A state transition cannot undo it, unlike a termination
    /// sent through the pipeline state.
    failed: CancellationToken,
}

impl PostgresCdcInputInner {
    fn new(
        endpoint_name: &str,
        config: PostgresCdcReaderConfig,
        consumer: Box<dyn InputConsumer>,
    ) -> Self {
        let queue = Arc::new(InputQueue::new(consumer.clone()));
        let completion_rx = consumer.completion_watcher();

        let pipeline_id = pipeline_id(&config.uri, &config.publication, &config.source_table);

        // Use strict mode (gate slot on checkpoint) when fault tolerance is enabled;
        // fast mode (gate slot on step completion) otherwise.
        let watcher_rx = match consumer.checkpoint_watcher() {
            Some(rx) => Some(WatcherReceiver::Strict(rx)),
            None => completion_rx.map(WatcherReceiver::Fast),
        };
        let strict = matches!(watcher_rx, Some(WatcherReceiver::Strict(_)));

        let (completion_task_tx, completion_task_rx) = if watcher_rx.is_some() {
            let (tx, rx) = mpsc::unbounded_channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };

        Self {
            endpoint_name: endpoint_name.to_string(),
            config,
            consumer,
            queue,
            pipeline_id,
            watcher_rx: Mutex::new(watcher_rx),
            completion_task_tx,
            completion_task_rx: Mutex::new(completion_task_rx),
            copy: Arc::new(CopyBarrier::new()),
            strict,
            stopping: Arc::new(AtomicBool::new(false)),
            parked: Arc::new(ParkedResults::default()),
            #[cfg(any(test, feature = "testing"))]
            writes_held: Arc::default(),
            failed: CancellationToken::new(),
        }
    }

    /// Answer etl for the writes a flush completed, once the step that holds
    /// their rows is durable.
    ///
    /// The stamp is the step the flush fed, and the watcher fires when the
    /// frontier passes it: the checkpoint frontier under fault tolerance, the
    /// step-completion frontier otherwise.
    ///
    /// Returns false after a fatal error, which also cancels
    /// [`PostgresCdcInputInner::failed`] to stop the connector.
    fn acknowledge_after_step(&self, acks: DeferredAcks) -> bool {
        let Some(tx) = self.completion_task_tx.as_ref() else {
            // Nothing tracks steps, so there is nothing to wait for.
            for ack in acks {
                ack();
            }
            return true;
        };
        let Some(flush_step) = self.consumer.current_step() else {
            // A consumer that reports step progress must say which step it is
            // feeding. Falling back to the count of steps every output
            // connector has finished would stamp these writes with a step
            // whose checkpoint predates their rows, and a crash after the
            // answer would lose them (#7122). Fail the endpoint and drop the
            // answers instead: etl reads those rows again on the next start.
            if self.failed.is_cancelled() {
                // Reported already.
                return false;
            }
            self.failed.cancel();
            self.consumer.error(
                true,
                anyhow!(
                    "the pipeline reports step progress but not the step it is feeding, so the \
                     connector cannot tell PostgreSQL which changes are safely stored. This is a \
                     bug, please report it to Feldera developers: \
                     https://github.com/feldera/feldera/issues/"
                ),
                None,
            );
            return false;
        };
        if let Err(send_error) = tx.send(HeldAcks { flush_step, acks }) {
            // The completion watcher has already stopped, so nothing will pick
            // these up. A flush that lands while the stop is draining the
            // channel is as durable as one that landed before it, so answer
            // the writes the frontier has passed by the same rule the watcher
            // used, and park the rest: etl reads their rows again on the next
            // start.
            let HeldAcks { flush_step, acks } = send_error.0;
            answer_durable_after_stop(&self.watcher_rx, &self.parked, flush_step, acks);
        }
        true
    }

    async fn worker_task(
        self: Arc<Self>,
        input_stream: Box<dyn DeCollectionStream>,
        feldera_required_columns: Vec<String>,
        receiver: Receiver<PipelineState>,
        init_status_sender: tokio::sync::oneshot::Sender<Result<(), ControllerError>>,
        redo_snapshot: bool,
        resumed_copy: ResumedCopy,
    ) {
        self.clone()
            .worker_task_inner(
                input_stream,
                feldera_required_columns,
                receiver,
                init_status_sender,
                redo_snapshot,
                resumed_copy,
            )
            .await;
        debug!(
            "postgres_cdc {}: worker task terminated",
            &self.endpoint_name
        );
    }

    async fn worker_task_inner(
        self: Arc<Self>,
        input_stream: Box<dyn DeCollectionStream>,
        feldera_required_columns: Vec<String>,
        receiver: Receiver<PipelineState>,
        init_status_sender: tokio::sync::oneshot::Sender<Result<(), ControllerError>>,
        redo_snapshot: bool,
        resumed_copy: ResumedCopy,
    ) {
        let pg_conn = match parse_pg_uri(&self.config.uri, &self.config.tls, &self.endpoint_name) {
            Ok(conn) => conn,
            Err(e) => {
                let _ =
                    init_status_sender.send(Err(ControllerError::invalid_transport_configuration(
                        &self.endpoint_name,
                        &format!("failed to parse Postgres URI: {e}"),
                    )));
                return;
            }
        };

        // A `source_table` the publication does not carry is a configuration
        // error, and the most likely one after an unqualified name came to
        // mean `public`. Say so now, with the publication's table list, rather
        // than ingest nothing until the stall monitor speaks.
        let catalog = connect_pg(&self.config.uri, &self.config.tls, &self.endpoint_name).await;
        match &catalog {
            Ok(client) => match publication_tables(client, &self.config.publication).await {
                Ok(tables) => {
                    if let Some(problem) = source_table_missing_from(
                        &self.config.source_table,
                        &self.config.publication,
                        &tables,
                    ) {
                        let _ =
                            init_status_sender.send(Err(ControllerError::input_transport_error(
                                &self.endpoint_name,
                                true,
                                anyhow!(problem),
                            )));
                        return;
                    }
                }
                Err(e) => self.warn_publication_unlisted(&e),
            },
            Err(e) => self.warn_publication_unlisted(e),
        }

        // Skipped source migrations leave the event trigger to an
        // administrator, so check it before touching the state store: a
        // never-bootstrapped database then stays untouched. With migrations
        // enabled the trigger is checked after etl installs it. A failed
        // catalog connection is left for the state store to report.
        if let (false, Ok(client)) = (self.config.run_source_migrations, &catalog)
            && let Err(e) = verify_ddl_event_trigger(client).await
        {
            let _ = init_status_sender.send(Err(ControllerError::input_transport_error(
                &self.endpoint_name,
                true,
                e,
            )));
            return;
        }

        let pipeline_config = PipelineConfig {
            id: self.pipeline_id,
            publication_name: self.config.publication.clone(),
            pg_connection: pg_conn.clone(),
            // etl stores its replication state in the source database itself, so
            // the state store reuses the source connection.
            store_pg_connection: None,
            // etl names its replication slots after the pipeline id alone, and
            // failover slots need PostgreSQL 17 or later, so the connector
            // keeps the default slot configuration.
            replication_slot: Default::default(),
            batch: batch_config_from(&self.config.batch),
            table_error_retry_delay_ms: PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_DELAY_MS,
            table_error_retry_max_attempts: PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_MAX_ATTEMPTS,
            max_table_sync_workers: PipelineConfig::DEFAULT_MAX_TABLE_SYNC_WORKERS,
            max_copy_connections_per_table: PipelineConfig::DEFAULT_MAX_COPY_CONNECTIONS_PER_TABLE,
            memory_refresh_interval_ms: PipelineConfig::DEFAULT_MEMORY_REFRESH_INTERVAL_MS,
            memory_backpressure: Some(memory_backpressure_config_from(
                &self.config.memory_backpressure,
            )),
            table_sync_copy: TableSyncCopyConfig::IncludeAllTables,
            table_sync_monitor_refresh_interval_ms:
                PipelineConfig::DEFAULT_TABLE_SYNC_MONITOR_REFRESH_INTERVAL_MS,
            invalidated_slot_behavior: InvalidatedSlotBehavior::default(),
            // The initial copy needs etl's schema helpers. When migrations are
            // disabled, an administrator must have installed them beforehand.
            run_source_migrations: self.config.run_source_migrations,
            replication_lag_refresh_interval_ms:
                PipelineConfig::DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS,
            settle_durable_interval_ms: None,
            // A write becomes durable only when the circuit commits a step,
            // and the circuit stops stepping once the connector is told to
            // stop. Draining would wait for an answer that never comes, so
            // etl abandons the pending write and the buffered batch instead;
            // PostgreSQL offers them again on the next start.
            drain_on_shutdown: false,
        };

        // Use PostgresStore to persist table replication phases across restarts.
        // This allows etl to resume from the replication slot position instead of
        // re-snapshotting the entire table on restart.
        let store = match PostgresStore::new(self.pipeline_id, pg_conn).await {
            Ok(store) => store,
            Err(e) => {
                let message = format!("failed to initialize PostgresStore: {e}");
                let _ = init_status_sender.send(Err(ControllerError::input_transport_error(
                    &self.endpoint_name,
                    true,
                    with_setup_hint(
                        anyhow!(e).context(message),
                        self.config.run_source_migrations,
                    ),
                )));
                return;
            }
        };

        match reconcile_table_state(
            &store,
            &self.config.source_table,
            redo_snapshot,
            resumed_copy,
            &self.endpoint_name,
        )
        .await
        {
            Ok(reconciled) => {
                if let Some(lsn) = resumed_copy.lsn().max(reconciled.sync_done_lsn) {
                    self.copy.note_sync_done_lsn(lsn);
                }
                self.copy.set_copy_open(reconciled.copy_outstanding);
            }
            Err(e) => {
                let message = format!(
                    "could not reconcile the replication state of table '{}' before \
                     starting: {e}. The connector keeps its resume position in schema 'etl' \
                     of the source database and must read and update it at startup; fix the \
                     reported problem, then restart the pipeline",
                    self.config.source_table
                );
                let _ = init_status_sender.send(Err(ControllerError::input_transport_error(
                    &self.endpoint_name,
                    true,
                    with_setup_hint(
                        anyhow!(e).context(message),
                        self.config.run_source_migrations,
                    ),
                )));
                return;
            }
        }

        let destination = FelderaDestination {
            input_stream: Arc::new(Mutex::new(input_stream)),
            queue: Arc::clone(&self.queue),
            source_table: self.config.source_table.clone(),
            endpoint_name: self.endpoint_name.clone(),
            feldera_required_columns,
            // One predicate decides deferral for the destination and the
            // reader alike, so neither can answer etl on its own terms.
            defer_acks: self.completion_task_tx.is_some(),
            pipeline_state_rx: receiver.clone(),
            copy: Arc::clone(&self.copy),
            consumer: self.consumer.clone(),
            stopping: Arc::clone(&self.stopping),
            parked: Arc::clone(&self.parked),
            #[cfg(any(test, feature = "testing"))]
            writes_held: Arc::clone(&self.writes_held),
        };

        let table_error_monitor = TableErrorMonitor {
            endpoint_name: self.endpoint_name.clone(),
            run_source_migrations: self.config.run_source_migrations,
            consumer: self.consumer.clone(),
            store: store.clone(),
            source_table: self.config.source_table.clone(),
            publication: self.config.publication.clone(),
            copy: Arc::clone(&self.copy),
            pipeline_state_rx: receiver.clone(),
        };
        // Stopping the pipeline needs the pipeline itself, so a stop that
        // arrives while `start` runs takes effect once it returns: the
        // termination branch below fires at once.
        let mut pipeline = Pipeline::new(pipeline_config, store, destination);

        let started = match pipeline.start().await {
            Ok(()) if self.config.run_source_migrations => match &catalog {
                // The migrations have installed the trigger by now; an
                // administrator may still have disabled it since.
                Ok(client) => verify_ddl_event_trigger(client).await,
                Err(_) => Ok(()),
            },
            Ok(()) => Ok(()),
            Err(e) => {
                let message = format!("failed to start etl pipeline: {e}");
                Err(with_setup_hint(
                    anyhow!(e).context(message),
                    self.config.run_source_migrations,
                ))
            }
        };
        drop(catalog);
        match started {
            Ok(()) => {
                info!(
                    "postgres_cdc {}: etl pipeline started for publication '{}', table '{}'",
                    &self.endpoint_name, &self.config.publication, &self.config.source_table,
                );
                let _ = init_status_sender.send(Ok(()));
            }
            Err(e) => {
                let _ = init_status_sender.send(Err(ControllerError::input_transport_error(
                    &self.endpoint_name,
                    true,
                    e,
                )));
                self.shutdown_etl_pipeline(Some(&pipeline));
                return;
            }
        }

        // Spawn the completion watcher background task if tracking is available.
        // The watcher and the channel were created in new(); we take the channel
        // here after etl has started so startup failures do not leave a task
        // behind. The watcher is cloned rather than taken: the reader keeps its
        // own to read the frontier after the watcher stops, so a flush that
        // races the stop can still tell the durable writes from the rest.
        let mut completion_handle = match (
            self.watcher_rx.lock().unwrap().as_ref().cloned(),
            self.completion_task_rx.lock().unwrap().take(),
        ) {
            (Some(watcher), Some(rx)) => {
                let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
                Some(CompletionWatcher {
                    shutdown_tx,
                    handle: tokio::spawn(completion_watcher_task(
                        watcher,
                        rx,
                        shutdown_rx,
                        Arc::clone(&self.parked),
                        self.endpoint_name.clone(),
                    )),
                })
            }
            _ => None,
        };

        // Run the pipeline alongside a watcher for non-retriable per-table
        // errors. etl marks a table errored (e.g. on a source schema change)
        // without failing the whole pipeline, so `pipeline.wait` would block
        // forever while the input silently stalls; the watcher reports such an
        // error so the controller fails the endpoint instead.
        let mut receiver_clone = receiver.clone();
        let pipeline_wait = pipeline.wait();
        tokio::pin!(pipeline_wait);
        let (pipeline_result, report_error) = select! {
            result = &mut pipeline_wait => (result, true),
            // Drop the watch guard inside the block: holding it while awaiting
            // `pipeline_wait` blocks etl tasks that read the same watch in
            // `wait_unpaused`, once the reader's `Drop` queues another write.
            _ = async {
                let _ = receiver_clone
                    .wait_for(|state| state == &PipelineState::Terminated)
                    .await;
            } => {
                debug!(
                    "postgres_cdc {}: received termination command; shutting down etl pipeline",
                    &self.endpoint_name
                );
                self.shutdown_etl_pipeline(Some(&pipeline));
                stop_completion_watcher(&mut completion_handle, &self.endpoint_name).await;
                (self.await_etl_stop(&mut pipeline_wait).await, false)
            }
            _ = table_error_monitor.run() => {
                self.shutdown_etl_pipeline(Some(&pipeline));
                stop_completion_watcher(&mut completion_handle, &self.endpoint_name).await;
                (self.await_etl_stop(&mut pipeline_wait).await, false)
            }
            // The reader reported a fatal error.
            _ = self.failed.cancelled() => {
                self.shutdown_etl_pipeline(Some(&pipeline));
                stop_completion_watcher(&mut completion_handle, &self.endpoint_name).await;
                (self.await_etl_stop(&mut pipeline_wait).await, false)
            }
        };

        if let Err(e) = pipeline_result {
            if report_error && *receiver.borrow() != PipelineState::Terminated {
                error!(
                    "postgres_cdc {}: the etl pipeline failed ({:?}); the error text is in the \
                     log at the debug level",
                    &self.endpoint_name,
                    e.kind()
                );
                debug!(
                    target: feldera_types::constants::USER_DATA_LOG_TARGET,
                    "postgres_cdc {}: etl pipeline error: {}",
                    &self.endpoint_name,
                    debug_detail(&e.to_string())
                );
                self.consumer.error(
                    true,
                    with_setup_hint(anyhow!(e), self.config.run_source_migrations),
                    None,
                );
            } else {
                debug!(
                    "postgres_cdc {}: etl pipeline stopped during shutdown: {e}",
                    &self.endpoint_name
                );
            }
        }

        stop_completion_watcher(&mut completion_handle, &self.endpoint_name).await;

        self.consumer.eoi();
    }

    fn warn_publication_unlisted(&self, error: &anyhow::Error) {
        warn!(
            "postgres_cdc {}: could not list the tables of publication '{}' ({error}); a \
             source table the publication does not carry is reported by the stall \
             monitor instead",
            &self.endpoint_name, &self.config.publication
        );
    }

    /// Wait for etl to stop after [`Self::shutdown_etl_pipeline`], for at
    /// most [`ETL_STOP_GRACE`].
    ///
    /// The stop reaches this wait once the completion watcher has stopped,
    /// which takes at most [`WATCHER_SHUTDOWN_TIMEOUT`], and the runtime
    /// shutdown after it takes at most [`RUNTIME_SHUTDOWN_TIMEOUT`]. The three
    /// together bound how long a stop holds the replication slots.
    ///
    /// etl closes its replication connections when its workers return, and
    /// PostgreSQL releases the slots then. A worker that does not return
    /// would keep its slot active for as long as it lives, so the wait is
    /// bounded: past the grace the connector gives up on etl, and the runtime
    /// etl runs on is shut down once the worker task returns, which closes
    /// the connections in its stead.
    async fn await_etl_stop(
        &self,
        pipeline_wait: impl Future<Output = EtlResult<()>>,
    ) -> EtlResult<()> {
        let grace = etl_stop_grace(&self.config.publication);
        match tokio::time::timeout(grace, pipeline_wait).await {
            Ok(result) => result,
            Err(_) => {
                warn!(
                    "postgres_cdc {}: etl did not stop within {:?}, so its \
                     replication connections are closed by force. PostgreSQL offers the changes \
                     they had not confirmed again on the next start",
                    &self.endpoint_name, grace
                );
                Ok(())
            }
        }
    }

    /// Stops etl. With draining off, etl abandons the write it has pending
    /// and the batch it has buffered, so nothing holds the replication slot
    /// open; PostgreSQL offers those changes again on the next start. The
    /// answers still queued stay queued: a flush after the stop answers into
    /// a channel nobody reads, and the rest drop with the queue, after etl
    /// has stopped.
    ///
    /// `pipeline` is `None` once the worker that owned it has returned, when
    /// only a held copy barrier is left to park.
    fn shutdown_etl_pipeline(&self, pipeline: Option<&EtlPipeline>) {
        if let Some(pipeline) = pipeline {
            pipeline.shutdown();
        }
        // etl is asked to stop first; the flag then turns away the writes it
        // still issues before it sees the request.
        self.stopping.store(true, Ordering::SeqCst);
        if let Some(terminal) = self.copy.take_terminal() {
            self.parked.park(terminal);
        }
    }
}

impl Drop for PostgresCdcInputInner {
    fn drop(&mut self) {
        self.shutdown_etl_pipeline(None);
    }
}

/// Monitor that turns etl table-state failures into Feldera connector failures.
struct TableErrorMonitor {
    endpoint_name: String,
    run_source_migrations: bool,
    consumer: Box<dyn InputConsumer>,
    store: PostgresStore,
    source_table: String,
    publication: String,
    /// Checkpoint barrier of the initial copy, which the monitor only reads:
    /// the copy it counts buffers for is the one sign of progress a copy under
    /// way gives.
    copy: Arc<CopyBarrier>,
    /// Errors recorded while the pipeline is not running wait until it runs
    /// again; the shutdown errors among them are the connector's own doing
    /// and the next start rolls them back.
    pipeline_state_rx: Receiver<PipelineState>,
}

/// How long etl may leave this connector's table where it stands, while having
/// no other table of the publication left to copy, before the connector says
/// so. What it says depends on [`stall_verdict`]: a table etl never picked up,
/// most often one the publication does not carry, is a fatal error, because
/// without it the connector would ingest nothing, report nothing, and hold its
/// checkpoint barrier for the life of the pipeline; a table etl is working on
/// only draws a warning, repeated at this interval.
const TABLE_STALL_REPORT: Duration = Duration::from_secs(600);

/// Whether the source table standing still says nothing about etl, so that
/// the stall clock has to start over:
///
/// - the Feldera pipeline is not running, which holds every copy where it
///   stands;
/// - the table sync of the source table has completed, after which the
///   connector streams changes and a table nobody writes to is meant to be
///   quiet;
/// - etl has another table of the publication still to copy. It copies a
///   bounded number of tables at a time, so the source table may be
///   waiting its turn, and a copy under way records no state transition to
///   tell a busy etl from a stuck one.
fn nothing_to_report(
    pipeline_state: PipelineState,
    states: &BTreeMap<TableId, TableState>,
    target: Option<TableId>,
) -> bool {
    if pipeline_state != PipelineState::Running {
        return true;
    }
    if target.is_some_and(|table_id| states.get(&table_id).is_some_and(sync_completed)) {
        return true;
    }
    states.iter().any(|(table_id, state)| {
        Some(*table_id) != target
            && !sync_completed(state)
            && !matches!(state, TableState::Errored { .. })
    })
}

/// Describes the tables of the publication that etl retries after an error,
/// or returns `None` if there are none.
fn timed_retries(states: &BTreeMap<TableId, TableState>) -> Option<String> {
    let mut tables = states
        .iter()
        .filter_map(|(table_id, state)| match state {
            TableState::Errored {
                reason,
                retry_policy: TableRetryPolicy::TimedRetry { .. },
                ..
            } => Some(format!("table {table_id}: {reason}")),
            _ => None,
        })
        .peekable();
    tables.peek()?;
    Some(format!(
        "etl retries tables of the publication after an error: {}",
        tables.join("; ")
    ))
}

/// The health that the monitor published last: the unhealthy description, or
/// `None` if the connector is healthy.
#[derive(Default)]
struct PublishedHealth(Option<String>);

impl PublishedHealth {
    /// Publishes `description` to `consumer` if it differs from the health
    /// published last.
    fn publish(&mut self, consumer: &dyn InputConsumer, description: Option<String>) {
        if description != self.0 {
            consumer.update_connector_health(match &description {
                Some(description) => ConnectorHealth::unhealthy(description),
                None => ConnectorHealth::healthy(),
            });
            self.0 = description;
        }
    }
}

/// What a source table that has not moved in [`TABLE_STALL_REPORT`] means.
#[derive(Debug, PartialEq)]
enum StallVerdict {
    /// etl has not taken the table up, so nothing will change: report it.
    NeverPickedUp,
    /// etl is working on the table and waiting on the source. Creating the
    /// copy slot waits for every transaction that was running when the copy
    /// started, so a long transaction on the source holds a healthy copy here
    /// for as long as it runs. Warn and keep waiting.
    WaitingOnSource,
}

/// Decide what a stalled source table means from etl's state for it.
fn stall_verdict(state: Option<&TableState>) -> StallVerdict {
    match state {
        None | Some(TableState::Init) => StallVerdict::NeverPickedUp,
        Some(_) => StallVerdict::WaitingOnSource,
    }
}

/// What the monitor watches to tell whether etl is moving the source table
/// forward.
// etl's `TableState` implements `PartialEq` and not `Eq`.
#[derive(Debug, Clone, PartialEq)]
struct TableProgress {
    /// The etl table the source table resolves to, once etl has stored its
    /// schema.
    table_id: Option<TableId>,
    /// Its replication state, which etl records at each step of the copy.
    state: Option<TableState>,
    /// Snapshot buffers the copy has queued and flushed into the circuit.
    /// Between the start and the end of a copy etl records no state
    /// transition, so for a copy under way these are the only signs of progress
    /// there are. Once etl has handed over its last batch and waits on the
    /// terminal barrier, only the flushed count still moves, and a slow circuit
    /// may take longer than the stall report to drain it.
    snapshot_buffers_queued: usize,
    snapshot_buffers_flushed: usize,
}

impl TableErrorMonitor {
    /// Surface a non-retriable replication error on the source table as a
    /// fatal endpoint error, and report a table etl leaves untouched.
    ///
    /// When etl cannot continue replicating a table — most notably after a
    /// source schema change, which Feldera does not support — it marks the
    /// table `Errored` and stops applying its changes but keeps the pipeline
    /// running. From Feldera's side the input would then silently stall. This
    /// polls etl's state store and, on an error whose retry policy is `NoRetry`
    /// or `ManualRetry` (i.e. it will not clear on its own), reports it via the
    /// consumer so the controller fails the endpoint. `TimedRetry` errors are
    /// left alone: etl retries them and, once retries are exhausted, the apply
    /// worker propagates the failure through `pipeline.wait`.
    async fn run(self) {
        const POLL_INTERVAL: Duration = Duration::from_millis(500);

        let mut last_progress: Option<TableProgress> = None;
        let mut progress_seen_at = Instant::now();
        // Why the source table waits, until it moves again.
        let mut stall: Option<String> = None;
        let mut health = PublishedHealth::default();

        loop {
            tokio::time::sleep(POLL_INTERVAL).await;

            // Read the states before resolving the source table, and keep the
            // states of the other tables: etl marks a table `Errored` from the
            // same worker that would have stored its schema, and it stores the
            // schema only after it has created the copy slot and read the
            // schema from the source, so a table that errors on the way there
            // has a state and no name.
            let Some(states) = self.read_table_states().await else {
                // The poll learned nothing about etl, so it says nothing about
                // whether etl is moving.
                progress_seen_at = Instant::now();
                continue;
            };

            let target = match target_table_id(&self.store, &self.source_table).await {
                Ok(target) => target,
                Err(e) => {
                    debug!(
                        "postgres_cdc {}: failed to resolve the source table: {e}",
                        &self.endpoint_name
                    );
                    progress_seen_at = Instant::now();
                    continue;
                }
            };

            if states
                .keys()
                .any(|table_id| self.report_table_error(&states, *table_id, target))
            {
                return;
            }

            let progress = TableProgress {
                table_id: target,
                state: target.and_then(|table_id| states.get(&table_id).cloned()),
                snapshot_buffers_queued: self.copy.snapshot_buffers_queued(),
                snapshot_buffers_flushed: self.copy.snapshot_buffers_flushed(),
            };
            if let Some(state) = &progress.state
                && self.copy.note_sync_state_observed(state)
            {
                // The reader reports the lowered barrier on its next step, and
                // a checkpoint deferred on it stops the controller from
                // stepping on its own, so ask for that step.
                self.consumer.request_step();
            }
            if last_progress.as_ref() != Some(&progress)
                || nothing_to_report(*self.pipeline_state_rx.borrow(), &states, target)
            {
                last_progress = Some(progress);
                progress_seen_at = Instant::now();
                stall = None;
            } else if progress_seen_at.elapsed() >= TABLE_STALL_REPORT {
                let state = target.and_then(|table_id| states.get(&table_id));
                match stall_verdict(state) {
                    StallVerdict::NeverPickedUp => {
                        self.report_stall(&states, target);
                        return;
                    }
                    StallVerdict::WaitingOnSource => {
                        let description = format!(
                            "etl has been working on source table '{}' for {} seconds without \
                             handing over rows; its replication state is {:?}. etl is most \
                             likely waiting for PostgreSQL to create the copy slot, which waits \
                             for every transaction that was running when the copy started: \
                             check pg_stat_activity on the source for long-running transactions",
                            self.source_table,
                            TABLE_STALL_REPORT.as_secs(),
                            state,
                        );
                        // The state can hold the text of an error, so the
                        // log has only its kind.
                        warn!(
                            "postgres_cdc {}: etl has been working on source table '{}' for {} \
                             seconds without handing over rows; its replication state is {:?}. \
                             etl is most likely waiting for PostgreSQL to create the copy slot: \
                             check pg_stat_activity on the source for long-running transactions",
                            &self.endpoint_name,
                            self.source_table,
                            TABLE_STALL_REPORT.as_secs(),
                            state.map(TableState::as_type),
                        );
                        stall = Some(description);
                        progress_seen_at = Instant::now();
                    }
                }
            }

            // A wait or a retry loses no data, so the connector reports it in
            // its health and not as an error.
            health.publish(
                &*self.consumer,
                timed_retries(&states).or_else(|| stall.clone()),
            );
        }
    }

    /// etl's state for every table of the publication, or `None` when the
    /// store cannot be read. A read that fails says nothing about etl, and the
    /// connector accuses it of nothing.
    async fn read_table_states(&self) -> Option<Arc<BTreeMap<TableId, TableState>>> {
        match self.store.get_table_states().await {
            Ok(states) => Some(states),
            Err(e) => {
                debug!(
                    "postgres_cdc {}: failed to read table replication states: {e}",
                    &self.endpoint_name
                );
                None
            }
        }
    }

    /// Report a non-retriable error on a table of the publication, and say
    /// whether one was reported. etl stops replicating an errored table but
    /// keeps the pipeline running, so from Feldera's side nothing else would
    /// say why the input stalled; a table this connector never reads is
    /// reported too, since the same publication feeds it.
    fn report_table_error(
        &self,
        states: &BTreeMap<TableId, TableState>,
        table_id: TableId,
        target: Option<TableId>,
    ) -> bool {
        let Some(TableState::Errored {
            reason,
            solution,
            retry_policy,
            ..
        }) = states.get(&table_id)
        else {
            return false;
        };

        // A timed retry clears on its own; leave it to etl.
        if matches!(retry_policy, TableRetryPolicy::TimedRetry { .. }) {
            return false;
        }

        // Report nothing while the pipeline is paused or terminated: a start
        // reconciles what a stop left behind. An error seen while the
        // pipeline runs is one etl raised mid-run, or one the start could not
        // clear; the table has stalled either way.
        if *self.pipeline_state_rx.borrow() != PipelineState::Running {
            return false;
        }

        let detail = match solution {
            Some(solution) => format!("{reason} ({solution})"),
            None => reason.clone(),
        };
        let table = if Some(table_id) == target {
            format!(
                "source table '{}' (etl table {table_id})",
                self.source_table
            )
        } else {
            format!("table {table_id}")
        };
        let error = with_setup_hint(
            anyhow!("postgres replication error on {table}: {detail}"),
            self.run_source_migrations,
        );
        error!(
            "postgres_cdc {}: replication stopped on {table} because of an error; the error \
             text is in the log at the debug level",
            &self.endpoint_name
        );
        debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "postgres_cdc {}: {}",
            &self.endpoint_name,
            debug_detail(&format!("{error:#}"))
        );
        self.consumer.error(true, error, None);
        true
    }

    /// Report a source table etl never took up while having nothing else to
    /// copy. The connector would otherwise ingest nothing, report nothing, and
    /// hold its checkpoint barrier for the life of the pipeline.
    fn report_stall(&self, states: &BTreeMap<TableId, TableState>, target: Option<TableId>) {
        // A non-retriable error on another table was reported the moment it
        // appeared, so the errors left here are the ones etl still retries.
        // They are the likeliest reason etl never reached this table, and
        // while the source table is unresolved one of them may be on it under
        // a name etl never got as far as storing.
        let other_errors: Vec<String> = states
            .iter()
            .filter(|(table_id, _)| Some(**table_id) != target)
            .filter_map(|(table_id, state)| match state {
                TableState::Errored { reason, .. } => Some(format!("table {table_id}: {reason}")),
                _ => None,
            })
            .collect();
        let errors = if other_errors.is_empty() {
            String::new()
        } else {
            format!(
                ". etl reports errors on other tables of the publication: {}",
                other_errors.join("; ")
            )
        };

        let error = match target {
            Some(table_id) => {
                let state = match states.get(&table_id) {
                    Some(state) => format!("{state:?}"),
                    None => "unknown".to_string(),
                };
                anyhow!(
                    "etl has not moved source table '{}' (etl table {table_id}) forward in {} \
                     seconds, having no other table of publication '{}' left to copy. Its \
                     replication state is {state}. Check that the pipeline and Postgres server \
                     logs report no replication failure{errors}",
                    self.source_table,
                    TABLE_STALL_REPORT.as_secs(),
                    self.publication,
                )
            }
            None => anyhow!(
                "table '{}' has not appeared in the replication state of publication '{}' in {} \
                 seconds, in which etl had no other table of the publication left to copy. Check \
                 that the publication carries this table (an unqualified name refers to schema \
                 'public') and that the pipeline and Postgres server logs report no replication \
                 failure{errors}",
                self.source_table,
                self.publication,
                TABLE_STALL_REPORT.as_secs(),
            ),
        };
        // The states and the errors of the other tables can hold the text of
        // an error, so the log has only their kinds and counts.
        let target_state = target
            .and_then(|table_id| states.get(&table_id))
            .map(TableState::as_type);
        error!(
            "postgres_cdc {}: etl has not moved source table '{}' (etl table {:?}, replication \
             state {:?}) forward in {} seconds; etl reports errors on {} other tables of \
             publication '{}'; the error text is in the log at the debug level",
            &self.endpoint_name,
            self.source_table,
            target,
            target_state,
            TABLE_STALL_REPORT.as_secs(),
            other_errors.len(),
            self.publication,
        );
        debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "postgres_cdc {}: {}",
            &self.endpoint_name,
            debug_detail(&format!("{error:#}"))
        );
        self.consumer.error(true, error, None);
    }
}

/// etl Destination implementation that pushes data into a Feldera DeCollectionStream.
#[derive(Clone)]
struct FelderaDestination {
    input_stream: Arc<Mutex<Box<dyn DeCollectionStream>>>,
    queue: Arc<InputQueue<QueueAux>>,
    source_table: String,
    endpoint_name: String,
    /// Canonical names of the non-nullable Feldera columns. Each must be present
    /// (by name) in the target Postgres table schema etl passes with each target
    /// batch/event. Nullable and extra columns need not match.
    feldera_required_columns: Vec<String>,
    /// Wait for a step to hold a streamed write before answering etl for it.
    /// False when the consumer reports no step progress to wait for, which
    /// leaves the write as durable as it will ever be once it is queued.
    defer_acks: bool,
    /// Pipeline state receiver used to stop accepting new etl batches while the
    /// Feldera pipeline is paused.
    pipeline_state_rx: Receiver<PipelineState>,
    /// Checkpoint barrier of the initial copy, which every batch of copy rows
    /// raises and etl's terminal barrier lowers; see
    /// [`FelderaDestination::hold_copy_barrier`].
    copy: Arc<CopyBarrier>,
    /// Asks the controller for the step that reports a barrier the destination
    /// lowered away from the reader; see
    /// [`FelderaDestination::hold_copy_barrier`].
    consumer: Box<dyn InputConsumer>,
    /// The connector is shutting etl down; see
    /// [`FelderaDestination::wait_unpaused`].
    stopping: Arc<AtomicBool>,
    /// Where a write that starts once the connector stops leaves its result;
    /// see [`ParkedResults`].
    parked: Arc<ParkedResults>,
    /// The writes that had to wait in [`FelderaDestination::wait_unpaused`].
    #[cfg(any(test, feature = "testing"))]
    writes_held: Arc<AtomicUsize>,
}

/// What [`FelderaDestination::wait_unpaused`] lets a write do.
#[derive(Debug, PartialEq, Eq)]
enum Admission {
    /// The pipeline runs: queue the rows.
    Admit,
    /// The connector is stopping: queue nothing and park the result.
    Stopping,
}

/// How a streamed write ends, once its rows are in the queue.
///
/// The choice is what ties etl's answer to the flush that carries the write's
/// rows into the circuit (#7122); see [`write_ending`].
#[derive(Debug, PartialEq, Eq)]
enum WriteEnding {
    /// Answer etl at once and queue nothing more.
    ///
    /// Either the write queued nothing at all, because it was an empty
    /// durability barrier or carried only another table's events, or the
    /// consumer reports no step to wait for. Deferring an empty write would
    /// risk wedging etl, which pauses its intake while a streaming write is in
    /// flight: with nothing in the queue, no step has to follow that would
    /// answer it.
    AnswerUnqueued,

    /// Queue the write's last rows, then answer etl at once.
    ///
    /// The consumer reports no step to wait for, so the write is as durable as
    /// it will ever be.
    QueueTailAndAnswer,

    /// Close the write with an entry carrying its acknowledgment.
    ///
    /// The entry holds the write's last rows, or none at all when the 2 MiB
    /// push emptied the stream; either way it sits behind every other entry of
    /// the write, which is what ties the answer to the flush that completes the
    /// write rather than to whichever flush happens to run next. An entry
    /// without rows still reaches the circuit: the queue asks the controller
    /// for a step when it takes one, and drains it with the flush that popped
    /// the entry before it.
    QueueClosingAck,
}

/// Decide how a streamed write ends.
///
/// `queued` counts the buffers the write already pushed at the 2 MiB mark,
/// `tail_rows` says whether rows or parse errors are still held back, and
/// `defer_acks` says whether the consumer reports a step an answer can wait on.
fn write_ending(queued: usize, tail_rows: bool, defer_acks: bool) -> WriteEnding {
    if queued == 0 && !tail_rows {
        return WriteEnding::AnswerUnqueued;
    }
    if !defer_acks {
        return if tail_rows {
            WriteEnding::QueueTailAndAnswer
        } else {
            WriteEnding::AnswerUnqueued
        };
    }
    WriteEnding::QueueClosingAck
}

/// Per-entry auxiliary data on the input queue.
#[derive(Default)]
struct QueueAux {
    /// The entry holds rows of the initial table copy.
    snapshot: bool,
    /// Answers etl for the streamed write this entry ends, once the step that
    /// holds the write is durable. The entry sits behind every other entry of
    /// its write, and the queue pops entries whole and in order, so the flush
    /// that returns this acknowledgment is the flush that put the write's last
    /// row into the circuit (#7122).
    ack: Option<Ack>,
}

impl Debug for QueueAux {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueAux")
            .field("snapshot", &self.snapshot)
            .field("ack", &self.ack.as_ref().map(|_| ".."))
            .finish()
    }
}

/// Snapshot buffers among the entries a flush put into the circuit.
fn count_snapshot_buffers(flushed: &[(jiff::Timestamp, QueueAux)]) -> usize {
    flushed.iter().filter(|(_, aux)| aux.snapshot).count()
}

/// The acknowledgments a flush earned, in the order their writes were queued.
///
/// A write is here only once every one of its entries has reached the circuit,
/// so these are exactly the writes this step may answer.
fn take_acks(flushed: Vec<(jiff::Timestamp, QueueAux)>) -> DeferredAcks {
    flushed.into_iter().filter_map(|(_, aux)| aux.ack).collect()
}

/// What the reader reports a step as resumable from. etl's `PostgresStore`
/// holds the replication position, so a resumable step needs no metadata
/// beyond an identifier. While a copy of the table is on its way to the
/// circuit, the step is a barrier instead: the controller then defers a
/// checkpoint or a suspend rather than recording a partial copy it could not
/// finish on resume.
fn resume_for(copy_open: bool, pipeline_id: u64, sync_done_lsn: Option<u64>) -> Resume {
    if copy_open {
        Resume::Barrier
    } else {
        // NOTE: `pipeline_id` is an identity, not a position. The position a
        // restart resumes from is the replication slot's confirmed LSN in
        // etl's store, which this id keys. The controller hands the metadata
        // back as it was, and `ResumedCopy::of` reads only `copy_sync_lsn`.
        Resume::Seek {
            seek: json!({
                "pipeline_id": pipeline_id,
                COPY_SYNC_LSN_KEY: sync_done_lsn,
            }),
        }
    }
}

/// Key under which the resume metadata records etl's `sync_done` LSN for the
/// source table at the time of the step; see [`CopyBarrier::sync_done_lsn`].
const COPY_SYNC_LSN_KEY: &str = "copy_sync_lsn";

impl Destination for FelderaDestination {
    fn name() -> &'static str {
        "feldera"
    }

    async fn drop_table_for_copy(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        if self.wait_unpaused().await == Admission::Stopping {
            self.parked.park(async_result);
            return Ok(());
        }

        // Feldera owns no physical destination object to drop; the data lives
        // in the circuit, and a copy that starts over simply re-snapshots
        // through `write_table_rows`.
        //
        // The call still carries the news that a copy is starting over, and it
        // is the earliest such news etl gives: it precedes both the durable
        // state of the new copy and its first row. Take it for the source
        // table, and let `write_table_rows` take it again if this hook stays
        // silent, as it does whenever etl finds no destination metadata to
        // drop.
        let name = replicated_table_schema.name();
        if self.is_target_table(&name.schema, &name.name) {
            self.note_copy_batch();
        }

        debug!(
            "postgres_cdc {}: nothing to drop for table '{name}'; the copy is read \
             into the circuit",
            &self.endpoint_name,
        );
        async_result.send(Ok(()));
        Ok(())
    }

    async fn write_table_rows(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        batch_id: Option<TableCopyBatchId>,
        table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        if self.wait_unpaused().await == Admission::Stopping {
            self.parked.park(async_result);
            return Ok(());
        }

        let target_columns = self.column_names_for_target_schema(replicated_table_schema)?;
        let column_names = match classify_copy_write(target_columns, batch_id.is_some()) {
            // Rows of another table of the publication reach no Feldera table,
            // so they are durable the moment they are dropped, and so is the
            // barrier that closes their copy.
            CopyWrite::OtherTable => {
                async_result.send(Ok(DestinationWriteStatus::Durable));
                return Ok(());
            }
            CopyWrite::TargetBarrier => {
                self.hold_copy_barrier(async_result);
                return Ok(());
            }
            CopyWrite::TargetBatch(column_names) => column_names,
        };

        self.note_copy_batch();

        let mut stream = self.input_stream.lock().unwrap();
        let mut bytes = 0;
        let mut errors = Vec::new();
        let timestamp = jiff::Timestamp::now();

        for row in &table_rows {
            let cells = row.values();
            let json_value = row_to_json(cells, &column_names, &self.endpoint_name);

            let json_str = json_value.to_string();
            if let Err(e) = stream.insert(json_str.as_bytes(), &None) {
                errors.push(ParseError::text_event_error(
                    "Failed to deserialize CDC snapshot row",
                    e,
                    0,
                    Some(&json_str),
                    None,
                ));
            }
            bytes += json_str.len();

            if bytes >= 2 * 1024 * 1024 {
                self.push_snapshot_buffer((stream.take_all(), errors), timestamp);
                bytes = 0;
                errors = Vec::new();
            }
        }

        if bytes > 0 || !errors.is_empty() {
            self.push_snapshot_buffer((stream.take_all(), errors), timestamp);
        }

        // The rows are queued, not yet in the circuit. etl's terminal barrier
        // is what answers for them, once they have been flushed.
        async_result.send(Ok(DestinationWriteStatus::Accepted));
        Ok(())
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        // The connector reports no streaming write as merely accepted, so it
        // owes etl no durability and answers `RequireDurable` exactly as it
        // answers `MayDefer`: `Durable`, once the data has been stepped through
        // the circuit.
        _durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        if self.wait_unpaused().await == Admission::Stopping {
            self.parked.park(async_result);
            return Ok(());
        }

        self.queue_events(
            &events,
            Box::new(move || async_result.send(Ok(DestinationWriteStatus::Durable))),
        )
    }
}

impl FelderaDestination {
    /// Queue the rows of `events`, one streamed write, and call `answer` once
    /// etl may take the write as durable; see [`write_ending`].
    fn queue_events(&self, events: &[Event], answer: Ack) -> EtlResult<()> {
        let mut stream = self.input_stream.lock().unwrap();
        let mut queued = 0usize;
        let mut bytes = 0;
        let mut errors = Vec::new();
        let timestamp = jiff::Timestamp::now();

        for event in events {
            match event {
                Event::Insert(insert) => {
                    let Some(cols) =
                        self.column_names_for_target_schema(&insert.replicated_table_schema)?
                    else {
                        continue;
                    };
                    let json_value =
                        row_to_json(insert.table_row.values(), &cols, &self.endpoint_name);
                    let json_str = json_value.to_string();
                    if let Err(e) = stream.insert(json_str.as_bytes(), &None) {
                        errors.push(ParseError::text_event_error(
                            "Failed to deserialize CDC insert",
                            e,
                            0,
                            Some(&json_str),
                            None,
                        ));
                    }
                    bytes += json_str.len();
                }
                Event::Update(update) => {
                    let Some(cols) =
                        self.column_names_for_target_schema(&update.replicated_table_schema)?
                    else {
                        continue;
                    };
                    // The new row is authoritative only when complete. A partial
                    // image (PostgreSQL `UnchangedToast` columns etl could not
                    // reconstruct) cannot be turned into a correct Feldera row,
                    // so skip the whole update rather than emit a half-applied
                    // delete-without-insert.
                    let UpdatedTableRow::Full(new_row) = &update.updated_table_row else {
                        // The change is lost.
                        let error = anyhow!(
                            "skipped an update of source table '{}' with a partial row image \
                             (unchanged TOAST columns), so the pipeline does not have this \
                             change; set REPLICA IDENTITY FULL on the source table to receive \
                             complete rows",
                            self.source_table
                        );
                        warn!("postgres_cdc {}: {error}", &self.endpoint_name);
                        self.consumer
                            .error(false, error, Some("postgres_cdc_partial_row"));
                        continue;
                    };
                    // Delete the old row first, if PostgreSQL supplied one.
                    if let Some(old_row) = &update.old_table_row {
                        let old_str = old_row_to_json(
                            &update.replicated_table_schema,
                            &cols,
                            old_row,
                            &self.endpoint_name,
                        )
                        .to_string();
                        if let Err(e) = stream.delete(old_str.as_bytes(), &None) {
                            errors.push(ParseError::text_event_error(
                                "Failed to deserialize CDC update (old)",
                                e,
                                0,
                                Some(&old_str),
                                None,
                            ));
                        }
                        bytes += old_str.len();
                    }
                    // Insert the new row.
                    let new_str =
                        row_to_json(new_row.values(), &cols, &self.endpoint_name).to_string();
                    if let Err(e) = stream.insert(new_str.as_bytes(), &None) {
                        errors.push(ParseError::text_event_error(
                            "Failed to deserialize CDC update (new)",
                            e,
                            0,
                            Some(&new_str),
                            None,
                        ));
                    }
                    bytes += new_str.len();
                }
                Event::Delete(delete) => {
                    let Some(cols) =
                        self.column_names_for_target_schema(&delete.replicated_table_schema)?
                    else {
                        continue;
                    };
                    if let Some(old_row) = &delete.old_table_row {
                        let old_str = old_row_to_json(
                            &delete.replicated_table_schema,
                            &cols,
                            old_row,
                            &self.endpoint_name,
                        )
                        .to_string();
                        if let Err(e) = stream.delete(old_str.as_bytes(), &None) {
                            errors.push(ParseError::text_event_error(
                                "Failed to deserialize CDC delete",
                                e,
                                0,
                                Some(&old_str),
                                None,
                            ));
                        }
                        bytes += old_str.len();
                    }
                }
                Event::Truncate(truncate) => {
                    let ours = truncate.truncated_tables.iter().any(|schema| {
                        let name = schema.name();
                        self.is_target_table(&name.schema, &name.name)
                    });
                    if ours {
                        // The connector does not delete the rows, so the
                        // change is lost.
                        let error = anyhow!(
                            "ignored a TRUNCATE of source table '{}', so the pipeline still \
                             has the rows that it deleted; the connector does not apply \
                             TRUNCATE: use DELETE on the source table to remove rows from the \
                             pipeline also",
                            self.source_table
                        );
                        warn!("postgres_cdc {}: {error}", &self.endpoint_name);
                        self.consumer
                            .error(false, error, Some("postgres_cdc_truncate"));
                    }
                }
                // Relation events carry only schema, no row data. etl detects
                // schema changes upstream (it refuses to forward a Relation
                // whose schema differs from the resolved one) and marks the
                // table errored; we surface that via `TableErrorMonitor`.
                Event::Relation(_) | Event::Begin(_) | Event::Commit(_) | Event::Unsupported => {}
            }

            if bytes >= 2 * 1024 * 1024 {
                // More rows of this write may follow, so this entry carries no
                // acknowledgment: the write's last entry does.
                self.push_event_buffer((stream.take_all(), errors), timestamp, None);
                queued += 1;
                bytes = 0;
                errors = Vec::new();
            }
        }

        let tail_rows = bytes > 0 || !errors.is_empty();
        // `bytes` is bumped for every row string pushed into the stream above,
        // success or parse failure, so `tail_rows` false means the stream is
        // empty. `AnswerUnqueued` leans on that: it is the one branch that never
        // calls `take_all`, so a row that reached the stream without bumping
        // `bytes` would be dropped and etl told the write was durable. Pin the
        // coupling in debug builds.
        debug_assert!(
            tail_rows || stream.is_empty(),
            "no rows were accounted for, so the stream must be empty"
        );

        match write_ending(queued, tail_rows, self.defer_acks) {
            WriteEnding::AnswerUnqueued => answer(),
            WriteEnding::QueueTailAndAnswer => {
                self.push_event_buffer((stream.take_all(), errors), timestamp, None);
                answer();
            }
            WriteEnding::QueueClosingAck => {
                self.push_event_buffer((stream.take_all(), errors), timestamp, Some(answer))
            }
        }

        Ok(())
    }

    /// Raise the checkpoint barrier for the copy this call belongs to, and
    /// report a copy that starts over.
    ///
    /// etl announces an attempt before it hands over any row of it, so no row
    /// of a new copy can reach the queue while the barrier is down (#6121).
    fn note_copy_batch(&self) {
        if self.copy.note_copy_batch() {
            info!(
                "postgres_cdc {}: etl is copying table '{}' again; checkpoints wait \
                 for the new copy",
                &self.endpoint_name, &self.source_table
            );
        }
    }

    /// Hold etl's terminal copy barrier until every queued row of the copy has
    /// reached the circuit.
    ///
    /// etl waits for this result before it records the copy as finished, so a
    /// copy the circuit does not hold in full can neither be checkpointed nor
    /// be skipped on the next start (#6121).
    fn hold_copy_barrier(&self, async_result: WriteTableRowsResult) {
        let lowered = self.copy.hold_terminal(Box::new(move || {
            async_result.send(Ok(DestinationWriteStatus::Durable))
        }));
        if lowered {
            // The circuit already held every row of the copy, so no flush is
            // left to report the lowered barrier. A checkpoint deferred on that
            // barrier stops the controller from stepping on its own, so ask for
            // the step that reports it; without it the checkpoint waits for
            // good.
            self.consumer.request_step();
        }
    }

    /// Queue a buffer of streamed rows, carrying `ack` when the buffer ends its
    /// write; see [`QueueAux::ack`].
    fn push_event_buffer(
        &self,
        buffer: (
            Option<Box<dyn feldera_adapterlib::format::InputBuffer>>,
            Vec<ParseError>,
        ),
        timestamp: jiff::Timestamp,
        ack: Option<Ack>,
    ) {
        self.queue.push_with_aux(
            buffer,
            timestamp,
            QueueAux {
                snapshot: false,
                ack,
            },
        );
    }

    /// Queue a buffer of initial-copy rows and account for it, so the reader
    /// can tell when the last snapshot row has reached the circuit.
    fn push_snapshot_buffer(
        &self,
        buffer: (
            Option<Box<dyn feldera_adapterlib::format::InputBuffer>>,
            Vec<ParseError>,
        ),
        timestamp: jiff::Timestamp,
    ) {
        // Account for the buffer first, so the reader never counts a flush it
        // has not seen queued.
        self.copy.note_buffer_queued();
        self.queue.push_with_aux(
            buffer,
            timestamp,
            QueueAux {
                snapshot: true,
                // The copy answers etl through the barrier, not per entry.
                ack: None,
            },
        );
    }

    /// Wait until the Feldera pipeline is running before accepting a new etl
    /// batch, and say whether the batch may still be accepted.
    ///
    /// Once the connector is stopping, a write queues nothing: etl may outlive
    /// the stop by up to [`RUNTIME_SHUTDOWN_TIMEOUT`] after the reader has
    /// signalled end of input, and rows that reach the queue then never reach
    /// the circuit. The write is not refused either, since etl would record
    /// the refusal as a table error. Its result is parked, and etl, asked to
    /// stop before the flag went up, abandons the write and reads its rows
    /// again on the next start.
    async fn wait_unpaused(&self) -> Admission {
        if self.stopping.load(Ordering::SeqCst) {
            return Admission::Stopping;
        }
        let mut rx = self.pipeline_state_rx.clone();
        let unpaused = rx.wait_for(|state| {
            let is_paused = state == &PipelineState::Paused;
            #[cfg(any(test, feature = "testing"))]
            if is_paused {
                self.writes_held.fetch_add(1, Ordering::Relaxed);
            }
            !is_paused
        });
        match unpaused.await {
            // A stop on a table error leaves the pipeline running, so the
            // flag is the authority, not the state.
            Ok(state) if *state == PipelineState::Running => {
                if self.stopping.load(Ordering::SeqCst) {
                    Admission::Stopping
                } else {
                    Admission::Admit
                }
            }
            Ok(_) | Err(_) => Admission::Stopping,
        }
    }

    fn is_target_table(&self, schema_name: &str, table_name: &str) -> bool {
        is_target_table(&self.source_table, schema_name, table_name)
    }

    /// Resolve the replicated column names for `schema`.
    ///
    /// Returns `Some(column_names)`, in row-payload order, if `schema` describes
    /// the configured `source_table`, or `None` if it is a different table in
    /// the publication (whose rows are skipped).
    ///
    /// etl carries the table schema with every batch and event, so the connector
    /// uses that schema directly instead of caching target-table metadata.
    fn column_names_for_target_schema(
        &self,
        schema: &ReplicatedTableSchema,
    ) -> EtlResult<Option<Vec<String>>> {
        // A different table in the publication — not ours.
        let name = schema.name();
        if !self.is_target_table(&name.schema, &name.name) {
            return Ok(None);
        }

        let column_names: Vec<String> = replicated_column_names(schema);
        self.validate_columns(&name.name, &column_names)?;
        Ok(Some(column_names))
    }

    /// Verify that every non-nullable Feldera column exists (by name) in the
    /// target Postgres table.
    /// Nullable Feldera columns and extra Postgres columns are allowed to differ.
    fn validate_columns(&self, pg_table: &str, pg_columns: &[String]) -> EtlResult<()> {
        let pg_set: BTreeSet<&str> = pg_columns.iter().map(String::as_str).collect();
        let missing: Vec<&str> = self
            .feldera_required_columns
            .iter()
            .map(String::as_str)
            .filter(|c| !pg_set.contains(c))
            .collect();

        if missing.is_empty() {
            return Ok(());
        }

        Err(etl_error!(
            ErrorKind::ValidationError,
            "Postgres CDC source table is missing required Feldera columns",
            format!(
                "table '{pg_table}': non-nullable Feldera columns absent from the Postgres table: \
                 {missing:?}. Every non-nullable Feldera column must exist (by name) in the \
                 source table."
            )
        ))
    }
}

/// What one `write_table_rows` call asks of the connector, where
/// `target_columns` holds the replicated column names when the call describes
/// the source table and `has_batch_id` says whether it carries rows.
///
/// etl carries a batch id with every batch of rows and none with the terminal
/// write it issues once every copy worker has finished, so the absent batch id
/// is what marks the copy's durability barrier.
fn classify_copy_write(target_columns: Option<Vec<String>>, has_batch_id: bool) -> CopyWrite {
    match (target_columns, has_batch_id) {
        (Some(column_names), true) => CopyWrite::TargetBatch(column_names),
        (Some(_), false) => CopyWrite::TargetBarrier,
        (None, _) => CopyWrite::OtherTable,
    }
}

/// What one `write_table_rows` call asks of the connector.
#[derive(Debug)]
enum CopyWrite {
    /// Rows of the source table, to queue for the circuit.
    TargetBatch(Vec<String>),
    /// The terminal durability barrier of the source table's copy.
    TargetBarrier,
    /// A table this connector does not read; nothing of it reaches the circuit.
    OtherTable,
}

/// Tables `publication` carries, as `(schema, table)`, read from
/// `pg_publication_tables` over a plain connection to the source.
/// A plain (non-replication) connection for catalog queries at startup.
async fn connect_pg(
    uri: &str,
    tls: &PostgresTlsConfig,
    endpoint_name: &str,
) -> AnyResult<tokio_postgres::Client> {
    let config: tokio_postgres::Config = uri.parse().map_err(LibraryError::wrap)?;
    Ok(match make_tls_connector(tls, endpoint_name)? {
        Some(connector) => {
            let (client, connection) = config
                .connect(connector)
                .await
                .map_err(LibraryError::wrap)?;
            let name = endpoint_name.to_string();
            tokio::spawn(async move { super::notice::drive_connection(&name, connection).await });
            client
        }
        None => {
            let (client, connection) = config.connect(NoTls).await.map_err(LibraryError::wrap)?;
            let name = endpoint_name.to_string();
            tokio::spawn(async move { super::notice::drive_connection(&name, connection).await });
            client
        }
    })
}

async fn publication_tables(
    client: &tokio_postgres::Client,
    publication: &str,
) -> AnyResult<Vec<(String, String)>> {
    let rows = client
        .query(
            "select schemaname, tablename from pg_publication_tables where pubname = $1",
            &[&publication],
        )
        .await
        .map_err(LibraryError::wrap)?;
    Ok(rows
        .iter()
        .map(|row| (row.get::<_, String>(0), row.get::<_, String>(1)))
        .collect())
}

/// Why the connector could never read `source_table` from `publication`,
/// given the tables the publication carries, or `None` when it carries the
/// table.
fn source_table_missing_from(
    source_table: &str,
    publication: &str,
    tables: &[(String, String)],
) -> Option<String> {
    if tables
        .iter()
        .any(|(schema, table)| is_target_table(source_table, schema, table))
    {
        return None;
    }
    let carried = if tables.is_empty() {
        "no tables".to_string()
    } else {
        tables
            .iter()
            .map(|(schema, table)| format!("{schema}.{table}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    Some(format!(
        "table '{source_table}' is not in publication '{publication}' (an unqualified name \
         refers to schema 'public'); the publication carries {carried}. Add the table to the \
         publication, or name one the publication carries, then restart the pipeline"
    ))
}

/// Whether `schema_name.table_name` is the connector's source table. An
/// unqualified `source_table` names a table in `public`, as the connector
/// documentation says; matching a bare name in any schema would let a
/// publication that carries `sales.orders` and `archive.orders` merge both
/// into one Feldera table (#6126).
fn is_target_table(source_table: &str, schema_name: &str, table_name: &str) -> bool {
    let qualified = format!("{schema_name}.{table_name}");
    source_table == qualified
        || source_table == format!("\"{schema_name}\".\"{table_name}\"")
        || (schema_name == "public" && source_table == table_name)
}

/// Whether etl has completed the initial table sync for a table in `state`.
///
/// etl excludes `FinishedCopy` on purpose: a copy that finished without a
/// durable catchup handoff is read again on the next start, so the table is not
/// done with its first read.
fn sync_completed(state: &TableState) -> bool {
    TableStateType::from(state).has_completed_table_sync()
}

/// Postgres OID of `source_table`, if etl has stored its schema.
///
/// etl keeps one schema row per version of a table and never prunes the rows
/// of a table that was dropped, so a source table that was dropped and
/// recreated leaves several ids under one name. etl keeps replication state
/// only for the table it replicates now, so that state picks the current one.
async fn target_table_id(store: &PostgresStore, source_table: &str) -> EtlResult<Option<TableId>> {
    let ids: Vec<TableId> = store
        .get_table_schemas()
        .await?
        .iter()
        .filter(|schema| is_target_table(source_table, &schema.name.schema, &schema.name.name))
        .map(|schema| schema.id)
        .collect();
    let mut candidates = Vec::with_capacity(ids.len());
    for id in ids {
        candidates.push((id, store.get_table_state(id).await?.is_some()));
    }
    Ok(current_table_id(candidates))
}

/// Among the ids that share the source table's name, each paired with whether
/// etl keeps replication state for it, the table etl replicates now: the
/// newest id with state, else the newest id.
fn current_table_id(mut candidates: Vec<(TableId, bool)>) -> Option<TableId> {
    candidates.sort();
    candidates.dedup();
    candidates
        .iter()
        .rev()
        .find(|(_, has_state)| *has_state)
        .or(candidates.last())
        .map(|(id, _)| *id)
}

/// What startup does with etl's stored state for the source table; see
/// [`reconcile_table_state`].
#[derive(Debug, PartialEq)]
enum Reconcile {
    /// An error a restart makes moot: roll the state back to what preceded it.
    RollBack,
    /// The table sync is complete but no checkpoint holds the copy: read it
    /// again.
    RedoCopy,
    /// etl completed a copy after the checkpoint the pipeline resumes from,
    /// so that copy's rows are in neither the checkpoint nor the events etl
    /// replays: read the table again.
    RedoNewerCopy,
    /// The table sync is complete and the circuit holds the copy.
    SyncCompleted,
    /// etl still has the copy to make or to finish, or an error only etl or
    /// the user can clear.
    CopyOutstanding,
}

/// What the checkpoint a start resumes from says about the table's copy.
///
/// A start with no checkpoint at all is not the same as one whose checkpoint
/// records no copy: the first has nothing to compare a copy against, while the
/// second holds a copy older than any etl reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResumedCopy {
    /// The start has no checkpoint to resume from.
    NoCheckpoint,
    /// A checkpoint written before the connector recorded copy positions, so
    /// it predates every copy etl has completed.
    CheckpointWithoutLsn,
    /// A checkpoint that recorded the copy etl completed at this LSN.
    CheckpointAt(u64),
}

impl ResumedCopy {
    /// What a start resuming from `resume_info` knows about the copy.
    fn of(resume_info: Option<&Value>) -> Self {
        match resume_info {
            None => Self::NoCheckpoint,
            Some(info) => match info.get(COPY_SYNC_LSN_KEY).and_then(Value::as_u64) {
                None => Self::CheckpointWithoutLsn,
                Some(lsn) => Self::CheckpointAt(lsn),
            },
        }
    }

    /// The copy position the checkpoint recorded, if it recorded one.
    fn lsn(&self) -> Option<u64> {
        match self {
            Self::CheckpointAt(lsn) => Some(*lsn),
            _ => None,
        }
    }

    /// Whether a copy etl completed at `lsn` is newer than what the checkpoint
    /// holds. A start with no checkpoint has nothing to be newer than: it
    /// either reads the table again because fault tolerance asks for a
    /// complete circuit, or it streams from the slot and leaves the table's
    /// earlier rows out of Feldera, which the connector documents.
    fn predates(&self, lsn: u64) -> bool {
        match self {
            Self::NoCheckpoint => false,
            Self::CheckpointWithoutLsn => true,
            Self::CheckpointAt(recorded) => lsn > *recorded,
        }
    }
}

fn reconcile_decision(
    state: &TableState,
    redo_snapshot: bool,
    resumed_copy: ResumedCopy,
) -> Reconcile {
    if let TableState::Errored {
        reason,
        retry_policy,
        ..
    } = state
        && (is_legacy_stop_error(reason)
            || matches!(retry_policy, TableRetryPolicy::TimedRetry { .. }))
    {
        return Reconcile::RollBack;
    }
    if !sync_completed(state) {
        return Reconcile::CopyOutstanding;
    }
    if redo_snapshot {
        return Reconcile::RedoCopy;
    }
    // etl skips a `sync_done` table's events below its LSN, because the copy
    // at that LSN is meant to hold them. A checkpoint that predates the copy
    // holds neither, so its rows would be lost for good. `Ready` needs no
    // check under fault tolerance: etl reaches it only once its persisted
    // progress has passed the LSN, and that progress advances only past
    // checkpointed steps, so a checkpoint holding the copy exists. Without
    // fault tolerance etl's progress runs ahead of any checkpoint, and a
    // resume after a crash loses the changes since the checkpoint anyway;
    // the copy is one more thing that resume cannot recover, and the docs
    // say so.
    if let TableState::SyncDone { lsn, .. } = state
        && resumed_copy.predates(u64::from(*lsn))
    {
        return Reconcile::RedoNewerCopy;
    }
    Reconcile::SyncCompleted
}

/// Bring etl's persisted state for `source_table` in line with what Feldera
/// has durably ingested, before etl starts, and say whether the connector
/// still owes the circuit a copy of the table.
///
/// 1. Roll back errors that a restart makes moot: errors etl recorded because
///    Feldera terminated the connector mid-batch, whose writes were never
///    acknowledged and are safe to replay, and timed retries, whose deadline
///    etl does not honor across a restart (it never respawns the worker of
///    an `Errored` table, so the table would stall for good). A rollback that
///    fails resets the table to `Init` and reads it again: that clears the
///    error at the cost of a copy, where failing the start would need the
///    state edited by hand.
/// 2. With `redo_snapshot`, reset a completed table sync to `Init`. The circuit
///    starts empty because there is no checkpoint to resume from, whereas etl
///    would skip the copy and stream from the slot. Steps report a barrier
///    until the copy is in the circuit, so this is the only case where a
///    resumed pipeline can be missing it.
///
/// Roll `table_id` back from `state`, an error a stop left behind, to the
/// state before it, and return that state.
///
/// etl deletes the row it rolls back from, so a table whose history holds
/// only the error has nothing to go back to. Such a table is read again
/// instead, reported as `None`: that clears the error and costs a copy, where
/// failing the start would need the state edited by hand and leaving it would
/// stall the table for good.
async fn roll_back_stop_error(
    store: &PostgresStore,
    table_id: TableId,
    state: &TableState,
    endpoint_name: &str,
) -> EtlResult<Option<TableState>> {
    // A state can hold the text of an error, so the log has only its kind.
    let rolled_back = state.as_type();
    match store.rollback_table_state(table_id).await {
        Ok(previous) => {
            info!(
                "postgres_cdc {endpoint_name}: rolled back state {rolled_back:?} for table \
                 {table_id}; resuming from state {:?} (the full state is in the log at the \
                 debug level)",
                previous.as_type()
            );
            debug!(
                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                "postgres_cdc {endpoint_name}: rolled back {} for table {table_id}",
                debug_detail(&format!("{state:?}"))
            );
            Ok(Some(previous))
        }
        Err(e) => {
            warn!(
                "postgres_cdc {endpoint_name}: cannot roll back state {rolled_back:?} for table \
                 {table_id} ({:?}); reading the table again; the error text is in the log at \
                 the debug level",
                e.kind()
            );
            debug!(
                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                "postgres_cdc {endpoint_name}: {}",
                debug_detail(&format!(
                    "cannot roll back {state:?} for table {table_id}: {e}"
                ))
            );
            store.update_table_state(table_id, TableState::Init).await?;
            Ok(None)
        }
    }
}

/// Clear the stop errors an older connector left on the other tables of the
/// publication, before etl starts.
///
/// etl copies every table of the publication under this pipeline, and the
/// older connector refused the write of any table at a stop, so a table other
/// than the source table can carry such an error too. etl never retries a
/// `ManualRetry` error on its own, and the monitor reports an error on any
/// table as fatal, so left in place it would stop the connector at every
/// start. The source table's own state is reconciled by its caller.
async fn roll_back_legacy_stop_errors(
    store: &PostgresStore,
    source_table_id: Option<TableId>,
    endpoint_name: &str,
) -> EtlResult<()> {
    let states = store.get_table_states().await?;
    for (table_id, state) in states.iter() {
        if Some(*table_id) == source_table_id {
            continue;
        }
        if let TableState::Errored { reason, .. } = state
            && is_legacy_stop_error(reason)
        {
            roll_back_stop_error(store, *table_id, state, endpoint_name).await?;
        }
    }
    Ok(())
}

/// What startup found out about the source table.
struct Reconciled {
    /// etl still has the source table to copy, which is what the connector
    /// holds its checkpoint barrier for until the copy is in the circuit.
    copy_outstanding: bool,
    /// The `sync_done` LSN etl holds for the table, when its sync is
    /// complete, so the barrier knows it before the monitor's first poll.
    sync_done_lsn: Option<u64>,
}

async fn reconcile_table_state(
    store: &PostgresStore,
    source_table: &str,
    redo_snapshot: bool,
    resumed_copy: ResumedCopy,
    endpoint_name: &str,
) -> EtlResult<Reconciled> {
    let outstanding = Reconciled {
        copy_outstanding: true,
        sync_done_lsn: None,
    };
    store.load_cache().await?;
    let table_id = target_table_id(store, source_table).await?;
    roll_back_legacy_stop_errors(store, table_id, endpoint_name).await?;
    let Some(table_id) = table_id else {
        return Ok(outstanding);
    };
    let Some(mut state) = store.get_table_state(table_id).await? else {
        return Ok(outstanding);
    };

    loop {
        match reconcile_decision(&state, redo_snapshot, resumed_copy) {
            Reconcile::RollBack => {
                match roll_back_stop_error(store, table_id, &state, endpoint_name).await? {
                    Some(previous) => state = previous,
                    None => return Ok(outstanding),
                }
            }
            Reconcile::RedoCopy => {
                warn!(
                    "postgres_cdc {endpoint_name}: no checkpoint holds the initial copy of \
                     table {table_id}; reading it again"
                );
                store.update_table_state(table_id, TableState::Init).await?;
                return Ok(outstanding);
            }
            Reconcile::RedoNewerCopy => {
                warn!(
                    "postgres_cdc {endpoint_name}: etl completed a copy of table {table_id} \
                     after the checkpoint the pipeline resumes from ({state:?}, checkpoint \
                     recorded {resumed_copy:?}); reading it again"
                );
                store.update_table_state(table_id, TableState::Init).await?;
                return Ok(outstanding);
            }
            Reconcile::SyncCompleted => {
                let sync_done_lsn = match &state {
                    TableState::SyncDone { lsn, .. } => Some(u64::from(*lsn)),
                    _ => None,
                };
                return Ok(Reconciled {
                    copy_outstanding: false,
                    sync_done_lsn,
                });
            }
            Reconcile::CopyOutstanding => return Ok(outstanding),
        }
    }
}

/// Replicated column names of `schema`, in the order etl emits cell values for
/// a row.
fn replicated_column_names(schema: &ReplicatedTableSchema) -> Vec<String> {
    schema.column_schemas().map(|c| c.name.clone()).collect()
}

/// Convert an old-row image (carried by updates and deletes) to JSON.
///
/// A [`OldTableRow::Full`] image holds every replicated column, in the same
/// order as `full_columns`. A [`OldTableRow::Key`] image holds only the
/// replica-identity columns, so its values must be paired with the identity
/// column names instead.
fn old_row_to_json(
    schema: &ReplicatedTableSchema,
    full_columns: &[String],
    old_row: &OldTableRow,
    endpoint_name: &str,
) -> Value {
    match old_row {
        OldTableRow::Full(row) => row_to_json(row.values(), full_columns, endpoint_name),
        OldTableRow::Key(row) => {
            let identity_columns: Vec<String> = schema
                .identity_column_schemas()
                .map(|c| c.name.clone())
                .collect();
            row_to_json(row.values(), &identity_columns, endpoint_name)
        }
    }
}

/// Convert a row of cells to a JSON object using the given column names.
fn row_to_json(cells: &[Cell], column_names: &[String], endpoint_name: &str) -> Value {
    if cells.len() != column_names.len() {
        warn!(
            "postgres_cdc {endpoint_name}: a row holds {} values for {} column names; values \
             past the names are keyed col_<index> and names past the values are left out",
            cells.len(),
            column_names.len()
        );
    }
    let mut map = serde_json::Map::new();
    for (i, cell) in cells.iter().enumerate() {
        let col_name = column_names
            .get(i)
            .cloned()
            .unwrap_or_else(|| format!("col_{i}"));
        map.insert(col_name, cell_to_json(cell));
    }
    Value::Object(map)
}

/// Postgres `infinity` and `-infinity` dates keep their Postgres spelling:
/// Feldera's `DATE` has no such values, so the row fails to parse and is
/// reported like any other malformed record, instead of silently moving.
fn date_to_json(d: &Date<NaiveDate>) -> Value {
    match d {
        Date::Value(d) => json!(d.to_string()),
        Date::PosInfinity => json!("infinity"),
        Date::NegInfinity => json!("-infinity"),
    }
}

/// Postgres allows `24:00:00`, which `PgTime` spells as such and Feldera's
/// `TIME` rejects; see [`date_to_json`].
fn time_to_json(t: &PgTime) -> Value {
    json!(t.to_string())
}

/// See [`date_to_json`] for the infinite values.
fn timestamp_to_json(ts: &Timestamp<NaiveDateTime>) -> Value {
    match ts {
        Timestamp::Value(ts) => json!(ts.format("%Y-%m-%dT%H:%M:%S%.f").to_string()),
        Timestamp::PosInfinity => json!("infinity"),
        Timestamp::NegInfinity => json!("-infinity"),
    }
}

/// See [`date_to_json`] for the infinite values.
fn timestamptz_to_json(ts: &Timestamp<DateTime<Utc>>) -> Value {
    match ts {
        Timestamp::Value(ts) => json!(ts.to_rfc3339()),
        Timestamp::PosInfinity => json!("infinity"),
        Timestamp::NegInfinity => json!("-infinity"),
    }
}

/// Convert an etl Cell to a serde_json Value.
fn cell_to_json(cell: &Cell) -> Value {
    match cell {
        Cell::Null => Value::Null,
        Cell::Bool(b) => json!(b),
        Cell::String(s) => json!(s),
        Cell::I16(n) => json!(n),
        Cell::I32(n) => json!(n),
        Cell::U32(n) => json!(n),
        Cell::I64(n) => json!(n),
        Cell::F32(f) => {
            if f.is_nan() || f.is_infinite() {
                Value::Null
            } else {
                json!(f)
            }
        }
        Cell::F64(f) => {
            if f.is_nan() || f.is_infinite() {
                Value::Null
            } else {
                json!(f)
            }
        }
        Cell::Numeric(n) => {
            // Preserve precision by encoding as string.
            json!(n.to_string())
        }
        Cell::Date(d) => date_to_json(d),
        Cell::Time(t) => time_to_json(t),
        // Feldera has no time-with-time-zone type, so the cell keeps the text
        // form Postgres itself uses, UTC offset included.
        Cell::TimeTz(t) => json!(t.to_string()),
        Cell::Timestamp(ts) => timestamp_to_json(ts),
        Cell::TimestampTz(ts) => timestamptz_to_json(ts),
        Cell::Uuid(u) => json!(u.to_string()),
        Cell::Json(j) => j.clone(),
        Cell::Bytes(b) => {
            // Encode as byte array to match Datagen's BinaryFormat::Array.
            json!(b)
        }
        Cell::Array(arr) => array_cell_to_json(arr),
    }
}

/// Convert an etl ArrayCell to a JSON array.
fn array_cell_to_json(arr: &ArrayCell) -> Value {
    match arr {
        ArrayCell::Bool(v) => json!(v),
        ArrayCell::String(v) => json!(v),
        ArrayCell::I16(v) => json!(v),
        ArrayCell::I32(v) => json!(v),
        ArrayCell::U32(v) => json!(v),
        ArrayCell::I64(v) => json!(v),
        ArrayCell::F32(v) => {
            let vals: Vec<Value> = v
                .iter()
                .map(|opt| match opt {
                    Some(f) if f.is_nan() || f.is_infinite() => Value::Null,
                    Some(f) => json!(f),
                    None => Value::Null,
                })
                .collect();
            Value::Array(vals)
        }
        ArrayCell::F64(v) => {
            let vals: Vec<Value> = v
                .iter()
                .map(|opt| match opt {
                    Some(f) if f.is_nan() || f.is_infinite() => Value::Null,
                    Some(f) => json!(f),
                    None => Value::Null,
                })
                .collect();
            Value::Array(vals)
        }
        ArrayCell::Numeric(v) => {
            let vals: Vec<Value> = v
                .iter()
                .map(|opt| match opt {
                    Some(n) => json!(n.to_string()),
                    None => Value::Null,
                })
                .collect();
            Value::Array(vals)
        }
        ArrayCell::Date(v) => {
            let vals: Vec<Value> = v
                .iter()
                .map(|opt| match opt {
                    Some(d) => date_to_json(d),
                    None => Value::Null,
                })
                .collect();
            Value::Array(vals)
        }
        ArrayCell::Time(v) => {
            let vals: Vec<Value> = v
                .iter()
                .map(|opt| match opt {
                    Some(t) => time_to_json(t),
                    None => Value::Null,
                })
                .collect();
            Value::Array(vals)
        }
        ArrayCell::TimeTz(v) => {
            let vals: Vec<Value> = v
                .iter()
                .map(|opt| match opt {
                    Some(t) => json!(t.to_string()),
                    None => Value::Null,
                })
                .collect();
            Value::Array(vals)
        }
        ArrayCell::Timestamp(v) => {
            let vals: Vec<Value> = v
                .iter()
                .map(|opt| match opt {
                    Some(ts) => timestamp_to_json(ts),
                    None => Value::Null,
                })
                .collect();
            Value::Array(vals)
        }
        ArrayCell::TimestampTz(v) => {
            let vals: Vec<Value> = v
                .iter()
                .map(|opt| match opt {
                    Some(ts) => timestamptz_to_json(ts),
                    None => Value::Null,
                })
                .collect();
            Value::Array(vals)
        }
        ArrayCell::Uuid(v) => {
            let vals: Vec<Value> = v
                .iter()
                .map(|opt| match opt {
                    Some(u) => json!(u.to_string()),
                    None => Value::Null,
                })
                .collect();
            Value::Array(vals)
        }
        ArrayCell::Json(v) => {
            let vals: Vec<Value> = v
                .iter()
                .map(|opt| match opt {
                    Some(j) => j.clone(),
                    None => Value::Null,
                })
                .collect();
            Value::Array(vals)
        }
        ArrayCell::Bytes(v) => {
            let vals: Vec<Value> = v
                .iter()
                .map(|opt| match opt {
                    Some(b) => json!(b),
                    None => Value::Null,
                })
                .collect();
            Value::Array(vals)
        }
    }
}

/// Typed watch receiver used by the completion watcher background task.
///
/// `Fast` waits for step completion (`total_completed_steps`); used when fault
/// tolerance is not enabled.  `Strict` waits for checkpoint completion; used
/// when fault tolerance is enabled so the replication slot only advances past
/// the last durable checkpoint, preserving at-least-once correctness for
/// stateful circuits after a crash.
#[derive(Clone)]
enum WatcherReceiver {
    Fast(tokio::sync::watch::Receiver<Completion>),
    Strict(tokio::sync::watch::Receiver<u64>),
}

impl WatcherReceiver {
    async fn changed(&mut self) -> Result<(), tokio::sync::watch::error::RecvError> {
        match self {
            Self::Fast(rx) => rx.changed().await,
            Self::Strict(rx) => rx.changed().await,
        }
    }

    fn frontier(&self) -> Step {
        match self {
            Self::Fast(rx) => rx.borrow().total_completed_steps,
            Self::Strict(rx) => *rx.borrow(),
        }
    }
}

/// Background task that answers etl for a write once the completion frontier
/// passes the step whose input held it.
///
/// Each entry is `(flush_step, acks)`, where `flush_step` is the step the
/// flush that earned those acknowledgments fed. The rows are in that step
/// itself, and a frontier of `n` means the steps below `n` are durable, so the
/// frontier has to pass `flush_step` strictly.
///
/// `shutdown_rx` stops the task, which then answers the writes the frontier
/// has already passed and parks the rest, so a stop costs etl only the writes
/// that are not durable.
async fn completion_watcher_task(
    mut watcher: WatcherReceiver,
    mut pending_rx: mpsc::UnboundedReceiver<HeldAcks>,
    mut shutdown_rx: tokio::sync::oneshot::Receiver<()>,
    parked: Arc<ParkedResults>,
    endpoint_name: String,
) {
    let mut waiting: Vec<HeldAcks> = Vec::new();

    loop {
        tokio::select! {
            result = watcher.changed() => {
                if result.is_err() {
                    break; // Sender dropped (pipeline shutting down)
                }
                let f = watcher.frontier();
                fire_completed(&mut waiting, f);
            }
            maybe_entry = pending_rx.recv() => {
                match maybe_entry {
                    Some(held) => {
                        if watcher.frontier() > held.flush_step {
                            // Already past the threshold, so answer at once.
                            for ack in held.acks {
                                ack();
                            }
                        } else {
                            waiting.push(held);
                        }
                    }
                    None => break, // Channel closed
                }
            }
            _ = &mut shutdown_rx => break,
        }
    }

    // Answer the writes the frontier has already passed, by the same rule the
    // loop uses, and judge what the channel still holds by that rule too. An
    // answer etl still sees before it stops advances its checkpoint past the
    // write, which keeps the replay after the next start short.
    answer_durable_on_stop(&mut waiting, &mut pending_rx, watcher.frontier());

    // What is left is not durable. etl has been asked to stop and abandons
    // those writes, so PostgreSQL offers their changes again on the next
    // start. Their senders are parked rather than dropped; see
    // `ParkedResults`.
    debug!(
        "postgres_cdc {endpoint_name}: completion watcher exiting with {} pending entries",
        waiting.len()
    );
    for held in waiting {
        for ack in held.acks {
            parked.park(ack);
        }
    }
}

/// Answer the writes a stop finds durable, and leave the rest waiting.
///
/// An answer sent but not yet received is as durable as one already waiting,
/// so a stop judges it by the same frontier rather than drop it. Closing the
/// channel first bounds the drain: no send can enter it afterwards.
fn answer_durable_on_stop(
    waiting: &mut Vec<HeldAcks>,
    pending_rx: &mut mpsc::UnboundedReceiver<HeldAcks>,
    frontier: Step,
) {
    pending_rx.close();
    while let Ok(entry) = pending_rx.try_recv() {
        waiting.push(entry);
    }
    fire_completed(waiting, frontier);
}

/// Answers the writes whose rows the frontier has passed.
fn fire_completed(waiting: &mut Vec<HeldAcks>, frontier: Step) {
    waiting.retain_mut(|held| {
        if frontier > held.flush_step {
            for ack in held.acks.drain(..) {
                ack();
            }
            false
        } else {
            true
        }
    });
}

/// Answer the writes a flush completed after the completion watcher stopped.
///
/// The watcher task closes its channel when it stops, so a flush that lands
/// while the stop drains that channel has its send refused. The frontier is
/// still readable through the watcher clone the reader keeps, so the writes it
/// has passed are answered and the rest parked, by the same rule the watcher
/// would have used.
fn answer_durable_after_stop(
    watcher_rx: &Mutex<Option<WatcherReceiver>>,
    parked: &ParkedResults,
    flush_step: Step,
    acks: DeferredAcks,
) {
    let durable = watcher_rx
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|watcher| watcher.frontier() > flush_step);
    for ack in acks {
        if durable {
            ack();
        } else {
            parked.park(ack);
        }
    }
}

/// The completion watcher task and the signal that stops it.
struct CompletionWatcher {
    shutdown_tx: tokio::sync::oneshot::Sender<()>,
    handle: tokio::task::JoinHandle<()>,
}

/// How long a stop waits for the watcher to answer its durable writes.
const WATCHER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a stop waits for etl to close its replication connections on its
/// own; see [`PostgresCdcInputInner::await_etl_stop`].
const ETL_STOP_GRACE: Duration = Duration::from_secs(5);

/// For testing purposes, replaces [`ETL_STOP_GRACE`] for the connectors that read a publication.
#[cfg(any(test, feature = "testing"))]
pub(super) static ETL_STOP_GRACES: Mutex<BTreeMap<String, Duration>> = Mutex::new(BTreeMap::new());

#[cfg(any(test, feature = "testing"))]
fn etl_stop_grace(publication: &str) -> Duration {
    let graces = ETL_STOP_GRACES.lock().unwrap();
    graces.get(publication).copied().unwrap_or(ETL_STOP_GRACE)
}

#[cfg(not(any(test, feature = "testing")))]
fn etl_stop_grace(_publication: &str) -> Duration {
    ETL_STOP_GRACE
}

/// How long the connector's runtime waits for the tasks it still hosts once
/// the worker task has returned, before it drops them. Dropping them is what
/// closes the connections of an etl worker that outlived the grace.
pub(crate) const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// Run `future` to completion on `runtime`, then shut the runtime down within
/// [`RUNTIME_SHUTDOWN_TIMEOUT`], whether the future returned or panicked.
///
/// Dropping a runtime waits without bound for the work it hosts to stop, so
/// a panic that unwound past the shutdown would turn the bounded stop into a
/// hang on this thread, with etl's connections and slots held meanwhile. The
/// panic is resumed once the runtime is gone.
fn block_on_then_shut_down<F: Future>(runtime: tokio::runtime::Runtime, future: F) -> F::Output {
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| runtime.block_on(future)));
    runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
    match result {
        Ok(output) => output,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

/// Worker threads of the runtime a connector runs etl on. The most parallel
/// work etl does for one connector is the initial copy, which reads
/// `max_copy_connections_per_table` connections at once, so one worker per
/// connection keeps the copy as parallel as it was on the shared runtime.
const RUNTIME_WORKER_THREADS: usize =
    PipelineConfig::DEFAULT_MAX_COPY_CONNECTIONS_PER_TABLE as usize;

/// Stack size of the threads etl runs on, the shared runtime's. A stack
/// overflow in a task takes the whole process down, so the runtime that
/// replaced the shared one must not shrink the stacks etl grew up with.
const RUNTIME_THREAD_STACK_SIZE: usize = 6 * 1024 * 1024;

/// Stop the completion watcher, letting it answer the writes the frontier has
/// already passed. Calling it again finds nothing to stop.
async fn stop_completion_watcher(watcher: &mut Option<CompletionWatcher>, endpoint_name: &str) {
    let Some(CompletionWatcher {
        shutdown_tx,
        mut handle,
    }) = watcher.take()
    else {
        return;
    };
    // An error means the task has already returned on its own.
    let _ = shutdown_tx.send(());
    // The task answers without awaiting, so the timeout is a backstop that
    // keeps a stop bounded should an answer ever block.
    if tokio::time::timeout(WATCHER_SHUTDOWN_TIMEOUT, &mut handle)
        .await
        .is_err()
    {
        warn!(
            "postgres_cdc {endpoint_name}: the completion watcher did not stop within \
             {WATCHER_SHUTDOWN_TIMEOUT:?}, so it is being aborted. The writes it had not yet \
             answered stay unacknowledged, so PostgreSQL offers their changes again on the \
             next start"
        );
        handle.abort();
        let _ = handle.await;
    }
}

/// Deterministic pipeline ID derived from the connection config.
///
/// Stable across Rust versions (xxh3) and across password rotations: the
/// identity string excludes the password and other volatile fields, so
/// rotating the password does not change the ID — which would otherwise
/// orphan the replication slot and stored etl state and force a full
/// re-snapshot. etl names its replication slots after this ID (e.g.
/// `supabase_etl_apply_<id>`), so tests reconstruct it to clean up slots.
pub(crate) fn pipeline_id(uri: &str, publication: &str, source_table: &str) -> u64 {
    xxh3_64(stable_connection_identity(uri, publication, source_table).as_bytes())
}

/// Build a stable identity string for pipeline_id hashing.
///
/// Extracts host/port/database from the URI (excludes password, username,
/// and query parameters) combined with publication and source_table.
/// Falls back to the raw URI if parsing fails — the pipeline will likely
/// fail startup shortly after anyway with a clearer error.
fn stable_connection_identity(uri: &str, publication: &str, source_table: &str) -> String {
    let (host, port, db) = match Url::parse(uri) {
        Ok(url) => {
            let host = url.host_str().unwrap_or("").to_string();
            let port = url.port().unwrap_or(5432);
            let db = url.path().trim_start_matches('/').to_string();
            (host, port, db)
        }
        Err(_) => return format!("{uri}\0{publication}\0{source_table}"),
    };
    format!("{host}:{port}/{db}\0{publication}\0{source_table}")
}

/// Parse a Postgres URI into etl's PgConnectionConfig.
fn parse_pg_uri(
    uri: &str,
    tls: &PostgresTlsConfig,
    endpoint_name: &str,
) -> AnyResult<PgConnectionConfig> {
    let url = Url::parse(uri)?;

    let host = url
        .host_str()
        .ok_or_else(|| anyhow!("missing host in URI"))?
        .to_string();
    let port = url.port().unwrap_or(5432);
    let username = url.username().to_string();
    if username.is_empty() {
        return Err(anyhow!("missing username in URI"));
    }
    let password = url.password().map(|p| p.to_string().into());
    let name = url.path().trim_start_matches('/').to_string();
    if name.is_empty() {
        return Err(anyhow!("missing database name in URI"));
    }

    Ok(PgConnectionConfig {
        host,
        // No separate numeric address; etl resolves `host` itself.
        hostaddr: None,
        port,
        name,
        username,
        password,
        tls: make_etl_tls_config(tls, endpoint_name)?,
        keepalive: TcpKeepaliveConfig::default(),
    })
}

/// Convert the connector's batch configuration into etl's `BatchConfig`.
fn batch_config_from(config: &PostgresCdcBatchConfig) -> BatchConfig {
    BatchConfig {
        max_fill_ms: config.max_fill_ms,
        memory_budget_ratio: config.memory_budget_ratio,
        max_bytes: config.max_size.as_usize(),
    }
}

/// Convert the connector's memory backpressure configuration into etl's
/// `MemoryBackpressureConfig`.
fn memory_backpressure_config_from(
    config: &PostgresCdcMemoryBackpressureConfig,
) -> MemoryBackpressureConfig {
    MemoryBackpressureConfig {
        activate_threshold: config.activate_threshold,
        resume_threshold: config.resume_threshold,
    }
}

#[cfg(any(test, feature = "testing"))]
#[deny(clippy::disallowed_methods)]
pub mod tests {
    use super::{
        Admission, CopyBarrier, FelderaDestination, ParkedResults, count_snapshot_buffers,
        take_acks, *,
    };
    use crate::{
        PipelineState, RecordFormat,
        test::{MockInputConsumer, engine_test, relations},
        transport::InputQueue,
    };
    use anyhow::Error as AnyError;
    #[cfg(test)]
    use chrono::{FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone};
    #[cfg(test)]
    use etl::data::{Date, PgNumeric, PgTime, PgTimeTz, Timestamp};
    use etl::{
        data::PartialTableRow,
        event::{InsertEvent, TruncateEvent, UpdateEvent},
        schema::{ColumnSchema, PgLsn, TableName, TableSchema, Type},
        store::TableState,
    };
    #[cfg(test)]
    use feldera_adapterlib::test::recv;
    use feldera_adapterlib::{
        format::{BufferSize, ParseError},
        test::{ConnectorTestEngine, InputOptions},
    };
    #[cfg(test)]
    use feldera_sqllib::Timestamp as SqlTimestamp;
    use feldera_types::{
        adapter_stats::ConnectorHealth, format::json::JsonFlavor, program_schema::Relation,
    };
    #[cfg(test)]
    use feldera_types::{
        adapter_stats::ConnectorHealthStatus,
        serde_with_context::{DeserializeWithContext, SqlSerdeConfig},
        size::ConfigSize,
    };
    use futures::FutureExt;
    use serde_json::json;
    #[cfg(test)]
    use std::str::FromStr;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };
    use tokio::sync::watch::channel;

    /// The driver echoes an unknown option name, so a password pasted in
    /// place of an option name shows in its message. The catalog connection
    /// shows the registered value as its reference.
    #[test]
    fn a_password_the_driver_echoes_is_redacted() {
        let value = "cdc-typo-pw-2136";
        let reference = "${secret:kubernetes:pg/cdc-typo}";
        feldera_types::secret_redaction::secret_redactor().register(reference, value);
        let uri = format!("postgresql://alice@/orders?host=/nonexistent-feldera-2136/pg&{value}=1");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let error = runtime
            .block_on(connect_pg(&uri, &PostgresTlsConfig::default(), "pg_cdc"))
            .expect_err("the option is unknown");

        let text = format!("{error:#}");
        assert!(!text.contains(value), "password in error: {text}");
        assert!(
            text.contains("unknown option"),
            "driver text missing: {text}"
        );
    }

    #[test]
    fn setup_hint_only_for_permission_or_missing_etl_helper_errors() {
        for run_source_migrations in [false, true] {
            for diagnostic in [
                "permission denied for schema etl",
                "permission denied for table public.orders",
                "must be superuser to create an event trigger",
                "must be a superuser to create an event trigger",
                "must be owner of function emit_schema_change_messages",
                "function etl.describe_table_schema(integer) does not exist",
                "function etl.describe_table_identity(oid) does not exist",
            ] {
                let error = with_setup_hint(anyhow!(diagnostic), run_source_migrations).to_string();
                assert!(error.starts_with(diagnostic), "{error}");
                assert!(
                    error.contains(&format!(
                        "With run_source_migrations={run_source_migrations}"
                    )),
                    "{error}"
                );
                assert!(error.contains("#running-as-a-non-superuser"), "{error}");
                // A missing SELECT names the table, so the runtime hint must
                // point at the published tables and not only at etl's objects.
                assert_eq!(
                    error.contains("SELECT on every table in the publication"),
                    !run_source_migrations,
                    "{error}"
                );
            }
            for diagnostic in [
                "connection refused",
                "password authentication failed",
                "relation public.orders does not exist",
                "function public.unrelated(oid) does not exist",
                "Postgres CDC source table is missing required Feldera columns",
            ] {
                assert_eq!(
                    with_setup_hint(anyhow!(diagnostic), run_source_migrations).to_string(),
                    diagnostic
                );
            }
        }
    }

    #[test]
    fn setup_hint_startup_diagnostic_is_displayed_once() {
        const DIAGNOSTIC: &str = "permission denied for schema etl";
        const CONTEXT: &str = "failed to start etl pipeline";
        for run_source_migrations in [false, true] {
            let e = etl_error!(
                ErrorKind::SourceQueryFailed,
                "Failed to run ETL source migrations"
            )
            .with_source(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                DIAGNOSTIC,
            ));
            // Match pipeline.start()'s error path, including the etl source
            // and the startup context that already embeds its diagnostic.
            let message = format!("{CONTEXT}: {e}");
            let error = with_setup_hint(anyhow!(e).context(message), run_source_migrations);
            let controller_error = ControllerError::input_transport_error("cdc", true, error);
            let displayed = controller_error.to_string();
            assert_eq!(displayed.matches(DIAGNOSTIC).count(), 1, "{displayed}");
            assert_eq!(displayed.matches(CONTEXT).count(), 1, "{displayed}");
            assert_eq!(displayed.matches("Hint:").count(), 1, "{displayed}");

            let serialized = serde_json::to_value(&controller_error).unwrap();
            let serialized_error = serialized["error"].as_str().unwrap();
            assert_eq!(
                serialized_error.matches(DIAGNOSTIC).count(),
                1,
                "{serialized_error}"
            );
            assert_eq!(
                serialized_error.matches(CONTEXT).count(),
                1,
                "{serialized_error}"
            );
            assert_eq!(
                serialized_error.matches("Hint:").count(),
                1,
                "{serialized_error}"
            );
        }
    }

    #[test]
    fn setup_hint_covers_replication_and_avoids_duplicate_periods() {
        for diagnostic in [
            "permission denied to start WAL sender",
            "permission denied to start WAL sender.",
            "permission denied to start WAL sender.\n",
        ] {
            let error = with_setup_hint(anyhow!(diagnostic), false).to_string();
            assert!(error.contains("WAL sender. Hint:"), "{error}");
            assert!(
                error.contains("runtime role also needs the REPLICATION attribute"),
                "{error}"
            );
        }
        let error = with_setup_hint(anyhow!("permission denied for schema etl"), true).to_string();
        assert!(
            error.contains("connect as a superuser to install etl's source objects."),
            "{error}"
        );
        assert!(
            error.contains("To use a non-superuser role instead, have an administrator install the source objects and apply the required runtime grants"),
            "{error}"
        );
        assert!(!error.contains("in either case"), "{error}");
    }

    /// The startup rollback recognizes both errors an older connector left
    /// behind at a stop: the one it recorded itself when Feldera stopped it
    /// mid-batch, and the one etl records for a deferred result it dropped.
    #[test]
    fn startup_rollback_recognizes_the_stop_errors_of_older_connectors() {
        let terminated = etl_error!(
            ErrorKind::DestinationError,
            LEGACY_STOP_ERRORS[0],
            "state channel closed"
        );
        assert!(is_legacy_stop_error(&terminated.to_string()));
        let dropped = etl_error!(
            ErrorKind::DestinationError,
            LEGACY_STOP_ERRORS[1],
            "table sync worker drained during shutdown"
        );
        assert!(is_legacy_stop_error(&dropped.to_string()));
        // A rollback that fired on an unrelated destination error would replay
        // writes etl already acknowledged, so the matcher must stay narrow.
        assert!(!is_legacy_stop_error("connection refused"));
        assert!(!is_legacy_stop_error(
            "Table copy durability barrier did not confirm durability"
        ));
    }

    // -----------------------------------------------------------------------
    // cell_to_json unit tests
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // array_cell_to_json unit tests
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // row_to_json unit tests
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // stable_connection_identity unit tests
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // Copy barrier unit tests
    // -----------------------------------------------------------------------
    //
    // These drive the production [`CopyBarrier`] through the calls the
    // destination and the reader make: `note_copy_batch`, `note_buffer_queued`
    // and `hold_terminal` for the destination, `note_buffers_flushed` for the
    // reader. etl keeps the constructor of a `WriteTableRowsResult` private, so
    // the terminal barrier is answered here by setting a flag, exactly as the
    // destination answers it by sending `Durable`.

    // -----------------------------------------------------------------------
    // parse_pg_uri unit tests
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // Target table matching / column resolution tests
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // Acknowledgment against an unnamed step
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // A flush that races the completion watcher's stop
    // -----------------------------------------------------------------------

    #[test]
    fn test_cell_null() {
        assert_eq!(cell_to_json(&Cell::Null), Value::Null);
    }

    #[test]
    fn test_cell_bool() {
        assert_eq!(cell_to_json(&Cell::Bool(true)), json!(true));
        assert_eq!(cell_to_json(&Cell::Bool(false)), json!(false));
    }

    #[test]
    fn test_cell_string() {
        assert_eq!(cell_to_json(&Cell::String("hello".into())), json!("hello"));
        assert_eq!(cell_to_json(&Cell::String("".into())), json!(""));
        // Unicode
        assert_eq!(
            cell_to_json(&Cell::String("caf\u{00e9}".into())),
            json!("caf\u{00e9}")
        );
    }

    #[test]
    fn test_cell_integers() {
        assert_eq!(cell_to_json(&Cell::I16(42)), json!(42));
        assert_eq!(cell_to_json(&Cell::I16(-1)), json!(-1));
        assert_eq!(cell_to_json(&Cell::I32(100_000)), json!(100_000));
        assert_eq!(
            cell_to_json(&Cell::U32(4_000_000_000)),
            json!(4_000_000_000u64)
        );
        assert_eq!(cell_to_json(&Cell::I64(i64::MAX)), json!(i64::MAX));
        assert_eq!(cell_to_json(&Cell::I64(i64::MIN)), json!(i64::MIN));
    }

    #[test]
    fn test_cell_f32() {
        assert_eq!(cell_to_json(&Cell::F32(3.5)), json!(3.5f32));
        // NaN and infinity produce null
        assert_eq!(cell_to_json(&Cell::F32(f32::NAN)), Value::Null);
        assert_eq!(cell_to_json(&Cell::F32(f32::INFINITY)), Value::Null);
        assert_eq!(cell_to_json(&Cell::F32(f32::NEG_INFINITY)), Value::Null);
    }

    #[test]
    fn test_cell_f64() {
        assert_eq!(cell_to_json(&Cell::F64(2.25)), json!(2.25f64));
        assert_eq!(cell_to_json(&Cell::F64(f64::NAN)), Value::Null);
        assert_eq!(cell_to_json(&Cell::F64(f64::INFINITY)), Value::Null);
        assert_eq!(cell_to_json(&Cell::F64(f64::NEG_INFINITY)), Value::Null);
    }

    #[test]
    fn test_cell_numeric() {
        let n = PgNumeric::from_str("123.456").unwrap();
        let v = cell_to_json(&Cell::Numeric(n));
        assert_eq!(v, json!("123.456"));
    }

    #[test]
    fn test_cell_date() {
        let d = NaiveDate::from_ymd_opt(2024, 6, 15).unwrap();
        let v = cell_to_json(&Cell::Date(Date::Value(d)));
        assert_eq!(v, json!("2024-06-15"));
    }

    #[test]
    fn test_cell_time() {
        let t = NaiveTime::from_hms_opt(14, 30, 0).unwrap();
        let v = cell_to_json(&Cell::Time(PgTime::Value(t)));
        assert_eq!(v, json!("14:30:00"));
    }

    #[test]
    fn test_cell_timetz() {
        let t = PgTimeTz::new(
            NaiveTime::from_hms_opt(14, 30, 0).unwrap(),
            FixedOffset::east_opt(2 * 3600).unwrap(),
        );
        let v = cell_to_json(&Cell::TimeTz(t));
        assert_eq!(v, json!("14:30:00+02"));
    }

    #[test]
    fn test_cell_timestamp() {
        let dt = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2024, 1, 1).unwrap(),
            NaiveTime::from_hms_opt(12, 0, 0).unwrap(),
        );
        let v = cell_to_json(&Cell::Timestamp(Timestamp::Value(dt)));
        assert_eq!(v, json!("2024-01-01T12:00:00"));
    }

    /// `%.f` prints 0, 3, 6 or 9 fraction digits, the fewest that lose
    /// nothing. Feldera's parser for the connector's JSON flavor must take
    /// all four and keep the microseconds, which is all a Postgres timestamp
    /// carries.
    #[test]
    fn timestamp_fractions_round_trip_through_the_parser() {
        let config = SqlSerdeConfig::from(JsonFlavor::Datagen);
        let date = NaiveDate::from_ymd_opt(2024, 1, 1).unwrap();
        for (nanos, fraction) in [
            (0, ""),
            (123_000_000, ".123"),
            (123_456_000, ".123456"),
            (123_456_789, ".123456789"),
        ] {
            let dt =
                NaiveDateTime::new(date, NaiveTime::from_hms_nano_opt(12, 0, 0, nanos).unwrap());
            let json = cell_to_json(&Cell::Timestamp(Timestamp::Value(dt)));
            assert_eq!(json, json!(format!("2024-01-01T12:00:00{fraction}")));

            let text = json.to_string();
            let parsed = <SqlTimestamp as DeserializeWithContext<SqlSerdeConfig, ()>>::deserialize_with_context(
                &mut serde_json::Deserializer::from_str(&text),
                &config,
            )
            .unwrap_or_else(|e| panic!("Feldera rejects {text}: {e}"));
            assert_eq!(parsed.microseconds(), dt.and_utc().timestamp_micros());
        }
    }

    #[test]
    fn test_cell_timestamptz() {
        let dt = Utc.with_ymd_and_hms(2024, 1, 1, 12, 0, 0).unwrap();
        let v = cell_to_json(&Cell::TimestampTz(Timestamp::Value(dt)));
        // RFC 3339 format
        assert_eq!(v, json!("2024-01-01T12:00:00+00:00"));
    }

    #[test]
    fn test_cell_temporal_special_values_keep_postgres_spelling() {
        assert_eq!(
            cell_to_json(&Cell::Date(Date::PosInfinity)),
            json!("infinity")
        );
        assert_eq!(
            cell_to_json(&Cell::Date(Date::NegInfinity)),
            json!("-infinity")
        );
        assert_eq!(
            cell_to_json(&Cell::Time(PgTime::EndOfDay)),
            json!("24:00:00")
        );
        assert_eq!(
            cell_to_json(&Cell::Timestamp(Timestamp::PosInfinity)),
            json!("infinity")
        );
        assert_eq!(
            cell_to_json(&Cell::TimestampTz(Timestamp::NegInfinity)),
            json!("-infinity")
        );
        let arr = ArrayCell::Timestamp(vec![Some(Timestamp::NegInfinity), None]);
        assert_eq!(array_cell_to_json(&arr), json!(["-infinity", null]));
    }

    #[test]
    fn test_cell_uuid() {
        let u = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let v = cell_to_json(&Cell::Uuid(u));
        assert_eq!(v, json!("550e8400-e29b-41d4-a716-446655440000"));
    }

    #[test]
    fn test_cell_json() {
        let j = json!({"key": "value", "num": 42});
        let v = cell_to_json(&Cell::Json(j.clone()));
        assert_eq!(v, j);
    }

    #[test]
    fn test_cell_bytes() {
        let v = cell_to_json(&Cell::Bytes(vec![0xde, 0xad, 0xbe, 0xef]));
        assert_eq!(v, json!([0xde, 0xad, 0xbe, 0xef]));
    }

    #[test]
    fn test_cell_bytes_empty() {
        let v = cell_to_json(&Cell::Bytes(vec![]));
        assert_eq!(v, json!([]));
    }

    #[test]
    fn test_array_bool() {
        let arr = ArrayCell::Bool(vec![Some(true), Some(false), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!([true, false, null]));
    }

    #[test]
    fn test_array_string() {
        let arr = ArrayCell::String(vec![Some("a".into()), None, Some("b".into())]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!(["a", null, "b"]));
    }

    #[test]
    fn test_array_i16() {
        let arr = ArrayCell::I16(vec![Some(1), Some(-2), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!([1, -2, null]));
    }

    #[test]
    fn test_array_i32() {
        let arr = ArrayCell::I32(vec![Some(100), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!([100, null]));
    }

    #[test]
    fn test_array_i64() {
        let arr = ArrayCell::I64(vec![Some(i64::MAX), None, Some(0)]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!([i64::MAX, null, 0]));
    }

    #[test]
    fn test_array_f32_with_special() {
        let arr = ArrayCell::F32(vec![Some(1.5), None, Some(f32::NAN), Some(f32::INFINITY)]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!([1.5f32, null, null, null]));
    }

    #[test]
    fn test_array_f64_with_special() {
        let arr = ArrayCell::F64(vec![Some(2.5), Some(f64::NEG_INFINITY), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!([2.5f64, null, null]));
    }

    #[test]
    fn test_array_numeric() {
        let n = PgNumeric::from_str("99.99").unwrap();
        let arr = ArrayCell::Numeric(vec![Some(n), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!(["99.99", null]));
    }

    #[test]
    fn test_array_date() {
        let d = NaiveDate::from_ymd_opt(2024, 12, 25).unwrap();
        let arr = ArrayCell::Date(vec![Some(Date::Value(d)), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!(["2024-12-25", null]));
    }

    #[test]
    fn test_array_time() {
        let t = NaiveTime::from_hms_opt(8, 30, 0).unwrap();
        let arr = ArrayCell::Time(vec![Some(PgTime::Value(t)), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!(["08:30:00", null]));
    }

    #[test]
    fn test_array_timetz() {
        let t = PgTimeTz::new(
            NaiveTime::from_hms_opt(8, 30, 0).unwrap(),
            FixedOffset::west_opt(5 * 3600).unwrap(),
        );
        let arr = ArrayCell::TimeTz(vec![Some(t), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!(["08:30:00-05", null]));
    }

    #[test]
    fn test_array_timestamp() {
        let dt = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2024, 6, 1).unwrap(),
            NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
        );
        let arr = ArrayCell::Timestamp(vec![Some(Timestamp::Value(dt)), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!(["2024-06-01T00:00:00", null]));
    }

    #[test]
    fn test_array_timestamptz() {
        let dt = Utc.with_ymd_and_hms(2024, 6, 1, 0, 0, 0).unwrap();
        let arr = ArrayCell::TimestampTz(vec![Some(Timestamp::Value(dt)), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!(["2024-06-01T00:00:00+00:00", null]));
    }

    #[test]
    fn test_array_uuid() {
        let u = uuid::Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let arr = ArrayCell::Uuid(vec![Some(u), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!(["12345678-1234-1234-1234-123456789abc", null]));
    }

    #[test]
    fn test_array_json() {
        let j = json!({"a": 1});
        let arr = ArrayCell::Json(vec![Some(j.clone()), None]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!([{"a": 1}, null]));
    }

    #[test]
    fn test_array_bytes() {
        let arr = ArrayCell::Bytes(vec![Some(vec![0xca, 0xfe]), None, Some(vec![])]);
        let v = array_cell_to_json(&arr);
        assert_eq!(v, json!([[0xca, 0xfe], null, []]));
    }

    #[test]
    fn test_row_to_json_basic() {
        let cells = vec![Cell::I32(1), Cell::String("hello".into()), Cell::Bool(true)];
        let cols = vec!["id".into(), "name".into(), "active".into()];
        let v = row_to_json(&cells, &cols, "cdc_in");
        assert_eq!(v, json!({"id": 1, "name": "hello", "active": true}));
    }

    #[test]
    fn test_row_to_json_with_null() {
        let cells = vec![Cell::I32(42), Cell::Null];
        let cols = vec!["id".into(), "value".into()];
        let v = row_to_json(&cells, &cols, "cdc_in");
        assert_eq!(v, json!({"id": 42, "value": null}));
    }

    #[test]
    fn test_row_to_json_more_cells_than_columns() {
        // Extra cells get auto-generated column names
        let cells = vec![Cell::I32(1), Cell::I32(2), Cell::I32(3)];
        let cols = vec!["a".into(), "b".into()];
        let v = row_to_json(&cells, &cols, "cdc_in");
        assert_eq!(v, json!({"a": 1, "b": 2, "col_2": 3}));
    }

    #[test]
    fn test_row_to_json_all_types() {
        let d = NaiveDate::from_ymd_opt(2024, 3, 15).unwrap();
        let t = NaiveTime::from_hms_opt(10, 30, 0).unwrap();
        let ts = NaiveDateTime::new(d, t);
        let tstz = Utc.with_ymd_and_hms(2024, 3, 15, 10, 30, 0).unwrap();
        let u = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let n = PgNumeric::from_str("123.45").unwrap();

        let cells = vec![
            Cell::Bool(true),
            Cell::I16(16),
            Cell::I32(32),
            Cell::U32(4_000_000_000),
            Cell::I64(64),
            Cell::F32(1.5),
            Cell::F64(2.5),
            Cell::Numeric(n),
            Cell::String("text".into()),
            Cell::Date(Date::Value(d)),
            Cell::Time(PgTime::Value(t)),
            Cell::Timestamp(Timestamp::Value(ts)),
            Cell::TimestampTz(Timestamp::Value(tstz)),
            Cell::Uuid(u),
            Cell::Json(json!({"key": "val"})),
            Cell::Bytes(vec![0xab, 0xcd]),
            Cell::Null,
            Cell::Array(ArrayCell::I32(vec![Some(1), Some(2), None])),
        ];
        let cols: Vec<String> = vec![
            "bool_col",
            "i16_col",
            "i32_col",
            "u32_col",
            "i64_col",
            "f32_col",
            "f64_col",
            "numeric_col",
            "text_col",
            "date_col",
            "time_col",
            "ts_col",
            "tstz_col",
            "uuid_col",
            "json_col",
            "bytes_col",
            "null_col",
            "arr_col",
        ]
        .into_iter()
        .map(String::from)
        .collect();

        let v = row_to_json(&cells, &cols, "cdc_in");
        assert_eq!(v["bool_col"], json!(true));
        assert_eq!(v["i16_col"], json!(16));
        assert_eq!(v["i32_col"], json!(32));
        assert_eq!(v["u32_col"], json!(4_000_000_000u64));
        assert_eq!(v["i64_col"], json!(64));
        assert_eq!(v["f32_col"], json!(1.5f32));
        assert_eq!(v["f64_col"], json!(2.5f64));
        assert_eq!(v["numeric_col"], json!("123.45"));
        assert_eq!(v["text_col"], json!("text"));
        assert_eq!(v["date_col"], json!("2024-03-15"));
        assert_eq!(v["time_col"], json!("10:30:00"));
        assert_eq!(v["ts_col"], json!("2024-03-15T10:30:00"));
        assert_eq!(v["tstz_col"], json!("2024-03-15T10:30:00+00:00"));
        assert_eq!(v["uuid_col"], json!("550e8400-e29b-41d4-a716-446655440000"));
        assert_eq!(v["json_col"], json!({"key": "val"}));
        assert_eq!(v["bytes_col"], json!([0xab, 0xcd]));
        assert_eq!(v["null_col"], Value::Null);
        assert_eq!(v["arr_col"], json!([1, 2, null]));
    }

    #[test]
    fn test_stable_identity_excludes_password() {
        let id1 = stable_connection_identity(
            "postgres://user:oldpass@localhost:5432/db",
            "pub",
            "public.tbl",
        );
        let id2 = stable_connection_identity(
            "postgres://user:newpass@localhost:5432/db",
            "pub",
            "public.tbl",
        );
        assert_eq!(
            id1, id2,
            "rotating the password should not change the stable identity"
        );
    }

    #[test]
    fn test_stable_identity_excludes_username() {
        let id1 =
            stable_connection_identity("postgres://alice@localhost:5432/db", "pub", "public.tbl");
        let id2 =
            stable_connection_identity("postgres://bob@localhost:5432/db", "pub", "public.tbl");
        assert_eq!(id1, id2);
    }

    #[test]
    fn test_stable_identity_changes_with_host() {
        let id1 = stable_connection_identity("postgres://u:p@host1:5432/db", "pub", "public.tbl");
        let id2 = stable_connection_identity("postgres://u:p@host2:5432/db", "pub", "public.tbl");
        assert_ne!(id1, id2);
    }

    #[test]
    fn test_stable_identity_changes_with_publication() {
        let id1 = stable_connection_identity("postgres://u:p@host:5432/db", "pub1", "public.tbl");
        let id2 = stable_connection_identity("postgres://u:p@host:5432/db", "pub2", "public.tbl");
        assert_ne!(id1, id2);
    }

    #[test]
    fn test_stable_identity_invalid_uri_falls_back() {
        // Parse failure falls back to using the raw URI — identity is still
        // deterministic, just less robust to URI format variations.
        let id = stable_connection_identity("not a valid uri", "pub", "tbl");
        assert!(id.contains("not a valid uri"));
    }

    /// Acknowledgments of one write, waiting for `flush_step` to become
    /// durable, answered by raising `answered`.
    #[cfg(test)]
    fn held(flush_step: Step, answered: &Arc<AtomicBool>) -> HeldAcks {
        HeldAcks {
            flush_step,
            acks: vec![terminal(answered)],
        }
    }

    /// The table whose input stream the destination writes to, with the columns of
    /// [`relations::basic`].
    pub fn relation() -> Relation {
        relations::basic("postgres_cdc_destination")
    }

    /// Answer a terminal barrier by raising `answered`.
    pub(super) fn terminal(answered: &Arc<AtomicBool>) -> Box<dyn FnOnce() + Send> {
        let answered = Arc::clone(answered);
        Box::new(move || answered.store(true, Ordering::Release))
    }

    /// Whether the barrier has been answered.
    pub(super) fn answered(flag: &Arc<AtomicBool>) -> bool {
        flag.load(Ordering::Acquire)
    }

    #[test]
    fn a_terminal_barrier_waits_for_the_last_snapshot_buffer() {
        let barrier = CopyBarrier::new();
        assert!(
            !barrier.note_copy_batch(),
            "the first copy finds the barrier already up"
        );
        barrier.note_buffer_queued();
        barrier.note_buffer_queued();

        let flag = Arc::new(AtomicBool::new(false));
        assert!(
            !barrier.hold_terminal(terminal(&flag)),
            "the barrier stays up, so the reader's own flush reports it"
        );
        assert!(!answered(&flag), "two buffers are still queued");

        assert!(
            barrier.note_buffers_flushed(1),
            "the barrier is held while a buffer is left"
        );
        assert!(!answered(&flag));
        assert!(barrier.copy_open());

        assert!(
            !barrier.note_buffers_flushed(1),
            "the last buffer answers the barrier"
        );
        assert!(answered(&flag));
        assert!(
            barrier.copy_open(),
            "the barrier stays up until etl is seen to record the copy"
        );
        assert!(barrier.note_sync_state_observed(&sync_done(500)));
        assert!(!barrier.copy_open());
        assert_eq!(barrier.sync_done_lsn(), Some(500));
    }

    /// etl's `sync_done` state at `lsn`.
    pub(super) fn sync_done(lsn: u64) -> TableState {
        TableState::SyncDone {
            lsn: PgLsn::from(lsn),
            table_decoding_state: None,
        }
    }

    #[test]
    fn the_barrier_stays_up_until_etl_records_the_copy() {
        let barrier = CopyBarrier::new();
        barrier.note_copy_batch();
        let flag = Arc::new(AtomicBool::new(false));
        assert!(barrier.hold_terminal(terminal(&flag)));
        assert!(barrier.copy_open(), "etl has not recorded the copy yet");
        // States on the way to the record do not lower it.
        assert!(!barrier.note_sync_state_observed(&TableState::FinishedCopy));
        assert!(barrier.copy_open());
        // `ready` counts as recorded too, and needs no LSN.
        assert!(barrier.note_sync_state_observed(&TableState::Ready));
        assert!(!barrier.copy_open());
        assert_eq!(barrier.sync_done_lsn(), None);
        // Seen again outside a wait, the state lowers nothing.
        assert!(!barrier.note_sync_state_observed(&sync_done(7)));
        assert_eq!(barrier.sync_done_lsn(), Some(7));
    }

    #[test]
    fn a_terminal_barrier_with_nothing_queued_is_answered_at_once() {
        // What an empty source table, or one whose rows the circuit already
        // holds, looks like from here.
        let barrier = CopyBarrier::new();
        barrier.note_copy_batch();

        let flag = Arc::new(AtomicBool::new(false));
        assert!(
            barrier.hold_terminal(terminal(&flag)),
            "the barrier came down away from the reader, which must be stepped \
             for it to report the copy done"
        );
        assert!(answered(&flag));
        assert!(barrier.note_sync_state_observed(&sync_done(1)));
        assert!(!barrier.copy_open());
    }

    #[test]
    fn a_copy_that_starts_over_raises_the_barrier_again() {
        let barrier = CopyBarrier::new();
        barrier.note_copy_batch();
        barrier.note_buffer_queued();
        let first = Arc::new(AtomicBool::new(false));
        assert!(!barrier.hold_terminal(terminal(&first)));
        barrier.note_buffers_flushed(1);
        assert!(answered(&first));
        assert!(barrier.note_sync_state_observed(&sync_done(100)));
        assert!(!barrier.copy_open());

        // etl abandons the copy it recorded and reads the table again.
        assert!(
            barrier.note_copy_batch(),
            "a batch that arrives after a copy closed starts a new one"
        );
        assert!(barrier.copy_open());

        barrier.note_buffer_queued();
        let second = Arc::new(AtomicBool::new(false));
        assert!(!barrier.hold_terminal(terminal(&second)));
        assert!(!answered(&second), "the second copy waits on its own rows");
        barrier.note_buffers_flushed(1);
        assert!(answered(&second));
        assert!(barrier.note_sync_state_observed(&sync_done(200)));
        assert!(!barrier.copy_open());
        assert_eq!(barrier.sync_done_lsn(), Some(200));
    }

    #[test]
    fn a_terminal_barrier_waits_for_an_abandoned_attempts_buffers_too() {
        let barrier = CopyBarrier::new();
        barrier.note_copy_batch();
        barrier.note_buffer_queued();
        // etl abandons the attempt without a terminal barrier and starts
        // over; the abandoned buffer still sits in the queue.
        assert!(!barrier.note_copy_batch(), "the barrier never came down");
        barrier.note_buffer_queued();

        let flag = Arc::new(AtomicBool::new(false));
        assert!(!barrier.hold_terminal(terminal(&flag)));
        assert!(
            barrier.note_buffers_flushed(1),
            "one attempt's buffer flushed, the other's still queued"
        );
        assert!(!answered(&flag));
        assert!(!barrier.note_buffers_flushed(1));
        assert!(answered(&flag), "both attempts' buffers are in the circuit");
        assert!(barrier.note_sync_state_observed(&TableState::Ready));
        assert!(!barrier.copy_open());
    }

    #[test]
    fn a_stop_takes_a_held_terminal_barrier_away_unanswered() {
        let barrier = CopyBarrier::new();
        barrier.note_copy_batch();
        barrier.note_buffer_queued();
        let flag = Arc::new(AtomicBool::new(false));
        assert!(!barrier.hold_terminal(terminal(&flag)));

        let taken = barrier.take_terminal();
        assert!(
            taken.is_some(),
            "the stop takes the held barrier, to park it"
        );
        assert!(!answered(&flag), "a stop answers no terminal barrier");
        assert!(barrier.copy_open(), "the copy stays open across a stop");

        // The reader may still flush the buffer the barrier waited for, after
        // the stop took the barrier. The copy is not finished, so nothing may
        // record it as such.
        assert!(
            !barrier.note_buffers_flushed(1),
            "no barrier is held once the stop took it"
        );
        assert!(!answered(&flag));
        assert!(
            barrier.copy_open(),
            "a flush after a stop does not record the copy as finished"
        );
    }

    #[test]
    fn a_stop_with_no_terminal_barrier_held_changes_nothing() {
        let barrier = CopyBarrier::new();
        barrier.note_copy_batch();
        // A stop before any copy barrier arrived, and a second stop, which
        // `Drop` makes after `shutdown_etl_pipeline` already ran.
        assert!(barrier.take_terminal().is_none());
        assert!(barrier.take_terminal().is_none());
        assert!(barrier.copy_open());

        let flag = Arc::new(AtomicBool::new(false));
        assert!(
            barrier.hold_terminal(terminal(&flag)),
            "an empty copy is answered at once"
        );
        assert!(answered(&flag));
    }

    /// A panic on the worker task must not turn the bounded runtime shutdown
    /// into a hang: dropping a runtime during the unwind waits without bound
    /// for the work it hosts, and a blocking task that never returns stands
    /// in for an etl worker stuck past the stop grace.
    ///
    /// The blocking task stays stuck until the test releases it, so a
    /// regression hangs without end.
    #[test]
    fn a_panic_on_the_worker_task_still_shuts_the_runtime_down_in_time() {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let thread = thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let stuck = runtime.spawn_blocking(move || {
                let _ = started_tx.send(());
                // Returns once the test drops `release_tx`.
                let _ = release_rx.recv();
            });
            let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
                block_on_then_shut_down(runtime, async move {
                    // Shut down only once the blocking task occupies its
                    // thread; a queued task is dropped and tests nothing.
                    started_rx.await.unwrap();
                    // Unlike `panic!`, this skips the panic hook, whose
                    // backtrace can take seconds to resolve on CI.
                    std::panic::resume_unwind(Box::new("worker task failed"));
                })
            }));
            drop(stuck);
            let _ = done_tx.send(outcome.is_err());
        });

        let panicked = recv("the end of the runtime after a panic", &done_rx);
        drop(release_tx);
        assert!(panicked, "the panic is resumed once the runtime is gone");
        thread.join().unwrap();
    }

    #[test]
    fn another_tables_copy_is_no_business_of_the_barrier() {
        let columns = vec!["id".to_string()];
        // A table this connector does not read, rows and terminal write alike.
        assert!(matches!(
            classify_copy_write(None, true),
            CopyWrite::OtherTable
        ));
        assert!(matches!(
            classify_copy_write(None, false),
            CopyWrite::OtherTable
        ));
        // The source table: rows carry a batch id, the terminal barrier does
        // not.
        assert!(matches!(
            classify_copy_write(Some(columns.clone()), true),
            CopyWrite::TargetBatch(names) if names == columns
        ));
        assert!(matches!(
            classify_copy_write(Some(columns), false),
            CopyWrite::TargetBarrier
        ));
    }

    #[cfg(test)]
    fn parse_uri(uri: &str) -> AnyResult<PgConnectionConfig> {
        parse_pg_uri(uri, &PostgresTlsConfig::default(), "test")
    }

    #[test]
    fn test_parse_pg_uri_basic() {
        let config = parse_uri("postgres://user:pass@localhost:5432/mydb").unwrap();
        assert_eq!(config.host, "localhost");
        assert_eq!(config.port, 5432);
        assert_eq!(config.username, "user");
        assert!(config.password.is_some());
        assert_eq!(config.name, "mydb");
    }

    #[test]
    fn test_parse_pg_uri_default_port() {
        let config = parse_uri("postgres://user:pass@host.example.com/testdb").unwrap();
        assert_eq!(config.port, 5432);
        assert_eq!(config.host, "host.example.com");
    }

    #[test]
    fn test_parse_pg_uri_no_password() {
        let config = parse_uri("postgres://user@localhost/mydb").unwrap();
        assert!(config.password.is_none());
    }

    #[test]
    fn test_parse_pg_uri_missing_username() {
        let result = parse_uri("postgres://localhost/mydb");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_pg_uri_missing_database() {
        let result = parse_uri("postgres://user:pass@localhost");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_pg_uri_custom_port() {
        let config = parse_uri("postgres://user:pass@db.host:15432/mydb").unwrap();
        assert_eq!(config.port, 15432);
    }

    #[test]
    fn test_parse_pg_uri_invalid_scheme() {
        let result = parse_uri("not_a_uri");
        assert!(result.is_err());
    }

    #[test]
    fn a_source_table_outside_the_publication_is_named_with_the_alternatives() {
        let tables = |names: &[(&str, &str)]| -> Vec<(String, String)> {
            names
                .iter()
                .map(|(s, t)| (s.to_string(), t.to_string()))
                .collect()
        };
        assert_eq!(
            source_table_missing_from("orders", "p", &tables(&[("public", "orders")])),
            None
        );
        assert_eq!(
            source_table_missing_from("sales.orders", "p", &tables(&[("sales", "orders")])),
            None
        );
        // The breaking change's most likely victim: a bare name for a table
        // outside `public`.
        let problem = source_table_missing_from(
            "orders",
            "p",
            &tables(&[("sales", "orders"), ("archive", "orders")]),
        )
        .expect("a bare name no longer matches a table outside public");
        assert!(
            problem.contains("'orders' is not in publication 'p'"),
            "{problem}"
        );
        assert!(
            problem.contains("sales.orders, archive.orders"),
            "{problem}"
        );
        assert!(problem.contains("schema 'public'"), "{problem}");
        let empty = source_table_missing_from("orders", "p", &[]).unwrap();
        assert!(empty.contains("carries no tables"), "{empty}");
    }

    #[test]
    fn unqualified_source_table_means_public() {
        assert!(is_target_table("orders", "public", "orders"));
        assert!(!is_target_table("orders", "public", "users"));
        // A publication can carry the same table name in several schemas, and
        // a bare name must not pull in every one of them.
        assert!(!is_target_table("orders", "sales", "orders"));
        assert!(!is_target_table("orders", "archive", "orders"));
    }

    #[test]
    fn qualified_source_table_matches_its_schema_only() {
        assert!(is_target_table("public.orders", "public", "orders"));
        assert!(!is_target_table("other.orders", "public", "orders"));
        assert!(is_target_table("sales.orders", "sales", "orders"));
        assert!(!is_target_table("sales.orders", "archive", "orders"));
    }

    #[test]
    fn quoted_source_table_matches_its_schema_only() {
        assert!(is_target_table("\"public\".\"orders\"", "public", "orders"));
        assert!(is_target_table("\"sales\".\"orders\"", "sales", "orders"));
        assert!(!is_target_table("\"other\".\"orders\"", "public", "orders"));
    }

    /// Mirrors `validate_columns`: every non-nullable Feldera column must exist
    /// (by name) in the Postgres source table.
    #[cfg(test)]
    fn missing_required<'a>(pg_columns: &[&str], feldera_required: &[&'a str]) -> Vec<&'a str> {
        let pg: BTreeSet<&str> = pg_columns.iter().copied().collect();
        feldera_required
            .iter()
            .copied()
            .filter(|c| !pg.contains(c))
            .collect()
    }

    #[test]
    fn test_required_columns_present() {
        // All required present, different order -> valid.
        assert!(missing_required(&["name", "id"], &["id", "name"]).is_empty());
        // Extra Postgres column (extra) -> still valid.
        assert!(missing_required(&["id", "name", "extra"], &["id", "name"]).is_empty());
        // No required columns (all Feldera columns nullable) -> always valid.
        assert!(missing_required(&["id"], &[]).is_empty());
        // A required column absent from Postgres -> reported missing.
        assert_eq!(missing_required(&["id"], &["id", "name"]), vec!["name"]);
        // Renamed columns (source id,name vs required c0,c1) -> both missing.
        assert_eq!(
            missing_required(&["id", "name"], &["c0", "c1"]),
            vec!["c0", "c1"]
        );
    }

    /// A destination with a live queue and a running pipeline, sharing `copy`.
    fn destination(
        engine: &dyn ConnectorTestEngine,
        copy: &Arc<CopyBarrier>,
    ) -> FelderaDestination {
        destination_with(engine, copy, MockInputConsumer::new(), false)
    }

    /// A destination sharing `consumer` with its queue, so a test can set the
    /// batch size the reader's flush obeys, and deferring its answers to etl
    /// when `defer_acks` says so.
    fn destination_with(
        engine: &dyn ConnectorTestEngine,
        copy: &Arc<CopyBarrier>,
        consumer: MockInputConsumer,
        defer_acks: bool,
    ) -> FelderaDestination {
        destination_stopping(
            engine,
            copy,
            consumer,
            defer_acks,
            &Arc::new(AtomicBool::new(false)),
        )
    }

    /// A destination that shares `stopping` with a reader shutting etl down.
    fn destination_stopping(
        engine: &dyn ConnectorTestEngine,
        copy: &Arc<CopyBarrier>,
        consumer: MockInputConsumer,
        defer_acks: bool,
        stopping: &Arc<AtomicBool>,
    ) -> FelderaDestination {
        let stream = engine
            .input_collection(&relation(), &InputOptions::default())
            .unwrap()
            .input_handle()
            .handle
            .configure_deserializer(RecordFormat::Json(JsonFlavor::Datagen))
            .unwrap();
        let (_state_tx, pipeline_state_rx) = channel(PipelineState::Running);
        FelderaDestination {
            input_stream: Arc::new(Mutex::new(stream)),
            queue: Arc::new(InputQueue::new(Box::new(consumer.clone()))),
            source_table: "public.t".to_string(),
            endpoint_name: "cdc_in".to_string(),
            feldera_required_columns: Vec::new(),
            defer_acks,
            pipeline_state_rx,
            copy: Arc::clone(copy),
            consumer: Box::new(consumer),
            stopping: Arc::clone(stopping),
            parked: Arc::new(ParkedResults::default()),
            writes_held: Arc::default(),
        }
    }

    /// One row of streamed events, serialized through the destination's own
    /// deserializer as `write_events` does, so the buffer holds a record and
    /// counts against the reader's batch size.
    fn event_buffer(
        destination: &FelderaDestination,
        id: u32,
    ) -> (
        Option<Box<dyn feldera_adapterlib::format::InputBuffer>>,
        Vec<ParseError>,
    ) {
        let mut stream = destination.input_stream.lock().unwrap();
        let json = json!({ "id": id, "b": false, "i": null, "s": "" }).to_string();
        stream.insert(json.as_bytes(), &None).unwrap();
        (stream.take_all(), Vec::new())
    }

    #[engine_test]
    pub fn a_queued_snapshot_buffer_holds_the_terminal_barrier_until_the_reader_flushes_it(
        engine: &dyn ConnectorTestEngine,
    ) {
        let copy = Arc::new(CopyBarrier::new());
        let destination = destination(engine, &copy);
        destination.push_snapshot_buffer((None, Vec::new()), jiff::Timestamp::UNIX_EPOCH);
        destination.push_snapshot_buffer((None, Vec::new()), jiff::Timestamp::UNIX_EPOCH);

        let flag = Arc::new(AtomicBool::new(false));
        assert!(
            !copy.hold_terminal(terminal(&flag)),
            "two buffers sit in the queue, so the barrier is held"
        );
        assert!(!answered(&flag));

        // The reader's flush, as the Queue handler performs it.
        let (_, _, flushed) = destination.queue.flush_with_aux();
        assert_eq!(count_snapshot_buffers(&flushed), 2);
        assert!(!copy.note_buffers_flushed(count_snapshot_buffers(&flushed)));
        assert!(
            take_acks(flushed).is_empty(),
            "the copy answers etl through the barrier, never per entry"
        );
        assert!(answered(&flag), "the flush answered etl");
        assert!(copy.note_sync_state_observed(&sync_done(3)));
        assert!(!copy.copy_open());
    }

    // -----------------------------------------------------------------------
    // Streamed write acknowledgment (#7122)
    // -----------------------------------------------------------------------
    //
    // A write is answered only once every row of it is in the circuit. These
    // drive the production destination and the queue the reader flushes, and
    // cross the two through `take_acks`, as the Queue handler does.
    //
    // To validate them, restore the architecture the fix replaced: have
    // `push_event_buffer` drop the answer into one shared list and `take_acks`
    // drain that list instead of reading the entries its flush returned. Both
    // tests then go red, the first because the opening flush answers a write
    // whose rows are still queued, the second because the answer of a write
    // that arrived mid-handler goes out with the flush that preceded it.

    #[engine_test]
    pub fn a_streamed_write_is_answered_only_when_its_last_buffer_reaches_the_circuit(
        engine: &dyn ConnectorTestEngine,
    ) {
        let copy = Arc::new(CopyBarrier::new());
        let consumer = MockInputConsumer::new();
        // One record per step, so the write spans three flushes. This is the
        // `max_batch_size` split of #7122, without depending on its default.
        consumer.set_max_batch_size(1);
        let destination = destination_with(engine, &copy, consumer, true);

        let flag = Arc::new(AtomicBool::new(false));
        for id in 0..2 {
            let buffer = event_buffer(&destination, id);
            destination.push_event_buffer(buffer, jiff::Timestamp::UNIX_EPOCH, None);
        }
        let last = event_buffer(&destination, 2);
        destination.push_event_buffer(last, jiff::Timestamp::UNIX_EPOCH, Some(terminal(&flag)));

        for flush in 1..=2 {
            let (_, _, flushed) = destination.queue.flush_with_aux();
            let taken = flushed.len();
            assert!(
                take_acks(flushed).is_empty(),
                "flush {flush} left rows of the write in the queue, so it must not \
             answer etl for it"
            );
            assert!(!answered(&flag));
            assert_eq!(
                taken, 1,
                "flush {flush} took more than its one buffer, so the batch size \
             stopped splitting the write and the test proves nothing"
            );
        }

        let (_, _, flushed) = destination.queue.flush_with_aux();
        assert_eq!(flushed.len(), 1);
        let mut acks = take_acks(flushed);
        assert_eq!(acks.len(), 1, "the last buffer carries the answer");
        acks.pop().unwrap()();
        assert!(answered(&flag), "every row of the write is in the circuit");
    }

    #[engine_test]
    pub fn a_write_that_arrives_while_the_handler_runs_is_not_answered_by_it(
        engine: &dyn ConnectorTestEngine,
    ) {
        let copy = Arc::new(CopyBarrier::new());
        let destination = destination_with(engine, &copy, MockInputConsumer::new(), true);

        let buffer = event_buffer(&destination, 0);
        destination.push_event_buffer(buffer, jiff::Timestamp::UNIX_EPOCH, None);

        // The handler's flush.
        let (_, _, flushed) = destination.queue.flush_with_aux();

        // etl hands a write over here, after the flush and before the handler
        // answers: the second race of #7122. The old handler took every stored
        // sender at this point, stamping this write with a step that holds no
        // row of it.
        let flag = Arc::new(AtomicBool::new(false));
        let buffer = event_buffer(&destination, 1);
        destination.push_event_buffer(buffer, jiff::Timestamp::UNIX_EPOCH, Some(terminal(&flag)));

        // The handler's answers, drawn from what its own flush returned.
        assert!(
            take_acks(flushed).is_empty(),
            "the write's rows are still in the queue"
        );
        assert!(!answered(&flag));

        let (_, _, flushed) = destination.queue.flush_with_aux();
        let mut acks = take_acks(flushed);
        assert_eq!(acks.len(), 1, "the flush that takes its rows answers it");
        acks.pop().unwrap()();
        assert!(answered(&flag));
    }

    /// A pause holds a write until the pipeline runs again.
    #[engine_test]
    pub fn a_pause_holds_a_write(engine: &dyn ConnectorTestEngine) {
        let (state, pipeline_state_rx) = channel(PipelineState::Paused);
        let destination = FelderaDestination {
            pipeline_state_rx,
            ..destination(engine, &Arc::new(CopyBarrier::new()))
        };
        let mut admission = std::pin::pin!(destination.wait_unpaused());
        assert_eq!(admission.as_mut().now_or_never(), None);
        state.send(PipelineState::Running).unwrap();
        assert_eq!(admission.now_or_never(), Some(Admission::Admit));
    }

    #[engine_test]
    pub fn a_write_that_starts_once_the_connector_stops_is_turned_away_without_error(
        engine: &dyn ConnectorTestEngine,
    ) {
        let copy = Arc::new(CopyBarrier::new());
        let stopping = Arc::new(AtomicBool::new(false));
        let destination =
            destination_stopping(engine, &copy, MockInputConsumer::new(), true, &stopping);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        assert_eq!(
            runtime.block_on(destination.wait_unpaused()),
            Admission::Admit
        );

        // etl may still issue a write after the stop raised the flag. Refusing
        // it would make etl record a table error; turning it away leaves etl
        // to abandon it, and nothing reaches the queue.
        stopping.store(true, Ordering::SeqCst);
        assert_eq!(
            runtime.block_on(destination.wait_unpaused()),
            Admission::Stopping
        );
        let (size, _, _) = destination.queue.flush_with_aux();
        assert_eq!(size.records, 0, "nothing reached the queue");
    }

    // -----------------------------------------------------------------------
    // Changes that the connector cannot apply
    // -----------------------------------------------------------------------
    //
    // The pipeline does not have such a change, so the connector reports a
    // non-fatal error for it.  These hand events to the production destination.

    /// The schema that etl sends for `table` of schema `public`, with the
    /// columns of [`relations::basic`].
    fn replicated_schema(table: &str) -> ReplicatedTableSchema {
        let column = |name: &str, typ, position, nullable| {
            ColumnSchema::new(name.to_string(), typ, -1, position, nullable)
        };
        ReplicatedTableSchema::all(Arc::new(TableSchema::new(
            TableId::new(1),
            TableName::new("public".to_string(), table.to_string()),
            vec![
                column("id", Type::INT8, 1, false).with_primary_key(1),
                column("b", Type::BOOL, 2, false),
                column("i", Type::INT8, 3, true),
                column("s", Type::TEXT, 4, false),
            ],
        )))
    }

    /// A complete row of the source table.
    fn full_row(id: i64) -> TableRow {
        TableRow::new(vec![
            Cell::I64(id),
            Cell::Bool(false),
            Cell::Null,
            Cell::String(String::new()),
        ])
    }

    fn insert_event(id: i64) -> Event {
        Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(0),
            tx_ordinal: 0,
            replicated_table_schema: replicated_schema("t"),
            table_row: full_row(id),
        })
    }

    fn truncate_event(table: &str) -> Event {
        Event::Truncate(TruncateEvent {
            commit_lsn: PgLsn::from(0),
            tx_ordinal: 0,
            options: 0,
            truncated_tables: vec![replicated_schema(table)],
        })
    }

    /// Each error that an endpoint reported: whether it was fatal, and its
    /// text.
    type ReportedErrors = Arc<Mutex<Vec<(bool, String)>>>;

    /// A consumer that records each error an endpoint reports.
    fn error_recorder() -> (MockInputConsumer, ReportedErrors) {
        let errors = Arc::new(Mutex::new(Vec::new()));
        let consumer = MockInputConsumer::new();
        consumer.on_error(Some(Box::new({
            let errors = errors.clone();
            move |fatal, error| errors.lock().unwrap().push((fatal, error.to_string()))
        })));
        (consumer, errors)
    }

    /// Hands `events` to `destination` as one streamed write, and says whether
    /// the destination answered etl for it.
    fn write_events(destination: &FelderaDestination, events: Vec<Event>) -> bool {
        let flag = Arc::new(AtomicBool::new(false));
        destination.queue_events(&events, terminal(&flag)).unwrap();
        answered(&flag)
    }

    /// An update whose new row lacks the unchanged TOAST columns cannot become
    /// a correct row, so the connector skips all of it and reports a non-fatal
    /// error.  The other rows of the write still reach the queue.
    #[engine_test]
    pub fn an_update_with_a_partial_row_is_skipped_with_a_non_fatal_error(
        engine: &dyn ConnectorTestEngine,
    ) {
        let copy = Arc::new(CopyBarrier::new());
        let (consumer, errors) = error_recorder();
        let destination = destination_with(engine, &copy, consumer, false);

        // The new row has every column but `s`.  The old row is complete, so
        // an update that the connector applied by halves would queue its
        // delete.
        let partial = Event::Update(UpdateEvent {
            commit_lsn: PgLsn::from(0),
            tx_ordinal: 1,
            replicated_table_schema: replicated_schema("t"),
            updated_table_row: UpdatedTableRow::Partial(PartialTableRow::new(
                4,
                TableRow::new(vec![Cell::I64(1), Cell::Bool(true), Cell::Null]),
                vec![3],
            )),
            old_table_row: Some(OldTableRow::Full(full_row(1))),
        });
        assert!(
            write_events(
                &destination,
                vec![insert_event(1), partial, insert_event(2)]
            ),
            "the destination defers no answer, so it answers the write at once"
        );

        let errors = errors.lock().unwrap().clone();
        assert!(
            matches!(&errors[..], [(false, error)]
                if error.contains("'public.t'") && error.contains("REPLICA IDENTITY FULL")),
            "{errors:?}"
        );
        let (size, _, _) = destination.queue.flush_with_aux();
        assert_eq!(size.records, 2, "only the two inserts reach the circuit");
    }

    /// The connector does not delete the rows of a truncated source table, so
    /// it reports a non-fatal error.  A TRUNCATE of another table of the
    /// publication loses nothing.
    #[engine_test]
    pub fn a_truncate_of_the_source_table_is_a_non_fatal_error(engine: &dyn ConnectorTestEngine) {
        let copy = Arc::new(CopyBarrier::new());
        let (consumer, errors) = error_recorder();
        let destination = destination_with(engine, &copy, consumer, false);

        assert!(write_events(&destination, vec![truncate_event("other")]));
        assert!(
            errors.lock().unwrap().is_empty(),
            "{:?}",
            errors.lock().unwrap()
        );

        assert!(write_events(&destination, vec![truncate_event("t")]));
        let errors = errors.lock().unwrap().clone();
        assert!(
            matches!(&errors[..], [(false, error)]
                if error.contains("TRUNCATE") && error.contains("'public.t'")),
            "{errors:?}"
        );
        let (size, _, _) = destination.queue.flush_with_aux();
        assert_eq!(size.records, 0, "a TRUNCATE queues nothing");
    }

    /// An acknowledgment that answers into a oneshot, so a test can tell an
    /// answered write from a parked one.
    #[cfg(test)]
    fn oneshot_ack() -> (Ack, tokio::sync::oneshot::Receiver<()>) {
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        (Box::new(move || tx.send(()).unwrap()), rx)
    }

    #[test]
    fn a_flush_racing_the_stop_answers_the_durable_acks_and_parks_the_rest() {
        use tokio::sync::oneshot::error::TryRecvError;

        // The checkpoint frontier stands at 5: steps below 5 are durable.
        let (_frontier_tx, frontier_rx) = tokio::sync::watch::channel(5u64);
        let watcher_rx = Mutex::new(Some(WatcherReceiver::Strict(frontier_rx)));
        let parked = ParkedResults::default();

        let (durable, mut durable_rx) = oneshot_ack();
        answer_durable_after_stop(&watcher_rx, &parked, 4, vec![durable]);
        assert!(durable_rx.try_recv().is_ok());

        // A write the frontier has not passed is parked: unanswered while the
        // connector lives, closed once it drops.
        let (pending, mut pending_rx) = oneshot_ack();
        answer_durable_after_stop(&watcher_rx, &parked, 5, vec![pending]);
        assert!(matches!(pending_rx.try_recv(), Err(TryRecvError::Empty)));
        drop(parked);
        assert!(matches!(pending_rx.try_recv(), Err(TryRecvError::Closed)));
    }

    #[test]
    fn the_completion_watcher_answers_the_durable_acks_and_parks_the_rest_on_stop() {
        use tokio::sync::oneshot::error::TryRecvError;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (_frontier_tx, frontier_rx) = tokio::sync::watch::channel(5u64);
        let (pending_tx, pending_rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let parked = Arc::new(ParkedResults::default());
        let (durable, mut durable_rx) = oneshot_ack();
        let (pending, mut pending_ack_rx) = oneshot_ack();

        pending_tx
            .send(HeldAcks {
                flush_step: 4,
                acks: vec![durable],
            })
            .unwrap();
        pending_tx
            .send(HeldAcks {
                flush_step: 9,
                acks: vec![pending],
            })
            .unwrap();
        shutdown_tx.send(()).unwrap();

        runtime.block_on(completion_watcher_task(
            WatcherReceiver::Strict(frontier_rx),
            pending_rx,
            shutdown_rx,
            Arc::clone(&parked),
            "test".to_string(),
        ));

        assert!(durable_rx.try_recv().is_ok());
        assert!(matches!(
            pending_ack_rx.try_recv(),
            Err(TryRecvError::Empty)
        ));
        drop(parked);
        assert!(matches!(
            pending_ack_rx.try_recv(),
            Err(TryRecvError::Closed)
        ));
    }

    #[test]
    fn a_parked_result_keeps_its_sender_alive_until_the_connector_drops() {
        use tokio::sync::oneshot::error::TryRecvError;

        let parked = ParkedResults::default();
        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();
        parked.park(tx);

        // etl sees a parked result as a write still pending, never as an
        // error: the sender lives on, unanswered.
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));

        drop(parked);
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Closed)));
    }

    #[engine_test]
    pub fn a_queued_snapshot_buffer_stays_charged_to_the_copy_barrier_until_flushed(
        engine: &dyn ConnectorTestEngine,
    ) {
        let copy = Arc::new(CopyBarrier::new());
        let destination = destination_stopping(
            engine,
            &copy,
            MockInputConsumer::new(),
            true,
            &Arc::new(AtomicBool::new(false)),
        );

        let buffer = event_buffer(&destination, 0);
        destination.push_snapshot_buffer(buffer, jiff::Timestamp::UNIX_EPOCH);

        // The reader flushes the buffer, and the barrier counts it, which is
        // what lets a terminal barrier be answered afterwards.
        let (_, _, flushed) = destination.queue.flush_with_aux();
        assert_eq!(count_snapshot_buffers(&flushed), 1);
        copy.note_buffers_flushed(count_snapshot_buffers(&flushed));

        let flag = Arc::new(AtomicBool::new(false));
        assert!(
            copy.hold_terminal(terminal(&flag)),
            "no snapshot buffer is left pending, so a terminal barrier answers at once"
        );
        assert!(answered(&flag));
    }

    #[test]
    fn a_stop_answers_the_writes_the_frontier_has_already_passed() {
        let (durable, waiting_still, in_channel) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        let mut pending = vec![held(3, &durable), held(9, &waiting_still)];
        // An answer the reader sent but the watcher had not yet received is as
        // durable as one already waiting.
        let (tx, mut rx) = mpsc::unbounded_channel();
        tx.send(held(4, &in_channel)).unwrap();

        answer_durable_on_stop(&mut pending, &mut rx, 5);

        assert!(answered(&durable), "step 3 is durable at frontier 5");
        assert!(answered(&in_channel), "step 4 is durable at frontier 5");
        assert!(
            !answered(&waiting_still),
            "step 9 is not durable, so this write must fail rather than be answered"
        );
        assert_eq!(
            pending.len(),
            1,
            "only the write that is not durable is left"
        );
    }

    #[test]
    fn every_way_a_streamed_write_can_end_is_accounted_for() {
        // (buffers already queued, rows still held back, a step to wait on).
        let expected = [
            ((0, false, false), WriteEnding::AnswerUnqueued),
            ((0, false, true), WriteEnding::AnswerUnqueued),
            ((0, true, false), WriteEnding::QueueTailAndAnswer),
            ((0, true, true), WriteEnding::QueueClosingAck),
            ((2, false, false), WriteEnding::AnswerUnqueued),
            // The write's rows landed exactly on the 2 MiB mark, so the closing
            // entry carries none. It must still be queued, or the answer would
            // ride whichever flush ran next instead of the one holding its
            // rows, which is #7122.
            ((2, false, true), WriteEnding::QueueClosingAck),
            ((2, true, false), WriteEnding::QueueTailAndAnswer),
            ((2, true, true), WriteEnding::QueueClosingAck),
        ];
        for ((queued, tail_rows, defer_acks), ending) in expected {
            assert_eq!(
                write_ending(queued, tail_rows, defer_acks),
                ending,
                "queued={queued} tail_rows={tail_rows} defer_acks={defer_acks}"
            );
        }
    }

    #[test]
    fn an_answer_waits_for_the_frontier_to_pass_the_step_that_holds_its_rows() {
        let (early, late) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        let mut waiting = vec![held(3, &early), held(5, &late)];

        // A frontier of n means steps 0..n-1 are durable, so a write flushed
        // during step n waits for n + 1.
        fire_completed(&mut waiting, 3);
        assert!(!answered(&early), "step 3 is not durable yet");
        fire_completed(&mut waiting, 4);
        assert!(answered(&early));
        assert!(!answered(&late));
        fire_completed(&mut waiting, 5);
        assert!(!answered(&late), "step 5 is not durable yet");
        fire_completed(&mut waiting, 6);
        assert!(answered(&late));
        assert!(waiting.is_empty());
    }

    #[test]
    fn a_stalled_table_is_fatal_only_before_etl_takes_it_up() {
        // Unresolved or still `init`: etl never picked the table up.
        assert_eq!(stall_verdict(None), StallVerdict::NeverPickedUp);
        assert_eq!(
            stall_verdict(Some(&TableState::Init)),
            StallVerdict::NeverPickedUp
        );
        // Inside the copy, etl may be waiting on the source for as long as a
        // transaction runs there; that must not fail the pipeline.
        assert_eq!(
            stall_verdict(Some(&TableState::DataSync)),
            StallVerdict::WaitingOnSource
        );
        assert_eq!(
            stall_verdict(Some(&TableState::FinishedCopy)),
            StallVerdict::WaitingOnSource
        );
    }

    /// An etl table error as the store hands it back.
    #[cfg(test)]
    fn errored(reason: &str, retry_policy: TableRetryPolicy) -> TableState {
        TableState::Errored {
            reason: reason.to_string(),
            solution: None,
            retry_policy,
            source_err: etl_error!(ErrorKind::DestinationError, "test fixture"),
        }
    }

    /// A table that etl retries on a timer makes the connector unhealthy, and
    /// the description names it.  An error that does not clear on its own is
    /// for the monitor to report as fatal, so it is not in the description.
    #[test]
    fn timed_retries_describe_only_the_tables_that_etl_retries() {
        let timed = || {
            errored(
                "connection refused",
                TableRetryPolicy::TimedRetry {
                    next_retry: DateTime::UNIX_EPOCH,
                },
            )
        };
        assert_eq!(timed_retries(&BTreeMap::new()), None);
        assert_eq!(
            timed_retries(&BTreeMap::from([
                (TableId::new(1), TableState::DataSync),
                (
                    TableId::new(2),
                    errored("schema change", TableRetryPolicy::ManualRetry)
                ),
            ])),
            None
        );
        let description = timed_retries(&BTreeMap::from([
            (TableId::new(1), timed()),
            (
                TableId::new(2),
                errored("schema change", TableRetryPolicy::ManualRetry),
            ),
            (TableId::new(3), timed()),
        ]))
        .expect("etl retries two tables");
        assert!(
            description.contains("table 1: connection refused")
                && description.contains("table 3: connection refused")
                && !description.contains("schema change"),
            "{description}"
        );
    }

    /// A retry or a stall makes the connector unhealthy, and the end of it
    /// makes the connector healthy again.  The monitor polls twice a second,
    /// so it publishes the health only when it changes.
    #[test]
    fn the_monitor_publishes_the_health_only_when_it_changes() {
        let consumer = MockInputConsumer::new();
        let mut health = PublishedHealth::default();
        for description in [
            None,
            Some("etl waits on the source"),
            Some("etl waits on the source"),
            Some("etl retries table 1"),
            None,
            None,
        ] {
            health.publish(&consumer, description.map(str::to_string));
        }
        let published: Vec<_> = consumer
            .state()
            .health
            .iter()
            .map(|health| health.description.clone())
            .collect();
        assert_eq!(
            published,
            [
                Some("etl waits on the source".to_string()),
                Some("etl retries table 1".to_string()),
                None,
            ]
        );
        assert!(matches!(
            consumer.state().health.last().unwrap().status,
            ConnectorHealthStatus::Healthy
        ));
    }

    #[test]
    fn startup_rolls_back_only_what_a_restart_makes_moot() {
        // An older connector's stop left this behind; see `LEGACY_STOP_ERRORS`.
        let shutdown = errored(LEGACY_STOP_ERRORS[0], TableRetryPolicy::ManualRetry);
        assert_eq!(
            reconcile_decision(&shutdown, false, ResumedCopy::NoCheckpoint),
            Reconcile::RollBack
        );
        let timed = errored(
            "connection refused",
            TableRetryPolicy::TimedRetry {
                next_retry: DateTime::UNIX_EPOCH,
            },
        );
        assert_eq!(
            reconcile_decision(&timed, false, ResumedCopy::NoCheckpoint),
            Reconcile::RollBack
        );
        // An error only etl or the user can clear stays put; the monitor
        // reports it once the pipeline runs.
        let manual = errored("unsupported schema change", TableRetryPolicy::ManualRetry);
        assert_eq!(
            reconcile_decision(&manual, true, ResumedCopy::NoCheckpoint),
            Reconcile::CopyOutstanding
        );
        for state in [
            TableState::Init,
            TableState::DataSync,
            TableState::FinishedCopy,
        ] {
            assert_eq!(
                reconcile_decision(&state, true, ResumedCopy::NoCheckpoint),
                Reconcile::CopyOutstanding,
                "{state:?}"
            );
        }
        assert_eq!(
            reconcile_decision(&TableState::Ready, true, ResumedCopy::NoCheckpoint),
            Reconcile::RedoCopy
        );
        assert_eq!(
            reconcile_decision(&TableState::Ready, false, ResumedCopy::NoCheckpoint),
            Reconcile::SyncCompleted
        );
    }

    #[test]
    fn a_copy_completed_after_the_checkpoint_is_read_again() {
        // The checkpoint recorded the copy etl holds: nothing to do.
        assert_eq!(
            reconcile_decision(&sync_done(200), false, ResumedCopy::CheckpointAt(200)),
            Reconcile::SyncCompleted
        );
        // etl completed a newer copy than the one the checkpoint knows.
        assert_eq!(
            reconcile_decision(&sync_done(200), false, ResumedCopy::CheckpointAt(100)),
            Reconcile::RedoNewerCopy
        );
        // A checkpoint written before the connector recorded copy positions
        // predates every copy etl completed.
        assert_eq!(
            reconcile_decision(&sync_done(200), false, ResumedCopy::CheckpointWithoutLsn),
            Reconcile::RedoNewerCopy
        );
        // A start with no checkpoint has nothing for the copy to be newer
        // than. Under fault tolerance `redo_snapshot` reads the table again
        // because the circuit starts empty; without it the connector streams
        // from the slot and leaves the table's earlier rows out of Feldera,
        // which is what the connector documents. Reading the table again here
        // would repeat every row of it on every restart of such a pipeline.
        assert_eq!(
            reconcile_decision(&sync_done(200), false, ResumedCopy::NoCheckpoint),
            Reconcile::SyncCompleted
        );
        assert_eq!(
            reconcile_decision(&sync_done(200), true, ResumedCopy::NoCheckpoint),
            Reconcile::RedoCopy
        );
        // `Ready` implies a later checkpoint that holds the copy.
        assert_eq!(
            reconcile_decision(&TableState::Ready, false, ResumedCopy::CheckpointAt(100)),
            Reconcile::SyncCompleted
        );
        // No checkpoint at all under fault tolerance outranks the LSN check.
        assert_eq!(
            reconcile_decision(&sync_done(200), true, ResumedCopy::CheckpointAt(200)),
            Reconcile::RedoCopy
        );
    }

    #[test]
    fn a_recreated_table_resolves_to_the_id_etl_replicates_now() {
        let (old, new) = (TableId(10), TableId(20));
        assert_eq!(current_table_id(vec![]), None);
        assert_eq!(current_table_id(vec![(old, false), (new, true)]), Some(new));
        // etl keeps state only for the table it replicates, even when that
        // is the older id.
        assert_eq!(current_table_id(vec![(new, false), (old, true)]), Some(old));
        // No state anywhere: the newest id, which etl is about to copy.
        assert_eq!(
            current_table_id(vec![(new, false), (old, false), (old, false)]),
            Some(new)
        );
    }

    #[test]
    fn a_table_waiting_its_turn_is_not_a_stall() {
        let (target, other) = (TableId(1), TableId(2));
        let states = |v: Vec<(TableId, TableState)>| -> BTreeMap<TableId, TableState> {
            v.into_iter().collect()
        };
        // Only the source table, still `init`: etl has nothing else to do.
        assert!(!nothing_to_report(
            PipelineState::Running,
            &states(vec![(target, TableState::Init)]),
            Some(target)
        ));
        // Another table still to copy: the source table waits its turn.
        assert!(nothing_to_report(
            PipelineState::Running,
            &states(vec![
                (target, TableState::Init),
                (other, TableState::DataSync)
            ]),
            Some(target)
        ));
        // An errored other table does not excuse the stall.
        assert!(!nothing_to_report(
            PipelineState::Running,
            &states(vec![
                (target, TableState::Init),
                (other, errored("boom", TableRetryPolicy::ManualRetry)),
            ]),
            Some(target)
        ));
        // A completed sync is meant to be quiet; a paused pipeline holds
        // everything where it stands.
        assert!(nothing_to_report(
            PipelineState::Running,
            &states(vec![(target, TableState::Ready)]),
            Some(target)
        ));
        assert!(nothing_to_report(
            PipelineState::Paused,
            &states(vec![(target, TableState::Init)]),
            Some(target)
        ));
    }

    #[test]
    fn a_flush_alone_moves_the_progress_clock() {
        let copy = CopyBarrier::new();
        let progress = |copy: &CopyBarrier| TableProgress {
            table_id: None,
            state: None,
            snapshot_buffers_queued: copy.snapshot_buffers_queued(),
            snapshot_buffers_flushed: copy.snapshot_buffers_flushed(),
        };
        copy.note_buffer_queued();
        let terminal_held = progress(&copy);
        // etl has handed over its last batch: nothing more is queued, and the
        // circuit drains what is. That must not read as a stall.
        copy.note_buffers_flushed(1);
        assert_ne!(terminal_held, progress(&copy));
    }

    #[test]
    fn the_reader_reports_a_barrier_while_the_copy_is_open() {
        assert!(matches!(resume_for(true, 7, Some(9)), Resume::Barrier));
        match resume_for(false, 7, Some(9)) {
            Resume::Seek { seek } => {
                assert_eq!(seek, json!({ "pipeline_id": 7, "copy_sync_lsn": 9 }))
            }
            _ => panic!("a finished copy resumes from a seek"),
        }
        match resume_for(false, 7, None) {
            Resume::Seek { seek } => {
                assert_eq!(seek, json!({ "pipeline_id": 7, "copy_sync_lsn": null }))
            }
            _ => panic!("a finished copy resumes from a seek"),
        }
    }

    #[test]
    fn the_monitor_records_only_growing_sync_lsns() {
        let barrier = CopyBarrier::new();
        assert_eq!(barrier.sync_done_lsn(), None);
        barrier.note_sync_done_lsn(300);
        barrier.note_sync_done_lsn(200);
        assert_eq!(barrier.sync_done_lsn(), Some(300));
    }

    /// A consumer that reports completed steps but never says which step it is
    /// feeding.
    ///
    /// The controller returns `Some` from both `completion_watcher` and
    /// `current_step`. This one stands for a future consumer that offers the
    /// first and forgets the second, the shape
    /// [`PostgresCdcInputInner::acknowledge_after_step`] refuses to
    /// acknowledge against (#7122).
    #[cfg_attr(not(test), allow(dead_code))]
    #[derive(Clone)]
    struct StepBlindConsumer {
        mock: MockInputConsumer,
        /// Keeps the completion channel open for the receivers handed out.
        completions: Arc<Sender<Completion>>,
        /// The last error the endpoint reported: whether it was fatal, and its
        /// text. Recorded here rather than delegated, because the mock panics
        /// on an error no callback claims.
        error: Arc<Mutex<Option<(bool, String)>>>,
    }

    impl StepBlindConsumer {
        #[cfg_attr(not(test), allow(dead_code))]
        fn new() -> Self {
            let (completions, _rx) = channel(Completion::default());
            Self {
                mock: MockInputConsumer::new(),
                completions: Arc::new(completions),
                error: Arc::new(Mutex::new(None)),
            }
        }

        #[cfg_attr(not(test), allow(dead_code))]
        fn reported_error(&self) -> Option<(bool, String)> {
            self.error.lock().unwrap().clone()
        }
    }

    impl InputConsumer for StepBlindConsumer {
        fn max_batch_size(&self) -> usize {
            self.mock.max_batch_size()
        }

        fn pipeline_fault_tolerance(&self) -> Option<FtModel> {
            self.mock.pipeline_fault_tolerance()
        }

        fn parse_errors(&self, errors: Vec<ParseError>) {
            self.mock.parse_errors(errors)
        }

        fn buffered(&self, amt: BufferSize) {
            self.mock.buffered(amt)
        }

        fn replayed(&self, amt: BufferSize, hash: u64) {
            self.mock.replayed(amt, hash)
        }

        fn extended(&self, amt: BufferSize, resume: Option<Resume>, watermarks: Vec<Watermark>) {
            self.mock.extended(amt, resume, watermarks)
        }

        fn eoi(&self) {
            self.mock.eoi()
        }

        fn request_step(&self) {
            self.mock.request_step()
        }

        fn start_transaction(&self, label: Option<&str>) {
            self.mock.start_transaction(label)
        }

        fn commit_transaction(&self) {
            self.mock.commit_transaction()
        }

        fn update_connector_health(&self, health: ConnectorHealth) {
            self.mock.update_connector_health(health)
        }

        /// Step completion is tracked, so the connector may defer its answers.
        fn completion_watcher(&self) -> Option<Receiver<Completion>> {
            Some(self.completions.subscribe())
        }

        fn error(&self, fatal: bool, error: AnyError, _tag: Option<&'static str>) {
            *self.error.lock().unwrap() = Some((fatal, error.to_string()));
        }

        // `current_step` keeps the trait default, `None`: this consumer never
        // says which step it feeds, which is what the tests below exercise.
    }

    /// The configuration the reader needs to exist. Construction opens no
    /// connection, so the URI only has to parse.
    #[cfg(test)]
    fn cdc_config() -> PostgresCdcReaderConfig {
        PostgresCdcReaderConfig {
            uri: "postgres://user@localhost:5432/db".to_string(),
            publication: "pub".to_string(),
            source_table: "public.t".to_string(),
            run_source_migrations: true,
            tls: PostgresTlsConfig::default(),
            batch: PostgresCdcBatchConfig::default(),
            memory_backpressure: PostgresCdcMemoryBackpressureConfig::default(),
        }
    }

    #[test]
    fn a_uri_that_does_not_parse_fails_the_endpoint_at_creation() {
        let mut config = cdc_config();
        config.uri = "postgres://localhost:5432/db".to_string();
        let error =
            PostgresCdcInputEndpoint::new("cdc_in", &config, Box::new(MockInputConsumer::new()))
                .err()
                .expect("a URI without a username does not reach the reader");
        let message = error.to_string();
        assert!(message.contains("missing username in URI"), "{message}");
    }

    #[test]
    fn a_pipeline_that_hides_the_step_it_feeds_fails_the_endpoint() {
        let consumer = StepBlindConsumer::new();
        let inner = PostgresCdcInputInner::new("cdc_in", cdc_config(), Box::new(consumer.clone()));

        let flag = Arc::new(AtomicBool::new(false));
        assert!(
            !inner.acknowledge_after_step(vec![terminal(&flag)]),
            "the connector must stop after the fatal error"
        );
        assert!(
            inner.failed.is_cancelled(),
            "nothing would stop the connector"
        );

        let (fatal, message) = consumer
            .reported_error()
            .expect("the connector cannot tell which step holds the rows, so it must fail");
        assert!(fatal, "the connector cannot go on acknowledging blindly");
        assert!(
            message.contains("not the step it is feeding"),
            "the error names what the pipeline withheld: {message}"
        );
        assert!(
            !answered(&flag),
            "answering etl here would report rows as stored against a step that may not \
             hold them (#7122)"
        );
    }

    #[test]
    fn a_pipeline_that_tracks_no_steps_is_answered_by_the_flush() {
        let inner =
            PostgresCdcInputInner::new("cdc_in", cdc_config(), Box::new(MockInputConsumer::new()));

        let flag = Arc::new(AtomicBool::new(false));
        assert!(inner.acknowledge_after_step(vec![terminal(&flag)]));

        assert!(
            answered(&flag),
            "nothing tracks steps, so no step is worth waiting for and the flush answers \
             etl itself"
        );
    }

    /// A consumer that reports completed steps and names the step it is feeding,
    /// standing for a correct controller. The completion frontier is controlled
    /// by the `Sender<Completion>` it holds, so a test can put it ahead of or
    /// behind the step the consumer feeds.
    #[cfg_attr(not(test), allow(dead_code))]
    #[derive(Clone)]
    struct StepAwareConsumer {
        mock: MockInputConsumer,
        /// Keeps the completion channel open and controls the frontier.
        completions: Arc<Sender<Completion>>,
        /// The step `current_step` reports, the step the flush feeds.
        step: Step,
    }

    impl StepAwareConsumer {
        #[cfg_attr(not(test), allow(dead_code))]
        fn new(step: Step, frontier: Step) -> Self {
            let (completions, _rx) = channel(Completion {
                total_completed_steps: frontier,
            });
            Self {
                mock: MockInputConsumer::new(),
                completions: Arc::new(completions),
                step,
            }
        }
    }

    impl InputConsumer for StepAwareConsumer {
        fn max_batch_size(&self) -> usize {
            self.mock.max_batch_size()
        }

        fn pipeline_fault_tolerance(&self) -> Option<FtModel> {
            self.mock.pipeline_fault_tolerance()
        }

        fn parse_errors(&self, errors: Vec<ParseError>) {
            self.mock.parse_errors(errors)
        }

        fn buffered(&self, amt: BufferSize) {
            self.mock.buffered(amt)
        }

        fn replayed(&self, amt: BufferSize, hash: u64) {
            self.mock.replayed(amt, hash)
        }

        fn extended(&self, amt: BufferSize, resume: Option<Resume>, watermarks: Vec<Watermark>) {
            self.mock.extended(amt, resume, watermarks)
        }

        fn eoi(&self) {
            self.mock.eoi()
        }

        fn request_step(&self) {
            self.mock.request_step()
        }

        fn start_transaction(&self, label: Option<&str>) {
            self.mock.start_transaction(label)
        }

        fn commit_transaction(&self) {
            self.mock.commit_transaction()
        }

        fn update_connector_health(&self, health: ConnectorHealth) {
            self.mock.update_connector_health(health)
        }

        fn completion_watcher(&self) -> Option<Receiver<Completion>> {
            Some(self.completions.subscribe())
        }

        fn current_step(&self) -> Option<Step> {
            Some(self.step)
        }

        fn error(&self, fatal: bool, error: AnyError, tag: Option<&'static str>) {
            self.mock.error(fatal, error, tag)
        }
    }

    #[test]
    fn a_flush_that_races_the_watcher_stop_answers_the_durable_writes() {
        // The frontier is past the step the consumer feeds, so the write is
        // durable.
        let inner = PostgresCdcInputInner::new(
            "cdc_in",
            cdc_config(),
            Box::new(StepAwareConsumer::new(3, 5)),
        );

        // Close the completion channel as the watcher does when it stops, so the
        // next send is refused and the reader must answer on its own.
        inner
            .completion_task_rx
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .close();

        let flag = Arc::new(AtomicBool::new(false));
        assert!(inner.acknowledge_after_step(vec![terminal(&flag)]));

        assert!(
            answered(&flag),
            "the frontier has passed the step the flush fed, so the write is durable and the \
             stop must answer it rather than cost etl a re-read of the source table"
        );
    }

    #[test]
    fn a_flush_that_races_the_watcher_stop_drops_the_writes_it_has_not_reached() {
        // The frontier has not reached the step the consumer feeds.
        let inner = PostgresCdcInputInner::new(
            "cdc_in",
            cdc_config(),
            Box::new(StepAwareConsumer::new(7, 5)),
        );

        inner
            .completion_task_rx
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .close();

        let flag = Arc::new(AtomicBool::new(false));
        assert!(inner.acknowledge_after_step(vec![terminal(&flag)]));

        assert!(
            !answered(&flag),
            "the frontier has not passed the step the flush fed, so the write is not durable and \
             its answer drops, which etl records as a re-read on the next start"
        );
    }

    #[test]
    fn test_batch_config_from_maps_all_fields() {
        let config = PostgresCdcBatchConfig {
            max_fill_ms: 5_000,
            memory_budget_ratio: 0.3,
            max_size: ConfigSize::from_bytes(1024),
        };

        let etl_config = batch_config_from(&config);

        assert_eq!(etl_config.max_fill_ms, 5_000);
        assert_eq!(etl_config.memory_budget_ratio, 0.3);
        assert_eq!(etl_config.max_bytes, 1024);
    }

    #[test]
    fn test_batch_config_from_default_matches_connector_default() {
        let etl_config = batch_config_from(&PostgresCdcBatchConfig::default());

        assert_eq!(etl_config.max_fill_ms, BatchConfig::default().max_fill_ms);
        assert_eq!(
            etl_config.memory_budget_ratio,
            BatchConfig::default().memory_budget_ratio
        );
        assert_eq!(etl_config.max_bytes, BatchConfig::default().max_bytes);
    }

    #[test]
    fn test_memory_backpressure_config_from_maps_all_fields() {
        let config = PostgresCdcMemoryBackpressureConfig {
            activate_threshold: 0.6,
            resume_threshold: 0.4,
        };

        let etl_config = memory_backpressure_config_from(&config);

        assert_eq!(etl_config.activate_threshold, 0.6);
        assert_eq!(etl_config.resume_threshold, 0.4);
    }

    #[test]
    fn test_memory_backpressure_config_from_default_matches_connector_default() {
        let etl_config =
            memory_backpressure_config_from(&PostgresCdcMemoryBackpressureConfig::default());

        assert_eq!(
            etl_config.activate_threshold,
            MemoryBackpressureConfig::default().activate_threshold
        );
        assert_eq!(
            etl_config.resume_threshold,
            MemoryBackpressureConfig::default().resume_threshold
        );
    }
}
