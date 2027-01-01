//! Postgres CDC crash and restart scenarios.
//!
//! Each test drives the connector through the full `Controller` with fault
//! tolerance enabled and checks what the connector claims across a stop and
//! a restart: at-least-once delivery with the replication slot never advancing
//! past a Feldera checkpoint, and the slot reuse, state location, and table
//! filtering that delivery rests on. A test that exercises a reported issue
//! names it.
//!
//! The tests assert the desired behavior. A failing test points at a
//! regression or an open issue, not at a broken test.
//! `test_etl_state_lives_in_source_database` is the exception: it pins the
//! current behavior discussed in #6122 so a change there is noticed.
//!
//! Requirements, same as [`super::cdc_tests`]: `POSTGRES_URL` pointing at a
//! server with `wal_level=logical`, a user with `REPLICATION` privilege, and
//! the `with-postgres-cdc` feature.
//!
//! Keep the test circuit checkpointable: a checkpoint that fails inside DBSP
//! hangs `Controller::checkpoint()` instead of returning an error (#7075).
//!
//! Run with:
//!
//! ```text
//! POSTGRES_URL=postgres://postgres:postgres@localhost:5435/postgres \
//!   cargo test -p dbsp_connectors --features with-postgres-cdc \
//!   cdc_scenarios -- --ignored --test-threads=1 --nocapture
//! ```

use crate::{
    Controller,
    integrated::postgres::test::{
        FaultyPooler, PoolerFault,
        cdc_tests::{
            CdcTestTable, CircuitShape, cdc_all_types_relation, cdc_ft_test_circuit_for,
            cdc_relation, etl_table_states, is_sync_completed, pipeline_slots, read_output_json,
            wait_for_etl_sync_completed, wait_for_etl_sync_completed_on,
        },
        pg::pg_connect,
        unique_pg_name, wait_without_error,
    },
    test::{engine_test, pipeline::PipelineTestEngine, postgres::postgres_url},
};
use crossbeam::channel::{Receiver, Sender, bounded, unbounded};
use feldera_adapterlib::test::wait;
use feldera_types::{
    program_schema::Relation,
    suspend::{SuspendError, TemporarySuspendError},
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    io::{Read, Seek, SeekFrom},
    path::Path,
    sync::{Mutex, atomic::Ordering},
};
use tempfile::{NamedTempFile, TempDir};

/// One pipeline run: a controller plus its error channel and output file.
struct Run {
    controller: Controller,
    errors: Receiver<String>,
    output: NamedTempFile,
    /// Ids parsed from `output` so far, and the file offset after the last
    /// complete line.
    tail: Mutex<OutputTail>,
    /// Connection URL of the source database.
    pg_url: String,
    /// The id of the connector's etl pipeline.
    pipeline_id: u64,
}

/// Output of a finished run.
struct Stopped {
    inserted: Vec<i64>,
    deleted: Vec<i64>,
    output: NamedTempFile,
}

/// Incremental reader for the JSON-lines output file. Wait predicates poll
/// every 10 ms, and scenario 2 writes one line per snapshot row per run, so
/// re-parsing the whole file per poll would dominate the test's wall clock.
#[derive(Default)]
struct OutputTail {
    offset: u64,
    inserted: Vec<i64>,
    deleted: Vec<i64>,
}

impl OutputTail {
    /// Parse the lines appended since the last call. A trailing partial line
    /// is left for the next call.
    fn refresh(&mut self, path: &Path) {
        let mut file = std::fs::File::open(path).unwrap();
        file.seek(SeekFrom::Start(self.offset)).unwrap();
        let mut buf = String::new();
        file.read_to_string(&mut buf).unwrap();
        let Some(complete) = buf.rfind('\n') else {
            return;
        };
        for line in buf[..=complete].lines().filter(|l| !l.is_empty()) {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            let id_of = |op: &str| row.get(op)?.get("id")?.as_i64();
            if let Some(id) = id_of("insert") {
                self.inserted.push(id);
            }
            if let Some(id) = id_of("delete") {
                self.deleted.push(id);
            }
        }
        self.offset += (complete + 1) as u64;
    }
}

impl Run {
    /// Start a fault-tolerant CDC pipeline on `storage`. Checkpoints only
    /// happen when the test asks for them (interval set to one hour).
    fn start(engine: &dyn PipelineTestEngine, table: &CdcTestTable, storage: &Path) -> Self {
        Self::start_shaped(engine, table, storage, CircuitShape::default())
    }

    /// Like [`Run::start`], on a circuit of the given `shape`.
    fn start_shaped(
        engine: &dyn PipelineTestEngine,
        table: &CdcTestTable,
        storage: &Path,
        shape: CircuitShape,
    ) -> Self {
        Self::start_with(engine, table, storage, &cdc_relation(), shape)
    }

    /// Like [`Run::start_shaped`], for a table with the schema `relation`.
    fn start_with(
        engine: &dyn PipelineTestEngine,
        table: &CdcTestTable,
        storage: &Path,
        relation: &Relation,
        shape: CircuitShape,
    ) -> Self {
        let output = NamedTempFile::new().unwrap();
        let (controller, errors) = cdc_ft_test_circuit_for(
            engine,
            &table.url,
            &table.publication_name,
            &table.qualified_name(),
            storage,
            output.path(),
            relation,
            shape,
        );
        controller.start();
        Run {
            controller,
            errors,
            output,
            tail: Mutex::new(OutputTail::default()),
            pg_url: table.url.clone(),
            pipeline_id: table.pipeline_id(),
        }
    }

    /// Ids of all inserts written to the output so far.
    fn inserted_ids(&self) -> Vec<i64> {
        let mut tail = self.tail.lock().unwrap();
        tail.refresh(self.output.path());
        tail.inserted.clone()
    }

    /// Records the circuit has taken from the CDC connector so far. This is
    /// the counter a checkpoint reports as `circuit_input_records`, so a
    /// prefix measured here and a checkpoint's total are comparable.
    fn circuit_input_records(&self) -> u64 {
        let status = self.controller.status();
        let inputs = status.input_status();
        let endpoint = inputs
            .values()
            .find(|e| e.endpoint_name == "cdc_in")
            .expect("no input status for endpoint cdc_in");
        endpoint
            .metrics
            .circuit_input_records
            .load(Ordering::Relaxed)
    }

    /// Records of the CDC connector that wait for a step.
    fn buffered_records(&self) -> u64 {
        let cdc_in = self.controller.input_endpoint_id_by_name("cdc_in").unwrap();
        self.controller
            .status()
            .num_input_endpoint_buffered_records(&cdc_in)
    }

    /// Request a checkpoint. When it is written, the channel gives the number
    /// of the connector's records that it holds.
    fn start_checkpoint(&self) -> Receiver<Result<u64, String>> {
        let (done, checkpoint) = unbounded();
        self.controller.start_checkpoint(Box::new(move |result| {
            let records = result
                .map(|checkpoint| checkpoint.input_statistics["cdc_in"].circuit_input_records)
                .map_err(|error| error.to_string());
            let _ = done.send(records);
        }));
        checkpoint
    }

    /// Request steps, which nothing else does in a circuit with
    /// [`CircuitShape::is_stepped_by_test`], until `is_done` for `what`.
    fn step_until(&self, what: &str, mut is_done: impl FnMut() -> bool) {
        wait_without_error(what, &self.errors, || {
            let is_done = is_done();
            if !is_done {
                self.controller.request_step();
            }
            is_done
        });
    }

    fn insert_count(&self) -> usize {
        let mut tail = self.tail.lock().unwrap();
        tail.refresh(self.output.path());
        tail.inserted.len()
    }

    fn delete_count(&self) -> usize {
        let mut tail = self.tail.lock().unwrap();
        tail.refresh(self.output.path());
        tail.deleted.len()
    }

    /// Wait until the output holds at least `inserts` inserts and `deletes`
    /// deletes. Panics on a connector error.
    fn wait_for_changes(&self, inserts: usize, deletes: usize, what: &str) {
        wait_without_error(what, &self.errors, || {
            self.insert_count() >= inserts && self.delete_count() >= deletes
        });
    }

    /// Wait until the output holds at least `n` inserts. Panics on a
    /// connector error.
    fn wait_for_inserts(&self, n: usize, what: &str) {
        self.wait_for_changes(n, 0, what);
    }

    /// Wait until the output holds row `id`, which the test inserted once this
    /// run had completed the table sync. Every other row of the run has then
    /// arrived: a copy ends before that, and the slot delivers the changes in
    /// the order of their commits.
    fn wait_for_last_row(&self, id: i64) {
        wait_without_error(&format!("the last row {id}"), &self.errors, || {
            self.inserted_ids().contains(&id)
        });
    }

    /// Stop the pipeline without checkpointing, as a crash would. Returns
    /// the output, read only after the controller has stopped so the file
    /// sink has flushed all it was going to write.
    fn stop(self) -> Stopped {
        let Run {
            controller,
            output,
            tail,
            pg_url,
            pipeline_id,
            ..
        } = self;
        controller.stop().unwrap();
        // The next run can only reattach to the replication slots once the
        // walsender of this run has released them. At least the apply slot
        // must be there: an empty match would make this barrier a no-op.
        let mut client = pg_connect(&pg_url, &None);
        let mut slots = Vec::new();
        wait(
            &format!("the replication slots of pipeline {pipeline_id} to be released"),
            || {
                slots = pipeline_slots(&mut client, pipeline_id);
                !slots.is_empty() && slots.iter().all(|(_, active_pid)| active_pid.is_none())
            },
        )
        .unwrap_or_else(|timeout| {
            assert!(
                !slots.is_empty(),
                "pipeline {pipeline_id} created no replication slot, so this run copied \
                 nothing and its stop says nothing about slot release"
            );
            panic!("{timeout}; slots: {slots:?}")
        });
        let mut tail = tail.into_inner().unwrap();
        tail.refresh(output.path());
        Stopped {
            inserted: tail.inserted,
            deleted: tail.deleted,
            output,
        }
    }
}

/// Count how many times each id was inserted across `runs`.
fn insert_histogram(ids: impl IntoIterator<Item = i64>) -> BTreeMap<i64, usize> {
    let mut h = BTreeMap::new();
    for id in ids {
        *h.entry(id).or_insert(0) += 1;
    }
    h
}

/// Assert that `ids` holds each of `1..=n` exactly once. Reports both missing
/// ids (data loss) and repeated ids (duplicates) in one message.
fn assert_exactly_once(ids: &[i64], n: i64, what: &str) {
    let h = insert_histogram(ids.iter().copied());
    let missing: Vec<i64> = (1..=n).filter(|id| !h.contains_key(id)).collect();
    let dups: Vec<(i64, usize)> = h
        .iter()
        .filter(|(_, c)| **c > 1)
        .map(|(i, c)| (*i, *c))
        .collect();
    let extra: Vec<i64> = h.keys().copied().filter(|id| *id < 1 || *id > n).collect();
    assert!(
        missing.is_empty() && dups.is_empty() && extra.is_empty(),
        "{what}: expected ids 1..={n} exactly once; missing {} ids {:?}, duplicated {} ids {:?}, unexpected {:?}",
        missing.len(),
        preview(&missing),
        dups.len(),
        preview(&dups),
        preview(&extra),
    );
}

fn preview<T: std::fmt::Debug>(v: &[T]) -> String {
    if v.len() <= 10 {
        format!("{v:?}")
    } else {
        format!("{:?} ... (+{})", &v[..10], v.len() - 10)
    }
}

fn scenario_table(name: &str) -> CdcTestTable {
    let url = postgres_url();
    CdcTestTable::new_simple(&unique_pg_name(name), &unique_pg_name("cdc_pub"), &url)
}

/// Bulk insert ids `from..=to` in one statement.
fn insert_range(table: &mut CdcTestTable, from: i64, to: i64) {
    table.execute(&format!(
        "INSERT INTO {} SELECT g, g % 2 = 0, g * 10, 'row-' || g FROM generate_series({from}, {to}) g",
        table.table_name
    ));
}

// ---------------------------------------------------------------------------
// Scenario 1: snapshot rows must survive a crash before the first checkpoint.
// ---------------------------------------------------------------------------

/// Issue #6121 (comment of 2026-05-24) and PR #6652.
///
/// Run 1 ingests the initial snapshot and stops before any checkpoint. Run 2
/// resumes on the same storage, which holds no checkpoint, so the circuit is
/// empty. The connector must deliver the snapshot again. Run 1 stops only
/// after etl has recorded the copy as finished, so the connector itself has
/// to notice that no checkpoint holds the rows.
///
/// Unlike scenario 2, this one asserts exactly-once. Run 2 starts from an
/// empty circuit and run 1 acknowledged nothing durable, so there is no
/// earlier delivery a row could legitimately repeat. The probe row 4 is
/// written only once run 2 is past its copy, so it cannot sit on the
/// copy/stream boundary either.
#[engine_test(serial, requires(Storage, FaultTolerance), services(Postgres))]
pub fn snapshot_replayed_when_stopped_before_checkpoint(engine: &dyn PipelineTestEngine) {
    let mut table = scenario_table("cdc_sc_snap_replay");
    insert_range(&mut table, 1, 3);
    let storage = TempDir::new().unwrap();

    let run1 = Run::start(engine, &table, storage.path());
    run1.wait_for_inserts(3, "run 1 snapshot");
    // Stop only once etl has persisted the copy as complete. Stopping earlier
    // leaves etl in `data_sync` or `finished_copy`, and it redoes the copy on
    // restart, which hides the bug behind timing.
    wait_for_etl_sync_completed(&mut table);
    run1.stop();

    let run2 = Run::start(engine, &table, storage.path());
    // Once etl is streaming, a probe row proves replication is live even if
    // the snapshot was not replayed, and it arrives after a replayed snapshot.
    wait_for_etl_sync_completed(&mut table);
    insert_range(&mut table, 4, 4);
    run2.wait_for_last_row(4);

    let ids = run2.stop().inserted;
    assert_exactly_once(
        &ids,
        4,
        "run 2 output (snapshot 1..3 must be replayed, 4 streamed)",
    );
}

// ---------------------------------------------------------------------------
// Scenario 2: a checkpoint requested mid-copy waits for the whole copy.
// ---------------------------------------------------------------------------

/// Issue #6121.
///
/// A checkpoint holding part of the initial copy would be unusable: on resume
/// the connector cannot ask etl for the rest, because etl streams from the
/// replication slot once it considers the copy done. The connector therefore
/// reports a barrier for every step until the copy is in the circuit, and the
/// controller defers a checkpoint requested before then.
///
/// The test holds the copy when a part of it is in the circuit, and requests
/// the checkpoint then. The checkpoint must still hold every row of the table,
/// which is what the deferral buys, and a restart from it must neither lose a
/// row nor read the table again.
///
/// What the assertions cannot reach from here is the narrower window in which
/// etl reports the copy finished while its last buffers are still queued for
/// the circuit. Nothing in this black-box path holds the pipeline inside that
/// window; the unit tests of the copy state cover it.
#[engine_test(
    serial,
    requires(Storage, Checkpoints, FaultTolerance),
    services(Postgres)
)]
pub fn checkpoint_mid_snapshot_waits_for_the_whole_copy(engine: &dyn PipelineTestEngine) {
    check_checkpoint_mid_snapshot_waits_for_the_whole_copy(engine, 1);
}

/// Scenario 2 on a four-worker circuit, where the copy is partitioned across
/// workers.
#[engine_test(
    serial,
    requires(Storage, Checkpoints, FaultTolerance),
    services(Postgres)
)]
pub fn checkpoint_mid_snapshot_waits_for_the_whole_copy_multiworker(
    engine: &dyn PipelineTestEngine,
) {
    check_checkpoint_mid_snapshot_waits_for_the_whole_copy(engine, 4);
}

/// The rows of a [`HeldCopy`]: enough for several pages, because etl copies
/// ranges of whole pages.
const HELD_COPY_ROWS: i64 = 1_000;

/// A table of [`HELD_COPY_ROWS`] rows whose initial copy stops when etl has
/// one range of its pages.
struct HeldCopy {
    /// Dropping this sender lets the copy go on. It must drop before the
    /// table, which the held `COPY` statements lock.
    release: Sender<()>,
    table: CdcTestTable,
    /// The connection to PostgreSQL that holds the copy.
    pooler: FaultyPooler,
}

impl HeldCopy {
    fn new(table_name: &str) -> Self {
        let pooler = FaultyPooler::start(&postgres_url());
        let mut table = CdcTestTable::new_simple(
            &unique_pg_name(table_name),
            &unique_pg_name("cdc_pub"),
            &pooler.url,
        );
        insert_range(&mut table, 1, HELD_COPY_ROWS);
        let (release, held) = bounded(0);
        pooler.set_fault(PoolerFault::HoldCopiesAfterFirst(held));
        Self {
            release,
            table,
            pooler,
        }
    }

    /// Waits until the circuit of `run` holds a part of the copy, and checks
    /// that it is a part.
    fn wait_for_a_part_in(&self, run: &Run) {
        wait_without_error("the first copied rows", &run.errors, || {
            run.circuit_input_records() > 0
        });
        let copied = run.circuit_input_records();
        assert!(
            copied < HELD_COPY_ROWS as u64,
            "etl copied the table in one range, so the test holds nothing"
        );
    }
}

fn check_checkpoint_mid_snapshot_waits_for_the_whole_copy(
    engine: &dyn PipelineTestEngine,
    workers: usize,
) {
    let copy = HeldCopy::new("cdc_sc_mid_snap");
    let storage = TempDir::new().unwrap();
    let shape = CircuitShape {
        workers,
        ..CircuitShape::default()
    };

    let run1 = Run::start_shaped(engine, &copy.table, storage.path(), shape);
    copy.wait_for_a_part_in(&run1);
    let checkpoint = run1.start_checkpoint();
    // The rest of the copy comes only when the controller has deferred the
    // checkpoint, or has written it too early.
    wait("the controller to take the checkpoint request", || {
        run1.controller.checkpoint_delay_started().is_some() || !checkpoint.is_empty()
    })
    .unwrap();
    let HeldCopy {
        release,
        mut table,
        pooler: _pooler,
    } = copy;
    drop(release);
    wait_without_error("the checkpoint", &run1.errors, || !checkpoint.is_empty());
    assert_eq!(
        checkpoint.recv().unwrap(),
        Ok(HELD_COPY_ROWS as u64),
        "the checkpoint must hold the whole copy"
    );
    // The barrier lifts once the copy is in the circuit, which is before
    // etl records the copy as finished and hands the table over to
    // streaming. Stopping inside that window would let etl read the table
    // again on the next start, which is legal but not what this test is
    // about.
    wait_for_etl_sync_completed(&mut table);
    let delivered = run1.stop().inserted;
    assert_exactly_once(&delivered, HELD_COPY_ROWS, "run 1 output");

    // Run 2 resumes from a checkpoint that holds the copy, so it streams
    // from the slot and does not read the table again.
    let run2 = Run::start_shaped(engine, &table, storage.path(), shape);
    let last = HELD_COPY_ROWS + 1;
    wait_for_etl_sync_completed(&mut table);
    insert_range(&mut table, last, last);
    run2.wait_for_last_row(last);
    assert_eq!(
        run2.stop().inserted,
        vec![last],
        "run 2 must deliver only the row inserted after the restart"
    );
}

// ---------------------------------------------------------------------------
// Scenario 2b: a suspend requested mid-copy is refused.
// ---------------------------------------------------------------------------

/// Issue #6121, the property scenario 2 rests on. While the initial copy is
/// only partly in the circuit, the controller must refuse to suspend, naming
/// the connector's barrier. A pipeline paused mid-copy keeps that barrier
/// until it is resumed, which is the price of never recording a partial copy.
///
/// The test pauses while the circuit holds a part of the copy, so a connector
/// that has fatally errored and is copying nothing cannot pass by reporting a
/// barrier of its own.
#[engine_test(serial, requires(Storage, FaultTolerance), services(Postgres))]
pub fn suspend_mid_copy_is_refused(engine: &dyn PipelineTestEngine) {
    let copy = HeldCopy::new("cdc_sc_partial");
    let storage = TempDir::new().unwrap();
    let run = Run::start(engine, &copy.table, storage.path());
    copy.wait_for_a_part_in(&run);

    run.controller.pause();
    wait_without_error("the barrier of the partial copy", &run.errors, || {
        matches!(
            run.controller.can_checkpoint(),
            Err(SuspendError::Temporary(reasons))
                if reasons
                    .iter()
                    .any(|r| matches!(r, TemporarySuspendError::InputEndpointBarrier(_)))
        )
    });
    run.stop();
}

// ---------------------------------------------------------------------------
// Scenario 3: streamed events after the last checkpoint must be redelivered.
// ---------------------------------------------------------------------------

/// Issue #6121 (core case, fixed in 157254596).
///
/// Run 1 checkpoints after the snapshot, then streams rows 2 and 3 and stops
/// without another checkpoint. Run 2 resumes from the checkpoint, which does
/// not contain 2 and 3, so the slot must not have moved past them: both must
/// be redelivered. Row 1 is in the checkpoint and must not come back.
#[engine_test(
    serial,
    ignore,
    requires(Storage, Checkpoints, FaultTolerance),
    services(Postgres)
)]
pub fn streamed_rows_after_checkpoint_are_redelivered(engine: &dyn PipelineTestEngine) {
    check_streamed_rows_after_checkpoint_are_redelivered(engine, 1);
}

/// Scenario 3 on a four-worker circuit: redelivered rows go through the
/// input partitioning path, which a single worker never exercises.
#[engine_test(
    serial,
    ignore,
    requires(Storage, Checkpoints, FaultTolerance),
    services(Postgres)
)]
pub fn streamed_rows_after_checkpoint_are_redelivered_multiworker(engine: &dyn PipelineTestEngine) {
    check_streamed_rows_after_checkpoint_are_redelivered(engine, 4);
}

fn check_streamed_rows_after_checkpoint_are_redelivered(
    engine: &dyn PipelineTestEngine,
    workers: usize,
) {
    let mut table = scenario_table("cdc_sc_stream_replay");
    insert_range(&mut table, 1, 1);
    let storage = TempDir::new().unwrap();

    let shape = CircuitShape {
        workers,
        ..CircuitShape::default()
    };
    let run1 = Run::start_shaped(engine, &table, storage.path(), shape);
    run1.wait_for_inserts(1, "run 1 snapshot");
    checkpoint_after_snapshot(&run1, &mut table);

    insert_range(&mut table, 2, 3);
    run1.wait_for_inserts(2, "a streamed row of run 1");
    run1.stop();

    let run2 = Run::start_shaped(engine, &table, storage.path(), shape.with_checkpoints());
    wait_for_etl_sync_completed(&mut table);
    insert_range(&mut table, 4, 4);
    run2.wait_for_last_row(4);

    let ids = run2.stop().inserted;
    let h = insert_histogram(ids.iter().copied());
    assert!(
        !h.contains_key(&1),
        "row 1 was in the checkpoint and must not be redelivered; got {ids:?}"
    );
    for id in 2..=4 {
        assert_eq!(
            h.get(&id).copied().unwrap_or(0),
            1,
            "row {id} must be delivered exactly once in run 2; got {ids:?}"
        );
    }
}

/// Checkpoint once the initial copy is in the circuit.
///
/// The connector reports a barrier for every step until then, so the
/// controller defers this checkpoint by itself; waiting for etl to complete
/// the table sync first only keeps the deferral short.
fn checkpoint_after_snapshot(run: &Run, table: &mut CdcTestTable) {
    wait_for_etl_sync_completed(table);
    run.controller.checkpoint().unwrap();
}

// ---------------------------------------------------------------------------
// Scenario 4: stopping with acknowledgments in flight must not wedge restarts.
// ---------------------------------------------------------------------------

/// PR #6652 ("fix shutdown").
///
/// Run 1 streams a burst of rows and stops right away, so etl still has
/// unanswered write acknowledgments when the connector shuts down. If the
/// connector drops those acks before telling etl to shut down, etl may record
/// the interrupted batch as a table error, and a connector that does not
/// clear it never streams again. Run 2 must start, deliver a fresh row, leave
/// no table errored, and deliver every burst row at least once.
#[engine_test(
    serial,
    ignore,
    requires(Storage, Checkpoints, FaultTolerance),
    services(Postgres)
)]
pub fn restart_after_stop_with_inflight_acks(engine: &dyn PipelineTestEngine) {
    const BURST: i64 = 2_000;
    let mut table = scenario_table("cdc_sc_inflight");
    insert_range(&mut table, 1, 1);
    let storage = TempDir::new().unwrap();

    let run1 = Run::start(engine, &table, storage.path());
    run1.wait_for_inserts(1, "run 1 snapshot");
    run1.controller.checkpoint().unwrap();
    insert_range(&mut table, 2, BURST + 1);
    // Stop as soon as the burst starts flowing.
    run1.wait_for_inserts(2, "run 1 first burst rows");
    let seen_in_run1 = run1.stop().inserted;

    let states = etl_table_states(&mut table);
    println!("etl replication_state after stop: {states:?}");

    let run2 = Run::start_shaped(
        engine,
        &table,
        storage.path(),
        CircuitShape::default().with_checkpoints(),
    );
    wait_for_etl_sync_completed(&mut table);
    insert_range(&mut table, BURST + 2, BURST + 2);
    run2.wait_for_last_row(BURST + 2);
    // Whatever etl recorded at the stop, run 2 must have cleared it to stream.
    let states_after_restart = etl_table_states(&mut table);
    assert!(
        !states_after_restart.iter().any(|s| s == "errored"),
        "etl table still errored after run 2 resumed streaming; after the stop {states:?}, \
         now {states_after_restart:?}"
    );

    let mut all = seen_in_run1;
    all.extend(run2.stop().inserted);
    let h = insert_histogram(all);
    let missing: Vec<i64> = (2..=BURST + 2).filter(|id| !h.contains_key(id)).collect();
    assert!(
        missing.is_empty(),
        "burst rows lost across restart: {} missing, e.g. {}",
        missing.len(),
        preview(&missing)
    );
}

// ---------------------------------------------------------------------------
// Scenario 5: where etl keeps its state.
// ---------------------------------------------------------------------------

/// Issue #6122. Pins the current behavior: the connector creates an `etl`
/// schema in the source database and stores replication state there. This
/// needs DDL privileges on the source and rules out read replicas. When the
/// state moves elsewhere, update this test.
#[engine_test(serial, ignore, requires(Storage, FaultTolerance), services(Postgres))]
pub fn etl_state_lives_in_source_database(engine: &dyn PipelineTestEngine) {
    let mut table = scenario_table("cdc_sc_etl_schema");
    insert_range(&mut table, 1, 1);
    let storage = TempDir::new().unwrap();

    let run = Run::start(engine, &table, storage.path());
    run.wait_for_inserts(1, "snapshot");
    run.stop();

    let objects = etl_schema_objects(&mut table);
    println!("objects in schema `etl` on the source database: {objects:?}");
    assert!(
        objects.iter().any(|o| o == "replication_state"),
        "expected etl.replication_state in the source database (see #6122); found {objects:?}"
    );
}

// ---------------------------------------------------------------------------
// Scenario 6: updates and deletes after the last checkpoint are redelivered.
// ---------------------------------------------------------------------------

/// `REPLICA IDENTITY FULL` exists so updates and deletes carry the old row.
/// Run 1 checkpoints the snapshot, then updates row 2 and deletes row 3 and
/// stops without a checkpoint. Run 2 must redeliver both changes, and the net
/// state after both runs must show row 1 unchanged, row 2 present with its new
/// value, and row 3 gone.
#[engine_test(
    serial,
    ignore,
    requires(Storage, Checkpoints, FaultTolerance),
    services(Postgres)
)]
pub fn update_delete_after_checkpoint_are_redelivered(engine: &dyn PipelineTestEngine) {
    check_update_delete_after_checkpoint_are_redelivered(engine, 1);
}

/// Scenario 6 on a four-worker circuit, where the redelivered retraction and
/// insertion of the updated row may land on different workers.
#[engine_test(
    serial,
    ignore,
    requires(Storage, Checkpoints, FaultTolerance),
    services(Postgres)
)]
pub fn update_delete_after_checkpoint_are_redelivered_multiworker(engine: &dyn PipelineTestEngine) {
    check_update_delete_after_checkpoint_are_redelivered(engine, 4);
}

fn check_update_delete_after_checkpoint_are_redelivered(
    engine: &dyn PipelineTestEngine,
    workers: usize,
) {
    let mut table = scenario_table("cdc_sc_upd_del");
    insert_range(&mut table, 1, 3);
    let storage = TempDir::new().unwrap();

    let shape = CircuitShape {
        workers,
        ..CircuitShape::default()
    };
    let run1 = Run::start_shaped(engine, &table, storage.path(), shape);
    run1.wait_for_inserts(3, "run 1 snapshot");
    checkpoint_after_snapshot(&run1, &mut table);

    table.execute(&format!(
        "UPDATE {} SET s = 'updated' WHERE id = 2",
        table.table_name
    ));
    table.execute(&format!("DELETE FROM {} WHERE id = 3", table.table_name));
    // The update arrives as a delete of the old row and an insert of the new.
    run1.wait_for_changes(4, 1, "the update in run 1");
    run1.stop();

    let run2 = Run::start_shaped(engine, &table, storage.path(), shape.with_checkpoints());
    wait_for_etl_sync_completed(&mut table);
    insert_range(&mut table, 4, 4);
    run2.wait_for_last_row(4);
    let out = run2.stop();

    // Net weight per id: the snapshot in the checkpoint plus run 2's changes.
    let mut weight: BTreeMap<i64, i64> = (1..=3).map(|id| (id, 1)).collect();
    for id in &out.inserted {
        *weight.entry(*id).or_insert(0) += 1;
    }
    for id in &out.deleted {
        *weight.entry(*id).or_insert(0) -= 1;
    }
    assert_eq!(
        weight,
        BTreeMap::from([(1, 1), (2, 1), (3, 0), (4, 1)]),
        "net row weights after replay; run 2 inserted {:?}, deleted {:?}",
        out.inserted,
        out.deleted
    );
    let updated = read_output_json(out.output.path())
        .iter()
        .filter_map(|r| r.get("insert").cloned())
        .find(|r| r["id"] == json!(2))
        .expect("run 2 must redeliver the new image of row 2");
    assert_eq!(updated["s"], json!("updated"));
}

// ---------------------------------------------------------------------------
// Scenario 7: every supported column type survives a replay.
// ---------------------------------------------------------------------------

/// Run 1 snapshots a row of every supported Postgres type and checkpoints.
/// A second full row and an all-NULL row stream in, and the run stops without
/// a checkpoint. Run 2 must redeliver both with every value intact: the
/// replayed rows come from WAL decoding, a different code path from the
/// initial `COPY`, and NULL has its own encoding in WAL tuple data.
#[engine_test(
    serial,
    ignore,
    requires(Storage, Checkpoints, FaultTolerance),
    services(Postgres)
)]
pub fn all_types_replayed_after_restart(engine: &dyn PipelineTestEngine) {
    let url = postgres_url();
    let mut table = CdcTestTable::new_all_types(
        &unique_pg_name("cdc_sc_all_types"),
        &unique_pg_name("cdc_pub"),
        &url,
    );
    let insert_full_row = |table: &mut CdcTestTable, id: i64, text: &str, big: i64| {
        table.execute(&format!(
            r#"INSERT INTO {} (
                id, col_text, col_integer, col_bigint, col_boolean,
                col_real, col_double, col_date, col_time, col_timetz, col_timetz_array,
                col_timestamp, col_timestamptz, col_uuid, col_jsonb,
                col_bytea, col_numeric, col_smallint, col_int_array
            ) VALUES (
                {id}, '{text}', 42, {big}, true,
                3.5, 2.25, '2024-06-15', '14:30:00',
                '14:30:00+02', ARRAY['08:30:00-05'::timetz, NULL],
                '2024-01-01 12:00:00', '2024-01-01 12:00:00+00', '550e8400-e29b-41d4-a716-446655440000',
                '{{"key": "value", "nested": {{"a": 1}}}}',
                E'\\xDEADBEEF', 12345.67, 7, ARRAY[1, 2, 3]
            )"#,
            table.table_name
        ));
    };
    insert_full_row(&mut table, 1, "hello world", 9876543210);
    let storage = TempDir::new().unwrap();
    let schema = cdc_all_types_relation();

    let shape = CircuitShape::default();
    let run1 = Run::start_with(engine, &table, storage.path(), &schema, shape);
    run1.wait_for_inserts(1, "run 1 snapshot");
    checkpoint_after_snapshot(&run1, &mut table);
    insert_full_row(&mut table, 2, "streamed", 1234567890123);
    table.execute(&format!("INSERT INTO {} (id) VALUES (3)", table.table_name));
    run1.wait_for_inserts(2, "a streamed row of run 1");
    run1.stop();

    let run2 = Run::start_with(
        engine,
        &table,
        storage.path(),
        &schema,
        shape.with_checkpoints(),
    );
    wait_for_etl_sync_completed(&mut table);
    table.execute(&format!("INSERT INTO {} (id) VALUES (4)", table.table_name));
    run2.wait_for_last_row(4);
    let out = run2.stop();
    assert_eq!(
        out.inserted,
        vec![2, 3, 4],
        "only the streamed rows are replayed, before the last row"
    );

    let rows: Vec<serde_json::Value> = read_output_json(out.output.path())
        .into_iter()
        .filter_map(|r| r.get("insert").cloned())
        .collect();
    let null_row = rows.iter().find(|r| r["id"] == json!(3)).unwrap();
    for (column, value) in null_row.as_object().unwrap() {
        if column != "id" {
            assert!(value.is_null(), "{column} must replay as NULL, got {value}");
        }
    }
    let row = rows.into_iter().find(|r| r["id"] == json!(2)).unwrap();
    assert_eq!(row["col_text"], json!("streamed"));
    assert_eq!(row["col_integer"], json!(42));
    assert_eq!(row["col_bigint"], json!(1234567890123i64));
    assert_eq!(row["col_boolean"], json!(true));
    // REAL travels as f32; 1e-6 is a few f32 rounding steps at 3.5, the
    // tolerance test_cdc_all_data_types uses for the same column.
    assert!((row["col_real"].as_f64().unwrap() - 3.5).abs() < 1e-6);
    assert!((row["col_double"].as_f64().unwrap() - 2.25).abs() < 1e-9);
    assert_eq!(row["col_date"], json!("2024-06-15"));
    assert_eq!(
        row["col_uuid"],
        json!("550e8400-e29b-41d4-a716-446655440000")
    );
    assert_eq!(row["col_jsonb"]["key"], json!("value"));
    assert_eq!(row["col_jsonb"]["nested"]["a"], json!(1));
    assert_eq!(row["col_numeric"], json!("12345.67"));
    assert_eq!(row["col_smallint"], json!(7));
    assert_eq!(row["col_int_array"], json!([1, 2, 3]));
    assert!(
        row["col_time"].as_str().unwrap().starts_with("14:30:00"),
        "col_time = {}",
        row["col_time"]
    );
    // TIMETZ replays with the offset it was inserted with; the WAL carries
    // the offset next to the time, so no session zone can rewrite it.
    assert_eq!(row["col_timetz"], json!("14:30:00+02"));
    assert_eq!(row["col_timetz_array"], json!(["08:30:00-05", null]));
    assert!(
        row["col_timestamp"]
            .as_str()
            .unwrap()
            .starts_with("2024-01-01"),
        "col_timestamp = {}",
        row["col_timestamp"]
    );
    assert!(
        row["col_timestamptz"]
            .as_str()
            .unwrap()
            .starts_with("2024-01-01"),
        "col_timestamptz = {}",
        row["col_timestamptz"]
    );
    // BYTEA is encoded as a JSON byte array, as in `test_cdc_all_data_types`.
    assert_eq!(row["col_bytea"], json!([0xde, 0xad, 0xbe, 0xef]));
}

// ---------------------------------------------------------------------------
// Scenario 8: replication slots outlive a stop and are reused on restart.
// ---------------------------------------------------------------------------

/// The connector resumes from etl's apply slot, so a stop must leave that
/// slot in place, inactive, and a restart must reattach to the same slot
/// rather than create another one. etl may add a table-sync slot while it
/// copies a table, so only the apply slot is pinned.
#[engine_test(
    serial,
    ignore,
    requires(Storage, Checkpoints, FaultTolerance),
    services(Postgres)
)]
pub fn replication_slots_survive_restart(engine: &dyn PipelineTestEngine) {
    let mut table = scenario_table("cdc_sc_slots");
    insert_range(&mut table, 1, 1);
    let storage = TempDir::new().unwrap();

    let run1 = Run::start(engine, &table, storage.path());
    run1.wait_for_inserts(1, "run 1 snapshot");
    checkpoint_after_snapshot(&run1, &mut table);
    run1.stop();

    let pipeline_id = table.pipeline_id();
    let after_stop = pipeline_slots(&mut table.client, pipeline_id);
    let apply_slot = |slots: &[(String, Option<i32>)]| {
        slots
            .iter()
            .find(|(n, _)| n.starts_with("supabase_etl_apply_"))
            .map(|(name, active_pid)| (name.clone(), active_pid.is_some()))
    };
    // `Run::stop` already waited for every slot to go inactive.
    let (apply_name, _) = apply_slot(&after_stop)
        .unwrap_or_else(|| panic!("apply slot gone after stop: {after_stop:?}"));

    let run2 = Run::start(engine, &table, storage.path());
    insert_range(&mut table, 2, 2);
    run2.wait_for_inserts(1, "run 2 streamed row");
    let after_restart = pipeline_slots(&mut table.client, pipeline_id);
    run2.stop();

    assert_eq!(
        apply_slot(&after_restart),
        Some((apply_name, true)),
        "a restart must reattach to the same apply slot and keep it active; before \
         {after_stop:?}, after {after_restart:?}"
    );
}

// ---------------------------------------------------------------------------
// Scenario 9: other tables in the publication are filtered out.
// ---------------------------------------------------------------------------

/// A publication may carry more tables than one connector reads. Connector A
/// reads `a` from a publication holding `a` and `b`; connector B reads `b`
/// from its own publication, at the same time. Each must see only its own
/// table's rows.
#[engine_test(serial, ignore, requires(Storage, FaultTolerance), services(Postgres))]
pub fn other_tables_in_publication_are_filtered(engine: &dyn PipelineTestEngine) {
    let mut table_a = scenario_table("cdc_sc_pub_a");
    let mut table_b = scenario_table("cdc_sc_pub_b");
    table_a.execute(&format!(
        "ALTER PUBLICATION {} ADD TABLE {}",
        table_a.publication_name, table_b.table_name
    ));
    insert_range(&mut table_a, 1, 3);
    insert_range(&mut table_b, 101, 103);
    let storage_a = TempDir::new().unwrap();
    let storage_b = TempDir::new().unwrap();

    let run_a = Run::start(engine, &table_a, storage_a.path());
    let run_b = Run::start(engine, &table_b, storage_b.path());
    run_a.wait_for_inserts(3, "connector A snapshot");
    run_b.wait_for_inserts(3, "connector B snapshot");

    // Connector A's output says nothing about table b, which etl copies under
    // the same pipeline: a copy of b that A answered wrongly leaves b errored
    // in etl's state while A's rows all still arrive. So ask etl.
    wait_for_etl_sync_completed_on(&mut table_a, 2);
    wait_for_etl_sync_completed(&mut table_b);

    // The slot of A has the change of table b before the one of table a, so A
    // has skipped it when row 4 arrives.
    insert_range(&mut table_b, 104, 104);
    insert_range(&mut table_a, 4, 4);
    run_a.wait_for_last_row(4);
    run_b.wait_for_last_row(104);

    let a = run_a.stop().inserted;
    let b = run_b.stop().inserted;
    assert_exactly_once(&a, 4, "connector A must see only table a");
    let b_shifted: Vec<i64> = b.iter().map(|id| id - 100).collect();
    assert_exactly_once(
        &b_shifted,
        4,
        "connector B must see only table b (ids shifted by 100)",
    );
}

// ---------------------------------------------------------------------------
// Scenario 10: transactions that straddle a restart.
// ---------------------------------------------------------------------------

/// Logical decoding emits a transaction only at its commit. A transaction
/// that is open while the connector stops and commits after the restart must
/// arrive exactly once in run 2. A transaction rolled back before the restart
/// must never arrive at all.
#[engine_test(
    serial,
    ignore,
    requires(Storage, Checkpoints, FaultTolerance),
    services(Postgres)
)]
pub fn transactions_across_restart(engine: &dyn PipelineTestEngine) {
    let mut table = scenario_table("cdc_sc_tx");
    insert_range(&mut table, 1, 1);
    let storage = TempDir::new().unwrap();
    let table_name = table.table_name.clone();
    let insert =
        move |id: i64| format!("INSERT INTO {table_name} VALUES ({id}, true, {id}, 'tx-{id}')");

    let run1 = Run::start(engine, &table, storage.path());
    run1.wait_for_inserts(1, "run 1 snapshot");
    checkpoint_after_snapshot(&run1, &mut table);

    // Rolled back before the stop: must never show up.
    let mut aborted = pg_connect(&table.url, &None);
    let mut tx = aborted.transaction().unwrap();
    for id in 20..=22 {
        tx.execute(insert(id).as_str(), &[]).unwrap();
    }
    tx.rollback().unwrap();

    // Still open across the stop: decoded only once it commits, in run 2.
    let mut pending = pg_connect(&table.url, &None);
    let mut tx = pending.transaction().unwrap();
    for id in 10..=12 {
        tx.execute(insert(id).as_str(), &[]).unwrap();
    }
    // A committed marker row proves run 1 streamed past the aborted rows.
    insert_range(&mut table, 2, 2);
    run1.wait_for_inserts(2, "run 1 marker row");
    let seen_in_run1 = run1.stop().inserted;

    let run2 = Run::start_shaped(
        engine,
        &table,
        storage.path(),
        CircuitShape::default().with_checkpoints(),
    );
    wait_for_etl_sync_completed(&mut table);
    tx.commit().unwrap();
    insert_range(&mut table, 13, 13);
    run2.wait_for_last_row(13);

    let mut all = seen_in_run1;
    all.extend(run2.stop().inserted);
    let h = insert_histogram(all);
    for id in 10..=12 {
        assert_eq!(
            h.get(&id).copied().unwrap_or(0),
            1,
            "row {id} of the transaction committed after the restart must arrive exactly once; \
             got {h:?}"
        );
    }
    for id in 20..=22 {
        assert!(
            !h.contains_key(&id),
            "row {id} of a rolled-back transaction must never arrive; got {h:?}"
        );
    }
}

/// Tables in the `etl` schema of the source database.
fn etl_schema_objects(table: &mut CdcTestTable) -> Vec<String> {
    table
        .client
        .query(
            "SELECT table_name::text FROM information_schema.tables WHERE table_schema = 'etl' ORDER BY 1",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
}

// ---------------------------------------------------------------------------
// Scenario 11: a checkpoint inside one write must not acknowledge the write.
// ---------------------------------------------------------------------------

/// Issue #7122.
///
/// etl hands rows over as writes the connector queues as several buffers, and
/// the reader can flush those buffers over as many steps. A checkpoint taken
/// between two of those steps holds only a prefix of a write. The connector
/// must not answer etl for a write until its last buffer is in the circuit,
/// because the answer moves etl's flush position past every row of it: a crash
/// after such a checkpoint would then resume from a position that no longer
/// carries the rows the checkpoint lacks.
///
/// Run 1 checkpoints once inside a write and stops without another one, so
/// every row the checkpoint does not hold must come back in run 2.
///
/// One worker, so the circuit takes the rows in the order the source produced
/// them and the checkpoint holds ids `1..=R` for the `R` records it reports.
/// The test checks that prefix property against run 1's output rather than
/// assume it.
///
/// What this test does and does not prove: it drives the whole path, from a
/// checkpoint inside a multi-buffer write to a crash and a resume, and asserts
/// the property a user cares about, that no row is lost. It did not go red
/// against the connector before the fix, because the early answer moved
/// nothing: etl left its flush position untouched for the 45 seconds measured
/// after the checkpoint, so the rows came back from the replication slot
/// regardless. The unit tests of the acknowledgment path are what pin the fix
/// itself.
#[engine_test(
    serial,
    requires(Storage, Checkpoints, FaultTolerance),
    services(Postgres)
)]
pub fn a_checkpoint_inside_one_write_does_not_acknowledge_it(engine: &dyn PipelineTestEngine) {
    // Rows of 128 KiB, so that 16 of them fill a buffer of the connector, and all of them more
    // than one write of etl. The rows after the first write wait in etl for its answer.
    const PAD_BYTES: usize = 128 * 1024;
    const LAST_ROW: i64 = 160;

    let mut table = scenario_table("cdc_sc_mid_write");
    insert_range(&mut table, 1, 1);
    let storage = TempDir::new().unwrap();

    let shape = CircuitShape {
        is_stepped_by_test: true,
        ..CircuitShape::default()
    };
    let run1 = Run::start_shaped(engine, &table, storage.path(), shape);
    run1.step_until("etl to finish the copy", || {
        is_sync_completed(&etl_table_states(&mut table), 1)
    });
    let copied = run1.start_checkpoint();
    run1.step_until("the checkpoint of the copy", || !copied.is_empty());
    assert_eq!(copied.recv().unwrap(), Ok(1));

    // One transaction per row, so etl's flush position crosses a commit
    // between one queued buffer and the next: answering a write whose rows
    // are still queued then moves etl past rows no checkpoint holds.
    insert_padded_rows(&mut table, 2, LAST_ROW, PAD_BYTES);
    run1.step_until("the first buffer of the write", || {
        run1.circuit_input_records() > 1
    });
    let mid_write = run1.start_checkpoint();
    wait_without_error("the checkpoint inside the write", &run1.errors, || {
        !mid_write.is_empty()
    });
    let in_checkpoint = mid_write.recv().unwrap().unwrap();
    // The write has no answer yet, so what the connector queues now belongs to it too.
    wait_without_error("the rest of the write", &run1.errors, || {
        run1.buffered_records() > 0
    });

    // Let the rest of the write reach the circuit, and stop without a second
    // checkpoint, as a crash would.
    run1.step_until("a circuit that holds the write", || {
        run1.buffered_records() == 0
    });
    assert_prefix_of_ids(&run1.stop().inserted, "run 1 output");

    let run2 = Run::start_shaped(
        engine,
        &table,
        storage.path(),
        CircuitShape::default().with_checkpoints(),
    );
    wait_for_etl_sync_completed(&mut table);
    insert_range(&mut table, LAST_ROW + 1, LAST_ROW + 1);
    run2.wait_for_last_row(LAST_ROW + 1);
    let h = insert_histogram(run2.stop().inserted);
    let first_missing = in_checkpoint as i64 + 1;
    let missing: Vec<i64> = (first_missing..=LAST_ROW)
        .filter(|id| !h.contains_key(id))
        .collect();
    assert!(
        missing.is_empty(),
        "the checkpoint holds ids 1..={in_checkpoint}, so run 2 must redeliver every id from \
         {first_missing} on; {} are missing, e.g. {}. The connector answered etl for a write the \
         checkpoint does not hold in full, and etl moved its flush position past the rest",
        missing.len(),
        preview(&missing)
    );
}

/// Assert that the distinct ids in `ids` are the gap-free prefix `1..=k`, which
/// is what makes a record count comparable with an id. Counting distinct ids
/// rather than deliveries keeps a redelivered row, which at-least-once allows,
/// from demanding ids that were never inserted.
fn assert_prefix_of_ids(ids: &[i64], what: &str) {
    let h = insert_histogram(ids.iter().copied());
    let distinct = h.len() as i64;
    let missing: Vec<i64> = (1..=distinct).filter(|id| !h.contains_key(id)).collect();
    assert!(
        missing.is_empty(),
        "{what}: expected the {distinct} distinct ids delivered so far to be the gap-free prefix \
         1..={distinct}, but {} are missing, e.g. {}. The circuit did not take the rows in source \
         order, so a record count no longer names an id",
        missing.len(),
        preview(&missing)
    );
}

/// Insert ids `from..=to`, one transaction per row, padding each row to about
/// `pad_bytes` so that a few rows fill the connector's buffers.
///
/// One transaction per row matters: PostgreSQL decodes a transaction whole, so
/// a flush position inside one still replays all of it. Only a position that
/// has passed a commit can drop the rows behind it.
fn insert_padded_rows(table: &mut CdcTestTable, from: i64, to: i64, pad_bytes: usize) {
    for id in from..=to {
        table.execute(&format!(
            "INSERT INTO {} VALUES ({id}, {}, {}, repeat('x', {pad_bytes}))",
            table.table_name,
            id % 2 == 0,
            id * 10
        ));
    }
}
