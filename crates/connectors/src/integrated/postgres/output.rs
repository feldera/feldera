use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{
    io::Write,
    str::FromStr,
    sync::Weak,
    time::{Duration, Instant},
};

use super::{
    error::{BackoffError, ConnectionPhase},
    prepared_statements::{PreparedStatements, quote_identifier},
    tls::make_tls_connector,
};
use crate::{ControllerError, util::indexed_operation_type};
use crate::{
    buffer_op,
    catalog::{RecordFormat, SerBatchReader, SerCursor},
    controller::{ControllerInner, EndpointId, MAX_CONNECTOR_ERROR_LEN},
    flush_op,
    format::{Encoder, OutputConsumer},
    transport::OutputEndpoint,
    util::{IndexedOperationType, truncate_ellipse},
};
use anyhow::{Context, Result as AnyResult, anyhow, bail};
use crossbeam::channel::{RecvTimeoutError, SendTimeoutError};
use feldera_adapterlib::catalog::SerKeyRange;
use feldera_adapterlib::format::{
    ErrorWithUserData, MAX_RECORD_LEN_IN_ERRMSG, find_first_error_with_user_data,
    text_without_user_data,
};
use feldera_adapterlib::transport::{
    CommandHandler, OutputBatchType, OutputEndpointCallbacks, Step,
};
use feldera_adapterlib::utils::truncate_with_ellipsis;
use feldera_types::{
    adapter_stats::ConnectorHealth,
    error::debug_detail,
    format::json::JsonFlavor,
    library_error::LibraryError,
    program_schema::{Relation, SqlIdentifier},
    transport::postgres::{
        PostgresColumnUpdate, PostgresExtraColumn, PostgresWriteMode, PostgresWriterConfig,
    },
};
use parking_lot::{Mutex, RwLock};
use postgres::{Client, NoTls, Statement};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

/// Commands to a worker. The endpoint waits for a worker only at `BatchEnd`,
/// so that no worker waits for another one while it holds a transaction.
enum WorkerCommand {
    /// Write the part of the batch. The worker opens its transaction here, if
    /// the part has rows.
    Encode(PendingBatch),
    /// Commit the part, and reply with the result. Each worker replies once
    /// for each batch.
    BatchEnd,
    Shutdown,
}

/// Maximum length of the cause of a lost transaction in an error message.
const MAX_LOST_CAUSE_LEN: usize = 1024;

/// How often a wait looks at the shutdown token of the pipeline.
const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// How long the endpoint waits for its worker threads to end when it is
/// dropped. A worker that is in a call to PostgreSQL can stay there.
const WORKER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// How long one database call can take before the connector reports itself
/// as unhealthy, when the call returned no error.
const SLOW_CALL_REPORT_AFTER: Duration = Duration::from_secs(30);

/// The health of the endpoint, shared by the endpoint and its workers.
///
/// It is the only place that publishes the health, under one lock, so that
/// two threads cannot publish out of order. A failure that a worker retries
/// wins over a database call that is slow.
struct EndpointHealth {
    publish: Box<dyn Fn(ConnectorHealth) + Send + Sync>,
    /// See [`SLOW_CALL_REPORT_AFTER`]. A test can shorten it.
    slow_after: Duration,
    /// The database call in progress of each worker, and its start.
    calls: Vec<Option<(&'static str, Instant)>>,
    /// The failure that each worker retries, by worker. The last entry is
    /// the most recent one.
    failures: Vec<(usize, String)>,
    /// The last health that was published.
    published: Option<ConnectorHealth>,
    /// The worker whose slow call is the published health.
    slow_worker: Option<usize>,
}

impl EndpointHealth {
    fn new(
        workers: usize,
        slow_after: Duration,
        publish: impl Fn(ConnectorHealth) + Send + Sync + 'static,
    ) -> Self {
        Self {
            publish: Box::new(publish),
            slow_after,
            calls: vec![None; workers],
            failures: Vec::new(),
            published: None,
            slow_worker: None,
        }
    }

    /// Publishes `health` if it is not the health that was published last.
    fn set(&mut self, health: ConnectorHealth) {
        if self
            .published
            .as_ref()
            .is_none_or(|last| last.description != health.description)
        {
            (self.publish)(health.clone());
            self.published = Some(health);
        }
    }

    /// Reports the oldest database call that is slow at `now`, and reports the
    /// connector as healthy again when the reported call returned.
    fn evaluate(&mut self, now: Instant) {
        if !self.failures.is_empty() {
            return;
        }
        let oldest = self
            .calls
            .iter()
            .enumerate()
            .filter_map(|(worker, call)| call.map(|(op, start)| (worker, op, start)))
            .min_by_key(|(_, _, start)| *start);
        if let Some((worker, op, start)) = oldest
            && now.duration_since(start) >= self.slow_after
        {
            if self.slow_worker != Some(worker) {
                let seconds = now.duration_since(start).as_secs();
                self.set(ConnectorHealth::unhealthy(&format!(
                    "worker-thread-{worker} has waited {seconds} s for PostgreSQL to answer \
                     ({op}), with no error. Possible causes are a lock, a pooler that queues \
                     the statement, a slow commit, or a server that is not reachable."
                )));
                self.slow_worker = Some(worker);
            }
        } else if self.slow_worker.take().is_some() {
            self.set(ConnectorHealth::healthy());
        }
    }

    /// A worker could not write and tries again.
    fn failure(&mut self, worker: usize, error: &anyhow::Error) {
        let text =
            format!("worker-thread-{worker} cannot write to PostgreSQL and tries again: {error:#}");
        self.failures.retain(|(idx, _)| *idx != worker);
        self.set(ConnectorHealth::unhealthy(&text));
        self.failures.push((worker, text));
        self.slow_worker = None;
    }

    /// The batch ended, so no worker retries.  If a worker dropped its part,
    /// the caller reports that as an error, which is not in the health.
    fn batch_end(&mut self) {
        self.failures.clear();
        self.slow_worker = None;
        self.set(ConnectorHealth::healthy());
    }
}

/// The part of [`EndpointHealth`] that one worker writes.
#[derive(Clone)]
struct WorkerHealth {
    endpoint: Arc<Mutex<EndpointHealth>>,
    worker: usize,
}

impl WorkerHealth {
    /// Records that the worker is in a database call until the guard drops.
    fn call(&self, operation: &'static str) -> CallGuard {
        let mut health = self.endpoint.lock();
        let now = Instant::now();
        health.calls[self.worker] = Some((operation, now));
        health.evaluate(now);
        CallGuard(self.clone())
    }

    /// Rolls `transaction` back, as a recorded database call.
    fn rollback(&self, transaction: postgres::Transaction<'static>) -> Result<(), LibraryError> {
        let result = {
            let _call = self.call("ROLLBACK");
            transaction.rollback()
        };
        result.map_err(LibraryError::wrap)
    }

    /// Rolls back, and gives the text to add to a batch error if that failed.
    fn rollback_error_text(&self, transaction: postgres::Transaction<'static>) -> String {
        match self.rollback(transaction) {
            Ok(()) => String::new(),
            Err(e) => format!(" Rolling the transaction back also failed: {e}."),
        }
    }
}

/// Ends the record of a database call when it drops.
struct CallGuard(WorkerHealth);

impl Drop for CallGuard {
    fn drop(&mut self) {
        let mut health = self.0.endpoint.lock();
        health.calls[self.0.worker] = None;
        health.evaluate(Instant::now());
    }
}

/// The partition of a batch assigned to a worker, retained until the batch
/// commits so that the worker can write it again.
///
/// A [`SerKeyRange`] holds the batch and hands out a fresh cursor per call,
/// and the controller keeps the batch alive across
/// `batch_start`/`encode`/`batch_end` regardless, so retaining this costs a
/// reference count rather than a copy of the data.
struct PendingBatch {
    range: Box<dyn SerKeyRange>,
    /// All workers and retries use the values from the same encode call.
    extra_columns: Arc<BTreeMap<String, Option<serde_json::Value>>>,
}

/// What has become of the transaction a worker is writing its batch into.
///
/// Postgres aborts a transaction on any statement error and answers a subsequent
/// `COMMIT` with `ROLLBACK` rather than an error, so a commit reporting success
/// proves nothing on its own: only this tells the worker whether the rows it
/// counted reached the table.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TransactionState {
    /// Every statement has succeeded, so the transaction can commit.
    Open,
    /// The connection dropped, taking the transaction and every row it held,
    /// or the transaction could not start.
    ///
    /// Any rows written as part of this transaction are lost and must be written again.
    Lost,
    /// Postgres rejected a statement and aborted the transaction. Writing the
    /// batch again would hit the same rejection.
    Rejected,
    /// The worker could not encode a row and must roll back its part of the batch.
    EncodeFailed,
}

/// Why the server lost the transaction of a batch.
enum TransactionLossCause {
    /// A statement failed. PostgreSQL can quote the row in its error text.
    StatementFailed(String),
    /// The transaction did not start, or the session ended. The text has no row data.
    ConnectionFailed(String),
}

impl TransactionLossCause {
    fn statement_failed(source: &anyhow::Error) -> Self {
        Self::StatementFailed(format!("{source:#}"))
    }

    /// Build the retryable error that reports the lost transaction when the batch ends.
    ///
    /// The text of a failed statement goes into the user data part of the error.
    fn lost_transaction_error(self, table: &str) -> BackoffError {
        let description = format!(
            "the transaction was lost before the rows for table {table:?} could be committed"
        );
        let error = match self {
            Self::StatementFailed(cause) => anyhow::Error::new(ErrorWithUserData::new(
                description,
                &truncate_with_ellipsis(&cause, MAX_LOST_CAUSE_LEN),
                None,
            )),
            Self::ConnectionFailed(cause) => {
                let cause = truncate_ellipse(&cause, MAX_LOST_CAUSE_LEN, "...");
                anyhow!("{description}: {cause}")
            }
        };
        BackoffError::Temporary(error)
    }
}

/// Add a context. Keep the typed error if it has user data, so that the status can store it.
fn batch_error_context(error: anyhow::Error, context: impl Into<String>) -> anyhow::Error {
    let context = context.into();
    if find_first_error_with_user_data(&error).is_some() {
        error.context(context)
    } else {
        anyhow!("{context}: {error:#}")
    }
}

/// What [`PostgresWorker::retry_connecting_with_backoff`] did.
enum Reconnect {
    /// The worker has a new connection, with its statements prepared.
    Connected,
    /// The server answered and did not prepare the statements, for a cause
    /// that can go away. This uses one attempt to write the batch.
    Failed(anyhow::Error),
    /// The worker has no connection: the new session did not prepare the
    /// statements for a cause that cannot go away (`Some`), or the pipeline
    /// is stopping (`None`).
    GaveUp(Option<anyhow::Error>),
}

/// The SQLSTATE of the postgres error in `error`, or `none` when the error has
/// none. A log line at `info` and above can hold the code, but not the text of
/// the error, which can quote a row.
// Reads the raw driver error behind the wrapper, for its code only.
#[allow(clippy::disallowed_types)]
fn sqlstate(error: &BackoffError) -> String {
    let (BackoffError::Temporary(error) | BackoffError::Permanent(error)) = error;
    sqlstate_of(error)
}

/// The same for an error that can have the postgres error below a statement error.
#[allow(clippy::disallowed_types)]
fn sqlstate_of(error: &anyhow::Error) -> String {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<LibraryError>())
        .and_then(|e| e.downcast_ref::<postgres::Error>())
        .and_then(postgres::Error::code)
        .map_or_else(|| "none".to_owned(), |code| code.code().to_owned())
}

/// A failure of [`PostgresWorker::retry_connecting`].
struct ReconnectError {
    error: BackoffError,
    /// The worker logged in, and the session did not prepare the statements.
    /// A failure to log in has no session that can stay open, whatever the
    /// severity of the error.
    prepare: bool,
}

fn statement_error(
    name: &str,
    num_records: usize,
    payload: &str,
    source: anyhow::Error,
) -> ErrorWithUserData {
    // Reserve room for the description and the server detail.
    const HEADROOM: usize = 512;
    let budget = MAX_CONNECTOR_ERROR_LEN
        .saturating_sub(format!("{source:#}").len() + HEADROOM)
        .min(MAX_RECORD_LEN_IN_ERRMSG);
    ErrorWithUserData::new(
        format!(
            "while executing {name} statement for {num_records} record(s) ({} bytes)",
            payload.len()
        ),
        &truncate_with_ellipsis(payload, budget),
        Some(source),
    )
}

/// A single postgres worker that owns a connection and runs on a dedicated thread.
struct PostgresWorker {
    health: WorkerHealth,
    endpoint_id: EndpointId,
    endpoint_name: String,
    table: String,
    /// The connection. `None` after a reconnect that failed, until the next
    /// attempt to write a batch connects again.
    client: Option<postgres::Client>,
    config: PostgresWriterConfig,
    transaction: Option<postgres::Transaction<'static>>,
    prepared_statements: PreparedStatements,
    insert_buf: Vec<u8>,
    upsert_buf: Vec<u8>,
    delete_buf: Vec<u8>,
    inserts: usize,
    upserts: usize,
    deletes: usize,
    key_schema: Relation,
    value_schema: Relation,
    controller: Weak<ControllerInner>,
    /// The worker was built with a controller. A worker whose controller is
    /// gone then counts as stopping.
    had_controller: bool,
    /// Bytes written by statements in the current transaction.
    ///
    /// Counted only after `execute` succeeds, and reported to the endpoint only
    /// if the transaction then commits cleanly, so that it measures what reached
    /// the table rather than what the worker attempted.
    num_bytes: usize,
    /// Rows written by statements in the current transaction, counted and
    /// reported on the same terms as [`Self::num_bytes`].
    num_rows: usize,
    /// Rows encoded for the current batch, counted as they are buffered rather
    /// than as statements succeed, so that a failed batch can report how many
    /// rows never reached the table. Unlike [`Self::num_rows`], this count
    /// covers the rows whose statements never ran because an earlier failure had
    /// already aborted the transaction.
    batch_rows: usize,
    /// What has become of [`Self::transaction`], which decides whether the `pending_batch`
    /// commits, is written again, or is dropped.
    transaction_state: TransactionState,
    /// Why the transaction is [`TransactionState::Lost`], for the error that
    /// reports the batch if the worker cannot write it.
    lost_cause: Option<TransactionLossCause>,
    /// The batch being written, kept for as long as it may need writing again.
    pending_batch: Option<PendingBatch>,
    /// Shared counter of records sent to postgres in the current batch.
    /// Updated atomically after each successful `execute()` call across all
    /// workers; reset to 0 by the endpoint at batch boundaries.
    records_written: Arc<AtomicU64>,
}

/// Ends any open transaction while the client it borrows is still there.
///
/// `transaction` borrows `client` behind the transmute in `batch_start_inner`,
/// which hides the borrow from the compiler, and struct fields drop in
/// declaration order, `client` first. So this is not the tidying it looks like:
/// without it, dropping a worker that still holds a transaction would leave
/// `Transaction::drop` rolling back over a client that is already gone.
impl Drop for PostgresWorker {
    fn drop(&mut self) {
        self.discard_transaction();
    }
}

fn connect(
    config: &PostgresWriterConfig,
    endpoint_name: &str,
    phase: ConnectionPhase,
    health: &WorkerHealth,
) -> Result<Client, BackoffError> {
    let mut pgcnf = postgres::Config::from_str(&config.uri)
        .map_err(LibraryError::wrap)
        .map_err(|e| {
            BackoffError::Permanent(anyhow!("error parsing postgres connection string: {e}"))
        })?;
    // The driver logs the text of a notice at `info`; it can hold record values.
    let name = endpoint_name.to_string();
    pgcnf.notice_callback(move |notice| super::notice::log_notice(&name, &notice));

    let tls = make_tls_connector(&config.tls, endpoint_name).map_err(|error| match phase {
        ConnectionPhase::Start => BackoffError::Permanent(error),
        ConnectionPhase::Reconnect => {
            BackoffError::Temporary(error.context("Restore the TLS certificate or key file"))
        }
    })?;
    if tls.is_some() {
        tracing::debug!("CA certificate provided, connecting to postgres with TLS");
    } else {
        tracing::debug!("no CA certificates provided, connecting to postgres without TLS");
    }
    let result = {
        let _call = health.call("login");
        match tls {
            Some(connector) => pgcnf.connect(connector),
            None => pgcnf.connect(NoTls),
        }
    };
    result.map_err(|error| BackoffError::connecting(error, phase))
}

impl PostgresWorker {
    #[allow(clippy::too_many_arguments)]
    fn new(
        health: WorkerHealth,
        endpoint_id: EndpointId,
        endpoint_name: &str,
        config: &PostgresWriterConfig,
        key_schema: &Relation,
        value_schema: &Relation,
        controller: Weak<ControllerInner>,
        records_written: Arc<AtomicU64>,
    ) -> Result<Self, BackoffError> {
        let table = config.table.to_owned();
        let had_controller = controller.strong_count() > 0;
        let mut client = connect(config, endpoint_name, ConnectionPhase::Start, &health)?;

        let prepared_statements =
            PreparedStatements::new(key_schema, value_schema, config, &mut client, || {
                health.call("prepare")
            })?;

        Ok(Self {
            health,
            endpoint_id,
            endpoint_name: endpoint_name.to_owned(),
            had_controller,
            controller,
            table,
            config: config.clone(),
            client: Some(client),
            transaction: None,
            prepared_statements,
            key_schema: key_schema.clone(),
            num_rows: 0,
            num_bytes: 0,
            batch_rows: 0,
            transaction_state: TransactionState::Open,
            lost_cause: None,
            pending_batch: None,
            inserts: 0,
            upserts: 0,
            deletes: 0,
            insert_buf: Vec::with_capacity(config.max_buffer_size.as_usize()),
            upsert_buf: Vec::with_capacity(config.max_buffer_size.as_usize()),
            delete_buf: Vec::with_capacity(config.max_buffer_size.as_usize()),
            value_schema: value_schema.to_owned(),
            records_written,
        })
    }

    /// Fails the start when PostgreSQL has no default for a column that the
    /// connector sets to `DEFAULT` on update.
    fn check_update_defaults(&mut self) -> Result<(), ControllerError> {
        let Some(client) = self.client.as_mut() else {
            return Ok(());
        };
        let result = {
            let _call = self.health.call("check column defaults");
            update_defaults(client, &self.config, UPDATE_DEFAULTS_QUERY)
        };
        if let Some(reason) = update_defaults_decision(&self.endpoint_name, &self.table, result)? {
            tracing::warn!(
                "postgres: endpoint '{}' cannot check that the 'on_update' columns of table \"{}\" have a default: {reason}. The connector starts without this check",
                self.endpoint_name,
                self.table
            );
        }
        Ok(())
    }

    /// Rolls back and releases the transaction, if there is one.
    fn discard_transaction(&mut self) {
        if let Some(transaction) = self.transaction.take() {
            let _ = self.health.rollback(transaction);
        }
    }

    fn is_cdc(&self) -> bool {
        matches!(self.config.mode, PostgresWriteMode::Cdc)
    }

    fn view_name(&self) -> &SqlIdentifier {
        &self.value_schema.name
    }

    fn index_name(&self) -> &SqlIdentifier {
        &self.key_schema.name
    }

    fn transaction(&mut self) -> AnyResult<&mut postgres::Transaction<'static>> {
        self.transaction.as_mut().ok_or_else(|| {
            anyhow!("postgres: attempting to perform a transaction that hasn't been created yet")
        })
    }

    fn exec_statement(
        &mut self,
        stmt: Statement,
        mut value: Vec<u8>,
        name: &'static str,
        num_records: usize,
    ) {
        // Nothing more can reach the table through this transaction, so pushing
        // the rest of the batch at it only produces more failures to report.
        // The whole transaction will eventually be retried. After a stop of the
        // pipeline, the worker writes nothing more.
        if self.transaction_state != TransactionState::Open || self.controller_requested_shutdown()
        {
            return;
        }

        let Err(error) = self.exec_statement_inner(stmt, &mut value, name, num_records) else {
            return;
        };

        // Retrying the statement here cannot work: recovering takes a new
        // transaction and a fresh encode, which `write_batch` drives.  Until
        // then, the connector is unhealthy.  If `write_batch` gives up, then
        // `batch_end` reports the dropped batch as an error.
        if self.transaction_state == TransactionState::Lost {
            let code = sqlstate_of(&error);
            tracing::warn!(
                "postgres: worker-thread-{} could not run a statement (SQLSTATE {code}), so it \
                 writes the batch again; the error text is in the log at the debug level",
                self.health.worker
            );
            tracing::debug!(
                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                "postgres: worker-thread-{} could not run a statement: {}",
                self.health.worker,
                debug_detail(&format!("{error:#}"))
            );
            self.report_unhealthy(&error);
            return;
        }

        // The server rejected the statement, so the batch is dropped.  Report
        // the server's diagnosis, which the failed commit does not have.
        let Some(controller) = self.controller.upgrade() else {
            tracing::warn!("controller is shutting down: aborting");
            return;
        };
        controller.output_transport_error(
            self.endpoint_id,
            &self.endpoint_name,
            false,
            error,
            Some("pg_exec"),
        );
    }

    fn exec_statement_inner(
        &mut self,
        stmt: Statement,
        value: &mut Vec<u8>,
        name: &'static str,
        num_records: usize,
    ) -> AnyResult<()> {
        if value.last() != Some(&b']') {
            value.push(b']');
        }

        if value.len() <= 2 {
            return Ok(());
        }

        let v: &str = std::str::from_utf8(value.as_slice())
            .map_err(|e| anyhow!("record contains non utf-8 characters: {e}"))?;

        let result = {
            let _call = self.health.call(name);
            self.transaction()?.execute(&stmt, &[&v])
        };

        if let Err(e) = result {
            let error = BackoffError::from(e);
            let retry = error.should_retry();
            let source = error.into_source();
            self.transaction_state = if retry {
                self.lost_cause = Some(TransactionLossCause::statement_failed(&source));
                TransactionState::Lost
            } else {
                TransactionState::Rejected
            };
            self.discard_attempt_counts();
            return Err(statement_error(name, num_records, v, source).into());
        }

        // Count what this statement wrote. The transaction still has to commit
        // for any of it to survive, which `batch_end_inner` decides.
        self.num_bytes += v.len();
        self.num_rows += num_records;

        // Report progress: these records have now been sent to postgres within
        // the open transaction.  The endpoint resets the counter to 0 at batch
        // boundaries (start, successful commit, failed commit).
        self.records_written
            .fetch_add(num_records as u64, Ordering::Relaxed);

        value.clear();
        value.push(b'[');

        Ok(())
    }

    fn flush_insert(&mut self) {
        flush_op!(
            self,
            buf = insert_buf,
            counter = inserts,
            stmt = insert,
            name = "insert"
        );
    }

    fn insert(&mut self, mut value: Vec<u8>) {
        buffer_op!(
            self,
            buf = insert_buf,
            counter = inserts,
            stmt = insert,
            flush_fn = flush_insert,
            name = "insert",
            value = value
        );
    }

    fn flush_upsert(&mut self) {
        flush_op!(
            self,
            buf = upsert_buf,
            counter = upserts,
            stmt = upsert,
            name = "upsert"
        );
    }

    fn upsert(&mut self, mut value: Vec<u8>) {
        buffer_op!(
            self,
            buf = upsert_buf,
            counter = upserts,
            stmt = upsert,
            flush_fn = flush_upsert,
            name = "upsert",
            value = value
        );
    }

    fn flush_delete(&mut self) {
        flush_op!(
            self,
            buf = delete_buf,
            counter = deletes,
            stmt = delete,
            name = "delete"
        );
    }

    fn delete(&mut self, mut value: Vec<u8>) {
        buffer_op!(
            self,
            buf = delete_buf,
            counter = deletes,
            stmt = delete,
            flush_fn = flush_delete,
            name = "delete",
            value = value
        );
    }

    fn flush(&mut self) {
        self.flush_delete();
        self.flush_insert();
        self.flush_upsert();
    }

    /// Drops the counts of an attempt whose transaction did not commit, and
    /// takes its rows out of the live count that the workers share.
    fn discard_attempt_counts(&mut self) {
        let rows = std::mem::take(&mut self.num_rows) as u64;
        self.num_bytes = 0;
        if rows != 0 {
            // Saturate: the endpoint sets the live count to 0 at batch boundaries.
            self.records_written
                .update(Ordering::Relaxed, Ordering::Relaxed, |total| {
                    total.saturating_sub(rows)
                });
        }
    }

    /// Drops the rows that are in the buffers and not yet in a statement.
    fn clear_buffers(&mut self) {
        self.insert_buf.clear();
        self.upsert_buf.clear();
        self.delete_buf.clear();
        self.inserts = 0;
        self.upserts = 0;
        self.deletes = 0;
    }

    /// Opens a new connection and prepares the statements on it.
    ///
    /// This replaces a session that still answers too. Such a session can be
    /// of no use: after a failover, a pooler can hold a session on the old
    /// primary, which accepts queries and rejects each write.
    ///
    /// On an error, the worker has no connection.
    fn retry_connecting(&mut self) -> Result<(), ReconnectError> {
        if self.controller.upgrade().is_none() {
            tracing::warn!("controller is shutting down: aborting");
            return Ok(());
        };

        // The transaction is lost, so drop what it had written from the
        // count. Release it before the client that it borrows goes away.
        self.discard_transaction();
        self.discard_attempt_counts();

        // Close the old session before the new one logs in. The server or a
        // pooler can limit the connections of the role, and the old session
        // then holds the slot that the new one needs.
        self.client = None;
        let mut client = connect(
            &self.config,
            &self.endpoint_name,
            ConnectionPhase::Reconnect,
            &self.health,
        )
        .map_err(|error| ReconnectError {
            error,
            prepare: false,
        })?;

        // Keep the client only together with its statements: the statements
        // of the old session do not exist in the new one.
        self.prepared_statements = PreparedStatements::new(
            &self.key_schema,
            &self.value_schema,
            &self.config,
            &mut client,
            || self.health.call("prepare"),
        )
        .map_err(|e| ReconnectError {
            error: e.context(format!(
                "postgres: error preparing statements after reconnecting to postgres
These statements were successfully prepared before reconnecting. Does the table {} still exist?",
                self.table
            )),
            prepare: true,
        })?;
        self.client = Some(client);

        tracing::info!(
            "postgres: worker-thread-{} successfully reconnected to postgres",
            self.health.worker
        );

        Ok(())
    }

    /// Reconnects, and waits for as long as the server or the pooler is not
    /// available.
    fn retry_connecting_with_backoff(&mut self) -> Reconnect {
        let mut n_retries = 1;

        loop {
            if self.shutting_down() {
                tracing::warn!("controller is shutting down: aborting");
                return Reconnect::GaveUp(None);
            }

            tracing::info!(
                "worker-thread-{} retrying to connect to postgres",
                self.health.worker
            );
            match self.retry_connecting() {
                Ok(_) => return Reconnect::Connected,
                Err(e) => {
                    // Only a failure that ends the loop leaves the endpoint
                    // unable to reach postgres.
                    let retry = e.error.should_retry();
                    let server_answered = e.prepare && e.error.session_stays_open();
                    let code = sqlstate(&e.error);
                    let error = e.error.inner();
                    tracing::warn!(
                        "postgres: worker-thread-{} could not connect again (attempt \
                         {n_retries}, SQLSTATE {code}); the error text is in the log at the \
                         debug level",
                        self.health.worker
                    );
                    tracing::debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "postgres: worker-thread-{} could not connect again: {}",
                        self.health.worker,
                        debug_detail(&format!("{error:#}"))
                    );
                    if !retry {
                        // `batch_end` reports the dropped batch as an error.
                        // Only a failed prepare is permanent here: a
                        // reconnect waits out each failure to connect.
                        return Reconnect::GaveUp(Some(error.context(format!(
                            "gave up writing to table {:?} because a new connection to \
                             PostgreSQL could not prepare the statements of the connector, for \
                             a cause that cannot go away, so these rows were dropped",
                            self.table
                        ))));
                    }
                    // The attempt number makes each failure a new report.
                    self.report_unhealthy(&anyhow!(
                        "could not connect again (attempt {n_retries}): {error:#}"
                    ));
                    // The server is there and did not prepare a statement,
                    // for example because of a lock on the table. A wait here
                    // for the server to come back has no end, so the failure
                    // counts as an attempt to write the batch.
                    if server_answered {
                        return Reconnect::Failed(error);
                    }
                }
            }

            if !self.backoff_unless_shutdown(Self::backoff_after(n_retries)) {
                tracing::warn!("controller is shutting down: aborting");
                return Reconnect::GaveUp(None);
            }
            n_retries = n_retries.saturating_add(1);
        }
    }

    /// How long to wait before the next attempt, after `failures` in a row.
    fn backoff_after(failures: u32) -> Duration {
        Duration::from_secs(failures.into()).min(Duration::from_secs(60))
    }

    /// How long to wait before attempt number `attempt` to write a batch,
    /// where 0 is the first attempt.
    ///
    /// The first new attempt does not wait: a lost connection or a deadlock is
    /// usually gone at once. A failure on a session that stays open, such as a
    /// server that is read-only after a failover, needs time to go away.
    fn write_attempt_wait(attempt: u64) -> Duration {
        Self::backoff_after(attempt.saturating_sub(1).min(u32::MAX.into()) as u32)
    }

    /// Names attempt number `attempt` in a log line, where 0 is the first.
    fn attempt_label(&self, attempt: u64) -> String {
        match self.config.max_write_attempts() {
            u64::MAX => format!("attempt {}", attempt + 1),
            max => format!("attempt {} of {max}", attempt + 1),
        }
    }

    /// Reports the connector as unhealthy while it cannot write. The endpoint
    /// reports it as healthy again when a batch commits.
    fn report_unhealthy(&self, error: &anyhow::Error) {
        self.health
            .endpoint
            .lock()
            .failure(self.health.worker, error);
    }

    /// Whether the pipeline has been asked to stop.
    ///
    /// The endpoint runs on the controller's output thread and blocks there
    /// for this worker's reply, and that output thread is a DBSP aux thread
    /// that `RuntimeHandle::kill` joins.  So this has to report a kill of the
    /// runtime as well as a `Terminated` controller, which is what
    /// [ControllerInner::shutdown_token] does: a checkpoint that fails in a worker
    /// kills the circuit from the circuit thread, the thread that would
    /// otherwise set `Terminated`, and the reconnect loop this gates is
    /// unbounded.
    fn shutting_down(&self) -> bool {
        self.controller
            .upgrade()
            .is_none_or(|controller| controller.shutdown_token().is_cancelled())
    }

    /// Whether the pipeline of this worker stopped. Unlike [`Self::shutting_down`],
    /// false for a worker built with no controller, as in tests.
    fn controller_requested_shutdown(&self) -> bool {
        self.had_controller && self.shutting_down()
    }

    /// Waits `duration` before the next connection attempt, giving up as soon as
    /// the pipeline is asked to stop. Returns whether the wait ran to completion.
    fn backoff_unless_shutdown(&self, duration: Duration) -> bool {
        let mut remaining = duration;
        while !remaining.is_zero() {
            if self.shutting_down() {
                return false;
            }
            let slice = remaining.min(SHUTDOWN_POLL_INTERVAL);
            std::thread::sleep(slice);
            remaining -= slice;
        }
        true
    }

    /// Opens the transaction for a new batch.
    ///
    /// A batch whose transaction does not open is not lost here. This marks
    /// the transaction [`TransactionState::Lost`], so that the worker runs no
    /// statement for the batch, and [`Self::write_batch`] writes the batch from
    /// the start when the batch ends. `write_batch` opens the connection again
    /// if that is necessary. A transaction that did not open uses none of the
    /// attempts that `max_retries` allows.
    fn start_batch(&mut self) {
        let Err(error) = self.batch_start_inner() else {
            return;
        };
        self.transaction_state = TransactionState::Lost;
        self.lost_cause = Some(TransactionLossCause::ConnectionFailed(error.message()));

        // `write_batch` reports the connector as unhealthy and writes the
        // batch again.
        tracing::warn!(
            "postgres: worker-thread-{} could not start a transaction (SQLSTATE {}), so it \
             writes the batch again; the error text is in the log at the debug level",
            self.health.worker,
            sqlstate(&error)
        );
        tracing::debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "postgres: worker-thread-{} could not start a transaction: {}",
            self.health.worker,
            debug_detail(&format!("{:#}", error.inner()))
        );
    }

    fn batch_start_inner(&mut self) -> Result<(), BackoffError> {
        // Skip the controller check in test/bench mode.
        #[cfg(not(any(test, feature = "testing", feature = "bench-mode")))]
        if self.controller.upgrade().is_none() {
            tracing::warn!("controller is shutting down: aborting");
            return Ok(());
        }

        // Roll back and release anything a previous batch left open before
        // borrowing the client again. The transmute below hides that borrow from
        // the compiler, so it is on this function to keep two of them from
        // overlapping.
        self.discard_transaction();
        self.discard_attempt_counts();

        let client = self.client.as_mut().ok_or_else(|| {
            BackoffError::Temporary(anyhow!(
                "the worker has no connection to PostgreSQL, because it could not open \
                 one again after an earlier failure"
            ))
        })?;
        let txn = {
            let _call = self.health.call("BEGIN");
            client.transaction()?
        };

        // SAFETY: The transaction borrows `self.client`. Both live on this
        // worker's dedicated thread and never move. The borrow ends before the
        // next one begins: `batch_end_inner` commits or rolls the transaction
        // back, and the line above releases it on the paths that do not reach
        // `batch_end_inner`.
        let transaction: postgres::Transaction<'static> = unsafe { std::mem::transmute(txn) };
        self.transaction = Some(transaction);

        self.batch_rows = 0;
        self.transaction_state = TransactionState::Open;

        Ok(())
    }

    /// Flush remaining buffers, commit the transaction, and return (bytes, rows) written.
    fn batch_end_inner(&mut self) -> Result<(usize, usize), BackoffError> {
        if self.transaction_state == TransactionState::EncodeFailed {
            self.clear_buffers();
            self.discard_attempt_counts();
            let rollback = self
                .transaction
                .take()
                .map(|transaction| self.health.rollback_error_text(transaction))
                .unwrap_or_default();
            return Err(BackoffError::Permanent(anyhow!(
                "a row for table {:?} could not be encoded, so this writer thread wrote \
                 none of its rows of the current batch. The encode failure is reported \
                 as a separate error.{rollback}",
                self.table
            )));
        }
        self.flush();

        // Do not try to commit a transaction the server has already discarded:
        // report a retryable failure so that the batch is written again.
        if self.transaction_state == TransactionState::Lost {
            self.discard_transaction();
            self.discard_attempt_counts();
            let cause = self.lost_cause.take().unwrap_or_else(|| {
                TransactionLossCause::ConnectionFailed(
                    "the connection to PostgreSQL dropped".to_owned(),
                )
            });
            return Err(cause.lost_transaction_error(&self.table));
        }

        let transaction = self.transaction.take().ok_or_else(|| {
            BackoffError::Permanent(anyhow!(
                "postgres: attempted to commit a transaction that hasn't been started"
            ))
        })?;

        // Roll back explicitly rather than committing: Postgres would answer the
        // commit with `ROLLBACK` and no error, which would report the rows this
        // transaction wrote as written when they were all discarded.
        if self.transaction_state == TransactionState::Rejected {
            self.discard_attempt_counts();
            let rollback = self.health.rollback_error_text(transaction);
            return Err(BackoffError::Permanent(anyhow!(
                "PostgreSQL rejected one of the statements writing to table {:?} and \
                 aborted the transaction, so {} row(s) from the current batch were \
                 dropped. The rejected statement is reported as a separate \
                 error.{rollback}",
                self.table,
                self.batch_rows,
            )));
        }

        // A stop cannot cancel a COMMIT that the worker has already sent.
        if self.controller_requested_shutdown() {
            self.discard_attempt_counts();
            let message = "the pipeline stopped before PostgreSQL committed the batch. \
                           Check the target table before replaying the batch.";
            return Err(BackoffError::Permanent(
                match self.health.rollback(transaction) {
                    Ok(()) => anyhow!(message),
                    Err(e) => anyhow!("{message} The rollback also failed: {e}"),
                },
            ));
        }

        let committed = {
            let _call = self.health.call("COMMIT");
            transaction.commit()
        };
        committed.inspect_err(|_| self.discard_attempt_counts())?;

        let num_bytes = std::mem::take(&mut self.num_bytes);
        let num_rows = std::mem::take(&mut self.num_rows);

        Ok((num_bytes, num_rows))
    }

    /// Write the current batch, and write it again from the start if the
    /// transaction is lost partway: the connection drops, or a statement fails
    /// with an error that [`BackoffError`] classifies as temporary.
    ///
    /// Losing the transaction rolls it back, so the rows it held are
    /// gone and the payloads that carried them have been drained from the
    /// buffers. Writing the batch again from [`Self::pending_batch`] is what
    /// keeps it from being lost, and is safe precisely because the rollback
    /// returned the table to its pre-batch state.
    ///
    /// Each new attempt uses a new connection, see [`Self::retry_connecting`].
    ///
    /// A failure that is not retryable ends the batch: rewriting it would hit
    /// the same error, so the caller reports it instead.
    ///
    /// If the connection drops during COMMIT, the server may have committed
    /// the batch even though the worker did not receive the reply. In
    /// `materialized` mode a retry writes the same view values, but an UPDATE
    /// (including ON CONFLICT DO UPDATE) evaluates column defaults again.
    /// In `cdc` mode a retry can append duplicate rows.
    fn write_batch(&mut self) -> AnyResult<(usize, usize)> {
        let Some(pending) = self.pending_batch.take() else {
            return Ok((0, 0));
        };

        // An attempt counts when its transaction started: `max_retries` limits
        // the attempts to write through a connection that opens. A start that
        // fails is a connection that does not open, so it uses no attempt, and
        // the worker waits for it as for a server that is not available.
        let mut failed_starts: u32 = 0;
        let mut last_error = None;
        if self.transaction.is_none() {
            failed_starts = 1;
            let error = match self.lost_cause.take() {
                Some(TransactionLossCause::ConnectionFailed(cause)) => anyhow!(cause),
                Some(cause) => cause.lost_transaction_error(&self.table).into_source(),
                None => anyhow!("the transaction did not start"),
            };
            self.report_unhealthy(&error);
            last_error = Some(error);
        }

        let max_attempts = self.config.max_write_attempts();
        let mut attempt = 0;
        while attempt < max_attempts {
            if let Some(previous_error) = last_error.take() {
                // The first new start does not wait: a session that ended
                // while it was idle is usually replaced at once.
                let wait = Self::backoff_after(failed_starts.saturating_sub(1))
                    .max(Self::write_attempt_wait(attempt));
                let reconnect = if self.backoff_unless_shutdown(wait) {
                    self.retry_connecting_with_backoff()
                } else {
                    Reconnect::GaveUp(None)
                };
                match reconnect {
                    Reconnect::Connected => (),
                    Reconnect::Failed(error) => {
                        attempt += 1;
                        failed_starts = 0;
                        last_error = Some(error);
                        continue;
                    }
                    Reconnect::GaveUp(Some(error)) => return Err(error),
                    Reconnect::GaveUp(None) => {
                        return Err(batch_error_context(
                            previous_error,
                            format!(
                                "the pipeline stopped before the rows for table {:?} could be \
                                 written again; the last failure was",
                                self.table
                            ),
                        ));
                    }
                }

                match self.batch_start_inner() {
                    Ok(()) => failed_starts = 0,
                    Err(e) if e.should_retry() => {
                        let code = sqlstate(&e);
                        let error = e.inner();
                        tracing::error!(
                            "postgres: worker-thread-{} could not start a batch again (SQLSTATE \
                             {code}); the error text is in the log at the debug level",
                            self.health.worker,
                        );
                        tracing::debug!(
                            target: feldera_types::constants::USER_DATA_LOG_TARGET,
                            "postgres: worker-thread-{} could not start a batch again: {}",
                            self.health.worker,
                            debug_detail(&format!("{error:#}"))
                        );
                        self.report_unhealthy(&error);
                        last_error = Some(error);
                        failed_starts = failed_starts.saturating_add(1);
                        continue;
                    }
                    Err(e) => return Err(e.inner()),
                }
                self.encode_batch_again(&pending)?;
            }

            match self.batch_end_inner() {
                Ok(totals) => return Ok(totals),
                Err(e) if e.should_retry() => {
                    let code = sqlstate(&e);
                    let error = e.into_source();
                    tracing::error!(
                        "postgres: worker-thread-{} lost its transaction while writing a batch \
                         ({}, SQLSTATE {code}); the error text is in the log at the debug level",
                        self.health.worker,
                        self.attempt_label(attempt),
                    );
                    tracing::debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "postgres: worker-thread-{} lost its transaction while writing a batch: {}",
                        self.health.worker,
                        debug_detail(&format!("{error:#}"))
                    );
                    self.report_unhealthy(&error);
                    last_error = Some(error);
                    attempt += 1;
                }
                Err(e) => return Err(e.inner()),
            }
        }

        let attempts = match max_attempts {
            1 => "1 attempt".to_owned(),
            n => format!("{n} attempts"),
        };
        Err(batch_error_context(
            last_error.expect("the loop records a failure before it gives up"),
            format!(
                "gave up writing to table {:?} after {attempts}, so these rows \
                 were dropped; set `max_retries` higher, or remove it to write a batch again \
                 until it succeeds; the last failure was",
                self.table
            ),
        ))
    }

    /// Encodes the retained batch again, into the transaction that
    /// [`Self::batch_start_inner`] opened.
    fn encode_batch_again(&mut self, pending: &PendingBatch) -> AnyResult<()> {
        // The buffers may hold a partly built payload from the failed attempt.
        // `batch_start_inner` resets the counts and the transaction state.
        self.clear_buffers();

        let result = match pending.range.cursor() {
            Ok(mut cursor) => self.encode_cursor(cursor.as_mut(), &pending.extra_columns),
            Err(e) => Err(e),
        };

        // Encoding fails on serialization, which will fail the same way
        // however many times the batch is written again, or on reading the
        // batch, which the worker does not retry either.
        if let Err(e) = result {
            // This ends the batch, and no one downstream commits or rolls back
            // the transaction just opened, so release it here rather than leave
            // the session idle in a transaction until the next batch starts.
            self.discard_transaction();
            self.discard_attempt_counts();
            return Err(e);
        }

        Ok(())
    }

    /// Encode records from the cursor into postgres within the current transaction.
    fn encode_cursor(
        &mut self,
        cursor: &mut dyn SerCursor,
        extra_columns: &BTreeMap<String, Option<serde_json::Value>>,
    ) -> anyhow::Result<()> {
        while cursor.key_valid() {
            let op = match indexed_operation_type(self.view_name(), self.index_name(), cursor) {
                Ok(op) => op,
                Err(e) => {
                    if let Some(controller) = self.controller.upgrade() {
                        controller.output_transport_error(
                            self.endpoint_id,
                            &self.endpoint_name,
                            false,
                            e,
                            Some("pg_uniqueness_violation"),
                        );
                    }
                    None
                }
            };
            if let Some(op) = op {
                cursor.rewind_vals();
                match op {
                    IndexedOperationType::Insert => {
                        let mut buf = Vec::new();
                        cursor.serialize_val(&mut buf)?;
                        self.serialize_extra_columns(&mut buf, extra_columns)?;

                        if self.is_cdc() {
                            self.serialize_cdc_fields(op, &mut buf)?;
                        }
                        self.insert(buf);
                    }
                    IndexedOperationType::Delete => {
                        let mut buf: Vec<u8> = Vec::new();

                        if self.is_cdc() {
                            cursor.serialize_val(&mut buf)?;
                            self.serialize_extra_columns(&mut buf, extra_columns)?;
                            self.serialize_cdc_fields(op, &mut buf)?;
                        } else {
                            cursor.serialize_key(&mut buf)?;
                        }

                        self.delete(buf);
                    }
                    IndexedOperationType::Upsert => {
                        if cursor.weight() < 0 {
                            cursor.step_val();
                        }

                        let mut buf: Vec<u8> = Vec::new();
                        cursor.serialize_val(&mut buf)?;
                        self.serialize_extra_columns(&mut buf, extra_columns)?;
                        if self.is_cdc() {
                            self.serialize_cdc_fields(op, &mut buf)?;
                        }
                        self.upsert(buf);
                    }
                };

                // One row buffered, counted whether or not its statement runs.
                self.batch_rows += 1;
            }

            cursor.step_key()?;
        }

        Ok(())
    }

    fn serialize_cdc_fields(
        &self,
        op: IndexedOperationType,
        buf: &mut Vec<u8>,
    ) -> Result<(), anyhow::Error> {
        let op = match op {
            IndexedOperationType::Insert => "i",
            IndexedOperationType::Delete => "d",
            IndexedOperationType::Upsert => "u",
        };

        buf.pop(); // Remove the trailing '}'

        // Insert CDC fields
        write!(buf, r#","{}":"{}""#, self.config.cdc_op_column, op)
            .context("failed when encoding CDC op field")?;
        write!(
            buf,
            r#","{}":{}"#,
            self.config.cdc_ts_column,
            chrono::Utc::now().timestamp_micros()
        )
        .context("failed when encoding CDC TS field")?;

        buf.push(b'}'); // Re-add the trailing '}'

        Ok(())
    }

    fn serialize_extra_columns(
        &self,
        buf: &mut Vec<u8>,
        extra_columns: &BTreeMap<String, Option<serde_json::Value>>,
    ) -> Result<(), anyhow::Error> {
        if extra_columns.is_empty() {
            return Ok(());
        }

        let brace = buf.pop(); // Remove the trailing '}'

        debug_assert_eq!(brace, Some(b'}'));

        for (key, value) in extra_columns {
            write!(
                buf,
                r#",{}:{}"#,
                serde_json::to_string(key).unwrap(),
                serde_json::to_string(value).unwrap()
            )
            .context("failed when encoding extra columns")?;
        }
        buf.push(b'}'); // Re-add the trailing '}'
        Ok(())
    }
}

impl PostgresWorker {
    /// Opens the transaction and encodes the part of the batch into it. A part
    /// with no rows opens no transaction. Keeps the part, so that
    /// [`Self::write_batch`] can write it again.
    fn encode(&mut self, pending: PendingBatch) -> AnyResult<()> {
        // If the cursor fails to open, the encode error is the only report for this part.
        let mut cursor = pending.range.cursor()?;
        if !cursor.key_valid() {
            return Ok(());
        }

        self.start_batch();
        let result = if self.transaction_state == TransactionState::Lost {
            Ok(())
        } else {
            self.encode_cursor(cursor.as_mut(), &pending.extra_columns)
                .inspect_err(|_| self.transaction_state = TransactionState::EncodeFailed)
        };
        drop(cursor);
        self.pending_batch = Some(pending);
        result
    }

    fn run(
        mut self,
        cmd_rx: crossbeam::channel::Receiver<WorkerCommand>,
        result_tx: crossbeam::channel::Sender<AnyResult<(usize, usize)>>,
    ) {
        while let Ok(cmd) = cmd_rx.recv() {
            match cmd {
                WorkerCommand::Encode(pending) => {
                    if let Err(error) = self.encode(pending)
                        && let Some(controller) = self.controller.upgrade()
                        && !controller.shutdown_token().is_cancelled()
                    {
                        controller.encode_error(
                            self.endpoint_id,
                            &self.endpoint_name,
                            anyhow!("worker-thread-{}: {error:#}", self.health.worker),
                            Some("encoder_error"),
                        );
                    }
                }
                WorkerCommand::BatchEnd => {
                    let result = self.write_batch();
                    self.clear_buffers();
                    debug_assert!(
                        self.transaction.is_none(),
                        "worker-thread-{} finished a batch with its transaction still open",
                        self.health.worker
                    );
                    if result_tx.send(result).is_err() {
                        break;
                    }
                }
                WorkerCommand::Shutdown => break,
            }
        }
    }
}

struct WorkerHandle {
    cmd_tx: crossbeam::channel::Sender<WorkerCommand>,
    result_rx: crossbeam::channel::Receiver<AnyResult<(usize, usize)>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// Why the endpoint gave up on a send to a worker or on its reply.
enum WorkerWaitError {
    /// The pipeline stopped.
    Stopped,
    /// The worker thread ended.
    Disconnected,
}

impl WorkerHandle {
    /// Sends `command` to the worker. Gives up when the pipeline stops: the
    /// channel can be full when the worker is in a call that does not return.
    fn send(
        &self,
        mut command: WorkerCommand,
        shutdown: Option<&CancellationToken>,
    ) -> Result<(), WorkerWaitError> {
        while !shutdown.is_some_and(CancellationToken::is_cancelled) {
            match self.cmd_tx.send_timeout(command, SHUTDOWN_POLL_INTERVAL) {
                Ok(()) => return Ok(()),
                Err(SendTimeoutError::Disconnected(_)) => {
                    return Err(WorkerWaitError::Disconnected);
                }
                Err(SendTimeoutError::Timeout(unsent)) => command = unsent,
            }
        }
        Err(WorkerWaitError::Stopped)
    }

    /// Waits for the reply of the worker. While it waits, it lets `health`
    /// report a database call of a worker that does not return. Gives up when
    /// the pipeline stops, and then leaves a late reply in the channel.
    fn reply(
        &self,
        health: &Mutex<EndpointHealth>,
        shutdown: Option<&CancellationToken>,
    ) -> Result<AnyResult<(usize, usize)>, WorkerWaitError> {
        let mut next_report = Instant::now() + Duration::from_secs(1);
        while !shutdown.is_some_and(CancellationToken::is_cancelled) {
            let now = Instant::now();
            if now >= next_report {
                health.lock().evaluate(now);
                next_report = now + Duration::from_secs(1);
            }
            match self.result_rx.recv_timeout(SHUTDOWN_POLL_INTERVAL) {
                Ok(reply) => return Ok(reply),
                Err(RecvTimeoutError::Disconnected) => return Err(WorkerWaitError::Disconnected),
                Err(RecvTimeoutError::Timeout) => (),
            }
        }
        Err(WorkerWaitError::Stopped)
    }
}

/// Coordinates N parallel `PostgresWorker`s, each on its own thread.
///
/// Incoming batches are partitioned by key range so each worker handles
/// a disjoint slice of the data.
pub struct PostgresOutputEndpoint {
    endpoint_id: EndpointId,
    endpoint_name: String,
    config: PostgresWriterConfig,
    extra_columns: Arc<RwLock<BTreeMap<String, Option<serde_json::Value>>>>,
    controller: Weak<ControllerInner>,
    shutdown_token: Option<CancellationToken>,
    handles: Vec<WorkerHandle>,
    health: Arc<Mutex<EndpointHealth>>,
    txn_start: std::time::Instant,
    num_bytes: usize,
    num_rows: usize,
    /// Running count of records sent to postgres in the current batch, shared
    /// across all worker threads.  Registered with the controller's metrics
    /// during construction; reset to 0 at batch boundaries.
    records_written: Arc<AtomicU64>,
}

/// Commands supported by the Postgres output connector.
#[derive(Deserialize)]
enum PostgresOutputEndpointCommand {
    /// Set the values of a subset of extra columns.
    #[serde(rename = "set_extra_columns")]
    SetExtraColumns(BTreeMap<String, Option<serde_json::Value>>),
}

struct PostgresOutputEndpointCommandHandler {
    extra_columns: Arc<RwLock<BTreeMap<String, Option<serde_json::Value>>>>,
    allowed_extra_column_names: HashSet<String>,
}

impl PostgresOutputEndpointCommandHandler {
    fn new(
        extra_columns: Arc<RwLock<BTreeMap<String, Option<serde_json::Value>>>>,
        config: &PostgresWriterConfig,
    ) -> Self {
        Self {
            extra_columns,
            allowed_extra_column_names: config
                .extra_columns
                .iter()
                .filter(|column| column.is_runtime_value())
                .map(|column| column.name().to_owned())
                .collect(),
        }
    }
}

impl CommandHandler for PostgresOutputEndpointCommandHandler {
    fn command(&self, command: serde_json::Value) -> AnyResult<serde_json::Value> {
        let command = serde_json::from_value::<PostgresOutputEndpointCommand>(command.clone())
            .map_err(|e| {
                ErrorWithUserData::new(
                    "Postgres output connector could not parse the command.",
                    &command.to_string(),
                    Some(e.into()),
                )
            })?;

        match command {
            PostgresOutputEndpointCommand::SetExtraColumns(extra_columns) => {
                let unknown: Vec<&str> = extra_columns
                    .keys()
                    .filter(|k| !self.allowed_extra_column_names.contains(*k))
                    .map(|s| s.as_str())
                    .collect();
                if !unknown.is_empty() {
                    let mut allowed: Vec<&str> = self
                        .allowed_extra_column_names
                        .iter()
                        .map(|s| s.as_str())
                        .collect();
                    allowed.sort_unstable();
                    bail!(
                        "set_extra_columns: unknown column name(s) {unknown:?}; allowed names from connector config field `extra_columns` are {allowed:?}"
                    );
                }

                let mut configured_extra_columns = self.extra_columns.write();
                for (key, value) in extra_columns {
                    configured_extra_columns.insert(key, value);
                }
                Ok(serde_json::to_value(&*configured_extra_columns)
                    .expect("Postgres output connector failed to serialize response"))
            }
        }
    }
}

impl Drop for PostgresOutputEndpoint {
    fn drop(&mut self) {
        let threads: Vec<_> = self
            .handles
            .drain(..)
            .enumerate()
            .filter_map(|(worker, handle)| {
                let _ = handle.cmd_tx.try_send(WorkerCommand::Shutdown);
                handle.thread.map(|thread| (worker, thread))
            })
            .collect();
        let deadline = self
            .shutdown_token
            .as_ref()
            .map(|_| Instant::now() + WORKER_SHUTDOWN_TIMEOUT);
        for (worker, thread) in threads {
            if let Some(deadline) = deadline {
                while !thread.is_finished() {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    std::thread::sleep(remaining.min(Duration::from_millis(10)));
                }
                if !thread.is_finished() {
                    tracing::warn!(
                        "postgres: worker-thread-{worker} of endpoint {:?} is in a call to PostgreSQL \
                         that does not return; the thread ends with the pipeline process",
                        self.endpoint_name
                    );
                    continue;
                }
            }
            let _ = thread.join();
        }
    }
}

/// Ensures `config.extra_columns` names no column twice and no column of `value_schema`.
fn validate_extra_columns_against_value_schema(
    endpoint_name: &str,
    config: &PostgresWriterConfig,
    value_schema: &Relation,
) -> Result<(), ControllerError> {
    let value_sql_names: HashSet<String> = value_schema
        .fields
        .iter()
        .map(|f| f.name.name().to_lowercase())
        .collect();

    let mut seen = HashSet::new();
    for column in &config.extra_columns {
        let name = column.name();
        if !seen.insert(name) {
            return Err(ControllerError::invalid_transport_configuration(
                endpoint_name,
                &format!("duplicate name in connector config field 'extra_columns': {name:?}"),
            ));
        }
        if value_sql_names.contains(&name.to_lowercase()) {
            return Err(ControllerError::invalid_transport_configuration(
                endpoint_name,
                &format!(
                    "connector config 'extra_columns' includes {name:?}, which is already a column in the output view; \
                     extra columns must not duplicate view columns"
                ),
            ));
        }
    }
    Ok(())
}

/// What the PostgreSQL catalog says about the columns that the connector sets
/// to `DEFAULT` on update.
#[derive(Debug, PartialEq, Eq)]
enum UpdateDefaults {
    /// Each column has a default, or the configuration has no such column.
    Present,
    /// These columns have no default, in the order of `extra_columns`.
    Missing(Vec<String>),
    /// The catalog gives no answer, for the reason in the text.
    Unknown(String),
}

/// One row for each column name in `$2`: the kind of the relation `$1`, the
/// name, and whether `SET column = DEFAULT` has a value to use. The last
/// field is NULL when the relation has no such column. The query returns no
/// row when the session does not find the relation.
///
/// The server compares the names, with its own length limit and encoding.
/// Each name has its schema, so that the `search_path` cannot change it.
///
/// | Source of the value | Catalog field |
/// |---|---|
/// | `DEFAULT`, `serial`, generation expression | `atthasdef` |
/// | Identity | `attidentity` |
/// | Default of the type, for a domain | `typdefault`, `typdefaultbin` |
const UPDATE_DEFAULTS_QUERY: &str = "\
    SELECT c.relkind::pg_catalog.text, p.column_name, \
           CASE WHEN a.attnum IS NOT NULL THEN \
               a.atthasdef OR a.attidentity <> '' \
               OR t.typdefault IS NOT NULL OR t.typdefaultbin IS NOT NULL \
           END \
    FROM pg_catalog.pg_class c \
    CROSS JOIN pg_catalog.unnest($2::pg_catalog.text[]) AS p(column_name) \
    LEFT JOIN pg_catalog.pg_attribute a \
        ON a.attrelid = c.oid AND a.attname = p.column_name::pg_catalog.name \
           AND a.attnum > 0 AND NOT a.attisdropped \
    LEFT JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
    WHERE c.oid = pg_catalog.to_regclass($1::pg_catalog.text)";

/// SQLSTATEs of a server that is there and cannot run [`UPDATE_DEFAULTS_QUERY`]:
/// the role cannot read the catalog, or the database only resembles PostgreSQL.
///
/// | SQLSTATE | Meaning |
/// |---|---|
/// | 0A000 | Feature not supported |
/// | 3F000 | No such schema |
/// | 42501 | Insufficient privilege |
/// | 42601 | Syntax error |
/// | 42703 | No such column, for example `attidentity` before PostgreSQL 10 |
/// | 42704 | No such object |
/// | 42883 | No such function or operator |
/// | 42P01 | No such catalog table |
const CATALOG_UNAVAILABLE: [&str; 8] = [
    "0A000", "3F000", "42501", "42601", "42703", "42704", "42883", "42P01",
];

/// Whether an error of the catalog query means that the catalog gives no
/// answer, while the server and the session are in order.
fn catalog_unavailable(session_stays_open: bool, sqlstate: &str) -> bool {
    session_stays_open && CATALOG_UNAVAILABLE.contains(&sqlstate)
}

/// Reads from the catalog, with `query`, whether PostgreSQL has a default for
/// each column that the connector sets to `DEFAULT` on update. Runs no query
/// when the configuration has no such column.
fn update_defaults(
    client: &mut Client,
    config: &PostgresWriterConfig,
    query: &str,
) -> Result<UpdateDefaults, BackoffError> {
    let columns: Vec<&str> = config
        .extra_columns
        .iter()
        .filter_map(|column| match column {
            PostgresExtraColumn::Policy(policy)
                if matches!(policy.on_update, Some(PostgresColumnUpdate::Default)) =>
            {
                Some(policy.name.as_str())
            }
            _ => None,
        })
        .collect();
    if columns.is_empty() {
        return Ok(UpdateDefaults::Present);
    }

    // The spelling of the prepared statements, so that the session resolves
    // it to the same table.
    let table = format!(r#""{}""#, config.table);
    let mut kind = String::new();
    let mut has_default = HashMap::new();
    for row in client.query(query, &[&table, &columns])? {
        kind = row.try_get(0)?;
        has_default.insert(
            row.try_get::<_, String>(1)?,
            row.try_get::<_, Option<bool>>(2)?,
        );
    }

    // PostgreSQL takes the default of the relation that the statement names.
    // A view can pass the write on to a rule or a trigger, which decides.
    match kind.as_str() {
        "r" | "p" | "f" => (),
        "v" => return Ok(UpdateDefaults::Unknown("the target is a view".to_owned())),
        // The statements of this session name the table, so it was there.
        "" => {
            return Err(BackoffError::Permanent(anyhow!(
                "PostgreSQL does not find the table {table} any more"
            )));
        }
        kind => {
            return Ok(UpdateDefaults::Unknown(format!(
                "the target is a relation of kind '{kind}'"
            )));
        }
    }

    let (mut missing, mut unlisted) = (Vec::new(), Vec::new());
    for name in columns {
        match has_default.get(name).copied().flatten() {
            Some(true) => (),
            Some(false) => missing.push(name.to_owned()),
            None => unlisted.push(quote_identifier(name)),
        }
    }
    Ok(if !missing.is_empty() {
        UpdateDefaults::Missing(missing)
    } else if !unlisted.is_empty() {
        UpdateDefaults::Unknown(format!("the catalog does not list {}", unlisted.join(", ")))
    } else {
        UpdateDefaults::Present
    })
}

/// What the connector does at startup with the `result` of [`update_defaults`].
///
/// | Result | Decision |
/// |---|---|
/// | Each column has a default | `Ok(None)`: start |
/// | A column has no default | `Err`: configuration error |
/// | The catalog gives no answer | `Ok(Some(reason))`: start, and log the reason |
/// | Any other error | `Err`: transport error |
///
/// The check must not stop a connector that can write, so only a confirmed
/// missing default and a failure of the server or the session stop it.
fn update_defaults_decision(
    endpoint_name: &str,
    table: &str,
    result: Result<UpdateDefaults, BackoffError>,
) -> Result<Option<String>, ControllerError> {
    match result {
        Ok(UpdateDefaults::Present) => Ok(None),
        Ok(UpdateDefaults::Missing(columns)) => {
            Err(ControllerError::invalid_transport_configuration(
                endpoint_name,
                &missing_defaults_message(table, &columns),
            ))
        }
        Ok(UpdateDefaults::Unknown(reason)) => Ok(Some(reason)),
        Err(error) if catalog_unavailable(error.session_stays_open(), &sqlstate(&error)) => {
            Ok(Some(format!(
                "the catalog query failed with SQLSTATE {}",
                sqlstate(&error)
            )))
        }
        Err(error) => {
            let context = "cannot check the defaults of the 'on_update' columns".to_owned();
            Err(ControllerError::output_transport_error(
                endpoint_name,
                true,
                error.context(context).inner(),
            ))
        }
    }
}

/// The configuration error for `columns` of `table` that have no default.
fn missing_defaults_message(table: &str, columns: &[String]) -> String {
    let names: Vec<String> = columns.iter().map(|name| quote_identifier(name)).collect();
    format!(
        "connector config 'extra_columns' sets \"on_update\": \"default\" for columns that \
         have no default in the PostgreSQL table \"{table}\": {all}. PostgreSQL uses NULL for \
         such a column. Add a default, for example \
         ALTER TABLE \"{table}\" ALTER COLUMN {first} SET DEFAULT now(). \
         For more details, see: \
         https://docs.feldera.com/connectors/sinks/postgresql#postgresql-defaults-on-update",
        all = names.join(", "),
        first = names.first().map_or("", String::as_str),
    )
}

impl PostgresOutputEndpoint {
    pub fn new(
        endpoint_id: EndpointId,
        endpoint_name: &str,
        config: &PostgresWriterConfig,
        key_schema: &Option<Relation>,
        value_schema: &Relation,
        controller: Weak<ControllerInner>,
        is_index: bool,
    ) -> Result<Self, ControllerError> {
        config
            .validate()
            .map_err(|e| ControllerError::invalid_transport_configuration(endpoint_name, &e))?;

        validate_extra_columns_against_value_schema(endpoint_name, config, value_schema)?;

        if !is_index || key_schema.is_none() {
            return Err(ControllerError::not_supported(
                "Postgres output connector requires the view to have a unique key. Please specify the `index` property in the connector configuration. For more details, see: https://docs.feldera.com/connectors/unique_keys",
            ));
        }

        let key_schema = key_schema.as_ref().unwrap().clone();

        let num_threads = config.threads;
        let mut handles = Vec::with_capacity(num_threads);

        // Extra columns are not set initially.
        let extra_columns = Arc::new(RwLock::new(BTreeMap::new()));

        // Shared progress counter.  Register with the controller so the metric
        // is exposed; `add_output()` has already been called by this point so
        // the metrics slot exists.
        let records_written = Arc::new(AtomicU64::new(0));
        let shutdown_token = controller.upgrade().map(|c| {
            c.status
                .register_batch_progress_counter(&endpoint_id, records_written.clone());
            c.shutdown_token().clone()
        });

        let publisher = controller.clone();
        let health = Arc::new(Mutex::new(EndpointHealth::new(
            num_threads,
            SLOW_CALL_REPORT_AFTER,
            move |state| {
                if let Some(controller) = publisher.upgrade() {
                    controller.update_output_connector_health(endpoint_id, state);
                }
            },
        )));

        for i in 0..num_threads {
            let mut worker = PostgresWorker::new(
                WorkerHealth {
                    endpoint: health.clone(),
                    worker: i,
                },
                endpoint_id,
                endpoint_name,
                config,
                &key_schema,
                value_schema,
                controller.clone(),
                records_written.clone(),
            )
            .map_err(|e| ControllerError::output_transport_error(endpoint_name, true, e.inner()))?;

            // All workers write to the same table: one check is sufficient.
            if i == 0 {
                worker.check_update_defaults()?;
            }

            // Queue the whole batch so a worker can commit while another waits for a lock.
            let (cmd_tx, cmd_rx) = crossbeam::channel::bounded(3);
            let (result_tx, result_rx) = crossbeam::channel::bounded(1);

            let thread_name = format!("pg-output-{endpoint_name}-{i}");
            let thread = std::thread::Builder::new()
                .name(thread_name)
                .spawn(move || worker.run(cmd_rx, result_tx))
                .map_err(|e| {
                    ControllerError::output_transport_error(
                        endpoint_name,
                        true,
                        anyhow!("failed to spawn worker thread: {e}"),
                    )
                })?;

            handles.push(WorkerHandle {
                cmd_tx,
                result_rx,
                thread: Some(thread),
            });
        }

        Ok(Self {
            endpoint_id,
            endpoint_name: endpoint_name.to_owned(),
            config: config.clone(),
            extra_columns,
            controller,
            shutdown_token,
            handles,
            health,
            txn_start: std::time::Instant::now(),
            num_bytes: 0,
            num_rows: 0,
            records_written,
        })
    }

    /// Sends `BatchEnd` to every worker, waits for all replies, and adds up
    /// the bytes and rows that committed.
    fn finish_batch(&mut self) -> AnyResult<()> {
        for handle in &self.handles {
            // A disconnected worker also fails the receive below.
            if let Err(WorkerWaitError::Stopped) =
                handle.send(WorkerCommand::BatchEnd, self.shutdown_token.as_ref())
            {
                bail!("the pipeline is stopping");
            }
        }

        let mut errors: Vec<anyhow::Error> = Vec::new();

        for handle in &self.handles {
            match handle.reply(&self.health, self.shutdown_token.as_ref()) {
                Ok(Ok((num_bytes, num_rows))) => {
                    self.num_bytes += num_bytes;
                    self.num_rows += num_rows;
                }
                Ok(Err(e)) => {
                    errors.push(e);
                }
                Err(WorkerWaitError::Stopped) => bail!("the pipeline is stopping"),
                Err(WorkerWaitError::Disconnected) => {
                    errors.push(anyhow!("worker thread disconnected"));
                }
            }
        }

        let count = errors.len();
        let quoted = errors
            .iter()
            .position(|error| find_first_error_with_user_data(error).is_some())
            .map(|index| errors.remove(index));
        if errors.is_empty() {
            return quoted.map_or(Ok(()), Err);
        }
        let messages = errors
            .iter()
            .map(text_without_user_data)
            .collect::<Vec<_>>()
            .join("; ");
        if count == 1 {
            bail!("{messages}");
        }
        let context = format!("{count} of the connector's writer threads failed: {messages}");
        Err(match quoted {
            Some(error) => error.context(context),
            None => anyhow!(context),
        })
    }
}

impl OutputConsumer for PostgresOutputEndpoint {
    fn max_buffer_size_bytes(&self) -> usize {
        self.config.max_buffer_size.as_usize()
    }

    fn batch_start(&mut self, _step: Step, _batch_type: OutputBatchType) {
        self.txn_start = std::time::Instant::now();
        self.records_written.store(0, Ordering::Relaxed);
    }

    fn push_buffer(&mut self, _: &[u8], _: usize) {
        unreachable!()
    }

    fn push_key(
        &mut self,
        _: Option<&[u8]>,
        _: Option<&[u8]>,
        _: &[(&str, Option<&[u8]>)],
        _num_records: usize,
    ) {
        unreachable!()
    }

    fn batch_end(&mut self) {
        let result = self.finish_batch();
        // Reset progress on every batch_end, regardless of outcome: on success
        // the records have been committed; on failure the counter would
        // otherwise leak across batches.
        self.records_written.store(0, Ordering::Relaxed);

        // Report what committed even when a worker failed. Each worker commits
        // its own transaction, so a batch that failed in one worker still wrote
        // the rows the others committed.
        let elapsed = self.txn_start.elapsed();
        let num_bytes = std::mem::take(&mut self.num_bytes);
        let num_rows = std::mem::take(&mut self.num_rows);
        let Some(controller) = self.controller.upgrade() else {
            tracing::warn!("controller is shutting down: aborting");
            return;
        };
        controller
            .status
            .output_buffer(self.endpoint_id, num_bytes, num_rows);

        match result {
            Ok(()) => {
                tracing::debug!(
                    "postgres: flushed {num_rows} rows and {num_bytes} bytes in {elapsed:?}",
                );
                self.health.lock().batch_end();
            }
            // A stop of the pipeline ends the wait of a worker that writes a
            // batch again. That is not a fault of the endpoint.
            Err(err) if controller.shutdown_token().is_cancelled() => {
                tracing::debug!(
                    target: feldera_types::constants::USER_DATA_LOG_TARGET,
                    "postgres: the pipeline stopped before the batch was written: {}",
                    debug_detail(&format!("{err:#}"))
                );
            }
            Err(err) => {
                self.health.lock().batch_end();
                // The connector writes the next batch, so the error is not
                // fatal.
                controller.output_transport_error(
                    self.endpoint_id,
                    &self.endpoint_name,
                    false,
                    batch_error_context(err, "failed to commit changes to Postgres"),
                    Some("pg_batch_end"),
                );
            }
        }
    }
}

impl Encoder for PostgresOutputEndpoint {
    fn consumer(&mut self) -> &mut dyn OutputConsumer {
        self
    }

    fn encode(&mut self, batch: Arc<dyn SerBatchReader>) -> anyhow::Result<()> {
        let num_workers = self.handles.len();

        let ranges = batch.split(num_workers, RecordFormat::Json(JsonFlavor::Postgres))?;
        assert!(ranges.len() <= num_workers);
        let extra_columns = Arc::new(self.extra_columns.read().clone());
        let mut failed_workers = Vec::new();
        for (worker_idx, (handle, range)) in self.handles.iter().zip(ranges).enumerate() {
            let command = WorkerCommand::Encode(PendingBatch {
                range,
                extra_columns: extra_columns.clone(),
            });
            match handle.send(command, self.shutdown_token.as_ref()) {
                Ok(()) => (),
                Err(WorkerWaitError::Stopped) => return Ok(()),
                Err(WorkerWaitError::Disconnected) => failed_workers.push(worker_idx),
            }
        }
        if !failed_workers.is_empty() {
            bail!(
                "PostgreSQL writer threads {failed_workers:?} disconnected before they received their parts \
                 of the batch. Restart the pipeline to restore these threads."
            );
        }
        Ok(())
    }
}

impl OutputEndpoint for PostgresOutputEndpoint {
    fn command_handler(&self) -> Option<Arc<dyn CommandHandler>> {
        Some(Arc::new(PostgresOutputEndpointCommandHandler::new(
            self.extra_columns.clone(),
            &self.config,
        )))
    }

    fn connect(&mut self, _: Arc<dyn OutputEndpointCallbacks>) -> anyhow::Result<()> {
        todo!()
    }

    fn max_buffer_size_bytes(&self) -> usize {
        todo!()
    }

    fn push_buffer(&mut self, _buffer: &[u8]) -> anyhow::Result<()> {
        unreachable!()
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> anyhow::Result<()> {
        unreachable!()
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }

    fn batch_start(&mut self, _step: Step, _batch_type: OutputBatchType) -> AnyResult<()> {
        todo!()
    }

    fn batch_end(&mut self) -> AnyResult<()> {
        todo!()
    }
}

#[cfg(test)]
mod sqlstate_test {
    use super::{BackoffError, sqlstate};
    use anyhow::anyhow;

    /// An error that is not from the server has no SQLSTATE: the log line says
    /// `none`, and does not fall back to the error text.
    #[test]
    fn an_error_without_a_code_gives_none() {
        let text = "cannot insert the row 'record-2136'";
        assert_eq!(sqlstate(&BackoffError::Temporary(anyhow!(text))), "none");
        assert_eq!(sqlstate(&BackoffError::Permanent(anyhow!(text))), "none");
    }
}

#[cfg(any(test, feature = "testing"))]
pub mod tests {
    #[cfg(test)]
    use std::sync::Weak;
    use std::{collections::BTreeMap, sync::Arc};

    #[cfg(test)]
    use super::PostgresOutputEndpoint;
    use crate::{
        catalog::SerBatchReader,
        test::{published_schema, read},
    };
    #[cfg(test)]
    use crate::{controller::EndpointId, test::postgres::postgres_url};
    #[cfg(test)]
    use feldera_adapterlib::errors::journal::ControllerError;
    use feldera_adapterlib::test::{ConnectorTestEngine, Updates};
    use feldera_types::program_schema::{ColumnType, Field, Relation, SqlIdentifier};
    #[cfg(test)]
    use feldera_types::{
        program_schema::SqlType,
        size::ConfigSize,
        transport::postgres::{PostgresTlsConfig, PostgresWriteMode, PostgresWriterConfig},
    };
    #[cfg(test)]
    use postgres::NoTls;
    use serde_json::{Value, json};

    #[cfg(test)]
    fn int_field(name: &str) -> Field {
        Field::new(
            name.into(),
            ColumnType {
                typ: SqlType::Int,
                nullable: true,
                precision: None,
                scale: None,
                component: None,
                fields: None,
                key: None,
                value: None,
            },
        )
    }

    #[cfg(test)]
    fn varchar_field(name: &str) -> Field {
        Field::new(
            name.into(),
            ColumnType {
                typ: SqlType::Varchar,
                nullable: true,
                precision: Some(-1),
                scale: None,
                component: None,
                fields: None,
                key: None,
                value: None,
            },
        )
    }

    #[cfg(test)]
    fn relation(name: &str, fields: Vec<Field>, materialized: bool) -> Relation {
        Relation::new(name.into(), fields, materialized, Default::default())
    }

    pub fn key_relation() -> Relation {
        Relation {
            name: SqlIdentifier::new("postgres_idx", false),
            fields: vec![Field::new("id".into(), ColumnType::int(false))],
            materialized: false,
            properties: BTreeMap::new(),
            primary_key: None,
        }
    }

    pub fn value_relation() -> Relation {
        Relation {
            name: SqlIdentifier::new("postgres_view", false),
            fields: vec![
                Field::new("id".into(), ColumnType::int(false)),
                Field::new("b".into(), ColumnType::boolean(false)),
                Field::new("i".into(), ColumnType::bigint(true)),
                Field::new("s".into(), ColumnType::varchar(false)),
            ],
            materialized: true,
            properties: BTreeMap::new(),
            primary_key: Some(vec!["id".into()]),
        }
    }

    pub(super) const TEST_TABLE: &str = "test_parallel_pg_output";

    /// Returns `rows` of [`value_relation`] in the default JSON flavor, each with its weight, as an
    /// output batch of its index.
    fn build_batch(
        engine: &dyn ConnectorTestEngine,
        rows: Vec<(Value, i64)>,
    ) -> Arc<dyn SerBatchReader> {
        let relation = value_relation();
        let rows: Vec<(i64, String)> = rows
            .into_iter()
            .map(|(row, weight)| {
                (
                    weight,
                    read::arrow_form(&relation, row).unwrap().to_string(),
                )
            })
            .collect();
        let rows: Vec<(i64, &str)> = rows
            .iter()
            .map(|(weight, row)| (*weight, row.as_str()))
            .collect();
        let updates = Updates::from_json(published_schema(&relation), &rows).unwrap();
        engine
            .indexed_output_batch(
                &key_relation(),
                &relation,
                updates.rows(),
                updates.weights(),
            )
            .unwrap()
    }

    /// Returns the row of [`value_relation`] with these columns, in the default JSON flavor.
    fn record(id: i32, b: bool, i: Option<i64>, s: &str) -> Value {
        json!({ "id": id, "b": b, "i": i, "s": s })
    }

    /// Returns the `id` of `row`, a row of [`value_relation`].
    fn id(row: &Value) -> i32 {
        row["id"].as_i64().unwrap() as i32
    }

    /// Returns the row of [`value_relation`] that the cases number `i`.
    fn numbered_record(i: i32) -> Value {
        record(
            i,
            i % 2 == 0,
            if i % 3 == 0 {
                None
            } else {
                Some(i as i64 * 10)
            },
            &format!("record_{i}"),
        )
    }

    /// Returns `record` with the extra columns that the connector writes beside the columns of the
    /// view, in the form [`query_all_with_extra_columns`] reads them back.
    fn with_extra_columns(
        record: &Value,
        column1: Option<&str>,
        column2: Option<&str>,
        column3: Option<i64>,
        column4: Option<Value>,
    ) -> (Value, Option<Value>) {
        let mut record = record.clone();
        record["EXTRA.COLUMN1"] = json!(column1);
        record["extra_column2"] = json!(column2);
        record["extra_column3"] = json!(column3);
        (record, column4)
    }

    #[cfg(test)]
    fn make_config(table: &str) -> PostgresWriterConfig {
        PostgresWriterConfig {
            uri: postgres_url(),
            table: table.into(),
            tls: PostgresTlsConfig::default(),
            max_records_in_buffer: None,
            max_buffer_size: ConfigSize::from_mib(1),
            on_conflict_do_nothing: false,
            max_retries: None,
            mode: PostgresWriteMode::Materialized,
            cdc_op_column: "__feldera_op".to_owned(),
            cdc_ts_column: "__feldera_ts".to_owned(),
            extra_columns: Vec::new(),
            threads: 4,
        }
    }

    #[cfg(test)]
    fn create_endpoint(
        table: &str,
        idx_rel: Option<Relation>,
        main_rel: Relation,
    ) -> Result<PostgresOutputEndpoint, ControllerError> {
        PostgresOutputEndpoint::new(
            EndpointId::default(),
            "blah",
            &make_config(table),
            &idx_rel,
            &main_rel,
            Weak::new(),
            true,
        )
    }

    #[cfg(test)]
    fn postgres_client() -> postgres::Client {
        postgres::Client::connect(&postgres_url(), NoTls).expect("failed to connect to postgres")
    }

    #[cfg(test)]
    fn truncate_table(client: &mut postgres::Client, table: &str) {
        client
            .execute(&format!(r#"TRUNCATE TABLE "{table}" "#), &[])
            .expect("failed to drop table");
    }

    #[cfg(test)]
    fn drop_table(client: &mut postgres::Client, table: &str) {
        client
            .execute(&format!(r#"DROP TABLE "{table}" "#), &[])
            .expect("failed to drop table");
    }

    /// A config that writes to `table` with one runtime-value column,
    /// `batch_label`, and `policy_columns` that reset to their defaults on
    /// update.
    #[cfg(test)]
    fn config_with_update_defaults(table: &str, policy_columns: &[&str]) -> PostgresWriterConfig {
        let mut extra_columns = vec![json!("batch_label")];
        extra_columns.extend(
            policy_columns
                .iter()
                .map(|name| json!({"name": name, "on_update": "default"})),
        );
        let mut config = make_config(table);
        config.extra_columns = serde_json::from_value(json!(extra_columns)).unwrap();
        config
    }

    #[test]
    fn set_extra_columns_rejects_columns_with_a_policy() {
        use super::CommandHandler;

        let config = config_with_update_defaults("t", &["updated_at"]);
        let handler = super::PostgresOutputEndpointCommandHandler::new(Default::default(), &config);

        assert_eq!(
            handler
                .command(json!({"set_extra_columns": {"batch_label": "batch1"}}))
                .unwrap(),
            json!({"batch_label": "batch1"})
        );
        let error = handler
            .command(json!({"set_extra_columns": {"updated_at": null}}))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("updated_at") && error.contains(r#"["batch_label"]"#),
            "{error}"
        );
    }

    #[test]
    fn extra_columns_reject_a_name_listed_in_both_forms() {
        let mut config = make_config("t");
        config.extra_columns = serde_json::from_value(json!([
            "stamp", {"name": "stamp", "on_update": "default"}
        ]))
        .unwrap();
        let error =
            super::validate_extra_columns_against_value_schema("test", &config, &value_relation())
                .unwrap_err()
                .to_string();
        assert!(error.contains("duplicate name"), "{error}");
    }

    #[test]
    fn extra_columns_reject_a_policy_for_a_view_column() {
        let mut config = make_config("t");
        config.extra_columns =
            serde_json::from_value(json!([{"name": "id", "on_update": "default"}])).unwrap();
        let error =
            super::validate_extra_columns_against_value_schema("test", &config, &value_relation())
                .unwrap_err()
                .to_string();
        assert!(error.contains("output view"), "{error}");
    }

    #[cfg(test)]
    const STAMPED_TABLE: &str = r#"CREATE TEMP TABLE stamped (
        id int PRIMARY KEY, s text, batch_label text,
        updated_at timestamptz NOT NULL DEFAULT now(),
        "Review""State" text DEFAULT 'pending',
        created_at timestamptz DEFAULT now()
    )"#;

    /// Overwrites every column that the connector does not copy from the view,
    /// so that a later write shows which of them it resets.
    #[cfg(test)]
    const STAMPED_MARK: &str = r#"UPDATE stamped SET updated_at = 'epoch', "Review""State" = 'done',
        created_at = 'epoch', batch_label = 'old'"#;

    /// Counts the rows whose policy columns hold their defaults again, while
    /// `created_at`, which has no policy, keeps its marked value.
    #[cfg(test)]
    const STAMPED_RESET_COUNT: &str = r#"SELECT count(*) FROM stamped
        WHERE updated_at > 'epoch' AND "Review""State" = 'pending' AND created_at = 'epoch'"#;

    #[cfg(test)]
    fn stamped_statements(
        client: &mut postgres::Client,
        config: &PostgresWriterConfig,
    ) -> super::PreparedStatements {
        client.batch_execute(STAMPED_TABLE).unwrap();
        let value = relation("v", vec![int_field("id"), varchar_field("s")], true);
        super::PreparedStatements::new(&key_relation(), &value, config, client, || ())
            .map_err(super::BackoffError::inner)
            .unwrap()
    }

    #[cfg(test)]
    fn query_count(client: &mut postgres::Client, query: &str) -> i64 {
        client.query_one(query, &[]).unwrap().get(0)
    }

    #[test]
    fn insert_applies_defaults_to_columns_with_a_policy() {
        let mut client = postgres_client();
        let config = config_with_update_defaults("stamped", &["updated_at", "Review\"State"]);
        let statements = stamped_statements(&mut client, &config);

        // Both the plain insert and the update of a missing row insert the row.
        let rows = [
            (
                &statements.insert,
                r#"[{"id":1,"s":"a","batch_label":"b"}]"#,
            ),
            (
                &statements.upsert,
                r#"[{"id":2,"s":"a","batch_label":"b"}]"#,
            ),
        ];
        for (statement, row) in rows {
            client.execute(statement, &[&row]).unwrap();
        }
        let initialized = r#"SELECT count(*) FROM stamped
            WHERE updated_at = created_at AND "Review""State" = 'pending' AND batch_label = 'b'"#;
        assert_eq!(query_count(&mut client, initialized), 2);
    }

    #[test]
    fn update_and_conflict_reset_columns_to_their_defaults() {
        let mut client = postgres_client();
        let config = config_with_update_defaults("stamped", &["updated_at", "Review\"State"]);
        let statements = stamped_statements(&mut client, &config);

        let row = r#"[{"id":1,"s":"first","batch_label":"current"}]"#;
        client.execute(&statements.insert, &[&row]).unwrap();
        for statement in [&statements.insert, &statements.upsert] {
            client.execute(STAMPED_MARK, &[]).unwrap();
            client.execute(statement, &[&row]).unwrap();
            assert_eq!(query_count(&mut client, STAMPED_RESET_COUNT), 1);
            let label: String = client
                .query_one("SELECT batch_label FROM stamped", &[])
                .unwrap()
                .get(0);
            assert_eq!(label, "current");
        }
    }

    #[test]
    fn ignored_insert_keeps_columns_but_update_resets_them() {
        let mut client = postgres_client();
        let mut config = config_with_update_defaults("stamped", &["updated_at", "Review\"State"]);
        config.on_conflict_do_nothing = true;
        let statements = stamped_statements(&mut client, &config);

        let row = r#"[{"id":1,"s":"first","batch_label":"current"}]"#;
        client.execute(&statements.insert, &[&row]).unwrap();

        client.execute(STAMPED_MARK, &[]).unwrap();
        client.execute(&statements.insert, &[&row]).unwrap();
        assert_eq!(query_count(&mut client, STAMPED_RESET_COUNT), 0);

        client.execute(&statements.upsert, &[&row]).unwrap();
        assert_eq!(query_count(&mut client, STAMPED_RESET_COUNT), 1);
    }

    // `SET column = DEFAULT` writes NULL when the column declares no default.
    #[test]
    fn update_fails_for_a_not_null_column_without_a_default() {
        let mut client = postgres_client();
        client
            .batch_execute(
                "CREATE TEMP TABLE undefaulted (id int PRIMARY KEY, s text, batch_label text,
                 stamp timestamptz NOT NULL)",
            )
            .unwrap();
        client
            .batch_execute("INSERT INTO undefaulted VALUES (1, 'a', NULL, now())")
            .unwrap();
        let config = config_with_update_defaults("undefaulted", &["stamp"]);
        let value = relation("v", vec![int_field("id"), varchar_field("s")], true);
        let statements =
            super::PreparedStatements::new(&key_relation(), &value, &config, &mut client, || ())
                .map_err(super::BackoffError::inner)
                .unwrap();

        let row = r#"[{"id":1,"s":"b"}]"#;
        let error = client.execute(&statements.upsert, &[&row]).unwrap_err();
        assert_eq!(
            error.code(),
            Some(&postgres::error::SqlState::NOT_NULL_VIOLATION)
        );
    }

    /// A table with one column for each way that PostgreSQL can have, or not
    /// have, a default. The name of the table needs quotes.
    #[cfg(test)]
    const DEFAULTS_TABLE: &str = r#"
        CREATE DOMAIN pg_temp.labelled AS text DEFAULT 'label';
        CREATE DOMAIN pg_temp.relabelled AS pg_temp.labelled;
        CREATE TEMP TABLE "Sales.Q1" (
            id int PRIMARY KEY, s text, batch_label text,
            no_default_nullable text,
            by_default timestamptz DEFAULT now(),
            by_serial serial,
            by_identity int GENERATED ALWAYS AS IDENTITY,
            by_optional_identity int GENERATED BY DEFAULT AS IDENTITY,
            by_generation int GENERATED ALWAYS AS (id * 2) STORED,
            by_domain pg_temp.relabelled,
            by_null_expression text DEFAULT NULLIF('a', 'a'),
            no_default_required text NOT NULL,
            null_default text DEFAULT NULL,
            "Review""State" text DEFAULT 'pending',
            "a_name_that_is_longer_than_the_sixty_three_bytes_that_postgres_keeps" text DEFAULT 'x'
        )"#;

    /// The columns of [`DEFAULTS_TABLE`] for which `SET column = DEFAULT` has
    /// a value to use.
    #[cfg(test)]
    const DEFAULTED_COLUMNS: [&str; 9] = [
        "a_name_that_is_longer_than_the_sixty_three_bytes_that_postgres_keeps",
        "Review\"State",
        "by_null_expression",
        "by_domain",
        "by_generation",
        "by_optional_identity",
        "by_identity",
        "by_serial",
        "by_default",
    ];

    #[cfg(test)]
    fn update_defaults(table: &str, policy_columns: &[&str]) -> super::UpdateDefaults {
        let mut client = postgres_client();
        client.batch_execute(DEFAULTS_TABLE).unwrap();
        let config = config_with_update_defaults(table, policy_columns);
        super::update_defaults(&mut client, &config, super::UPDATE_DEFAULTS_QUERY)
            .map_err(super::BackoffError::inner)
            .unwrap()
    }

    /// The decision at startup for `result`: `Ok` with the reason of a
    /// warning, or the text of the error that stops the start.
    #[cfg(test)]
    fn decision(
        result: Result<super::UpdateDefaults, super::BackoffError>,
    ) -> Result<Option<String>, String> {
        super::update_defaults_decision("blah", "t", result).map_err(|error| error.to_string())
    }

    #[test]
    fn update_defaults_accepts_each_source_of_a_default() {
        assert_eq!(
            update_defaults("Sales.Q1", &DEFAULTED_COLUMNS),
            super::UpdateDefaults::Present
        );
    }

    // A session finds a type of its temporary schema before `pg_catalog.text`.
    #[test]
    fn update_defaults_ignores_a_type_that_hides_text() {
        let mut client = postgres_client();
        client.batch_execute(DEFAULTS_TABLE).unwrap();
        client
            .batch_execute("CREATE DOMAIN pg_temp.text AS pg_catalog.text")
            .unwrap();
        let config = config_with_update_defaults("Sales.Q1", &["by_default"]);
        assert_eq!(
            decision(super::update_defaults(
                &mut client,
                &config,
                super::UPDATE_DEFAULTS_QUERY
            )),
            Ok(None)
        );
    }

    // PostgreSQL does not store `DEFAULT NULL`, so the catalog has no default.
    #[test]
    fn update_defaults_reports_the_columns_without_a_default() {
        let mut columns = vec!["null_default", "no_default_required"];
        columns.extend(DEFAULTED_COLUMNS);
        columns.push("no_default_nullable");
        assert_eq!(
            update_defaults("Sales.Q1", &columns),
            super::UpdateDefaults::Missing(vec![
                "null_default".to_owned(),
                "no_default_required".to_owned(),
                "no_default_nullable".to_owned(),
            ])
        );
    }

    // Cannot occur at startup: the statements do not prepare without the column.
    #[test]
    fn update_defaults_gives_no_answer_for_a_column_that_is_not_there() {
        assert_eq!(
            update_defaults("Sales.Q1", &["by_default", "no_such_column"]),
            super::UpdateDefaults::Unknown(
                r#"the catalog does not list "no_such_column""#.to_owned()
            )
        );
    }

    #[test]
    fn update_defaults_runs_no_query_without_an_on_update_column() {
        let mut client = postgres_client();
        // A query fails: the table does not exist.
        let mut check = |policy_columns: &[&str]| {
            let config = config_with_update_defaults("no_such_table", policy_columns);
            decision(super::update_defaults(
                &mut client,
                &config,
                super::UPDATE_DEFAULTS_QUERY,
            ))
        };
        assert_eq!(check(&[]), Ok(None));

        // The connector does not start when the table of its statements is gone.
        let error = check(&["stamp"]).unwrap_err();
        assert!(
            error.contains(r#"does not find the table "no_such_table""#),
            "{error}"
        );
    }

    #[test]
    fn catalog_unavailable_needs_an_open_session_and_a_listed_sqlstate() {
        assert!(super::catalog_unavailable(true, "42501"));
        assert!(!super::catalog_unavailable(false, "42501"));
        assert!(!super::catalog_unavailable(true, "57014"));
        assert!(!super::catalog_unavailable(true, "none"));
    }

    // A function raises the error, in place of the catalog query.
    #[test]
    fn an_error_of_the_catalog_query_decides_the_start() {
        let mut client = postgres_client();
        client
            .batch_execute(
                "CREATE FUNCTION pg_temp.fail(code text, relation text, names text[])
                 RETURNS text LANGUAGE plpgsql
                 AS $$ BEGIN RAISE EXCEPTION 'test' USING ERRCODE = code; END $$",
            )
            .unwrap();
        let config = config_with_update_defaults("t", &["stamp"]);
        let mut check = |code: &str| {
            let query = format!("SELECT pg_temp.fail('{code}', $1::text, $2::text[])");
            decision(super::update_defaults(&mut client, &config, &query))
        };

        // The catalog gives no answer: the connector starts with a warning.
        for code in super::CATALOG_UNAVAILABLE {
            let reason = check(code).unwrap().unwrap();
            assert!(reason.contains(code), "{reason}");
        }
        // A cancelled query and a full disk say nothing about the catalog.
        for code in ["57014", "53100"] {
            let error = check(code).unwrap_err();
            assert!(error.contains("cannot check the defaults"), "{error}");
        }
    }

    #[test]
    fn update_defaults_takes_the_default_of_the_named_table() {
        let mut client = postgres_client();
        client
            .batch_execute(
                "CREATE TEMP TABLE parent (id int PRIMARY KEY, stamp text DEFAULT 'parent');
                 CREATE TEMP TABLE child () INHERITS (parent);
                 ALTER TABLE child ALTER COLUMN stamp DROP DEFAULT;
                 CREATE TEMP VIEW parent_view AS SELECT * FROM parent",
            )
            .unwrap();
        let mut check = |table: &str| {
            let config = config_with_update_defaults(table, &["stamp"]);
            super::update_defaults(&mut client, &config, super::UPDATE_DEFAULTS_QUERY)
                .map_err(super::BackoffError::inner)
                .unwrap()
        };
        assert_eq!(check("parent"), super::UpdateDefaults::Present);
        assert_eq!(
            check("child"),
            super::UpdateDefaults::Missing(vec!["stamp".to_owned()])
        );
        // An update through the view writes NULL, or a rule or a trigger of
        // the view decides: the catalog cannot tell.
        assert_eq!(
            check("parent_view"),
            super::UpdateDefaults::Unknown("the target is a view".to_owned())
        );
    }

    #[test]
    fn a_lost_session_stops_the_start() {
        let mut client = postgres_client();
        client.batch_execute(DEFAULTS_TABLE).unwrap();
        let _ = client.batch_execute("SELECT pg_terminate_backend(pg_backend_pid())");
        let config = config_with_update_defaults("Sales.Q1", &["by_default"]);
        let error = decision(super::update_defaults(
            &mut client,
            &config,
            super::UPDATE_DEFAULTS_QUERY,
        ))
        .unwrap_err();
        assert!(error.contains("cannot check the defaults"), "{error}");
    }

    #[test]
    fn missing_defaults_message_names_the_table_and_the_columns() {
        let message = super::missing_defaults_message(
            "Sales.Q1",
            &["Review\"State".to_owned(), "stamp".to_owned()],
        );
        assert!(
            message.contains(r#"table "Sales.Q1": "Review""State", "stamp". "#),
            "{message}"
        );
        assert!(
            message.contains(
                r#"ALTER TABLE "Sales.Q1" ALTER COLUMN "Review""State" SET DEFAULT now()"#
            ),
            "{message}"
        );
    }

    /// Creates the table `name` with the column `stamp`, declared as `stamp`,
    /// and starts an endpoint that sets that column to `DEFAULT` on update.
    #[cfg(test)]
    fn endpoint_with_update_default(
        name: &str,
        stamp: &str,
        target: &str,
    ) -> Result<PostgresOutputEndpoint, ControllerError> {
        postgres_client()
            .batch_execute(&format!(
                "CREATE TABLE {name} (id int PRIMARY KEY, s text, batch_label text, stamp {stamp});
                 CREATE VIEW {name}_view AS SELECT * FROM {name}"
            ))
            .unwrap();
        let result = PostgresOutputEndpoint::new(
            EndpointId::default(),
            "blah",
            &config_with_update_defaults(target, &["stamp"]),
            &Some(relation("v1_idx", vec![int_field("id")], false)),
            &relation("v1", vec![int_field("id"), varchar_field("s")], true),
            Weak::new(),
            true,
        );
        postgres_client()
            .batch_execute(&format!("DROP TABLE {name} CASCADE"))
            .unwrap();
        result
    }

    #[test]
    fn endpoint_start_fails_for_an_on_update_column_without_a_default() {
        let name = crate::integrated::postgres::test::unique_pg_name("pg_no_default");
        let Err(error) = endpoint_with_update_default(&name, "text", &name) else {
            panic!("the endpoint must not start");
        };
        assert!(matches!(error, ControllerError::Config { .. }), "{error:?}");
        let error = error.to_string();
        assert!(
            error.contains("blah")
                && error.contains(&format!(r#"table "{name}": "stamp""#))
                && error.contains("ALTER TABLE"),
            "{error}"
        );
    }

    #[test]
    fn endpoint_starts_for_an_on_update_column_with_a_default() {
        let name = crate::integrated::postgres::test::unique_pg_name("pg_with_default");
        endpoint_with_update_default(&name, "text DEFAULT 'fresh'", &name).unwrap();
    }

    // The catalog gives no answer for a view, and that does not stop the start.
    #[test]
    fn endpoint_starts_when_the_catalog_gives_no_answer() {
        let name = crate::integrated::postgres::test::unique_pg_name("pg_view_target");
        endpoint_with_update_default(&name, "text", &format!("{name}_view")).unwrap();
    }

    #[test]
    #[serial_test::serial]
    fn test_postgres_table_name() {
        let mut client = postgres_client();
        let table = "01JWRRNVP4CGER2E3SQQKCZFNQ";

        client
            .execute(
                &format!(r#"CREATE TABLE "{table}" (id int primary key, s varchar)"#),
                &[],
            )
            .expect("failed to create test table in postgres");

        truncate_table(&mut client, table);

        let idx = relation("v1_idx", vec![int_field("id")], false);
        let main = relation("v1", vec![int_field("id"), varchar_field("s")], true);
        create_endpoint(table, Some(idx), main).unwrap();

        drop_table(&mut client, table);
    }

    #[test]
    #[serial_test::serial]
    fn test_postgres_field_name() {
        let mut client = postgres_client();
        let table = "02JWRRNVP4CGER2E3SQQKCZFNQ";
        let field = r#""01JWRRNVP4CGER2E3SQQKCZFNQ""#;

        client
            .execute(
                &format!(r#"CREATE TABLE "{table}" (id int primary key, {field} varchar)"#),
                &[],
            )
            .expect("failed to create test table in postgres");

        truncate_table(&mut client, table);

        let idx = relation("v1_idx", vec![int_field("id")], false);
        let main = relation("v1", vec![int_field("id"), varchar_field(field)], true);
        create_endpoint(table, Some(idx), main).unwrap();

        drop_table(&mut client, table);
    }

    #[test]
    #[serial_test::serial]
    fn test_postgres_key_field_name() {
        let mut client = postgres_client();
        let table = "02JWRRNVP4CGER2E3SQQKCZFNQ";
        let field = r#""01JWRRNVP4CGER2E3SQQKCZFNQ""#;

        client
            .execute(
                &format!(r#"CREATE TABLE "{table}" (id int primary key, {field} varchar)"#),
                &[],
            )
            .expect("failed to create test table in postgres");

        truncate_table(&mut client, table);

        let idx = relation(
            "v1_idx",
            vec![
                int_field("id"),
                varchar_field(r#""01JWRRNVP4CGER2E3SQQKCZFNQ""#),
            ],
            false,
        );
        let main = relation(
            "v1",
            vec![
                int_field("id"),
                varchar_field(r#""01JWRRNVP4CGER2E3SQQKCZFNQ""#),
            ],
            true,
        );
        create_endpoint("02JWRRNVP4CGER2E3SQQKCZFNQ", Some(idx), main).unwrap();

        drop_table(&mut client, table);
    }

    #[test]
    #[serial_test::serial]
    fn test_postgres_bad_field_name() {
        let mut client = postgres_client();
        let table = "02JWRRNVP4CGER2E3SQQKCZFNQ";
        let field = r#""01JWRRNVP4CGER2E3SQQKCZFNQ""#;

        client
            .execute(
                &format!(r#"CREATE TABLE "{table}" (id int primary key, {field} varchar)"#),
                &[],
            )
            .expect("failed to create test table in postgres");

        truncate_table(&mut client, table);

        let idx = relation("v1_idx", vec![int_field("id")], false);
        let main = relation(
            "v1",
            vec![int_field("id"), varchar_field("01JWRRNVP4CGER2E3SQQKCZFNQ")],
            true,
        );
        let err = create_endpoint("02JWRRNVP4CGER2E3SQQKCZFNQ", Some(idx), main)
            .err()
            .unwrap();
        assert!(err.to_string().contains("Please ensure all field"));

        drop_table(&mut client, table);
    }

    /// Tests of the writer that reach no engine. The `postgres_output` connector suite covers
    /// the writer with an engine.
    pub mod parallel {
        use super::super::PostgresOutputEndpoint;
        use crate::{
            catalog::{RecordFormat, SerBatch, SerBatchReader, SerCursor, SerKeyRange},
            controller::EndpointId,
            format::Encoder,
            integrated::postgres::output::tests::{
                TEST_TABLE, build_batch, id, key_relation, numbered_record, record, value_relation,
                with_extra_columns,
            },
            test::{
                engine_test,
                pipeline::PipelineTestEngine,
                postgres::{SELECT_BLOCKED_PIDS, postgres_url},
            },
        };
        use chrono::NaiveDateTime;
        use feldera_adapterlib::{
            test::{ConnectorTestEngine, wait},
            transport::{OutputBatchType, OutputEndpoint},
        };
        use feldera_types::{
            size::ConfigSize,
            transport::postgres::{PostgresTlsConfig, PostgresWriteMode, PostgresWriterConfig},
        };
        use postgres::NoTls;
        use serde_json::{Value, json};
        use std::sync::{Arc, Weak, atomic::Ordering};

        pub(super) fn pg_client() -> postgres::Client {
            postgres::Client::connect(&postgres_url(), NoTls)
                .expect("failed to connect to postgres")
        }

        pub(super) fn setup_table(client: &mut postgres::Client) {
            client
                .execute(
                    &format!(
                        r#"CREATE TABLE IF NOT EXISTS "{TEST_TABLE}" (
                    id int PRIMARY KEY,
                    b bool NOT NULL,
                    i int8,
                    s varchar NOT NULL
                )"#
                    ),
                    &[],
                )
                .expect("failed to create test table");
            client
                .execute(&format!(r#"TRUNCATE "{TEST_TABLE}""#), &[])
                .expect("failed to truncate test table");
        }

        fn setup_table_with_extra_columns(client: &mut postgres::Client) {
            client
                .execute(&format!(r#"DROP TABLE IF EXISTS "{TEST_TABLE}""#), &[])
                .expect("failed to drop test table");

            client
                .execute(
                    &format!(
                        r#"
                CREATE TABLE "{TEST_TABLE}" (
                    id int PRIMARY KEY,
                    b bool NOT NULL,
                    i int8,
                    s varchar NOT NULL,
                    "EXTRA.COLUMN1" varchar,
                    extra_column2 timestamp,
                    extra_column3 bigint,
                    extra_column4 json
                )"#
                    ),
                    &[],
                )
                .expect("failed to create test table");
        }

        pub(super) fn make_config_with_extra_columns(
            threads: usize,
            extra_columns: Vec<String>,
        ) -> PostgresWriterConfig {
            PostgresWriterConfig {
                uri: postgres_url(),
                table: TEST_TABLE.to_string(),
                tls: PostgresTlsConfig::default(),
                max_records_in_buffer: None,
                max_buffer_size: ConfigSize::from_mib(1),
                on_conflict_do_nothing: false,
                max_retries: None,
                mode: PostgresWriteMode::Materialized,
                cdc_op_column: "__feldera_op".to_owned(),
                cdc_ts_column: "__feldera_ts".to_owned(),
                threads,
                extra_columns: extra_columns
                    .into_iter()
                    .map(feldera_types::transport::postgres::PostgresExtraColumn::RuntimeValue)
                    .collect(),
            }
        }

        pub(super) fn make_endpoint_with_extra_columns(
            threads: usize,
            extra_columns: Vec<String>,
        ) -> PostgresOutputEndpoint {
            make_endpoint_from_config(
                &make_config_with_extra_columns(threads, extra_columns),
                Weak::new(),
            )
        }

        fn make_endpoint_from_config(
            config: &PostgresWriterConfig,
            controller: Weak<crate::controller::ControllerInner>,
        ) -> PostgresOutputEndpoint {
            PostgresOutputEndpoint::new(
                EndpointId::default(),
                "test_endpoint",
                config,
                &Some(key_relation()),
                &value_relation(),
                controller,
                true,
            )
            .expect("failed to create endpoint")
        }

        pub(super) fn make_endpoint(threads: usize) -> PostgresOutputEndpoint {
            make_endpoint_with_extra_columns(threads, Vec::new())
        }

        fn build_insert_batch(
            engine: &dyn ConnectorTestEngine,
            records: &[Value],
        ) -> Arc<dyn SerBatchReader> {
            build_batch(engine, records.iter().map(|r| (r.clone(), 1)).collect())
        }

        fn build_delete_batch(
            engine: &dyn ConnectorTestEngine,
            records: &[Value],
        ) -> Arc<dyn SerBatchReader> {
            build_batch(engine, records.iter().map(|r| (r.clone(), -1)).collect())
        }

        /// Build an upsert batch: weight -1 for the old value, +1 for the new.
        fn build_upsert_batch(
            engine: &dyn ConnectorTestEngine,
            updates: &[(Value, Value)],
        ) -> Arc<dyn SerBatchReader> {
            let mut rows = Vec::new();
            for (old, new) in updates {
                assert_eq!(id(old), id(new));
                rows.push((old.clone(), -1));
                rows.push((new.clone(), 1));
            }
            build_batch(engine, rows)
        }

        fn encode_batch(endpoint: &mut PostgresOutputEndpoint, batch: &Arc<dyn SerBatchReader>) {
            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            endpoint.encode(batch.clone()).unwrap();
            endpoint.consumer().batch_end();
        }

        fn query_all(client: &mut postgres::Client) -> Vec<Value> {
            let rows = client
                .query(
                    &format!(r#"SELECT id, b, i, s FROM "{TEST_TABLE}" ORDER BY id"#),
                    &[],
                )
                .expect("failed to query");
            rows.into_iter()
                .map(|row| {
                    record(
                        row.get(0),
                        row.get(1),
                        row.get(2),
                        row.get::<_, String>(3).as_str(),
                    )
                })
                .collect()
        }

        /// Returns the rows of the table, each with the `json` column `extra_column4` beside it: `None`
        /// for SQL NULL, so that SQL NULL and a JSON null stay apart.
        pub(crate) fn query_all_with_extra_columns(
            client: &mut postgres::Client,
        ) -> Vec<(Value, Option<Value>)> {
            let rows = client
                .query(
                    &format!(r#"SELECT id, b, i, s, "EXTRA.COLUMN1", extra_column2, extra_column3, extra_column4 FROM "{TEST_TABLE}" ORDER BY id"#),
                    &[],
                )
                .expect("failed to query");
            rows.into_iter()
                .map(|row| {
                    let mut record = record(
                        row.get(0),
                        row.get(1),
                        row.get(2),
                        row.get::<_, String>(3).as_str(),
                    );
                    record["EXTRA.COLUMN1"] = json!(row.get::<_, Option<String>>(4));
                    record["extra_column2"] = json!(
                        row.get::<_, Option<NaiveDateTime>>(5)
                            .map(|t| t.to_string())
                    );
                    record["extra_column3"] = json!(row.get::<_, Option<i64>>(6));
                    (record, row.get::<_, Option<Value>>(7))
                })
                .collect()
        }

        fn make_records(n: usize) -> Vec<Value> {
            (0..n as i32).map(numbered_record).collect()
        }

        /// The second attempt to write a batch starts at once, and each later
        /// attempt waits one second longer than the one before it.
        #[test]
        fn write_attempts_wait_longer_each_time() {
            use crate::integrated::postgres::output::PostgresWorker;

            let waits: Vec<u64> = (0..10)
                .map(|attempt| PostgresWorker::write_attempt_wait(attempt).as_secs())
                .collect();
            assert_eq!(waits, [0, 0, 1, 2, 3, 4, 5, 6, 7, 8]);
            assert_eq!(waits.iter().sum::<u64>(), 36);
            // With no limit on the attempts, the wait stops growing.
            assert_eq!(PostgresWorker::write_attempt_wait(u64::MAX).as_secs(), 60);
        }

        /// `max_retries` counts the attempts after the first one, and its
        /// absence means no limit.
        #[test]
        fn max_retries_sets_the_write_attempts() {
            let attempts = |max_retries: Option<u32>| {
                let mut config: PostgresWriterConfig =
                    serde_json::from_value(json!({"uri": "postgres://h", "table": "t"})).unwrap();
                config.max_retries = max_retries;
                config.max_write_attempts()
            };
            assert_eq!(attempts(None), u64::MAX);
            assert_eq!(attempts(Some(0)), 1);
            assert_eq!(attempts(Some(9)), 10);
            assert_eq!(attempts(Some(u32::MAX)), u64::from(u32::MAX) + 1);
        }

        /// A worker that cannot open a transaction while the pipeline is
        /// stopping must end the batch instead of retrying.
        ///
        /// `Weak::new()` stands in for a controller that is gone, one of the two
        /// states `shutting_down` reports.
        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn batch_start_gives_up_while_the_pipeline_is_stopping(
            engine: &dyn ConnectorTestEngine,
        ) {
            let mut client = pg_client();
            setup_table(&mut client);

            let mut endpoint = make_endpoint(1);

            // Wait for PostgreSQL to close the connection before the worker tries to use it.
            let terminated = client
                .query(
                    "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity
                     WHERE pid <> pg_backend_pid() AND datname = current_database()
                     AND query LIKE $1",
                    &[&format!("%{TEST_TABLE}%")],
                )
                .unwrap();
            assert!(terminated.iter().any(|row| row.get::<_, bool>(0)));

            let batch = build_insert_batch(engine, &make_records(1));
            let (returned_tx, returned) = crossbeam::channel::bounded(1);
            std::thread::spawn(move || {
                encode_batch(&mut endpoint, &batch);
                drop(endpoint);
                let _ = returned_tx.send(());
            });
            returned
                .recv_timeout(std::time::Duration::from_secs(20))
                .expect("the worker did not stop after it lost its connection");
            assert!(query_all(&mut client).is_empty());
        }

        /// A writer thread that ended does not keep the parts of the other
        /// threads from being sent.
        #[engine_test(requires(PostgresRendering))]
        pub fn encode_dispatches_past_disconnected_workers(engine: &dyn ConnectorTestEngine) {
            use super::super::{WorkerCommand, WorkerHandle};
            let (handles, mut receivers): (Vec<_>, Vec<_>) = (0..3)
                .map(|_| {
                    let (cmd_tx, cmd_rx) = crossbeam::channel::bounded(3);
                    let handle = WorkerHandle {
                        cmd_tx,
                        result_rx: crossbeam::channel::bounded(1).1,
                        thread: None,
                    };
                    (handle, cmd_rx)
                })
                .unzip();
            let second_worker = receivers.remove(1);
            drop(receivers);
            let mut endpoint = PostgresOutputEndpoint {
                endpoint_id: EndpointId::default(),
                endpoint_name: "test_endpoint".into(),
                config: make_config_with_extra_columns(3, Vec::new()),
                extra_columns: Default::default(),
                controller: Weak::new(),
                shutdown_token: None,
                handles,
                health: Arc::new(parking_lot::Mutex::new(super::super::EndpointHealth::new(
                    3,
                    super::super::SLOW_CALL_REPORT_AFTER,
                    |_| {},
                ))),
                txn_start: std::time::Instant::now(),
                num_bytes: 0,
                num_rows: 0,
                records_written: Default::default(),
            };

            let records = make_records(3);
            let error = endpoint
                .encode(build_insert_batch(engine, &records))
                .unwrap_err();
            let WorkerCommand::Encode(part) = second_worker
                .try_recv()
                .expect("worker 1 did not receive its part")
            else {
                panic!("worker 1 expected Encode");
            };
            let mut cursor = part.range.cursor().unwrap();
            let mut value = Vec::new();
            assert!(cursor.key_valid());
            cursor.serialize_val(&mut value).unwrap();
            assert_eq!(
                id(&serde_json::from_slice(&value).unwrap()),
                id(&records[1])
            );
            assert!(error.to_string().contains("[0, 2]"), "{error}");
        }

        mod encode_failure {
            use super::*;
            use crate::ControllerError;
            use crate::integrated::postgres::test::{
                pg::{TempPgTable, test_circuit},
                terminate_batch_backends, unique_pg_name,
            };
            use anyhow::Result as AnyResult;
            #[cfg(feature = "with-avro")]
            use apache_avro::{Schema as AvroSchema, schema::NamesRef};
            use arrow::datatypes::SchemaRef;
            #[cfg(feature = "with-dynamodb")]
            use aws_sdk_dynamodb::types::AttributeValue;
            use feldera_adapterlib::catalog::ArrowRowSink;
            #[cfg(feature = "with-dynamodb")]
            use std::collections::HashMap;
            use std::{collections::HashSet, sync::atomic::AtomicUsize};

            /// Selects the cursor call that returns an error. Row numbers start at one.
            #[derive(Clone, Copy, PartialEq, Eq)]
            pub(super) enum Failure {
                OpenCursor,
                Key(usize),
                Value(usize),
            }

            #[derive(Clone)]
            pub(super) struct FailingBatch {
                batch: Arc<dyn SerBatchReader>,
                range_index: usize,
                cursors_opened: Arc<AtomicUsize>,
                fail_on_cursor: usize,
                failure: Failure,
            }

            impl FailingBatch {
                pub(super) fn new(
                    batch: Arc<dyn SerBatchReader>,
                    range_index: usize,
                    fail_on_cursor: usize,
                    failure: Failure,
                ) -> Arc<Self> {
                    Arc::new(Self {
                        batch,
                        range_index,
                        cursors_opened: Arc::default(),
                        fail_on_cursor,
                        failure,
                    })
                }
            }

            impl SerBatchReader for FailingBatch {
                fn key_count(&self) -> usize {
                    self.batch.key_count()
                }

                fn len(&self) -> usize {
                    self.batch.len()
                }

                fn cursor(
                    &self,
                    format: RecordFormat,
                ) -> Result<Box<dyn SerCursor + Send + '_>, ControllerError> {
                    self.batch.cursor(format)
                }

                fn batches(&self) -> Vec<Arc<dyn SerBatch>> {
                    self.batch.batches()
                }

                fn snapshot(&self) -> Arc<dyn SerBatchReader> {
                    Arc::new(Self {
                        batch: self.batch.snapshot(),
                        ..self.clone()
                    })
                }

                fn adhoc_batch_rows(&self) -> usize {
                    self.batch.adhoc_batch_rows()
                }

                fn split(
                    self: Arc<Self>,
                    num_ranges: usize,
                    format: RecordFormat,
                ) -> AnyResult<Vec<Box<dyn SerKeyRange>>> {
                    let ranges = self.batch.clone().split(num_ranges, format)?;
                    Ok(ranges
                        .into_iter()
                        .enumerate()
                        .map(|(index, range)| {
                            if index != self.range_index {
                                return range;
                            }
                            Box::new(FailingRange {
                                range,
                                cursors_opened: self.cursors_opened.clone(),
                                fail_on_cursor: self.fail_on_cursor,
                                failure: self.failure,
                            })
                        })
                        .collect())
                }
            }

            struct FailingRange {
                range: Box<dyn SerKeyRange>,
                cursors_opened: Arc<AtomicUsize>,
                fail_on_cursor: usize,
                failure: Failure,
            }

            impl SerKeyRange for FailingRange {
                fn cursor(&self) -> AnyResult<Box<dyn SerCursor + Send + '_>> {
                    if self.cursors_opened.fetch_add(1, Ordering::Relaxed) + 1
                        != self.fail_on_cursor
                    {
                        return self.range.cursor();
                    }
                    if self.failure == Failure::OpenCursor {
                        return Err(anyhow::anyhow!("test cursor failed to open")
                            .context("reading the first range"));
                    }
                    Ok(Box::new(FailingCursor {
                        cursor: self.range.cursor()?,
                        row: 1,
                        failure: self.failure,
                    }))
                }
            }

            struct FailingCursor<'a> {
                cursor: Box<dyn SerCursor + 'a>,
                row: usize,
                failure: Failure,
            }

            impl SerCursor for FailingCursor<'_> {
                fn key_valid(&self) -> bool {
                    self.cursor.key_valid()
                }

                fn val_valid(&self) -> bool {
                    self.cursor.val_valid()
                }

                fn serialize_key(&mut self, dst: &mut Vec<u8>) -> AnyResult<()> {
                    if self.failure == Failure::Key(self.row) {
                        anyhow::bail!("injected key encode failure at row {}", self.row);
                    }
                    self.cursor.serialize_key(dst)
                }

                fn key_to_json(&mut self) -> AnyResult<serde_json::Value> {
                    self.cursor.key_to_json()
                }

                #[cfg(feature = "with-dynamodb")]
                fn key_to_dynamodb_item(&mut self) -> AnyResult<HashMap<String, AttributeValue>> {
                    self.cursor.key_to_dynamodb_item()
                }

                fn serialize_key_fields(
                    &mut self,
                    fields: &HashSet<String>,
                    dst: &mut Vec<u8>,
                ) -> AnyResult<()> {
                    self.cursor.serialize_key_fields(fields, dst)
                }

                fn serialize_val_fields(
                    &mut self,
                    fields: &HashSet<String>,
                    dst: &mut Vec<u8>,
                ) -> AnyResult<()> {
                    self.cursor.serialize_val_fields(fields, dst)
                }

                #[cfg(feature = "with-avro")]
                fn serialize_key_avro(
                    &mut self,
                    schema: &AvroSchema,
                    refs: &NamesRef<'_>,
                    dst: &mut Vec<u8>,
                ) -> AnyResult<()> {
                    self.cursor.serialize_key_avro(schema, refs, dst)
                }

                fn serialize_key_weight(&mut self, dst: &mut Vec<u8>) -> AnyResult<()> {
                    self.cursor.serialize_key_weight(dst)
                }

                fn serialize_val_weight(&mut self, dst: &mut Vec<u8>) -> AnyResult<()> {
                    self.cursor.serialize_val_weight(dst)
                }

                fn arrow_sink(&self, schema: SchemaRef) -> AnyResult<Box<dyn ArrowRowSink>> {
                    self.cursor.arrow_sink(schema)
                }

                fn append_key_to_arrow(&mut self, sink: &mut dyn ArrowRowSink) -> AnyResult<()> {
                    self.cursor.append_key_to_arrow(sink)
                }

                fn append_val_to_arrow(&mut self, sink: &mut dyn ArrowRowSink) -> AnyResult<()> {
                    self.cursor.append_val_to_arrow(sink)
                }

                fn serialize_val(&mut self, dst: &mut Vec<u8>) -> AnyResult<()> {
                    if self.failure == Failure::Value(self.row) {
                        anyhow::bail!("injected encode failure at row {}", self.row);
                    }
                    self.cursor.serialize_val(dst)
                }

                fn val_to_json(&mut self) -> AnyResult<serde_json::Value> {
                    self.cursor.val_to_json()
                }

                #[cfg(feature = "with-dynamodb")]
                fn val_to_dynamodb_item(&mut self) -> AnyResult<HashMap<String, AttributeValue>> {
                    self.cursor.val_to_dynamodb_item()
                }

                #[cfg(feature = "with-avro")]
                fn serialize_val_avro(
                    &mut self,
                    schema: &AvroSchema,
                    refs: &NamesRef<'_>,
                    dst: &mut Vec<u8>,
                ) -> AnyResult<()> {
                    self.cursor.serialize_val_avro(schema, refs, dst)
                }

                fn weight(&mut self) -> i64 {
                    self.cursor.weight()
                }

                fn step_key(&mut self) -> AnyResult<()> {
                    self.cursor.step_key()?;
                    self.row += 1;
                    Ok(())
                }

                fn step_val(&mut self) {
                    self.cursor.step_val();
                }

                fn rewind_keys(&mut self) -> AnyResult<()> {
                    self.cursor.rewind_keys()?;
                    self.row = 1;
                    Ok(())
                }

                fn rewind_vals(&mut self) {
                    self.cursor.rewind_vals();
                }
            }

            fn expect_part_dropped(endpoint: &mut PostgresOutputEndpoint) {
                let error = endpoint.finish_batch().unwrap_err();
                assert_eq!(
                    error.to_string(),
                    format!(
                        "a row for table {:?} could not be encoded, so this writer thread wrote \
                         none of its rows of the current batch. The encode failure is reported \
                         as a separate error.",
                        endpoint.config.table
                    )
                );
            }

            fn fail_first_encode(
                endpoint: &mut PostgresOutputEndpoint,
                batch: Arc<dyn SerBatchReader>,
                worker: usize,
                failure: Failure,
            ) {
                let batch = FailingBatch::new(batch, worker, 1, failure);
                endpoint.consumer().batch_start(0, OutputBatchType::Delta);
                endpoint.encode(batch.clone()).unwrap();
                expect_part_dropped(endpoint);
                assert_eq!(batch.cursors_opened.load(Ordering::Relaxed), 1);
            }

            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn first_encode_rolls_back_partial_batch(engine: &dyn ConnectorTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let mut endpoint = make_endpoint_flush_every(1, 1);
                let rows = make_records(5);
                fail_first_encode(
                    &mut endpoint,
                    build_insert_batch(engine, &rows[..3]),
                    0,
                    Failure::Value(3),
                );
                assert!(query_all(&mut client).is_empty());

                encode_batch(&mut endpoint, &build_insert_batch(engine, &rows[3..]));
                assert_eq!(query_all(&mut client), rows[3..]);
            }

            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn other_worker_commits_after_encode_failure(engine: &dyn ConnectorTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let mut endpoint = make_endpoint_flush_every(2, 1);
                let rows = make_records(4);
                fail_first_encode(
                    &mut endpoint,
                    build_insert_batch(engine, &rows),
                    1,
                    Failure::Value(2),
                );
                assert_eq!(endpoint.num_rows, 2);
                assert_eq!(query_all(&mut client), rows[..2]);
            }

            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn first_encode_rolls_back_partial_cdc_batch(engine: &dyn ConnectorTestEngine) {
                let mut config = make_config_with_extra_columns(1, Vec::new());
                config.table = unique_pg_name("test_pg_cdc_encode_failure");
                config.mode = PostgresWriteMode::Cdc;
                config.max_records_in_buffer = Some(1);
                let mut table = TempPgTable::new_with_extra_columns(
                    &config.table,
                    config.uri.clone(),
                    false,
                    &None,
                    "id INT, b BOOL, i BIGINT, s VARCHAR",
                );
                let mut endpoint = make_endpoint_from_config(&config, Weak::new());
                let rows = make_records(5);
                fail_first_encode(
                    &mut endpoint,
                    build_insert_batch(engine, &rows[..3]),
                    0,
                    Failure::Value(3),
                );
                assert!(table.query().is_empty());

                encode_batch(&mut endpoint, &build_insert_batch(engine, &rows[3..]));
                let mut inserts = Vec::new();
                for event in table.query() {
                    assert_eq!(event.get::<_, String>("__feldera_op"), "i");
                    inserts.push(event.get::<_, i32>("id"));
                }
                inserts.sort_unstable();
                assert_eq!(inserts, [3, 4]);
            }

            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn delete_encode_failure_keeps_rows(engine: &dyn ConnectorTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let mut endpoint = make_endpoint_flush_every(1, 1);
                let rows = make_records(3);
                encode_batch(&mut endpoint, &build_insert_batch(engine, &rows));

                fail_first_encode(
                    &mut endpoint,
                    build_delete_batch(engine, &rows),
                    0,
                    Failure::Key(2),
                );
                assert_eq!(query_all(&mut client), rows);
            }

            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn upsert_encode_failure_keeps_old_values(engine: &dyn ConnectorTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let mut endpoint = make_endpoint_flush_every(1, 1);
                let rows = make_records(3);
                encode_batch(&mut endpoint, &build_insert_batch(engine, &rows));

                let upserts = build_upsert_batch(engine, &updates_of(&rows));
                fail_first_encode(&mut endpoint, upserts, 0, Failure::Value(3));
                // The upsert that the worker rolled back is not in the live count.
                assert_eq!(records_written(&endpoint), 0);
                assert_eq!(query_all(&mut client), rows);
            }

            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn retry_encode_discards_buffered_rows(engine: &dyn PipelineTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let (controller, _errors) = test_circuit(
                    engine,
                    serde_json::from_value(json!({"workers": 1})).unwrap(),
                );
                let mut config = make_config_with_extra_columns(1, Vec::new());
                config.max_records_in_buffer = Some(1);
                let mut endpoint = make_endpoint_from_config(&config, controller.weak_inner());
                let rows = make_records(3);
                let batch = FailingBatch::new(
                    build_insert_batch(engine, &rows[..2]),
                    0,
                    2,
                    Failure::Value(2),
                );
                endpoint.consumer().batch_start(0, OutputBatchType::Delta);
                endpoint.encode(batch.clone()).unwrap();
                wait(|| records_written(&endpoint) == 1, 20_000)
                    .expect("the worker did not write the first row");
                assert!(terminate_batch_backends(&mut client, TEST_TABLE));
                let error = endpoint.finish_batch().unwrap_err();
                assert_eq!(error.to_string(), "injected encode failure at row 2");
                assert_eq!(batch.cursors_opened.load(Ordering::Relaxed), 2);
                assert!(query_all(&mut client).is_empty());

                endpoint.consumer().batch_start(1, OutputBatchType::Delta);
                endpoint
                    .encode(build_insert_batch(engine, &rows[2..]))
                    .unwrap();
                endpoint.finish_batch().unwrap();
                assert_eq!(endpoint.num_rows, 1);
                assert_eq!(query_all(&mut client), rows[2..]);
                drop(endpoint);
                controller.stop().unwrap();
            }

            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn encode_failure_after_lock_timeout_drops_batch(engine: &dyn PipelineTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let (controller, errors) = test_circuit(
                    engine,
                    serde_json::from_value(json!({"workers": 1})).unwrap(),
                );
                let mut config = make_config_with_extra_columns(1, Vec::new());
                config.max_records_in_buffer = Some(1);
                let mut uri = url::Url::parse(&config.uri).unwrap();
                uri.query_pairs_mut()
                    .append_pair("options", "-clock_timeout=250ms");
                config.uri = uri.into();
                let mut endpoint = make_endpoint_from_config(&config, controller.weak_inner());
                let mut lock = client.transaction().unwrap();
                lock.batch_execute(&format!("LOCK TABLE {TEST_TABLE} IN SHARE MODE NOWAIT"))
                    .unwrap();

                let batch = FailingBatch::new(
                    build_insert_batch(engine, &make_records(3)),
                    0,
                    1,
                    Failure::Value(3),
                );
                endpoint.consumer().batch_start(0, OutputBatchType::Delta);
                endpoint.encode(batch.clone()).unwrap();
                let timeout = std::time::Duration::from_secs(20);
                // The lock timeout (55P03) is retried, so it loses nothing and
                // is not an error.  The encode failure drops rows, so it is.
                let error = errors
                    .recv_timeout(timeout)
                    .expect("the worker did not report the encode failure");
                assert!(
                    error.contains("worker-thread-0: injected encode failure at row 3"),
                    "{error}"
                );
                lock.commit().unwrap();

                expect_part_dropped(&mut endpoint);
                assert_eq!(batch.cursors_opened.load(Ordering::Relaxed), 1);
                assert!(query_all(&mut client).is_empty());
                drop(endpoint);
                controller.stop().unwrap();
            }

            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn encode_failure_state_does_not_reach_the_next_batch(
                engine: &dyn ConnectorTestEngine,
            ) {
                use feldera_types::format::json::JsonFlavor;

                let mut client = pg_client();
                setup_table(&mut client);
                let mut endpoint = make_endpoint_flush_every(2, 1);
                let rows = make_records(5);
                let second = build_insert_batch(engine, &rows[2..3]);
                let ranges = second
                    .clone()
                    .split(2, RecordFormat::Json(JsonFlavor::Postgres))
                    .unwrap();
                // Fail the worker that will have no rows in the second batch.
                let active_worker = ranges
                    .iter()
                    .position(|range| range.cursor().unwrap().key_valid())
                    .unwrap();
                fail_first_encode(
                    &mut endpoint,
                    build_insert_batch(engine, &rows[..2]),
                    1 - active_worker,
                    Failure::Value(1),
                );
                let mut expected = vec![rows[active_worker].clone()];
                assert_eq!(query_all(&mut client), expected);

                endpoint.consumer().batch_start(1, OutputBatchType::Delta);
                endpoint.encode(second).unwrap();
                endpoint.finish_batch().unwrap();
                expected.push(rows[2].clone());
                assert_eq!(query_all(&mut client), expected);

                endpoint.consumer().batch_start(2, OutputBatchType::Delta);
                endpoint
                    .encode(build_insert_batch(engine, &rows[3..]))
                    .unwrap();
                endpoint.finish_batch().unwrap();
                expected.extend_from_slice(&rows[3..]);
                assert_eq!(query_all(&mut client), expected);
            }
        }

        /// A worker reports the encode failure of its part itself, the batch
        /// ends, and the other worker commits its part.
        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn worker_reports_cursor_error_and_other_worker_commits(
            engine: &dyn PipelineTestEngine,
        ) {
            let mut client = pg_client();
            setup_table(&mut client);
            let (controller, _errors) = crate::integrated::postgres::test::pg::test_circuit(
                engine,
                serde_json::from_value(json!({"workers": 1})).unwrap(),
            );
            let config = make_config_with_extra_columns(2, Vec::new());
            let endpoint_id = EndpointId::default();
            let endpoint_name = "test_endpoint";
            let endpoint_config = serde_json::from_value(json!({
                "stream": "postgres_view",
                "index": "postgres_idx",
                "transport": {"name": "postgres_output", "config": config}
            }))
            .unwrap();
            controller.status().add_output(
                &endpoint_id,
                endpoint_name,
                &endpoint_config,
                None,
                true,
                Arc::default(),
            );
            let mut endpoint = make_endpoint_from_config(&config, controller.weak_inner());
            let records = make_records(4);
            let batch: Arc<dyn SerBatchReader> = encode_failure::FailingBatch::new(
                build_insert_batch(engine, &records[..2]),
                0,
                1,
                encode_failure::Failure::OpenCursor,
            );
            let (done_tx, done) = crossbeam::channel::bounded(1);
            std::thread::spawn(move || {
                encode_batch(&mut endpoint, &batch);
                let _ = done_tx.send(endpoint);
            });
            let mut endpoint = done
                .recv_timeout(std::time::Duration::from_secs(20))
                .expect("batch_end did not return after the cursor failed to open");
            assert_eq!(query_all(&mut client), records[1..2]);
            encode_batch(&mut endpoint, &build_insert_batch(engine, &records[2..]));
            drop(endpoint);

            let status = controller.status().output_status()[&endpoint_id].to_api_type(true);
            controller.stop().unwrap();
            let errors = status.encode_errors.unwrap();
            assert_eq!(status.metrics.num_encode_errors, 1);
            assert_eq!(errors.len(), 1);
            assert_eq!(errors[0].tag.as_deref(), Some("encoder_error"));
            assert!(
                errors[0].message.contains(
                    "worker-thread-0: reading the first range: test cursor failed to open"
                ),
                "{}",
                errors[0].message
            );
            assert!(status.transport_errors.unwrap().is_empty());
            assert_eq!(query_all(&mut client), records[1..]);
        }

        fn insert_test(engine: &dyn ConnectorTestEngine, threads: usize) {
            let mut client = pg_client();
            setup_table(&mut client);

            let records = make_records(100);
            let batch = build_insert_batch(engine, &records);
            let mut endpoint = make_endpoint(threads);

            encode_batch(&mut endpoint, &batch);

            let got = query_all(&mut client);
            assert_eq!(got, records);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn insert_single_thread(engine: &dyn ConnectorTestEngine) {
            insert_test(engine, 1);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn insert_multi_thread(engine: &dyn ConnectorTestEngine) {
            insert_test(engine, 4);
        }

        fn upsert_test(engine: &dyn ConnectorTestEngine, threads: usize) {
            let mut client = pg_client();
            setup_table(&mut client);

            let records = make_records(100);
            let batch = build_insert_batch(engine, &records);
            let mut endpoint = make_endpoint(threads);

            encode_batch(&mut endpoint, &batch);

            // Update even-id records
            let updates: Vec<_> = records
                .iter()
                .filter(|r| id(r) % 2 == 0)
                .map(|r| {
                    let mut new = r.clone();
                    new["s"] = Value::from(format!("updated_{}", id(r)));
                    (r.clone(), new)
                })
                .collect();
            let upsert_batch = build_upsert_batch(engine, &updates);

            encode_batch(&mut endpoint, &upsert_batch);

            let got = query_all(&mut client);
            let expected: Vec<_> = records
                .iter()
                .map(|r| {
                    if id(r) % 2 == 0 {
                        let mut new = r.clone();
                        new["s"] = Value::from(format!("updated_{}", id(r)));
                        new
                    } else {
                        r.clone()
                    }
                })
                .collect();
            assert_eq!(got, expected);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn extra_columns_test(engine: &dyn ConnectorTestEngine) {
            let mut client = pg_client();
            setup_table_with_extra_columns(&mut client);

            let records = make_records(100);
            let batch1 = build_insert_batch(engine, &records[..25]);
            let batch2 = build_insert_batch(engine, &records[25..50]);
            let batch3 = build_insert_batch(engine, &records[50..75]);
            let batch4 = build_insert_batch(engine, &records[75..100]);
            let mut endpoint = make_endpoint_with_extra_columns(
                2,
                vec![
                    "EXTRA.COLUMN1".to_string(),
                    "extra_column2".to_string(),
                    "extra_column3".to_string(),
                    "extra_column4".to_string(),
                ],
            );

            encode_batch(&mut endpoint, &batch1);

            endpoint
                .command_handler()
                .unwrap()
                .command(serde_json::json!({
                    "set_extra_columns": {
                        "EXTRA.COLUMN1": "foo1",
                        "extra_column2": "2026-04-23 14:30:00.123456",
                        "extra_column3": 100,
                        "extra_column4": { "foo": "bar" },
                    }
                }))
                .unwrap();

            encode_batch(&mut endpoint, &batch2);

            endpoint
                .command_handler()
                .unwrap()
                .command(serde_json::json!({
                    "set_extra_columns": {
                        "EXTRA.COLUMN1": "foo2",
                        "extra_column2": "2026-04-23T15:30:00",
                        "extra_column3": 200,
                        "extra_column4": ["foo", "bar"],
                    }
                }))
                .unwrap();

            encode_batch(&mut endpoint, &batch3);

            endpoint
                .command_handler()
                .unwrap()
                .command(serde_json::json!({
                    "set_extra_columns": {
                        "EXTRA.COLUMN1": null,
                        "extra_column2": null,
                        "extra_column3": null,
                        "extra_column4": null,
                    }
                }))
                .unwrap();

            encode_batch(&mut endpoint, &batch4);

            let got = query_all_with_extra_columns(&mut client);
            let expected1: Vec<_> = records[..25]
                .iter()
                .map(|r| with_extra_columns(r, None, None, None, None))
                .collect();
            let expected2: Vec<_> = records[25..50]
                .iter()
                .map(|r| {
                    with_extra_columns(
                        r,
                        Some("foo1"),
                        Some("2026-04-23 14:30:00.123456"),
                        Some(100),
                        Some(json!({ "foo": "bar" })),
                    )
                })
                .collect();
            let expected3: Vec<_> = records[50..75]
                .iter()
                .map(|r| {
                    with_extra_columns(
                        r,
                        Some("foo2"),
                        Some("2026-04-23 15:30:00"),
                        Some(200),
                        Some(json!(["foo", "bar"])),
                    )
                })
                .collect();
            let expected4: Vec<_> = records[75..100]
                .iter()
                .map(|r| with_extra_columns(r, None, None, None, None))
                .collect();
            let expected: Vec<_> = expected1
                .into_iter()
                .chain(expected2)
                .chain(expected3)
                .chain(expected4)
                .collect();
            assert_eq!(got, expected);

            // Update records
            let updates: Vec<_> = records
                .iter()
                .map(|r| {
                    let mut new = r.clone();
                    new["s"] = Value::from(format!("updated_{}", id(r)));
                    (r.clone(), new)
                })
                .collect();
            let upsert_batch = build_upsert_batch(engine, &updates);

            endpoint
                .command_handler()
                .unwrap()
                .command(serde_json::json!({
                    "set_extra_columns": {
                        "EXTRA.COLUMN1": "foo3",
                        "extra_column2": "2026-04-23T16:30:00",
                        "extra_column3": 300,
                        "extra_column4": "foo",
                    }
                }))
                .unwrap();

            encode_batch(&mut endpoint, &upsert_batch);

            let got = query_all_with_extra_columns(&mut client);
            let expected: Vec<_> = expected
                .into_iter()
                .map(|(r, _)| {
                    let (mut new, column4) = with_extra_columns(
                        &r,
                        Some("foo3"),
                        Some("2026-04-23 16:30:00"),
                        Some(300),
                        Some(json!("foo")),
                    );
                    new["s"] = Value::from(format!("updated_{}", id(&r)));
                    (new, column4)
                })
                .collect();
            assert_eq!(got, expected);
        }

        #[test]
        fn extra_columns_duplicate_names_in_config_rejected() {
            let cfg = make_config_with_extra_columns(1, vec!["a".into(), "a".into()]);
            let err = match PostgresOutputEndpoint::new(
                EndpointId::default(),
                "test_endpoint",
                &cfg,
                &Some(key_relation()),
                &value_relation(),
                Weak::new(),
                true,
            ) {
                Ok(_) => panic!("expected duplicate extra_columns to be rejected"),
                Err(e) => e,
            };
            assert!(
                err.to_string().contains("duplicate"),
                "unexpected error: {err:?}"
            );
        }

        #[test]
        fn extra_columns_clash_with_view_column_rejected() {
            let cfg = make_config_with_extra_columns(1, vec!["id".into()]);
            let err = match PostgresOutputEndpoint::new(
                EndpointId::default(),
                "test_endpoint",
                &cfg,
                &Some(key_relation()),
                &value_relation(),
                Weak::new(),
                true,
            ) {
                Ok(_) => panic!("expected extra column name clash with view to be rejected"),
                Err(e) => e,
            };
            let msg = err.to_string();
            assert!(
                msg.contains("extra_columns") && msg.contains("output view"),
                "unexpected error: {err:?}"
            );
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn extra_column_defaults_through_writer(engine: &dyn ConnectorTestEngine) {
            use crate::integrated::postgres::test::{pg::TempPgTable, unique_pg_name};

            let name = unique_pg_name("pg_extra_defaults");
            let mut client = pg_client();
            client
                .batch_execute(&format!(
                    "CREATE TABLE {name} (id int PRIMARY KEY, b bool, i bigint, s text,
                     batch_label text NOT NULL, stamp text NOT NULL DEFAULT 'fresh')"
                ))
                .unwrap();
            let mut table = TempPgTable {
                client,
                name: name.clone(),
            };
            let config = serde_json::from_value(json!({
                "uri": postgres_url(), "table": name,
                "extra_columns": ["batch_label", {"name": "stamp", "on_update": "default"}]
            }))
            .unwrap();
            let mut endpoint = make_endpoint_from_config(&config, Weak::new());
            let handler = endpoint.command_handler().unwrap();
            let old = record(1, true, None, "before");
            handler
                .command(json!({"set_extra_columns": {"batch_label": "a"}}))
                .unwrap();
            encode_batch(
                &mut endpoint,
                &build_insert_batch(engine, std::slice::from_ref(&old)),
            );

            // Mark the row so the update must reapply the default.
            let marked = table.client.execute(
                &format!("UPDATE {name} SET stamp = 'old' WHERE batch_label = 'a' AND stamp = 'fresh'"),
                &[],
            ).unwrap();
            assert_eq!(marked, 1);

            handler
                .command(json!({"set_extra_columns": {"batch_label": "b"}}))
                .unwrap();
            let new = record(1, true, None, "after");
            encode_batch(&mut endpoint, &build_upsert_batch(engine, &[(old, new)]));
            let row = table
                .client
                .query_one(&format!("SELECT s, batch_label, stamp FROM {name}"), &[])
                .unwrap();
            assert_eq!(row.get::<_, &str>(0), "after");
            assert_eq!(row.get::<_, &str>(1), "b");
            assert_eq!(row.get::<_, &str>(2), "fresh");
        }

        /// A batch uses the extra column values of the time when `encode` took
        /// it, also when the worker writes it after a change of the values.
        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn queued_batch_keeps_extra_columns(engine: &dyn ConnectorTestEngine) {
            let mut client = pg_client();
            setup_table_with_extra_columns(&mut client);
            let mut endpoint = make_endpoint_with_extra_columns(1, vec!["extra_column3".into()]);
            let handler = endpoint.command_handler().unwrap();
            handler
                .command(json!({"set_extra_columns": {"extra_column3": 10}}))
                .unwrap();
            let batch = build_insert_batch(engine, &make_records(1));
            endpoint.consumer().batch_start(0, OutputBatchType::Delta);

            // Hold the command until the column value changes.
            let (hold, queued) = crossbeam::channel::bounded(1);
            let worker = std::mem::replace(&mut endpoint.handles[0].cmd_tx, hold);
            let (accepted, returned) = crossbeam::channel::bounded(1);
            std::thread::spawn(move || {
                endpoint.encode(batch).unwrap();
                let _ = accepted.send(endpoint);
            });
            let mut endpoint = returned
                .recv_timeout(std::time::Duration::from_secs(20))
                .expect("encode did not return with the command in the queue");
            handler
                .command(json!({"set_extra_columns": {"extra_column3": 20}}))
                .unwrap();
            endpoint.handles[0].cmd_tx = worker;
            endpoint.handles[0]
                .cmd_tx
                .send(queued.try_recv().unwrap())
                .unwrap();
            endpoint.consumer().batch_end();

            let row = client
                .query_one(&format!("SELECT extra_column3 FROM {TEST_TABLE}"), &[])
                .unwrap();
            assert_eq!(row.get::<_, i64>(0), 10);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn upsert_single_thread(engine: &dyn ConnectorTestEngine) {
            upsert_test(engine, 1);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn upsert_multi_thread(engine: &dyn ConnectorTestEngine) {
            upsert_test(engine, 4);
        }

        /// Returns updates that change `s` of `records`.
        fn updates_of(records: &[Value]) -> Vec<(Value, Value)> {
            records
                .iter()
                .map(|r| {
                    let mut new = r.clone();
                    new["s"] = Value::from(format!("updated_{}", id(r)));
                    (r.clone(), new)
                })
                .collect()
        }

        /// An update of a row that is not in the table writes the row. An
        /// earlier batch that failed to write can leave such a row out, and
        /// the next update of its key must bring it back. The batch also updates
        /// rows that are there.
        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn update_of_a_missing_row_writes_it(engine: &dyn ConnectorTestEngine) {
            let mut client = pg_client();
            setup_table(&mut client);

            let records = make_records(10);
            let mut endpoint = make_endpoint(1);
            // Only the even rows are in the table.
            let present: Vec<_> = records.iter().step_by(2).cloned().collect();
            encode_batch(&mut endpoint, &build_insert_batch(engine, &present));

            let updates = updates_of(&records);
            encode_batch(&mut endpoint, &build_upsert_batch(engine, &updates));

            let expected: Vec<_> = updates.into_iter().map(|(_old, new)| new).collect();
            assert_eq!(query_all(&mut client), expected);
        }

        /// An update of a row that is there changes only the columns of the
        /// view. Another writer fills a NOT NULL column with no default, and a
        /// serial column: the update must not check the NOT NULL column, nor
        /// take a value of the sequence, as an INSERT would.
        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn update_keeps_the_columns_of_another_writer(engine: &dyn ConnectorTestEngine) {
            let mut client = pg_client();
            client
                .batch_execute(&format!(
                    r#"DROP TABLE IF EXISTS "{TEST_TABLE}";
                    CREATE TABLE "{TEST_TABLE}" (
                        id int PRIMARY KEY,
                        b bool NOT NULL,
                        i int8,
                        s varchar NOT NULL,
                        owner varchar NOT NULL,
                        seq bigserial
                    )"#
                ))
                .expect("failed to create test table");
            let records = make_records(3);
            for r in &records {
                client
                    .execute(
                        &format!(
                            r#"INSERT INTO "{TEST_TABLE}" (id, b, i, s, owner) VALUES ($1, $2, $3, $4, 'other')"#
                        ),
                        &[
                            &id(r),
                            &r["b"].as_bool().unwrap(),
                            &r["i"].as_i64(),
                            &r["s"].as_str().unwrap(),
                        ],
                    )
                    .expect("failed to seed a row");
            }

            let mut endpoint = make_endpoint(1);
            let updates = updates_of(&records);
            encode_batch(&mut endpoint, &build_upsert_batch(engine, &updates));
            drop(endpoint);

            let expected: Vec<_> = updates.into_iter().map(|(_old, new)| new).collect();
            assert_eq!(query_all(&mut client), expected);
            let owners: Vec<String> = client
                .query(&format!(r#"SELECT owner FROM "{TEST_TABLE}""#), &[])
                .unwrap()
                .iter()
                .map(|row| row.get(0))
                .collect();
            assert_eq!(owners, vec!["other"; 3]);
            let next: i64 = client
                .query_one(
                    &format!(r#"SELECT nextval(pg_get_serial_sequence('"{TEST_TABLE}"', 'seq'))"#),
                    &[],
                )
                .unwrap()
                .get(0);
            assert_eq!(next, 4, "the updates took values of the sequence");

            // Leave the table that the other cases create with `IF NOT EXISTS`.
            client
                .execute(&format!(r#"DROP TABLE "{TEST_TABLE}""#), &[])
                .unwrap();
        }

        /// With `on_conflict_do_nothing`, the table can have no unique index
        /// on the key: the statements must still prepare, and an update must
        /// change the row.
        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn update_without_a_unique_key(engine: &dyn ConnectorTestEngine) {
            let mut client = pg_client();
            client
                .batch_execute(&format!(
                    r#"DROP TABLE IF EXISTS "{TEST_TABLE}";
                    CREATE TABLE "{TEST_TABLE}" (
                        id int,
                        b bool NOT NULL,
                        i int8,
                        s varchar NOT NULL
                    )"#
                ))
                .expect("failed to create test table");

            let mut config = make_config_with_extra_columns(1, Vec::new());
            config.on_conflict_do_nothing = true;
            let mut endpoint = PostgresOutputEndpoint::new(
                EndpointId::default(),
                "test_endpoint",
                &config,
                &Some(key_relation()),
                &value_relation(),
                Weak::new(),
                true,
            )
            .expect("failed to create endpoint");

            let records = make_records(4);
            encode_batch(&mut endpoint, &build_insert_batch(engine, &records));
            let updates = updates_of(&records);
            encode_batch(&mut endpoint, &build_upsert_batch(engine, &updates));
            drop(endpoint);

            let expected: Vec<_> = updates.into_iter().map(|(_old, new)| new).collect();
            assert_eq!(query_all(&mut client), expected);

            client
                .execute(&format!(r#"DROP TABLE "{TEST_TABLE}""#), &[])
                .unwrap();
        }

        fn delete_test(engine: &dyn ConnectorTestEngine, threads: usize) {
            let mut client = pg_client();
            setup_table(&mut client);

            let records = make_records(100);
            let batch = build_insert_batch(engine, &records);
            let mut endpoint = make_endpoint(threads);

            encode_batch(&mut endpoint, &batch);

            // Delete odd-id records
            let to_delete: Vec<_> = records.iter().filter(|r| id(r) % 2 == 1).cloned().collect();
            let delete_batch = build_delete_batch(engine, &to_delete);

            encode_batch(&mut endpoint, &delete_batch);

            let got = query_all(&mut client);
            let expected: Vec<_> = records.into_iter().filter(|r| id(r) % 2 == 0).collect();
            assert_eq!(got, expected);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn delete_single_thread(engine: &dyn ConnectorTestEngine) {
            delete_test(engine, 1);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn delete_multi_thread(engine: &dyn ConnectorTestEngine) {
            delete_test(engine, 4);
        }

        fn empty_batch_test(engine: &dyn ConnectorTestEngine, threads: usize) {
            let mut client = pg_client();
            setup_table(&mut client);

            let batch = build_insert_batch(engine, &[]);
            let mut endpoint = make_endpoint(threads);

            encode_batch(&mut endpoint, &batch);

            let got = query_all(&mut client);
            assert!(got.is_empty());
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn empty_batch_single_thread(engine: &dyn ConnectorTestEngine) {
            empty_batch_test(engine, 1);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn empty_batch_multi_thread(engine: &dyn ConnectorTestEngine) {
            empty_batch_test(engine, 4);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn single_record_multi_thread(engine: &dyn ConnectorTestEngine) {
            let mut client = pg_client();
            setup_table(&mut client);

            let records = make_records(1);
            let batch = build_insert_batch(engine, &records);
            let mut endpoint = make_endpoint(4);

            encode_batch(&mut endpoint, &batch);

            let got = query_all(&mut client);
            assert_eq!(got, records);
        }

        fn multiple_batches_test(engine: &dyn ConnectorTestEngine, threads: usize) {
            let mut client = pg_client();
            setup_table(&mut client);

            let mut endpoint = make_endpoint(threads);

            // Batch 1: insert 50 records
            let records1 = make_records(50);
            let batch1 = build_insert_batch(engine, &records1);
            encode_batch(&mut endpoint, &batch1);

            let got = query_all(&mut client);
            assert_eq!(got, records1);

            // Batch 2: insert 50 more records (ids 50..100)
            let records2: Vec<_> = (50..100).map(numbered_record).collect();
            let batch2 = build_insert_batch(engine, &records2);
            encode_batch(&mut endpoint, &batch2);

            let got = query_all(&mut client);
            let mut all_records = records1;
            all_records.extend(records2);
            assert_eq!(got, all_records);

            // Batch 3: update records 0..25
            let updates: Vec<_> = all_records[..25]
                .iter()
                .map(|r| {
                    let mut new = r.clone();
                    new["s"] = Value::from(format!("batch3_{}", id(r)));
                    (r.clone(), new)
                })
                .collect();
            let batch3 = build_upsert_batch(engine, &updates);
            encode_batch(&mut endpoint, &batch3);

            let got = query_all(&mut client);
            let expected: Vec<_> = all_records
                .iter()
                .map(|r| {
                    if id(r) < 25 {
                        let mut new = r.clone();
                        new["s"] = Value::from(format!("batch3_{}", id(r)));
                        new
                    } else {
                        r.clone()
                    }
                })
                .collect();
            assert_eq!(got, expected);

            // Batch 4: delete records 75..100
            let to_delete: Vec<_> = expected[75..].to_vec();
            let batch4 = build_delete_batch(engine, &to_delete);
            encode_batch(&mut endpoint, &batch4);

            let got = query_all(&mut client);
            assert_eq!(got.len(), 75);
            assert_eq!(got, expected[..75]);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn multiple_batches_single_thread(engine: &dyn ConnectorTestEngine) {
            multiple_batches_test(engine, 1);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn multiple_batches_multi_thread(engine: &dyn ConnectorTestEngine) {
            multiple_batches_test(engine, 4);
        }

        pub(super) fn records_written(endpoint: &PostgresOutputEndpoint) -> u64 {
            endpoint.records_written.load(Ordering::Relaxed)
        }

        /// Build a config that forces frequent in-batch flushes by capping the
        /// number of records buffered between `execute()` calls.  This lets
        /// tests observe the progress counter advance mid-batch instead of
        /// only at commit time.
        fn make_endpoint_flush_every(threads: usize, max_records: usize) -> PostgresOutputEndpoint {
            let mut cfg = make_config_with_extra_columns(threads, Vec::new());
            cfg.max_records_in_buffer = Some(max_records);
            make_endpoint_from_config(&cfg, Weak::new())
        }

        fn progress_basic(engine: &dyn ConnectorTestEngine, threads: usize) {
            let mut client = pg_client();
            setup_table(&mut client);

            let records = make_records(100);
            let batch = build_insert_batch(engine, &records);
            let mut endpoint = make_endpoint(threads);

            assert_eq!(records_written(&endpoint), 0);
            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            assert_eq!(records_written(&endpoint), 0);
            endpoint.encode(batch.clone()).unwrap();
            endpoint.consumer().batch_end();
            // Counter resets to 0 at the end of every batch.
            assert_eq!(records_written(&endpoint), 0);

            // Sanity check: data actually landed in postgres.
            let got = query_all(&mut client);
            assert_eq!(got, records);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn lost_transaction_reports_lock_timeout(engine: &dyn PipelineTestEngine) {
            let mut client = pg_client();
            setup_table(&mut client);
            let mut config = make_config_with_extra_columns(1, Vec::new());
            config.max_retries = Some(0);
            let mut uri = url::Url::parse(&config.uri).unwrap();
            uri.query_pairs_mut()
                .append_pair("options", "-clock_timeout=250ms");
            config.uri = uri.into();

            let (controller, _errors) = crate::integrated::postgres::test::pg::test_circuit(
                engine,
                serde_json::from_value(json!({"workers": 1})).unwrap(),
            );
            let id = EndpointId::default();
            let output = serde_json::from_value(json!({
                "stream": "postgres_view", "index": "postgres_idx",
                "transport": {"name": "postgres_output", "config": config}
            }))
            .unwrap();
            controller.status().add_output(
                &id,
                "test_endpoint",
                &output,
                None,
                true,
                Arc::default(),
            );
            let mut endpoint = make_endpoint_from_config(&config, controller.weak_inner());
            let mut lock = client.transaction().unwrap();
            // Hold the lock until the worker reports the failed INSERT at batch end.
            lock.batch_execute(&format!("LOCK TABLE {TEST_TABLE} IN SHARE MODE"))
                .unwrap();
            encode_batch(
                &mut endpoint,
                &build_insert_batch(engine, &[numbered_record(1)]),
            );
            lock.rollback().unwrap();
            let status = controller.status().output_status()[&id].to_api_type(true);
            drop(endpoint);
            controller.stop().unwrap();

            let errors = status.transport_errors.unwrap();
            assert_eq!(errors.len(), 1, "{errors:?}");
            let error = &errors[0];
            assert_eq!(error.tag.as_deref(), Some("pg_batch_end"));
            let reason = "canceling statement due to lock timeout";
            assert!(error.message.contains(reason), "{}", error.message);
            assert!(error.record.as_deref().unwrap().contains(reason));
            assert!(error.message.contains("Invalid fragment:"));
        }

        /// A statement that waits for a row lock gets no error. The connector
        /// reports itself as unhealthy while it waits, and as healthy when the
        /// batch is written.
        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn row_lock_reports_a_slow_statement(
            engine: &dyn crate::test::pipeline::PipelineTestEngine,
        ) {
            use crate::integrated::postgres::test::pg::test_circuit;
            use feldera_adapterlib::test::wait;
            use feldera_types::adapter_stats::ConnectorHealthStatus;
            use std::time::Duration;

            let config =
                serde_json::from_value(json!({"name": "lock_test", "inputs": {}, "outputs": {}}))
                    .unwrap();
            let (controller, _errors) = test_circuit(engine, config);
            let id = EndpointId::default();
            let writer = make_config_with_extra_columns(1, vec![]);
            let output = serde_json::from_value(json!({
                "stream": "test_output1", "index": "idx",
                "transport": {"name": "postgres_output", "config": &writer}
            }))
            .unwrap();
            controller
                .status()
                .add_output(&id, "pg", &output, None, true, Arc::default());
            let mut client = pg_client();
            setup_table(&mut client);
            let mut endpoint = PostgresOutputEndpoint::new(
                id,
                "pg",
                &writer,
                &Some(key_relation()),
                &value_relation(),
                controller.weak_inner(),
                true,
            )
            .unwrap();
            endpoint.health.lock().slow_after = Duration::from_millis(50);
            let rows = vec![numbered_record(1)];
            let batch = build_insert_batch(engine, &rows);
            client
                .execute(
                    &format!(r#"INSERT INTO "{TEST_TABLE}" (id, b, s) VALUES (1, false, '')"#),
                    &[],
                )
                .unwrap();
            let mut lock = client.transaction().unwrap();
            lock.query_one(
                &format!(r#"SELECT id FROM "{TEST_TABLE}" WHERE id = 1 FOR UPDATE"#),
                &[],
            )
            .unwrap();

            let (tx, finished) = crossbeam::channel::bounded(1);
            let thread = std::thread::spawn(move || {
                encode_batch(&mut endpoint, &batch);
                tx.send(()).unwrap();
            });
            let reported = wait(
                || {
                    let outputs = controller.status().output_status();
                    let health = outputs[&id].health.lock().unwrap();
                    health.as_ref().is_some_and(|h| {
                        matches!(h.status, ConnectorHealthStatus::Unhealthy)
                            && h.description.as_deref().is_some_and(|text| {
                                text.contains("worker-thread-0")
                                    && text.contains("PostgreSQL to answer (insert), with no error")
                            })
                    })
                },
                10_000,
            );
            lock.rollback().unwrap();
            reported.expect("the blocked INSERT did not report its wait");
            finished
                .recv_timeout(Duration::from_secs(10))
                .expect("the batch did not finish");
            thread.join().unwrap();
            let outputs = controller.status().output_status();
            let status = &outputs[&id];
            assert!(
                status
                    .transport_errors
                    .lock()
                    .unwrap()
                    .to_api_type()
                    .is_empty()
            );
            assert!(matches!(
                status.health.lock().unwrap().as_ref().unwrap().status,
                ConnectorHealthStatus::Healthy
            ));
            drop(outputs);
            assert_eq!(query_all(&mut client), rows);
            controller.stop().unwrap();
        }

        /// Two workers that lock the same row through a trigger must not hang
        /// the batch: the worker that holds the lock commits without a wait
        /// for the other one.
        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn workers_commit_with_a_shared_row_lock(engine: &dyn ConnectorTestEngine) {
            let mut client = pg_client();
            client.batch_execute("SET lock_timeout = '5s'").unwrap();
            setup_table(&mut client);
            client
                .batch_execute(&format!(
                    "DROP FUNCTION IF EXISTS test_pg_count_insert() CASCADE;
                     DROP TABLE IF EXISTS test_pg_insert_count;
                     CREATE TABLE test_pg_insert_count (n int NOT NULL);
                     INSERT INTO test_pg_insert_count VALUES (0);
                     CREATE FUNCTION test_pg_count_insert() RETURNS trigger
                       LANGUAGE plpgsql SET lock_timeout = '30s' AS $$
                       BEGIN
                         UPDATE test_pg_insert_count SET n = n + 1;
                         RETURN NEW;
                       END; $$;
                     CREATE TRIGGER count_insert AFTER INSERT ON {TEST_TABLE}
                       FOR EACH ROW EXECUTE FUNCTION test_pg_count_insert()"
                ))
                .unwrap();

            let records = make_records(20);
            let batch = build_insert_batch(engine, &records);
            let mut endpoint = make_endpoint_flush_every(2, 1);
            let (done_tx, done) = crossbeam::channel::bounded(1);
            std::thread::spawn(move || {
                encode_batch(&mut endpoint, &batch);
                let _ = done_tx.send(());
            });
            done.recv_timeout(std::time::Duration::from_secs(20))
                .expect("the batch did not finish while both workers updated the counter");
            client
                .batch_execute("DROP FUNCTION test_pg_count_insert() CASCADE")
                .unwrap();

            assert_eq!(query_all(&mut client), records);
            let count: i32 = client
                .query_one("SELECT n FROM test_pg_insert_count", &[])
                .unwrap()
                .get(0);
            assert_eq!(count as usize, records.len());
            let writers: i64 = client
                .query_one(
                    &format!(
                        "SELECT count(*) FROM (SELECT xmin::text FROM {TEST_TABLE}
                         GROUP BY xmin::text HAVING count(*) > 1) AS writers"
                    ),
                    &[],
                )
                .unwrap()
                .get(0);
            assert_eq!(
                writers, 2,
                "both workers must have flushed rows before commit"
            );
            client
                .batch_execute("DROP TABLE test_pg_insert_count")
                .unwrap();
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn progress_counter_single_thread(engine: &dyn ConnectorTestEngine) {
            progress_basic(engine, 1);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn progress_counter_multi_thread(engine: &dyn ConnectorTestEngine) {
            progress_basic(engine, 4);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn progress_counter_empty_batch(engine: &dyn ConnectorTestEngine) {
            let mut client = pg_client();
            setup_table(&mut client);

            let batch = build_insert_batch(engine, &[]);
            let mut endpoint = make_endpoint(1);

            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            endpoint.encode(batch.clone()).unwrap();
            assert_eq!(records_written(&endpoint), 0);
            endpoint.consumer().batch_end();
            assert_eq!(records_written(&endpoint), 0);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn progress_counter_advances_mid_batch_single_thread(engine: &dyn ConnectorTestEngine) {
            let mut client = pg_client();
            setup_table(&mut client);

            let records = make_records(50);
            let batch = build_insert_batch(engine, &records);
            // Force flushes during encode so the counter advances mid-batch.
            let mut endpoint = make_endpoint_flush_every(1, 10);

            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            endpoint.encode(batch.clone()).unwrap();
            wait(|| records_written(&endpoint) >= 40, 20_000)
                .expect("the worker did not flush 40 records before commit");

            endpoint.consumer().batch_end();
            assert_eq!(records_written(&endpoint), 0);
        }

        /// A writer that loses its transaction takes its rows out of the live
        /// count at once, while another writer still waits for a lock.
        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn progress_counter_discards_lost_attempt_before_batch_end(
            engine: &dyn ConnectorTestEngine,
        ) {
            use super::super::{JsonFlavor, PendingBatch, RecordFormat, WorkerCommand};
            use feldera_adapterlib::test::wait;

            let mut client = pg_client();
            setup_table(&mut client);
            let mut endpoint = make_endpoint_flush_every(2, 1);
            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            let mut lock = client.transaction().unwrap();
            lock.execute(
                &format!(
                    r#"INSERT INTO "{TEST_TABLE}" (id, b, s) VALUES (1, true, ''), (4, true, '')"#
                ),
                &[],
            )
            .unwrap();

            // Give each writer one successful statement before it waits on its second key.
            for (handle, start) in endpoint.handles.iter().zip([0, 3]) {
                let rows: Vec<_> = (start..start + 3).map(numbered_record).collect();
                let batch = build_insert_batch(engine, &rows);
                let range = batch
                    .split(1, RecordFormat::Json(JsonFlavor::Postgres))
                    .unwrap()
                    .pop()
                    .unwrap();
                let command = WorkerCommand::Encode(PendingBatch {
                    range,
                    extra_columns: Default::default(),
                });
                handle.cmd_tx.send(command).unwrap();
            }

            let mut waiters = Vec::new();
            wait(
                || {
                    waiters = lock.query(SELECT_BLOCKED_PIDS, &[]).unwrap();
                    waiters.len() == 2
                },
                60_000,
            )
            .expect("both writers must reach their locked keys");
            assert_eq!(records_written(&endpoint), 2);
            let pid: i32 = waiters[0].get(0);
            let terminated: bool = lock
                .query_one("SELECT pg_terminate_backend($1, 5000)", &[&pid])
                .unwrap()
                .get(0);
            assert!(terminated);

            // No worker got the end of the batch, and the other writer still
            // waits for its lock.
            wait(|| records_written(&endpoint) == 1, 60_000)
                .expect("the rows of the lost transaction stayed in the live count");
            lock.rollback().unwrap();
        }

        /// A writer removes its rows from the live count when PostgreSQL rejects a statement.
        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn progress_counter_discards_rejected_attempt_before_batch_end(
            engine: &dyn ConnectorTestEngine,
        ) {
            use feldera_adapterlib::test::wait;
            use std::time::Duration;

            let mut client = pg_client();
            client
                .batch_execute("SET statement_timeout = '10s'")
                .unwrap();
            setup_table(&mut client);
            // Each new row flushes the previous row. Row 2 flushes row 1 and triggers the check.
            let batch = build_insert_batch(engine, &make_records(3));
            client
                .batch_execute(&format!(
                    r#"ALTER TABLE "{TEST_TABLE}" ADD CONSTRAINT reject_id_one CHECK (id <> 1)"#
                ))
                .unwrap();

            let (sender, receiver) = crossbeam::channel::bounded(1);
            std::thread::spawn(move || {
                let mut observer = pg_client();
                let mut endpoint = make_endpoint_flush_every(1, 1);
                endpoint.consumer().batch_start(0, OutputBatchType::Delta);
                endpoint.encode(batch).unwrap();
                // Row 0 is in the count when the session of the writer shows
                // that PostgreSQL rejected row 1.
                let aborted = format!(
                    "SELECT count(*) FROM pg_stat_activity \
                     WHERE state = 'idle in transaction (aborted)' \
                     AND datname = current_database() \
                     AND pid <> pg_backend_pid() AND query LIKE '%{TEST_TABLE}%'"
                );
                let rejected = wait(
                    || observer.query_one(&aborted, &[]).unwrap().get::<_, i64>(0) == 1,
                    30_000,
                )
                .is_ok();
                let discarded = wait(|| records_written(&endpoint) == 0, 10_000).is_ok();
                let result = endpoint.finish_batch();
                drop(endpoint);
                let _ = sender.send((rejected, discarded, result));
            });

            let reply = receiver.recv_timeout(Duration::from_secs(60));
            client
                .batch_execute(&format!(
                    r#"ALTER TABLE "{TEST_TABLE}" DROP CONSTRAINT reject_id_one"#
                ))
                .unwrap();
            let (rejected, discarded, result) = reply.expect("the writer did not finish the batch");
            assert!(rejected, "PostgreSQL did not reject row 1");
            assert!(discarded, "the rejected rows stayed in the live count");
            let error = result.expect_err("the batch must fail after PostgreSQL rejects row 1");
            assert!(error.to_string().contains("PostgreSQL rejected"), "{error}");
        }

        #[test]
        #[serial_test::serial]
        fn test_progress_counter_batch_start_resets() {
            let mut client = pg_client();
            setup_table(&mut client);

            let mut endpoint = make_endpoint(1);

            // Simulate a stale counter value from an earlier (presumably
            // crashed) batch and verify that batch_start clears it.
            endpoint.records_written.store(99, Ordering::Relaxed);
            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            assert_eq!(records_written(&endpoint), 0);

            endpoint.consumer().batch_end();
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn progress_counter_multiple_batches(engine: &dyn ConnectorTestEngine) {
            let mut client = pg_client();
            setup_table(&mut client);

            let mut endpoint = make_endpoint(1);

            // Batch 1: 50 records.
            let records1 = make_records(50);
            let batch1 = build_insert_batch(engine, &records1);
            encode_batch(&mut endpoint, &batch1);
            assert_eq!(records_written(&endpoint), 0);

            // Batch 2: 30 more records (ids 50..80).
            let records2: Vec<_> = (50..80)
                .map(|i| record(i, i % 2 == 0, Some(i as i64), &format!("record_{i}")))
                .collect();
            let batch2 = build_insert_batch(engine, &records2);
            encode_batch(&mut endpoint, &batch2);
            assert_eq!(records_written(&endpoint), 0);
        }

        #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
        pub fn progress_counter_advances_mid_batch_multi_thread(engine: &dyn ConnectorTestEngine) {
            let mut client = pg_client();
            setup_table(&mut client);

            // 4 workers, force flush every 5 records so each worker flushes
            // multiple times.  With 100 records spread across 4 workers, every
            // worker has ~25 records; 5 flushes of 5 records each.
            let mut endpoint = make_endpoint_flush_every(4, 5);

            let records = make_records(100);
            let batch = build_insert_batch(engine, &records);

            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            endpoint.encode(batch.clone()).unwrap();

            // Each worker can keep at most five of the 100 records in its buffer.
            wait(|| records_written(&endpoint) >= 80, 20_000)
                .expect("the workers did not flush 80 records before commit");
            let mid = records_written(&endpoint);
            assert!(mid <= 100, "counter exceeds total records: {mid}");

            endpoint.consumer().batch_end();
            assert_eq!(records_written(&endpoint), 0);

            // Final state in postgres matches all input records.
            let got = query_all(&mut client);
            assert_eq!(got, records);
        }
    }
}

#[cfg(test)]
mod record_tests {
    use super::*;

    /// The SQLSTATE of a failed statement is below the statement error and its contexts.
    #[test]
    fn sqlstate_of_a_statement_error() {
        use crate::test::postgres::postgres_url;

        let mut client = postgres::Client::connect(&postgres_url(), postgres::NoTls).unwrap();
        let source = BackoffError::from(client.execute("SELECT 1/0", &[]).unwrap_err());
        assert_eq!(sqlstate(&source), "22012");
        let error = anyhow::Error::new(statement_error("insert", 1, "row", source.into_source()))
            .context("write failed");
        assert_eq!(sqlstate_of(&error), "22012");
        assert_eq!(sqlstate_of(&anyhow!("no server error")), "none");
    }

    #[test]
    fn lost_transaction_record_keeps_server_reason() {
        let reason = "canceling statement due to statement timeout";
        let context = "postgres error: transient: SqlState: Some(E57014)";
        let source = anyhow::Error::new(std::io::Error::other(reason)).context(context);
        let error =
            TransactionLossCause::statement_failed(&source).lost_transaction_error("orders");
        assert!(error.should_retry());
        let error = error.into_source();
        let description =
            r#"the transaction was lost before the rows for table "orders" could be committed"#;
        let record = format!("{context}: {reason}");
        assert_eq!(
            find_first_error_with_user_data(&error).unwrap().user_data(),
            record
        );
        assert_eq!(
            format!("{error:#}"),
            format!("{description}\nInvalid fragment: '{record}'")
        );

        let long = TransactionLossCause::StatementFailed("日".repeat(MAX_LOST_CAUSE_LEN))
            .lost_transaction_error("orders")
            .into_source();
        let expected = "日".repeat((MAX_LOST_CAUSE_LEN - 3) / "日".len()) + "...";
        assert_eq!(
            find_first_error_with_user_data(&long).unwrap().user_data(),
            expected
        );

        let plain = TransactionLossCause::ConnectionFailed("connection closed".into())
            .lost_transaction_error("orders")
            .into_source();
        assert!(find_first_error_with_user_data(&plain).is_none());
        assert_eq!(
            plain.to_string(),
            format!("{description}: connection closed")
        );
    }

    #[test]
    fn statement_quotes_bounded_payload() {
        let detail = "s".repeat(MAX_CONNECTOR_ERROR_LEN / 2);
        let payload = "日".repeat(MAX_RECORD_LEN_IN_ERRMSG);
        let error = anyhow::Error::new(statement_error("insert", 8, &payload, anyhow!("{detail}")));
        let record = find_first_error_with_user_data(&error).unwrap().user_data();
        assert!(record.ends_with("...") && payload.starts_with(record.trim_end_matches("...")));
        let message = format!("{error:#}");
        assert!(message.starts_with(&format!(
            "while executing insert statement for 8 record(s) ({} bytes)",
            payload.len()
        )));
        assert!(message.ends_with(&detail));
        assert!(message.len() <= MAX_CONNECTOR_ERROR_LEN);
    }

    #[test]
    fn bad_command_quotes_payload() {
        let handler = PostgresOutputEndpointCommandHandler {
            extra_columns: Default::default(),
            allowed_extra_column_names: Default::default(),
        };
        let command = serde_json::json!({"bad": "command-value"});
        let error = handler.command(command.clone()).unwrap_err();
        assert_eq!(
            find_first_error_with_user_data(&error).unwrap().user_data(),
            command.to_string()
        );
        assert!(
            error
                .chain()
                .last()
                .unwrap()
                .to_string()
                .contains("unknown variant")
        );
    }
}

#[cfg(test)]
mod health_tests {
    use super::*;
    use crossbeam::channel::{Receiver, Sender, bounded, unbounded};
    use feldera_types::adapter_stats::ConnectorHealthStatus;

    /// A health state for two workers that sends each published description
    /// to the returned channel.
    fn recorder() -> (Arc<Mutex<EndpointHealth>>, Receiver<Option<String>>) {
        let (tx, rx) = unbounded();
        let state = EndpointHealth::new(2, Duration::from_millis(50), move |health| {
            assert!(matches!(
                (&health.status, &health.description),
                (ConnectorHealthStatus::Healthy, None)
                    | (ConnectorHealthStatus::Unhealthy, Some(_))
            ));
            tx.send(health.description).unwrap();
        });
        (Arc::new(Mutex::new(state)), rx)
    }

    /// A call is reported one time when it reaches the limit, and the
    /// connector is healthy again when the call returns.
    #[test]
    fn slow_call_clears_when_it_returns() {
        let (state, events) = recorder();
        let mut health = state.lock();
        let start = Instant::now();
        health.slow_after = SLOW_CALL_REPORT_AFTER;
        health.calls[1] = Some(("COMMIT", start));
        health.evaluate(start + Duration::from_secs(29));
        assert!(events.is_empty());
        let threshold = health.slow_after;
        health.evaluate(start + threshold);
        let text = events.try_recv().unwrap().unwrap();
        assert!(
            text.contains("worker-thread-1 has waited 30 s for PostgreSQL to answer (COMMIT)"),
            "{text}"
        );
        health.evaluate(start + Duration::from_secs(60));
        assert!(events.is_empty());
        health.calls[1] = None;
        health.evaluate(start + Duration::from_secs(61));
        assert!(events.try_recv().unwrap().is_none());
        health.evaluate(start + Duration::from_secs(62));
        assert!(events.is_empty());
    }

    /// A failure that a worker retries replaces a slow call, and stays until
    /// the batch ends, also when the slow call of another worker returns.
    #[test]
    fn latest_failure_wins_until_batch_end() {
        let (state, events) = recorder();
        let mut health = state.lock();
        let start = Instant::now();
        health.calls[0] = Some(("insert", start));
        health.evaluate(start + Duration::from_secs(1));
        assert!(events.try_recv().unwrap().unwrap().contains("insert"));
        for (worker, reason) in [(0, "first failure"), (1, "second failure")] {
            health.failure(worker, &anyhow!(reason));
            assert!(events.try_recv().unwrap().unwrap().contains(reason));
            health.failure(worker, &anyhow!(reason));
            assert!(events.is_empty());
        }
        health.evaluate(start + Duration::from_secs(2));
        health.calls[0] = None;
        health.evaluate(start + Duration::from_secs(3));
        assert!(events.is_empty());
        // The batch ends, dropped or not, so no worker retries.
        health.batch_end();
        assert!(events.try_recv().unwrap().is_none());
        health.evaluate(start + Duration::from_secs(4));
        assert!(events.is_empty());
        health.failure(1, &anyhow!("third failure"));
        assert!(events.try_recv().is_ok());
        health.batch_end();
        assert!(events.try_recv().unwrap().is_none());
        health.calls[0] = Some(("insert", start));
        health.evaluate(start + Duration::from_secs(5));
        assert!(events.try_recv().unwrap().unwrap().contains("insert"));
    }

    /// An endpoint with one worker handle and no database.
    fn test_endpoint(
        handle: WorkerHandle,
        health: Arc<Mutex<EndpointHealth>>,
        shutdown_token: Option<CancellationToken>,
    ) -> PostgresOutputEndpoint {
        PostgresOutputEndpoint {
            endpoint_id: EndpointId::default(),
            endpoint_name: "test".into(),
            config: serde_json::from_value(
                serde_json::json!({"uri": "postgres://localhost", "table": "t"}),
            )
            .unwrap(),
            extra_columns: Default::default(),
            controller: Weak::new(),
            shutdown_token,
            handles: vec![handle],
            health,
            txn_start: Instant::now(),
            num_bytes: 0,
            num_rows: 0,
            records_written: Default::default(),
        }
    }

    /// Drops an endpoint whose worker thread does not end until the test
    /// releases it. The second channel tells when the drop returned.
    fn drop_with_a_blocked_worker(
        shutdown_token: Option<CancellationToken>,
    ) -> (Sender<()>, Receiver<()>) {
        let (release, blocked) = bounded::<()>(0);
        let (cmd_tx, commands) = bounded(1);
        cmd_tx.try_send(WorkerCommand::BatchEnd).unwrap();
        let thread = std::thread::spawn(move || {
            let _ = blocked.recv();
            drop(commands);
        });
        let handle = WorkerHandle {
            cmd_tx,
            result_rx: bounded(1).1,
            thread: Some(thread),
        };
        let endpoint = test_endpoint(handle, recorder().0, shutdown_token);
        let (done, dropped) = bounded(0);
        std::thread::spawn(move || {
            drop(endpoint);
            let _ = done.send(());
        });
        (release, dropped)
    }

    /// With the shutdown token of a pipeline, the drop does not wait for a
    /// worker that does not end.
    #[test]
    fn drop_returns_with_a_blocked_worker() {
        let (release, dropped) = drop_with_a_blocked_worker(Some(CancellationToken::new()));
        dropped
            .recv_timeout(Duration::from_secs(5))
            .expect("the endpoint did not drop within 5 seconds");
        drop(release);
    }

    /// With no pipeline, the drop waits for the worker, so that no thread
    /// keeps a connection open.
    #[test]
    fn drop_without_a_controller_joins_the_worker() {
        let (release, dropped) = drop_with_a_blocked_worker(None);
        assert_eq!(
            dropped.recv_timeout(2 * WORKER_SHUTDOWN_TIMEOUT),
            Err(RecvTimeoutError::Timeout)
        );
        drop(release);
        dropped
            .recv_timeout(Duration::from_secs(5))
            .expect("the endpoint did not drop after the worker finished");
    }

    /// A stop ends the wait for a worker that does not reply, and a later
    /// wait does not take the late reply.
    #[test]
    fn wait_for_a_silent_worker_ends_on_shutdown() {
        let (state, events) = recorder();
        let worker = WorkerHealth {
            endpoint: state.clone(),
            worker: 0,
        };
        let (cmd_tx, commands) = bounded(3);
        let (result_tx, result_rx) = bounded(1);
        let handle = WorkerHandle {
            cmd_tx,
            result_rx,
            thread: None,
        };
        let token = CancellationToken::new();
        let mut endpoint = test_endpoint(handle, state, Some(token.clone()));
        let (done, returned) = bounded(1);
        let waiter = std::thread::spawn(move || {
            let _ = done.send(endpoint.finish_batch());
            endpoint
        });
        let timeout = Duration::from_secs(5);
        assert!(matches!(
            commands.recv_timeout(timeout),
            Ok(WorkerCommand::BatchEnd)
        ));
        let _call = worker.call("insert");
        // The slow call report shows that the endpoint has waited for the reply.
        events.recv_timeout(timeout).expect("no slow call report");
        token.cancel();
        returned
            .recv_timeout(timeout)
            .expect("the wait did not end")
            .unwrap_err();

        result_tx.send(Ok((1, 1))).unwrap();
        let endpoint = waiter.join().unwrap();
        let handle = &endpoint.handles[0];
        assert!(matches!(
            handle.reply(&endpoint.health, endpoint.shutdown_token.as_ref()),
            Err(WorkerWaitError::Stopped)
        ));
        assert_eq!(handle.result_rx.try_recv().unwrap().unwrap(), (1, 1));
    }

    /// A stop ends a send to a worker that takes no commands.
    #[test]
    fn wait_for_a_full_command_channel_ends_on_shutdown() {
        let (cmd_tx, commands) = bounded(1);
        cmd_tx.try_send(WorkerCommand::BatchEnd).unwrap();
        let handle = WorkerHandle {
            cmd_tx,
            result_rx: bounded(1).1,
            thread: None,
        };
        let token = CancellationToken::new();
        let mut endpoint = test_endpoint(handle, recorder().0, Some(token.clone()));
        let (done, returned) = bounded(1);
        std::thread::spawn(move || {
            let _ = done.send(endpoint.finish_batch());
        });
        assert!(matches!(
            returned.recv_timeout(2 * SHUTDOWN_POLL_INTERVAL),
            Err(RecvTimeoutError::Timeout)
        ));
        token.cancel();
        returned
            .recv_timeout(Duration::from_secs(5))
            .expect("the send did not end")
            .unwrap_err();
        drop(commands);
    }

    /// The endpoint reports a slow call of a worker while it waits for the
    /// reply of that worker.
    #[test]
    fn waiting_for_a_worker_reports_its_slow_call() {
        let (state, events) = recorder();
        let worker = WorkerHealth {
            endpoint: state.clone(),
            worker: 0,
        };
        let (cmd_tx, commands) = unbounded();
        let (result_tx, result_rx) = unbounded();
        let handle = WorkerHandle {
            cmd_tx,
            result_rx,
            thread: None,
        };
        let mut endpoint = test_endpoint(handle, state, None);
        let thread = std::thread::spawn(move || {
            assert!(matches!(
                commands.recv_timeout(Duration::from_secs(5)),
                Ok(WorkerCommand::BatchEnd)
            ));
            let call = worker.call("COMMIT");
            let slow = events
                .recv_timeout(Duration::from_secs(5))
                .expect("no slow call report");
            assert!(slow.unwrap().contains("PostgreSQL to answer (COMMIT)"));
            drop(call);
            assert!(events.try_recv().unwrap().is_none());
            result_tx.send(Ok((0, 0))).unwrap();
        });
        let result = endpoint.finish_batch();
        thread.join().unwrap();
        result.unwrap();
    }
}

#[cfg(test)]
mod library_error_tests {
    use super::{
        Arc, ConnectionPhase, EndpointHealth, Mutex, SLOW_CALL_REPORT_AFTER, WorkerHealth,
    };

    use feldera_types::transport::postgres::PostgresWriterConfig;
    use serde_json::json;

    fn test_worker() -> WorkerHealth {
        WorkerHealth {
            worker: 0,
            endpoint: Arc::new(Mutex::new(EndpointHealth::new(
                1,
                SLOW_CALL_REPORT_AFTER,
                |_| {},
            ))),
        }
    }

    /// A CA file that is not there fails the start, and is waited out at a
    /// reconnect. When the file is back, the TLS setup works again.
    #[test]
    fn reconnect_waits_for_a_missing_ca_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ca.pem");
        let config: PostgresWriterConfig = serde_json::from_value(json!({
            "uri": "postgres://localhost", "table": "t", "ssl_ca_location": path,
        }))
        .unwrap();
        let worker = test_worker();
        for phase in [ConnectionPhase::Start, ConnectionPhase::Reconnect] {
            let Err(error) = super::connect(&config, "pg_out", phase, &worker) else {
                panic!("missing CA certificate");
            };
            assert_eq!(error.should_retry(), phase == ConnectionPhase::Reconnect);
            assert!(
                error.message().contains(path.to_str().unwrap()),
                "{}",
                error.message()
            );
            if phase == ConnectionPhase::Reconnect {
                assert!(
                    error.message().contains("Restore the TLS"),
                    "{}",
                    error.message()
                );
            }
        }
        let ca = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        std::fs::write(path, ca.cert.pem()).unwrap();
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        assert!(
            super::make_tls_connector(&config.tls, "pg_out")
                .unwrap()
                .is_some()
        );
    }

    /// The driver echoes an unknown option name, so a password pasted in
    /// place of an option name shows in its message. The registered value
    /// shows as its reference.
    #[test]
    fn a_password_the_driver_echoes_is_redacted() {
        let value = "output-typo-pw-2136";
        let reference = "${secret:kubernetes:pg/output-typo}";
        feldera_types::secret_redaction::secret_redactor().register(reference, value);
        let config: PostgresWriterConfig = serde_json::from_value(json!({
            "uri": format!("postgresql://alice@/orders?host=/nonexistent-feldera-2136/pg&{value}=1"),
            "table": "t",
        }))
        .unwrap();
        let Err(error) = super::connect(&config, "pg_out", ConnectionPhase::Start, &test_worker())
        else {
            panic!("the option is unknown");
        };

        let text = format!("{:#}", error.inner());
        assert!(!text.contains(value), "password in error: {text}");
        assert!(
            text.contains("unknown option"),
            "driver text missing: {text}"
        );
    }
}
