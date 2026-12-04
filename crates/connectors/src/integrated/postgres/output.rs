use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{io::Write, str::FromStr, sync::Weak, time::Duration};

use super::{
    error::BackoffError, prepared_statements::PreparedStatements, tls::make_tls_connector,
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
use feldera_adapterlib::catalog::SerKeyRange;
use feldera_adapterlib::format::MAX_RECORD_LEN_IN_ERRMSG;
use feldera_adapterlib::transport::{
    CommandHandler, OutputBatchType, OutputEndpointCallbacks, Step,
};
use feldera_types::{
    format::json::JsonFlavor,
    library_error::LibraryError,
    program_schema::{Relation, SqlIdentifier},
    transport::postgres::{PostgresWriteMode, PostgresWriterConfig},
};
use parking_lot::RwLock;
use postgres::{Client, NoTls, Statement};
use serde::Deserialize;

/// Commands sent to all workers at once.
#[derive(Clone, Copy)]
enum BroadcastCommand {
    BatchStart,
    BatchEnd,
    Shutdown,
}

enum WorkerCommand {
    Broadcast(BroadcastCommand),
    Encode(Box<dyn SerKeyRange>),
}

enum WorkerResult {
    Ok { num_bytes: usize, num_rows: usize },
    Err(anyhow::Error),
}

/// Maximum number of times a worker writes one batch.
///
/// This bounds repeated failures once a connection has come back; waiting for
/// postgres to return happens inside each attempt, in
/// [`PostgresWorker::retry_connecting_with_backoff`], and is not bounded.
///
/// The second attempt starts at once. Each later attempt waits one second
/// longer than the one before it, so the waits add up to 36 seconds. See
/// [`PostgresWorker::write_attempt_wait`].
const MAX_BATCH_WRITE_ATTEMPTS: usize = 10;

/// Maximum length of the cause of a lost transaction in an error message.
const MAX_LOST_CAUSE_LEN: usize = 1024;

/// The partition of a batch assigned to a worker, retained until the batch
/// commits so that the worker can write it again.
///
/// A [`SerKeyRange`] holds the batch and hands out a fresh cursor per call,
/// and the controller keeps the batch alive across
/// `batch_start`/`encode`/`batch_end` regardless, so retaining this costs a
/// reference count rather than a copy of the data.
struct PendingBatch {
    range: Box<dyn SerKeyRange>,
    /// The extra column values captured when the batch was first encoded.
    /// Writing it again reuses them, so a rewrite produces the same rows even if
    /// the configured values have changed since.
    extra_columns: BTreeMap<String, Option<serde_json::Value>>,
}

/// What has become of the transaction a worker is writing its batch into.
///
/// Postgres aborts a transaction on any statement error and answers a subsequent
/// `COMMIT` with `ROLLBACK` rather than an error, so a commit reporting success
/// proves nothing on its own: only this tells the worker whether the rows it
/// counted reached the table.
#[derive(PartialEq, Eq)]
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
    /// The worker attempted a rollback before it reported the encode failure.
    EncodeFailed { rollback: String },
}

/// What [`PostgresWorker::retry_connecting_with_backoff`] did.
enum Reconnect {
    /// The worker has a new connection, with its statements prepared.
    Connected,
    /// The server answered and did not prepare the statements, for a cause
    /// that can go away. This uses one attempt to write the batch.
    Failed(anyhow::Error),
    /// The worker has no connection: the failure is permanent, and was
    /// reported, or the pipeline is stopping.
    GaveUp,
}

/// A failure of [`PostgresWorker::retry_connecting`].
struct ReconnectError {
    error: BackoffError,
    /// The worker logged in, and the session did not prepare the statements.
    /// A failure to log in has no session that can stay open, whatever the
    /// severity of the error.
    prepare: bool,
}

/// A single postgres worker that owns a connection and runs on a dedicated thread.
struct PostgresWorker {
    worker_idx: usize,
    endpoint_id: EndpointId,
    endpoint_name: String,
    table: String,
    /// The connection. `None` after a reconnect that failed, until the next
    /// attempt to write a batch connects again.
    client: Option<postgres::Client>,
    config: PostgresWriterConfig,
    extra_columns: Arc<RwLock<BTreeMap<String, Option<serde_json::Value>>>>,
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
    lost_cause: Option<String>,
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
        self.transaction = None;
    }
}

fn connect(config: &PostgresWriterConfig, endpoint_name: &str) -> Result<Client, BackoffError> {
    let pgcnf = postgres::Config::from_str(&config.uri)
        .map_err(LibraryError::wrap)
        .map_err(|e| {
            BackoffError::Permanent(anyhow!("error parsing postgres connection string: {e}"))
        })?;

    let client = match make_tls_connector(&config.tls, endpoint_name) {
        Ok(Some(connector)) => {
            tracing::debug!("CA certificate provided, connecting to postgres with TLS");
            pgcnf.connect(connector)
        }
        Ok(None) => {
            tracing::debug!("no CA certificates provided, connecting to postgres without TLS");
            pgcnf.connect(NoTls)
        }
        Err(e) => return Err(BackoffError::Permanent(e)),
    }
    .map_err(BackoffError::connecting)?;

    Ok(client)
}

impl PostgresWorker {
    #[allow(clippy::too_many_arguments)]
    fn new(
        idx: usize,
        endpoint_id: EndpointId,
        endpoint_name: &str,
        config: &PostgresWriterConfig,
        extra_columns: Arc<RwLock<BTreeMap<String, Option<serde_json::Value>>>>,
        key_schema: &Relation,
        value_schema: &Relation,
        controller: Weak<ControllerInner>,
        records_written: Arc<AtomicU64>,
    ) -> Result<Self, BackoffError> {
        let table = config.table.to_owned();
        let mut client = connect(config, endpoint_name)?;

        let prepared_statements =
            PreparedStatements::new(key_schema, value_schema, config, &mut client)?;

        Ok(Self {
            worker_idx: idx,
            endpoint_id,
            endpoint_name: endpoint_name.to_owned(),
            controller,
            table,
            config: config.clone(),
            extra_columns,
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
        name: &str,
        num_records: usize,
    ) {
        // Nothing more can reach the table through this transaction, so pushing
        // the rest of the batch at it only produces more failures to report.
        // The whole transaction will eventually be retried.
        if self.transaction_state != TransactionState::Open {
            return;
        }

        let Err(e) = self.exec_statement_inner(stmt, &mut value, name, num_records) else {
            return;
        };

        // Retrying the statement here cannot work: recovering takes a new
        // transaction and a fresh encode, which `write_batch` drives.
        let recoverable = e.should_retry();

        let Some(controller) = self.controller.upgrade() else {
            tracing::warn!("controller is shutting down: aborting");
            return;
        };
        controller.output_transport_error(
            self.endpoint_id,
            &self.endpoint_name,
            !recoverable,
            e.inner(),
            Some("pg_exec"),
        );
    }

    fn exec_statement_inner(
        &mut self,
        stmt: Statement,
        value: &mut Vec<u8>,
        name: &str,
        num_records: usize,
    ) -> Result<(), BackoffError> {
        if value.last() != Some(&b']') {
            value.push(b']');
        }

        if value.len() <= 2 {
            return Ok(());
        }

        let v: &str = std::str::from_utf8(value.as_slice()).map_err(|e| {
            BackoffError::Permanent(anyhow!("record contains non utf-8 characters: {e}"))
        })?;

        let result = self
            .transaction()
            .map_err(BackoffError::Permanent)?
            .execute(&stmt, &[&v]);

        if let Err(e) = result {
            // Report only a prefix of the payload: it holds a whole batch of
            // records, up to `max_buffer_size`, which is far too large
            // to keep in the error list served by `/stats`. The postgres error
            // below the context embeds the failing row, so a fixed prefix
            // bound can push the whole message past MAX_CONNECTOR_ERROR_LEN;
            // give the prefix only the room the error chain leaves over.
            const ERRMSG_HEADROOM_BYTES: usize = 512;
            let error = BackoffError::from(e);
            let cause = error.message();
            let payload_prefix_budget = MAX_CONNECTOR_ERROR_LEN
                .saturating_sub(error.message_len() + ERRMSG_HEADROOM_BYTES)
                .min(MAX_RECORD_LEN_IN_ERRMSG);
            let error = error.context(format!(
                "while executing {name} statement for {num_records} record(s) ({} bytes), which start with: {}",
                v.len(),
                truncate_ellipse(v, payload_prefix_budget, "...")
            ));

            // Transaction state is decided by whether the error is retry-able.
            self.transaction_state = if error.should_retry() {
                self.lost_cause = Some(cause);
                TransactionState::Lost
            } else {
                TransactionState::Rejected
            };

            return Err(error);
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
        self.transaction = None;
        self.num_bytes = 0;
        self.num_rows = 0;

        // Close the old session before the new one logs in. The server or a
        // pooler can limit the connections of the role, and the old session
        // then holds the slot that the new one needs.
        self.client = None;
        let mut client =
            connect(&self.config, &self.endpoint_name).map_err(|error| ReconnectError {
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
            self.worker_idx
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
                return Reconnect::GaveUp;
            }

            tracing::info!(
                "worker-thread-{} retrying to connect to postgres",
                self.worker_idx
            );
            match self.retry_connecting() {
                Ok(_) => return Reconnect::Connected,
                Err(e) => {
                    // Only a failure that ends the loop leaves the endpoint
                    // unable to reach postgres.
                    let retry = e.error.should_retry();
                    let server_answered = e.prepare && e.error.session_stays_open();
                    let error = e.error.inner();
                    let reported = anyhow!("{error}");
                    if let Some(controller) = self.controller.upgrade() {
                        controller.output_transport_error(
                            self.endpoint_id,
                            &self.endpoint_name,
                            !retry,
                            reported,
                            Some("pg_conn_retry"),
                        );
                    }
                    if !retry {
                        return Reconnect::GaveUp;
                    }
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
                return Reconnect::GaveUp;
            }
            n_retries += 1;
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
    fn write_attempt_wait(attempt: usize) -> Duration {
        Self::backoff_after(attempt.saturating_sub(1) as u32)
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

    /// Waits `duration` before the next connection attempt, giving up as soon as
    /// the pipeline is asked to stop. Returns whether the wait ran to completion.
    fn backoff_unless_shutdown(&self, duration: Duration) -> bool {
        const SLICE: Duration = Duration::from_millis(100);

        let mut remaining = duration;
        while !remaining.is_zero() {
            if self.shutting_down() {
                return false;
            }
            let slice = remaining.min(SLICE);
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
    /// if that is necessary, and it limits the number of attempts.
    ///
    /// This does not wait and does not connect again. The endpoint waits for
    /// the reply of each worker before it gives rows to any of them, so a wait
    /// here holds the transactions that the other workers opened.
    ///
    /// Returns the failure, if there is one to report.
    fn start_batch(&mut self) -> Option<anyhow::Error> {
        let error = self.batch_start_inner().err()?;
        self.transaction_state = TransactionState::Lost;
        self.lost_cause = Some(error.message());

        // A pipeline that is stopping has no use for the transaction.
        if self.shutting_down() {
            tracing::warn!(
                "controller is shutting down: abandoning the transaction that \
                 worker-thread-{} could not start: {}",
                self.worker_idx,
                error.inner()
            );
            return None;
        }
        Some(error.inner())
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
        self.transaction = None;

        let client = self.client.as_mut().ok_or_else(|| {
            BackoffError::Temporary(anyhow!(
                "the worker has no connection to PostgreSQL, because it could not open \
                 one again after an earlier failure"
            ))
        })?;
        let txn = client.transaction()?;

        // SAFETY: The transaction borrows `self.client`. Both live on this
        // worker's dedicated thread and never move. The borrow ends before the
        // next one begins: `batch_end_inner` commits or rolls the transaction
        // back, and the line above releases it on the paths that do not reach
        // `batch_end_inner`.
        let transaction: postgres::Transaction<'static> = unsafe { std::mem::transmute(txn) };
        self.transaction = Some(transaction);

        // Start counting afresh: whatever the previous transaction wrote was
        // either reported at its commit or lost with it. Writing a batch again
        // encodes it from the start, so its rows are counted from the start too.
        self.num_bytes = 0;
        self.num_rows = 0;
        self.batch_rows = 0;
        self.transaction_state = TransactionState::Open;

        Ok(())
    }

    /// Roll back the transaction and return any failure text for the batch error.
    fn rollback(transaction: postgres::Transaction<'_>) -> String {
        match transaction.rollback().map_err(LibraryError::wrap) {
            Ok(()) => String::new(),
            Err(e) => format!(" Rolling the transaction back also failed: {e}."),
        }
    }

    /// Flush remaining buffers, commit the transaction, and return (bytes, rows) written.
    fn batch_end_inner(&mut self) -> Result<(usize, usize), BackoffError> {
        if let TransactionState::EncodeFailed { rollback } = &self.transaction_state {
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
            self.transaction = None;
            self.num_bytes = 0;
            self.num_rows = 0;
            let cause = self.lost_cause.take();
            return Err(BackoffError::Temporary(anyhow!(
                "the transaction was lost before the rows for table {:?} could be \
                 committed: {}",
                self.table,
                truncate_ellipse(
                    cause
                        .as_deref()
                        .unwrap_or("the connection to PostgreSQL dropped"),
                    MAX_LOST_CAUSE_LEN,
                    "..."
                )
            )));
        }

        let transaction = self.transaction.take().ok_or_else(|| {
            BackoffError::Permanent(anyhow!(
                "postgres: attempted to commit a transaction that hasn't been started"
            ))
        })?;

        // PostgreSQL can report a successful commit for a transaction it rolled back.
        if self.transaction_state == TransactionState::Rejected {
            let rollback = Self::rollback(transaction);
            return Err(BackoffError::Permanent(anyhow!(
                "PostgreSQL rejected one of the statements writing to table {:?} and \
                 aborted the transaction, so {} row(s) from the current batch were \
                 dropped. The rejected statement is reported as a separate \
                 error.{rollback}",
                self.table,
                self.batch_rows,
            )));
        }

        transaction.commit()?;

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
    /// One case stays ambiguous. When the commit itself fails on a lost
    /// connection, whether the server applied it is unknowable, and this writes
    /// the batch again. In `materialized` mode that is harmless, since an insert
    /// resolves conflicts and updates and deletes are idempotent. In `cdc` mode
    /// the target is append-only, so a batch that did commit gains a duplicate
    /// set of rows. Duplicates are the lesser evil for an event log, and this
    /// connector does not claim to be fault tolerant either way.
    fn write_batch(&mut self) -> AnyResult<(usize, usize)> {
        // A worker that got no rows of this batch has nothing to write again,
        // so its lost transaction is not a failure of the batch. The other
        // workers can have committed all the rows.
        if self.transaction_state == TransactionState::Lost && !self.has_pending_rows() {
            self.transaction = None;
            self.lost_cause = None;

            // One attempt to have a connection for the next batch. If it
            // fails, the worker connects again when a batch gives it rows.
            if let Err(e) = self.retry_connecting() {
                tracing::warn!(
                    "postgres: worker-thread-{} has no rows in this batch and could not \
                     open its connection again: {}",
                    self.worker_idx,
                    e.error.inner()
                );
            }
            return Ok((0, 0));
        }

        let mut last_error = None;

        for attempt in 0..MAX_BATCH_WRITE_ATTEMPTS {
            if attempt > 0 {
                let reconnect = if self.backoff_unless_shutdown(Self::write_attempt_wait(attempt)) {
                    self.retry_connecting_with_backoff()
                } else {
                    Reconnect::GaveUp
                };

                match reconnect {
                    Reconnect::Connected => (),
                    Reconnect::Failed(error) => {
                        last_error = Some(error);
                        continue;
                    }
                    // Without a connection, the attempts that are left would
                    // each fail in the same way.
                    Reconnect::GaveUp if self.shutting_down() => {
                        return Err(anyhow!(
                            "the pipeline stopped before the rows for table {:?} could be \
                             written again; the last failure was: {}",
                            self.table,
                            last_error.expect("an attempt failed before this one")
                        ));
                    }
                    Reconnect::GaveUp => {
                        return Err(anyhow!(
                            "gave up writing to table {:?} because the connection to \
                             PostgreSQL cannot be opened again, so these rows were dropped; \
                             make sure that the server accepts connections with the URI and \
                             the credentials of this connector; the last failure was: {}",
                            self.table,
                            last_error.expect("an attempt failed before this one")
                        ));
                    }
                }

                // The connection can drop again while restarting, which is just
                // another attempt rather than the end of the batch.
                match self.restart_batch() {
                    Ok(()) => (),
                    Err(e) if e.should_retry() => {
                        let error = e.inner();
                        tracing::error!(
                            "postgres: worker-thread-{} could not start a batch again \
                             (attempt {} of {MAX_BATCH_WRITE_ATTEMPTS}): {error}",
                            self.worker_idx,
                            attempt + 1,
                        );
                        last_error = Some(error);
                        continue;
                    }
                    Err(e) => return Err(e.inner()),
                }
            }

            match self.batch_end_inner() {
                Ok(totals) => return Ok(totals),
                Err(e) if e.should_retry() => {
                    let error = e.inner();
                    tracing::error!(
                        "postgres: worker-thread-{} lost its transaction while writing a batch \
                         (attempt {} of {MAX_BATCH_WRITE_ATTEMPTS}), writing it again: {error}",
                        self.worker_idx,
                        attempt + 1,
                    );
                    last_error = Some(error);
                }
                Err(e) => return Err(e.inner()),
            }
        }

        Err(anyhow!(
            "gave up writing to table {:?} after {MAX_BATCH_WRITE_ATTEMPTS} attempts, so \
             these rows were dropped; the last failure was: {}",
            self.table,
            last_error.expect("the loop records a failure before it gives up")
        ))
    }

    /// Whether the worker has rows of the current batch to write. A worker
    /// can get no part of a batch, or a part that has no rows.
    fn has_pending_rows(&self) -> bool {
        self.pending_batch.as_ref().is_some_and(|pending| {
            // A cursor that does not open is for the write to report.
            pending
                .range
                .cursor()
                .map_or(true, |cursor| cursor.key_valid())
        })
    }

    /// Open a fresh transaction and encode the retained batch into it again.
    fn restart_batch(&mut self) -> Result<(), BackoffError> {
        // The buffers may hold a partly built payload from the failed attempt.
        // `batch_start_inner` resets the counts and the transaction state.
        self.clear_buffers();

        self.batch_start_inner()?;

        // A worker that was handed no partition of this batch has nothing to
        // write again; its transaction is simply empty.
        let Some(pending) = self.pending_batch.take() else {
            return Ok(());
        };
        let result = match pending.range.cursor() {
            Ok(mut cursor) => self.encode_cursor(cursor.as_mut(), pending.extra_columns.clone()),
            Err(e) => Err(e),
        };
        self.pending_batch = Some(pending);

        // Encoding fails on serialization, which will fail the same way
        // however many times the batch is written again, or on reading the
        // batch, which the worker does not retry either.
        if let Err(e) = result {
            // This ends the batch, and no one downstream commits or rolls back
            // the transaction just opened, so release it here rather than leave
            // the session idle in a transaction until the next batch starts.
            self.transaction = None;
            return Err(BackoffError::Permanent(e));
        }

        Ok(())
    }

    /// Encode records from the cursor into postgres within the current transaction.
    fn encode_cursor(
        &mut self,
        cursor: &mut dyn SerCursor,
        extra_columns: BTreeMap<String, Option<serde_json::Value>>,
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
                        self.serialize_extra_columns(&mut buf, &extra_columns)?;

                        if self.is_cdc() {
                            self.serialize_cdc_fields(op, &mut buf)?;
                        }
                        self.insert(buf);
                    }
                    IndexedOperationType::Delete => {
                        let mut buf: Vec<u8> = Vec::new();

                        if self.is_cdc() {
                            cursor.serialize_val(&mut buf)?;
                            self.serialize_extra_columns(&mut buf, &extra_columns)?;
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
                        self.serialize_extra_columns(&mut buf, &extra_columns)?;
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
    fn run(
        mut self,
        cmd_rx: crossbeam::channel::Receiver<WorkerCommand>,
        result_tx: crossbeam::channel::Sender<WorkerResult>,
    ) {
        while let Ok(cmd) = cmd_rx.recv() {
            match cmd {
                WorkerCommand::Broadcast(BroadcastCommand::BatchStart) => {
                    let _ = result_tx.send(match self.start_batch() {
                        None => WorkerResult::Ok {
                            num_bytes: 0,
                            num_rows: 0,
                        },
                        Some(e) => WorkerResult::Err(e),
                    });
                }
                WorkerCommand::Encode(range) => {
                    let extra_columns = self.extra_columns.read().clone();
                    let result = if self.transaction_state == TransactionState::Lost {
                        // The transaction did not start, so there is nothing to
                        // encode into: `write_batch` encodes the batch when it
                        // has a transaction.
                        Ok(())
                    } else {
                        match range.cursor() {
                            Ok(mut cursor) => {
                                self.encode_cursor(cursor.as_mut(), extra_columns.clone())
                            }
                            Err(e) => Err(e),
                        }
                    };
                    // Hold on to the batch: if the connection drops before the
                    // transaction commits, `write_batch` encodes it again.
                    self.pending_batch = Some(PendingBatch {
                        range,
                        extra_columns,
                    });
                    let _ = match result {
                        Ok(()) => result_tx.send(WorkerResult::Ok {
                            num_bytes: 0,
                            num_rows: 0,
                        }),
                        Err(e) => {
                            // Other workers can need these locks before the endpoint ends the batch.
                            let rollback = self
                                .transaction
                                .take()
                                .map(Self::rollback)
                                .unwrap_or_default();
                            self.transaction_state = TransactionState::EncodeFailed { rollback };
                            self.clear_buffers();
                            result_tx.send(WorkerResult::Err(e))
                        }
                    };
                }
                WorkerCommand::Broadcast(BroadcastCommand::BatchEnd) => {
                    let _ = match self.write_batch() {
                        Ok((num_bytes, num_rows)) => result_tx.send(WorkerResult::Ok {
                            num_bytes,
                            num_rows,
                        }),
                        Err(e) => result_tx.send(WorkerResult::Err(e)),
                    };
                    // Release the batch, and with it the worker's reference to
                    // the data the controller handed it.
                    self.pending_batch = None;
                    // A batch that failed must leave no rows for the next batch.
                    self.clear_buffers();

                    // The next batch borrows the client again behind a
                    // transmute, so no transaction may outlive this one. Every
                    // test that writes a batch checks this.
                    debug_assert!(
                        self.transaction.is_none(),
                        "worker-thread-{} finished a batch with its transaction still open",
                        self.worker_idx
                    );
                }
                WorkerCommand::Broadcast(BroadcastCommand::Shutdown) => break,
            }
        }
    }
}

struct WorkerHandle {
    cmd_tx: crossbeam::channel::Sender<WorkerCommand>,
    result_rx: crossbeam::channel::Receiver<WorkerResult>,
    thread: Option<std::thread::JoinHandle<()>>,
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
    handles: Vec<WorkerHandle>,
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
            allowed_extra_column_names: config.extra_columns.iter().cloned().collect(),
        }
    }
}

impl CommandHandler for PostgresOutputEndpointCommandHandler {
    fn command(&self, command: serde_json::Value) -> AnyResult<serde_json::Value> {
        let command = serde_json::from_value::<PostgresOutputEndpointCommand>(command.clone())
            .map_err(|e| {
                let command = truncate_ellipse(
                    &command.to_string(),
                    MAX_RECORD_LEN_IN_ERRMSG,
                    "...",
                )
                .into_owned();
                anyhow!("Postgres output connector failed to parse command '{command}' with the following error: {e}")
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
        for handle in &self.handles {
            let _ = handle
                .cmd_tx
                .send(WorkerCommand::Broadcast(BroadcastCommand::Shutdown));
        }
        for handle in &mut self.handles {
            if let Some(thread) = handle.thread.take() {
                let _ = thread.join();
            }
        }
    }
}

/// Ensures `config.extra_columns` has no duplicates and no name matches a column in `value_schema`.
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
    for name in &config.extra_columns {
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
        if let Some(c) = controller.upgrade() {
            c.status
                .register_batch_progress_counter(&endpoint_id, records_written.clone());
        }

        for i in 0..num_threads {
            let worker = PostgresWorker::new(
                i,
                endpoint_id,
                endpoint_name,
                config,
                extra_columns.clone(),
                &key_schema,
                value_schema,
                controller.clone(),
                records_written.clone(),
            )
            .map_err(|e| ControllerError::output_transport_error(endpoint_name, true, e.inner()))?;

            let (cmd_tx, cmd_rx) = crossbeam::channel::bounded(1);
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
            handles,
            txn_start: std::time::Instant::now(),
            num_bytes: 0,
            num_rows: 0,
            records_written,
        })
    }

    /// Send `cmd` to every worker, wait for all replies, and accumulate byte/row counts.
    fn broadcast_and_collect(&mut self, cmd: BroadcastCommand) -> Result<(), anyhow::Error> {
        for handle in &self.handles {
            let _ = handle.cmd_tx.send(WorkerCommand::Broadcast(cmd));
        }

        let mut errors: Vec<anyhow::Error> = Vec::new();

        for handle in &self.handles {
            match handle.result_rx.recv() {
                Ok(WorkerResult::Ok {
                    num_bytes,
                    num_rows,
                }) => {
                    self.num_bytes += num_bytes;
                    self.num_rows += num_rows;
                }
                Ok(WorkerResult::Err(e)) => {
                    errors.push(e);
                }
                Err(_) => {
                    errors.push(anyhow!("worker thread disconnected"));
                }
            }
        }

        if !errors.is_empty() {
            let msg = errors
                .iter()
                .map(|e| format!("{e:#}"))
                .collect::<Vec<_>>()
                .join("; ");
            // With one writer thread, which is the default, naming the count
            // adds nothing to what the failure itself already says.
            if errors.len() == 1 {
                bail!("{msg}");
            }
            bail!(
                "{} of the connector's writer threads failed: {msg}",
                errors.len()
            );
        }

        Ok(())
    }
}

impl OutputConsumer for PostgresOutputEndpoint {
    fn max_buffer_size_bytes(&self) -> usize {
        self.config.max_buffer_size.as_usize()
    }

    fn batch_start(&mut self, _step: Step, _batch_type: OutputBatchType) {
        self.txn_start = std::time::Instant::now();
        self.records_written.store(0, Ordering::Relaxed);

        match self.broadcast_and_collect(BroadcastCommand::BatchStart) {
            Ok(()) => (),
            Err(err) => {
                let Some(controller) = self.controller.upgrade() else {
                    tracing::warn!("controller is shutting down: aborting");
                    return;
                };
                // A worker thread that ended cannot write the batch again.
                let worker_ended = self
                    .handles
                    .iter()
                    .any(|handle| handle.thread.as_ref().is_none_or(|t| t.is_finished()));
                let error = if worker_ended {
                    anyhow!("failed to start Postgres transaction(s): {err:#}")
                } else {
                    // Not fatal: the worker writes the batch again when the
                    // batch ends, and reports there if it gives up.
                    anyhow!(
                        "failed to start Postgres transaction(s), the batch will be \
                         written again: {err:#}"
                    )
                };
                controller.output_transport_error(
                    self.endpoint_id,
                    &self.endpoint_name,
                    worker_ended,
                    error,
                    Some("pg_batch_start"),
                );
            }
        }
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
        let result = self.broadcast_and_collect(BroadcastCommand::BatchEnd);
        // Reset progress on every batch_end, regardless of outcome: on success
        // the records have been committed; on failure the counter would
        // otherwise leak across batches.
        self.records_written.store(0, Ordering::Relaxed);

        // Report what committed even when a worker failed. Each worker commits
        // its own transaction, so a batch that failed in one worker still wrote
        // the rows the others committed, and `broadcast_and_collect` accumulated
        // only those. Taking the totals here, rather than on the success path
        // alone, also keeps a failed batch from carrying them into the next one.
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
            }
            // A stop of the pipeline ends the wait of a worker that writes a
            // batch again. That is not a fault of the endpoint.
            Err(err) if controller.shutdown_token().is_cancelled() => {
                tracing::debug!(
                    "postgres: the pipeline stopped before the batch was written: {err:#}"
                );
            }
            Err(err) => {
                controller.output_transport_error(
                    self.endpoint_id,
                    &self.endpoint_name,
                    true,
                    anyhow!("failed to commit changes to Postgres: {err:#}"),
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

        let mut workers_dispatched = 0;

        // Split the batch into key ranges, at most one per worker.
        for range in batch.split(num_workers, RecordFormat::Json(JsonFlavor::Postgres))? {
            assert!(
                workers_dispatched <= num_workers,
                "unreachable: attempting to dispatch more workers than `num_workers` {num_workers}"
            );

            self.handles[workers_dispatched]
                .cmd_tx
                .send(WorkerCommand::Encode(range))
                .map_err(|_| anyhow!("worker thread disconnected"))?;
            workers_dispatched += 1;
        }

        // Wait for all dispatched workers to finish.
        let mut errors: Vec<anyhow::Error> = Vec::new();
        for i in 0..workers_dispatched {
            match self.handles[i].result_rx.recv() {
                Ok(WorkerResult::Ok { .. }) => {}
                Ok(WorkerResult::Err(e)) => errors.push(e),
                Err(_) => errors.push(anyhow!("worker thread disconnected")),
            }
        }

        if !errors.is_empty() {
            let msg = errors
                .iter()
                .map(|e| format!("{e:#}"))
                .collect::<Vec<_>>()
                .join("; ");
            // With one writer thread, which is the default, naming the count
            // adds nothing to what the failure itself already says.
            if errors.len() == 1 {
                bail!("{msg}");
            }
            bail!(
                "{} of the connector's writer threads failed: {msg}",
                errors.len()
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

#[cfg(any(test, feature = "testing"))]
pub mod tests {
    #[cfg(test)]
    use std::sync::Weak;
    use std::{collections::BTreeMap, sync::Arc};

    #[cfg(test)]
    use super::PostgresOutputEndpoint;
    #[cfg(test)]
    use crate::controller::EndpointId;
    use crate::{
        catalog::SerBatchReader,
        test::{published_schema, read},
    };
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

    fn postgres_url() -> String {
        std::env::var("POSTGRES_URL")
            .unwrap_or("postgres://postgres:password@localhost:5432".to_string())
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
            catalog::SerBatchReader,
            controller::EndpointId,
            format::Encoder,
            integrated::postgres::output::tests::{
                TEST_TABLE, build_batch, id, key_relation, numbered_record, postgres_url, record,
                value_relation, with_extra_columns,
            },
            test::engine_test,
        };
        use chrono::NaiveDateTime;
        use feldera_adapterlib::{
            test::ConnectorTestEngine,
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
                mode: PostgresWriteMode::Materialized,
                cdc_op_column: "__feldera_op".to_owned(),
                cdc_ts_column: "__feldera_ts".to_owned(),
                threads,
                extra_columns,
            }
        }

        pub(super) fn make_endpoint_with_extra_columns(
            threads: usize,
            extra_columns: Vec<String>,
        ) -> PostgresOutputEndpoint {
            PostgresOutputEndpoint::new(
                EndpointId::default(),
                "test_endpoint",
                &make_config_with_extra_columns(threads, extra_columns),
                &Some(key_relation()),
                &value_relation(),
                Weak::new(),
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
            use crate::integrated::postgres::output::{MAX_BATCH_WRITE_ATTEMPTS, PostgresWorker};

            let waits: Vec<u64> = (0..MAX_BATCH_WRITE_ATTEMPTS)
                .map(|attempt| PostgresWorker::write_attempt_wait(attempt).as_secs())
                .collect();
            assert_eq!(waits, [0, 0, 1, 2, 3, 4, 5, 6, 7, 8]);
            assert_eq!(waits.iter().sum::<u64>(), 36);
        }

        /// A worker that cannot open a transaction while the pipeline is
        /// stopping must answer the endpoint instead of retrying.
        ///
        /// It used to retry either way. `retry_connecting_with_backoff` returns
        /// at once once the pipeline is stopping, so the retry loop spun on a
        /// core, never went back to the command queue where the shutdown was
        /// waiting, and never answered `batch_start`. The endpoint's `Drop`
        /// joins its workers, so the pipeline hung rather than stopped.
        ///
        /// `Weak::new()` stands in for a controller that is gone, one of the two
        /// states `shutting_down` reports.
        #[test]
        #[serial_test::serial]
        fn batch_start_gives_up_while_the_pipeline_is_stopping() {
            let mut client = pg_client();
            setup_table(&mut client);

            let mut endpoint = make_endpoint(1);

            // The worker connected while the endpoint was built. Drop that
            // connection so the transaction it opens next fails. These tests are
            // serial, so the only other backends on this database are its own.
            let terminated: i64 = client
                .query_one(
                    "SELECT count(*) FROM (SELECT pg_terminate_backend(pid) \
                     FROM pg_stat_activity WHERE pid <> pg_backend_pid() \
                     AND datname = current_database()) t",
                    &[],
                )
                .expect("failed to terminate the worker's backend")
                .get(0);
            assert!(terminated > 0, "found no backend to terminate");

            // On a thread of its own, so that a regression fails this test
            // rather than hanging the whole run.
            let (returned_tx, returned) = crossbeam::channel::bounded(1);
            std::thread::spawn(move || {
                endpoint.consumer().batch_start(0, OutputBatchType::Delta);
                let _ = returned_tx.send(());
            });

            assert!(
                returned
                    .recv_timeout(std::time::Duration::from_secs(20))
                    .is_ok(),
                "batch_start never returned after the worker lost its connection"
            );
        }

        mod encode_failure {
            use super::*;
            use crate::ControllerError;
            use crate::integrated::postgres::test::{
                pg::{TempPgTable, test_circuit},
                terminate_batch_backends, unique_pg_name,
            };
            use crate::test::pipeline::PipelineTestEngine;
            use anyhow::Result as AnyResult;
            #[cfg(feature = "with-avro")]
            use apache_avro::{Schema as AvroSchema, schema::NamesRef};
            use arrow::datatypes::SchemaRef;
            #[cfg(feature = "with-dynamodb")]
            use aws_sdk_dynamodb::types::AttributeValue;
            use feldera_adapterlib::catalog::{
                ArrowRowSink, RecordFormat, SerBatch, SerCursor, SerKeyRange,
            };
            #[cfg(feature = "with-dynamodb")]
            use std::collections::HashMap;
            use std::{collections::HashSet, sync::atomic::AtomicUsize};

            /// Selects the cursor call that returns an error. Row numbers start at one.
            #[derive(Clone, Copy, PartialEq, Eq)]
            enum Failure {
                OpenCursor,
                Key(usize),
                Value(usize),
            }

            struct FailingBatch {
                batch: Arc<dyn SerBatchReader>,
                range_index: usize,
                cursors_opened: Arc<AtomicUsize>,
                fail_on_cursor: usize,
                failure: Failure,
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
                    self.batch.snapshot()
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
                        anyhow::bail!("injected cursor open failure");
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

            /// Runs one batch whose encode fails at `fail_on_row` (from 1) in the
            /// part `range_index` of the split.
            fn fail_first_encode(
                endpoint: &mut PostgresOutputEndpoint,
                batch: Arc<dyn SerBatchReader>,
                range_index: usize,
                fail_on_row: usize,
            ) {
                expect_encode_error(endpoint, batch, range_index, Failure::Value(fail_on_row));
                endpoint.consumer().batch_end();
            }

            /// Checks the first encode error and returns the number of cursor open attempts.
            fn expect_encode_error(
                endpoint: &mut PostgresOutputEndpoint,
                batch: Arc<dyn SerBatchReader>,
                range_index: usize,
                failure: Failure,
            ) -> Arc<AtomicUsize> {
                let cursors_opened = Arc::new(AtomicUsize::new(0));
                endpoint.consumer().batch_start(0, OutputBatchType::Delta);
                let error = endpoint
                    .encode(Arc::new(FailingBatch {
                        batch,
                        range_index,
                        cursors_opened: cursors_opened.clone(),
                        fail_on_cursor: 1,
                        failure,
                    }))
                    .unwrap_err();
                let expected = match failure {
                    Failure::OpenCursor => "injected cursor open failure".to_owned(),
                    Failure::Key(row) => format!("injected key encode failure at row {row}"),
                    Failure::Value(row) => format!("injected encode failure at row {row}"),
                };
                assert_eq!(error.to_string(), expected);
                cursors_opened
            }

            /// Checks that the worker reports the dropped rows at batch end.
            fn expect_batch_dropped(endpoint: &mut PostgresOutputEndpoint) {
                use crate::integrated::postgres::output::BroadcastCommand;

                let error = endpoint
                    .broadcast_and_collect(BroadcastCommand::BatchEnd)
                    .unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("wrote none of its rows of the current batch"),
                    "{error}"
                );
            }

            /// A key encode failure on the second delete keeps all rows in the table.
            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn delete_encode_failure_keeps_rows(engine: &dyn ConnectorTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let mut endpoint = make_endpoint_flush_every(1, 1, Weak::new());
                let rows = make_records(3);
                encode_batch(&mut endpoint, &build_insert_batch(engine, &rows));

                expect_encode_error(
                    &mut endpoint,
                    build_delete_batch(engine, &rows),
                    0,
                    Failure::Key(2),
                );
                expect_batch_dropped(&mut endpoint);
                assert_eq!(query_all(&mut client), rows);
            }

            /// An encode failure rolls back the first upsert and discards the buffered upsert.
            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn upsert_encode_failure_keeps_old_values(engine: &dyn ConnectorTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let mut endpoint = make_endpoint_flush_every(1, 1, Weak::new());
                let rows = make_records(3);
                encode_batch(&mut endpoint, &build_insert_batch(engine, &rows));

                let upserts = build_upsert_batch(engine, &updates_of(&rows));
                expect_encode_error(&mut endpoint, upserts, 0, Failure::Value(3));
                assert_eq!(records_written(&endpoint), 1);
                expect_batch_dropped(&mut endpoint);
                assert_eq!(query_all(&mut client), rows);
            }

            /// A cursor open error drops one batch. The next batch commits.
            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn cursor_open_failure_drops_batch(engine: &dyn ConnectorTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let mut endpoint = make_endpoint(1);
                let rows = make_records(3);

                expect_encode_error(
                    &mut endpoint,
                    build_insert_batch(engine, &rows[..2]),
                    0,
                    Failure::OpenCursor,
                );
                expect_batch_dropped(&mut endpoint);
                assert!(query_all(&mut client).is_empty());

                encode_batch(&mut endpoint, &build_insert_batch(engine, &rows[2..]));
                assert_eq!(query_all(&mut client), rows[2..]);
            }

            /// An encode failure stops the worker from retrying a lost transaction.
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
                let mut endpoint = PostgresOutputEndpoint::new(
                    EndpointId::default(),
                    "test_endpoint",
                    &config,
                    &Some(key_relation()),
                    &value_relation(),
                    crate::controller::test::weak_controller(&controller),
                    true,
                )
                .unwrap();
                let mut lock = client.transaction().unwrap();
                lock.batch_execute(&format!("LOCK TABLE {TEST_TABLE} IN SHARE MODE NOWAIT"))
                    .unwrap();

                // Row two flushes row one. Its insert times out before row three fails to encode.
                let batch = build_insert_batch(engine, &make_records(3));
                let cursors_opened =
                    expect_encode_error(&mut endpoint, batch, 0, Failure::Value(3));
                let error = errors.try_recv().expect("expected the insert to fail");
                assert!(
                    error.contains("transient") && error.contains("55P03"),
                    "{error}"
                );

                // A retry can open a fresh cursor and write every row after the lock is free.
                lock.commit().unwrap();
                expect_batch_dropped(&mut endpoint);
                assert_eq!(cursors_opened.load(Ordering::Relaxed), 1);
                assert!(query_all(&mut client).is_empty());
                drop(endpoint);
                controller.stop().unwrap();
            }

            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn first_encode_rolls_back_partial_batch(engine: &dyn ConnectorTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let mut endpoint = make_endpoint_flush_every(1, 1, Weak::new());
                let rows = make_records(5);
                fail_first_encode(&mut endpoint, build_insert_batch(engine, &rows[..3]), 0, 3);
                assert_eq!(query_all(&mut client), Vec::<Value>::new());

                encode_batch(&mut endpoint, &build_insert_batch(engine, &rows[3..]));
                assert_eq!(query_all(&mut client), rows[3..]);
            }

            /// With two threads, only the thread whose encode failed drops its part.
            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn other_worker_commits_after_encode_failure(engine: &dyn ConnectorTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let mut endpoint = make_endpoint_flush_every(2, 1, Weak::new());
                // Four distinct keys give each writer two rows.
                let rows = make_records(4);
                fail_first_encode(&mut endpoint, build_insert_batch(engine, &rows), 1, 2);
                assert_eq!(query_all(&mut client), rows[..2]);
            }

            #[engine_test(serial, requires(PostgresRendering), services(Postgres))]
            pub fn encode_failure_releases_locks_before_batch_end(
                engine: &dyn ConnectorTestEngine,
            ) {
                use crate::integrated::postgres::output::{
                    BroadcastCommand, WorkerCommand, WorkerResult,
                };
                use feldera_types::format::json::JsonFlavor;
                use std::time::Duration;

                let rows = make_records(5);
                let range = |rows: &[Value]| {
                    build_insert_batch(engine, rows)
                        .split(1, RecordFormat::Json(JsonFlavor::Postgres))
                        .unwrap()
                        .pop()
                        .unwrap()
                };
                let failing = FailingRange {
                    range: range(&rows[..3]),
                    cursors_opened: Arc::default(),
                    fail_on_cursor: 1,
                    failure: Failure::Value(3),
                };
                let healthy = range(&rows[3..]);

                let mut config = make_config_with_extra_columns(2, Vec::new());
                config.max_records_in_buffer = Some(1);
                let table = unique_pg_name("test_pg_encode_lock");
                config.table = table.clone();
                let mut client = pg_client();
                client
                    .batch_execute(&format!(
                        "SET lock_timeout = '2s';
                         CREATE TABLE {table} (id INT PRIMARY KEY, b BOOL, i BIGINT, s VARCHAR);
                         CREATE TABLE {table}_counter (n INT);
                         INSERT INTO {table}_counter VALUES (0);
                         CREATE FUNCTION {table}_count() RETURNS trigger LANGUAGE plpgsql AS $$
                         BEGIN
                             UPDATE {table}_counter SET n = n + 1;
                             RETURN NEW;
                         END;
                         $$;
                         CREATE TRIGGER count_insert AFTER INSERT ON {table}
                         FOR EACH ROW EXECUTE FUNCTION {table}_count();"
                    ))
                    .unwrap();

                let (done, finished) = crossbeam::channel::bounded(1);
                std::thread::spawn(move || {
                    let mut endpoint = PostgresOutputEndpoint::new(
                        EndpointId::default(),
                        "test_endpoint",
                        &config,
                        &Some(key_relation()),
                        &value_relation(),
                        Weak::new(),
                        true,
                    )
                    .unwrap();
                    endpoint.consumer().batch_start(0, OutputBatchType::Delta);
                    // Give the failing worker the counter lock before the other worker needs it.
                    let first = &endpoint.handles[0];
                    first
                        .cmd_tx
                        .send(WorkerCommand::Encode(Box::new(failing)))
                        .unwrap();
                    let WorkerResult::Err(error) = first.result_rx.recv().unwrap() else {
                        panic!("expected an encode failure on row 3");
                    };
                    assert_eq!(error.to_string(), "injected encode failure at row 3");
                    let second = &endpoint.handles[1];
                    second.cmd_tx.send(WorkerCommand::Encode(healthy)).unwrap();
                    assert!(matches!(
                        second.result_rx.recv().unwrap(),
                        WorkerResult::Ok { .. }
                    ));
                    let result = endpoint.broadcast_and_collect(BroadcastCommand::BatchEnd);
                    let _ = done.send(result);
                });

                let result = finished.recv_timeout(Duration::from_secs(20));
                if result.is_err() {
                    terminate_batch_backends(&mut client, &table);
                }
                let written = client.query(&format!("SELECT id FROM {table} ORDER BY id"), &[]);
                client
                    .batch_execute(&format!(
                        "DROP TABLE {table}, {table}_counter;
                         DROP FUNCTION {table}_count();"
                    ))
                    .unwrap();
                let error = result
                    .expect("the workers did not finish the batch within 20 seconds")
                    .unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("The encode failure is reported as a separate error"),
                    "{error}"
                );
                let ids: Vec<i32> = written.unwrap().iter().map(|row| row.get(0)).collect();
                assert_eq!(ids, [3, 4]);
            }

            /// In `cdc` mode, a batch whose encode failed adds no event.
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
                let mut endpoint = PostgresOutputEndpoint::new(
                    EndpointId::default(),
                    "test_endpoint",
                    &config,
                    &Some(key_relation()),
                    &value_relation(),
                    Weak::new(),
                    true,
                )
                .unwrap();
                let rows = make_records(5);
                fail_first_encode(&mut endpoint, build_insert_batch(engine, &rows[..3]), 0, 3);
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
            pub fn retry_encode_discards_buffered_rows(engine: &dyn PipelineTestEngine) {
                let mut client = pg_client();
                setup_table(&mut client);
                let (controller, errors) = test_circuit(
                    engine,
                    serde_json::from_value(json!({"workers": 1})).unwrap(),
                );
                let mut endpoint = make_endpoint_flush_every(
                    1,
                    1,
                    crate::controller::test::weak_controller(&controller),
                );
                let rows = make_records(3);
                endpoint.consumer().batch_start(0, OutputBatchType::Delta);
                endpoint
                    .encode(Arc::new(FailingBatch {
                        batch: build_insert_batch(engine, &rows[..2]),
                        range_index: 0,
                        cursors_opened: Arc::default(),
                        fail_on_cursor: 2,
                        failure: Failure::Value(2),
                    }))
                    .unwrap();
                assert!(terminate_batch_backends(&mut client, TEST_TABLE));
                endpoint.consumer().batch_end();
                assert!(
                    errors
                        .try_iter()
                        .any(|e| e.contains("injected encode failure at row 2"))
                );

                encode_batch(&mut endpoint, &build_insert_batch(engine, &rows[2..]));
                assert_eq!(query_all(&mut client), rows[2..]);
                drop(endpoint);
                controller.stop().unwrap();
            }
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
        fn make_endpoint_flush_every(
            threads: usize,
            max_records: usize,
            controller: Weak<crate::controller::ControllerInner>,
        ) -> PostgresOutputEndpoint {
            let mut cfg = make_config_with_extra_columns(threads, Vec::new());
            cfg.max_records_in_buffer = Some(max_records);
            PostgresOutputEndpoint::new(
                EndpointId::default(),
                "test_endpoint",
                &cfg,
                &Some(key_relation()),
                &value_relation(),
                controller,
                true,
            )
            .expect("failed to create endpoint")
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
            let mut endpoint = make_endpoint_flush_every(1, 10, Weak::new());

            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            endpoint.encode(batch.clone()).unwrap();
            // After encode, completed flushes are visible in the counter.
            // With max_records_in_buffer=10 and 50 records, at least 4 flushes
            // (40 records) have run; the trailing partial buffer is flushed
            // during batch_end.
            assert!(
                records_written(&endpoint) >= 40,
                "expected mid-batch progress, got {}",
                records_written(&endpoint)
            );

            endpoint.consumer().batch_end();
            assert_eq!(records_written(&endpoint), 0);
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

            // Close out cleanly so the worker transaction doesn't leak.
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
            let mut endpoint = make_endpoint_flush_every(4, 5, Weak::new());

            let records = make_records(100);
            let batch = build_insert_batch(engine, &records);

            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            endpoint.encode(batch.clone()).unwrap();

            // After encode, completed flushes from all 4 workers are visible.
            // We can't predict the exact number (depends on how the trailing
            // partial buffer per worker shakes out), but it must be > 0 and
            // <= 100.
            let mid = records_written(&endpoint);
            assert!(mid > 0, "expected mid-batch progress, got 0");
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
mod library_error_tests {
    use feldera_types::transport::postgres::PostgresWriterConfig;
    use serde_json::json;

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
        let Err(error) = super::connect(&config, "pg_out") else {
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
