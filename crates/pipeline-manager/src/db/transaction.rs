//! Transaction creation for the management database.
//!
//! Every transaction bounds how long its statements wait for a lock. The API
//! server and the runner both lock pipeline rows with `SELECT ... FOR UPDATE`
//! before acting on them; without a bound, a caller that finds a row locked
//! waits indefinitely instead of being told to retry.
//!
//! The bound is applied with `SET LOCAL` inside each transaction rather than
//! through the connection's `options` startup parameter, because the management
//! database is often reached through a connection pooler:
//!
//! - PgBouncer rejects startup parameters it does not know
//!   (`unsupported startup parameter: options`), which leaves the manager unable
//!   to connect at all. Listing `options` in `ignore_startup_parameters` silences
//!   the rejection but makes PgBouncer drop the setting, so the timeout would
//!   silently not apply.
//! - A session-level `SET` fares no better: in transaction pooling mode the
//!   server connection it lands on is not the one the next transaction gets, so
//!   the setting both misses its target and leaks to an unrelated client.
//!
//! `SET LOCAL` travels with the transaction, which a pooler keeps pinned to one
//! server connection from `BEGIN` to `COMMIT`, and Postgres reverts at commit.
//! It therefore holds for a direct connection and for every pooling mode, at the
//! cost of one round trip per transaction.

use crate::db::error::DBError;
use deadpool_postgres::{PoolError, Transaction};
use std::ops::{Deref, DerefMut};
use std::time::Duration;
use tokio_postgres::IsolationLevel;

/// How long a statement waits for a lock before Postgres aborts it with
/// `lock_not_available`, which reaches the caller as [`DBError::LockTookTooLong`]
/// (HTTP code 503: retry).
pub(crate) const LOCK_TIMEOUT: Duration = Duration::from_secs(10);

/// The connections to the management database.
pub(crate) struct Pool {
    pub(crate) connections: deadpool_postgres::Pool,
    /// Bounds how long the statements of each transaction wait for a lock. It has to be a
    /// millisecond or more, as Postgres reads `lock_timeout = 0` as no timeout at all.
    pub(crate) lock_timeout: Duration,
}

impl Pool {
    pub(crate) async fn get(&self) -> Result<Client, PoolError> {
        Ok(Client {
            connection: self.connections.get().await?,
            lock_timeout: self.lock_timeout,
        })
    }
}

/// A connection of a [`Pool`]. [`begin`] and [`begin_read_only`] start its transactions.
pub(crate) struct Client {
    connection: deadpool_postgres::Client,
    lock_timeout: Duration,
}

impl Deref for Client {
    type Target = deadpool_postgres::Client;

    fn deref(&self) -> &Self::Target {
        &self.connection
    }
}

impl DerefMut for Client {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.connection
    }
}

/// Starts a read-write transaction with a bounded lock wait.
pub(crate) async fn begin(client: &mut Client) -> Result<Transaction<'_>, DBError> {
    let lock_timeout = client.lock_timeout;
    let txn = client.transaction().await?;
    set_lock_timeout(&txn, lock_timeout).await?;
    Ok(txn)
}

/// Starts a read-only `REPEATABLE READ` transaction with a bounded lock wait.
/// All its statements read the same snapshot, and none of them can write.
pub(crate) async fn begin_read_only(client: &mut Client) -> Result<Transaction<'_>, DBError> {
    let lock_timeout = client.lock_timeout;
    let txn = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    set_lock_timeout(&txn, lock_timeout).await?;
    Ok(txn)
}

/// Bounds by `lock_timeout` how long each statement of `txn` waits for a lock.
async fn set_lock_timeout(txn: &Transaction<'_>, lock_timeout: Duration) -> Result<(), DBError> {
    // A simple query, not `execute`, to keep this off the statement cache: a
    // pooler supports prepared statements only in specific configurations.
    let set_lock_timeout = format!("SET LOCAL lock_timeout = {}", lock_timeout.as_millis());
    txn.batch_execute(&set_lock_timeout).await?;
    Ok(())
}
