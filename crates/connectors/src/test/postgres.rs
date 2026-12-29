//! A Postgres database for each suite case, so that the cases of several processes run side by
//! side on one server.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Result as AnyResult, ensure};
use postgres::{Client, NoTls};
use url::Url;
use uuid::Uuid;

/// How long [`drop_database`] waits for the replication slots of a database to become inactive.
const SLOT_RELEASE_TIMEOUT: Duration = Duration::from_secs(60);

/// Selects the `pid` of each session of this database that waits for a lock of the current session.
///
/// Sessions of other databases can wait for it too: the creation of a replication slot waits for
/// every open transaction of the server. The query tells them apart by the database of the locks
/// that they hold, because `pg_stat_activity` does not change during a transaction and so misses
/// a session that started later.
pub(crate) const SELECT_BLOCKED_PIDS: &str = "SELECT pid FROM pg_locks waiting \
     WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)) \
     AND EXISTS (SELECT FROM pg_locks held JOIN pg_database ON held.database = pg_database.oid \
     WHERE held.pid = waiting.pid AND datname = current_database())";

/// The URL of the running case's database, while a case has one.
static CASE_URL: Mutex<Option<String>> = Mutex::new(None);

fn case_url() -> MutexGuard<'static, Option<String>> {
    CASE_URL.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Returns the URL of the server's default database.
fn server_url() -> String {
    std::env::var("POSTGRES_URL")
        .unwrap_or_else(|_| "postgres://postgres:password@localhost:5432".to_string())
}

/// Returns the URL of the running case's database, or of the server's default database in a
/// test that the suite harness does not run.
pub fn postgres_url() -> String {
    case_url().clone().unwrap_or_else(server_url)
}

/// The database of one suite case. [`postgres_url`] names it until the drop, which deletes it.
pub(super) struct CaseDatabase {
    admin: Client,
    name: String,
}

impl CaseDatabase {
    /// Creates an empty database on the server at `POSTGRES_URL`.
    ///
    /// Panics if the server does not answer, or if this process already runs a case that has a
    /// database: such cases are `serial`.
    pub(super) fn create() -> Self {
        let server_url = server_url();
        let mut admin = Client::connect(&server_url, NoTls)
            .unwrap_or_else(|error| panic!("cannot connect to Postgres: {error}"));
        let name = format!("feldera_case_{}", Uuid::new_v4().simple());
        // Postgres does not copy a template that has connections. Cases connect to `template1`,
        // and nothing can connect to `template0`.
        admin
            .batch_execute(&format!("CREATE DATABASE {name} TEMPLATE template0"))
            .unwrap_or_else(|error| panic!("cannot create the database {name}: {error}"));
        let mut url = Url::parse(&server_url).expect("POSTGRES_URL is a URL");
        url.set_path(&name);
        let previous_url = case_url().replace(url.to_string());
        assert_eq!(previous_url, None, "two Postgres cases run in one process");
        Self { admin, name }
    }
}

impl Drop for CaseDatabase {
    fn drop(&mut self) {
        *case_url() = None;
        // The case has its result by now, and a database that stays hides nothing.
        if let Err(error) = drop_database(&mut self.admin, &self.name) {
            eprintln!("cannot drop the case's database {}: {error:#}", self.name);
        }
    }
}

/// Drops the database `name`, with the connections to it and its replication slots, over
/// `admin`, a connection to another database of the server.
pub(crate) fn drop_database(admin: &mut Client, name: &str) -> AnyResult<()> {
    // `FORCE` alone cannot drop a database that has active logical replication slots.
    admin.query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1",
        &[&name],
    )?;
    let deadline = Instant::now() + SLOT_RELEASE_TIMEOUT;
    loop {
        let active_slots: Vec<String> = admin
            .query(
                "SELECT slot_name::text FROM pg_replication_slots WHERE database = $1 AND active",
                &[&name],
            )?
            .iter()
            .map(|row| row.get(0))
            .collect();
        if active_slots.is_empty() {
            break;
        }
        ensure!(
            Instant::now() < deadline,
            "replication slots of database {name} are still active after {} s: {active_slots:?}",
            SLOT_RELEASE_TIMEOUT.as_secs(),
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    admin.query(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE database = $1",
        &[&name],
    )?;
    admin.batch_execute(&format!("DROP DATABASE {name} WITH (FORCE)"))?;
    Ok(())
}
