//! A connection of the output connector to PostgreSQL, with a time limit for
//! the answer to each call.
//!
//! The sync `postgres` driver waits for an answer with no limit, and no other
//! thread can end that wait. A [`Session`] drives the async driver on the
//! thread of the caller, as the sync driver does, and ends a call that has no
//! answer in the limit.

use std::future::Future;
use std::pin::Pin;
use std::str::FromStr;
use std::task::Poll;
use std::time::Duration;

use anyhow::anyhow;
use feldera_types::duration::ConfigDuration;
use feldera_types::library_error::LibraryError;
use feldera_types::transport::postgres::PostgresWriterConfig;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::runtime::Runtime;
use tokio_postgres::tls::MakeTlsConnect;
use tokio_postgres::types::Type;
use tokio_postgres::{AsyncMessage, Connection, NoTls, Socket, Statement};
use tokio_postgres_rustls::MakeRustlsConnect;
use tracing::warn;

use super::error::{BackoffError, ConnectionPhase};
use super::notice::log_notice;
use super::prepared_statements::Prepare;
use super::tls::make_tls_connector;

/// How long a session waits for each step that ends a call or a session: a
/// cancel request to reach the server, the answer to the call that the
/// request cancels, and the message that ends the session.
const CLOSE_TIME_LIMIT: Duration = Duration::from_secs(5);

/// Reads and writes the socket of a session until the connection ends. Gives
/// the error that ended the connection, if there is one.
type Driver = Pin<Box<dyn Future<Output = Option<BackoffError>> + Send>>;

/// The result of a call that has a time limit.
enum Answer<T> {
    /// The server answered in the time limit.
    InTime(Result<T, BackoffError>),
    /// The server answered after the cancel request.
    AfterCancel(Result<T, BackoffError>),
    /// The server did not answer, also not after the cancel request.
    None,
}

/// A connection to PostgreSQL. A call that gets no answer in the time limit
/// is cancelled, and the connection then ends. See [`Session::answer`].
pub(super) struct Session {
    /// Runs each call on the thread that makes it.
    runtime: Runtime,
    /// `None` only while the session drops.
    client: Option<tokio_postgres::Client>,
    /// `None` when the connection has ended.
    connection: Option<Driver>,
    /// The TLS configuration of the connection, for a cancel request.
    tls: Option<MakeRustlsConnect>,
    /// The time limit for the answer to a call.
    limit: Option<Duration>,
    in_transaction: bool,
    /// The name of the endpoint, for the log.
    endpoint_name: String,
}

impl Session {
    /// Logs in to the server of `config`.
    pub fn connect(
        config: &PostgresWriterConfig,
        endpoint_name: &str,
        phase: ConnectionPhase,
    ) -> Result<Self, BackoffError> {
        let pgcnf = tokio_postgres::Config::from_str(&config.uri)
            .map_err(LibraryError::wrap)
            .map_err(|e| {
                BackoffError::Permanent(anyhow!("error parsing postgres connection string: {e}"))
            })?;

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

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| {
                BackoffError::Temporary(anyhow!(
                    "cannot start the I/O runtime of a connection to PostgreSQL: {e}"
                ))
            })?;
        let limit = config.response_timeout();
        let login = async {
            match tls.clone() {
                Some(connector) => login(&pgcnf, connector, endpoint_name, phase).await,
                None => login(&pgcnf, NoTls, endpoint_name, phase).await,
            }
        };
        let answer = runtime.block_on(async {
            match limit {
                Some(limit) => tokio::time::timeout(limit, login).await.ok(),
                None => Some(login.await),
            }
        });
        let Some(answer) = answer else {
            return Err(no_answer_error("login", limit));
        };
        let (client, connection) = answer?;

        Ok(Self {
            runtime,
            client: Some(client),
            connection: Some(connection),
            tls,
            limit,
            in_transaction: false,
            endpoint_name: endpoint_name.to_owned(),
        })
    }

    /// Whether [`Self::begin`] opened a transaction that [`Self::commit`] or
    /// [`Self::rollback`] did not end.
    pub fn in_transaction(&self) -> bool {
        self.in_transaction
    }

    /// Runs `statement` with `rows` as its parameter. `operation` names the
    /// statement in an error.
    pub fn execute(
        &mut self,
        operation: &'static str,
        statement: &Statement,
        rows: &str,
    ) -> Result<u64, BackoffError> {
        let cancel = self.cancel_request();
        let client = self.client.as_ref().expect(CLIENT_IS_THERE);
        let call = async {
            client
                .execute(statement, &[&rows])
                .await
                .map_err(BackoffError::from)
        };
        let limit = self.limit;
        let answer = run(&self.runtime, &mut self.connection, limit, cancel, call);
        self.answer(operation, answer)
    }

    /// Opens a transaction, with the statement that the sync driver sends.
    pub fn begin(&mut self) -> Result<(), BackoffError> {
        self.simple("BEGIN", "START TRANSACTION")?;
        self.in_transaction = true;
        Ok(())
    }

    /// Commits the transaction. The transaction is at its end also when this
    /// fails.
    pub fn commit(&mut self) -> Result<(), BackoffError> {
        self.in_transaction = false;
        self.simple("COMMIT", "COMMIT")
    }

    /// Rolls the transaction back. The transaction is at its end also when
    /// this fails.
    pub fn rollback(&mut self) -> Result<(), BackoffError> {
        self.in_transaction = false;
        self.simple("ROLLBACK", "ROLLBACK")
    }

    /// Sets the timeouts of the open transaction with `sql`, which is one or
    /// more `SET LOCAL` statements.
    pub fn set_local(&mut self, sql: &str) -> Result<(), BackoffError> {
        self.simple("SET LOCAL", sql)
    }

    /// Runs `sql`, which has no parameters and returns no rows.
    fn simple(&mut self, operation: &'static str, sql: &str) -> Result<(), BackoffError> {
        let cancel = self.cancel_request();
        let client = self.client.as_ref().expect(CLIENT_IS_THERE);
        let call = async { client.batch_execute(sql).await.map_err(BackoffError::from) };
        let limit = self.limit;
        let answer = run(&self.runtime, &mut self.connection, limit, cancel, call);
        self.answer(operation, answer)
    }

    /// A request to the server to cancel the call in progress of this
    /// session. The server gives no answer to it.
    fn cancel_request(&self) -> impl Future<Output = ()> + use<> {
        let token = self.client.as_ref().expect(CLIENT_IS_THERE).cancel_token();
        let tls = self.tls.clone();
        async move {
            // A request that does not arrive changes nothing.
            let _ = match tls {
                Some(connector) => token.cancel_query(connector).await,
                None => token.cancel_query(NoTls).await,
            };
        }
    }

    /// The result of the call `operation`.
    ///
    /// A call with no answer in the time limit got a cancel request. If the
    /// server did not answer after that either, this ends the connection.
    ///
    /// If the server then answered, this ends the connection too, and each
    /// later call fails at once, as on a connection that the server closed.
    /// The server can get the cancel request after it sent the answer. On a
    /// session that stays in use, the request then cancels a later call.
    ///
    /// A `COMMIT` or a `ROLLBACK` that the server completed keeps its result:
    /// the transaction is at its end. Each other call fails, because its
    /// transaction ends with the connection.
    ///
    /// A cancel request does not fail a `COMMIT` that waits for a synchronous
    /// standby: the server ends the wait and reports success. The batch is
    /// then committed on the primary only, so this logs a warning.
    fn answer<T>(&mut self, operation: &'static str, answer: Answer<T>) -> Result<T, BackoffError> {
        let limit = ConfigDuration::from(self.limit.unwrap_or_default());
        match answer {
            Answer::InTime(result) => result,
            Answer::AfterCancel(result) => {
                // This closes the socket, so the cancel request cannot reach a
                // later call of this session.
                self.connection = None;
                match result {
                    Ok(value) if operation == "COMMIT" => {
                        warn!(
                            "postgres {}: PostgreSQL answered a COMMIT only after {limit} and a \
                             cancel request. The batch is committed. If the server uses \
                             synchronous replication, the cancel request ended the wait for the \
                             standby, so it is possible that no standby has the batch. To keep \
                             that wait, set `response_timeout` higher than the longest time that \
                             the server can be without a standby, or to `0s` for no limit",
                            self.endpoint_name
                        );
                        Ok(value)
                    }
                    Ok(value) if operation == "ROLLBACK" => Ok(value),
                    Ok(_) => Err(BackoffError::Temporary(anyhow!(
                        "PostgreSQL answered ({operation}) only after {limit} and a cancel \
                         request, so the connector closed the connection: a cancel request that \
                         arrives late can stop a later call. {NO_ANSWER_ADVICE}"
                    ))),
                    Err(error) => Err(error.context(format!(
                        "PostgreSQL did not answer ({operation}) in {limit}, so the connector \
                         cancelled the call. {NO_ANSWER_ADVICE}"
                    ))),
                }
            }
            Answer::None => {
                // This closes the socket. The server, or the pooler, then
                // rolls the transaction back.
                self.connection = None;
                Err(no_answer_error(operation, self.limit))
            }
        }
    }
}

impl Prepare for Session {
    fn prepare(&mut self, query: &str) -> Result<Statement, BackoffError> {
        let cancel = self.cancel_request();
        let client = self.client.as_ref().expect(CLIENT_IS_THERE);
        let call = async {
            client
                .prepare_typed(query, &[Type::VARCHAR])
                .await
                .map_err(BackoffError::from)
        };
        let limit = self.limit;
        let answer = run(&self.runtime, &mut self.connection, limit, cancel, call);
        self.answer("prepare", answer)
    }
}

/// Closes the connection as the sync driver does: the server gets the message
/// that ends the session, so it does not log a lost client.
impl Drop for Session {
    fn drop(&mut self) {
        // The connection sends that message when its client is gone.
        self.client = None;
        if let Some(connection) = self.connection.take() {
            let _ = self
                .runtime
                .block_on(async { tokio::time::timeout(CLOSE_TIME_LIMIT, connection).await });
        }
    }
}

const CLIENT_IS_THERE: &str = "a session has its client until it drops";

/// Logs in, and gives the client with the driver of its connection.
async fn login<T>(
    config: &tokio_postgres::Config,
    tls: T,
    endpoint_name: &str,
    phase: ConnectionPhase,
) -> Result<(tokio_postgres::Client, Driver), BackoffError>
where
    T: MakeTlsConnect<Socket>,
    T::Stream: Send + 'static,
{
    let (client, connection) = config
        .connect(tls)
        .await
        .map_err(|error| BackoffError::connecting(error, phase))?;
    Ok((
        client,
        Box::pin(drive(endpoint_name.to_owned(), connection)),
    ))
}

/// Drives `connection` until it ends, and logs each notice with
/// [`log_notice`]: the drivers log the text of a notice at `info`, and it can
/// hold record values.
async fn drive<S, T>(
    endpoint_name: String,
    mut connection: Connection<S, T>,
) -> Option<BackoffError>
where
    S: AsyncRead + AsyncWrite + Unpin,
    T: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        match std::future::poll_fn(|cx| connection.poll_message(cx)).await {
            Some(Ok(AsyncMessage::Notice(notice))) => log_notice(&endpoint_name, &notice),
            Some(Ok(_)) => {}
            Some(Err(error)) => return Some(BackoffError::from(error)),
            None => return None,
        }
    }
}

/// Runs `call` together with the connection that carries it.
///
/// When `call` has no answer after `limit`, this sends `cancel` and gives the
/// answer some more time. A server that is there can run a call to its end
/// with the row locks of the transaction, because it does not look at the
/// socket while it runs a statement, so a closed connection alone does not end
/// the call. The connection must stay open until the answer comes: a pooler
/// drops a cancel request for a client that is gone.
fn run<T>(
    runtime: &Runtime,
    connection: &mut Option<Driver>,
    limit: Option<Duration>,
    cancel: impl Future<Output = ()>,
    call: impl Future<Output = Result<T, BackoffError>>,
) -> Answer<T> {
    runtime.block_on(async {
        let mut call = std::pin::pin!(call);
        let mut answer = std::future::poll_fn(|cx| {
            // An error of the connection is the answer, before the call gets
            // one, as in the sync driver. This keeps an error that the server
            // sent while the session was idle, such as a session timeout.
            if let Some(driver) = connection.as_mut()
                && let Poll::Ready(end) = driver.as_mut().poll(cx)
            {
                *connection = None;
                if let Some(error) = end {
                    return Poll::Ready(Err(error));
                }
            }
            call.as_mut().poll(cx)
        });
        let Some(limit) = limit else {
            return Answer::InTime(answer.await);
        };
        if let Ok(result) = tokio::time::timeout(limit, &mut answer).await {
            return Answer::InTime(result);
        }
        let _ = tokio::time::timeout(CLOSE_TIME_LIMIT, cancel).await;
        match tokio::time::timeout(CLOSE_TIME_LIMIT, &mut answer).await {
            Ok(result) => Answer::AfterCancel(result),
            Err(_) => Answer::None,
        }
    })
}

/// What the user can do about a call with no answer, for an error message.
const NO_ANSWER_ADVICE: &str = "Possible causes are a server or a pooler that is not reachable, \
     a lock, or a slow statement. If the server needs more time, set `response_timeout` higher; \
     `0s` sets no limit";

/// The error for a call that got no answer in `limit`, also not after a
/// cancel request.
fn no_answer_error(operation: &str, limit: Option<Duration>) -> BackoffError {
    let limit = ConfigDuration::from(limit.unwrap_or_default());
    // The server can complete a `COMMIT` that the connector stopped waiting for.
    let commit = if operation == "COMMIT" {
        " It is possible that the server committed the batch."
    } else {
        ""
    };
    BackoffError::Temporary(anyhow!(
        "PostgreSQL did not answer ({operation}) in {limit}, so the connector closed the \
         connection.{commit} {NO_ANSWER_ADVICE}"
    ))
}
