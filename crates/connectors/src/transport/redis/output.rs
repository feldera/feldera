use crate::tls::{
    parse_certs, parse_private_key, resolve_ca_pem, resolve_chain_pem, resolve_client_cert_pem,
    resolve_client_key_pem,
};
use anyhow::{Result as AnyResult, anyhow, bail};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::transport::{OutputBatchType, OutputEndpoint, OutputEndpointCallbacks};
use feldera_adapterlib::utils::backoff::calculate_backoff_delay;
use feldera_storage::tokio::TOKIO;
use feldera_types::adapter_stats::ConnectorHealth;
use feldera_types::log_debug_data;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::{redis::RedisOutputConfig, tls::TlsConfig};
use redis::aio::MultiplexedConnection;
use redis::{
    AsyncConnectionConfig, Client, ClientTlsConfig, ConnectionAddr, ConnectionInfo, ErrorKind,
    InfoDict, Pipeline, RedisError, RetryMethod, TlsCertificates,
};
use std::collections::{HashMap, HashSet};
use std::io;
use std::mem::take;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;
use tracing::{info, info_span, span::EnteredSpan, warn};

/// A connection that was idle for longer than this is replaced before it is
/// used again. A firewall, NAT gateway, or load balancer can drop an idle
/// connection without notice, usually after 4 to 10 minutes, and a write on
/// such a connection gets no reply.
const IDLE_RECONNECT: Duration = Duration::from_secs(60);

/// While the endpoint is unhealthy, an empty batch checks the connection at
/// most this often, so that the endpoint can report healthy again.
const HEALTH_CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// After a probe finds that Redis answers on a new connection, the reply on
/// the old connection gets this long to arrive before the endpoint treats the
/// old connection as lost.
const LATE_REPLY_GRACE: Duration = Duration::from_millis(100);

/// The retries of the first connection if `max_retries` sets no limit. The
/// health of a connector is not visible while the pipeline starts, so retries
/// without an end would hide an error such as a wrong host name.
const DEFAULT_MAX_CONNECT_RETRIES: u32 = 10;

/// The Redis setting that limits the size of a transaction. Redis 7.4 and
/// later close the connection of a client whose queued transaction is larger
/// (redis/redis#12961), and discard the transaction.
const QUERY_BUFFER_LIMIT: &str = "client-query-buffer-limit";

/// The smallest value that Redis permits for [`QUERY_BUFFER_LIMIT`]. A
/// transaction of this size or smaller always fits the limit.
const MIN_QUERY_BUFFER_LIMIT: u64 = 1024 * 1024;

/// The endpoint sends a transaction in parts of about this size, and waits for
/// the replies to each part before it sends the next one, so that the write
/// buffer of the connection stays small.
const PART_BYTES: u64 = 8 * 1024 * 1024;

/// The bytes that Redis adds to the size of a queued command for each
/// argument: one pointer (`queueMultiCommand` in Redis's `multi.c`).
const QUEUED_BYTES_PER_ARGUMENT: u64 = 8;

/// Handles output to Redis.
///
/// The endpoint writes each batch as one transaction, or as several with
/// `max_transaction_size`, on one long-lived connection. It opens a new
/// connection only after an error or after the connection was idle.
pub struct RedisOutputEndpoint {
    /// Redacts secrets in the errors that the endpoint reports.
    redactor: Arc<SecretRedactor>,
    client: Client,
    max_retries: Option<u32>,
    timeout: Duration,
    /// `max_transaction_size` in bytes, or `None` to write each batch as one
    /// transaction.
    max_transaction_size: Option<u64>,
    /// [`IDLE_RECONNECT`], or shorter in tests.
    idle_reconnect: Duration,
    /// [`retry_delay`], or shorter in tests.
    retry_delay: fn(u32) -> Duration,
    /// `ControllerInner::shutdown_token`. The endpoint runs the asynchronous
    /// redis client on [`TOKIO`], so that every wait also watches this token,
    /// and ends when the pipeline stops.
    shutdown: CancellationToken,
    /// [`PART_BYTES`], or smaller in tests.
    part_bytes: u64,
    /// The held connection. `None` before `connect` and after an error.
    connection: Option<Connection>,
    /// The connection of a failed attempt that Redis can still run later. The
    /// endpoint closes it on the server before it writes again.
    abandoned: Option<ClientIdentity>,
    batch: Option<RedisBatch>,
    callbacks: Option<Arc<dyn OutputEndpointCallbacks>>,
    /// Whether the last health report was unhealthy.
    unhealthy: bool,
    /// When an empty batch last checked the connection.
    last_health_check: Option<Instant>,
}

/// A connection that the endpoint holds.
struct Connection {
    connection: MultiplexedConnection,
    /// `None` if the server does not report it.
    identity: Option<ClientIdentity>,
    last_reply_timestamp: Instant,
}

/// How the Redis server names a connection of a client. The address makes sure
/// that the identity matches no other client after a failover to a server that
/// uses the same `id`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ClientIdentity {
    id: String,
    addr: String,
}

impl ClientIdentity {
    /// Parses the reply to `CLIENT INFO`: `id=3 addr=127.0.0.1:52555 ...`.
    fn parse(info: &str) -> Option<Self> {
        let field = |name: &str| {
            info.split_whitespace()
                .find_map(|field| field.strip_prefix(name)?.strip_prefix('='))
                .map(str::to_string)
        };
        Some(Self {
            id: field("id")?,
            addr: field("addr")?,
        })
    }
}

/// The updates that Redis applies together, between `MULTI` and `EXEC`.
#[derive(Default)]
struct RedisTransaction {
    /// The `SET` and `DEL` commands, in parts of about [`PART_BYTES`]. Each
    /// part is a [`Pipeline`]: the endpoint sends its commands in one write,
    /// and waits for all of their replies together. No part is empty.
    parts: Vec<Pipeline>,
    /// The size of the last part.
    last_part_bytes: u64,
    /// The size of the largest part.
    largest_part_bytes: u64,
    /// The size of all parts, as Redis counts it against
    /// [`QUERY_BUFFER_LIMIT`].
    total_bytes: u64,
    /// The number of updates.
    count: usize,
}

impl RedisTransaction {
    /// Appends `SET key value`, or `DEL key` if `value` is `None`. Starts a new
    /// part when the last part has `part_bytes` or more.
    fn append(&mut self, key: &[u8], value: Option<&[u8]>, part_bytes: u64) {
        let bytes = size_in_bytes(key, value);
        if self.parts.is_empty() || self.last_part_bytes >= part_bytes {
            self.parts.push(Pipeline::new());
            self.last_part_bytes = 0;
        }
        self.last_part_bytes += bytes;
        self.largest_part_bytes = self.largest_part_bytes.max(self.last_part_bytes);
        self.total_bytes += bytes;
        self.count += 1;
        let part = self.parts.last_mut().unwrap();
        match value {
            Some(value) => part.set(key, value),
            None => part.del(key),
        };
    }
}

/// One output batch, from `batch_start` to `batch_end`.
#[derive(Default)]
struct RedisBatch {
    /// The updates that the endpoint has not written yet.
    transaction: RedisTransaction,
    /// The keys to delete on the server.
    deletes: HashSet<Vec<u8>>,
    /// The number of updates in the transactions of this batch that Redis
    /// already applied.
    applied_count: usize,
    /// Whether any transaction of this batch failed. The endpoint then drops
    /// the rest of the batch.
    any_failed: bool,
}

impl RedisBatch {
    /// Appends `SET key value`, or `DEL key` if `value` is `None`, to the
    /// transaction of the batch.
    ///
    /// If that would make the transaction larger than `max_transaction_size`,
    /// the update starts a new transaction, and this returns the previous one,
    /// which the endpoint must write now. An update that is larger than
    /// `max_transaction_size` gets a transaction of its own.
    #[must_use]
    fn append(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
        part_bytes: u64,
        max_transaction_size: Option<u64>,
    ) -> Option<RedisTransaction> {
        let new_size = self.transaction.total_bytes + size_in_bytes(key, value);
        let is_full =
            self.transaction.count > 0 && max_transaction_size.is_some_and(|max| new_size > max);
        let full = is_full.then(|| take(&mut self.transaction));
        self.transaction.append(key, value, part_bytes);
        full
    }
}

/// What [`RedisOutputEndpoint::with_retries`] does.
enum Operation<'a> {
    /// Opens the first connection.
    Connect,
    /// Writes a transaction.
    Write(&'a RedisTransaction),
}

impl Operation<'_> {
    /// The operation, for messages.
    fn describe(&self) -> String {
        match self {
            Self::Connect => "connect to Redis".to_string(),
            Self::Write(RedisTransaction { count, .. }) => {
                format!("write a transaction of {count} updates")
            }
        }
    }

    /// What happens to the updates when the operation fails.
    /// `maybe_applied` is true if Redis may have received the whole
    /// transaction.
    fn consequence(&self, maybe_applied: bool) -> String {
        match (self, maybe_applied) {
            (Self::Connect, _) => String::new(),
            (Self::Write(RedisTransaction { count, .. }), false) => {
                format!("; the {count} updates are lost")
            }
            (Self::Write(RedisTransaction { count, .. }), true) => format!(
                "; Redis may have applied the {count} updates or a part of them, and the rest are lost"
            ),
        }
    }
}

/// Why an attempt failed.
enum AttemptError {
    /// `error` ended the attempt. `maybe_applied` is true if Redis may have
    /// received the whole transaction and applied it.
    Failed {
        error: RedisError,
        maybe_applied: bool,
    },
    /// The pipeline stopped during the attempt.
    Shutdown { maybe_applied: bool },
}

impl AttemptError {
    fn not_applied(error: RedisError) -> Self {
        Self::Failed {
            error,
            maybe_applied: false,
        }
    }

    fn maybe_applied(&self) -> bool {
        match self {
            Self::Failed { maybe_applied, .. } | Self::Shutdown { maybe_applied } => *maybe_applied,
        }
    }
}

/// What Redis does with a `PING`.
enum PingReply {
    /// Redis runs commands.
    Answered,
    /// No reply, or Redis says that a script keeps it busy.
    Busy,
    /// The connection failed, or Redis loads its data after a restart.
    Failed(RedisError),
}

/// What a new connection shows about Redis.
enum ProbeResult {
    /// Redis runs commands, so it does not work on an earlier command.
    Answered(Connection),
    /// Redis runs a long command or script.
    Busy,
    /// Redis cannot be reached, or does not accept the connection.
    Failed(RedisError),
}

impl RedisOutputEndpoint {
    pub fn new(
        config: RedisOutputConfig,
        endpoint_name: &str,
        shutdown: CancellationToken,
        redactor: Arc<SecretRedactor>,
    ) -> AnyResult<Self> {
        let diagnostic = |e| ConnectorDiagnostic::from_anyhow(e, &redactor);
        config
            .validate()
            .map_err(|e| anyhow!("invalid Redis output configuration: {e}"))
            .map_err(diagnostic)?;
        let info = ConnectionInfo::from_str(&config.connection_string)
            .map_err(|e| anyhow!("error parsing Redis connection string: {e}"))
            .map_err(diagnostic)?;
        // The certificates are read and checked once, when the endpoint is
        // made, and the client keeps them for each connection.
        let certificates = tls_certificates(&config.tls, endpoint_name).map_err(diagnostic)?;
        let client = match certificates {
            Some(certificates) => Client::build_with_tls(info, certificates),
            None => Client::open(info),
        }
        .map_err(|e| anyhow!("error creating the Redis client: {e}"))
        .map_err(diagnostic)?;
        let timeout = config.timeout();
        if timeout.is_zero() {
            return Err(ConnectorDiagnostic::fixed(
                "redis_output: `timeout` must be greater than 0",
            )
            .into());
        }
        let max_transaction_size = config.max_transaction_size.map(|size| size.as_bytes());
        if max_transaction_size == Some(0) {
            return Err(ConnectorDiagnostic::fixed(
                "redis_output: `max_transaction_size` must be greater than 0",
            )
            .into());
        }
        Ok(Self {
            redactor,
            client,
            max_retries: config.max_retries,
            timeout,
            max_transaction_size,
            idle_reconnect: IDLE_RECONNECT,
            retry_delay,
            shutdown,
            part_bytes: PART_BYTES,
            connection: None,
            abandoned: None,
            batch: None,
            callbacks: None,
            unhealthy: false,
            last_health_check: None,
        })
    }

    /// Replaces a connection that was idle for longer than `idle_reconnect`.
    #[cfg(test)]
    pub(super) fn set_idle_reconnect(&mut self, idle_reconnect: Duration) {
        self.idle_reconnect = idle_reconnect;
    }

    /// Waits `retry_delay` before each retry, in place of [`retry_delay`].
    #[cfg(test)]
    pub(super) fn set_retry_delay(&mut self, retry_delay: fn(u32) -> Duration) {
        self.retry_delay = retry_delay;
    }

    /// Sends a transaction in parts of about `part_bytes`.
    #[cfg(test)]
    pub(super) fn set_part_bytes(&mut self, part_bytes: u64) {
        self.part_bytes = part_bytes;
    }

    /// The client of the endpoint, for tests that connect as it does.
    #[cfg(test)]
    fn client(&self) -> &Client {
        &self.client
    }

    pub fn span(&self) -> EnteredSpan {
        info_span!(
            "redis_output",
            ft = false,
            config = self.client.get_connection_info().addr.to_string()
        )
        .entered()
    }

    /// Opens a connection within `timeout`. The connection itself has no
    /// response timeout: Redis replies to a transaction only after it runs it,
    /// which can take longer.
    async fn open(&self) -> Result<Connection, RedisError> {
        let config = AsyncConnectionConfig::new().set_connection_timeout(self.timeout);
        let mut connection = self
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await?;
        // A server older than Redis 6.2 does not know `CLIENT INFO`, and a
        // user may not be permitted to run it.
        let mut client_info = redis::cmd("CLIENT");
        client_info.arg("INFO");
        let identity = match self.query::<String>(&mut connection, &client_info).await {
            Ok(info) => ClientIdentity::parse(&info),
            Err(error) if error.code().is_some() => None,
            Err(error) => return Err(error),
        };
        Ok(Connection {
            connection,
            identity,
            last_reply_timestamp: Instant::now(),
        })
    }

    /// Runs `command`, which Redis answers at once, within `timeout`.
    async fn query<T: redis::FromRedisValue>(
        &self,
        connection: &mut MultiplexedConnection,
        command: &redis::Cmd,
    ) -> Result<T, RedisError> {
        tokio::time::timeout(self.timeout, command.query_async(connection))
            .await
            .unwrap_or_else(|_| {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("no reply for {:?}", self.timeout),
                )
                .into())
            })
    }

    /// Returns the held connection, or a new connection if there is none or if
    /// the held one was idle for longer than `idle_reconnect`.
    async fn take_connection(&mut self) -> Result<Connection, AttemptError> {
        let shutdown = self.shutdown.clone();
        tokio::select! {
            connection = self.get_connection() => connection.map_err(AttemptError::not_applied),
            _ = shutdown.cancelled() => Err(AttemptError::Shutdown { maybe_applied: false }),
        }
    }

    async fn get_connection(&mut self) -> Result<Connection, RedisError> {
        let held = self
            .connection
            .take()
            .filter(|held| held.last_reply_timestamp.elapsed() < self.idle_reconnect);
        // With retries, the first retry replaces a held connection that the
        // server closed. Without them, find that before the write.
        let held = match held {
            Some(held) if self.max_retries == Some(0) => self.check_held(held).await?,
            held => held,
        };
        let mut connection = match held {
            Some(held) => held,
            None => self.open().await?,
        };
        self.close_abandoned(&mut connection.connection).await?;
        Ok(connection)
    }

    /// Returns `held` if it still works, or a connection that replaces it.
    async fn check_held(&self, mut held: Connection) -> Result<Option<Connection>, RedisError> {
        match self.ping(&mut held.connection).await {
            PingReply::Answered => Ok(Some(held)),
            PingReply::Failed(_) => Ok(None),
            PingReply::Busy => match self.probe().await {
                ProbeResult::Answered(connection) => Ok(Some(connection)),
                ProbeResult::Busy => Ok(Some(held)),
                ProbeResult::Failed(error) => Err(error),
            },
        }
    }

    /// Closes the connection of an earlier attempt on the server, if Redis can
    /// still receive its transaction. Without this, the network could deliver
    /// the transaction after a later batch, and undo that batch.
    async fn close_abandoned(
        &mut self,
        connection: &mut MultiplexedConnection,
    ) -> Result<(), RedisError> {
        let Some(ClientIdentity { id, addr }) = &self.abandoned else {
            return Ok(());
        };
        let mut kill = redis::cmd("CLIENT");
        kill.arg("KILL").arg("ID").arg(id).arg("ADDR").arg(addr);
        match self.query::<i64>(connection, &kill).await {
            Ok(_) => {}
            // The user may not run `CLIENT KILL`. A retry does not change that.
            Err(error) if error.code().is_some() && !is_busy(&error) => {
                info!(
                    "redis: cannot close the lost connection on the server: {}",
                    log_text(&error)
                );
                log_debug_data!(tracing, "redis: cannot close the lost connection: {error}");
            }
            Err(error) => return Err(error),
        }
        self.abandoned = None;
        Ok(())
    }

    /// Sends a `PING` on `connection`.
    async fn ping(&self, connection: &mut MultiplexedConnection) -> PingReply {
        match self.query::<String>(connection, &redis::cmd("PING")).await {
            Ok(_) => PingReply::Answered,
            Err(error) if error.is_timeout() || is_busy(&error) => PingReply::Busy,
            Err(error) if error.kind() == ErrorKind::BusyLoadingError => PingReply::Failed(error),
            // Redis also answers when it rejects the `PING`, for example
            // because the ACL of the user does not permit `PING`.
            Err(error) if error.code().is_some() => PingReply::Answered,
            Err(error) => PingReply::Failed(error),
        }
    }

    /// Sends a `PING` on a new connection. Redis runs one command at a time, so
    /// while it runs a long transaction, it does not answer.
    async fn probe(&self) -> ProbeResult {
        let mut connection = match self.open().await {
            Ok(connection) => connection,
            Err(error) if is_busy(&error) => return ProbeResult::Busy,
            // A busy Redis does not answer the setup of the connection, but
            // its host still accepts the connection.
            Err(error) if error.is_timeout() => {
                return match self.check_host().await {
                    Ok(()) => ProbeResult::Busy,
                    Err(error) => ProbeResult::Failed(error.into()),
                };
            }
            Err(error) => return ProbeResult::Failed(error),
        };
        match self.ping(&mut connection.connection).await {
            PingReply::Answered => ProbeResult::Answered(connection),
            PingReply::Busy => ProbeResult::Busy,
            PingReply::Failed(error) => ProbeResult::Failed(error),
        }
    }

    /// Checks that the host of Redis accepts a TCP connection within
    /// `timeout`.
    async fn check_host(&self) -> io::Result<()> {
        let (ConnectionAddr::Tcp(host, port) | ConnectionAddr::TcpTls { host, port, .. }) =
            &self.client.get_connection_info().addr
        else {
            return Ok(());
        };
        tokio::time::timeout(self.timeout, TcpStream::connect((host.as_str(), *port)))
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("cannot connect to {host}:{port} in {:?}", self.timeout),
                )
            })??;
        Ok(())
    }

    /// Waits for `reply`, the reply to a part of a transaction of `count`
    /// updates. `may_apply` is true if Redis can apply the transaction after it
    /// receives the part.
    ///
    /// Redis replies to `EXEC` only after it runs the whole transaction, which
    /// can take longer than `timeout`, so this wait has no time limit. Each
    /// time there is no reply for `timeout`, the endpoint uses a probe to
    /// distinguish a busy Redis, for which the wait continues, from a Redis
    /// that answers on a new connection or cannot be reached, which means that
    /// the attempt failed.
    async fn wait_for_reply(
        &mut self,
        reply: impl Future<Output = Result<(), RedisError>>,
        count: usize,
        may_apply: bool,
    ) -> Result<(), AttemptError> {
        let shutdown = self.shutdown.clone();
        let start = Instant::now();
        tokio::pin!(reply);
        let result = loop {
            let probe = async {
                tokio::time::sleep(self.timeout).await;
                self.probe().await
            };
            let probe = tokio::select! {
                result = &mut reply => break result,
                probe = probe => probe,
                _ = shutdown.cancelled() => {
                    return Err(AttemptError::Shutdown { maybe_applied: may_apply });
                }
            };
            let error = match probe {
                ProbeResult::Busy => {
                    self.report_health(Some(&format!(
                        "waiting {:?} for Redis to reply to a transaction of {count} updates; Redis is busy",
                        start.elapsed()
                    )));
                    continue;
                }
                ProbeResult::Answered(connection) => {
                    // The retry uses the new connection.
                    self.connection = Some(connection);
                    RedisError::from(io::Error::new(
                        io::ErrorKind::ConnectionAborted,
                        format!(
                            "no reply for {:?}, but Redis answers on a new connection, so the connection is lost",
                            start.elapsed()
                        ),
                    ))
                }
                ProbeResult::Failed(error) => error,
            };
            // The reply may have arrived while the probe ran.
            match tokio::time::timeout(LATE_REPLY_GRACE, &mut reply).await {
                Ok(result) => break result,
                Err(_) => {
                    return Err(AttemptError::Failed {
                        error,
                        maybe_applied: may_apply,
                    });
                }
            }
        };
        // A server error, such as `EXECABORT` after Redis rejected an update,
        // means that Redis applied nothing. After an error of the connection,
        // Redis may have applied the transaction.
        result.map_err(|error| AttemptError::Failed {
            maybe_applied: may_apply && error.code().is_none(),
            error,
        })
    }

    /// Sends `transaction` on `connection`. The endpoint waits for the replies
    /// to each part, so `timeout` limits the transfer of one part, not of the
    /// whole transaction.
    async fn send_atomic(
        &mut self,
        connection: &mut MultiplexedConnection,
        transaction: &RedisTransaction,
    ) -> Result<(), AttemptError> {
        let count = transaction.count;
        // The transaction has a single part, which already holds `MULTI` and
        // `EXEC` (see `Self::write_transaction`): send it.
        if let [part] = transaction.parts.as_slice() {
            return self
                .wait_for_reply(part.exec_async(connection), count, true)
                .await;
        }
        let multi = redis::cmd("MULTI");
        self.wait_for_reply(multi.exec_async(connection), count, false)
            .await?;
        for part in &transaction.parts {
            self.wait_for_reply(part.exec_async(connection), count, false)
                .await?;
        }
        let exec = redis::cmd("EXEC");
        self.wait_for_reply(exec.exec_async(connection), count, true)
            .await
    }

    /// Makes one attempt to write `transaction`.
    async fn try_write(&mut self, transaction: &RedisTransaction) -> Result<(), AttemptError> {
        let mut held = self.take_connection().await?;
        let result = self.send_atomic(&mut held.connection, transaction).await;
        match &result {
            // The write buffer of a connection keeps the size of the largest
            // part, so do not hold a connection that sent a very large value.
            Ok(()) if transaction.largest_part_bytes <= 2 * self.part_bytes => {
                held.last_reply_timestamp = Instant::now();
                self.connection = Some(held);
            }
            Ok(()) => {}
            Err(error) if error.maybe_applied() => self.abandoned = held.identity,
            Err(_) => {}
        }
        result
    }

    /// Makes one attempt of `operation`.
    async fn attempt(&mut self, operation: &Operation<'_>) -> Result<(), AttemptError> {
        match operation {
            Operation::Connect => {
                self.connection = Some(self.take_connection().await?);
                Ok(())
            }
            Operation::Write(transaction) => self.try_write(transaction).await,
        }
    }

    /// Reads the server's [`QUERY_BUFFER_LIMIT`] for a transaction, on the
    /// connection that the next attempt uses.
    async fn read_transaction_limit(&mut self) -> TransactionLimit {
        let Ok(mut held) = self.take_connection().await else {
            return TransactionLimit::Unknown;
        };
        let limit = tokio::select! {
            limit = self.query_transaction_limit(&mut held.connection) => limit,
            _ = self.shutdown.cancelled() => return TransactionLimit::Unknown,
        };
        match limit {
            Ok(limit) => {
                self.connection = Some(held);
                limit
            }
            Err(error) => {
                info!(
                    "redis: cannot read `{QUERY_BUFFER_LIMIT}` from the server: {}",
                    log_text(&error)
                );
                log_debug_data!(
                    tracing,
                    "redis: cannot read `{QUERY_BUFFER_LIMIT}`: {error}"
                );
                if error.code().is_some() {
                    self.connection = Some(held);
                }
                TransactionLimit::Unknown
            }
        }
    }

    async fn query_transaction_limit(
        &self,
        connection: &mut MultiplexedConnection,
    ) -> Result<TransactionLimit, RedisError> {
        let mut info = redis::cmd("INFO");
        info.arg("server");
        let info: InfoDict = self.query(connection, &info).await?;
        match limits_transactions(&info) {
            Some(true) => {}
            Some(false) => return Ok(TransactionLimit::None),
            None => return Ok(TransactionLimit::Unknown),
        }
        let mut config = redis::cmd("CONFIG");
        config.arg("GET").arg(QUERY_BUFFER_LIMIT);
        let config: HashMap<String, String> = self.query(connection, &config).await?;
        Ok(config
            .get(QUERY_BUFFER_LIMIT)
            .and_then(|limit| limit.parse().ok())
            .map_or(TransactionLimit::Unknown, TransactionLimit::Bytes))
    }

    /// Finds whether `error` can come from a transaction that is larger than
    /// the server's [`QUERY_BUFFER_LIMIT`], for which each retry would fail the
    /// same way.
    ///
    /// The endpoint reads the limit at runtime and does not cache it, because
    /// an operator can change it while the pipeline runs, and because a
    /// failover can change the server.
    async fn check_size(&mut self, operation: &Operation<'_>, error: &RedisError) -> SizeCheck {
        let Operation::Write(RedisTransaction {
            count, total_bytes, ..
        }) = operation
        else {
            return SizeCheck::Fits;
        };
        if !error.is_connection_dropped() || *total_bytes <= MIN_QUERY_BUFFER_LIMIT {
            return SizeCheck::Fits;
        }
        match self.read_transaction_limit().await {
            TransactionLimit::Bytes(limit) if *total_bytes > limit => SizeCheck::TooLarge(format!(
                "redis: failed to write a transaction of {count} updates: the transaction needs {total_bytes} bytes of the Redis query buffer, more than the server's `{QUERY_BUFFER_LIMIT}` of {limit} bytes, so Redis cannot accept it; the {count} updates are lost, and a retry would fail the same way. To write such a batch, {}. Error: {error}",
                self.size_advice(*count)
            )),
            TransactionLimit::Bytes(_) | TransactionLimit::None => SizeCheck::Fits,
            TransactionLimit::Unknown => SizeCheck::Unknown(format!(
                ". The transaction needs {total_bytes} bytes of the Redis query buffer. Redis 7.4 and later close the connection of a transaction that is larger than the server's `{QUERY_BUFFER_LIMIT}` (1 GiB by default), and then each retry fails the same way. If this is the cause, {}",
                self.size_advice(*count)
            )),
        }
    }

    /// What a user can do about a transaction of `count` updates that is larger
    /// than the server's [`QUERY_BUFFER_LIMIT`].
    fn size_advice(&self, count: usize) -> String {
        let raise = format!("raise `{QUERY_BUFFER_LIMIT}` on the Redis server");
        match self.max_transaction_size {
            // A single update cannot be split.
            _ if count == 1 => raise,
            None => format!(
                "{raise}, or set `max_transaction_size` below it, which splits a large batch into several transactions"
            ),
            Some(_) => format!("{raise}, or lower `max_transaction_size` below it"),
        }
    }

    /// Writes `transaction`, a part of `batch`, and retries it after an error
    /// that a retry can fix. If it fails, the batch fails: later transactions
    /// of the batch could otherwise reach Redis without this one.
    fn write_transaction(
        &mut self,
        batch: &mut RedisBatch,
        mut transaction: RedisTransaction,
    ) -> AnyResult<()> {
        // Send a small transaction with its `MULTI` and `EXEC` in one message.
        if let [part] = transaction.parts.as_mut_slice() {
            part.atomic();
        }
        let result = TOKIO.block_on(self.with_retries(Operation::Write(&transaction)));
        let Err(error) = result else {
            batch.applied_count += transaction.count;
            return Ok(());
        };
        batch.any_failed = true;
        batch.transaction = RedisTransaction::default();
        batch.deletes.clear();
        let error = match (self.max_transaction_size, batch.applied_count) {
            (None, _) => error,
            (Some(_), 0) => anyhow!("{error:#}. The connector drops the rest of the batch"),
            (Some(_), applied) => anyhow!(
                "{error:#}. Redis applied {applied} updates of the batch in earlier transactions, and the connector drops the rest of the batch"
            ),
        };
        Err(ConnectorDiagnostic::from_anyhow(error, &self.redactor).into())
    }

    /// Adds an update to `batch`: `SET key value`, or `DEL key` if `value` is
    /// `None`. Writes the transaction that is full, if any.
    fn append(
        &mut self,
        batch: &mut RedisBatch,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> AnyResult<()> {
        match batch.append(key, value, self.part_bytes, self.max_transaction_size) {
            Some(full) => self.write_transaction(batch, full),
            None => Ok(()),
        }
    }

    /// Runs `operation` until it succeeds. Retries an error that a retry can
    /// fix, at most `max_retries` times, and waits longer before each retry.
    /// The first connection always has a limit: [`DEFAULT_MAX_CONNECT_RETRIES`] if
    /// `max_retries` sets none.
    async fn with_retries(&mut self, operation: Operation<'_>) -> AnyResult<()> {
        let what = operation.describe();
        let max_retries = match operation {
            Operation::Connect => self.max_retries.or(Some(DEFAULT_MAX_CONNECT_RETRIES)),
            Operation::Write(_) => self.max_retries,
        };
        let shutdown = self.shutdown.clone();
        let mut retries = 0;
        // Whether an attempt may have sent the whole transaction, so that
        // Redis may have applied it.
        let mut maybe_applied = false;
        loop {
            let error = match self.attempt(&operation).await {
                Ok(()) => {
                    self.report_health(None);
                    return Ok(());
                }
                Err(AttemptError::Shutdown {
                    maybe_applied: applied,
                }) => {
                    bail!(
                        "redis: stopped trying to {what} because the pipeline is shutting down{}",
                        operation.consequence(maybe_applied || applied)
                    );
                }
                Err(AttemptError::Failed {
                    error,
                    maybe_applied: applied,
                }) => {
                    maybe_applied |= applied;
                    error
                }
            };

            let note = match self.check_size(&operation, &error).await {
                SizeCheck::TooLarge(message) => {
                    self.report_health(Some(&message));
                    bail!(message);
                }
                SizeCheck::Unknown(note) => note,
                SizeCheck::Fits => String::new(),
            };
            if !is_retryable(&error) {
                let message = format!(
                    "redis: failed to {what} with an error that a retry cannot fix{}: {error}",
                    operation.consequence(maybe_applied)
                );
                self.report_health(Some(&message));
                bail!(message);
            }
            if max_retries.is_some_and(|max_retries| retries >= max_retries) {
                // Without a limit in the configuration, there is none to increase.
                let advice = if self.max_retries.is_some() {
                    ", or increase `max_retries`"
                } else {
                    ""
                };
                let message = format!(
                    "redis: failed to {what} after {retries} retries{}. Make sure that the Redis server is available{advice}. Last error: {error}{note}",
                    operation.consequence(maybe_applied)
                );
                self.report_health(Some(&message));
                bail!(message);
            }

            retries += 1;
            let delay = (self.retry_delay)(retries);
            let of_limit = max_retries.map_or_else(String::new, |max| format!(" of {max}"));
            let message = |error: &str| {
                format!(
                    "redis: failed to {what}: {error}; retry {retries}{of_limit} in {delay:?}{note}"
                )
            };
            let log_message = message(&log_text(&error));
            log_debug_data!(tracing, "redis: failed to {what}: {error}");
            if retries == 1 {
                info!("{log_message}");
            } else {
                warn!("{log_message}");
                self.report_health(Some(&message(&error.to_string())));
            }
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = shutdown.cancelled() => {
                    bail!(
                        "redis: stopped trying to {what} because the pipeline is shutting down{}",
                        operation.consequence(maybe_applied)
                    );
                }
            }
        }
    }

    /// While the endpoint is unhealthy, checks at most every
    /// [`HEALTH_CHECK_INTERVAL`] whether Redis answers a `PING`. If it does,
    /// reports healthy with [`Self::report_health`].
    async fn check_health(&mut self) {
        if !self.unhealthy
            || self
                .last_health_check
                .is_some_and(|last| last.elapsed() < HEALTH_CHECK_INTERVAL)
        {
            return;
        }
        self.last_health_check = Some(Instant::now());
        let Ok(mut held) = self.take_connection().await else {
            return;
        };
        let shutdown = self.shutdown.clone();
        let ping = tokio::select! {
            ping = self.ping(&mut held.connection) => ping,
            _ = shutdown.cancelled() => return,
        };
        if matches!(ping, PingReply::Answered) {
            held.last_reply_timestamp = Instant::now();
            self.connection = Some(held);
            self.report_health(None);
        }
    }

    /// Reports the health of the endpoint to the controller, which shows it in
    /// the pipeline statistics: unhealthy with the description `failure`, or
    /// healthy if `failure` is `None`. All health reports of the endpoint go
    /// through this function. Skips a healthy report if the last report was
    /// healthy too.
    fn report_health(&mut self, failure: Option<&str>) {
        if failure.is_none() && !self.unhealthy {
            return;
        }
        if let Some(callbacks) = &self.callbacks {
            callbacks.update_connector_health(match failure {
                Some(description) => ConnectorHealth::unhealthy(description),
                None => ConnectorHealth::healthy(),
            });
        }
        self.unhealthy = failure.is_some();
    }
}

/// The wait before retry number `retry`, from 1. The first retry usually only
/// replaces a connection that the server closed, so it does not wait.
pub(super) fn retry_delay(retry: u32) -> Duration {
    match retry {
        0 | 1 => Duration::ZERO,
        // `calculate_backoff_delay` reaches its 32s ceiling at 6. A larger
        // value can overflow its shift: 62 and 63 give no wait at all.
        n => calculate_backoff_delay((n - 2).min(6)),
    }
}

/// Returns whether to try again on a new connection can succeed.
fn is_retryable(error: &RedisError) -> bool {
    match error.kind() {
        // After a failover, the connection can reach a replica. A new
        // connection resolves the address again and reaches the new primary.
        ErrorKind::ReadOnly => return true,
        // A wrong password stays wrong.
        ErrorKind::AuthenticationFailed => return false,
        _ => {}
    }
    // The errors that Redis gives until its state changes, and that redis-rs
    // does not know.
    let temporary = [
        // Out of memory, until evictions or expired keys free memory.
        "OOM",
        // Fewer replicas than `min-replicas-to-write`, as after a failover.
        "NOREPLICAS",
        // The last snapshot to disk failed.
        "MISCONF",
    ];
    if is_busy(error) || error.code().is_some_and(|code| temporary.contains(&code)) {
        return true;
    }
    // A TLS error, such as a certificate that the other side does not trust,
    // stays the same on each attempt.
    if is_tls_error(error) {
        return false;
    }
    match error.retry_method() {
        RetryMethod::Reconnect | RetryMethod::RetryImmediately | RetryMethod::WaitAndRetry => true,
        // The redirects come from Redis Cluster, which this connector does not
        // support. A retry gets the same redirect.
        _ => false,
    }
}

/// The text of `error` for a log line at the `info` level or above. Redis can
/// quote a key in its error, so the text has only the code of such an error
/// (see `transport_error_text_in_log`). A `debug` line has the full text.
fn log_text(error: &RedisError) -> String {
    match error.code() {
        Some(code) => format!("Redis replied with the error {code}"),
        None if error.is_io_error() => error.to_string(),
        None => error.category().to_string(),
    }
}

/// Returns whether Redis gave `error` because a script or a function runs for
/// longer than `busy-reply-threshold`. redis-rs drops the code of an error that
/// `SELECT` gets while it opens a connection, but keeps the text.
fn is_busy(error: &RedisError) -> bool {
    error.code() == Some("BUSY")
        || error
            .detail()
            .is_some_and(|detail| detail.contains(" is busy running "))
}

/// The server's [`QUERY_BUFFER_LIMIT`] for a transaction.
enum TransactionLimit {
    Bytes(u64),
    /// The server is too old to limit a transaction.
    None,
    /// The server does not report it, for example because the user may not run
    /// `CONFIG` or a managed service turned it off.
    Unknown,
}

/// Whether a transaction fits the server's [`QUERY_BUFFER_LIMIT`].
enum SizeCheck {
    Fits,
    /// It does not fit, with the error message.
    TooLarge(String),
    /// The limit is not known, with a note for the error message.
    Unknown(String),
}

/// Returns whether the server that gave `info` applies
/// [`QUERY_BUFFER_LIMIT`] to a transaction, or `None` if `info` has no
/// version. Redis does from 7.4 on, and Valkey, which reports a
/// `redis_version` of 7.2, from 8.0 on.
fn limits_transactions(info: &InfoDict) -> Option<bool> {
    let version = |field: &str| {
        let version: String = info.get(field)?;
        let mut numbers = version.split('.').map(|number| number.parse::<u32>().ok());
        Some((numbers.next()??, numbers.next()??))
    };
    match version("valkey_version") {
        Some(valkey) => Some(valkey >= (8, 0)),
        None => Some(version("redis_version")? >= (7, 4)),
    }
}

/// The size of `SET key value`, or of `DEL key` if `value` is `None`, in a
/// transaction, as Redis counts it against [`QUERY_BUFFER_LIMIT`].
fn size_in_bytes(key: &[u8], value: Option<&[u8]>) -> u64 {
    // `SET` and `DEL` have the same length.
    [Some(b"SET".as_slice()), Some(key), value]
        .into_iter()
        .flatten()
        .map(|arg| arg.len() as u64 + QUEUED_BYTES_PER_ARGUMENT)
        .sum()
}

/// Returns whether `error` comes from TLS. The TLS layer reports its errors,
/// such as an untrusted server certificate or a client certificate that the
/// server refuses, as an I/O error that holds a `rustls::Error`.
fn is_tls_error(error: &RedisError) -> bool {
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<io::Error>())
        .and_then(io::Error::get_ref)
        .is_some_and(|inner| inner.is::<rustls::Error>())
}

impl OutputEndpoint for RedisOutputEndpoint {
    fn connect(&mut self, callbacks: Arc<dyn OutputEndpointCallbacks>) -> anyhow::Result<()> {
        let _guard = self.span();
        self.callbacks = Some(callbacks);
        // Redis can start at the same time as the pipeline, so the first
        // connection is retried too.
        TOKIO
            .block_on(self.with_retries(Operation::Connect))
            .map_err(|e| ConnectorDiagnostic::from_anyhow(e, &self.redactor))?;
        // Tell the user now, and not when the first large batch is lost.
        if let Some(max) = self.max_transaction_size
            && let TransactionLimit::Bytes(limit) = TOKIO.block_on(self.read_transaction_limit())
            && max > limit
        {
            warn!(
                "redis: `max_transaction_size` ({max} bytes) is larger than the server's `{QUERY_BUFFER_LIMIT}` ({limit} bytes), so Redis cannot accept a transaction of that size"
            );
        }
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn batch_start(
        &mut self,
        _step: feldera_adapterlib::transport::Step,
        _batch_type: OutputBatchType,
    ) -> AnyResult<()> {
        self.batch = Some(RedisBatch::default());
        Ok(())
    }

    fn push_buffer(&mut self, _: &[u8]) -> anyhow::Result<()> {
        Err(ConnectorDiagnostic::fixed("redis: invalid format selected for redis connector").into())
    }

    fn push_key(
        &mut self,
        key: Option<&[u8]>,
        val: Option<&[u8]>,
        _: &[(&str, Option<&[u8]>)],
    ) -> anyhow::Result<()> {
        let _guard = self.span();

        let key =
            key.ok_or_else(|| ConnectorDiagnostic::fixed("cannot push empty key to redis"))?;

        let mut batch = self.batch.take().ok_or_else(|| {
            ConnectorDiagnostic::fixed("redis: push_key called before batch_start")
        })?;

        // The encoder sends each update of a row as the deletion of the old
        // row and the insertion of the new row, so a batch often deletes a
        // key and then sets it. The `SET` alone gives the same result, so a
        // `SET` cancels a `DEL` of its key that comes before it. A `DEL` that
        // no `SET` follows goes after every `SET` of the batch, so that it
        // still deletes the key. So a key that the batch updates is also never
        // missing between two transactions of the batch.
        let result = if batch.any_failed {
            Ok(())
        } else if val.is_some() {
            batch.deletes.remove(key);
            self.append(&mut batch, key, val)
        } else {
            batch.deletes.insert(key.to_vec());
            Ok(())
        };
        self.batch = Some(batch);
        result
    }

    // Writes the updates that are left.
    fn batch_end(&mut self) -> AnyResult<()> {
        let _guard = self.span();

        let mut batch = self.batch.take().ok_or_else(|| {
            ConnectorDiagnostic::fixed("redis: batch_end called before batch_start")
        })?;

        // `push_key` already returned the error.
        if batch.any_failed {
            return Ok(());
        }
        for key in take(&mut batch.deletes) {
            self.append(&mut batch, &key, None)?;
        }
        let last = take(&mut batch.transaction);
        if last.count == 0 {
            TOKIO.block_on(self.check_health());
            return Ok(());
        }
        self.write_transaction(&mut batch, last)
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

/// Reads and checks the certificates of the TLS options, which the redis
/// crate takes as PEM text.
///
/// Returns `None` if no option is set.
fn tls_certificates(tls: &TlsConfig, endpoint_name: &str) -> AnyResult<Option<TlsCertificates>> {
    if !tls.is_set() {
        return Ok(None);
    }

    let root_cert = resolve_ca_pem(tls, endpoint_name)?;
    if let Some(pem) = &root_cert {
        // The redis crate accepts a CA PEM without certificates.
        parse_certs(pem, "CA certificate")?;
    }

    let client_tls = match (
        resolve_client_cert_pem(tls, endpoint_name)?,
        resolve_client_key_pem(tls, endpoint_name)?,
    ) {
        (Some(mut cert), Some(key)) => {
            parse_certs(&cert, "client certificate")?;
            if let Some(chain) = resolve_chain_pem(tls, endpoint_name)? {
                parse_certs(&chain, "certificate chain")?;
                cert.push('\n');
                cert.push_str(&chain);
            }
            parse_private_key(&key)?;
            Some(ClientTlsConfig {
                client_cert: cert.into_bytes(),
                // The redis crate parses the key again when it connects.
                client_key: key.expose_secret().as_bytes().to_vec(),
            })
        }
        // `RedisOutputConfig::validate` rejects a certificate without a key.
        _ => None,
    };

    Ok(Some(TlsCertificates {
        client_tls,
        root_cert: root_cert.map(String::into_bytes),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::tls::TestPki;
    use crate::transport::redis::test::{Backend, TlsServer};
    use serde_json::{Value, json};
    use std::io::Write;
    use std::time::Duration;
    use tempfile::NamedTempFile;

    fn endpoint(config: Value) -> AnyResult<RedisOutputEndpoint> {
        RedisOutputEndpoint::new(
            serde_json::from_value(config).unwrap(),
            "redis-test",
            CancellationToken::new(),
            Arc::new(SecretRedactor::new()),
        )
    }

    /// Returns a temporary file that holds `contents`.
    fn file(contents: &str) -> NamedTempFile {
        let file = NamedTempFile::new().unwrap();
        file.as_file().write_all(contents.as_bytes()).unwrap();
        file
    }

    /// Connects with `config`, as the connector does, and runs `PING`.
    fn ping(config: Value) -> AnyResult<String> {
        let mut conn = endpoint(config)?
            .client()
            .get_connection_with_timeout(Duration::from_secs(10))?;
        Ok(redis::cmd("PING").query(&mut conn)?)
    }

    /// Returns a server with a private CA that answers each command with `+OK`.
    fn server(pki: &TestPki, require_client_cert: bool) -> TlsServer {
        TlsServer::start(pki.server_config(require_client_cert), Backend::Ok)
    }

    #[test]
    fn inline_ca_certificate() {
        let pki = TestPki::generate();
        let server = server(&pki, false);
        let config = json!({"connection_string": server.url(), "ssl_ca_pem": pki.ca_pem});
        assert_eq!(ping(config).unwrap(), "OK");
    }

    #[test]
    fn ca_certificate_file() {
        let pki = TestPki::generate();
        let server = server(&pki, false);
        let ca = file(&pki.ca_pem);
        let config = json!({"connection_string": server.url(), "ssl_ca_location": ca.path()});
        assert_eq!(ping(config).unwrap(), "OK");
    }

    /// Without a CA certificate, the system root certificates do not trust a
    /// private CA.
    #[test]
    fn system_roots_reject_private_ca() {
        let pki = TestPki::generate();
        let server = server(&pki, false);
        let err = ping(json!({"connection_string": server.url()})).unwrap_err();
        assert!(
            err.to_string().contains("invalid peer certificate"),
            "{err:#}"
        );
    }

    #[test]
    fn other_ca_is_rejected() {
        let pki = TestPki::generate();
        let server = server(&pki, false);
        let config =
            json!({"connection_string": server.url(), "ssl_ca_pem": TestPki::generate().ca_pem});
        let err = ping(config).unwrap_err();
        assert!(
            err.to_string().contains("invalid peer certificate"),
            "{err:#}"
        );
    }

    #[test]
    fn client_certificate() {
        let pki = TestPki::generate();
        let server = server(&pki, true);
        let with_ca = json!({"connection_string": server.url(), "ssl_ca_pem": pki.ca_pem});
        let mut with_cert = with_ca.clone();
        with_cert["ssl_client_pem"] = json!(pki.client_cert_pem);
        with_cert["ssl_client_key"] = json!(pki.client_key_pem);
        assert_eq!(ping(with_cert).unwrap(), "OK");

        // The server refuses a client without a certificate.
        let err = ping(with_ca).unwrap_err();
        assert!(err.to_string().contains("CertificateRequired"), "{err:#}");
    }

    /// The client certificate, its key, and the chain come from files. An
    /// intermediate CA signed the certificate, so the server accepts it only
    /// with the chain.
    #[test]
    fn client_certificate_files() {
        let pki = TestPki::generate();
        let server = server(&pki, true);
        let (cert, key, chain) = (
            file(&pki.chained_client_cert_pem),
            file(&pki.chained_client_key_pem),
            file(&pki.intermediate_pem),
        );
        let mut config = json!({
            "connection_string": server.url(),
            "ssl_ca_pem": pki.ca_pem,
            "ssl_client_location": cert.path(),
            "ssl_client_key_location": key.path(),
            "ssl_certificate_chain_location": chain.path(),
        });
        assert_eq!(ping(config.clone()).unwrap(), "OK");

        config
            .as_object_mut()
            .unwrap()
            .remove("ssl_certificate_chain_location");
        // Without the intermediate certificate, the server cannot verify the
        // client certificate.
        let err = ping(config).unwrap_err();
        assert!(err.to_string().contains("UnknownCA"), "{err:#}");
    }

    /// Callbacks that ignore every report.
    struct NoCallbacks;

    impl OutputEndpointCallbacks for NoCallbacks {
        fn error(&self, _fatal: bool, _error: anyhow::Error, _tag: Option<&'static str>) {}

        fn update_connector_health(&self, _health: ConnectorHealth) {}

        fn set_custom_metrics(
            &self,
            _metrics: Arc<dyn feldera_adapterlib::metrics::ConnectorMetrics>,
        ) {
        }
    }

    /// The endpoint connects over TLS with its asynchronous connection, with a
    /// client certificate.
    #[test]
    fn endpoint_connects_over_tls() {
        let pki = TestPki::generate();
        let server = server(&pki, true);
        let mut endpoint = endpoint(json!({
            "connection_string": server.url(),
            "ssl_ca_pem": pki.ca_pem,
            "ssl_client_pem": pki.client_cert_pem,
            "ssl_client_key": pki.client_key_pem,
        }))
        .unwrap();
        endpoint.connect(Arc::new(NoCallbacks)).unwrap();
    }

    /// Without the private CA, the asynchronous connection does not trust the
    /// server. A retry cannot fix that, so the endpoint fails at once, with
    /// the default `max_retries`.
    #[test]
    fn endpoint_rejects_an_untrusted_server_at_once() {
        let pki = TestPki::generate();
        let server = server(&pki, false);
        let mut endpoint = endpoint(json!({"connection_string": server.url()})).unwrap();
        let start = Instant::now();
        let err = endpoint.connect(Arc::new(NoCallbacks)).unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("invalid peer certificate"), "{message}");
        assert!(message.contains("a retry cannot fix"), "{message}");
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );
    }

    /// The server refuses a client without a certificate. A retry cannot fix
    /// that either.
    #[test]
    fn endpoint_without_a_client_certificate_fails_at_once() {
        let pki = TestPki::generate();
        let server = server(&pki, true);
        let mut endpoint =
            endpoint(json!({"connection_string": server.url(), "ssl_ca_pem": pki.ca_pem})).unwrap();
        let start = Instant::now();
        let err = endpoint.connect(Arc::new(NoCallbacks)).unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("a retry cannot fix"), "{message}");
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );
    }

    /// The connector rejects `#insecure` when the endpoint is made, before it
    /// connects.
    #[test]
    fn insecure_is_rejected() {
        let err = endpoint(json!({"connection_string": "rediss://127.0.0.1:6379/0#insecure"}))
            .err()
            .unwrap();
        assert!(
            err.to_string().contains("does not support `#insecure`"),
            "{err:#}"
        );
    }

    #[test]
    fn tls_options_need_rediss() {
        let err = endpoint(json!({
            "connection_string": "redis://127.0.0.1:6379/0",
            "ssl_ca_pem": TestPki::generate().ca_pem,
        }))
        .err()
        .unwrap();
        assert!(
            err.to_string()
                .starts_with("invalid Redis output configuration"),
            "{err:#}"
        );
    }

    #[test]
    fn missing_file_names_the_option() {
        let err = endpoint(json!({
            "connection_string": "rediss://127.0.0.1:6379/0",
            "ssl_ca_location": "/nonexistent/ca.pem",
        }))
        .err()
        .unwrap();
        assert_eq!(
            err.to_string(),
            "redis-test: failed to read `ssl_ca_location` file '/nonexistent/ca.pem': No such file or directory (os error 2)"
        );
    }

    #[test]
    fn ca_without_certificate_is_rejected() {
        let err = endpoint(json!({
            "connection_string": "rediss://127.0.0.1:6379/0",
            "ssl_ca_pem": "not a certificate",
        }))
        .err()
        .unwrap();
        assert!(
            err.to_string()
                .contains("CA certificate contains no certificates"),
            "{err:#}"
        );
    }

    #[test]
    fn bad_client_key_is_not_in_the_error() {
        let pki = TestPki::generate();
        let err = endpoint(json!({
            "connection_string": "rediss://127.0.0.1:6379/0",
            "ssl_client_pem": pki.client_cert_pem,
            "ssl_client_key": "redis-key-secret-2136",
        }))
        .err()
        .unwrap();
        let message = format!("{err:#}");
        assert!(message.contains("contains no key"), "{message}");
        assert!(!message.contains("redis-key-secret-2136"), "{message}");
    }
}
