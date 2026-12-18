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
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::{redis::RedisOutputConfig, tls::TlsConfig};
use redis::aio::MultiplexedConnection;
use redis::{
    AsyncConnectionConfig, Client, ClientTlsConfig, ConnectionInfo, ErrorKind, Pipeline,
    RedisError, RetryMethod, TlsCertificates,
};
use std::collections::{HashMap, HashSet};
use std::io;
use std::mem::take;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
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

/// The Redis setting that limits the size of a transaction. Redis 7.4 and
/// later close the connection of a client whose queued transaction is larger
/// (redis/redis#12961), and discard the transaction.
const QUERY_BUFFER_LIMIT: &str = "client-query-buffer-limit";

/// The smallest value that Redis permits for [`QUERY_BUFFER_LIMIT`]. A
/// transaction that is not larger never reaches the limit.
const MIN_QUERY_BUFFER_LIMIT: u64 = 1024 * 1024;

/// The bytes that Redis adds to the size of a queued command for each
/// argument: one pointer (`queueMultiCommand` in Redis's `multi.c`).
const QUEUED_BYTES_PER_ARGUMENT: u64 = 8;

/// Handles output to Redis.
///
/// The endpoint writes each batch as one transaction on one long-lived
/// connection, and opens a new connection only after an error or after the
/// connection was idle. A pool would not help: the controller calls the
/// endpoint from one thread, one batch at a time.
///
/// The endpoint runs the asynchronous redis client on [`TOKIO`], so that every
/// wait also watches for the shutdown of the pipeline and ends when it comes.
pub struct RedisOutputEndpoint {
    /// Redacts secrets in the errors that the endpoint reports.
    redactor: Arc<SecretRedactor>,
    client: Client,
    max_retries: Option<u32>,
    timeout: Duration,
    /// [`IDLE_RECONNECT`], or shorter in tests.
    idle_reconnect: Duration,
    /// `ControllerInner::shutdown_token`, which ends the waits when the
    /// pipeline stops.
    shutdown: CancellationToken,
    /// The connection and the time of its last reply. `None` before `connect`
    /// and after an error.
    connection: Option<(MultiplexedConnection, Instant)>,
    pipeline: Option<Pipeline>,
    /// The keys that the current batch deletes. `push_key` puts a key here,
    /// not in `pipeline`, and a later `SET` of the key in the batch removes
    /// it. `batch_end` adds a `DEL` to `pipeline` for each key that is left.
    deletes: HashSet<Vec<u8>>,
    /// The size of the transaction in `pipeline`, as Redis counts it against
    /// [`QUERY_BUFFER_LIMIT`].
    transaction_bytes: u64,
    /// The server's [`QUERY_BUFFER_LIMIT`], read at `connect`, or `None` if
    /// the server did not tell it.
    query_buffer_limit: Option<u64>,
    callbacks: Option<Arc<dyn OutputEndpointCallbacks>>,
    /// Whether the last health report was unhealthy.
    unhealthy: bool,
    /// When an empty batch last checked the connection.
    last_health_check: Option<Instant>,
}

/// What [`RedisOutputEndpoint::with_retries`] does.
enum Operation<'a> {
    /// Opens the first connection.
    Connect,
    /// Writes `pipeline`, a transaction of `count` updates that has the size
    /// `bytes` for [`QUERY_BUFFER_LIMIT`].
    Write {
        pipeline: &'a Pipeline,
        count: usize,
        bytes: u64,
    },
}

impl Operation<'_> {
    /// The operation, for messages.
    fn describe(&self) -> String {
        match self {
            Self::Connect => "connect to Redis".to_string(),
            Self::Write { count, .. } => format!("write a transaction of {count} updates"),
        }
    }

    /// What happens to the updates when the operation fails.
    /// `maybe_applied` is true if Redis may have received the whole
    /// transaction.
    fn consequence(&self, maybe_applied: bool) -> String {
        match (self, maybe_applied) {
            (Self::Connect, _) => String::new(),
            (Self::Write { count, .. }, false) => format!("; the {count} updates are lost"),
            (Self::Write { count, .. }, true) => format!(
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
        Ok(Self {
            redactor,
            client,
            max_retries: config.max_retries,
            timeout,
            idle_reconnect: IDLE_RECONNECT,
            shutdown,
            connection: None,
            pipeline: None,
            deletes: HashSet::new(),
            transaction_bytes: 0,
            query_buffer_limit: None,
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
    async fn open(&self) -> Result<MultiplexedConnection, RedisError> {
        let config = AsyncConnectionConfig::new().set_connection_timeout(self.timeout);
        self.client
            .get_multiplexed_async_connection_with_config(&config)
            .await
    }

    /// Returns the held connection, or a new connection if there is none or
    /// if the held one was idle for longer than `idle_reconnect`.
    async fn take_connection(&mut self) -> Result<MultiplexedConnection, AttemptError> {
        if let Some((connection, last_reply)) = self.connection.take()
            && last_reply.elapsed() < self.idle_reconnect
        {
            return Ok(connection);
        }
        let shutdown = self.shutdown.clone();
        tokio::select! {
            connection = self.open() => connection.map_err(AttemptError::not_applied),
            _ = shutdown.cancelled() => Err(AttemptError::Shutdown { maybe_applied: false }),
        }
    }

    /// Returns whether Redis answers a `PING` on `connection` within `timeout`.
    async fn ping(&self, connection: &mut MultiplexedConnection) -> bool {
        let ping = redis::cmd("PING");
        let reply = ping.query_async::<String>(connection);
        matches!(tokio::time::timeout(self.timeout, reply).await, Ok(Ok(_)))
    }

    /// Checks whether Redis answers a `PING` on a new connection within
    /// `timeout`. Redis runs one command at a time, so while it runs a long
    /// transaction, it does not answer. Returns the new connection if Redis
    /// answers, and `None` if Redis is busy or cannot be reached.
    async fn probe(&self) -> Option<MultiplexedConnection> {
        let probe = async {
            let mut connection = self.open().await.ok()?;
            self.ping(&mut connection).await.then_some(connection)
        };
        tokio::time::timeout(self.timeout, probe)
            .await
            .ok()
            .flatten()
    }

    /// Reads the server's [`QUERY_BUFFER_LIMIT`] on the held connection.
    /// Returns `None` if the server does not tell it, for example because the
    /// user may not run `CONFIG` or a managed service turned it off.
    async fn read_query_buffer_limit(&self) -> Option<u64> {
        let mut connection = self.connection.as_ref()?.0.clone();
        let mut config_get = redis::cmd("CONFIG");
        config_get.arg("GET").arg(QUERY_BUFFER_LIMIT);
        let query = config_get.query_async::<HashMap<String, String>>(&mut connection);
        let reply = tokio::select! {
            reply = tokio::time::timeout(self.timeout, query) => reply,
            _ = self.shutdown.cancelled() => return None,
        };
        let limit = match reply {
            Ok(Ok(reply)) => reply
                .get(QUERY_BUFFER_LIMIT)
                .and_then(|limit| limit.parse().ok()),
            Ok(Err(error)) => {
                info!("redis: cannot read `{QUERY_BUFFER_LIMIT}` from the server: {error}");
                return None;
            }
            Err(_) => {
                info!("redis: no reply to `CONFIG GET {QUERY_BUFFER_LIMIT}`");
                return None;
            }
        };
        match limit {
            Some(limit) => info!("redis: the server's `{QUERY_BUFFER_LIMIT}` is {limit} bytes"),
            None => info!("redis: the server did not give its `{QUERY_BUFFER_LIMIT}`"),
        }
        limit
    }

    /// Makes one attempt to write `pipeline`, a transaction of `count`
    /// updates.
    ///
    /// Redis replies to `EXEC` only after it runs the whole transaction, which
    /// can take longer than `timeout`, so the wait for the reply has no time
    /// limit. Each time there is no reply for `timeout`, a probe tells a busy
    /// Redis, for which the wait continues, from a Redis that answers on a new
    /// connection, which means that the connection of the attempt is lost.
    async fn write(&mut self, pipeline: &Pipeline, count: usize) -> Result<(), AttemptError> {
        let mut connection = self.take_connection().await?;
        let shutdown = self.shutdown.clone();
        let start = Instant::now();
        let result = {
            let exec = pipeline.exec_async(&mut connection);
            tokio::pin!(exec);
            loop {
                tokio::select! {
                    result = &mut exec => break result,
                    _ = shutdown.cancelled() => {
                        return Err(AttemptError::Shutdown { maybe_applied: true });
                    }
                    _ = tokio::time::sleep(self.timeout) => {}
                }
                let probe = tokio::select! {
                    probe = self.probe() => probe,
                    _ = shutdown.cancelled() => {
                        return Err(AttemptError::Shutdown { maybe_applied: true });
                    }
                };
                match probe {
                    Some(new_connection) => {
                        // The reply can have arrived while the probe ran.
                        if let Ok(result) =
                            tokio::time::timeout(LATE_REPLY_GRACE, &mut exec).await
                        {
                            break result;
                        }
                        // The retry uses the new connection.
                        self.connection = Some((new_connection, Instant::now()));
                        return Err(AttemptError::Failed {
                            error: RedisError::from(io::Error::new(
                                io::ErrorKind::ConnectionAborted,
                                format!(
                                    "no reply for {:?}, but Redis answers on a new connection, so the connection is lost",
                                    start.elapsed()
                                ),
                            )),
                            maybe_applied: true,
                        });
                    }
                    None => self.report_health(Some(&format!(
                        "waiting {:?} for Redis to reply to a transaction of {count} updates; Redis is busy or cannot be reached",
                        start.elapsed()
                    ))),
                }
            }
        };
        match result {
            Ok(()) => {
                self.connection = Some((connection, Instant::now()));
                Ok(())
            }
            // A server error, such as `EXECABORT` after Redis rejected an
            // update, means that Redis applied nothing. After an error of the
            // connection, Redis may have applied the transaction.
            Err(error) => {
                let maybe_applied = error.code().is_none();
                Err(AttemptError::Failed {
                    error,
                    maybe_applied,
                })
            }
        }
    }

    /// Makes one attempt of `operation`.
    async fn attempt(&mut self, operation: &Operation<'_>) -> Result<(), AttemptError> {
        match operation {
            Operation::Connect => {
                let connection = self.take_connection().await?;
                self.connection = Some((connection, Instant::now()));
                Ok(())
            }
            Operation::Write {
                pipeline, count, ..
            } => self.write(pipeline, *count).await,
        }
    }

    /// Returns the error message if `error` shows that Redis closed the
    /// connection because the transaction of `operation` is larger than the
    /// server's [`QUERY_BUFFER_LIMIT`]. Each retry would fail the same way.
    ///
    /// A server older than Redis 7.4 runs such a transaction, so the endpoint
    /// does not reject a transaction before it sends it.
    fn too_large(&self, operation: &Operation<'_>, error: &RedisError) -> Option<String> {
        let Operation::Write { count, bytes, .. } = operation else {
            return None;
        };
        let limit = self.query_buffer_limit?;
        (error.is_connection_dropped() && *bytes > limit).then(|| {
            format!(
                "redis: failed to write a transaction of {count} updates: the transaction needs {bytes} bytes of the Redis query buffer, more than the server's `{QUERY_BUFFER_LIMIT}` of {limit} bytes, so Redis closed the connection before it ran the transaction; the {count} updates are lost, and a retry would fail the same way. Raise `{QUERY_BUFFER_LIMIT}` on the Redis server. Error: {error}"
            )
        })
    }

    /// Returns a note for `error`, if Redis may have closed the connection
    /// because the transaction of `operation` is too large, and the endpoint
    /// does not know the server's [`QUERY_BUFFER_LIMIT`].
    fn size_note(&self, operation: &Operation<'_>, error: &RedisError) -> String {
        match operation {
            Operation::Write { bytes, .. }
                if self.query_buffer_limit.is_none()
                    && error.is_connection_dropped()
                    && *bytes > MIN_QUERY_BUFFER_LIMIT =>
            {
                format!(
                    ". The transaction needs {bytes} bytes of the Redis query buffer. Redis 7.4 and later close the connection of a transaction that is larger than the server's `{QUERY_BUFFER_LIMIT}` (1 GiB by default), and then each retry fails the same way. If this is the cause, raise `{QUERY_BUFFER_LIMIT}` on the Redis server"
                )
            }
            _ => String::new(),
        }
    }

    /// Runs `operation` until it succeeds. Retries an error that a retry can
    /// fix, at most `max_retries` times, and waits longer before each retry.
    async fn with_retries(&mut self, operation: Operation<'_>) -> AnyResult<()> {
        let what = operation.describe();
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

            if let Some(message) = self.too_large(&operation, &error) {
                self.report_health(Some(&message));
                bail!(message);
            }
            let note = self.size_note(&operation, &error);
            if !is_retryable(&error) {
                let message = format!(
                    "redis: failed to {what} with an error that a retry cannot fix{}: {error}",
                    operation.consequence(maybe_applied)
                );
                self.report_health(Some(&message));
                bail!(message);
            }
            if self
                .max_retries
                .is_some_and(|max_retries| retries >= max_retries)
            {
                let message = format!(
                    "redis: failed to {what} after {retries} retries{}. Make sure that the Redis server is available, or increase `max_retries`. Last error: {error}{note}",
                    operation.consequence(maybe_applied)
                );
                self.report_health(Some(&message));
                bail!(message);
            }

            retries += 1;
            let delay = retry_delay(retries);
            let of_limit = self
                .max_retries
                .map_or_else(String::new, |max| format!(" of {max}"));
            let message = format!(
                "redis: failed to {what}: {error}; retry {retries}{of_limit} in {delay:?}{note}"
            );
            if retries == 1 {
                info!("{message}");
            } else {
                warn!("{message}");
                self.report_health(Some(&message));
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
    /// [`HEALTH_CHECK_INTERVAL`] whether Redis answers a `PING`, and reports
    /// healthy if it does.
    async fn check_health(&mut self) {
        if !self.unhealthy
            || self
                .last_health_check
                .is_some_and(|last| last.elapsed() < HEALTH_CHECK_INTERVAL)
        {
            return;
        }
        self.last_health_check = Some(Instant::now());
        let Ok(mut connection) = self.take_connection().await else {
            return;
        };
        let shutdown = self.shutdown.clone();
        let answered = tokio::select! {
            answered = self.ping(&mut connection) => answered,
            _ = shutdown.cancelled() => false,
        };
        if answered {
            self.connection = Some((connection, Instant::now()));
            self.report_health(None);
        }
    }

    /// Reports `failure` as unhealthy, or `None` as healthy. Does not report
    /// healthy again if it is already the last report.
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
    // Redis rejects writes while it is out of memory, until evictions or
    // expired keys free memory.
    if error.code() == Some("OOM") {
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

/// The size of a command with the arguments `args` in a queued transaction,
/// as Redis counts it against [`QUERY_BUFFER_LIMIT`].
fn queued_bytes(args: &[&[u8]]) -> u64 {
    args.iter()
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
        self.query_buffer_limit = TOKIO.block_on(self.read_query_buffer_limit());
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    // Creates a [`redis::Pipeline`] that is atomic, so that every batch is
    // committed as a transaction.
    fn batch_start(
        &mut self,
        _step: feldera_adapterlib::transport::Step,
        _batch_type: OutputBatchType,
    ) -> AnyResult<()> {
        let mut pipeline = Pipeline::new();
        pipeline.atomic();
        self.pipeline = Some(pipeline);
        self.deletes.clear();
        self.transaction_bytes = 0;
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

        let pipeline = self.pipeline.as_mut().ok_or_else(|| {
            ConnectorDiagnostic::fixed(
                "redis: trying to push data before pipeline is initialized: unreachable",
            )
        })?;

        // The encoder sends each update of a row as the deletion of the old
        // row and the insertion of the new row, so a batch often deletes a
        // key and then sets it. In one transaction, the `SET` alone gives the
        // same result, so a `SET` cancels a `DEL` of its key that comes
        // before it. A `DEL` that no `SET` follows goes at the end of the
        // transaction, after every `SET`, so that it still deletes the key.
        if let Some(val) = val {
            if !self.deletes.is_empty() {
                self.deletes.remove(key);
            }
            pipeline.set(key, val);
            self.transaction_bytes += queued_bytes(&[b"SET", key, val]);
        } else {
            self.deletes.insert(key.to_vec());
        }

        Ok(())
    }

    // Executes the transaction, and retries it after an error that a retry
    // can fix.
    fn batch_end(&mut self) -> AnyResult<()> {
        let _guard = self.span();

        let mut pipeline = self.pipeline.take().ok_or_else(|| {
            ConnectorDiagnostic::fixed("redis: batch_end called before batch_start: unreachable")
        })?;

        for key in take(&mut self.deletes) {
            self.transaction_bytes += queued_bytes(&[b"DEL", &key]);
            pipeline.del(key.as_slice());
        }

        let count = pipeline.cmd_iter().count();
        if count == 0 {
            TOKIO.block_on(self.check_health());
            return Ok(());
        }

        let result = TOKIO.block_on(self.with_retries(Operation::Write {
            pipeline: &pipeline,
            count,
            bytes: self.transaction_bytes,
        }));
        result.map_err(|e| ConnectorDiagnostic::from_anyhow(e, &self.redactor).into())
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
