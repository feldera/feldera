//! Retry tests of the Redis output endpoint against a fake server, so that
//! they do not need a Redis server and can make the connection fail on
//! purpose.

use super::output::{RedisOutputEndpoint, retry_delay};
use crate::test::log_capture::Log;
use crate::{OutputEndpoint, OutputEndpointCallbacks};
use anyhow::{Error as AnyError, Result as AnyResult};
use feldera_adapterlib::metrics::ConnectorMetrics;
use feldera_adapterlib::transport::OutputBatchType;
use feldera_types::adapter_stats::{ConnectorHealth, ConnectorHealthStatus};
use feldera_types::duration::ConfigDuration;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::size::ConfigSize;
use feldera_types::transport::redis::RedisOutputConfig;
use std::collections::HashSet;
use std::io::{BufRead, BufReader, Write};
use std::mem::take;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

/// What the fake server does. A field that counts connections applies to the
/// connections numbered from 1 up to its value.
#[derive(Clone, Copy, Default)]
struct Behavior {
    /// Closes the connection as soon as it is accepted.
    close_on_accept: usize,
    /// Closes the connection when a transaction starts, as a server or a
    /// network device does when it drops a connection.
    drop_at_multi: usize,
    /// Replies `-READONLY` to each `SET`, as a replica does after a failover.
    read_only: usize,
    /// Replies to each `SET` with an error that ends when the state of the
    /// server changes.
    refuse_set: Option<(usize, &'static str)>,
    /// Applies the transaction but never replies to it, as when the reply is
    /// lost.
    silent: usize,
    /// Accepts this many connections at most, and then refuses connections.
    max_connections: Option<usize>,
    /// Replies to `EXEC` with an error.
    reject_exec: bool,
    /// Replies with an error to `EXEC` number this and later ones. The server
    /// counts the `EXEC`s of all connections, from 1.
    reject_exec_from: Option<usize>,
    /// Closes the connection when `EXEC` number this arrives, and discards the
    /// transaction.
    drop_at_exec: Option<usize>,
    /// Replies to `AUTH` with a wrong-password error.
    reject_auth: bool,
    /// How long `EXEC` keeps the server busy. A slow `EXEC` sends its reply
    /// in two parts with a pause between them.
    exec_time: Duration,
    /// `EXEC` keeps the server busy and never replies.
    stall: bool,
    /// Closes the connection when the commands queued in a transaction are
    /// larger than this, as Redis 7.4 and later do for
    /// `client-query-buffer-limit`.
    query_buffer_limit: Option<usize>,
    /// The answer to `CONFIG GET client-query-buffer-limit` until a test
    /// changes [`ServerState::config_limit`]. Without it, the server refuses
    /// `CONFIG`, as for a user that may not run it.
    config_limit: Option<usize>,
    /// The Redis version in the answer to `INFO server`, or 7.4.0.
    version: Option<&'static str>,
    /// Refuses `PING`, as for a user that may not run it.
    reject_ping: bool,
    /// How long the server takes to receive a `SET`. It serves other
    /// connections in that time.
    receive_time: Duration,
    /// Closes the connection after it was idle for 50 ms, as the `timeout`
    /// setting of Redis does.
    close_idle: usize,
    /// Receives the `EXEC` of these connections 500 ms late, as when the
    /// network delays it. If the connection is killed in that time, the server
    /// never receives it.
    late: usize,
}

#[derive(Default)]
struct ServerState {
    connections: usize,
    config_limit: Option<usize>,
    /// The connections that `CLIENT KILL` closed.
    killed: HashSet<usize>,
    /// `EXEC` commands received.
    transactions: usize,
    /// Key and value of each `SET` in an applied transaction, in order.
    committed: Vec<(String, String)>,
    /// The commands of each applied transaction, in order, as `SET key value`
    /// or `DEL key`.
    applied: Vec<Vec<String>>,
}

/// A server that speaks enough of the Redis protocol for the endpoint.
struct FakeRedis {
    addr: SocketAddr,
    state: Arc<Mutex<ServerState>>,
}

impl FakeRedis {
    fn start(behavior: Behavior) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(ServerState {
            config_limit: behavior.config_limit,
            ..Default::default()
        }));
        // Like Redis, the server runs one command at a time.
        let busy = Arc::new(Mutex::new(()));
        let server_state = state.clone();
        // The thread ends with the test process, or when the server refuses
        // more connections.
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let number = {
                    let mut state = server_state.lock().unwrap();
                    state.connections += 1;
                    state.connections
                };
                if number > behavior.close_on_accept {
                    let state = server_state.clone();
                    let busy = busy.clone();
                    thread::spawn(move || serve(stream, number, behavior, state, busy));
                }
                if behavior
                    .max_connections
                    .is_some_and(|max_connections| number >= max_connections)
                {
                    return;
                }
            }
        });
        Self { addr, state }
    }

    fn url(&self) -> String {
        format!("redis://{}/0", self.addr)
    }

    fn connections(&self) -> usize {
        self.state.lock().unwrap().connections
    }

    fn killed(&self) -> usize {
        self.state.lock().unwrap().killed.len()
    }

    /// Changes `client-query-buffer-limit`, as `CONFIG SET` does.
    fn set_config_limit(&self, limit: usize) {
        self.state.lock().unwrap().config_limit = Some(limit);
    }

    fn transactions(&self) -> usize {
        self.state.lock().unwrap().transactions
    }

    fn committed(&self) -> Vec<(String, String)> {
        self.state.lock().unwrap().committed.clone()
    }

    fn applied(&self) -> Vec<Vec<String>> {
        self.state.lock().unwrap().applied.clone()
    }
}

/// Reads one command, an array of bulk strings. Returns `None` at the end of
/// the connection.
fn read_command(reader: &mut impl BufRead) -> Option<Vec<Vec<u8>>> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let count: usize = line.trim_end().strip_prefix('*')?.parse().ok()?;
    (0..count)
        .map(|_| {
            line.clear();
            reader.read_line(&mut line).ok()?;
            let len: usize = line.trim_end().strip_prefix('$')?.parse().ok()?;
            let mut arg = vec![0; len + 2];
            reader.read_exact(&mut arg).ok()?;
            arg.truncate(len);
            Some(arg)
        })
        .collect()
}

/// The client address in the reply to `CLIENT INFO`.
fn client_addr(number: usize) -> String {
    format!("127.0.0.1:{}", 50_000 + number)
}

/// Serves connection number `number` (from 1).
fn serve(
    stream: TcpStream,
    number: usize,
    behavior: Behavior,
    state: Arc<Mutex<ServerState>>,
    busy: Arc<Mutex<()>>,
) {
    let applies = |connections: usize| number <= connections;
    let text = |arg: &[u8]| String::from_utf8(arg.to_vec()).unwrap();
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut writer = stream;
    let mut queued = Vec::new();
    // The queued `SET` and `DEL` commands, as text.
    let mut transaction = Vec::new();
    // The size of the queued commands, as Redis counts it: each argument and
    // a pointer to it.
    let mut queued_bytes = 0;
    let mut rejected = false;
    if applies(behavior.close_idle) {
        writer
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
    }
    while let Some(command) = read_command(&mut reader) {
        if command[0].eq_ignore_ascii_case(b"SET") {
            thread::sleep(behavior.receive_time);
        }
        if command[0].eq_ignore_ascii_case(b"EXEC") && applies(behavior.late) {
            thread::sleep(Duration::from_millis(500));
        }
        if state.lock().unwrap().killed.contains(&number) {
            return;
        }
        let _busy = busy.lock().unwrap();
        let mut exec_number = 0;
        if command[0].eq_ignore_ascii_case(b"EXEC") {
            let mut state = state.lock().unwrap();
            state.transactions += 1;
            exec_number = state.transactions;
            if behavior.drop_at_exec == Some(exec_number) {
                return;
            }
        }
        if command[0].eq_ignore_ascii_case(b"SET") || command[0].eq_ignore_ascii_case(b"DEL") {
            queued_bytes += command.iter().map(|arg| arg.len() + 8).sum::<usize>();
            if behavior
                .query_buffer_limit
                .is_some_and(|limit| queued_bytes > limit)
            {
                // Close the connection and discard the transaction.
                return;
            }
        }
        let reply = match command[0].to_ascii_uppercase().as_slice() {
            b"INFO" => {
                let version = behavior.version.unwrap_or("7.4.0");
                let info = format!("# Server\r\nredis_version:{version}\r\n");
                format!("${}\r\n{info}\r\n", info.len())
            }
            b"CLIENT" if command[1].eq_ignore_ascii_case(b"INFO") => {
                let info = format!("id={number} addr={} name=\n", client_addr(number));
                format!("${}\r\n{info}\r\n", info.len())
            }
            // CLIENT KILL ID <id> ADDR <addr>
            b"CLIENT" if command[1].eq_ignore_ascii_case(b"KILL") => {
                let id = text(&command[3]).parse().unwrap();
                assert_eq!(text(&command[5]), client_addr(id));
                state.lock().unwrap().killed.insert(id);
                ":1\r\n".to_string()
            }
            b"PING" if behavior.reject_ping => {
                "-NOPERM this user has no permissions to run the 'ping' command\r\n".to_string()
            }
            b"CONFIG" => match state.lock().unwrap().config_limit {
                Some(limit) => {
                    let limit = limit.to_string();
                    format!(
                        "*2\r\n$25\r\nclient-query-buffer-limit\r\n${}\r\n{limit}\r\n",
                        limit.len()
                    )
                }
                None => "-NOPERM this user has no permissions to run the 'config|get' command\r\n"
                    .to_string(),
            },
            b"AUTH" if behavior.reject_auth => {
                "-WRONGPASS invalid username-password pair or user is disabled.\r\n".to_string()
            }
            // Close the connection with the transaction unread.
            b"MULTI" if applies(behavior.drop_at_multi) => return,
            b"SET" if applies(behavior.read_only) => {
                rejected = true;
                "-READONLY You can't write against a read only replica.\r\n".to_string()
            }
            b"SET" if behavior.refuse_set.is_some_and(|(n, _)| applies(n)) => {
                rejected = true;
                format!("-{}\r\n", behavior.refuse_set.unwrap().1)
            }
            b"SET" => {
                queued.push((text(&command[1]), text(&command[2])));
                transaction.push(format!("SET {} {}", text(&command[1]), text(&command[2])));
                "+QUEUED\r\n".to_string()
            }
            b"DEL" => {
                transaction.push(format!("DEL {}", text(&command[1])));
                "+QUEUED\r\n".to_string()
            }
            b"EXEC" if rejected => {
                queued.clear();
                transaction.clear();
                "-EXECABORT Transaction discarded because of previous errors.\r\n".to_string()
            }
            b"EXEC"
                if behavior.reject_exec
                    || behavior
                        .reject_exec_from
                        .is_some_and(|from| exec_number >= from) =>
            {
                queued.clear();
                transaction.clear();
                "-ERR rejected by the test\r\n".to_string()
            }
            b"EXEC" => {
                if behavior.stall {
                    // Keep the server busy until the test process ends.
                    loop {
                        thread::sleep(Duration::from_secs(1));
                    }
                }
                thread::sleep(behavior.exec_time);
                queued_bytes = 0;
                // `SET` replies `OK`, and `DEL` the number of keys it deleted.
                let replies: String = transaction
                    .iter()
                    .map(|command| {
                        if command.starts_with("DEL") {
                            ":1\r\n"
                        } else {
                            "+OK\r\n"
                        }
                    })
                    .collect();
                let reply = format!("*{}\r\n{replies}", transaction.len());
                {
                    let mut state = state.lock().unwrap();
                    state.committed.append(&mut queued);
                    state.applied.push(take(&mut transaction));
                }
                if applies(behavior.silent) {
                    continue;
                }
                if behavior.exec_time.is_zero() {
                    reply
                } else {
                    // The client must continue a reply that it read in part.
                    let (first, second) = reply.split_at(reply.len() / 2);
                    if writer.write_all(first.as_bytes()).is_err() {
                        return;
                    }
                    thread::sleep(Duration::from_millis(300));
                    second.to_string()
                }
            }
            b"PING" => "+PONG\r\n".to_string(),
            // The connection setup: `CLIENT SETINFO`, and `AUTH` or `SELECT`
            // if configured.
            _ => "+OK\r\n".to_string(),
        };
        if writer.write_all(reply.as_bytes()).is_err() {
            return;
        }
    }
}

#[derive(Default)]
struct RecordingCallbacks {
    health: Mutex<Vec<ConnectorHealth>>,
}

impl RecordingCallbacks {
    /// Whether each health report was unhealthy, in order.
    fn unhealthy_reports(&self) -> Vec<bool> {
        self.health
            .lock()
            .unwrap()
            .iter()
            .map(|health| matches!(health.status, ConnectorHealthStatus::Unhealthy))
            .collect()
    }
}

impl OutputEndpointCallbacks for RecordingCallbacks {
    fn error(&self, _fatal: bool, _error: AnyError, _tag: Option<&'static str>) {}

    fn update_connector_health(&self, health: ConnectorHealth) {
        self.health.lock().unwrap().push(health);
    }

    fn set_custom_metrics(&self, _metrics: Arc<dyn ConnectorMetrics>) {}
}

/// The configuration of an endpoint for `url`.
fn test_config(url: String, max_retries: Option<u32>, timeout: Duration) -> RedisOutputConfig {
    RedisOutputConfig {
        connection_string: url,
        key_separator: ":".to_string(),
        max_retries,
        tls: Default::default(),
        timeout: Some(ConfigDuration::from_millis(timeout.as_millis() as u64)),
        max_transaction_size: None,
    }
}

/// Returns an endpoint for `url` that is not connected yet.
fn new_endpoint(
    url: String,
    max_retries: Option<u32>,
    timeout: Duration,
    shutdown: CancellationToken,
) -> RedisOutputEndpoint {
    RedisOutputEndpoint::new(
        test_config(url, max_retries, timeout),
        "redis-test",
        shutdown,
        Arc::new(SecretRedactor::new()),
    )
    .unwrap()
}

/// Returns an endpoint for `server`, connected, with a time limit of
/// `timeout`.
fn endpoint_with_timeout(
    server: &FakeRedis,
    max_retries: Option<u32>,
    timeout: Duration,
    shutdown: CancellationToken,
) -> (RedisOutputEndpoint, Arc<RecordingCallbacks>) {
    let mut endpoint = new_endpoint(server.url(), max_retries, timeout, shutdown);
    let callbacks = Arc::new(RecordingCallbacks::default());
    endpoint.connect(callbacks.clone()).unwrap();
    (endpoint, callbacks)
}

/// Returns an endpoint for `server`, connected, with a time limit that the
/// test does not reach.
fn endpoint(
    server: &FakeRedis,
    max_retries: Option<u32>,
    shutdown: CancellationToken,
) -> (RedisOutputEndpoint, Arc<RecordingCallbacks>) {
    endpoint_with_timeout(server, max_retries, Duration::from_secs(5), shutdown)
}

/// Writes a batch that sets `key` to `value`.
fn write_batch(endpoint: &mut RedisOutputEndpoint, key: &str, value: &str) -> AnyResult<()> {
    endpoint.batch_start(0, OutputBatchType::Delta)?;
    endpoint.push_key(Some(key.as_bytes()), Some(value.as_bytes()), &[])?;
    endpoint.batch_end()
}

/// Writes a batch without updates.
fn write_empty_batch(endpoint: &mut RedisOutputEndpoint) -> AnyResult<()> {
    endpoint.batch_start(0, OutputBatchType::Delta)?;
    endpoint.batch_end()
}

fn pair(key: &str, value: &str) -> (String, String) {
    (key.to_string(), value.to_string())
}

/// The server drops the connection that the endpoint holds. One immediate
/// retry on a new connection writes the batch, and the endpoint stays
/// healthy.
#[test]
fn retries_on_a_new_connection_after_a_drop() {
    let server = FakeRedis::start(Behavior {
        drop_at_multi: 1,
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    write_batch(&mut endpoint, "k", "v").unwrap();
    write_batch(&mut endpoint, "k2", "v2").unwrap();

    assert_eq!(server.committed(), vec![pair("k", "v"), pair("k2", "v2")]);
    // The second batch uses the connection of the retry.
    assert_eq!(server.connections(), 2);
    assert_eq!(callbacks.unhealthy_reports(), Vec::<bool>::new());
}

/// Retries that fail make the endpoint unhealthy. The next success makes it
/// healthy again.
#[test]
fn reports_unhealthy_while_retries_fail() {
    let server = FakeRedis::start(Behavior {
        drop_at_multi: 3,
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    write_batch(&mut endpoint, "k", "v").unwrap();

    assert_eq!(server.committed(), vec![pair("k", "v")]);
    assert_eq!(server.connections(), 4);
    // Retry 1 fails, then retry 2 fails, then retry 3 succeeds.
    assert_eq!(callbacks.unhealthy_reports(), vec![true, true, false]);
}

#[test]
fn gives_up_after_max_retries() {
    let server = FakeRedis::start(Behavior {
        drop_at_multi: usize::MAX,
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint(&server, Some(2), CancellationToken::new());

    let error = write_batch(&mut endpoint, "k", "v")
        .unwrap_err()
        .to_string();

    assert!(error.contains("after 2 retries"), "{error}");
    assert_eq!(server.committed(), vec![]);
    // The first attempt and 2 retries.
    assert_eq!(server.connections(), 3);
    assert_eq!(callbacks.unhealthy_reports().last(), Some(&true));
}

#[test]
fn does_not_retry_when_max_retries_is_0() {
    let server = FakeRedis::start(Behavior {
        drop_at_multi: 1,
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(0), CancellationToken::new());

    let error = write_batch(&mut endpoint, "k", "v")
        .unwrap_err()
        .to_string();

    assert!(error.contains("after 0 retries"), "{error}");
    assert_eq!(server.connections(), 1);
}

#[test]
fn does_not_retry_an_error_that_a_retry_cannot_fix() {
    let server = FakeRedis::start(Behavior {
        reject_exec: true,
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    let error = write_batch(&mut endpoint, "k", "v")
        .unwrap_err()
        .to_string();

    assert!(error.contains("a retry cannot fix"), "{error}");
    assert!(error.contains("the 1 updates are lost"), "{error}");
    assert_eq!(server.connections(), 1);
    assert_eq!(callbacks.unhealthy_reports(), vec![true]);
}

/// After a failover, the held connection reaches a replica, which rejects
/// writes. A new connection reaches the primary.
#[test]
fn retries_after_a_failover_to_a_replica() {
    let server = FakeRedis::start(Behavior {
        read_only: 1,
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    write_batch(&mut endpoint, "k", "v").unwrap();

    assert_eq!(server.committed(), vec![pair("k", "v")]);
    assert_eq!(server.connections(), 2);
}

/// Redis rejects writes for a while when it is out of memory, has too few
/// replicas after a failover, cannot write its snapshot, or runs a script.
#[test]
fn retries_an_error_that_ends_by_itself() {
    for error in [
        "OOM command not allowed when used memory > 'maxmemory'.",
        "NOREPLICAS Not enough good replicas to write.",
        "MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk.",
        "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.",
    ] {
        let server = FakeRedis::start(Behavior {
            refuse_set: Some((1, error)),
            ..Default::default()
        });
        let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());

        write_batch(&mut endpoint, "k", "v").unwrap();

        assert_eq!(server.committed(), vec![pair("k", "v")], "{error}");
        assert_eq!(server.connections(), 2, "{error}");
    }
}

/// Redis can quote a key in its error. The log has the text of the error only
/// at the `debug` level. The health of the connector has the full text.
#[test]
fn a_quoted_key_stays_out_of_the_log() {
    let server = FakeRedis::start(Behavior {
        refuse_set: Some((2, "MISCONF cannot write the key customer-42")),
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint(&server, Some(10), CancellationToken::new());
    endpoint.set_retry_delay(|_| Duration::ZERO);
    let log = Log::default();
    let _guard = log.set_default();

    // The first retry logs at `info`, the second at `warn`.
    write_batch(&mut endpoint, "k", "v").unwrap();

    let (info, debug) = (log.info_and_above(), log.debug());
    assert_eq!(info.matches("the error MISCONF").count(), 2, "{info}");
    assert!(!info.contains("customer-42"), "{info}");
    assert!(debug.contains("customer-42"), "{debug}");
    let health = callbacks.health.lock().unwrap();
    let description = health[0].description.as_deref().unwrap();
    assert!(description.contains("customer-42"), "{description}");
}

/// The smallest `client-query-buffer-limit` that Redis permits.
const LIMIT: usize = 1024 * 1024;

/// Redis 7.4 and later close the connection of a transaction that is larger
/// than `client-query-buffer-limit`. Each retry would fail the same way, so
/// the endpoint does not retry, and says why.
#[test]
fn does_not_retry_a_transaction_over_the_query_buffer_limit() {
    let server = FakeRedis::start(Behavior {
        query_buffer_limit: Some(LIMIT),
        config_limit: Some(LIMIT),
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    let error = write_batch(&mut endpoint, "k", &"v".repeat(LIMIT))
        .unwrap_err()
        .to_string();

    assert!(
        error.contains(
            "needs 1048604 bytes of the Redis query buffer, more than the server's `client-query-buffer-limit` of 1048576 bytes"
        ),
        "{error}"
    );
    assert!(error.contains("the 1 updates are lost"), "{error}");
    assert_eq!(callbacks.unhealthy_reports(), vec![true]);

    // A smaller batch gets through on the connection that read the limit.
    write_batch(&mut endpoint, "k2", "v2").unwrap();
    assert_eq!(server.committed(), vec![pair("k2", "v2")]);
    assert_eq!(server.connections(), 2);
}

/// Redis before 7.4 runs a transaction of any size, so a lost connection has
/// another cause, and a retry can succeed.
#[test]
fn retries_a_transaction_over_the_limit_on_a_server_that_runs_it() {
    let server = FakeRedis::start(Behavior {
        drop_at_multi: 1,
        config_limit: Some(LIMIT),
        version: Some("7.2.5"),
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    write_batch(&mut endpoint, "k", &"v".repeat(LIMIT)).unwrap();

    assert_eq!(server.committed().len(), 1);
}

/// An operator can raise the limit while the pipeline runs.
#[test]
fn uses_the_limit_that_the_server_has_now() {
    let server = FakeRedis::start(Behavior {
        drop_at_multi: 1,
        config_limit: Some(LIMIT),
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());
    server.set_config_limit(2 * LIMIT);

    write_batch(&mut endpoint, "k", &"v".repeat(LIMIT)).unwrap();

    assert_eq!(server.committed().len(), 1);
}

/// If the server does not tell its limit, the endpoint cannot tell a
/// transaction that is too large from a lost connection. It retries, and its
/// error gives the size of the transaction and the likely cause.
#[test]
fn retries_and_gives_the_size_when_the_limit_is_unknown() {
    let server = FakeRedis::start(Behavior {
        query_buffer_limit: Some(LIMIT),
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(1), CancellationToken::new());

    let error = write_batch(&mut endpoint, "k", &"v".repeat(LIMIT))
        .unwrap_err()
        .to_string();

    assert!(error.contains("after 1 retries"), "{error}");
    // `SET`, the key, and the value, each with 8 bytes for its pointer.
    assert!(
        error.contains("needs 1048604 bytes of the Redis query buffer"),
        "{error}"
    );
    assert!(
        error.contains("raise `client-query-buffer-limit`"),
        "{error}"
    );
}

/// Writes a batch of `count` updates.
fn write_updates(endpoint: &mut RedisOutputEndpoint, count: usize) -> AnyResult<()> {
    endpoint.batch_start(0, OutputBatchType::Delta)?;
    for i in 0..count {
        endpoint.push_key(Some(format!("k{i}").as_bytes()), Some(b"v"), &[])?;
    }
    endpoint.batch_end()
}

/// A large batch can take longer than the time limit to send. Redis answers
/// other clients in that time, but the connection works, so the endpoint does
/// not send the batch again.
#[test]
fn a_slow_transfer_is_not_a_lost_connection() {
    let server = FakeRedis::start(Behavior {
        receive_time: Duration::from_millis(100),
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint_with_timeout(
        &server,
        Some(1),
        Duration::from_millis(500),
        CancellationToken::new(),
    );
    // One update in each part.
    endpoint.set_part_bytes(1);

    write_updates(&mut endpoint, 10).unwrap();

    // One transaction, on the first connection.
    assert_eq!(server.committed().len(), 10);
    assert_eq!(server.transactions(), 1);
    assert_eq!(server.connections(), 1);
    assert_eq!(callbacks.unhealthy_reports(), Vec::<bool>::new());
}

/// Redis rejects an update in one part of a transaction. The endpoint writes
/// the whole transaction again, and Redis applies it once.
#[test]
fn retries_a_transaction_of_many_parts() {
    let server = FakeRedis::start(Behavior {
        read_only: 1,
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(1), CancellationToken::new());
    endpoint.set_part_bytes(1);

    write_updates(&mut endpoint, 3).unwrap();

    assert_eq!(server.committed().len(), 3);
    assert_eq!(server.transactions(), 1);
    assert_eq!(server.connections(), 2);
}

/// The write buffer of a connection keeps the size of the largest message, so
/// the endpoint does not hold the connection after a very large value.
#[test]
fn replaces_the_connection_after_a_very_large_value() {
    let server = FakeRedis::start(Behavior::default());
    let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());
    endpoint.set_part_bytes(100);

    // Many parts of a normal size.
    write_updates(&mut endpoint, 100).unwrap();
    write_batch(&mut endpoint, "k", "v").unwrap();
    assert_eq!(server.connections(), 1);

    write_batch(&mut endpoint, "k", &"v".repeat(1000)).unwrap();
    write_batch(&mut endpoint, "k", "v").unwrap();
    assert_eq!(server.connections(), 2);
}

/// A token that stops the pipeline after 10 s, so that a test of a wait that
/// must end fails and does not hang.
fn stop_after_10s() -> CancellationToken {
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    thread::spawn(move || {
        thread::sleep(Duration::from_secs(10));
        token.cancel();
    });
    shutdown
}

/// A Redis that refuses the `PING` of the probe is not busy.
#[test]
fn retries_when_the_reply_is_lost_and_ping_is_refused() {
    let server = FakeRedis::start(Behavior {
        silent: 1,
        reject_ping: true,
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint_with_timeout(
        &server,
        Some(10),
        Duration::from_millis(300),
        stop_after_10s(),
    );

    write_batch(&mut endpoint, "k", "v").unwrap();

    assert_eq!(server.committed(), vec![pair("k", "v"), pair("k", "v")]);
}

/// A Redis that refuses the connection of the probe is not busy, so
/// `max_retries` applies.
#[test]
fn gives_up_when_the_reply_is_lost_and_redis_is_gone() {
    let server = FakeRedis::start(Behavior {
        silent: 1,
        max_connections: Some(1),
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint_with_timeout(
        &server,
        Some(2),
        Duration::from_millis(300),
        stop_after_10s(),
    );

    let error = write_batch(&mut endpoint, "k", "v")
        .unwrap_err()
        .to_string();

    assert!(error.contains("after 2 retries"), "{error}");
    assert!(error.contains("may have applied"), "{error}");
}

/// The network delays the first attempt until after the next batch. The
/// endpoint closed its connection on the server, so Redis does not run it and
/// keeps the newer value.
#[test]
fn a_late_attempt_does_not_undo_a_later_batch() {
    let server = FakeRedis::start(Behavior {
        late: 1,
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint_with_timeout(
        &server,
        Some(10),
        Duration::from_millis(200),
        CancellationToken::new(),
    );

    write_batch(&mut endpoint, "k", "v1").unwrap();
    write_batch(&mut endpoint, "k", "v2").unwrap();
    // Longer than the delay.
    thread::sleep(Duration::from_millis(700));

    assert_eq!(server.committed(), vec![pair("k", "v1"), pair("k", "v2")]);
    assert_eq!(server.killed(), 1);
}

/// Without retries, the endpoint still replaces a connection that the server
/// closed between two batches.
#[test]
fn replaces_a_closed_connection_without_retries() {
    let server = FakeRedis::start(Behavior {
        close_idle: 1,
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(0), CancellationToken::new());
    thread::sleep(Duration::from_millis(200));

    write_batch(&mut endpoint, "k", "v").unwrap();

    assert_eq!(server.committed(), vec![pair("k", "v")]);
    assert_eq!(server.connections(), 2);
}

/// Redis can start at the same time as the pipeline.
#[test]
fn retries_the_first_connection() {
    let server = FakeRedis::start(Behavior {
        close_on_accept: 2,
        ..Default::default()
    });
    let mut endpoint = new_endpoint(
        server.url(),
        Some(10),
        Duration::from_secs(5),
        CancellationToken::new(),
    );

    endpoint
        .connect(Arc::new(RecordingCallbacks::default()))
        .unwrap();
    write_batch(&mut endpoint, "k", "v").unwrap();

    assert_eq!(server.committed(), vec![pair("k", "v")]);
    assert_eq!(server.connections(), 3);
}

/// The health of a connector is not visible while the pipeline starts, so the
/// endpoint gives up the first connection also with no limit on the retries.
#[test]
fn gives_up_the_first_connection_without_a_retry_limit() {
    let server = FakeRedis::start(Behavior {
        close_on_accept: usize::MAX,
        ..Default::default()
    });
    let mut endpoint = new_endpoint(
        server.url(),
        None,
        Duration::from_secs(5),
        CancellationToken::new(),
    );
    // Only retries without an end reach 50.
    endpoint.set_retry_delay(|retry| {
        assert!(retry < 50, "no limit");
        Duration::ZERO
    });

    let error = endpoint
        .connect(Arc::new(RecordingCallbacks::default()))
        .unwrap_err()
        .to_string();

    assert!(error.contains("after 10 retries"), "{error}");
    assert!(!error.contains("increase `max_retries`"), "{error}");
    assert_eq!(server.connections(), 11);
}

/// A wrong password stays wrong, so the endpoint does not retry it.
#[test]
fn does_not_retry_a_wrong_password() {
    let server = FakeRedis::start(Behavior {
        reject_auth: true,
        ..Default::default()
    });
    let mut endpoint = new_endpoint(
        format!("redis://:wrong@{}/0", server.addr),
        Some(10),
        Duration::from_secs(5),
        CancellationToken::new(),
    );

    let error = endpoint
        .connect(Arc::new(RecordingCallbacks::default()))
        .unwrap_err()
        .to_string();

    assert!(error.contains("a retry cannot fix"), "{error}");
    assert_eq!(server.connections(), 1);
}

/// Redis replies to a large transaction only after it runs it, which can
/// take longer than the time limit. The endpoint waits for the reply, reads
/// it in parts, and does not send the transaction again.
#[test]
fn waits_for_a_slow_transaction_without_sending_it_again() {
    let server = FakeRedis::start(Behavior {
        exec_time: Duration::from_millis(1500),
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint_with_timeout(
        &server,
        Some(10),
        Duration::from_millis(300),
        CancellationToken::new(),
    );

    write_batch(&mut endpoint, "k", "v").unwrap();

    assert_eq!(server.committed(), vec![pair("k", "v")]);
    // Unhealthy while Redis is busy, then healthy.
    let reports = callbacks.unhealthy_reports();
    assert_eq!(reports.first(), Some(&true), "{reports:?}");
    assert_eq!(reports.last(), Some(&false), "{reports:?}");
}

/// The reply to the transaction is lost. Redis answers a `PING` on a new
/// connection, so the endpoint sends the transaction again on that
/// connection, without waiting for a time limit per retry.
#[test]
fn retries_on_the_probe_connection_when_the_reply_is_lost() {
    let server = FakeRedis::start(Behavior {
        silent: 1,
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint_with_timeout(
        &server,
        Some(10),
        Duration::from_millis(300),
        CancellationToken::new(),
    );

    write_batch(&mut endpoint, "k", "v").unwrap();

    // Redis applied the first attempt, and the retry applies it again.
    assert_eq!(server.committed(), vec![pair("k", "v"), pair("k", "v")]);
    assert_eq!(server.connections(), 2);
    assert_eq!(callbacks.unhealthy_reports(), Vec::<bool>::new());
}

/// A network device can drop an idle connection without notice, so the
/// endpoint replaces a connection that was idle before it uses it.
#[test]
fn replaces_an_idle_connection() {
    let server = FakeRedis::start(Behavior::default());
    let (mut endpoint, callbacks) = endpoint(&server, Some(10), CancellationToken::new());
    endpoint.set_idle_reconnect(Duration::from_millis(50));

    write_batch(&mut endpoint, "k", "v").unwrap();
    thread::sleep(Duration::from_millis(100));
    write_batch(&mut endpoint, "k2", "v2").unwrap();

    assert_eq!(server.committed(), vec![pair("k", "v"), pair("k2", "v2")]);
    assert_eq!(server.connections(), 2);
    assert_eq!(callbacks.unhealthy_reports(), Vec::<bool>::new());
}

#[test]
fn gives_up_when_reconnects_are_refused() {
    let server = FakeRedis::start(Behavior {
        drop_at_multi: 1,
        max_connections: Some(1),
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint(&server, Some(2), CancellationToken::new());

    let error = write_batch(&mut endpoint, "k", "v")
        .unwrap_err()
        .to_string();

    assert!(error.contains("after 2 retries"), "{error}");
    assert_eq!(server.connections(), 1);
    assert_eq!(callbacks.unhealthy_reports().last(), Some(&true));
}

/// After a lost batch, an empty batch checks the connection, and reports
/// healthy when Redis answers.
#[test]
fn an_empty_batch_reports_healthy_after_recovery() {
    let server = FakeRedis::start(Behavior {
        drop_at_multi: 2,
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint(&server, Some(1), CancellationToken::new());

    write_batch(&mut endpoint, "k", "v").unwrap_err();
    assert_eq!(callbacks.unhealthy_reports(), vec![true]);

    write_empty_batch(&mut endpoint).unwrap();

    assert_eq!(callbacks.unhealthy_reports(), vec![true, false]);
    assert_eq!(server.connections(), 3);
}

/// With no retry limit, only the shutdown of the pipeline ends the retries.
#[test]
fn shutdown_ends_unlimited_retries() {
    let server = FakeRedis::start(Behavior {
        drop_at_multi: usize::MAX,
        ..Default::default()
    });
    let shutdown = CancellationToken::new();
    let (mut endpoint, _callbacks) = endpoint(&server, None, shutdown.clone());

    let stopper = thread::spawn(move || {
        thread::sleep(Duration::from_millis(300));
        shutdown.cancel();
    });
    let start = Instant::now();
    let error = write_batch(&mut endpoint, "k", "v")
        .unwrap_err()
        .to_string();
    stopper.join().unwrap();

    assert!(error.contains("shutting down"), "{error}");
    // The retry that waits 0.5s ends at the next shutdown check.
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
}

/// A wait for the reply of a busy Redis has no time limit, but the shutdown
/// of the pipeline ends it.
#[test]
fn shutdown_ends_a_wait_for_a_busy_server() {
    let server = FakeRedis::start(Behavior {
        stall: true,
        ..Default::default()
    });
    let shutdown = CancellationToken::new();
    let (mut endpoint, _callbacks) =
        endpoint_with_timeout(&server, Some(10), Duration::from_secs(30), shutdown.clone());

    let stopper = thread::spawn(move || {
        thread::sleep(Duration::from_millis(300));
        shutdown.cancel();
    });
    let start = Instant::now();
    let error = write_batch(&mut endpoint, "k", "v")
        .unwrap_err()
        .to_string();
    stopper.join().unwrap();

    assert!(error.contains("shutting down"), "{error}");
    assert!(error.contains("may have applied"), "{error}");
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
}

/// A batch without updates does not go to Redis. redis-rs also skips an empty
/// pipeline, so this holds even without the early return in `batch_end`.
#[test]
fn does_not_send_an_empty_batch() {
    let server = FakeRedis::start(Behavior::default());
    let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    write_empty_batch(&mut endpoint).unwrap();
    write_batch(&mut endpoint, "k", "v").unwrap();

    assert_eq!(server.transactions(), 1);
}

/// Writes one batch of `changes`, in order. A change without a value deletes
/// its key.
fn write_changes(
    endpoint: &mut RedisOutputEndpoint,
    changes: &[(&str, Option<&str>)],
) -> AnyResult<()> {
    endpoint.batch_start(0, OutputBatchType::Delta)?;
    for (key, value) in changes {
        endpoint.push_key(Some(key.as_bytes()), value.map(str::as_bytes), &[])?;
    }
    endpoint.batch_end()
}

/// The encoder sends the deletions of a step before its insertions, so an
/// update of a row is a `DEL` and then a `SET` of its key. The endpoint sends
/// only the `SET`. A key that the batch only deletes keeps its `DEL`, at the
/// end of the transaction.
#[test]
fn sends_no_del_for_a_key_that_the_batch_sets() {
    let server = FakeRedis::start(Behavior::default());
    let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    write_changes(
        &mut endpoint,
        &[
            ("updated", None),
            ("deleted", None),
            ("updated", Some("new")),
            ("inserted", Some("1")),
        ],
    )
    .unwrap();

    assert_eq!(
        server.applied(),
        vec![vec!["SET updated new", "SET inserted 1", "DEL deleted"]]
    );
}

/// A `DEL` that no `SET` of the same key follows in the batch still deletes
/// the key: also after a `SET` of the key in the batch, and when the `SET`
/// comes in the next batch.
#[test]
fn a_del_that_no_set_follows_still_deletes() {
    let server = FakeRedis::start(Behavior::default());
    let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    write_changes(&mut endpoint, &[("k", Some("v")), ("k", None), ("j", None)]).unwrap();
    write_changes(&mut endpoint, &[("j", Some("w"))]).unwrap();

    let mut first = server.applied()[0].clone();
    // The order of the deletions in a transaction does not matter.
    first[1..].sort();
    assert_eq!(first, vec!["SET k v", "DEL j", "DEL k"]);
    assert_eq!(server.applied()[1], vec!["SET j w"]);
}

/// The last update of a key in a batch decides its final state, also when the
/// batch updates the key more than once. This happens when the `key_fields`
/// of the view are not unique.
#[test]
fn the_last_update_of_a_key_wins() {
    let server = FakeRedis::start(Behavior::default());
    let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    write_changes(
        &mut endpoint,
        &[
            // Set, delete, set: the key has the second value.
            ("a", Some("1")),
            ("a", None),
            ("a", Some("2")),
            // Delete, set, delete: the key is deleted.
            ("b", None),
            ("b", Some("1")),
            ("b", None),
        ],
    )
    .unwrap();

    assert_eq!(
        server.applied(),
        vec![vec!["SET a 1", "SET a 2", "SET b 1", "DEL b"]]
    );
}

/// The deletions that are left go into the same transaction as the insertions,
/// also when the endpoint sends the transaction in parts.
#[test]
fn deletes_in_a_transaction_of_many_parts() {
    let server = FakeRedis::start(Behavior::default());
    let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());
    // One command in each part.
    endpoint.set_part_bytes(1);

    write_changes(
        &mut endpoint,
        &[
            ("updated", None),
            ("deleted", None),
            ("updated", Some("new")),
            ("inserted", Some("1")),
        ],
    )
    .unwrap();

    assert_eq!(
        server.applied(),
        vec![vec!["SET updated new", "SET inserted 1", "DEL deleted"]]
    );
}

/// The size of a transaction, which the endpoint checks against the server's
/// `client-query-buffer-limit`, includes the deletions that it sends.
#[test]
fn counts_the_deletions_in_the_size_of_a_transaction() {
    let server = FakeRedis::start(Behavior {
        query_buffer_limit: Some(LIMIT),
        config_limit: Some(LIMIT),
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(0), CancellationToken::new());

    let error = write_changes(&mut endpoint, &[(&"k".repeat(LIMIT), None)])
        .unwrap_err()
        .to_string();

    // `DEL` and the key, each with 8 bytes for its pointer.
    assert!(
        error.contains("needs 1048595 bytes of the Redis query buffer"),
        "{error}"
    );
}

/// Returns an endpoint for `server`, connected, that writes transactions of at
/// most `max_transaction_size` bytes.
fn split_endpoint(server: &FakeRedis, max_transaction_size: u64) -> RedisOutputEndpoint {
    let mut config = test_config(server.url(), Some(10), Duration::from_secs(5));
    config.max_transaction_size = Some(ConfigSize::from_bytes(max_transaction_size));
    let mut endpoint = RedisOutputEndpoint::new(
        config,
        "redis-test",
        CancellationToken::new(),
        Arc::new(SecretRedactor::new()),
    )
    .unwrap();
    endpoint
        .connect(Arc::new(RecordingCallbacks::default()))
        .unwrap();
    endpoint
}

/// Writes one batch of `changes` as the controller does: it pushes every change
/// also after an error. Returns the errors of all calls, in order.
fn write_all_changes(
    endpoint: &mut RedisOutputEndpoint,
    changes: &[(&str, Option<&str>)],
) -> Vec<String> {
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    let mut results: Vec<_> = changes
        .iter()
        .map(|(key, value)| endpoint.push_key(Some(key.as_bytes()), value.map(str::as_bytes), &[]))
        .collect();
    results.push(endpoint.batch_end());
    results
        .into_iter()
        .filter_map(|result| Some(result.err()?.to_string()))
        .collect()
}

/// Five sets of 29 bytes in a transaction: `SET`, a key of one byte, and a
/// value of one byte, each with 8 bytes for its pointer. Two of them fit in 60
/// bytes.
const FIVE_SETS: &[(&str, Option<&str>)] = &[
    ("a", Some("1")),
    ("b", Some("2")),
    ("c", Some("3")),
    ("d", Some("4")),
    ("e", Some("5")),
];

#[test]
fn splits_a_large_batch_into_transactions() {
    let server = FakeRedis::start(Behavior::default());
    let mut endpoint = split_endpoint(&server, 60);

    write_changes(&mut endpoint, FIVE_SETS).unwrap();
    // The next batch does not go into the last transaction of this one.
    write_changes(&mut endpoint, &[("f", Some("6"))]).unwrap();

    assert_eq!(
        server.applied(),
        vec![
            vec!["SET a 1", "SET b 2"],
            vec!["SET c 3", "SET d 4"],
            vec!["SET e 5"],
            vec!["SET f 6"],
        ]
    );
}

/// The endpoint can also send each of the transactions in parts.
#[test]
fn splits_a_batch_into_transactions_of_many_parts() {
    let server = FakeRedis::start(Behavior::default());
    let mut endpoint = split_endpoint(&server, 60);
    // One command in each part.
    endpoint.set_part_bytes(1);

    write_changes(&mut endpoint, FIVE_SETS).unwrap();

    assert_eq!(
        server.applied(),
        vec![
            vec!["SET a 1", "SET b 2"],
            vec!["SET c 3", "SET d 4"],
            vec!["SET e 5"],
        ]
    );
}

/// The reason for `max_transaction_size`: a batch over the server's limit gets
/// through, because each transaction is under it.
#[test]
fn a_split_batch_stays_under_the_query_buffer_limit() {
    let server = FakeRedis::start(Behavior {
        query_buffer_limit: Some(100),
        config_limit: Some(100),
        ..Default::default()
    });
    let mut endpoint = split_endpoint(&server, 60);

    write_changes(&mut endpoint, FIVE_SETS).unwrap();

    assert_eq!(server.committed().len(), 5);
    assert_eq!(server.connections(), 1);
}

#[test]
fn an_update_over_the_size_gets_its_own_transaction() {
    let server = FakeRedis::start(Behavior::default());
    let mut endpoint = split_endpoint(&server, 60);
    let large = "x".repeat(100);

    // Also as the first update of the batch, where the transaction is empty.
    write_changes(
        &mut endpoint,
        &[("a", Some(&large)), ("b", Some("2")), ("c", Some(&large))],
    )
    .unwrap();

    assert_eq!(
        server.applied(),
        vec![
            vec![format!("SET a {large}")],
            vec!["SET b 2".to_string()],
            vec![format!("SET c {large}")],
        ]
    );
}

/// The deletions that no set cancels go after the last set, and count toward
/// the size of a transaction: a set of 29 bytes and one deletion of 20 bytes
/// fit in 60 bytes, and a second deletion does not.
#[test]
fn a_split_batch_deletes_last() {
    let server = FakeRedis::start(Behavior::default());
    let mut endpoint = split_endpoint(&server, 60);

    write_changes(
        &mut endpoint,
        &[
            ("a", None),
            ("b", None),
            ("c", None),
            ("e", None),
            ("a", Some("1")),
            ("c", Some("3")),
            ("d", Some("4")),
        ],
    )
    .unwrap();

    let applied = server.applied();
    assert_eq!(applied.len(), 3, "{applied:?}");
    assert_eq!(applied[0], vec!["SET a 1", "SET c 3"]);
    assert_eq!(applied[1][0], "SET d 4");
    // The order of the deletions does not matter.
    let mut deletes = [&applied[1][1..], &applied[2][..]].concat();
    deletes.sort();
    assert_eq!(deletes, vec!["DEL b", "DEL e"]);
}

/// A retry does not send the transactions of the batch that Redis already
/// applied.
#[test]
fn retries_only_the_transaction_that_failed() {
    let server = FakeRedis::start(Behavior {
        drop_at_exec: Some(2),
        ..Default::default()
    });
    let mut endpoint = split_endpoint(&server, 60);

    write_changes(&mut endpoint, FIVE_SETS).unwrap();

    assert_eq!(
        server.applied(),
        vec![
            vec!["SET a 1", "SET b 2"],
            vec!["SET c 3", "SET d 4"],
            vec!["SET e 5"],
        ]
    );
    assert_eq!(server.transactions(), 4);
    assert_eq!(server.connections(), 2);
}

/// After a transaction fails, the endpoint drops the rest of the batch. It
/// gives one error, which tells how much of the batch Redis has. The next batch
/// is not affected.
#[test]
fn drops_the_rest_of_the_batch_after_a_failure() {
    let server = FakeRedis::start(Behavior {
        reject_exec_from: Some(2),
        ..Default::default()
    });
    let mut endpoint = split_endpoint(&server, 60);

    // The second transaction fails when `e` arrives. The updates after it would
    // fill two more transactions.
    let after = [
        ("f", Some("6")),
        ("g", Some("7")),
        ("h", Some("8")),
        ("a", None),
    ];
    let errors = write_all_changes(&mut endpoint, &[FIVE_SETS, &after].concat());

    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].contains("Redis applied 2 updates of the batch in earlier transactions, and the connector drops the rest of the batch"),
        "{errors:?}"
    );
    assert_eq!(server.applied(), vec![vec!["SET a 1", "SET b 2"]]);
    assert_eq!(server.transactions(), 2);

    // The endpoint tries to write the next batch, and does not drop it.
    let errors = write_all_changes(&mut endpoint, &[("f", Some("6"))]);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(!errors[0].contains("Redis applied"), "{errors:?}");
    assert_eq!(server.transactions(), 3);
}

/// The last transaction of a batch goes out in `batch_end`, which then returns
/// the error.
#[test]
fn reports_a_failure_of_the_last_transaction() {
    let server = FakeRedis::start(Behavior {
        reject_exec_from: Some(2),
        ..Default::default()
    });
    let mut endpoint = split_endpoint(&server, 60);

    let errors = write_all_changes(
        &mut endpoint,
        &[("a", Some("1")), ("b", Some("2")), ("z", None)],
    );

    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("Redis applied 2 updates"), "{errors:?}");
    assert_eq!(server.applied(), vec![vec!["SET a 1", "SET b 2"]]);
}

/// The error for a transaction over the server's limit says what the user can
/// do, which depends on the setting and on whether the batch can be split.
#[test]
fn the_size_error_gives_advice_that_can_help() {
    let behavior = Behavior {
        query_buffer_limit: Some(LIMIT),
        config_limit: Some(LIMIT),
        ..Default::default()
    };
    let half = "v".repeat(LIMIT / 2);
    let two_updates = [("a", Some(half.as_str())), ("b", Some(half.as_str()))];
    let whole = "v".repeat(LIMIT);
    let one_update = [("a", Some(whole.as_str()))];
    let (set, lower) = (
        "or set `max_transaction_size` below it",
        "or lower `max_transaction_size` below it",
    );

    let server = FakeRedis::start(behavior);
    let (mut unlimited, _) = endpoint(&server, Some(10), CancellationToken::new());
    let error = write_all_changes(&mut unlimited, &two_updates).remove(0);
    assert!(error.contains(set), "{error}");
    let error = write_all_changes(&mut unlimited, &one_update).remove(0);
    assert!(
        error.contains("raise `client-query-buffer-limit`"),
        "{error}"
    );
    assert!(!error.contains("max_transaction_size"), "{error}");

    let mut split = split_endpoint(&server, 10 * LIMIT as u64);
    let error = write_all_changes(&mut split, &two_updates).remove(0);
    assert!(error.contains(lower), "{error}");
}

/// A `max_transaction_size` over the server's limit cannot help. The endpoint
/// warns when it connects, and not only when it loses the first large batch.
#[test]
fn warns_about_a_max_transaction_size_over_the_limit() {
    let server = FakeRedis::start(Behavior {
        config_limit: Some(100),
        ..Default::default()
    });
    let warning = "`max_transaction_size` (101 bytes) is larger than the server's `client-query-buffer-limit` (100 bytes)";
    let log = Log::default();
    let _guard = log.set_default();

    split_endpoint(&server, 100);
    assert!(!log.info_and_above().contains("is larger than the server's"));

    split_endpoint(&server, 101);
    let logged = log.info_and_above();
    assert!(logged.contains(warning), "{logged}");
}

#[test]
fn rejects_a_max_transaction_size_of_0() {
    let mut config = test_config(
        "redis://127.0.0.1:1/0".to_string(),
        Some(10),
        Duration::from_secs(5),
    );
    config.max_transaction_size = Some(ConfigSize::ZERO);
    let Err(error) = RedisOutputEndpoint::new(
        config,
        "redis-test",
        CancellationToken::new(),
        Arc::new(SecretRedactor::new()),
    ) else {
        panic!("a max_transaction_size of 0 was accepted");
    };
    assert!(
        error
            .to_string()
            .contains("`max_transaction_size` must be greater than 0")
    );
}

/// Retries wait from 0.5s up to 32s, also after many retries with no limit.
#[test]
fn retry_delays_stay_within_bounds() {
    assert_eq!(retry_delay(1), Duration::ZERO);
    for retry in [2, 3, 8, 63, 64, 65, 66, u32::MAX] {
        let delay = retry_delay(retry);
        assert!(
            delay >= Duration::from_millis(500) && delay <= Duration::from_secs(32),
            "retry {retry}: {delay:?}"
        );
    }
}

#[test]
fn rejects_a_timeout_of_0() {
    let config = RedisOutputConfig {
        connection_string: "redis://127.0.0.1:1/0".to_string(),
        key_separator: ":".to_string(),
        max_retries: Some(10),
        tls: Default::default(),
        timeout: Some(ConfigDuration::from_secs(0)),
        max_transaction_size: None,
    };
    let Err(error) = RedisOutputEndpoint::new(
        config,
        "redis-test",
        CancellationToken::new(),
        Arc::new(SecretRedactor::new()),
    ) else {
        panic!("a timeout of 0 was accepted");
    };
    assert!(
        error
            .to_string()
            .contains("`timeout` must be greater than 0")
    );
}

/// An absent field takes its default. An explicit `null` removes the limit.
/// `timeout` takes a duration string only.
#[test]
fn config_defaults_and_formats() {
    let parse = |json: serde_json::Value| serde_json::from_value::<RedisOutputConfig>(json);
    let absent = parse(serde_json::json!({ "connection_string": "redis://localhost" })).unwrap();
    let null = parse(serde_json::json!({
        "connection_string": "redis://localhost",
        "max_retries": null
    }))
    .unwrap();
    let duration = parse(serde_json::json!({
        "connection_string": "redis://localhost",
        "timeout": "2m"
    }))
    .unwrap();
    let number = parse(serde_json::json!({
        "connection_string": "redis://localhost",
        "timeout": 30
    }));

    assert_eq!(absent.max_retries, Some(10));
    assert_eq!(absent.timeout(), Duration::from_secs(10));
    assert_eq!(null.max_retries, None);
    assert_eq!(duration.timeout(), Duration::from_secs(120));
    assert!(number.is_err());
}
