//! Retry tests of the Redis output endpoint against a fake server, so that
//! they do not need a Redis server and can make the connection fail on
//! purpose.

use super::output::{RedisOutputEndpoint, retry_delay};
use crate::{OutputEndpoint, OutputEndpointCallbacks};
use anyhow::{Error as AnyError, Result as AnyResult};
use feldera_adapterlib::metrics::ConnectorMetrics;
use feldera_adapterlib::transport::OutputBatchType;
use feldera_types::adapter_stats::{ConnectorHealth, ConnectorHealthStatus};
use feldera_types::duration::ConfigDuration;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::size::ConfigSize;
use feldera_types::transport::redis::RedisOutputConfig;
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
    /// Replies `-OOM` to each `SET`, as Redis does when it is out of memory.
    out_of_memory: usize,
    /// Applies the transaction but never replies to it, as when the reply is
    /// lost.
    silent: usize,
    /// Accepts this many connections at most, and then refuses connections.
    max_connections: Option<usize>,
    /// Replies to `EXEC` with an error.
    reject_exec: bool,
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
    /// The answer to `CONFIG GET client-query-buffer-limit`. Without it, the
    /// server refuses `CONFIG`, as for a user that may not run it.
    config_limit: Option<usize>,
    /// Closes the connection when `EXEC` number this arrives, before it
    /// applies the transaction. `EXEC`s are counted over all connections,
    /// from 1.
    drop_at_exec: Option<usize>,
    /// Replies to `EXEC` with an error from `EXEC` number this on.
    reject_exec_from: Option<usize>,
}

#[derive(Default)]
struct ServerState {
    connections: usize,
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
        let state = Arc::new(Mutex::new(ServerState::default()));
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
    while let Some(command) = read_command(&mut reader) {
        let _busy = busy.lock().unwrap();
        let mut exec_number = 0;
        if command[0].eq_ignore_ascii_case(b"EXEC") {
            let mut state = state.lock().unwrap();
            state.transactions += 1;
            exec_number = state.transactions;
        }
        if exec_number > 0 && behavior.drop_at_exec == Some(exec_number) {
            return;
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
            b"CONFIG" => match behavior.config_limit {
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
            b"SET" if applies(behavior.out_of_memory) => {
                rejected = true;
                "-OOM command not allowed when used memory > 'maxmemory'.\r\n".to_string()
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

/// Returns an endpoint for `server`, connected, that writes transactions of
/// at most `max_transaction_size` bytes.
fn split_endpoint(
    server: &FakeRedis,
    max_transaction_size: u64,
    max_retries: Option<u32>,
) -> RedisOutputEndpoint {
    let mut config = test_config(server.url(), max_retries, Duration::from_secs(5));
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

/// Redis rejects writes while it is out of memory, until it frees memory.
#[test]
fn retries_when_redis_is_out_of_memory() {
    let server = FakeRedis::start(Behavior {
        out_of_memory: 1,
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    write_batch(&mut endpoint, "k", "v").unwrap();

    assert_eq!(server.committed(), vec![pair("k", "v")]);
    assert_eq!(server.connections(), 2);
}

/// Redis 7.4 and later close the connection of a transaction that is larger
/// than `client-query-buffer-limit`. Each retry would fail the same way, so
/// the endpoint does not retry, and says why.
#[test]
fn does_not_retry_a_transaction_over_the_query_buffer_limit() {
    let server = FakeRedis::start(Behavior {
        query_buffer_limit: Some(100),
        config_limit: Some(100),
        ..Default::default()
    });
    let (mut endpoint, callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    let error = write_batch(&mut endpoint, "k", &"v".repeat(100))
        .unwrap_err()
        .to_string();

    assert!(
        error.contains(
            "needs 128 bytes of the Redis query buffer, more than the server's `client-query-buffer-limit` of 100 bytes"
        ),
        "{error}"
    );
    assert!(error.contains("the 1 updates are lost"), "{error}");
    assert!(
        error.contains("or set `max_transaction_size` below it"),
        "{error}"
    );
    assert_eq!(server.connections(), 1);
    assert_eq!(callbacks.unhealthy_reports(), vec![true]);

    // A smaller batch gets through on a new connection.
    write_batch(&mut endpoint, "k2", "v2").unwrap();
    assert_eq!(server.committed(), vec![pair("k2", "v2")]);
    assert_eq!(server.connections(), 2);
}

/// Redis before 7.4 runs a transaction of any size, so the limit that the
/// server reports does not stop a larger transaction.
#[test]
fn sends_a_transaction_over_the_limit_to_a_server_that_runs_it() {
    let server = FakeRedis::start(Behavior {
        config_limit: Some(100),
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    write_batch(&mut endpoint, "k", &"v".repeat(100)).unwrap();

    assert_eq!(server.committed(), vec![pair("k", &"v".repeat(100))]);
}

/// If the server does not tell its limit, the endpoint cannot tell a
/// transaction that is too large from a lost connection. It retries, and its
/// error gives the size of the transaction and the likely cause.
#[test]
fn retries_and_gives_the_size_when_the_limit_is_unknown() {
    let limit = 1024 * 1024;
    let server = FakeRedis::start(Behavior {
        query_buffer_limit: Some(limit),
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(1), CancellationToken::new());

    let error = write_batch(&mut endpoint, "k", &"v".repeat(limit))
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

/// Writes one batch of `updates`, in order. An update without a value deletes
/// its key.
fn write_updates(
    endpoint: &mut RedisOutputEndpoint,
    updates: &[(&str, Option<&str>)],
) -> AnyResult<()> {
    endpoint.batch_start(0, OutputBatchType::Delta)?;
    for (key, value) in updates {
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

    write_updates(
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

    write_updates(&mut endpoint, &[("k", Some("v")), ("k", None), ("j", None)]).unwrap();
    write_updates(&mut endpoint, &[("j", Some("w"))]).unwrap();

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

    write_updates(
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

/// The size of a transaction, which the endpoint checks against the server's
/// `client-query-buffer-limit`, includes the deletions that it sends.
#[test]
fn counts_the_deletions_in_the_size_of_a_transaction() {
    let server = FakeRedis::start(Behavior {
        query_buffer_limit: Some(100),
        config_limit: Some(100),
        ..Default::default()
    });
    let (mut endpoint, _callbacks) = endpoint(&server, Some(0), CancellationToken::new());

    let error = write_updates(&mut endpoint, &[(&"k".repeat(100), None)])
        .unwrap_err()
        .to_string();

    // `DEL` and the key, each with 8 bytes for its pointer.
    assert!(
        error.contains("needs 119 bytes of the Redis query buffer"),
        "{error}"
    );
}

/// Retries wait from 0.5s up to 32s, also after many retries with no limit.
/// Writes one batch of `updates` as the controller does: pushes every update
/// also after an error. Returns the errors of all calls, in order.
fn write_all_updates(
    endpoint: &mut RedisOutputEndpoint,
    updates: &[(&str, Option<&str>)],
) -> Vec<String> {
    let mut errors = Vec::new();
    endpoint.batch_start(0, OutputBatchType::Delta).unwrap();
    for (key, value) in updates {
        if let Err(error) = endpoint.push_key(Some(key.as_bytes()), value.map(str::as_bytes), &[]) {
            errors.push(error.to_string());
        }
    }
    if let Err(error) = endpoint.batch_end() {
        errors.push(error.to_string());
    }
    errors
}

/// Five sets, each 29 bytes in a transaction: `SET`, a key of one byte, and
/// a value of one byte, with 8 bytes for each.
const FIVE_SETS: &[(&str, Option<&str>)] = &[
    ("a", Some("1")),
    ("b", Some("2")),
    ("c", Some("3")),
    ("d", Some("4")),
    ("e", Some("5")),
];

/// The sets of `keys` in [`FIVE_SETS`], as `ServerState::applied` shows them.
fn sets(keys: &[&str]) -> Vec<String> {
    keys.iter()
        .map(|key| {
            let value = FIVE_SETS.iter().find(|(k, _)| k == key).unwrap().1.unwrap();
            format!("SET {key} {value}")
        })
        .collect()
}

/// With `max_transaction_size`, each transaction gets the updates that fit:
/// two sets of 29 bytes in 60 bytes.
#[test]
fn splits_a_large_batch_into_transactions() {
    let server = FakeRedis::start(Behavior::default());
    let mut endpoint = split_endpoint(&server, 60, Some(10));

    write_updates(&mut endpoint, FIVE_SETS).unwrap();

    assert_eq!(
        server.applied(),
        vec![sets(&["a", "b"]), sets(&["c", "d"]), sets(&["e"])]
    );
}

/// The headline case: a batch over the server's limit gets through when each
/// transaction is under it.
#[test]
fn a_split_batch_stays_under_the_query_buffer_limit() {
    let server = FakeRedis::start(Behavior {
        query_buffer_limit: Some(100),
        config_limit: Some(100),
        ..Default::default()
    });
    let mut endpoint = split_endpoint(&server, 60, Some(10));

    write_updates(&mut endpoint, FIVE_SETS).unwrap();

    assert_eq!(server.applied().concat(), sets(&["a", "b", "c", "d", "e"]));
    assert_eq!(server.connections(), 1);
}

/// In a split batch, the deletes that no set cancels go after the last set,
/// and count toward the size of the transactions: the second delete of 20
/// bytes does not fit with a set of 29 bytes and a delete in 60 bytes.
#[test]
fn a_split_batch_sends_its_deletes_last() {
    let server = FakeRedis::start(Behavior::default());
    let mut endpoint = split_endpoint(&server, 60, Some(10));

    write_updates(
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
    assert_eq!(applied[0], sets(&["a", "c"]));
    assert_eq!(applied[1][0], "SET d 4");
    // The order of the deletes does not matter.
    let mut deletes = [&applied[1][1..], &applied[2][..]].concat();
    deletes.sort();
    assert_eq!(deletes, vec!["DEL b", "DEL e"]);
}

/// A retry sends again only the transaction that failed, not the transactions
/// of the batch that Redis applied.
#[test]
fn retries_only_the_transaction_that_failed() {
    let server = FakeRedis::start(Behavior {
        drop_at_exec: Some(2),
        ..Default::default()
    });
    let mut endpoint = split_endpoint(&server, 60, Some(10));

    write_updates(&mut endpoint, FIVE_SETS).unwrap();

    assert_eq!(
        server.applied(),
        vec![sets(&["a", "b"]), sets(&["c", "d"]), sets(&["e"])]
    );
    assert_eq!(server.transactions(), 4);
    assert_eq!(server.connections(), 2);
}

/// When a transaction fails, the endpoint reports it once, says which part of
/// the batch Redis applied, and drops the rest of the batch.
#[test]
fn drops_the_rest_of_the_batch_after_a_transaction_fails() {
    let server = FakeRedis::start(Behavior {
        reject_exec_from: Some(2),
        ..Default::default()
    });
    let mut endpoint = split_endpoint(&server, 60, Some(10));

    let errors = write_all_updates(&mut endpoint, FIVE_SETS);

    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].contains("Redis applied the 2 updates of the batch in earlier transactions"),
        "{errors:?}"
    );
    assert!(
        errors[0].contains("The connector drops the rest of the batch"),
        "{errors:?}"
    );
    assert_eq!(server.applied(), vec![sets(&["a", "b"])]);
    assert_eq!(server.transactions(), 2);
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
