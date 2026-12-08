//! Retry tests of the Redis output endpoint against a fake server, so that
//! they do not need a Redis server and can make the connection fail on
//! purpose.

use super::output::RedisOutputEndpoint;
use crate::{OutputEndpoint, OutputEndpointCallbacks};
use anyhow::{Error as AnyError, Result as AnyResult};
use feldera_adapterlib::metrics::ConnectorMetrics;
use feldera_adapterlib::transport::OutputBatchType;
use feldera_types::adapter_stats::{ConnectorHealth, ConnectorHealthStatus};
use feldera_types::duration::ConfigDuration;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::redis::RedisOutputConfig;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

/// What the fake server does with a transaction.
#[derive(Clone, Copy)]
enum Behavior {
    /// Closes each of the first `n` connections when a transaction starts, as
    /// a server or a network device does when it drops a connection.
    DropFirst(usize),
    /// Replies to `EXEC` with an error that a retry cannot fix.
    RejectExec,
}

#[derive(Default)]
struct ServerState {
    connections: usize,
    /// Key and value of each `SET` in a committed transaction, in order.
    committed: Vec<(String, String)>,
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
        let server_state = state.clone();
        // The thread ends with the test process.
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let number = {
                    let mut state = server_state.lock().unwrap();
                    state.connections += 1;
                    state.connections
                };
                let state = server_state.clone();
                thread::spawn(move || serve(stream, number, behavior, state));
            }
        });
        Self { addr, state }
    }

    fn connections(&self) -> usize {
        self.state.lock().unwrap().connections
    }

    fn committed(&self) -> Vec<(String, String)> {
        self.state.lock().unwrap().committed.clone()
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
fn serve(stream: TcpStream, number: usize, behavior: Behavior, state: Arc<Mutex<ServerState>>) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut writer = stream;
    let mut queued = Vec::new();
    while let Some(command) = read_command(&mut reader) {
        let reply = match command[0].to_ascii_uppercase().as_slice() {
            b"MULTI" => match behavior {
                // Close the connection with the transaction unread.
                Behavior::DropFirst(n) if number <= n => return,
                _ => "+OK\r\n".to_string(),
            },
            b"SET" => {
                let text = |arg: &[u8]| String::from_utf8(arg.to_vec()).unwrap();
                queued.push((text(&command[1]), text(&command[2])));
                "+QUEUED\r\n".to_string()
            }
            b"EXEC" => match behavior {
                Behavior::RejectExec => "-ERR rejected by the test\r\n".to_string(),
                Behavior::DropFirst(_) => {
                    let replies = queued.len();
                    state.lock().unwrap().committed.append(&mut queued);
                    format!("*{replies}\r\n{}", "+OK\r\n".repeat(replies))
                }
            },
            // The connection setup: `CLIENT SETINFO`, and others if configured.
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

/// Returns a connected endpoint for `server`.
fn endpoint(
    server: &FakeRedis,
    max_retries: Option<u32>,
    shutdown: CancellationToken,
) -> (RedisOutputEndpoint, Arc<RecordingCallbacks>) {
    let config = RedisOutputConfig {
        connection_string: format!("redis://{}/0", server.addr),
        key_separator: ":".to_string(),
        max_retries,
        tls: Default::default(),
        timeout: Some(ConfigDuration::from_secs(5)),
    };
    let mut endpoint = RedisOutputEndpoint::new(
        config,
        "redis-test",
        shutdown,
        Arc::new(SecretRedactor::new()),
    )
    .unwrap();
    let callbacks = Arc::new(RecordingCallbacks::default());
    endpoint.connect(callbacks.clone()).unwrap();
    (endpoint, callbacks)
}

/// Writes a batch that sets `key` to `value`.
fn write_batch(endpoint: &mut RedisOutputEndpoint, key: &str, value: &str) -> AnyResult<()> {
    endpoint.batch_start(0, OutputBatchType::Delta)?;
    endpoint.push_key(Some(key.as_bytes()), Some(value.as_bytes()), &[])?;
    endpoint.batch_end()
}

fn pair(key: &str, value: &str) -> (String, String) {
    (key.to_string(), value.to_string())
}

/// The case of the reported latency spikes: the server drops the connection
/// that the endpoint holds. One immediate retry on a new connection writes
/// the batch, and the endpoint stays healthy.
#[test]
fn retries_on_a_new_connection_after_a_drop() {
    let server = FakeRedis::start(Behavior::DropFirst(1));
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
    let server = FakeRedis::start(Behavior::DropFirst(3));
    let (mut endpoint, callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    write_batch(&mut endpoint, "k", "v").unwrap();

    assert_eq!(server.committed(), vec![pair("k", "v")]);
    assert_eq!(server.connections(), 4);
    // Retry 1 fails, then retry 2 fails, then retry 3 succeeds.
    assert_eq!(callbacks.unhealthy_reports(), vec![true, true, false]);
}

#[test]
fn gives_up_after_max_retries() {
    let server = FakeRedis::start(Behavior::DropFirst(usize::MAX));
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
    let server = FakeRedis::start(Behavior::DropFirst(1));
    let (mut endpoint, _callbacks) = endpoint(&server, Some(0), CancellationToken::new());

    let error = write_batch(&mut endpoint, "k", "v")
        .unwrap_err()
        .to_string();

    assert!(error.contains("after 0 retries"), "{error}");
    assert_eq!(server.connections(), 1);
}

#[test]
fn does_not_retry_an_error_that_a_retry_cannot_fix() {
    let server = FakeRedis::start(Behavior::RejectExec);
    let (mut endpoint, callbacks) = endpoint(&server, Some(10), CancellationToken::new());

    let error = write_batch(&mut endpoint, "k", "v")
        .unwrap_err()
        .to_string();

    assert!(error.contains("a retry cannot fix"), "{error}");
    assert_eq!(server.connections(), 1);
    assert_eq!(callbacks.unhealthy_reports(), vec![true]);
}

/// With no retry limit, only the shutdown of the pipeline ends the retries.
#[test]
fn shutdown_ends_unlimited_retries() {
    let server = FakeRedis::start(Behavior::DropFirst(usize::MAX));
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

#[test]
fn rejects_a_timeout_of_0() {
    let config = RedisOutputConfig {
        connection_string: "redis://127.0.0.1:1/0".to_string(),
        key_separator: ":".to_string(),
        max_retries: Some(10),
        tls: Default::default(),
        timeout: Some(ConfigDuration::from_secs(0)),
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
#[test]
fn max_retries_defaults_to_10_and_null_means_no_limit() {
    let parse =
        |json: serde_json::Value| serde_json::from_value::<RedisOutputConfig>(json).unwrap();
    let absent = parse(serde_json::json!({ "connection_string": "redis://localhost" }));
    let null =
        parse(serde_json::json!({ "connection_string": "redis://localhost", "max_retries": null }));
    let duration =
        parse(serde_json::json!({ "connection_string": "redis://localhost", "timeout": "2m" }));

    assert_eq!(absent.max_retries, Some(10));
    assert_eq!(absent.timeout(), Duration::from_secs(60));
    assert_eq!(null.max_retries, None);
    assert_eq!(duration.timeout(), Duration::from_secs(120));
}
