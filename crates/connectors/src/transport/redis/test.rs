use crate::test::{
    engine_test,
    pipeline::{PipelineTestEngine, TestCircuit},
    relations,
    tls::TestPki,
};
use feldera_adapterlib::test::wait;
use feldera_types::program_schema::Relation;
use redis::Commands;
use rustls::{ServerConfig, ServerConnection, StreamOwned};
use serde_json::{Value, json};
use std::io::{self, Read};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use std::{collections::HashSet, env, io::Write, thread};
use tempfile::NamedTempFile;
use url::Url;

/// The view of [`redis_output`]: a column of each type that the JSON format writes.
pub fn relation() -> Relation {
    relations::every_type("redis")
}

/// The view of [`redis_output_fail`], with the columns of [`relations::basic`].
pub fn basic_relation() -> Relation {
    relations::basic("redis_basic")
}

fn redis_url() -> String {
    env::var("REDIS_URL").unwrap_or("redis://localhost:6379/0".to_string())
}

/// Returns a row of [`relation`] as the JSON encoder writes it in the default flavor.
fn record() -> Value {
    let basic = |id: i64, b: bool, i: Option<i64>| json!({ "id": id, "b": b, "i": i, "s": "test" });
    json!({
        "bigint": 1,
        "binary": [0, 1, 2],
        "boolean": false,
        "date": "1970-01-02",
        "decimal_10_3": 1.23,
        "double": 1.123,
        "float": 1.123,
        "int": 1,
        "smallint": 2,
        "string": "test",
        "unused": null,
        "timestamp_ntz": "1970-01-01 00:00:00.001",
        "timestamp_tz": "1970-01-01 00:00:00.001+00:00",
        "tinyint": 1,
        "string_array": ["a", "b"],
        "struct1": basic(1, true, None),
        "struct_array": [basic(1, true, None), basic(2, false, Some(1))],
        "string_string_map": { "a": "b", "c": "d" },
        "string_struct_map": { "a": basic(1, true, None), "b": basic(2, false, Some(1)) },
        "variant": { "foo": "bar" },
        "uuid": "01010101-0101-0101-0101-010101010101",
    })
}

#[engine_test(services(Redis))]
pub fn redis_output(engine: &dyn PipelineTestEngine) {
    let temp_input_file1 = NamedTempFile::new().unwrap();
    let temp_update_file = NamedTempFile::new().unwrap();
    let temp_input_file2 = NamedTempFile::new().unwrap();

    let serialized = record();
    // The same key as `serialized`, with a new value in a column that is not
    // part of the key.
    let mut updated = record();
    updated["int"] = json!(2);

    let insert_records = json!([{
      "insert": serialized
    }]);
    // An update in one step: the deletion of the old row and the insertion of
    // the new row.
    let update_records = json!([
      { "delete": serialized },
      { "insert": updated }
    ]);
    let delete_records = json!([{
      "delete": updated
    }]);

    temp_input_file1
        .as_file()
        .write_all(&serde_json::to_vec(&insert_records).unwrap())
        .unwrap();

    temp_update_file
        .as_file()
        .write_all(&serde_json::to_vec(&update_records).unwrap())
        .unwrap();

    temp_input_file2
        .as_file()
        .write_all(&serde_json::to_vec(&delete_records).unwrap())
        .unwrap();

    let config = serde_json::from_value(json!({
      "name": "test",
      "workers": 4,
      "inputs": {
        "file1": {
          "paused": true,
          "stream": "test_input1",
          "transport": {
            "name": "file_input",
            "config": {
              "path": temp_input_file1.path(),
            }
          },
          "format": {
            "name": "json",
            "config": {
              "update_format": "insert_delete",
              "array": true
            }
          }
        },
        "update": {
          "paused": true,
          "stream": "test_input1",
          "transport": {
            "name": "file_input",
            "config": {
              "path": temp_update_file.path(),
            }
          },
          "format": {
            "name": "json",
            "config": {
              "update_format": "insert_delete",
              "array": true
            }
          }
        },
        "file2": {
          "paused": true,
          "stream": "test_input1",
          "transport": {
            "name": "file_input",
            "config": {
              "path": temp_input_file2.path(),
            }
          },
          "format": {
            "name": "json",
            "config": {
              "update_format": "insert_delete",
              "array": true
            }
          }
        }
      },
      "outputs": {
        "test_output1": {
          "stream": "test_output1",
          "transport": {
            "name": "redis_output",
            "config": {
              "connection_string": redis_url(),
              "key_separator": ":"
            }
          },
          "format": {
            "name": "json",
            "config": {
              "key_fields": [
                "struct1",
                "decimal_10_3"
              ]
            }
          }
        }
      }
    }))
    .unwrap();

    let (err_sender, err_receiver) = crossbeam::channel::unbounded();

    let controller = engine
        .controller(
            &TestCircuit::identity(relation()),
            &config,
            Box::new(move |e, _| {
                let msg = format!("redis_output_test: error: {e}");
                println!("{msg}");
                err_sender.send(msg).unwrap()
            }),
        )
        .unwrap();

    controller.start();
    controller.start_input_endpoint("file1").unwrap();

    wait(
        || {
            controller.status().num_total_processed_records()
                == insert_records.as_array().unwrap().len() as u64
                || !err_receiver.is_empty()
        },
        1_000,
    )
    .expect("timeout");

    let client = redis::Client::open(redis_url()).unwrap();
    let mut conn = client.get_connection().unwrap();

    wait(
        || {
            let keys = conn.keys::<_, HashSet<String>>("*").unwrap();
            insert_records.as_array().unwrap().iter().all(|v| {
                let key = format!("{}:{}", v["insert"]["struct1"], v["insert"]["decimal_10_3"]);
                keys.contains(&key)
            })
        },
        5_000,
    )
    .expect("timeout while waiting for redis entry to update");

    for record in insert_records.as_array().unwrap() {
        let key = format!(
            "{}:{}",
            record["insert"]["struct1"], record["insert"]["decimal_10_3"]
        );
        let s: String = conn.get(&key).expect("error reading from redis");
        assert_eq!(
            record["insert"],
            serde_json::from_str::<serde_json::Value>(&s).unwrap()
        );
    }

    // The connector writes the update as a `SET` of the key. A `DEL` of the
    // key after the `SET` would leave the key missing.
    controller.start_input_endpoint("update").unwrap();

    let key = format!("{}:{}", updated["struct1"], updated["decimal_10_3"]);
    wait(
        || {
            let value: Option<String> = conn.get(&key).unwrap();
            value.is_some_and(|s| serde_json::from_str::<Value>(&s).unwrap() == updated)
                || !err_receiver.is_empty()
        },
        5_000,
    )
    .expect("timeout while waiting for redis entry to update");
    assert!(err_receiver.is_empty(), "{:?}", err_receiver.try_recv());

    controller.start_input_endpoint("file2").unwrap();

    wait(
        || {
            let keys = conn.keys::<_, HashSet<String>>("*").unwrap();
            delete_records.as_array().unwrap().iter().all(|v| {
                let key = format!("{}:{}", v["delete"]["struct1"], v["delete"]["decimal_10_3"]);
                !keys.contains(&key)
            })
        },
        5_000,
    )
    .expect("timeout while waiting for redis entry to update");

    controller.stop().unwrap();
}

#[engine_test(services(Redis))]
pub fn redis_output_fail(engine: &dyn PipelineTestEngine) {
    let temp_input_file1 = NamedTempFile::new().unwrap();

    let val = json!({
        "id": 1,
        "b": false,
        "i": null,
        "s": "test"
    });

    temp_input_file1
        .as_file()
        .write_all(&serde_json::to_vec(&val).unwrap())
        .unwrap();

    let config = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": {
            "file1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": {
                        "path": temp_input_file1.path()
                    }
                },
                "format": {
                    "name": "json",
                    "config": {
                        "update_format": "raw",
                        "array": false
                    }
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "redis_output",
                    "config": {
                        "connection_string": redis_url(),
                        "key_separator": ":"
                    }
                },
                "format": {
                    "name": "csv",
                    "config": {
                        "key_fields": [
                            "s",
                            "id"
                        ]
                    }
                }
            }
        }
    }))
    .unwrap();

    let Err(err) = engine.controller(
        &TestCircuit::identity(basic_relation()),
        &config,
        Box::new(move |e, _| {
            let msg = format!("redis_output_test: error: {e}");
            println!("{msg}");
        }),
    ) else {
        panic!("redis connector with csv format did not panic as expected");
    };

    assert!(err.to_string().contains("not yet supported"));
}

/// Writes rows to Redis through a TLS server that requires a client
/// certificate. The CA certificate comes from a file, and the client
/// certificate and key are inline.
#[engine_test(services(Redis))]
pub fn redis_output_tls(engine: &dyn PipelineTestEngine) {
    let pki = TestPki::generate();
    let server = TlsServer::start(pki.server_config(true), Backend::Redis(redis_address()));
    let ca_file = NamedTempFile::new().unwrap();
    ca_file.as_file().write_all(pki.ca_pem.as_bytes()).unwrap();

    let records: Vec<Value> = (1..=3)
        .map(|id| json!({ "id": id, "b": true, "i": null, "s": "redis-tls" }))
        .collect();
    let keys: Vec<String> = (1..=3).map(|id| format!("redis-tls:{id}")).collect();

    let client = redis::Client::open(redis_url()).unwrap();
    let mut conn = client.get_connection().unwrap();
    let _: () = conn.del(&keys).unwrap();

    let input_file = NamedTempFile::new().unwrap();
    let inserts: Vec<Value> = records.iter().map(|r| json!({ "insert": r })).collect();
    input_file
        .as_file()
        .write_all(&serde_json::to_vec(&inserts).unwrap())
        .unwrap();

    let config = serde_json::from_value(json!({
        "name": "test",
        "workers": 4,
        "inputs": {
            "file1": {
                "stream": "test_input1",
                "transport": {
                    "name": "file_input",
                    "config": { "path": input_file.path() }
                },
                "format": {
                    "name": "json",
                    "config": { "update_format": "insert_delete", "array": true }
                }
            }
        },
        "outputs": {
            "test_output1": {
                "stream": "test_output1",
                "transport": {
                    "name": "redis_output",
                    "config": {
                        "connection_string": server.url(),
                        "ssl_ca_location": ca_file.path(),
                        "ssl_client_pem": pki.client_cert_pem,
                        "ssl_client_key": pki.client_key_pem,
                    }
                },
                "format": {
                    "name": "json",
                    "config": { "key_fields": ["s", "id"] }
                }
            }
        }
    }))
    .unwrap();

    let (err_sender, err_receiver) = crossbeam::channel::unbounded();
    let controller = engine
        .controller(
            &TestCircuit::identity(basic_relation()),
            &config,
            Box::new(move |e, _| err_sender.send(e.to_string()).unwrap()),
        )
        .unwrap();
    controller.start();

    wait(
        || {
            let present: HashSet<String> = conn.keys("redis-tls:*").unwrap();
            keys.iter().all(|key| present.contains(key)) || !err_receiver.is_empty()
        },
        10_000,
    )
    .expect("timeout while waiting for the rows in Redis");
    assert_eq!(
        err_receiver.try_iter().collect::<Vec<_>>(),
        Vec::<String>::new()
    );

    for (key, record) in keys.iter().zip(&records) {
        let value: String = conn.get(key).unwrap();
        assert_eq!(&serde_json::from_str::<Value>(&value).unwrap(), record);
    }

    controller.stop().unwrap();
    let _: () = conn.del(&keys).unwrap();
}

/// Returns the `host:port` of the Redis server at [`redis_url`].
fn redis_address() -> String {
    let url = Url::parse(&redis_url()).unwrap();
    format!("{}:{}", url.host_str().unwrap(), url.port().unwrap_or(6379))
}

/// What a [`TlsServer`] does with the commands it decrypts.
pub enum Backend {
    /// Forwards them to the Redis server at this `host:port`.
    Redis(String),
    /// Answers each command with `+OK`.
    Ok,
}

/// A TLS server on a free port of `127.0.0.1`, for the TLS tests of the Redis
/// connector. It stops taking connections when it is dropped.
pub struct TlsServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
}

/// How long a [`TlsServer`] connection waits on one side before it looks at
/// the other side.
const POLL_INTERVAL: Duration = Duration::from_millis(5);

impl TlsServer {
    pub fn start(config: Arc<ServerConfig>, backend: Backend) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let backend = Arc::new(backend);
        let stop_clone = stop.clone();
        thread::spawn(move || {
            for stream in listener.incoming() {
                if stop_clone.load(Ordering::Acquire) {
                    break;
                }
                let Ok(stream) = stream else { continue };
                let config = config.clone();
                let backend = backend.clone();
                // An error ends only this connection. The client sees it.
                thread::spawn(move || serve(stream, config, &backend));
            }
        });
        Self { addr, stop }
    }

    /// Returns the `rediss://` URL of the server, with the credentials and
    /// database of [`redis_url`].
    pub fn url(&self) -> String {
        let mut url = Url::parse(&redis_url()).unwrap();
        url.set_scheme("rediss").unwrap();
        url.set_host(Some(&self.addr.ip().to_string())).unwrap();
        url.set_port(Some(self.addr.port())).unwrap();
        url.to_string()
    }
}

impl Drop for TlsServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        // Wake the accept loop, so that it sees `stop`.
        let _ = TcpStream::connect(self.addr);
    }
}

fn is_timeout(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
    )
}

/// Serves one TLS connection. Each socket has a read timeout, so that one
/// thread can move data in both directions.
fn serve(tcp: TcpStream, config: Arc<ServerConfig>, backend: &Backend) -> io::Result<()> {
    tcp.set_read_timeout(Some(POLL_INTERVAL))?;
    let mut tls = StreamOwned::new(
        ServerConnection::new(config).map_err(io::Error::other)?,
        tcp,
    );
    let mut redis = match backend {
        Backend::Redis(addr) => {
            let redis = TcpStream::connect(addr)?;
            redis.set_read_timeout(Some(POLL_INTERVAL))?;
            Some(redis)
        }
        Backend::Ok => None,
    };
    let mut commands = Vec::new();
    let mut buf = vec![0; 16 * 1024];
    loop {
        match tls.read(&mut buf) {
            Ok(0) => return Ok(()),
            Ok(n) => match &mut redis {
                Some(redis) => redis.write_all(&buf[..n])?,
                None => {
                    commands.extend_from_slice(&buf[..n]);
                    for _ in 0..take_commands(&mut commands) {
                        tls.write_all(b"+OK\r\n")?;
                    }
                    tls.flush()?;
                }
            },
            Err(e) if is_timeout(&e) => {}
            Err(e) => return Err(e),
        }
        if let Some(redis) = &mut redis {
            match redis.read(&mut buf) {
                Ok(0) => return Ok(()),
                Ok(n) => {
                    tls.write_all(&buf[..n])?;
                    tls.flush()?;
                }
                Err(e) if is_timeout(&e) => {}
                Err(e) => return Err(e),
            }
        }
    }
}

/// Removes the complete RESP commands from the start of `buf`, and returns
/// how many it removed. A client sends each command as an array of bulk
/// strings: `*<n>\r\n` and then `$<len>\r\n<bytes>\r\n` for each argument.
fn take_commands(buf: &mut Vec<u8>) -> usize {
    /// Returns the number after `prefix` on the line at `pos`, and the
    /// position after the line.
    fn line(buf: &[u8], pos: usize, prefix: u8) -> Option<(usize, usize)> {
        let end = pos + buf.get(pos..)?.windows(2).position(|w| w == b"\r\n")?;
        assert_eq!(buf[pos], prefix, "unexpected RESP input");
        let n = std::str::from_utf8(&buf[pos + 1..end]).ok()?.parse().ok()?;
        Some((n, end + 2))
    }

    let mut count = 0;
    let mut done = 0;
    'commands: while let Some((args, mut pos)) = line(buf, done, b'*') {
        for _ in 0..args {
            let Some((len, start)) = line(buf, pos, b'$') else {
                break 'commands;
            };
            pos = start + len + 2;
            if pos > buf.len() {
                break 'commands;
            }
        }
        count += 1;
        done = pos;
    }
    buf.drain(..done);
    count
}
