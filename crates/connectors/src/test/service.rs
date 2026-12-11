//! The services outside the test binary that suite cases use, and a probe that tells whether
//! a service answers.

use std::ffi::OsString;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::OnceLock;
use std::time::Duration;

use feldera_types::transport::kafka::default_redpanda_server;
use url::Url;

/// How long a probe waits for a service to take a connection.
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// The port of a Kafka broker whose address names none.
const KAFKA_PORT: u16 = 9092;

/// A service outside the test binary that a suite case uses.
///
/// A case names its services with `#[engine_test(services(...))]`. On an engine that asks for
/// it ([`ConnectorTestEngine::skip_absent_services`]), the harness ignores a case whose service
/// does not answer. The probe looks for each service where its cases look: at the address in
/// an environment variable, or at the cases' default address.
///
/// [`ConnectorTestEngine::skip_absent_services`]: feldera_adapterlib::test::ConnectorTestEngine::skip_absent_services
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Service {
    /// A Kafka broker: one of the brokers in `REDPANDA_BROKERS`, by default `localhost:9092`.
    Kafka,
    /// A Postgres server at `POSTGRES_URL`, by default
    /// `postgres://postgres:password@localhost:5432`.
    Postgres,
    /// A Postgres server that takes TLS connections at `POSTGRES_SSL_URL`, by default
    /// `postgres://postgres:secret@localhost:5432/postgres`, whose CA certificate
    /// `POSTGRES_SSL_CA_PEM` or `POSTGRES_SSL_CA_LOCATION` holds. Without the certificate the
    /// service counts as absent.
    PostgresTls,
    /// DynamoDB Local at `DYNAMODB_ENDPOINT`, by default `http://127.0.0.1:8000`.
    DynamoDbLocal,
    /// The `nats-server` binary on `PATH`. The cases start their own servers.
    Nats,
    /// A Redis server at `REDIS_URL`, by default `redis://localhost:6379/0`.
    Redis,
    /// An S3 server, such as MinIO, at `FELDERA_ICEBERG_S3_ENDPOINT`, by default
    /// `http://localhost:9000`.
    S3,
    /// The Pub/Sub emulator at `PUBSUB_EMULATOR_HOST`, by default `127.0.0.1:8685`.
    PubSubEmulator,
    /// An S2-compatible server (such as `s2-lite`) at `S2_ENDPOINT`, by default
    /// `http://127.0.0.1:8080`.
    S2,
}

impl Service {
    /// Every service, in the order of declaration.
    pub const ALL: [Service; 9] = [
        Service::Kafka,
        Service::Postgres,
        Service::PostgresTls,
        Service::DynamoDbLocal,
        Service::Nats,
        Service::Redis,
        Service::S3,
        Service::PubSubEmulator,
        Service::S2,
    ];

    /// Returns where the cases find the service: its address, or for [`Service::Nats`], the
    /// name of the binary.
    pub fn address(self) -> String {
        match self {
            Service::Kafka => default_redpanda_server(),
            Service::Postgres => env_or(
                "POSTGRES_URL",
                "postgres://postgres:password@localhost:5432",
            ),
            Service::PostgresTls => env_or(
                "POSTGRES_SSL_URL",
                "postgres://postgres:secret@localhost:5432/postgres",
            ),
            Service::DynamoDbLocal => std::env::var("DYNAMODB_ENDPOINT")
                .ok()
                .filter(|endpoint| !endpoint.trim().is_empty())
                .unwrap_or_else(|| "http://127.0.0.1:8000".to_string()),
            Service::Nats => "nats-server".to_string(),
            Service::Redis => env_or("REDIS_URL", "redis://localhost:6379/0"),
            Service::S3 => env_or("FELDERA_ICEBERG_S3_ENDPOINT", "http://localhost:9000"),
            Service::PubSubEmulator => env_or("PUBSUB_EMULATOR_HOST", "127.0.0.1:8685"),
            Service::S2 => env_or("S2_ENDPOINT", "http://127.0.0.1:8080"),
        }
    }

    /// Returns `true` if the service answers. A process probes each service once.
    pub fn is_present(self) -> bool {
        static PRESENT: [OnceLock<bool>; Service::ALL.len()] =
            [const { OnceLock::new() }; Service::ALL.len()];
        *PRESENT[self as usize].get_or_init(|| self.probe())
    }

    /// Probes the service at its [`Service::address`].
    fn probe(self) -> bool {
        let address = self.address();
        match self {
            Service::Kafka => address
                .split(',')
                .any(|broker| answers(&with_port(broker.trim(), KAFKA_PORT))),
            Service::Nats => on_path(&address, std::env::var_os("PATH")),
            Service::PubSubEmulator => answers(&address),
            Service::PostgresTls => {
                names_a_ca(|name| std::env::var_os(name))
                    && url_endpoint(&address).is_some_and(|endpoint| answers(&endpoint))
            }
            Service::Postgres | Service::DynamoDbLocal | Service::Redis | Service::S3 => {
                url_endpoint(&address).is_some_and(|endpoint| answers(&endpoint))
            }
            Service::S2 => Url::parse(&address).ok().is_some_and(|url| {
                let Some(endpoint) = url_endpoint(&address) else {
                    return false;
                };
                match url.scheme() {
                    "http" => s2_answers(&endpoint),
                    "https" => answers(&endpoint),
                    _ => false,
                }
            }),
        }
    }
}

/// Returns `true` if `var`, a lookup of environment variables, names the CA certificate of a
/// TLS-enabled Postgres server, which the cases that connect over TLS need.
fn names_a_ca(var: impl Fn(&str) -> Option<OsString>) -> bool {
    ["POSTGRES_SSL_CA_PEM", "POSTGRES_SSL_CA_LOCATION"]
        .into_iter()
        .any(|name| var(name).is_some_and(|value| !value.is_empty()))
}

/// Returns the value of the environment variable `name`, or `default` if it is not set.
fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

/// Returns `address` with `port` if it names no port.
fn with_port(address: &str, port: u16) -> String {
    match address.rsplit_once(':') {
        Some((_, named)) if named.parse::<u16>().is_ok() => address.to_string(),
        _ => format!("{address}:{port}"),
    }
}

/// Returns the `host:port` that `url` names, with the usual port of its scheme if it names
/// none.
fn url_endpoint(url: &str) -> Option<String> {
    let url = Url::parse(url).ok()?;
    let host = url.host_str()?;
    let port = url.port_or_known_default().or(match url.scheme() {
        "postgres" | "postgresql" => Some(5432),
        "redis" | "rediss" => Some(6379),
        _ => None,
    })?;
    Some(format!("{host}:{port}"))
}

/// Returns `true` if a server takes a TCP connection at `endpoint`, a `host:port`.
fn answers(endpoint: &str) -> bool {
    endpoint.to_socket_addrs().is_ok_and(|mut addresses| {
        addresses.any(|address| TcpStream::connect_timeout(&address, PROBE_TIMEOUT).is_ok())
    })
}

/// Returns `true` if an S2 server responds with HTTP 2xx to `GET /health` at `endpoint`.
///
/// Checking `/health` rather than a bare TCP connect avoids false positives from
/// other local services (such as Feldera's `pipeline-manager`, which also defaults
/// to port 8080 and exposes `/healthz` instead of `/health`).
fn s2_answers(endpoint: &str) -> bool {
    let Ok(addresses) = endpoint.to_socket_addrs() else {
        return false;
    };
    for address in addresses {
        let Ok(mut stream) = TcpStream::connect_timeout(&address, PROBE_TIMEOUT) else {
            continue;
        };
        let _ = stream.set_read_timeout(Some(PROBE_TIMEOUT));
        let _ = stream.set_write_timeout(Some(PROBE_TIMEOUT));
        let request =
            format!("GET /health HTTP/1.1\r\nHost: {endpoint}\r\nConnection: close\r\n\r\n");
        if stream.write_all(request.as_bytes()).is_err() {
            continue;
        }
        let mut buf = [0u8; 64];
        let mut len = 0;
        while len < buf.len() {
            match stream.read(&mut buf[len..]) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    len += n;
                    if buf[..len].contains(&b'\n') {
                        break;
                    }
                }
            }
        }
        if is_http_2xx(&buf[..len]) {
            return true;
        }
    }
    false
}

fn is_http_2xx(response: &[u8]) -> bool {
    let Some(line_end) = response.iter().position(|&b| b == b'\n') else {
        return false;
    };
    let line = response[..line_end]
        .strip_suffix(b"\r")
        .unwrap_or(&response[..line_end]);
    let Some(rest) = line
        .strip_prefix(b"HTTP/1.1 ")
        .or_else(|| line.strip_prefix(b"HTTP/1.0 "))
    else {
        return false;
    };
    matches!(
        rest.split(|&b| b == b' ').next().unwrap_or_default(),
        [b'2', b'0'..=b'9', b'0'..=b'9']
    )
}

/// Returns `true` if a directory in `path`, a value of `PATH`, holds a file named `binary`.
fn on_path(binary: &str, path: Option<OsString>) -> bool {
    path.is_some_and(|path| {
        std::env::split_paths(&path).any(|directory| directory.join(binary).is_file())
    })
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::net::TcpListener;
    use std::path::Path;

    use super::{Service, answers, names_a_ca, on_path, s2_answers, url_endpoint, with_port};

    /// A probe finds a server that listens, and no server where none listens.
    #[test]
    fn a_probe_finds_a_listening_server() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        assert!(answers(&endpoint));
        drop(listener);
        assert!(!answers(&endpoint));
        // An address without a port names no server.
        assert!(!answers("localhost"));
    }

    /// A broker without a port gets the Kafka port, and a broker with one keeps it.
    #[test]
    fn a_broker_without_a_port_gets_the_kafka_port() {
        assert_eq!(with_port("localhost", 9092), "localhost:9092");
        assert_eq!(with_port("localhost:19092", 9092), "localhost:19092");
        assert_eq!(with_port("kafka.example", 9092), "kafka.example:9092");
    }

    /// A URL gives its host and port, or the usual port of its scheme.
    #[test]
    fn a_url_gives_its_endpoint() {
        assert_eq!(
            url_endpoint("postgres://postgres:password@localhost:5432").as_deref(),
            Some("localhost:5432")
        );
        assert_eq!(
            url_endpoint("postgres://db.example/postgres").as_deref(),
            Some("db.example:5432")
        );
        assert_eq!(
            url_endpoint("redis://localhost/0").as_deref(),
            Some("localhost:6379")
        );
        assert_eq!(
            url_endpoint("http://127.0.0.1:8000").as_deref(),
            Some("127.0.0.1:8000")
        );
        assert_eq!(url_endpoint("http://minio").as_deref(), Some("minio:80"));
        assert_eq!(url_endpoint("unknown://host"), None);
        assert_eq!(url_endpoint("not a url"), None);
    }

    /// A binary is on `PATH` when one of its directories holds it.
    #[test]
    fn a_binary_on_the_path_is_found() {
        let with = tempfile::tempdir().unwrap();
        let without = tempfile::tempdir().unwrap();
        File::create(with.path().join("nats-server")).unwrap();
        let path = |directories: &[&Path]| Some(std::env::join_paths(directories).unwrap());
        assert!(on_path("nats-server", path(&[without.path(), with.path()])));
        assert!(!on_path("nats-server", path(&[without.path()])));
        assert!(!on_path("nats-server", None));
    }

    /// A TLS-enabled Postgres server needs a CA certificate, in either variable.
    #[test]
    fn a_tls_postgres_server_needs_a_ca() {
        let only = |set: &'static str, value: &'static str| {
            move |name: &str| (name == set).then(|| value.into())
        };
        assert!(names_a_ca(only("POSTGRES_SSL_CA_PEM", "-----BEGIN")));
        assert!(names_a_ca(only("POSTGRES_SSL_CA_LOCATION", "/ca.pem")));
        assert!(!names_a_ca(only("POSTGRES_SSL_CA_LOCATION", "")));
        assert!(!names_a_ca(only("POSTGRES_SSL_URL", "postgres://host")));
    }

    /// `Service::ALL` lists each service once, in the order of declaration, which the cache
    /// of `Service::is_present` relies on.
    #[test]
    fn all_lists_each_service_in_order() {
        for (index, service) in Service::ALL.into_iter().enumerate() {
            assert_eq!(service as usize, index, "{service:?}");
        }
    }

    /// The S2 probe sends `GET /health`, accepts HTTP 2xx, rejects 404 (such as another
    /// service bound to port 8080), and returns false when nothing listens.
    #[test]
    fn s2_probe_checks_health_endpoint() {
        use std::io::{Read, Write};

        let spawn_responder = |response: &'static [u8]| {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let thread = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut req = [0u8; 256];
                let n = stream.read(&mut req).unwrap();
                assert!(
                    req[..n].starts_with(b"GET /health HTTP/1.1\r\n"),
                    "unexpected probe request: {:?}",
                    String::from_utf8_lossy(&req[..n])
                );
                let _ = stream.write_all(response);
            });
            (addr, thread)
        };

        let (ok_addr, ok_thread) =
            spawn_responder(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK");
        assert!(s2_answers(&ok_addr));
        ok_thread.join().unwrap();

        let (not_found_addr, not_found_thread) =
            spawn_responder(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
        assert!(!s2_answers(&not_found_addr));
        not_found_thread.join().unwrap();

        let unused = TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_addr = unused.local_addr().unwrap().to_string();
        drop(unused);
        assert!(!s2_answers(&closed_addr));
    }
}
