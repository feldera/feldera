//! Tests of the NATS input connector that reach no engine: configuration validation, the
//! checks of resume positions and replay ranges, and authentication. The connector suites
//! `nats_input` and `nats_pipeline` cover the connector with an engine.

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod auth_tests;
pub mod control_tests;
#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod custom_tests;
pub mod hardening_tests;
pub mod jetstream_proxy;
pub mod mock_tests;

#[cfg(any(test, feature = "testing"))]
#[deny(clippy::disallowed_methods)]
pub mod util {
    use super::jetstream_proxy::JetStreamProxy;
    use anyhow::{Result as AnyResult, bail};
    use async_nats::{ConnectOptions, jetstream};
    use feldera_adapterlib::test::{default_timeout, wait};
    use futures::TryStreamExt;
    use serde::Deserialize;
    use serde_json::Value as JsonValue;
    use std::{
        fs,
        future::Future,
        path::PathBuf,
        process::{Child, Command, Stdio},
        time::Duration,
    };
    use tempfile::TempDir;
    use tokio::runtime::Runtime;

    /// The JetStream stream that the NATS suites read.
    pub const STREAM_NAME: &str = "str";

    /// The subject of [`STREAM_NAME`].
    pub const SUBJECT_NAME: &str = "sub";

    /// The time limit of a request that must not fail on a slow machine.
    pub fn patient_timeout() -> Duration {
        default_timeout()
    }

    /// A running `nats-server`, killed when the guard is dropped.
    ///
    /// Each server owns a private scratch directory for its JetStream store and
    /// its ports file. Sharing either across servers breaks tests that run
    /// concurrently:
    ///
    /// - Servers starting at the same moment into one JetStream store directory
    ///   race on `mkdir $G/streams`, and the loser dies with
    ///   `Can't start JetStream`. The window is open only while that directory
    ///   does not yet exist, so the race showed up on fresh CI containers and
    ///   almost never on a developer machine.
    /// - A ports file is named `nats-server_<pid>.ports`, and a server killed by
    ///   SIGKILL leaves its file behind. A later server assigned the same pid
    ///   then finds the stale file and reports the dead server's port.
    pub struct ProcessKillGuard {
        process: Child,
        /// Holds the JetStream store, the ports file, and the server log.
        /// Deleted after `process` has been killed and reaped.
        _scratch: TempDir,
        /// Read only by the tests of this module, which check that no two servers share it.
        #[cfg_attr(not(test), allow(dead_code))]
        store_dir: PathBuf,
        ports_file: PathBuf,
        log_path: PathBuf,
    }

    impl ProcessKillGuard {
        /// Wait until the server reports the address it bound.
        ///
        /// `nats-server` writes its ports file only after binding the client
        /// port, so the file proves *this* server owns the port. A TCP probe
        /// would not: it also succeeds against an unrelated server that already
        /// held the port.
        fn wait_until_ready(&mut self) -> AnyResult<String> {
            let mut addr = None;
            let mut exit_status = None;
            // The outcome is in `addr` and `exit_status`.
            let _ = wait("the server to start", || {
                // Check for the exit before parsing, so a server that became
                // ready and then died still counts as started. Parsing on every
                // poll also tolerates reading the file while it is still being
                // written: a partial read simply does not parse yet.
                exit_status = self.process.try_wait().transpose();
                addr = fs::read_to_string(&self.ports_file)
                    .ok()
                    .and_then(|content| parse_ports_file(&content));
                addr.is_some() || exit_status.is_some()
            });
            match (addr, exit_status.transpose()?) {
                (Some(addr), _) => Ok(addr),
                (None, Some(status)) => bail!(
                    "nats-server exited with {status} before it became ready; log:\n{}",
                    self.log()
                ),
                (None, None) => bail!(
                    "nats-server did not report a bound port; log:\n{}",
                    self.log()
                ),
            }
        }

        fn log(&self) -> String {
            fs::read_to_string(&self.log_path).unwrap_or_else(|e| format!("<unreadable: {e}>"))
        }
    }

    impl Drop for ProcessKillGuard {
        fn drop(&mut self) {
            let _ = self.process.kill();
            let _ = self.process.wait();
        }
    }

    /// Extract the first client address from a `nats-server` ports file.
    /// Returns `None` while the file is empty or incomplete.
    fn parse_ports_file(content: &str) -> Option<String> {
        #[derive(Deserialize)]
        struct PortsData {
            nats: Vec<String>,
        }

        serde_json::from_str::<PortsData>(content)
            .ok()?
            .nats
            .into_iter()
            .next()
    }

    /// Spawn a JetStream-enabled `nats-server` on `port` and wait until it binds.
    ///
    /// `port` is a `nats-server` port argument: a TCP port, or `-1` to let the
    /// operating system choose one. `extra_args` are appended to the command
    /// line (e.g. authorization flags). Returns the guard and the bound
    /// address.
    fn spawn_nats_server(port: &str, extra_args: &[&str]) -> AnyResult<(ProcessKillGuard, String)> {
        let nats_ip_addr = "127.0.0.1";

        let scratch = TempDir::new()?;
        let store_dir = scratch.path().join("jetstream");
        let ports_file_dir = scratch.path().join("ports");
        let log_path = scratch.path().join("nats-server.log");
        fs::create_dir_all(&store_dir)?;
        fs::create_dir_all(&ports_file_dir)?;

        let log = fs::File::create(&log_path)?;
        let process = Command::new("nats-server")
            .arg("-a")
            .arg(nats_ip_addr)
            .arg("-p")
            .arg(port)
            .arg("--ports_file_dir")
            .arg(&ports_file_dir)
            .arg("--jetstream")
            .arg("--store_dir")
            .arg(&store_dir)
            .args(extra_args)
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .spawn()?;

        let ports_file = ports_file_dir.join(format!("nats-server_{}.ports", process.id()));
        let mut guard = ProcessKillGuard {
            process,
            _scratch: scratch,
            store_dir,
            ports_file,
            log_path,
        };

        // On error the guard is dropped here, which kills the server.
        let addr = guard.wait_until_ready()?;
        Ok((guard, addr))
    }

    pub fn start_nats_and_get_address() -> AnyResult<(ProcessKillGuard, String)> {
        start_nats_with_args(&[])
    }

    /// Like [`start_nats_and_get_address`], with extra `nats-server` command
    /// line arguments (e.g. a configuration file).
    pub fn start_nats_with_args(extra_args: &[&str]) -> AnyResult<(ProcessKillGuard, String)> {
        const RANDOM_PORT: &str = "-1";
        spawn_nats_server(RANDOM_PORT, extra_args)
    }

    /// Connects to the server at `nats_url`. No request of the returned context
    /// fails because the machine is slow.
    async fn connect(nats_url: &str) -> AnyResult<jetstream::Context> {
        let client = ConnectOptions::new()
            .connection_timeout(patient_timeout())
            .request_timeout(Some(patient_timeout()))
            .connect(nats_url)
            .await?;
        let mut js = jetstream::new(client);
        js.set_timeout(patient_timeout());
        Ok(js)
    }

    /// A running server and the test's own connection to it.
    struct NatsServer {
        _process: ProcessKillGuard,
        url: String,
        js: jetstream::Context,
    }

    impl NatsServer {
        fn start(rt: &Runtime) -> AnyResult<Self> {
            let (_process, url) = start_nats_and_get_address()?;
            let js = rt.block_on(connect(&url))?;
            Ok(Self { _process, url, js })
        }

        /// Creates the stream [`STREAM_NAME`] on [`SUBJECT_NAME`].
        async fn create_stream(&self) -> AnyResult<()> {
            self.js
                .create_stream(jetstream::stream::Config {
                    name: STREAM_NAME.to_string(),
                    subjects: vec![SUBJECT_NAME.to_string()],
                    storage: jetstream::stream::StorageType::Memory,
                    ..Default::default()
                })
                .await?;
            Ok(())
        }

        async fn publish(&self, records: &[JsonValue]) -> AnyResult<()> {
            for record in records {
                let ack = self.js.publish(SUBJECT_NAME, record.to_string().into());
                ack.await?.await?;
            }
            Ok(())
        }
    }

    /// A `nats-server` with a [`JetStreamProxy`] in front of it. Connectors
    /// connect to the proxy, while the test's own requests go to the server.
    pub struct NatsFixture {
        pub proxy: JetStreamProxy,
        /// The proxy forwards new connections to the last one.
        servers: Vec<NatsServer>,
        rt: Runtime,
    }

    impl NatsFixture {
        pub fn start() -> AnyResult<Self> {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?;
            let proxy = JetStreamProxy::start(&rt)?;
            let server = NatsServer::start(&rt)?;
            proxy.set_upstream(Some(&server.url));
            Ok(Self {
                proxy,
                servers: vec![server],
                rt,
            })
        }

        fn server(&self) -> &NatsServer {
            self.servers.last().expect("the server was killed")
        }

        /// The address of the server itself, without the proxy.
        pub fn server_url(&self) -> &str {
            &self.server().url
        }

        /// The test's own connection to the server.
        pub fn js(&self) -> &jetstream::Context {
            &self.server().js
        }

        pub fn block_on<F: Future>(&self, future: F) -> F::Output {
            self.rt.block_on(future)
        }

        /// Kills the server. The proxy then closes each connection.
        pub fn kill_server(&mut self) {
            self.proxy.set_upstream(None);
            self.servers.clear();
        }

        /// Puts a new server behind the proxy, with a new stream that already
        /// holds `records`, so a connector never sees a part of them. The
        /// previous server keeps running, to answer the requests that it has
        /// already received.
        pub fn replace_server(&mut self, records: &[JsonValue]) -> AnyResult<()> {
            let server = NatsServer::start(&self.rt)?;
            self.rt.block_on(server.create_stream())?;
            self.rt.block_on(server.publish(records))?;
            self.proxy.set_upstream(Some(&server.url));
            self.servers.push(server);
            Ok(())
        }

        /// Creates the stream [`STREAM_NAME`] on [`SUBJECT_NAME`].
        pub fn create_stream(&self) -> AnyResult<()> {
            self.block_on(self.server().create_stream())
        }

        pub fn delete_stream(&self) -> AnyResult<()> {
            self.block_on(self.js().delete_stream(STREAM_NAME))?;
            Ok(())
        }

        pub fn purge_stream(&self) -> AnyResult<()> {
            self.block_on(async {
                self.js().get_stream(STREAM_NAME).await?.purge().await?;
                Ok(())
            })
        }

        pub fn publish(&self, records: &[JsonValue]) -> AnyResult<()> {
            self.block_on(self.server().publish(records))
        }

        /// The messages in the stream, oldest first.
        pub fn messages(&self) -> AnyResult<Vec<jetstream::message::StreamMessage>> {
            self.block_on(async {
                let stream = self.js().get_stream(STREAM_NAME).await?;
                let state = &stream.cached_info().state;
                let mut messages = Vec::new();
                for sequence in state.first_sequence..=state.last_sequence {
                    messages.push(stream.get_raw_message(sequence).await?);
                }
                Ok(messages)
            })
        }

        /// The consumers that exist on the stream, as seen by the server.
        pub fn consumers(&self) -> AnyResult<Vec<jetstream::consumer::Info>> {
            self.block_on(async {
                let stream = self.js().get_stream(STREAM_NAME).await?;
                Ok(stream.consumers().try_collect().await?)
            })
        }

        /// Deletes every consumer on the stream, as an operator cleaning up
        /// consumers by name prefix would.
        pub fn delete_consumers(&self) -> AnyResult<()> {
            for info in self.consumers()? {
                self.block_on(
                    self.js()
                        .delete_consumer_from_stream(&info.name, STREAM_NAME),
                )?;
            }
            Ok(())
        }
    }

    /// The number of consumers that a connector created and neither deleted nor
    /// gave up. `metric` reads the connector's metrics by name.
    pub fn abandoned_consumers(metric: impl Fn(&str) -> f64) -> f64 {
        metric("input_connector_nats_consumers_created_total")
            - metric("input_connector_nats_consumers_deleted_total")
            - metric("input_connector_nats_consumer_delete_failures_total")
    }

    /// Tests for the server-spawning helpers themselves. Every NATS test depends
    /// on them, so a silent failure here surfaces as an unrelated timeout in
    /// whichever test happened to run.
    #[cfg(test)]
    #[deny(clippy::disallowed_methods)]
    mod tests {
        use super::*;

        /// A server that cannot bind its port must be reported as a failure.
        ///
        /// `Command::spawn` succeeds even when the server dies immediately after,
        /// so returning the guard unchecked left tests talking to whichever
        /// process actually held the port.
        #[test]
        fn start_fails_when_port_is_taken() {
            let (_holder, addr) = start_nats_and_get_address().unwrap();
            let (_, port) = addr.rsplit_once(':').unwrap();

            let error = spawn_nats_server(port, &[])
                .err()
                .expect("starting a second server on a taken port must fail");
            let text = format!("{error:#}");
            assert!(
                text.contains("address already in use"),
                "error should include the server log explaining the failure, got: {text}"
            );
        }

        /// Servers must not share the directories they write into, for the
        /// reasons given on [`ProcessKillGuard`].
        ///
        /// Asserted structurally rather than by observing a race: both races are
        /// timing- and pid-dependent, so a test that waited to see one would pass
        /// while the defect was still present.
        #[test]
        fn servers_do_not_share_directories() {
            let (first, _) = start_nats_and_get_address().unwrap();
            let (second, _) = start_nats_and_get_address().unwrap();

            assert_ne!(
                first.store_dir, second.store_dir,
                "servers must not share a JetStream store directory"
            );
            assert_ne!(
                first.ports_file.parent(),
                second.ports_file.parent(),
                "servers must not share a ports file directory"
            );
        }

        /// Servers started at the same moment must all come up on distinct ports.
        #[test]
        fn concurrent_servers_start_independently() {
            const SERVERS: usize = 16;

            let barrier = std::sync::Barrier::new(SERVERS);
            let servers: Vec<_> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..SERVERS)
                    .map(|_| {
                        scope.spawn(|| {
                            barrier.wait();
                            start_nats_and_get_address()
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|handle| handle.join().expect("spawn thread panicked"))
                    .collect()
            });

            let mut addrs = Vec::new();
            for server in &servers {
                match server {
                    Ok((_guard, addr)) => addrs.push(addr.clone()),
                    Err(error) => panic!("concurrent server failed to start: {error:#}"),
                }
            }

            addrs.sort();
            addrs.dedup();
            assert_eq!(addrs.len(), SERVERS, "servers must bind distinct ports");
        }

        #[test]
        fn parse_ports_file_rejects_incomplete_content() {
            // A server writes its ports file after startup; polling can observe
            // it empty or half-written, which must read as "not ready yet"
            // rather than as an error or a bogus address.
            assert_eq!(parse_ports_file(""), None);
            assert_eq!(parse_ports_file("{\"nats\":[\"nats://127.0"), None);
            assert_eq!(parse_ports_file("{\"nats\":[]}"), None);
            assert_eq!(
                parse_ports_file("{\"nats\":[\"nats://127.0.0.1:4222\"]}"),
                Some("nats://127.0.0.1:4222".to_string())
            );
        }
    }
}
