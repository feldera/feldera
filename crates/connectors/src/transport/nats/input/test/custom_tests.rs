use super::super::ConnectorError;
use crate::transport::input_transport_config_to_endpoint;
use crate::transport::nats::input::test::util;
use async_nats::jetstream;
use feldera_types::config::InputEndpointConfig;
use feldera_types::secret_resolver::default_secrets_directory;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

// ---------------------------------------------------------------------------
// Configuration Validation
// ---------------------------------------------------------------------------

/// Builds a NATS input config with `key: value` inserted at the transport
/// config level, and runs it through configuration validation.
fn validate_config_with(key: &str, value: serde_json::Value) -> Result<(), String> {
    let mut config = json!({
        "stream": "test_input",
        "transport": {
            "name": "nats_input",
            "config": {
                "connection_config": {
                    "server_url": "nats://127.0.0.1:4222",
                },
                "stream_name": "some_stream",
                "consumer_config": {
                    "deliver_policy": "All",
                },
            },
        },
        "format": {
            "name": "json",
            "config": {
                "update_format": "raw",
            },
        },
    });
    config["transport"]["config"][key] = value;

    let config: InputEndpointConfig = serde_json::from_value(config).unwrap();
    input_transport_config_to_endpoint(
        &config.connector_config.transport,
        "",
        default_secrets_directory(),
        None,
        &Arc::default(),
    )
    .map(|_| ())
    .map_err(|err| format!("{err:#}"))
}

/// Input validation reports the endpoint reference for a timeout below one second.
#[test]
fn new_redacts_invalid_inactivity_timeout() {
    use crate::transport::nats::NatsInputEndpoint;
    use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
    use feldera_types::secret_redaction::SecretRedactor;

    let timeout = "125ms345us";
    let reference = "${secret:kubernetes:nats-input/inactivity}";
    let redactor = Arc::new(SecretRedactor::new());
    redactor.register(reference, timeout);
    let config = serde_json::from_value(json!({
        "connection_config": {"server_url": "nats://localhost"},
        "stream_name": "orders",
        "consumer_config": {"deliver_policy": "All"},
        "inactivity_timeout": timeout,
    }))
    .unwrap();
    let error = NatsInputEndpoint::new(config, redactor)
        .err()
        .expect("invalid timeout");
    let diagnostic = error.downcast_ref::<ConnectorDiagnostic>().unwrap();
    assert_eq!(
        diagnostic.message(),
        format!(
            "Invalid NATS input configuration: `inactivity_timeout` is {reference}, but it must be at least 1 second; raise it, for example to `30s`"
        )
    );
}

/// Loopback port 1 refuses the connection, so runtime URL redaction needs no
/// server.  The connector retries, so the check is on its health description.
#[test]
fn runtime_connect_error_redacts_server_url() {
    use crate::transport::nats::NatsInputEndpoint;
    use crate::transport::{InputReaderCommand, TransportInputEndpoint};
    use feldera_adapterlib::ConnectorMetadata;
    use feldera_adapterlib::catalog::StagedBuffers;
    use feldera_adapterlib::format::{InputBuffer, ParseError, Parser, Splitter};
    use feldera_adapterlib::test::{MockInputConsumer, wait};
    use feldera_types::program_schema::Relation;
    use feldera_types::secret_redaction::SecretRedactor;

    struct UnusedParser;
    impl Parser for UnusedParser {
        fn parse(
            &mut self,
            _: &[u8],
            _: Option<ConnectorMetadata>,
        ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
            unreachable!()
        }

        fn stage(&self, _: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
            unreachable!()
        }

        fn splitter(&self) -> Box<dyn Splitter> {
            Box::new(crate::format::SpongeSplitter)
        }

        fn fork(&self) -> Box<dyn Parser> {
            Box::new(Self)
        }
    }

    let reference = "${secret:kubernetes:nats-input/server-url}";
    let connect_error = |url: &str| {
        let redactor = Arc::new(SecretRedactor::new());
        redactor.register(reference, url);
        let config = serde_json::from_value(json!({
            "connection_config": {"server_url": url, "connection_timeout": "1s"},
            "retry_interval": "5s",
            "retry_max_interval": "5s",
            "stream_name": "orders",
            "consumer_config": {"deliver_policy": "All"},
        }))
        .unwrap();
        let endpoint = NatsInputEndpoint::new(config, redactor).unwrap();
        let consumer = MockInputConsumer::new();
        consumer.on_error(Some(Box::new(|_, _| {})));
        let reader = endpoint
            .open(
                Box::new(consumer.clone()),
                Box::new(UnusedParser),
                Relation::empty(),
                None,
            )
            .unwrap();
        reader.request(InputReaderCommand::Extend);
        // The connector retries, so it reports the failure in its health.
        let description = || {
            consumer
                .state()
                .health
                .iter()
                .find_map(|health| health.description.clone())
        };
        wait(|| description().is_some(), 30_000)
            .expect("NATS did not report the connection failure");
        description().unwrap()
    };
    for url in [
        "nats://127.0.0.1:1",
        "nats://svc:private-password@127.0.0.1:1",
        "nats://svc:private-password@127.0.0.1:1?token=private-query-token",
    ] {
        let description = connect_error(url);
        assert!(
            description.contains("NATS initialization failed"),
            "{description}"
        );
        assert!(description.contains(reference), "{description}");
        for secret in ["127.0.0.1", "private-password", "private-query-token"] {
            assert!(!description.contains(secret), "{description}");
        }
    }
}

/// An inactivity timeout below one second is rejected early by configuration
/// validation, whether written as `inactivity_timeout` or as the bare number
/// of seconds its `inactivity_timeout_secs` spelling took.
#[test]
fn test_nats_inactivity_timeout_below_one_second_rejected() {
    // `500ms` is the case a zero check would miss: the setting now holds a
    // `Duration`, so "below one second" is a wider set than "zero".
    for (key, value) in [
        ("inactivity_timeout", json!("0s")),
        ("inactivity_timeout", json!("500ms")),
        ("inactivity_timeout_secs", json!(0)),
    ] {
        let err_msg = validate_config_with(key, value.clone())
            .expect_err(&format!("Expected `{key}: {value}` to be rejected"));
        // Both spellings reach one setting, so the error names that setting
        // rather than the key the user happened to type.
        assert!(
            err_msg.contains("`inactivity_timeout`"),
            "Error message should name `inactivity_timeout`, got: {err_msg}"
        );
    }
}

/// A retry interval below one second is rejected early by configuration
/// validation, whether written as `retry_interval` or as the bare number of
/// seconds its `retry_interval_secs` spelling took.
#[test]
fn test_nats_retry_interval_below_one_second_rejected() {
    // `500ms` is the case a zero check would miss: the setting now holds a
    // `Duration`, so "below one second" is a wider set than "zero".
    for (key, value) in [
        ("retry_interval", json!("0s")),
        ("retry_interval", json!("500ms")),
        ("retry_interval_secs", json!(0)),
    ] {
        let err_msg = validate_config_with(key, value.clone())
            .expect_err(&format!("Expected `{key}: {value}` to be rejected"));
        // Both spellings reach one setting, so the error names that setting
        // rather than the key the user happened to type.
        assert!(
            err_msg.contains("`retry_interval`"),
            "Error message should name `retry_interval`, got: {err_msg}"
        );
    }
}

// ---------------------------------------------------------------------------
// Validation Error Classification
// ---------------------------------------------------------------------------
//
// These tests verify that `validate_resume_position` and `validate_replay_range`
// classify errors correctly:
//   - Transient I/O errors (server down) → ConnectorError::Retryable
//   - Logical failures (out of bounds)   → ConnectorError::Fatal
//   - Valid inputs                        → Ok

const STREAM: &str = "validation_test_stream";
const SUBJECT: &str = "validation_test_subject";

/// Lightweight test harness for validation functions.
///
/// Manages a NATS server, JetStream context, and tokio runtime. The context
/// is created once during `start()` and survives `kill_server()`, so tests
/// can verify behavior against a dead server.
struct NatsTestFixture {
    _guard: Option<util::ProcessKillGuard>,
    url: String,
    js: jetstream::Context,
    rt: tokio::runtime::Runtime,
}

impl NatsTestFixture {
    /// Start a NATS server, create the test stream, and connect a JetStream context.
    fn start() -> Self {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (guard, url) = util::start_nats_and_get_address().unwrap();
        let js = rt.block_on(async {
            util::create_stream(&url, STREAM, SUBJECT).await.unwrap();
            let client = util::wait_for_nats_ready(&url, Duration::from_secs(5))
                .await
                .unwrap();
            jetstream::new(client)
        });
        Self {
            _guard: Some(guard),
            url,
            js,
            rt,
        }
    }

    /// Publish `n` dummy JSON messages to the test subject.
    fn publish(&self, n: usize) {
        let msgs: Vec<_> = (0..n).map(|i| serde_json::json!({"x": i})).collect();
        self.rt.block_on(async {
            for msg in &msgs {
                let ack = self
                    .js
                    .publish(
                        SUBJECT.to_string(),
                        serde_json::to_string(msg).unwrap().into(),
                    )
                    .await
                    .unwrap();
                ack.await.unwrap();
            }
        });
    }

    /// Purge all messages from the test stream.
    fn purge(&self) {
        self.rt.block_on(async {
            let stream = self.js.get_stream(STREAM).await.unwrap();
            stream.purge().await.unwrap();
        });
    }

    /// Kill the NATS server. The JetStream context remains usable for
    /// testing — subsequent operations will fail with transient I/O errors.
    fn kill_server(&mut self) {
        self._guard.take();
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A replay whose record fails to flush reports one fatal error and stops: it
/// parses no more messages.
#[test]
fn replay_flush_failure_is_fatal() {
    use crate::transport::TransportInputEndpoint;
    use crate::transport::nats::NatsInputEndpoint;
    use anyhow::{Result as AnyResult, anyhow};
    use feldera_adapterlib::ConnectorMetadata;
    use feldera_adapterlib::catalog::StagedBuffers;
    use feldera_adapterlib::format::{BufferSize, InputBuffer, ParseError, Parser, Splitter};
    use feldera_adapterlib::test::{MockInputConsumer, wait};
    use feldera_types::program_schema::Relation;
    use feldera_types::secret_redaction::SecretRedactor;
    use std::hash::Hasher;
    use std::sync::Mutex;

    /// Counts the messages that it parses, and gives each one a buffer that
    /// fails to flush.
    #[derive(Clone, Default)]
    struct FailingFlushParser(Arc<Mutex<usize>>);
    impl Parser for FailingFlushParser {
        fn parse(
            &mut self,
            _: &[u8],
            _: Option<ConnectorMetadata>,
        ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
            *self.0.lock().unwrap() += 1;
            (Some(Box::new(FailingFlushBuffer)), Vec::new())
        }
        fn stage(&self, _: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
            unreachable!()
        }
        fn splitter(&self) -> Box<dyn Splitter> {
            Box::new(crate::format::SpongeSplitter)
        }
        fn fork(&self) -> Box<dyn Parser> {
            Box::new(self.clone())
        }
    }

    struct FailingFlushBuffer;
    impl InputBuffer for FailingFlushBuffer {
        fn flush(&mut self) -> AnyResult<()> {
            Err(anyhow!("flush failed"))
        }
        fn len(&self) -> BufferSize {
            BufferSize {
                records: 1,
                bytes: 1,
            }
        }
        fn hash(&self, _: &mut dyn Hasher) {}
        fn take_some(&mut self, _: usize) -> Option<Box<dyn InputBuffer>> {
            None
        }
    }

    let nats = NatsTestFixture::start();
    nats.publish(3);
    let config = serde_json::from_value(json!({
        "connection_config": {"server_url": nats.url},
        "stream_name": STREAM,
        "consumer_config": {"deliver_policy": "All"},
    }))
    .unwrap();
    let endpoint = NatsInputEndpoint::new(config, Arc::new(SecretRedactor::new())).unwrap();
    let consumer = MockInputConsumer::new();
    let errors = Arc::new(Mutex::new(Vec::new()));
    consumer.on_error(Some(Box::new({
        let errors = errors.clone();
        move |fatal, error| errors.lock().unwrap().push((fatal, format!("{error:#}")))
    })));
    let parser = FailingFlushParser::default();
    let reader = endpoint
        .open(
            Box::new(consumer.clone()),
            Box::new(parser.clone()),
            Relation::empty(),
            None,
        )
        .unwrap();
    reader.replay(
        json!({"sequence_numbers": {"start": 1, "end": 4}}),
        rmpv::Value::Nil,
    );
    wait(|| !errors.lock().unwrap().is_empty(), 30_000).expect("the replay reported no error");
    // Give a replay that goes on time to parse the other messages.
    std::thread::sleep(Duration::from_secs(1));
    let errors = errors.lock().unwrap().clone();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].0, "the error is not fatal: {errors:?}");
    assert!(errors[0].1.contains("flush failed"), "{errors:?}");
    assert_eq!(*parser.0.lock().unwrap(), 1);
}

fn validate_resume(nats: &NatsTestFixture, cursor: u64) -> Result<(), ConnectorError> {
    nats.rt.block_on(super::super::validate_resume_position(
        &nats.js, STREAM, cursor,
    ))
}

fn validate_replay(
    nats: &NatsTestFixture,
    range: std::ops::Range<u64>,
) -> Result<(), ConnectorError> {
    nats.rt.block_on(super::super::validate_replay_range(
        &nats.js, STREAM, &range,
    ))
}

// -- Resume validation --

#[test]
fn test_nats_validate_resume_server_down_is_retryable() {
    let mut nats = NatsTestFixture::start();
    nats.publish(1);
    nats.kill_server();
    assert!(matches!(
        validate_resume(&nats, 1),
        Err(ConnectorError::Retryable(_))
    ));
}

#[test]
fn test_nats_validate_resume_before_head_is_fatal() {
    let nats = NatsTestFixture::start();
    nats.publish(5);
    nats.purge();
    nats.publish(3);
    // Stream first_sequence is now 6; cursor 2 is before that.
    assert!(matches!(
        validate_resume(&nats, 2),
        Err(ConnectorError::Fatal(_))
    ));
}

#[test]
fn test_nats_validate_resume_with_gap_from_tail_is_fatal() {
    let nats = NatsTestFixture::start();
    nats.publish(3);
    // Message 1,2,3 in stream, try resume from 5, so a gap.
    assert!(matches!(
        validate_resume(&nats, 5),
        Err(ConnectorError::Fatal(_))
    ));
}

/// A fresh start (resume_cursor=0) do not need any stream seqeunce validation
/// and should succeeds on an empty stream.
#[test]
fn test_nats_validate_resume_fresh_start_is_ok() {
    let nats = NatsTestFixture::start();
    assert!(validate_resume(&nats, 0).is_ok());
}

#[test]
fn test_nats_validate_resume_continue_is_ok() {
    let nats = NatsTestFixture::start();
    nats.publish(3);
    assert!(validate_resume(&nats, 3).is_ok());
}

// -- Replay validation --

#[test]
fn test_nats_validate_replay_server_down_is_retryable() {
    let mut nats = NatsTestFixture::start();
    nats.publish(1);
    nats.kill_server();
    assert!(matches!(
        validate_replay(&nats, 1..2),
        Err(ConnectorError::Retryable(_))
    ));
}

#[test]
fn test_nats_validate_replay_range_exceeds_tail_is_fatal() {
    let nats = NatsTestFixture::start();
    nats.publish(3);
    // last_sequence=3; requesting [1, 100) exceeds tail.
    assert!(matches!(
        validate_replay(&nats, 1..100),
        Err(ConnectorError::Fatal(_))
    ));
}

#[test]
fn test_nats_validate_replay_range_precedes_head_is_fatal() {
    let nats = NatsTestFixture::start();
    nats.publish(3);
    nats.purge();
    nats.publish(4);
    // Sequence in stream 4,5,6,7. Missing 1,2,3.
    assert!(matches!(
        validate_replay(&nats, 1..8),
        Err(ConnectorError::Fatal(_))
    ));
}

#[test]
fn test_nats_validate_replay_empty_range_is_ok() {
    let nats = NatsTestFixture::start();
    assert!(validate_replay(&nats, 5..5).is_ok());
}

#[test]
fn test_nats_validate_replay_range_is_ok() {
    let nats = NatsTestFixture::start();
    nats.publish(6);
    assert!(validate_replay(&nats, 3..7).is_ok());
}
