use super::super::ConnectorError;
use crate::transport::input_transport_config_to_endpoint;
use crate::transport::nats::input::test::util::{NatsFixture, STREAM_NAME};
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
        wait("NATS to report the connection failure", || {
            description().is_some()
        })
        .unwrap();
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

/// Starts a server with a stream that holds `count` records.
fn nats_with_records(count: usize) -> NatsFixture {
    let nats = NatsFixture::start().unwrap();
    nats.create_stream().unwrap();
    publish(&nats, count);
    nats
}

/// Publishes `count` dummy JSON messages.
fn publish(nats: &NatsFixture, count: usize) {
    let records: Vec<_> = (0..count).map(|i| json!({"x": i})).collect();
    nats.publish(&records).unwrap();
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

    let nats = nats_with_records(3);
    let config = serde_json::from_value(json!({
        "connection_config": {"server_url": nats.server_url()},
        "stream_name": STREAM_NAME,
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
    // A worker that ends its replay with a fatal error exits, and then parses
    // nothing more.
    wait("the worker to exit", || reader.is_closed()).unwrap();
    let errors = errors.lock().unwrap().clone();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].0, "the error is not fatal: {errors:?}");
    assert!(errors[0].1.contains("flush failed"), "{errors:?}");
    assert_eq!(*parser.0.lock().unwrap(), 1);
}

/// Kills a server, and returns a connection to it. A second is enough for its
/// requests, because nothing can answer them.
fn nats_with_dead_connection() -> (NatsFixture, jetstream::Context) {
    let mut nats = nats_with_records(1);
    let mut js = nats.js().clone();
    js.set_timeout(Duration::from_secs(1));
    nats.kill_server();
    (nats, js)
}

fn validate_resume(nats: &NatsFixture, cursor: u64) -> Result<(), ConnectorError> {
    nats.block_on(super::super::validate_resume_position(
        nats.js(),
        STREAM_NAME,
        cursor,
    ))
}

fn validate_replay(nats: &NatsFixture, range: std::ops::Range<u64>) -> Result<(), ConnectorError> {
    nats.block_on(super::super::validate_replay_range(
        nats.js(),
        STREAM_NAME,
        &range,
    ))
}

// -- Resume validation --

#[test]
fn test_nats_validate_resume_server_down_is_retryable() {
    let (nats, js) = nats_with_dead_connection();
    let result = nats.block_on(super::super::validate_resume_position(&js, STREAM_NAME, 1));
    assert!(matches!(result, Err(ConnectorError::Retryable(_))));
}

#[test]
fn test_nats_validate_resume_before_head_is_fatal() {
    let nats = nats_with_records(5);
    nats.purge_stream().unwrap();
    publish(&nats, 3);
    // Stream first_sequence is now 6; cursor 2 is before that.
    assert!(matches!(
        validate_resume(&nats, 2),
        Err(ConnectorError::Fatal(_))
    ));
}

#[test]
fn test_nats_validate_resume_with_gap_from_tail_is_fatal() {
    let nats = nats_with_records(3);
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
    let nats = nats_with_records(0);
    assert!(validate_resume(&nats, 0).is_ok());
}

#[test]
fn test_nats_validate_resume_continue_is_ok() {
    let nats = nats_with_records(3);
    assert!(validate_resume(&nats, 3).is_ok());
}

// -- Replay validation --

#[test]
fn test_nats_validate_replay_server_down_is_retryable() {
    let (nats, js) = nats_with_dead_connection();
    let result = nats.block_on(super::super::validate_replay_range(
        &js,
        STREAM_NAME,
        &(1..2),
    ));
    assert!(matches!(result, Err(ConnectorError::Retryable(_))));
}

#[test]
fn test_nats_validate_replay_range_exceeds_tail_is_fatal() {
    let nats = nats_with_records(3);
    // last_sequence=3; requesting [1, 100) exceeds tail.
    assert!(matches!(
        validate_replay(&nats, 1..100),
        Err(ConnectorError::Fatal(_))
    ));
}

#[test]
fn test_nats_validate_replay_range_precedes_head_is_fatal() {
    let nats = nats_with_records(3);
    nats.purge_stream().unwrap();
    publish(&nats, 4);
    // Sequence in stream 4,5,6,7. Missing 1,2,3.
    assert!(matches!(
        validate_replay(&nats, 1..8),
        Err(ConnectorError::Fatal(_))
    ));
}

#[test]
fn test_nats_validate_replay_empty_range_is_ok() {
    let nats = nats_with_records(0);
    assert!(validate_replay(&nats, 5..5).is_ok());
}

#[test]
fn test_nats_validate_replay_range_is_ok() {
    let nats = nats_with_records(6);
    assert!(validate_replay(&nats, 3..7).is_ok());
}
