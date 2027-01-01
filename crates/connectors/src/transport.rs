//! Data transports.
//!
//! Data transport adapters implement support for a specific streaming
//! technology like Kafka.  A transport adapter carries data without
//! interpreting it (data interpretation is the job of **data format** adapters
//! found in [dbsp_connectors::format](crate::format)).
//!
//! Both input and output data transport adapters exist.  Some transports
//! have both input and output variants, and others only have one.
//!
//! Data transports are created and configured through Yaml, with a string name
//! that designates a transport and a transport-specific Yaml object to
//! configure it.  Transport configuration is encapsulated in
//! [`dbsp_connectors::TransportConfig`](crate::TransportConfig).
//!
//! To obtain a transport, create an endpoint with it, and then start reading it
//! from the beginning:
//!
//! ```ignore
//! let redactor = Arc::new(SecretRedactor::new());
//! let endpoint = input_transport_config_to_endpoint(&config, name, secrets_dir, None, &redactor)?;
//! let reader = endpoint.unwrap().open(consumer, parser, schema, None)?;
//! ```
use feldera_types::sensitive::SensitiveValues;
use std::path::Path;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use adhoc::AdHocInputEndpoint;
use anyhow::Result as AnyResult;
use clock::ClockEndpoint;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::secret_resolver::resolve_secret_references_via_json_with;
use http::HttpInputEndpoint;
#[cfg(feature = "with-pubsub")]
use pubsub::PubSubInputEndpoint;

pub mod adhoc;
mod empty;
pub(crate) mod file;
pub mod http;
pub(crate) mod null;

pub mod url;

pub mod clock;
pub(crate) mod s3;

#[cfg(feature = "with-kafka")]
pub(crate) mod kafka;

#[cfg(feature = "with-nats")]
pub(crate) mod nats;

#[cfg(feature = "with-s2")]
pub(crate) mod s2;

#[cfg(feature = "with-pubsub")]
pub(crate) mod pubsub;

#[cfg(feature = "with-redis")]
pub(crate) mod redis;

use feldera_types::config::TransportConfig;
use feldera_types::coordination::InputShard;

#[cfg(feature = "with-redis")]
use redis::output::RedisOutputEndpoint;

use crate::transport::empty::EmptyInputEndpoint;
use crate::transport::file::{FileInputEndpoint, FileOutputEndpoint};
#[cfg(any(test, feature = "testing"))]
pub use crate::transport::file::{set_barrier, set_failure};
#[cfg(feature = "with-kafka")]
use crate::transport::kafka::{KafkaFtInputEndpoint, KafkaFtOutputEndpoint, KafkaOutputEndpoint};
use crate::transport::null::NullOutputEndpoint;

#[cfg(feature = "with-nats")]
use crate::transport::nats::{NatsInputEndpoint, NatsOutputEndpoint};

#[cfg(feature = "with-s2")]
use crate::transport::s2::{S2InputEndpoint, S2OutputEndpoint};

use crate::transport::s3::S3InputEndpoint;
use crate::transport::url::UrlInputEndpoint;
use feldera_datagen::GeneratorEndpoint;

pub use feldera_adapterlib::transport::*;

/// An input transport that another crate provides.
///
/// The Nexmark generator is one: its record types derive the static engine's traits, so it
/// lives with that engine. A crate registers a factory with `inventory::submit!`, and
/// [`input_transport_config_to_endpoint`] asks the registered factories for the configurations
/// that this crate does not build itself.
pub trait InputTransportFactory: Sync {
    /// Returns the endpoint that `config` describes, or `None` if `config` names a transport
    /// that this factory does not build.
    ///
    /// # Arguments
    ///
    /// * `config` - the transport configuration of an input endpoint, with its secrets
    ///   resolved. The redactor holds the secret values of that endpoint.
    ///
    /// # Returns
    ///
    /// The endpoint, an error if `config` is invalid, or `None`.
    fn endpoint(
        &self,
        config: &TransportConfig,
        redactor: Arc<SecretRedactor>,
    ) -> Option<AnyResult<Box<dyn TransportInputEndpoint>>>;
}

inventory::collect!(&'static dyn InputTransportFactory);

/// Returns the endpoint that a registered [`InputTransportFactory`] builds for `config`, or
/// `None` if no registered factory builds one.
fn registered_input_endpoint(
    config: &TransportConfig,
    redactor: &Arc<SecretRedactor>,
) -> Option<AnyResult<Box<dyn TransportInputEndpoint>>> {
    inventory::iter::<&dyn InputTransportFactory>
        .into_iter()
        .find_map(|factory| factory.endpoint(config, redactor.clone()))
}

/// Whether the text of a transport error of `config` can go to a log at the
/// `info` level and above. Only a transport whose errors never quote pipeline
/// data (the content of records, keys, values, or object names that can hold
/// partition values) is on this list. The status of the connector always
/// has the full text.
///
/// | Transports | Text in the log | Reason |
/// |---|---|---|
/// | Kafka, NATS, S2, Pub/Sub, HTTP, clock, datagen, Nexmark, null, empty | yes | Their errors name resources and quote library or server conditions |
/// | File, URL | no | Their errors quote the path or the URL, which can hold partition values, and a resume error can quote the stored position |
/// | Redis | no | The server can quote the key of a rejected write |
/// | S3 | no | Its errors quote object keys, which can hold partition values |
/// | Delta Lake, Iceberg, Postgres, DynamoDB | no | Their library errors can quote values, rows and partition values |
/// | Ad hoc queries | no | A query engine error can quote values of rows |
///
/// A new transport is not in the list until someone checks its errors: the
/// match has no default.
pub fn transport_error_text_in_log(config: &TransportConfig) -> bool {
    match config {
        TransportConfig::NatsInput(_)
        | TransportConfig::NatsOutput(_)
        | TransportConfig::KafkaInput(_)
        | TransportConfig::KafkaOutput(_)
        | TransportConfig::PubSubInput(_)
        | TransportConfig::Datagen(_)
        | TransportConfig::Nexmark(_)
        | TransportConfig::HttpInput(_)
        | TransportConfig::HttpOutput(_)
        | TransportConfig::ClockInput(_)
        | TransportConfig::S2Input(_)
        | TransportConfig::S2Output(_)
        | TransportConfig::NullOutput
        | TransportConfig::EmptyInput => true,
        // A file path, a URL or a Redis key can hold values of the data, and
        // their resume errors can quote a stored position.
        TransportConfig::FileInput(_)
        | TransportConfig::FileOutput(_)
        | TransportConfig::UrlInput(_)
        | TransportConfig::RedisOutput(_)
        | TransportConfig::S3Input(_)
        | TransportConfig::DeltaTableInput(_)
        | TransportConfig::DeltaTableOutput(_)
        | TransportConfig::DynamoDBOutput(_)
        | TransportConfig::IcebergInput(_)
        | TransportConfig::IcebergOutput(_)
        | TransportConfig::PostgresInput(_)
        | TransportConfig::PostgresCdcInput(_)
        | TransportConfig::PostgresOutput(_)
        | TransportConfig::AdHocInput(_) => false,
    }
}

/// Creates an input transport endpoint instance using an input transport
/// configuration, resolving secrets by reading `secrets_dir`.
///
/// `shard` is `Some` for a distributed connector, and then it specifies the
/// part of the input that the endpoint reads.  Only transports for which
/// [TransportConfig::supports_distribution] is true accept `Some`.
///
/// Returns an error if there is a invalid configuration for the endpoint.
/// Returns `None` if the transport configuration variant is incompatible with an input endpoint.
#[allow(unused_variables)]
pub fn input_transport_config_to_endpoint(
    config: &TransportConfig,
    endpoint_name: &str,
    secrets_dir: &Path,
    shard: Option<InputShard>,
    redactor: &Arc<SecretRedactor>,
) -> AnyResult<Option<Box<dyn TransportInputEndpoint>>> {
    debug_assert!(shard.is_none() || config.supports_distribution());
    let config = resolve_secret_references_via_json_with(secrets_dir, config, redactor)?;
    config.register_sensitive_values();
    config.register_sensitive_values_in(redactor);
    let endpoint: Box<dyn TransportInputEndpoint> = match config {
        TransportConfig::FileInput(config) => {
            Box::new(FileInputEndpoint::new(config, redactor.clone()))
        }
        #[cfg(feature = "with-kafka")]
        TransportConfig::KafkaInput(config) => {
            Box::new(KafkaFtInputEndpoint::new(config, shard, redactor.clone())?)
        }
        #[cfg(not(feature = "with-kafka"))]
        TransportConfig::KafkaInput(_) => return Ok(None),
        #[cfg(feature = "with-nats")]
        TransportConfig::NatsInput(config) => {
            Box::new(NatsInputEndpoint::new(*config, redactor.clone())?)
        }
        #[cfg(not(feature = "with-nats"))]
        TransportConfig::NatsInput(_) => return Ok(None),
        #[cfg(feature = "with-s2")]
        TransportConfig::S2Input(config) => {
            Box::new(S2InputEndpoint::new(config, redactor.clone())?)
        }
        #[cfg(not(feature = "with-s2"))]
        TransportConfig::S2Input(_) => return Ok(None),
        #[cfg(feature = "with-pubsub")]
        TransportConfig::PubSubInput(config) => {
            Box::new(PubSubInputEndpoint::new(config, redactor.clone())?)
        }
        #[cfg(not(feature = "with-pubsub"))]
        TransportConfig::PubSubInput(_) => return Ok(None),
        TransportConfig::UrlInput(config) => {
            Box::new(UrlInputEndpoint::new(config, redactor.clone()))
        }
        TransportConfig::S3Input(config) => {
            Box::new(S3InputEndpoint::new(config, redactor.clone())?)
        }
        TransportConfig::Datagen(config) => {
            Box::new(GeneratorEndpoint::new(config, redactor.clone()))
        }
        config @ TransportConfig::Nexmark(_) => {
            match registered_input_endpoint(&config, redactor) {
                Some(endpoint) => endpoint?,
                None => return Ok(None),
            }
        }
        TransportConfig::HttpInput(config) => {
            Box::new(HttpInputEndpoint::with_redactor(config, redactor.clone()))
        }
        TransportConfig::AdHocInput(config) => {
            Box::new(AdHocInputEndpoint::new(config, redactor.clone()))
        }
        TransportConfig::ClockInput(config) => {
            Box::new(ClockEndpoint::new(config, redactor.clone())?)
        }
        TransportConfig::EmptyInput => Box::new(EmptyInputEndpoint),
        TransportConfig::FileOutput(_)
        | TransportConfig::KafkaOutput(_)
        | TransportConfig::DeltaTableInput(_)
        | TransportConfig::DeltaTableOutput(_)
        | TransportConfig::DynamoDBOutput(_)
        | TransportConfig::ClickHouseInput(_)
        | TransportConfig::ClickHouseOutput(_)
        | TransportConfig::PostgresInput(_)
        | TransportConfig::PostgresCdcInput(_)
        | TransportConfig::PostgresOutput(_)
        | TransportConfig::HttpOutput(_)
        | TransportConfig::NatsOutput(_)
        | TransportConfig::RedisOutput(_)
        | TransportConfig::IcebergInput(_)
        | TransportConfig::IcebergOutput(_)
        | TransportConfig::S2Output(_)
        | TransportConfig::NullOutput => return Ok(None),
    };
    Ok(Some(endpoint))
}

/// Creates an output transport endpoint instance using an output transport
/// configuration, resolving secrets by reading `secrets_dir`.
///
/// If `fault_tolerant` is true, this function attempts to create a
/// fault-tolerant output endpoint (but it will still return a non-FT endpoint
/// if that's all it can do).
///
/// `shutdown` is `ControllerInner::shutdown_token`; an endpoint that
/// waits on something outside the pipeline uses it to stop waiting when the
/// pipeline goes down.
///
/// `storage_path` is the pipeline's storage directory, if it has one on the
/// local file system. An endpoint that spills to disk uses it.
///
/// Returns an error if there is a invalid configuration for the endpoint.
/// Returns `None` if the transport configuration variant is incompatible with an output endpoint.
#[allow(unused_variables)]
pub fn output_transport_config_to_endpoint(
    config: &TransportConfig,
    endpoint_name: &str,
    fault_tolerant: bool,
    secrets_dir: &Path,
    storage_path: Option<&Path>,
    shutdown: CancellationToken,
    redactor: &Arc<SecretRedactor>,
) -> AnyResult<Option<Box<dyn OutputEndpoint>>> {
    let config = resolve_secret_references_via_json_with(secrets_dir, config, redactor)?;
    config.register_sensitive_values();
    config.register_sensitive_values_in(redactor);
    match config {
        TransportConfig::FileOutput(config) => Ok(Some(Box::new(FileOutputEndpoint::new(
            config,
            redactor.clone(),
        )?))),
        #[cfg(feature = "with-kafka")]
        TransportConfig::KafkaOutput(config) => match fault_tolerant {
            false => Ok(Some(Box::new(KafkaOutputEndpoint::new(
                config,
                endpoint_name,
                shutdown,
                redactor.clone(),
            )?))),
            true => Ok(Some(Box::new(KafkaFtOutputEndpoint::new(
                config,
                shutdown,
                storage_path.map(Path::to_owned),
                redactor.clone(),
            )?))),
        },
        #[cfg(feature = "with-redis")]
        TransportConfig::RedisOutput(config) => Ok(Some(Box::new(RedisOutputEndpoint::new(
            config,
            endpoint_name,
            shutdown,
            redactor.clone(),
        )?))),
        #[cfg(feature = "with-s2")]
        TransportConfig::S2Output(config) => Ok(Some(Box::new(S2OutputEndpoint::new(
            config,
            redactor.clone(),
        )?))),
        #[cfg(feature = "with-nats")]
        TransportConfig::NatsOutput(config) => Ok(Some(Box::new(NatsOutputEndpoint::new(
            config,
            shutdown,
            redactor.clone(),
        )?))),
        TransportConfig::NullOutput => Ok(Some(Box::new(NullOutputEndpoint))),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use feldera_types::config::TransportConfig;
    use feldera_types::secret_resolver::default_secrets_directory;
    use serde_json::json;

    use super::{
        Arc, CancellationToken, SecretRedactor, input_transport_config_to_endpoint,
        output_transport_config_to_endpoint,
    };

    use feldera_adapterlib::ConnectorMetadata;
    use feldera_adapterlib::catalog::StagedBuffers;
    use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
    use feldera_adapterlib::format::{InputBuffer, ParseError, Parser, Splitter};
    use feldera_adapterlib::test::MockInputConsumer;
    use feldera_types::program_schema::Relation;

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

    /// Opens an input that must fail before it uses the parser.
    pub(super) fn input_open_error(endpoint: &dyn super::TransportInputEndpoint) -> anyhow::Error {
        endpoint
            .open(
                Box::new(MockInputConsumer::new()),
                Box::new(UnusedParser),
                Relation::empty(),
                None,
            )
            .err()
            .expect("input must fail to open")
    }

    pub(super) fn endpoint_redactor(value: &str, reference: &str) -> Arc<SecretRedactor> {
        let redactor = Arc::new(SecretRedactor::new());
        redactor.register(reference, value);
        redactor
    }

    pub(super) fn input_worker_error(
        open: impl FnOnce(
            Box<dyn super::InputConsumer>,
            Box<dyn Parser>,
        ) -> anyhow::Result<Box<dyn super::InputReader>>,
    ) -> (bool, String) {
        let consumer = MockInputConsumer::new();
        let (sender, receiver) = std::sync::mpsc::channel();
        consumer.on_error(Some(Box::new(move |fatal, error| {
            let diagnostic = error.downcast_ref::<ConnectorDiagnostic>().unwrap();
            sender.send((fatal, diagnostic.to_string())).unwrap();
        })));
        let reader = open(Box::new(consumer), Box::new(UnusedParser)).unwrap();
        reader.extend();
        receiver
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap()
    }

    /// Opening a missing input file hides its configured path.
    #[test]
    fn file_input_redacts_endpoint_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing-file-input");
        let reason = std::fs::File::open(&path).unwrap_err();
        let path = path.to_str().unwrap();
        let reference = "${secret:kubernetes:file/input}";
        let endpoint = super::FileInputEndpoint::new(
            serde_json::from_value(json!({"path": path})).unwrap(),
            endpoint_redactor(path, reference),
        );
        assert_eq!(
            input_open_error(&endpoint).to_string(),
            format!("Failed to open input file '{reference}': {reason}")
        );
    }

    /// Creating an output file below a regular file hides its configured path.
    #[test]
    fn file_output_redacts_endpoint_path() {
        let parent = tempfile::NamedTempFile::new().unwrap();
        let path = parent.path().join("bad-file-output");
        let reason = std::fs::File::create(&path).unwrap_err();
        let path = path.to_str().unwrap();
        let reference = "${secret:kubernetes:file/output}";
        let error = super::FileOutputEndpoint::new(
            serde_json::from_value(json!({"path": path})).unwrap(),
            endpoint_redactor(path, reference),
        )
        .err()
        .unwrap();
        assert_eq!(
            error.to_string(),
            format!("Failed to create output file '{reference}': {reason}")
        );
    }

    /// A rejected S3 request hides the object key in the fetch error.
    #[test]
    fn s3_redacts_endpoint_object_key() {
        let key = "s3-rejected-object-key";
        let reference = "${secret:kubernetes:s3/key}";
        let endpoint = super::S3InputEndpoint::new(
            serde_json::from_value(json!({
                "region": "us-east-1", "bucket_name": "bucket", "key": key,
                "aws_access_key_id": "test", "aws_secret_access_key": "test",
                "endpoint_url": "invalid endpoint", "max_retries": 0, "max_concurrent_fetches": 1
            }))
            .unwrap(),
            endpoint_redactor(key, reference),
        )
        .unwrap();
        let (fatal, message) = input_worker_error(|consumer, parser| {
            super::TransportInputEndpoint::open(
                &endpoint,
                consumer,
                parser,
                Relation::empty(),
                None,
            )
        });
        assert!(!fatal);
        assert!(
            message.starts_with(&format!("could not fetch object '{reference}': ")),
            "{message}"
        );
        assert!(!message.contains(key), "{message}");
    }

    /// Datagen hides the configured field missing from the table.
    #[test]
    fn datagen_redacts_endpoint_field() {
        let field = "datagen_missing_field";
        let reference = "${secret:kubernetes:datagen/field}";
        let endpoint = super::GeneratorEndpoint::new(
            serde_json::from_value(json!({"plan": [{"fields": {field: {}}}]})).unwrap(),
            endpoint_redactor(field, reference),
        );
        assert_eq!(
            input_open_error(&endpoint).to_string(),
            format!("Field `{reference}` specified in datagen does not exist in the table schema.")
        );
    }

    /// Redis hides the invalid protocol from the connection string.
    #[cfg(feature = "with-redis")]
    #[test]
    fn redis_redacts_endpoint_protocol() {
        let protocol = "redis-invalid-protocol";
        let reference = "${secret:kubernetes:redis/protocol}";
        let error = super::RedisOutputEndpoint::new(
            serde_json::from_value(
                json!({"connection_string": format!("redis://localhost/?protocol={protocol}")}),
            )
            .unwrap(),
            "redis_out",
            CancellationToken::new(),
            endpoint_redactor(protocol, reference),
        )
        .err()
        .unwrap();
        assert_eq!(
            error.to_string(),
            format!(
                "error parsing Redis connection string: Invalid protocol version - InvalidClientConfig: {reference}"
            )
        );
    }

    /// The input factory registers a referenced file path in the endpoint redactor.
    #[test]
    fn input_factory_registers_secret_reference() {
        let secrets = tempfile::tempdir().unwrap();
        let directory = secrets.path().join("kubernetes/file-input");
        std::fs::create_dir_all(&directory).unwrap();
        let path = "input-factory-referenced-file.csv";
        std::fs::write(directory.join("path"), path).unwrap();
        let reference = "${secret:kubernetes:file-input/path}";
        let config =
            serde_json::from_value(json!({"name": "file_input", "config": {"path": reference}}))
                .unwrap();
        let redactor = Arc::new(SecretRedactor::new());

        let endpoint =
            input_transport_config_to_endpoint(&config, "input", secrets.path(), None, &redactor)
                .unwrap();
        assert!(endpoint.is_some());
        assert_eq!(redactor.redact(path), reference);
    }

    /// The output factory registers the reference for the file it creates.
    #[test]
    fn output_factory_registers_secret_reference() {
        let secrets = tempfile::tempdir().unwrap();
        let directory = secrets.path().join("kubernetes/file-output");
        std::fs::create_dir_all(&directory).unwrap();
        let path = secrets.path().join("output.csv");
        let value = path.to_str().unwrap();
        std::fs::write(directory.join("path"), value).unwrap();
        let reference = "${secret:kubernetes:file-output/path}";
        let config =
            serde_json::from_value(json!({"name": "file_output", "config": {"path": reference}}))
                .unwrap();
        let redactor = Arc::new(SecretRedactor::new());

        let endpoint = output_transport_config_to_endpoint(
            &config,
            "output",
            false,
            secrets.path(),
            None,
            CancellationToken::new(),
            &redactor,
        )
        .unwrap();
        assert!(endpoint.is_some());
        assert!(path.is_file());
        assert_eq!(redactor.redact(value), reference);
    }

    /// A transport that another crate provides gives no endpoint while no factory for it is
    /// registered, as in this crate's own tests.
    #[test]
    fn an_unregistered_transport_gives_no_endpoint() {
        let config: TransportConfig =
            serde_json::from_value(json!({ "name": "nexmark", "config": { "table": "bid" } }))
                .unwrap();
        let endpoint = input_transport_config_to_endpoint(
            &config,
            "test",
            default_secrets_directory(),
            None,
            &Arc::default(),
        )
        .unwrap();
        assert!(endpoint.is_none());
    }
}

#[cfg(test)]
mod text_in_log_test {
    use super::transport_error_text_in_log;
    use feldera_types::config::TransportConfig;

    /// The transports whose errors can quote data keep their text out of the
    /// log; the others allow it.
    #[test]
    fn only_transports_without_data_in_their_errors_allow_the_text() {
        let config =
            |json: serde_json::Value| -> TransportConfig { serde_json::from_value(json).unwrap() };
        let kafka = config(serde_json::json!({
            "name": "kafka_output",
            "config": {"topic": "t", "bootstrap.servers": "localhost:9092"}
        }));
        assert!(transport_error_text_in_log(&kafka));
        let postgres = config(serde_json::json!({
            "name": "postgres_output",
            "config": {"uri": "postgres://localhost/db", "table": "t"}
        }));
        assert!(!transport_error_text_in_log(&postgres));
        let s3 = config(serde_json::json!({
            "name": "s3_input",
            "config": {"bucket_name": "b", "region": "us-east-1"}
        }));
        assert!(!transport_error_text_in_log(&s3));
        let file = config(serde_json::json!({
            "name": "file_output",
            "config": {"path": "/exports/customer=42/orders.csv"}
        }));
        assert!(!transport_error_text_in_log(&file));
        let url = config(serde_json::json!({
            "name": "url_input",
            "config": {"path": "https://host/customer=42.json"}
        }));
        assert!(!transport_error_text_in_log(&url));
        let redis = config(serde_json::json!({
            "name": "redis_output",
            "config": {"connection_string": "redis://localhost:6379", "key_separator": ":"}
        }));
        assert!(!transport_error_text_in_log(&redis));
    }
}
