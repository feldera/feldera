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
mod null;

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
    ///   resolved.
    ///
    /// # Returns
    ///
    /// The endpoint, an error if `config` is invalid, or `None`.
    fn endpoint(
        &self,
        config: &TransportConfig,
    ) -> Option<AnyResult<Box<dyn TransportInputEndpoint>>>;
}

inventory::collect!(&'static dyn InputTransportFactory);

/// Returns the endpoint that a registered [`InputTransportFactory`] builds for `config`, or
/// `None` if no registered factory builds one.
fn registered_input_endpoint(
    config: &TransportConfig,
) -> Option<AnyResult<Box<dyn TransportInputEndpoint>>> {
    inventory::iter::<&dyn InputTransportFactory>
        .into_iter()
        .find_map(|factory| factory.endpoint(config))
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
        TransportConfig::FileInput(config) => Box::new(FileInputEndpoint::new(config)),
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
        TransportConfig::UrlInput(config) => Box::new(UrlInputEndpoint::new(config)),
        TransportConfig::S3Input(config) => Box::new(S3InputEndpoint::new(config)?),
        TransportConfig::Datagen(config) => Box::new(GeneratorEndpoint::new(config)),
        config @ TransportConfig::Nexmark(_) => match registered_input_endpoint(&config) {
            Some(endpoint) => endpoint?,
            None => return Ok(None),
        },
        TransportConfig::HttpInput(config) => Box::new(HttpInputEndpoint::new(config)),
        TransportConfig::AdHocInput(config) => Box::new(AdHocInputEndpoint::new(config)),
        TransportConfig::ClockInput(config) => Box::new(ClockEndpoint::new(config)?),
        TransportConfig::EmptyInput => Box::new(EmptyInputEndpoint),
        TransportConfig::FileOutput(_)
        | TransportConfig::KafkaOutput(_)
        | TransportConfig::DeltaTableInput(_)
        | TransportConfig::DeltaTableOutput(_)
        | TransportConfig::DynamoDBOutput(_)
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
        TransportConfig::FileOutput(config) => Ok(Some(Box::new(FileOutputEndpoint::new(config)?))),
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
        TransportConfig::RedisOutput(config) => {
            Ok(Some(Box::new(RedisOutputEndpoint::new(config)?)))
        }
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

    /// Opens an input that must fail before it uses the parser.
    #[cfg(any(feature = "with-kafka", feature = "with-s2", feature = "with-pubsub"))]
    pub(super) fn input_open_error(endpoint: &dyn super::TransportInputEndpoint) -> anyhow::Error {
        use feldera_adapterlib::ConnectorMetadata;
        use feldera_adapterlib::catalog::StagedBuffers;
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
                unreachable!()
            }
            fn fork(&self) -> Box<dyn Parser> {
                unreachable!()
            }
        }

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
