use crate::controller::output_leader::OutputPart;
use crate::controller::{ControllerInner, EndpointId};
use crate::transport::IntegratedInputEndpoint;
use crate::{ControllerError, Encoder, InputConsumer, OutputEndpoint};
use datafusion::execution::runtime_env::RuntimeEnv;
pub use feldera_adapterlib::transport::DistributedInput;
use feldera_adapterlib::utils::datafusion::with_private_object_store_registry;
use feldera_types::config::{ConnectorConfig, PipelineConfig, TransportConfig};
use feldera_types::program_schema::Relation;
use feldera_types::secret_redaction::SecretRedactor;
use std::sync::{Arc, Weak};
use tokio_util::sync::CancellationToken;

#[cfg(any(feature = "with-deltalake", feature = "with-iceberg"))]
mod change_log;
pub(crate) mod clickhouse;
#[cfg(feature = "with-deltalake")]
pub mod delta_table;
#[cfg(feature = "with-dynamodb")]
pub(crate) mod dynamodb;
#[cfg(feature = "with-iceberg")]
pub mod iceberg;
pub(crate) mod postgres;

pub use crate::integrated::clickhouse::{ClickHouseInputEndpoint, ClickHouseOutputEndpoint};
#[cfg(feature = "with-dynamodb")]
pub use crate::integrated::dynamodb::DynamoDBOutputEndpoint;
#[cfg(feature = "with-postgres-cdc")]
use crate::integrated::postgres::PostgresCdcInputEndpoint;
use crate::integrated::postgres::PostgresInputEndpoint;
pub use crate::integrated::postgres::PostgresOutputEndpoint;

/// An integrated output connector implements both transport endpoint
/// (`OutputEndpoint`) and `Encoder` traits.  It is used to implement
/// connectors whose transport protocol and data format are tightly coupled.
pub trait IntegratedOutputEndpoint: OutputEndpoint + Encoder {
    fn into_encoder(self: Box<Self>) -> Box<dyn Encoder>;
    fn as_endpoint(&mut self) -> &mut dyn OutputEndpoint;
}

impl<EP> IntegratedOutputEndpoint for EP
where
    EP: OutputEndpoint + Encoder + 'static,
{
    fn into_encoder(self: Box<Self>) -> Box<dyn Encoder> {
        self
    }

    fn as_endpoint(&mut self) -> &mut dyn OutputEndpoint {
        self
    }
}

/// Create an instance of an integrated output endpoint given its config
/// and output relation schema.
#[allow(unused, clippy::too_many_arguments)]
pub fn create_integrated_output_endpoint(
    endpoint_id: EndpointId,
    endpoint_name: &str,
    connector_config: &ConnectorConfig,
    key_schema: &Option<Relation>,
    schema: &Relation,
    controller: Weak<ControllerInner>,
    shutdown: CancellationToken,
    continue_previous_state: bool,
    is_index: bool,
    part: Option<OutputPart>,
    redactor: Arc<SecretRedactor>,
) -> Result<Box<dyn IntegratedOutputEndpoint>, ControllerError> {
    let ep: Box<dyn IntegratedOutputEndpoint> = match &connector_config.transport {
        #[cfg(feature = "with-deltalake")]
        TransportConfig::DeltaTableOutput(config) => Box::new(delta_table::DeltaTableWriter::new(
            endpoint_id,
            endpoint_name,
            config,
            key_schema,
            schema,
            controller,
            shutdown,
            continue_previous_state,
            is_index,
            connector_config.output_buffer_config.enable_output_buffer,
            part,
            redactor,
        )?),
        #[cfg(feature = "with-iceberg")]
        TransportConfig::IcebergOutput(config) => Box::new(iceberg::IcebergOutputEndpoint::new(
            endpoint_id,
            endpoint_name,
            config,
            key_schema,
            schema,
            controller,
            shutdown,
            continue_previous_state,
            is_index,
            connector_config.output_buffer_config.enable_output_buffer,
            redactor,
        )?),
        TransportConfig::PostgresOutput(config) => Box::new(PostgresOutputEndpoint::new(
            endpoint_id,
            endpoint_name,
            config,
            key_schema,
            schema,
            controller,
            is_index,
        )?),
        #[cfg(feature = "with-dynamodb")]
        TransportConfig::DynamoDBOutput(config) => Box::new(DynamoDBOutputEndpoint::new(
            endpoint_id,
            endpoint_name,
            config,
            key_schema,
            schema,
            controller,
            shutdown,
            is_index,
            redactor.clone(),
        )?),
        TransportConfig::ClickHouseOutput(config) => Box::new(ClickHouseOutputEndpoint::new(
            endpoint_id,
            endpoint_name,
            config,
            key_schema,
            schema,
            controller,
            shutdown,
            is_index,
        )?),
        transport => {
            return Err(ControllerError::unknown_output_transport(
                endpoint_name,
                &transport.name(),
            ));
        }
    };

    if connector_config.format.is_some() {
        return Err(ControllerError::invalid_parser_configuration(
            endpoint_name,
            &format!(
                "{} transport does not allow 'format' specification",
                connector_config.transport.name()
            ),
        ));
    }

    Ok(ep)
}

/// Creates an integrated input endpoint.  `distributed` is `Some` only for a
/// distributed connector, whose transport must support distribution.
#[allow(unused_variables)]
pub fn create_integrated_input_endpoint(
    endpoint_name: &str,
    config: &ConnectorConfig,
    pipeline_config: &PipelineConfig,
    runtime_env: Arc<RuntimeEnv>,
    consumer: Box<dyn InputConsumer>,
    distributed: Option<DistributedInput>,
    redactor: Arc<SecretRedactor>,
) -> Result<Box<dyn IntegratedInputEndpoint>, ControllerError> {
    debug_assert!(distributed.is_none() || config.transport.supports_distribution());
    // Every connector gets its own object store registry: DataFusion keys stores
    // by scheme, host and port, so a shared registry lets one connector reroute
    // another's reads (#7080). The memory pool and caches stay shared.
    let runtime_env = with_private_object_store_registry(&runtime_env)?;

    let ep: Box<dyn IntegratedInputEndpoint> = match &config.transport {
        #[cfg(feature = "with-deltalake")]
        TransportConfig::DeltaTableInput(config) => {
            Box::new(delta_table::DeltaTableInputEndpoint::new(
                endpoint_name,
                config,
                pipeline_config,
                runtime_env,
                consumer,
                distributed,
                redactor,
            ))
        }
        #[cfg(feature = "with-iceberg")]
        TransportConfig::IcebergInput(config) => {
            Box::new(feldera_iceberg::IcebergInputEndpoint::new(
                endpoint_name,
                config,
                pipeline_config,
                runtime_env,
                consumer,
                distributed,
                redactor,
            ))
        }
        TransportConfig::PostgresInput(config) => Box::new(PostgresInputEndpoint::new(
            endpoint_name,
            config,
            consumer,
            redactor,
        )),
        TransportConfig::ClickHouseInput(config) => Box::new(ClickHouseInputEndpoint::new(
            endpoint_name,
            config,
            consumer,
        )?),
        #[cfg(feature = "with-postgres-cdc")]
        TransportConfig::PostgresCdcInput(config) => Box::new(PostgresCdcInputEndpoint::new(
            endpoint_name,
            config,
            consumer,
        )?),
        transport => {
            return Err(ControllerError::unknown_input_transport(
                endpoint_name,
                &transport.name(),
            ));
        }
    };

    if config.format.is_some() {
        return Err(ControllerError::invalid_parser_configuration(
            endpoint_name,
            &format!(
                "{} transport does not allow 'format' specification",
                config.transport.name()
            ),
        ));
    }

    Ok(ep)
}

#[cfg(all(
    any(test, feature = "testing"),
    any(feature = "with-deltalake", feature = "with-iceberg")
))]
pub(crate) mod tests {
    use super::*;
    use feldera_adapterlib::test::{ConnectorTestEngine, MockInputConsumer};
    use feldera_adapterlib::utils::datafusion::create_runtime_env;
    use serde_json::{Value, json};

    fn config(
        transport: Value,
        reference: &str,
        value: &str,
    ) -> (ConnectorConfig, Arc<SecretRedactor>) {
        let redactor = Arc::new(SecretRedactor::new());
        redactor.register(reference, value);
        let config = serde_json::from_value(json!({"transport": transport})).unwrap();
        (config, redactor)
    }

    pub(crate) fn input_open_error(
        engine: &dyn ConnectorTestEngine,
        relation: &Relation,
        transport: Value,
        reference: &str,
        value: &str,
    ) -> String {
        let (config, redactor) = config(transport, reference, value);
        let pipeline = serde_json::from_value(json!({"workers": 1})).unwrap();
        let endpoint = create_integrated_input_endpoint(
            "test_input",
            &config,
            &pipeline,
            create_runtime_env(&pipeline).unwrap(),
            Box::new(MockInputConsumer::new()),
            None,
            redactor,
        )
        .unwrap();
        let collection = engine
            .input_collection(relation, &Default::default())
            .unwrap();
        endpoint
            .open(&collection.input_handle(), None)
            .err()
            .unwrap()
            .downcast::<ControllerError>()
            .unwrap()
            .to_string()
    }

    #[cfg(test)]
    pub(crate) fn output_open_error(transport: Value, reference: &str, value: &str) -> String {
        let (config, redactor) = config(transport, reference, value);
        create_integrated_output_endpoint(
            0,
            "test_output",
            &config,
            &None,
            &crate::test::relations::basic("v"),
            Weak::new(),
            CancellationToken::new(),
            false,
            false,
            None,
            redactor,
        )
        .err()
        .unwrap()
        .to_string()
    }
}
