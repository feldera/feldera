use crate::catalog::{CursorWithPolarity, SerBatchReader};
use crate::format::MAX_DUPLICATES;
use crate::format::avro::schema::{AvroSchemaBuilder, schema_json};
use crate::format::avro::schema_registry_settings;
use crate::util::{IndexedOperationType, indexed_operation_type};
use crate::{ControllerError, Encoder, OutputConsumer, OutputFormat, RecordFormat, SerCursor};
use anyhow::{Error as AnyError, Result as AnyResult, anyhow, bail};
use apache_avro::Schema;
use apache_avro::schema::RecordField;
use apache_avro::{Schema as AvroSchema, to_avro_datum, types::Value as AvroValue};
use crossbeam::channel::Sender;
use erased_serde::Serialize as ErasedSerialize;
use feldera_adapterlib::catalog::SerCursorFlattened;
use feldera_types::config::{ConnectorConfig, TransportConfig};
use feldera_types::format::avro::{
    AvroEncoderConfig, AvroEncoderKeyMode, AvroUpdateFormat, SubjectNameStrategy,
};
use feldera_types::program_schema::{Relation, SqlIdentifier};
use schema_registry_converter::blocking::schema_registry::SrSettings;
use schema_registry_converter::blocking::schema_registry::post_schema;
use schema_registry_converter::schema_registry_common::{SchemaType, SuppliedSchema};
use serde::Deserialize;
use serde_urlencoded::Deserializer as UrlDeserializer;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use threadpool::ThreadPool;
use tracing::debug;

// TODOs:
// - Add options to specify schema by id or subject name and retrieve it from the registry.
// - Verify that the Avro schema matches table declaration, including nullability of columns
//   by matching the schema against the SQL relation schema.
// - Support complex schemas with cross-references.
// - The serializer doesn't currently support the Avro `fixed` type.
// - Add a Kafka end-to-end test to `kafka/test.rs`.  This requires implementing an Avro parser.

enum ConsumerMessage {
    PushKey {
        key: Option<Vec<u8>>,
        val: Option<Vec<u8>>,
        headers: Vec<(String, Option<Vec<u8>>)>,
        num_records: usize,
    },
    Error(AnyError),
}

/// Avro format encoder.
pub struct AvroOutputFormat;

impl OutputFormat for AvroOutputFormat {
    fn name(&self) -> Cow<'static, str> {
        Cow::Borrowed("avro")
    }

    fn config_from_http_query(
        &self,
        endpoint_name: &str,
        query: &str,
    ) -> Result<Box<dyn ErasedSerialize>, ControllerError> {
        let config = AvroEncoderConfig::deserialize(UrlDeserializer::new(form_urlencoded::parse(
            query.as_bytes(),
        )))
        .map_err(|e| ControllerError::encoder_config_parse_error(endpoint_name, &e))?;

        Ok(Box::new(config))
    }

    fn new_encoder(
        &self,
        endpoint_name: &str,
        config: &ConnectorConfig,
        key_schema: &Option<Relation>,
        value_schema: &Relation,
        consumer: Box<dyn OutputConsumer>,
        is_index: bool,
    ) -> Result<Box<dyn Encoder>, ControllerError> {
        let format_config = &config.format.as_ref().unwrap().config;
        let format_config = if format_config.is_null() {
            &serde_json::json!({})
        } else {
            format_config
        };
        let avro_config =
            serde_json_path_to_error::from_value::<AvroEncoderConfig>(format_config.clone())
                .map_err(|e| ControllerError::encoder_config_field_error(endpoint_name, &e))?;

        if matches!(
            config.transport,
            feldera_types::config::TransportConfig::RedisOutput(_)
        ) {
            return Err(ControllerError::invalid_encoder_configuration(
                endpoint_name,
                "'avro' format not yet supported with Redis connector",
            ));
        }

        let topic = match &config.transport {
            TransportConfig::KafkaOutput(kafka_config) => Some(kafka_config.topic.clone()),
            _ => None,
        };

        if avro_config.threads == 0 {
            return Err(ControllerError::invalid_encoder_configuration(
                endpoint_name,
                "the 'threads' configuration must be greater than zero",
            ));
        }

        Ok(Box::new(AvroEncoder::create(
            endpoint_name,
            key_schema,
            value_schema,
            consumer,
            avro_config,
            topic,
            is_index,
        )?))
    }
}

struct AvroParallelEncoder {
    consumer: Sender<ConsumerMessage>,

    value_sql_schema: Relation,

    pub(crate) value_avro_schema: AvroSchema,

    /// Only set when connected to an indexed stream.
    key_sql_schema: Option<Relation>,

    /// Only set when using a separate schema for the key.
    pub(crate) key_avro_schema: Option<AvroSchema>,

    /// Buffer to store serialized avro records, reused across `encode` invocations.
    value_buffer: Vec<u8>,
    key_buffer: Vec<u8>,

    /// `True` if the serialized result should not include the schema ID.
    skip_schema_id: bool,

    update_format: AvroUpdateFormat,

    /// CDC Field.
    cdc_field: Option<String>,
}

fn conversion_error(context: &'static str, error: AnyError) -> AnyError {
    if crate::format::find_first_error_with_user_data(&error).is_some() {
        error.context(context)
    } else {
        anyhow!("{context}: {error}")
    }
}

impl AvroParallelEncoder {
    fn view_name(&self) -> &SqlIdentifier {
        &self.value_sql_schema.name
    }

    fn index_name(&self) -> Option<&SqlIdentifier> {
        self.key_sql_schema.as_ref().map(|schema| &schema.name)
    }

    /// Clears `buffer` for the next message, keeping the message header unless the encoder
    /// skips the schema id.
    fn start_message(skip_schema_id: bool, buffer: &mut Vec<u8>) {
        if !skip_schema_id {
            // 5 is the length of the Avro message header (magic byte + 4-byte schema id).
            buffer.truncate(5);
        } else {
            buffer.clear();
        }
    }

    /// Writes the current value to the value buffer as a message, with the CDC field, if
    /// any, set to `cdc_field`.
    fn serialize_value(&mut self, cursor: &mut dyn SerCursor, cdc_field: &str) -> AnyResult<()> {
        Self::start_message(self.skip_schema_id, &mut self.value_buffer);
        cursor
            .serialize_val_avro(
                &self.value_avro_schema,
                &HashMap::new(),
                &mut self.value_buffer,
            )
            .map_err(|e| conversion_error("error converting record to Avro format", e))?;

        // The value schema ends with the CDC field, which is a string. Avro encodes a record
        // as the encodings of its fields, in schema order, with nothing between them. So the
        // encoded record is the encoded columns followed by the encoded CDC string. For
        // example, the columns `(1, "a")` with the CDC value "I" give
        // `enc(1) enc("a") enc("I")`.
        if self.cdc_field.is_some() {
            let mut datum =
                to_avro_datum(&AvroSchema::String, AvroValue::String(cdc_field.to_owned()))
                    .map_err(|e| anyhow!("error serializing Avro value: {e}"))?;
            self.value_buffer.append(&mut datum);
        }
        Ok(())
    }

    /// Serialize key and/or value needed for this operation by the given output format.
    fn serialize(&mut self, cursor: &mut dyn SerCursor) -> AnyResult<Option<IndexedOperationType>> {
        let Some(operation_type) =
            indexed_operation_type(self.view_name(), self.index_name().unwrap(), cursor)?
        else {
            return Ok(None);
        };

        let cdc_field = match operation_type {
            IndexedOperationType::Insert => "I",
            IndexedOperationType::Delete => "D",
            IndexedOperationType::Upsert => "U",
        };

        // Second pass: serialize the key and value for the operation.
        cursor.rewind_vals();

        if let Some(key_schema) = self.key_avro_schema.as_ref() {
            Self::start_message(self.skip_schema_id, &mut self.key_buffer);
            cursor
                .serialize_key_avro(key_schema, &HashMap::new(), &mut self.key_buffer)
                .map_err(|e| conversion_error("error converting record key to Avro format", e))?;
        }

        while cursor.val_valid() {
            let w = cursor.weight();

            if w == 1 {
                match operation_type {
                    IndexedOperationType::Insert | IndexedOperationType::Upsert => {
                        // println!("schema: {:#?}", self.value_avro_schema);
                        self.serialize_value(cursor, cdc_field)?;
                    }
                    _ => (),
                }
            }

            if w == -1 {
                match operation_type {
                    IndexedOperationType::Delete if self.update_format == AvroUpdateFormat::Raw => {
                        self.serialize_value(cursor, cdc_field)?;
                    }
                    _ => (),
                }
            }

            cursor.step_val();
        }

        Ok(Some(operation_type))
    }

    fn encode_indexed(&mut self, cursor: &mut dyn SerCursor) -> AnyResult<()> {
        while cursor.key_valid() {
            let operation_type = self.serialize(cursor)?;

            let key_buffer = if self.key_avro_schema.is_some() {
                Some(self.key_buffer.as_slice())
            } else {
                None
            };

            match (operation_type, self.update_format.clone()) {
                (None, _) => (),
                (Some(IndexedOperationType::Delete), AvroUpdateFormat::ConfluentJdbc) => {
                    self.consumer
                        .send(ConsumerMessage::PushKey {
                            key: key_buffer.map(|b| b.to_owned()),
                            val: None,
                            headers: Vec::new(),
                            num_records: 1,
                        })
                        .unwrap();
                }
                (Some(IndexedOperationType::Delete), AvroUpdateFormat::Raw) => {
                    self.consumer
                        .send(ConsumerMessage::PushKey {
                            key: key_buffer.map(|b| b.to_owned()),
                            val: Some(self.value_buffer.to_vec()),
                            headers: vec![("op".to_owned(), Some(b"delete".to_vec()))],
                            num_records: 1,
                        })
                        .unwrap();
                }
                (
                    Some(IndexedOperationType::Insert) | Some(IndexedOperationType::Upsert),
                    AvroUpdateFormat::ConfluentJdbc,
                ) => {
                    self.consumer
                        .send(ConsumerMessage::PushKey {
                            key: key_buffer.map(|b| b.to_owned()),
                            val: Some(self.value_buffer.to_vec()),
                            headers: Vec::new(),
                            num_records: 1,
                        })
                        .unwrap();
                }
                (Some(IndexedOperationType::Insert), AvroUpdateFormat::Raw) => {
                    self.consumer
                        .send(ConsumerMessage::PushKey {
                            key: key_buffer.map(|b| b.to_owned()),
                            val: Some(self.value_buffer.to_vec()),
                            headers: vec![("op".to_owned(), Some(b"insert".to_vec()))],
                            num_records: 1,
                        })
                        .unwrap();
                }
                (Some(IndexedOperationType::Upsert), AvroUpdateFormat::Raw) => {
                    self.consumer
                        .send(ConsumerMessage::PushKey {
                            key: key_buffer.map(|b| b.to_owned()),
                            val: Some(self.value_buffer.to_vec()),
                            headers: vec![("op".to_owned(), Some(b"update".to_vec()))],
                            num_records: 1,
                        })
                        .unwrap();
                }
                (Some(operation_type), _) => bail!(
                    "internal error: unexpected operation type {:?} for update format {:?}",
                    operation_type,
                    self.update_format
                ),
            }

            cursor.step_key()?;
        }

        Ok(())
    }
}

pub struct AvroEncoder {
    /// Consumer to push serialized data to.
    output_consumer: Box<dyn OutputConsumer>,

    value_sql_schema: Relation,

    pub(crate) value_avro_schema: AvroSchema,

    /// Only set when connected to an indexed stream.
    key_sql_schema: Option<Relation>,

    /// Set when the connector is configured with the `index` property.
    is_index: bool,

    /// Only set when using a separate schema for the key.
    pub(crate) key_avro_schema: Option<AvroSchema>,

    /// Buffer to store serialized avro records, reused across `encode` invocations.
    value_buffer: Vec<u8>,

    key_schema_id: u32,
    value_schema_id: u32,

    /// `True` if the serialized result should not include the schema ID.
    skip_schema_id: bool,

    update_format: AvroUpdateFormat,

    /// CDC Field.
    cdc_field: Option<String>,

    /// The thread pool for parallel encoding.
    pool: Option<ThreadPool>,

    /// The number of worker threads to run in parallel.
    threads: usize,
}

/// `true` - this config will create messages with key and value components.
/// `false` - this config will create messages with the value component only.
pub fn use_key(config: &AvroEncoderConfig, is_index: bool) -> bool {
    match config.update_format {
        AvroUpdateFormat::Raw => match config.key_mode {
            Some(AvroEncoderKeyMode::KeyFields) => true,
            Some(AvroEncoderKeyMode::None) => false,
            // The default is to generate a key when there is a primary key specified.  This is the least surprising for
            // users who expect messages to be consistently hashed to partitions based on the primary key; otherwise
            // updates for the same key are delivered out-of-order.
            None => is_index,
        },
        AvroUpdateFormat::Debezium => true,
        AvroUpdateFormat::ConfluentJdbc => true,
    }
}

impl AvroEncoder {
    /// Returns the Avro schema of the records that the encoder writes.
    pub fn value_avro_schema(&self) -> &AvroSchema {
        &self.value_avro_schema
    }

    pub fn create(
        endpoint_name: &str,
        key_schema: &Option<Relation>,
        value_schema: &Relation,
        output_consumer: Box<dyn OutputConsumer>,
        config: AvroEncoderConfig,
        topic: Option<String>,
        is_index: bool,
    ) -> Result<Self, ControllerError> {
        debug!("Creating Avro encoder for endpoint '{endpoint_name}'");
        match config.update_format {
            AvroUpdateFormat::Raw | AvroUpdateFormat::ConfluentJdbc => (),
            AvroUpdateFormat::Debezium => {
                return Err(ControllerError::invalid_encoder_configuration(
                    endpoint_name,
                    "'debezium' data change event format is not yet supported by the Avro encoder",
                ));
            }
        }

        if config.cdc_field.is_some() && config.update_format != AvroUpdateFormat::Raw {
            return Err(ControllerError::invalid_encoder_configuration(
                endpoint_name,
                "`cdc_field` is only supported with 'raw' update format",
            ));
        }

        if config.cdc_field.is_some() && !is_index {
            return Err(ControllerError::invalid_encoder_configuration(
                endpoint_name,
                "`cdc_field` requires an index to be defined for this view.
Consider defining an index with `CREATE INDEX` and setting `index` field in connector config",
            ));
        }

        if let Some(key_mode) = &config.key_mode {
            if config.update_format != AvroUpdateFormat::Raw {
                return Err(ControllerError::invalid_encoder_configuration(
                    endpoint_name,
                    "the 'key_mode' property is only supported with the 'raw' update format",
                ));
            }

            match key_mode {
                AvroEncoderKeyMode::KeyFields => {
                    if !is_index {
                        return Err(ControllerError::invalid_encoder_configuration(
                            endpoint_name,
                            "the 'key_fields' key mode is only supported when the connector is configured with the 'index' property",
                        ));
                    }
                }
                AvroEncoderKeyMode::None => {}
            }
        }

        // We make all value fields optional for better format compatibility, except key fields.
        let key_fields = if is_index {
            key_schema.as_ref().map(|key_schema| {
                key_schema
                    .fields
                    .iter()
                    .map(|field| field.name.clone())
                    .collect::<Vec<_>>()
            })
        } else {
            None
        };

        let value_avro_schema = match &config.schema {
            None => AvroSchemaBuilder::new()
                .with_key_fields(key_fields.as_ref())
                .with_namespace(config.namespace.as_deref())
                .relation_to_avro_schema(value_schema)
                .map_err(|e| {
                    ControllerError::invalid_encoder_configuration(
                        endpoint_name,
                        &format!(
                            "error generating Avro schema for the SQL relation {}: {e}",
                            value_schema.name.name()
                        ),
                    )
                })?,
            // The schema is no credential: keep the parser's reason.
            Some(schema) => AvroSchema::parse_str(schema).map_err(|e| {
                ControllerError::invalid_encoder_configuration(
                    endpoint_name,
                    &format!("invalid Avro schema: {e}"),
                )
            })?,
        };

        let value_avro_schema_with_cdc = match &config.cdc_field {
            Some(field) => {
                let mut sch = value_avro_schema.clone();
                let AvroSchema::Record(ref mut record_schema) = sch else {
                    return Err(ControllerError::invalid_encoder_configuration(
                        endpoint_name,
                        &format!(
                            "expected the avro schema to be of type record, found: `{}`",
                            serde_json::to_string(&sch)
                                .expect("unreachable: failed to serialize avro schema to string")
                        ),
                    ));
                };

                if record_schema
                    .fields
                    .iter()
                    .any(|f| f.name.eq_ignore_ascii_case(field))
                {
                    return Err(ControllerError::invalid_encoder_configuration(
                        endpoint_name,
                        &format!(
                            "the avro schema already contains a field named '{field}', which conflicts with the value specified in the 'cdc_field' property. Please choose a different 'cdc_field' value to avoid this naming conflict.",
                        ),
                    ));
                }

                record_schema.fields.push(
                    RecordField::builder()
                        .name(field.to_owned())
                        .schema(AvroSchema::String)
                        .build(),
                );

                let str = serde_json::to_string(&sch)
                    .expect("unreachable: failed to serialize avro schema to string");

                Some(Schema::parse_str(&str).expect("unreachable: failed to parse avro schema"))
            }
            None => None,
        };

        debug!(
            "Avro encoder {endpoint_name}: value schema: {}",
            schema_json(&value_avro_schema)
        );

        let key_avro_schema = if use_key(&config, is_index) {
            if let Some(key_schema) = &key_schema {
                let key_avro_schema = AvroSchemaBuilder::new()
                    .with_namespace(config.namespace.as_deref())
                    .relation_to_avro_schema(key_schema)
                    .map_err(|e| {
                        ControllerError::invalid_encoder_configuration(
                            endpoint_name,
                            &format!(
                                "error generating Avro schema for the SQL index {}: {e}",
                                key_schema.name.name()
                            ),
                        )
                    })?;

                debug!(
                    "Avro encoder {endpoint_name}: key schema: {}",
                    schema_json(&key_avro_schema)
                );

                Some(key_avro_schema)
            } else {
                debug!(
                    "Avro encoder {endpoint_name}: using the same schema for the key as for the value"
                );
                Some(value_avro_schema.clone())
            }
        } else {
            None
        };

        let sr_settings = schema_registry_settings(&config.registry_config)
            .map_err(|e| ControllerError::invalid_encoder_configuration(endpoint_name, &e))?;

        let mut value_schema_id = 0;
        let mut key_schema_id = 0;

        if let Some(sr_settings) = &sr_settings {
            let subject_name_strategy = if let Some(strategy) = &config.subject_name_strategy {
                strategy.to_owned()
            } else {
                match config.update_format {
                    AvroUpdateFormat::ConfluentJdbc => SubjectNameStrategy::TopicName,
                    AvroUpdateFormat::Raw => SubjectNameStrategy::RecordName,
                    AvroUpdateFormat::Debezium => SubjectNameStrategy::TopicName,
                }
            };

            let key_subject = if let Some(key_avro_schema) = &key_avro_schema {
                match subject_name_strategy {
                    SubjectNameStrategy::RecordName => {
                        Some(key_avro_schema.name().unwrap().fullname(None))
                    }
                    SubjectNameStrategy::TopicName => {
                        if let Some(topic) = &topic {
                            Some(format!("{topic}-key"))
                        } else {
                            return Err(ControllerError::invalid_encoder_configuration(
                                endpoint_name,
                                "'topic_name' subject strategy is only valid for connectors with Kafka transport",
                            ));
                        }
                    }
                    SubjectNameStrategy::TopicRecordName => {
                        // use `value_schema`, since the `-key` suffix encodes the fact that this is a key.
                        if let Some(topic) = &topic {
                            Some(format!(
                                "{topic}-{}-key",
                                value_avro_schema.name().unwrap().fullname(None)
                            ))
                        } else {
                            return Err(ControllerError::invalid_encoder_configuration(
                                endpoint_name,
                                "'topic_record_name' subject strategy is only valid for connectors with Kafka transport",
                            ));
                        }
                    }
                }
            } else {
                None
            };

            let value_subject = match subject_name_strategy {
                SubjectNameStrategy::RecordName => value_avro_schema.name().unwrap().fullname(None),
                SubjectNameStrategy::TopicName => {
                    if let Some(topic) = &topic {
                        if key_avro_schema.is_some() {
                            format!("{topic}-value")
                        } else {
                            topic.to_string()
                        }
                    } else {
                        return Err(ControllerError::invalid_encoder_configuration(
                            endpoint_name,
                            "'topic_name' subject strategy is only valid for connectors with Kafka transport",
                        ));
                    }
                }
                SubjectNameStrategy::TopicRecordName => {
                    if let Some(topic) = &topic {
                        if key_avro_schema.is_some() {
                            format!(
                                "{topic}-{}-value",
                                value_avro_schema.name().unwrap().fullname(None)
                            )
                        } else {
                            format!(
                                "{topic}-{}",
                                value_avro_schema.name().unwrap().fullname(None)
                            )
                        }
                    } else {
                        return Err(ControllerError::invalid_encoder_configuration(
                            endpoint_name,
                            "'topic_record_name' subject strategy is only valid for connectors with Kafka transport",
                        ));
                    }
                }
            };

            match value_avro_schema_with_cdc {
                Some(ref cdc_sch) => {
                    value_schema_id =
                        publish_schema(endpoint_name, cdc_sch, &value_subject, sr_settings)?
                }
                None => {
                    value_schema_id = publish_schema(
                        endpoint_name,
                        &value_avro_schema,
                        &value_subject,
                        sr_settings,
                    )?
                }
            };

            if let Some(key_avro_schema) = &key_avro_schema {
                key_schema_id = publish_schema(
                    endpoint_name,
                    key_avro_schema,
                    key_subject.as_ref().unwrap(),
                    sr_settings,
                )?;
            }
        };

        let mut value_buffer = vec![0u8; 5];
        let mut key_buffer = [0u8; 5];

        if !config.skip_schema_id {
            value_buffer[1..].clone_from_slice(&value_schema_id.to_be_bytes());
            key_buffer[1..].clone_from_slice(&key_schema_id.to_be_bytes());
        }

        Ok(Self {
            output_consumer,
            value_sql_schema: value_schema.clone(),
            value_avro_schema,
            key_sql_schema: key_schema.clone(),
            key_avro_schema,
            is_index,
            value_buffer,
            key_schema_id,
            value_schema_id,
            skip_schema_id: config.skip_schema_id,
            update_format: config.update_format,
            cdc_field: config.cdc_field,
            pool: None,
            threads: config.threads,
        })
    }

    /// Clears `buffer` for the next message, keeping the message header unless the encoder
    /// skips the schema id.
    fn start_message(skip_schema_id: bool, buffer: &mut Vec<u8>) {
        if !skip_schema_id {
            // 5 is the length of the Avro message header (magic byte + 4-byte schema id).
            buffer.truncate(5);
        } else {
            buffer.clear();
        }
    }

    /// Encode a non-indexed batch.
    ///
    /// Generates inserts and deletes, but not updates.
    fn encode_plain(&mut self, batch: Arc<dyn SerBatchReader>) -> AnyResult<()> {
        let mut cursor = if self.key_sql_schema.is_some() {
            // The stream is an indexed Z-set, but we only need to iterate over the values.
            CursorWithPolarity::new(Box::new(SerCursorFlattened::new(
                batch.cursor(RecordFormat::Avro)?,
            )))
        } else {
            CursorWithPolarity::new(batch.cursor(RecordFormat::Avro)?)
        };

        while cursor.key_valid() {
            while cursor.val_valid() {
                let mut w = cursor.weight();

                if !(-MAX_DUPLICATES..=MAX_DUPLICATES).contains(&w) {
                    bail!(
                        "Unable to output record with very large weight {w}. Consider adjusting your SQL queries to avoid duplicate output records, e.g., using 'SELECT DISTINCT'."
                    );
                }

                while w != 0 {
                    Self::start_message(self.skip_schema_id, &mut self.value_buffer);
                    cursor
                        .serialize_key_avro(
                            &self.value_avro_schema,
                            &HashMap::new(),
                            &mut self.value_buffer,
                        )
                        .map_err(|e| {
                            conversion_error("error converting record to Avro format", e)
                        })?;

                    match self.update_format {
                        AvroUpdateFormat::Raw => {
                            let op = if w > 0 { b"insert" } else { b"delete" };

                            self.output_consumer.push_key(
                                None,
                                Some(&self.value_buffer),
                                &[("op", Some(op))],
                                1,
                            );
                        }
                        AvroUpdateFormat::ConfluentJdbc if w > 0 => {
                            self.output_consumer.push_key(
                                Some(&self.value_buffer),
                                Some(&self.value_buffer),
                                &[],
                                1,
                            );
                        }
                        AvroUpdateFormat::ConfluentJdbc => {
                            self.output_consumer
                                .push_key(Some(&self.value_buffer), None, &[], 1);
                        }
                        AvroUpdateFormat::Debezium => unreachable!(),
                    }

                    if w > 0 {
                        w -= 1;
                    } else {
                        w += 1;
                    }
                }
                cursor.step_val();
            }
            cursor.step_key()?;
        }

        Ok(())
    }

    /// Encode an indexed batch.
    fn encode_indexed(&mut self, batch: Arc<dyn SerBatchReader>) -> AnyResult<()> {
        let pool = self
            .pool
            .get_or_insert_with(|| ThreadPool::new(self.threads));

        let (tx, rx) = crossbeam::channel::bounded(self.threads);

        for range in batch.split(self.threads, RecordFormat::Avro)? {
            let mut value_buffer = vec![0u8; 5];
            let mut key_buffer = vec![0u8; 5];

            if !self.skip_schema_id {
                value_buffer[1..].clone_from_slice(&self.value_schema_id.to_be_bytes());
                key_buffer[1..].clone_from_slice(&self.key_schema_id.to_be_bytes());
            }
            let mut encoder = AvroParallelEncoder {
                value_sql_schema: self.value_sql_schema.clone(),
                value_avro_schema: self.value_avro_schema.clone(),
                key_sql_schema: self.key_sql_schema.clone(),
                key_avro_schema: self.key_avro_schema.clone(),
                value_buffer,
                key_buffer,
                skip_schema_id: self.skip_schema_id,
                update_format: self.update_format.clone(),
                cdc_field: self.cdc_field.clone(),
                consumer: tx.clone(),
            };

            pool.execute(move || {
                let result = match range.cursor() {
                    Ok(mut cursor) => encoder.encode_indexed(cursor.as_mut()),
                    Err(e) => Err(e),
                };
                if let Err(e) = result {
                    let _ = encoder.consumer.send(ConsumerMessage::Error(e));
                }
            });
        }

        std::mem::drop(tx);

        let mut errors: Vec<AnyError> = Vec::new();

        while let Ok(msg) = rx.recv() {
            match msg {
                ConsumerMessage::PushKey {
                    key,
                    val,
                    headers,
                    num_records,
                } => self.output_consumer.push_key(
                    key.as_deref(),
                    val.as_deref(),
                    &headers
                        .iter()
                        .map(|(x, y)| (x.as_str(), y.as_deref()))
                        .collect::<Vec<_>>()[..],
                    num_records,
                ),
                ConsumerMessage::Error(e) => {
                    errors.push(e);
                }
            }
        }

        pool.join();

        let count = errors.len();
        let quoted = errors
            .iter()
            .position(|error| crate::format::find_first_error_with_user_data(error).is_some())
            .map(|index| errors.remove(index));
        if errors.is_empty() {
            return quoted.map_or(Ok(()), Err);
        }
        let messages = errors
            .iter()
            .map(crate::format::text_without_user_data)
            .collect::<Vec<_>>()
            .join("; ");
        let context = format!("{count} encoder worker(s) failed: {messages}");
        Err(match quoted {
            Some(error) => error.context(context),
            None => anyhow!(context),
        })
    }
}

impl Encoder for AvroEncoder {
    fn consumer(&mut self) -> &mut dyn OutputConsumer {
        self.output_consumer.as_mut()
    }

    fn encode(&mut self, batch: Arc<dyn SerBatchReader>) -> AnyResult<()> {
        if self.is_index {
            self.encode_indexed(batch)
        } else {
            self.encode_plain(batch)
        }
    }
}

fn publish_schema(
    endpoint_name: &str,
    schema: &AvroSchema,
    subject: &str,
    sr_settings: &SrSettings,
) -> Result<u32, ControllerError> {
    let supplied_schema = SuppliedSchema {
        name: schema.name().map(|n| n.fullname(None)),
        schema_type: SchemaType::Avro,
        schema: serde_json::to_string(schema).unwrap(),
        references: vec![],
    };

    /*let name = supplied_schema
    .name
    .as_ref()
    .ok_or_else(|| {
        ControllerError::invalid_encoder_configuration(
            endpoint_name,
            "Avro schema must be of type 'record'",
        )
    })?
    .clone();*/
    let registered_schema = post_schema(sr_settings, subject.to_string(), supplied_schema)
        .map_err(|e| {
            ControllerError::encode_error(
                endpoint_name,
                anyhow!("failed to post Avro schema to the schema registry: {e}"),
            )
        })?;
    debug!(
        "avro encoder {endpoint_name}: registered new avro schema '{subject}' with id {}, schema: {:?}",
        registered_schema.id, registered_schema
    );
    Ok(registered_schema.id)
}
