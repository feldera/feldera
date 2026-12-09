use crate::{
    ControllerError, DeCollectionHandle, InputBuffer, InputFormat, ParseError, Parser,
    catalog::{AvroStream, InputCollectionHandle},
    format::{
        Splitter, SpongeSplitter,
        avro::schema::{schema_json, validate_decodable_schema, validate_struct_schema},
    },
};
use apache_avro::{
    Schema as AvroSchema, from_avro_datum, schema::ResolvedSchema, types::Value as AvroValue,
};
use erased_serde::Serialize as ErasedSerialize;
use feldera_adapterlib::catalog::StagedBuffers;
use feldera_adapterlib::format::{OrderingRange, ParseResult, validate_ordering_column};
use feldera_adapterlib::{ConnectorMetadata, catalog::AvroSchemaRefs};
use feldera_types::{
    coordination::OrderKey,
    format::avro::{AvroParserConfig, AvroUpdateFormat},
    program_schema::{Field, Relation, SqlType},
    serde_with_context::{
        DateFormat, SqlSerdeConfig, TimeFormat, TimestampFormat,
        serde_config::{BinaryFormat, DecimalFormat, UuidFormat, VariantFormat},
    },
    variant::VariantValue,
};
use schema_registry_converter::blocking::schema_registry::{SrSettings, get_schema_by_id};
use serde::Deserialize;
use serde_urlencoded::Deserializer as UrlDeserializer;
use std::{
    borrow::Cow,
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tracing::{debug, info, warn};

// TODO: Error handling here is a bit of a mess. Schema parsing and validation happens
// as part of message processing; however since input_XXX methods must return `ParseError`,
// we end up wrapping other error types like schema validation errors in ParseError.
// The right solution is to allow `input_chunk` to return the more general
// `ControllerError` type.  There are multiple concurrent refactorings of this crate
// going on at the moment, so we'll do this later.

use super::{
    coercion::{Coerced, Coercion, field_coercion},
    resolve_ref,
    schema::{lookup_field, schema_unwrap_optional},
    schema_registry_settings,
};

pub const fn avro_de_config() -> &'static SqlSerdeConfig {
    &SqlSerdeConfig {
        timestamp_format: TimestampFormat::MicrosSinceEpoch,
        timestamp_tz_format: TimestampFormat::MicrosSinceEpoch,
        time_format: TimeFormat::Micros,
        date_format: DateFormat::DaysSinceEpoch,
        decimal_format: DecimalFormat::String,
        variant_format: VariantFormat::JsonString,
        binary_format: BinaryFormat::Bytes,
        // Both Debezium and JDBC connectors use string encoding for UUIDs.
        // Avro doesn't have a built-in UUID type, and it's possible that some
        // other formats use byte array encoding. If we have to support those, this
        // will need to be made configurable.
        uuid_format: UuidFormat::String,
        positional_fields: false,
        absent_columns: None,
    }
}

pub struct AvroInputFormat;

impl InputFormat for AvroInputFormat {
    fn name(&self) -> Cow<'static, str> {
        Cow::Borrowed("avro")
    }

    fn new_parser(
        &self,
        endpoint_name: &str,
        input_handle: &InputCollectionHandle,
        config: &serde_json::Value,
    ) -> Result<Box<dyn Parser>, ControllerError> {
        let config = serde_json_path_to_error::from_value::<AvroParserConfig>(config.clone())
            .map_err(|e| ControllerError::parser_config_field_error(endpoint_name, &e))?;

        let parser = AvroParser::create(
            endpoint_name,
            &input_handle.schema,
            input_handle.handle.fork(),
            config,
        )?;

        Ok(Box::new(parser) as Box<dyn Parser>)
    }

    fn config_from_http_query(
        &self,
        endpoint_name: &str,
        query: &str,
    ) -> Result<Box<dyn ErasedSerialize>, ControllerError> {
        Ok(Box::new(
            AvroParserConfig::deserialize(UrlDeserializer::new(form_urlencoded::parse(
                query.as_bytes(),
            )))
            .map_err(|e| ControllerError::parser_config_parse_error(endpoint_name, &e))?,
        ))
    }
}

#[derive(Clone)]
struct AvroOrderingLookup {
    field_index: usize,
    field_name: String,
    coercion: Option<Coercion>,
}

#[derive(Clone)]
struct AvroOrderingConfig {
    field: Field,
    lookup: Option<AvroOrderingLookup>,
}

fn compute_avro_ordering_lookup(
    value_schema: &AvroSchema,
    refs: &AvroSchemaRefs,
    field: &Field,
) -> Option<AvroOrderingLookup> {
    let resolved = resolve_ref(value_schema, refs).ok()?;
    let AvroSchema::Record(record_schema) = resolved else {
        return None;
    };
    let record_field = lookup_field(&record_schema.fields, field)?;
    let field_index = record_schema
        .fields
        .iter()
        .position(|f| f.name == record_field.name)?;
    let coercion = field_coercion(&record_field.custom_attributes, &record_field.schema, refs);
    Some(AvroOrderingLookup {
        field_index,
        field_name: record_field.name.clone(),
        coercion,
    })
}

fn extract_avro_order_key(
    record: &AvroValue,
    ordering: &AvroOrderingConfig,
) -> Result<Option<OrderKey>, String> {
    let Some(lookup) = &ordering.lookup else {
        return Ok(None);
    };
    let AvroValue::Record(fields) = record else {
        return Err(format!("expected an Avro record, but found '{record:?}'"));
    };
    let mut val = match fields.get(lookup.field_index) {
        Some((name, val)) if name == &lookup.field_name => val,
        _ => match fields.iter().find(|(name, _)| name == &lookup.field_name) {
            Some((_, val)) => val,
            None => return Ok(None),
        },
    };
    while let AvroValue::Union(_, inner) = val {
        val = inner;
    }
    if matches!(val, AvroValue::Null) {
        return Ok(None);
    }
    if let Some(coercion) = lookup.coercion {
        return match coercion.coerce(val)? {
            Coerced::I64(micros) => Ok(Some(OrderKey::from_i64(micros))),
            Coerced::Str(s) => Err(format!(
                "unexpected coerced string '{s}' for ordering column '{}'",
                ordering.field.name.sql_name()
            )),
        };
    }

    match ordering.field.columntype.typ {
        SqlType::TinyInt | SqlType::SmallInt | SqlType::Int | SqlType::BigInt => {
            let v = match val {
                AvroValue::Int(v) => i64::from(*v),
                AvroValue::Long(v) => *v,
                other => {
                    return Err(format!(
                        "expected integer value for ordering column '{}', found '{other:?}'",
                        ordering.field.name.sql_name()
                    ));
                }
            };
            Ok(Some(OrderKey::from_i64(v)))
        }
        SqlType::UTinyInt | SqlType::USmallInt | SqlType::UInt | SqlType::UBigInt => {
            let v = match val {
                AvroValue::Int(v) => u64::try_from(*v).map_err(|_| {
                    format!(
                        "negative value {v} for unsigned ordering column '{}'",
                        ordering.field.name.sql_name()
                    )
                })?,
                AvroValue::Long(v) => u64::try_from(*v).map_err(|_| {
                    format!(
                        "negative value {v} for unsigned ordering column '{}'",
                        ordering.field.name.sql_name()
                    )
                })?,
                other => {
                    return Err(format!(
                        "expected unsigned integer value for ordering column '{}', found '{other:?}'",
                        ordering.field.name.sql_name()
                    ));
                }
            };
            Ok(Some(OrderKey::U64(v)))
        }
        SqlType::Timestamp => {
            let micros = match val {
                AvroValue::TimestampMicros(m)
                | AvroValue::LocalTimestampMicros(m)
                | AvroValue::Long(m) => *m,
                AvroValue::TimestampMillis(m) | AvroValue::LocalTimestampMillis(m) => {
                    m.checked_mul(1000).ok_or_else(|| {
                        format!(
                            "timestamp value {m}ms overflows microseconds for ordering column '{}'",
                            ordering.field.name.sql_name()
                        )
                    })?
                }
                other => {
                    return Err(format!(
                        "expected timestamp value for ordering column '{}', found '{other:?}'",
                        ordering.field.name.sql_name()
                    ));
                }
            };
            Ok(Some(OrderKey::from_i64(micros)))
        }
        SqlType::Date => {
            let days = match val {
                AvroValue::Date(d) | AvroValue::Int(d) => i64::from(*d),
                AvroValue::Long(d) => *d,
                other => {
                    return Err(format!(
                        "expected date value for ordering column '{}', found '{other:?}'",
                        ordering.field.name.sql_name()
                    ));
                }
            };
            Ok(Some(OrderKey::from_i64(days)))
        }
        other => Err(format!(
            "unsupported SQL type {other} for ordering column '{}'",
            ordering.field.name.sql_name()
        )),
    }
}

struct AvroParser {
    endpoint_name: String,
    sr_settings: Option<SrSettings>,
    input_handle: Box<dyn DeCollectionHandle>,
    input_stream: Box<dyn AvroStream>,
    config: AvroParserConfig,
    relation_schema: Relation,

    schema_id: Option<u32>,
    schema: Option<AvroSchema>,
    last_event_number: u64,

    ordering: Option<AvroOrderingConfig>,
    current_range: Option<OrderingRange>,

    /// Schema cache shared between all clones of this connector.
    ///
    /// When the connector first starts, the first worker to get a message will retrieve
    /// the schema; the other workers will get it from the cache.  Likewise, if the schema
    /// changes later, the new one will only be retrieved once.
    ///
    /// Note that we cache errors to avoid spamming the schema registry when the
    /// schema is invalid.
    #[allow(clippy::type_complexity)]
    schema_cache: Arc<Mutex<HashMap<u32, Result<(AvroSchema, AvroSchemaRefs), String>>>>,
}

impl AvroParser {
    fn create(
        endpoint_name: &str,
        relation_schema: &Relation,
        input_handle: Box<dyn DeCollectionHandle>,
        config: AvroParserConfig,
    ) -> Result<Self, ControllerError> {
        let sr_settings = schema_registry_settings(&config.registry_config)
            .map_err(|e| ControllerError::invalid_parser_configuration(endpoint_name, &e))?;

        if config.schema.is_none() && sr_settings.is_none() {
            return Err(ControllerError::invalid_parser_configuration(
                endpoint_name,
                "Avro connector configuration missing schema information; please specify either a static schema using the 'schema' property or a schema registry using the 'registry_urls' property",
            ));
        }

        if config.schema.is_some() && sr_settings.is_some() {
            return Err(ControllerError::invalid_parser_configuration(
                endpoint_name,
                "'schema' and 'registry_urls' properties are mutually exclusive; please specify either a static schema using the 'schema' property or a schema registry using the 'registry_urls' property, but not both",
            ));
        }

        if config.schema.is_none() && config.skip_schema_id {
            return Err(ControllerError::invalid_parser_configuration(
                endpoint_name,
                "Avro connector, configured with 'skip_schema_id' flag, does not specify an Avro schema; please provide the schema definition in the 'schema' field",
            ));
        }

        match config.update_format {
            AvroUpdateFormat::ConfluentJdbc => {
                return Err(ControllerError::invalid_parser_configuration(
                    endpoint_name,
                    "'confluent_jdbc' data change event format is not yet supported by the Avro parser",
                ));
            }
            AvroUpdateFormat::Debezium | AvroUpdateFormat::Raw => (),
        }

        if let Some(cdc_field) = &config.cdc_field {
            if config.update_format != AvroUpdateFormat::Raw {
                return Err(ControllerError::invalid_parser_configuration(
                    endpoint_name,
                    "`cdc_field` is only supported with 'raw' update format",
                ));
            }

            if cdc_field.is_empty() {
                return Err(ControllerError::invalid_parser_configuration(
                    endpoint_name,
                    "`cdc_field` must not be empty",
                ));
            }

            // An upsert only replaces the old row if the table has a primary key.
            if relation_schema.primary_key.is_none() {
                warn!(
                    "avro parser {endpoint_name}: `cdc_field` is set, but table '{}' has no primary key: a 'U' record adds a row instead of replacing the old one, and a 'D' record for a row that is not in the table produces incorrect results",
                    relation_schema.name.name()
                );
            }
        }

        let input_stream = input_handle.configure_avro_deserializer()?;
        let mut parser = Self {
            endpoint_name: endpoint_name.to_string(),
            input_handle,
            sr_settings,
            input_stream,
            config: config.clone(),
            schema_id: None,
            relation_schema: relation_schema.clone(),
            schema: None,
            last_event_number: 0,
            ordering: None,
            current_range: None,
            schema_cache: Arc::new(Mutex::new(HashMap::new())),
        };

        if let Some(schema) = &config.schema {
            let (schema, refs, value_schema) = parser.validate_schema(schema)?;
            parser.set_schema(schema, &refs, &value_schema)?;
        }

        Ok(parser)
    }

    fn lookup_schema(&mut self, schema_id: u32) -> Result<(AvroSchema, AvroSchemaRefs), String> {
        let mut cache = self.schema_cache.lock().unwrap();

        if let Some(res) = cache.get(&schema_id) {
            return res.clone();
        }

        info!(
            "avro parser {}: encountered new schema id {schema_id}",
            self.endpoint_name
        );

        match get_schema_by_id(schema_id, self.sr_settings.as_ref().unwrap()) {
            Err(e) => {
                let error = format!(
                    "error retrieving Avro schema {schema_id} from the schema registry: {e}"
                );

                cache.insert(schema_id, Err(error.clone()));
                Err(error)
            }
            Ok(schema) => {
                debug!(
                    "avro parser: {}: retrieved new schema (id: {schema_id}): {}",
                    self.endpoint_name, &schema.schema
                );

                match self.validate_schema(&schema.schema) {
                    Err(e) => {
                        cache.insert(schema_id, Err(e.to_string()));
                        Err(e.to_string())
                    }
                    Ok((schema, refs, _)) => {
                        cache.insert(schema_id, Ok((schema.clone(), refs.clone())));
                        Ok((schema, refs))
                    }
                }
            }
        }
    }

    /// Decodes all following messages with `schema`, and has the stream convert the records
    /// in them with `value_schema`, whose named references `refs` resolves.
    fn set_schema(
        &mut self,
        schema: AvroSchema,
        refs: &AvroSchemaRefs,
        value_schema: &AvroSchema,
    ) -> Result<(), ControllerError> {
        debug!("Setting Avro schema: {}", schema_json(&schema));

        self.input_stream
            .configure_schema(value_schema, refs)
            .map_err(|e| ControllerError::schema_validation_error(&e.to_string()))?;
        if let Some(ordering) = &mut self.ordering {
            ordering.lookup =
                compute_avro_ordering_lookup(value_schema, refs, &ordering.field);
        }
        self.schema = Some(schema);

        Ok(())
    }

    fn record_ordering_key(&mut self, record: &AvroValue, data: &[u8]) -> Result<(), ParseError> {
        let Some(ordering) = &self.ordering else {
            return Ok(());
        };
        let key = extract_avro_order_key(record, ordering).map_err(|e| {
            ParseError::bin_event_error(
                format!("error extracting ordering key from Avro record: {e}"),
                self.last_event_number,
                data,
                None,
            )
        })?;
        if let Some(key) = key {
            OrderingRange::extend(&mut self.current_range, OrderingRange::singleton(key));
        }
        Ok(())
    }

    fn value_schema<'a>(&self, schema: &'a AvroSchema) -> Result<&'a AvroSchema, ControllerError> {
        match self.config.update_format {
            AvroUpdateFormat::Raw => Ok(schema),
            AvroUpdateFormat::Debezium => match schema {
                AvroSchema::Record(record_schema) => {
                    let before_field = *record_schema.lookup.get("before").ok_or_else(|| {
                        ControllerError::schema_validation_error(&format!(
                            "invalid Debezium Avro schema: schema is missing the 'before' field: {}", schema_json(schema)
                        ))
                    })?;
                    let before_schema = &record_schema.fields[before_field].schema;
                    Ok(schema_unwrap_optional(before_schema).0)
                }
                _ => Err(ControllerError::schema_validation_error(&format!(
                    "invalid Debezium Avro schema: expected schema of type 'record', but found: {}",
                    schema_json(schema)
                ))),
            },
            AvroUpdateFormat::ConfluentJdbc => {
                unreachable!()
            }
        }
    }

    fn validate_schema(
        &self,
        schema_str: &str,
    ) -> Result<(AvroSchema, AvroSchemaRefs, AvroSchema), ControllerError> {
        // Debezium encodes some columns with `connect.name` annotations that
        // `apache-avro` drops for primitive types. Hoist them onto their record
        // fields so they survive parsing (see `super::coercion`).
        let schema_str: Cow<str> =
            if matches!(self.config.update_format, AvroUpdateFormat::Debezium) {
                super::coercion::hoist_coercible_types(schema_str)
                    .map(Cow::Owned)
                    .unwrap_or(Cow::Borrowed(schema_str))
            } else {
                Cow::Borrowed(schema_str)
            };

        let schema = AvroSchema::parse_str(&schema_str).map_err(|e| {
            ControllerError::invalid_parser_configuration(
                &self.endpoint_name,
                &format!("error parsing Avro schema: {e}"),
            )
        })?;

        let resolved = ResolvedSchema::try_from(&schema).map_err(|e| {
            ControllerError::invalid_parser_configuration(
                &self.endpoint_name,
                &format!("error resolving Avro schema: {e}"),
            )
        })?;

        let refs = resolved
            .get_names()
            .iter()
            .map(|(name, schema)| (name.clone(), (*schema).clone()))
            .collect();

        validate_decodable_schema(&schema, &refs).map_err(|e| {
            ControllerError::schema_validation_error(&format!("error validating Avro schema: {e}"))
        })?;

        let value_schema = self.value_schema(&schema)?.clone();

        validate_struct_schema(&value_schema, &refs, &self.relation_schema.fields).map_err(
            |e| {
                ControllerError::schema_validation_error(&format!(
                    "error validating Avro schema: {e}"
                ))
            },
        )?;

        if let Some(cdc_field) = &self.config.cdc_field {
            validate_cdc_field_schema(&value_schema, &refs, cdc_field).map_err(|e| {
                ControllerError::schema_validation_error(&format!(
                    "error validating Avro schema: {e}"
                ))
            })?;
        }

        Ok((schema, refs, value_schema))
    }

    fn input(
        &mut self,
        data: &[u8],
        metadata: Option<ConnectorMetadata>,
    ) -> Result<(), ParseError> {
        self.last_event_number += 1;

        let n_bytes = data.len();
        let (mut record, metadata) = if !self.config.skip_schema_id {
            if data.len() < 5 {
                return Err(ParseError::bin_event_error(
                        "Avro record is less than 5 bytes long (valid Avro records must include a 5-byte header)".to_string(),
                        self.last_event_number,
                        data,
                        None,
                    ));
            }

            if data[0] != 0 {
                return Err(ParseError::bin_event_error(
                        "the first byte in an Avro record is not 0 (valid Avro records start with a 0 magic byte)".to_string(),
                        self.last_event_number,
                        data,
                        None,
                    ));
            }

            let schema_id = u32::from_be_bytes(data[1..5].try_into().unwrap());

            // Ignore the schema id if the connector has a statically configured schema.
            if self.config.schema.is_none() {
                // New or modified schema detected - retrieve the schema from the registry.
                if self.schema_id != Some(schema_id) {
                    let (schema, refs) = self.lookup_schema(schema_id).map_err(|e| {
                        ParseError::bin_event_error(e, self.last_event_number, data, None)
                    })?;
                    let value_schema = self.value_schema(&schema).unwrap().clone();
                    self.set_schema(schema, &refs, &value_schema).map_err(|e| {
                        ParseError::bin_event_error(
                            e.to_string(),
                            self.last_event_number,
                            data,
                            None,
                        )
                    })?;

                    self.schema_id = Some(schema_id);

                    // TODO: rate-limit errors.
                }
            }

            let mut metadata = metadata.unwrap_or_default();
            metadata.insert(
                "avro_schema_id",
                VariantValue::Int64(self.schema_id.unwrap_or(0).into()),
            );
            let metadata = Some(metadata);

            (&data[5..], metadata)
        } else {
            (data, metadata)
        };

        // At this point we should either have a statically configured schema or a successfully installed schema from
        // the schema registry.
        assert!(self.schema.is_some());
        let schema = self.schema.as_ref().unwrap();

        let avro_value = from_avro_datum(schema, &mut record, None).map_err(|e| {
            ParseError::bin_envelope_error(format!("error parsing avro record: {e}"), record, None)
        })?;
        // `from_avro_datum` leaves the bytes after the datum in `record`.
        if !record.is_empty() {
            return Err(ParseError::bin_envelope_error(
                format!(
                    "{} trailing bytes after the Avro datum; a message holds exactly one datum",
                    record.len()
                ),
                data,
                None,
            ));
        }

        match self.config.update_format {
            AvroUpdateFormat::Raw => {
                let insert = match &self.config.cdc_field {
                    Some(cdc_field) => cdc_field_polarity(&avro_value, cdc_field).map_err(|e| {
                        ParseError::bin_event_error(e, self.last_event_number, data, None)
                    })?,
                    None => true,
                };
                if insert {
                    self.input_stream
                        .insert(&avro_value, n_bytes, &metadata)
                } else {
                    self.input_stream
                        .delete(&avro_value, n_bytes, &metadata)
                }
                .map_err(|e| {
                    ParseError::bin_event_error(
                        format!(
                            "error converting avro record to table row (record: {avro_value:?}): {e}"
                        ),
                        self.last_event_number,
                        data,
                        None,
                    )
                })?;
                self.record_ordering_key(&avro_value, data)?;
            }
            AvroUpdateFormat::Debezium => {
                let (before, after) = Self::extract_debezium_values(&avro_value)?;
                let (before_bytes, after_bytes) = match (before.is_some(), after.is_some()) {
                    (true, true) => {
                        let half = n_bytes / 2;
                        (half, n_bytes - half)
                    }
                    (_, false) => (n_bytes, 0),
                    (false, true) => (0, n_bytes),
                };
                if let Some(before) = before {
                    self.input_stream.delete(before, before_bytes, &metadata).map_err(|e| {
                        ParseError::bin_event_error(
                            format!(
                                "error converting 'before' record to table row (record: {before:?}): {e}"
                            ),
                            self.last_event_number,
                            data,
                            None,
                        )
                    })?;
                    self.record_ordering_key(before, data)?;
                }
                if let Some(after) = after {
                    self.input_stream.insert(after, after_bytes, &metadata).map_err(|e| {
                            ParseError::bin_event_error(
                                format!(
                                    "error converting 'after' record to table row (record: {after:?}): {e}"
                                ),
                                self.last_event_number,
                                data,
                                None,
                            )
                        })?;
                    self.record_ordering_key(after, data)?;
                }
            }
            AvroUpdateFormat::ConfluentJdbc => {
                unreachable!()
            }
        }

        Ok(())
    }

    /// Extract before and after fields from a debezium value.
    fn extract_debezium_values(
        value: &AvroValue,
    ) -> Result<(Option<&AvroValue>, Option<&AvroValue>), ParseError> {
        let AvroValue::Record(fields) = value else {
            return Err(ParseError::bin_envelope_error(
                format!(
                    "not a valid Debezium message: expected Avro record, but found '{value:?}'"
                ),
                &[],
                None,
            ));
        };

        let mut before = None;
        let mut after = None;
        let mut fields = fields.iter();

        let mut field = fields.next();

        let mut seen_before = false;
        let mut seen_after = false;

        while let Some((name, value)) = field {
            if name == "before" {
                seen_before = true;
                if let AvroValue::Union(_, val) = value
                    && **val != AvroValue::Null
                {
                    before = Some(&**val);
                }

                if seen_after {
                    break;
                }
            }

            if name == "after" {
                seen_after = true;
                if let AvroValue::Union(_, val) = value
                    && **val != AvroValue::Null
                {
                    after = Some(&**val);
                }
                if seen_before {
                    break;
                }
            }
            field = fields.next();
        }

        Ok((before, after))
    }
}

/// Check that `cdc_field` is a `string` or `enum` field of the record.
fn validate_cdc_field_schema(
    schema: &AvroSchema,
    refs: &AvroSchemaRefs,
    cdc_field: &str,
) -> Result<(), String> {
    let AvroSchema::Record(record_schema) = schema else {
        return Err(format!(
            "expected schema of type 'record', but found {}",
            schema_json(schema)
        ));
    };

    let Some(&index) = record_schema.lookup.get(cdc_field) else {
        return Err(format!(
            "field '{cdc_field}', specified in the 'cdc_field' property, is missing in the Avro schema"
        ));
    };

    let field_schema = &record_schema.fields[index].schema;
    match resolve_ref(schema_unwrap_optional(field_schema).0, refs) {
        Ok(AvroSchema::String | AvroSchema::Enum(_)) => Ok(()),
        _ => Err(format!(
            "field '{cdc_field}', specified in the 'cdc_field' property, must be of type 'string' or 'enum', but found {}",
            schema_json(field_schema)
        )),
    }
}

/// Return `true` to insert the record, `false` to delete it.
fn cdc_field_polarity(record: &AvroValue, cdc_field: &str) -> Result<bool, String> {
    let AvroValue::Record(fields) = record else {
        return Err(format!("expected an Avro record, but found '{record:?}'"));
    };

    let op = match fields.iter().find(|(name, _)| name == cdc_field) {
        Some((_, AvroValue::Union(_, value))) => &**value,
        Some((_, value)) => value,
        None => return Err(format!("the record has no '{cdc_field}' field")),
    };

    match op {
        AvroValue::String(op) | AvroValue::Enum(_, op) => match op.as_str() {
            "I" | "U" => Ok(true),
            "D" => Ok(false),
            _ => Err(format!(
                "invalid value '{op}' in the '{cdc_field}' field; expected 'I' (insert), 'U' (upsert), or 'D' (delete)"
            )),
        },
        _ => Err(format!(
            "invalid value '{op:?}' in the '{cdc_field}' field; expected 'I' (insert), 'U' (upsert), or 'D' (delete)"
        )),
    }
}

impl Parser for AvroParser {
    fn splitter(&self) -> Box<dyn Splitter> {
        Box::new(SpongeSplitter)
    }
    fn parse(
        &mut self,
        data: &[u8],
        metadata: Option<ConnectorMetadata>,
    ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
        let result = self.parse_ordered(data, metadata);
        (result.buffer, result.errors)
    }

    fn configure_ordering(&mut self, column: &Field) -> Result<(), ControllerError> {
        validate_ordering_column(column)?;
        let lookup = if let Some(schema) = &self.schema {
            let resolved = ResolvedSchema::try_from(schema).map_err(|e| {
                ControllerError::invalid_parser_configuration(
                    &self.endpoint_name,
                    &format!("error resolving Avro schema: {e}"),
                )
            })?;
            let refs: AvroSchemaRefs = resolved
                .get_names()
                .iter()
                .map(|(name, schema)| (name.clone(), (*schema).clone()))
                .collect();
            let value_schema = self.value_schema(schema)?;
            compute_avro_ordering_lookup(value_schema, &refs, column)
        } else {
            None
        };
        self.ordering = Some(AvroOrderingConfig {
            field: column.clone(),
            lookup,
        });
        Ok(())
    }

    fn parse_ordered(
        &mut self,
        data: &[u8],
        metadata: Option<ConnectorMetadata>,
    ) -> ParseResult {
        self.current_range = None;
        let errors = self
            .input(data, metadata)
            .map_or_else(|e| vec![e], |_| Vec::new());
        let buffer = self.input_stream.take_all();
        let ordering_range = if buffer.is_some() {
            self.current_range.take()
        } else {
            self.current_range = None;
            None
        };
        ParseResult {
            buffer,
            ordering_range,
            errors,
        }
    }

    fn fork(&self) -> Box<dyn Parser> {
        Box::new(AvroParser {
            endpoint_name: self.endpoint_name.clone(),
            input_handle: self.input_handle.fork(),
            sr_settings: self.sr_settings.clone(),
            input_stream: self.input_stream.fork(),
            config: self.config.clone(),
            schema_id: self.schema_id,
            relation_schema: self.relation_schema.clone(),
            schema: self.schema.clone(),
            last_event_number: 0,
            ordering: self.ordering.clone(),
            current_range: None,
            schema_cache: self.schema_cache.clone(),
        })
    }

    fn stage(&self, buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
        self.input_stream.stage(buffers)
    }
}
