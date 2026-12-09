//! JSON format parser.

use super::{DebeziumUpdate, InsDelUpdate};
use crate::catalog::InputCollectionHandle;
use crate::format::{InputBuffer, LineSplitter};
use crate::{
    ControllerError,
    catalog::{DeCollectionStream, RecordFormat},
    format::{InputFormat, ParseError, Parser},
};
use erased_serde::Serialize as ErasedSerialize;
use chrono::{DateTime, NaiveDate, NaiveDateTime};
use feldera_adapterlib::ConnectorMetadata;
use feldera_adapterlib::catalog::StagedBuffers;
use feldera_adapterlib::format::{OrderingRange, ParseResult, Splitter, validate_ordering_column};
use feldera_types::format::json::{JsonLines, JsonParserConfig, JsonUpdateFormat};
use feldera_types::program_schema::{Field, SqlType};
use feldera_types::serde_with_context::{DateFormat, SqlSerdeConfig, TimestampFormat};
use serde::Deserialize;
use serde::Deserializer as _;
use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, Visitor};
use serde_json::value::RawValue;
use serde_json::{Value as JsonValue, json};
use serde_urlencoded::Deserializer as UrlDeserializer;
use std::borrow::Cow;

/// JSON format parser.
pub struct JsonInputFormat;

trait UpdateFormat {
    fn error() -> &'static str;
    fn array_error() -> &'static str;
    fn example() -> Option<&'static str>;
    fn array_example() -> Option<&'static str>;
    fn apply(
        self,
        parser: &mut JsonParser,
        metadata: &Option<ConnectorMetadata>,
    ) -> Result<usize, ParseError>;
}

impl UpdateFormat for InsDelUpdate<&'_ RawValue> {
    fn error() -> &'static str {
        "error deserializing JSON string as a single-row update"
    }

    fn array_error() -> &'static str {
        "error deserializing string as a JSON array of updates"
    }

    fn example() -> Option<&'static str> {
        Some("Example valid JSON: '{{\"insert\": {{...}} }}'")
    }

    fn array_example() -> Option<&'static str> {
        Some("Example valid JSON: '[{{\"insert\": {{...}} }}, {{\"delete\": {{...}} }}]'")
    }

    fn apply(
        self,
        parser: &mut JsonParser,
        metadata: &Option<ConnectorMetadata>,
    ) -> Result<usize, ParseError> {
        let mut updates = 0;

        if let Some(val) = self.delete {
            parser.delete(val, metadata)?;
            updates += 1;
        }

        if let Some(val) = self.insert {
            parser.insert(val, metadata)?;
            updates += 1;
        }

        if let Some(val) = self.update {
            parser.update(val, metadata)?;
            updates += 1;
        }

        Ok(updates)
    }
}

impl UpdateFormat for DebeziumUpdate<&'_ RawValue> {
    fn error() -> &'static str {
        "error deserializing JSON string as a Debezium CDC event"
    }

    fn array_error() -> &'static str {
        "error deserializing string as a JSON array of Debezium CDC events"
    }

    fn example() -> Option<&'static str> {
        Some(
            "Example valid JSON: '{{\"payload\": {{\"op\": \"u\", \"before\": {{...}}, \"after\": {{...}} }} }}'",
        )
    }

    fn array_example() -> Option<&'static str> {
        Some(
            "Example valid JSON: '[{{\"payload\": {{\"op\": \"u\", \"before\": {{...}}, \"after\": {{...}} }} }}]'",
        )
    }

    fn apply(
        self,
        parser: &mut JsonParser,
        metadata: &Option<ConnectorMetadata>,
    ) -> Result<usize, ParseError> {
        // TODO: validate table name.
        // We currently allow a JSON connector to feed data to a single table.
        // The name of the table may or may not match table name in the CDC
        // stream.  In the future we will allow demultiplexing a JSON stream
        // to multiple tables.  Connector config will specify available tables
        // and mapping between CDC and DBSP table names.
        /*if let Some(table) = &self.paylolad.table {
            check that table name matches??
        };*/

        // TODO: validate CDC op code (c|d|u).  This opcode seems redundant.
        // We must always delete the `before` record and insert the `after`
        // record (if present).
        /*
        match update.payload.op {
            CdcOp::Create =>,
            CdcOp::Delete =>,
            CdcOp::Update =>
        }*/

        let mut updates = 0;

        if let Some(before) = &self.payload.before {
            parser.delete(before, metadata)?;
            updates += 1;
        };

        if let Some(after) = &self.payload.after {
            parser.insert(after, metadata)?;
            updates += 1;
        };

        Ok(updates)
    }
}

impl UpdateFormat for &'_ RawValue {
    fn error() -> &'static str {
        "failed to parse JSON string"
    }

    fn array_error() -> &'static str {
        "error deserializing string as a JSON array"
    }

    fn example() -> Option<&'static str> {
        None
    }

    fn array_example() -> Option<&'static str> {
        None
    }

    fn apply(
        self,
        parser: &mut JsonParser,
        metadata: &Option<ConnectorMetadata>,
    ) -> Result<usize, ParseError> {
        parser.insert(self, metadata)?;
        Ok(1)
    }
}

impl InputFormat for JsonInputFormat {
    fn name(&self) -> Cow<'static, str> {
        Cow::Borrowed("json")
    }

    fn new_parser(
        &self,
        endpoint_name: &str,
        input_handle: &InputCollectionHandle,
        config: &serde_json::Value,
    ) -> Result<Box<dyn Parser>, ControllerError> {
        let config = if config.is_null() { &json!({}) } else { config };
        let config = serde_json_path_to_error::from_value::<JsonParserConfig>(config.clone())
            .map_err(|e| ControllerError::parser_config_field_error(endpoint_name, &e))?;
        validate_parser_config(&config, endpoint_name)?;
        let input_stream = input_handle
            .handle
            .configure_deserializer(RecordFormat::Json(config.json_flavor.clone()))?;
        Ok(Box::new(JsonParser::new(input_stream, config)) as Box<dyn Parser>)
    }

    fn config_from_http_query(
        &self,
        endpoint_name: &str,
        query: &str,
    ) -> Result<Box<dyn ErasedSerialize>, ControllerError> {
        Ok(Box::new(
            JsonParserConfig::deserialize(UrlDeserializer::new(form_urlencoded::parse(
                query.as_bytes(),
            )))
            .map_err(|e| ControllerError::parser_config_parse_error(endpoint_name, &e))?,
        ))
    }
}

fn validate_parser_config(
    config: &JsonParserConfig,
    endpoint_name: &str,
) -> Result<(), ControllerError> {
    // No wildcard: a new update format must be classified here, because the
    // parser panics on a format it does not support.
    match config.update_format {
        JsonUpdateFormat::InsertDelete | JsonUpdateFormat::Debezium | JsonUpdateFormat::Raw => {
            Ok(())
        }
        JsonUpdateFormat::Snowflake | JsonUpdateFormat::Redis => {
            Err(ControllerError::input_format_not_supported(
                endpoint_name,
                &unsupported_update_format(&config.update_format),
            ))
        }
    }
}

/// Error message for an update format that JSON input does not support.
///
/// The list of formats here must match the ones that `validate_parser_config`
/// accepts.
fn unsupported_update_format(update_format: &JsonUpdateFormat) -> String {
    format!(
        "update format '{update_format}' is not supported for JSON input streams; use one of \
         'insert_delete', 'debezium', or 'raw'"
    )
}

fn looks_like_insert_delete_envelope_object(value: &JsonValue) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };

    let mut has_action_key = false;
    for (key, value) in object {
        match key.as_str() {
            "table" => (),
            "insert" | "delete" | "update" => {
                if has_action_key || (!value.is_object() && !value.is_array()) {
                    return false;
                }
                has_action_key = true;
            }
            _ => return false,
        }
    }
    has_action_key
}

fn looks_like_insert_delete_envelope(update: &RawValue) -> bool {
    let Ok(value) = serde_json::from_str::<JsonValue>(update.get()) else {
        return false;
    };

    looks_like_insert_delete_envelope_object(&value)
        || value.as_array().is_some_and(|array| {
            !array.is_empty() && array.iter().all(looks_like_insert_delete_envelope_object)
        })
}

#[derive(Clone)]
struct JsonOrderingConfig {
    field: Field,
    serde_config: SqlSerdeConfig,
}

fn deserialize_timestamp_micros<'de, D>(
    deserializer: D,
    format: TimestampFormat,
) -> Result<i64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match format {
        TimestampFormat::Default | TimestampFormat::Rfc3339 => {
            let s: Cow<'de, str> = Deserialize::deserialize(deserializer)?;
            let s = s.trim();
            if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
                return Ok(dt.to_utc().timestamp_micros());
            }
            for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"] {
                if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
                    return Ok(ndt.and_utc().timestamp_micros());
                }
            }
            Err(serde::de::Error::custom(format!(
                "invalid timestamp string '{s}'"
            )))
        }
        TimestampFormat::String(fmt) => {
            let s: Cow<'de, str> = Deserialize::deserialize(deserializer)?;
            NaiveDateTime::parse_from_str(s.trim(), fmt)
                .map(|ndt| ndt.and_utc().timestamp_micros())
                .map_err(|e| {
                    serde::de::Error::custom(format!("invalid timestamp string '{s}': {e}"))
                })
        }
        TimestampFormat::MillisSinceEpoch => {
            let millis: i64 = Deserialize::deserialize(deserializer)?;
            millis
                .checked_mul(1000)
                .ok_or_else(|| serde::de::Error::custom("timestamp milliseconds overflow"))
        }
        TimestampFormat::MicrosSinceEpoch => Deserialize::deserialize(deserializer),
        TimestampFormat::MicrosSinceEpochOrString(fmt) => {
            #[derive(Deserialize)]
            #[serde(untagged)]
            enum MicrosOrStr<'a> {
                Micros(i64),
                Str(Cow<'a, str>),
            }
            match MicrosOrStr::deserialize(deserializer)? {
                MicrosOrStr::Micros(m) => Ok(m),
                MicrosOrStr::Str(s) => NaiveDateTime::parse_from_str(s.trim(), fmt)
                    .map(|ndt| ndt.and_utc().timestamp_micros())
                    .map_err(|e| {
                        serde::de::Error::custom(format!("invalid timestamp string '{s}': {e}"))
                    }),
            }
        }
    }
}

fn deserialize_date_days<'de, D>(
    deserializer: D,
    format: DateFormat,
) -> Result<i64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match format {
        DateFormat::String(fmt) => {
            let s: Cow<'de, str> = Deserialize::deserialize(deserializer)?;
            NaiveDate::parse_from_str(s.trim(), fmt)
                .map(|d| d.signed_duration_since(NaiveDate::default()).num_days())
                .map_err(|e| serde::de::Error::custom(format!("invalid date string '{s}': {e}")))
        }
        DateFormat::DaysSinceEpoch => i32::deserialize(deserializer).map(i64::from),
    }
}

fn deserialize_order_key<'de, D>(
    deserializer: D,
    sql_type: SqlType,
    serde_config: &'de SqlSerdeConfig,
) -> Result<feldera_types::coordination::OrderKey, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use feldera_types::coordination::OrderKey;
    match sql_type {
        SqlType::TinyInt => i8::deserialize(deserializer).map(|v| OrderKey::from_i64(v.into())),
        SqlType::SmallInt => i16::deserialize(deserializer).map(|v| OrderKey::from_i64(v.into())),
        SqlType::Int => i32::deserialize(deserializer).map(|v| OrderKey::from_i64(v.into())),
        SqlType::BigInt => i64::deserialize(deserializer).map(OrderKey::from_i64),
        SqlType::UTinyInt => u8::deserialize(deserializer).map(|v| OrderKey::U64(v.into())),
        SqlType::USmallInt => u16::deserialize(deserializer).map(|v| OrderKey::U64(v.into())),
        SqlType::UInt => u32::deserialize(deserializer).map(|v| OrderKey::U64(v.into())),
        SqlType::UBigInt => u64::deserialize(deserializer).map(OrderKey::U64),
        SqlType::Timestamp => {
            deserialize_timestamp_micros(deserializer, serde_config.timestamp_format.clone())
                .map(OrderKey::from_i64)
        }
        SqlType::Date => {
            deserialize_date_days(deserializer, serde_config.date_format.clone())
                .map(OrderKey::from_i64)
        }
        _ => Err(serde::de::Error::custom(format!(
            "unsupported SQL type for ordering key: {sql_type}"
        ))),
    }
}

struct OrderKeySeed<'a> {
    sql_type: SqlType,
    serde_config: &'a SqlSerdeConfig,
}

impl<'de> DeserializeSeed<'de> for OrderKeySeed<'de> {
    type Value = Option<feldera_types::coordination::OrderKey>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct OptVisitor<'de> {
            sql_type: SqlType,
            serde_config: &'de SqlSerdeConfig,
        }

        impl<'de> Visitor<'de> for OptVisitor<'de> {
            type Value = Option<feldera_types::coordination::OrderKey>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("an optional ordering key")
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(None)
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(None)
            }

            fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                deserialize_order_key(deserializer, self.sql_type, self.serde_config).map(Some)
            }
        }

        deserializer.deserialize_option(OptVisitor {
            sql_type: self.sql_type,
            serde_config: self.serde_config,
        })
    }
}

fn extract_json_order_key<'a>(
    val: &'a RawValue,
    ordering: &'a JsonOrderingConfig,
) -> Result<Option<feldera_types::coordination::OrderKey>, serde_json::Error> {
    struct RecordVisitor<'a> {
        ordering: &'a JsonOrderingConfig,
    }

    impl<'de> Visitor<'de> for RecordVisitor<'de> {
        type Value = Option<feldera_types::coordination::OrderKey>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a JSON object")
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            let mut key_value = None;
            while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                let matches = if self.ordering.field.name.case_sensitive {
                    key == self.ordering.field.name.name()
                } else {
                    key.eq_ignore_ascii_case(&self.ordering.field.name.name())
                };
                if matches {
                    key_value = map.next_value_seed(OrderKeySeed {
                        sql_type: self.ordering.field.columntype.typ,
                        serde_config: &self.ordering.serde_config,
                    })?;
                } else {
                    let _ = map.next_value::<IgnoredAny>()?;
                }
            }
            Ok(key_value)
        }
    }

    let mut deserializer = serde_json::Deserializer::from_str(val.get());
    deserializer.deserialize_map(RecordVisitor { ordering })
}

struct JsonParser {
    /// Input handle to push parsed data to.
    input_stream: Box<dyn DeCollectionStream>,
    config: JsonParserConfig,
    last_event_number: u64,
    ordering: Option<JsonOrderingConfig>,
    current_range: Option<OrderingRange>,
}

impl JsonParser {
    fn raw_format_insert_delete_mismatch_error(update: &RawValue) -> Option<ParseError> {
        looks_like_insert_delete_envelope(update).then(|| {
            ParseError::text_envelope_error(
                "payload looks like an insert/delete envelope; the configured `raw` update format expects plain rows".to_string(),
                update.get(),
                Some(Cow::from(
                    "Set `format.config.update_format` to `insert_delete` for payloads like {\"insert\": {...}} or {\"delete\": {...}}.",
                )),
            )
        })
    }

    fn new(input_stream: Box<dyn DeCollectionStream>, config: JsonParserConfig) -> Self {
        Self {
            input_stream,
            config,
            last_event_number: 0,
            ordering: None,
            current_range: None,
        }
    }

    fn record_ordering_key(&mut self, val: &RawValue) -> Result<(), ParseError> {
        let Some(ordering) = &self.ordering else {
            return Ok(());
        };
        let key = extract_json_order_key(val, ordering).map_err(|e| {
            ParseError::text_event_error(
                "failed to extract ordering key from JSON record",
                e,
                self.last_event_number + 1,
                Some(val.get()),
                None,
            )
        })?;
        if let Some(key) = key {
            OrderingRange::extend(&mut self.current_range, OrderingRange::singleton(key));
        }
        Ok(())
    }

    fn delete(
        &mut self,
        val: &RawValue,
        metadata: &Option<ConnectorMetadata>,
    ) -> Result<(), ParseError> {
        let old_len = self.input_stream.len().records;
        self.input_stream
            .delete(val.get().as_bytes(), metadata)
            .map_err(|e| {
                ParseError::text_event_error(
                    "failed to deserialize JSON record",
                    e,
                    self.last_event_number + 1,
                    Some(val.get()),
                    None,
                )
            })?;
        if let Err(e) = self.record_ordering_key(val) {
            self.input_stream.truncate(old_len);
            return Err(e);
        }
        Ok(())
    }

    fn insert(
        &mut self,
        val: &RawValue,
        metadata: &Option<ConnectorMetadata>,
    ) -> Result<(), ParseError> {
        let old_len = self.input_stream.len().records;
        self.input_stream
            .insert(val.get().as_bytes(), metadata)
            .map_err(|e| {
                ParseError::text_event_error(
                    "failed to deserialize JSON record",
                    e,
                    self.last_event_number + 1,
                    Some(val.get()),
                    None,
                )
            })?;
        if let Err(e) = self.record_ordering_key(val) {
            self.input_stream.truncate(old_len);
            return Err(e);
        }
        Ok(())
    }

    fn update(
        &mut self,
        val: &RawValue,
        metadata: &Option<ConnectorMetadata>,
    ) -> Result<(), ParseError> {
        let old_len = self.input_stream.len().records;
        self.input_stream
            .update(val.get().as_bytes(), metadata)
            .map_err(|e| {
                ParseError::text_event_error(
                    "failed to deserialize JSON record",
                    e,
                    self.last_event_number + 1,
                    Some(val.get()),
                    None,
                )
            })?;
        if let Err(e) = self.record_ordering_key(val) {
            self.input_stream.truncate(old_len);
            return Err(e);
        }
        Ok(())
    }

    fn apply_update<'de, F>(
        &mut self,
        update: &'de RawValue,
        metadata: &Option<ConnectorMetadata>,
        errors: &mut Vec<ParseError>,
    ) where
        F: UpdateFormat + Deserialize<'de>,
    {
        if self.config.array {
            match serde_json::from_str::<Vec<F>>(update.get()) {
                Err(e) => {
                    errors.push(ParseError::text_envelope_error(
                        format!("{}: {e}", F::array_error()),
                        update.get(),
                        F::array_example().map(Cow::from),
                    ));
                }
                Ok(updates) => {
                    let mut error = false;
                    let old_n_records = self.input_stream.len().records;
                    let old_range = self.current_range.clone();
                    for update in updates {
                        if let Err(e) = update.apply(self, metadata) {
                            error = true;
                            errors.push(e);
                        }
                        self.last_event_number += 1;
                    }
                    if error {
                        self.input_stream.truncate(old_n_records);
                        self.current_range = old_range;
                    }
                }
            };
        } else {
            match serde_json::from_str::<F>(update.get()) {
                Err(e) => {
                    errors.push(ParseError::text_event_error(
                        F::error(),
                        e,
                        self.last_event_number + 1,
                        Some(update.get()),
                        F::example().map(Cow::from),
                    ));
                }
                Ok(update) => {
                    if let Err(e) = update.apply(self, metadata) {
                        errors.push(e);
                    }
                }
            }
            self.last_event_number += 1;
        }
    }
}

impl Parser for JsonParser {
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
        self.ordering = Some(JsonOrderingConfig {
            field: column.clone(),
            serde_config: SqlSerdeConfig::from(self.config.json_flavor.clone()),
        });
        Ok(())
    }

    fn parse_ordered(
        &mut self,
        data: &[u8],
        metadata: Option<ConnectorMetadata>,
    ) -> ParseResult {
        self.current_range = None;
        let mut errors = Vec::new();

        let mut stream = serde_json::Deserializer::from_slice(data).into_iter::<&RawValue>();

        while let Some(update) = stream.next() {
            let update = match update {
                Err(e) => {
                    let json_str = String::from_utf8_lossy(&data[stream.byte_offset()..]);
                    errors.push(ParseError::text_envelope_error(
                        format!("failed to parse string as a JSON document: {e}"),
                        &json_str,
                        None,
                    ));
                    break;
                }
                Ok(update) => update,
            };

            match self.config.update_format {
                JsonUpdateFormat::InsertDelete => {
                    self.apply_update::<InsDelUpdate<_>>(update, &metadata, &mut errors)
                }
                JsonUpdateFormat::Debezium => {
                    self.apply_update::<DebeziumUpdate<_>>(update, &metadata, &mut errors)
                }
                JsonUpdateFormat::Raw => {
                    let errors_before = errors.len();
                    self.apply_update::<&RawValue>(update, &metadata, &mut errors);
                    // On parse failure, check if the user sent insert/delete
                    // envelopes with the raw format and provide a better hint.
                    if errors.len() > errors_before
                        && let Some(error) = Self::raw_format_insert_delete_mismatch_error(update)
                    {
                        errors.truncate(errors_before);
                        errors.push(error);
                    }
                }
                JsonUpdateFormat::Redis | JsonUpdateFormat::Snowflake => {
                    // `validate_parser_config` rejects these formats, so this
                    // is unreachable.  Report an error instead of panicking:
                    // a panic here would happen while a transport holds locks.
                    errors.push(ParseError::text_envelope_error(
                        unsupported_update_format(&self.config.update_format),
                        update.get(),
                        None,
                    ));
                    break;
                }
            }
        }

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

    fn stage(&self, buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
        self.input_stream.stage(buffers)
    }

    fn fork(&self) -> Box<dyn Parser> {
        Box::new(Self {
            input_stream: self.input_stream.fork(),
            config: self.config.clone(),
            last_event_number: 0,
            ordering: self.ordering.clone(),
            current_range: None,
        })
    }

    fn splitter(&self) -> Box<dyn Splitter> {
        match self.config.lines {
            JsonLines::Single => Box::new(LineSplitter),
            JsonLines::Multiple => Box::new(JsonSplitter::default()),
        }
    }
}

/// Splits between JSON top-level objects and arrays.
///
/// This does the minimal amount of parsing necessary to find breakpoints in RFC
/// 8259-compliant JSON.
#[derive(Copy, Clone, Debug, Default, PartialEq)]
enum JsonSplitter {
    /// Only whitespace has been seen so far.
    #[default]
    Start,

    /// Parsing a value, nested inside `.0` levels of braces and brackets.
    Value(usize),

    /// Inside a quoted string, nested inside `.0` levels of braces and
    /// brackets.
    Quote(usize),

    /// Inside a quoted string and the previous character was a backslash,
    /// nested inside `.0` levels of braces and brackets.
    Backslash(usize),
}

/// Character category.
enum Cc {
    /// ASCII white space.
    Space,

    /// `[` or `{`.
    Left,

    /// `}` or ]`.
    Right,

    /// `"`.
    Quote,

    /// `\`.
    Backslash,

    /// Any other character.
    Other,
}

impl From<u8> for Cc {
    fn from(value: u8) -> Self {
        match value {
            b'\t' | b'\n' | b'\x0C' | b'\r' | b' ' => Self::Space,
            b'[' | b'{' => Self::Left,
            b']' | b'}' => Self::Right,
            b'"' => Self::Quote,
            b'\\' => Self::Backslash,
            _ => Self::Other,
        }
    }
}

impl Splitter for JsonSplitter {
    fn input(&mut self, data: &[u8]) -> Option<usize> {
        let mut iter = data.iter().copied().enumerate();

        // Splitter reached end of fragment when parsing a string--finish parsing the string.
        if matches!(self, Self::Quote(_) | Self::Backslash(_)) {
            *self = self.parse_string(&mut iter);
        }

        while let Some((index, c)) = iter.next() {
            *self = match (*self, Cc::from(c)) {
                (Self::Start, Cc::Space) => *self,
                (Self::Start, Cc::Left) => Self::Value(1),
                (Self::Start, Cc::Quote) => Self::Quote(0).parse_string(&mut iter),
                (Self::Start, _) => Self::Value(0),
                (Self::Value(0), Cc::Other) => *self,
                (Self::Value(0), _) => {
                    *self = Self::Start;
                    return Some(index);
                }
                (Self::Value(1), Cc::Right) => {
                    *self = Self::Start;
                    return Some(index + 1);
                }
                (Self::Value(nest), Cc::Right) => Self::Value(nest - 1),
                (Self::Value(nest), Cc::Left) => Self::Value(nest + 1),
                (Self::Value(nest), Cc::Quote) => Self::Quote(nest).parse_string(&mut iter),
                (Self::Value(_), _) => *self,
                _ => panic!("unexpected JsonSplitter state"),
            };
        }
        None
    }

    fn clear(&mut self) {
        *self = Self::default();
    }
}

impl JsonSplitter {
    /// Parse quoted string.
    ///
    /// This is an optimization: we can iterate ove the string faster by only considering
    /// relevant states.
    fn parse_string(mut self, iter: &mut impl Iterator<Item = (usize, u8)>) -> Self {
        for (_, c) in iter.by_ref() {
            match (self, c) {
                (Self::Quote(nest), b'"') => {
                    return Self::Value(nest);
                }
                (Self::Quote(nest), b'\\') => self = Self::Backslash(nest),
                (Self::Backslash(nest), _) => self = Self::Quote(nest),
                _ => {}
            }
        }
        self
    }
}

#[cfg(any(test, feature = "testing"))]
pub mod test {
    #[cfg(test)]
    use super::JsonSplitter;
    use crate::test::{engine_test, parser, relations, render, rows};
    use JsonLines::{Multiple, Single};
    use JsonUpdateFormat::{Debezium, InsertDelete, Raw};
    use chrono::DateTime;
    #[cfg(test)]
    use feldera_adapterlib::format::Splitter;
    use feldera_adapterlib::{
        ConnectorMetadata,
        format::{InputBuffer, ParseError, Parser},
        test::{ConnectorTestEngine, InputOptions, Updates},
    };
    use feldera_types::{
        config::FormatConfig,
        format::json::{JsonFlavor, JsonLines, JsonParserConfig, JsonUpdateFormat},
        program_schema::{ColumnType, Field, Relation},
        variant::VariantValue,
    };
    use proptest::prelude::*;
    use std::{borrow::Cow, collections::BTreeMap, panic::Location};

    /// The table that most cases parse into.
    pub fn relation() -> Relation {
        Relation::new(
            "json_input".into(),
            vec![
                Field::new("b".into(), ColumnType::boolean(false)),
                Field::new("i".into(), ColumnType::int(false)),
                Field::new("s".into(), ColumnType::varchar(true)),
            ],
            false,
            BTreeMap::new(),
        )
    }

    /// A table whose columns other than `i` take their values from the Kafka connector
    /// attributes of the same names, as [`metadata_options`] declares.
    pub fn metadata_relation() -> Relation {
        Relation::new(
            "json_metadata".into(),
            vec![
                Field::new("i".into(), ColumnType::int(false)),
                Field::new("kafka_headers".into(), ColumnType::variant(false)),
                Field::new("kafka_topic".into(), ColumnType::varchar(false)),
                Field::new("kafka_timestamp".into(), ColumnType::timestamp(false)),
                Field::new("kafka_partition".into(), ColumnType::int(false)),
                Field::new("kafka_offset".into(), ColumnType::bigint(false)),
            ],
            false,
            BTreeMap::new(),
        )
    }

    /// The input options of [`metadata_relation`]: each Kafka column's DEFAULT reads the
    /// attribute of the same name.
    pub fn metadata_options() -> InputOptions {
        InputOptions {
            soft_delete: false,
            attribute_defaults: [
                "kafka_headers",
                "kafka_topic",
                "kafka_timestamp",
                "kafka_partition",
                "kafka_offset",
            ]
            .into_iter()
            .map(|name| (name.to_string(), name.to_string()))
            .collect(),
        }
    }

    /// One case: the chunks that the parser reads, each with the errors that it reports, and
    /// the updates that the table receives, in order.
    struct Case {
        location: &'static Location<'static>,
        config: JsonParserConfig,
        chunks: Vec<(&'static str, Vec<ParseError>)>,
        updates: Vec<(i64, &'static str)>,
        metadata: Option<ConnectorMetadata>,
    }

    impl Case {
        #[track_caller]
        fn new(
            config: JsonParserConfig,
            chunks: Vec<(&'static str, Vec<ParseError>)>,
            updates: Vec<(i64, &'static str)>,
        ) -> Self {
            Self {
                location: Location::caller(),
                config,
                chunks,
                updates,
                metadata: None,
            }
        }

        fn with_metadata(self, metadata: ConnectorMetadata) -> Self {
            Self {
                metadata: Some(metadata),
                ..self
            }
        }
    }

    /// A JSON parser configuration of the default flavor.
    fn config(update_format: JsonUpdateFormat, array: bool, lines: JsonLines) -> JsonParserConfig {
        JsonParserConfig {
            update_format,
            json_flavor: JsonFlavor::Default,
            array,
            lines,
        }
    }

    /// The error for a chunk that is not JSON.
    fn document_error(message: &str, text: &str) -> ParseError {
        ParseError::text_envelope_error(message.to_string(), text, None)
    }

    /// The error for record number `event`, which does not fit the table.
    fn record_error(message: &str, event: u64, field: Option<&str>, text: &str) -> ParseError {
        ParseError::new(
            message.to_string(),
            Some(event),
            field.map(str::to_string),
            Some(text),
            None,
            None,
            Some("text_event_err".to_string()),
        )
    }

    /// Runs each case on a fresh input collection of `relation`.
    fn run(
        engine: &dyn ConnectorTestEngine,
        relation: &Relation,
        options: &InputOptions,
        cases: Vec<Case>,
    ) {
        for case in cases {
            let collection = engine.input_collection(relation, options).unwrap();
            let format = FormatConfig {
                name: Cow::from("json"),
                config: serde_json::to_value(&case.config).unwrap(),
            };
            let mut parser = parser(collection.as_ref(), &format);
            parser.on_error(Some(Box::new(|_, _| {})));
            for (chunk, errors) in &case.chunks {
                let (mut buffer, reported) = parser.parse(chunk.as_bytes(), case.metadata.clone());
                assert_eq!(&reported, errors, "{}", case.location);
                buffer.flush().unwrap();
            }
            let expected = Updates::from_json(collection.schema(), &case.updates).unwrap();
            assert_eq!(collection.updates().unwrap(), expected, "{}", case.location);
        }
    }

    /// Raw rows, alone or several to a chunk, as objects or as arrays of column values.
    #[engine_test(requires(JsonArrayRecords))]
    pub fn raw_records(engine: &dyn ConnectorTestEngine) {
        run(
            engine,
            &relation(),
            &InputOptions::default(),
            vec![
                Case::new(
                    config(Raw, false, Single),
                    vec![(r#"{"b": true, "i": 0}"#, vec![])],
                    vec![(1, r#"{"b": true, "i": 0}"#)],
                ),
                Case::new(
                    config(Raw, false, Multiple),
                    vec![("{\n    \"b\": true,\n    \"i\": 0\n}\n", vec![])],
                    vec![(1, r#"{"b": true, "i": 0}"#)],
                ),
                Case::new(
                    config(Raw, false, Single),
                    vec![(r#"[true, 0, "a"]"#, vec![])],
                    vec![(1, r#"{"b": true, "i": 0, "s": "a"}"#)],
                ),
                Case::new(
                    config(Raw, true, Single),
                    vec![(r#"[{"b": true, "i": 0}]"#, vec![])],
                    vec![(1, r#"{"b": true, "i": 0}"#)],
                ),
                Case::new(
                    config(Raw, true, Single),
                    vec![(r#"[[true, 0, "b"]]"#, vec![])],
                    vec![(1, r#"{"b": true, "i": 0, "s": "b"}"#)],
                ),
                // Two records in one chunk.
                Case::new(
                    config(Raw, false, Single),
                    vec![(
                        r#"{"b": true, "i": 0}{"b": false, "i": 100, "s": "foo"}"#,
                        vec![],
                    )],
                    vec![
                        (1, r#"{"b": true, "i": 0}"#),
                        (1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
                Case::new(
                    config(Raw, false, Single),
                    vec![(r#"[true, 0, "c"][false, 100, "foo"]"#, vec![])],
                    vec![
                        (1, r#"{"b": true, "i": 0, "s": "c"}"#),
                        (1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
                Case::new(
                    config(Raw, true, Single),
                    vec![(
                        r#"[{"b": true, "i": 0},{"b": false, "i": 100, "s": "foo"}]"#,
                        vec![],
                    )],
                    vec![
                        (1, r#"{"b": true, "i": 0}"#),
                        (1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
                Case::new(
                    config(Raw, true, Single),
                    vec![(r#"[[true, 0, "d"],[false, 100, "foo"]]"#, vec![])],
                    vec![
                        (1, r#"{"b": true, "i": 0, "s": "d"}"#),
                        (1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
                // Two chunks of one record each.
                Case::new(
                    config(Raw, false, Single),
                    vec![
                        (r#"{"b": true, "i": 0}"#, vec![]),
                        (r#"{"b": false, "i": 100, "s": "foo"}"#, vec![]),
                    ],
                    vec![
                        (1, r#"{"b": true, "i": 0}"#),
                        (1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
                Case::new(
                    config(Raw, false, Single),
                    vec![
                        (r#"[true, 0, "e"]"#, vec![]),
                        (r#"[false, 100, "foo"]"#, vec![]),
                    ],
                    vec![
                        (1, r#"{"b": true, "i": 0, "s": "e"}"#),
                        (1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
                Case::new(
                    config(Raw, true, Single),
                    vec![
                        (r#"[{"b": true, "i": 0}]"#, vec![]),
                        (r#"[{"b": false, "i": 100, "s": "foo"}]"#, vec![]),
                    ],
                    vec![
                        (1, r#"{"b": true, "i": 0}"#),
                        (1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
                Case::new(
                    config(Raw, true, Single),
                    vec![
                        (r#"[[true, 0, "e"]]"#, vec![]),
                        (r#"[[false, 100, "foo"]]"#, vec![]),
                    ],
                    vec![
                        (1, r#"{"b": true, "i": 0, "s": "e"}"#),
                        (1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
            ],
        );
    }

    /// Raw input that is an insert/delete envelope, that is not JSON, or whose records do not
    /// fit the table. A record that does not fit is dropped, along with the rest of its array.
    #[engine_test(requires(SerdeParseErrors))]
    pub fn raw_errors(engine: &dyn ConnectorTestEngine) {
        let envelope_hint = |text: &str| {
            ParseError::text_envelope_error(
                "payload looks like an insert/delete envelope; the configured `raw` update format expects plain rows".to_string(),
                text,
                Some(Cow::from(
                    "Set `format.config.update_format` to `insert_delete` for payloads like {\"insert\": {...}} or {\"delete\": {...}}.",
                )),
            )
        };
        run(
            engine,
            &relation(),
            &InputOptions::default(),
            vec![
                Case::new(
                    config(Raw, false, Single),
                    vec![(
                        r#"{"insert": {"b": true, "i": 0}}"#,
                        vec![envelope_hint(r#"{"insert": {"b": true, "i": 0}}"#)],
                    )],
                    vec![],
                ),
                Case::new(
                    config(Raw, true, Single),
                    vec![(
                        r#"[{"insert": {"b": true, "i": 0}}]"#,
                        vec![envelope_hint(r#"[{"insert": {"b": true, "i": 0}}]"#)],
                    )],
                    vec![],
                ),
                // Not JSON.
                Case::new(
                    config(Raw, false, Single),
                    vec![
                        (r#"{"b": true, "i": 0}"#, vec![]),
                        (
                            r#"{"b": false, "i": 100, "s":"#,
                            vec![document_error(
                                "failed to parse string as a JSON document: EOF while parsing a value at line 1 column 27",
                                r#"{"b": false, "i": 100, "s":"#,
                            )],
                        ),
                    ],
                    vec![(1, r#"{"b": true, "i": 0}"#)],
                ),
                Case::new(
                    config(Raw, false, Single),
                    vec![
                        (r#"[true, 0, "f"]"#, vec![]),
                        (
                            r#"[false, 100, "#,
                            vec![document_error(
                                "failed to parse string as a JSON document: EOF while parsing a value at line 1 column 13",
                                r#"[false, 100, "#,
                            )],
                        ),
                    ],
                    vec![(1, r#"{"b": true, "i": 0, "s": "f"}"#)],
                ),
                Case::new(
                    config(Raw, true, Single),
                    vec![
                        (r#"[{"b": true, "i": 0}]"#, vec![]),
                        (
                            r#"[{"b": false, "i": 100, "s":"#,
                            vec![document_error(
                                "failed to parse string as a JSON document: EOF while parsing a value at line 1 column 28",
                                r#"[{"b": false, "i": 100, "s":"#,
                            )],
                        ),
                    ],
                    vec![(1, r#"{"b": true, "i": 0}"#)],
                ),
                Case::new(
                    config(Raw, true, Single),
                    vec![
                        (r#"[[true, 0, "g"]]"#, vec![]),
                        (
                            r#"[[false, 100, "s":"#,
                            vec![document_error(
                                "failed to parse string as a JSON document: expected `,` or `]` at line 1 column 18",
                                r#"[[false, 100, "s":"#,
                            )],
                        ),
                    ],
                    vec![(1, r#"{"b": true, "i": 0, "s": "g"}"#)],
                ),
                // JSON whose records do not fit the table.
                Case::new(
                    config(Raw, false, Single),
                    vec![
                        (r#"{"b": true, "i": 0}"#, vec![]),
                        (
                            r#"{"b": false, "i": 5}{"b": false}{"b": false, "i": "hello"}"#,
                            vec![
                                record_error(
                                    "failed to deserialize JSON record: missing field `i` at line 1 column 12",
                                    3,
                                    None,
                                    r#"{"b": false}"#,
                                ),
                                record_error(
                                    "failed to deserialize JSON record: error parsing field 'i': invalid type: string \"hello\", expected i32 at line 1 column 25",
                                    4,
                                    Some("i"),
                                    r#"{"b": false, "i": "hello"}"#,
                                ),
                            ],
                        ),
                    ],
                    vec![
                        (1, r#"{"b": true, "i": 0}"#),
                        (1, r#"{"b": false, "i": 5}"#),
                    ],
                ),
                Case::new(
                    config(Raw, true, Single),
                    vec![
                        (r#"[{"b": true, "i": 0}]"#, vec![]),
                        (
                            r#"[{"b": false, "i": 5},{"b": false}]"#,
                            vec![record_error(
                                "failed to deserialize JSON record: missing field `i` at line 1 column 12",
                                3,
                                None,
                                r#"{"b": false}"#,
                            )],
                        ),
                        (
                            r#"[{"b": false, "i": 5},{"b": 20, "i": 10}]"#,
                            vec![record_error(
                                "failed to deserialize JSON record: error parsing field 'b': invalid type: integer `20`, expected a boolean at line 1 column 8",
                                5,
                                Some("b"),
                                r#"{"b": 20, "i": 10}"#,
                            )],
                        ),
                    ],
                    vec![(1, r#"{"b": true, "i": 0}"#)],
                ),
                Case::new(
                    config(Raw, true, Single),
                    vec![
                        (r#"[[true, 0, "h"]]"#, vec![]),
                        (
                            r#"[{"b": false, "i": 5},[false]]"#,
                            vec![record_error(
                                "failed to deserialize JSON record: invalid length 1, expected 3 columns at line 1 column 7",
                                3,
                                None,
                                "[false]",
                            )],
                        ),
                    ],
                    vec![(1, r#"{"b": true, "i": 0, "s": "h"}"#)],
                ),
            ],
        );
    }

    /// Inserts and deletes in the insert/delete format, alone or several to a chunk.
    #[engine_test(requires(JsonArrayRecords))]
    pub fn insert_delete_records(engine: &dyn ConnectorTestEngine) {
        run(
            engine,
            &relation(),
            &InputOptions::default(),
            vec![
                Case::new(
                    config(InsertDelete, false, Single),
                    vec![(r#"{"insert": {"b": true, "i": 0}}"#, vec![])],
                    vec![(1, r#"{"b": true, "i": 0}"#)],
                ),
                Case::new(
                    config(InsertDelete, false, Multiple),
                    vec![(
                        "\n{\n    \"insert\": {\n        \"b\": true,\n        \"i\": 0\n    }\n}\n",
                        vec![],
                    )],
                    vec![(1, r#"{"b": true, "i": 0}"#)],
                ),
                Case::new(
                    config(InsertDelete, true, Single),
                    vec![(r#"[{"insert": {"b": true, "i": 0}}]"#, vec![])],
                    vec![(1, r#"{"b": true, "i": 0}"#)],
                ),
                // Two records in one chunk.
                Case::new(
                    config(InsertDelete, false, Single),
                    vec![(
                        r#"{"insert": {"b": true, "i": 0}}{"delete": {"b": false, "i": 100, "s": "foo"}}"#,
                        vec![],
                    )],
                    vec![
                        (1, r#"{"b": true, "i": 0}"#),
                        (-1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
                Case::new(
                    config(InsertDelete, true, Single),
                    vec![(
                        r#"[{"insert": {"b": true, "i": 0}}, {"delete": {"b": false, "i": 100, "s": "foo"}}]"#,
                        vec![],
                    )],
                    vec![
                        (1, r#"{"b": true, "i": 0}"#),
                        (-1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
                Case::new(
                    config(InsertDelete, true, Single),
                    vec![(
                        r#"[{"insert": [true, 0, "a"]}, {"delete": {"b": false, "i": 100, "s": "foo"}}]"#,
                        vec![],
                    )],
                    vec![
                        (1, r#"{"b": true, "i": 0, "s": "a"}"#),
                        (-1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
                // Two chunks of one record each.
                Case::new(
                    config(InsertDelete, false, Single),
                    vec![
                        (r#"{"insert": {"b": true, "i": 0}}"#, vec![]),
                        (r#"{"delete": {"b": false, "i": 100, "s": "foo"}}"#, vec![]),
                    ],
                    vec![
                        (1, r#"{"b": true, "i": 0}"#),
                        (-1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
            ],
        );
    }

    /// Insert/delete input that is not JSON, that is not an envelope, or whose records do not
    /// fit the table.
    #[engine_test(requires(SerdeParseErrors))]
    pub fn insert_delete_errors(engine: &dyn ConnectorTestEngine) {
        let missing_i = |event| {
            record_error(
                "failed to deserialize JSON record: missing field `i` at line 1 column 12",
                event,
                None,
                r#"{"b": false}"#,
            )
        };
        run(engine, &relation(), &InputOptions::default(), vec![
            // Not JSON.
            Case::new(
                config(InsertDelete, false, Single),
                vec![
                    (r#"{"insert": {"b": true, "i": 0}}"#, vec![]),
                    (r#"{"delete": {"b": false, "i": 100, "s":"#, vec![document_error("failed to parse string as a JSON document: EOF while parsing a value at line 1 column 38", r#"{"delete": {"b": false, "i": 100, "s":"#)]),
                ],
                vec![(1, r#"{"b": true, "i": 0}"#)],
            ),
            Case::new(
                config(InsertDelete, true, Single),
                vec![
                    (r#"[{"insert": {"b": true, "i": 0}}]"#, vec![]),
                    (r#"[{"delete": {"b": false, "i": 100, "s":"#, vec![document_error("failed to parse string as a JSON document: EOF while parsing a value at line 1 column 39", r#"[{"delete": {"b": false, "i": 100, "s":"#)]),
                ],
                vec![(1, r#"{"b": true, "i": 0}"#)],
            ),
            // JSON whose records do not fit the table.
            Case::new(
                config(InsertDelete, false, Single),
                vec![
                    (r#"{"insert": {"b": true, "i": 0}}"#, vec![]),
                    (r#"{"insert": {"b": false, "i": 5}}{"delete": {"b": false}}"#, vec![missing_i(3)]),
                ],
                vec![(1, r#"{"b": true, "i": 0}"#), (1, r#"{"b": false, "i": 5}"#)],
            ),
            Case::new(
                config(InsertDelete, true, Single),
                vec![
                    (r#"[{"insert": {"b": true, "i": 0}}]"#, vec![]),
                    (r#"[{"insert": {"b": false, "i": 5}},{"delete": {"b": false}}]"#, vec![missing_i(3)]),
                ],
                vec![(1, r#"{"b": true, "i": 0}"#)],
            ),
            Case::new(
                config(InsertDelete, true, Single),
                vec![
                    (r#"[{"insert": {"b": true, "i": 0}}]"#, vec![]),
                    (r#"[{"insert": {"b": false, "i": 5}},{"delete": {"b": false}}]"#, vec![missing_i(3)]),
                    (r#"[{"insert": {"b": true, "i": 0}}]"#, vec![]),
                    (r#"[{"delete": {"b": false}}]"#, vec![missing_i(5)]),
                    (r#"[{"b": false}]"#, vec![ParseError::text_envelope_error(
                        "error deserializing string as a JSON array of updates: unknown field `b`, expected one of `table`, `insert`, `delete`, `update` at line 1 column 5".to_string(),
                        r#"[{"b": false}]"#,
                        Some(Cow::from("Example valid JSON: '[{{\"insert\": {{...}} }}, {{\"delete\": {{...}} }}]'")),
                    )]),
                ],
                vec![(1, r#"{"b": true, "i": 0}"#), (1, r#"{"b": true, "i": 0}"#)],
            ),
        ]);
    }

    /// Debezium change events: creates, updates as a delete and an insert, and deletes.
    #[engine_test(requires(JsonArrayRecords))]
    pub fn debezium_records(engine: &dyn ConnectorTestEngine) {
        run(
            engine,
            &relation(),
            &InputOptions::default(),
            vec![
                Case::new(
                    config(Debezium, false, Single),
                    vec![(
                        r#"{"payload": {"op": "c", "after": {"b": true, "i": 0}}}"#,
                        vec![],
                    )],
                    vec![(1, r#"{"b": true, "i": 0}"#)],
                ),
                Case::new(
                    config(Debezium, false, Single),
                    vec![(
                        r#"{"payload": {"op": "u", "before": {"b": true, "i": 123}, "after": {"b": true, "i": 0}}}"#,
                        vec![],
                    )],
                    vec![
                        (-1, r#"{"b": true, "i": 123}"#),
                        (1, r#"{"b": true, "i": 0}"#),
                    ],
                ),
                Case::new(
                    config(Debezium, false, Single),
                    vec![(
                        r#"{"payload": {"op": "u", "before": [true, 123, "abc"], "after": [true, 0, "def"]}}"#,
                        vec![],
                    )],
                    vec![
                        (-1, r#"{"b": true, "i": 123, "s": "abc"}"#),
                        (1, r#"{"b": true, "i": 0, "s": "def"}"#),
                    ],
                ),
                // Two records in one chunk.
                Case::new(
                    config(Debezium, false, Single),
                    vec![(
                        r#"{"payload": {"op": "c", "after": {"b": true, "i": 0}}}{"payload": {"op": "d", "before": {"b": false, "i": 100, "s": "foo"}}}"#,
                        vec![],
                    )],
                    vec![
                        (1, r#"{"b": true, "i": 0}"#),
                        (-1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
                // Two chunks of one record each.
                Case::new(
                    config(Debezium, false, Single),
                    vec![
                        (
                            r#"{"payload": {"op": "c", "after": {"b": true, "i": 0}}}"#,
                            vec![],
                        ),
                        (
                            r#"{"payload": {"op": "d", "before": {"b": false, "i": 100, "s": "foo"}}}"#,
                            vec![],
                        ),
                    ],
                    vec![
                        (1, r#"{"b": true, "i": 0}"#),
                        (-1, r#"{"b": false, "i": 100, "s": "foo"}"#),
                    ],
                ),
            ],
        );
    }

    /// Debezium input that is not JSON, or whose records do not fit the table.
    #[engine_test(requires(SerdeParseErrors))]
    pub fn debezium_errors(engine: &dyn ConnectorTestEngine) {
        run(
            engine,
            &relation(),
            &InputOptions::default(),
            vec![
                Case::new(
                    config(Debezium, false, Single),
                    vec![
                        (
                            r#"{"payload": {"op": "c", "after": {"b": true, "i": 0}}}"#,
                            vec![],
                        ),
                        (
                            r#"{"payload": {"op": "d", "before": {"b": false, "i": 100, "s":"#,
                            vec![document_error(
                                "failed to parse string as a JSON document: EOF while parsing a value at line 1 column 61",
                                r#"{"payload": {"op": "d", "before": {"b": false, "i": 100, "s":"#,
                            )],
                        ),
                    ],
                    vec![(1, r#"{"b": true, "i": 0}"#)],
                ),
                Case::new(
                    config(Debezium, false, Single),
                    vec![
                        (
                            r#"{"payload": {"op": "c", "after": {"b": true, "i": 0}}}"#,
                            vec![],
                        ),
                        (
                            r#"{"payload": {"op": "c", "after": {"b": false, "i": 5}}}{"payload": {"op": "d", "before": {"b": false}}}"#,
                            vec![record_error(
                                "failed to deserialize JSON record: missing field `i` at line 1 column 12",
                                3,
                                None,
                                r#"{"b": false}"#,
                            )],
                        ),
                    ],
                    vec![
                        (1, r#"{"b": true, "i": 0}"#),
                        (1, r#"{"b": false, "i": 5}"#),
                    ],
                ),
            ],
        );
    }

    /// Columns whose DEFAULTs read connector attributes take them from the metadata that the
    /// transport attaches to the chunk.
    #[engine_test]
    pub fn metadata(engine: &dyn ConnectorTestEngine) {
        let mut metadata = ConnectorMetadata::new();
        metadata.insert("kafka_headers", VariantValue::Object(BTreeMap::new()));
        metadata.insert("kafka_topic", VariantValue::String("my_topic".into()));
        metadata.insert(
            "kafka_timestamp",
            VariantValue::TimestampNtzMicros(
                DateTime::from_timestamp_millis(1763626606441)
                    .unwrap()
                    .naive_utc(),
            ),
        );
        metadata.insert("kafka_partition", VariantValue::Int32(10));
        metadata.insert("kafka_offset", VariantValue::Int32(1_000_000));

        run(engine, &metadata_relation(), &metadata_options(), vec![
            Case::new(
                config(Raw, false, Single),
                vec![(r#"{"i": 0}"#, vec![])],
                vec![(1, r#"{"i": 0, "kafka_headers": "{}", "kafka_topic": "my_topic", "kafka_timestamp": "2025-11-20T08:16:46.441", "kafka_partition": 10, "kafka_offset": 1000000}"#)],
            )
            .with_metadata(metadata),
        ]);
    }

    /// The table of [`random_rows`]: a column of each type that JSON holds.
    pub fn every_type_relation() -> Relation {
        relations::every_type("json_every_type")
    }

    /// Random rows of every type, written one object per line in the default flavor, read back
    /// unchanged and in order.
    #[engine_test]
    pub fn random_rows(engine: &dyn ConnectorTestEngine) {
        let relation = every_type_relation();
        let format = FormatConfig {
            name: Cow::from("json"),
            config: serde_json::to_value(config(Raw, false, Multiple)).unwrap(),
        };
        proptest!(ProptestConfig::with_cases(32), |(batches in rows::batches(&relation, "bigint", 1..=1, 20))| {
            let rows = &batches[0];
            let collection = engine
                .input_collection(&relation, &InputOptions::default())
                .unwrap();
            let mut parser = parser(collection.as_ref(), &format);
            let (mut buffer, errors) =
                parser.parse(render::json_lines(&relation, rows.rows()).as_bytes(), None);
            prop_assert_eq!(errors, vec![]);
            buffer.flush().unwrap();
            prop_assert_eq!(&collection.updates().unwrap(), rows);
        });
    }

    /// Update formats that JSON input does not support must be rejected when
    /// the parser is created.  Otherwise, the parser panics on the first
    /// record.
    #[test]
    fn unsupported_update_formats_are_rejected() {
        for update_format in [JsonUpdateFormat::Snowflake, JsonUpdateFormat::Redis] {
            let config = JsonParserConfig {
                update_format: update_format.clone(),
                ..JsonParserConfig::default()
            };
            let error = super::validate_parser_config(&config, "endpoint")
                .expect_err(&format!("{update_format:?} was accepted for input"));
            assert!(
                error.to_string().contains("not supported for JSON input"),
                "{error}"
            );
        }
    }

    #[test]
    fn test_json_splitter() {
        // Checks how we split different syntax. The `%` in each string is the
        // expected split point.
        for s in [
            // Correct syntax.
            "{ \r}%",
            "\n[\u{000c}]%",
            r#" {"hi there": "b"}%"#,
            r#"{"}]"}%"#,
            r#"["}]"]%"#,
            r#"{"\"": "\\"}%"#,
            r#"{"a": {"b":{"c": 123}}}%"#,
            r#"[{"a": {"b":{"c": }}},[{"d": 1234}]]%"#,
            "\r[1,\n2\n,3\n4\n4]%",
            " null% ",
            " false% ",
            "\ttrue% ",
            r#""xyz[zy"% "#,
            r#""xy\"z]zy"% "#,
            // Invalid syntax.
            "[}%",
            "{]%",
            "}%\\",
            "]%]",
            "null%[",
            "false%}",
            "true%{",
            r#""xyz[zy"%""#,
            r#""xy\"z]zy"%\\"#,
        ] {
            let mut splitter = JsonSplitter::default();
            let (before, after) = s.split_once('%').unwrap();
            assert_eq!(
                splitter.input(format!("{before}{after}").as_bytes()),
                Some(before.len()),
                "splitting {s:?} failed"
            );
            assert_eq!(splitter, JsonSplitter::default());
        }

        // Make sure that the splitter will not hang on invalid input, as would
        // happen if a given character caused it to emit zero-length output.
        for c in u8::MIN..u8::MAX {
            let mut splitter = JsonSplitter::default();
            assert_ne!(splitter.input(&[c]), Some(0));
        }
    }

    #[engine_test]
    fn json_ordering_range_raw_array_rollback_and_fork(engine: &dyn ConnectorTestEngine) {
        use feldera_adapterlib::format::OrderingRange;
        use feldera_types::coordination::OrderKey;

        let rel = relation();
        let ordering_col = Field::new("i".into(), ColumnType::int(false)).with_lateness("10");
        let collection = engine
            .input_collection(&rel, &InputOptions::default())
            .unwrap();

        // Raw, non-array: single, negative/positive, multiple top-level docs.
        let cfg = FormatConfig {
            name: Cow::from("json"),
            config: serde_json::to_value(JsonParserConfig {
                update_format: Raw,
                array: false,
                lines: Multiple,
                ..JsonParserConfig::default()
            })
            .unwrap(),
        };
        let mut p = parser(collection.as_ref(), &cfg);
        p.configure_ordering(&ordering_col).unwrap();

        let res = p.parse_ordered(br#"{"b": true, "i": -50, "s": "a"}"#, None);
        assert!(res.errors.is_empty());
        assert!(res.buffer.is_some());
        assert_eq!(
            res.ordering_range,
            Some(OrderingRange::singleton(OrderKey::from_i64(-50)))
        );

        let res = p.parse_ordered(
            br#"{"b": true, "i": 100} {"b": false, "i": -10} {"b": true, "i": 25}"#,
            None,
        );
        assert!(res.errors.is_empty());
        assert_eq!(
            res.ordering_range,
            Some(OrderingRange {
                min: OrderKey::from_i64(-10),
                max: OrderKey::from_i64(100),
            })
        );

        // `fork()` preserves ordering configuration.
        let mut forked = p.fork();
        let res = forked.parse_ordered(br#"{"b": true, "i": 42}"#, None);
        assert!(res.errors.is_empty());
        assert_eq!(
            res.ordering_range,
            Some(OrderingRange::singleton(OrderKey::from_i64(42)))
        );

        // Array mode with rollback: first top-level array succeeds [20, 20],
        // second top-level array fails partway [1, "bad"] and rolls back.
        let array_cfg = FormatConfig {
            name: Cow::from("json"),
            config: serde_json::to_value(JsonParserConfig {
                update_format: Raw,
                array: true,
                lines: Multiple,
                ..JsonParserConfig::default()
            })
            .unwrap(),
        };
        let mut ap = parser(collection.as_ref(), &array_cfg);
        ap.configure_ordering(&ordering_col).unwrap();

        let res = ap.parse_ordered(
            br#"[{"b": true, "i": 100}, {"b": true, "i": 5}, {"b": false, "i": 50}]"#,
            None,
        );
        assert!(res.errors.is_empty());
        assert_eq!(
            res.ordering_range,
            Some(OrderingRange {
                min: OrderKey::from_i64(5),
                max: OrderKey::from_i64(100),
            })
        );

        let res = ap.parse_ordered(br#"[{"b": true, "i": 10}, {"b": true, "i": "not_an_int"}]"#, None);
        assert!(!res.errors.is_empty());
        assert!(res.buffer.is_none());
        assert_eq!(res.ordering_range, None);

        let res = ap.parse_ordered(
            br#"[{"b": true, "i": 20}] [{"b": true, "i": 1}, {"b": true, "i": "bad"}]"#,
            None,
        );
        assert!(!res.errors.is_empty());
        assert_eq!(res.buffer.as_ref().unwrap().len().records, 1);
        assert_eq!(
            res.ordering_range,
            Some(OrderingRange::singleton(OrderKey::from_i64(20)))
        );
    }

    #[engine_test]
    fn json_ordering_range_insert_delete_and_debezium(engine: &dyn ConnectorTestEngine) {
        use feldera_adapterlib::format::OrderingRange;
        use feldera_types::coordination::OrderKey;

        let rel = relation();
        let ordering_col = Field::new("i".into(), ColumnType::int(false)).with_lateness("10");
        let collection = engine
            .input_collection(&rel, &InputOptions::default())
            .unwrap();

        // InsertDelete: insert and delete.
        let ins_del_cfg = FormatConfig {
            name: Cow::from("json"),
            config: serde_json::to_value(JsonParserConfig {
                update_format: InsertDelete,
                array: false,
                lines: Multiple,
                ..JsonParserConfig::default()
            })
            .unwrap(),
        };
        let mut p = parser(collection.as_ref(), &ins_del_cfg);
        p.configure_ordering(&ordering_col).unwrap();

        let res = p.parse_ordered(
            br#"{"insert": {"b": true, "i": 30}} {"delete": {"b": true, "i": 10}}"#,
            None,
        );
        assert!(res.errors.is_empty());
        assert_eq!(
            res.ordering_range,
            Some(OrderingRange {
                min: OrderKey::from_i64(10),
                max: OrderKey::from_i64(30),
            })
        );

        // Debezium: before+after, delete, and partial failure (before succeeds, after fails).
        let deb_cfg = FormatConfig {
            name: Cow::from("json"),
            config: serde_json::to_value(JsonParserConfig {
                update_format: Debezium,
                array: false,
                lines: Multiple,
                ..JsonParserConfig::default()
            })
            .unwrap(),
        };
        let mut dp = parser(collection.as_ref(), &deb_cfg);
        dp.configure_ordering(&ordering_col).unwrap();

        let res = dp.parse_ordered(
            br#"{"payload": {"op": "u", "before": {"b": true, "i": 10}, "after": {"b": false, "i": 50}}}"#,
            None,
        );
        assert!(res.errors.is_empty());
        assert_eq!(
            res.ordering_range,
            Some(OrderingRange {
                min: OrderKey::from_i64(10),
                max: OrderKey::from_i64(50),
            })
        );

        let res = dp.parse_ordered(
            br#"{"payload": {"op": "d", "before": {"b": true, "i": 25}, "after": null}}"#,
            None,
        );
        assert!(res.errors.is_empty());
        assert_eq!(
            res.ordering_range,
            Some(OrderingRange::singleton(OrderKey::from_i64(25)))
        );

        // Partial failure: `before` succeeds (i=15), `after` fails (missing required `i`).
        let res = dp.parse_ordered(
            br#"{"payload": {"op": "u", "before": {"b": true, "i": 15}, "after": {"b": true}}}"#,
            None,
        );
        assert!(!res.errors.is_empty());
        assert_eq!(res.buffer.as_ref().unwrap().len().records, 1);
        assert_eq!(
            res.ordering_range,
            Some(OrderingRange::singleton(OrderKey::from_i64(15)))
        );
    }

    #[cfg(test)]
    #[test]
    fn json_ordering_range_types_and_null() {
        use super::{JsonOrderingConfig, extract_json_order_key};
        use feldera_types::coordination::OrderKey;
        use feldera_types::format::json::JsonFlavor;
        use feldera_types::serde_with_context::SqlSerdeConfig;
        use serde_json::value::RawValue;

        let raw = |s: &str| RawValue::from_string(s.to_string()).unwrap();

        // NULL and signed integers.
        let int_cfg = JsonOrderingConfig {
            field: Field::new("ts".into(), ColumnType::bigint(true)),
            serde_config: SqlSerdeConfig::from(JsonFlavor::Default),
        };
        assert_eq!(
            extract_json_order_key(&raw(r#"{"ts": null}"#), &int_cfg).unwrap(),
            None
        );
        assert_eq!(
            extract_json_order_key(&raw(r#"{"other": 1}"#), &int_cfg).unwrap(),
            None
        );
        assert_eq!(
            extract_json_order_key(&raw(r#"{"TS": -42}"#), &int_cfg).unwrap(),
            Some(OrderKey::from_i64(-42))
        );

        // Unsigned integers.
        let u64_cfg = JsonOrderingConfig {
            field: Field::new("u".into(), ColumnType::ubigint(false)),
            serde_config: SqlSerdeConfig::from(JsonFlavor::Default),
        };
        assert_eq!(
            extract_json_order_key(&raw(r#"{"u": 18446744073709551615}"#), &u64_cfg).unwrap(),
            Some(OrderKey::U64(u64::MAX))
        );

        // TIMESTAMP (Default RFC3339 and MillisSinceEpoch).
        let ts_cfg = JsonOrderingConfig {
            field: Field::new("ts".into(), ColumnType::timestamp(false)),
            serde_config: SqlSerdeConfig::from(JsonFlavor::Default),
        };
        let expected_us = DateTime::parse_from_rfc3339("2020-01-01T00:00:01Z")
            .unwrap()
            .timestamp_micros();
        assert_eq!(
            extract_json_order_key(&raw(r#"{"ts": "2020-01-01T00:00:01Z"}"#), &ts_cfg).unwrap(),
            Some(OrderKey::from_i64(expected_us))
        );

        let millis_cfg = JsonOrderingConfig {
            field: Field::new("ts".into(), ColumnType::timestamp(false)),
            serde_config: SqlSerdeConfig::from(JsonFlavor::KafkaConnectJsonConverter),
        };
        assert_eq!(
            extract_json_order_key(&raw(r#"{"ts": 1234}"#), &millis_cfg).unwrap(),
            Some(OrderKey::from_i64(1_234_000))
        );

        // DATE.
        let date_cfg = JsonOrderingConfig {
            field: Field::new("d".into(), ColumnType::date(false)),
            serde_config: SqlSerdeConfig::from(JsonFlavor::Default),
        };
        assert_eq!(
            extract_json_order_key(&raw(r#"{"d": "1970-01-11"}"#), &date_cfg).unwrap(),
            Some(OrderKey::from_i64(10))
        );
    }
}
