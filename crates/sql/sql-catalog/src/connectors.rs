//! Validate the outer SQL property before applying a format or transport schema.

use super::{ConfigDocument, Diagnostic};
use crate::processor::Processor;
use serde_json::Value;
use std::collections::HashSet;

/// The declaration supplies key and materialization information that the JSON
/// document alone cannot provide.
#[derive(Clone, Copy)]
pub enum ConnectorTarget<'a> {
    Table(&'a [&'a str]),
    View,
    LocalView,
    MaterializedView,
}

impl ConnectorTarget<'_> {
    pub fn is_table(self) -> bool {
        matches!(self, Self::Table(_))
    }
}

pub struct ConnectorError {
    pub category: &'static str,
    pub message: String,
    /// A missing JSON path points at the whole SQL literal.
    pub position: Option<super::Position>,
}

#[derive(Default)]
pub struct ConnectorValidation {
    pub diagnostics: Vec<Diagnostic>,
    pub error: Option<ConnectorError>,
}

impl ConfigDocument {
    pub fn validate_connectors(
        &self,
        target: ConnectorTarget<'_>,
        relation: &str,
    ) -> Result<ConnectorValidation, String> {
        let mut result = ConnectorValidation::default();
        let mut names = HashSet::new();
        let object = if target.is_table() { "table" } else { "view" };
        let object = format!("{object} '{relation}'");
        let fail = |position, category, message| {
            Some(ConnectorError {
                position,
                category,
                message,
            })
        };
        let Some(connectors) = self.value.as_array() else {
            result.error = fail(
                None,
                "Compilation error",
                "Expected an array value for 'connectors'".into(),
            );
            return Ok(result);
        };
        if !connectors.is_empty() && matches!(target, ConnectorTarget::LocalView) {
            result.error = fail(self.locations.key("/0"), "Connector on LOCAL VIEW",
                format!("LOCAL VIEW ({object}) is not an output of the pipeline, so it cannot have connectors.\nUse CREATE VIEW or CREATE MATERIALIZED VIEW instead"));
            return Ok(result);
        }
        for (index, value) in connectors.iter().enumerate() {
            let path = format!("/{index}");
            let problem = |field: &str, message| {
                fail(
                    self.locations.value(&format!("{path}/{field}")),
                    "Compilation error",
                    message,
                )
            };
            match value.get("name") {
                None => result.diagnostics.push(Diagnostic {
                    warning: true,
                    category: "Unnamed connector",
                    position: self.locations.key(&path).unwrap_or_default(),
                    message: format!("Connector nr. {} for {object} does not have a name.\nIt is recommended to name all connectors using the \"name\" property; names will be required in the future.", index + 1),
                }),
                Some(Value::String(name)) if names.insert(name) => {}
                Some(Value::String(name)) => {
                    result.error = problem("name", format!("Two connectors for the same {object} cannot have the same name: '{name}'"));
                    break;
                }
                Some(_) => {
                    result.error = problem("name", "Expected a string value for the connector \"name\" property".into());
                    break;
                }
            }
            if value.get("soft_delete").is_some_and(json_bool) {
                let message = match target {
                    ConnectorTarget::Table([]) => None,
                    ConnectorTarget::Table(keys) => Some(format!("\"soft_delete\" property cannot be used for {object}, which has a primary key ({}); soft deletes are only supported for tables without a primary key", keys.join(", "))),
                    _ => Some(format!("\"soft_delete\" property for {object} must be attached to a table: soft deletes apply to the records a connector ingests")),
                };
                if let Some(message) = message {
                    result.error = problem("soft_delete", message);
                    break;
                }
            }
            if matches!(target, ConnectorTarget::View)
                && value.get("send_snapshot").is_some_and(json_bool)
            {
                result.error = problem("send_snapshot", format!("\"send_snapshot\" property for {object} requires a materialized view; declare the view with CREATE MATERIALIZED VIEW"));
                break;
            }
            result.error = [Processor::Pre, Processor::Post]
                .iter()
                .find_map(|processor| {
                    processor.validate(self, value, &path, target.is_table(), &object)
                });
            if result.error.is_some() {
                break;
            }
            for block in ["format", "transport"] {
                if let Some(config) = value.get(block) {
                    self.validate_block(target, block, config, &path, &mut result.diagnostics)?;
                    if block == "format"
                        && !target.is_table()
                        && config.get("name").and_then(Value::as_str) == Some("json")
                        && config.pointer("/config/tombstones_on_delete").is_some()
                        && value.get("index").is_none()
                    {
                        result.diagnostics.push(Diagnostic {
                            warning: true,
                            category: "Invalid configuration",
                            position: self
                                .locations
                                .key(&format!("{path}/format/config/tombstones_on_delete"))
                                .unwrap_or_default(),
                            message: "\"tombstones_on_delete\" is only valid with \"index\"".into(),
                        });
                    }
                }
            }
        }
        Ok(result)
    }

    fn validate_block(
        &self,
        target: ConnectorTarget<'_>,
        block: &str,
        value: &Value,
        path: &str,
        warnings: &mut Vec<Diagnostic>,
    ) -> Result<(), String> {
        let path = format!("{path}/{block}");
        let warn = |warnings: &mut Vec<_>, path: &str, category, message| {
            warnings.push(Diagnostic {
                warning: true,
                category,
                message,
                position: self.locations.key(path).unwrap_or_default(),
            });
        };
        if !value.is_object() {
            warn(
                warnings,
                &path,
                "Invalid connector",
                format!("\"{block}\" must be a JSON object"),
            );
            return Ok(());
        }
        let Some(name) = value.get("name") else {
            warn(
                warnings,
                &path,
                "Invalid connector",
                format!("\"{block}\" must have a \"name\" field"),
            );
            return Ok(());
        };
        let Some(name) = name.as_str() else {
            warn(
                warnings,
                &format!("{path}/name"),
                "Invalid connector",
                format!("\"{block}.name\" must be a string"),
            );
            return Ok(());
        };
        let Some(config) = value.get("config") else {
            return Ok(());
        };
        let pointer = format!("{path}/config");
        if !config.is_object() {
            warn(
                warnings,
                &pointer,
                "Invalid connector",
                format!("\"{block}.config\" must be a JSON object"),
            );
            return Ok(());
        }
        let class = match (target.is_table(), block, name) {
            (true, "format", "avro") => "AvroParserConfig",
            (false, "format", "avro") => "AvroEncoderConfig",
            (true, "format", "csv") => "CsvParserConfig",
            (false, "format", "csv") => "CsvEncoderConfig",
            (true, "format", "json") => "JsonParserConfig",
            (false, "format", "json") => "JsonEncoderConfig",
            (true, "format", "parquet") => "ParquetParserConfig",
            (false, "format", "parquet") => "ParquetEncoderConfig",
            (true, "format", "raw") => "RawParserConfig",
            (true, "transport", "s3_input") => "S3InputConfig",
            (true, "transport", "s2_input") => "S2InputConfig",
            (false, "transport", "s2_output") => "S2OutputConfig",
            (false, "transport", "kafka_output") => "KafkaOutputConfig",
            (false, "transport", "dynamodb_output") => "DynamoDBWriterConfig",
            (false, "transport", "postgres_output") => "PostgresWriterConfig",
            (true, "transport", "postgres_cdc_input") => "PostgresCdcReaderConfig",
            (true, "transport", "nats_input") => "NatsInputConfig",
            (true, "transport", "delta_table_input") => "DeltaTableReaderConfig",
            (false, "transport", "file_output") => "FileOutputConfig",
            (false, "transport", "redis_output") => "RedisOutputConfig",
            (true, "transport", "clock") => "ClockConfig",
            (true, "transport", "url_input") => "UrlInputConfig",
            (true, "transport", "pub_sub_input") => "PubSubInputConfig",
            (true, "transport", "file_input") => "FileInputConfig",
            (false, "transport", "delta_table_output") => "DeltaTableWriterConfig",
            (true, "transport", "postgres_input") => "PostgresReaderConfig",
            (true, "transport", "kafka_input") => "KafkaInputConfig",
            (true, "transport", "iceberg_input") => "IcebergReaderConfig",
            (false, "transport", "http_output") => "HttpOutputConfig",
            (true, "transport", "datagen" | "nexmark" | "empty" | "adhoc")
            | (false, "transport", "null") => return Ok(()),
            _ => {
                warn(
                    warnings,
                    &format!("{path}/name"),
                    "Unknown format",
                    format!("\"{block}.name\" {name:?} is not known"),
                );
                return Ok(());
            }
        };
        warnings.extend(self.validate_config(class, &pointer)?);
        Ok(())
    }
}

// JsonNode.asBoolean(false) treats integral numbers and the trimmed string
// "true" as booleans. Floating-point nodes inherit the default false.
fn json_bool(value: &Value) -> bool {
    match value {
        Value::Bool(value) => *value,
        Value::String(text) => text.trim_matches(|ch: char| ch <= ' ') == "true",
        Value::Number(number) => {
            let text = number.to_string();
            !text.contains(['.', 'e', 'E']) && text != "0"
        }
        _ => false,
    }
}
