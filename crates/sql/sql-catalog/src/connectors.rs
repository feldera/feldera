//! Validate the outer SQL property before applying a format or transport schema.

use super::{ConfigDocument, Diagnostic};
use serde_json::Value;
use std::collections::HashSet;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Input,
    Output,
}

impl ConfigDocument {
    pub fn validate_connectors(
        &self,
        direction: Direction,
        relation: &str,
    ) -> Result<Vec<Diagnostic>, String> {
        let connectors = self.value.as_array().ok_or("expected a connector array")?;
        let mut names = HashSet::new();
        let mut warnings = Vec::new();
        for (index, value) in connectors.iter().enumerate() {
            let path = format!("/{index}");
            let object = if direction == Direction::Input {
                "table"
            } else {
                "view"
            };
            match value.get("name") {
                None => warnings.push(Diagnostic {
                    warning: true,
                    category: "Unnamed connector",
                    position: self.locations.key(&path).unwrap_or_default(),
                    message: format!("Connector nr. {} for {object} '{relation}' does not have a name.\nIt is recommended to name all connectors using the \"name\" property; names will be required in the future.", index + 1),
                }),
                Some(Value::String(name)) if names.insert(name) => {}
                Some(_) => return Err("connector names must be distinct strings".into()),
            }
            // These options require additional checks against the table key,
            // view kind or Rust function declaration.
            for name in [
                "preprocessor",
                "postprocessor",
                "soft_delete",
                "send_snapshot",
            ] {
                if value.get(name).is_some() {
                    return Err(format!("connector option {name} requires validation"));
                }
            }
            for block in ["format", "transport"] {
                if let Some(value) = value.get(block) {
                    self.validate_block(direction, block, value, &path, &mut warnings)?;
                }
            }
        }
        Ok(warnings)
    }

    fn validate_block(
        &self,
        direction: Direction,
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
        use Direction::*;
        let class = match (direction, block, name) {
            (Input, "format", "avro") => "AvroParserConfig",
            (Output, "format", "avro") => "AvroEncoderConfig",
            (Input, "transport", "postgres_input") => "PostgresReaderConfig",
            (Input, "transport", "kafka_input") => "KafkaInputConfig",
            (Input, "transport", "iceberg_input") => "IcebergReaderConfig",
            (Output, "transport", "http_output") => "HttpOutputConfig",
            (Input, "transport", "datagen" | "nexmark" | "empty" | "adhoc")
            | (Output, "transport", "null") => return Ok(()),
            _ => return Err(format!("unsupported {block} configuration for {name}")),
        };
        warnings.extend(self.validate_config(class, &pointer)?);
        Ok(())
    }
}
