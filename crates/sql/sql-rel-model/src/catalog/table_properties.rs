//! Table properties shared by SQL binding, schema preview, and S1 lowering.

use super::CatalogSchema;
use crate::source::Origin;
use serde_json::{Value, json};

#[derive(Default)]
pub struct TableProperties {
    pub materialized: bool,
    pub append_only: bool,
    pub expected_size: Option<i64>,
    pub skip_unused_columns: Option<bool>,
}

pub enum PropertyError {
    Invalid(String),
    Unsupported(String),
}

impl PropertyError {
    pub fn message(self) -> String {
        match self {
            Self::Invalid(message) | Self::Unsupported(message) => message,
        }
    }
}

impl TableProperties {
    /// Interpret one SQL property. Unsupported values need further validation
    /// before the compiler can issue a verdict.
    pub fn apply(&mut self, name: &str, value: &str) -> Result<(), PropertyError> {
        let boolean = || {
            if value.eq_ignore_ascii_case("true") {
                Ok(true)
            } else if value.eq_ignore_ascii_case("false") {
                Ok(false)
            } else if value.is_ascii() {
                Err(PropertyError::Invalid(format!(
                    "Expected a boolean value for property '{name}'"
                )))
            } else {
                Err(PropertyError::Unsupported(
                    "non-ASCII boolean property".into(),
                ))
            }
        };
        match name {
            "materialized" => self.materialized = boolean()?,
            "append_only" => self.append_only = boolean()?,
            "skip_unused_columns" => self.skip_unused_columns = Some(boolean()?),
            "expected_size" if value.is_ascii() => {
                self.expected_size = Some(value.parse().map_err(|_| {
                    PropertyError::Invalid(format!(
                        "Expected a numeric value for property '{name}'"
                    ))
                })?);
            }
            "expected_size" => {
                return Err(PropertyError::Unsupported("non-ASCII table size".into()));
            }
            "connectors" => {
                // A nonempty list needs connector-specific validation and can
                // contribute skip_unused_columns to the circuit metadata.
                let whitespace = [' ', '\n', '\r', '\t'];
                if !value
                    .trim_matches(whitespace)
                    .strip_prefix('[')
                    .and_then(|s| s.strip_suffix(']'))
                    .is_some_and(|s| s.trim_matches(whitespace).is_empty())
                {
                    return Err(PropertyError::Unsupported(
                        "connector list requires configuration validation".into(),
                    ));
                }
            }
            _ => {
                return Err(PropertyError::Invalid(format!(
                    "Unknown table property '{name}'"
                )));
            }
        }
        Ok(())
    }
}

impl CatalogSchema {
    pub fn table_properties(&self) -> Result<TableProperties, PropertyError> {
        let mut settings = TableProperties::default();
        for property in self.properties.iter().flatten() {
            settings.apply(&property.name, &property.value)?;
        }
        Ok(settings)
    }

    /// Property values and inclusive source ranges in public schema JSON.
    pub fn public_properties(&self) -> Option<Value> {
        let range = |origin: &Origin| {
            let [line, column, end_line, end_column] = origin.coordinates();
            json!({"start_line_number": line, "start_column": column,
                   "end_line_number": end_line, "end_column": end_column})
        };
        Some(Value::Object(
            self.properties
                .as_ref()?
                .iter()
                .map(|p| {
                    (
                        p.name.clone(),
                        json!({"value": p.value, "key_position": range(&p.key_position),
                                    "value_position": range(&p.value_position)}),
                    )
                })
                .collect(),
        ))
    }
}
