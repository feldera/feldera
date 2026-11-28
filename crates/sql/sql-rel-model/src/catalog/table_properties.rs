//! Table properties shared by SQL binding, schema preview, and S1 lowering.

use super::{CatalogSchema, Property};
use crate::source::Origin;
use serde_json::{Value, json};

#[derive(Default)]
pub struct TableProperties {
    pub materialized: bool,
    pub append_only: bool,
    pub expected_size: Option<i64>,
    table_skip_unused: Option<bool>,
    pub connector_skip_unused: Option<bool>,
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
    pub fn skip_unused_columns(&self) -> Option<bool> {
        match (self.table_skip_unused, self.connector_skip_unused) {
            (Some(table), Some(connector)) => Some(table || connector),
            (table, connector) => table.or(connector),
        }
    }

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
            "skip_unused_columns" => self.table_skip_unused = Some(boolean()?),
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
                let connectors: Vec<Value> = serde_json::from_str(value).map_err(|_| {
                    PropertyError::Invalid("Expected a JSON array for 'connectors'".into())
                })?;
                self.connector_skip_unused = connectors
                    .iter()
                    .filter_map(|c| {
                        c.pointer("/transport/config/skip_unused_columns")?
                            .as_bool()
                    })
                    .reduce(|a, b| a || b);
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

    /// Lowering emits one deprecation warning at the SQL key even when several
    /// connectors set the option. Schema preview also exposes this diagnostic.
    pub fn connector_warning(
        &self,
        settings: &TableProperties,
    ) -> Option<crate::diagnostics::FrontendWarning> {
        settings.connector_skip_unused?;
        let property = self
            .properties
            .as_ref()?
            .iter()
            .find(|p| p.name == "connectors")?;
        Some(crate::diagnostics::FrontendWarning {
            context: self.diagnostic.origin.clone(), range: property.key_position.clone(),
            continuation: false, category: "Deprecated connector property".into(),
            message: "The per-connector property 'skip_unused_columns' is deprecated; the property can be specified for an entire table".into(),
        })
    }

    /// Property values and inclusive source ranges in public schema JSON.
    pub fn public_properties(&self) -> Option<Value> {
        let range = |origin: &Origin| {
            let [line, column, end_line, end_column] = origin.coordinates();
            json!({"start_line_number": line, "start_column": column,
                   "end_line_number": end_line, "end_column": end_column})
        };
        Some(Value::Object(
            java_property_order(self.properties.as_deref()?)
                .into_iter()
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

/// Java's Properties.asJson iterates a HashMap. The classic compiler embeds
/// those bytes in Rust source. S1 stores the keys by name, so recover their
/// declaration order within each bucket, just as the Java S1 reader does.
fn java_property_order(properties: &[Property]) -> Vec<&Property> {
    let mut entries: Vec<_> = properties.iter().collect();
    let positioned = entries.iter().all(|p| p.key_position.coordinates()[0] > 0);
    // HashMap starts with 16 buckets and grows at a load factor of 0.75.
    let capacity = (properties.len() + properties.len().div_ceil(3))
        .next_power_of_two()
        .max(16);
    entries.sort_by_cached_key(|p| {
        let hash = p
            .name
            .encode_utf16()
            .fold(0u32, |h, c| h.wrapping_mul(31).wrapping_add(u32::from(c)));
        let bucket = (hash ^ (hash >> 16)) as usize & (capacity - 1);
        let [line, column, ..] = p.key_position.coordinates();
        (bucket, positioned.then_some((line, column)))
    });
    entries
}
