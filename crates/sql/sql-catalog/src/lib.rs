//! SQL-facing connector contracts. Diagnostics refer to positions inside the
//! decoded JSON property, before the binder applies its SQL source origin.

#![forbid(unsafe_code)]

mod connectors;
mod decode;
mod duration;
mod locations;
mod validate;

pub use connectors::Direction;
use locations::Locations;
pub use locations::Position;
use serde_json::Value;
use std::sync::LazyLock;

static INVENTORY: LazyLock<decode::Inventory> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../java-inventory.json")).expect("embedded connector schema")
});

pub struct Diagnostic {
    pub warning: bool,
    pub category: &'static str,
    pub message: String,
    pub position: Position,
}

pub struct ConfigDocument {
    value: Value,
    locations: Locations,
}

impl ConfigDocument {
    pub fn is_empty(&self) -> bool {
        self.value.as_array().is_some_and(Vec::is_empty)
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        let value = serde_json::from_str(raw).map_err(|e| e.to_string())?;
        let locations = Locations::parse(raw)?;
        Ok(Self { value, locations })
    }

    /// Decode one config in field order, then check cross-field constraints.
    /// Jackson falls back to the config object's position for unmapped error paths.
    pub fn validate_config(&self, class: &str, pointer: &str) -> Result<Vec<Diagnostic>, String> {
        let schema = INVENTORY
            .classes
            .iter()
            .find(|schema| schema.prototype && schema.class == class)
            .ok_or_else(|| format!("unsupported connector configuration class {class}"))?;
        let config = self
            .value
            .pointer(pointer)
            .and_then(Value::as_object)
            .ok_or("expected a connector configuration object")?;
        let at_field = |field: &str| self.locations.key(&format!("{pointer}/{field}"));
        let warnings = match schema.decode(config) {
            Err(error) => vec![Diagnostic {
                warning: true,
                category: "Invalid configuration",
                message: error.message,
                position: at_field(&error.path)
                    .or_else(|| self.locations.value(pointer))
                    .unwrap_or_default(),
            }],
            Ok(decoded) => validate::validate(class, &decoded, config)
                .into_iter()
                .map(|diagnostic| Diagnostic {
                    warning: diagnostic.warning,
                    category: "Invalid configuration",
                    message: diagnostic.message,
                    position: match diagnostic.field {
                        Some(field) => at_field(&field),
                        None => self.locations.value(pointer),
                    }
                    .unwrap_or_default(),
                })
                .collect(),
        };
        Ok(warnings)
    }
}
