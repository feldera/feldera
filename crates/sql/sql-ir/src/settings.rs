//! Physical representation choices from the settings section of a SQL checkpoint.
use crate::{Circuit, Error};
use serde_json::Value;

#[derive(Clone, Copy, Debug)]
pub struct PhysicalSettings {
    pub flat_variant: bool,
    pub lazy_upsert: bool,
    pub avoid_star_joins: bool,
}

impl Default for PhysicalSettings {
    fn default() -> Self {
        Self {
            flat_variant: true,
            lazy_upsert: false,
            avoid_star_joins: false,
        }
    }
}

impl Circuit {
    /// Raw circuits use the compiler defaults. An enclosing SQL checkpoint
    /// supplies SET values in a separate identity space.
    pub fn with_program_settings(mut self, settings: &Value) -> Result<Self, Error> {
        if settings.is_null() {
            return Ok(self);
        }
        for entry in settings
            .as_array()
            .ok_or_else(|| Error::new("expected an array of SQL settings"))?
        {
            let flag = match entry["name"].as_str() {
                Some("feldera_flat_variant") => &mut self.physical_settings.flat_variant,
                Some("feldera_lazy_upsert") => &mut self.physical_settings.lazy_upsert,
                Some("feldera_avoid_star_joins") => &mut self.physical_settings.avoid_star_joins,
                _ => continue,
            };
            let literal = &entry["value"];
            *flag = match &literal["value"] {
                Value::Bool(value) => *value,
                Value::Null => false,
                Value::String(value) => {
                    !(value.is_empty()
                        || value == "0"
                        || value.eq_ignore_ascii_case("false")
                        || value.eq_ignore_ascii_case("off"))
                }
                Value::Number(value) => {
                    value
                        .as_i64()
                        .ok_or_else(|| Error::new("expected integer SET value"))?
                        != 0
                }
                _ => return Err(Error::new("expected a SQL setting literal")),
            };
        }
        Ok(self)
    }

    pub fn physical_settings(&self) -> PhysicalSettings {
        self.physical_settings
    }
}
