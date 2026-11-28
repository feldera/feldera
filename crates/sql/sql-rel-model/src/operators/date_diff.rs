//! Calcite represents a DATEDIFF unit as a time-unit flag or an ODBC name.

use crate::{
    literals::LiteralValue,
    types::{CharacterMetadata, Precision, TypeKind},
};

#[derive(Clone, Copy)]
pub enum DateDiffUnit {
    Flag(&'static str),
    Odbc(&'static str),
}

impl DateDiffUnit {
    /// Units for which the runtime supplies a DATE-to-DATE implementation.
    pub fn parse(name: &str) -> Option<Self> {
        let name = name.to_ascii_uppercase();
        let odbc = name.strip_prefix("SQL_TSI_");
        let unit = ["HOUR", "DAY", "WEEK", "MONTH", "QUARTER", "YEAR"]
            .into_iter()
            .find(|unit| *unit == odbc.unwrap_or(&name))?;
        Some(if odbc.is_some() {
            Self::Odbc(unit)
        } else {
            Self::Flag(unit)
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Flag(unit) | Self::Odbc(unit) => unit,
        }
    }

    pub fn literal(self) -> (TypeKind, LiteralValue) {
        match self {
            Self::Flag(unit) => (
                TypeKind::Symbol {},
                LiteralValue::Symbol {
                    domain: "time_unit_range".into(),
                    name: unit.into(),
                },
            ),
            Self::Odbc(unit) => {
                let value = format!("sql_tsi_{}", unit.to_ascii_lowercase());
                let kind = TypeKind::Character {
                    fixed: true,
                    length: Precision::Specified(value.len() as u32),
                    metadata: CharacterMetadata::implicit(),
                };
                (kind, LiteralValue::Character { value })
            }
        }
    }
}
