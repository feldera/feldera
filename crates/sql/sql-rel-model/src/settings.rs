//! Typed SET values used by schema preview and checkpoint replay.
use crate::{
    diagnostics::WarningPolicy,
    expression_objects::ObjectKind,
    literals::LiteralValue,
    program::Program,
    types::{IntegerWidth, Precision, TypeKind},
};

pub enum SettingValue<'a> {
    Boolean(bool),
    Integer { value: &'a str, width: IntegerWidth },
    String { value: &'a str, length: u32 },
}

impl SettingValue<'_> {
    /// Match ProgramMetadata.isFalsy on literal SET values.
    pub fn enabled(&self) -> bool {
        match self {
            Self::Boolean(value) => *value,
            Self::Integer { value, .. } => *value != "0",
            Self::String { value, .. } => {
                !value.is_empty()
                    && *value != "0"
                    && !value.eq_ignore_ascii_case("off")
                    && !value.eq_ignore_ascii_case("false")
            }
        }
    }
}

impl Program {
    pub fn setting_value(&self, name: &str, values: u32) -> Result<SettingValue<'_>, &'static str> {
        let roots = &self
            .expressions
            .value_uses
            .get(values as usize)
            .ok_or("invalid SET value reference")?
            .roots;
        let [root] = roots.as_slice() else {
            return Err("expected a single SET value");
        };
        let expression = self
            .expressions
            .expressions
            .get(root.0 as usize)
            .ok_or("invalid SET expression reference")?;
        let ObjectKind::Literal { literal } = &expression.kind else {
            return Err("expected a literal SET value");
        };
        let ty = self
            .table
            .type_table
            .types
            .get(literal.ty.0 as usize)
            .ok_or("invalid SET literal type")?;
        let value = match (&ty.kind, &literal.value) {
            (TypeKind::Boolean {}, LiteralValue::Boolean { value }) => {
                SettingValue::Boolean(*value)
            }
            (
                TypeKind::Integer {
                    width,
                    signed: true,
                },
                LiteralValue::Integer { value },
            ) => SettingValue::Integer {
                value,
                width: *width,
            },
            (
                TypeKind::Character {
                    fixed: true,
                    length: Precision::Specified(length),
                    ..
                },
                LiteralValue::Character { value },
            ) => SettingValue::String {
                value,
                length: *length,
            },
            _ => return Err("unsupported SET literal type"),
        };
        // Settings with invalid values emit diagnostics in Java. Leave them
        // outside this path until those diagnostics can be preserved in S1.
        let supported = match name {
            "feldera_window_sharing_threshold" => match &value {
                SettingValue::Integer { value, .. } | SettingValue::String { value, .. } => {
                    value.parse::<i32>().is_ok_and(|n| n >= 0)
                }
                _ => false,
            },
            "feldera_disable_optimizations" => matches!(value, SettingValue::String { .. }),
            "feldera_flat_variant"
            | "enforce_positive_inputs"
            | "feldera_lazy_upsert"
            | "feldera_avoid_star_joins" => true,
            _ => WarningPolicy::supports(name),
        };
        if supported {
            Ok(value)
        } else {
            Err("unsupported SQL setting or value")
        }
    }
}
