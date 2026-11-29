//! Calcite scalar math functions that take numeric arguments and return DOUBLE.

use super::OperatorObject;
use crate::types::{FloatFlavor, TypeKind};

#[derive(Clone, Copy)]
pub struct FloatMath<'a> {
    pub name: &'a str,
    table: &'static str,
}

impl<'a> FloatMath<'a> {
    pub const PI: Self = Self {
        name: "PI",
        table: "SqlStdOperatorTable",
    };

    pub fn named(name: &'a str) -> Option<Self> {
        let table = match name {
            "PI" => return Some(Self::PI),
            "POWER" | "SQRT" | "LN" | "LOG10" | "EXP" | "CBRT" | "SIN" | "COS" | "TAN" | "COT"
            | "ASIN" | "ACOS" | "ATAN" | "DEGREES" | "RADIANS" => "SqlStdOperatorTable",
            "LOG" | "SINH" | "COSH" | "TANH" | "COTH" | "ASINH" | "ACOSH" | "ATANH" | "SEC"
            | "SECH" | "CSC" | "CSCH" => "SqlLibraryOperators",
            _ => return None,
        };
        Some(Self { name, table })
    }

    pub fn from_key(key: &'a str) -> Option<Self> {
        let (table, name) = key.split_once('.')?;
        Self::named(name).filter(|function| function.table == table)
    }

    pub fn operator(self) -> OperatorObject {
        OperatorObject::Builtin {
            registry: "calcite-s1-fixture".into(),
            registry_version: "1".into(),
            key: format!("{}.{}", self.table, self.name),
        }
    }

    pub fn accepts_arity(self, count: usize) -> bool {
        match self.name {
            "PI" => count == 0,
            "LOG" => matches!(count, 1 | 2),
            "POWER" => count == 2,
            _ => count == 1,
        }
    }

    pub fn accepts_type(kind: &TypeKind) -> bool {
        matches!(
            kind,
            TypeKind::Null {}
                | TypeKind::Decimal { .. }
                | TypeKind::Integer { .. }
                | TypeKind::Float {
                    flavor: FloatFlavor::Real | FloatFlavor::Double
                }
        )
    }
}
