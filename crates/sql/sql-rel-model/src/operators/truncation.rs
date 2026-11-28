//! Calcite's BigQuery time-frame truncation operators.

use crate::types::{Precision, TimeZone, TypeKind};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Truncation {
    Date,
    Time,
    Timestamp,
}

impl Truncation {
    pub fn named(name: &str) -> Option<Self> {
        Some(match name {
            "DATE_TRUNC" => Self::Date,
            "TIME_TRUNC" => Self::Time,
            "TIMESTAMP_TRUNC" => Self::Timestamp,
            _ => return None,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Date => "DATE_TRUNC",
            Self::Time => "TIME_TRUNC",
            Self::Timestamp => "TIMESTAMP_TRUNC",
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::Date => "SqlLibraryOperators.DATE_TRUNC",
            Self::Time => "SqlLibraryOperators.TIME_TRUNC",
            Self::Timestamp => "SqlLibraryOperators.TIMESTAMP_TRUNC",
        }
    }

    /// DATE_TRUNC preserves timestamp precision. The TIME_TRUNC and
    /// TIMESTAMP_TRUNC signatures return the default precision of their type.
    pub fn result(self, input: &TypeKind, field: &str) -> Option<TypeKind> {
        let clock = matches!(field, "HOUR" | "MINUTE" | "SECOND");
        let calendar = matches!(
            field,
            "DAY"
                | "WEEK"
                | "MONTH"
                | "QUARTER"
                | "YEAR"
                | "ISOYEAR"
                | "DECADE"
                | "CENTURY"
                | "MILLENNIUM"
        );
        match (self, input) {
            (
                Self::Date,
                TypeKind::Date {}
                | TypeKind::Timestamp {
                    zone: TimeZone::None,
                    ..
                },
            ) if calendar => Some(input.clone()),
            (
                Self::Time,
                TypeKind::Time {
                    zone: TimeZone::None,
                    ..
                },
            ) if clock => Some(TypeKind::Time {
                zone: TimeZone::None,
                precision: Precision::Specified(0),
            }),
            (
                Self::Timestamp,
                TypeKind::Timestamp {
                    zone: TimeZone::None,
                    ..
                },
            ) if clock || calendar => Some(TypeKind::Timestamp {
                zone: TimeZone::None,
                precision: Precision::Specified(6),
            }),
            _ => None,
        }
    }
}
