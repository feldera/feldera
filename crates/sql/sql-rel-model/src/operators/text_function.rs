//! Feldera text functions that remain calls in the relational plan.

use super::OperatorObject;
use crate::{
    source::Origin,
    types::{CharacterMetadata, IntegerWidth, Precision, SqlType, TimeZone, TypeKind},
};

macro_rules! function_key {
    ($suffix:literal) => {
        concat!(
            "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$",
            $suffix
        )
    };
}

#[derive(Clone, Copy)]
enum TemporalKind {
    Date,
    Time,
    Timestamp,
}

impl TemporalKind {
    fn matches(self, ty: &TypeKind) -> bool {
        matches!(
            (self, ty),
            (Self::Date, TypeKind::Date {})
                | (
                    Self::Time,
                    TypeKind::Time {
                        zone: TimeZone::None,
                        ..
                    }
                )
                | (
                    Self::Timestamp,
                    TypeKind::Timestamp {
                        zone: TimeZone::None,
                        ..
                    }
                )
        )
    }

    fn result(self) -> TypeKind {
        match self {
            Self::Date => TypeKind::Date {},
            Self::Time => TypeKind::Time {
                precision: Precision::Specified(0),
                zone: TimeZone::None,
            },
            Self::Timestamp => TypeKind::Timestamp {
                precision: Precision::Specified(6),
                zone: TimeZone::None,
            },
        }
    }
}

#[derive(Clone, Copy)]
enum Operation {
    Parse(TemporalKind),
    Format(TemporalKind),
    SplitPart,
    RegexpReplace,
    Rlike,
}

/// One SQL signature and its matching identity in the S1 operator registry.
pub struct TextFunction {
    pub sql_name: &'static str,
    pub key: &'static str,
    operation: Operation,
}

use Operation::{Format, Parse};
use TemporalKind::{Date, Time, Timestamp};

const FUNCTIONS: &[TextFunction] = &[
    TextFunction::new(
        "REGEXP_REPLACE",
        function_key!("RegexpReplaceFunction#regexp_replace"),
        Operation::RegexpReplace,
    ),
    TextFunction::RLIKE,
    TextFunction::new(
        "SPLIT_PART",
        function_key!("SplitPartFunction#split_part"),
        Operation::SplitPart,
    ),
    TextFunction::new(
        "FORMAT_DATE",
        function_key!("FormatDateFunction#format_date"),
        Format(Date),
    ),
    TextFunction::new(
        "FORMAT_TIME",
        function_key!("FormatTimeFunction#format_time"),
        Format(Time),
    ),
    TextFunction::new(
        "FORMAT_TIMESTAMP",
        function_key!("FormatTimestampFunction#format_timestamp"),
        Format(Timestamp),
    ),
    TextFunction::new(
        "PARSE_DATE",
        function_key!("ParseDateFunction#parse_date"),
        Parse(Date),
    ),
    TextFunction::new(
        "PARSE_TIME",
        function_key!("ParseTimeFunction#parse_time"),
        Parse(Time),
    ),
    TextFunction::new(
        "PARSE_TIMESTAMP",
        function_key!("ParseTimestampFunction#parse_timestamp"),
        Parse(Timestamp),
    ),
];

impl TextFunction {
    pub const RLIKE: Self = Self::new(
        "RLIKE",
        function_key!("RlikeFunction#rlike"),
        Operation::Rlike,
    );

    const fn new(sql_name: &'static str, key: &'static str, operation: Operation) -> Self {
        Self {
            sql_name,
            key,
            operation,
        }
    }

    pub fn named(name: &str) -> Option<&'static Self> {
        FUNCTIONS
            .iter()
            .find(|f| f.sql_name.eq_ignore_ascii_case(name))
    }

    pub fn from_key(key: &str) -> Option<&'static Self> {
        FUNCTIONS.iter().find(|f| f.key == key)
    }

    pub fn operator(&self) -> OperatorObject {
        OperatorObject::Builtin {
            registry: "feldera-s1-builtins".into(),
            registry_version: "1".into(),
            key: self.key.into(),
        }
    }

    /// The validator casts character values supplied to FORMAT to these types.
    pub fn format_input(&self) -> Option<(TypeKind, &'static str)> {
        Some(match self.operation {
            Format(Date) => (Date.result(), "DATE"),
            Format(Time) => (
                TypeKind::Time {
                    precision: Precision::Specified(9),
                    zone: TimeZone::None,
                },
                "TIME(9)",
            ),
            Format(Timestamp) => (Timestamp.result(), "TIMESTAMP(6)"),
            _ => return None,
        })
    }

    pub fn parses_text(&self) -> bool {
        matches!(self.operation, Parse(_))
    }

    pub fn is_split_part(&self) -> bool {
        matches!(self.operation, Operation::SplitPart)
    }

    pub fn uses_regex(&self) -> bool {
        matches!(self.operation, Operation::RegexpReplace | Operation::Rlike)
    }

    pub fn is_regexp_replace(&self) -> bool {
        matches!(self.operation, Operation::RegexpReplace)
    }

    /// Infer the Rex result from the operands after SQL validation and coercion.
    pub fn result(&self, args: &[&SqlType]) -> Option<SqlType> {
        let text = |ty: &SqlType| matches!(ty.kind, TypeKind::Character { .. } | TypeKind::Null {});
        let varchar = || TypeKind::Character {
            fixed: false,
            length: Precision::Unspecified,
            metadata: CharacterMetadata::implicit(),
        };
        let (kind, nullable) = match (self.operation, args) {
            (Parse(temporal), [pattern, value]) if text(pattern) && text(value) => {
                (temporal.result(), true)
            }
            (Format(temporal), [pattern, value])
                if text(pattern)
                    && (temporal.matches(&value.kind)
                        || matches!(value.kind, TypeKind::Null {})) =>
            {
                (varchar(), pattern.nullable || value.nullable)
            }
            (Operation::RegexpReplace, [_, _] | [_, _, _]) if args.iter().all(|arg| text(arg)) => {
                (varchar(), args.iter().any(|arg| arg.nullable))
            }
            (Operation::Rlike, [input, pattern]) if text(input) && text(pattern) => {
                (TypeKind::Boolean {}, input.nullable || pattern.nullable)
            }
            (Operation::SplitPart, [input, delimiter, index])
                if text(input)
                    && text(delimiter)
                    && matches!(
                        index.kind,
                        TypeKind::Integer {
                            width: IntegerWidth::I32,
                            signed: true
                        } | TypeKind::Null {}
                    ) =>
            {
                (
                    varchar(),
                    input.nullable || delimiter.nullable || index.nullable,
                )
            }
            _ => return None,
        };
        Some(SqlType {
            kind,
            nullable,
            origin: Origin::Absent {},
        })
    }
}
