//! Ordered type arenas preserve sharing and named-type identity. Equal types
//! may occupy different slots; decoding must not intern or reorder them.

use crate::source::{Identifier, Origin, Source};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(transparent)]
pub struct TypeId(pub u32);

#[derive(Clone, Copy, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
pub enum TypeSchemaVersion {
    #[serde(rename = "types-v0")]
    V0,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TypeTable {
    pub schema_version: TypeSchemaVersion,
    pub sources: Vec<Source>,
    #[schemars(with = "Vec<SqlType>")]
    pub types: crate::indexed_arena::IndexedArena<SqlType>,
    pub roots: Vec<TypeId>,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SqlType {
    pub nullable: bool,
    pub origin: Origin,
    pub kind: TypeKind,
}

impl crate::indexed_arena::ArenaEntry for SqlType {
    type Key = Self;
    fn key(&self) -> &Self {
        self
    }
}

/// Maximum bounded character precision supported by Calcite.
pub const MAX_STRING_PRECISION: u32 = 65_536;

impl SqlType {
    pub fn signed_integer(width: IntegerWidth, nullable: bool) -> Self {
        Self {
            kind: TypeKind::Integer {
                width,
                signed: true,
            },
            nullable,
            origin: Origin::Absent {},
        }
    }

    /// VARCHAR with the database's implicit character set and collation.
    pub fn varchar(nullable: bool) -> Self {
        Self {
            nullable,
            origin: Origin::Absent {},
            kind: TypeKind::Character {
                fixed: false,
                length: Precision::Unspecified,
                metadata: CharacterMetadata::implicit(),
            },
        }
    }

    /// Wrapping a scalar in VARIANT preserves its nullability. Extracting a
    /// scalar can return SQL NULL when the stored value cannot be converted.
    pub fn cast_result_nullable(&self, target: &TypeKind, safe: bool) -> bool {
        self.nullable
            || (!matches!(target, TypeKind::Variant {})
                && (safe || matches!(self.kind, TypeKind::Variant {})))
    }

    /// Scalar column descriptor for the public schema. Keep the key order
    /// used by the Java writer because classic workspaces embed the schema.
    pub fn scalar_column_type(&self) -> Option<serde_json::Value> {
        use serde_json::json;
        let mut result = json!({"nullable":self.nullable});
        let name = match self.kind {
            TypeKind::Null {} if self.nullable => "NULL",
            TypeKind::Boolean {} => "BOOLEAN",
            TypeKind::Integer { width, signed } => match (width, signed) {
                (width, true) => width.signed_sql_name(),
                (IntegerWidth::I8, false) => "UTINYINT",
                (IntegerWidth::I16, false) => "USMALLINT",
                (IntegerWidth::I32, false) => "UINTEGER",
                (IntegerWidth::I64, false) => "UBIGINT",
            },
            TypeKind::Float {
                flavor: FloatFlavor::Real,
            } => "REAL",
            TypeKind::Float {
                flavor: FloatFlavor::Double,
            } => "DOUBLE",
            TypeKind::Decimal {
                precision, scale, ..
            } => {
                result["precision"] = precision.into();
                result["scale"] = scale.into();
                "DECIMAL"
            }
            TypeKind::Character { fixed, length, .. } | TypeKind::Binary { fixed, length } => {
                result["precision"] = match length {
                    Precision::Unspecified => (-1).into(),
                    Precision::Specified(n) => n.into(),
                };
                match (&self.kind, fixed) {
                    (TypeKind::Character { .. }, true) => "CHAR",
                    (TypeKind::Character { .. }, false) => "VARCHAR",
                    (_, true) => "BINARY",
                    (_, false) => "VARBINARY",
                }
            }
            TypeKind::Interval {
                start,
                end,
                leading_precision,
                fractional_precision,
            } => {
                let first = start.storage_field().sql_name();
                let name = match end {
                    IntervalEnd::Single => format!("INTERVAL_{first}"),
                    IntervalEnd::Through(last) => format!("INTERVAL_{first}_{}", last.sql_name()),
                };
                if !start.is_year_month() {
                    let precision = |p, default| match p {
                        Precision::Specified(n) => n,
                        Precision::Unspecified => default,
                    };
                    result["precision"] = precision(leading_precision, 10).into();
                    result["scale"] = precision(fractional_precision, 6).into();
                }
                result["type"] = name.into();
                return Some(result);
            }
            TypeKind::Uuid {} => "UUID",
            TypeKind::Variant {} => "VARIANT",
            TypeKind::Date {} => "DATE",
            TypeKind::Time {
                precision: Precision::Specified(n),
                zone: TimeZone::None,
            } => {
                result["precision"] = n.into();
                "TIME"
            }
            TypeKind::Timestamp {
                precision: Precision::Specified(n),
                zone: TimeZone::None,
            } => {
                result["precision"] = n.into();
                "TIMESTAMP"
            }
            _ => return None,
        };
        result["type"] = name.into();
        Some(result)
    }
}

/// An omitted precision differs from an explicitly specified precision. This
/// tagged representation also makes an accidental missing field an error.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Precision {
    Unspecified,
    Specified(#[schemars(range(max = 2147483647))] u32),
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TypeKind {
    Boolean {},
    Integer {
        width: IntegerWidth,
        signed: bool,
    },
    Decimal {
        #[schemars(range(max = 2147483647))]
        precision: u32,
        #[schemars(range(max = 2147483647))]
        scale: u32,
        /// Distinguish DECIMAL(p) from DECIMAL(p, 0) while retaining resolved scale.
        explicit_scale: bool,
    },
    /// FLOAT and DOUBLE lower alike but remain distinct SQL type names.
    Float {
        flavor: FloatFlavor,
    },
    Character {
        fixed: bool,
        length: Precision,
        metadata: CharacterMetadata,
    },
    Binary {
        fixed: bool,
        length: Precision,
    },
    Null {},
    Array {
        element: TypeId,
        cardinality: Cardinality,
    },
    Multiset {
        element: TypeId,
        cardinality: Cardinality,
    },
    Map {
        key: TypeId,
        value: TypeId,
    },
    Row {
        fields: Vec<Field>,
        struct_kind: StructKind,
    },
    Named {
        name: Vec<Identifier>,
        representation: TypeId,
    },
    Interval {
        start: IntervalUnit,
        end: IntervalEnd,
        leading_precision: Precision,
        fractional_precision: Precision,
    },
    Date {},
    Time {
        precision: Precision,
        zone: TimeZone,
    },
    Timestamp {
        precision: Precision,
        zone: TimeZone,
    },
    Geometry {
        representation: GeometryRepresentation,
    },
    Uuid {},
    Variant {},
    /// These planner forms are represented explicitly, but are not a promise
    /// that arbitrary values of them can pass the lowering verifier.
    Symbol {},
    Any {},
    Unknown {},
    /// Planner descriptors, not ordinary runtime scalar values.
    ColumnList {},
    Cursor {},
    Function {
        parameters: Vec<TypeId>,
        result: TypeId,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GeometryRepresentation {
    Sql,
    /// A planner host value. The adapter permits only its known geometry class.
    Host,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IntegerWidth {
    I8,
    I16,
    I32,
    I64,
}

impl IntegerWidth {
    pub const fn signed_sql_name(self) -> &'static str {
        match self {
            Self::I8 => "TINYINT",
            Self::I16 => "SMALLINT",
            Self::I32 => "INTEGER",
            Self::I64 => "BIGINT",
        }
    }

    pub fn contains_signed(self, value: i64) -> bool {
        match self {
            Self::I8 => i8::try_from(value).is_ok(),
            Self::I16 => i16::try_from(value).is_ok(),
            Self::I32 => i32::try_from(value).is_ok(),
            Self::I64 => true,
        }
    }

    pub const fn bits(self) -> u8 {
        match self {
            Self::I8 => 8,
            Self::I16 => 16,
            Self::I32 => 32,
            Self::I64 => 64,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FloatFlavor {
    Real,
    Float,
    Double,
}

impl FloatFlavor {
    pub fn sql_name(self) -> &'static str {
        match self {
            Self::Float => "FLOAT",
            Self::Real => "REAL",
            Self::Double => "DOUBLE",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Cardinality {
    Unbounded,
    Bounded(u64),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StructKind {
    FullyQualified,
    PeekFields,
    PeekFieldsDefault,
    PeekFieldsNoExpand,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Field {
    pub name: Identifier,
    pub ty: TypeId,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CharacterMetadata {
    Absent {},
    Present {
        charset: String,
        collation: String,
        coercibility: Coercibility,
        identity: CollationIdentity,
    },
}

/// Calcite omits built-in singleton collations from type digests, but includes
/// separately constructed named collations with the same name and coercibility.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CollationIdentity {
    BuiltinImplicit,
    BuiltinCoercible,
    Named,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Coercibility {
    Explicit,
    Implicit,
    Coercible,
    None,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeZone {
    None,
    Local,
    WithTimeZone,
}

#[derive(
    Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, Ord, PartialEq, PartialOrd, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum IntervalUnit {
    Year,
    Quarter,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
}

impl IntervalUnit {
    pub fn is_year_month(self) -> bool {
        matches!(self, Self::Year | Self::Quarter | Self::Month)
    }

    /// Week and quarter retain their SQL qualifier but use day and month payloads.
    pub fn storage_field(self) -> Self {
        match self {
            Self::Week => Self::Day,
            Self::Quarter => Self::Month,
            Self::Millisecond | Self::Microsecond => Self::Second,
            field => field,
        }
    }

    pub fn sql_name(self) -> &'static str {
        use IntervalUnit::*;
        match self {
            Year => "YEAR",
            Quarter => "QUARTER",
            Month => "MONTH",
            Week => "WEEK",
            Day => "DAY",
            Hour => "HOUR",
            Minute => "MINUTE",
            Second => "SECOND",
            Millisecond => "MILLISECOND",
            Microsecond => "MICROSECOND",
        }
    }

    /// SQL spelling of this qualifier, including any explicit precisions.
    pub fn qualifier_sql(
        self,
        end: IntervalEnd,
        leading: Precision,
        fractional: Precision,
    ) -> String {
        use std::fmt::Write;
        let mut sql = self.sql_name().to_owned();
        if let Precision::Specified(p) = leading {
            match (end, fractional) {
                (IntervalEnd::Single, Precision::Specified(f)) => write!(sql, "({p}, {f})"),
                _ => write!(sql, "({p})"),
            }
            .expect("writing to a String");
        }
        if let IntervalEnd::Through(end) = end {
            write!(sql, " TO {}", end.sql_name()).expect("writing to a String");
            if let Precision::Specified(f) = fractional {
                write!(sql, "({f})").expect("writing to a String");
            }
        }
        sql
    }

    /// Ordered fields in a legal SQL interval qualifier, e.g. DAY through MINUTE.
    pub fn fields_through(self, end: Option<Self>) -> Option<&'static [Self]> {
        use IntervalUnit::*;
        let family: &[_] = match self {
            Year | Month => &[Year, Month],
            Quarter => &[Quarter],
            Week => &[Week],
            Millisecond => &[Millisecond],
            Microsecond => &[Microsecond],
            Day | Hour | Minute | Second => &[Day, Hour, Minute, Second],
        };
        let first = family.iter().position(|unit| *unit == self)?;
        let last = match end {
            Some(end) => first + 1 + family[first + 1..].iter().position(|unit| *unit == end)?,
            None => first,
        };
        family.get(first..=last)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum IntervalEnd {
    Single,
    Through(IntervalUnit),
}

impl Precision {
    pub(crate) fn contains_fraction(self, nanoseconds: u64) -> bool {
        match self {
            Self::Specified(digits) if digits < 9 => {
                nanoseconds.is_multiple_of(10_u64.pow(9 - digits))
            }
            _ => true,
        }
    }

    pub(crate) fn contains_length(self, length: usize) -> bool {
        match self {
            Self::Unspecified => true,
            Self::Specified(maximum) => length <= maximum as usize,
        }
    }
}

impl CharacterMetadata {
    const DEFAULT_COLLATION: &'static str = "ISO-8859-1$en_US$primary";

    /// Default charset and collation of Calcite character columns and VALUES literals.
    pub fn implicit() -> Self {
        Self::Present {
            charset: "UTF-8".into(),
            collation: Self::DEFAULT_COLLATION.into(),
            coercibility: Coercibility::Implicit,
            identity: CollationIdentity::BuiltinImplicit,
        }
    }

    /// Calcite assigns a coercible UTF-16LE character type to E and U& literals.
    pub fn utf16_literal() -> Self {
        Self::Present {
            charset: "UTF-16LE".into(),
            collation: Self::DEFAULT_COLLATION.into(),
            coercibility: Coercibility::Coercible,
            identity: CollationIdentity::BuiltinCoercible,
        }
    }

    /// Charset carried by the SQL type, including types read from a Java checkpoint.
    pub fn charset(&self) -> Option<&str> {
        match self {
            Self::Present { charset, .. } => Some(charset),
            Self::Absent {} => None,
        }
    }

    /// Literal digests with named collations require additional spelling.
    pub fn builtin_literal_charset(&self) -> Option<&str> {
        let Self::Present {
            charset,
            collation,
            coercibility,
            identity,
        } = self
        else {
            return None;
        };
        match (charset.as_str(), coercibility, identity) {
            ("UTF-8", Coercibility::Implicit, CollationIdentity::BuiltinImplicit)
            | ("UTF-16LE", Coercibility::Coercible, CollationIdentity::BuiltinCoercible)
                if collation == Self::DEFAULT_COLLATION =>
            {
                Some(charset)
            }
            _ => None,
        }
    }
}

impl TypeKind {
    /// SQL result of adding an interval to a local datetime.
    pub fn datetime_interval_result(&self, interval: &Self) -> Option<Self> {
        let Self::Interval { start, .. } = *interval else {
            return None;
        };
        match self {
            Self::Timestamp {
                precision: Precision::Specified(p),
                zone: TimeZone::None,
            } => {
                let minimum = match start {
                    IntervalUnit::Millisecond => 3,
                    IntervalUnit::Microsecond => 6,
                    _ => 0,
                };
                Some(Self::Timestamp {
                    precision: Precision::Specified((*p).max(minimum)),
                    zone: TimeZone::None,
                })
            }
            Self::Date {} => Some(Self::Date {}),
            _ => self.time_interval_result(interval),
        }
    }

    /// TIME arithmetic preserves the clock precision or widens it to the
    /// explicitly declared fractional-second precision of the interval.
    pub fn time_interval_result(&self, interval: &Self) -> Option<Self> {
        let Self::Time {
            precision: Precision::Specified(clock),
            zone: TimeZone::None,
        } = *self
        else {
            return None;
        };
        let Self::Interval {
            fractional_precision,
            ..
        } = *interval
        else {
            return None;
        };
        let precision = match fractional_precision {
            Precision::Specified(fraction) => clock.max(fraction),
            Precision::Unspecified => clock,
        };
        (precision <= 9).then_some(Self::Time {
            precision: Precision::Specified(precision),
            zone: TimeZone::None,
        })
    }

    /// Encoding of character values for comparisons and casts to binary.
    pub fn charset(&self) -> Option<&str> {
        match self {
            Self::Character { metadata, .. } => metadata.charset(),
            _ => None,
        }
    }

    pub fn has_different_charset(&self, other: &Self) -> bool {
        self.charset()
            .zip(other.charset())
            .is_some_and(|(a, b)| a != b)
    }

    /// Scalar conversions crossing the VARIANT boundary. Extraction can yield
    /// SQL NULL even when the VARIANT itself is required.
    pub fn is_scalar_variant_cast_to(&self, target: &Self) -> bool {
        let scalar = match (self, target) {
            (Self::Variant {}, scalar) | (scalar, Self::Variant {}) => scalar,
            _ => return false,
        };
        matches!(
            scalar,
            Self::Boolean {}
                | Self::Integer { .. }
                | Self::Decimal { .. }
                | Self::Float { .. }
                | Self::Character { .. }
                | Self::Binary { .. }
                | Self::Date {}
                | Self::Time { .. }
                | Self::Timestamp { .. }
                | Self::Interval { .. }
                | Self::Uuid {}
                | Self::Variant {}
                | Self::Null {}
        )
    }

    /// Scalar conversions supported for CAST of an input column.
    pub fn supports_column_cast_to(&self, target: &Self) -> bool {
        if self.is_scalar_variant_cast_to(target) {
            return true;
        }
        let numeric = |ty: &Self| {
            matches!(
                ty,
                Self::Integer { .. }
                    | Self::Decimal { .. }
                    | Self::Float {
                        flavor: FloatFlavor::Real | FloatFlavor::Double
                    }
            )
        };
        let time = |ty: &Self| {
            matches!(
                ty,
                Self::Time {
                    zone: TimeZone::None,
                    ..
                }
            )
        };
        let timestamp = |ty: &Self| {
            matches!(
                ty,
                Self::Timestamp {
                    zone: TimeZone::None,
                    ..
                }
            )
        };
        match (self, target) {
            (Self::Character { .. }, Self::Character { .. }) => !self.has_different_charset(target),
            (Self::Character { .. }, Self::Binary { .. }) => true,
            (Self::Character { .. }, ty) | (ty, Self::Character { .. }) => {
                numeric(ty)
                    || time(ty)
                    || timestamp(ty)
                    || matches!(ty, Self::Boolean {} | Self::Date {})
            }
            (Self::Boolean {}, Self::Boolean {}) | (Self::Binary { .. }, Self::Binary { .. }) => {
                true
            }
            (Self::Date {}, ty) | (ty, Self::Date {}) => {
                matches!(ty, Self::Date {}) || timestamp(ty)
            }
            (source, target) if timestamp(source) => time(target) || timestamp(target),
            (source, target) if time(source) => time(target),
            _ => numeric(self) && numeric(target),
        }
    }

    /// Precision and scale of an exact numeric operand in Calcite.
    pub fn decimal_dimensions(&self) -> Option<(u32, u32)> {
        match *self {
            Self::Decimal {
                precision, scale, ..
            } if (1..=38).contains(&precision) && scale <= precision => Some((precision, scale)),
            Self::Integer { width, .. } => Some((
                match width {
                    IntegerWidth::I8 => 3,
                    IntegerWidth::I16 => 5,
                    IntegerWidth::I32 => 10,
                    IntegerWidth::I64 => 19,
                },
                0,
            )),
            _ => None,
        }
    }

    /// Whether the DECIMAL target preserves every integral and fractional digit
    /// of the source type. A narrowing conversion retains Calcite's outer CAST.
    pub fn fits_decimal(&self, target: &Self) -> bool {
        let Self::Decimal {
            precision, scale, ..
        } = *target
        else {
            return false;
        };
        self.decimal_dimensions().is_some_and(|(p, s)| {
            s <= scale
                && precision
                    .checked_sub(scale)
                    .is_some_and(|digits| p - s <= digits)
        })
    }

    /// Result type for a binary arithmetic expression before DBSP inserts casts.
    pub fn arithmetic_result(&self, operator: &str, other: &Self) -> Option<Self> {
        if operator == "MOD" {
            // Calcite's integral MOD inherits the divisor's SQL type.
            let integral =
                |ty: &Self| matches!(ty, Self::Integer { signed: true, .. } | Self::Null {});
            return (integral(self) && integral(other)).then(|| other.clone());
        }
        if !matches!(operator, "+" | "-" | "*" | "/") {
            return None;
        }
        if let Some(kind) = self.common_numeric_operand(other) {
            return Some(kind.clone());
        }
        if !matches!(self, Self::Decimal { .. }) && !matches!(other, Self::Decimal { .. }) {
            return None;
        }
        let (p1, s1) = self.decimal_dimensions()?;
        let (p2, s2) = other.decimal_dimensions()?;
        let (precision, scale) = match operator {
            "+" | "-" => {
                let scale = s1.max(s2);
                ((p1 - s1).max(p2 - s2) + scale + 1, scale)
            }
            "*" => (p1 + p2, s1 + s2),
            _ => return None,
        };
        Some(Self::Decimal {
            precision: precision.min(38),
            scale: scale.min(38),
            explicit_scale: true,
        })
    }

    /// Implicit DECIMAL target for a NUMERIC overload with character arguments.
    pub const DEFAULT_NUMERIC: Self = Self::Decimal {
        precision: 38,
        scale: 19,
        explicit_scale: true,
    };

    /// Calcite's quotient type before DBSP chooses runtime operand types.
    pub fn quotient(&self, divisor: &Self) -> Option<Self> {
        use FloatFlavor::{Double, Real};
        use TypeKind::{Decimal, Float, Integer, Interval, Null};

        let approximate = |kind: &Self| {
            matches!(
                kind,
                Float {
                    flavor: Real | Double
                }
            )
        };
        let numeric = |kind: &Self| approximate(kind) || kind.decimal_dimensions().is_some();
        match (self, divisor) {
            (interval @ Interval { .. }, rhs) if numeric(rhs) || matches!(rhs, Null {}) => {
                Some(interval.clone())
            }
            (Null {}, other) | (other, Null {}) if numeric(other) || matches!(other, Null {}) => {
                Some(other.clone())
            }
            (lhs, rhs) if !numeric(lhs) || !numeric(rhs) => None,
            (Float { flavor: Double }, _) | (_, Float { flavor: Double }) => {
                Some(Float { flavor: Double })
            }
            (lhs, rhs) if approximate(lhs) || approximate(rhs) => {
                let decimal = matches!(lhs, Decimal { .. }) || matches!(rhs, Decimal { .. });
                Some(Float {
                    flavor: if decimal { Double } else { Real },
                })
            }
            (
                Integer {
                    width: a,
                    signed: sa,
                },
                Integer {
                    width: b,
                    signed: sb,
                },
            ) => match a.bits().cmp(&b.bits()) {
                std::cmp::Ordering::Less => Some(divisor.clone()),
                std::cmp::Ordering::Greater => Some(self.clone()),
                std::cmp::Ordering::Equal => Some(Integer {
                    width: *a,
                    signed: *sa && *sb,
                }),
            },
            (lhs, rhs) => {
                let (p1, s1) = lhs.decimal_dimensions()?;
                let (p2, s2) = rhs.decimal_dimensions()?;
                let scale = (s1 + p2 + 1).clamp(6, 38);
                let precision = p1 - s1 + s2 + scale;
                Some(Self::Decimal {
                    precision: precision.min(38),
                    scale: if precision > 32 { 6 } else { scale },
                    explicit_scale: true,
                })
            }
        }
    }

    /// Whether equal-typed operands use the ordinary DBSP comparison operators.
    pub fn supports_direct_comparison(&self) -> bool {
        matches!(
            self,
            Self::Integer { .. }
                | Self::Boolean {}
                | Self::Float { .. }
                | Self::Decimal { .. }
                | Self::Time { .. }
                | Self::Date {}
                | Self::Timestamp { .. }
                | Self::Character { .. }
                | Self::Binary { .. }
                | Self::Uuid {}
                | Self::Interval { .. }
                | Self::Array { .. }
                | Self::Map { .. }
        )
    }

    /// Select the common kind for native-width arithmetic on equal numeric types
    /// or signed integers of different widths. Rex retains the original operands.
    pub fn common_numeric_operand<'a>(&'a self, other: &'a Self) -> Option<&'a Self> {
        match (self, other) {
            (
                ty @ (Self::Integer { .. }
                | Self::Float {
                    flavor: FloatFlavor::Real | FloatFlavor::Double,
                }),
                rhs,
            ) if ty == rhs => Some(ty),
            (
                Self::Integer {
                    width: left,
                    signed: true,
                },
                Self::Integer {
                    width: right,
                    signed: true,
                },
            ) => Some(if left.bits() < right.bits() {
                other
            } else {
                self
            }),
            _ => None,
        }
    }

    pub(crate) fn references(&self) -> Vec<TypeId> {
        match self {
            Self::Array { element, .. } | Self::Multiset { element, .. } => vec![*element],
            Self::Map { key, value } => vec![*key, *value],
            Self::Row { fields, .. } => fields.iter().map(|field| field.ty).collect(),
            Self::Named { representation, .. } => vec![*representation],
            Self::Function { parameters, result } => {
                parameters.iter().copied().chain([*result]).collect()
            }
            _ => Vec::new(),
        }
    }
}
