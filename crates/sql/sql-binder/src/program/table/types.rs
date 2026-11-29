//! Resolve column declarations and preserve Calcite's statement and diagnostic spellings.

use super::super::graph::insert_type;
use crate::{DataType, Failure, Kind, checked_type, unsupported};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    source::Origin,
    types::{
        Cardinality, CharacterMetadata, FloatFlavor, IntegerWidth, Precision, SqlType, TimeZone,
        TypeKind,
    },
};
use sqlparser_064::ast::{
    ArrayElemTypeDef, ExactNumberInfo, Ident, MapBracketKind, StructBracketKind,
};

/// The statement printer quotes type aliases. The diagnostic printer uses
/// the same resolved names without quotes, including inside collections.
#[derive(Clone)]
pub(in crate::program) struct TypeSpelling {
    pub(super) quoted: String,
    pub(super) diagnostic: String,
}

impl TypeSpelling {
    pub(super) fn render(f: impl Fn(bool) -> String) -> Self {
        Self {
            quoted: f(true),
            diagnostic: f(false),
        }
    }

    pub(in crate::program) fn spelling(&self, quoted: bool) -> &str {
        if quoted {
            &self.quoted
        } else {
            &self.diagnostic
        }
    }
    pub(in crate::program) fn cast(&self, operand: &str, quoted: bool, postfix: bool) -> String {
        let ty = self.spelling(quoted);
        if postfix {
            format!("({operand} :: {ty})")
        } else {
            format!("CAST({operand} AS {ty})")
        }
    }

    pub(in crate::program) fn safe_cast(&self, operand: &str, quoted: bool) -> String {
        let cast = format!("SAFE_CAST({operand} AS {})", self.spelling(quoted));
        if quoted { cast } else { format!("({cast})") }
    }
}

/// Calcite preserves the declared name of an attribute whose type goes
/// through catalog lookup, even for built-in aliases such as INT2.
pub(super) fn declared_type_name(
    ty: &DataType,
) -> Result<Option<feldera_sql_rel_model::catalog::Name>, Failure> {
    if let Some((_, name)) = default_type_alias(ty) {
        return Ok(Some(feldera_sql_rel_model::catalog::Name {
            name,
            quoted: false,
        }));
    }
    match ty {
        DataType::Custom(name, _) => {
            let (_, name, _) = super::declarations::type_name(name)?;
            Ok((name.quoted || name.name != "variant").then_some(name))
        }
        _ => Ok(None),
    }
}

#[derive(Default)]
pub(super) struct RecordFields {
    fields: Vec<(String, TypeId)>,
    pretty: Vec<String>,
    diagnostic: Vec<String>,
    names: std::collections::HashSet<String>,
}

impl RecordFields {
    pub(super) fn push(
        &mut self,
        field: &Ident,
        ty: TypeId,
        spelling: TypeSpelling,
        suffix: &str,
    ) -> Result<feldera_sql_rel_model::catalog::Name, Failure> {
        let (name, printed) = super::declarations::identifier(field);
        if !self.names.insert(name.name.clone()) {
            return Err(unsupported(format!("duplicate record field {}", name.name)));
        }
        self.fields.push((name.name.clone(), ty));
        self.pretty
            .push(format!("{} {}{suffix}", printed.quoted, spelling.quoted));
        self.diagnostic.push(format!(
            "{} {}{suffix}",
            printed.diagnostic, spelling.diagnostic
        ));
        Ok(name)
    }

    pub(super) fn finish(self, constructor: &str) -> (TypeKind, TypeSpelling) {
        let kind = super::super::graph::row_kind(
            self.fields.iter().map(|(name, ty)| (name.as_str(), *ty)),
        );
        (
            kind,
            TypeSpelling {
                quoted: format!("{constructor}({})", self.pretty.join(", ")),
                diagnostic: format!("{constructor}({})", self.diagnostic.join(", ")),
            },
        )
    }
}

pub(in crate::program) fn declare_type(
    types: &mut TypeTable,
    aliases: &super::declarations::Aliases,
    data_type: &DataType,
    nullable: bool,
    depth: usize,
) -> Result<(TypeId, TypeSpelling), Failure> {
    bind_type(
        types,
        aliases,
        data_type,
        nullable,
        depth,
        TypeUse::Declaration,
    )
}

#[derive(Clone, Copy)]
enum TypeUse {
    Declaration,
    NullCast,
    /// Array elements become nullable without changing their row fields.
    NullCastArrayElement,
}

impl TypeUse {
    fn child(self) -> Self {
        match self {
            Self::Declaration => Self::Declaration,
            _ => Self::NullCast,
        }
    }

    fn array_element(self) -> Self {
        match self {
            Self::Declaration => Self::Declaration,
            _ => Self::NullCastArrayElement,
        }
    }
}

pub(in crate::program) fn bind_null_cast(
    types: &mut TypeTable,
    aliases: &super::declarations::Aliases,
    data_type: &DataType,
) -> Result<(TypeId, TypeSpelling), Failure> {
    bind_type(
        types,
        aliases,
        data_type,
        true,
        feldera_sql_rel_model::ValidationLimits::default().depth,
        TypeUse::NullCast,
    )
}

fn bind_type(
    types: &mut TypeTable,
    aliases: &super::declarations::Aliases,
    data_type: &DataType,
    nullable: bool,
    depth: usize,
    usage: TypeUse,
) -> Result<(TypeId, TypeSpelling), Failure> {
    let child_depth = depth
        .checked_sub(1)
        .ok_or_else(|| unsupported("table type nesting exceeds the validation limit"))?;
    let (kind, spelling) = match data_type {
        DataType::Struct(fields, StructBracketKind::Parentheses) => {
            let mut record = RecordFields::default();
            for field in fields {
                let name = field
                    .field_name
                    .as_ref()
                    .ok_or_else(|| unsupported("expected a named ROW field"))?;
                let declared_nullable = field.nullable.unwrap_or(false);
                let field_nullable =
                    declared_nullable || (nullable && matches!(usage, TypeUse::NullCast));
                let (ty, spelling) = bind_type(
                    types,
                    aliases,
                    &field.field_type,
                    field_nullable,
                    child_depth,
                    usage.child(),
                )?;
                record.push(
                    name,
                    ty,
                    spelling,
                    if declared_nullable { " NULL" } else { "" },
                )?;
            }
            record.finish("ROW")
        }
        DataType::Array(ArrayElemTypeDef::Qualified(element, None)) => {
            let (element, spelling) = bind_type(
                types,
                aliases,
                element,
                true,
                child_depth,
                usage.array_element(),
            )?;
            (
                TypeKind::Array {
                    element,
                    cardinality: Cardinality::Unbounded,
                },
                TypeSpelling::render(|quoted| format!("{} ARRAY", spelling.spelling(quoted))),
            )
        }
        DataType::Map(key, value, MapBracketKind::AngleBrackets) => {
            let (key, key_spelling) =
                bind_type(types, aliases, key, false, child_depth, usage.child())?;
            if !types.types[key.0 as usize].kind.can_be_map_key() {
                return Err(unsupported("MAP keys cannot have type MAP or NULL"));
            }
            let (value, value_spelling) =
                bind_type(types, aliases, value, true, child_depth, usage.child())?;
            (
                TypeKind::Map { key, value },
                TypeSpelling::render(|quoted| {
                    format!(
                        "MAP< {}, {} >",
                        key_spelling.spelling(quoted),
                        value_spelling.spelling(quoted)
                    )
                }),
            )
        }
        _ => {
            if let Some(builtin) = builtin_alias(data_type) {
                builtin
            } else if let DataType::Custom(name, modifiers) = data_type
                && modifiers.is_empty()
            {
                let (_, name, spelling) = super::declarations::type_name(name)?;
                let id = aliases
                    .get(&name.name)
                    .ok_or_else(|| unsupported(format!("unknown type {}", spelling.diagnostic)))?;
                let mut kind = types.types[id.0 as usize].kind.clone();
                if nullable && matches!(usage, TypeUse::NullCast) {
                    make_fields_nullable(types, &mut kind, &mut Default::default(), child_depth)?;
                }
                (kind, spelling)
            } else {
                scalar_type(data_type, nullable)?
            }
        }
    };
    let ty = insert_type(
        types,
        SqlType {
            kind,
            nullable,
            origin: Origin::Absent {},
        },
    );
    Ok((ty, spelling))
}

/// Calcite propagates newly nullable records through their required fields.
fn make_fields_nullable(
    types: &mut TypeTable,
    kind: &mut TypeKind,
    resolved: &mut std::collections::HashMap<TypeId, TypeId>,
    depth: usize,
) -> Result<(), Failure> {
    let TypeKind::Row { fields, .. } = kind else {
        return Ok(());
    };
    let child_depth = depth
        .checked_sub(1)
        .ok_or_else(|| unsupported("record nesting exceeds the validation limit"))?;
    for field in fields {
        field.ty = nullable_type(types, field.ty, resolved, child_depth)?;
    }
    Ok(())
}

pub(super) fn nullable_type(
    types: &mut TypeTable,
    original: TypeId,
    resolved: &mut std::collections::HashMap<TypeId, TypeId>,
    depth: usize,
) -> Result<TypeId, Failure> {
    // An already-nullable record retains its declared field nullability.
    if types.types[original.0 as usize].nullable {
        return Ok(original);
    }
    if let Some(&ty) = resolved.get(&original) {
        return Ok(ty);
    }
    let mut ty = types.types[original.0 as usize].clone();
    ty.nullable = true;
    make_fields_nullable(types, &mut ty.kind, resolved, depth)?;
    let nullable = insert_type(types, ty);
    resolved.insert(original, nullable);
    Ok(nullable)
}

pub(super) fn warn_decimal(
    program: &mut feldera_sql_rel_model::program::Program,
    position: feldera_sql_rel_model::relation_metadata::Coordinates,
) {
    program.diagnostics.before[0].messages.push(feldera_sql_rel_model::diagnostics::FrontendWarning {
        context: Origin::Absent {},
        range: super::super::source_origin(&position),
        continuation: false,
        category: "DECIMAL precision and scale unspecified".into(),
        message: "DECIMAL/NUMERIC type used without specifying precision and scale.\nThis is interpreted as DECIMAL(38, 0)".into(),
    });
}

pub(super) fn warns_on_unspecified_precision(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Numeric(ExactNumberInfo::None)
            | DataType::Decimal(ExactNumberInfo::None)
            | DataType::Dec(ExactNumberInfo::None)
    )
}

/// Resolve a CAST target when its original type token is available for warnings.
pub(in crate::program) fn located_null_cast_type(
    program: &mut feldera_sql_rel_model::program::Program,
    data_type: &DataType,
    position: impl FnOnce() -> Result<feldera_sql_rel_model::relation_metadata::Coordinates, Failure>,
) -> Result<(TypeKind, TypeSpelling), Failure> {
    if warns_on_unspecified_precision(data_type) {
        warn_decimal(program, position()?);
        return scalar_type(data_type, true);
    }
    null_cast_type(data_type)
}

/// Scalar CAST targets use the declaration's type spelling, including
/// backticks on Calcite's catalog aliases in statement output.
pub(in crate::program) fn null_cast_type(
    data_type: &DataType,
) -> Result<(TypeKind, TypeSpelling), Failure> {
    if warns_on_unspecified_precision(data_type) {
        return Err(unsupported(
            "unspecified DECIMAL in a NULL cast requires a diagnostic",
        ));
    }
    builtin_alias(data_type).map_or_else(|| scalar_type(data_type, true), Ok)
}

fn builtin_alias(data_type: &DataType) -> Option<(TypeKind, TypeSpelling)> {
    // sqlparser represents VARIANT as an identifier. A quoted name resolves
    // through the ordinary catalog.
    if let DataType::Custom(name, modifiers) = data_type
        && modifiers.is_empty()
        && matches!(name.0.as_slice(), [sqlparser_064::ast::ObjectNamePart::Identifier(id)] if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("VARIANT"))
    {
        return Some((
            TypeKind::Variant {},
            TypeSpelling::render(|_| "VARIANT".into()),
        ));
    }
    let (kind, alias) = default_type_alias(data_type)?;
    Some((
        kind,
        TypeSpelling {
            quoted: format!("`{alias}`"),
            diagnostic: alias,
        },
    ))
}

// Calcite registers these names as catalog aliases. A type declaration
// retains the alias in its source even though the type arena holds its target.
fn default_type_alias(data_type: &DataType) -> Option<(TypeKind, String)> {
    let alias = data_type.to_string().to_ascii_lowercase();
    let int = |width| TypeKind::Integer {
        width,
        signed: true,
    };
    let kind = match alias.as_str() {
        "string" | "text" => TypeKind::Character {
            fixed: false,
            length: Precision::Unspecified,
            metadata: CharacterMetadata::implicit(),
        },
        "bytea" => TypeKind::Binary {
            fixed: false,
            length: Precision::Unspecified,
        },
        "bool" => TypeKind::Boolean {},
        "int2" => int(IntegerWidth::I16),
        "int4" | "signed" => int(IntegerWidth::I32),
        "int8" | "int64" => int(IntegerWidth::I64),
        "float4" | "float32" => TypeKind::Float {
            flavor: FloatFlavor::Real,
        },
        "float8" | "float64" => TypeKind::Float {
            flavor: FloatFlavor::Double,
        },
        "number" => TypeKind::Decimal {
            precision: 38,
            scale: 0,
            explicit_scale: true,
        },
        _ => return None,
    };
    Some((kind, alias))
}

/// Calcite caps the resolved precision while retaining the declared width in SQL text.
pub(in crate::program) const MAX_STRING_PRECISION: u32 = 65_536;

fn string_precision(declared: u64) -> Result<Precision, Failure> {
    let width =
        i32::try_from(declared).map_err(|_| unsupported("string length exceeds its range"))?;
    Ok(Precision::Specified(
        (width as u32).min(MAX_STRING_PRECISION),
    ))
}

fn scalar_type(data_type: &DataType, nullable: bool) -> Result<(TypeKind, TypeSpelling), Failure> {
    use sqlparser_064::ast::{BinaryLength, TimezoneInfo};

    let integer =
        |width, signed, spelling: &str| (TypeKind::Integer { width, signed }, spelling.into());
    let (kind, spelling): (_, String) = match data_type {
        DataType::Interval {
            fields: Some(fields),
            leading_precision: None,
            precision: None,
        } => {
            use feldera_sql_rel_model::types::{IntervalEnd, IntervalUnit as U};
            use sqlparser_064::ast::IntervalFields::*;
            let (start, end) = match fields {
                Year => (U::Year, None),
                Quarter => (U::Quarter, None),
                Month => (U::Month, None),
                Week => (U::Week, None),
                Day => (U::Day, None),
                Hour => (U::Hour, None),
                Minute => (U::Minute, None),
                Second => (U::Second, None),
                YearToMonth => (U::Year, Some(U::Month)),
                DayToHour => (U::Day, Some(U::Hour)),
                DayToMinute => (U::Day, Some(U::Minute)),
                DayToSecond => (U::Day, Some(U::Second)),
                HourToMinute => (U::Hour, Some(U::Minute)),
                HourToSecond => (U::Hour, Some(U::Second)),
                MinuteToSecond => (U::Minute, Some(U::Second)),
            };
            (
                TypeKind::Interval {
                    start,
                    end: end.map_or(IntervalEnd::Single, IntervalEnd::Through),
                    leading_precision: Precision::Unspecified,
                    fractional_precision: Precision::Unspecified,
                },
                format!("INTERVAL {fields}"),
            )
        }
        DataType::Numeric(info) | DataType::Decimal(info) | DataType::Dec(info) => {
            let (precision, scale, spelling) = match *info {
                ExactNumberInfo::None => (38, 0, "DECIMAL".into()),
                ExactNumberInfo::Precision(p) if (1..=38).contains(&p) => {
                    (p, 0, format!("DECIMAL({p})"))
                }
                ExactNumberInfo::PrecisionAndScale(p, s)
                    if (1..=38).contains(&p) && (0..=p as i64).contains(&s) =>
                {
                    (p, s, format!("DECIMAL({p}, {s})"))
                }
                _ => {
                    return Err(unsupported(
                        "decimal declaration requires precision from 1 to 38 and scale from 0 to precision",
                    ));
                }
            };
            (
                TypeKind::Decimal {
                    precision: precision as u32,
                    scale: scale as u32,
                    explicit_scale: true,
                },
                spelling,
            )
        }
        DataType::TinyIntUnsigned(None) => integer(IntegerWidth::I8, false, "TINYINT UNSIGNED"),
        DataType::SmallIntUnsigned(None) => integer(IntegerWidth::I16, false, "SMALLINT UNSIGNED"),
        DataType::BigIntUnsigned(None) => integer(IntegerWidth::I64, false, "BIGINT UNSIGNED"),
        DataType::Unsigned
        | DataType::UnsignedInteger
        | DataType::IntUnsigned(None)
        | DataType::IntegerUnsigned(None) => integer(IntegerWidth::I32, false, "INTEGER UNSIGNED"),
        DataType::Uuid => (TypeKind::Uuid {}, "UUID".into()),
        DataType::Date => (TypeKind::Date {}, "DATE".into()),
        DataType::Real => (
            TypeKind::Float {
                flavor: FloatFlavor::Real,
            },
            "REAL".into(),
        ),
        DataType::Binary(_) | DataType::Varbinary(_) => {
            let (fixed, width) = match data_type {
                DataType::Binary(width) => (true, *width),
                DataType::Varbinary(None) => (false, None),
                DataType::Varbinary(Some(BinaryLength::IntegerLength { length })) => {
                    (false, Some(*length))
                }
                _ => return Err(unsupported("unsupported binary length")),
            };
            let name = if fixed { "BINARY" } else { "VARBINARY" };
            let length = match width {
                Some(n) => string_precision(n)?,
                None if fixed => Precision::Specified(1),
                None => Precision::Unspecified,
            };
            (
                TypeKind::Binary { fixed, length },
                width.map_or_else(|| name.into(), |n| format!("{name}({n})")),
            )
        }
        DataType::Time(width, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone)
        | DataType::Timestamp(width, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
            let is_time = matches!(data_type, DataType::Time(..));
            let (name, maximum) = if is_time {
                ("TIME", 9)
            } else {
                ("TIMESTAMP", 6)
            };
            let precision = Precision::Specified(width.unwrap_or(maximum).min(maximum) as u32);
            let zone = TimeZone::None;
            let kind = if is_time {
                TypeKind::Time { precision, zone }
            } else {
                TypeKind::Timestamp { precision, zone }
            };
            (
                kind,
                width.map_or_else(|| name.into(), |n| format!("{name}({n})")),
            )
        }
        DataType::Varchar(size)
        | DataType::CharVarying(size)
        | DataType::CharacterVarying(size)
        | DataType::Char(size)
        | DataType::Character(size) => {
            use sqlparser_064::ast::CharacterLength;
            let fixed = matches!(data_type, DataType::Char(_) | DataType::Character(_));
            let name = if fixed { "CHAR" } else { "VARCHAR" };
            let (length, spelling) = match size {
                None => (
                    if fixed {
                        Precision::Specified(1)
                    } else {
                        Precision::Unspecified
                    },
                    name.to_string(),
                ),
                Some(CharacterLength::IntegerLength { length, unit: None }) => {
                    (string_precision(*length)?, format!("{name}({length})"))
                }
                _ => return Err(unsupported("unsupported character length")),
            };
            (
                TypeKind::Character {
                    fixed,
                    length,
                    metadata: CharacterMetadata::implicit(),
                },
                spelling,
            )
        }
        _ => match checked_type(data_type, nullable)?.kind {
            Kind::Boolean => (TypeKind::Boolean {}, "BOOLEAN".into()),
            Kind::Decimal { precision, scale } => (
                TypeKind::Decimal {
                    precision: precision.into(),
                    scale: scale.into(),
                    explicit_scale: true,
                },
                format!("DECIMAL({precision}, {scale})"),
            ),
            Kind::Integer { bits: 8 } => integer(IntegerWidth::I8, true, "TINYINT"),
            Kind::Integer { bits: 16 } => integer(IntegerWidth::I16, true, "SMALLINT"),
            Kind::Integer { bits: 32 } => integer(IntegerWidth::I32, true, "INTEGER"),
            Kind::Integer { bits: 64 } => integer(IntegerWidth::I64, true, "BIGINT"),
            Kind::Double => (
                TypeKind::Float {
                    flavor: FloatFlavor::Double,
                },
                "DOUBLE".into(),
            ),
            _ => {
                return Err(unsupported(
                    "table type outside the direct projection slice",
                ));
            }
        },
    };
    Ok((
        kind,
        TypeSpelling {
            quoted: spelling.clone(),
            diagnostic: spelling,
        },
    ))
}
