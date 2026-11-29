//! Compact Calcite type names in LogicalValues digests. Record kinds and
//! precision are observable even when the collection has no rows.
use crate::Error;
use feldera_sql_rel_model::{
    types::{Cardinality, StructKind, TypeKind},
    TypeId, TypeTable, ValidationLimits,
};
use std::fmt::Write;

pub(crate) fn render(types: &TypeTable, id: TypeId) -> Result<String, Error> {
    format_type(types, id, Spelling::Compact)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Spelling {
    Compact,
    LiteralDigest,
    CastSql,
}

pub(crate) fn format_type(
    types: &TypeTable,
    id: TypeId,
    spelling: Spelling,
) -> Result<String, Error> {
    let mut text = String::new();
    write_type(
        types,
        id,
        spelling,
        &mut text,
        &mut ValidationLimits::default().references,
    )?;
    Ok(text)
}

// The bound program has already passed depth and cycle validation. A shared
// type can still expand multiple times when rendered as a tree.
fn write_type(
    types: &TypeTable,
    id: TypeId,
    spelling: Spelling,
    text: &mut String,
    budget: &mut usize,
) -> Result<(), Error> {
    *budget = budget
        .checked_sub(1)
        .ok_or_else(|| Error("expanded VALUES row type exceeds the reference limit".into()))?;
    let ty = &types.types[id.0 as usize];
    let child = |id: TypeId, show_sql_null: bool, text: &mut String, budget: &mut usize| {
        write_type(types, id, spelling, text, budget)?;
        match (spelling, types.types[id.0 as usize].nullable) {
            (Spelling::LiteralDigest, false) => text.push_str(" NOT NULL"),
            (Spelling::CastSql, true) if show_sql_null => text.push_str(" NULL"),
            _ => {}
        }
        Ok::<(), Error>(())
    };
    match &ty.kind {
        TypeKind::Interval {
            start,
            end,
            leading_precision,
            fractional_precision,
        } if spelling != Spelling::CastSql => {
            text.push_str("INTERVAL ");
            text.push_str(&start.qualifier_sql(*end, *leading_precision, *fractional_precision));
        }
        TypeKind::Row {
            fields,
            struct_kind,
        } => {
            text.push_str(if spelling == Spelling::CastSql {
                "ROW("
            } else {
                match struct_kind {
                    StructKind::FullyQualified => "RecordType(",
                    StructKind::PeekFields => "RecordType:peek(",
                    StructKind::PeekFieldsDefault => "RecordType:peek_default(",
                    StructKind::PeekFieldsNoExpand => "RecordType:peek_no_expand(",
                }
            });
            for (i, field) in fields.iter().enumerate() {
                if i != 0 {
                    text.push_str(", ");
                }
                if spelling == Spelling::CastSql {
                    text.push_str(&crate::projection::quote(&field.name.name));
                    text.push(' ');
                    child(field.ty, true, text, budget)?;
                } else {
                    child(field.ty, false, text, budget)?;
                    text.push(' ');
                    text.push_str(&field.name.name);
                }
            }
            text.push(')');
        }
        TypeKind::Array {
            element,
            cardinality: Cardinality::Unbounded,
        } => {
            child(*element, false, text, budget)?;
            text.push_str(" ARRAY");
        }
        TypeKind::Map { key, value } => {
            let sql = spelling == Spelling::CastSql;
            text.push_str(if sql { "MAP< " } else { "(" });
            child(*key, true, text, budget)?;
            text.push_str(", ");
            child(*value, true, text, budget)?;
            text.push_str(if sql { " >" } else { ") MAP" });
        }
        _ => {
            let descriptor = ty
                .scalar_column_type()
                .ok_or_else(|| Error("unsupported VALUES column type".into()))?;
            let name = descriptor["type"]
                .as_str()
                .expect("scalar descriptor has a SQL type");
            if matches!(ty.kind, TypeKind::Integer { signed: false, .. }) {
                text.push_str(name.strip_prefix('U').expect("unsigned SQL type"));
                text.push_str(" UNSIGNED");
            } else {
                text.push_str(name);
            }
            if let Some(precision) = descriptor["precision"].as_u64() {
                if matches!(ty.kind, TypeKind::Interval { .. }) {
                    let scale = descriptor["scale"]
                        .as_u64()
                        .expect("day-time interval scale");
                    write!(text, "({precision}, {scale})").expect("string write");
                } else if let TypeKind::Decimal {
                    explicit_scale: true,
                    scale,
                    ..
                } = ty.kind
                {
                    // Calcite's SQL dialect caps DECIMAL casts in the rendered query plan.
                    let (precision, scale) = if spelling == Spelling::CastSql {
                        (precision.min(19), scale.min(19))
                    } else {
                        (precision, scale)
                    };
                    write!(text, "({precision}, {scale})").expect("string write");
                } else {
                    write!(text, "({precision})").expect("string write");
                }
            }
            if let Some(charset) = ty.kind.charset() {
                match spelling {
                    Spelling::Compact => {}
                    Spelling::LiteralDigest => {
                        write!(text, " CHARACTER SET \"{charset}\"").expect("string write")
                    }
                    Spelling::CastSql => {
                        write!(text, " CHARACTER SET `{charset}`").expect("string write")
                    }
                }
            }
        }
    }
    Ok(())
}
