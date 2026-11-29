//! Calcite type names used in SQL diagnostics, relational digests and provenance.
use crate::{
    TypeId, TypeTable, ValidationLimits,
    types::{Cardinality, StructKind, TypeKind},
};
use std::fmt::Write;

/// The same resolved type has different spellings in a plan digest and in SQL.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Spelling {
    Compact,
    /// The operand type in a validator overload diagnostic.
    Signature,
    LiteralDigest,
    CastSql,
    /// SQL type inserted into the validated statement by implicit coercion.
    ValidatedSql {
        quoted: bool,
    },
}

/// Render a resolved type, rejecting unknown references, unsupported kinds and
/// expansions that exceed the graph validation limits.
pub fn format_type(
    types: &TypeTable,
    id: TypeId,
    spelling: Spelling,
) -> Result<String, &'static str> {
    let mut text = String::new();
    write_type(
        types,
        id,
        spelling,
        &mut text,
        &mut ValidationLimits::default().references,
        ValidationLimits::default().depth,
        false,
    )?;
    Ok(text)
}

// A shared type can expand repeatedly when rendered as a tree.
fn write_type(
    types: &TypeTable,
    id: TypeId,
    spelling: Spelling,
    text: &mut String,
    budget: &mut usize,
    depth: usize,
    in_array: bool,
) -> Result<(), &'static str> {
    let child_depth = depth
        .checked_sub(1)
        .ok_or("SQL type exceeds the depth limit")?;
    *budget = budget
        .checked_sub(1)
        .ok_or("expanded SQL type exceeds the reference limit")?;
    let ty = types
        .types
        .get(id.0 as usize)
        .ok_or("invalid SQL type ID")?;
    let child = |id: TypeId, show_sql_null: bool, text: &mut String, budget: &mut usize| {
        write_type(
            types,
            id,
            spelling,
            text,
            budget,
            child_depth,
            in_array || matches!(ty.kind, TypeKind::Array { .. }),
        )?;
        match (spelling, types.types[id.0 as usize].nullable) {
            (Spelling::LiteralDigest, false) => text.push_str(" NOT NULL"),
            (Spelling::CastSql | Spelling::ValidatedSql { .. }, true) if show_sql_null => {
                text.push_str(" NULL")
            }
            _ => {}
        }
        Ok::<(), &'static str>(())
    };
    match &ty.kind {
        TypeKind::Interval {
            start,
            end,
            leading_precision,
            fractional_precision,
        } if !matches!(spelling, Spelling::CastSql | Spelling::ValidatedSql { .. }) => {
            text.push_str("INTERVAL ");
            text.push_str(&start.qualifier_sql(*end, *leading_precision, *fractional_precision));
        }
        TypeKind::Row {
            fields,
            struct_kind,
        } => {
            text.push_str(
                if matches!(
                    spelling,
                    Spelling::CastSql | Spelling::Signature | Spelling::ValidatedSql { .. }
                ) {
                    "ROW("
                } else {
                    match struct_kind {
                        StructKind::FullyQualified => "RecordType(",
                        StructKind::PeekFields => "RecordType:peek(",
                        StructKind::PeekFieldsDefault => "RecordType:peek_default(",
                        StructKind::PeekFieldsNoExpand => "RecordType:peek_no_expand(",
                    }
                },
            );
            for (i, field) in fields.iter().enumerate() {
                if i != 0 {
                    text.push_str(", ");
                }
                if matches!(spelling, Spelling::CastSql | Spelling::ValidatedSql { .. }) {
                    if spelling == (Spelling::ValidatedSql { quoted: false }) {
                        text.push_str(&field.name.name);
                    } else {
                        write!(text, "`{}`", field.name.name.replace('`', "``"))
                            .expect("string write");
                    }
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
            let (open, close) = match spelling {
                Spelling::CastSql | Spelling::ValidatedSql { .. } => ("MAP< ", " >"),
                Spelling::Signature => ("MAP<", ">"),
                _ => ("(", ") MAP"),
            };
            text.push_str(open);
            child(*key, true, text, budget)?;
            text.push_str(", ");
            child(*value, true, text, budget)?;
            text.push_str(close);
        }
        _ => {
            let descriptor = ty.scalar_column_type().ok_or("unsupported SQL type name")?;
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
                    let (precision, scale) = if spelling == Spelling::CastSql && !in_array {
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
                    Spelling::Compact
                    | Spelling::Signature
                    | Spelling::ValidatedSql { quoted: false } => {}
                    Spelling::LiteralDigest => {
                        write!(text, " CHARACTER SET \"{charset}\"").expect("string write")
                    }
                    Spelling::CastSql | Spelling::ValidatedSql { quoted: true } => {
                        write!(text, " CHARACTER SET `{charset}`").expect("string write")
                    }
                }
            }
        }
    }
    Ok(())
}
