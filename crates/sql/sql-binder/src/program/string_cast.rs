//! Constant character and binary casts and predicates in SELECT projections.

use super::{
    ConstantOperand, graph,
    literal::{Cell, CellText},
    source::SqlDisplay,
    table::null_cast_type,
    without_parentheses,
};
use crate::{Expr, Failure, unsupported};
use feldera_fold_probe::{fit_binary, fit_character, hex_bytes};
use feldera_sql_rel_model::{
    literals::LiteralValue,
    program::Program,
    source::Origin,
    types::{Precision, SqlType, TypeKind},
};
use sqlparser_064::ast::CastKind;

/// A cast which changes a Rex literal also triggers replacement of sibling
/// reducible expressions. Widening VARCHAR without changing its value does not.
struct FoldedString {
    cell: Cell,
    changed: bool,
}

fn cast(expr: &Expr) -> Result<Option<FoldedString>, Failure> {
    let Expr::Cast {
        kind,
        expr,
        data_type,
        format: None,
    } = without_parentheses(expr).0
    else {
        return Ok(None);
    };
    if !matches!(kind, CastKind::Cast | CastKind::DoubleColon) {
        return Ok(None);
    }
    let Ok((target, spelling)) = null_cast_type(data_type) else {
        return Ok(None);
    };
    let (fixed, length) = match target {
        TypeKind::Character { fixed, length, .. } | TypeKind::Binary { fixed, length } => {
            (fixed, length)
        }
        _ => return Ok(None),
    };
    let width = match length {
        Precision::Unspecified => None,
        Precision::Specified(n) if i32::try_from(n).is_ok() => Some(n as usize),
        _ => return Err(unsupported("string width exceeds SQL type range")),
    };
    let FoldedString { cell, mut changed } = operand(expr)?;
    if cell.needs_non_bmp_wrapper() {
        return Err(unsupported(
            "supplementary character cast requires a runtime expression",
        ));
    }
    let original_length = match &cell.value {
        LiteralValue::Character { value } => Some(value.len()),
        LiteralValue::Binary { value } => Some(value.len()),
        _ => None,
    };
    let value = match (&target, cell.value) {
        (_, LiteralValue::Null {}) => LiteralValue::Null {},
        (TypeKind::Character { .. }, source) => {
            let text = match source {
                LiteralValue::Character { value } => value,
                LiteralValue::Binary { value } => {
                    changed = true;
                    hex_bytes(&value)
                }
                _ => return Err(unsupported("expected character or binary CAST operand")),
            };
            LiteralValue::Character {
                value: fit_character(text, width, fixed)
                    .map_err(|_| unsupported("character cast exceeds folding budget"))?,
            }
        }
        (TypeKind::Binary { .. }, source) => {
            let bytes = match source {
                LiteralValue::Character { value } => {
                    changed = true;
                    value.into_bytes()
                }
                LiteralValue::Binary { value } => value,
                _ => return Err(unsupported("expected character or binary CAST operand")),
            };
            LiteralValue::Binary {
                value: fit_binary(bytes, width, fixed)
                    .map_err(|_| unsupported("binary cast exceeds folding budget"))?,
            }
        }
        _ => unreachable!("checked string target"),
    };
    changed |= match &value {
        LiteralValue::Character { value } => original_length != Some(value.len()),
        LiteralValue::Binary { value } => original_length != Some(value.len()),
        _ => false,
    };
    Ok(Some(FoldedString {
        changed,
        cell: Cell {
            kind: target,
            value,
            text: CellText::Cast {
                operand: Box::new(cell.text),
                target: spelling,
                postfix: matches!(kind, CastKind::DoubleColon),
            },
        },
    }))
}

fn operand(expr: &Expr) -> Result<FoldedString, Failure> {
    match cast(expr)? {
        Some(value) => Ok(value),
        None => Ok(FoldedString {
            cell: Cell::parse(expr)?,
            changed: false,
        }),
    }
}

fn folded(
    program: &mut Program,
    kind: TypeKind,
    value: LiteralValue,
    display: SqlDisplay,
    reduction_changed: bool,
) -> ConstantOperand {
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            nullable: matches!(value, LiteralValue::Null {}),
            kind,
            origin: Origin::Absent {},
        },
    );
    ConstantOperand {
        root: graph::append_literal(program, ty, value),
        ty,
        display,
        folded: true,
        reduction_changed,
    }
}

pub(super) fn projection(
    program: &mut Program,
    expr: &Expr,
) -> Result<Option<ConstantOperand>, Failure> {
    Ok(cast(expr)?.map(|FoldedString { cell, changed }| {
        let display = SqlDisplay::literal(&cell.text);
        folded(program, cell.kind, cell.value, display, changed)
    }))
}

pub(super) fn affix(
    program: &mut Program,
    name: &str,
    args: &[&Expr],
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let &[text, pattern] = args else {
        return Err(unsupported(format!("{name} expects two arguments")));
    };
    let (text, pattern) = (operand(text)?.cell, operand(pattern)?.cell);
    if !fold || text.needs_non_bmp_wrapper() || pattern.needs_non_bmp_wrapper() {
        return Err(unsupported(format!("{name} requires runtime evaluation")));
    }
    // Calcite accepts two strings of the same family, and infers a bare NULL from its peer.
    let family = |kind: &TypeKind| match kind {
        TypeKind::Null {} => Ok(None),
        TypeKind::Character { .. } => Ok(Some(false)),
        TypeKind::Binary { .. } => Ok(Some(true)),
        _ => Err(unsupported(format!("{name} operand requires coercion"))),
    };
    if family(&text.kind)?
        .zip(family(&pattern.kind)?)
        .is_some_and(|(a, b)| a != b)
    {
        return Err(unsupported(format!(
            "{name} expects two character strings or two binary strings"
        )));
    }
    let bytes = |a: &[u8], b: &[u8]| LiteralValue::Boolean {
        value: if name == "STARTSWITH" {
            a.starts_with(b)
        } else {
            a.ends_with(b)
        },
    };
    let value = match (&text.value, &pattern.value) {
        (LiteralValue::Null {}, _) | (_, LiteralValue::Null {}) => LiteralValue::Null {},
        (LiteralValue::Character { value: a }, LiteralValue::Character { value: b }) => {
            bytes(a.as_bytes(), b.as_bytes())
        }
        (LiteralValue::Binary { value: a }, LiteralValue::Binary { value: b }) => bytes(a, b),
        _ => return Err(unsupported(format!("unsupported {name} operands"))),
    };
    let render = |quoted| {
        format!(
            "{name}({}, {})",
            text.text.render(quoted),
            pattern.text.render(quoted)
        )
    };
    let mut display = SqlDisplay::atom(render(true));
    display.diagnostic = format!("({})", render(false));
    Ok(folded(program, TypeKind::Boolean {}, value, display, true))
}
