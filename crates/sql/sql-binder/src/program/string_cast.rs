//! Constant character and binary casts and predicates in SELECT projections.

use super::{
    ConstantFolding, ConstantOperand, graph,
    literal::{Cell, CellText},
    source::{DeclarationTokens, SqlDisplay},
    table::null_cast_type,
    without_parentheses,
};
use crate::{Expr, Failure, unsupported};
use feldera_fold_probe::{append_string_part, fit_binary, fit_character, hex_bytes};
use feldera_sql_rel_model::types::MAX_STRING_PRECISION;
use feldera_sql_rel_model::{
    literals::LiteralValue,
    program::Program,
    source::Origin,
    types::{CharacterMetadata, Precision, SqlType, TypeKind},
};
use sqlparser_064::ast::{CastKind, Spanned};

/// A cast which changes a Rex literal also triggers replacement of sibling
/// reducible expressions. Widening VARCHAR without changing its value does not.
struct FoldedString {
    cell: Cell,
    changed: bool,
}

fn cast(expr: &Expr, tokens: &DeclarationTokens) -> Result<Option<FoldedString>, Failure> {
    let (inner, enclosing) = without_parentheses(expr);
    let Expr::Cast {
        kind,
        expr,
        data_type,
        format: None,
    } = inner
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
    let FoldedString { cell, mut changed } = operand(expr, tokens)?;
    if target.has_different_charset(&cell.kind) {
        let wrapped = cell.value.non_bmp_result_type(&cell.sql_type());
        let source_kind = wrapped.as_ref().map_or(&cell.kind, |ty| &ty.kind);
        let message = format!(
            "Cast function cannot convert value of type {} to type {}",
            character_digest(source_kind, &cell.value),
            character_digest(&target, &cell.value),
        );
        let position = if matches!(kind, CastKind::Cast) {
            tokens.cast_position(expr.span(), enclosing)?
        } else {
            tokens.postfix_cast_position(expr, enclosing)?
        };
        return Err(tokens.compilation_error(position, message));
    }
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
                LiteralValue::Integer { value } => value,
                LiteralValue::Boolean { value } => if value { "TRUE" } else { "FALSE" }.into(),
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
                    encoded_bytes(&cell.kind, &value).ok_or_else(|| {
                        unsupported("unsupported character encoding for binary CAST")
                    })?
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

pub(super) fn encoded_bytes(kind: &TypeKind, value: &str) -> Option<Vec<u8>> {
    match kind.charset()? {
        "UTF-8" => Some(value.as_bytes().to_vec()),
        "UTF-16LE" => Some(value.encode_utf16().flat_map(u16::to_le_bytes).collect()),
        _ => None,
    }
}

fn character_digest(kind: &TypeKind, value: &LiteralValue) -> String {
    let TypeKind::Character {
        fixed,
        length,
        metadata,
    } = kind
    else {
        unreachable!("character sets differ only on character operands")
    };
    let name = if *fixed { "CHAR" } else { "VARCHAR" };
    let width = match length {
        Precision::Unspecified => String::new(),
        Precision::Specified(n) => format!("({n})"),
    };
    let charset = metadata.charset().expect("checked character set");
    let nullability = if matches!(value, LiteralValue::Null {}) {
        ""
    } else {
        " NOT NULL"
    };
    format!(r#"{name}{width} CHARACTER SET "{charset}"{nullability}"#)
}

fn operand(expr: &Expr, tokens: &DeclarationTokens) -> Result<FoldedString, Failure> {
    match cast(expr, tokens)? {
        Some(value) => Ok(value),
        None => Ok(FoldedString {
            cell: Cell::with_integer_width_cast(expr)?,
            changed: false,
        }),
    }
}

pub(super) fn literal_operand(expr: &Expr, tokens: &DeclarationTokens) -> Result<Cell, Failure> {
    Ok(operand(expr, tokens)?.cell)
}

pub(super) fn folded(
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
    tokens: &DeclarationTokens,
    batch: ConstantFolding<'_>,
) -> Result<Option<ConstantOperand>, Failure> {
    let fold = matches!(batch, ConstantFolding::Enabled(_));
    let (inner, enclosing) = without_parentheses(expr);
    if let Expr::Cast {
        kind: kind @ (CastKind::Cast | CastKind::DoubleColon),
        expr: operand,
        data_type,
        format: None,
    } = inner
        && let (Ok(input), Ok((target, spelling))) = (
            Cell::with_integer_width_cast(operand),
            null_cast_type(data_type),
        )
    {
        let encodes_text = matches!(
            (&input.kind, &target),
            (TypeKind::Character { .. }, TypeKind::Binary { .. })
        );
        let parses_integer = matches!(input.value, LiteralValue::Character { .. })
            && matches!(target, TypeKind::Integer { signed: true, .. });
        if parses_integer || !fold || (encodes_text && input.needs_non_bmp_wrapper()) {
            let scalar_to_text = matches!(target, TypeKind::Character { .. })
                && matches!(
                    input.value,
                    LiteralValue::Integer { .. } | LiteralValue::Boolean { .. }
                );
            let display = if encodes_text || scalar_to_text || parses_integer {
                let postfix = *kind == CastKind::DoubleColon;
                let mut display = SqlDisplay::literal(&input.text);
                display.pretty = spelling.cast(&display.pretty, true, postfix);
                display.diagnostic = spelling.cast(&display.diagnostic, false, postfix);
                display
            } else {
                if !matches!(
                    (&input.kind, &target),
                    (TypeKind::Character { .. }, TypeKind::Character { .. })
                        | (TypeKind::Binary { .. }, TypeKind::Binary { .. })
                ) {
                    return Ok(None);
                }
                // RexBuilder can widen literals without running the optimizer.
                let Some(FoldedString { cell, changed }) = cast(expr, tokens)? else {
                    return Ok(None);
                };
                let display = SqlDisplay::literal(&cell.text);
                if !changed {
                    return Ok(Some(folded(program, target, cell.value, display, false)));
                }
                display
            };
            if parses_integer
                && !input.needs_non_bmp_wrapper()
                && let ConstantFolding::Enabled(failed) = batch
                && let TypeKind::Integer { width, .. } = target
            {
                if let Some(value) = input.signed_integer(width) {
                    return Ok(Some(folded(program, target, value, display, true)));
                }
                failed.set(true);
            }
            let ty = graph::insert_type(
                &mut program.table.type_table,
                SqlType {
                    kind: target,
                    ..input.sql_type()
                },
            );
            let (arg, _) = input.emit(program, tokens, operand)?;
            let position = if *kind == CastKind::DoubleColon {
                tokens.postfix_cast_position(operand, enclosing)?
            } else {
                tokens.cast_position(tokens.literal_span(operand)?, enclosing)?
            };
            return Ok(Some(ConstantOperand {
                root: graph::append_calcite_call(
                    program,
                    "SqlStdOperatorTable.CAST",
                    vec![arg],
                    ty,
                    feldera_sql_rel_model::expression_objects::ObjectPosition::user(position),
                ),
                ty,
                folded: false,
                reduction_changed: false,
                display,
            }));
        }
    }
    if !fold {
        return Ok(None);
    }
    Ok(cast(expr, tokens)?.map(|FoldedString { cell, changed }| {
        let display = SqlDisplay::literal(&cell.text);
        folded(program, cell.kind, cell.value, display, changed)
    }))
}

pub(super) fn affix(
    program: &mut Program,
    name: &str,
    args: &[&Expr],
    tokens: &DeclarationTokens,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let &[text, pattern] = args else {
        return Err(unsupported(format!("{name} expects two arguments")));
    };
    let (text, pattern) = (
        literal_operand(text, tokens)?,
        literal_operand(pattern, tokens)?,
    );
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

/// Reconstruct the original call when another expression prevents projection folding.
pub(super) fn unreduced_concat(
    program: &mut Program,
    args: &[&Expr],
    position: feldera_sql_rel_model::relation_metadata::Coordinates,
    mut bind: impl FnMut(&mut Program, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    use feldera_sql_rel_model::{expression_objects::ObjectPosition, operators::Concatenation};
    let op = Concatenation::Function;
    let mut operands = Vec::with_capacity(args.len());
    for arg in args {
        let mut value = bind(program, arg)?;
        if matches!(
            program.table.type_table.types[value.ty.0 as usize].kind,
            TypeKind::Null {}
        ) {
            value.ty = graph::insert_type(&mut program.table.type_table, SqlType::varchar(true));
            value.root = graph::append_literal(program, value.ty, LiteralValue::Null {});
        }
        operands.push(value);
    }
    let types = &mut program.table.type_table;
    let args = operands
        .iter()
        .map(|v| &types.types[v.ty.0 as usize])
        .collect::<Vec<_>>();
    let result = op
        .result(&args)
        .ok_or_else(|| unsupported("expected character operands for CONCAT"))?;
    let ty = graph::insert_type(types, result);
    let root = graph::append_calcite_call(
        program,
        op.key(),
        operands.iter().map(|v| v.root).collect(),
        ty,
        ObjectPosition::user(position),
    );
    let render = |pretty| {
        format!(
            "CONCAT({})",
            operands
                .iter()
                .map(|v| if pretty {
                    v.display.pretty.as_str()
                } else {
                    v.display.diagnostic.as_str()
                })
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    Ok(ConstantOperand {
        root,
        ty,
        display: SqlDisplay::scalar(render(true), render(false)),
        folded: false,
        reduction_changed: false,
    })
}

/// CONCAT propagates a null input. CONCAT_WS skips null parts but propagates
/// a null separator. Inferred widths include all declared parts in both cases.
pub(super) fn concat(
    program: &mut Program,
    name: &str,
    args: &[&Expr],
    tokens: &DeclarationTokens,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let separated = name == "CONCAT_WS";
    if !fold || args.len() <= usize::from(separated) {
        return Err(unsupported(format!(
            "{name} requires a reducible argument list"
        )));
    }

    // A combined width above the type system limit or an unknown width yields VARCHAR.
    let mut width = Some(0_u64);
    let mut separator = String::new();
    let mut first_part = true;
    let mut result = Some(String::new());
    let mut pretty = Vec::with_capacity(args.len());
    let mut diagnostic = Vec::with_capacity(args.len());
    for (index, expr) in args.iter().enumerate() {
        let cell = literal_operand(expr, tokens)?;
        if cell.needs_non_bmp_wrapper() {
            return Err(unsupported(format!("{name} requires runtime evaluation")));
        }
        let is_separator = separated && index == 0;
        let length = match cell.kind {
            TypeKind::Character {
                length: Precision::Specified(n),
                ..
            } => Some(u64::from(n)),
            TypeKind::Null {}
            | TypeKind::Character {
                length: Precision::Unspecified,
                ..
            } => None,
            _ => return Err(unsupported(format!("{name} requires character operands"))),
        };
        let occurrences = if is_separator { args.len() - 2 } else { 1 };
        width = width
            .zip(length)
            .and_then(|(total, n)| n.checked_mul(occurrences as u64)?.checked_add(total));
        pretty.push(cell.text.render(true).into_owned());
        diagnostic.push(cell.text.render(false).into_owned());
        match cell.value {
            LiteralValue::Character { value } if is_separator => separator = value,
            LiteralValue::Character { value } => {
                if let Some(text) = &mut result {
                    append_string_part(text, if first_part { "" } else { &separator }, &value)
                        .map_err(|_| {
                            unsupported("concatenation exceeds the string folding budget")
                        })?;
                    first_part = false;
                }
            }
            LiteralValue::Null {} if !separated || is_separator => result = None,
            LiteralValue::Null {} => {}
            _ => return Err(unsupported("expected a string literal in concatenation")),
        }
    }
    let length = width
        .filter(|n| *n <= u64::from(MAX_STRING_PRECISION))
        .map_or(Precision::Unspecified, |n| Precision::Specified(n as u32));
    let kind = TypeKind::Character {
        fixed: false,
        length,
        metadata: CharacterMetadata::implicit(),
    };
    let value = result.map_or(LiteralValue::Null {}, |value| LiteralValue::Character {
        value,
    });
    let mut display = SqlDisplay::atom(format!("{name}({})", pretty.join(", ")));
    display.diagnostic = format!("{name}({})", diagnostic.join(", "));
    Ok(folded(program, kind, value, display, true))
}
