//! Bind casts of exact numeric literals and preserve conversions that need runtime evaluation.
use super::{
    ConstantFolding, ConstantOperand, graph,
    literal::Cell,
    source::{DeclarationTokens, SqlDisplay},
    table::{self, TypeSpelling},
    without_parentheses,
};
use crate::{DataType, Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::{DecimalRounding, LiteralValue},
    program::Program,
    source::Origin,
    types::{FloatFlavor, SqlType, TypeKind},
};
use sqlparser_064::ast::{CastKind, Spanned, UnaryOperator};

fn signed_operand(expr: &Expr) -> (&Expr, usize, bool) {
    let (inner, enclosing) = without_parentheses(expr);
    if let Expr::UnaryOp {
        op: UnaryOperator::Minus,
        expr,
    } = inner
    {
        let (operand, parens) = without_parentheses(expr);
        (operand, parens, true)
    } else {
        (inner, enclosing, false)
    }
}

pub(super) fn exact_projection(expr: &Expr) -> Option<(&Expr, &DataType, bool)> {
    let (cast, _, negate) = signed_operand(expr);
    let Expr::Cast {
        kind: CastKind::Cast | CastKind::DoubleColon,
        expr: source,
        data_type: target,
        format: None,
    } = cast
    else {
        return None;
    };
    let exact = matches!(
        target,
        DataType::Numeric(_) | DataType::Decimal(_) | DataType::Dec(_)
    ) || matches!(
        table::null_cast_type(target),
        Ok((TypeKind::Integer { signed: true, .. }, _))
    );
    exact.then_some((source, target, negate))
}

/// Calcite evaluates the reducible expressions of a projection together.
/// Overflow leaves the other expressions in the project unreduced as well.
pub(super) fn overflows(expr: &Expr) -> bool {
    let Some((arg, target, negate)) = exact_projection(expr) else {
        return false;
    };
    let (Ok(cell), Ok((target, _))) = (Cell::parse(arg), table::null_cast_type(target)) else {
        return false;
    };
    cell.value.as_exact_decimal().is_some() && cast_numeric(&cell, &target, negate).is_err()
}

/// RexBuilder converts an exact numeric literal if the value survives the
/// cast unchanged. Relational reduction also evaluates in-range lossy casts.
pub(in crate::program) fn literal_cast(
    program: &mut Program,
    arg: &Expr,
    tokens: &DeclarationTokens<'_>,
    batch: ConstantFolding<'_>,
) -> Result<Option<ConstantOperand>, Failure> {
    let fold = matches!(batch, ConstantFolding::Enabled(_));
    let (_, outer) = without_parentheses(arg);
    let (cast, enclosing, negative) = signed_operand(arg);
    let Expr::Cast {
        kind: kind @ (CastKind::Cast | CastKind::DoubleColon),
        expr: child,
        data_type,
        format: None,
    } = cast
    else {
        return Ok(None);
    };
    let Ok(cell) = Cell::parse(child) else {
        return Ok(None);
    };
    let Some(original) = cell.value.as_exact_decimal() else {
        return Ok(None);
    };
    let (target, spelling) =
        table::located_null_cast_type(program, data_type, || tokens.cast_type_position(child))?;
    if !matches!(
        target,
        TypeKind::Integer { signed: true, .. } | TypeKind::Decimal { .. } | TypeKind::Float { .. }
    ) {
        return Ok(None);
    }
    let postfix = *kind == CastKind::DoubleColon;
    let span = if postfix {
        tokens.parenthesized_span(tokens.postfix_cast_span(child)?, enclosing)?
    } else {
        let keyword =
            tokens.prefix_keyword(child.span(), &[sqlparser_064::keywords::Keyword::CAST])?;
        tokens.call_span(keyword, enclosing)?
    };
    let signed = if negative {
        tokens.parenthesized_span(tokens.include_preceding(span), outer)?
    } else {
        span
    };
    let bare_postfix = postfix && enclosing == 0 && outer == 0;
    let signed = if bare_postfix {
        tokens.include_preceding(signed)
    } else {
        signed
    };
    let cast_span = if bare_postfix { signed } else { span };
    let pos = tokens.coordinates(cast_span)?;
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind: target.clone(),
            nullable: false,
            origin: Origin::Absent {},
        },
    );
    let converted = cast_numeric(&cell, &target, false).ok();
    let exact = converted.as_ref().is_some_and(|value| {
        value
            .as_exact_decimal()
            .and_then(|d| d.at_sql_scale(original.scale as u32, DecimalRounding::Truncate))
            .is_some_and(|rescaled| rescaled == original)
    });
    let reduced = if fold && negative {
        cast_numeric(&cell, &target, true).ok()
    } else {
        converted.filter(|_| exact || fold)
    };
    let fold_sign = negative && fold && reduced.is_some();
    let changed = (!exact || fold_sign) && reduced.is_some();
    let folded = reduced.is_some() && (!negative || fold_sign);
    if reduced.is_none()
        && let ConstantFolding::Enabled(failed) = batch
    {
        failed.set(true);
    }
    let mut root = if let Some(literal) = reduced {
        graph::append_literal(program, ty, literal)
    } else {
        let (child, _) = cell.emit(program, tokens, child)?;
        let pos = ObjectPosition::user(pos);
        let cast = graph::append_calcite_call(
            program,
            "SqlStdOperatorTable.CAST",
            vec![child],
            ty,
            pos.clone(),
        );
        if !negative && matches!(target, TypeKind::Decimal { .. }) {
            graph::append_calcite_call(program, "SqlStdOperatorTable.CAST", vec![cast], ty, pos)
        } else {
            cast
        }
    };
    if negative && !fold_sign {
        let pos = ObjectPosition::user(tokens.coordinates(signed)?);
        let key = if matches!(target, TypeKind::Integer { .. }) {
            "SqlStdOperatorTable.CHECKED_UNARY_MINUS"
        } else {
            "SqlStdOperatorTable.UNARY_MINUS"
        };
        root = graph::append_calcite_call(program, key, vec![root], ty, pos.clone());
        if matches!(target, TypeKind::Decimal { .. }) {
            root = graph::append_calcite_call(
                program,
                "SqlStdOperatorTable.CAST",
                vec![root],
                ty,
                pos,
            );
        }
    }
    let display = cast_display(&spelling, &cell, postfix, negative);
    Ok(Some(ConstantOperand {
        root,
        ty,
        folded,
        reduction_changed: changed,
        display,
    }))
}

pub(super) fn cast_numeric(
    cell: &Cell,
    kind: &TypeKind,
    negate: bool,
) -> Result<LiteralValue, Failure> {
    if matches!(cell.value, LiteralValue::Null {}) {
        return Ok(LiteralValue::Null {});
    }
    let literal = cell
        .value
        .as_exact_decimal()
        .ok_or_else(|| unsupported("expected an exact numeric cast operand"))?;
    let (scale, precision) = match kind {
        TypeKind::Decimal {
            scale, precision, ..
        } => (*scale, *precision),
        TypeKind::Integer { signed: true, .. } => (0, 38),
        TypeKind::Float { flavor } => {
            let (text, _) = literal
                .sql_and_digest()
                .ok_or_else(|| unsupported("invalid numeric literal"))?;
            return match flavor {
                FloatFlavor::Real => text
                    .parse::<f32>()
                    .map(|n| LiteralValue::Float32 { bits: n.to_bits() }),
                FloatFlavor::Double => text
                    .parse::<f64>()
                    .map(|n| LiteralValue::Float64 { bits: n.to_bits() }),
                _ => return Err(unsupported("unsupported floating point cast")),
            }
            .map_err(|_| unsupported("cannot represent numeric literal as floating point"));
        }
        _ => return Err(unsupported("expected a numeric cast")),
    };
    let mut decimal = literal
        .at_sql_scale(scale, DecimalRounding::Truncate)
        .filter(|n| n.coefficient.trim_start_matches('-').len() <= precision as usize)
        .ok_or_else(|| unsupported("rounding operand needs a runtime numeric cast"))?;
    let n = decimal
        .coefficient
        .parse::<i128>()
        .map_err(|_| unsupported("invalid numeric coefficient"))?;
    if let TypeKind::Integer { width, .. } = kind {
        let n = i64::try_from(n)
            .ok()
            .filter(|&n| width.contains_signed(n))
            .ok_or_else(|| unsupported("cast exceeds signed integer width"))?;
        let n = if negate {
            n.checked_neg()
                .filter(|&n| width.contains_signed(n))
                .ok_or_else(|| unsupported("negation exceeds signed integer width"))?
        } else {
            n
        };
        Ok(LiteralValue::Integer {
            value: n.to_string(),
        })
    } else {
        if negate {
            decimal.coefficient = (-n).to_string();
        }
        Ok(LiteralValue::Decimal { value: decimal })
    }
}

pub(super) fn cast_display(
    ty: &TypeSpelling,
    cell: &Cell,
    postfix: bool,
    negative: bool,
) -> SqlDisplay {
    let render = |quoted| {
        let cast = ty.cast(&cell.text.render(quoted), quoted, postfix);
        match (negative, quoted) {
            (false, _) => cast,
            (true, true) => format!("- {cast}"),
            (true, false) => format!("(- {cast})"),
        }
    };
    let mut display = SqlDisplay::atom(render(true));
    display.diagnostic = render(false);
    display
}
