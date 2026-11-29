//! Literal numeric operands shared by retained and folded rounding calls.
use super::{Cell, ConstantOperand, DeclarationTokens, SqlDisplay, builtin, graph, null_cast_type};
use crate::{Expr, Failure, program::table::TypeSpelling, unsupported};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::{DecimalRounding, LiteralValue},
    program::Program,
    source::Origin,
    types::{FloatFlavor, SqlType, TypeKind},
};
use sqlparser_064::ast::{CastKind, Spanned, UnaryOperator};

/// Rex converts exact numeric casts to literals when the value fits without
/// rounding. Floating casts and lossy conversions keep the original operand.
pub(in crate::program) fn literal_cast(
    program: &mut Program,
    arg: &Expr,
    tokens: &DeclarationTokens<'_>,
) -> Result<Option<ConstantOperand>, Failure> {
    let (expr, outer) = crate::program::without_parentheses(arg);
    let (cast, enclosing, negative) = if let Expr::UnaryOp {
        op: UnaryOperator::Minus,
        expr,
    } = expr
    {
        let (child, parens) = crate::program::without_parentheses(expr);
        (child, parens, true)
    } else {
        (expr, outer, false)
    };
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
    let (target, spelling) = null_cast_type(data_type)?;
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
    let exact = converted.filter(|value| {
        value
            .as_exact_decimal()
            .and_then(|d| d.at_sql_scale(original.scale as u32, DecimalRounding::Truncate))
            .is_some_and(|rescaled| rescaled == original)
    });
    let folded = exact.is_some() && !negative;
    let mut root = if let Some(literal) = exact {
        graph::append_literal(program, ty, literal)
    } else {
        let (child, _) = cell.emit(program, tokens, child)?;
        let pos = ObjectPosition::user(pos);
        let cast =
            graph::append_constant_call(program, builtin("CAST"), vec![child], ty, pos.clone());
        if matches!(target, TypeKind::Decimal { .. }) {
            graph::append_constant_call(program, builtin("CAST"), vec![cast], ty, pos)
        } else {
            cast
        }
    };
    if negative {
        let pos = ObjectPosition::user(tokens.coordinates(signed)?);
        let name = if matches!(target, TypeKind::Integer { .. }) {
            "CHECKED_UNARY_MINUS"
        } else {
            "UNARY_MINUS"
        };
        root = graph::append_constant_call(program, builtin(name), vec![root], ty, pos.clone());
        if matches!(target, TypeKind::Decimal { .. }) {
            root = graph::append_constant_call(program, builtin("CAST"), vec![root], ty, pos);
        }
    }
    let display = cast_display(&spelling, &cell, postfix, negative);
    Ok(Some(ConstantOperand {
        root,
        ty,
        folded,
        reduction_changed: false,
        display,
    }))
}

pub(super) struct Operand {
    pub(super) kind: TypeKind,
    pub(super) value: LiteralValue,
    pub(super) display: SqlDisplay,
    pub(super) negate_float: bool,
}

impl Operand {
    pub(super) fn parse(
        program: &mut Program,
        tokens: &DeclarationTokens<'_>,
        expr: &Expr,
    ) -> Result<Self, Failure> {
        if let Ok(cell) = Cell::parse_projection(program, tokens, expr) {
            return Ok(Self {
                display: SqlDisplay::literal(&cell.text),
                negate_float: false,
                kind: cell.kind,
                value: cell.value,
            });
        }
        let (expr, _) = crate::program::without_parentheses(expr);
        let (expr, negate) = match expr {
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => (crate::program::without_parentheses(expr).0, true),
            _ => (expr, false),
        };
        let Expr::Cast {
            kind: cast @ (CastKind::Cast | CastKind::DoubleColon),
            expr,
            data_type,
            format: None,
        } = expr
        else {
            return Err(unsupported("expected a literal numeric rounding operand"));
        };
        let (kind, ty) = null_cast_type(data_type)?;
        let cell = Cell::parse(expr)?;
        let value = cast_numeric(&cell, &kind, negate)?;
        let display = cast_display(&ty, &cell, *cast == CastKind::DoubleColon, negate);
        Ok(Self {
            negate_float: negate && matches!(kind, TypeKind::Float { .. }),
            kind,
            value,
            display,
        })
    }
}

fn cast_numeric(cell: &Cell, kind: &TypeKind, negate: bool) -> Result<LiteralValue, Failure> {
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

fn cast_display(ty: &TypeSpelling, cell: &Cell, postfix: bool, negative: bool) -> SqlDisplay {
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
