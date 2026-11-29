//! Calcite retains TIME arithmetic as a call and puts the clock first in Rex,
//! including when the interval appeared first in SQL.

use super::{literal_operand, parts};
use crate::{
    DataType, Expr, Failure,
    program::{
        ConstantOperand, graph,
        literal::{Cell, CellText, temporal},
        source::{DeclarationTokens, SqlDisplay},
        table, without_parentheses,
    },
    unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::OperatorObject,
    program::Program,
    types::{Precision, TypeKind},
};
use sqlparser_064::{
    ast::{BinaryOperator, CastKind, Spanned},
    keywords::Keyword,
    tokenizer::Span,
};

struct Clock {
    operand: ConstantOperand,
    span: Span,
    // Calcite starts an unparenthesized expression containing :: at the preceding token.
    bare_postfix: bool,
}

pub(super) fn bind(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
    fold: bool,
) -> Result<Option<ConstantOperand>, Failure> {
    Ok(operand(program, tokens, expr, fold)?.map(|clock| clock.operand))
}

fn operand(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
    fold: bool,
) -> Result<Option<Clock>, Failure> {
    let (inner, enclosing) = without_parentheses(expr);
    let Some(operation) = parts(inner) else {
        return clock_literal(program, tokens, inner, enclosing);
    };
    let Some(clock) = operand(program, tokens, operation.temporal, fold)? else {
        return Ok(None);
    };
    let interval = literal_operand(program, operation.interval, fold)?;
    let interval_span = tokens.parenthesized_span(
        tokens.interval_span(operation.interval)?,
        operation.interval_parentheses,
    )?;
    let span = tokens.parenthesized_span(clock.span.union(&interval_span), enclosing)?;
    let bare_postfix = enclosing == 0 && clock.bare_postfix;
    let position = tokens.coordinates(if bare_postfix {
        tokens.include_preceding(span)
    } else {
        span
    })?;
    let time = clock.operand;
    let types = &program.table.type_table.types;
    let kind = types[time.ty.0 as usize]
        .kind
        .time_interval_result(&types[interval.ty.0 as usize].kind)
        .ok_or_else(|| unsupported("expected local TIME and INTERVAL operands"))?;
    let result = feldera_sql_rel_model::types::SqlType {
        kind,
        ..types[time.ty.0 as usize].clone()
    };
    let ty = graph::insert_type(&mut program.table.type_table, result);
    let key = if *operation.op == BinaryOperator::Minus {
        "SqlStdOperatorTable.MINUS_DATE"
    } else {
        "SqlStdOperatorTable.DATETIME_PLUS"
    };
    let root = graph::append_constant_call(
        program,
        OperatorObject::Builtin {
            registry: crate::frel::CALCITE.into(),
            registry_version: "1".into(),
            key: key.into(),
        },
        vec![time.root, interval.root],
        ty,
        ObjectPosition::user(position),
    );
    let display = if operation.interval_first {
        SqlDisplay::binary(interval.display, operation.op, time.display)?
    } else {
        SqlDisplay::binary(time.display, operation.op, interval.display)?
    };
    Ok(Some(Clock {
        span,
        bare_postfix,
        operand: ConstantOperand {
            root,
            ty,
            folded: false,
            reduction_changed: interval.reduction_changed || time.reduction_changed,
            display,
        },
    }))
}

fn clock_literal(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
    enclosing: usize,
) -> Result<Option<Clock>, Failure> {
    let (cell, span, postfix) = match expr {
        Expr::TypedString(typed) if matches!(typed.data_type, DataType::Time(..)) => {
            let value = typed.value.span();
            let keyword = tokens.prefix_keyword(value, &[Keyword::TIME])?;
            (Cell::parse(expr)?, keyword.union(&value), false)
        }
        Expr::Cast {
            kind: syntax @ (CastKind::Cast | CastKind::DoubleColon),
            expr: child,
            data_type: ty @ DataType::Time(..),
            format: None,
        } => {
            let (kind, target) = table::null_cast_type(ty)?;
            let input = Cell::parse(child)?;
            let LiteralValue::Character { value: text } = &input.value else {
                return Err(unsupported("expected a character literal cast to TIME"));
            };
            let TypeKind::Time {
                precision: Precision::Specified(precision),
                ..
            } = kind
            else {
                return Err(unsupported("expected a local TIME cast"));
            };
            // Rex retains the cast when the input has more written fractional digits.
            let value = temporal::coerce_text(&kind, text)
                .filter(|_| {
                    text.split_once('.')
                        .is_none_or(|(_, digits)| digits.len() <= precision as usize)
                })
                .ok_or_else(|| unsupported("TIME operand requires a runtime cast"))?;
            let postfix = *syntax == CastKind::DoubleColon;
            let span = if postfix {
                tokens.postfix_cast_span(child)?
            } else {
                tokens.call_span(tokens.prefix_keyword(child.span(), &[Keyword::CAST])?, 0)?
            };
            (
                Cell {
                    kind,
                    value,
                    text: CellText::Cast {
                        operand: Box::new(input.text),
                        target,
                        postfix,
                    },
                },
                span,
                postfix,
            )
        }
        _ => return Ok(None),
    };
    let span = tokens.parenthesized_span(span, enclosing)?;
    let display = SqlDisplay::literal(&cell.text);
    let (root, ty) = cell.emit(program, tokens, expr)?;
    Ok(Some(Clock {
        span,
        bare_postfix: postfix && enclosing == 0,
        operand: ConstantOperand {
            root,
            ty,
            folded: true,
            reduction_changed: false,
            display,
        },
    }))
}
