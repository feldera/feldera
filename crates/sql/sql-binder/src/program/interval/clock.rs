//! Calcite retains TIME arithmetic as a call and puts the clock first in Rex,
//! including when the interval appeared first in SQL.

use super::{ProjectedInterval, parts};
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
use feldera_sql_rel_model::expression_objects::ObjectPosition;
use feldera_sql_rel_model::{
    TypeId,
    expressions::ExprId,
    literals::LiteralValue,
    program::Program,
    source::Origin,
    types::{Precision, SqlType, TypeKind},
};
use sqlparser_064::{
    ast::{BinaryOperator, CastKind, Spanned},
    keywords::Keyword,
    tokenizer::Span,
};

enum ClockValue {
    Literal(LiteralValue),
    Call(ExprId),
}

impl ClockValue {
    fn emit(self, program: &mut Program, ty: TypeId) -> ExprId {
        match self {
            Self::Literal(value) => graph::append_literal(program, ty, value),
            Self::Call(id) => id,
        }
    }
}

struct Clock {
    value: ClockValue,
    ty: TypeId,
    display: SqlDisplay,
    reduction_changed: bool,
    span: Span,
    // Calcite starts an unparenthesized expression containing :: at the preceding token.
    bare_postfix: bool,
}

pub(super) fn bind(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
) -> Result<Option<ConstantOperand>, Failure> {
    Ok(
        operand(program, tokens, expr, None)?.map(|clock| ConstantOperand {
            folded: matches!(clock.value, ClockValue::Literal(_)),
            root: clock.value.emit(program, clock.ty),
            ty: clock.ty,
            display: clock.display,
            reduction_changed: clock.reduction_changed,
        }),
    )
}

fn operand(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
    postfix_prefix: Option<Span>,
) -> Result<Option<Clock>, Failure> {
    let (inner, enclosing) = without_parentheses(expr);
    let Some(operation) = parts(inner) else {
        return clock_literal(program, tokens, inner, enclosing, postfix_prefix);
    };
    let interval_span = tokens.parenthesized_span(
        tokens.interval_span(operation.interval)?,
        operation.interval_parentheses,
    )?;
    // Calcite starts a bare postfix cast on the right at the token preceding
    // the whole infix expression. Parentheses around the cast delimit it.
    let prefix = operation.interval_first.then_some(interval_span);
    let Some(clock) = operand(program, tokens, operation.temporal, prefix)? else {
        return Ok(None);
    };
    let interval = ProjectedInterval::parse(program, operation.interval)?;
    let folded_product = interval.folded_product();
    let span = tokens.parenthesized_span(clock.span.union(&interval_span), enclosing)?;
    let bare_postfix = enclosing == 0 && clock.bare_postfix;
    let position = tokens.coordinates(if bare_postfix {
        tokens.include_preceding(span)
    } else {
        span
    })?;
    let time = clock;
    let types = &program.table.type_table.types;
    let kind = types[time.ty.0 as usize]
        .kind
        .time_interval_result(&interval.cell.kind)
        .ok_or_else(|| unsupported("expected local TIME and INTERVAL operands"))?;
    let result = SqlType {
        kind,
        ..types[time.ty.0 as usize].clone()
    };
    let ty = graph::insert_type(&mut program.table.type_table, result);
    let key = if *operation.op == BinaryOperator::Minus {
        "SqlStdOperatorTable.MINUS_DATE"
    } else {
        "SqlStdOperatorTable.DATETIME_PLUS"
    };
    let value = match time.value {
        ClockValue::Literal(LiteralValue::Null {})
            if program.context.options.language.optimization_level >= 2 =>
        {
            ClockValue::Literal(LiteralValue::Null {})
        }
        source => {
            let left = source.emit(program, time.ty);
            let (right, _) = interval.emit(program, tokens, interval_span)?;
            ClockValue::Call(graph::append_calcite_call(
                program,
                key,
                vec![left, right],
                ty,
                ObjectPosition::user(position),
            ))
        }
    };
    let display = if operation.interval_first {
        SqlDisplay::binary(interval.display, operation.op, time.display)?
    } else {
        SqlDisplay::binary(time.display, operation.op, interval.display)?
    };
    Ok(Some(Clock {
        span,
        bare_postfix,
        reduction_changed: time.reduction_changed
            || folded_product
            || matches!(value, ClockValue::Literal(_)),
        value,
        ty,
        display,
    }))
}

fn clock_literal(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
    enclosing: usize,
    postfix_prefix: Option<Span>,
) -> Result<Option<Clock>, Failure> {
    match expr {
        Expr::TypedString(typed) if matches!(typed.data_type, DataType::Time(..)) => {
            let value = typed.value.span();
            let keyword = tokens.prefix_keyword(value, &[Keyword::TIME])?;
            let span = tokens.parenthesized_span(keyword.union(&value), enclosing)?;
            let cell = Cell::parse(expr)?;
            let display = SqlDisplay::literal(&cell.text);
            let ty = graph::insert_type(&mut program.table.type_table, cell.sql_type());
            Ok(Some(Clock {
                span,
                bare_postfix: false,
                value: ClockValue::Literal(cell.value),
                ty,
                display,
                reduction_changed: false,
            }))
        }
        Expr::Cast { .. } => text_cast(program, tokens, expr, enclosing, postfix_prefix),
        _ => Ok(None),
    }
}

fn text_cast(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
    enclosing: usize,
    postfix_prefix: Option<Span>,
) -> Result<Option<Clock>, Failure> {
    let Expr::Cast {
        kind: syntax @ (CastKind::Cast | CastKind::DoubleColon),
        expr: child,
        data_type: data_type @ DataType::Time(..),
        format: None,
    } = expr
    else {
        return Ok(None);
    };
    let postfix = *syntax == CastKind::DoubleColon;
    let Ok(input) = Cell::parse(child) else {
        return Ok(None);
    };
    if !matches!(input.kind, TypeKind::Character { .. } | TypeKind::Null {}) {
        return Ok(None);
    }
    let (kind, target) = table::null_cast_type(data_type)?;
    let TypeKind::Time {
        precision: Precision::Specified(precision),
        ..
    } = kind
    else {
        return Err(unsupported("expected a local TIME cast"));
    };
    let value = match &input.value {
        LiteralValue::Null {} => Some(LiteralValue::Null {}),
        LiteralValue::Character { value } => {
            // Rex converts fractional text during binding when its written
            // precision fits. Whole seconds require the relational reducer.
            let trimmed = value.trim_matches(|c| c <= ' ');
            match trimmed.split_once('.') {
                Some((_, digits)) if digits.len() <= precision as usize => {
                    temporal::coerce_text(&kind, trimmed)
                }
                None if program.context.options.language.optimization_level >= 2 => {
                    temporal::coerce_text(&kind, value)
                }
                _ => None,
            }
        }
        _ => return Ok(None),
    };
    let span = if postfix {
        tokens.postfix_cast_span(child)?
    } else {
        tokens.call_span(tokens.prefix_keyword(child.span(), &[Keyword::CAST])?, 0)?
    };
    let span = tokens.parenthesized_span(span, enclosing)?;
    let bare_postfix = postfix && enclosing == 0;
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind,
            nullable: matches!(input.value, LiteralValue::Null {}),
            origin: Origin::Absent {},
        },
    );
    let value = if let Some(value) = value {
        ClockValue::Literal(value)
    } else {
        let (source, _) = input.emit(program, tokens, child)?;
        let position = tokens.coordinates(if bare_postfix {
            tokens.include_preceding(postfix_prefix.map_or(span, |prefix| prefix.union(&span)))
        } else {
            span
        })?;
        ClockValue::Call(graph::append_calcite_call(
            program,
            "SqlStdOperatorTable.CAST",
            vec![source],
            ty,
            ObjectPosition::user(position),
        ))
    };
    let display = SqlDisplay::literal(&CellText::Cast {
        operand: Box::new(input.text),
        target,
        postfix,
    });
    Ok(Some(Clock {
        span,
        bare_postfix,
        value,
        ty,
        display,
        reduction_changed: false,
    }))
}
