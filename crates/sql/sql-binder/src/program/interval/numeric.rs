//! Numeric operands in interval constructors.
use super::super::{graph, literal::Cell, source::DeclarationTokens, without_parentheses};
use super::{MICROS_PER_DAY, MICROS_PER_SECOND, SqlDisplay, qualifier::factor};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId,
    expression_objects::ObjectPosition,
    expressions::ExprId,
    literals::{ExactDecimal, IntervalStorageUnit, LiteralValue},
    program::Program,
    relation_metadata::Coordinates,
    types::{IntervalUnit, TypeKind},
};
use sqlparser_064::ast::{Interval, UnaryOperator, Value};

/// An unquoted operand multiplies a unit interval. Calcite discards the
/// fraction at the storage precision of that unit before applying the offset.
pub(super) fn parse(
    expr: &Expr,
    unit: IntervalUnit,
    qualifier: &str,
) -> Result<(i64, SqlDisplay), Failure> {
    let (cell, _, unary_minus) = magnitude(expr)?;
    let sql = cell.text.render(false);
    let (coefficient, scale) = match cell.value {
        LiteralValue::Integer { value } => (value, 0),
        LiteralValue::Decimal { value } => (value.coefficient, value.scale),
        _ => return Err(unsupported("expected an exact numeric interval operand")),
    };
    let coefficient = coefficient
        .parse::<i128>()
        .map_err(|_| unsupported("interval number too large"))?;
    let coefficient = if unary_minus {
        -coefficient
    } else {
        coefficient
    };
    let divisor = 10_i128.pow(scale as u32);
    use IntervalUnit::*;
    let (multiplier, storage) = match unit {
        Quarter => (3, 1),
        Week => (7, MICROS_PER_DAY),
        Second => (MICROS_PER_SECOND, 1),
        _ => (1, factor(unit)),
    };
    let amount = coefficient
        .checked_mul(i128::from(multiplier))
        .map(|n| n / divisor)
        .and_then(|n| n.checked_mul(i128::from(storage)))
        .and_then(|n| i64::try_from(n).ok())
        .ok_or_else(|| unsupported("numeric interval exceeds storage range"))?;
    let spell = |operand| format!("INTERVAL {operand} {qualifier}");
    let display = if unary_minus {
        let mut display = SqlDisplay::atom(spell(format!("- {sql}")));
        display.diagnostic = spell(format!("(- {sql})"));
        display
    } else {
        SqlDisplay::atom(spell(sql.into_owned()))
    };
    Ok((amount, display))
}

fn magnitude(expr: &Expr) -> Result<(Cell, &Expr, bool), Failure> {
    let (operand, unary_minus) = match expr {
        Expr::UnaryOp {
            op: op @ (UnaryOperator::Plus | UnaryOperator::Minus),
            expr,
        } => (expr.as_ref(), *op == UnaryOperator::Minus),
        _ => (expr, false),
    };
    let operand = without_parentheses(operand).0;
    let (literal, negative) = match operand {
        Expr::UnaryOp {
            op: op @ (UnaryOperator::Minus | UnaryOperator::Plus),
            expr,
        } => (expr.as_ref(), *op == UnaryOperator::Minus),
        expr => (expr, false),
    };
    let Expr::Value(value) = literal else {
        return Err(unsupported("expected an exact numeric interval operand"));
    };
    let Value::Number(digits, false) = &value.value else {
        return Err(unsupported("expected an exact numeric interval operand"));
    };
    Ok((Cell::number(digits, negative)?, literal, unary_minus))
}

pub(in crate::program) fn fits_storage(cell: &Cell) -> bool {
    match &cell.value {
        LiteralValue::Interval {
            value,
            unit: IntervalStorageUnit::Months,
        } => value.coefficient.parse::<i32>().is_ok(),
        _ => true,
    }
}

/// The reducer represents the sign separately from the unsigned month magnitude.
/// A magnitude above i32::MAX must remain a runtime product, even for i32::MIN.
pub(in crate::program) fn folds(program: &Program, cell: &Cell) -> bool {
    program.context.options.language.optimization_level >= 2
        && match &cell.value {
            LiteralValue::Interval {
                value,
                unit: IntervalStorageUnit::Months,
            } => value
                .coefficient
                .trim_start_matches('-')
                .parse::<i32>()
                .is_ok(),
            _ => true,
        }
}

/// SQL-to-Rel expands an unquoted magnitude into a number times a unit interval.
pub(in crate::program) fn constructor(
    program: &mut Program,
    interval: &Interval,
    ty: TypeId,
    tokens: &DeclarationTokens<'_>,
    position: Coordinates,
) -> Result<ExprId, Failure> {
    let TypeKind::Interval { start, .. } = program.table.type_table.types[ty.0 as usize].kind
    else {
        return Err(unsupported(
            "expected an interval result for a numeric constructor",
        ));
    };
    let (mut cell, literal, negate) = magnitude(&interval.value)?;
    let decimal = matches!(cell.kind, TypeKind::Decimal { .. });
    // The optimizer can reduce unary minus even when the interval product
    // cannot be represented. The magnitude keeps its validated SQL type.
    let reduce_sign = negate && program.context.options.language.optimization_level >= 2;
    if reduce_sign {
        let coefficient = match &mut cell.value {
            LiteralValue::Integer { value } => value,
            LiteralValue::Decimal { value } => &mut value.coefficient,
            _ => return Err(unsupported("expected an exact numeric interval magnitude")),
        };
        let number = coefficient
            .parse::<i128>()
            .map_err(|_| unsupported("interval magnitude exceeds DECIMAL precision"))?;
        *coefficient = (-number).to_string();
    }
    let (mut number, number_type) = cell.emit(program, tokens, literal)?;
    if negate && !reduce_sign {
        let position = ObjectPosition::user(tokens.literal_position(literal)?);
        let key = if decimal {
            "SqlStdOperatorTable.UNARY_MINUS"
        } else {
            "SqlStdOperatorTable.CHECKED_UNARY_MINUS"
        };
        number =
            graph::append_calcite_call(program, key, vec![number], number_type, position.clone());
        if decimal {
            number = graph::append_calcite_call(
                program,
                "SqlStdOperatorTable.CAST",
                vec![number],
                number_type,
                position,
            );
        }
    }
    let (count, unit) = if start.is_year_month() {
        (factor(start), IntervalStorageUnit::Months)
    } else {
        (factor(start) / 1000, IntervalStorageUnit::Milliseconds)
    };
    let unit = graph::append_literal(
        program,
        ty,
        LiteralValue::Interval {
            value: ExactDecimal {
                coefficient: count.to_string(),
                scale: 0,
            },
            unit,
        },
    );
    Ok(graph::append_calcite_call(
        program,
        "SqlStdOperatorTable.CHECKED_MULTIPLY",
        vec![number, unit],
        ty,
        ObjectPosition::user(position),
    ))
}
