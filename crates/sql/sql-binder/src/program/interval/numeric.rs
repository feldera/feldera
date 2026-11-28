//! Numeric operands in interval constructors.
use super::super::{literal::Cell, without_parentheses};
use super::{MICROS_PER_DAY, MICROS_PER_SECOND, SqlDisplay, qualifier::factor};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{literals::LiteralValue, types::IntervalUnit};
use sqlparser_064::ast::{UnaryOperator, Value};

/// An unquoted operand multiplies a unit interval. Calcite discards the
/// fraction at the storage precision of that unit before applying the offset.
pub(super) fn parse(
    expr: &Expr,
    unit: IntervalUnit,
    qualifier: &str,
) -> Result<(i64, SqlDisplay), Failure> {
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
    let cell = Cell::number(digits, negative)?;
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
    let spell = |operand| format!("(INTERVAL {operand} {qualifier})");
    let display = if unary_minus {
        let mut display = SqlDisplay::atom(spell(format!("- {sql}")));
        display.diagnostic = spell(format!("(- {sql})"));
        display
    } else {
        SqlDisplay::atom(spell(sql.into_owned()))
    };
    Ok((amount, display))
}
