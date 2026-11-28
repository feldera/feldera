//! Fold DATE and TIMESTAMP literal arithmetic at the precision of the Rex result.

mod numeric;
mod qualifier;

use super::{ConstantOperand, graph, literal::Cell, source::SqlDisplay, without_parentheses};
use crate::{Expr, Failure, unsupported};
use chrono::{Datelike, Months, NaiveDate};
use feldera_sql_rel_model::{
    literals::LiteralValue,
    program::Program,
    source::Origin,
    types::{Precision, SqlType, TypeKind},
};
use sqlparser_064::ast::{BinaryOperator, Interval};

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

pub(super) fn bind(
    program: &mut Program,
    expr: &Expr,
    fold: bool,
) -> Result<Option<ConstantOperand>, Failure> {
    if !fold || parts(expr).is_none() {
        return Ok(None);
    }
    let (kind, value, display) = evaluate(expr)?;
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind,
            nullable: false,
            origin: Origin::Absent {},
        },
    );
    Ok(Some(ConstantOperand {
        root: graph::append_literal(program, ty, value),
        ty,
        folded: true,
        reduction_changed: true,
        display,
    }))
}

fn quoted(interval: &Interval) -> bool {
    matches!(interval.value.as_ref(), Expr::Value(v) if matches!(v.value, crate::Value::SingleQuotedString(_)))
}

/// The declaration keeps the written interval qualifier. Rex stores months or
/// decimal milliseconds, including the scale produced by unit multiplication.
pub(super) fn catalog_literal(interval: &Interval) -> Result<(Cell, SqlDisplay), Failure> {
    use feldera_sql_rel_model::literals::{ExactDecimal, IntervalStorageUnit};
    let (amount, kind, display) = qualifier::parse(interval)?;
    let (coefficient, scale, unit) = match amount {
        Amount::Months(n) if i32::try_from(n).is_ok() => {
            (i128::from(n), 0, IntervalStorageUnit::Months)
        }
        Amount::Months(_) => {
            return Err(unsupported("year-month interval exceeds the runtime range"));
        }
        Amount::Micros(n) if !quoted(interval) => {
            (i128::from(n), 3, IntervalStorageUnit::Milliseconds)
        }
        Amount::Micros(n) if n % 1000 == 0 => {
            (i128::from(n / 1000), 0, IntervalStorageUnit::Milliseconds)
        }
        Amount::Micros(n) => (i128::from(n) * 1000, 6, IntervalStorageUnit::Milliseconds),
    };
    let cell = Cell {
        kind,
        text: super::literal::CellText::Literal(display.pretty.clone()),
        value: LiteralValue::Interval {
            value: ExactDecimal {
                coefficient: coefficient.to_string(),
                scale,
            },
            unit,
        },
    };
    Ok((cell, display))
}

struct Operation<'a> {
    temporal: &'a Expr,
    interval: &'a Interval,
    op: &'a BinaryOperator,
    interval_first: bool,
}

fn parts(expr: &Expr) -> Option<Operation<'_>> {
    let Expr::BinaryOp { left, op, right } = without_parentheses(expr).0 else {
        return None;
    };
    match (
        without_parentheses(left).0,
        op,
        without_parentheses(right).0,
    ) {
        (temporal, BinaryOperator::Plus | BinaryOperator::Minus, Expr::Interval(interval)) => {
            Some(Operation {
                temporal,
                interval,
                op,
                interval_first: false,
            })
        }
        (Expr::Interval(interval), BinaryOperator::Plus, temporal) => Some(Operation {
            temporal,
            interval,
            op,
            interval_first: true,
        }),
        _ => None,
    }
}

fn evaluate(expr: &Expr) -> Result<(TypeKind, LiteralValue, SqlDisplay), Failure> {
    let Some(Operation {
        temporal,
        interval,
        op,
        interval_first,
    }) = parts(expr)
    else {
        let cell = Cell::parse(expr)?;
        return Ok((cell.kind, cell.value, SqlDisplay::literal(&cell.text)));
    };
    let (kind, value, temporal) = evaluate(temporal)?;
    let (amount, _, mut spelling) = qualifier::parse(interval)?;
    if !quoted(interval) {
        spelling.pretty = format!("({})", spelling.pretty);
        spelling.diagnostic = format!("({})", spelling.diagnostic);
    }
    let display = if interval_first {
        SqlDisplay::binary(spelling, op, temporal)?
    } else {
        SqlDisplay::binary(temporal, op, spelling)?
    };
    let value = amount
        .apply(&kind, value, *op == BinaryOperator::Minus)
        .ok_or_else(|| unsupported("interval result requires a runtime projection"))?;
    Ok((kind, value, display))
}

enum Amount {
    Months(i64),
    Micros(i64),
}

impl Amount {
    fn apply(&self, kind: &TypeKind, value: LiteralValue, subtract: bool) -> Option<LiteralValue> {
        let (day, time) = match value {
            LiteralValue::Date { epoch_days } => (epoch_days, None),
            LiteralValue::Timestamp {
                epoch_days,
                nanoseconds_since_midnight,
            } => (epoch_days, Some(nanoseconds_since_midnight)),
            _ => return None,
        };
        let direction = if subtract { -1 } else { 1 };
        let (day, time) = match *self {
            Self::Months(n) => {
                let n = n.checked_mul(direction)?;
                let months = Months::new(n.unsigned_abs().try_into().ok()?);
                let date = NaiveDate::from_epoch_days(day)?;
                let shifted = if n < 0 {
                    date.checked_sub_months(months)?
                } else {
                    date.checked_add_months(months)?
                };
                (shifted.to_epoch_days(), time)
            }
            Self::Micros(n) => {
                let delta = i128::from(n) * i128::from(direction);
                let (days, time) = if let Some(nanos) = time {
                    let total = i128::from(nanos) + delta * 1000;
                    let day_nanos = i128::from(MICROS_PER_DAY) * 1000;
                    (
                        total.div_euclid(day_nanos),
                        Some(total.rem_euclid(day_nanos) as u64),
                    )
                } else {
                    // DATE discards the fractional day before adding the interval.
                    (delta / i128::from(MICROS_PER_DAY), None)
                };
                ((i128::from(day) + days).try_into().ok()?, time)
            }
        };
        if !(1..=9999).contains(&NaiveDate::from_epoch_days(day)?.year()) {
            return None;
        }
        match (time, kind) {
            (None, TypeKind::Date {}) => Some(LiteralValue::Date { epoch_days: day }),
            (
                Some(nanos),
                TypeKind::Timestamp {
                    precision: Precision::Specified(p),
                    ..
                },
            ) if *p <= 9 && nanos.is_multiple_of(10_u64.pow(9 - *p)) => {
                Some(LiteralValue::Timestamp {
                    epoch_days: day,
                    nanoseconds_since_midnight: nanos,
                })
            }
            _ => None,
        }
    }
}
