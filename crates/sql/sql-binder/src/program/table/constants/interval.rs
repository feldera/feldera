//! Reduce literal interval products in the runtime's storage units. A cast back
//! to the SQL qualifier discards any fraction of the trailing field.
use super::{ProjectValue, TableOperand};
use feldera_sql_rel_model::{
    TypeTable,
    literals::{DecimalRounding, ExactDecimal, IntervalStorageUnit, LiteralValue},
    types::{IntervalEnd, IntervalUnit, TypeKind},
};

fn literal(arg: &TableOperand) -> Option<&LiteralValue> {
    let TableOperand::Computed(expr) = arg else {
        return None;
    };
    match expr.as_ref() {
        ProjectValue::Literal { value, .. } => Some(value),
        _ => None,
    }
}

fn scaled_amount(types: &TypeTable, magnitude: &TableOperand, amount: i128) -> Option<i128> {
    if let TableOperand::Integer { value, .. } = magnitude {
        return amount.checked_mul(i128::from(*value));
    }
    if let TableOperand::Computed(call) = magnitude
        && let ProjectValue::Call {
            key: "SqlStdOperatorTable.CAST",
            arguments,
            ty,
            ..
        } = call.as_ref()
        && let [arg] = arguments.as_slice()
        && let TypeKind::Integer {
            width,
            signed: true,
        } = types.types[ty.0 as usize].kind
    {
        let decimal = literal(arg)?
            .as_exact_decimal()?
            .at_sql_scale(0, DecimalRounding::Truncate)?;
        let count = decimal
            .coefficient
            .parse::<i64>()
            .ok()
            .filter(|n| width.contains_signed(*n))?;
        return amount.checked_mul(i128::from(count));
    }
    let number = literal(magnitude)?;
    if let Some(exact) = number.as_exact_decimal() {
        return amount
            .checked_mul(exact.coefficient.parse().ok()?)?
            .checked_div(10_i128.checked_pow(exact.scale.try_into().ok()?)?);
    }
    let factor = match number {
        LiteralValue::Float32 { bits } => f64::from(f32::from_bits(*bits)),
        LiteralValue::Float64 { bits } => f64::from_bits(*bits),
        _ => return None,
    };
    // Keep the call when conversion to double would lose integer precision.
    let exact_limit = 1_i128 << 53;
    let product = amount as f64 * factor;
    (amount.unsigned_abs() <= exact_limit as u128 && product.abs() <= exact_limit as f64)
        .then(|| product.trunc() as i128)
}

pub(super) fn product(types: &TypeTable, value: &ProjectValue) -> Option<ProjectValue> {
    let ProjectValue::Call {
        key: "SqlStdOperatorTable.CHECKED_MULTIPLY",
        arguments,
        ty,
        ..
    } = value
    else {
        return None;
    };
    let [left, right] = arguments.as_slice() else {
        return None;
    };
    let TypeKind::Interval { start, end, .. } = types.types[ty.0 as usize].kind else {
        return None;
    };
    let (interval, magnitude) = if matches!(literal(left), Some(LiteralValue::Interval { .. })) {
        (left, right)
    } else {
        (right, left)
    };
    let LiteralValue::Interval { value, unit } = literal(interval)? else {
        return None;
    };
    let scale = match unit {
        IntervalStorageUnit::Months => 0,
        IntervalStorageUnit::Milliseconds => 3,
    };
    let amount = value
        .at_sql_scale(scale, DecimalRounding::Truncate)?
        .coefficient
        .parse()
        .ok()?;
    let product = scaled_amount(types, magnitude, amount)?;
    let last = match end {
        IntervalEnd::Single => start,
        IntervalEnd::Through(end) => end,
    };
    let quantum = match last {
        IntervalUnit::Year => 12,
        IntervalUnit::Month
        | IntervalUnit::Quarter
        | IntervalUnit::Second
        | IntervalUnit::Millisecond
        | IntervalUnit::Microsecond => 1,
        IntervalUnit::Week | IntervalUnit::Day => 86_400_000_000,
        IntervalUnit::Hour => 3_600_000_000,
        IntervalUnit::Minute => 60_000_000,
    };
    let result = product / quantum * quantum;
    match unit {
        IntervalStorageUnit::Months => {
            i32::try_from(result).ok()?;
        }
        IntervalStorageUnit::Milliseconds => {
            i64::try_from(result).ok()?;
        }
    }
    Some(ProjectValue::Literal {
        ty: *ty,
        value: LiteralValue::Interval {
            unit: *unit,
            value: ExactDecimal {
                coefficient: result.to_string(),
                scale: scale as i32,
            },
        },
    })
}
