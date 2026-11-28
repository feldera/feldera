//! Decode the fields of a SQL interval using its leading and trailing units.

use super::{Amount, MICROS_PER_DAY, MICROS_PER_SECOND, SqlDisplay};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::types::IntervalUnit;
use sqlparser_064::ast::{DateTimeField, Interval, Value};
use std::fmt::Write;

pub(super) fn parse(interval: &Interval) -> Result<(Amount, SqlDisplay), Failure> {
    let start = interval
        .leading_field
        .as_ref()
        .and_then(unit)
        .ok_or_else(|| unsupported("expected an interval unit"))?;
    let end = match &interval.last_field {
        Some(field) => {
            Some(unit(field).ok_or_else(|| unsupported("unexpected trailing interval unit"))?)
        }
        None => None,
    };
    let fields = fields(start, end).ok_or_else(|| unsupported("invalid interval unit range"))?;
    let leading = interval.leading_precision.unwrap_or(10);
    let fractional = interval.fractional_seconds_precision.unwrap_or(6);
    if !(1..=10).contains(&leading) || fractional > 9 {
        return Err(unsupported("invalid interval precision"));
    }
    let qualifier = spelling(interval, start, end);
    let (signed, display) = match interval.value.as_ref() {
        Expr::Value(value) if let Value::SingleQuotedString(original) = &value.value => {
            let text = original.trim_matches(|c: char| c <= ' ');
            let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
            let magnitude = magnitude(unsigned, fields, leading, fractional)
                .ok_or_else(|| unsupported("invalid interval value or precision"))?;
            let signed = if text.starts_with('-') {
                -magnitude
            } else {
                magnitude
            };
            (
                signed,
                SqlDisplay::atom(format!("INTERVAL '{original}' {qualifier}")),
            )
        }
        operand if end.is_none() => super::numeric::parse(operand, start, &qualifier)?,
        _ => return Err(unsupported("a compound interval requires a quoted literal")),
    };
    let amount = match start {
        IntervalUnit::Year | IntervalUnit::Quarter | IntervalUnit::Month => Amount::Months(signed),
        _ => Amount::Micros(signed),
    };
    Ok((amount, display))
}

fn spelling(interval: &Interval, start: IntervalUnit, end: Option<IntervalUnit>) -> String {
    let mut sql = name(start).to_owned();
    if let Some(p) = interval.leading_precision {
        match (end, interval.fractional_seconds_precision) {
            (None, Some(f)) => write!(sql, "({p}, {f})"),
            _ => write!(sql, "({p})"),
        }
        .expect("writing to a String");
    }
    if let Some(end) = end {
        write!(sql, " TO {}", name(end)).expect("writing to a String");
        if let Some(f) = interval.fractional_seconds_precision {
            write!(sql, "({f})").expect("writing to a String");
        }
    }
    sql
}

fn unit(field: &DateTimeField) -> Option<IntervalUnit> {
    use DateTimeField::*;
    Some(match field {
        Year | Years => IntervalUnit::Year,
        Quarter => IntervalUnit::Quarter,
        Month | Months => IntervalUnit::Month,
        Week(None) | Weeks => IntervalUnit::Week,
        Day | Days => IntervalUnit::Day,
        Hour | Hours => IntervalUnit::Hour,
        Minute | Minutes => IntervalUnit::Minute,
        Second | Seconds => IntervalUnit::Second,
        _ => return None,
    })
}

fn name(unit: IntervalUnit) -> &'static str {
    use IntervalUnit::*;
    match unit {
        Year => "YEAR",
        Quarter => "QUARTER",
        Month => "MONTH",
        Week => "WEEK",
        Day => "DAY",
        Hour => "HOUR",
        Minute => "MINUTE",
        Second => "SECOND",
    }
}

fn fields(start: IntervalUnit, end: Option<IntervalUnit>) -> Option<&'static [IntervalUnit]> {
    use IntervalUnit::*;
    let family: &[_] = match start {
        Year | Month => &[Year, Month],
        Quarter => &[Quarter],
        Week => &[Week],
        Day | Hour | Minute | Second => &[Day, Hour, Minute, Second],
    };
    let first = family.iter().position(|u| *u == start)?;
    let last = match end {
        Some(end) => first + 1 + family.get(first + 1..)?.iter().position(|u| *u == end)?,
        None => first,
    };
    family.get(first..=last)
}

/// Year-month fields accumulate months. Day-time fields accumulate microseconds.
/// Only the leading field can use more than two digits. Its precision counts
/// significant digits, while subordinate fields also have a lexical width limit.
fn magnitude(text: &str, fields: &[IntervalUnit], leading: u64, fractional: u64) -> Option<i64> {
    use IntervalUnit::*;
    let mut remaining = text;
    let mut sum = 0_i64;
    for (i, &unit) in fields.iter().enumerate() {
        let field;
        (field, remaining) = if i + 1 == fields.len() {
            (remaining, "")
        } else {
            remaining.split_once(match unit {
                Year => '-',
                Day => ' ',
                _ => ':',
            })?
        };
        let (number, fraction) = if unit == Second {
            field.split_once('.').unwrap_or((field, ""))
        } else {
            (field, "")
        };
        if number.is_empty() || !number.bytes().all(|c| c.is_ascii_digit()) {
            return None;
        }
        let n = number.parse::<i32>().ok()?;
        if i == 0 {
            if number.trim_start_matches('0').len() as u64 > leading {
                return None;
            }
        } else {
            let limit = match unit {
                Month => 12,
                Hour => 24,
                Minute | Second => 60,
                _ => return None,
            };
            if number.len() > 2 || n >= limit {
                return None;
            }
        }
        sum = sum.checked_add(i64::from(n).checked_mul(factor(unit))?)?;
        if !fraction.is_empty() {
            if fraction.len() as u64 > fractional || !fraction.bytes().all(|c| c.is_ascii_digit()) {
                return None;
            }
            // The reference executor retains calls needing sub-microsecond arithmetic.
            let digits = fraction.trim_end_matches('0');
            if digits.len() > 6 {
                return None;
            }
            let micros = digits
                .bytes()
                .fold(0_i64, |n, c| n * 10 + i64::from(c - b'0'))
                * 10_i64.pow(6 - digits.len() as u32);
            sum = sum.checked_add(micros)?;
        }
    }
    Some(sum)
}

pub(super) fn factor(unit: IntervalUnit) -> i64 {
    use IntervalUnit::*;
    match unit {
        Year => 12,
        Quarter => 3,
        Month => 1,
        Week => 7 * MICROS_PER_DAY,
        Day => MICROS_PER_DAY,
        Hour => 3600 * MICROS_PER_SECOND,
        Minute => 60 * MICROS_PER_SECOND,
        Second => MICROS_PER_SECOND,
    }
}
