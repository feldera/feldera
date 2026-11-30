//! Convert a Rex interval to its schema SQL and its DBSP months or microseconds.

use super::{range, Error, Ids};
use feldera_sql_rel_model::{
    literals::{ExactDecimal, IntervalStorageUnit},
    types::{IntervalEnd, IntervalUnit, TypeKind},
};
use serde_json::Value;
use std::fmt::Write;

pub(crate) struct IntervalLiteral {
    pub(crate) sql: String,
    pub(crate) digest: String,
    class: &'static str,
    code: &'static str,
    units: String,
    pub(super) payload: i64,
}

impl IntervalLiteral {
    pub(crate) fn resolve(
        kind: &TypeKind,
        value: &ExactDecimal,
        unit: IntervalStorageUnit,
    ) -> Result<Self, Error> {
        let TypeKind::Interval {
            start,
            end,
            leading_precision,
            fractional_precision,
        } = *kind
        else {
            return Err(Error("interval literal requires an interval type".into()));
        };
        // The Java writer's integral quotients preserve the BigDecimal scale.
        // Rust-bound intervals have scale 0, 3 or 6 in their storage unit.
        let scale = u32::try_from(value.scale)
            .ok()
            .filter(|s| *s <= 6)
            .ok_or_else(|| Error("unsupported interval storage precision".into()))?;
        let denominator = 10_i128.pow(scale);
        let count = value
            .coefficient
            .parse::<i128>()
            .map_err(|_| Error("interval exceeds the storage range".into()))?;
        let qualifier = start.qualifier_sql(end, leading_precision, fractional_precision);
        let end = match end {
            IntervalEnd::Single => None,
            IntervalEnd::Through(end) => Some(end),
        };
        let fields = start
            .fields_through(end)
            .ok_or_else(|| Error("invalid interval qualifier".into()))?;
        let (class, code, payload) = match unit {
            IntervalStorageUnit::Months => (
                "Long",
                "INTERVAL_LONG",
                i32::try_from(count / denominator).ok().map(i64::from),
            ),
            IntervalStorageUnit::Milliseconds => (
                "Short",
                "INTERVAL_SHORT",
                count
                    .checked_mul(1000)
                    .and_then(|n| i64::try_from(n / denominator).ok()),
            ),
        };
        let payload = payload.ok_or_else(|| Error("interval exceeds the runtime range".into()))?;
        let units = dbsp_units(start, end);
        let magnitude = magnitude((count / denominator).unsigned_abs(), scale as usize, fields)?;
        let sign = if count < 0 { "-" } else { "" };
        let sql = format!("INTERVAL {sign}'{magnitude}' {qualifier}");
        let (_, decimal) = value
            .sql_and_digest()
            .ok_or_else(|| Error("invalid interval decimal".into()))?;
        let digest = format!("{decimal}:INTERVAL {qualifier}");
        Ok(Self {
            sql,
            digest,
            class,
            code,
            units,
            payload,
        })
    }

    /// SQL spelling used in DBSP literal diagnostics.
    pub(crate) fn diagnostic_sql(&self, unit: IntervalStorageUnit) -> String {
        if unit == IntervalStorageUnit::Months {
            return format!("INTERVAL {} MONTHS", self.payload);
        }
        let magnitude = self.payload.unsigned_abs();
        let sign = if self.payload < 0 { "-" } else { "" };
        let seconds = magnitude / 1_000_000;
        let micros = magnitude % 1_000_000;
        if micros != 0 {
            format!("INTERVAL {sign}{seconds}.{micros:06} SECONDS")
        } else {
            format!("INTERVAL {sign}{seconds} SECONDS")
        }
    }

    pub(crate) fn lower(&self, ids: &mut Ids) -> Value {
        let position = range(0, 0, 0, 0);
        let mut ty = ids.node(&format!("DBSPType{}Interval", self.class), &position);
        ty["units"] = self.units.as_str().into();
        ty["code"] = self.code.into();
        ty["mayBeNull"] = false.into();
        let mut literal = ids.node(&format!("DBSP{}IntervalLiteral", self.class), &position);
        literal["type"] = ty;
        literal["value"] = self.payload.to_string().into();
        literal
    }
}

pub(crate) fn dbsp_units(start: IntervalUnit, end: Option<IntervalUnit>) -> String {
    let first = start.storage_field().sql_name();
    match end {
        None => format!("{first}S"),
        Some(last) => format!("{first}S_TO_{}S", last.storage_field().sql_name()),
    }
}

fn magnitude(mut remaining: u128, scale: usize, fields: &[IntervalUnit]) -> Result<String, Error> {
    use IntervalUnit::*;
    let mut text = String::new();
    let fraction = if scale == 0 {
        String::new()
    } else {
        format!(".{}", "0".repeat(scale))
    };
    let append = |text: &mut String, amount: u128, width: usize| {
        let value = format!("{amount}{fraction}");
        write!(text, "{value:0>width$}").expect("writing to a String");
    };
    for (i, &field) in fields.iter().enumerate() {
        // Calcite prints weeks in days and quarters in months.
        let divisor = match field {
            Year => 12,
            Month | Quarter => 1,
            Day | Week => 86_400_000,
            Hour => 3_600_000,
            Minute => 60_000,
            Second | Millisecond | Microsecond => 1000,
        };
        let amount = remaining / divisor;
        remaining %= divisor;
        let width = if i == 0 {
            0
        } else {
            match fields[i - 1] {
                Year => {
                    text.push('-');
                    0
                }
                Day => {
                    text.push(' ');
                    2
                }
                _ => {
                    text.push(':');
                    2
                }
            }
        };
        append(&mut text, amount, width);
    }
    if matches!(fields.last(), Some(Second | Millisecond | Microsecond)) {
        text.push('.');
        append(&mut text, remaining, 3);
        // RexLiteral.intervalString trims each trailing decimal component. At
        // higher storage precision even the seconds quotient has a fraction.
        while text.rsplit_once('.').is_some_and(|(_, digits)| {
            digits.ends_with('0') && digits.bytes().all(|b| b.is_ascii_digit())
        }) {
            text.pop();
            if text.ends_with('.') {
                text.pop();
            }
        }
    } else if remaining != 0 {
        return Err(Error(
            "interval magnitude is not a multiple of its trailing unit".into(),
        ));
    }
    Ok(text)
}
