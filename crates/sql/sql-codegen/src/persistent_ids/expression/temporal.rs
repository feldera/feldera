//! Temporal arithmetic and the literal comments included in deployed stream IDs.
use super::{text, Printer};
use crate::expression::literal_micros;
use chrono::{DateTime, Datelike};
use feldera_sql_ir::{CircuitEditor, Error, ExpressionKind as Expr, Node};
use std::fmt::Write;

pub(super) fn render(
    edit: &CircuitEditor,
    node: &Node,
    kind: Expr,
    depth: usize,
    out: &mut String,
) -> Result<bool, Error> {
    let printer = Printer::new(edit.circuit());
    if kind == Expr::TimeAddSub {
        let Ok(name) = printer.binary_function(node, kind) else {
            return Ok(false);
        };
        write!(out, "{name}(").unwrap();
        if !super::render(edit, node.edge("left")?, depth, out)? {
            return Ok(false);
        }
        out.push_str(", ");
        if !super::render(edit, node.edge("right")?, depth, out)? {
            return Ok(false);
        }
        out.push(')');
        return Ok(true);
    }

    let ty = node.edge("type")?;
    let units = matches!(kind, Expr::ShortIntervalLiteral | Expr::LongIntervalLiteral)
        .then(|| text(edit.node(ty)?, "units"))
        .transpose()?;
    let value = if matches!(kind, Expr::DateLiteral | Expr::LongIntervalLiteral) {
        node.data("value")
            .map(|count| {
                count
                    .as_i64()
                    .or_else(|| count.as_str()?.parse().ok())
                    .ok_or_else(|| Error::new(format!("invalid {} count", kind.wire_name())))
            })
            .transpose()?
    } else {
        literal_micros(node)?
    };
    let Some(value) = value else {
        out.push_str(&printer.null_literal(ty)?);
        if let Some(units) = units {
            interval_comment(out, units);
        }
        return Ok(true);
    };
    let nullable = edit.nullable(edit.type_id(ty)?)?;
    if nullable {
        out.push_str("Some(");
    }
    if kind == Expr::DateLiteral {
        let date = i32::try_from(value)
            .ok()
            .and_then(chrono::NaiveDate::from_epoch_days);
        let Some(date) = date.filter(|date| (1..=9999).contains(&date.year())) else {
            return Ok(false);
        };
        write!(out, "Date::from_days({value}/*{date}*/)").unwrap();
    } else if let Some(units) = units {
        let implied = if kind == Expr::LongIntervalLiteral {
            write!(out, "LongInterval::from_months({value})").unwrap();
            if value % 12 == 0 {
                "YEARS"
            } else {
                "MONTHS"
            }
        } else {
            write!(out, "ShortInterval::from_microseconds({value})").unwrap();
            [(86_400, "DAYS"), (3_600, "HOURS"), (60, "MINUTES")]
                .into_iter()
                .find(|(seconds, _)| value % (seconds * 1_000_000) == 0)
                .map_or("SECONDS", |(_, unit)| unit)
        };
        if units != implied {
            interval_comment(out, units);
        }
    } else {
        let Some(time) = DateTime::from_timestamp_micros(value) else {
            return Ok(false);
        };
        if !(1..=9999).contains(&time.year()) {
            return Ok(false);
        }
        let stamp = time.format("%Y-%m-%d %H:%M:%S%.6f").to_string();
        let stamp = stamp.trim_end_matches('0').trim_end_matches('.');
        write!(out, "Timestamp::from_microseconds({value}/*{stamp}*/)").unwrap();
    }
    if nullable {
        out.push(')');
    }
    Ok(true)
}

fn interval_comment(out: &mut String, units: &str) {
    let sql = units.trim_end_matches('S').replace("S_TO_", " TO ");
    write!(out, "/*INTERVAL {sql}*/").unwrap();
}
