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
    let units = (kind == Expr::ShortIntervalLiteral)
        .then(|| text(edit.node(ty)?, "units"))
        .transpose()?;
    let Some(micros) = literal_micros(node)? else {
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
    if let Some(units) = units {
        write!(out, "ShortInterval::from_microseconds({micros})").unwrap();
        let implied = [(86_400, "DAYS"), (3_600, "HOURS"), (60, "MINUTES")]
            .into_iter()
            .find(|(seconds, _)| micros % (seconds * 1_000_000) == 0)
            .map_or("SECONDS", |(_, unit)| unit);
        if units != implied {
            interval_comment(out, units);
        }
    } else {
        let Some(time) = DateTime::from_timestamp_micros(micros) else {
            return Ok(false);
        };
        if !(1..=9999).contains(&time.year()) {
            return Ok(false);
        }
        let stamp = time.format("%Y-%m-%d %H:%M:%S%.6f").to_string();
        let stamp = stamp.trim_end_matches('0').trim_end_matches('.');
        write!(out, "Timestamp::from_microseconds({micros}/*{stamp}*/)").unwrap();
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
