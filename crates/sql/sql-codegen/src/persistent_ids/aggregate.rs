//! Gen-2 hashes an aggregate list by printing its parts in InnerVisitor order.
use super::{expression, rust_type};
use feldera_sql_ir::{CircuitEditor, Error, InnerKind, NodeId};
use std::fmt::Write;

pub(super) fn render(edit: &CircuitEditor, id: NodeId) -> Result<Option<String>, Error> {
    let list = edit.node(id)?;
    let mut out = String::from("AggregateList { rowVar: ");
    if !expression::render(edit, list.edge("rowVar")?, 0, &mut out)? {
        return Ok(None);
    }
    out.push_str("; ");
    for id in list.edges("aggregates")? {
        let part = edit.node(id)?;
        let fields: &[&str] = match part.class() {
            "LinearAggregate" => &["map", "postProcess", "emptySetResult"],
            "NonLinearAggregate" => &[
                "semigroup",
                "zero",
                "increment",
                "postProcess",
                "emptySetResult",
            ],
            "MinMaxAggregate" => &[
                "semigroup",
                "zero",
                "increment",
                "postProcess",
                "emptySetResult",
                "comparedValue",
            ],
            _ => return Ok(None),
        };
        write!(out, "{} {{ ", part.class()).unwrap();
        for &field in fields {
            if field == "postProcess" && part.field(field).and_then(|f| f.node_id()).is_none() {
                continue;
            }
            let child = part.edge(field)?;
            write!(out, "{field}: ").unwrap();
            match edit.node(child)?.inner_kind() {
                Some(InnerKind::Type(_)) => {
                    let Ok(ty) = rust_type(edit.circuit(), child) else {
                        return Ok(None);
                    };
                    out.push_str(&ty);
                }
                Some(InnerKind::Expression(_)) if expression::render(edit, child, 0, &mut out)? => {
                }
                _ => return Ok(None),
            }
            out.push_str("; ");
        }
        out.push_str("} ");
    }
    out.push('}');
    Ok(Some(out))
}
