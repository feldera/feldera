//! Block layout is part of the deployed Merkle hash preimage.
use super::{newline, render, rust_type, text};
use feldera_sql_ir::{CircuitEditor, Error, ExpressionKind, Node, NodeId, TypeKind};
use std::fmt::Write;

pub(super) fn braced(
    edit: &CircuitEditor,
    id: NodeId,
    depth: usize,
    out: &mut String,
) -> Result<bool, Error> {
    if edit.expr_kind(edit.expression(id)?)? == ExpressionKind::Block {
        return block(edit, edit.node(id)?, depth, out);
    }
    out.push('{');
    newline(out, depth + 1);
    if !render(edit, id, depth + 1, out)? {
        return Ok(false);
    }
    newline(out, depth);
    out.push('}');
    Ok(true)
}

pub(super) fn block(
    edit: &CircuitEditor,
    node: &Node,
    depth: usize,
    out: &mut String,
) -> Result<bool, Error> {
    out.push('{');
    for id in node.edges("contents")? {
        newline(out, depth + 1);
        let stmt = edit.node(id)?;
        let value = match stmt.class() {
            "DBSPExpressionStatement" => Some(stmt.edge("expression")?),
            "DBSPLetStatement" => {
                out.push_str("let ");
                if stmt.data("mutable").and_then(|v| v.as_bool()) == Some(true) {
                    out.push_str("mut ");
                }
                out.push_str(text(stmt, "variable")?);
                let ty = stmt.edge("type")?;
                if edit.type_kind(edit.type_id(ty)?)? != TypeKind::Any {
                    let Ok(ty) = rust_type(edit.circuit(), ty) else {
                        return Ok(false);
                    };
                    write!(out, ": {ty}").unwrap();
                }
                let init = stmt.field("initializer").and_then(|f| f.node_id());
                if init.is_some() {
                    out.push_str(" = ");
                }
                init
            }
            _ => return Ok(false),
        };
        if let Some(value) = value {
            if !render(edit, value, depth + 1, out)? {
                return Ok(false);
            }
        }
        out.push(';');
    }
    if let Some(last) = node.field("lastExpression").and_then(|f| f.node_id()) {
        newline(out, depth + 1);
        if !render(edit, last, depth + 1, out)? {
            return Ok(false);
        }
    }
    newline(out, depth);
    out.push('}');
    Ok(true)
}

pub(super) fn conditional(
    edit: &CircuitEditor,
    node: &Node,
    depth: usize,
    out: &mut String,
) -> Result<bool, Error> {
    out.push_str("(if ");
    if !render(edit, node.edge("condition")?, depth, out)? {
        return Ok(false);
    }
    out.push(' ');
    if !braced(edit, node.edge("positive")?, depth, out)? {
        return Ok(false);
    }
    if let Some(other) = node.field("negative").and_then(|f| f.node_id()) {
        out.push_str(" else ");
        if !braced(edit, other, depth, out)? {
            return Ok(false);
        }
    }
    out.push(')');
    Ok(true)
}
