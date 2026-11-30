//! Exact spelling of scalar expressions inside persistent-ID closures.
use super::{newline, text, Printer};
use crate::expression::{quoted_literal, runtime_name, scalar_cast};
use feldera_sql_ir::{CircuitEditor, Error, ExpressionKind as Expr, Node, TypeKind};
use std::fmt::Write;

pub(super) fn render(
    edit: &CircuitEditor,
    node: &Node,
    kind: Expr,
    depth: usize,
    out: &mut String,
) -> Result<bool, Error> {
    let child = |field, depth, out: &mut String| super::render(edit, node.edge(field)?, depth, out);
    let input_type = |field| edit.expression_type(edit.expression(node.edge(field)?)?);
    match kind {
        Expr::ConditionalIncrement => {
            let Ok(function) = Printer::new(edit.circuit()).binary_function(node, kind) else {
                return Ok(false);
            };
            let filter = node.field("condition").and_then(|value| value.node_id());
            out.push_str(&function);
            if filter.is_some() {
                out.push_str("_conditional");
            }
            out.push('(');
            if !child("left", depth, out)? {
                return Ok(false);
            }
            out.push_str(", ");
            if !child("right", depth, out)? {
                return Ok(false);
            }
            if let Some(filter) = filter {
                out.push_str(", ");
                if !super::render(edit, filter, depth, out)? {
                    return Ok(false);
                }
            }
            out.push(')');
        }
        Expr::Binary => {
            let opcode = text(node, "opcode")?;
            let lazy = matches!(opcode, "AND" | "OR");
            if !matches!(
                opcode,
                "COALESCE"
                    | "EQ"
                    | "NEQ"
                    | "GT"
                    | "LT"
                    | "GTE"
                    | "LTE"
                    | "AND"
                    | "OR"
                    | "ADD"
                    | "SUB"
                    | "MUL"
                    | "MUL_INTERVAL"
                    | "DIV"
                    | "MOD"
            ) || edit.type_kind(input_type("left")?)? == TypeKind::Tuple
            {
                return Ok(false);
            }
            let Ok(function) = Printer::new(edit.circuit()).binary_function(node, kind) else {
                return Ok(false);
            };
            out.push_str(&function);
            if opcode == "COALESCE" {
                out.push('!');
            }
            out.push('(');
            newline(out, depth + 1);
            if !child("left", depth + 1, out)? {
                return Ok(false);
            }
            out.push(',');
            newline(out, depth + 1);
            if lazy {
                out.push_str(" || (");
            }
            if !child("right", depth + 1, out)? {
                return Ok(false);
            }
            if lazy {
                out.push(')');
            }
            out.push(')');
        }
        Expr::Unary => {
            if text(node, "opcode")? == "NOT" && edit.nullable(input_type("source")?)? {
                out.push_str("(match ");
                if !child("source", depth, out)? {
                    return Ok(false);
                }
                out.push_str(" {");
                newline(out, depth + 1);
                out.push_str("Some(x) => Some(!(x)),");
                newline(out, depth + 1);
                out.push_str("_ => None,");
                newline(out, depth);
                out.push_str("})");
                return Ok(true);
            }
            match text(node, "opcode")? {
                "NOT" => out.push_str("(!"),
                "WRAP_BOOL" => out.push_str("wrap_bool("),
                op @ ("IS_TRUE" | "IS_NOT_TRUE" | "IS_FALSE" | "IS_NOT_FALSE") => {
                    let operand = runtime_name(edit.circuit(), input_type("source")?.into())?;
                    write!(out, "{}_{operand}_(", op.to_ascii_lowercase()).unwrap();
                }
                _ => return Ok(false),
            }
            if !child("source", depth, out)? {
                return Ok(false);
            }
            out.push(')');
        }
        Expr::Cast => {
            if text(node, "safe")? != "RustCast" {
                return Ok(false);
            }
            let target = edit.node(node.edge("type")?)?;
            let [target] = target.edges("typeArgs")?[..] else {
                return Ok(false);
            };
            let source = input_type("source")?;
            let Ok((function, width)) = scalar_cast(edit.node(target)?, edit.node(source.into())?)
            else {
                return Ok(false);
            };
            write!(out, "{function}(").unwrap();
            if !child("source", depth, out)? {
                return Ok(false);
            }
            if let Some((precision, fixed)) = width {
                write!(out, ",{precision},{fixed}").unwrap();
            }
            out.push(')');
        }
        Expr::HandleError => {
            match text(node, "runtimeBehavior")? {
                "Panic" => out.push_str("handle_error("),
                "ReturnNone" => out.push_str("handle_error_safe("),
                "PanicWithSource" => {
                    let Some(index) = node.data("index").and_then(|v| v.as_i64()) else {
                        return Ok(false);
                    };
                    write!(
                        out,
                        "handle_error_with_position(\"global\", {index}, &sourceMap, "
                    )
                    .unwrap();
                }
                _ => return Ok(false),
            }
            if !child("source", depth, out)? {
                return Ok(false);
            }
            out.push(')');
        }
        Expr::IsNull => {
            if edit.nullable(input_type("expression")?)? {
                if !child("expression", depth, out)? {
                    return Ok(false);
                }
                out.push_str(".is_none()");
            } else {
                out.push_str("false");
            }
        }
        Expr::Unwrap => {
            let message = text(node, "message")?;
            if !message.is_empty() {
                out.push_str("(unwrap_value(");
            }
            if !child("expression", depth, out)? {
                return Ok(false);
            }
            if message.is_empty() {
                out.push_str(".unwrap()");
            } else {
                write!(out, ", {}))", quoted_literal(message)).unwrap();
            }
        }
        _ => unreachable!(),
    }
    Ok(true)
}
