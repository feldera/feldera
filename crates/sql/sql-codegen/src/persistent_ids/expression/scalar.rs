//! Exact spelling of scalar expressions inside persistent-ID closures.
use super::{newline, text, Printer};
use crate::expression::{cast_operand_name, quoted_literal};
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
        Expr::Binary => {
            let opcode = text(node, "opcode")?;
            let lazy = matches!(opcode, "AND" | "OR");
            if !matches!(
                opcode,
                "EQ" | "NEQ"
                    | "GT"
                    | "LT"
                    | "GTE"
                    | "LTE"
                    | "AND"
                    | "OR"
                    | "ADD"
                    | "SUB"
                    | "MUL"
                    | "DIV"
                    | "MOD"
            ) || edit.type_kind(input_type("left")?)? == TypeKind::Tuple
            {
                return Ok(false);
            }
            let Ok(function) = Printer::new(edit.circuit()).binary_function(node, kind) else {
                return Ok(false);
            };
            write!(out, "{function}(").unwrap();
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
            out.push_str(match text(node, "opcode")? {
                "NOT" if !edit.nullable(input_type("source")?)? => "(!",
                "WRAP_BOOL" => "wrap_bool(",
                _ => return Ok(false),
            });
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
            if edit.type_kind(edit.type_id(target)?)? != TypeKind::Integer
                || edit.type_kind(source)? != TypeKind::Integer
            {
                return Ok(false);
            }
            write!(
                out,
                "cast_to_{}_{}(",
                cast_operand_name(edit.node(target)?, false)?,
                cast_operand_name(edit.node(source.into())?, false)?
            )
            .unwrap();
            if !child("source", depth, out)? {
                return Ok(false);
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
