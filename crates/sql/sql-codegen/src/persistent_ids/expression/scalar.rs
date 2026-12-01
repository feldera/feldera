//! Exact spelling of scalar expressions inside persistent-ID closures.
use super::{FieldUse, Printer, field, newline, render as expression, text};
use crate::expression::{quoted_literal, runtime_name, scalar_cast};
use feldera_sql_ir::{CircuitEditor, Error, ExpressionKind as Expr, Node, TypeKind};
use std::fmt::Write;

pub(super) fn floating_literal(
    edit: &CircuitEditor,
    node: &Node,
    kind: Expr,
    out: &mut String,
) -> Result<bool, Error> {
    use feldera_sql_ir::numeric_text::floating_text;

    let ty = node.edge("type")?;
    let Some(bits) = node.data("value") else {
        out.push_str(&Printer::new(edit.circuit()).null_literal(ty)?);
        return Ok(true);
    };
    let bits = bits
        .as_i64()
        .or_else(|| bits.as_str()?.parse().ok())
        .ok_or_else(|| Error::new("invalid floating-point literal bits"))?;
    let (width, bits, value) = if kind == Expr::DoubleLiteral {
        (64, bits as u64, floating_text(f64::from_bits(bits as u64)))
    } else {
        let bits = bits as u32;
        (32, u64::from(bits), floating_text(f32::from_bits(bits)))
    };
    let nullable = edit.nullable(edit.type_id(ty)?)?;
    if nullable {
        out.push_str("Some(");
    }
    write!(out, "F{width}::new(f{width}::from_bits({bits}u{width}))").unwrap();
    if nullable {
        out.push(')');
    }
    match value.as_str() {
        "NaN" => write!(out, "/*std::f{width}::NAN*/"),
        "Infinity" => write!(out, "/*std::f{width}::INFINITY*/"),
        "-Infinity" => write!(out, "/*std::f{width}::NEG_INFINITY*/"),
        _ => write!(out, "/*{value}*/"),
    }
    .unwrap();
    Ok(true)
}

/// The reference printer borrows an indexed array, including when a nullable
/// enclosing row must first be projected into an optional array.
fn indexed_array(
    edit: &CircuitEditor,
    node: &Node,
    depth: usize,
    out: &mut String,
) -> Result<bool, Error> {
    let left = node.edge("left")?;
    let array = edit.expression(left)?;
    let is_field = edit.expr_kind(array)? == Expr::Field;
    let field_node = edit.node(left)?;
    if is_field && edit.nullable(edit.expression_type(array)?)? {
        let tuple = field_node.edge("expression")?;
        let tuple_ty = edit.expression_type(edit.expression(tuple)?)?;
        if edit.nullable(tuple_ty)? {
            let index = field_node
                .data("fieldNo")
                .and_then(|n| n.as_u64())
                .ok_or_else(|| Error::new("missing tuple field index"))?;
            let column = edit
                .node(tuple_ty.into())?
                .edges("tupFields")?
                .get(index as usize)
                .copied()
                .ok_or_else(|| Error::new("array field outside nullable tuple"))?;
            out.push_str("&match &");
            let rendered = if edit.expr_kind(edit.expression(tuple)?)? == Expr::Field {
                field(edit, edit.node(tuple)?, depth, FieldUse::Borrowed, out)?
            } else {
                expression(edit, tuple, depth, out)?
            };
            if !rendered {
                return Ok(false);
            }
            out.push_str(" {");
            newline(out, depth + 1);
            out.push_str("None => None,");
            newline(out, depth + 1);
            if edit.nullable(edit.type_id(column)?)? {
                write!(out, "Some(x) => x.{index}.clone()").unwrap();
            } else {
                write!(out, "Some(x) => Some(x.{index}.clone())").unwrap();
            }
            newline(out, depth);
            out.push('}');
            return Ok(true);
        }
    }
    out.push_str("&(");
    let rendered = if is_field {
        field(edit, field_node, depth, FieldUse::Borrowed, out)?
    } else {
        expression(edit, left, depth, out)?
    };
    out.push(')');
    Ok(rendered)
}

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
            if matches!(opcode, "RUST_INDEX" | "SAFE_RUST_INDEX") {
                out.push_str(&Printer::new(edit.circuit()).binary_function(node, kind)?);
                out.push('(');
                if !indexed_array(edit, node, depth, out)? {
                    return Ok(false);
                }
                out.push_str(", ");
                if !child("right", depth, out)? {
                    return Ok(false);
                }
                out.push(')');
                return Ok(true);
            }
            let method = match opcode {
                "MUL_WEIGHT" => Some("mul_by_ref"),
                "ADD" if edit.type_kind(input_type("left")?)? == TypeKind::Tuple => {
                    Some("add_by_ref")
                }
                _ => None,
            };
            if let Some(method) = method {
                if !child("left", depth, out)? {
                    return Ok(false);
                }
                write!(out, ".{method}(&").unwrap();
                if !child("right", depth, out)? {
                    return Ok(false);
                }
                out.push(')');
                return Ok(true);
            }
            let lazy = matches!(opcode, "AND" | "OR");
            if !matches!(
                opcode,
                "COALESCE"
                    | "ARRAY_CONVERT"
                    | "IS_DISTINCT"
                    | "MAX_NULL_WINS"
                    | "CONCAT"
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
                    | "DIV_INTERVAL"
                    | "MOD"
                    | "AGG_MIN"
                    | "AGG_MAX"
            ) {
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
            if opcode == "ARRAY_CONVERT" {
                newline(out, depth);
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
                "TYPEDBOX" => out.push_str("TypedBox::new("),
                "INDICATOR" => write!(
                    out,
                    "{}(",
                    crate::expression::indicator(edit.circuit(), node.edge("type")?)?
                )
                .unwrap(),
                op @ ("NEG" | "IS_TRUE" | "IS_NOT_TRUE" | "IS_FALSE" | "IS_NOT_FALSE") => {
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
