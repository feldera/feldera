//! The deployed compiler hashes the exact whitespace of its Rust expression printer.
mod control;
mod scalar;

use crate::{expression::Printer, text, types::rust_type};
use feldera_sql_ir::{CircuitEditor, Error, ExpressionKind as Expr, NodeId, TypeKind};
use std::fmt::Write;

fn newline(out: &mut String, depth: usize) {
    out.push('\n');
    out.extend(std::iter::repeat_n(' ', depth * 4));
}

fn closure(
    edit: &CircuitEditor,
    id: NodeId,
    depth: usize,
    out: &mut String,
) -> Result<bool, Error> {
    let node = edit.node(id)?;
    out.push_str("move |");
    for param in node.edges("parameters")? {
        let param = edit.node(param)?;
        let Ok(ty) = rust_type(edit.circuit(), param.edge("type")?) else {
            return Ok(false);
        };
        write!(out, "{}: {ty}, ", text(param, "name")?).unwrap();
    }
    let body = node.edge("body")?;
    let result = edit.expression_type(edit.expression(body)?)?;
    out.push_str("| ");
    if edit.type_kind(result)? != TypeKind::Void {
        let Ok(result) = rust_type(edit.circuit(), result.into()) else {
            return Ok(false);
        };
        out.push_str("-> ");
        newline(out, depth);
        write!(out, "{result} ").unwrap();
    }
    control::braced(edit, body, depth, out)
}

fn tuple(
    edit: &CircuitEditor,
    id: NodeId,
    raw: bool,
    depth: usize,
    out: &mut String,
) -> Result<bool, Error> {
    let node = edit.node(id)?;
    if node.field("fields").is_none() {
        let Ok(none) = Printer::new(edit.circuit()).null_literal(node.edge("type")?) else {
            return Ok(false);
        };
        out.push_str(&none);
        return Ok(true);
    }
    let fields = node.edges("fields")?;
    let nullable = edit.nullable(edit.expression_type(edit.expression(id)?)?)?;
    if nullable {
        out.push_str("Some");
    }
    let multiline = raw || fields.len() > 2;
    if !raw {
        if nullable {
            out.push('(');
        }
        write!(out, "Tup{}::new", fields.len()).unwrap();
    }
    out.push('(');
    let inner_depth = depth + usize::from(multiline);
    for (i, field) in fields.into_iter().enumerate() {
        if i > 0 && !raw {
            out.push_str(", ");
        }
        if multiline {
            newline(out, inner_depth);
        }
        if !render(edit, field, inner_depth, out)? {
            return Ok(false);
        }
        if raw {
            out.push_str(", ");
        }
    }
    if raw {
        newline(out, depth);
    }
    out.push(')');
    if !raw && nullable {
        out.push(')');
    }
    Ok(true)
}

/// Return false when this expression has no byte-exact rendering yet. The caller
/// discards the partial preimage and leaves this operator's ID unset.
pub(super) fn render(
    edit: &CircuitEditor,
    id: NodeId,
    depth: usize,
    out: &mut String,
) -> Result<bool, Error> {
    let node = edit.node(id)?;
    let expr = edit.expression(id)?;
    let kind = edit.expr_kind(expr)?;
    let ty = || edit.expression_type(expr);
    let child = |name: &str, depth, out: &mut String| render(edit, node.edge(name)?, depth, out);
    match kind {
        Expr::Closure => return closure(edit, id, depth, out),
        Expr::Tuple | Expr::RawTuple => return tuple(edit, id, kind == Expr::RawTuple, depth, out),
        Expr::Block => return control::block(edit, node, depth, out),
        Expr::If => return control::conditional(edit, node, depth, out),
        Expr::MinMax => {
            let aggregation = text(node, "aggregation")?;
            if let Some(post) = node.field("postProcessing").and_then(|f| f.node_id()) {
                write!(out, "Postprocess::new({aggregation}, ").unwrap();
                if !render(edit, post, depth, out)? {
                    return Ok(false);
                }
                out.push(')');
            } else {
                out.push_str(aggregation);
            }
        }
        Expr::Binary
        | Expr::Unary
        | Expr::Cast
        | Expr::Unwrap
        | Expr::HandleError
        | Expr::IsNull => return scalar::render(edit, node, kind, depth, out),
        Expr::Some => {
            out.push_str("Some(");
            if !child("expression", depth, out)? {
                return Ok(false);
            }
            out.push(')');
        }
        Expr::Return => {
            out.push_str("return ");
            return child("argument", depth, out);
        }
        Expr::VariablePath => out.push_str(text(node, "variable")?),
        Expr::Path => {
            let path = edit.node(node.edge("path")?)?;
            for (i, segment) in path.edges("components")?.into_iter().enumerate() {
                let segment = edit.node(segment)?;
                if segment.class() != "DBSPSimplePathSegment" {
                    return Ok(false);
                }
                if i > 0 {
                    out.push_str("::");
                }
                out.push_str(text(segment, "identifier")?);
                let args = segment.edges("genericArgs")?;
                if !args.is_empty() {
                    out.push_str("::<");
                    for (i, arg) in args.into_iter().enumerate() {
                        if i > 0 {
                            out.push_str(", ");
                        }
                        let Ok(ty) = rust_type(edit.circuit(), arg) else {
                            return Ok(false);
                        };
                        out.push_str(&ty);
                    }
                    out.push('>');
                }
            }
        }
        Expr::Apply => {
            if !child("function", depth, out)? {
                return Ok(false);
            }
            out.push('(');
            let args = node.edges("arguments")?;
            let multiline = args.len() > 1;
            let inner = depth + usize::from(multiline);
            for (i, arg) in args.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                if multiline {
                    newline(out, inner);
                }
                if !render(edit, arg, inner, out)? {
                    return Ok(false);
                }
            }
            out.push(')');
        }
        Expr::Field => {
            let source = node.edge("expression")?;
            if edit.nullable(edit.expression_type(edit.expression(source)?)?)? {
                return Ok(false);
            }
            if !render(edit, source, depth, out)? {
                return Ok(false);
            }
            let index = node
                .data("fieldNo")
                .and_then(|n| n.as_u64())
                .ok_or_else(|| Error::new("missing tuple field index"))?;
            write!(out, ".{index}").unwrap();
            if edit.nullable(ty()?)? {
                out.push_str(".as_ref()");
                if !edit.requires_clone(ty()?)? {
                    out.push_str(".cloned()");
                }
            }
        }
        Expr::Deref => {
            out.push_str("(*");
            if !child("expression", depth, out)? {
                return Ok(false);
            }
            out.push(')');
        }
        Expr::Clone => {
            let value = edit.expression(node.edge("expression")?)?;
            if !render(edit, value.into(), depth, out)? {
                return Ok(false);
            }
            out.push_str(
                if edit.expr_kind(value)? == Expr::Field
                    && edit.nullable(edit.expression_type(value)?)?
                {
                    ".cloned()"
                } else {
                    ".clone()"
                },
            );
        }
        Expr::NoComparator => (),
        Expr::FieldComparator => out.push_str(text(edit.node(ty()?.into())?, "name")?),
        Expr::EqualityComparator => return child("comparator", depth, out),
        Expr::ZSet if node.array_fields("data")?.is_empty() => out.push_str("zset!()"),
        Expr::IndexedZSet => out.push_str("indexed_zset!()"),
        Expr::BoolLiteral
        | Expr::I8Literal
        | Expr::I16Literal
        | Expr::I32Literal
        | Expr::I64Literal
        | Expr::I128Literal
        | Expr::USizeLiteral
        | Expr::StringLiteral => {
            out.push_str(&Printer::new(edit.circuit()).expression(id)?);
        }
        _ => return Ok(false),
    }
    Ok(true)
}
