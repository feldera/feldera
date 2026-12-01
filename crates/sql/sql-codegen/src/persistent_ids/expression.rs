//! The deployed compiler hashes the exact whitespace of its Rust expression printer.
mod control;
mod scalar;
mod temporal;

use crate::{expression::Printer, text, types::rust_type};
use feldera_sql_ir::{CircuitEditor, Error, ExpressionKind as Expr, Node, NodeId, TypeKind};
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

#[derive(Clone, Copy, Eq, PartialEq)]
enum FieldUse {
    Value,
    Borrowed,
    Assignment,
}

fn assignment_target(
    edit: &CircuitEditor,
    id: NodeId,
    depth: usize,
    out: &mut String,
) -> Result<bool, Error> {
    let node = edit.node(id)?;
    match edit.expr_kind(edit.expression(id)?)? {
        Expr::Field => field(edit, node, depth, FieldUse::Assignment, out),
        Expr::Deref => {
            out.push_str("(*");
            if !assignment_target(edit, node.edge("expression")?, depth, out)? {
                return Ok(false);
            }
            out.push(')');
            Ok(true)
        }
        _ => render(edit, id, depth, out),
    }
}

fn field(
    edit: &CircuitEditor,
    node: &Node,
    depth: usize,
    usage: FieldUse,
    out: &mut String,
) -> Result<bool, Error> {
    let source = node.edge("expression")?;
    let source_ty = edit.expression_type(edit.expression(source)?)?;
    let index = node
        .data("fieldNo")
        .and_then(|n| n.as_u64())
        .ok_or_else(|| Error::new("missing tuple field index"))?;
    let ty = edit.type_id(node.edge("type")?)?;
    let written = if usage == FieldUse::Assignment {
        assignment_target(edit, source, depth, out)?
    } else {
        render(edit, source, depth, out)?
    };
    if !written {
        return Ok(false);
    }
    if !edit.nullable(source_ty)? {
        write!(out, ".{index}").unwrap();
        if usage == FieldUse::Value && edit.nullable(ty)? {
            out.push_str(".as_ref()");
            if !edit.requires_clone(ty)? {
                out.push_str(".cloned()");
            }
        }
        return Ok(true);
    }
    let Some(column) = edit
        .node(source_ty.into())?
        .edges("tupFields")?
        .get(index as usize)
        .copied()
    else {
        return Err(Error::new("field outside nullable tuple"));
    };
    if edit.expr_kind(edit.expression(source)?)? != Expr::Field {
        out.push_str(".as_ref()");
    }
    newline(out, depth + 1);
    if edit.nullable(edit.type_id(column)?)? {
        write!(out, ".and_then(|x| x.{index}").unwrap();
        out.push_str(if edit.requires_clone(ty)? && usage != FieldUse::Borrowed {
            ".as_ref()"
        } else {
            ".clone()"
        });
    } else {
        out.push_str(".map(|x| ");
        if edit.requires_clone(ty)? {
            out.push('&');
        }
        write!(out, "x.{index}").unwrap();
    }
    out.push(')');
    Ok(true)
}

fn array(edit: &CircuitEditor, id: NodeId, depth: usize, out: &mut String) -> Result<bool, Error> {
    let node = edit.node(id)?;
    let ty = edit.type_id(node.edge("type")?)?;
    if node.field("data").is_none() {
        let Ok(none) = Printer::new(edit.circuit()).null_literal(ty.into()) else {
            return Ok(false);
        };
        out.push_str(&none);
        return Ok(true);
    }
    let nullable = edit.nullable(ty)?;
    if nullable {
        out.push_str("Some(");
    }
    let elements = node.edges("data")?;
    if elements.is_empty() {
        let [element] = edit.node(ty.into())?.edges("typeArgs")?[..] else {
            return Err(Error::new("array requires an element type"));
        };
        let Ok(element) = rust_type(edit.circuit(), element) else {
            return Ok(false);
        };
        write!(out, "Arc::new(Vec::<{element}>::new())").unwrap();
    } else {
        out.push_str("Arc::new(vec!(");
        let multiline = elements.len() > 1;
        let inner = depth + usize::from(multiline);
        for element in elements {
            if multiline {
                newline(out, inner);
            }
            if !render(edit, element, inner, out)? {
                return Ok(false);
            }
            out.push(',');
        }
        if multiline {
            newline(out, depth);
        }
        out.push_str("))");
    }
    if nullable {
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
        Expr::Static => out.push_str(text(node, "name")?),
        Expr::Tuple | Expr::RawTuple => return tuple(edit, id, kind == Expr::RawTuple, depth, out),
        Expr::Array => return array(edit, id, depth, out),
        Expr::Block => return control::block(edit, node, depth, out),
        Expr::If => return control::conditional(edit, node, depth, out),
        Expr::Fold => {
            let Ok(semigroup) = rust_type(edit.circuit(), node.edge("semigroup")?) else {
                return Ok(false);
            };
            write!(out, "Fold::<_, _, {semigroup}, _, _>::with_output(").unwrap();
            for (i, field) in ["zero", "increment", "postProcess"].into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                newline(out, depth + 1);
                if !child(field, depth + 1, out)? {
                    return Ok(false);
                }
            }
            newline(out, depth);
            out.push(')');
        }
        Expr::Assignment => {
            if !assignment_target(edit, node.edge("left")?, depth, out)? {
                return Ok(false);
            }
            out.push_str(" = ");
            return child("right", depth, out);
        }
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
        Expr::TimeAddSub
        | Expr::DateLiteral
        | Expr::TimestampLiteral
        | Expr::ShortIntervalLiteral
        | Expr::LongIntervalLiteral => {
            return temporal::render(edit, node, kind, depth, out);
        }
        Expr::DoubleLiteral | Expr::RealLiteral => {
            return scalar::floating_literal(edit, node, kind, out);
        }
        Expr::Binary
        | Expr::ConditionalIncrement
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
        Expr::Lazy => {
            out.push_str("LazyCell::new(|| { ");
            if !child("expression", depth, out)? {
                return Ok(false);
            }
            out.push_str(" })");
        }
        Expr::Let => {
            out.push_str("{let ");
            out.push_str(text(edit.node(node.edge("variable")?)?, "variable")?);
            out.push_str(" = ");
            if !child("initializer", depth, out)? {
                return Ok(false);
            }
            out.push(';');
            newline(out, depth);
            if !child("consumer", depth, out)? {
                return Ok(false);
            }
            out.push('}');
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
        Expr::Apply | Expr::ApplyMethod => {
            if kind == Expr::ApplyMethod {
                if !child("self", depth, out)? {
                    return Ok(false);
                }
                out.push('.');
            }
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
        Expr::Field => return field(edit, node, depth, FieldUse::Value, out),
        Expr::Borrow => {
            out.push('&');
            if node.data("mut").and_then(|v| v.as_bool()) == Some(true) {
                out.push_str("mut ");
            }
            let value = node.edge("expression")?;
            if edit.expr_kind(edit.expression(value)?)? == Expr::Field {
                return field(edit, edit.node(value)?, depth, FieldUse::Borrowed, out);
            }
            return render(edit, value, depth, out);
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
        Expr::ZSet => {
            out.push_str("zset!(");
            match (&node.edges("data")?[..], node.array_fields("weights")?) {
                ([], []) => (),
                ([row], [weight]) => {
                    if !render(edit, *row, depth, out)? {
                        return Ok(false);
                    }
                    write!(
                        out,
                        " => {}i64",
                        crate::expression::constant_weight(weight)?
                    )
                    .unwrap();
                }
                // Multiple rows require the Java IR's sort order before hashing.
                _ => return Ok(false),
            }
            out.push(')');
        }
        Expr::IndexedZSet => out.push_str("indexed_zset!()"),
        // The deployed inner visitor emits no text for this literal. Its
        // enclosing expression statement still emits its semicolon.
        Expr::VoidLiteral => {}
        Expr::NullLiteral
        | Expr::BoolLiteral
        | Expr::I8Literal
        | Expr::I16Literal
        | Expr::I32Literal
        | Expr::I64Literal
        | Expr::I128Literal
        | Expr::DecimalLiteral
        | Expr::ISizeLiteral
        | Expr::USizeLiteral
        | Expr::TimeLiteral
        | Expr::StringLiteral => {
            out.push_str(&Printer::new(edit.circuit()).expression(id)?);
        }
        _ => return Ok(false),
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use feldera_sql_ir::Circuit;
    use serde_json::json;

    #[test]
    fn lazy_binding_and_discarded_unit_match_the_reference_printer() -> Result<(), Error> {
        let circuit = Circuit::from_json(json!({
            "class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[]
        }))?;
        let (circuit, roots) = circuit.with_inner_roots([json!({
            "class":"DBSPBlockExpression","id":1,"contents":[
                {"class":"DBSPLetStatement","id":6,"variable":"p0","mutable":false,
                 "type":{"class":"DBSPTypeLazy","id":4,"name":"LazyCell","code":"USER",
                         "mayBeNull":false,"typeArgs":[
                             {"class":"DBSPTypeBool","id":2,"code":"BOOL","mayBeNull":false},
                             {"class":"DBSPTypeAny","id":5,"code":"ANY","mayBeNull":false}]},
                 "initializer":{"class":"DBSPLazyExpression","id":7,"type":{"node":4},
                                "expression":{"class":"DBSPBoolLiteral","id":8,
                                              "type":{"node":2},"value":true}}},
                {"class":"DBSPExpressionStatement","id":9,"expression":{
                    "class":"DBSPVoidLiteral","id":10,
                    "type":{"class":"DBSPTypeVoid","id":3,"code":"VOID","mayBeNull":false}}}
            ],"type":{"node":3}
        })])?;
        let edit = CircuitEditor::new(circuit);
        let mut text = String::new();
        assert!(render(&edit, roots[0], 0, &mut text)?);
        assert_eq!(
            text,
            "{\n    let p0: LazyCell<bool, _> = LazyCell::new(|| { true });\n    ;\n}"
        );
        Ok(())
    }

    #[test]
    fn nullable_tuple_access_preserves_the_reference_printers_borrowing() -> Result<(), Error> {
        let circuit = Circuit::from_json(json!({
            "class":"DBSPCircuit", "id":0, "declarations":[], "allOperators":[]
        }))?;
        let (circuit, roots) = circuit.with_inner_roots([json!({
            "class":"DBSPTypeTuple", "id":1, "code":"TUPLE", "mayBeNull":true,
            "tupFields":[
                {"class":"DBSPTypeInteger","id":2,"code":"INT32","signed":true,"width":32,"mayBeNull":true},
                {"class":"DBSPTypeString","id":3,"code":"STRING","precision":-1,"fixed":false,"mayBeNull":true},
                {"class":"DBSPTypeInteger","id":4,"code":"INT32","signed":true,"width":32,"mayBeNull":false}
            ]
        })])?;
        let mut edit = CircuitEditor::new(circuit);
        let row = edit.named_variable(edit.type_id(roots[0])?, "row")?;
        let copy = edit.tuple_field(row, 0)?;
        let string = edit.tuple_field(row, 1)?;
        let borrowed = edit.borrow_value(string)?;
        let required = edit.tuple_field(row, 2)?;
        for (value, expected) in [
            (copy, "row.as_ref()\n    .and_then(|x| x.0.clone())"),
            (string, "row.as_ref()\n    .and_then(|x| x.1.as_ref())"),
            (borrowed, "&row.as_ref()\n    .and_then(|x| x.1.clone())"),
            (required, "row.as_ref()\n    .map(|x| x.2)"),
        ] {
            let mut actual = String::new();
            assert!(render(&edit, value.into(), 0, &mut actual)?);
            assert_eq!(actual, expected);
        }
        Ok(())
    }
}
