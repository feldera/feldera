//! Preserve a join key's non-null guarantee across a row projection.
use super::{check_scalar, opcode, ColumnUse};
use feldera_sql_ir::{
    CircuitEditor, Error, ExpressionKind as Expr, Field, InnerKind, Node, NodeId, OperatorKind,
};
use std::collections::HashSet;

#[derive(Eq, Hash, PartialEq)]
enum Access {
    Field(u64),
    Deref,
}

/// Record accesses from the leaf back to the closure parameter. Testing a
/// reference for null does not establish that its pointee is present.
fn field_path(
    edit: &CircuitEditor,
    mut id: NodeId,
    parameter: NodeId,
) -> Result<Option<Vec<Access>>, Error> {
    let mut path = Vec::new();
    loop {
        let node = edit.node(id)?;
        match edit.expr_kind(edit.expression(id)?)? {
            Expr::Field => path.push(Access::Field(
                node.data("fieldNo")
                    .and_then(|v| v.as_u64())
                    .ok_or_else(|| Error::new("expected tuple field number"))?,
            )),
            Expr::Deref => path.push(Access::Deref),
            Expr::Clone => (),
            Expr::VariablePath => {
                let name = edit.node(parameter)?.data("name").and_then(|v| v.as_str());
                return Ok(name
                    .is_some_and(|name| {
                        node.data("variable").and_then(|v| v.as_str()) == Some(name)
                    })
                    .then_some(path));
            }
            _ => return Ok(None),
        }
        id = node.edge("expression")?;
    }
}

fn parameter(closure: &Node) -> Option<NodeId> {
    let Field::Array(parameters) = closure.field("parameters")? else {
        return None;
    };
    let [parameter] = parameters.as_slice() else {
        return None;
    };
    parameter.node_id()
}

/// Only top-level IS NOT NULL conjuncts guarantee that a field is present.
fn guarded_paths(edit: &CircuitEditor, filter: NodeId) -> Result<HashSet<Vec<Access>>, Error> {
    let op = edit.node(filter)?;
    if op.operator_kind() != Some(OperatorKind::Filter) {
        return Ok(HashSet::new());
    }
    let predicate = edit.node(op.edge("function")?)?;
    let Some(filter_arg) = parameter(predicate) else {
        return Ok(HashSet::new());
    };
    let mut present = HashSet::new();
    for term in crate::filters::conjuncts(edit, edit.expression(predicate.edge("body")?)?)? {
        let term = crate::filters::strip_wrap_bool(edit, term)?;
        let negation = edit.node(term.into())?;
        if edit.expr_kind(term)? != Expr::Unary || opcode(negation) != Some("NOT") {
            continue;
        }
        let test = edit.expression(negation.edge("source")?)?;
        if edit.expr_kind(test)? == Expr::IsNull {
            if let Some(path) = field_path(
                edit,
                edit.node(test.into())?.edge("expression")?,
                filter_arg,
            )? {
                present.insert(path);
            }
        }
    }
    Ok(present)
}

pub(in crate::standalone) fn total_on_input(
    edit: &CircuitEditor,
    input: NodeId,
    function: NodeId,
) -> Result<bool, Error> {
    if super::total_projection(edit, function)? {
        return Ok(true);
    }
    let reader = edit.node(function)?;
    let Some(arg) = parameter(reader) else {
        return Ok(false);
    };
    let present = guarded_paths(edit, input)?;
    if present.is_empty() {
        return Ok(false);
    }
    check_scalar(edit, reader.edge("body")?, ColumnUse::Evaluated, |source| {
        Ok(field_path(edit, source, arg)?.is_some_and(|p| present.contains(&p)))
    })
}

/// A projection can copy a guarded field to another column of its output row.
pub(super) fn total_on_filtered_rows(
    edit: &CircuitEditor,
    input: NodeId,
    map: NodeId,
    reader: NodeId,
) -> Result<bool, Error> {
    let present = guarded_paths(edit, input)?;
    if present.is_empty() {
        return Ok(false);
    }
    let map = edit.node(map)?;
    let reader = edit.node(reader)?;
    let (Some(map_arg), Some(reader_arg)) = (parameter(map), parameter(reader)) else {
        return Ok(false);
    };
    let row = edit.node(map.edge("body")?)?;
    if !matches!(row.inner_kind(), Some(InnerKind::Expression(Expr::Tuple)))
        || row.field("fields").is_none()
    {
        return Ok(false);
    }
    let mut columns = HashSet::new();
    for (column, field) in row.edges("fields")?.into_iter().enumerate() {
        if field_path(edit, field, map_arg)?.is_some_and(|path| present.contains(&path)) {
            columns.insert(column as u64);
        }
    }
    check_scalar(edit, reader.edge("body")?, ColumnUse::Evaluated, |source| {
        Ok(field_path(edit, source, reader_arg)?
            .is_some_and(|path| matches!(path.as_slice(), [Access::Field(column), Access::Deref] if columns.contains(column))))
    })
}
