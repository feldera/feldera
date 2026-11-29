//! A left join probes the filtered right stream with every left row. Its
//! optional right payload distinguishes an absent match from a tuple of NULLs.
use super::{index, join_rows, port, restore_result, IndexMode, Input};
use crate::{closure::edge, Error};
use feldera_sql_ir::{CircuitEditor, NodeId, OperatorKind, TypeId};
use serde_json::Value;

fn unary(edit: &mut CircuitEditor, operator: NodeId, kind: OperatorKind) -> Result<NodeId, Error> {
    let output = edit.node(operator)?.edge("outputType")?;
    Ok(edit.append_operator(
        edit.circuit().root_id(),
        operator,
        kind,
        &[port(operator)],
        [("outputType", edge(output))],
    )?)
}

pub(super) fn lower(
    edit: &mut CircuitEditor,
    inputs: [Input; 2],
    literal_true: bool,
    result: TypeId,
    position: &Value,
    next: &mut u64,
    operators: &mut Vec<NodeId>,
) -> Result<(NodeId, TypeId), Error> {
    let [left, right] = inputs;
    // The reference compiler first constructs the unused inner-join closure.
    for _ in 0..3 + usize::from(literal_true) {
        CircuitEditor::next_variable_name(next)?;
    }
    let types = left
        .keys
        .iter()
        .map(|key| edit.tuple_field_type(left.row, key.index))
        .collect::<Result<Vec<_>, _>>()?;
    let key = edit.tuple_type(
        left.row.into(),
        false,
        types.iter().copied().map(NodeId::from),
    )?;
    let mut l = index(
        edit,
        &left,
        IndexMode::LeftJoin {
            types: &types,
            optional_payload: false,
        },
        position,
        next,
    )?;
    let mut r = index(
        edit,
        &right,
        IndexMode::LeftJoin {
            types: &types,
            optional_payload: true,
        },
        position,
        next,
    )?;
    operators.extend([l.operator, r.operator]);
    l.operator = unary(edit, l.operator, OperatorKind::Differentiate)?;
    r.operator = unary(edit, r.operator, OperatorKind::Differentiate)?;
    operators.extend([l.operator, r.operator]);
    let (join, row, output) = join_rows(edit, OperatorKind::LeftJoin, key, &l, &r, position, next)?;
    let integrated = unary(edit, join, OperatorKind::Integrate)?;
    operators.extend([join, integrated]);
    if !edit.same_type(row, result)? {
        return restore_result(edit, integrated, row, result, position, next);
    }
    let reference = edit.reference_type(row)?;
    let path = edit.variable(reference, next)?;
    let tuple = edit.dereference(path)?;
    let body = edit.clone_value(tuple)?;
    let function = edit.closure_from_variables(body, &[path])?;
    let last = edit.append_operator(
        edit.circuit().root_id(),
        integrated,
        OperatorKind::Noop,
        &[port(integrated)],
        [("outputType", edge(output)), ("function", edge(function))],
    )?;
    Ok((last, output))
}
