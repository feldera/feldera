//! Index each input by its equality key, then rebuild the joined row from the
//! shared key and both payloads. All three closures borrow their arguments.
mod full;
mod index;
mod left;

use index::{index, Index, IndexMode, Input, KeyColumn, KeyFilter};

use super::{KeyNulls, Predicate};
use crate::{
    closure::{edge, located},
    source_table::Ids,
    view::Stream,
    Error,
};
use feldera_sql_ir::{
    CircuitEditor, ExpressionId, Field, NodeId, OperatorKind, OutputPort, TypeId,
};
use feldera_sql_rel_model::relation_properties::JoinKind;
use serde_json::{json, Value};

pub(super) fn port(operator: NodeId) -> OutputPort {
    OutputPort {
        operator,
        number: 0,
    }
}

fn variable(
    edit: &mut CircuitEditor,
    row: TypeId,
    next: &mut u64,
    position: &Value,
) -> Result<ExpressionId, Error> {
    let reference = edit.reference_type(row)?;
    let path = edit.variable(reference, next)?;
    located(edit, path, position)
}

/// Reapply the SQL result nullability to key columns after rebuilding the row
/// from a nonnullable index. Each arm keeps the declared type of its own key.
fn restore_result(
    edit: &mut CircuitEditor,
    input: NodeId,
    input_row: TypeId,
    output_row: TypeId,
    position: &Value,
    next: &mut u64,
) -> Result<(NodeId, TypeId), Error> {
    let path = variable(edit, input_row, next, position)?;
    let columns = edit.node(output_row.into())?.edges("tupFields")?;
    let mut fields = Vec::with_capacity(columns.len());
    for (index, target) in columns.into_iter().enumerate() {
        let row = edit.dereference(path)?;
        let field = edit.tuple_field(row, index)?;
        let field = edit.clone_if_needed(field)?;
        fields.push(edit.cast(path.into(), field, edit.type_id(target)?)?);
    }
    let body = edit.tuple_expr(path.into(), false, &fields)?;
    let function = edit.closure_from_variables(body, &[path])?;
    let output = edit.zset_type(output_row)?;
    let map = edit.append_operator(
        edit.circuit().root_id(),
        input,
        OperatorKind::Map,
        &[port(input)],
        [("outputType", edge(output)), ("function", edge(function))],
    )?;
    Ok((map, output))
}

fn join_rows(
    edit: &mut CircuitEditor,
    kind: OperatorKind,
    key_type: TypeId,
    left: &Index,
    right: &Index,
    position: &Value,
    next: &mut u64,
) -> Result<(NodeId, TypeId, TypeId), Error> {
    let key = variable(edit, key_type, next, position)?;
    let left_data = variable(edit, left.payload, next, position)?;
    let right_data = variable(edit, right.payload, next, position)?;
    let mut fields = Vec::with_capacity(left.width + right.width);
    left.append_fields(edit, key, left_data, &mut fields)?;
    right.append_fields(edit, key, right_data, &mut fields)?;
    let tuple = edit.tuple_expr(key.into(), false, &fields)?;
    let function = edit.closure_from_variables(tuple, &[key, left_data, right_data])?;
    let output = edit.zset_type(edit.expression_type(tuple)?)?;
    let join = edit.append_operator(
        edit.circuit().root_id(),
        left.operator,
        kind,
        &[port(left.operator), port(right.operator)],
        [
            ("outputType", edge(output)),
            ("function", edge(function)),
            ("balanced", Field::Data(false.into())),
        ],
    )?;
    Ok((join, edit.expression_type(tuple)?, output))
}

struct Matched {
    last: NodeId,
    output: TypeId,
    pairs: NodeId,
    row_reference: TypeId,
}

fn matched_rows(
    edit: &mut CircuitEditor,
    ids: &mut Ids,
    inputs: [&Index; 2],
    predicate: &Predicate,
    result_row: Option<TypeId>,
    next: &mut u64,
    operators: &mut Vec<NodeId>,
) -> Result<Matched, Error> {
    let position = &predicate.position;
    let [left, right] = inputs;
    let (join, input_row, output) = join_rows(
        edit,
        OperatorKind::StreamJoin,
        left.key,
        left,
        right,
        position,
        next,
    )?;
    operators.push(join);
    let pairs = if !predicate.tests.pair.is_empty() {
        let filter = super::residual::filter(
            edit,
            ids,
            join,
            &predicate.tests.pair,
            0,
            Some(position),
            next,
        )?;
        operators.push(filter);
        filter
    } else {
        join
    };
    // Folding the literal TRUE removes its filter but still allocates a variable.
    if predicate.is_unconditional() {
        CircuitEditor::next_variable_name(next)?;
    }
    let (last, output) = match result_row {
        Some(row) if !edit.same_type(input_row, row)? => {
            let (map, stream) = restore_result(edit, pairs, input_row, row, position, next)?;
            operators.push(map);
            (map, stream)
        }
        _ => (pairs, output),
    };
    // visitJoin also allocates a row variable for the outer-join branches.
    CircuitEditor::next_variable_name(next)?;
    Ok(Matched {
        last,
        output,
        pairs,
        row_reference: edit.reference_type(input_row)?,
    })
}

pub(super) fn lower(
    checkpoint: &mut Value,
    ids: &mut Ids,
    inputs: [&Stream; 2],
    kind: JoinKind,
    predicate: &Predicate,
    origin: &Value,
    cast_types: Vec<Value>,
) -> Result<(u64, u64), Error> {
    let input_id = |stream: &Stream| {
        stream
            .operator
            .as_u64()
            .ok_or_else(|| Error("missing join input operator".into()))
    };
    let ports = [input_id(inputs[0])?, input_id(inputs[1])?];
    let mut fragment = ids.operators.fragment_with_shared_payloads(
        &mut checkpoint["circuit"],
        &ports,
        cast_types,
    )?;
    let edit = &mut fragment.editor;
    let mut roots = fragment.roots.iter().copied();
    let result_row = roots.next().map(|id| edit.type_id(id)).transpose()?;
    let mut left_keys = Vec::with_capacity(predicate.keys.len());
    let mut right_keys = Vec::with_capacity(predicate.keys.len());
    for key in &predicate.keys {
        let common_type = if key.nulls == KeyNulls::Filter {
            let ty = edit.type_id(roots.next().expect("one type per narrowed key"))?;
            Some(edit.with_nullability(ty, false)?)
        } else {
            None
        };
        let column = |index| KeyColumn {
            index,
            position: &key.position,
            common_type,
            match_nulls: key.nulls == KeyNulls::Match,
        };
        left_keys.push(column(key.left));
        right_keys.push(column(key.right));
    }
    let mut next = checkpoint["next_generated_name"]
        .as_u64()
        .ok_or_else(|| Error("missing generated name counter".into()))?;
    let position = &predicate.position;
    let mut operators = Vec::new();
    let mut left = Input::read(edit, inputs[0], &left_keys)?;
    let mut right = Input::read(edit, inputs[1], &right_keys)?;
    let original = [left, right];
    let left_width = edit.node(left.row.into())?.edges("tupFields")?.len();
    for (input, tests, offset) in [
        (&mut left, &predicate.tests.left, 0),
        (&mut right, &predicate.tests.right, left_width),
    ] {
        if !tests.is_empty() {
            input.operator =
                super::residual::filter(edit, ids, input.operator, tests, offset, None, &mut next)?;
            operators.push(input.operator);
        }
    }
    for input in [&mut left, &mut right] {
        operators.extend(input.filter_keys(edit, KeyFilter::NonNull, position, &mut next)?);
    }
    let left = index(edit, &left, IndexMode::Equality, position, &mut next)?;
    let filtered_right = right;
    let right = index(edit, &right, IndexMode::Equality, position, &mut next)?;
    operators.extend([left.operator, right.operator]);
    let (last, output) = if kind == JoinKind::Left
        && predicate.tests.left.is_empty()
        && predicate.tests.pair.is_empty()
    {
        left::lower(
            edit,
            [original[0], filtered_right],
            predicate.is_unconditional(),
            result_row.expect("left join has a declared result"),
            position,
            &mut next,
            &mut operators,
        )?
    } else {
        let indexes = [&left, &right];
        let matched = matched_rows(
            edit,
            ids,
            indexes,
            predicate,
            result_row,
            &mut next,
            &mut operators,
        )?;
        let ty = matched.output;
        let mut summands = vec![port(matched.last)];
        if matches!(kind, JoinKind::Full | JoinKind::Right | JoinKind::Left) {
            let mut unmatched = full::Unmatched {
                edit,
                result: result_row.expect("outer join has a declared result"),
                position,
                next: &mut next,
                operators: &mut operators,
            };
            summands.extend(unmatched.rows(kind, original, indexes, &predicate.tests, &matched)?);
        }
        let sum = edit.append_operator(
            edit.circuit().root_id(),
            matched.last,
            OperatorKind::Sum,
            &summands,
            [("outputType", edge(ty))],
        )?;
        (sum, ty)
    };
    let intermediate = ids.next_origin();
    let positions = if position["start_line_number"] == 0 {
        vec![]
    } else {
        vec![position]
    };
    let provenance = |id, kind, relation| json!({"id":id,"kind":kind,"position":position,"positions":positions,"relation":relation});
    edit.set_intermediate_origin(
        operators[0],
        Some(provenance(intermediate, "IntermediateRel", origin.clone())),
    )?;
    for &op in &operators[1..] {
        edit.set_intermediate_origin(op, Some(json!({"ref":intermediate})))?;
    }
    edit.set_intermediate_origin(
        last,
        Some(provenance(
            ids.next_origin(),
            "LastRel",
            json!({"ref":origin["id"]}),
        )),
    )?;
    operators.push(last);
    let last_inner = edit
        .circuit()
        .last_inner_id()
        .expect("join has an output type");
    let operators = ids.operators.emit_fragment(fragment, &operators)?;
    checkpoint["circuit"]["allOperators"]
        .as_array_mut()
        .expect("system operators")
        .extend(operators);
    checkpoint["next_generated_name"] = next.into();
    let (NodeId::Outer(op), NodeId::Inner(ty)) = (last, output.into()) else {
        unreachable!("typed join graph")
    };
    ids.after_subgraph(op, last_inner);
    Ok((op, ty))
}
