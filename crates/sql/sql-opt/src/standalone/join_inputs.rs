//! Push row projections into a join and narrow the values stored in its indexes.
use super::map_inputs::{total_expression, total_projection};
use crate::{
    compose_indexed_projection, compose_projection,
    join_input::{project_join_values, JoinInputRewrite},
    stream_rewrites::body_members,
    CompositionError,
};
use feldera_sql_expr::{live_parameter_field_paths, SimplifyWarning};
use feldera_sql_ir::{
    Circuit, CircuitEditor, Error, ExpressionKind as Expr, Field, NodeId, OperatorKind as Op,
    OutputPort,
};
use std::collections::{BTreeMap, HashMap};

fn plain_join(kind: Option<Op>) -> bool {
    matches!(kind, Some(Op::Join | Op::StreamJoin | Op::StarJoin))
}

/// Build the next join's index directly in its producer. An already indexed
/// join can also absorb the permutation that reconstructs a grouped result.
pub(super) fn fold_indexed_outputs(
    circuit: Circuit,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, CompositionError> {
    fn accepts(producer: Op, indexed_reader: bool) -> bool {
        match producer {
            Op::JoinIndex | Op::LeftJoinIndex | Op::StarJoinIndex => true,
            Op::Join | Op::LeftJoin | Op::StarJoin => indexed_reader,
            _ => false,
        }
    }
    if !circuit.operators().any(|(_, op)| match op.operator_kind() {
        Some(Op::Nested) => true,
        Some(kind @ (Op::Map | Op::MapIndex)) => op.inputs().next().is_some_and(|port| {
            circuit
                .node(port.operator)
                .and_then(|n| n.operator_kind())
                .is_some_and(|producer| accepts(producer, kind == Op::MapIndex))
        }),
        _ => false,
    }) {
        return Ok(circuit);
    }
    let (circuit, fused) = crate::project_outputs::project_outputs_with(
        circuit,
        next,
        |projection, edit, before, after, warnings| {
            // Keep fallible expressions on their original side of consolidation.
            if accepts(projection.producer, projection.indexed)
                && total_projection(edit, before.into())?
                && total_projection(edit, after)?
                && crate::projection_composition::should_inline(edit, after, before.into())?
            {
                return projection
                    .compose_join(edit, before, after, warnings)
                    .map(Some);
            }
            Ok(None)
        },
    )?;
    warnings.extend(fused);
    Ok(crate::remove_dead_operators(circuit, next)?)
}

pub(super) fn narrow(
    circuit: Circuit,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    let members = body_members(&circuit)?;
    let readers = super::projection_readers(&circuit, &members)?;
    let mut edit = CircuitEditor::new(circuit);
    let mut forwarded = BTreeMap::<NodeId, OutputPort>::new();
    let mut at_slot = HashMap::<NodeId, Vec<NodeId>>::new();
    for &(_, reader) in &members {
        if plain_join(edit.node(reader)?.operator_kind()) {
            let indexes = narrow_indexes(&mut edit, reader, &readers, next, warnings)?;
            if !indexes.is_empty() {
                at_slot.insert(reader, indexes);
            }
            continue;
        }
        let map = edit.node(reader)?;
        if map.operator_kind() != Some(Op::Map) {
            continue;
        }
        let port = map
            .inputs()
            .next()
            .ok_or_else(|| Error::new("missing map input"))?;
        if readers.get(&port.operator) != Some(&1) {
            continue;
        }
        let join_port = forwarded.get(&port.operator).copied().unwrap_or(port);
        let join = edit.node(join_port.operator)?;
        if !plain_join(join.operator_kind()) {
            continue;
        }
        let before = join.edge("function")?;
        let after = map.edge("function")?;
        let output = map.edge("outputType")?;
        if !total_projection(&edit, before)? || !total_projection(&edit, after)? {
            continue;
        }
        match compose_projection(&mut edit, before, after, true, warnings) {
            Ok(Some(function)) => {
                edit.set_operator_field(
                    join_port.operator,
                    "function",
                    Field::Reference(function.into()),
                )?;
                edit.set_operator_field(
                    join_port.operator,
                    "outputType",
                    Field::Reference(output),
                )?;
                // Each projection changes the join at its own slot. Only the
                // indexes that lose more columns move with this projection.
                let mut operators =
                    narrow_indexes(&mut edit, join_port.operator, &readers, next, warnings)?;
                operators.push(join_port.operator);
                at_slot.insert(reader, operators);
                forwarded.insert(reader, join_port);
            }
            Ok(None) | Err(CompositionError::BindingConflict { .. }) => {}
            Err(CompositionError::Ir(error)) => return Err(error),
        }
    }
    let mut last_slot = HashMap::new();
    for &(_, slot) in &members {
        if let Some(operators) = at_slot.get(&slot) {
            last_slot.extend(operators.iter().map(|&op| (op, slot)));
        }
    }
    for body in members.chunk_by(|a, b| a.0 == b.0) {
        if !body.iter().any(|(_, id)| at_slot.contains_key(id)) {
            continue;
        }
        let mut order = Vec::with_capacity(body.len());
        for &(_, id) in body {
            if let Some(operators) = at_slot.get(&id) {
                order.extend(operators.iter().copied().filter(|op| last_slot[op] == id));
            }
            if !last_slot.contains_key(&id) {
                order.push(id);
            }
        }
        edit.order_body_operators(body[0].0, &order)?;
    }
    Ok(edit.finish_forwarding(&forwarded)?.circuit)
}

fn can_narrow_index(edit: &CircuitEditor, closure: NodeId) -> Result<bool, Error> {
    // The projection copies every key field once in its original order. Only
    // the value can lose fields, so a fallible expression in a constructed key
    // still runs even when the join stores an empty value.
    let body = edit.expression(edit.node(closure)?.edge("body")?)?;
    if edit.expr_kind(body)? == Expr::RawTuple {
        let fields = edit.node(body.into())?.edges("fields")?;
        if let [key, value] = fields.as_slice() {
            if edit.expr_kind(edit.expression(*key)?)? == Expr::Tuple {
                return total_expression(edit, *value);
            }
        }
    }
    total_projection(edit, closure)
}

/// A shared index retains its original layout for its other readers. Install
/// the narrowed index functions together with their rebound join closure.
fn narrow_indexes(
    edit: &mut CircuitEditor,
    id: NodeId,
    readers: &HashMap<NodeId, usize>,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Vec<NodeId>, Error> {
    let join = edit.node(id)?;
    let function = join.edge("function")?;
    let inputs: Vec<_> = join.inputs().collect();
    let Some(paths) = live_parameter_field_paths(edit.circuit(), function)? else {
        return Ok(Vec::new());
    };
    let mut pairs = Vec::with_capacity(inputs.len());
    let mut functions = Vec::with_capacity(inputs.len());
    for input in &inputs {
        let index = edit.node(input.operator)?;
        if index.operator_kind() != Some(Op::MapIndex) || readers.get(&input.operator) != Some(&1) {
            return Ok(Vec::new());
        }
        let closure = index.edge("function")?;
        if !can_narrow_index(edit, closure)? {
            return Ok(Vec::new());
        }
        functions.push(closure);
        let stream = index.edge("outputType")?;
        let key = edit.type_id(edit.node(stream)?.edge("keyType")?)?;
        if edit.type_kind(key)? != feldera_sql_ir::TypeKind::Tuple {
            return Ok(Vec::new());
        }
        pairs.push(super::borrowed_pair(edit, stream)?.into());
    }
    let JoinInputRewrite::Narrowed {
        inputs: projections,
        reader,
        ..
    } = project_join_values(edit, function, &pairs, None, paths, next, || Ok(None))?
    else {
        return Ok(Vec::new());
    };
    let mut replacements = Vec::new();
    for ((port, before), projection) in inputs.iter().zip(functions).zip(projections) {
        let Some(projection) = projection else {
            continue;
        };
        let Some(projected) =
            compose_indexed_projection(edit, before, projection.into(), true, next, warnings)?
        else {
            return Ok(Vec::new());
        };
        let body = edit.expression(edit.node(projected.into())?.edge("body")?)?;
        let output = edit.indexed_zset_from_pair(edit.expression_type(body)?)?;
        replacements.push((port.operator, projected, output));
    }
    let indexes = replacements.iter().map(|(id, _, _)| *id).collect();
    for (index, projected, output) in replacements {
        edit.set_operator_field(index, "function", Field::Reference(projected.into()))?;
        edit.set_operator_field(index, "outputType", Field::Reference(output.into()))?;
    }
    edit.set_operator_field(id, "function", Field::Reference(reader.into()))?;
    Ok(indexes)
}
