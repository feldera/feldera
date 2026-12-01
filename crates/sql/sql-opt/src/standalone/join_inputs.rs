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
    matches!(kind, Some(Op::Join | Op::StreamJoin | Op::StarJoin | Op::LeftJoin))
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
    mut circuit: Circuit,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    loop {
        let (trimmed, upstream_join) = narrow_once(circuit, next, warnings)?;
        if !upstream_join {
            return Ok(trimmed);
        }
        circuit = trimmed;
    }
}

fn narrow_once(
    circuit: Circuit,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<(Circuit, bool), Error> {
    let members = body_members(&circuit)?;
    let mut readers = super::projection_readers(&circuit, &members)?;
    let mut edit = CircuitEditor::new(circuit);
    let mut forwarded = BTreeMap::<NodeId, OutputPort>::new();
    let mut at_slot = HashMap::<NodeId, Vec<NodeId>>::new();
    for &(body, reader) in &members {
        if plain_join(edit.node(reader)?.operator_kind()) {
            let indexes = narrow_indexes(&mut edit, body, reader, &mut readers, next, warnings)?;
            if !indexes.is_empty() {
                at_slot.insert(reader, indexes);
            }
            continue;
        }
        let map = edit.node(reader)?;
        let Some(kind @ (Op::Map | Op::MapIndex)) = map.operator_kind() else {
            continue;
        };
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
        // An index needs the join's key and value columns. Project their union in
        // the join before narrowing its input traces, then build the index from
        // that smaller row.
        let (projection, output, indexed_reader) = if kind == Op::MapIndex {
            let Some(paths) = live_parameter_field_paths(edit.circuit(), after)? else {
                continue;
            };
            let [paths] = paths.as_slice() else {
                return Err(Error::new("expected one index input"));
            };
            let layout = crate::row_projection::RowProjection::new(&edit, after, paths)?;
            if !layout.has_unused_fields() {
                continue;
            }
            let projection = layout.project(&mut edit, next, !paths.is_empty())?;
            let output =
                crate::replace_projections::projected_type(&mut edit, projection.into(), Op::Map)?;
            let rebound = layout.rebind(&mut edit, after)?;
            (projection.into(), output.into(), Some(rebound))
        } else {
            (after, output, None)
        };
        match compose_projection(&mut edit, before, projection, true, warnings) {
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
                let mut operators = narrow_indexes(
                    &mut edit,
                    body,
                    join_port.operator,
                    &mut readers,
                    next,
                    warnings,
                )?;
                operators.push(join_port.operator);
                at_slot.insert(reader, operators);
                if let Some(rebound) = indexed_reader {
                    edit.set_operator_field(reader, "function", Field::Reference(rebound.into()))?;
                } else {
                    forwarded.insert(reader, join_port);
                }
            }
            Ok(None)
            | Err(
                CompositionError::BindingConflict { .. } | CompositionError::ShadowedParameter(_),
            ) => {}
            Err(CompositionError::Ir(error)) => return Err(error),
        }
    }
    let mut last_slot = HashMap::new();
    for &(_, slot) in &members {
        if let Some(operators) = at_slot.get(&slot) {
            last_slot.extend(operators.iter().map(|&op| (op, slot)));
        }
    }
    // A downstream join can discard fields from an index after its producer
    // has been visited. Revisit the upstream join only when its index shrank.
    let upstream_join = last_slot.keys().any(|id| {
        let index = edit.circuit().node(*id).expect("placed operator");
        index.operator_kind() == Some(Op::MapIndex)
            && index.inputs().any(|port| {
                plain_join(edit.circuit().node(port.operator).and_then(|op| op.operator_kind()))
            })
    });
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
    Ok((edit.finish_forwarding(&forwarded)?.circuit, upstream_join))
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
    body: NodeId,
    id: NodeId,
    readers: &mut HashMap<NodeId, usize>,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Vec<NodeId>, Error> {
    let join = edit.node(id)?;
    let function = join.edge("function")?;
    let mut inputs: Vec<_> = join.inputs().collect();
    let Some(paths) = live_parameter_field_paths(edit.circuit(), function)? else {
        return Ok(Vec::new());
    };
    let mut pairs = Vec::with_capacity(inputs.len());
    let mut functions = Vec::with_capacity(inputs.len());
    for input in &inputs {
        let index = edit.node(input.operator)?;
        if index.operator_kind() != Some(Op::MapIndex) {
            return Ok(Vec::new());
        }
        let closure = index.edge("function")?;
        if readers[&input.operator] > 1 {
            let source = index
                .inputs()
                .next()
                .ok_or_else(|| Error::new("missing index input"))?;
            if !super::map_inputs::total_on_input(edit, source.operator, closure)? {
                return Ok(Vec::new());
            }
        }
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
    for (slot, (before, projection)) in functions.into_iter().zip(projections).enumerate() {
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
        replacements.push((slot, projected, output));
    }
    let mut indexes = Vec::with_capacity(replacements.len());
    let mut copied = false;
    for (slot, projected, output) in replacements {
        let index = inputs[slot].operator;
        let fields = [
            ("outputType", Field::Reference(output.into())),
            ("function", Field::Reference(projected.into())),
        ];
        if readers[&index] > 1 {
            let source = edit
                .node(index)?
                .inputs()
                .next()
                .expect("validated index input");
            let copy = edit.append_operator(body, index, Op::MapIndex, &[source], fields)?;
            edit.copy_annotations(index, copy)?;
            inputs[slot].operator = copy;
            *readers.get_mut(&index).expect("counted join input") -= 1;
            *readers.entry(source.operator).or_default() += 1;
            readers.insert(copy, 1);
            copied = true;
        } else {
            for (name, field) in fields {
                edit.set_operator_field(index, name, field)?;
            }
        }
        indexes.push(inputs[slot].operator);
    }
    if copied {
        edit.rewire_inputs(id, &inputs)?;
    }
    edit.set_operator_field(id, "function", Field::Reference(reader.into()))?;
    Ok(indexes)
}
