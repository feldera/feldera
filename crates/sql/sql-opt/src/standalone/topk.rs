//! Keep the partition key, sort columns and projected output of a bounded window.
use super::{borrowed_pair, map_inputs::total_projection, projection_readers};
use crate::{
    aggregate_projection::project_indexed_reader, compose_indexed_projection, display_type,
    project_topk_comparators, stream_rewrites::body_members, topk_compared_fields,
    trim_topk_projection, FieldRewriteError, IndexedValueUse,
};
use feldera_sql_expr::{live_parameter_field_paths, SimplifyWarning};
use feldera_sql_ir::{
    Circuit, CircuitEditor, Error, Field, NodeId, OperatorKind as Op, OutputPort,
};
use std::collections::{BTreeMap, HashMap};

pub(super) fn narrow(
    circuit: Circuit,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    let members = body_members(&circuit)?;
    if !members
        .iter()
        .any(|&(_, id)| circuit.node(id).and_then(|op| op.operator_kind()) == Some(Op::IndexedTopK))
    {
        return Ok(circuit);
    }
    let readers = projection_readers(&circuit, &members)?;
    let mut edit = CircuitEditor::new(circuit);
    let mut moved = HashMap::new();
    for &(_, id) in &members {
        let map = edit.node(id)?;
        if !matches!(map.operator_kind(), Some(Op::Map | Op::MapIndex)) {
            continue;
        }
        let input = map
            .inputs()
            .next()
            .ok_or_else(|| Error::new("missing ranked map input"))?;
        let top = edit.node(input.operator)?;
        if top.operator_kind() != Some(Op::IndexedTopK) || readers.get(&input.operator) != Some(&1)
        {
            continue;
        }
        let producer = top.edge("outputProducer")?;
        let reader = map.edge("function")?;
        let old_output = top.edge("outputType")?;
        if !total_projection(&edit, producer)?
            || live_parameter_field_paths(edit.circuit(), reader)?.is_none()
        {
            continue;
        }
        let Some([producer, reader]) = trim_topk_projection(&mut edit, producer, reader)? else {
            continue;
        };
        let key = edit.type_id(edit.node(old_output)?.edge("keyType")?)?;
        let function = edit.expression_type(producer)?;
        let value = edit.type_id(edit.node(function.into())?.edge("resultType")?)?;
        let output = edit.indexed_zset_type(old_output, key, value)?;
        edit.set_operator_field(
            input.operator,
            "outputType",
            Field::Reference(output.into()),
        )?;
        edit.set_operator_field(
            input.operator,
            "outputProducer",
            Field::Reference(producer.into()),
        )?;
        edit.set_operator_field(id, "function", Field::Reference(reader.into()))?;
        moved.insert(id, vec![input.operator]);
    }
    let members = if moved.is_empty() {
        members
    } else {
        crate::stream_rewrites::place_at_readers(&mut edit, &members, &moved)?;
        body_members(edit.circuit())?
    };
    let mut replacements = BTreeMap::new();
    let mut indexes = Vec::new();
    let mut insertions = HashMap::new();
    for &(body, top) in &members {
        if edit.node(top)?.operator_kind() == Some(Op::IndexedTopK) {
            if let Some((source, index)) =
                narrow_input(&mut edit, body, top, &readers, next, warnings)?
            {
                replacements.insert(
                    source,
                    OutputPort {
                        operator: index,
                        number: 0,
                    },
                );
                indexes.push((source, top, index));
                insertions.insert(top, index);
            }
        }
    }
    if indexes.is_empty() {
        return edit.finish();
    }

    // Keep the SQL origins of both the partition projection and the window.
    // The old index stays in the arena until the writer relocates its definitions.
    let mut origins = edit.circuit().provenance()?;
    let updates = indexes
        .into_iter()
        .map(|(source, top, index)| Ok((index, origins.fuse_origins(index, source, top)?)))
        .collect::<Result<Vec<_>, Error>>()?;
    for (index, origin) in updates {
        edit.set_intermediate_origin(index, origin)?;
    }
    crate::stream_rewrites::place_insertions(&mut edit, &members, |id| {
        insertions.get(&id).copied()
    })?;
    Ok(edit.finish_forwarding(&replacements)?.circuit)
}

fn narrow_input(
    edit: &mut CircuitEditor,
    body: NodeId,
    top: NodeId,
    readers: &HashMap<NodeId, usize>,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Option<(NodeId, NodeId)>, Error> {
    let op = edit.node(top)?;
    let source = op
        .inputs()
        .next()
        .ok_or_else(|| Error::new("missing ranked input"))?
        .operator;
    let index = edit.node(source)?;
    if index.operator_kind() != Some(Op::MapIndex) || readers.get(&source) != Some(&1) {
        return Ok(None);
    }
    let before = index.edge("function")?;
    if !total_projection(edit, before)? {
        return Ok(None);
    }
    let stream = index.edge("outputType")?;
    let producer = op.edge("outputProducer")?;
    let equality = op.edge("equalityComparator")?;
    let orders = [
        op.edge("function")?,
        edit.node(equality)?.edge("comparator")?,
    ];
    let Some(compared) = topk_compared_fields(edit, orders)? else {
        return Ok(None);
    };
    let Some(paths) = live_parameter_field_paths(edit.circuit(), producer)? else {
        return Ok(None);
    };
    let [_, paths] = paths
        .try_into()
        .map_err(|_| Error::new("rank producer needs a rank and a row"))?;
    let uses = IndexedValueUse::TopK {
        paths,
        compared_columns: compared.into_iter().collect(),
    };
    let pair = borrowed_pair(edit, stream)?;
    let plan = match project_indexed_reader(None, edit, producer, pair, uses, next, warnings) {
        Ok(Some(plan)) => plan,
        Ok(None) | Err(FieldRewriteError::Binding(_)) => return Ok(None),
        Err(FieldRewriteError::InvalidIr(error)) => return Err(error),
    };
    let Some(projected) =
        compose_indexed_projection(edit, before, plan.projection.into(), true, next, warnings)?
    else {
        return Ok(None);
    };
    let function = edit.expression_type(projected)?;
    let pair = edit.type_id(edit.node(function.into())?.edge("resultType")?)?;
    let output = edit.indexed_zset_from_pair(pair)?;
    let row = edit.type_id(edit.node(output.into())?.edge("elementType")?)?;
    let Some(name) = display_type(edit.circuit(), row.into())? else {
        return Ok(None);
    };
    let comparators = project_topk_comparators(edit, orders, row, &name, &plan.used)?;
    let [rank, ties] = comparators.as_slice() else {
        return Err(Error::new("expected two TopK comparators"));
    };
    let equality =
        edit.derive_inner(equality, [("comparator", Field::Reference((*ties).into()))])?;
    let inputs = edit.node(source)?.inputs().collect::<Vec<_>>();
    let index = edit.append_operator(
        body,
        top,
        Op::MapIndex,
        &inputs,
        [
            ("function", Field::Reference(projected.into())),
            ("outputType", Field::Reference(output.into())),
        ],
    )?;
    edit.copy_annotations(source, index)?;
    edit.set_operator_field(top, "outputProducer", Field::Reference(plan.reader.into()))?;
    edit.set_operator_field(top, "function", Field::Reference((*rank).into()))?;
    edit.set_operator_field(top, "equalityComparator", Field::Reference(equality))?;
    Ok(Some((source, index)))
}
