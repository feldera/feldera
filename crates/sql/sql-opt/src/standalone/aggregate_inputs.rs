//! Narrow the indexed rows held by snapshot aggregates before building their traces.
use crate::{
    aggregate_groups::row_parameters,
    aggregate_input::{
        aggregate_binding_issue, aggregate_input_mask, project_aggregate_input, AggregateInput,
    },
    aggregate_projection::{narrow_aggregate_list, select_aggregate_fields},
    compose_indexed_projection,
    input_fields::ParameterPaths,
    stream_rewrites::{body_members, place_at_readers},
};
use feldera_sql_expr::{copy_expression, live_field_dependencies, SimplifyWarning};
use feldera_sql_ir::{
    Circuit, CircuitEditor, Error, ExpressionKind as Expr, Field, InnerKind, NodeId,
    OperatorKind as Op,
};
use std::collections::{BTreeSet, HashMap};

fn component_reads(circuit: &Circuit, parts: &[NodeId]) -> Result<Option<ParameterPaths>, Error> {
    let mut reads = Vec::with_capacity(parts.len());
    for &part in parts {
        let component = circuit.node(part).expect("aggregate component");
        let mut paths = BTreeSet::new();
        for &(field, slot) in row_parameters(component)? {
            let Some(mut parameters) = live_field_dependencies(circuit, component.edge(field)?)?
            else {
                return Ok(None);
            };
            if slot >= parameters.len() {
                return Err(Error::new("missing aggregate row parameter"));
            }
            paths.extend(parameters.swap_remove(slot));
        }
        reads.push(paths);
    }
    Ok(Some(reads))
}

fn elidable_component(edit: &CircuitEditor, id: NodeId) -> Result<bool, Error> {
    let part = edit.node(id)?;
    match part.inner_kind() {
        Some(InnerKind::Expression(Expr::LinearAggregate)) => {
            return Ok(
                super::map_inputs::total_projection(edit, part.edge("map")?)?
                    && super::map_inputs::total_projection(edit, part.edge("postProcess")?)?,
            );
        }
        Some(InnerKind::Expression(Expr::MinMaxAggregate)) => {
            if !super::map_inputs::total_projection(edit, part.edge("comparedValue")?)? {
                return Ok(false);
            }
        }
        Some(InnerKind::Expression(Expr::NonLinearAggregate)) => {
            let semigroup = edit.node(part.edge("semigroup")?)?;
            if !matches!(
                semigroup.data("name").and_then(|v| v.as_str()),
                Some("MinSemigroup" | "MaxSemigroup")
            ) {
                return Ok(false);
            }
        }
        _ => return Ok(false),
    }
    if part.field("postProcess").and_then(Field::node_id).is_some() {
        return Ok(false);
    }
    let increment = edit.node(edit.node(part.edge("increment")?)?.edge("body")?)?;
    if let Some(condition) = increment.field("condition").and_then(Field::node_id) {
        if !super::map_inputs::total_expression(edit, condition)? {
            return Ok(false);
        }
    }
    Ok(matches!(
        increment.data("opcode").and_then(|op| op.as_str()),
        Some("AGG_MIN" | "AGG_MAX")
    ) && super::map_inputs::total_expression(edit, increment.edge("right")?)?)
}

/// Drop unreferenced aggregate components before they expand into separate
/// traces. Keep each grouping key, including groups whose value becomes empty.
fn prune_outputs(
    edit: &mut CircuitEditor,
    members: &[(NodeId, NodeId)],
    readers: &HashMap<NodeId, usize>,
) -> Result<HashMap<NodeId, Vec<NodeId>>, Error> {
    let mut moved = HashMap::new();
    'reader: for &(_, reader) in members {
        let op = edit.node(reader)?;
        if !matches!(op.operator_kind(), Some(Op::Map | Op::MapIndex)) {
            continue;
        }
        let aggregate = op
            .inputs()
            .next()
            .ok_or_else(|| Error::new("missing map input"))?
            .operator;
        let producer = edit.node(aggregate)?;
        if producer.operator_kind() != Some(Op::StreamAggregate)
            || readers.get(&aggregate) != Some(&1)
        {
            continue;
        }
        let Some(list) = producer.field("aggregate").and_then(Field::node_id) else {
            continue;
        };
        let Some(empty) = edit
            .node(list)?
            .field("cachedEmptySetResult")
            .and_then(Field::node_id)
        else {
            continue;
        };
        let function = op.edge("function")?;
        let Some(paths) = feldera_sql_expr::live_parameter_field_paths(edit.circuit(), function)?
        else {
            continue;
        };
        let [mut paths] = paths
            .try_into()
            .map_err(|_| Error::new("aggregate reader requires one parameter"))?;
        paths.insert(vec![0]);
        let layout = crate::row_projection::RowProjection::new(edit, function, &paths)?;
        let used = layout.used_value_fields()?;
        if !used.contains(&false) {
            continue;
        }
        let parts = edit.node(list)?.edges("aggregates")?;
        if used.len() != parts.len() {
            return Err(Error::new("aggregate output arity differs from its reader"));
        }
        for (&keep, part) in used.iter().zip(parts) {
            if !keep && !elidable_component(edit, part)? {
                continue 'reader;
            }
        }
        let output = producer.edge("outputType")?;
        let key = edit.node(output)?.edge("keyType")?;
        let Some((retained, empty)) = select_aggregate_fields(edit, empty, used)? else {
            continue;
        };
        let narrowed = narrow_aggregate_list(edit, list, &retained, empty)?;
        let value = edit.expression_type(empty)?;
        let output = edit.indexed_zset_type(output, edit.type_id(key)?, value)?;
        let rebound = layout.rebind(edit, function)?;
        edit.set_operator_field(aggregate, "outputType", Field::Reference(output.into()))?;
        edit.set_operator_field(aggregate, "aggregate", Field::Reference(narrowed))?;
        edit.set_operator_field(reader, "function", Field::Reference(rebound.into()))?;
        moved.insert(reader, vec![aggregate]);
    }
    Ok(moved)
}

pub(super) fn narrow(
    circuit: Circuit,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    let members = body_members(&circuit)?;
    let readers = super::projection_readers(&circuit, &members)?;
    let mut edit = CircuitEditor::new(circuit);
    let mut moved = prune_outputs(&mut edit, &members, &readers)?;
    for &(_, aggregate) in &members {
        let op = edit.node(aggregate)?;
        if op.operator_kind() != Some(Op::StreamAggregate) {
            continue;
        }
        let Some(list) = op.field("aggregate").and_then(Field::node_id) else {
            continue;
        };
        let Some(input) = op.inputs().next() else {
            return Err(Error::new("missing stream aggregate input"));
        };
        let index = edit.node(input.operator)?;
        if index.operator_kind() != Some(Op::MapIndex) || readers.get(&input.operator) != Some(&1) {
            continue;
        }
        let function = index.edge("function")?;
        if !super::map_inputs::total_projection(&edit, function)? {
            continue;
        }
        let stream = index.edge("outputType")?;
        let list = edit.node(list)?;
        let Some(empty) = list.field("cachedEmptySetResult").and_then(Field::node_id) else {
            continue;
        };
        let variable = list.edge("rowVar")?;
        let row = edit.type_id(edit.node(variable)?.edge("type")?)?;
        let mut parts = list.edges("aggregates")?;
        let Some(reads) = component_reads(edit.circuit(), &parts)? else {
            continue;
        };
        let Some(used) = aggregate_input_mask(edit.circuit(), row, reads)? else {
            continue;
        };
        // MIN/MAX uses the selected value in two closures with different row
        // parameters. Isolate the increment's uses before rebinding their fields.
        for part in &mut parts {
            let component = edit.node(*part)?;
            if matches!(
                component.inner_kind(),
                Some(InnerKind::Expression(Expr::MinMaxAggregate))
            ) {
                let increment = component.edge("increment")?;
                let increment = copy_expression(&mut edit, increment)?;
                *part = edit.derive_inner(*part, [("increment", Field::Reference(increment))])?;
            }
        }
        if aggregate_binding_issue(edit.circuit(), &parts)?.is_some() {
            continue;
        }
        let pair = super::borrowed_pair(&mut edit, stream)?;
        let plan = project_aggregate_input(
            &mut edit,
            AggregateInput {
                pair,
                row,
                components: &parts,
            },
            used,
            next,
            warnings,
        )?;
        let Some(projected) = compose_indexed_projection(
            &mut edit,
            function,
            plan.projection.into(),
            true,
            next,
            warnings,
        )?
        else {
            continue;
        };
        let body = edit.expression(edit.node(projected.into())?.edge("body")?)?;
        let output = edit.indexed_zset_from_pair(edit.expression_type(body)?)?;
        let list = plan.aggregate_list(&mut edit, variable, empty)?;
        // OptimizeProjections copies the original index's annotations when it
        // fuses the temporary value projection introduced by RemoveUnusedFields.
        edit.set_operator_field(
            input.operator,
            "function",
            Field::Reference(projected.into()),
        )?;
        edit.set_operator_field(
            input.operator,
            "outputType",
            Field::Reference(output.into()),
        )?;
        edit.set_operator_field(aggregate, "aggregate", Field::Reference(list))?;
        moved.insert(aggregate, vec![input.operator]);
    }
    place_at_readers(&mut edit, &members, &moved)?;
    edit.finish()
}
