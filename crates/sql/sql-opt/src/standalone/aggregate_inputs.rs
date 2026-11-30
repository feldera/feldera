//! Narrow the indexed rows held by snapshot aggregates before building their traces.
use crate::{
    aggregate_groups::row_parameters,
    aggregate_input::{
        aggregate_binding_issue, aggregate_input_mask, project_aggregate_input, AggregateInput,
    },
    compose_indexed_projection,
    input_fields::ParameterPaths,
    stream_rewrites::body_members,
};
use feldera_sql_expr::{copy_expression, live_field_dependencies, SimplifyWarning};
use feldera_sql_ir::{
    Circuit, CircuitEditor, Error, ExpressionKind as Expr, Field, InnerKind, NodeId,
    OperatorKind as Op,
};
use std::collections::BTreeSet;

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

pub(super) fn narrow(
    circuit: Circuit,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    let members = body_members(&circuit)?;
    let readers = super::projection_readers(&circuit, &members)?;
    let mut edit = CircuitEditor::new(circuit);
    for (_, aggregate) in members {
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
    }
    edit.finish()
}
