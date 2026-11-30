//! Physical lowering for the classic typed-handle back end. The input is the
//! bound snapshot circuit. Its physical sources and sinks exchange deltas.
mod system;

use crate::{
    build_nested_operators, eliminate_dead_code, expand_aggregate_zero, incrementalize,
    remove_redundant_integrates, resolve_view_references, ViewResolution,
};
use feldera_sql_ir::{
    BodyOrder, Circuit, CircuitEditor, Error, ExpressionKind, Field, NodeId, OperatorKind as Op,
    TypeKind,
};

pub fn lower_for_rust_handles(circuit: Circuit, next: &mut u64) -> Result<Circuit, Error> {
    let circuit = system::system_inputs(circuit, next)?;
    let circuit = match resolve_view_references(&circuit)? {
        ViewResolution::Valid(plan) => plan.apply(circuit, next)?,
        ViewResolution::UndeclaredRecursion { message, .. } => return Err(Error::new(message)),
    };
    let nested = build_nested_operators(circuit, next)?;
    if nested.diagnostics.late_column.is_some() {
        return Err(Error::new("LATENESS on a recursive view"));
    }
    let circuit = eliminate_dead_code(nested.circuit, next, false)?.circuit;
    let hoists: Vec<_> = crate::stream_rewrites::body_members(&circuit)?
        .into_iter()
        .filter(|&(body, id)| {
            body != circuit.root_id()
                && circuit.node(id).and_then(|n| n.operator_kind()) == Some(Op::AggregateZero)
        })
        .map(|(_, id)| id)
        .collect();
    let circuit = expand_aggregate_zero(circuit, next, &hoists)?;
    let circuit = incrementalize(circuit, next)?;
    // In particular, a recursive fixed point must consume changes at each
    // inner tick. A snapshot integral kept alive in the loop never quiesces.
    let circuit = crate::push_integrals(circuit, next)?;
    let circuit = remove_redundant_integrates(circuit, next)?;
    let circuit = eliminate_dead_code(circuit, next, false)?.circuit;
    let order = circuit.operator_order(BodyOrder::Postorder)?;
    let mut edit = CircuitEditor::new(circuit);
    let mut warnings = Vec::new();
    for id in order {
        let op = edit.node(id)?;
        let kind = op.operator_kind();
        if kind == Some(Op::FlatMap) {
            let function = op.edge("function")?;
            if edit.expr_kind(edit.expression(function)?)? == ExpressionKind::Flatmap {
                let closure = edit.node(function)?.edge("collectionExpression")?;
                let ty = edit.node(edit.node(closure)?.edge("body")?)?.edge("type")?;
                let args = edit.node(ty)?.edges("typeArgs")?;
                let element = match (edit.type_kind(edit.type_id(ty)?)?, args.as_slice()) {
                    (TypeKind::Array, [element]) => edit.type_id(*element)?,
                    (TypeKind::Map, [key, value]) => edit.tuple_type(ty, false, [*key, *value])?,
                    _ => return Err(Error::new("UNNEST expects an array or map")),
                };
                let function =
                    crate::lower_flatmap(&mut edit, function, element, next, &mut warnings)?;
                edit.install_lowered_function(id, function)?;
            }
        } else if matches!(kind, Some(Op::StreamAggregate | Op::Aggregate)) {
            if let Some(list) = op
                .field("aggregate")
                .or_else(|| op.field("aggregateList"))
                .and_then(Field::node_id)
            {
                let empty = edit.tuple_type(list, false, [])?;
                let fold =
                    crate::lower_aggregate_fold(&mut edit, list, Some(empty), next, &mut warnings)?;
                edit.install_lowered_function(id, fold)?;
            }
        }
        for field in ["function", "outputProducer", "init"] {
            let Some(root) = edit.node(id)?.field(field).and_then(Field::node_id) else {
                continue;
            };
            if !matches!(
                edit.node(root)?.inner_kind(),
                Some(feldera_sql_ir::InnerKind::Expression(_))
            ) {
                continue;
            }
            let adjusted = feldera_sql_expr::adjust_index_root(&mut edit, root)?;
            let expr = edit.expression(adjusted)?;
            let prepared = feldera_sql_expr::prepare_column_default_with_warnings(
                &mut edit,
                expr,
                next,
                Some(&mut warnings),
            )?;
            if NodeId::from(prepared) != root {
                edit.set_operator_field(id, field, Field::Reference(prepared.into()))?;
            }
        }
    }
    edit.finish()
}
