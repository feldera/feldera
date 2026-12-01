//! Physical lowering from the bound snapshot circuit to incremental streams.
macro_rules! timed_pass {
    ($($name:ident)::+ ($($arg:expr),* $(,)?)) => {{
        // Use the function name without its module path.
        const LABEL: &str = *[$(stringify!($name)),+].last().unwrap();
        const REBUILD: &str = *[$(concat!("rebuild.pass.", stringify!($name))),+].last().unwrap();
        feldera_sql_ir::timing::in_pass(LABEL, REBUILD, || $($name)::+($($arg),*))
    }};
}

mod aggregate_inputs;
mod gen2;
mod input_usage;
mod join_inputs;
mod map_inputs;
mod system;
mod topk;
pub use gen2::optimize_gen2;

use crate::{
    build_nested_operators, eliminate_dead_code, expand_aggregate_zero, incrementalize,
    remove_redundant_integrates, resolve_view_references, ViewResolution,
};
use feldera_sql_expr::SimplifyWarning;
use feldera_sql_ir::{
    BodyOrder, Circuit, CircuitEditor, Error, ExpressionKind, Field, NodeId, OperatorKind as Op,
    OutputPort, TypeKind,
};

/// An internal recursive output is a reader even when its producer also feeds
/// another operator in the same body. Its element layout must stay intact.
fn projection_readers(
    circuit: &Circuit,
    members: &[(NodeId, NodeId)],
) -> Result<std::collections::HashMap<NodeId, usize>, Error> {
    let mut readers = crate::stream_rewrites::reader_counts(circuit, members);
    for &(_, id) in members {
        let op = circuit.node(id).expect("body member");
        if op.operator_kind() == Some(Op::Nested) {
            for port in op
                .array_fields("internalOutputs")?
                .iter()
                .filter_map(OutputPort::from_field)
            {
                *readers.entry(port.operator).or_default() += 1;
            }
        }
    }
    Ok(readers)
}

/// Indexed closures receive references to the key and value in a raw pair.
fn borrowed_pair(
    edit: &mut CircuitEditor,
    stream: NodeId,
) -> Result<feldera_sql_ir::TypeId, Error> {
    let key = edit.type_id(edit.node(stream)?.edge("keyType")?)?;
    let value = edit.type_id(edit.node(stream)?.edge("elementType")?)?;
    let fields = [edit.reference_type(key)?, edit.reference_type(value)?];
    edit.tuple_type(stream, true, fields.map(NodeId::from))
}

pub fn lower_for_rust_handles(circuit: Circuit, next: &mut u64) -> Result<Circuit, Error> {
    lower_classic_circuit(circuit, next, false)
}

/// Push projected fields into the snapshot branches while their join and
/// aggregate inputs are still visible. Both incremental backends use this
/// layout to determine which SQL input columns a pipeline consumes.
fn narrow_snapshot_inputs(
    circuit: Circuit,
    next: &mut u64,
    all_tables: bool,
    warnings: &mut Vec<feldera_sql_expr::SimplifyWarning>,
) -> Result<Circuit, Error> {
    // A filter after UNION ALL needs both its predicate and its reader's
    // columns. Only the resulting projection can move to the sum's inputs.
    let circuit = input_usage::trim_filters_after(circuit, next, &[Op::Sum])?;
    let circuit = map_inputs::project_sums(circuit, next)?;
    let circuit = join_inputs::narrow(circuit, next, warnings)?;
    let circuit = map_inputs::fuse(circuit, next, all_tables, warnings)?;
    // A shared join needs every field used by any branch. A separate map per
    // branch cannot push that common layout into the join's two indexes.
    let circuit = input_usage::trim_shared_join_filters(circuit, next)?;
    let circuit = crate::replace_projections::share_columns(
        circuit,
        next,
        Op::StreamJoin,
        |edit, _, function| map_inputs::total_projection(edit, function),
    )?;
    let circuit = map_inputs::split_reader_projections(circuit, next)?;
    let circuit = join_inputs::narrow(circuit, next, warnings)?;
    let circuit = input_usage::trim_join_filters(circuit, next, warnings)?;
    let circuit = input_usage::trim_projected_filters(circuit, next, warnings)?;
    aggregate_inputs::narrow(circuit, next, warnings)
}

/// Physical sources and sinks exchange changes. The manager also exposes unused input tables.
pub fn lower_classic_circuit(
    circuit: Circuit,
    next: &mut u64,
    all_tables: bool,
) -> Result<Circuit, Error> {
    optimize_classic(circuit, next, all_tables, false).map(|(circuit, _)| circuit)
}

/// Produce the physical circuit and the warnings published by a catalog workspace.
pub fn optimize_classic_workspace(
    circuit: Circuit,
    next: &mut u64,
) -> Result<(Circuit, Vec<SimplifyWarning>), Error> {
    optimize_classic(circuit, next, true, true)
}

fn optimize_classic(
    circuit: Circuit,
    next: &mut u64,
    all_tables: bool,
    report_warnings: bool,
) -> Result<(Circuit, Vec<SimplifyWarning>), Error> {
    let mut warnings = Vec::new();
    let circuit = timed_pass!(nested_snapshot(
        circuit,
        next,
        all_tables,
        system::ClockFilters::Join,
        &mut warnings,
    ))?;
    // Share the snapshot computations before incrementalization introduces
    // separate traces and integrals for each reader. Public sinks and
    // recursive view boundaries survive removal of intermediate views.
    let circuit = timed_pass!(crate::remove_views(
        circuit,
        crate::ViewRemoval::Ordinary {
            error_view: "error_view",
        },
        next,
    ))?;
    let circuit = timed_pass!(crate::sums::forward_unary_sums(circuit))?;
    let circuit = timed_pass!(crate::cse::share_before_field_pruning(circuit, next))?;
    let circuit = timed_pass!(narrow_snapshot_inputs(
        circuit,
        next,
        all_tables,
        &mut warnings
    ))?;
    let expanded = timed_pass!(expand_aggregates(circuit, next, "t_0"))?;
    warnings.extend(expanded.warnings);
    let circuit = expanded.circuit;
    let circuit = timed_pass!(delta_streams(circuit, next, all_tables, &mut warnings))?;
    let circuit = timed_pass!(map_inputs::fuse(circuit, next, all_tables, &mut warnings))?;
    let circuit = timed_pass!(input_usage::narrow_incremental_joins(
        circuit,
        next,
        all_tables,
        &mut warnings
    ))?;
    let circuit = timed_pass!(topk::narrow(circuit, next, &mut warnings))?;
    let circuit = timed_pass!(input_usage::mark_unused(circuit, &mut warnings))?;
    if report_warnings {
        warnings.extend(timed_pass!(crate::state_bounds::report::warnings(
            &circuit
        ))?);
    }
    let circuit = timed_pass!(project_filtered_inputs(
        circuit,
        next,
        all_tables,
        &mut warnings
    ))?;
    let circuit = timed_pass!(crate::remove_identity_operators(circuit, next))?;
    let circuit = timed_pass!(join_inputs::fold_indexed_outputs(
        circuit,
        next,
        &mut warnings
    ))
    .map_err(|e| Error::new(e.to_string()))?;
    let circuit = timed_pass!(crate::balance_joins(circuit, next))?;
    let circuit = timed_pass!(crate::cse::share_for_emission(circuit, next))?;
    let circuit = timed_pass!(fuse_unary_chains(circuit, next))?;
    let circuit = timed_pass!(lower_functions(circuit, next, false, &mut warnings))?;
    let circuit = timed_pass!(crate::remove_views(circuit, crate::ViewRemoval::All, next))?;
    // Field pruning and scalar lowering can turn distinct maps into the same
    // operation on the same stream. Share them before assigning checkpoint IDs.
    let circuit = timed_pass!(crate::cse::share_for_emission(circuit, next))?;
    if report_warnings {
        warnings.extend(timed_pass!(constant_view_warnings(&circuit))?);
        warnings.extend(timed_pass!(crate::operator_hashes::identical_views(
            &circuit
        ))?);
    }
    Ok((circuit, warnings))
}

fn project_filtered_inputs(
    circuit: Circuit,
    next: &mut u64,
    all_tables: bool,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    let circuit = input_usage::trim_filters_after(circuit, next, &[Op::SourceMultiset])?;
    let circuit =
        crate::replace_projections::share_columns(circuit, next, Op::SourceMultiset, |_, _, _| {
            Ok(true)
        })?;
    // Predicate pushdown can repeat a projection. Preserve errors in projections
    // evaluated on rows that the pushed predicate would discard.
    let (circuit, messages) =
        crate::pull_filters::optimize_filters(circuit, next, map_inputs::total_projection)?;
    warnings.extend(messages);
    map_inputs::fuse(circuit, next, all_tables, warnings)
}

fn fuse_unary_chains(circuit: Circuit, next: &mut u64) -> Result<Circuit, Error> {
    let circuit = crate::fanout::clone_total_filters(circuit, next, map_inputs::total_projection)?;
    if crate::chain_readers(&circuit)?.is_empty() {
        return Ok(circuit);
    }
    let circuit = crate::optimize_chains(circuit, next)?;
    crate::implement_chains(circuit, next)
}

fn constant_view_warnings(circuit: &Circuit) -> Result<Vec<SimplifyWarning>, Error> {
    let mut warnings = Vec::new();
    let sinks = crate::constant_views(circuit, "error_view")?;
    if !sinks.is_empty() {
        let origins = circuit.provenance()?;
        for sink in sinks {
            let name = circuit
                .node(sink)
                .expect("constant sink")
                .relation_name("viewName")?;
            let position = origins
                .operator_origin(sink)
                .and_then(|id| origins.origin(id))
                .map(|origin| origin.position)
                .unwrap_or_default();
            warnings.push(SimplifyWarning {
                kind: "View is constant",
                message: format!("View '{name}' does not depend on any input data"),
                position,
            });
        }
    }
    Ok(warnings)
}

fn expand_aggregates(
    circuit: Circuit,
    next: &mut u64,
    weight_name: &str,
) -> Result<crate::ExpandedAggregates, Error> {
    let weight_id = circuit
        .last_inner_id()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| Error::new("inner node IDs exhausted"))?;
    let append_only_inputs = crate::append_only_streams(&circuit)?
        .into_iter()
        .filter_map(|id| match id {
            NodeId::Outer(id) => Some(id),
            _ => None,
        })
        .collect();
    let mut expanded = crate::expand_stream_aggregates(
        circuit,
        &crate::AggregateContext {
            weight_id,
            weight_name: weight_name.to_owned(),
            append_only_inputs,
        },
        next,
    )?;
    // Expanding a group into independent accumulators can introduce a star
    // join even when the SQL contains no joins.
    if expanded.circuit.physical_settings().avoid_star_joins {
        let (circuit, warnings) = crate::remove_star_joins(expanded.circuit, next)?;
        expanded.circuit = circuit;
        expanded.warnings.extend(warnings);
    }
    Ok(expanded)
}

/// Materialize common scalar computations in the closures published as Rust
/// source or Gen-2 IR. Stable names are assigned after introducing the bindings.
pub fn share_projection_expressions(circuit: Circuit, next: &mut u64) -> Result<Circuit, Error> {
    crate::expression_visitor::rewrite_expressions(circuit, next, |edit, root, context, next| {
        use crate::expression_visitor::Context;
        match context {
            Context::Declaration => crate::value_numbering::prepare_function_item(edit, root, next),
            Context::Operator(id)
                if !matches!(
                    edit.node(id)?.operator_kind(),
                    Some(Op::Constant | Op::IncrementalConstant)
                ) && matches!(
                    edit.node(root)?.inner_kind(),
                    Some(feldera_sql_ir::InnerKind::Expression(
                        ExpressionKind::Closure
                    ))
                ) =>
            {
                crate::value_numbering::share_closure_values(edit, root, next)
            }
            _ => Ok(root),
        }
    })
}

fn nested_snapshot(
    circuit: Circuit,
    next: &mut u64,
    all_tables: bool,
    clock_filters: system::ClockFilters,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    let circuit = crate::error_consumers(&circuit, "feldera_error_table")?.apply(circuit)?;
    let circuit = crate::inline_udfs(circuit, next)?;
    let circuit = system::system_inputs(circuit, next, all_tables, clock_filters, warnings)?;
    let circuit = match resolve_view_references(&circuit)? {
        ViewResolution::Valid(plan) => plan.apply(circuit, next)?,
        ViewResolution::UndeclaredRecursion { message, .. } => return Err(Error::new(message)),
    };
    let nested = build_nested_operators(circuit, next)?;
    if nested.diagnostics.late_column.is_some() {
        return Err(Error::new("LATENESS on a recursive view"));
    }
    Ok(eliminate_dead_code(nested.circuit, next, all_tables)?.circuit)
}

fn delta_streams(
    circuit: Circuit,
    next: &mut u64,
    all_tables: bool,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    let hoists: Vec<_> = crate::stream_rewrites::body_members(&circuit)?
        .into_iter()
        .filter(|&(body, id)| {
            body != circuit.root_id()
                && circuit.node(id).and_then(|n| n.operator_kind()) == Some(Op::AggregateZero)
        })
        .map(|(_, id)| id)
        .collect();
    let circuit = expand_aggregate_zero(circuit, next, &hoists)?;
    // Move join-key filters below snapshot DISTINCT before incrementalization
    // turns them into separate stateful traces.
    let circuit = crate::optimize_distinct(circuit, next)?;
    let circuit = incrementalize(circuit, next)?;
    // In particular, a recursive fixed point must consume changes at each
    // inner tick. A snapshot integral kept alive in the loop never quiesces.
    let circuit = crate::push_integrals(circuit, next)?;
    let circuit = remove_redundant_integrates(circuit, next)?;
    // Incrementalizing an outer join can leave a no-op between it and its
    // projection. Expose that reader before choosing the stored index fields.
    let circuit = crate::remove_noops(circuit, next)?;
    // An empty right side turns an outer join into a padded projection.
    // Remove its index before input usage is computed for the public schema.
    let circuit = crate::remove_constant_filters(circuit, next)?;
    let circuit = crate::empty_sources::propagate_before_projection(circuit, next, warnings)?;
    Ok(eliminate_dead_code(circuit, next, all_tables)?.circuit)
}

fn lower_functions(
    circuit: Circuit,
    next: &mut u64,
    keep_aggregate_lists: bool,
    warnings: &mut Vec<feldera_sql_expr::SimplifyWarning>,
) -> Result<Circuit, Error> {
    let order = circuit.operator_order(BodyOrder::Postorder)?;
    let mut edit = CircuitEditor::new(circuit);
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
                let function = crate::lower_flatmap(&mut edit, function, element, next, warnings)?;
                edit.install_lowered_function(id, function)?;
            }
        } else if matches!(
            kind,
            Some(Op::JoinFilterMap | Op::LeftJoinFilterMap | Op::StarJoinFilterMap)
        ) {
            if let Some(filter) = op.field("filter").and_then(Field::node_id) {
                let join = op.edge("function")?;
                let map = op.field("map").and_then(Field::node_id);
                let function =
                    crate::lower_join_filter_map(&mut edit, join, filter, map, warnings)?;
                edit.install_lowered_function(id, function)?;
            }
        } else if !keep_aggregate_lists && matches!(kind, Some(Op::StreamAggregate | Op::Aggregate))
        {
            if let Some(list) = op
                .field("aggregate")
                .or_else(|| op.field("aggregateList"))
                .and_then(Field::node_id)
            {
                let empty = edit.tuple_type(list, false, [])?;
                let fold =
                    crate::lower_aggregate_fold(&mut edit, list, Some(empty), next, warnings)?;
                edit.install_lowered_function(id, fold)?;
            }
        }
        let mut sites = feldera_sql_expr::ErrorSites::for_operator();
        for &field in crate::expression_visitor::expression_fields(kind.expect("circuit operator"))
        {
            edit.rewrite_field_roots(id, field, |edit, root| {
                if !matches!(
                    edit.node(root)?.inner_kind(),
                    Some(feldera_sql_ir::InnerKind::Expression(_))
                ) {
                    return Ok(root);
                }
                let adjusted = feldera_sql_expr::adjust_index_root(edit, root)?;
                let expr = edit.expression(adjusted)?;
                let expanded =
                    feldera_sql_expr::simplify_and_expand_casts(edit, expr, next, Some(warnings))?;
                // Gen-2 assigns indices after its final expression rewrites.
                if keep_aggregate_lists {
                    Ok(expanded.into())
                } else {
                    sites.wrap(edit, expanded.into())
                }
            })?;
        }
    }
    edit.finish()
}
