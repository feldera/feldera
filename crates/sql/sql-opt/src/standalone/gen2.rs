//! Gen-2 consumes aggregate lists and scalar closures directly from the circuit.
use super::{delta_streams, lower_functions, nested_snapshot};
use crate::{AggregateContext, ViewRemoval};
use feldera_sql_expr::SimplifyWarning;
use feldera_sql_ir::{Circuit, Error, NodeId, OperatorKind as Op};

pub fn optimize_gen2(
    circuit: Circuit,
    next: &mut u64,
    weight_name: &str,
) -> Result<(Circuit, Vec<SimplifyWarning>), Box<dyn std::error::Error>> {
    let circuit = crate::error_consumers(&circuit, "feldera_error_table")?.apply(circuit)?;
    let circuit = nested_snapshot(circuit, next, true)?;
    let (circuit, mut warnings) = crate::propagate_constants(circuit, next)?;
    let circuit = crate::propagate_empty_sources(circuit, next)?;
    let circuit = crate::merge_sums(circuit, next)?;
    let circuit = crate::remove_views(
        circuit,
        ViewRemoval::Ordinary {
            error_view: "error_view",
        },
        next,
    )?;
    // Share repeated view definitions before expanding their aggregates and
    // creating separate incremental traces for their readers.
    let circuit = crate::remove_dead_operators(circuit, next)?;
    let circuit = crate::cse::share_before_field_pruning(circuit, next)?;
    let circuit = super::narrow_snapshot_inputs(circuit, next, true, &mut warnings)?;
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
    let aggregates = crate::expand_stream_aggregates(
        circuit,
        &AggregateContext {
            weight_id,
            weight_name: weight_name.to_owned(),
            append_only_inputs,
        },
        next,
    )?;
    warnings.extend(aggregates.warnings);
    let circuit = delta_streams(aggregates.circuit, next, true)?;
    let circuit = super::map_inputs::fuse(circuit, next, true, &mut warnings)?;
    // Fields used by either a residual predicate or its reader must survive
    // the join. Project their union before narrowing the two index values.
    let circuit = super::input_usage::trim_filters_after(circuit, next, &[Op::Join, Op::StarJoin])?;
    let circuit = super::join_inputs::narrow(circuit, next, &mut warnings)?;
    let circuit = super::topk::narrow(circuit, next, &mut warnings)?;
    let circuit = super::input_usage::mark_unused(circuit, &mut warnings)?;
    let circuit = crate::remove_constant_filters(circuit, next)?;
    let circuit = crate::propagate_empty_sources(circuit, next)?;
    let circuit = crate::ensure_expression_trees(circuit, next)?;
    // The public schema already identifies keyed tables. Avoid a full
    // expression traversal for large append-only or unkeyed workloads.
    let has_keys = circuit
        .root()
        .data("metadata")
        .and_then(|m| m["inputs"].as_array())
        .is_some_and(|tables| {
            tables.iter().any(|t| {
                t["primary_key"]
                    .as_array()
                    .is_some_and(|keys| !keys.is_empty())
            })
        });
    let circuit = if has_keys {
        let options = crate::IndexOptions {
            dedup_keys: true,
            lazy_upsert: circuit.physical_settings().lazy_upsert,
        };
        crate::expand_indexed_inputs(circuit, options, next)?
    } else {
        circuit
    };
    warnings.extend(crate::state_bounds::report::warnings(&circuit)?);
    let circuit = crate::remove_deindex_operators(circuit, next)?;
    let circuit = crate::remove_identity_operators(circuit, next)?;
    let circuit = super::input_usage::trim_filters_after(circuit, next, &[Op::SourceMultiset])?;
    let circuit = crate::replace_projections::share_source_columns(circuit, next)?;
    // A projected row is evaluated again after a pushed filter. Preserve
    // evaluation of fallible expressions on rows rejected by the predicate.
    let (circuit, pulled) =
        crate::pull_filters::optimize_filters(circuit, next, super::map_inputs::total_projection)?;
    warnings.extend(pulled);
    let circuit = super::map_inputs::fuse(circuit, next, true, &mut warnings)?;
    let filtered_join = circuit.operators().any(|(_, op)| {
        op.operator_kind() == Some(Op::Filter)
            && op.inputs().any(|port| {
                matches!(
                    circuit.node(port.operator).and_then(|n| n.operator_kind()),
                    Some(Op::Join | Op::LeftJoin | Op::StarJoin)
                )
            })
    });
    let circuit = if filtered_join {
        let circuit = crate::filter_joins(circuit, next)?;
        crate::remove_dead_operators(circuit, next)?
    } else {
        circuit
    };
    let circuit = crate::balance_joins(circuit, next)?;
    let circuit = crate::cse::share_for_emission(circuit, next)?;
    let circuit =
        crate::fanout::clone_total_filters(circuit, next, super::map_inputs::total_projection)?;
    let circuit = if crate::chain_readers(&circuit)?.is_empty() {
        circuit
    } else {
        let circuit = crate::optimize_chains(circuit, next)?;
        crate::implement_chains(circuit, next)?
    };
    let circuit = super::join_inputs::fold_indexed_outputs(circuit, next, &mut warnings)?;
    let circuit = lower_functions(circuit, next, true, &mut warnings)?;
    let (circuit, initializers) = crate::expand_metadata_casts_with_warnings(circuit, next)?;
    warnings.extend(initializers);
    let circuit = crate::remove_views(circuit, ViewRemoval::All, next)?;
    let circuit = crate::cse::share_for_emission(circuit, next)?;
    let (circuit, simplified) = crate::simplify_expressions(circuit, next)?;
    warnings.extend(simplified);
    let circuit = crate::expression_visitor::rewrite_expressions(
        circuit,
        next,
        |edit, root, context, next| {
            if let crate::expression_visitor::Context::Operator(id) = context {
                if matches!(edit.node(id)?.operator_kind(), Some(Op::Map | Op::MapIndex)) {
                    return crate::value_numbering::share_projection_values(edit, root, next);
                }
            }
            Ok(root)
        },
    )?;
    let circuit = crate::create_runtime_error_wrappers(circuit, next)?;
    let circuit = crate::canonicalize_names(circuit, next)?;
    let sinks = crate::constant_views(&circuit, "error_view")?;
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
    let circuit = crate::declare_comparators(circuit)?;
    let circuit = crate::gen2_passes(circuit)?;
    let circuit = crate::compact_names(circuit)?;
    warnings.extend(crate::operator_hashes::identical_views(&circuit)?);
    Ok((crate::tag_regions(circuit)?, warnings))
}
