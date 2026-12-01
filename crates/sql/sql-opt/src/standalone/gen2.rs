//! Gen-2 consumes aggregate lists and scalar closures directly from the circuit.
use super::{delta_streams, lower_functions, nested_snapshot};
use crate::ViewRemoval;
use feldera_sql_expr::SimplifyWarning;
use feldera_sql_ir::{Circuit, OperatorKind as Op};

pub fn optimize_gen2(
    circuit: Circuit,
    next: &mut u64,
    weight_name: &str,
) -> Result<(Circuit, Vec<SimplifyWarning>), Box<dyn std::error::Error>> {
    let mut warnings = Vec::new();
    let circuit = timed_pass!(nested_snapshot(
        circuit,
        next,
        true,
        super::system::ClockFilters::Window,
        &mut warnings,
    ))?;
    let (circuit, constants) = timed_pass!(crate::propagate_constants(circuit, next))?;
    warnings.extend(constants);
    let circuit = timed_pass!(crate::empty_sources::propagate_before_projection(
        circuit,
        next,
        &mut warnings
    ))?;
    let circuit = timed_pass!(crate::merge_sums(circuit, next))?;
    let circuit = timed_pass!(crate::remove_views(
        circuit,
        ViewRemoval::Ordinary {
            error_view: "error_view",
        },
        next,
    ))?;
    // Share repeated view definitions before expanding their aggregates and
    // creating separate incremental traces for their readers.
    let circuit = timed_pass!(crate::remove_dead_operators(circuit, next))?;
    let circuit = timed_pass!(crate::cse::share_before_field_pruning(circuit, next))?;
    let circuit = timed_pass!(super::narrow_snapshot_inputs(
        circuit,
        next,
        true,
        &mut warnings
    ))?;
    let aggregates = timed_pass!(super::expand_aggregates(circuit, next, weight_name))?;
    warnings.extend(aggregates.warnings);
    let circuit = timed_pass!(delta_streams(aggregates.circuit, next, true, &mut warnings))?;
    let circuit = timed_pass!(super::map_inputs::fuse(circuit, next, true, &mut warnings))?;
    // Fields used by either a residual predicate or its reader must survive
    // the join. Project their union before narrowing the two index values.
    let circuit = timed_pass!(super::input_usage::narrow_incremental_joins(
        circuit,
        next,
        true,
        &mut warnings
    ))?;
    let circuit = timed_pass!(super::topk::narrow(circuit, next, &mut warnings))?;
    let circuit = timed_pass!(super::input_usage::mark_unused(circuit, &mut warnings))?;
    let circuit = timed_pass!(crate::remove_constant_filters(circuit, next))?;
    let circuit = timed_pass!(crate::propagate_empty_sources(circuit, next))?;
    let circuit = timed_pass!(crate::ensure_expression_trees(circuit, next))?;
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
        timed_pass!(crate::expand_indexed_inputs(circuit, options, next))?
    } else {
        circuit
    };
    warnings.extend(timed_pass!(crate::state_bounds::report::warnings(
        &circuit
    ))?);
    let circuit = timed_pass!(crate::remove_deindex_operators(circuit, next))?;
    let circuit = timed_pass!(super::project_filtered_inputs(
        circuit,
        next,
        true,
        &mut warnings
    ))?;
    let circuit = timed_pass!(crate::remove_identity_operators(circuit, next))?;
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
        let circuit = timed_pass!(crate::filter_joins(circuit, next))?;
        timed_pass!(crate::remove_dead_operators(circuit, next))?
    } else {
        circuit
    };
    let circuit = timed_pass!(crate::balance_joins(circuit, next))?;
    let circuit = timed_pass!(crate::cse::share_for_emission(circuit, next))?;
    let circuit = timed_pass!(super::fuse_unary_chains(circuit, next))?;
    let circuit = timed_pass!(super::join_inputs::fold_indexed_outputs(
        circuit,
        next,
        &mut warnings
    ))?;
    let circuit = timed_pass!(lower_functions(circuit, next, true, &mut warnings))?;
    // Fused filters introduce early returns and casts can introduce new
    // branches. Simplify those expressions before canonicalizing let bindings.
    let circuit = timed_pass!(crate::simplify_conditionals(circuit, next))?;
    let (circuit, initializers) =
        timed_pass!(crate::expand_metadata_casts_with_warnings(circuit, next))?;
    warnings.extend(initializers);
    let circuit = timed_pass!(crate::remove_views(circuit, ViewRemoval::All, next))?;
    let circuit = timed_pass!(crate::cse::share_for_emission(circuit, next))?;
    let (circuit, simplified) = timed_pass!(crate::simplify_expressions(circuit, next))?;
    warnings.extend(simplified);
    let circuit = timed_pass!(super::share_projection_expressions(circuit, next))?;
    let circuit = timed_pass!(crate::create_runtime_error_wrappers(circuit, next))?;
    let circuit = timed_pass!(crate::canonicalize_names(circuit, next))?;
    warnings.extend(timed_pass!(super::constant_view_warnings(&circuit))?);
    let circuit = timed_pass!(crate::declare_comparators(circuit))?;
    let circuit = timed_pass!(crate::gen2_passes(circuit))?;
    let circuit = timed_pass!(crate::compact_names(circuit))?;
    warnings.extend(timed_pass!(crate::operator_hashes::identical_views(
        &circuit
    ))?);
    Ok((timed_pass!(crate::tag_regions(circuit))?, warnings))
}
