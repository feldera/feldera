//! Record input columns read by projections and predicates before changing the
//! table layout for incremental execution.
use crate::stream_rewrites::body_members;
use crate::{
    consumer_graph::{successors, Successors},
    input_fields::{reader_column_mask, SourceColumns},
};
use feldera_sql_expr::{live_field_dependencies, live_parameter_field_paths, SimplifyWarning};
use feldera_sql_ir::{Circuit, Error, Node, NodeId, OperatorKind as Op};
use std::collections::BTreeSet;

fn read_columns(circuit: &Circuit, function: NodeId, used: &mut [bool]) -> Result<bool, Error> {
    let Some(paths) = live_field_dependencies(circuit, function)? else {
        return Ok(false);
    };
    let [paths] = paths.as_slice() else {
        return Err(Error::new("expected one source reader parameter"));
    };
    let SourceColumns::Trim(mask) = reader_column_mask(circuit, function, paths)? else {
        return Ok(false);
    };
    if mask.len() != used.len() {
        return Err(Error::new("source reader and table have different widths"));
    }
    for (used, read) in used.iter_mut().zip(mask) {
        *used |= read;
    }
    Ok(!used.iter().all(|&v| v))
}

fn reader_mask(
    circuit: &Circuit,
    operators: &[(NodeId, &Node)],
    readers: &Successors,
    source: usize,
) -> Result<Option<Vec<bool>>, Error> {
    if readers[source].is_empty() {
        return Ok(None);
    }
    let table = operators[source].1;
    let row = circuit
        .node(table.edge("originalRowType")?)
        .expect("source row");
    let mut used = vec![false; row.edges("fields")?.len()];
    let mut pending: Vec<_> = readers[source].iter().map(|&(reader, _)| reader).collect();
    while let Some(position) = pending.pop() {
        let (_, reader) = operators[position];
        match reader.operator_kind() {
            Some(Op::Map | Op::MapIndex) => (),
            Some(Op::Filter) => {
                // A predicate only reads its condition, but passes the entire
                // row on. Every consumer of its result must agree to narrow it.
                pending.extend(readers[position].iter().map(|&(reader, _)| reader));
            }
            _ => return Ok(None),
        }
        if !read_columns(circuit, reader.edge("function")?, &mut used)? {
            return Ok(None);
        }
    }
    Ok(Some(used))
}

pub(super) fn mark_unused(
    mut circuit: Circuit,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    if circuit
        .root()
        .data("metadata")
        .and_then(|m| m["inputs"].as_array())
        .is_none()
    {
        return Ok(circuit);
    }
    let readers = successors(&circuit, circuit.root_id())?;
    let operators: Vec<_> = circuit.operators().collect();
    let mut masks = Vec::new();
    for (position, &(id, op)) in operators.iter().enumerate() {
        if op.operator_kind() == Some(Op::SourceMultiset) {
            if let Some(mask) = reader_mask(&circuit, &operators, &readers, position)? {
                // Shared projections are inserted immediately after the source.
                let first = match readers[position].as_slice() {
                    [(reader, _)] => *reader,
                    _ => position,
                };
                masks.push((first, (id, mask)));
            }
        }
    }
    masks.sort_unstable_by_key(|&(position, _)| position);
    let masks = masks.into_iter().map(|(_, mask)| mask).collect();
    for (table, column, position) in circuit.mark_unused_input_columns(masks)? {
        warnings.push(SimplifyWarning {
            position,
            kind: "Unused column",
            message: format!("Column '{column}' of table '{table}' is unused"),
        });
    }
    Ok(circuit)
}

/// Narrow a row to the union of the fields used by its filter and the
/// following projection. Skip closures whose dependencies cannot be resolved.
pub(super) fn trim_filters_after(
    circuit: Circuit,
    next: &mut u64,
    producers: &[Op],
) -> Result<Circuit, Error> {
    Ok(trim_filters_once(circuit, next, |kind, _| producers.contains(&kind))?.0)
}

/// Incrementalization exposes the projection on the nullable side of a left
/// join. Narrowing that index can reveal unused fields in an earlier join
/// or in the map that reads a ranked row.
pub(super) fn narrow_incremental_joins(
    mut circuit: Circuit,
    next: &mut u64,
    all_tables: bool,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    circuit = trim_filters_after(circuit, next, &[Op::Join, Op::StarJoin])?;
    circuit = super::join_inputs::narrow(circuit, next, warnings)?;
    loop {
        let (trimmed, changed) = trim_filters_once(circuit, next, |kind, _| {
            matches!(kind, Op::Join | Op::StarJoin | Op::LeftJoin | Op::Map)
        })?;
        // Narrowing an outer join can leave a smaller index at one branch of
        // a shared upstream join. Combine the new requirements of all readers
        // before computing source-column usage.
        let (trimmed, shared) = crate::replace_projections::share_columns_for(
            trimmed,
            next,
            &[Op::Join, Op::LeftJoin, Op::StarJoin],
            |edit, _, function| super::map_inputs::total_projection(edit, function),
        )?;
        if !changed && !shared {
            return Ok(trimmed);
        }
        let fused = super::map_inputs::fuse(trimmed, next, all_tables, warnings)?;
        circuit = super::join_inputs::narrow(fused, next, warnings)?;
    }
}

/// Expose the fields needed by a filtered branch before taking the union
/// of the fields read by all branches of a shared snapshot join.
pub(super) fn trim_shared_join_filters(circuit: Circuit, next: &mut u64) -> Result<Circuit, Error> {
    Ok(trim_filters_once(circuit, next, |kind, readers| {
        kind == Op::StreamJoin && readers > 1
    })?
    .0)
}

/// A projected membership or join key can expose unused columns in an earlier
/// join. Visit its filter again after the downstream indexes have narrowed.
pub(super) fn trim_join_filters(
    mut circuit: Circuit,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    // Separate join indexes can read different columns past the same key
    // filter. Each narrower downstream index can shrink that union, so
    // recompute it before pushing the projection through the filter.
    loop {
        let shared = crate::replace_projections::share_columns(
            circuit,
            next,
            Op::Filter,
            |edit, filter, function| {
                let Some(input) = edit.node(filter)?.inputs().next() else {
                    return Err(Error::new("missing filter input"));
                };
                Ok(
                    edit.node(input.operator)?.operator_kind() == Some(Op::StreamJoin)
                        && super::map_inputs::total_on_input(edit, filter, function)?,
                )
            },
        )?;
        let (trimmed, changed) = trim_filters_once(shared, next, |kind, _| kind == Op::StreamJoin)?;
        if !changed {
            return Ok(trimmed);
        }
        let trimmed = crate::replace_projections::share_columns(
            trimmed,
            next,
            Op::StreamJoin,
            |edit, _, function| super::map_inputs::total_projection(edit, function),
        )?;
        circuit = super::join_inputs::narrow(trimmed, next, warnings)?;
    }
}

/// Pushing a projection through one filter can expose unused columns at an
/// upstream filter. Each successful trim reduces the fields carried by a filter.
pub(super) fn trim_projected_filters(
    circuit: Circuit,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    let mut circuit = super::map_inputs::fuse(circuit, next, true, warnings)?;
    loop {
        let (trimmed, changed) = trim_filters_once(circuit, next, |kind, _| kind == Op::Map)?;
        if !changed {
            return Ok(trimmed);
        }
        circuit = super::map_inputs::fuse(trimmed, next, true, warnings)?;
    }
}

fn trim_filters_once(
    circuit: Circuit,
    next: &mut u64,
    eligible: impl Fn(Op, usize) -> bool,
) -> Result<(Circuit, bool), Error> {
    let members = body_members(&circuit)?;
    let readers = super::projection_readers(&circuit, &members)?;
    let mut candidates = BTreeSet::new();
    for &(_, id) in &members {
        let op = circuit.node(id).expect("circuit member");
        if !matches!(op.operator_kind(), Some(Op::Map | Op::MapIndex)) {
            continue;
        }
        let Some(filter) = op.inputs().next().map(|p| p.operator) else {
            continue;
        };
        let node = circuit.node(filter).expect("validated map input");
        if node.operator_kind() != Some(Op::Filter) || readers.get(&filter) != Some(&1) {
            continue;
        }
        if node.inputs().next().is_some_and(|port| {
            let producer = port.operator;
            circuit
                .node(producer)
                .and_then(Node::operator_kind)
                .is_some_and(|kind| eligible(kind, readers.get(&producer).copied().unwrap_or(0)))
        }) {
            candidates.insert(id);
        }
    }
    if candidates.is_empty() {
        return Ok((circuit, false));
    }
    let (circuit, changed) =
        crate::trim_filters::trim_selected(circuit, &members, candidates, next, |c, f| {
            let Some(paths) = live_parameter_field_paths(c, f)? else {
                return Ok(None);
            };
            let [paths] = paths
                .try_into()
                .map_err(|_| Error::new("expected one source row parameter"))?;
            Ok(Some(paths))
        })?;
    Ok((crate::remove_dead_operators(circuit, next)?, changed))
}
