//! Lower the two compiler-owned relations before pruning unused inputs.
use crate::limiters::{Stream, StreamKind};
use crate::{
    append_clock_join, apply_joined_clock, function_calls::contains_now, rebuild::input_type,
    table_clock, temporal_clock_sites, ClockConsumer, ClockFilter, ClockJoinInputs,
    ClockProjection, ClockRewrite, LoweredClockFilter, TemporalFilterLowering,
};
use feldera_sql_expr::SimplifyWarning;
use feldera_sql_ir::{
    Circuit, CircuitEditor, Error, Field, NodeId, OperatorKind as Op, OutputPort, TypeKind,
};
use std::collections::BTreeMap;

fn port(operator: NodeId) -> OutputPort {
    OutputPort {
        operator,
        number: 0,
    }
}

fn body(edit: &CircuitEditor) -> Result<&[Field], Error> {
    match edit.circuit().root().field("allOperators") {
        Some(Field::Array(ops)) => Ok(ops),
        _ => Err(Error::new("missing root circuit body")),
    }
}

/// The Gen-2 runtime can consume windows with scalar clock bounds. Both classic
/// emitters currently consume the indexed clock as an ordinary join input.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum ClockFilters {
    Join,
    Window,
}

const EXPENSIVE_CLOCK: &str = "NOW() expression is used in a pattern that could require expensive computations\nSee https://docs.feldera.com/sql/datetime#now";

pub(super) fn system_inputs(
    mut circuit: Circuit,
    next: &mut u64,
    all_tables: bool,
    clock_filters: ClockFilters,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    let root = circuit.root_id();
    let mut clock = None;
    let mut error_table = None;
    let mut error_view = None;
    let mut consumers = Vec::new();
    for (id, node) in circuit.operators() {
        if node.operator_kind() == Some(Op::SourceMultiset) {
            match node.relation_name("tableName")? {
                "now" => clock = Some(id),
                "feldera_error_table" => error_table = Some(id),
                _ => {}
            }
        }
        if node.operator_kind() == Some(Op::View) && node.relation_name("viewName")? == "error_view"
        {
            error_view = Some(id);
        }
        if let Some(function) = node.field("function").and_then(Field::node_id) {
            if contains_now(&circuit, &[function])? {
                consumers.push((id, function));
            }
        }
    }
    if error_table.is_some() {
        circuit.remove_input_schema("feldera_error_table")?;
    }
    // A clock adapter has no SQL relation. Each implicit join copies its
    // consumer's relation and adds the position of the last NOW call.
    let (empty_origin, call_sites) = if consumers.is_empty() {
        (None, Vec::new())
    } else {
        let mut origins = circuit.intermediate_origins()?;
        let empty = clock
            .and_then(|id| circuit.node(id)?.field("provenance"))
            .map(|_| origins.empty_relation())
            .transpose()?;
        let mut sites = Vec::with_capacity(consumers.len());
        for (site, function) in consumers {
            let calls = temporal_clock_sites(&circuit, &[function])?;
            let &(_, call) = calls.last().ok_or_else(|| Error::new("missing NOW call"))?;
            let position = circuit
                .node(call)
                .expect("resolved NOW call")
                .field("position")
                .map(Field::source_range)
                .transpose()?
                .unwrap_or_default();
            sites.push((
                site,
                function,
                position,
                origins.with_positions(site, &[position])?,
            ));
        }
        (empty, sites)
    };
    let mut edit = CircuitEditor::new(circuit);
    let mut replacements = BTreeMap::new();
    let mut original = edit.circuit().root().edges("allOperators")?;
    if let Some(table) = error_table {
        // The compiler creates the empty error stream at the system view. The
        // synthetic table's origin includes the SQL positions of its readers.
        let output = edit.node(table)?.edge("outputType")?;
        let row = edit.type_id(edit.node(output)?.edge("elementType")?)?;
        let empty = edit.empty_zset(row)?;
        let constant = edit.append_operator(
            root,
            error_view.unwrap_or(table),
            Op::Constant,
            &[],
            [
                ("outputType", Field::Reference(output)),
                ("function", Field::Reference(empty.into())),
            ],
        )?;
        // Keep the defining system view before this reference while building
        // expressions. Forwarding relocates provenance to the published order.
        let slot = original
            .iter()
            .position(|&id| id == table)
            .expect("root error table");
        original.insert(slot, constant);
        replacements.insert(table, port(constant));
    }
    if call_sites.is_empty() {
        edit.order_root_operators(&original)?;
        let circuit = edit.finish_forwarding(&replacements)?.circuit;
        if let Some(clock) = clock.filter(|_| all_tables) {
            if !circuit
                .operators()
                .any(|(_, op)| op.inputs().any(|port| port.operator == clock))
            {
                return Ok(crate::remove_table(circuit, "now", next)?.circuit);
            }
        }
        return Ok(circuit);
    }
    let table = clock.ok_or_else(|| Error::new("NOW requires the system clock table"))?;
    let table_type = input_type(&edit, port(table))?;
    let timestamp = edit.standard_type(table, TypeKind::Timestamp)?;
    let weight_type = edit.standard_type(table, TypeKind::Weight)?;
    let weight = edit.variable(weight_type, next)?;
    let empty_key = edit.tuple_type(table, false, [])?;
    let start = body(&edit)?.len();
    // CLOCK is a snapshot here. The chain aggregate consumes changes and the
    // snapshot joins below read its integral, including on data-only updates.
    let changes = edit.append_operator(
        root,
        table,
        Op::Differentiate,
        &[port(table)],
        [("outputType", Field::Reference(table_type.into()))],
    )?;
    edit.set_intermediate_origin(changes, empty_origin)?;
    let streams = table_clock(&mut edit, root, port(changes), timestamp, weight, next)?;
    let indexed_type = input_type(&edit, port(streams.indexed))?;
    let indexed = edit.append_operator(
        root,
        table,
        Op::Integrate,
        &[port(streams.indexed)],
        [("outputType", Field::Reference(indexed_type.into()))],
    )?;
    let clock_collection = if clock_filters == ClockFilters::Window
        && call_sites.iter().any(|(id, ..)| {
            edit.circuit().node(*id).and_then(|op| op.operator_kind()) == Some(Op::Filter)
        }) {
        let ty = input_type(&edit, port(streams.collection))?;
        let collection = edit.append_operator(
            root,
            streams.collection,
            Op::Integrate,
            &[port(streams.collection)],
            [("outputType", Field::Reference(ty.into()))],
        )?;
        // The scalar waterline's second argument is &(), whereas the
        // indexed clock join groups records by the empty SQL tuple.
        let scalar_key = edit.tuple_type(timestamp.into(), true, [])?;
        Some((
            Stream {
                port: port(collection),
                ty,
                kind: StreamKind::Collection,
            },
            scalar_key,
        ))
    } else {
        None
    };
    let mut window_sites = Vec::new();
    let mut insertions = BTreeMap::new();
    insertions.insert(table, start..body(&edit)?.len());
    for (site, function, position, origin) in call_sites {
        let operator = edit.node(site)?;
        let consumer = match operator.operator_kind() {
            Some(Op::Map) => {
                // The projection runs again when the clock advances, even if the
                // input row has not changed. Point at the call in the SQL.
                warnings.push(SimplifyWarning {
                    position,
                    kind: "Inefficient pattern",
                    message: EXPENSIVE_CLOCK.into(),
                });
                ClockConsumer::Map
            }
            Some(Op::Filter) => ClockConsumer::Filter,
            _ => {
                return Err(Error::new(format!(
                    "NOW in {} requires clock lowering",
                    operator.class()
                )));
            }
        };
        let rows = operator
            .inputs()
            .next()
            .ok_or_else(|| Error::new("clock reader requires a row input"))?;
        let output = edit.type_id(operator.edge("outputType")?)?;
        let rows_type = input_type(&edit, rows)?;
        let row_type = edit.type_id(edit.node(rows_type.into())?.edge("elementType")?)?;
        let start = body(&edit)?.len();
        if let (ClockConsumer::Filter, Some((clock, raw_key))) = (consumer, clock_collection) {
            let lowering = TemporalFilterLowering {
                site,
                clock,
                empty_key: raw_key,
                timestamp,
            };
            let filter = ClockFilter {
                function: edit.expression(function)?,
                output,
                indexed_clock: port(indexed),
                join_key: empty_key,
            };
            let input = Stream {
                port: rows,
                ty: rows_type,
                kind: StreamKind::Collection,
            };
            let replacement = match lowering.lower_filter(&mut edit, input, filter, next)? {
                Some(LoweredClockFilter::Windows(result)) => Some(result),
                Some(LoweredClockFilter::Joined { output, predicate }) => {
                    let position = edit
                        .node(predicate.into())?
                        .field("position")
                        .map(Field::source_range)
                        .transpose()?
                        .unwrap_or(position);
                    warnings.push(SimplifyWarning {
                        position,
                        kind: "Inefficient pattern",
                        message: EXPENSIVE_CLOCK.into(),
                    });
                    Some(output)
                }
                Some(LoweredClockFilter::UnsupportedLambda { .. }) => {
                    return Err(Error::new(
                        "NOW in a nested closure requires clock lowering",
                    ));
                }
                None => None,
            };
            if let Some(replacement) = replacement {
                let end = body(&edit)?.len();
                for slot in start..end {
                    let id = body(&edit)?[slot].node_id().expect("appended operator");
                    match edit.node(id)?.operator_kind() {
                        Some(Op::Window) => window_sites.push((id, site)),
                        Some(Op::StreamJoin) => edit.set_intermediate_origin(id, origin.clone())?,
                        _ => {}
                    }
                }
                insertions.insert(site, start..end);
                replacements.insert(site, port(replacement));
                continue;
            }
        }
        let join = append_clock_join(
            &mut edit,
            root,
            site,
            ClockJoinInputs {
                rows,
                row_type,
                indexed_clock: port(indexed),
            },
            empty_key,
            timestamp,
            next,
        )?;
        edit.set_intermediate_origin(join, origin)?;
        let function = edit.expression(function)?;
        let result = apply_joined_clock(
            &mut edit,
            root,
            join,
            ClockProjection {
                consumer,
                function,
                output,
            },
            timestamp,
            next,
        )?;
        let ClockRewrite::Rewritten(result) = result else {
            return Err(Error::new(
                "NOW in a nested closure requires clock lowering",
            ));
        };
        insertions.insert(site, start..body(&edit)?.len());
        replacements.insert(site, port(result));
    }
    locate_windows(&mut edit, &window_sites)?;
    let members = body(&edit)?;
    let mut order = Vec::with_capacity(members.len());
    for id in original {
        if id == table {
            order.push(id);
        }
        if let Some(range) = insertions.remove(&id) {
            order.extend(
                members[range]
                    .iter()
                    .map(|field| field.node_id().expect("appended operator")),
            );
        }
        if id != table {
            order.push(id);
        }
    }
    edit.order_root_operators(&order)?;
    Ok(edit.finish_forwarding(&replacements)?.circuit)
}

/// A window inherits the SQL positions of the expression computing its bounds.
/// The Apply operator reports its own expression positions directly.
fn locate_windows(edit: &mut CircuitEditor, sites: &[(NodeId, NodeId)]) -> Result<(), Error> {
    if sites.is_empty() {
        return Ok(());
    }
    let mut origins = edit.circuit().intermediate_origins()?;
    let mut located = Vec::with_capacity(sites.len());
    for &(window, site) in sites {
        let control = edit
            .node(window)?
            .inputs()
            .nth(1)
            .ok_or_else(|| Error::new("missing window bounds"))?;
        let function = edit
            .node(control.operator)?
            .field("function")
            .ok_or_else(|| Error::new("missing window bound function"))?;
        let mut positions = Vec::new();
        edit.circuit()
            .expression_positions(function, &mut positions)?;
        positions.sort_unstable();
        positions.dedup();
        located.push((window, origins.with_positions(site, &positions)?));
    }
    for (window, origin) in located {
        edit.set_intermediate_origin(window, origin)?;
    }
    Ok(())
}
