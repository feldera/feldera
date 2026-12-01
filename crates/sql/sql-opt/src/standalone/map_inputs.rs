//! Inline row projections before their single reader so that source column
//! analysis can see through aliases and intermediate tuples.
mod integer_bounds;
mod null_guards;
pub(super) use null_guards::total_on_input;

use crate::{
    compose_projection, is_map_projection,
    stream_rewrites::{body_members, place_insertions},
    CompositionError, ProjectionMode, ProjectionPushdown,
};
use feldera_sql_expr::{
    lexical_scope::{lexical_references, push_expression_children, Resolution},
    SimplifyWarning,
};
use feldera_sql_ir::{
    Circuit, CircuitEditor, Error, ExpressionKind as Expr, Field, InnerKind, Node, NodeId,
    OperatorKind as Op, OutputPort, TypeKind,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

fn opcode(node: &Node) -> Option<&str> {
    node.data("opcode")?.as_str()
}

fn scalar_literal(kind: Expr) -> bool {
    kind.is_numeric_literal()
        || matches!(
            kind,
            Expr::DateLiteral
                | Expr::TimeLiteral
                | Expr::TimestampLiteral
                | Expr::BoolLiteral
                | Expr::StringLiteral
                | Expr::NullLiteral
        )
}

// A COALESCE with a non-null literal fallback always produces a present value,
// even when the validated expression still carries a nullable type.
fn has_fallback(edit: &CircuitEditor, value: NodeId) -> Result<bool, Error> {
    let node = edit.node(value)?;
    if opcode(node) != Some("COALESCE") {
        return Ok(false);
    }
    let fallback = edit.node(node.edge("right")?)?;
    let ty = edit.type_id(fallback.edge("type")?)?;
    if !edit.nullable(ty)? {
        return Ok(true);
    }
    if matches!(
        fallback.inner_kind(),
        Some(InnerKind::Expression(Expr::Cast))
    ) {
        let source = edit.expression(fallback.edge("source")?)?;
        let ty = edit.expression_type(source)?;
        // The traversal below also checks that this cast is lossless.
        return Ok(!edit.nullable(ty)?);
    }
    Ok(
        matches!(fallback.inner_kind(), Some(InnerKind::Expression(kind))
        if kind.is_numeric_literal() || matches!(kind, Expr::StringLiteral | Expr::BoolLiteral))
            && fallback.data("value").is_some_and(|v| !v.is_null()),
    )
}

/// A projection can lose a column at the next map, or its result can be read
/// several times. Only move expressions whose evaluation can be omitted or repeated.
pub(super) fn total_projection(edit: &CircuitEditor, function: NodeId) -> Result<bool, Error> {
    let closure = edit.node(function)?;
    if !matches!(
        closure.inner_kind(),
        Some(InnerKind::Expression(Expr::Closure))
    ) {
        return Ok(false);
    }
    total_expression(edit, closure.edge("body")?)
}

pub(super) fn total_expression(edit: &CircuitEditor, root: NodeId) -> Result<bool, Error> {
    check_scalar(edit, root, ColumnUse::Evaluated, |_| Ok(false))
}

#[derive(PartialEq)]
enum ColumnUse {
    Evaluated,
    Discarded,
}

fn check_scalar(
    edit: &CircuitEditor,
    root: NodeId,
    usage: ColumnUse,
    present: impl Fn(NodeId) -> Result<bool, Error>,
) -> Result<bool, Error> {
    let mut pending = vec![root];
    let mut seen = HashSet::new();
    let mut integers = integer_bounds::IntegerBounds::default();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        let node = edit.node(id)?;
        let Some(InnerKind::Expression(kind)) = node.inner_kind() else {
            return Ok(false);
        };
        let total = match kind {
            Expr::VariablePath
            | Expr::Deref
            | Expr::Borrow
            | Expr::Clone
            | Expr::Tuple
            | Expr::RawTuple
            | Expr::Array
            | Expr::Field
            | Expr::Some
            | Expr::IsNull
            | Expr::If => true,
            Expr::Unary => matches!(
                opcode(node),
                Some("NOT" | "WRAP_BOOL" | "IS_TRUE" | "IS_FALSE" | "IS_NOT_TRUE" | "IS_NOT_FALSE")
            ),
            Expr::Binary => match opcode(node) {
                Some(
                    "COALESCE" | "EQ" | "NEQ" | "LT" | "LTE" | "GT" | "GTE" | "IS_DISTINCT" | "AND"
                    | "OR",
                ) => true,
                Some("ADD" | "SUB" | "MUL" | "DIV" | "MOD") => {
                    usage == ColumnUse::Discarded || integers.infallible(edit, id)?
                }
                Some("MUL_INTERVAL") => usage == ColumnUse::Discarded,
                Some("SQL_INDEX") => {
                    // The runtime returns NULL for a missing element. With a
                    // positive INT literal, converting to zero-based cannot overflow.
                    let array = edit.expression_type(edit.expression(node.edge("left")?)?)?;
                    let offset = edit.node(node.edge("right")?)?;
                    edit.type_kind(array)? == TypeKind::Array
                        && matches!(
                            offset.inner_kind(),
                            Some(InnerKind::Expression(Expr::I32Literal))
                        )
                        && offset
                            .data("value")
                            .and_then(|v| v.as_str())
                            .and_then(|v| v.parse::<i32>().ok())
                            .is_some_and(|v| v > 0)
                }
                _ => false,
            },
            Expr::Apply => {
                let name = crate::function_calls::function_name(edit.circuit(), node)?;
                let args = node.edges("arguments")?;
                match name.as_deref() {
                    Some(
                        "cardinalityVec" | "cardinalityVecN" | "cardinalityMap" | "cardinalityMapN"
                        | "array_compact_" | "array_compactN" | "array_contains_"
                        | "array_containsN" | "array_distinct" | "array_distinctN" | "sort_array"
                        | "sort_arrayN" | "array_concat__" | "array_concat_N" | "array_concatN_"
                        | "array_concatNN",
                    ) => pending.extend(args),
                    Some(
                        "array_filter__" | "array_filterN_" | "array_filter_N" | "array_filterNN",
                    ) => {
                        let [array, predicate] = args.as_slice() else {
                            return Ok(false);
                        };
                        // Row-field analysis treats a nested closure as opaque. A
                        // capture would hide a read when the join indexes narrow.
                        if !matches!(
                            lexical_references(edit.circuit(), *predicate)?,
                            Resolution::Bound(_)
                        ) || !total_projection(edit, *predicate)?
                        {
                            return Ok(false);
                        }
                        pending.push(*array);
                    }
                    Some(name) if args.is_empty() && returns_constant(edit, name)? => (),
                    _ => return Ok(false),
                }
                continue;
            }
            // A relational projection need not evaluate an unreferenced SQL
            // result column. Live columns and predicates retain their errors.
            Expr::TimeAddSub if usage == ColumnUse::Discarded => true,
            Expr::Cast => {
                usage == ColumnUse::Discarded || infallible_cast(edit, id, &present, &mut integers)?
            }
            Expr::Unwrap => has_fallback(edit, node.edge("expression")?)?,
            kind => scalar_literal(*kind),
        };
        if !total {
            return Ok(false);
        }
        push_expression_children(node, &mut pending);
    }
    Ok(true)
}

/// The UDF inliner keeps large SQL constants as calls to avoid copying them
/// into every reader. Inspect the declared literal and all of its casts.
fn returns_constant(edit: &CircuitEditor, name: &str) -> Result<bool, Error> {
    let circuit = edit.circuit();
    for id in circuit.root().edges("declarations")? {
        let Some((function_name, function)) = crate::udf::declared_function(circuit, id)? else {
            continue;
        };
        if function_name != name || !function.edges("parameters")?.is_empty() {
            continue;
        }
        let Some(body) = function.field("body").and_then(Field::node_id) else {
            return Ok(false);
        };
        let mut pending = vec![body];
        let mut seen = HashSet::new();
        let mut integers = integer_bounds::IntegerBounds::default();
        while let Some(id) = pending.pop() {
            if !seen.insert(id) {
                continue;
            }
            let node = edit.node(id)?;
            match node.inner_kind() {
                Some(InnerKind::Expression(
                    Expr::Array | Expr::Some | Expr::Tuple | Expr::RawTuple,
                )) => (),
                Some(InnerKind::Expression(Expr::Cast))
                    if infallible_cast(edit, id, &|_| Ok(false), &mut integers)? =>
                {
                    ()
                }
                Some(InnerKind::Expression(kind)) if scalar_literal(*kind) => (),
                _ => return Ok(false),
            }
            push_expression_children(node, &mut pending);
        }
        return Ok(true);
    }
    Ok(false)
}

fn infallible_cast(
    edit: &CircuitEditor,
    id: NodeId,
    present: &impl Fn(NodeId) -> Result<bool, Error>,
    integers: &mut integer_bounds::IntegerBounds,
) -> Result<bool, Error> {
    let cast = edit.node(id)?;
    let source = edit.expression_type(edit.expression(cast.edge("source")?)?)?;
    let target = edit.type_id(cast.edge("type")?)?;
    if edit.nullable(source)? && !edit.nullable(target)? && !present(cast.edge("source")?)? {
        return Ok(false);
    }
    if edit.same_type_ignoring_nullability(source, target)? {
        return Ok(true);
    }
    let from = edit.node(source.into())?;
    let to = edit.node(target.into())?;
    match (edit.type_kind(source)?, edit.type_kind(target)?) {
        (TypeKind::Array, TypeKind::Array) => {
            // The type of ARRAY[] starts as ANY. There is no element to convert.
            let value = edit.node(cast.edge("source")?)?;
            if matches!(value.inner_kind(), Some(InnerKind::Expression(Expr::Array)))
                && matches!(value.field("data"), Some(Field::Array(items)) if items.is_empty())
            {
                return Ok(true);
            }
            let source_args = from.edges("typeArgs")?;
            let target_args = to.edges("typeArgs")?;
            let ([source], [target]) = (source_args.as_slice(), target_args.as_slice()) else {
                return Err(Error::new("ARRAY requires one element type"));
            };
            let source = edit.type_id(*source)?;
            let target = edit.type_id(*target)?;
            // ARRAY_COMPACT yields present elements. Widening each element
            // to Some(value) cannot fail or change which rows survive a join.
            Ok(edit.nullable(target)? && edit.same_type_ignoring_nullability(source, target)?)
        }
        (TypeKind::Integer, TypeKind::Integer) => {
            Ok(crate::lineage::integer_range_contains(to, from)?
                || integers.infallible(edit, id)?)
        }
        (TypeKind::String, TypeKind::String) => Ok(to.data("fixed").and_then(|v| v.as_bool())
            == Some(false)
            && to.data("precision").and_then(|v| v.as_i64()) == Some(-1)),
        _ => Ok(false),
    }
}

/// A single reader can project fields out of a constructed SQL row even if a
/// discarded scalar expression could fail. Keep explicit statements and calls
/// with unknown effects, and never duplicate or move a fallible live field.
fn can_prune_scalar_columns(
    edit: &CircuitEditor,
    before: NodeId,
    after: NodeId,
) -> Result<bool, Error> {
    let body = edit.node(edit.node(before)?.edge("body")?)?;
    if !matches!(body.inner_kind(), Some(InnerKind::Expression(Expr::Tuple)))
        || body.field("fields").is_none()
        || !is_map_projection(edit, after, ProjectionMode::Strict)?
    {
        return Ok(false);
    }
    let paths = feldera_sql_expr::input_field_paths(edit.circuit(), after)?;
    let crate::SourceColumns::Trim(used) =
        crate::input_fields::reader_column_mask(edit.circuit(), after, &paths)?
    else {
        return Ok(false);
    };
    let fields = body.edges("fields")?;
    if used.len() != fields.len() {
        return Err(Error::new(
            "map result and input projection have different widths",
        ));
    }
    for (id, live) in fields.into_iter().zip(used) {
        let usage = if live {
            ColumnUse::Evaluated
        } else {
            ColumnUse::Discarded
        };
        if !check_scalar(edit, id, usage, |_| Ok(false))? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Project each branch of a bag sum before combining its rows. This exposes
/// the requested columns to the branch producers. A cast that can fail must
/// stay after the sum because equal rows with opposite weights can cancel.
pub(super) fn project_sums(circuit: Circuit, next: &mut u64) -> Result<Circuit, Error> {
    let members = body_members(&circuit)?;
    let mut edit = CircuitEditor::new(circuit);
    let mut insertions = BTreeMap::new();
    let mut replacements = BTreeMap::new();
    for &(body, reader) in &members {
        let op = edit.node(reader)?;
        if op.operator_kind() != Some(Op::Map) {
            continue;
        }
        let port = op
            .inputs()
            .next()
            .ok_or_else(|| Error::new("missing map input"))?;
        let sum = edit.node(port.operator)?;
        let Some(kind @ (Op::Sum | Op::AtomicSum | Op::Subtract)) = sum.operator_kind() else {
            continue;
        };
        let inputs: Vec<_> = sum.inputs().collect();
        let function = op.edge("function")?;
        let output = edit.type_id(op.edge("outputType")?)?;
        if !total_projection(&edit, function)? {
            continue;
        }
        let (projection, output, rebound) =
            if is_map_projection(&edit, function, ProjectionMode::Strict)? {
                (edit.expression(function)?, output, None)
            } else {
                // Keep the calculation after the sum. Its operands determine which
                // columns each branch must carry through consolidation.
                let Some(paths) =
                    feldera_sql_expr::live_parameter_field_paths(edit.circuit(), function)?
                else {
                    continue;
                };
                let [paths] = paths.as_slice() else {
                    return Err(Error::new("map requires one row parameter"));
                };
                let layout = crate::row_projection::RowProjection::new(&edit, function, paths)?;
                if !layout.has_unused_fields() {
                    continue;
                }
                let projection = layout.project(&mut edit, next, !paths.is_empty())?;
                let output = crate::replace_projections::projected_type(
                    &mut edit,
                    projection.into(),
                    Op::Map,
                )?;
                let rebound = layout.rebind(&mut edit, function)?;
                (projection, output, Some(rebound))
            };
        let pushdown = ProjectionPushdown {
            producer: kind,
            producer_function: None,
            reader: projection,
            output,
        };
        let projected = pushdown.project_inputs(&mut edit, body, reader, Op::Map, &inputs)?;
        let mut inserted = Vec::with_capacity(projected.len() + 1);
        for port in &projected {
            edit.copy_annotations(reader, port.operator)?;
            inserted.push(port.operator);
        }
        // Other consumers, including recursive outputs, keep reading the original sum.
        let summed = edit.append_operator(
            body,
            port.operator,
            kind,
            &projected,
            [("outputType", Field::Reference(output.into()))],
        )?;
        edit.copy_annotations(port.operator, summed)?;
        inserted.push(summed);
        insertions.insert(reader, inserted);
        let port = OutputPort {
            operator: summed,
            number: 0,
        };
        if let Some(function) = rebound {
            edit.rewire_inputs(reader, &[port])?;
            edit.set_operator_field(reader, "function", Field::Reference(function.into()))?;
        } else {
            replacements.insert(reader, port);
        }
    }
    if insertions.is_empty() {
        return edit.finish();
    }
    place_insertions(&mut edit, &members, |id| {
        insertions.get(&id).into_iter().flatten().copied()
    })?;
    crate::remove_dead_operators(edit.finish_forwarding(&replacements)?.circuit, next)
}

/// Narrow a shared map once, keeping every column used by any of its readers.
/// A recursive output or a reader with an unknown layout needs the original row.
fn narrow_shared_maps(
    edit: &mut CircuitEditor,
    members: &[(NodeId, NodeId)],
    readers: &HashMap<NodeId, usize>,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<(), Error> {
    let mut groups = BTreeMap::<NodeId, Vec<NodeId>>::new();
    for &(_, reader) in members {
        let op = edit.node(reader)?;
        if !matches!(op.operator_kind(), Some(Op::Map | Op::MapIndex)) {
            continue;
        }
        let producer = op
            .inputs()
            .next()
            .ok_or_else(|| Error::new("missing map input"))?
            .operator;
        if readers.get(&producer).is_some_and(|&n| n > 1)
            && edit.node(producer)?.operator_kind() == Some(Op::Map)
        {
            groups.entry(producer).or_default().push(reader);
        }
    }

    'group: for (producer, group) in groups {
        if readers[&producer] != group.len() {
            continue;
        }
        let before = edit.node(producer)?.edge("function")?;
        if !total_projection(edit, before)? {
            continue;
        }
        let mut paths = BTreeSet::new();
        for &reader in &group {
            let function = edit.node(reader)?.edge("function")?;
            if !is_map_projection(edit, function, ProjectionMode::Strict)?
                || !total_projection(edit, function)?
            {
                continue 'group;
            }
            paths.extend(feldera_sql_expr::input_field_paths(
                edit.circuit(),
                function,
            )?);
        }
        let first = edit.node(group[0])?.edge("function")?;
        let layout = crate::row_projection::RowProjection::new(edit, first, &paths)?;
        if !layout.has_unused_fields() {
            continue;
        }
        let project = layout.project(edit, next, !paths.is_empty())?;
        let fused = match compose_projection(edit, before, project.into(), true, warnings) {
            Ok(Some(fused)) => fused,
            Ok(None)
            | Err(
                CompositionError::BindingConflict { .. } | CompositionError::ShadowedParameter(_),
            ) => continue,
            Err(CompositionError::Ir(error)) => return Err(error),
        };
        let output = crate::replace_projections::projected_type(edit, fused.into(), Op::Map)?;
        edit.set_operator_field(producer, "function", Field::Reference(fused.into()))?;
        edit.set_operator_field(producer, "outputType", Field::Reference(output.into()))?;
        let mut widths = BTreeMap::new();
        for reader in group {
            let op = edit.node(reader)?;
            let kind = op.operator_kind().expect("map reader");
            let function = op.edge("function")?;
            let rebound = layout.rebind(edit, function)?;
            let map = crate::replace_projections::SharedProjection::new(
                edit,
                kind,
                rebound.into(),
                output,
                &mut widths,
            )?;
            map.install_reader(edit, reader)?;
        }
    }
    Ok(())
}

pub(super) fn fuse(
    circuit: Circuit,
    next: &mut u64,
    all_tables: bool,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Circuit, Error> {
    let members = body_members(&circuit)?;
    let readers = super::projection_readers(&circuit, &members)?;
    let mut edit = CircuitEditor::new(circuit);
    narrow_shared_maps(&mut edit, &members, &readers, next, warnings)?;
    let mut forwarded = BTreeMap::<NodeId, OutputPort>::new();
    let mut indexes = BTreeMap::new();
    for &(body, reader) in &members {
        let op = edit.node(reader)?;
        let Some(kind @ (Op::Map | Op::MapIndex)) = op.operator_kind() else {
            continue;
        };
        let after = op.edge("function")?;
        let output_type = op.edge("outputType")?;
        let original_input = op
            .inputs()
            .next()
            .ok_or_else(|| Error::new("map has no input"))?;
        let port = forwarded
            .get(&original_input.operator)
            .copied()
            .unwrap_or(original_input);
        let map = edit.node(port.operator)?;
        let indexed_input = match map.operator_kind() {
            Some(Op::Map) => false,
            Some(Op::MapIndex) => true,
            _ => continue,
        };
        let before = map.edge("function")?;
        let shared = readers.get(&original_input.operator) != Some(&1);
        // An aggregate can keep the full index while another reader needs
        // just its key and one value. Compute the smaller index at the source.
        if shared && (!indexed_input || crate::fanout::expensive(edit.circuit(), before)?) {
            continue;
        }
        let input = map
            .inputs()
            .next()
            .ok_or_else(|| Error::new("projection has no input"))?;
        // The intermediate stream can consolidate rows before the reader runs.
        let reader_is_total = total_projection(&edit, after)?
            || !indexed_input
                && null_guards::total_on_filtered_rows(&edit, input.operator, before, after)?;
        if !reader_is_total
            || !(total_projection(&edit, before)?
                || !indexed_input && can_prune_scalar_columns(&edit, before, after)?)
        {
            continue;
        }
        let composed = if indexed_input {
            crate::compose_indexed_projection(&mut edit, before, after, true, next, warnings)
                .map_err(CompositionError::Ir)
        } else {
            compose_projection(&mut edit, before, after, true, warnings)
        };
        match composed {
            Ok(Some(fused)) => {
                // Install the composition at the reader, where Java visits the
                // replacement. A plain map inherits its producer's SQL origin.
                let site = if kind == Op::Map {
                    port.operator
                } else {
                    reader
                };
                let replacement = edit.append_operator(
                    body,
                    site,
                    kind,
                    &[input],
                    [
                        ("function", Field::Reference(fused.into())),
                        ("outputType", Field::Reference(output_type)),
                    ],
                )?;
                edit.copy_annotations(port.operator, replacement)?;
                forwarded.insert(
                    reader,
                    OutputPort {
                        operator: replacement,
                        number: 0,
                    },
                );
                if kind == Op::MapIndex && !shared {
                    indexes.insert(reader, (port.operator, replacement));
                }
            }
            Ok(None)
            | Err(
                CompositionError::BindingConflict { .. } | CompositionError::ShadowedParameter(_),
            ) => (),
            Err(CompositionError::Ir(error)) => return Err(error),
        }
    }
    if !indexes.is_empty() {
        let mut origins = edit.circuit().provenance()?;
        // A chain can use an index fused earlier in this traversal. Compose
        // its origin first, even if the operator IDs are out of body order.
        let updates = members
            .iter()
            .filter_map(|&(_, reader)| {
                let &(source, index) = indexes.get(&reader)?;
                Some((reader, (source, index)))
            })
            .map(|(reader, (source, index))| {
                Ok((index, origins.fuse_origins(index, source, reader)?))
            })
            .collect::<Result<Vec<_>, Error>>()?;
        for (index, origin) in updates {
            edit.set_intermediate_origin(index, origin)?;
        }
    }
    if forwarded.is_empty() {
        return edit.finish();
    }
    crate::stream_rewrites::place_replacements(&mut edit, &members, &forwarded)?;
    let circuit = edit.finish_forwarding(&forwarded)?.circuit;
    Ok(crate::eliminate_dead_code(circuit, next, all_tables)?.circuit)
}

/// Project columns before computing a map over a group or a filtered join.
/// Source filters share a projection across readers later in the schedule.
pub(super) fn split_reader_projections(circuit: Circuit, next: &mut u64) -> Result<Circuit, Error> {
    let members = body_members(&circuit)?;
    let mut edit = CircuitEditor::new(circuit);
    let mut widths = BTreeMap::new();
    let mut insertions = HashMap::new();
    for &(body, reader) in &members {
        let op = edit.node(reader)?;
        let output = match op.operator_kind() {
            Some(Op::MapIndex) => crate::MapOutput::Indexed,
            Some(Op::Map) => crate::MapOutput::Row,
            _ => continue,
        };
        let input = op
            .inputs()
            .next()
            .ok_or_else(|| Error::new("missing map input"))?;
        let producer = edit.node(input.operator)?;
        let projection_kind = match producer.operator_kind() {
            Some(Op::StreamAggregate) => Op::MapIndex,
            Some(Op::Filter)
                if producer.inputs().next().is_some_and(|port| {
                    matches!(
                        edit.circuit()
                            .node(port.operator)
                            .and_then(Node::operator_kind),
                        Some(Op::StreamJoin | Op::StarJoin | Op::LeftJoin | Op::Join)
                    )
                }) =>
            {
                Op::Map
            }
            _ => continue,
        };
        let function = edit.node(reader)?.edge("function")?;
        // Rows equal after projection can cancel before the reader runs.
        // Preserve the evaluation of a fallible reader on those rows.
        if !total_projection(&edit, function)?
            || op
                .data("annotations")
                .and_then(|v| v.as_array())
                .is_some_and(|annotations| annotations.iter().any(|a| a["class"] == "IsProjection"))
        {
            continue;
        }
        let Some(paths) = feldera_sql_expr::live_parameter_field_paths(edit.circuit(), function)?
        else {
            continue;
        };
        let [paths] = paths.as_slice() else {
            return Err(Error::new("map requires one row parameter"));
        };
        if !crate::row_fields::RowFields::new(edit.circuit())
            .map_has_unused_fields(function, paths)?
        {
            continue;
        }
        let Some([project, rebound]) =
            crate::split_map_input(&mut edit, function, paths, output, next)?
        else {
            continue;
        };
        let width = crate::statistics::type_width(
            edit.circuit(),
            edit.node(function)?.edge("type")?,
            &mut widths,
        )?;
        let projected = crate::append_input_projection(
            &mut edit,
            body,
            reader,
            input,
            projection_kind,
            project,
        )?;
        if projection_kind == Op::MapIndex
            && edit.node(reader)?.operator_kind() == Some(Op::MapIndex)
        {
            edit.copy_annotations(reader, projected.operator)?;
        }
        edit.annotate(
            projected.operator,
            serde_json::json!({"class":"IsProjection","outputSize":width}),
        )?;
        insertions.insert(reader, projected.operator);
        edit.rewire_inputs(reader, &[projected])?;
        edit.set_operator_field(reader, "function", Field::Reference(rebound.into()))?;
        edit.clear_annotations(reader)?;
    }
    place_insertions(&mut edit, &members, |id| insertions.get(&id).copied())?;
    edit.finish()
}
