//! Index by the partition key and run the incremental rank between a
//! differentiation and an integration. The final stream contains the input
//! fields followed by a non-null BIGINT rank.
use super::Rank;
use crate::{
    closure::{edge, located},
    source_table::{range, Ids, RowLayout},
    Error,
};
use feldera_sql_ir::{
    CircuitEditor, ExpressionId, ExpressionKind as Expr, Field, NodeId, OperatorKind as Op,
    OutputPort, TypeId, TypeKind,
};
use serde_json::{json, Value};

fn partition(
    edit: &mut CircuitEditor,
    input: TypeId,
    keys: &[u32],
    next: &mut u64,
    zero: &Value,
) -> Result<(ExpressionId, TypeId, TypeId), Error> {
    let parameter = edit.ref_parameter(input, next)?;
    let mut key_fields = Vec::with_capacity(keys.len());
    for &key in keys {
        let row = edit.deref_parameter(&parameter)?;
        let field = edit.tuple_field(row, key as usize)?;
        key_fields.push(edit.clone_if_needed(field)?);
    }
    let key = edit.tuple_expr(input.into(), false, &key_fields)?;
    let key = located(edit, key, zero)?;
    let width = edit.node(input.into())?.edges("tupFields")?.len();
    let mut values = Vec::with_capacity(width);
    for i in 0..width {
        let path = edit.derive_inner(parameter.path.into(), [])?;
        let row = edit.dereference(edit.expression(path)?)?;
        let value = edit.tuple_field(row, i)?;
        values.push(edit.clone_if_needed(value)?);
    }
    let value = edit.tuple_expr(input.into(), false, &values)?;
    let pair = edit.tuple_expr(input.into(), true, &[key, value])?;
    let function = edit.closure(pair, &[parameter])?;
    let key = edit.expression_type(key)?;
    let index = edit.indexed_zset_type(key.into(), key, edit.expression_type(value)?)?;
    Ok((function, key, index))
}

fn append_rank(
    edit: &mut CircuitEditor,
    input: TypeId,
    rank: TypeId,
    partition_keys: &[u32],
    next: &mut u64,
) -> Result<(ExpressionId, TypeId), Error> {
    let rank = edit.variable(rank, next)?;
    let reference = edit.reference_type(input)?;
    let param = edit.variable(reference, next)?;
    let row = edit.dereference(param)?;
    let width = edit.node(input.into())?.edges("tupFields")?.len();
    let mut fields = Vec::with_capacity(width + 1);
    for i in 0..width {
        if partition_keys.contains(&(i as u32)) {
            continue;
        }
        let field = edit.tuple_field(row, i)?;
        fields.push(edit.clone_if_needed(field)?);
    }
    fields.push(rank);
    let result = edit.tuple_expr(input.into(), false, &fields)?;
    Ok((
        edit.closure_from_variables(result, &[rank, param])?,
        edit.expression_type(result)?,
    ))
}

fn deindex(
    edit: &mut CircuitEditor,
    key: TypeId,
    value: TypeId,
    next: &mut u64,
    position: &Value,
) -> Result<ExpressionId, Error> {
    let refs = [edit.reference_type(key)?, edit.reference_type(value)?];
    let pair = edit.tuple_type(key.into(), true, refs.map(NodeId::from))?;
    let var = edit.variable(pair, next)?;
    let var = located(edit, var, position)?;
    let field = edit.tuple_field(var, 1)?;
    let value = edit.dereference(field)?;
    let value = edit.clone_if_needed(value)?;
    let closure = edit.closure_from_variables(value, &[var])?;
    located(edit, closure, position)
}

/// Restore partition fields from the key and the remaining ranked fields from the value.
fn reassemble(
    edit: &mut CircuitEditor,
    key: TypeId,
    ranked: TypeId,
    keys: &[u32],
    next: &mut u64,
) -> Result<(ExpressionId, TypeId), Error> {
    let width = edit.node(ranked.into())?.edges("tupFields")?.len() + keys.len();
    let refs = [edit.reference_type(key)?, edit.reference_type(ranked)?];
    let pair = edit.tuple_type(key.into(), true, refs.map(NodeId::from))?;
    let var = edit.variable(pair, next)?;
    let mut fields = Vec::with_capacity(width);
    let mut value_column = 0;
    for column in 0..width {
        let (side, index) = match keys.iter().position(|&k| k as usize == column) {
            Some(i) => (0, i),
            None => {
                let i = value_column;
                value_column += 1;
                (1, i)
            }
        };
        let component = edit.tuple_field(var, side)?;
        let row = edit.dereference(component)?;
        let field = edit.tuple_field(row, index)?;
        fields.push(edit.clone_if_needed(field)?);
    }
    let body = edit.tuple_expr(key.into(), false, &fields)?;
    Ok((
        edit.closure_from_variables(body, &[var])?,
        edit.expression_type(body)?,
    ))
}

pub(super) fn build(
    checkpoint: &mut Value,
    ids: &mut Ids,
    rank: &Rank<'_>,
    limit: Option<u32>,
    source: u64,
    row: &RowLayout<'_>,
    origin: &Value,
) -> Result<(u64, u64), Error> {
    let zero = range(0, 0, 0, 0);
    let mut rank_type = ids.node("DBSPTypeInteger", &rank.position);
    rank_type["width"] = 64.into();
    rank_type["signed"] = true.into();
    rank_type["code"] = "INT64".into();
    rank_type["mayBeNull"] = false.into();
    let mut roots = vec![rank_type];
    if limit.is_some() {
        roots.push(ids.singleton(TypeKind::USize, "USIZE", false));
        roots.push(ids.singleton(TypeKind::Any, "ANY", false));
    }
    let mut fragment = ids.operators.fragment_with_shared_payloads(
        &mut checkpoint["circuit"],
        &[source],
        roots,
    )?;
    let edit = &mut fragment.editor;
    let rank_type = edit.type_id(fragment.roots[0])?;
    let source = NodeId::Outer(source);
    let source_type = edit.node(source)?.edge("outputType")?;
    let input = edit.type_id(edit.node(source_type)?.edge("elementType")?)?;
    let mut next = checkpoint["next_generated_name"]
        .as_u64()
        .ok_or_else(|| Error("missing generated name counter".into()))?;
    // Constructing the WindowAggregates reserves its input reference.
    CircuitEditor::next_variable_name(&mut next)?;
    let (index, key, index_stream) = partition(edit, input, rank.keys, &mut next, &zero)?;
    let mut cmp =
        feldera_sql_opt::empty_comparator(edit, rank_type.into(), input, &row.tuple_spelling())?;
    for s in &rank.order {
        cmp = feldera_sql_opt::field_comparator(
            edit,
            rank_type.into(),
            cmp,
            s.field as usize,
            s.ascending,
            s.nulls_first,
        )?;
    }
    let (produce, ranked) = append_rank(
        edit,
        input,
        rank_type,
        if limit.is_some() { rank.keys } else { &[] },
        &mut next,
    )?;
    let ranked_stream = edit.indexed_zset_type(key.into(), key, ranked)?;
    let mut rank_fields = vec![("function", edge(cmp)), ("outputProducer", edge(produce))];
    let (rank_kind, map_kind, flatten, result) = if let Some(limit) = limit {
        let size = edit.type_id(fragment.roots[1])?;
        let any = edit.type_id(fragment.roots[2])?;
        let limit = edit.make_expr(
            size.into(),
            Expr::USizeLiteral,
            size,
            [("value", Field::Data(limit.to_string().into()))],
        )?;
        let equality = edit.make_expr(
            rank_type.into(),
            Expr::EqualityComparator,
            any,
            [("comparator", edge(cmp))],
        )?;
        rank_fields.extend([
            ("numbering", Field::Data("ROW_NUMBER".into())),
            ("limit", edge(limit)),
            ("equalityComparator", edge(equality)),
        ]);
        let (flatten, result) = reassemble(edit, key, ranked, rank.keys, &mut next)?;
        (Op::IndexedTopK, Op::Map, flatten, result)
    } else {
        // The unbounded rank constructor creates an input variable for its order keys.
        CircuitEditor::next_variable_name(&mut next)?;
        (
            Op::RowNumber,
            Op::Deindex,
            deindex(edit, key, ranked, &mut next, &rank.position)?,
            ranked,
        )
    };
    let output = edit.zset_type(result)?;
    let mut prev = source;
    let mut operators = Vec::new();
    for (kind, ty, mut fields) in [
        (Op::MapIndex, index_stream, vec![("function", edge(index))]),
        (Op::Differentiate, index_stream, vec![]),
        (rank_kind, ranked_stream, rank_fields),
        (Op::Integrate, ranked_stream, vec![]),
        (map_kind, output, vec![("function", edge(flatten))]),
    ] {
        fields.push(("outputType", edge(ty)));
        prev = edit.append_operator(
            edit.circuit().root_id(),
            prev,
            kind,
            &[OutputPort {
                operator: prev,
                number: 0,
            }],
            fields,
        )?;
        operators.push(prev);
    }
    let first = ids.next_origin();
    edit.set_intermediate_origin(operators[0],Some(json!({"id":first,"kind":"IntermediateRel","position":zero,"positions":[],"relation":origin})))?;
    let intermediate = ids.next_origin();
    let positioned = |id, kind| json!({"id":id,"kind":kind,"position":rank.position,"positions":[rank.position],"relation":{"ref":origin["id"]}});
    edit.set_intermediate_origin(
        operators[1],
        Some(positioned(intermediate, "IntermediateRel")),
    )?;
    for &op in &operators[2..4] {
        edit.set_intermediate_origin(op, Some(json!({"ref":intermediate})))?;
    }
    edit.set_intermediate_origin(prev, Some(positioned(ids.next_origin(), "LastRel")))?;
    ids.continue_inner_ids(edit.circuit());
    let additional = ids.operators.emit_fragment(fragment, &operators)?;
    checkpoint["circuit"]["allOperators"]
        .as_array_mut()
        .expect("system circuit")
        .extend(additional);
    checkpoint["next_generated_name"] = next.into();
    let (NodeId::Outer(op), NodeId::Inner(ty)) = (prev, NodeId::from(output)) else {
        unreachable!("window operator and stream type")
    };
    ids.after_subgraph(op, ty);
    Ok((op, ty))
}
