//! Build the index, aggregate, flatten, and global-empty-input operators for
//! a single grouping set. The selected aggregates share one input row variable.

use super::Call;
use crate::{
    source_table::{range, Ids, RowLayout},
    Error,
};
use feldera_sql_ir::{
    Circuit, CircuitEditor, ExpressionId, Field, InnerKind, NodeId, OperatorKind as Op, OutputPort,
    TypeId,
};
use feldera_sql_rel_model::{catalog::CatalogSchema, TypeTable};
use serde_json::{json, Value};

pub(super) fn edge(id: impl Into<NodeId>) -> Field {
    Field::Reference(id.into())
}

pub(super) fn located(
    edit: &mut CircuitEditor,
    expr: ExpressionId,
    position: &Value,
) -> Result<ExpressionId, Error> {
    let id = edit.derive_inner(
        expr.into(),
        [
            ("sourceEmpty", Field::Data(false.into())),
            ("position", Field::Data(position.clone())),
        ],
    )?;
    Ok(edit.expression(id)?)
}

pub(super) struct Grouping<'a> {
    pub(super) keys: &'a [u32],
    pub(super) calls: &'a [Call],
    pub(super) input: &'a CatalogSchema,
    pub(super) output: &'a CatalogSchema,
}

impl Grouping<'_> {
    pub(super) fn lower(
        &self,
        checkpoint: &mut Value,
        ids: &mut Ids,
        types: &TypeTable,
        input_operator: u64,
        relation: &Value,
    ) -> Result<(u64, u64), Error> {
        let position = range(0, 0, 0, 0);
        let graph = Circuit::from_json(checkpoint["circuit"].clone())?;
        let output_row = RowLayout::new(self.output, types)?.tuple(ids, &position, true);
        let input_row = RowLayout::new(self.input, types)?.tuple(ids, &position, true);
        let (arena, roots) = graph.clone().with_inner_roots([output_row, input_row])?;
        let mut edit = CircuitEditor::new(arena);
        let output = edit.type_id(roots[0])?;
        let input = edit.type_id(roots[1])?;
        let mut next = checkpoint["next_generated_name"]
            .as_u64()
            .ok_or_else(|| Error("missing generated name counter".into()))?;
        let indexed = index_input(
            &mut edit,
            input,
            self.keys,
            self.input.columns.len(),
            &mut next,
        )?;
        let mut operators = Vec::new();
        let mut input_port = NodeId::Outer(input_operator);
        let mut append = |edit: &mut CircuitEditor,
                          kind: Op,
                          fields: Vec<(&'static str, Field)>|
         -> Result<NodeId, Error> {
            let op = edit.append_operator(
                graph.root_id(),
                input_port,
                kind,
                &[OutputPort {
                    operator: input_port,
                    number: 0,
                }],
                fields,
            )?;
            input_port = op;
            operators.push(op);
            Ok(op)
        };
        let index = append(
            &mut edit,
            Op::MapIndex,
            vec![
                ("outputType", edge(indexed.stream)),
                ("function", edge(indexed.function)),
            ],
        )?;
        let origin_id = ids.next_origin();
        edit.set_intermediate_origin(index, Some(json!({"id":origin_id,"kind":"IntermediateRel","position":position,"positions":[],"relation":relation})))?;
        let fold = aggregate_list(
            &mut edit,
            input,
            output,
            indexed.key,
            self.calls,
            &mut next,
            &position,
        )?;
        append(
            &mut edit,
            Op::StreamAggregate,
            vec![
                ("aggregate", edge(fold.list)),
                ("outputType", edge(fold.stream)),
            ],
        )?;

        let flatten = flatten_result(
            &mut edit,
            indexed.global_key,
            fold.row,
            output,
            self.keys.len(),
            self.calls,
            &mut next,
        )?;
        let mut stream = edit.zset_type(output)?;
        append(
            &mut edit,
            Op::Map,
            vec![("outputType", edge(stream)), ("function", edge(flatten))],
        )?;
        if self.keys.is_empty() {
            let empty = fold
                .zeroes
                .iter()
                .map(|&zero| {
                    let copy = edit.derive_inner(zero.into(), [])?;
                    edit.expression(copy)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let default = edit.tuple_expr(output.into(), false, &empty)?;
            stream = edit.zset_type(edit.expression_type(default)?)?;
            append(
                &mut edit,
                Op::AggregateZero,
                vec![("outputType", edge(stream)), ("function", edge(default))],
            )?;
        }
        let sum = append(&mut edit, Op::Sum, vec![("outputType", edge(stream))])?;
        for op in &operators[1..operators.len() - 1] {
            edit.set_intermediate_origin(*op, Some(json!({"ref":origin_id})))?;
        }
        edit.set_intermediate_origin(sum, Some(json!({"id":ids.next_origin(),"kind":"LastRel","position":position,"positions":[],"relation":{"ref":relation["id"]}})))?;
        let additional = edit.circuit().additional_operators(&graph, &operators)?;
        checkpoint["circuit"]["allOperators"]
            .as_array_mut()
            .expect("system operators")
            .extend(additional);
        checkpoint["next_generated_name"] = next.into();
        let (NodeId::Outer(op), NodeId::Inner(ty)) = (sum, NodeId::from(stream)) else {
            unreachable!("typed aggregate graph")
        };
        ids.after_subgraph(op, ty);
        Ok((op, ty))
    }
}

struct IndexedInput {
    function: ExpressionId,
    stream: TypeId,
    key: TypeId,
    global_key: TypeId,
}

fn index_input(
    edit: &mut CircuitEditor,
    input: TypeId,
    keys: &[u32],
    input_width: usize,
    next: &mut u64,
) -> Result<IndexedInput, Error> {
    let index_parameter = edit.ref_parameter(input, next)?;
    let mut key_fields = Vec::with_capacity(keys.len());
    for &i in keys {
        let tuple = edit.deref_parameter(&index_parameter)?;
        let field = edit.tuple_field(tuple, i as usize)?;
        key_fields.push(edit.clone_if_needed(field)?);
    }
    let key = edit.tuple_expr(input.into(), false, &key_fields)?;
    let key_ty = edit.expression_type(key)?;
    let mut columns = Vec::with_capacity(input_width);
    for i in 0..input_width {
        // Flattening the input copies the variable path for each read.
        let path = edit.derive_inner(index_parameter.path.into(), [])?;
        let tuple = edit.dereference(edit.expression(path)?)?;
        let field = edit.tuple_field(tuple, i)?;
        columns.push(edit.clone_if_needed(field)?);
    }
    let value = edit.tuple_with_type_at(index_parameter.path.into(), input, &columns)?;
    let pair = edit.tuple_expr(input.into(), true, &[key, value])?;
    let make_index = edit.closure(pair, &[index_parameter])?;
    let index_type = edit.indexed_zset_type(input.into(), key_ty, input)?;
    let global_key = edit.tuple_type(
        input.into(),
        false,
        key_fields
            .iter()
            .map(|k| edit.expression_type(*k).map(NodeId::from))
            .collect::<Result<Vec<_>, _>>()?,
    )?;
    Ok(IndexedInput {
        function: make_index,
        stream: index_type,
        key: key_ty,
        global_key,
    })
}

struct Fold {
    list: NodeId,
    row: TypeId,
    stream: TypeId,
    zeroes: Vec<ExpressionId>,
}

fn aggregate_list(
    edit: &mut CircuitEditor,
    input: TypeId,
    output: TypeId,
    key: TypeId,
    calls: &[Call],
    next: &mut u64,
    position: &Value,
) -> Result<Fold, Error> {
    let group_width = edit.node(output.into())?.edges("tupFields")?.len() - calls.len();
    let row_ref = edit.reference_type(input)?;
    let row = edit.variable(row_ref, next)?;
    let mut aggregates = Vec::with_capacity(calls.len());
    let mut zeroes = Vec::with_capacity(calls.len());
    for (i, call) in calls.iter().enumerate() {
        let result = edit.tuple_field_type(output, group_width + i)?;
        let (aggregate, zero) = call.lower(edit, row, result, next)?;
        aggregates.push(edge(aggregate));
        zeroes.push(zero);
    }
    let cached = edit.tuple_expr(row.into(), false, &zeroes)?;
    let cached = located(edit, cached, position)?;
    let agg_row = edit.expression_type(cached)?;
    let list = edit.inner_at(
        input.into(),
        InnerKind::AggregateList,
        [
            ("rowVar", edge(row)),
            ("aggregates", Field::Array(aggregates)),
            ("cachedEmptySetResult", edge(cached)),
        ],
    )?;
    let indexed_result = edit.indexed_zset_type(agg_row.into(), key, agg_row)?;
    Ok(Fold {
        list,
        row: agg_row,
        stream: indexed_result,
        zeroes,
    })
}

fn flatten_result(
    edit: &mut CircuitEditor,
    key: TypeId,
    agg_row: TypeId,
    output: TypeId,
    group_width: usize,
    calls: &[Call],
    next: &mut u64,
) -> Result<ExpressionId, Error> {
    let key_ref = edit.reference_type(key)?;
    let value_ref = edit.reference_type(agg_row)?;
    let pair_ty = edit.tuple_type(output.into(), true, [key_ref.into(), value_ref.into()])?;
    let kv = edit.variable(pair_ty, next)?;
    let mut fields = Vec::with_capacity(group_width + calls.len());
    let read = |edit: &mut CircuitEditor, side, i| {
        let part = edit.tuple_field(kv, side)?;
        let tuple = edit.dereference(part)?;
        let field = edit.tuple_field(tuple, i)?;
        edit.clone_if_needed(field)
    };
    for i in 0..group_width {
        fields.push(read(edit, 0, i)?);
    }
    for (i, call) in calls.iter().enumerate() {
        let value = read(edit, 1, i)?;
        let target = edit.tuple_field_type(output, group_width + i)?;
        let cast = edit.cast(value.into(), value, target)?;
        fields.push(if cast != value {
            located(edit, cast, &call.position)?
        } else {
            value
        });
    }
    let tuple = edit.tuple_with_type(output, &fields)?;
    let flatten = edit.closure_from_variables(tuple, &[kv])?;

    Ok(flatten)
}
