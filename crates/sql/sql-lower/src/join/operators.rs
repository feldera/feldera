//! Index each input by its equality key, then rebuild the joined row from the
//! shared key and both payloads. All three closures borrow their arguments.
use super::Predicate;
use crate::{
    closure::{edge, located},
    source_table::Ids,
    view::Stream,
    Error,
};
use feldera_sql_ir::{
    Circuit, CircuitEditor, ExpressionId, ExpressionKind, Field, NodeId, OperatorKind, OutputPort,
    TypeId,
};
use serde_json::{json, Value};

struct Index {
    operator: NodeId,
    key: TypeId,
    payload: TypeId,
    width: usize,
    key_column: Option<usize>,
}

fn port(operator: NodeId) -> OutputPort {
    OutputPort {
        operator,
        number: 0,
    }
}

fn variable(
    edit: &mut CircuitEditor,
    row: TypeId,
    next: &mut u64,
    position: &Value,
) -> Result<ExpressionId, Error> {
    let reference = edit.reference_type(row)?;
    let path = edit.variable(reference, next)?;
    located(edit, path, position)
}

struct Input {
    operator: NodeId,
    row: TypeId,
    key_column: Option<usize>,
}

impl Input {
    fn read(
        edit: &CircuitEditor,
        stream: &Stream,
        key_column: Option<usize>,
    ) -> Result<Self, Error> {
        let operator = NodeId::Outer(
            stream
                .operator
                .as_u64()
                .ok_or_else(|| Error("missing join input operator".into()))?,
        );
        let ty = edit.node(operator)?.edge("outputType")?;
        let row = edit.type_id(edit.node(ty)?.edge("elementType")?)?;
        Ok(Self {
            operator,
            row,
            key_column,
        })
    }

    /// SQL equality never matches a NULL key. Keep the original tuple type
    /// until indexing, so other reads on this branch still see its SQL types.
    fn filter_nulls(
        &mut self,
        edit: &mut CircuitEditor,
        position: &Value,
        next: &mut u64,
    ) -> Result<Option<NodeId>, Error> {
        let Some(column) = self.key_column else {
            return Ok(None);
        };
        let ty = edit.tuple_field_type(self.row, column)?;
        if !edit.nullable(ty)? {
            return Ok(None);
        }
        let path = variable(edit, self.row, next, position)?;
        let row = edit.dereference(path)?;
        let field = edit.tuple_field(row, column)?;
        let null = edit.null_test(field)?;
        let keep = edit.make_expr(
            null.into(),
            ExpressionKind::Unary,
            edit.expression_type(null)?,
            [
                ("source", edge(null)),
                ("opcode", Field::Data("NOT".into())),
            ],
        )?;
        let function = edit.closure_from_variables(keep, &[path])?;
        let output = edit.node(self.operator)?.edge("outputType")?;
        self.operator = edit.append_operator(
            edit.circuit().root_id(),
            self.operator,
            OperatorKind::Filter,
            &[port(self.operator)],
            [("outputType", edge(output)), ("function", edge(function))],
        )?;
        Ok(Some(self.operator))
    }
}

fn index(
    edit: &mut CircuitEditor,
    input: &Input,
    common_key: Option<TypeId>,
    position: &Value,
    next: &mut u64,
) -> Result<Index, Error> {
    let Input {
        operator: source,
        row,
        key_column,
    } = *input;
    let width = edit.node(row.into())?.edges("tupFields")?.len();
    let path = variable(edit, row, next, position)?;
    let mut keys = Vec::new();
    if let Some(i) = key_column {
        let tuple = edit.dereference(path)?;
        let field = edit.tuple_field(tuple, i)?;
        let field = located(edit, field, position)?;
        let field = edit.clone_if_needed(field)?;
        keys.push(match common_key {
            Some(ty) => edit.cast(path.into(), field, ty)?,
            None => field,
        });
    }
    let key = edit.tuple_expr(path.into(), false, &keys)?;
    let key = located(edit, key, position)?;
    let mut fields = Vec::new();
    let tuple = edit.dereference(path)?;
    for i in 0..width {
        if Some(i) != key_column {
            let field = edit.tuple_field(tuple, i)?;
            fields.push(edit.clone_if_needed(field)?);
        }
    }
    let data = edit.tuple_expr(path.into(), false, &fields)?;
    let pair = edit.tuple_expr(path.into(), true, &[key, data])?;
    let function = edit.closure_from_variables(pair, &[path])?;
    let key = edit.expression_type(key)?;
    let payload = edit.expression_type(data)?;
    let stream = edit.indexed_zset_type(pair.into(), key, payload)?;
    let operator = edit.append_operator(
        edit.circuit().root_id(),
        source,
        OperatorKind::MapIndex,
        &[port(source)],
        [("outputType", edge(stream)), ("function", edge(function))],
    )?;
    Ok(Index {
        operator,
        key,
        payload,
        width,
        key_column,
    })
}

impl Index {
    fn append_fields(
        &self,
        edit: &mut CircuitEditor,
        key: ExpressionId,
        data: ExpressionId,
        fields: &mut Vec<ExpressionId>,
    ) -> Result<(), Error> {
        let mut payload_column = 0;
        for column in 0..self.width {
            let (variable, index) = if Some(column) == self.key_column {
                (key, 0)
            } else {
                payload_column += 1;
                (data, payload_column - 1)
            };
            let row = edit.dereference(variable)?;
            let field = edit.tuple_field(row, index)?;
            fields.push(edit.clone_if_needed(field)?);
        }
        Ok(())
    }
}

/// Reapply the SQL result nullability to key columns after rebuilding the row
/// from a nonnullable index. Each arm keeps the declared type of its own key.
fn restore_result(
    edit: &mut CircuitEditor,
    input: NodeId,
    input_row: TypeId,
    output_row: TypeId,
    position: &Value,
    next: &mut u64,
) -> Result<(NodeId, TypeId), Error> {
    let path = variable(edit, input_row, next, position)?;
    let columns = edit.node(output_row.into())?.edges("tupFields")?;
    let mut fields = Vec::with_capacity(columns.len());
    for (index, target) in columns.into_iter().enumerate() {
        let row = edit.dereference(path)?;
        let field = edit.tuple_field(row, index)?;
        let field = edit.clone_if_needed(field)?;
        fields.push(edit.cast(path.into(), field, edit.type_id(target)?)?);
    }
    let body = edit.tuple_expr(path.into(), false, &fields)?;
    let function = edit.closure_from_variables(body, &[path])?;
    let output = edit.zset_type(output_row)?;
    let map = edit.append_operator(
        edit.circuit().root_id(),
        input,
        OperatorKind::Map,
        &[port(input)],
        [("outputType", edge(output)), ("function", edge(function))],
    )?;
    Ok((map, output))
}

pub(super) fn lower(
    checkpoint: &mut Value,
    ids: &mut Ids,
    inputs: [&Stream; 2],
    predicate: &Predicate,
    origin: &Value,
    cast_types: Option<[Value; 2]>,
) -> Result<(u64, u64), Error> {
    let graph = Circuit::from_json(checkpoint["circuit"].clone())?;
    let (arena, roots) = graph
        .clone()
        .with_inner_roots(cast_types.into_iter().flatten())?;
    let mut edit = CircuitEditor::new(arena);
    let (result_row, common_key) = match roots.as_slice() {
        [row, key] => (
            Some(edit.type_id(*row)?),
            Some(edit.with_nullability(edit.type_id(*key)?, false)?),
        ),
        [] => (None, None),
        _ => unreachable!("one row type and one key type per nullable equality"),
    };
    let mut next = checkpoint["next_generated_name"]
        .as_u64()
        .ok_or_else(|| Error("missing generated name counter".into()))?;
    let position = &predicate.position;
    let mut operators = Vec::new();
    let mut left = Input::read(&edit, inputs[0], predicate.equality.map(|key| key.left))?;
    let mut right = Input::read(&edit, inputs[1], predicate.equality.map(|key| key.right))?;
    for input in [&mut left, &mut right] {
        operators.extend(input.filter_nulls(&mut edit, position, &mut next)?);
    }
    let left = index(&mut edit, &left, common_key, position, &mut next)?;
    let right = index(&mut edit, &right, common_key, position, &mut next)?;
    operators.extend([left.operator, right.operator]);
    let key = variable(&mut edit, left.key, &mut next, position)?;
    let l = variable(&mut edit, left.payload, &mut next, position)?;
    let r = variable(&mut edit, right.payload, &mut next, position)?;
    let mut fields = Vec::with_capacity(left.width + right.width);
    left.append_fields(&mut edit, key, l, &mut fields)?;
    right.append_fields(&mut edit, key, r, &mut fields)?;
    let tuple = edit.tuple_expr(key.into(), false, &fields)?;
    let function = edit.closure_from_variables(tuple, &[key, l, r])?;
    let output = edit.zset_type(edit.expression_type(tuple)?)?;
    let join = edit.append_operator(
        graph.root_id(),
        left.operator,
        OperatorKind::StreamJoin,
        &[port(left.operator), port(right.operator)],
        [
            ("outputType", edge(output)),
            ("function", edge(function)),
            ("balanced", Field::Data(false.into())),
        ],
    )?;
    operators.push(join);
    // The literal TRUE residual gets a row variable even though folding it
    // removes the post-join filter from the circuit.
    if predicate.equality.is_none() {
        CircuitEditor::next_variable_name(&mut next)?;
    }
    let (last, output) = if let Some(row) = result_row {
        let input = edit.expression_type(tuple)?;
        let (map, stream) = restore_result(&mut edit, join, input, row, position, &mut next)?;
        operators.push(map);
        (map, stream)
    } else {
        (join, output)
    };
    // visitJoin also allocates a row variable for the outer-join branches.
    CircuitEditor::next_variable_name(&mut next)?;
    let sum = edit.append_operator(
        graph.root_id(),
        last,
        OperatorKind::Sum,
        &[port(last)],
        [("outputType", edge(output))],
    )?;
    let intermediate = ids.next_origin();
    let positions = if position["start_line_number"] == 0 {
        vec![]
    } else {
        vec![position]
    };
    let provenance = |id, kind, relation| json!({"id":id,"kind":kind,"position":position,"positions":positions,"relation":relation});
    edit.set_intermediate_origin(
        operators[0],
        Some(provenance(intermediate, "IntermediateRel", origin.clone())),
    )?;
    for &op in &operators[1..] {
        edit.set_intermediate_origin(op, Some(json!({"ref":intermediate})))?;
    }
    edit.set_intermediate_origin(
        sum,
        Some(provenance(
            ids.next_origin(),
            "LastRel",
            json!({"ref":origin["id"]}),
        )),
    )?;
    operators.push(sum);
    let operators = edit.circuit().additional_operators(&graph, &operators)?;
    checkpoint["circuit"]["allOperators"]
        .as_array_mut()
        .expect("system operators")
        .extend(operators);
    checkpoint["next_generated_name"] = next.into();
    let (NodeId::Outer(op), NodeId::Inner(ty)) = (sum, output.into()) else {
        unreachable!("typed join graph")
    };
    ids.after_subgraph(op, ty);
    Ok((op, ty))
}
