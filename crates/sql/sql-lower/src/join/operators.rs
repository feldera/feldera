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
    Circuit, CircuitEditor, ExpressionId, Field, NodeId, OperatorKind, OutputPort, TypeId,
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

fn index(
    edit: &mut CircuitEditor,
    input: &Stream,
    key_column: Option<usize>,
    position: &Value,
    next: &mut u64,
) -> Result<Index, Error> {
    let source = NodeId::Outer(
        input
            .operator
            .as_u64()
            .ok_or_else(|| Error("missing join input operator".into()))?,
    );
    let stream = edit.node(source)?.edge("outputType")?;
    let row = edit.type_id(edit.node(stream)?.edge("elementType")?)?;
    let width = edit.node(row.into())?.edges("tupFields")?.len();
    let path = variable(edit, row, next, position)?;
    let mut keys = Vec::new();
    if let Some(i) = key_column {
        let tuple = edit.dereference(path)?;
        let field = edit.tuple_field(tuple, i)?;
        let field = located(edit, field, position)?;
        keys.push(edit.clone_if_needed(field)?);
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

pub(super) fn lower(
    checkpoint: &mut Value,
    ids: &mut Ids,
    inputs: [&Stream; 2],
    predicate: &Predicate,
    origin: &Value,
) -> Result<(u64, u64), Error> {
    let graph = Circuit::from_json(checkpoint["circuit"].clone())?;
    let mut edit = CircuitEditor::new(graph.clone());
    let mut next = checkpoint["next_generated_name"]
        .as_u64()
        .ok_or_else(|| Error("missing generated name counter".into()))?;
    let position = &predicate.position;
    let [left, right] = inputs;
    let left = index(
        &mut edit,
        left,
        predicate.keys.map(|k| k[0]),
        position,
        &mut next,
    )?;
    let right = index(
        &mut edit,
        right,
        predicate.keys.map(|k| k[1]),
        position,
        &mut next,
    )?;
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
    let sum = edit.append_operator(
        graph.root_id(),
        join,
        OperatorKind::Sum,
        &[port(join)],
        [("outputType", edge(output))],
    )?;
    let intermediate = ids.next_origin();
    let positions = if position["start_line_number"] == 0 {
        vec![]
    } else {
        vec![position]
    };
    edit.set_intermediate_origin(left.operator,Some(json!({"id":intermediate,"kind":"IntermediateRel","position":position,"positions":positions,"relation":origin})))?;
    for op in [right.operator, join] {
        edit.set_intermediate_origin(op, Some(json!({"ref":intermediate})))?;
    }
    edit.set_intermediate_origin(sum,Some(json!({"id":ids.next_origin(),"kind":"LastRel","position":position,"positions":positions,"relation":{"ref":origin["id"]}})))?;
    let operators = edit
        .circuit()
        .additional_operators(&graph, &[left.operator, right.operator, join, sum])?;
    checkpoint["circuit"]["allOperators"]
        .as_array_mut()
        .expect("system operators")
        .extend(operators);
    // A Cartesian join evaluates the constant TRUE residual against a fresh
    // row variable. Folding the predicate removes the filter from the circuit.
    if predicate.keys.is_none() {
        CircuitEditor::next_variable_name(&mut next)?;
    }
    // visitJoin also allocates a row variable for the outer-join branches.
    CircuitEditor::next_variable_name(&mut next)?;
    checkpoint["next_generated_name"] = next.into();
    let (NodeId::Outer(op), NodeId::Inner(ty)) = (sum, output.into()) else {
        unreachable!("typed join graph")
    };
    ids.after_subgraph(op, ty);
    Ok((op, ty))
}
