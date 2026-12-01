//! Lower positional set operations from typed FRel to collection operators.

mod coercion;
mod permutation;
use coercion::SetCoercions;

use super::{
    source_table::{range, Ids},
    view::{Query, Stream},
    Error,
};
use feldera_sql_ir::{NodeId, OperatorKind as Op, OutputPort};
use feldera_sql_opt::{stream_multiplicities, Multiplicities};
use feldera_sql_rel_model::{
    catalog::CatalogSchema, input_producers::SetKind, relation_properties::Properties,
};
use serde_json::{json, Value};
use std::rc::Rc;

pub(super) fn lower(
    checkpoint: &mut Value,
    query: &mut Query<'_>,
    ids: &mut Ids,
    schema: &CatalogSchema,
    relation: u32,
    all: bool,
    nested: bool,
) -> Result<Stream, Error> {
    let program = query.program;
    let properties = &program.properties.relations[relation as usize];
    let producer = &program.producers.relations[relation as usize];
    let kind = producer
        .form
        .set_kind()
        .ok_or_else(|| Error("invalid set relation".into()))?;
    if producer.inputs.len() < 2
        || !properties.metadata.traits.is_empty()
        || !properties.metadata.only_alias_hints()
    {
        return Err(Error(
            "expected a positional set operation of at least two inputs".into(),
        ));
    }
    let mut inputs = Vec::with_capacity(producer.inputs.len());
    let mut schemas = Vec::new();
    for &input in &producer.inputs {
        // Input rows retain their own names. The SQL result inherits its
        // names from the left operand, and the view can rename them again.
        let child = super::projection::input_schema(program, input, schema)?;
        inputs.push(query.set_operand(checkpoint, ids, &child, input)?);
        schemas.push(child);
    }
    permutation::warn(
        &mut checkpoint["diagnostics"],
        &program.table.type_table,
        kind,
        &schemas,
    )?;
    let id = ids.relation(relation);
    let operation = format!("{}{}", kind.keyword(), if all { " ALL" } else { "" });
    let separator = format!("\n{operation}\n");
    let mut sql = Vec::with_capacity(inputs.len());
    let mut named_sql = Vec::new();
    let mut aliases = 0;
    for ((child, stream), schema) in producer.inputs.iter().zip(&inputs).zip(&schemas) {
        // A set expression prints its operands in one alias scope, including
        // aliases allocated by earlier operands whose SQL elides them.
        let scoped = if aliases != 0 && stream.select.as_ref().is_some_and(|s| s.has_join) {
            Some(query.select_in_scope(*child, schema, aliases)?)
        } else {
            None
        };
        let original = stream.origin["sql"]
            .as_str()
            .ok_or_else(|| Error("missing input SQL".into()))?;
        let operand = match query.nested_set_sql.get(child) {
            Some(nested) => format!("SELECT *\nFROM ({nested})"),
            None => match &scoped {
                Some(select) => select.render_sql(schema, !original.starts_with("SELECT *\n"))?,
                None => original.to_owned(),
            },
        };
        if nested {
            let named = match (
                &program.properties.relations[*child as usize].fields,
                scoped.as_ref().or(stream.select.as_ref()),
            ) {
                (Properties::Project { .. }, Some(select)) => select.derived_projection(schema)?,
                _ => operand.clone(),
            };
            named_sql.push(named);
        }
        aliases += stream.select.as_ref().map_or(1, |s| s.alias_count() + 1);
        sql.push(operand);
    }
    if nested {
        query
            .nested_set_sql
            .insert(relation, named_sql.join(&separator));
    }
    let sql = sql.join(&separator);
    let select = super::select_sql::SelectSql::derived(&sql, schema, aliases);
    let origin = set_origin(kind, &inputs, all, id, ids.plan(relation)?, sql)?;
    let distinct_inputs = !all && kind != SetKind::Union;
    let needs_cast = schemas.iter().any(|input| {
        input
            .columns
            .iter()
            .map(|c| c.ty)
            .ne(schema.columns.iter().map(|c| c.ty))
    });
    let multiplicities = if distinct_inputs {
        stream_multiplicities(&ids.operators.snapshot(&checkpoint["circuit"])?)?
    } else {
        Multiplicities::new()
    };
    let generated = checkpoint["next_generated_name"]
        .as_u64()
        .ok_or_else(|| Error("missing generated name counter".into()))?;
    let coercions = if needs_cast {
        let ports = inputs
            .iter()
            .map(|input| {
                input
                    .operator
                    .as_u64()
                    .ok_or_else(|| Error("missing set input operator".into()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let fragment =
            ids.operators
                .fragment_with_shared_payloads(&mut checkpoint["circuit"], &ports, [])?;
        Some(SetCoercions::new(
            program,
            ids,
            schema,
            &schemas,
            &inputs,
            fragment.editor.circuit(),
        )?)
    } else {
        None
    };
    let circuit = &mut checkpoint["circuit"];
    let mut writer = SetWriter {
        operators: circuit["allOperators"]
            .as_array_mut()
            .expect("system operators"),
        ids,
        relation: origin.clone(),
        intermediate: None,
    };
    let mut operands = SetInputs {
        streams: &inputs,
        multiplicities,
        coercions,
        generated,
    };
    let output = writer.combine(kind, all, &mut operands)?;
    checkpoint["next_generated_name"] = operands.generated.into();
    Ok(Stream {
        select: Some(select),
        operator: output.id.into(),
        output_type: json!({"node":output.ty}),
        relation: json!({"ref":id}),
        origin,
    })
}

#[derive(Clone, Copy)]
struct Port {
    id: u64,
    ty: u64,
}

struct SetInputs<'a> {
    streams: &'a [Rc<Stream>],
    multiplicities: Multiplicities,
    coercions: Option<SetCoercions>,
    generated: u64,
}

impl SetInputs<'_> {
    fn port(
        &mut self,
        writer: &mut SetWriter<'_>,
        index: usize,
        negate: bool,
    ) -> Result<Port, Error> {
        let mut port = writer.input(&self.streams[index], &self.multiplicities)?;
        if negate {
            port = writer.operator(Op::Negate, &[port], false);
        }
        match &mut self.coercions {
            Some(coercions) => coercions.apply(writer, port, index, &mut self.generated),
            None => Ok(port),
        }
    }
}

struct SetWriter<'a> {
    operators: &'a mut Vec<Value>,
    ids: &'a mut Ids,
    /// The first use emits the full relation. Subsequent uses emit a reference.
    relation: Value,
    intermediate: Option<u64>,
}

impl SetWriter<'_> {
    fn provenance(&mut self, last: bool) -> Value {
        if let Some(id) = self.intermediate.filter(|_| !last) {
            return json!({"ref":id});
        }
        let id = self.ids.next_origin();
        if !last {
            self.intermediate = Some(id);
        }
        let relation_id = self
            .relation
            .get("id")
            .unwrap_or(&self.relation["ref"])
            .clone();
        let relation = std::mem::replace(&mut self.relation, json!({"ref":relation_id}));
        provenance(id, last, relation)
    }

    fn emit(&mut self, op: Op, inputs: &[Port], provenance: Value) -> Port {
        let id = self.ids.next_operator();
        let ty = inputs[0].ty;
        let edges: Vec<_> = inputs
            .iter()
            .map(|input| json!({"operator":{"node":input.id},"outputNumber":0}))
            .collect();
        self.operators
            .push(json!({"class":op.wire_name(),"id":id,"inputs":edges,
            "outputType":{"node":ty},"annotations":[],"provenance":provenance}));
        Port { id, ty }
    }

    fn operator(&mut self, op: Op, inputs: &[Port], last: bool) -> Port {
        let provenance = self.provenance(last);
        self.emit(op, inputs, provenance)
    }

    fn input(&mut self, stream: &Stream, facts: &Multiplicities) -> Result<Port, Error> {
        let id = stream
            .operator
            .as_u64()
            .ok_or_else(|| Error("missing set input operator".into()))?;
        let port = Port {
            id,
            ty: stream.output_type["node"]
                .as_u64()
                .ok_or_else(|| Error("missing set stream type".into()))?,
        };
        if facts.is_empty() {
            return Ok(port);
        }
        let key = OutputPort {
            operator: NodeId::Outer(id),
            number: 0,
        };
        match facts.get(&key) {
            Some(true) => {
                let source = provenance(self.ids.next_origin(), false, stream.relation.clone());
                Ok(self.emit(Op::StreamDistinct, &[port], source))
            }
            Some(false) => Ok(port),
            None => Err(Error(format!("missing multiplicity of set input {id}"))),
        }
    }

    /// Retain positive weights for EXCEPT ALL, or emit one copy per positive
    /// weight for EXCEPT DISTINCT. Positive operates on a delta stream.
    fn difference(&mut self, inputs: &[Port], all: bool) -> Port {
        let sum = self.operator(Op::Sum, inputs, false);
        if all {
            let delta = self.operator(Op::Differentiate, &[sum], false);
            let positive = self.operator(Op::Positive, &[delta], false);
            self.operator(Op::Integrate, &[positive], true)
        } else {
            self.operator(Op::StreamDistinct, &[sum], true)
        }
    }

    fn combine(
        &mut self,
        kind: SetKind,
        all: bool,
        inputs: &mut SetInputs<'_>,
    ) -> Result<Port, Error> {
        let first = inputs.port(self, 0, false)?;
        if kind == SetKind::Intersect {
            let mut current = first;
            for index in 1..inputs.streams.len() {
                // A intersect B = A minus (A minus B), for sets and multisets.
                let next = inputs.port(self, index, false)?;
                let negative = self.operator(Op::Negate, &[next], false);
                let difference = self.difference(&[current, negative], all);
                let negative_difference = self.operator(Op::Negate, &[difference], false);
                current = self.operator(Op::Sum, &[current, negative_difference], false);
            }
            return Ok(current);
        }
        let mut ports = vec![first];
        for index in 1..inputs.streams.len() {
            ports.push(inputs.port(self, index, kind == SetKind::Except)?);
        }
        if kind == SetKind::Except {
            return Ok(self.difference(&ports, all));
        }
        let sum = self.operator(Op::Sum, &ports, all);
        Ok(if all {
            sum
        } else {
            self.operator(Op::StreamDistinct, &[sum], true)
        })
    }
}

fn provenance(id: u64, last: bool, relation: Value) -> Value {
    json!({"id":id,"kind":if last {"LastRel"} else {"IntermediateRel"},
           "position":range(0,0,0,0),"positions":[],"relation":relation})
}

fn set_origin(
    kind: SetKind,
    inputs: &[Rc<Stream>],
    all: bool,
    id: usize,
    plan: u64,
    sql: String,
) -> Result<Value, Error> {
    let form = kind.form();
    let mut digest = Vec::new();
    let mut text = format!("{form:?}(all=[{all}])");
    for (ordinal, stream) in inputs.iter().enumerate() {
        let child = &stream.origin;
        let child_text = child["text"]
            .as_str()
            .ok_or_else(|| Error("missing input plan text".into()))?;
        let (kind, _) = child_text
            .split_once('(')
            .ok_or_else(|| Error("missing input relation kind".into()))?;
        let child_id = child["relId"]
            .as_u64()
            .ok_or_else(|| Error("missing input relation ID".into()))?;
        digest.push(format!("input#{ordinal}={kind}#{child_id}"));
        text.push_str("\n  ");
        text.push_str(&child_text.replace('\n', "\n  "));
    }
    digest.push(format!("all={all}"));
    let operation = format!("{}{}", kind.keyword(), if all { " ALL" } else { "" });
    let stateful = match kind {
        SetKind::Union => (!all).then(|| "a UNION".to_owned()),
        SetKind::Intersect | SetKind::Except => Some(format!("an {operation}")),
    };
    Ok(
        json!({"id":id,"relId":id,"planId":plan,"tableScan":false,"digest":format!("{form:?}.({})",digest.join(",")),
              "text":text,"sql":sql,"statefulSqlName":stateful,"origin":inputs[0].origin["origin"]}),
    )
}
