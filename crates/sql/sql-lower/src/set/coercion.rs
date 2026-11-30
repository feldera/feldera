//! Coerce set operands after duplicate elimination and, for EXCEPT, negation.
//! Rows with NULL in a nonnullable result field cannot contribute to the set.
use super::{Port, SetWriter};
use crate::closure::ExpressionInputs;
use crate::{
    closure::{ParameterField, RowParameter},
    source_table::{range, stream_type, Ids, RowLayout},
    view::{reference, Stream},
    Error,
};
use feldera_sql_ir::{Circuit, NodeId};
use feldera_sql_rel_model::{catalog::CatalogSchema, program::Program, types::TypeKind};
use serde_json::{json, Value};
use std::rc::Rc;

pub(super) struct SetCoercions {
    target_tuple: Value,
    target_fields: Vec<Value>,
    inputs: Vec<Option<InputCast>>,
}

struct InputCast {
    position: Option<Value>,
    tuple: Value,
    fields: Vec<ParameterField>,
    casts: Vec<FieldCast>,
    requires_nonnull: Vec<usize>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FieldCast {
    Identity,
    Scalar,
    Array,
}

impl SetCoercions {
    pub(super) fn new(
        program: &Program,
        ids: &mut Ids,
        target: &CatalogSchema,
        schemas: &[CatalogSchema],
        inputs: &[Rc<Stream>],
        graph: &Circuit,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table;
        let target_tuple = RowLayout::new(target, types)?.tuple(ids, &range(0, 0, 0, 0), true);
        let target_fields = target_tuple["tupFields"]
            .as_array()
            .expect("constructed tuple")
            .iter()
            .map(reference)
            .collect::<Result<_, _>>()?;
        let mut casts = Vec::with_capacity(inputs.len());
        for (schema, stream) in schemas.iter().zip(inputs) {
            if schema.columns.len() != target.columns.len() {
                return Err(Error(
                    "set operand has a different width from the result".into(),
                ));
            }
            casts.push(InputCast::resolve(types, target, schema, stream, graph)?);
        }
        Ok(Self {
            inputs: casts,
            target_tuple,
            target_fields,
        })
    }

    pub(super) fn apply(
        &mut self,
        writer: &mut SetWriter<'_>,
        mut port: Port,
        index: usize,
        name: &mut u64,
    ) -> Result<Port, Error> {
        let Some(input) = &self.inputs[index] else {
            return Ok(port);
        };
        let position = range(0, 0, 0, 0);
        let ids = &mut *writer.ids;
        if !input.requires_nonnull.is_empty() {
            let parameter = RowParameter::with_tuple(
                ids,
                input.tuple.clone(),
                input.fields.clone(),
                *name,
                input.position.as_ref(),
            )?;
            *name += 1;
            let closure = input.nonnull_filter(ids, parameter)?;
            port = writer.unary("DBSPFilterOperator", port, json!({"node":port.ty}), closure)?;
        }

        let ids = &mut *writer.ids;
        let mut parameter = RowParameter::with_tuple(
            ids,
            input.tuple.clone(),
            input.fields.clone(),
            *name,
            input.position.as_ref(),
        )?;
        // Tuple-cast reduction allocates one parameter for each component caster.
        *name += 1 + input.fields.len() as u64;
        let mut fields = Vec::with_capacity(input.fields.len());
        for (i, cast_kind) in input.casts.iter().enumerate() {
            let mut field = parameter.read_cast_field(ids, i)?;
            if let Some(mut cast) = match cast_kind {
                FieldCast::Identity => None,
                FieldCast::Array => Some(ids.generated("DBSPCastExpression")),
                FieldCast::Scalar => Some(ids.node("DBSPCastExpression", &position)),
            } {
                cast["type"] = self.target_fields[i].clone();
                cast["source"] = field;
                cast["safe"] = "SqlUnsafe".into();
                field = cast;
            }
            fields.push(field);
        }
        let mut result = ids.generated("DBSPTypeTuple");
        result["tupFields"] = fields
            .iter()
            .map(|f| f["type"].clone())
            .collect::<Vec<_>>()
            .into();
        result["code"] = "TUPLE".into();
        result["mayBeNull"] = false.into();
        let mut body = ids.generated("DBSPTupleExpression");
        body["type"] = reference(&result)?;
        body["fields"] = fields.into();
        let closure = parameter.close(ids, result, body, None)?;
        let target_ref = reference(&self.target_tuple)?;
        let tuple = std::mem::replace(&mut self.target_tuple, target_ref);
        let ty = stream_type(ids, tuple, &position)?;
        writer.unary("DBSPMapOperator", port, ty, closure)
    }
}

fn boolean_type(ids: &mut Ids) -> Value {
    let mut ty = ids.generated("DBSPTypeBool");
    ty["code"] = "BOOL".into();
    ty["mayBeNull"] = false.into();
    ty
}

impl InputCast {
    fn nonnull_filter(&self, ids: &mut Ids, mut parameter: RowParameter) -> Result<Value, Error> {
        let mut condition = None;
        for &index in &self.requires_nonnull {
            let mut null = ids.generated("DBSPIsNullExpression");
            let boolean = boolean_type(ids);
            null["expression"] = parameter.read(ids, index)?;
            null["type"] = boolean;
            condition = Some(match condition {
                None => null,
                Some(left) => {
                    let mut or = ids.generated("DBSPBinaryExpression");
                    let boolean = boolean_type(ids);
                    or["type"] = boolean;
                    or["opcode"] = "OR".into();
                    or["left"] = left;
                    or["right"] = null;
                    or
                }
            });
        }
        let mut condition = condition.expect("at least one nonnull field");
        let bool_ref = reference(&condition["type"])?;
        let result = std::mem::replace(&mut condition["type"], bool_ref.clone());
        let mut not = ids.generated("DBSPUnaryExpression");
        not["type"] = bool_ref;
        not["source"] = condition;
        not["opcode"] = "NOT".into();
        parameter.close(ids, result, not, None)
    }

    fn resolve(
        types: &feldera_sql_rel_model::TypeTable,
        target: &CatalogSchema,
        schema: &CatalogSchema,
        stream: &Stream,
        graph: &Circuit,
    ) -> Result<Option<Self>, Error> {
        let mut casts = Vec::with_capacity(schema.columns.len());
        let mut requires_nonnull = Vec::new();
        for (i, (input, output)) in schema.columns.iter().zip(&target.columns).enumerate() {
            let a = &types.types[input.ty.0 as usize];
            let b = &types.types[output.ty.0 as usize];
            if a.kind != b.kind
                || a.nullable != b.nullable
                    && matches!(a.kind, TypeKind::Map { .. } | TypeKind::Row { .. })
            {
                return Err(Error(
                    "set operand requires a structural or scalar type conversion".into(),
                ));
            }
            casts.push(if a.nullable == b.nullable {
                FieldCast::Identity
            } else if matches!(a.kind, TypeKind::Array { .. }) {
                FieldCast::Array
            } else {
                FieldCast::Scalar
            });
            if a.nullable && !b.nullable {
                requires_nonnull.push(i);
            }
        }
        if casts.iter().all(|cast| *cast == FieldCast::Identity) {
            return Ok(None);
        }
        let layout = RowLayout::new(schema, types)?;
        let stream_id = stream.output_type["node"]
            .as_u64()
            .ok_or_else(|| Error("missing set stream type".into()))?;
        let node = |id| {
            graph
                .node(id)
                .ok_or_else(|| Error(format!("missing set input type {id:?}")))
        };
        let element = node(NodeId::Inner(stream_id))?.edge("elementType")?;
        let inner = |id| match id {
            NodeId::Inner(n) => Ok(json!({"node":n})),
            _ => Err(Error("expected an inner type node".into())),
        };
        let columns = node(element)?.edges("tupFields")?;
        if columns.len() != casts.len() {
            return Err(Error("set input tuple differs from its schema".into()));
        }
        let fields = columns
            .into_iter()
            .enumerate()
            .map(|(i, id)| {
                Ok(ParameterField {
                    ty: inner(id)?,
                    position: node(id)?
                        .field("position")
                        .map(|p| p.source_range().map(|r| json!(r)))
                        .transpose()?,
                    nullable: layout.column_layout(i).nullable(),
                    null_type: layout.column_layout(i).is_null_type(),
                    needs_clone: layout.column_layout(i).needs_clone(),
                })
            })
            .collect::<Result<_, Error>>()?;
        let position = node(element)?
            .field("position")
            .map(|p| p.source_range().map(|r| json!(r)))
            .transpose()?;
        Ok(Some(Self {
            position,
            tuple: inner(element)?,
            fields,
            casts,
            requires_nonnull,
        }))
    }
}

impl SetWriter<'_> {
    fn unary(&mut self, class: &str, port: Port, ty: Value, closure: Value) -> Result<Port, Error> {
        let output_type = reference(&ty)?["node"]
            .as_u64()
            .expect("inner type reference");
        let id = self.ids.next_operator();
        let provenance = self.provenance(false);
        self.operators.push(json!({"class":class,"id":id,"provenance":provenance,"annotations":[],
            "inputs":[{"operator":{"node":port.id},"outputNumber":0}],"outputType":ty,"function":closure}));
        Ok(Port {
            id,
            ty: output_type,
        })
    }
}
