//! Project the inferred row of a recursive view into its declared feedback type.
use super::{reference, Error, Ids, RowLayout, Stream};
use crate::closure::{ExpressionInputs, ParameterField, RowParameter};
use serde_json::{json, Value};

pub(super) fn cast_to_declaration(
    checkpoint: &mut Value,
    ids: &mut Ids,
    layout: &RowLayout,
    declared: &RowLayout,
    stream: &mut Stream,
    position: &Value,
) -> Result<(Value, u64), Error> {
    let declared_position = crate::source_table::location(&declared.schema().diagnostic.origin);
    let mut declaration = declared.structure(ids, &declared_position);
    let inferred = layout.schema();
    let declared = declared.schema();
    if inferred.columns.len() != declared.columns.len() {
        return Err(Error(
            "recursive view column count differs from its declaration".into(),
        ));
    }
    let mut structure = layout.structure(ids, position);
    let mut input_types = Vec::new();
    let mut output_types = Vec::new();
    let mut fields = Vec::new();

    for (i, (input, output)) in inferred.columns.iter().zip(&declared.columns).enumerate() {
        if input.name.name != output.name.name {
            return Err(Error(
                "recursive view field names differ from the declaration".into(),
            ));
        }
        let ty = &mut structure["fields"][i]["type"];
        let field_type = reference(ty)?;
        let definition = std::mem::replace(ty, field_type.clone());
        let physical = layout.column_layout(i);
        fields.push(ParameterField {
            ty: field_type.clone(),
            position: definition.get("position").cloned(),
            needs_clone: physical.needs_clone(),
            nullable: physical.nullable(),
            null_type: physical.is_null_type(),
        });
        if input.ty == output.ty {
            output_types.push(definition);
            input_types.push(field_type);
        } else {
            input_types.push(definition);
            let ty = &mut declaration["fields"][i]["type"];
            let shared = reference(ty)?;
            output_types.push(std::mem::replace(ty, shared));
        }
    }
    let mut tuple = ids.node("DBSPTypeTuple", position);
    tuple["tupFields"] = input_types.into();
    tuple["originalStruct"] = structure;
    tuple["code"] = "TUPLE".into();
    tuple["mayBeNull"] = false.into();
    let ordinal = checkpoint["next_generated_name"]
        .as_u64()
        .ok_or_else(|| Error("missing generated name counter".into()))?;
    checkpoint["next_generated_name"] = (ordinal + 1).into();
    let mut parameter = RowParameter::with_tuple(ids, tuple, fields, ordinal, Some(position))?;
    let mut deref = parameter.deref(ids)?;
    let mut values = Vec::with_capacity(output_types.len());
    for (i, output) in output_types.iter().enumerate() {
        let field = parameter.field(i)?;
        let mut value = ids.generated("DBSPFieldExpression");
        let deref_ref = reference(&deref)?;
        value["expression"] = std::mem::replace(&mut deref, deref_ref);
        value["fieldNo"] = i.into();
        value["type"] = field.ty.clone();
        if field.needs_clone {
            let mut clone = ids.generated("DBSPCloneExpression");
            clone["type"] = field.ty.clone();
            clone["expression"] = value;
            value = clone;
        }
        if inferred.columns[i].ty != declared.columns[i].ty {
            let mut cast = ids.generated("DBSPCastExpression");
            cast["source"] = value;
            cast["type"] = reference(output)?;
            cast["safe"] = "SqlUnsafe".into();
            value = cast;
        }
        values.push(value);
    }
    let mut result = ids.generated("DBSPTypeTuple");
    result["tupFields"] = output_types.into();
    result["code"] = "TUPLE".into();
    result["mayBeNull"] = false.into();
    let result_ref = reference(&result)?;
    let mut body = ids.generated("DBSPTupleExpression");
    body["type"] = result_ref.clone();
    body["fields"] = values.into();
    let closure = parameter.close(ids, result_ref, body, None)?;
    let mut zset = ids.generated("DBSPTypeZSet");
    zset["name"] = "WSet".into();
    zset["code"] = "ZSET".into();
    zset["mayBeNull"] = false.into();
    zset["elementType"] = result;
    stream.output_type = reference(&zset)?;
    let id = ids.next_operator();
    let origin = ids.next_origin();
    let relation_ref = json!({"ref":stream.relation.get("ref").unwrap_or(&stream.relation["id"])});
    let relation = std::mem::replace(&mut stream.relation, relation_ref);
    let source = std::mem::replace(&mut stream.operator, id.into());
    let provenance = json!({"id":origin,"kind":"IntermediateRel","position":position,"positions":[position],"relation":relation});
    checkpoint["circuit"]["allOperators"].as_array_mut().expect("system circuit").push(json!({
        "class":"DBSPMapOperator","id":id,"annotations":[],"provenance":provenance,"inputs":[{"outputNumber":0,"operator":{"node":source}}],
        "outputType":zset,"function":closure
    }));
    Ok((declaration, origin))
}
