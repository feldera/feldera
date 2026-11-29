//! Expand a single ARRAY or MAP from a constant relational input.
use crate::{
    Error,
    closure::RowParameter,
    projection::input_schema,
    source_table::{ColumnLayout, Ids, RowLayout, range, stream_type},
    view::{Stream, lower_stream, reference},
};
use feldera_sql_rel_model::{
    catalog::CatalogSchema,
    program::Program,
    relation_properties::Properties,
    statements::StatementSource,
    types::{IntegerWidth, SqlType, TypeKind},
};
use serde_json::{Value, json};

pub(super) fn lower(
    checkpoint: &mut Value,
    program: &Program,
    ids: &mut Ids,
    schema: &CatalogSchema,
    root: u32,
    source: &StatementSource,
) -> Result<Stream, Error> {
    let rel = &program.properties.relations[root as usize];
    let Properties::Uncollect {
        ordinality,
        outer: false,
        expand_struct_fields: true,
        aliases,
        passthrough,
        collections,
    } = &rel.fields
    else {
        return Err(Error(
            "unsupported UNNEST field mapping or modifiers".into(),
        ));
    };
    if !aliases.is_empty()
        || !passthrough.is_empty()
        || collections != &[0]
        || !rel.metadata.hints.is_empty()
        || !rel.metadata.traits.is_empty()
    {
        return Err(Error(
            "unsupported UNNEST field mapping or modifiers".into(),
        ));
    }
    let &[input] = program.producers.relations[root as usize].inputs.as_slice() else {
        return Err(Error("UNNEST requires one input relation".into()));
    };
    let types = &program.table.type_table;
    let input_schema = input_schema(program, input, schema)?;
    let [column] = input_schema.columns.as_slice() else {
        return Err(Error("expected a single UNNEST collection".into()));
    };
    let (components, aliases) = match types.types[column.ty.0 as usize].kind {
        TypeKind::Array { element, .. }
            if !matches!(types.types[element.0 as usize].kind, TypeKind::Row { .. }) =>
        {
            (vec![element], "`col_0`")
        }
        TypeKind::Map { key, value } if !ordinality => (vec![key, value], "`KEY`, `VALUE`"),
        _ => {
            return Err(Error(
                "expected an array of scalar elements or a map".into(),
            ));
        }
    };
    let ordinal_type = SqlType::signed_integer(IntegerWidth::I32, false);
    let (value_columns, ordinal_layout) = if *ordinality {
        let (last, rest) = schema
            .columns
            .split_last()
            .ok_or_else(|| Error("missing UNNEST ordinality column".into()))?;
        if types.types[last.ty.0 as usize] != ordinal_type {
            return Err(Error(
                "UNNEST ordinality requires a non-null INTEGER".into(),
            ));
        }
        (rest, Some(ColumnLayout::scalar(&ordinal_type)?))
    } else {
        (schema.columns.as_slice(), None)
    };
    if !value_columns
        .iter()
        .map(|field| &types.types[field.ty.0 as usize])
        .eq(components.iter().map(|id| &types.types[id.0 as usize]))
    {
        return Err(Error(
            "UNNEST output differs from its collection components".into(),
        ));
    }
    let input_kind = &program.properties.relations[input as usize].fields;
    let input_name = match input_kind {
        Properties::Project { .. }
            if matches!(program.producers.relations[input as usize].inputs.as_slice(),
            &[child] if matches!(program.properties.relations[child as usize].fields, Properties::Values { .. })) =>
        {
            "LogicalProject"
        }
        Properties::Values { tuples: 1 } => "LogicalValues",
        _ => return Err(Error("unsupported input relation for UNNEST".into())),
    };
    let child = lower_stream(checkpoint, program, ids, &input_schema, input, source)?;
    let child_text = child.origin["text"]
        .as_str()
        .ok_or_else(|| Error("missing UNNEST input description".into()))?;
    let (modifier, digest_modifier, sql_modifier, ordinal_column) = if *ordinality {
        (
            "(withOrdinality=[true])",
            ",withOrdinality=true",
            " WITH ORDINALITY",
            ", `ORDINALITY`",
        )
    } else {
        ("", "", "", "")
    };
    let text = format!(
        "Uncollect{modifier}\n  {}",
        child_text.replace('\n', "\n  ")
    );
    // Calcite's relational SQL printer falls back to the plan text for a
    // VALUES input containing a typed NULL collection.
    let sql = if input_name == "LogicalValues" {
        text.clone()
    } else {
        let sql = child.origin["sql"]
            .as_str()
            .ok_or_else(|| Error("missing UNNEST input SQL".into()))?;
        format!("SELECT *\nFROM UNNEST(({sql})){sql_modifier} AS `t0` ({aliases}{ordinal_column})")
    };
    let id = ids.relation(root);
    let origin = json!({"id":id,"relId":id,"planId":ids.plan(root)?,"tableScan":false,
        "digest":format!("Uncollect.(input={input_name}#{}{digest_modifier})",ids.relation(input)),
        "text":text,"sql":sql,"statefulSqlName":null,"origin":child.origin["origin"]});
    let position = range(0, 0, 0, 0);
    let next = checkpoint["next_generated_name"]
        .as_u64()
        .ok_or_else(|| Error("missing generated name counter".into()))?;
    let output = RowLayout::new(schema, types)?.tuple(ids, &position, true);
    let row = RowLayout::new(&input_schema, types)?;
    let function = flatmap(ids, &row, next, &position, ordinal_layout.as_ref())?;
    let output_type = stream_type(ids, output, &position)?;
    let result = Stream {
        operator: ids.next_operator().into(),
        relation: json!({"ref":id}),
        origin,
        select: None,
        output_type: reference(&output_type)?,
    };
    let operator = json!({"class":"DBSPFlatMapOperator","id":result.operator,"annotations":[],
        "provenance":{"id":ids.next_origin(),"kind":"LastRel","position":position,"positions":[],"relation":result.origin},
        "inputs":[{"outputNumber":0,"operator":{"node":child.operator}}],"outputType":output_type,"function":function});
    checkpoint["circuit"]["allOperators"]
        .as_array_mut()
        .expect("system operators")
        .push(operator);
    checkpoint["next_generated_name"] = (next + 1).into();
    Ok(result)
}

fn flatmap(
    ids: &mut Ids,
    row: &RowLayout,
    ordinal: u64,
    position: &Value,
    ordinal_layout: Option<&ColumnLayout>,
) -> Result<Value, Error> {
    let mut parameter = RowParameter::new(ids, row, ordinal)?;
    let tuple = parameter.take_tuple();
    let collection = &tuple["tupFields"][0];
    let mut fields = collection["typeArgs"]
        .as_array()
        .ok_or_else(|| Error("missing collection component types".into()))?
        .iter()
        .map(reference)
        .collect::<Result<Vec<_>, _>>()?;
    let body = parameter.read(ids, 0)?;
    let closure = parameter.close(ids, reference(collection)?, body, None)?;
    let index = ordinal_layout.map(|layout| layout.node(ids));
    if let Some(index) = &index {
        fields.push(reference(index)?);
    }
    let width = fields.len();
    let mut result_type = ids.generated("DBSPTypeTuple");
    result_type["tupFields"] = fields.into();
    result_type["code"] = "TUPLE".into();
    result_type["mayBeNull"] = false.into();
    let mut argument = ids.node("DBSPTypeRef", position);
    argument["type"] = reference(&tuple)?;
    argument["mutable"] = false.into();
    argument["code"] = "REF".into();
    argument["mayBeNull"] = false.into();
    let mut signature = ids.generated("DBSPTypeFunction");
    signature["resultType"] = result_type;
    signature["parameterTypes"] = json!([argument]);
    signature["code"] = "FUNCTION".into();
    signature["mayBeNull"] = false.into();
    let mut flatmap = ids.node("DBSPFlatmap", position);
    flatmap["inputRowType"] = tuple;
    flatmap["collectionExpression"] = closure;
    if let Some(index) = index {
        flatmap["ordinalityIndexType"] = index;
    }
    flatmap["type"] = signature;
    flatmap["passthroughIndexes"] = json!([]);
    flatmap["shuffle"] = json!({"class":"IdShuffle","inputLength":width});
    Ok(flatmap)
}
