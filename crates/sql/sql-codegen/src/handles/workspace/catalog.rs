//! The record used by a connector carries SQL field names. DBSP streams carry positional tuples.
use super::super::{node, rust_type};
use crate::expression::{nullable, Printer};
use feldera_sql_ir::{Circuit, Error, Field, Node, OperatorKind};
use serde_json::Value;
use std::{collections::HashMap, fmt::Write};

pub(super) struct Relations<'a> {
    inputs: HashMap<&'a str, &'a Value>,
    outputs: HashMap<&'a str, &'a Value>,
}

impl<'a> Relations<'a> {
    pub fn new(circuit: &'a Circuit) -> Result<Self, Error> {
        let schema = circuit
            .root()
            .data("metadata")
            .ok_or_else(|| Error::new("missing public schema"))?;
        let relations = |key: &str| {
            schema[key]
                .as_array()
                .ok_or_else(|| Error::new("expected a relation list"))?
                .iter()
                .map(|relation| {
                    let name = relation["name"]
                        .as_str()
                        .ok_or_else(|| Error::new("missing relation name"))?;
                    Ok((name, relation))
                })
                .collect::<Result<_, Error>>()
        };
        Ok(Self {
            inputs: relations("inputs")?,
            outputs: relations("outputs")?,
        })
    }

    pub fn register(&self, circuit: &Circuit, op: &Node, stream: &str) -> Result<String, Error> {
        let input = op.operator_kind() == Some(OperatorKind::SourceMultiset);
        let name = op.relation_name(if input { "tableName" } else { "viewName" })?;
        let relation = (if input { &self.inputs } else { &self.outputs })
            .get(name)
            .ok_or_else(|| Error::new(format!("missing schema for {name}")))?;
        let fields = relation["fields"]
            .as_array()
            .ok_or_else(|| Error::new("missing relation fields"))?;
        let row = node(circuit, op.edge("outputType")?)?.edge("elementType")?;
        let types = node(circuit, row)?.edges("tupFields")?;
        if types.len() != fields.len() {
            return Err(Error::new(format!(
                "row and schema widths differ for {name}"
            )));
        }
        let metadata = match op.field("metadata") {
            Some(Field::Object(fields)) => fields,
            _ => return Err(Error::new("missing relation metadata")),
        };
        let columns = match metadata.get(if input { "columnMetadata" } else { "columns" }) {
            Some(Field::Array(items)) if items.len() == fields.len() => items,
            _ => return Err(Error::new("inconsistent column metadata")),
        };
        let mut members = String::new();
        let mut tuple_fields = Vec::new();
        let mut record_fields = Vec::new();
        let mut serialize = Vec::new();
        let mut deserialize = Vec::new();
        for (i, ((field, ty), column)) in fields.iter().zip(types).zip(columns).enumerate() {
            let col = field["name"]
                .as_str()
                .ok_or_else(|| Error::new("missing column name"))?;
            let quoted = field["case_sensitive"]
                .as_bool()
                .ok_or_else(|| Error::new("missing case sensitivity"))?;
            if has_struct(&field["columntype"]) {
                return Err(Error::new(format!(
                    "nested record serialization for {name}.{col}"
                )));
            }
            let ty_name = rust_type(circuit, ty)?;
            let Field::Object(column) = column else {
                return Err(Error::new("invalid column metadata"));
            };
            let init = match column.get("defaultValue").and_then(Field::node_id) {
                Some(default) => format!("Some({})", Printer::new(circuit).expression(default)?),
                None if nullable(node(circuit, ty)?)? => "Some(None)".into(),
                None => "None".into(),
            };
            writeln!(members, "        f{i}: {ty_name},").unwrap();
            tuple_fields.push(format!("v.f{i}"));
            record_fields.push(format!("f{i}: v.{i}"));
            serialize.push(format!("f{i}[{col:?}]: {ty_name}"));
            deserialize.push(format!("(f{i}, {col:?}, {quoted}, {ty_name}, |_| {init})"));
        }
        let tuple = rust_type(circuit, row)?;
        let mut s = format!("    #[derive(Clone, Debug)]\n    struct Record {{\n{members}    }}\n");
        writeln!(s, "    impl From<Record> for {tuple} {{ fn from(v: Record) -> Self {{ Self::new({}) }} }}",tuple_fields.join(", ")).unwrap();
        writeln!(s, "    impl From<{tuple}> for Record {{ fn from(v: {tuple}) -> Self {{ Self {{ {} }} }} }}",record_fields.join(", ")).unwrap();
        writeln!(s, "    feldera_types::deserialize_table_record!(Record[{name:?}, SqlVariant, {}] {{\n{}\n    }});", fields.len(), deserialize.join(",\n")).unwrap();
        writeln!(
            s,
            "    feldera_types::serialize_table_record!(Record[{}] {{\n{}\n    }});",
            fields.len(),
            serialize.join(",\n")
        )
        .unwrap();
        let materialized = if relation["materialized"]
            .as_bool()
            .ok_or_else(|| Error::new("missing materialization flag"))?
        {
            "materialized_"
        } else {
            ""
        };
        let schema = relation.to_string();
        if input {
            writeln!(s, "    state.catalog.register_{materialized}input_zset::<_, Record>({stream}.clone(), h0, {schema:?});").unwrap();
        } else {
            let hash = op
                .operator_hash(true)?
                .map_or_else(|| "None".into(), |h| format!("Some({h:?})"));
            writeln!(s, "    state.catalog.register_{materialized}output_zset_persistent::<_, Record>({hash}, {stream}, {schema:?});").unwrap();
        }
        Ok(s)
    }
}

fn has_struct(ty: &Value) -> bool {
    match ty {
        Value::Object(map) => {
            ty["type"] == "STRUCT" || ty["type"] == "ROW" || map.values().any(has_struct)
        }
        Value::Array(items) => items.iter().any(has_struct),
        _ => false,
    }
}
