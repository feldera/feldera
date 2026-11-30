//! Persistent IDs of top-level input tables. The deployed runtime identifies
//! these streams by Java's SHA-256 of the type spellings and table metadata.
use crate::{expression::Printer, node, types::rust_type};
use feldera_sql_ir::{
    Circuit, Error, ExpressionKind as Expr, Field, InnerKind, Node, OperatorKind,
};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::fmt::Write;

pub fn annotate_table_ids(mut graph: Circuit) -> Result<Circuit, Error> {
    let tables = graph
        .operators()
        .filter(|(_, op)| {
            matches!(
                op.operator_kind(),
                Some(
                    OperatorKind::SourceMultiset
                        | OperatorKind::SourceMap
                        | OperatorKind::SourceLazyMap
                )
            )
        })
        .map(|(id, op)| Ok((id, table_id(&graph, op)?)))
        .collect::<Result<Vec<_>, Error>>()?;
    for (id, hash) in tables {
        let Some(hash) = hash else { continue };
        let annotations = graph.annotations_mut(id)?;
        // Local and global hashes of these sources have the same preimage.
        annotations.retain(|a| a["class"] != "OperatorHash");
        for global in [true, false] {
            annotations.push(json!({"class": "OperatorHash", "hash": hash, "global": global}));
        }
    }
    Ok(graph)
}

pub(super) fn digest(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

pub(super) fn table_id(graph: &Circuit, op: &Node) -> Result<Option<String>, Error> {
    let multiset = op.operator_kind() == Some(OperatorKind::SourceMultiset);
    let Some(table) = table_metadata(graph, op, multiset)? else {
        return Ok(None);
    };
    let field = |key| {
        op.field(key)
            .ok_or_else(|| Error::new(format!("missing input table {key}")))
    };
    let mut input = json!({
        "originalRowType": metadata_value(graph, field("originalRowType")?)?,
        "outputType": metadata_value(graph, field("outputType")?)?,
        "class": op.class(), "depth": 2, "inputs": [], "isMultiset": multiset,
        "tableName": metadata_value(graph, field("tableName")?)?,
        "metadata": table,
    });
    if !multiset {
        input["keyFields"] = metadata_value(graph, field("keyFields")?)?;
    }
    if op.operator_kind() == Some(OperatorKind::SourceLazyMap) {
        input["lazyInputMapVersion"] = "lazy-input-map-v1".into();
    }
    let mut bytes = String::new();
    hash_json(&input, 0, &mut bytes);
    Ok(Some(digest(&bytes)))
}

pub(super) fn table_metadata(
    graph: &Circuit,
    op: &Node,
    multiset: bool,
) -> Result<Option<Value>, Error> {
    let Some(Field::Object(metadata)) = op.field("metadata") else {
        return Err(Error::new("missing input table metadata"));
    };
    let Some(Field::Array(columns)) = metadata.get("columnMetadata") else {
        return Err(Error::new("missing input column metadata"));
    };
    let mut encoded_columns = Vec::with_capacity(columns.len());
    for column in columns {
        let Field::Object(column) = column else {
            return Err(Error::new("expected input column metadata"));
        };
        // A keyed table must first have its physical upsert layout.
        if multiset
            && matches!(
                column.get("isPrimaryKey"),
                Some(Field::Data(Value::Bool(true)))
            )
        {
            return Ok(None);
        }
        let mut encoded = Map::new();
        for key in [
            "name",
            "type",
            "isPrimaryKey",
            "lateness",
            "defaultValue",
            "interned",
            "unused",
        ] {
            let Some(value) = column.get(key) else {
                continue;
            };
            if matches!(key, "lateness" | "defaultValue") {
                let id = value
                    .node_id()
                    .ok_or_else(|| Error::new("expected an input column expression"))?;
                // Only use expression spellings shared with the Java Merkle printer.
                if !matches!(
                    node(graph, id)?.inner_kind(),
                    Some(InnerKind::Expression(
                        Expr::BoolLiteral
                            | Expr::I8Literal
                            | Expr::I16Literal
                            | Expr::I32Literal
                            | Expr::I64Literal
                            | Expr::StringLiteral
                    ))
                ) {
                    return Ok(None);
                }
                encoded.insert(
                    key.into(),
                    digest(&Printer::new(graph).expression(id)?).into(),
                );
            } else {
                encoded.insert(key.into(), metadata_value(graph, value)?);
            }
        }
        encoded_columns.push(Value::Object(encoded));
    }
    let mut table = Map::new();
    for key in [
        "tableName",
        "materialized",
        "changes",
        "skip_unused_columns",
        "expected_size",
        "foreignKeys",
    ] {
        if let Some(field) = metadata.get(key) {
            table.insert(key.to_owned(), metadata_value(graph, field)?);
        }
    }
    table.insert("columnMetadata".to_owned(), encoded_columns.into());
    Ok(Some(Value::Object(table)))
}

fn metadata_value(graph: &Circuit, field: &Field) -> Result<Value, Error> {
    Ok(match field {
        Field::Reference(id) | Field::Definition(id) => {
            if !matches!(node(graph, *id)?.inner_kind(), Some(InnerKind::Type(_))) {
                return Err(Error::new("expected an input table type"));
            }
            digest(&rust_type(graph, *id)?).into()
        }
        Field::Object(fields) => Value::Object(
            fields
                .iter()
                .filter(|(key, _)| key.as_str() != "position")
                .map(|(key, value)| Ok((key.clone(), metadata_value(graph, value)?)))
                .collect::<Result<_, Error>>()?,
        ),
        Field::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| metadata_value(graph, item))
                .collect::<Result<_, Error>>()?,
        ),
        Field::Data(value) => value.clone(),
    })
}

// JsonStream uses one space per nesting level. Object members share a line,
// while each array element starts on its own line. Whitespace enters the hash.
pub(super) fn hash_json(value: &Value, depth: usize, out: &mut String) {
    fn line(out: &mut String, indent: usize) {
        out.push('\n');
        out.extend(std::iter::repeat_n(' ', indent));
    }
    match value {
        Value::Object(fields) => {
            out.push('{');
            for (index, (key, value)) in fields.iter().enumerate() {
                if index == 0 {
                    line(out, depth + 1);
                } else {
                    out.push(',');
                }
                write!(out, "{}: ", Value::String(key.clone())).unwrap();
                hash_json(value, depth + 1, out);
            }
            if !fields.is_empty() {
                line(out, depth);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                line(out, depth + 1);
                hash_json(item, depth + 1, out);
            }
            if !items.is_empty() {
                line(out, depth);
            }
            out.push(']');
        }
        Value::String(value) => {
            out.push('"');
            for c in value.chars() {
                match c {
                    '"' => out.push_str("\\\""),
                    '\\' => out.push_str("\\\\"),
                    '\x08' => out.push_str("\\b"),
                    '\x0c' => out.push_str("\\f"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\t' => out.push_str("\\t"),
                    '\x00'..='\x1f' => write!(out, "\\u{:04X}", u32::from(c)).unwrap(),
                    _ => out.push(c),
                }
            }
            out.push('"');
        }
        value => write!(out, "{value}").unwrap(),
    }
}
