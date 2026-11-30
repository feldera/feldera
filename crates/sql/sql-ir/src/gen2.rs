//! Public Gen-2 circuit encoding. Replay nodes carry extra source ranges and
//! cached types. Dropping those subtrees can move the first use of a shared
//! inner node, so resolve each edge against the arena as the writer visits it.

use super::{Circuit, Error, Field, NodeId};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

enum Step<'a> {
    Node(NodeId, usize),
    Field(&'a Field, usize),
    Array(usize),
    Object(Vec<&'a str>),
    Definition(NodeId, Vec<&'a str>),
}

impl Circuit {
    pub fn to_gen2_json(&self) -> Result<Value, Error> {
        self.gen2_value(Step::Node(self.root, 0), &mut BTreeSet::new())
    }

    /// Write the public circuit one top-level operator at a time. The shared-node
    /// set spans declarations and operators, just as it does for a single JSON tree.
    pub fn write_gen2_json(
        &self,
        mut output: impl std::io::Write,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut inner = BTreeSet::new();
        let root = self.root();
        write!(
            output,
            "{{\"class\":\"DBSPCircuit\",\"id\":{}",
            self.root.number()
        )?;
        for (key, field) in root
            .fields()
            .filter(|(key, field)| public_field(self.root, key, field))
        {
            output.write_all(b",")?;
            serde_json::to_writer(&mut output, key)?;
            output.write_all(b":")?;
            if let ("declarations" | "allOperators", Field::Array(items)) = (key, field) {
                output.write_all(b"[")?;
                for (index, item) in items.iter().enumerate() {
                    if index != 0 {
                        output.write_all(b",")?;
                    }
                    let value = self.gen2_value(Step::Field(item, 0), &mut inner)?;
                    serde_json::to_writer(&mut output, &value)?;
                }
                output.write_all(b"]")?;
            } else {
                let mut value = self.gen2_value(Step::Field(field, 0), &mut inner)?;
                self.public_value(self.root, key, &mut value)?;
                serde_json::to_writer(&mut output, &value)?;
            }
        }
        output.write_all(b"}")?;
        Ok(())
    }

    fn gen2_value<'a>(
        &'a self,
        start: Step<'a>,
        inner: &mut BTreeSet<NodeId>,
    ) -> Result<Value, Error> {
        let mut pending = vec![start];
        let mut values = Vec::new();
        while let Some(step) = pending.pop() {
            let value = match step {
                Step::Node(id, depth) => {
                    if matches!(id, NodeId::Inner(_)) && !inner.insert(id) {
                        values.push(json!({"node": id.number()}));
                        continue;
                    }
                    if depth > 1000 {
                        return Err(Error(
                            "Gen-2 circuit exceeds the checkpoint reader's nesting limit".into(),
                        ));
                    }
                    let node = &self.nodes[&id];
                    let fields: Vec<_> = node
                        .fields()
                        .filter(|(name, field)| public_field(id, name, field))
                        .collect();
                    let keys = fields.iter().map(|(key, _)| *key).collect();
                    pending.push(Step::Definition(id, keys));
                    pending.extend(fields.into_iter().rev().map(|(_, f)| Step::Field(f, depth)));
                    continue;
                }
                Step::Field(field, depth) => match field {
                    Field::Reference(id @ NodeId::Outer(_)) => json!({"node": id.number()}),
                    Field::Reference(id) | Field::Definition(id) => {
                        pending.push(Step::Node(*id, depth + 1));
                        continue;
                    }
                    Field::Data(value) => value.clone(),
                    Field::Array(items) => {
                        pending.push(Step::Array(items.len()));
                        pending.extend(items.iter().rev().map(|f| Step::Field(f, depth)));
                        continue;
                    }
                    Field::Object(fields) => {
                        pending.push(Step::Object(fields.keys().map(String::as_str).collect()));
                        pending.extend(fields.values().rev().map(|f| Step::Field(f, depth)));
                        continue;
                    }
                },
                Step::Array(size) => Value::Array(values.split_off(values.len() - size)),
                Step::Object(keys) => {
                    let fields = values.drain(values.len() - keys.len()..);
                    Value::Object(keys.into_iter().map(str::to_owned).zip(fields).collect())
                }
                Step::Definition(id, keys) => {
                    let node = &self.nodes[&id];
                    let mut object = Map::with_capacity(keys.len() + 2);
                    object.insert("class".into(), node.class().into());
                    object.insert("id".into(), id.number().into());
                    let fields = values.drain(values.len() - keys.len()..);
                    for (key, mut value) in keys.into_iter().zip(fields) {
                        self.public_value(id, key, &mut value)?;
                        object.insert(key.into(), value);
                    }
                    Value::Object(object)
                }
            };
            values.push(value);
        }
        Ok(values.pop().expect("encoded circuit root"))
    }
    fn public_value(&self, id: NodeId, key: &str, value: &mut Value) -> Result<(), Error> {
        match key {
            "annotations" if matches!(id, NodeId::Outer(_)) => {
                if let Some(list) = value.as_array_mut() {
                    for entry in list {
                        if entry.get("class").and_then(Value::as_str) == Some("JoinStrategy") {
                            entry.as_object_mut().unwrap().shift_remove("position");
                        }
                    }
                }
            }
            "metadata" if id == self.root => stringify_schema_nulls(value),
            "metadata" if self.nodes[&id].operator_kind().is_some() => {
                public_operator_metadata(value)?
            }
            _ => (),
        }
        Ok(())
    }
}

fn public_field(id: NodeId, name: &str, field: &Field) -> bool {
    match id {
        NodeId::Outer(_) => !matches!(
            name,
            "provenance"
                | "sourceEmpty"
                | "sourcePosition"
                | "sourcePositions"
                | "sourceNameEmpty"
                | "sourceNamePosition"
                | "query"
        ),
        NodeId::Inner(_) => {
            !matches!(
                name,
                "sourceEmpty"
                    | "singleton"
                    | "cachedEmptySetResult"
                    | "originalStruct"
                    | "runtimeMicros"
            ) && (name != "position" || valid_position(field))
        }
    }
}

fn valid_position(position: &Field) -> bool {
    let Field::Object(fields) = position else {
        return false;
    };
    ["start_line_number", "start_column", "end_line_number", "end_column"].iter().all(|key|
        matches!(fields.get(*key), Some(Field::Data(number)) if number.as_u64().is_some_and(|n| n > 0)))
}

/// Convert checkpoint metadata to the representation shared by the public circuit and Merkle writer.
pub fn public_operator_metadata(metadata: &mut Value) -> Result<(), Error> {
    for key in ["columnMetadata", "columns"] {
        if let Some(columns) = metadata.get_mut(key).and_then(Value::as_array_mut) {
            for column in columns.iter_mut().filter_map(Value::as_object_mut) {
                column.shift_remove("position");
                column.shift_remove("defaultValuePosition");
            }
        }
    }
    if let Some(properties) = metadata
        .get_mut("properties")
        .and_then(Value::as_object_mut)
    {
        for (key, value) in properties {
            if value.is_string() {
                continue;
            }
            let text = value
                .get("value")
                .and_then(Value::as_str)
                .ok_or_else(|| Error(format!("expected string value for property {key}")))?;
            *value = Value::String(text.into());
        }
    }
    Ok(())
}

// The public Java schema writer encodes JSON-null leaves as the string "null".
fn stringify_schema_nulls(value: &mut Value) {
    match value {
        Value::Null => *value = "null".into(),
        Value::Object(fields) => fields.values_mut().for_each(stringify_schema_nulls),
        Value::Array(items) => items.iter_mut().for_each(stringify_schema_nulls),
        _ => (),
    }
}
