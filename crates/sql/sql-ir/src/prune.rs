use crate::provenance::SourceRange;
use crate::{BodyOrder, Circuit, CircuitRewrite, Error, Field, NodeId, OperatorKind, OutputPort};
use std::collections::{BTreeMap, BTreeSet};

impl Circuit {
    /// Record column usage in the public schema and in source metadata that
    /// serializes usage. Deployed tables without that setting omit the field
    /// from their persistent ID. Return newly unused columns in warning order.
    pub fn mark_unused_input_columns(
        &mut self,
        masks: Vec<(NodeId, Vec<bool>)>,
    ) -> Result<Vec<(String, String, SourceRange)>, Error> {
        let mut unused = Vec::new();
        for (source, used) in masks {
            let node = self
                .nodes
                .get_mut(&source)
                .ok_or_else(|| Error::new("missing source operator"))?;
            let name = node.relation_name("tableName")?.to_owned();
            let Some(Field::Object(meta)) = node.fields.get_mut("metadata") else {
                return Err(Error::new("missing table metadata"));
            };
            let Some(Field::Array(columns)) = meta.get_mut("columnMetadata") else {
                return Err(Error::new("missing column metadata"));
            };
            if columns.len() != used.len() {
                return Err(Error::new(format!(
                    "column mask for {name} has the wrong width"
                )));
            }
            for (column, used) in columns.iter_mut().zip(used) {
                let Field::Object(column) = column else {
                    return Err(Error::new("expected input column metadata"));
                };
                if used || matches!(column.get("isPrimaryKey"), Some(Field::Data(k)) if k == true) {
                    continue;
                }
                if let Some(flag) = column.get_mut("unused") {
                    *flag = Field::Data(true.into());
                }
                let field = column
                    .get("name")
                    .ok_or_else(|| Error::new("missing column name"))?
                    .identifier()?;
                let range = column
                    .get("position")
                    .map(Field::source_range)
                    .transpose()?
                    .unwrap_or_default();
                unused.push((name.clone(), field.to_owned(), range));
            }
        }
        if unused.is_empty() {
            return Ok(unused);
        }
        let mut names = BTreeMap::<&str, BTreeSet<&str>>::new();
        for (table, column, _) in &unused {
            names.entry(table).or_default().insert(column);
        }
        let root = self.nodes.get_mut(&self.root).expect("circuit root");
        let Some(Field::Data(schema)) = root.fields.get_mut("metadata") else {
            return Err(Error::new("expected public schema"));
        };
        for table in schema["inputs"]
            .as_array_mut()
            .ok_or_else(|| Error::new("expected input schemas"))?
        {
            let table_name = table["name"]
                .as_str()
                .ok_or_else(|| Error::new("missing input name"))?;
            let Some(mut columns) = names.remove(table_name) else {
                continue;
            };
            for field in table["fields"]
                .as_array_mut()
                .ok_or_else(|| Error::new("expected input columns"))?
            {
                let name = field["name"]
                    .as_str()
                    .ok_or_else(|| Error::new("missing input field name"))?;
                if columns.remove(name) {
                    field["unused"] = true.into();
                }
            }
            if !columns.is_empty() {
                return Err(Error::new("unused input column missing from public schema"));
            }
        }
        if !names.is_empty() {
            return Err(Error::new("unused input column missing from public schema"));
        }
        Ok(unused)
    }

    /// Remove an input from the public schema while preserving SQL settings and
    /// the declaration order of all other relations.
    pub fn remove_input_schema(&mut self, name: &str) -> Result<(), Error> {
        let root = self.nodes.get_mut(&self.root).expect("circuit root");
        let Some(metadata) = root.fields.get_mut("metadata") else {
            return Ok(());
        };
        let Field::Data(metadata) = metadata else {
            return Err(Error::new("expected program metadata"));
        };
        let inputs = metadata
            .get_mut("inputs")
            .and_then(|v| v.as_array_mut())
            .ok_or_else(|| Error::new("program metadata requires an inputs array"))?;
        inputs.retain(|entry| entry["name"].as_str() != Some(name));
        Ok(())
    }

    /// Prune unused body entries while retaining nested circuit shells. An unused
    /// numbered export becomes a vacant slot so live consumers keep their port numbers.
    /// The caller must retain the producers of surviving edges.
    pub fn retain_operators(self, kept: &BTreeSet<NodeId>) -> Result<CircuitRewrite, Error> {
        let order = self.operator_order(BodyOrder::Postorder)?;
        let removed: BTreeSet<_> = order
            .iter()
            .copied()
            .filter(|id| {
                !kept.contains(id) && self.nodes[id].operator_kind() != Some(OperatorKind::Nested)
            })
            .collect();
        self.coalesce_pruning(&BTreeMap::new(), &removed)
    }

    pub(super) fn remove_body_entries(
        &mut self,
        removed: &BTreeSet<NodeId>,
    ) -> Result<BTreeSet<NodeId>, Error> {
        if removed.is_empty() {
            return Ok(BTreeSet::new());
        }
        let order = self.operator_order(BodyOrder::Postorder)?;
        let mut changed = BTreeSet::new();
        for id in order.into_iter().chain([self.root]) {
            // The circuit writer derives nested imports from the surviving delta
            // operators when it rebuilds the graph.
            if id != self.root && self.nodes[&id].operator_kind() != Some(OperatorKind::Nested) {
                continue;
            }
            let node = self.nodes.get_mut(&id).expect("validated circuit member");
            let Some(Field::Array(body)) = node.fields.get_mut("allOperators") else {
                continue;
            };
            let original = body.len();
            body.retain(|field| !removed.contains(&field.node_id().expect("validated body entry")));
            if original != body.len() {
                changed.insert(id);
            }
            if let Some(Field::Array(outputs)) = node.fields.get_mut("internalOutputs") {
                for output in outputs {
                    if OutputPort::from_field(output)
                        .is_some_and(|port| removed.contains(&port.operator))
                    {
                        *output = Field::Data(serde_json::Value::Null);
                        changed.insert(id);
                    }
                }
            }
        }
        Ok(changed)
    }
}
