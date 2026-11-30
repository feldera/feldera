//! Typed input ports for operators appended during SQL lowering. The wire body
//! grows between calls. A new join or aggregate needs its input types and the
//! compilation's singleton types, even when earlier views are unrelated.

use crate::{
    Circuit, CircuitEditor, Error, Field, Node, NodeClass, NodeId, edit::singleton_entry, wire,
};
use serde_json::Value;
use std::collections::HashMap;

/// Index of definitions in one growing S2 circuit body.
#[derive(Default)]
pub struct AppendIndex {
    declarations: usize,
    operators: usize,
    owners: HashMap<NodeId, Member>,
    last_outer: u64,
    last_inner: Option<u64>,
    singleton_nodes: wire::Arena,
    singletons: HashMap<(crate::TypeKind, bool), NodeId>,
}

/// Inline definitions belong to one top-level wire member. Fragments usually
/// read only a few members, even when the circuit has millions of definitions.
#[derive(Clone, Copy)]
enum Member {
    Declaration(usize),
    Operator(usize),
}

impl Member {
    fn get(self, circuit: &Value) -> &Value {
        match self {
            Self::Declaration(i) => &circuit["declarations"][i],
            Self::Operator(i) => &circuit["allOperators"][i],
        }
    }
}

/// The base identifies definitions already owned by the enclosing circuit.
/// Emit only newly reachable definitions, preserving sharing across operators.
pub struct OperatorFragment {
    base: Circuit,
    pub editor: CircuitEditor,
    pub roots: Vec<NodeId>,
}

impl OperatorFragment {
    pub fn emit(&self, operators: &[NodeId]) -> Result<Vec<Value>, Error> {
        self.editor
            .circuit()
            .additional_operators(&self.base, operators)
    }
}

impl AppendIndex {
    /// Index newly appended members of one compiler-owned circuit. Lowering can
    /// extend the provenance of an existing source. Its ID, position, and type
    /// stay fixed. The complete checkpoint is validated before publication.
    fn update(&mut self, circuit: &Value) -> Result<(), Error> {
        let suffix = |name: &str, start: usize| {
            circuit[name]
                .as_array()
                .and_then(|items| items.get(start..))
                .ok_or_else(|| Error::new(format!("expected append-only circuit {name}")))
        };
        let declarations = suffix("declarations", self.declarations)?;
        let operators = suffix("allOperators", self.operators)?;
        let members = (self.declarations..)
            .zip(declarations)
            .map(|(i, value)| (Member::Declaration(i), value))
            .chain(
                (self.operators..)
                    .zip(operators)
                    .map(|(i, value)| (Member::Operator(i), value)),
            );
        for (owner, member) in members {
            let mut added = wire::Arena::new();
            wire::read(member.clone(), true, &mut added, 2)?;
            for (id, node) in added {
                if self.owners.insert(id, owner).is_some() {
                    return Err(Error::new(format!("duplicate circuit node {id:?}")));
                }
                match id {
                    NodeId::Outer(n) => self.last_outer = self.last_outer.max(n),
                    NodeId::Inner(n) => self.last_inner = Some(n.max(self.last_inner.unwrap_or(0))),
                }
                if let Some((key, _)) = singleton_entry((&id, &node)) {
                    self.singletons
                        .entry(key)
                        .and_modify(|old| *old = (*old).max(id))
                        .or_insert(id);
                    self.singleton_nodes.insert(id, node);
                }
            }
        }
        self.declarations += declarations.len();
        self.operators += operators.len();
        Ok(())
    }

    fn load<'a>(
        &'a self,
        circuit: &Value,
        id: NodeId,
        members: &'a mut wire::Arena,
    ) -> Result<&'a Node, Error> {
        if let Some(node) = self.singleton_nodes.get(&id) {
            return Ok(node);
        }
        if !members.contains_key(&id) {
            let owner = self
                .owners
                .get(&id)
                .ok_or_else(|| Error::new(format!("missing circuit definition {id:?}")))?;
            wire::read(owner.get(circuit).clone(), true, members, 2)?;
        }
        members
            .get(&id)
            .ok_or_else(|| Error::new(format!("definition {id:?} moved after indexing")))
    }

    /// Build a fragment over the numbered input operators, importing any fresh
    /// types supplied by the lowerer. The editor allocates past the entire
    /// published prefix, including definitions outside this fragment.
    pub fn fragment(
        &mut self,
        circuit: &Value,
        inputs: &[u64],
        types: impl IntoIterator<Item = Value>,
    ) -> Result<OperatorFragment, Error> {
        self.update(circuit)?;
        let root = NodeId::Outer(
            circuit["id"]
                .as_u64()
                .ok_or_else(|| Error::new("missing circuit id"))?,
        );
        let (extra, roots) = Circuit::read_inner_roots(types)?;
        if let Some(id) = extra.keys().find(|id| self.owners.contains_key(id)) {
            return Err(Error::new(format!(
                "additional type reuses circuit node {id:?}"
            )));
        }
        let mut pending: Vec<_> = self.singletons.values().copied().collect();
        pending.extend(&roots);
        for node in extra.values() {
            for (_, field) in node.fields() {
                field.collect_inner_edges(&mut pending);
            }
        }
        let mut nodes = wire::Arena::new();
        let mut members = wire::Arena::new();
        let mut ports = Vec::new();
        for &input in inputs {
            let id = NodeId::Outer(input);
            if nodes.contains_key(&id) {
                continue;
            }
            let operator = self.load(circuit, id, &mut members)?;
            let kind = operator
                .operator_kind()
                .ok_or_else(|| Error::new("expected an input operator"))?;
            let mut fields = indexmap::IndexMap::new();
            fields.insert("inputs".into(), Field::Array(Vec::new()));
            let ty = operator.edge("outputType")?;
            pending.push(ty);
            fields.insert("outputType".into(), Field::Reference(ty));
            for key in ["position", "provenance"] {
                if let Some(field) = operator.field(key) {
                    fields.insert(key.into(), field.clone());
                }
            }
            nodes.insert(id, Node::new(NodeClass::Operator(kind), fields));
            ports.push(Field::Definition(id));
        }
        while let Some(id) = pending.pop() {
            if nodes.contains_key(&id) || extra.contains_key(&id) {
                continue;
            }
            let node = self.load(circuit, id, &mut members)?;
            for (_, field) in node.fields() {
                field.collect_inner_edges(&mut pending);
            }
            nodes.insert(id, node.clone());
        }
        nodes.insert(
            root,
            Node::new(
                NodeClass::Circuit,
                [
                    ("allOperators".into(), Field::Array(ports)),
                    ("declarations".into(), Field::Array(Vec::new())),
                ]
                .into(),
            ),
        );
        let base = wire::validated(root, nodes)?;
        let mut graph = base.clone();
        graph.attach_inner_roots(extra, &roots)?;
        Ok(OperatorFragment {
            base,
            editor: CircuitEditor::for_append(
                graph,
                self.last_outer.max(root.number()),
                self.last_inner,
            ),
            roots,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OperatorKind, OutputPort};
    use serde_json::json;

    #[test]
    fn appending_to_an_older_port_uses_both_global_id_spaces() -> Result<(), Error> {
        let mut circuit = json!({"class":"DBSPCircuit","id":0,"declarations":[],
            "allOperators":[{"class":"DBSPConstantOperator","id":1,"inputs":[],
            "outputType":{"class":"DBSPTypeBool","id":4,"mayBeNull":false}}]});
        let mut index = AppendIndex::default();
        index.fragment(&circuit, &[1], [])?;
        circuit["declarations"] = json!([{"class":"DBSPDeclaration","id":51,
            "item":{"class":"DBSPTypeBool","id":902,"mayBeNull":true}}]);
        let mut fragment = index.fragment(&circuit, &[1, 1], [])?;
        let edit = &mut fragment.editor;
        // A reference-only import must also preserve the high-water mark.
        edit.import_expressions([])?;
        let ty = edit.reference_type(edit.type_id(NodeId::Inner(4))?)?;
        assert_eq!(NodeId::from(ty), NodeId::Inner(903));
        let source = NodeId::Outer(1);
        let added = edit.append_operator(
            edit.circuit().root_id(),
            source,
            OperatorKind::Map,
            &[OutputPort {
                operator: source,
                number: 0,
            }],
            [("outputType", Field::Reference(ty.into()))],
        )?;
        assert_eq!(added, NodeId::Outer(52));
        circuit["allOperators"]
            .as_array_mut()
            .unwrap()
            .extend(fragment.emit(&[added])?);
        let next = index.fragment(&circuit, &[52], [])?;
        assert_eq!(next.editor.node(added)?.edge("outputType")?, ty.into());
        Circuit::from_json(circuit)?;
        Ok(())
    }
}
