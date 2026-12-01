//! Typed input ports for operators appended during SQL lowering. The wire body
//! grows between calls. A new join or aggregate needs its input types and the
//! compilation's singleton types, even when earlier views are unrelated.

use crate::{
    edit::singleton_entry,
    live::emit_operator,
    wire::{self, NodeStore},
    Circuit, CircuitEditor, Error, Field, Node, NodeClass, NodeId,
};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};

const PAYLOAD_FIELDS: [&str; 4] = ["function", "outputType", "originalRowType", "aggregate"];

/// Index of definitions in one growing S2 circuit body.
#[derive(Default)]
pub struct AppendIndex {
    declarations: usize,
    operators: usize,
    owners: HashMap<NodeId, Member>,
    last_outer: u64,
    last_inner: Option<u64>,
    payloads: wire::Arena,
    definition_sites: Vec<(NodeId, &'static str, NodeId)>,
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
        let _span = crate::timing::span("lower.fragment.emit");
        self.editor
            .circuit()
            .additional_operators(&self.base, operators)
    }
}

impl NodeStore for AppendIndex {
    fn insert_node(&mut self, id: NodeId, node: Node) -> Result<(), Error> {
        if self.owners.contains_key(&id) {
            return Err(Error::new(format!("duplicate circuit node {id:?}")));
        }
        self.record(id, &node);
        self.payloads.insert_node(id, node)
    }
}

impl AppendIndex {
    /// Move immutable payloads into this index for later fragments and final circuit assembly.
    pub fn fragment_with_shared_payloads(
        &mut self,
        circuit: &mut Value,
        inputs: &[u64],
        types: impl IntoIterator<Item = Value>,
    ) -> Result<OperatorFragment, Error> {
        let _span = crate::timing::span("lower.fragment");
        self.take_payloads(circuit)?;
        self.fragment(circuit, inputs, types)
    }

    /// Append operators whose inner payloads will be assembled by this index.
    pub fn emit_fragment(
        &mut self,
        mut fragment: OperatorFragment,
        operators: &[NodeId],
    ) -> Result<Vec<Value>, Error> {
        let _span = crate::timing::span("lower.fragment.emit");
        let mut emitted = BTreeSet::new();
        let base = &fragment.base;
        let graph = &mut fragment.editor.circuit;
        let mut result = Vec::with_capacity(operators.len());
        for &id in operators {
            let operator = graph.node(id).cloned();
            let wire = emit_operator(
                id,
                operator.as_ref(),
                base,
                &mut emitted,
                |key, field, emitted| {
                    let payload = PAYLOAD_FIELDS.iter().copied().find(|&name| name == key);
                    let (Some(key), Some(NodeId::Inner(child))) = (payload, field.node_id()) else {
                        return graph.additional_field(field, base, emitted, 1);
                    };
                    let mut root = Field::Reference(NodeId::Inner(child));
                    self.transfer_inner_field(graph, base, emitted, &mut root, 1)?;
                    if let Field::Definition(child) = root {
                        self.definition_sites.push((id, key, child));
                    }
                    let child = root
                        .node_id()
                        .ok_or_else(|| Error::new("expected an operator payload node"))?;
                    Ok(json!({"node": child.number()}))
                },
            )?;
            result.push(wire);
        }
        Ok(result)
    }

    fn transfer_inner_field(
        &mut self,
        graph: &mut Circuit,
        base: &Circuit,
        emitted: &mut BTreeSet<NodeId>,
        field: &mut Field,
        depth: usize,
    ) -> Result<(), Error> {
        // Operator fields start two levels deeper inside the complete circuit.
        let wire_depth = depth + 2;
        wire::check_depth(wire_depth)?;
        match field {
            Field::Reference(id @ NodeId::Inner(_)) | Field::Definition(id @ NodeId::Inner(_)) => {
                let id = *id;
                if base.node(id).is_some() || emitted.contains(&id) {
                    *field = Field::Reference(id);
                    return Ok(());
                }
                let node = graph
                    .node(id)
                    .ok_or_else(|| Error::new("missing analysis expression"))?;
                if plain_inner_fields(&node.fields, wire_depth) {
                    emitted.insert(id);
                    let mut node = graph.nodes.remove(&id).expect("fragment definition");
                    for child in node.fields.values_mut() {
                        self.transfer_inner_field(graph, base, emitted, child, depth + 1)?;
                    }
                    // Builders can use a wire name for an otherwise known inner kind.
                    if matches!(node.class, NodeClass::Inner(crate::InnerKind::Other(_))) {
                        node.class = NodeClass::decode(id, node.class().into())?;
                    }
                    self.insert_node(id, node)?;
                    *field = Field::Definition(id);
                    return Ok(());
                }
            }
            Field::Array(items) => {
                for child in items {
                    self.transfer_inner_field(graph, base, emitted, child, depth + 1)?;
                }
                return Ok(());
            }
            Field::Object(fields) if plain_inner_fields(fields, wire_depth) => {
                for child in fields.values_mut() {
                    self.transfer_inner_field(graph, base, emitted, child, depth + 1)?;
                }
                return Ok(());
            }
            Field::Data(value) => {
                if value.is_object() || value.is_array() {
                    *field = wire::read(value.take(), false, self, wire_depth)?;
                }
                return Ok(());
            }
            _ => {}
        }
        let value = graph.additional_field(field, base, emitted, depth)?;
        *field = wire::read(value, false, self, wire_depth)?;
        Ok(())
    }

    fn take_payloads(&mut self, circuit: &mut Value) -> Result<(), Error> {
        let _span = crate::timing::span("lower.fragment.payloads");
        let suffix = circuit["allOperators"]
            .as_array_mut()
            .and_then(|ops| ops.get_mut(self.operators..))
            .ok_or_else(|| Error::new("expected append-only circuit allOperators"))?;
        for operator in suffix {
            let Some(id) = operator["id"].as_u64() else {
                continue;
            };
            for key in PAYLOAD_FIELDS {
                // View lowering reads the system identity function from the wire body.
                if key == "function" && operator["class"] == "DBSPViewOperator" {
                    continue;
                }
                let Some(value) = operator.get_mut(key) else {
                    continue;
                };
                if value.get("class").is_none() || value.get("id").is_none() {
                    continue;
                }
                let Field::Definition(root) = wire::read(value.take(), false, self, 3)? else {
                    return Err(Error::new("expected an operator payload definition"));
                };
                *value = serde_json::json!({"node": root.number()});
                self.definition_sites.push((NodeId::Outer(id), key, root));
            }
        }
        Ok(())
    }

    /// Assemble the indexed payloads and the final body before validating the complete circuit.
    pub fn into_circuit(self, body: Value) -> Result<Circuit, Error> {
        Self::assemble(body, self.payloads, &self.definition_sites)
    }

    /// Inspect the current circuit while lowering continues to append operators.
    pub fn snapshot(&self, body: &Value) -> Result<Circuit, Error> {
        Self::assemble(body.clone(), self.payloads.clone(), &self.definition_sites)
    }

    fn assemble(
        body: Value,
        mut nodes: wire::Arena,
        sites: &[(NodeId, &'static str, NodeId)],
    ) -> Result<Circuit, Error> {
        let root = wire::read_circuit(body, &mut nodes)?;
        for &(operator, key, id) in sites {
            let field = nodes
                .get_mut(&operator)
                .and_then(|node| node.fields.get_mut(key));
            match field {
                Some(field) if *field == Field::Reference(id) => *field = Field::Definition(id),
                _ => {
                    return Err(Error::new(format!(
                        "indexed payload {key} moved from {operator:?}"
                    )));
                }
            }
        }
        wire::validated(root, nodes)
    }

    fn record(&mut self, id: NodeId, node: &Node) {
        match id {
            NodeId::Outer(n) => self.last_outer = self.last_outer.max(n),
            NodeId::Inner(n) => self.last_inner = Some(n.max(self.last_inner.unwrap_or(0))),
        }
        if let Some((key, _)) = singleton_entry((&id, node)) {
            self.singletons
                .entry(key)
                .and_modify(|old| *old = (*old).max(id))
                .or_insert(id);
            self.singleton_nodes.insert(id, node.clone());
        }
    }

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
                if self.payloads.contains_key(&id) || self.owners.insert(id, owner).is_some() {
                    return Err(Error::new(format!("duplicate circuit node {id:?}")));
                }
                self.record(id, &node);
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
        if let Some(node) = self
            .payloads
            .get(&id)
            .or_else(|| self.singleton_nodes.get(&id))
        {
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
        if let Some(id) = extra
            .keys()
            .find(|id| self.owners.contains_key(id) || self.payloads.contains_key(id))
        {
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

// Delegate wire headers, opaque fields and namespace changes to the wire decoder.
fn plain_inner_fields(fields: &indexmap::IndexMap<String, Field>, depth: usize) -> bool {
    fields.keys().all(|key| {
        !matches!(key.as_str(), "id" | "class" | "node")
            && !wire::opaque_field(key, depth, false)
            && !wire::outer_child(key, true)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OperatorKind, OutputPort};
    use serde_json::json;

    #[test]
    fn indexed_payloads_keep_their_definition_sites() -> Result<(), Error> {
        let mut body = json!({"class":"DBSPCircuit","id":0,"declarations":[],
            "allOperators":[{"class":"DBSPConstantOperator","id":1,"inputs":[],
                "function":{"class":"DBSPBoolLiteral","id":1,"type":{"node":4}},
                "outputType":{"class":"DBSPTypeBool","id":4,"mayBeNull":false}}]});
        let mut expected = body.clone();
        let mut index = AppendIndex::default();
        index.fragment_with_shared_payloads(&mut body, &[1], [])?;
        for wire in [&mut expected, &mut body] {
            wire["allOperators"][0]["provenance"] = json!({"id":4,"kind":"RelAnd","children":[]});
            wire["allOperators"].as_array_mut().unwrap().push(json!({
                "class":"DBSPMapOperator","id":2,"inputs":[{"operator":{"node":1},"outputNumber":0}],
                "outputType":{"node":4},"function":{"node":1}
            }));
        }
        assert!(index.snapshot(&body)?.matches_json(&expected));
        index.fragment(&body, &[2], [])?;
        assert!(index.into_circuit(body)?.matches_json(&expected));
        Ok(())
    }

    #[test]
    fn transferred_fragment_matches_wire_emission() -> Result<(), Error> {
        let mut body = json!({"class":"DBSPCircuit","id":0,"declarations":[],
            "allOperators":[{"class":"DBSPConstantOperator","id":1,"inputs":[],
                "outputType":{"class":"DBSPTypeBool","id":1,"mayBeNull":false}}]});
        let mut expected = body.clone();
        let mut index = AppendIndex::default();
        let tuple = json!({"class":"DBSPTypeTuple","id":2,"tupFields":[
            {"class":"DBSPTypeBool","id":3,"annotations":[{"node":999}]},
            {"node":3},{"node":1}]});
        let mut fragment = index.fragment_with_shared_payloads(&mut body, &[1], [tuple])?;
        let root = fragment.roots[0];
        let map = fragment.editor.append_operator(
            NodeId::Outer(0),
            NodeId::Outer(1),
            OperatorKind::Map,
            &[OutputPort {
                operator: NodeId::Outer(1),
                number: 0,
            }],
            [
                ("outputType", Field::Reference(root)),
                ("function", Field::Reference(root)),
            ],
        )?;
        expected["allOperators"]
            .as_array_mut()
            .unwrap()
            .extend(fragment.emit(&[map])?);
        body["allOperators"]
            .as_array_mut()
            .unwrap()
            .extend(index.emit_fragment(fragment, &[map])?);
        let actual = index.into_circuit(body)?;
        assert_eq!(
            serde_json::to_vec(&actual.to_json()).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
        Ok(())
    }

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
