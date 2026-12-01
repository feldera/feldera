//! Decode graph identity before validating edges. A definition may occur after
//! its first reference, and a recursive circuit may refer back to an ancestor.

mod streaming;
mod writer;
pub use streaming::LiveCircuitDecoder;

use super::{Circuit, Error, Field, Node, NodeClass, NodeId, OperatorKind, OutputPort};
use indexmap::IndexMap;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};

pub(super) type Arena = BTreeMap<NodeId, Node>;

/// A compact set for one node namespace. Sparse arenas use a lookup per ID
/// instead of allocating a bitmap for the gaps.
#[derive(Clone)]
pub(super) struct IdBitmap {
    first_word: u64,
    words: Vec<u64>,
}

impl IdBitmap {
    pub(super) fn empty(nodes: &Arena, range: std::ops::RangeInclusive<NodeId>) -> Option<Self> {
        let ids = nodes.range(range);
        let first_word = ids.clone().next()?.0.number() / 64;
        let last_word = ids.clone().next_back()?.0.number() / 64;
        let len = usize::try_from(last_word - first_word + 1).ok()?;
        if len > nodes.len() {
            return None;
        }
        Some(Self {
            first_word,
            words: vec![0; len],
        })
    }

    pub(super) fn word(&self, index: usize) -> Option<u64> {
        self.words
            .get(index.checked_sub(usize::try_from(self.first_word).ok()?)?)
            .copied()
    }

    pub(super) fn word_mut(&mut self, index: usize) -> Option<&mut u64> {
        self.words
            .get_mut(index.checked_sub(usize::try_from(self.first_word).ok()?)?)
    }

    fn from_range(nodes: &Arena, range: std::ops::RangeInclusive<NodeId>) -> Option<Self> {
        let mut bitmap = Self::empty(nodes, range.clone())?;
        for (id, _) in nodes.range(range) {
            bitmap.insert(id.number());
        }
        Some(bitmap)
    }

    /// Return whether this ID was newly inserted, or None outside the covered range.
    pub(super) fn insert(&mut self, number: u64) -> Option<bool> {
        let i = usize::try_from((number / 64).checked_sub(self.first_word)?).ok()?;
        let word = self.words.get_mut(i)?;
        let mask = 1 << (number % 64);
        let new = *word & mask == 0;
        *word |= mask;
        Some(new)
    }

    pub(super) fn contains(&self, number: u64) -> bool {
        (number / 64)
            .checked_sub(self.first_word)
            .and_then(|i| usize::try_from(i).ok())
            .and_then(|i| self.words.get(i))
            .is_some_and(|bits| bits & (1 << (number % 64)) != 0)
    }
}

pub(super) fn decode(value: Value) -> Result<Circuit, Error> {
    let mut nodes = Arena::new();
    let root = read_circuit(value, &mut nodes)?;
    validated(root, nodes)
}

pub(super) fn read_circuit(value: Value, nodes: &mut Arena) -> Result<NodeId, Error> {
    if value.get("class").and_then(Value::as_str) != Some("DBSPCircuit") {
        return Err(Error("expected a DBSPCircuit root".into()));
    }
    read(value, true, nodes, 0)?
        .node_id()
        .ok_or_else(|| Error("circuit needs a numeric id".into()))
}

pub(super) fn validated(root: NodeId, nodes: Arena) -> Result<Circuit, Error> {
    validate(root, &nodes)?;
    Ok(Circuit {
        live_relations: false,
        physical_settings: Default::default(),
        root,
        nodes: super::Shared(nodes.into()),
    })
}

pub(super) fn validate(root: NodeId, nodes: &Arena) -> Result<(), Error> {
    let outer = IdBitmap::from_range(nodes, NodeId::Outer(0)..=NodeId::Outer(u64::MAX));
    let inner = IdBitmap::from_range(nodes, NodeId::Inner(0)..=NodeId::Inner(u64::MAX));
    let defined = |id: &NodeId| {
        let bitmap = match id {
            NodeId::Outer(_) => &outer,
            NodeId::Inner(_) => &inner,
        };
        bitmap
            .as_ref()
            .map_or_else(|| nodes.contains_key(id), |b| b.contains(id.number()))
    };
    let check = |(&id, node): (&NodeId, &Node)| {
        for value in node.fields.values() {
            check_references(value, &defined)?;
        }
        if matches!(id, NodeId::Outer(_)) {
            validate_outer(id, node, nodes)?;
        }
        Ok(())
    };
    const BATCH: usize = 512;
    let threads = crate::parallel::threads();
    if nodes.len() <= BATCH || threads == 1 {
        nodes.iter().try_for_each(check)?;
    } else {
        let entries: Vec<_> = nodes.iter().collect();
        let batches = crate::parallel::map_batches(
            entries.len(),
            BATCH,
            threads,
            || (),
            |_, range| entries[range].iter().copied().try_for_each(check),
        );
        for batch in batches {
            batch?;
        }
    }
    validate_bodies(root, nodes)?;
    validate_inner_graph(nodes)
}

impl Circuit {
    /// Decode a checkpoint into the arena in short runs. Only an inner
    /// definition starts a new run, so deeply nested expressions preserve the
    /// wire definition sites and ordinary JSON fields retain their depth limit.
    pub fn from_checkpoint_json(value: Value) -> Result<Self, Error> {
        let mut nodes = Arena::new();
        let mut deferred = Vec::new();
        let Field::Definition(root) = read_field(value, true, &mut nodes, 0, Some(&mut deferred))?
        else {
            return Err(Error::new("expected a circuit root definition"));
        };
        if nodes[&root].class() != "DBSPCircuit" {
            return Err(Error::new("expected a DBSPCircuit root"));
        }
        while let Some(value) = deferred.pop() {
            // Only the actual circuit root owns opaque schema metadata.
            read_field(value, false, &mut nodes, 1, Some(&mut deferred))?;
        }
        validated(root, nodes)
    }

    pub(super) fn attach_inner_roots(
        &mut self,
        mut extra: Arena,
        roots: &[NodeId],
    ) -> Result<(), Error> {
        if let Some((&first, _)) = extra.first_key_value() {
            if matches!(first, NodeId::Outer(_)) {
                return Err(Error(format!("invalid additional inner node {first:?}")));
            }
            // A fresh fragment normally supplies all inner definitions. Only
            // check for collisions if its IDs overlap the existing arena.
            if self
                .nodes
                .last_key_value()
                .is_some_and(|(&last, _)| last >= first)
            {
                if let Some(id) = extra.keys().find(|id| self.nodes.contains_key(id)) {
                    return Err(Error(format!("invalid additional inner node {id:?}")));
                }
            }
        }

        let inner = IdBitmap::from_range(&extra, NodeId::Inner(0)..=NodeId::Inner(u64::MAX));
        let defined = |id: &NodeId| {
            let in_batch = match (id, &inner) {
                (NodeId::Inner(n), Some(bits)) => bits.contains(*n),
                _ => extra.contains_key(id),
            };
            in_batch || self.nodes.contains_key(id)
        };
        for node in extra.values() {
            for field in node.fields.values() {
                check_references(field, &defined)?;
            }
        }
        for &root in roots {
            check_references(&Field::Reference(root), &defined)?;
        }
        validate_inner_graph(&extra)?;

        // Preserve the larger sorted map. For a closure batch, only the
        // circuit header needs insertion into the freshly decoded arena.
        if extra.len() > self.nodes.len() {
            std::mem::swap(&mut extra, &mut *self.nodes);
        }
        if !extra.is_empty() {
            self.nodes.extend(extra);
        }
        Ok(())
    }
}

pub(super) fn check_depth(depth: usize) -> Result<(), Error> {
    if depth > 128 {
        return Err(Error("circuit exceeds 128 nested fields".into()));
    }
    Ok(())
}

pub(super) fn opaque_field(key: &str, depth: usize, outer_node: bool) -> bool {
    key == "annotations" || (key == "metadata" && depth == 0) || (key == "provenance" && outer_node)
}

fn check_container_depth(depth: usize) -> Result<(), Error> {
    if depth >= 127 {
        return Err(Error::new("recursion limit exceeded in checkpoint field"));
    }
    Ok(())
}

// Opaque fields are copied as plain JSON. Keep their local depth bounded
// even when another part of a checkpoint contains a deep expression chain.
fn check_opaque_depth(value: &Value, depth: usize) -> Result<(), Error> {
    let mut pending = vec![(value, depth)];
    while let Some((value, depth)) = pending.pop() {
        match value {
            Value::Array(items) => {
                check_container_depth(depth)?;
                pending.extend(items.iter().map(|child| (child, depth + 1)));
            }
            Value::Object(fields) => {
                check_container_depth(depth)?;
                pending.extend(fields.values().map(|child| (child, depth + 1)));
            }
            _ => (),
        }
    }
    Ok(())
}

pub(super) fn outer_child(key: &str, port: bool) -> bool {
    matches!(key, "declarations" | "allOperators") || (key == "operator" && port)
}

pub(super) trait NodeStore {
    fn insert_node(&mut self, id: NodeId, node: Node) -> Result<(), Error>;
}

pub(super) fn read(
    value: Value,
    outer: bool,
    nodes: &mut impl NodeStore,
    depth: usize,
) -> Result<Field, Error> {
    read_field(value, outer, nodes, depth, None)
}

fn read_field(
    value: Value,
    outer: bool,
    nodes: &mut impl NodeStore,
    depth: usize,
    mut deferred: Option<&mut Vec<Value>>,
) -> Result<Field, Error> {
    check_depth(depth)?;
    if deferred.is_some() && (value.is_object() || value.is_array()) {
        check_container_depth(depth)?;
    }
    let mut object = match value {
        Value::Array(values) => {
            return values
                .into_iter()
                .map(|v| read_field(v, outer, nodes, depth + 1, deferred.as_deref_mut()))
                .collect::<Result<_, _>>()
                .map(Field::Array);
        }
        Value::Object(object) => object,
        other => return Ok(Field::Data(other)),
    };
    let id = |value: &Value| {
        value
            .as_u64()
            .map(|id| {
                if outer {
                    NodeId::Outer(id)
                } else {
                    NodeId::Inner(id)
                }
            })
            .ok_or_else(|| Error("node id must be a nonnegative integer".into()))
    };
    if object.len() == 1 {
        if let Some(value) = object.get("node") {
            return Ok(Field::Reference(id(value)?));
        }
    }

    if !outer && depth >= 48 && object.contains_key("class") {
        if let (Some(queue), Some(number)) =
            (deferred.as_mut(), object.get("id").and_then(Value::as_u64))
        {
            queue.push(Value::Object(object));
            return Ok(Field::Definition(NodeId::Inner(number)));
        }
    }

    let header = match (object.get("id").map(id), object.get_mut("class")) {
        (Some(number), Some(class)) => {
            let Value::String(class) = class.take() else {
                return Err(Error("node class must be a string".into()));
            };
            Some((number?, class))
        }
        _ => None,
    };
    let port = object.contains_key("outputNumber");
    let mut fields = IndexMap::with_capacity(object.len() - 2 * usize::from(header.is_some()));
    for (key, value) in object {
        if header.is_some() && matches!(key.as_str(), "class" | "id") {
            continue;
        }
        let field = if opaque_field(&key, depth, outer && header.is_some()) {
            if deferred.is_some() {
                check_opaque_depth(&value, depth + 1)?;
            }
            Field::Data(value)
        } else {
            read_field(
                value,
                outer_child(&key, port),
                nodes,
                depth + 1,
                deferred.as_deref_mut(),
            )?
        };
        fields.insert(key, field);
    }
    if let Some((id, class)) = header {
        let class = NodeClass::decode(id, class.into())?;
        nodes.insert_node(id, Node::new(class, fields))?;
        Ok(Field::Definition(id))
    } else {
        Ok(Field::Object(fields))
    }
}

impl NodeStore for Arena {
    fn insert_node(&mut self, id: NodeId, node: Node) -> Result<(), Error> {
        if self.insert(id, node).is_some() {
            return Err(Error(format!("duplicate circuit node {id:?}")));
        }
        Ok(())
    }
}

pub(super) fn check_links(field: &Field, nodes: &Arena) -> Result<(), Error> {
    check_references(field, &|id| nodes.contains_key(id))
}

fn check_references(field: &Field, defined: &impl Fn(&NodeId) -> bool) -> Result<(), Error> {
    match field {
        Field::Reference(id) | Field::Definition(id) if !defined(id) => {
            Err(Error(format!("undefined node {id:?}")))
        }
        Field::Object(object) => object
            .values()
            .try_for_each(|f| check_references(f, defined)),
        Field::Array(array) => array.iter().try_for_each(|f| check_references(f, defined)),
        _ => Ok(()),
    }
}

fn array<'a>(node: &'a Node, name: &str) -> Result<&'a [Field], Error> {
    match node.field(name) {
        Some(Field::Array(fields)) => Ok(fields),
        _ => Err(Error(format!(
            "{} requires an array in {name}",
            node.class()
        ))),
    }
}

pub(super) fn output(port: &Field) -> Option<OutputPort> {
    let Field::Object(fields) = port else {
        return None;
    };
    let operator @ NodeId::Outer(_) = fields.get("operator")?.node_id()? else {
        return None;
    };
    let Field::Data(number) = fields.get("outputNumber")? else {
        return None;
    };
    Some(OutputPort {
        operator,
        number: usize::try_from(number.as_u64()?).ok()?,
    })
}

pub(super) fn has_output(source: &Node, number: usize) -> Result<bool, Error> {
    Ok(match source.operator_kind() {
        Some(OperatorKind::Nested) => array(source, "internalOutputs")?
            .get(number)
            .is_some_and(|field| !matches!(field, Field::Data(Value::Null))),
        Some(OperatorKind::InputMapWithWaterline) => number < 3,
        Some(OperatorKind::ControlledKeyFilter) => number < 2,
        None => false,
        _ => number == 0,
    })
}

fn validate_bodies(root: NodeId, nodes: &Arena) -> Result<(), Error> {
    // Each body adds an array and an object to the nested wire form.
    const MAX_NESTED_BODIES: usize = 64;
    let mut stack = vec![(root, array(&nodes[&root], "allOperators")?.iter())];
    let mut members = HashSet::new();
    while let Some((body, slots)) = stack.last_mut() {
        let Some(slot) = slots.next() else {
            stack.pop();
            continue;
        };
        let id = slot.node_id().expect("validated body slot");
        if !members.insert(id) {
            let parent = body.number();
            let reason = if parent == id.number() {
                format!("nested operator {parent} contains itself")
            } else if stack.iter().any(|(ancestor, _)| *ancestor == id) {
                format!("nested operator {parent} contains ancestor {}", id.number())
            } else {
                format!("operator {} occurs in multiple body slots", id.number())
            };
            return Err(Error(format!(
                "{reason}. Keep one body slot per operator under the circuit root."
            )));
        }
        if nodes[&id].operator_kind() == Some(OperatorKind::Nested) {
            if stack.len() > MAX_NESTED_BODIES {
                return Err(Error(format!(
                    "operator {} exceeds {MAX_NESTED_BODIES} nested circuit bodies. Reduce body nesting.",
                    id.number()
                )));
            }
            stack.push((id, array(&nodes[&id], "allOperators")?.iter()));
        }
    }
    for (&id, node) in nodes.range(NodeId::Outer(0)..=NodeId::Outer(u64::MAX)) {
        if node.operator_kind().is_some() && !members.contains(&id) {
            return Err(Error(format!(
                "operator {} has no body reachable from the circuit root. Add it to a reachable body.",
                id.number()
            )));
        }
    }
    Ok(())
}

/// Recursive passes use one stack frame for each level of an expression or type.
const MAX_INNER_DEPTH: usize = 512;

/// An inner node whose fields are being visited, with the depth found below it so far.
struct OpenInnerNode {
    id: NodeId,
    first_edge: usize,
    depth: usize,
}

#[derive(Clone, Copy, Default)]
enum Visit {
    #[default]
    Unseen,
    Open,
    Closed(u16),
}

/// Compiler-allocated inner IDs are usually consecutive. A compact depth per
/// ID avoids a hash lookup per edge during whole-circuit validation. Imported
/// checkpoints may number nodes sparsely, even at the extremes of u64.
enum InnerVisits {
    Dense { first: u64, visits: Vec<Visit> },
    Sparse(HashMap<u64, Visit>),
}

impl InnerVisits {
    fn new(batch: &Arena) -> Self {
        let mut ids = batch.range(NodeId::Inner(0)..=NodeId::Inner(u64::MAX));
        if let Some((first, _)) = ids.next() {
            let last = ids.next_back().map_or(first, |(id, _)| id);
            let span = last.number() - first.number();
            if span < batch.len().saturating_mul(2) as u64 {
                return Self::Dense {
                    first: first.number(),
                    visits: vec![Visit::Unseen; span as usize + 1],
                };
            }
        }
        Self::Sparse(HashMap::new())
    }

    fn get(&self, id: NodeId) -> Visit {
        match self {
            Self::Dense { first, visits } => id
                .number()
                .checked_sub(*first)
                .and_then(|offset| usize::try_from(offset).ok())
                .and_then(|offset| visits.get(offset))
                .copied(),
            Self::Sparse(visits) => visits.get(&id.number()).copied(),
        }
        .unwrap_or_default()
    }

    fn set(&mut self, id: NodeId, visit: Visit) {
        match self {
            Self::Dense { first, visits } => visits[(id.number() - *first) as usize] = visit,
            Self::Sparse(visits) => {
                visits.insert(id.number(), visit);
            }
        }
    }
}

/// Reject inner cycles and chains that are too deep for a recursive pass.
/// An edge that leaves `batch` ends at a node that an earlier call checked.
fn validate_inner_graph(batch: &Arena) -> Result<(), Error> {
    let mut depths = InnerVisits::new(batch);
    let mut path: Vec<OpenInnerNode> = Vec::new();
    let mut edges = Vec::new();
    for (&start, node) in batch.range(NodeId::Inner(0)..=NodeId::Inner(u64::MAX)) {
        if !matches!(depths.get(start), Visit::Unseen) {
            continue;
        }
        open_inner_node(start, node, &mut depths, &mut path, &mut edges);
        while let Some(open) = path.last_mut() {
            if edges.len() > open.first_edge {
                let child = edges.pop().expect("an edge of the open node");
                match depths.get(child) {
                    Visit::Closed(depth) => open.depth = open.depth.max(usize::from(depth) + 1),
                    Visit::Open => {
                        return Err(Error(format!(
                            "inner node {} contains itself. Write expressions and types as an acyclic graph.",
                            child.number()
                        )));
                    }
                    Visit::Unseen => match batch.get(&child) {
                        Some(node) => {
                            open_inner_node(child, node, &mut depths, &mut path, &mut edges)
                        }
                        None => open.depth = open.depth.max(1),
                    },
                }
                continue;
            }
            let closed = path.pop().expect("the open node");
            if closed.depth >= MAX_INNER_DEPTH {
                return Err(Error(format!(
                    "inner node {} exceeds the resource limit of {MAX_INNER_DEPTH} nested expressions or types. \
                     Reduce the nesting or compile with the Java optimizer.",
                    closed.id.number()
                )));
            }
            depths.set(closed.id, Visit::Closed(closed.depth as u16));
            if let Some(parent) = path.last_mut() {
                parent.depth = parent.depth.max(closed.depth + 1);
            }
        }
    }
    Ok(())
}

fn open_inner_node(
    id: NodeId,
    node: &Node,
    depths: &mut InnerVisits,
    path: &mut Vec<OpenInnerNode>,
    edges: &mut Vec<NodeId>,
) {
    depths.set(id, Visit::Open);
    let first_edge = edges.len();
    for field in node.fields.values() {
        field.collect_inner_edges(edges);
    }
    path.push(OpenInnerNode {
        id,
        first_edge,
        depth: 0,
    });
}

fn validate_outer(id: NodeId, node: &Node, nodes: &Arena) -> Result<(), Error> {
    for (field, required) in [
        (
            "allOperators",
            matches!(node.class(), "DBSPCircuit" | "DBSPNestedOperator"),
        ),
        ("declarations", node.class() == "DBSPCircuit"),
    ] {
        if field == "allOperators" && !required && node.field(field).is_some() {
            return Err(Error(format!(
                "{} {} cannot own a circuit body. Move its operators to a circuit or nested operator.",
                node.class(), id.number()
            )));
        }
        if required || node.field(field).is_some() {
            for item in array(node, field)? {
                let Some(dep @ NodeId::Outer(_)) = item.node_id() else {
                    return Err(Error(format!("{id:?}.{field} requires outer nodes")));
                };
                let child = &nodes[&dep];
                let class = child.class();
                if (field == "declarations" && class != "DBSPDeclaration")
                    || (field == "allOperators" && child.operator_kind().is_none())
                {
                    return Err(Error(format!("{id:?}.{field} cannot contain {class}")));
                }
            }
        }
    }
    for field in ["inputs", "internalOutputs"] {
        if node.field(field).is_none() {
            continue;
        }
        for (index, link) in array(node, field)?.iter().enumerate() {
            if field == "internalOutputs" && matches!(link, Field::Data(Value::Null)) {
                continue;
            }
            let port = output(link)
                .ok_or_else(|| Error(format!("invalid port {id:?}.{field}[{index}]")))?;
            let source = &nodes[&port.operator];
            if !has_output(source, port.number)? {
                return Err(Error(format!(
                    "{id:?}.{field}[{index}] uses absent output {port:?}"
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn matches_node(id: NodeId, value: &Value, nodes: &Arena) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    let node = &nodes[&id];
    object.len() == node.fields.len() + 2
        && object.get("class").and_then(Value::as_str) == Some(node.class())
        && object.get("id").and_then(Value::as_u64) == Some(id.number())
        && node.fields.iter().all(|(k, field)| {
            object
                .get(k)
                .is_some_and(|v| matches_field(field, v, nodes))
        })
}

fn matches_field(field: &Field, value: &Value, nodes: &Arena) -> bool {
    match field {
        Field::Data(data) => data == value,
        Field::Definition(id) => matches_node(*id, value, nodes),
        Field::Reference(id) => value.as_object().is_some_and(|object| {
            object.len() == 1 && object.get("node").and_then(Value::as_u64) == Some(id.number())
        }),
        Field::Array(items) => value.as_array().is_some_and(|values| {
            items.len() == values.len()
                && items
                    .iter()
                    .zip(values)
                    .all(|(item, v)| matches_field(item, v, nodes))
        }),
        Field::Object(fields) => value.as_object().is_some_and(|object| {
            fields.len() == object.len()
                && fields
                    .iter()
                    .all(|(k, f)| object.get(k).is_some_and(|v| matches_field(f, v, nodes)))
        }),
    }
}

pub(super) fn encode_node(id: NodeId, nodes: &Arena) -> Value {
    encode_with(id, nodes, &mut |_| false)
}

pub(super) fn encode_with(
    id: NodeId,
    nodes: &Arena,
    retain: &mut impl FnMut(NodeId) -> bool,
) -> Value {
    let node = &nodes[&id];
    let mut object = Map::new();
    object.insert("class".into(), Value::String(node.class().into()));
    object.insert("id".into(), id.number().into());
    object.extend(
        node.fields
            .iter()
            .map(|(key, field)| (key.clone(), encode(field, nodes, retain))),
    );
    Value::Object(object)
}

fn encode(field: &Field, nodes: &Arena, retain: &mut impl FnMut(NodeId) -> bool) -> Value {
    match field {
        Field::Definition(id) | Field::Reference(id) => {
            if retain(*id) || matches!(field, Field::Reference(_)) {
                json!({ "node": id.number() })
            } else {
                encode_with(*id, nodes, retain)
            }
        }
        Field::Data(value) => value.clone(),
        Field::Array(fields) => Value::Array(
            fields
                .iter()
                .map(|field| encode(field, nodes, retain))
                .collect(),
        ),
        Field::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, field)| (key.clone(), encode(field, nodes, retain)))
                .collect(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nested(id: u64, members: Value) -> Value {
        json!({"class":"DBSPNestedOperator", "id":id, "inputs":[], "allOperators":members,
               "internalOutputs":[], "outputViews":[]})
    }

    #[test]
    fn validate_rejects_a_dangling_reference() {
        let mut circuit = Circuit::from_json(json!({
            "class":"DBSPCircuit", "id":0, "declarations":[], "allOperators":[]
        }))
        .unwrap();
        circuit
            .nodes
            .get_mut(&circuit.root)
            .unwrap()
            .fields
            .insert("expression".into(), Field::Reference(NodeId::Inner(7)));
        assert_eq!(
            circuit.validate(),
            Err(Error::new("undefined node Inner(7)"))
        );
    }

    fn check_decoders(graph: Value, reason: &str) {
        let bytes = serde_json::to_vec(&graph).unwrap();
        for result in [
            Circuit::from_json(graph.clone()),
            Circuit::from_checkpoint_json(graph),
            Circuit::from_json_bytes(&bytes),
            Circuit::from_live_json_bytes(&bytes),
            LiveCircuitDecoder::default().decode(&bytes),
        ] {
            let error = result.expect_err("accepted an invalid circuit").to_string();
            assert!(error.contains(reason), "{error}");
        }
    }

    #[test]
    fn all_decoders_require_a_rooted_body_tree() {
        let leaf = json!({"class":"DBSPMapOperator","id":8,"inputs":[]});
        for (body, reason) in [
            (
                json!([nested(5, json!([{"node":5}]))]),
                "operator 5 contains itself",
            ),
            (
                json!([nested(5, json!([nested(6, json!([{"node":5}]))]))]),
                "ancestor 5",
            ),
            (
                json!([nested(5, json!([leaf])), nested(6, json!([{"node":8}]))]),
                "operator 8 occurs",
            ),
            (json!([leaf, {"node":8}]), "operator 8 occurs"),
            (
                json!([{"class":"DBSPMapOperator","id":1,"inputs":[{"operator":leaf,"outputNumber":0}]}]),
                "operator 8 has no body",
            ),
        ] {
            let graph = json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":body});
            check_decoders(graph, reason);
        }
    }

    fn circuit_with_inner_nodes(nodes: Value) -> Value {
        json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
            {"class":"DBSPMapOperator","id":1,"inputs":[],"function":nodes}]})
    }

    /// Flat definitions: the JSON nesting stays shallow while the graph gets deep.
    fn unwrap_chain(len: u64) -> Value {
        (1..=len)
            .map(|id| {
                let mut unwrap = json!({"class":"DBSPUnwrapExpression","id":id});
                if id < len {
                    unwrap["expression"] = json!({"node":id + 1});
                }
                unwrap
            })
            .collect()
    }

    #[test]
    fn all_decoders_require_a_bounded_acyclic_inner_graph() {
        let own_field =
            json!({"class":"DBSPTypeTuple","id":1,"mayBeNull":false,"tupFields":[{"node":1}]});
        let ancestor = json!({"class":"DBSPUnwrapExpression","id":1,"expression":
            {"class":"DBSPUnwrapExpression","id":2,"expression":{"node":1}}});
        for cycle in [own_field, ancestor] {
            check_decoders(
                circuit_with_inner_nodes(cycle),
                "inner node 1 contains itself",
            );
        }
        check_decoders(
            circuit_with_inner_nodes(unwrap_chain(513)),
            "inner node 1 exceeds the resource limit of 512 nested expressions or types",
        );

        Circuit::from_json(circuit_with_inner_nodes(unwrap_chain(512))).unwrap();
        let shared_child = json!({"class":"DBSPBinaryExpression","id":1,
            "left":{"class":"DBSPUnwrapExpression","id":2},"right":{"node":2}});
        Circuit::from_json(circuit_with_inner_nodes(shared_child)).unwrap();
    }

    #[test]
    fn additional_inner_roots_form_a_bounded_acyclic_graph() {
        let circuit = || Circuit::from_json(circuit_with_inner_nodes(json!([]))).unwrap();
        let cycle = json!({"class":"DBSPUnwrapExpression","id":7,"expression":{"node":7}});
        let error = circuit().with_inner_roots([cycle]).unwrap_err().to_string();
        assert!(error.contains("inner node 7 contains itself"), "{error}");

        let Value::Array(chain) = unwrap_chain(513) else {
            unreachable!("a chain is an array");
        };
        let error = circuit().with_inner_roots(chain).unwrap_err().to_string();
        assert!(
            error.contains("inner node 1 exceeds the resource limit"),
            "{error}"
        );
    }

    #[test]
    fn imported_expressions_share_types_with_subsequent_edits() -> Result<(), Error> {
        let base = Circuit::from_json(circuit_with_inner_nodes(json!([])))?;
        let mut edit = crate::CircuitEditor::new(base);
        let boolean = json!({"class":"DBSPTypeBool","id":7,"code":"BOOL",
                             "mayBeNull":false,"singleton":true,"sourceEmpty":true});
        assert!(edit.import_expressions([boolean.clone()]).is_err());
        assert_eq!(edit.circuit().last_inner_id(), None);
        let roots = edit.import_expressions([
            json!({"class":"DBSPBoolLiteral","id":8,"type":boolean,"value":true}),
            json!({"node":8}),
        ])?;
        assert_eq!(roots[0], roots[1]);
        let ty = edit.bool_type(roots[0].into(), false)?;
        assert_eq!(NodeId::from(ty), NodeId::Inner(7));
        let reference = edit.reference_type(ty)?;
        assert_eq!(NodeId::from(reference), NodeId::Inner(9));
        Ok(())
    }

    #[test]
    fn nested_view_can_read_its_own_declaration() {
        let graph = json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[{
            "class":"DBSPNestedOperator","id":1,"inputs":[],
            "annotations":[{"class":"CompactName","name":"body"}],
            "outputViews":[{"name":"v"}],"internalOutputs":[{"operator":{"node":3},"outputNumber":0}],
            "allOperators":[
                {"class":"DBSPViewDeclarationOperator","id":2,"inputs":[],"tableName":{"name":"v-decl"},
                 "annotations":[{"class":"CompactName","name":"decl"}],
                 "provenance":{"kind":"CalciteEmptyRel","id":0,
                               "position":crate::provenance::SourceRange::default(),"positions":[]}},
                {"class":"DBSPViewOperator","id":3,"viewName":{"name":"v"},
                 "inputs":[{"operator":{"node":2},"outputNumber":0}],
                 "annotations":[{"class":"CompactName","name":"view"}],"provenance":{"ref":0}}
            ]
        }]});
        let circuit = Circuit::from_checkpoint_json(graph).unwrap();
        let mir = circuit.mir().unwrap();
        let mut streamed = Vec::new();
        circuit.write_mir_json(&mut streamed).unwrap();
        assert_eq!(streamed, serde_json::to_vec(&mir).unwrap());
        assert_eq!(
            mir["body"]["decl"]["backedges"],
            json!([{"node":"view","output":0}])
        );
        assert_eq!(
            mir["body"]["view"]["inputs"],
            json!([{"node":"decl","output":0}])
        );
    }

    #[test]
    fn body_depth_is_bounded_when_definitions_are_flat() {
        let graph = |depth| {
            let ports: Vec<_> = (1..=depth)
                .map(|id| {
                    let members = if id < depth {
                        json!([{"node":id + 1}])
                    } else {
                        json!([])
                    };
                    let mut op = nested(id, members);
                    op["annotations"] = json!([{"class":"CompactName","name":"n"}]);
                    op["internalOutputs"] = json!([{"operator":{"node":100},"outputNumber":0}]);
                    op["outputViews"] = json!([{"name":"v"}]);
                    json!({"operator":op,"outputNumber":0})
                })
                .collect();
            json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
                {"node":1},{"class":"DBSPSumOperator","id":100,"inputs":ports,
                 "annotations":[{"class":"CompactName","name":"sum"}],
                 "provenance":{"kind":"CalciteEmptyRel","id":0,
                               "position":crate::provenance::SourceRange::default(),"positions":[]}}
            ]})
        };
        check_decoders(graph(65), "operator 65 exceeds 64 nested circuit bodies");
        let circuit = Circuit::from_checkpoint_json(graph(64)).unwrap();
        let mir = circuit.mir().unwrap();
        let mut body = &mir;
        for _ in 0..64 {
            body = &body["n"];
            assert_eq!(body["outputs"], json!([{"node":"sum","output":0}]));
        }
        assert!(body.get("n").is_none());
    }
}
