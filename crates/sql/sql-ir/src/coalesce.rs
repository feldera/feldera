//! Rebuild a circuit after substituting an earlier operator in the same body.
//! A removed operator may own the first definition of a surviving type or
//! relational origin. Emit those definitions at their first surviving use.

use super::{
    timing, wire, BodyOrder, Circuit, CircuitEditor, Error, Field, Node, NodeFields, NodeId,
    OperatorKind as Op, OutputPort,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashSet};

/// Surviving operators whose input changed, in constructor order. Some
/// constructors synthesize fresh expressions and consume generated names.
pub struct CircuitRewrite {
    pub circuit: Circuit,
    pub rebuilt_inputs: Vec<NodeId>,
}

#[derive(Clone, Copy)]
pub(super) enum Replacement {
    Equivalent(NodeId),
    Stream(OutputPort),
}

impl Replacement {
    fn operator(self) -> NodeId {
        match self {
            Self::Equivalent(id) => id,
            Self::Stream(port) => port.operator,
        }
    }

    fn port(self, original: OutputPort) -> OutputPort {
        match self {
            Self::Equivalent(operator) => OutputPort {
                operator,
                ..original
            },
            Self::Stream(port) => port,
        }
    }
}

impl Circuit {
    pub fn coalesce_operators(self, aliases: &BTreeMap<NodeId, NodeId>) -> Result<Self, Error> {
        Ok(self.coalesce_with_rewrites(aliases)?.circuit)
    }

    /// Also retain the constructor order for passes that carry the generated-name counter.
    pub fn coalesce_with_rewrites(
        self,
        aliases: &BTreeMap<NodeId, NodeId>,
    ) -> Result<CircuitRewrite, Error> {
        self.coalesce_pruning(aliases, &BTreeSet::new())
    }

    /// Substitute equivalent producers and discard unused operators in one visitation.
    /// Rebuild each surviving reader once even when both edits affect its inputs.
    pub fn coalesce_pruning(
        mut self,
        aliases: &BTreeMap<NodeId, NodeId>,
        discarded: &BTreeSet<NodeId>,
    ) -> Result<CircuitRewrite, Error> {
        let changed = self.remove_body_entries(discarded)?;
        if aliases.is_empty() && changed.is_empty() {
            return Ok(CircuitRewrite {
                circuit: self,
                rebuilt_inputs: Vec::new(),
            });
        }
        if aliases.is_empty() {
            return CircuitEditor::new(self).rebuild(
                &BTreeMap::new(),
                changed,
                &BTreeSet::new(),
                &BTreeMap::new(),
            );
        }
        let mut removed = 0;
        for (_, parent) in self.nodes.range(NodeId::Outer(0)..=NodeId::Outer(u64::MAX)) {
            let Some(Field::Array(body)) = parent.field("allOperators") else {
                continue;
            };
            let mut earlier = BTreeSet::new();
            for field in body {
                let id = field.node_id().expect("validated body");
                if let Some(base) = aliases.get(&id) {
                    if !earlier.contains(base)
                        || !self.nodes[&id]
                            .operator_kind()
                            .zip(self.nodes[base].operator_kind())
                            .is_some_and(|(a, b)| a.cse_family() == b.cse_family())
                    {
                        return Err(Error(format!(
                            "invalid operator substitution {id:?} -> {base:?}"
                        )));
                    }
                    removed += 1;
                } else {
                    earlier.insert(id);
                }
            }
        }
        if removed != aliases.len() {
            return Err(Error(
                "substitution includes an operator outside its body".into(),
            ));
        }
        let replacements = aliases
            .iter()
            .map(|(&id, &base)| (id, Replacement::Equivalent(base)))
            .collect();
        CircuitEditor::new(self).rebuild(&replacements, changed, &BTreeSet::new(), &BTreeMap::new())
    }

    /// Remove the selected unary, stream-preserving operators. The caller proves
    /// that forwarding each input preserves semantics. Edges retain their source port,
    /// including an error or nested-circuit output reached through a chain.
    pub fn bypass_unary_operators(
        self,
        removed: &BTreeSet<NodeId>,
    ) -> Result<CircuitRewrite, Error> {
        if removed.is_empty() {
            return Ok(CircuitRewrite {
                circuit: self,
                rebuilt_inputs: Vec::new(),
            });
        }
        let mut replacements = BTreeMap::<NodeId, Replacement>::new();
        let mut implicit_outputs = BTreeMap::new();
        for id in self.operator_order(BodyOrder::Postorder)? {
            if removed.contains(&id) {
                let node = &self.nodes[&id];
                if matches!(
                    node.operator_kind(),
                    Some(Op::Nested | Op::InputMapWithWaterline | Op::ControlledKeyFilter)
                ) {
                    return Err(Error(format!("cannot bypass multi-output operator {id:?}")));
                }
                let mut inputs = node.inputs();
                let input = inputs
                    .next()
                    .filter(|_| inputs.next().is_none())
                    .ok_or_else(|| {
                        Error(format!("operator {id:?} must have one input to bypass it"))
                    })?;
                // A keyed waterline source omits its error ZSet wrapper on the wire.
                // Its view inherits the exact wrapper from input.outputType(). Keep
                // that identity available after forwarding the last direct view.
                if input.number == 1
                    && node.operator_kind() == Some(Op::View)
                    && self.nodes[&input.operator].operator_kind()
                        == Some(Op::InputMapWithWaterline)
                {
                    implicit_outputs.insert(input, node.edge("outputType")?);
                }
                let source = replacements
                    .get(&input.operator)
                    .map_or(input, |r| r.port(input));
                replacements.insert(id, Replacement::Stream(source));
            }
        }
        if replacements.len() != removed.len() {
            return Err(Error(
                "cannot bypass an operator outside the circuit".into(),
            ));
        }
        CircuitEditor::new(self).rebuild(
            &replacements,
            BTreeSet::new(),
            &BTreeSet::new(),
            &implicit_outputs,
        )
    }
}

fn validate_rebuilds() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    cfg!(debug_assertions)
        || *ENABLED
            .get_or_init(|| std::env::var("SQL2DBSP_VALIDATE_REBUILDS").as_deref() == Ok("1"))
}

impl CircuitEditor {
    pub(super) fn rebuild(
        mut self,
        aliases: &BTreeMap<NodeId, Replacement>,
        changed: BTreeSet<NodeId>,
        rewired: &BTreeSet<NodeId>,
        implicit_outputs: &BTreeMap<crate::OutputPort, NodeId>,
    ) -> Result<CircuitRewrite, Error> {
        let _total = timing::span("rebuild.total");
        let types = timing::span("rebuild.inherited_types");
        let mut rebuilt_inputs = Vec::new();
        let inherited_types = self.inherited_types(
            aliases,
            changed,
            rewired,
            implicit_outputs,
            &mut rebuilt_inputs,
        )?;
        drop(types);

        let traversal = timing::span("rebuild.traversal");
        let mut writer = Writer {
            circuit: self.circuit(),
            inner_nodes: dense_inner_nodes(self.circuit()),
            aliases,
            inherited_types,
            emitted: EmittedNodes::new(&self.circuit().nodes),
            changes: Vec::new(),
            inline_nodes: BTreeMap::new(),
            origins: OriginDefinitions::default(),
        };
        for (_, node) in self
            .circuit()
            .nodes
            .range(NodeId::Outer(0)..=NodeId::Outer(u64::MAX))
        {
            if let Some(Field::Data(origin)) = node.field("provenance") {
                writer.origins.collect(origin)?;
            }
        }
        writer.node(self.circuit().root, 0)?;
        let Writer {
            emitted,
            changes,
            inline_nodes,
            ..
        } = writer;
        if let Some(id) = inline_nodes.keys().find(|id| emitted.contains(**id)) {
            return Err(Error(format!("duplicate circuit node {id:?}")));
        }
        drop(traversal);

        let arena_edit = timing::span("rebuild.arena_edit");
        let original = self.circuit;
        let mut nodes = std::sync::Arc::unwrap_or_clone(original.nodes.0);
        if emitted.count != nodes.len() {
            nodes.retain(|id, _| emitted.contains(*id));
        }
        // Apply later fields first so removing a field preserves earlier indices.
        for (id, index, replacement) in changes.into_iter().rev() {
            let fields = &mut nodes.get_mut(&id).expect("visited arena node").fields;
            if let Some(value) = replacement {
                fields[index] = value;
            } else {
                fields.shift_remove_index(index);
            }
        }
        nodes.extend(inline_nodes);
        drop(arena_edit);

        if validate_rebuilds() {
            let _span = timing::span("rebuild.validate");
            wire::validate(original.root, &nodes)?;
        }
        let circuit = Circuit {
            nodes: super::Shared(nodes.into()),
            ..original
        };
        Ok(CircuitRewrite {
            circuit,
            rebuilt_inputs,
        })
    }
    /// Java's withInputs constructors take the output type of the new input
    /// for stream-preserving operators. Sharing this identity is observable.
    fn inherited_types(
        &mut self,
        aliases: &BTreeMap<NodeId, Replacement>,
        mut rebuilt: BTreeSet<NodeId>,
        rewired: &BTreeSet<NodeId>,
        implicit_outputs: &BTreeMap<crate::OutputPort, NodeId>,
        rebuilt_inputs: &mut Vec<NodeId>,
    ) -> Result<BTreeMap<NodeId, NodeId>, Error> {
        let mut inherited = BTreeMap::new();
        for id in self.circuit().operator_order(BodyOrder::Postorder)? {
            let node = self.node(id)?;
            if let Some(Field::Array(body)) = node.field("allOperators") {
                if body
                    .iter()
                    .filter_map(Field::node_id)
                    .any(|child| rebuilt.contains(&child) || aliases.contains_key(&child))
                {
                    rebuilt.insert(id);
                }
            }
            // The input type of a newly fused chain depends on the reconstructed
            // producer, including a window or filter whose stream type changed.
            let new_chain = node.operator_kind() == Some(Op::Chain)
                && node.data("inputType").is_some_and(Value::is_null);
            let input_changed = new_chain
                || rewired.contains(&id)
                || node.inputs().any(|port| {
                    aliases.contains_key(&port.operator) || rebuilt.contains(&port.operator)
                });
            if (input_changed || rebuilt.contains(&id))
                && matches!(
                    node.operator_kind(),
                    Some(Op::Apply | Op::Apply2 | Op::ApplyN)
                )
            {
                let function = self.node(node.edge("function")?)?;
                let function_type = self.node(function.edge("type")?)?;
                inherited.insert(id, function_type.edge("resultType")?);
            }
            // A flattened sum can acquire a new first input even when all of its producers survive.
            if !input_changed && !(rebuilt.contains(&id) && node.operator_kind() == Some(Op::Sum)) {
                continue;
            }
            if !aliases.contains_key(&id) {
                rebuilt_inputs.push(id);
            }
            rebuilt.insert(id);
            if node.operator_kind() == Some(Op::Chain) && !new_chain {
                // withInputs retains the computation chain and its declared input type.
                // A map in that chain constructs a fresh output collection wrapper.
                let output = if chain_only_filters(node)? {
                    node.edge("inputType")?
                } else {
                    self.derive_inner(node.edge("outputType")?, [])?
                };
                inherited.insert(id, output);
                continue;
            }
            if node.operator_kind() == Some(Op::AggregateZero) {
                // Its zero expression survives, but the constructor wraps it in a fresh ZSet.
                let output = self.derive_inner(node.edge("outputType")?, [])?;
                inherited.insert(id, output);
                continue;
            }
            if node.operator_kind() == Some(Op::ControlledKeyFilter) {
                // withInputs creates a new error-stream ZSet. Its element is
                // shared with the error closure, even if another operator
                // still references the old ZSet wrapper.
                let function = self.node(node.edge("error")?)?.edge("type")?;
                let result = self.type_id(self.node(function)?.edge("resultType")?)?;
                let fresh = self.zset_type(result)?;
                self.circuit
                    .nodes
                    .get_mut(&id)
                    .expect("visited operator")
                    .fields
                    .insert("errorType".into(), Field::Reference(fresh.into()));
            }
            let node = self.node(id)?;
            if !new_chain
                && (node.field("outputType").is_none()
                    || !matches!(
                        node.operator_kind(),
                        Some(
                            Op::AntiJoin
                                | Op::BinaryDistinct
                                | Op::AtomicSum
                                | Op::Delay
                                | Op::Delta
                                | Op::DelayedIntegral
                                | Op::UpsertFeedback
                                | Op::WeightValidator
                                | Op::ControlledKeyFilter
                                | Op::Differentiate
                                | Op::Distinct
                                | Op::Filter
                                | Op::Integrate
                                | Op::IndexedTopK
                                | Op::IntegrateTraceRetainKeys
                                | Op::IntegrateTraceRetainNValues
                                | Op::IntegrateTraceRetainValues
                                | Op::Negate
                                | Op::Noop
                                | Op::Positive
                                | Op::Sink
                                | Op::StreamAntiJoin
                                | Op::StreamDistinct
                                | Op::Subtract
                                | Op::Sum
                                | Op::View
                                | Op::Weigh
                                | Op::Window
                        )
                    ))
            {
                continue;
            }
            let kind = node.operator_kind();
            let primary_input = usize::from(kind == Some(Op::BinaryDistinct));
            let port = node
                .inputs()
                .nth(primary_input)
                .ok_or_else(|| Error::new(format!("missing input {primary_input} on {id:?}")))?;
            let ty = self.rebuilt_port_type(port, aliases, &inherited, implicit_outputs)?;
            let node = self.node(id)?;
            if new_chain {
                let filters_only = chain_only_filters(node)?;
                self.circuit
                    .nodes
                    .get_mut(&id)
                    .expect("visited chain")
                    .fields
                    .insert("inputType".into(), Field::Reference(ty));
                if filters_only {
                    inherited.insert(id, ty);
                }
                continue;
            }
            let indexed_result = if node.operator_kind() == Some(Op::IndexedTopK) {
                node.field("outputProducer").and_then(Field::node_id)
            } else {
                None
            };
            let output = if node.operator_kind() == Some(Op::Weigh) {
                // Weigh wraps the new input's value type in its own ZSet.
                let element = self.type_id(self.node(ty)?.edge("elementType")?)?;
                self.zset_type(element)?.into()
            } else if let Some(producer) = indexed_result {
                let function_type = self.node(producer)?.edge("type")?;
                let row = self.node(function_type)?.edge("resultType")?;
                self.derive_inner(ty, [("elementType", Field::Reference(row))])?
            } else {
                ty
            };
            inherited.insert(id, output);
        }
        Ok(inherited)
    }

    fn rebuilt_port_type(
        &mut self,
        mut port: OutputPort,
        aliases: &BTreeMap<NodeId, Replacement>,
        inherited: &BTreeMap<NodeId, NodeId>,
        implicit_outputs: &BTreeMap<OutputPort, NodeId>,
    ) -> Result<NodeId, Error> {
        let mut visited = BTreeSet::new();
        loop {
            if !visited.insert(port) {
                return Err(Error(format!("cyclic nested output at {port:?}")));
            }
            if let Some(replacement) = aliases.get(&port.operator) {
                port = replacement.port(port);
            }
            let producer = self.node(port.operator)?;
            if producer.operator_kind() == Some(Op::Nested) {
                let Some(Field::Array(outputs)) = producer.field("internalOutputs") else {
                    return Err(Error::new("missing nested outputs"));
                };
                port = outputs
                    .get(port.number)
                    .and_then(OutputPort::from_field)
                    .ok_or_else(|| Error::new(format!("missing nested output {port:?}")))?;
                continue;
            }
            return match port.number {
                0 => inherited
                    .get(&port.operator)
                    .copied()
                    .map(Ok)
                    .unwrap_or_else(|| producer.edge("outputType")),
                1 => implicit_outputs
                    .get(&port)
                    .copied()
                    .map(Ok)
                    .unwrap_or_else(|| producer.edge("errorType")),
                2 if producer.operator_kind() == Some(Op::InputMapWithWaterline) => {
                    // outputType(2) constructs a separate erased box for every reader.
                    let closure = self.node(producer.edge("lub")?)?.edge("type")?;
                    let result = self.type_id(self.node(closure)?.edge("resultType")?)?;
                    Ok(self.dynamic_box_type(result)?.into())
                }
                _ => Err(Error(format!("cannot inherit output type of {port:?}"))),
            };
        }
    }
}

fn chain_only_filters(node: &Node) -> Result<bool, Error> {
    let Some(Field::Array(kinds)) = node.field("kinds") else {
        return Err(Error::new("missing chain computations"));
    };
    Ok(kinds
        .iter()
        .all(|kind| matches!(kind, Field::Data(k) if k == "Filter")))
}

/// Record first-use placement separately for outer and inner IDs, which can
/// have the same numeric value. Sparse checkpoint IDs retain their full range.
struct EmittedNodes {
    inner: Option<wire::IdBitmap>,
    outer: Option<wire::IdBitmap>,
    sparse: HashSet<NodeId>,
    count: usize,
}

impl EmittedNodes {
    fn new(nodes: &wire::Arena) -> Self {
        Self {
            inner: wire::IdBitmap::empty(nodes, NodeId::Inner(0)..=NodeId::Inner(u64::MAX)),
            outer: wire::IdBitmap::empty(nodes, NodeId::Outer(0)..=NodeId::Outer(u64::MAX)),
            sparse: HashSet::new(),
            count: 0,
        }
    }

    fn insert(&mut self, id: NodeId) -> bool {
        let bitmap = match id {
            NodeId::Inner(_) => &mut self.inner,
            NodeId::Outer(_) => &mut self.outer,
        };
        let inserted = bitmap
            .as_mut()
            .and_then(|b| b.insert(id.number()))
            .unwrap_or_else(|| self.sparse.insert(id));
        self.count += usize::from(inserted);
        inserted
    }

    fn contains(&self, id: NodeId) -> bool {
        let bitmap = match id {
            NodeId::Inner(_) => &self.inner,
            NodeId::Outer(_) => &self.outer,
        };
        bitmap.as_ref().is_some_and(|b| b.contains(id.number())) || self.sparse.contains(&id)
    }
}

// Use direct lookups when the inner ID range is small enough for a pointer table.
fn dense_inner_nodes(circuit: &Circuit) -> Vec<Option<&NodeFields>> {
    let Some(last) = circuit
        .last_inner_id()
        .and_then(|n| usize::try_from(n).ok())
    else {
        return Vec::new();
    };
    if last >= circuit.nodes.len().saturating_mul(8) {
        return Vec::new();
    }
    let mut nodes: Vec<Option<&NodeFields>> = vec![None; last + 1];
    for (id, node) in circuit.nodes.range(NodeId::Inner(0)..) {
        nodes[id.number() as usize] = Some(&node.fields);
    }
    nodes
}

const INNER_STACK_LIMIT: u8 = 48;

pub(super) struct InnerEdge {
    number: u64,
    depth: u8,
    definition: bool,
}

impl NodeFields {
    // Cache wire order when every field needs only inner edge placement.
    fn inner_edges(&self) -> Option<&[InnerEdge]> {
        self.inner_edges
            .get_or_init(|| {
                let mut edges = Vec::new();
                for (name, field) in self.iter() {
                    if name != "annotations" && !collect_rebuild_edges(field, 1, &mut edges) {
                        return None;
                    }
                }
                Some(edges.into_boxed_slice())
            })
            .as_deref()
    }
}

fn collect_rebuild_edges(field: &Field, depth: u8, edges: &mut Vec<InnerEdge>) -> bool {
    if depth >= INNER_STACK_LIMIT {
        return false;
    }
    match field {
        Field::Reference(NodeId::Inner(n)) | Field::Definition(NodeId::Inner(n)) => {
            edges.push(InnerEdge {
                number: *n,
                depth,
                definition: matches!(field, Field::Definition(_)),
            });
            true
        }
        Field::Array(items) => items
            .iter()
            .all(|f| collect_rebuild_edges(f, depth + 1, edges)),
        Field::Object(items) => items
            .values()
            .all(|f| collect_rebuild_edges(f, depth + 1, edges)),
        Field::Data(value) => !value.is_array() && !value.is_object(),
        _ => false,
    }
}

struct Writer<'a> {
    circuit: &'a Circuit,
    inner_nodes: Vec<Option<&'a NodeFields>>,
    aliases: &'a BTreeMap<NodeId, Replacement>,
    inherited_types: BTreeMap<NodeId, NodeId>,
    emitted: EmittedNodes,
    changes: Vec<(NodeId, usize, Option<Field>)>,
    inline_nodes: BTreeMap<NodeId, Node>,
    origins: OriginDefinitions<'a>,
}

impl<'a> Writer<'a> {
    fn inner_edges(&self, id: NodeId) -> Option<&'a [InnerEdge]> {
        if self.inner_nodes.is_empty() {
            self.circuit.node(id)?.fields.inner_edges()
        } else {
            self.inner_nodes
                .get(usize::try_from(id.number()).ok()?)
                .copied()
                .flatten()?
                .inner_edges()
        }
    }

    /// Place each surviving definition at its first use. Build the typed arena directly
    /// so a rewrite does not materialize another complete wire document.
    fn node(&mut self, id: NodeId, depth: usize) -> Result<Field, Error> {
        wire::check_depth(depth)?;
        if matches!(id, NodeId::Inner(_)) {
            return Ok(if self.inner_node(id, depth)? {
                Field::Definition(id)
            } else {
                Field::Reference(id)
            });
        }
        let id = self.aliases.get(&id).map_or(id, |r| r.operator());
        if !self.emitted.insert(id) {
            return Ok(Field::Reference(id));
        }
        let node = self
            .circuit
            .node(id)
            .ok_or_else(|| Error::new(format!("rewritten circuit references missing {id:?}")))?;
        for (index, (name, field)) in node.fields.iter().enumerate() {
            let value = match (name.as_str(), field) {
                ("expressionDefinitions", _)
                    if id == self.circuit.root && self.circuit.live_relations =>
                {
                    self.changes.push((id, index, None));
                    continue;
                }
                ("inputs", _) if node.operator_kind() == Some(Op::Nested) => {
                    let mut inputs = Vec::new();
                    for delta in node.edges("allOperators")? {
                        if self.aliases.contains_key(&delta) {
                            continue;
                        }
                        let child = &self.circuit.nodes[&delta];
                        if child.operator_kind() == Some(Op::Delta) {
                            let Some(Field::Array(ports)) = child.field("inputs") else {
                                return Err(Error::new("missing delta inputs"));
                            };
                            let [port] = ports.as_slice() else {
                                return Err(Error::new("delta requires one external input"));
                            };
                            inputs.push(
                                self.relocated(port, depth + 2, &mut Self::node)?
                                    .unwrap_or_else(|| port.clone()),
                            );
                        }
                    }
                    Some(Field::Array(inputs))
                }
                ("allOperators", Field::Array(body)) => {
                    let mut kept = Vec::with_capacity(body.len());
                    for child in body {
                        let id = child.node_id().expect("validated body");
                        if !self.aliases.contains_key(&id) {
                            kept.push(self.node(id, depth + 2)?);
                        }
                    }
                    (kept != *body).then_some(Field::Array(kept))
                }
                ("outputType", _) if self.inherited_types.contains_key(&id) => {
                    let value = self.node(self.inherited_types[&id], depth + 1)?;
                    (value != *field).then_some(value)
                }
                ("provenance", Field::Data(origin)) => {
                    self.origins.emit(origin, false)?.map(Field::Data)
                }
                ("annotations", _) => None,
                ("metadata", _) if id == self.circuit.root => None,
                _ => self.relocated(field, depth + 1, &mut Self::node)?,
            };
            if let Some(value) = value {
                self.changes.push((id, index, Some(value)));
            }
        }
        Ok(Field::Definition(id))
    }

    fn inner_node(&mut self, id: NodeId, depth: usize) -> Result<bool, Error> {
        if depth >= usize::from(INNER_STACK_LIMIT) {
            return Ok(matches!(self.deep_inner_node(id)?, Field::Definition(_)));
        }
        if !self.emitted.insert(id) {
            return Ok(false);
        }
        if let Some(edges) = self.inner_edges(id) {
            for (i, edge) in edges.iter().enumerate() {
                let first =
                    self.inner_node(NodeId::Inner(edge.number), depth + usize::from(edge.depth))?;
                if first != edge.definition {
                    // Replay the visited prefix and place the remaining edges in wire order.
                    let mut visited = edges[..i].iter().map(|edge| edge.definition).chain([first]);
                    let mut place = |writer: &mut Self, child, depth| match visited.next() {
                        Some(true) => Ok(Field::Definition(child)),
                        Some(false) => Ok(Field::Reference(child)),
                        None => writer.node(child, depth),
                    };
                    self.inner_fields(id, depth + 1, &mut place)?;
                    break;
                }
            }
        } else {
            self.inner_fields(id, depth + 1, &mut Self::node)?;
        }
        Ok(true)
    }

    fn inner_fields(
        &mut self,
        id: NodeId,
        depth: usize,
        place: &mut impl FnMut(&mut Self, NodeId, usize) -> Result<Field, Error>,
    ) -> Result<(), Error> {
        let node = self
            .circuit
            .node(id)
            .ok_or_else(|| Error::new(format!("rewritten circuit references missing {id:?}")))?;
        for (index, (name, field)) in node.fields().enumerate() {
            if name != "annotations" {
                if let Some(value) = self.relocated(field, depth, place)? {
                    self.changes.push((id, index, Some(value)));
                }
            }
        }
        Ok(())
    }

    fn deep_inner_node(&mut self, root: NodeId) -> Result<Field, Error> {
        enum Step {
            Visit(NodeId),
            Rebuild(NodeId, usize),
        }
        let mut pending = vec![Step::Visit(root)];
        let mut placements = Vec::new();
        let mut edges = Vec::new();
        while let Some(step) = pending.pop() {
            match step {
                Step::Visit(id) => {
                    if !self.emitted.insert(id) {
                        placements.push(Field::Reference(id));
                        continue;
                    }
                    let node = self
                        .circuit
                        .node(id)
                        .ok_or_else(|| Error::new("missing inner node"))?;
                    pending.push(Step::Rebuild(id, placements.len()));
                    for (name, field) in node.fields() {
                        if name != "annotations" {
                            field.collect_inner_edges(&mut edges);
                        }
                    }
                    pending.extend(edges.drain(..).rev().map(Step::Visit));
                }
                Step::Rebuild(id, start) => {
                    let mut children = placements.drain(start..);
                    self.inner_fields(id, 0, &mut |_, id, _| {
                        let child = children.next().expect("visited inner edge");
                        debug_assert_eq!(child.node_id(), Some(id));
                        Ok(child)
                    })?;
                    debug_assert_eq!(children.len(), 0);
                    drop(children);
                    placements.push(Field::Definition(id));
                }
            }
        }
        Ok(placements.pop().expect("placement of the root"))
    }

    /// Visit a property and return its new representation only if it changed.
    fn relocated(
        &mut self,
        field: &Field,
        depth: usize,
        place: &mut impl FnMut(&mut Self, NodeId, usize) -> Result<Field, Error>,
    ) -> Result<Option<Field>, Error> {
        wire::check_depth(depth)?;
        match field {
            Field::Reference(id @ NodeId::Inner(_)) | Field::Definition(id @ NodeId::Inner(_)) => {
                let placement = place(self, *id, depth)?;
                Ok((placement != *field).then_some(placement))
            }
            Field::Array(items) => {
                let mut edited = None;
                for (i, item) in items.iter().enumerate() {
                    if let Some(value) = self.relocated(item, depth + 1, place)? {
                        edited.get_or_insert_with(|| items.clone())[i] = value;
                    }
                }
                Ok(edited.map(Field::Array))
            }
            Field::Object(fields) => {
                let port = OutputPort::from_field(field);
                let mut edited = None;
                for (i, child) in fields.values().enumerate() {
                    let value = if port.is_some() {
                        self.relocated(child, depth + 1, &mut Self::node)?
                    } else {
                        self.relocated(child, depth + 1, place)?
                    };
                    if let Some(value) = value {
                        edited.get_or_insert_with(|| fields.clone())[i] = value;
                    }
                }
                if let Some(number) = port.and_then(|p| self.forwarded_number(p)) {
                    edited.get_or_insert_with(|| fields.clone())["outputNumber"] =
                        Field::Data(number.into());
                }
                Ok(edited.map(Field::Object))
            }
            Field::Reference(id) => Ok(self
                .aliases
                .get(id)
                .map(|replacement| Field::Reference(replacement.operator()))
                .filter(|value| value != field)),
            Field::Definition(id) => {
                let value = self.node(*id, depth)?;
                Ok((value != *field).then_some(value))
            }
            // Normalize structured data from builders as the wire decoder does.
            Field::Data(value @ (Value::Array(_) | Value::Object(_))) => {
                wire::read(value.clone(), false, &mut self.inline_nodes, depth).map(Some)
            }
            Field::Data(_) => Ok(None),
        }
    }

    fn forwarded_number(&self, port: OutputPort) -> Option<usize> {
        match self.aliases.get(&port.operator)? {
            Replacement::Stream(source) if source.number != port.number => Some(source.number),
            _ => None,
        }
    }
}

#[derive(Default)]
struct OriginDefinitions<'a> {
    origins: BTreeMap<u64, &'a Value>,
    relations: BTreeMap<u64, &'a Value>,
    emitted_origins: BTreeMap<u64, usize>,
    emitted_relations: BTreeMap<u64, usize>,
}

impl<'a> OriginDefinitions<'a> {
    fn collect(&mut self, origin: &'a Value) -> Result<(), Error> {
        if let Some(id) = origin["id"].as_u64() {
            if self.origins.insert(id, origin).is_some() {
                return Err(Error(format!("duplicate origin {id}")));
            }
            if let Some(id) = origin["relation"]["id"].as_u64() {
                if self.relations.insert(id, &origin["relation"]).is_some() {
                    return Err(Error(format!("duplicate relation {id}")));
                }
            }
            if let Some(children) = origin["children"].as_array() {
                for child in children {
                    self.collect(child)?;
                }
            }
        }
        Ok(())
    }

    fn emit(&mut self, wire: &Value, relation: bool) -> Result<Option<Value>, Error> {
        let id = wire["id"]
            .as_u64()
            .or_else(|| wire["ref"].as_u64())
            .ok_or_else(|| Error("missing provenance identity".into()))?;
        let (definitions, emitted) = if relation {
            (&self.relations, &mut self.emitted_relations)
        } else {
            (&self.origins, &mut self.emitted_origins)
        };
        if let Some(previous) = emitted.get(&id) {
            let unchanged = wire.as_object().is_some_and(|o| o.len() == 1)
                && wire["ref"].as_u64() == Some(*previous as u64);
            return Ok((!unchanged).then(|| json!({"ref":previous})));
        }
        // Java numbers each identity at its first surviving use in the new circuit.
        let ordinal = emitted.len();
        emitted.insert(id, ordinal);
        let original = *definitions
            .get(&id)
            .ok_or_else(|| Error(format!("undefined provenance identity {id}")))?;
        let mut result =
            (!std::ptr::eq(wire, original) || id != ordinal as u64).then(|| original.clone());
        if let Some(value) = &mut result {
            value["id"] = ordinal.into();
        }
        if !relation {
            if let Some(child) = original.get("relation") {
                if let Some(value) = self.emit(child, true)? {
                    result.get_or_insert_with(|| original.clone())["relation"] = value;
                }
            }
            if let Some(children) = original["children"].as_array() {
                for (index, child) in children.iter().enumerate() {
                    if let Some(value) = self.emit(child, false)? {
                        result.get_or_insert_with(|| original.clone())["children"][index] = value;
                    }
                }
            }
        }
        Ok(result)
    }
}
