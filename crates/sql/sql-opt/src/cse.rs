//! Eliminate equivalent operators within each circuit body. A trace can be
//! shared only when the collectors attached to each output agree as well.

use crate::index_key_equivalence::{check_bodies, KeyComparisonError};
use crate::operator_inputs::{output_port, OperatorInputs};
use crate::terms::Terms;
use feldera_sql_expr::constant_rows::entries;
use feldera_sql_ir::{
    BodyOrder, Circuit, CircuitEditor, Error, ExpressionKind, Field, Node, NodeId,
    OperatorKind as Op, OutputPort,
};
use std::collections::{hash_map::Entry, BTreeMap, BTreeSet, HashMap};

#[derive(Hash, Eq, Ord, PartialEq, PartialOrd)]
struct Payload(Vec<(&'static str, usize)>);

fn payload_fields(kind: Op) -> &'static [&'static str] {
    match kind {
        Op::Aggregate | Op::StreamAggregate => &["aggregate"],
        Op::AggregateLinearPostprocess => &["postProcess"],
        Op::AggregateLinearPostprocessRetainKeys => &["postProcess", "retainKeysFunction"],
        Op::AsofJoin => &[
            "balanced",
            "comparator",
            "isLeft",
            "leftTimestampIndex",
            "rightTimestampIndex",
        ],
        Op::ConcreteAsofJoin => &[
            "comparator",
            "isLeft",
            "leftTimestamp",
            "rightTimestamp",
            "balanced",
        ],
        Op::BinaryDistinct => &["positive"],
        Op::ChainAggregate => &["init"],
        Op::Chain => &["chain", "kinds"],
        Op::ControlledKeyFilter => &["outputType", "errorType", "error"],
        Op::Hop => &["interval", "size", "start", "timestampIndex"],
        Op::IndexedTopK => &["numbering", "equalityComparator", "outputProducer", "limit"],
        Op::IntegrateTraceRetainKeys => &["accumulate"],
        Op::IntegrateTraceRetainNValues => &["n", "which"],
        Op::Join
        | Op::JoinIndex
        | Op::LeftJoin
        | Op::LeftJoinIndex
        | Op::StreamJoin
        | Op::StreamJoinIndex => &["balanced"],
        Op::JoinFilterMap | Op::LeftJoinFilterMap => &["filter", "map", "balanced"],
        Op::StarJoinFilterMap => &["filter", "map"],
        Op::Lag => &["comparator", "projection", "offset"],
        Op::PartitionedRollingAggregate => &["aggregate", "partitioningFunction", "lower", "upper"],
        Op::PartitionedRollingAggregateWithWaterline => {
            &["aggregateList", "partitioningFunction", "lower", "upper"]
        }
        Op::Rank => &[
            "numbering",
            "rankCmpFunc",
            "outputProducer",
            "projectionFunc",
        ],
        Op::RowNumber => &["outputProducer"],
        Op::Waterline => &["init", "extractTs"],
        Op::Window => &["lowerInclusive", "upperInclusive", "lowerUnbounded"],
        Op::Constant | Op::IncrementalConstant => &["outputType"],
        _ => &[],
    }
}

fn payload(circuit: &Circuit, node: &Node, terms: &mut Terms) -> Payload {
    let extra = payload_fields(node.operator_kind().expect("CSE compares operators"));
    let fields = std::iter::once("function")
        .chain(extra.iter().copied())
        .filter_map(|name| Some((name, terms.field(circuit, node.field(name)?, &[]))))
        .collect();
    Payload(fields)
}

/// Operator equivalence after the caller has established corresponding input streams.
pub(super) fn same_operation(
    circuit: &Circuit,
    left: &Node,
    right: &Node,
    terms: &mut Terms,
) -> bool {
    let kind = left.operator_kind().expect("operator");
    !matches!(kind, Op::View | Op::Sink | Op::Nested)
        && right
            .operator_kind()
            .is_some_and(|other| other.cse_family() == kind.cse_family())
        && payload(circuit, left, terms) == payload(circuit, right, terms)
}

#[derive(Eq, Ord, PartialEq, PartialOrd)]
struct Collector {
    operation: &'static str,
    control: Vec<OutputPort>,
    payload: Payload,
}

/// Most operators have a unique combination of kind and inputs. Only intern
/// their expressions if another operator can actually share their output.
enum Candidates {
    First(NodeId),
    ByPayload(HashMap<Payload, Vec<NodeId>>),
}

impl Candidates {
    fn matching_payload(
        &mut self,
        circuit: &Circuit,
        node: &Node,
        terms: &mut Terms,
    ) -> &mut Vec<NodeId> {
        if let Self::First(first) = self {
            let first_node = circuit.node(*first).expect("previous candidate");
            *self = Self::ByPayload(HashMap::from([(
                payload(circuit, first_node, terms),
                vec![*first],
            )]));
        }
        let Self::ByPayload(groups) = self else {
            unreachable!("second candidate initialized payload groups")
        };
        groups.entry(payload(circuit, node, terms)).or_default()
    }
}

fn can_have_sibling(kind: Op, inputs: &[OutputPort]) -> bool {
    match kind {
        Op::Constant | Op::IncrementalConstant => true,
        Op::Nested
        | Op::View
        | Op::Sink
        | Op::ViewDeclaration
        | Op::InputMapWithWaterline
        | Op::SourceMultiset
        | Op::SourceLazyMap
        | Op::SourceMap => false,
        _ => !inputs.is_empty(),
    }
}

/// Select the operators whose expressions CSE needs from their ordered input ports.
#[derive(Default)]
struct CseCandidates {
    first: HashMap<(NodeId, Op, Vec<OutputPort>), NodeId>,
    needed: BTreeSet<NodeId>,
    retainers: Vec<(NodeId, NodeId)>,
}

impl CseCandidates {
    fn observe(&mut self, body: NodeId, id: NodeId, kind: Op, inputs: Vec<OutputPort>) {
        if is_retainer(kind) {
            if let Some(data) = inputs.first() {
                self.retainers.push((id, data.operator));
            }
        }
        if can_have_sibling(kind, &inputs) {
            match self.first.entry((body, kind.cse_family(), inputs)) {
                Entry::Vacant(slot) => {
                    slot.insert(id);
                }
                Entry::Occupied(slot) => {
                    self.needed.extend([*slot.get(), id]);
                }
            }
        }
    }

    fn payloads(mut self) -> BTreeSet<NodeId> {
        // A candidate's trace policy participates even when the retainer has no sibling.
        let policies = self
            .retainers
            .into_iter()
            .filter_map(|(id, data)| self.needed.contains(&data).then_some(id))
            .collect::<Vec<_>>();
        self.needed.extend(policies);
        self.needed
    }
}

pub fn projected_cse_payloads(operators: Vec<OperatorInputs>) -> BTreeSet<NodeId> {
    let mut candidates = CseCandidates::default();
    for op in operators {
        let inputs = op.inputs.into_iter().map(output_port).collect();
        candidates.observe(
            NodeId::Outer(op.body),
            NodeId::Outer(op.id),
            op.kind,
            inputs,
        );
    }
    candidates.payloads()
}

pub fn cse_payloads(circuit: &Circuit) -> Result<BTreeSet<NodeId>, Error> {
    let mut candidates = CseCandidates::default();
    for (body, id) in crate::stream_rewrites::body_members(circuit)? {
        let node = circuit.node(id).expect("validated body member");
        candidates.observe(
            body,
            id,
            node.operator_kind().expect("operator"),
            node.inputs().collect(),
        );
    }
    Ok(candidates.payloads())
}

fn is_retainer(kind: Op) -> bool {
    matches!(
        kind,
        Op::IntegrateTraceRetainNValues
            | Op::IntegrateTraceRetainKeys
            | Op::IntegrateTraceRetainValues
    )
}

/// Java first compares the collection values. If they differ, sameRows also
/// accepts computed rows whose expressions and weights match in source order.
fn same_constant(
    edit: &CircuitEditor,
    left: &Node,
    right: &Node,
    terms: &mut Terms,
) -> Result<bool, KeyComparisonError> {
    let (Some(a), Some(b)) = (
        left.field("function").and_then(Field::node_id),
        right.field("function").and_then(Field::node_id),
    ) else {
        return Ok(payload(edit.circuit(), left, terms) == payload(edit.circuit(), right, terms));
    };
    let mut equivalent = |a: NodeId, b: NodeId| -> Result<bool, KeyComparisonError> {
        // Detached snapshots can omit live comparison metadata. Preserve their
        // structural comparison for that operand alone.
        Ok(check_bodies(edit, a, b, None)?.unwrap_or_else(|| {
            terms.field(edit.circuit(), &Field::Reference(a), &[])
                == terms.field(edit.circuit(), &Field::Reference(b), &[])
        }))
    };
    if equivalent(a, b)? {
        return Ok(true);
    }
    let a = edit.expression(a)?;
    let b = edit.expression(b)?;
    if edit.expr_kind(a)? != ExpressionKind::ZSet
        || edit.expr_kind(b)? != ExpressionKind::ZSet
        || !edit.same_type(edit.expression_type(a)?, edit.expression_type(b)?)?
    {
        return Ok(false);
    }
    let left_rows = entries(edit, a)?;
    let right_rows = entries(edit, b)?;
    if left_rows.len() != right_rows.len() {
        return Ok(false);
    }
    for ((a, left_weight), (b, right_weight)) in left_rows.into_iter().zip(right_rows) {
        if left_weight != right_weight || !equivalent(a.into(), b.into())? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn aliases_in_body(
    circuit: &Circuit,
    parent: &Node,
    terms: &mut Terms,
    aliases: &mut BTreeMap<NodeId, NodeId>,
    state: &CseState,
) -> Result<(), KeyComparisonError> {
    let Some(Field::Array(body)) = parent.field("allOperators") else {
        return Ok(());
    };
    let operators = || {
        body.iter().map(|f| {
            let id = f.node_id().expect("validated body slot");
            (id, circuit.node(id).expect("validated body member"))
        })
    };
    let mut collectors = BTreeMap::<NodeId, Vec<(usize, Collector)>>::new();
    for (_, node) in operators() {
        if is_retainer(node.operator_kind().expect("validated operator")) {
            let mut inputs = node.inputs();
            if let Some(data) = inputs.next() {
                collectors.entry(data.operator).or_default().push((
                    data.number,
                    Collector {
                        operation: node.operator_kind().unwrap().wire_name(),
                        control: inputs.collect(),
                        payload: payload(circuit, node, terms),
                    },
                ));
            }
        }
    }
    for gc in collectors.values_mut() {
        gc.sort_unstable();
    }
    let mut candidates = HashMap::new();
    let mut constants = HashMap::<Op, Vec<NodeId>>::new();
    let editor = std::cell::OnceCell::new();
    'operators: for (id, node) in operators() {
        let kind = node.operator_kind().expect("validated operator");
        let mut inputs: Vec<_> = node.inputs().collect();
        if !can_have_sibling(kind, &inputs) {
            continue;
        }
        if state.preserve_source_filters
            && kind == Op::Filter
            && inputs.first().is_some_and(|p| {
                circuit.node(p.operator).and_then(Node::operator_kind) == Some(Op::SourceMultiset)
            })
        {
            continue;
        }
        if matches!(kind, Op::Constant | Op::IncrementalConstant) {
            let previous = constants.entry(kind).or_default();
            for &base in previous.iter() {
                let edit = editor.get_or_init(|| CircuitEditor::new(circuit.clone()));
                if same_constant(edit, edit.node(base)?, node, terms)? {
                    aliases.insert(id, base);
                    continue 'operators;
                }
            }
            previous.push(id);
            continue;
        }
        // FindCSE compares a producer's successors when it visits that producer.
        // Its special Delta visitor only compares delta inputs. A constant seen
        // earlier in this CSE instance returns before visiting its successors.
        if kind != Op::Delta
            && !inputs.iter().any(|port| {
                match circuit.node(port.operator).and_then(Node::operator_kind) {
                    Some(Op::Delta) => false,
                    Some(Op::Constant | Op::IncrementalConstant) => {
                        !state.seen_constants.contains(&port.operator)
                            && !aliases.contains_key(&port.operator)
                    }
                    _ => true,
                }
            })
        {
            continue;
        }
        if state.follow_aliases && stable_on_rewire(kind) {
            // Producers precede their consumers. A retained representative is
            // never itself an alias in this traversal. Constant and Delta
            // successors have separate visitation rules on subsequent rounds.
            for port in &mut inputs {
                if let Some(&base) = aliases.get(&port.operator) {
                    match circuit.node(base).and_then(Node::operator_kind) {
                        Some(Op::Constant | Op::IncrementalConstant | Op::Delta) => {}
                        _ => port.operator = base,
                    }
                }
            }
        }
        let group = match candidates.entry((kind.cse_family(), inputs)) {
            Entry::Vacant(entry) => {
                entry.insert(Candidates::First(id));
                continue;
            }
            Entry::Occupied(entry) => entry.into_mut().matching_payload(circuit, node, terms),
        };
        if let Some(&base) = group
            .iter()
            .find(|base| kind == Op::Delta || collectors.get(base) == collectors.get(&id))
        {
            aliases.insert(id, base);
        } else {
            group.push(id);
        }
    }
    Ok(())
}

/// Repeat until merging an operator no longer exposes new sibling candidates.
pub fn common_subexpressions(circuit: Circuit) -> Result<Circuit, Error> {
    CseState::default().eliminate(circuit, None, &BTreeMap::new(), |_| {})
}

/// Run a fresh optimizer placement with the enclosing compilation's name counter.
pub fn common_subexpressions_with_names(
    circuit: Circuit,
    next: &mut u64,
) -> Result<Circuit, Error> {
    CseState::default().run(circuit, next, &BTreeMap::new())
}

/// The standalone emitters consume the fixed point. Intermediate rounds and
/// their temporary projection parameter names are only observable in replay.
pub(super) fn share_for_emission(circuit: Circuit, next: &mut u64) -> Result<Circuit, Error> {
    emission_state(&circuit, false)?.run(circuit, next, &BTreeMap::new())
}

/// Independent filters over the same source can narrow the row differently. Keep
/// them separate until the common input projection has been chosen.
pub(super) fn share_before_field_pruning(
    circuit: Circuit,
    next: &mut u64,
) -> Result<Circuit, Error> {
    emission_state(&circuit, true)?.run(circuit, next, &BTreeMap::new())
}

fn emission_state(circuit: &Circuit, preserve_source_filters: bool) -> Result<CseState, Error> {
    // Sharing control streams can change which trace collectors compare equal
    // between rounds. Keep the reference visitation order for these circuits.
    let follow_aliases = !circuit
        .operator_order(BodyOrder::Preorder)?
        .into_iter()
        .any(|id| {
            circuit
                .node(id)
                .and_then(Node::operator_kind)
                .is_some_and(is_retainer)
        });
    Ok(CseState {
        follow_aliases,
        preserve_source_filters,
        ..CseState::default()
    })
}

/// These operators keep their comparison payload when their inputs are rewired.
/// Operators that synthesize a new projection or type are compared on their
/// original inputs and can share in a subsequent round.
fn stable_on_rewire(kind: Op) -> bool {
    matches!(
        kind,
        Op::Delta
            | Op::Differentiate
            | Op::Integrate
            | Op::Map
            | Op::MapIndex
            | Op::Filter
            | Op::FlatMap
            | Op::FlatMapIndex
            | Op::Chain
            | Op::Join
            | Op::LeftJoin
            | Op::JoinIndex
            | Op::LeftJoinIndex
            | Op::JoinFilterMap
            | Op::LeftJoinFilterMap
            | Op::StarJoin
            | Op::StarJoinIndex
            | Op::StarJoinFilterMap
            | Op::AntiJoin
            | Op::StreamAntiJoin
            | Op::StreamJoin
            | Op::StreamJoinIndex
            | Op::Sum
            | Op::Subtract
            | Op::Negate
            | Op::AtomicSum
            | Op::Distinct
            | Op::StreamDistinct
            | Op::Aggregate
            | Op::StreamAggregate
            | Op::ChainAggregate
            | Op::AggregateLinearPostprocess
            | Op::RowNumber
            | Op::IndexedTopK
            | Op::Waterline
            | Op::Window
            | Op::Apply
    )
}

/// One scheduled CSE instance can be invoked repeatedly by its enclosing optimizer.
/// Java's constant finder remembers the producers whose successors it has visited.
#[derive(Clone, Default)]
pub struct CseState {
    follow_aliases: bool,
    preserve_source_filters: bool,
    seen_constants: BTreeSet<NodeId>,
}

impl CseState {
    /// Resume one placement using the live constants its visitor has already seen.
    pub fn with_seen_constants(seen: impl IntoIterator<Item = NodeId>) -> Self {
        Self {
            seen_constants: seen.into_iter().collect(),
            ..Self::default()
        }
    }

    /// Shuffle identities distinguish separate Flatmap shuffles with identical indexes.
    pub fn run(
        &mut self,
        circuit: Circuit,
        next: &mut u64,
        shuffles: &BTreeMap<NodeId, u64>,
    ) -> Result<Circuit, Error> {
        let mut state = self.clone();
        let mut counter = *next;
        let mut edit = CircuitEditor::new(circuit);
        loop {
            let _span = feldera_sql_ir::timing::span("cse.round");
            let (rewrite, changed) =
                edit.finish_projection_round(|graph| state.discover(graph, shuffles))?;
            if !changed {
                *self = state;
                *next = counter;
                return Ok(rewrite.circuit);
            }
            edit = crate::rebuild::edit_input_closures(rewrite, &mut counter)?;
        }
    }

    /// Report the substitutions after each successful round of reconstruction.
    pub fn run_observing(
        &mut self,
        circuit: Circuit,
        next: &mut u64,
        shuffles: &BTreeMap<NodeId, u64>,
        observe: impl FnMut(&BTreeMap<NodeId, NodeId>),
    ) -> Result<Circuit, Error> {
        let mut state = self.clone();
        let mut counter = *next;
        let result = state.eliminate(circuit, Some(&mut counter), shuffles, observe)?;
        *next = counter;
        *self = state;
        Ok(result)
    }

    /// Decide the substitutions before any input is rewired. The live JVM
    /// applies them with its own constructors, then presents the next graph.
    pub fn aliases(
        &self,
        circuit: &Circuit,
        shuffles: &BTreeMap<NodeId, u64>,
    ) -> Result<BTreeMap<NodeId, NodeId>, Error> {
        self.checked_aliases(circuit, shuffles)
            .map_err(|error| match error {
                KeyComparisonError::Diagnostic(diagnostic) => Error::new(diagnostic.to_string()),
                KeyComparisonError::InvalidIr(error) => error,
            })
    }

    /// Preserve the first failed expression comparison for the live compiler's diagnostics.
    pub fn checked_aliases(
        &self,
        circuit: &Circuit,
        shuffles: &BTreeMap<NodeId, u64>,
    ) -> Result<BTreeMap<NodeId, NodeId>, KeyComparisonError> {
        let mut terms = Terms::with_shuffles(shuffles);
        let mut aliases = BTreeMap::new();
        aliases_in_body(circuit, circuit.root(), &mut terms, &mut aliases, self)?;

        for id in circuit.operator_order(BodyOrder::Preorder)? {
            let node = circuit.node(id).expect("validated body member");
            if node.operator_kind() == Some(Op::Nested) {
                aliases_in_body(circuit, node, &mut terms, &mut aliases, self)?;
            }
        }
        Ok(aliases)
    }

    fn discover(
        &mut self,
        circuit: &Circuit,
        shuffles: &BTreeMap<NodeId, u64>,
    ) -> Result<BTreeMap<NodeId, NodeId>, Error> {
        let aliases = self.aliases(circuit, shuffles)?;
        let order = circuit.operator_order(BodyOrder::Preorder)?;
        self.seen_constants.extend(order.into_iter().filter(|id| {
            matches!(
                circuit.node(*id).and_then(Node::operator_kind),
                Some(Op::Constant | Op::IncrementalConstant)
            )
        }));
        Ok(aliases)
    }

    fn eliminate(
        &mut self,
        mut circuit: Circuit,
        mut next: Option<&mut u64>,
        shuffles: &BTreeMap<NodeId, u64>,
        mut observe: impl FnMut(&BTreeMap<NodeId, NodeId>),
    ) -> Result<Circuit, Error> {
        loop {
            let _span = feldera_sql_ir::timing::span("cse.round");
            let aliases = self.discover(&circuit, shuffles)?;
            if aliases.is_empty() {
                return Ok(circuit);
            }
            let rewrite = circuit.coalesce_with_rewrites(&aliases)?;
            observe(&aliases);
            circuit = match next.as_deref_mut() {
                Some(counter) => crate::rebuild::rebuild_input_closures(rewrite, counter)?,
                None => rewrite.circuit,
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn operator(kind: Op, id: u64, inputs: &[u64]) -> Value {
        let inputs: Vec<_> = inputs
            .iter()
            .map(|n| json!({"operator":{"node":n}, "outputNumber":0}))
            .collect();
        json!({"class":kind.wire_name(),"id":id,"inputs":inputs,"annotations":[]})
    }

    fn keep_siblings(kind: Op, inputs: &[u64], field: &str, values: [Value; 2]) {
        let mut ops = vec![
            operator(Op::SourceMultiset, 1, &[]),
            operator(Op::Waterline, 2, &[1]),
        ];
        for (id, value) in [3, 4].into_iter().zip(values) {
            let mut op = operator(kind, id, inputs);
            op[field] = value;
            ops.push(op);
        }
        let graph = json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":ops});
        let result = common_subexpressions(Circuit::from_json(graph).unwrap()).unwrap();
        assert_eq!(result.operators().count(), 4, "{kind:?}.{field}");
    }

    #[test]
    fn transitive_aliases_keep_the_first_producer_and_constant_visit_order() -> Result<(), Error> {
        let graph = Circuit::from_json(json!({
            "class":"DBSPCircuit", "id":0, "declarations":[], "allOperators":[
                operator(Op::SourceMultiset, 1, &[]),
                operator(Op::MapIndex, 2, &[1]),
                operator(Op::MapIndex, 3, &[1]),
                operator(Op::Map, 4, &[3]),
                operator(Op::Map, 5, &[2]),
                operator(Op::Constant, 6, &[]),
                operator(Op::Constant, 7, &[]),
                operator(Op::Map, 8, &[6]),
                operator(Op::Map, 9, &[7]),
                operator(Op::Sum, 10, &[4, 5, 8, 9])
            ]
        }))?;
        let mut reference_next = 11;
        let reference =
            CseState::default().run(graph.clone(), &mut reference_next, &BTreeMap::new())?;
        let mut next = 11;
        let batched = share_for_emission(graph, &mut next)?;
        assert_eq!(next, reference_next);
        assert_eq!(batched.to_json(), reference.to_json());
        let sum = batched.node(NodeId::Outer(10)).unwrap();
        assert_eq!(
            sum.inputs().map(|p| p.operator).collect::<Vec<_>>(),
            [4, 4, 8, 9].map(NodeId::Outer)
        );
        Ok(())
    }

    #[test]
    fn projection_ids_and_names_match_observed_rounds() -> Result<(), Error> {
        let mut source = operator(Op::SourceMultiset, 1, &[]);
        source["outputType"] = json!({"class":"DBSPTypeZSet","id":10,"elementType":{
            "class":"DBSPTypeInteger","id":11,"width":32,"signed":true,"mayBeNull":false
        }});
        let mut operators = vec![source];
        for (kind, id, inputs) in [
            (Op::Map, 2, vec![1]),
            (Op::Map, 3, vec![1]),
            (Op::Map, 4, vec![2]),
            (Op::Map, 5, vec![3]),
            (Op::Noop, 6, vec![5]),
            (Op::Sum, 7, vec![4, 6]),
        ] {
            let mut op = operator(kind, id, &inputs);
            op["outputType"] = json!({"node":10});
            operators.push(op);
        }
        let graph = Circuit::from_json(json!({
            "class":"DBSPCircuit","id":0,"declarations":[],"allOperators":operators
        }))?;
        let mut rounds = Vec::new();
        let mut reference_next = 80;
        let reference = CseState::default().run_observing(
            graph.clone(),
            &mut reference_next,
            &BTreeMap::new(),
            |aliases| rounds.push(aliases.clone()),
        )?;
        assert_eq!(
            rounds,
            [(3, 2), (5, 4)].map(|(a, b)| BTreeMap::from([(NodeId::Outer(a), NodeId::Outer(b))]))
        );
        assert_eq!(reference_next, 82);

        let mut next = 80;
        let result = CseState::default().run(graph, &mut next, &BTreeMap::new())?;
        assert_eq!(next, reference_next);
        assert_eq!(result.to_json(), reference.to_json());
        Ok(())
    }

    #[test]
    fn multiway_joins_keep_the_reference_representatives() -> Result<(), Error> {
        let graph = Circuit::from_json(json!({
            "class":"DBSPCircuit", "id":0, "declarations":[], "allOperators":[
                operator(Op::SourceMultiset, 1, &[]),
                operator(Op::SourceMultiset, 2, &[]),
                operator(Op::SourceMultiset, 3, &[]),
                operator(Op::MapIndex, 4, &[1]), operator(Op::MapIndex, 5, &[1]),
                operator(Op::StarJoinIndex, 6, &[4, 2, 3]),
                operator(Op::StarJoinIndex, 7, &[5, 2, 3]),
                operator(Op::JoinFilterMap, 8, &[7, 3]),
                operator(Op::JoinFilterMap, 9, &[6, 3]),
                operator(Op::Sum, 10, &[8, 9])
            ]
        }))?;
        let reference = common_subexpressions_with_names(graph.clone(), &mut 11)?;
        let batched = share_for_emission(graph, &mut 11)?;
        assert_eq!(batched.to_json(), reference.to_json());
        assert_eq!(batched.operators().count(), 7);
        Ok(())
    }

    #[test]
    fn an_independent_operator_does_not_delay_sharing_a_fused_index_chain() -> Result<(), Error> {
        let graph = Circuit::from_json(json!({
            "class":"DBSPCircuit", "id":0, "declarations":[], "allOperators":[
                operator(Op::SourceMultiset, 1, &[]),
                operator(Op::FlatMapIndex, 2, &[1]), operator(Op::FlatMapIndex, 3, &[1]),
                operator(Op::Map, 4, &[3]), operator(Op::Map, 5, &[2]),
                operator(Op::MapIndex, 6, &[5]), operator(Op::MapIndex, 7, &[4]),
                operator(Op::Sum, 8, &[6, 7]),
                operator(Op::Hop, 9, &[1])
            ]
        }))?;
        let reference = common_subexpressions_with_names(graph.clone(), &mut 9)?;
        let mut rounds = Vec::new();
        let shared = emission_state(&graph, false)?.run_observing(
            graph,
            &mut 9,
            &BTreeMap::new(),
            |aliases| {
                rounds.push(aliases.len());
            },
        )?;
        assert_eq!(rounds, [3]);
        assert_eq!(shared.to_json(), reference.to_json());
        let inputs: Vec<_> = shared.node(NodeId::Outer(8)).unwrap().inputs().collect();
        assert_eq!(inputs[0], inputs[1]);
        Ok(())
    }

    #[test]
    fn rolling_aggregates_compare_their_aggregate_lists() {
        let lists = [3, 4].map(|id| json!({
            "class":"DBSPAggregateList", "id":id, "rowVar":{
                "class":"DBSPVariablePath", "id":id + 2, "variable":"row"
            }, "aggregates":[{
                "class":"MinMaxAggregate", "id":id + 4, "operation":if id == 3 { "Min" } else { "Max" }
            }]
        }));
        keep_siblings(
            Op::PartitionedRollingAggregate,
            &[1],
            "aggregate",
            lists.clone(),
        );
        keep_siblings(
            Op::PartitionedRollingAggregateWithWaterline,
            &[1, 2],
            "aggregateList",
            lists,
        );
    }

    #[test]
    fn asof_joins_compare_the_inherited_balance_flag() {
        keep_siblings(
            Op::AsofJoin,
            &[1, 1],
            "balanced",
            [json!(false), json!(true)],
        );
    }

    #[test]
    fn payload_fields_exist_in_serialized_operators() {
        fn check(circuit: &Circuit, node: &Node, expected: &[&str]) {
            let kind = node.operator_kind().unwrap();
            let payload = payload(circuit, node, &mut Terms::default());
            let names: BTreeSet<_> = payload.0.iter().map(|(name, _)| *name).collect();
            for field in payload_fields(kind) {
                assert!(names.contains(field), "{kind:?} has no {field} field");
            }
            for field in expected {
                assert!(names.contains(field), "{kind:?} payload omits {field}");
            }
        }

        let mut checked = std::collections::HashSet::new();
        for (fixture, key, examples) in [
            (
                include_str!("../../sql-difftest/tests/fixtures/limiter_window.json"),
                "delta",
                &[
                    (Op::IncrementalConstant, &["function", "outputType"][..]),
                    (Op::Waterline, &["function", "init", "extractTs"]),
                    (
                        Op::Window,
                        &["lowerInclusive", "upperInclusive", "lowerUnbounded"],
                    ),
                ][..],
            ),
            (
                include_str!("../../sql-difftest/tests/fixtures/combine_aggregates.json"),
                "2/observation",
                &[
                    (Op::Constant, &["function", "outputType"][..]),
                    (Op::StreamJoinIndex, &["balanced"]),
                ],
            ),
        ] {
            let mut fixture: Value = serde_json::from_str(fixture).unwrap();
            let circuit = Circuit::from_json(fixture[key]["after"].take()).unwrap();
            for (kind, fields) in examples {
                let (_, node) = circuit
                    .operators()
                    .find(|(_, n)| n.operator_kind() == Some(*kind))
                    .unwrap();
                checked.insert(*kind);
                check(&circuit, node, fields);
            }
        }

        // Use projected wire definitions for the kinds absent from the stored fixtures.
        let inner = |class, id| json!({"class":class,"id":id});
        let closure = |id| inner("DBSPClosureExpression", id);
        let cmp = inner("DBSPFieldComparatorExpression", 10);
        let list = inner("DBSPAggregateList", 11);
        let lower = inner("DBSPWindowBoundExpression", 12);
        let upper = inner("DBSPWindowBoundExpression", 13);
        let examples: &[(&[Op], Value)] = &[
            (
                &[Op::Aggregate, Op::StreamAggregate],
                json!({"aggregate":list}),
            ),
            (&[Op::PrimitiveAggregate], json!({"function":closure(1)})),
            (
                &[Op::AggregateLinearPostprocess],
                json!({"postProcess":closure(1)}),
            ),
            (
                &[Op::AggregateLinearPostprocessRetainKeys],
                json!({"postProcess":closure(1),"retainKeysFunction":closure(2)}),
            ),
            (
                &[Op::AsofJoin],
                json!({"balanced":false,"isLeft":true,"comparator":cmp,
                                     "leftTimestampIndex":0,"rightTimestampIndex":1}),
            ),
            (
                &[Op::ConcreteAsofJoin],
                json!({"balanced":false,"isLeft":true,"comparator":cmp,
                                             "leftTimestamp":closure(1),"rightTimestamp":closure(2)}),
            ),
            (&[Op::BinaryDistinct], json!({"positive":true})),
            (&[Op::ChainAggregate], json!({"init":closure(1)})),
            (
                &[Op::Chain],
                json!({"kinds":["Filter","Map"],"chain":[closure(1),closure(2)]}),
            ),
            (
                &[Op::ControlledKeyFilter],
                json!({"outputType":inner("DBSPTypeZSet",1),
                                                "error":closure(2),"errorType":inner("DBSPTypeZSet",3)}),
            ),
            (
                &[Op::Hop],
                json!({"timestampIndex":0,"start":inner("DBSPShortIntervalLiteral",1),
                                "interval":inner("DBSPShortIntervalLiteral",2),"size":inner("DBSPShortIntervalLiteral",3)}),
            ),
            (
                &[Op::IndexedTopK],
                json!({"equalityComparator":inner("DBSPEqualityComparatorExpression",1),
                                        "outputProducer":closure(2),"limit":inner("DBSPUSizeLiteral",3),"numbering":"RANK"}),
            ),
            (&[Op::IntegrateTraceRetainKeys], json!({"accumulate":true})),
            (
                &[Op::IntegrateTraceRetainNValues],
                json!({"which":"LastN","n":2}),
            ),
            (
                &[
                    Op::Join,
                    Op::JoinIndex,
                    Op::LeftJoin,
                    Op::LeftJoinIndex,
                    Op::StreamJoin,
                ],
                json!({"balanced":false}),
            ),
            (
                &[Op::JoinFilterMap, Op::LeftJoinFilterMap],
                json!({"balanced":true,"filter":closure(1),"map":closure(2)}),
            ),
            (
                &[Op::StarJoinFilterMap],
                json!({"filter":closure(1),"map":closure(2)}),
            ),
            (
                &[Op::Lag],
                json!({"offset":1,"comparator":cmp,"projection":closure(1)}),
            ),
            (
                &[Op::PartitionedRollingAggregate],
                json!({
                    "lower":lower,"upper":upper,"partitioningFunction":closure(1),"aggregate":list
                }),
            ),
            (
                &[Op::PartitionedRollingAggregateWithWaterline],
                json!({
                    "lower":lower,"upper":upper,"partitioningFunction":closure(1),"aggregateList":list
                }),
            ),
            (
                &[Op::Rank],
                json!({"numbering":"RANK","outputProducer":closure(1),
                                 "rankCmpFunc":inner("DBSPAsymmetricFieldComparatorExpression",2),
                                 "projectionFunc":closure(3)}),
            ),
            (&[Op::RowNumber], json!({"outputProducer":closure(1)})),
        ];
        for (kinds, fields) in examples {
            let fields = fields.as_object().unwrap();
            let expected: Vec<_> = fields.keys().map(String::as_str).collect();
            for &kind in *kinds {
                let mut op = operator(kind, 1, &[]);
                op.as_object_mut().unwrap().extend(fields.clone());
                let circuit = Circuit::from_json(json!({
                    "class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[op]
                }))
                .unwrap();
                check(&circuit, circuit.node(NodeId::Outer(1)).unwrap(), &expected);
                checked.insert(kind);
            }
        }
        for &kind in Op::ALL {
            assert!(
                payload_fields(kind).is_empty() || checked.contains(&kind),
                "missing {kind:?} fixture"
            );
        }
    }

    #[test]
    fn constant_aliases_follow_weighted_rows_in_any_order() -> Result<(), KeyComparisonError> {
        let graph = Circuit::from_json(json!({
            "class":"DBSPCircuit", "id":0, "declarations":[], "allOperators":[]
        }))?;
        let (graph, types) = graph.with_inner_roots([json!({
            "class":"DBSPTypeInteger", "id":1, "width":32, "signed":true, "code":"INT32", "mayBeNull":false
        })])?;
        let mut edit = CircuitEditor::new(graph);
        let int = edit.type_id(types[0])?;
        let site = edit.circuit().root_id();
        let mut ops = Vec::new();
        for rows in [[(1, 2), (2, 1)], [(2, 2), (1, 1)], [(2, 1), (1, 2)]] {
            let mut entries = Vec::new();
            for (value, weight) in rows {
                let value = edit.make_expr(
                    site,
                    ExpressionKind::I32Literal,
                    int,
                    [("value", Field::Data(value.to_string().into()))],
                )?;
                entries.push((value, weight));
            }
            let set = feldera_sql_expr::constant_rows::multiset(&mut edit, int, entries)?;
            let ty = edit.expression_type(set)?;
            ops.push(edit.append_operator(
                site,
                site,
                Op::Constant,
                &[],
                [
                    ("function", Field::Reference(set.into())),
                    ("outputType", Field::Reference(ty.into())),
                ],
            )?);
        }
        let aliases = CseState::default().aliases(&edit.finish()?, &BTreeMap::new())?;
        assert_eq!(aliases, BTreeMap::from([(ops[2], ops[0])]));
        Ok(())
    }

    #[test]
    fn repeated_instance_remembers_which_constant_successors_it_visited() {
        let graph = json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
            operator(Op::Constant, 1, &[]),
            operator(Op::Constant, 2, &[]),
            operator(Op::MapIndex, 3, &[1]),
            operator(Op::MapIndex, 4, &[2]),
        ]});
        let mut state = CseState::default();
        let mut next = 0;
        let shuffles = BTreeMap::new();
        let first = state
            .run(Circuit::from_json(graph).unwrap(), &mut next, &shuffles)
            .unwrap();
        assert_eq!(first.operators().count(), 3);
        let again = state.run(first, &mut next, &shuffles).unwrap();
        assert_eq!(again.operators().count(), 3);
        let fresh = CseState::default()
            .run(again, &mut next, &shuffles)
            .unwrap();
        assert_eq!(fresh.operators().count(), 2);
    }

    #[test]
    fn collectors_must_match_data_slot_and_control_before_merging() {
        let input = |bound| {
            let ops = vec![
                operator(Op::SourceMultiset, 1, &[]),
                operator(Op::SourceMultiset, 2, &[]),
                operator(Op::SourceMultiset, 3, &[]),
                operator(Op::Distinct, 4, &[1]),
                operator(Op::Distinct, 5, &[1]),
                operator(Op::IntegrateTraceRetainKeys, 6, &[4, 2]),
                operator(Op::IntegrateTraceRetainKeys, 7, &[5, bound]),
                operator(Op::Sum, 8, &[4, 5]),
            ];
            json!({"class":"DBSPCircuit","id":0,"allOperators":ops,"declarations":[]})
        };
        let projected = Circuit::from_json(input(3)).unwrap();
        assert_eq!(
            cse_payloads(&projected).unwrap(),
            [4, 5, 6, 7].map(NodeId::Outer).into()
        );
        let different = input(3);
        assert_eq!(
            common_subexpressions(Circuit::from_json(different.clone()).unwrap())
                .unwrap()
                .to_json(),
            different
        );
        let same = common_subexpressions(Circuit::from_json(input(2)).unwrap()).unwrap();
        assert_eq!(same.operators().count(), 6);
        let inputs: Vec<_> = same
            .node(NodeId::Outer(8))
            .unwrap()
            .inputs()
            .map(|p| p.operator)
            .collect();
        assert_eq!(inputs, [NodeId::Outer(4); 2]);
    }
}
