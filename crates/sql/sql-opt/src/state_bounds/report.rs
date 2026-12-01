//! Attribute state diagnostics to SQL constructs before code-generation passes
//! replace joins and aggregates with lower-level operators.
use super::{detects_streaming, propagate_bounds, unbounded_operators};
use crate::{collection_keys::indexed_keys, consumer_graph::successors};
use feldera_sql_expr::SimplifyWarning;
use feldera_sql_ir::{BodyOrder, Circuit, CircuitEditor, Error, Node, NodeId, OperatorKind as Op};
use std::collections::{BTreeSet, HashMap, VecDeque};

const KIND: &str = "Unbounded state";
const HINT: &str = "Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON\nSee https://docs.feldera.com/sql/streaming#unbounded-state-warnings";

/// Find the closest sink for every operator. Distances come from one reverse
/// breadth-first search per body. Equal distances favor the first successor,
/// as in the reference's forward breadth-first search from each operator.
fn closest_sinks(circuit: &Circuit) -> Result<HashMap<NodeId, NodeId>, Error> {
    let mut result = HashMap::new();
    let bodies = std::iter::once(circuit.root_id()).chain(
        circuit
            .operator_order(BodyOrder::Preorder)?
            .into_iter()
            .filter(|&id| circuit.node(id).and_then(Node::operator_kind) == Some(Op::Nested)),
    );
    for body in bodies {
        let members = circuit
            .node(body)
            .expect("ordered circuit body")
            .edges("allOperators")?;
        let graph = successors(circuit, body)?;
        let mut previous = vec![Vec::new(); members.len()];
        for (i, successors) in graph.iter().enumerate() {
            for &(j, _) in successors {
                previous[j].push(i);
            }
        }
        let mut distances = vec![usize::MAX; members.len()];
        let mut queue = VecDeque::new();
        for (i, &id) in members.iter().enumerate() {
            if circuit.node(id).and_then(Node::operator_kind) == Some(Op::Sink) {
                distances[i] = 0;
                result.insert(id, id);
                queue.push_back(i);
            }
        }
        while let Some(i) = queue.pop_front() {
            if distances[i] > 0 {
                let (j, _) = graph[i]
                    .iter()
                    .find(|&&(j, _)| distances[j] == distances[i] - 1)
                    .expect("visited operator has a shortest path");
                result.insert(members[i], result[&members[*j]]);
            }
            for &j in &previous[i] {
                if distances[j] == usize::MAX {
                    distances[j] = distances[i] + 1;
                    queue.push_back(j);
                }
            }
        }
        if let Some(&outer_sink) = result.get(&body) {
            for id in members {
                result.entry(id).or_insert(outer_sink);
            }
        }
    }
    Ok(result)
}

fn sql_construct(kind: Op, node: &Node) -> Result<String, Error> {
    let name = match kind {
        Op::Join
        | Op::JoinIndex
        | Op::JoinFilterMap
        | Op::LeftJoin
        | Op::LeftJoinFilterMap
        | Op::LeftJoinIndex
        | Op::StreamJoin
        | Op::StreamJoinIndex
        | Op::StarJoin
        | Op::StarJoinIndex
        | Op::StarJoinFilterMap
        | Op::AntiJoin
        | Op::AsofJoin
        | Op::ConcreteAsofJoin
        | Op::StreamAntiJoin => "a JOIN",
        Op::Window => "a temporal filter",
        Op::Positive => "an EXCEPT ALL",
        Op::Distinct | Op::BinaryDistinct | Op::StreamDistinct => "a DISTINCT",
        Op::PartitionedRollingAggregate
        | Op::PartitionedRollingAggregateWithWaterline
        | Op::Rank
        | Op::RowNumber
        | Op::LagWithWaterline
        | Op::Lag => "a window function",
        Op::AggregateLinearPostprocess
        | Op::AggregateLinearPostprocessRetainKeys
        | Op::Aggregate
        | Op::StreamAggregate
        | Op::ChainAggregate
        | Op::PrimitiveAggregate => "an aggregate",
        _ => return Ok(format!("the {} operator", node.operation_name()?)),
    };
    Ok(name.into())
}

pub(crate) fn warnings(circuit: &Circuit) -> Result<Vec<SimplifyWarning>, Error> {
    if !detects_streaming(circuit)? {
        return Ok(Vec::new());
    }
    let edit = CircuitEditor::new(circuit.clone());
    let keys = indexed_keys(&edit)?;
    let bounded = propagate_bounds(circuit, BTreeSet::new(), &keys, "now")?;
    let bounded = propagate_bounds(circuit, bounded, &keys, "now")?;
    let findings = unbounded_operators(circuit, &bounded)?;
    if findings.is_empty() {
        return Ok(Vec::new());
    }
    let origins = circuit.provenance()?;
    let mut sinks = None;
    let mut seen = BTreeSet::new();
    let mut messages = Vec::new();
    for finding in findings {
        let id = NodeId::Outer(finding.operator);
        let node = edit.node(id)?;
        let kind = node.operator_kind().expect("unbounded operator");
        let mut position = circuit.diagnostic_position(id, &origins)?;
        let mut view =
            origins.first_relation(id, |r| r.origin.as_ref().map(|v| (v.name, v.position)));
        if view.is_none() {
            let sinks = match &sinks {
                Some(graph) => graph,
                None => sinks.insert(closest_sinks(circuit)?),
            };
            if let Some(&sink) = sinks.get(&id) {
                view = Some((
                    edit.node(sink)?.relation_name("viewName")?,
                    circuit.diagnostic_position(sink, &origins)?,
                ));
            }
        }
        let mut message = if matches!(
            kind,
            Op::SourceMap | Op::SourceLazyMap | Op::InputMapWithWaterline
        ) {
            format!(
                "The index of table '{}' may grow without bound",
                node.relation_name("tableName")?
            )
        } else {
            let construct = match origins.first_relation(id, |r| r.stateful_sql_name) {
                Some(name) => name.to_owned(),
                None => sql_construct(kind, node)?,
            };
            let location = view
                .map(|(name, _)| format!(" in the code implementing view '{name}'"))
                .unwrap_or_default();
            let mut warning = format!("The state of {construct}{location} may grow without bound");
            if node
                .data("annotations")
                .and_then(|v| v.as_array())
                .is_some_and(|annotations| {
                    annotations
                        .iter()
                        .any(|a| a["class"] == "NullsFirstPreventsGC")
                })
            {
                warning.push_str(", because the first ORDER BY column is nullable and NULL values sort first; with NULLS LAST or a NOT NULL column the state is bounded");
            }
            warning
        };
        if !position.is_valid() {
            position = view.map(|(_, range)| range).unwrap_or_default();
        }
        if !position.is_valid() {
            use std::fmt::Write;
            write!(message, "; {}", node.operation_name()?).expect("writing to a string");
            let inputs: Vec<_> = node.inputs().collect();
            for slot in finding.inputs {
                let producer = edit.node(inputs[slot].operator)?;
                write!(
                    message,
                    ", unbounded input {slot} produced by {}",
                    producer.operation_name()?
                )
                .expect("writing to a string");
            }
        } else if !seen.insert((position, message.clone())) {
            continue;
        }
        messages.push(SimplifyWarning {
            position,
            kind: KIND,
            message,
        });
        if messages.len() == 1 {
            messages.push(SimplifyWarning {
                position: Default::default(),
                kind: KIND,
                message: HINT.into(),
            });
        }
    }
    Ok(messages)
}
