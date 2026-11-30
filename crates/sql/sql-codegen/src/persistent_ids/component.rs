//! Merkle rounds for recursive circuits. A declaration's input is the previous
//! iteration's output, so its final ID depends on a first pass over the body.
use super::{digest, Encoder, Hashes};
use feldera_sql_ir::{BodyOrder, Error, NodeId, OperatorKind as Op, OutputPort};
use feldera_sql_opt::Multiplicities;
use std::collections::{HashMap, HashSet};
use std::fmt::Write;

/// Matches the recursive checkpoint format in MerkleOuter.java.
const RECURSIVE_STATE_VERSION: &str = "recursive-state-v2";

pub(super) struct Site<'a> {
    pub depth: usize,
    pub feedback: Option<OutputPort>,
    pub prefix: Option<&'a str>,
    pub version: &'static str,
    pub withhold_global: bool,
}

struct Round<'a> {
    facts: &'a Multiplicities,
    retained: HashSet<NodeId>,
    exports: HashSet<NodeId>,
    compact_numbers: HashMap<NodeId, usize>,
    prefixes: HashMap<NodeId, Option<String>>,
    hashes: HashMap<NodeId, Hashes>,
}

pub(super) fn stream_hashes(
    encoder: &mut Encoder<'_>,
    facts: &Multiplicities,
) -> Result<HashMap<NodeId, Hashes>, Error> {
    let graph = encoder.edit.circuit();
    let root = graph.root_id();
    let mut round = Round {
        facts,
        retained: HashSet::new(),
        exports: HashSet::new(),
        compact_numbers: HashMap::new(),
        prefixes: HashMap::new(),
        hashes: HashMap::new(),
    };
    let mut imports = Vec::new();
    let recursive = graph
        .operators()
        .any(|(_, op)| op.operator_kind() == Some(Op::Nested));
    let operators = graph.root().edges("allOperators")?;
    let preorder = recursive
        .then(|| graph.operator_order(BodyOrder::Preorder))
        .transpose()?;
    for (number, &id) in preorder.as_deref().unwrap_or(&operators).iter().enumerate() {
        if let Some(slot) = round.compact_numbers.get_mut(&id) {
            *slot = number;
        }
        let op = encoder.edit.node(id)?;
        match op.operator_kind() {
            Some(Op::Nested) => {
                round.exports.extend(
                    op.array_fields("internalOutputs")?
                        .iter()
                        .filter_map(OutputPort::from_field)
                        .map(|p| p.operator),
                );
                for child in op.edges("allOperators")? {
                    round.compact_numbers.insert(child, 0);
                    if encoder.edit.node(child)?.operator_kind() == Some(Op::Delta) {
                        imports.push((child, id));
                    }
                }
            }
            Some(
                Op::IntegrateTraceRetainKeys
                | Op::IntegrateTraceRetainValues
                | Op::IntegrateTraceRetainNValues,
            ) => {
                if let Some(port) = op.inputs().next() {
                    round.retained.insert(port.operator);
                }
            }
            _ => {}
        }
    }
    round.visit(encoder, root, &operators, 2)?;
    // Imported streams distinguish the recursive component in which they accumulate state.
    if !imports.is_empty() {
        for (delta, parent) in imports {
            round
                .prefixes
                .insert(delta, round.hashes[&parent].global.clone());
        }
        round.hashes.clear();
        round.visit(encoder, root, &operators, 2)?;
    }
    Ok(round.hashes)
}

impl Round<'_> {
    fn visit(
        &mut self,
        encoder: &mut Encoder<'_>,
        body: NodeId,
        operators: &[NodeId],
        depth: usize,
    ) -> Result<(), Error> {
        for &id in operators {
            let op = encoder.edit.node(id)?;
            let value = if op.operator_kind() == Some(Op::Nested) {
                self.component(encoder, id, depth + 2)?
            } else {
                let feedback = if op.operator_kind() == Some(Op::ViewDeclaration) {
                    encoder.edit.circuit().declaration_feedback(body, op)?
                } else {
                    None
                };
                let prefix = self.prefixes.get(&id);
                let site = Site {
                    depth,
                    feedback,
                    prefix: prefix.and_then(Option::as_deref),
                    version: self.version(id),
                    withhold_global: self.retained.contains(&id)
                        || prefix.is_some_and(Option::is_none),
                };
                encoder.operator(
                    op,
                    self.facts[&OutputPort {
                        operator: id,
                        number: 0,
                    }],
                    &self.hashes,
                    &site,
                )?
            };
            self.hashes.insert(id, value);
        }
        Ok(())
    }

    fn version(&self, id: NodeId) -> &'static str {
        if self.exports.contains(&id) {
            RECURSIVE_STATE_VERSION
        } else {
            ""
        }
    }

    fn component(
        &mut self,
        encoder: &mut Encoder<'_>,
        id: NodeId,
        depth: usize,
    ) -> Result<Hashes, Error> {
        let operators = encoder.edit.node(id)?.edges("allOperators")?;
        for child in &operators {
            self.hashes.remove(child);
        }
        self.visit(encoder, id, &operators, depth)?;
        let global = self.component_digest(&operators, id, true);
        // Keep first-pass feedback hashes visible as each declaration is revisited.
        self.visit(encoder, id, &operators, depth)?;
        let local = self.component_digest(&operators, id, false);
        Ok(Hashes { global, local })
    }

    fn component_digest(&self, operators: &[NodeId], id: NodeId, global: bool) -> Option<String> {
        let mut text = String::new();
        for child in operators {
            let hashes = self.hashes.get(child)?;
            let stream = hashes.global.as_deref()?;
            if global {
                writeln!(text, "{stream}({stream});").unwrap();
            } else {
                let code = hashes.local.as_deref()?;
                let number = self.compact_numbers[child];
                writeln!(text, "s{number} = {code}({stream});").unwrap();
            }
        }
        if global {
            text.push_str(self.version(id));
        }
        Some(digest(&text))
    }
}
