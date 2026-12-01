//! Assign provenance numbers in wire order, then rewrite changed JSON in parallel.

use super::Writer;
use crate::{parallel, Error, Field, NodeId};
use serde_json::{json, Value};
use std::collections::HashMap;

const BATCH: usize = 128;

#[derive(Default)]
// A batch constrains the count of definitions that precede it.
struct Sequence {
    start: Option<u64>,
    count: u64,
    minimum_start: u64,
}

impl Sequence {
    fn observe(&mut self, wire: &Value) -> bool {
        if let Some(id) = wire["id"].as_u64() {
            let Some(start) = id.checked_sub(self.count) else {
                return false;
            };
            self.count += 1;
            *self.start.get_or_insert(start) == start
        } else if let Some(after) = wire["ref"].as_u64().and_then(|id| id.checked_add(1)) {
            self.minimum_start = self.minimum_start.max(after.saturating_sub(self.count));
            wire.as_object().is_some_and(|o| o.len() == 1)
        } else {
            false
        }
    }

    fn follows(&self, next: &mut u64) -> bool {
        if self.minimum_start > *next || self.start.is_some_and(|start| start != *next) {
            return false;
        }
        *next += self.count;
        true
    }
}

#[derive(Default)]
struct SequencePair {
    origins: Sequence,
    relations: Sequence,
}

impl SequencePair {
    fn observe(&mut self, wire: &Value) -> bool {
        self.origins.observe(wire)
            && (wire["id"].as_u64().is_none()
                || (wire
                    .get("relation")
                    .is_none_or(|r| self.relations.observe(r))
                    && wire["children"]
                        .as_array()
                        .is_none_or(|items| items.iter().all(|r| self.observe(r)))))
    }
}

struct Event<'a> {
    wire: &'a Value,
    id: Option<u64>,
    definition: bool,
    relation: bool,
    single_ref: bool,
    subtree_len: usize,
}

fn scan<'a>(events: &mut Vec<Event<'a>>, wire: &'a Value, relation: bool) {
    let start = events.len();
    let definition = wire["id"].as_u64();
    events.push(Event {
        wire,
        id: definition.or_else(|| wire["ref"].as_u64()),
        definition: definition.is_some(),
        relation,
        single_ref: wire.as_object().is_some_and(|o| o.len() == 1),
        subtree_len: 1,
    });
    if definition.is_some() && !relation {
        if let Some(child) = wire.get("relation") {
            scan(events, child, true);
        }
        if let Some(children) = wire["children"].as_array() {
            for child in children {
                scan(events, child, false);
            }
        }
        events[start].subtree_len = events.len() - start;
    }
}

#[derive(Clone, Copy)]
struct Identity {
    definition: usize,
    ordinal: Option<usize>,
}

#[derive(Default)]
struct Namespace {
    dense: Vec<Option<Identity>>,
    sparse: HashMap<u64, Identity>,
    count: usize,
}

impl Namespace {
    fn define(&mut self, id: u64, pos: usize, limit: usize) -> bool {
        let identity = Identity {
            definition: pos,
            ordinal: None,
        };
        if id < limit as u64 {
            let i = id as usize;
            if self.dense.len() <= i {
                self.dense.resize(i + 1, None);
            }
            self.dense[i].replace(identity).is_none()
        } else {
            self.sparse.insert(id, identity).is_none()
        }
    }

    fn get_mut(&mut self, id: u64) -> Option<&mut Identity> {
        if let Some(entry) = usize::try_from(id).ok().and_then(|i| self.dense.get_mut(i)) {
            entry.as_mut()
        } else {
            self.sparse.get_mut(&id)
        }
    }
}

#[derive(Clone, Copy)]
enum Edit {
    Reference(usize),
    Definition { source: usize, ordinal: usize },
}

struct Layout<'a> {
    events: Vec<Event<'a>>,
    spaces: [Namespace; 2],
    edits: Vec<Option<Edit>>,
}

impl Layout<'_> {
    fn assign(&mut self, pos: usize) -> Result<bool, Error> {
        let event = &self.events[pos];
        let id = event
            .id
            .ok_or_else(|| Error::new("missing provenance identity"))?;
        let space = &mut self.spaces[usize::from(event.relation)];
        let next = space.count;
        let entry = space
            .get_mut(id)
            .ok_or_else(|| Error::new(format!("undefined provenance identity {id}")))?;
        if let Some(ordinal) = entry.ordinal {
            if !event.definition && event.single_ref && id == ordinal as u64 {
                return Ok(false);
            }
            self.edits[pos] = Some(Edit::Reference(ordinal));
            return Ok(true);
        }
        entry.ordinal = Some(next);
        let definition = entry.definition;
        space.count += 1;
        // Follow the original children even when their definition has moved.
        let mut changed = pos != definition || id != next as u64;
        let end = definition + self.events[definition].subtree_len;
        let mut child = definition + 1;
        while child < end {
            changed |= self.assign(child)?;
            child += self.events[child].subtree_len;
        }
        if changed {
            self.edits[pos] = Some(Edit::Definition {
                source: definition,
                ordinal: next,
            });
        }
        Ok(changed)
    }

    fn rewrite(&self, pos: usize) -> Value {
        let mut root = Value::Null;
        let mut pending = vec![(pos, &mut root)];
        while let Some((pos, target)) = pending.pop() {
            let Some(edit) = self.edits[pos] else {
                continue;
            };
            let (source, ordinal) = match edit {
                Edit::Reference(ordinal) => {
                    *target = json!({"ref": ordinal});
                    continue;
                }
                Edit::Definition { source, ordinal } => (source, ordinal),
            };
            let event = &self.events[source];
            *target = event.wire.clone();
            target["id"] = ordinal.into();
            if event.subtree_len > 1 {
                let first_child = source + 1 + usize::from(event.wire.get("relation").is_some());
                for (name, value) in target.as_object_mut().expect("provenance definition") {
                    match name.as_str() {
                        "relation" => pending.push((source + 1, value)),
                        "children" => {
                            let mut child = first_child;
                            for item in value.as_array_mut().into_iter().flatten() {
                                pending.push((child, item));
                                child += self.events[child].subtree_len;
                            }
                        }
                        _ => (),
                    }
                }
            }
        }
        root
    }
}

impl Writer<'_> {
    pub(super) fn canonical_origins(&self) -> bool {
        let summaries = parallel::map_batches(
            self.origins.len(),
            BATCH,
            self.threads,
            || (),
            |_, range| {
                let mut summary = SequencePair::default();
                self.origins[range]
                    .iter()
                    .all(|(_, _, wire)| summary.observe(wire))
                    .then_some(summary)
            },
        );
        let mut origins = 0;
        let mut relations = 0;
        summaries.into_iter().all(|s| {
            s.is_some_and(|s| {
                s.origins.follows(&mut origins) && s.relations.follows(&mut relations)
            })
        })
    }

    pub(super) fn place_origins(&mut self) -> Result<(), Error> {
        // Include discarded definitions in arena order for duplicate checks.
        let roots: Vec<_> = self
            .circuit
            .nodes
            .range(..=NodeId::Outer(u64::MAX))
            .filter_map(|(&id, node)| Some((id, node.data("provenance")?)))
            .collect();
        let batches = parallel::map_batches(
            roots.len(),
            BATCH,
            self.threads,
            || (),
            |_, range| {
                let mut events = Vec::new();
                for &(_, wire) in &roots[range] {
                    scan(&mut events, wire, false);
                }
                events
            },
        );
        let events: Vec<_> = batches.into_iter().flatten().collect();
        let mut spaces: [Namespace; 2] = Default::default();
        for (pos, event) in events.iter().enumerate() {
            if event.definition {
                let id = event.id.expect("definition id");
                if !spaces[usize::from(event.relation)].define(id, pos, events.len()) {
                    let kind = if event.relation { "relation" } else { "origin" };
                    return Err(Error::new(format!("duplicate {kind} {id}")));
                }
            }
        }
        let mut pos = 0;
        let starts: HashMap<_, _> = roots
            .iter()
            .map(|&(id, _)| {
                let start = pos;
                pos += events[pos].subtree_len;
                (id, start)
            })
            .collect();
        let mut layout = Layout {
            edits: vec![None; events.len()],
            events,
            spaces,
        };
        let mut changed = Vec::new();
        for &(id, field, _) in &self.origins {
            let pos = starts[&id];
            if layout.assign(pos)? {
                changed.push((id, field, pos));
            }
        }
        let edits = parallel::map_batches(
            changed.len(),
            BATCH,
            self.threads,
            || (),
            |_, range| {
                changed[range]
                    .iter()
                    .map(|&(id, field, pos)| (id, field, Some(Field::Data(layout.rewrite(pos)))))
                    .collect::<Vec<_>>()
            },
        );
        self.changes.extend(edits.into_iter().flatten());
        Ok(())
    }
}
