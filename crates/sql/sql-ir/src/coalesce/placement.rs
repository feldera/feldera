//! Check which operators can keep all their current inner definition sites.

use super::{InnerIndex, Writer, INNER_STACK_LIMIT};
use crate::{Field, NodeId, OperatorKind, OutputPort};
use serde_json::Value;

#[derive(Clone, Copy, Default)]
struct Word {
    index: usize,
    defined: u64,
    required: u64,
}

pub(super) struct Placement<'a> {
    words: Vec<Word>,
    count: usize,
    origin: Option<(usize, &'a Value)>,
}

struct Scratch {
    words: Vec<Word>,
    touched: Vec<usize>,
    count: usize,
}

impl Scratch {
    fn new(size: usize) -> Self {
        Self {
            words: vec![Word::default(); size.div_ceil(64)],
            touched: Vec::new(),
            count: 0,
        }
    }

    fn inner(&mut self, index: &InnerIndex, id: u64, definition: bool, depth: usize) -> bool {
        let Ok(id) = usize::try_from(id) else {
            return false;
        };
        let i = id / 64;
        let Some(word) = self.words.get_mut(i) else {
            return false;
        };
        let mask = 1 << (id % 64);
        if word.defined | word.required == 0 {
            self.touched.push(i);
            word.index = i;
        }
        // A reference outside this operator needs an earlier definition.
        if !definition {
            word.required |= mask & !word.defined;
            return true;
        }
        if depth >= usize::from(INNER_STACK_LIMIT) || (word.required | word.defined) & mask != 0 {
            return false;
        }
        word.defined |= mask;
        self.count += 1;
        index.edges(NodeId::Inner(id as u64)).is_some_and(|edges| {
            edges.iter().all(|edge| {
                self.inner(
                    index,
                    edge.number.into(),
                    edge.definition,
                    depth + usize::from(edge.depth),
                )
            })
        })
    }

    fn field(&mut self, writer: &Writer, index: &InnerIndex, field: &Field, depth: usize) -> bool {
        if crate::wire::check_depth(depth).is_err() {
            return false;
        }
        match field {
            Field::Definition(NodeId::Inner(n)) => self.inner(index, *n, true, depth),
            Field::Reference(NodeId::Inner(n)) => self.inner(index, *n, false, depth),
            Field::Reference(id) => !writer.aliases.contains_key(id),
            Field::Definition(_) => false,
            Field::Data(data) => !data.is_array() && !data.is_object(),
            Field::Array(items) => items
                .iter()
                .all(|f| self.field(writer, index, f, depth + 1)),
            Field::Object(fields) => {
                OutputPort::from_field(field).is_none_or(|p| writer.forwarded_number(p).is_none())
                    && fields
                        .values()
                        .all(|f| self.field(writer, index, f, depth + 1))
            }
        }
    }

    fn operator<'a>(
        &mut self,
        writer: &Writer<'a>,
        index: &InnerIndex,
        id: NodeId,
        depth: usize,
    ) -> Option<Placement<'a>> {
        let node = writer.circuit.node(id)?;
        if writer.aliases.contains_key(&id)
            || node.operator_kind()? == OperatorKind::Nested
            || crate::wire::check_depth(depth).is_err()
        {
            return None;
        }
        if let (Some(ty), Some(output)) =
            (writer.inherited_types.get(&id), node.field("outputType"))
        {
            if !matches!(ty, NodeId::Inner(_)) || output.node_id() != Some(*ty) {
                return None;
            }
        }
        let mut origin = None;
        let unchanged = node
            .fields()
            .enumerate()
            .all(|(i, (name, field))| match (name, field) {
                ("annotations", _) => true,
                ("provenance", Field::Data(value)) => {
                    origin = Some((i, value));
                    true
                }
                ("allOperators", _) => false,
                _ => self.field(writer, index, field, depth + 1),
            });
        let mut words = if unchanged {
            Vec::with_capacity(self.touched.len())
        } else {
            Vec::new()
        };
        for i in self.touched.drain(..) {
            let word = std::mem::take(&mut self.words[i]);
            if unchanged {
                words.push(word);
            }
        }
        let count = std::mem::take(&mut self.count);
        unchanged.then_some(Placement {
            words,
            count,
            origin,
        })
    }
}

impl<'a> Writer<'a> {
    pub(super) fn placements(&self, body: &[Field], depth: usize) -> Vec<Option<Placement<'a>>> {
        let Some(index) = self.inner_nodes else {
            return Vec::new();
        };
        if self.threads == 1 || body.len() < 128 {
            return Vec::new();
        }
        const BATCH: usize = 48;
        crate::parallel::map_batches(
            body.len(),
            BATCH,
            self.threads,
            || Scratch::new(index.len),
            |scratch, range| {
                body[range]
                    .iter()
                    .map(|op| scratch.operator(self, index, op.node_id()?, depth))
                    .collect::<Vec<_>>()
            },
        )
        .into_iter()
        .flatten()
        .collect()
    }

    pub(super) fn keep_placement(&mut self, id: NodeId, plan: &Placement<'a>) -> bool {
        if self.emitted.contains(id)
            || !self
                .emitted
                .inner
                .as_mut()
                .is_some_and(|bits| bits.place(&plan.words))
        {
            return false;
        }
        self.emitted.insert(id);
        self.emitted.count += plan.count;
        self.outer_count += 1;
        if let Some((index, origin)) = plan.origin {
            self.origins.push((id, index, origin));
        }
        true
    }
}

impl crate::wire::IdBitmap {
    fn place(&mut self, words: &[Word]) -> bool {
        // Check the whole plan before changing any definition sites.
        if !words.iter().all(|w| {
            self.word(w.index)
                .is_some_and(|v| v & (w.defined | w.required) == w.required)
        }) {
            return false;
        }
        for w in words {
            *self.word_mut(w.index).expect("checked placement word") |= w.defined;
        }
        true
    }
}
