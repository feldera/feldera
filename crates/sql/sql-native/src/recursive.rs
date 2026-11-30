//! Wire a recursive relation's feedback stream and its imports into a DBSP fixed point.
use crate::node;
use anyhow::{bail, ensure, Context, Result};
use feldera_sql_ir::{Circuit, Field, Node, NodeId, OperatorKind as Op, OutputPort};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Serialize, Deserialize)]
pub struct Recursion {
    pub(crate) steps: Vec<Step>,
    pub(crate) output: usize,
    // Older libraries predate named streams. Indexes correspond to the steps above.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) persistent_ids: Vec<Option<String>>,
}

#[cfg(feature = "dbsp-runtime")]
impl Recursion {
    pub(crate) fn stream_id(&self, step: usize) -> Option<&str> {
        self.persistent_ids.get(step)?.as_deref()
    }
}
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Step {
    Feedback,
    Delta(usize),
    Alias(usize),
    Map(usize, u32),
    Filter(usize, u32),
    FilterMap(usize, u32),
    FlatMap(usize, u32),
    Join(usize, usize, u32),
    Distinct(usize),
    Sum(Vec<usize>),
}

pub(crate) fn lower(
    c: &Circuit,
    body: &Node,
    kernel: &mut impl FnMut(NodeId) -> Result<u32>,
) -> Result<Recursion> {
    let Some(Field::Array(outputs)) = body.field("internalOutputs") else {
        bail!("recursive circuit requires outputs")
    };
    let [output] = outputs.as_slice() else {
        bail!("native recursion requires one feedback relation")
    };
    let output = OutputPort::from_field(output).context("missing recursive output")?;
    ensure!(output.number == 0, "unsupported recursive output port");
    // The final optimizer pass can forward the view to an unnamed producer.
    let [view] = body.array_fields("outputViews")? else {
        bail!("native recursion requires one output view name")
    };
    let name = view.identifier()?;
    let imports: Vec<_> = body.inputs().collect();
    let mut slots = HashMap::new();
    let mut steps = Vec::new();
    let mut persistent_ids = Vec::new();
    for id in body.edges("allOperators")? {
        let n = node(c, id)?;
        let ports: Vec<_> = n.inputs().collect();
        let Some(kind) = n.operator_kind() else {
            bail!("expected operator in recursive body")
        };
        let step = match kind {
            Op::ViewDeclaration => {
                let table = n.relation_name("tableName")?;
                ensure!(
                    table.strip_suffix("-decl").unwrap_or(table) == name,
                    "unexpected feedback relation {table}"
                );
                Step::Feedback
            }
            Op::Delta => {
                let [input] = ports.as_slice() else {
                    bail!("delta requires one import")
                };
                Step::Delta(
                    imports
                        .iter()
                        .position(|p| p == input)
                        .context("missing recursive import")?,
                )
            }
            _ => {
                let inputs = ports
                    .iter()
                    .map(|p| {
                        ensure!(p.number == 0, "unsupported nested stream port");
                        slots
                            .get(&p.operator)
                            .copied()
                            .context("missing recursive stream")
                    })
                    .collect::<Result<Vec<_>>>()?;
                let f = || n.edge("function");
                match (kind, inputs.as_slice()) {
                    (Op::View | Op::Noop, [i]) => Step::Alias(*i),
                    (Op::Map | Op::MapIndex | Op::Deindex, [i]) => Step::Map(*i, kernel(f()?)?),
                    (Op::Filter, [i]) => Step::Filter(*i, kernel(f()?)?),
                    (Op::FlatMap | Op::FlatMapIndex, [i]) => {
                        if crate::circuit::returns_optional_row(c, n)? {
                            Step::FilterMap(*i, kernel(f()?)?)
                        } else {
                            Step::FlatMap(*i, kernel(f()?)?)
                        }
                    }
                    (Op::Join, [l, r]) => Step::Join(*l, *r, kernel(f()?)?),
                    (Op::Distinct, [i]) => Step::Distinct(*i),
                    (Op::Sum, [_, ..]) => Step::Sum(inputs),
                    _ => bail!("unsupported recursive operator {}", n.class()),
                }
            }
        };
        slots.insert(id, steps.len());
        steps.push(step);
        persistent_ids.push(n.operator_hash(true)?.map(str::to_owned));
    }
    Ok(Recursion {
        steps,
        persistent_ids,
        output: *slots
            .get(&output.operator)
            .context("missing recursive result")?,
    })
}
