use crate::expression::{Kernel, Primitive};
use crate::{
    functions::{self, Definition, Function},
    node,
};
use anyhow::{bail, ensure, Context, Result};
use feldera_sql_ir::{Circuit, Field, OperatorKind as Op};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::collections::HashMap;

pub const ABI: u32 = 1;

#[derive(Debug, Serialize, Deserialize)]
pub struct CircuitPlan {
    pub abi: u32,
    pub operators: Vec<Operator>,
    pub functions: BTreeMap<String, Function>,
    pub arities: Vec<u32>,
    pub primitives: Vec<Primitive>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Operator {
    pub inputs: Vec<usize>,
    pub operation: Operation,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Aggregate {
    pub(crate) incremental: bool,
    pub(crate) zero: u32,
    pub(crate) step: u32,
    pub(crate) finish: u32,
    pub(crate) combine: Vec<u8>,
}
#[derive(Debug, Serialize, Deserialize)]
pub enum Operation {
    Recursive(crate::recursive::Recursion),
    Aggregate(Aggregate),
    Input(String),
    Output(String),
    Alias,
    Map(u32),
    MapIndex(u32),
    Filter(u32),
    FlatMap(u32),
    Join(u32),
    StreamJoin(u32),
    LeftJoin(u32),
    ChainAggregate {
        init: u32,
        update: u32,
    },
    RowNumber {
        fields: Vec<crate::order::SortField>,
        output: u32,
    },
    TopKRowNumber {
        limit: usize,
        fields: Vec<crate::order::SortField>,
        output: u32,
    },
    AtomicSum,
    Constant {
        incremental: bool,
        rows: Vec<(u32, i64)>,
    },
    Sum,
    Negate,
    Distinct,
    StreamDistinct,
    Integrate,
    Differentiate,
}

pub(super) fn lower(
    c: &Circuit,
    defs: &BTreeMap<String, Definition>,
) -> Result<(CircuitPlan, Vec<Kernel>)> {
    let mut operators = Vec::new();
    let mut slots = HashMap::new();
    let mut kernels: Vec<Kernel> = Vec::new();
    let functions = functions::compile(c, defs, &mut kernels)?;
    let mut by_body = HashMap::new();
    let mut by_id = HashMap::new();
    let mut kernel = |id| -> Result<u32> {
        if let Some(index) = by_id.get(&id) {
            return Ok(*index);
        }
        let body = Kernel::lower(c, id, defs)?;
        let index = if let Some(index) = by_body.get(&body) {
            *index
        } else {
            let index = u32::try_from(kernels.len())?;
            by_body.insert(body.clone(), index);
            kernels.push(body);
            index
        };
        by_id.insert(id, index);
        Ok(index)
    };
    for (id, n) in c.operators() {
        let inputs = n
            .inputs()
            .map(|p| {
                ensure!(p.number == 0, "native nested output port {}", p.number);
                slots
                    .get(&p.operator)
                    .copied()
                    .context("native operator requires an earlier input")
            })
            .collect::<Result<Vec<_>>>()?;
        let mut function =
            || kernel(n.edge("function")?).with_context(|| format!("lower {} {id:?}", n.class()));
        let operation = match n.operator_kind().context("expected a physical operator")? {
            Op::Nested => Operation::Recursive(crate::recursive::lower(c, n, &mut kernel)?),
            Op::SourceMultiset => Operation::Input(n.relation_name("tableName")?.into()),
            Op::Sink => Operation::Output(n.relation_name("viewName")?.into()),
            Op::View | Op::Noop => Operation::Alias,
            Op::Map | Op::Deindex => Operation::Map(function()?),
            Op::MapIndex => Operation::MapIndex(function()?),
            Op::FlatMap => Operation::FlatMap(function()?),
            Op::Filter => Operation::Filter(function()?),
            Op::Join => Operation::Join(function()?),
            Op::StreamJoin => Operation::StreamJoin(function()?),
            Op::LeftJoin => Operation::LeftJoin(function()?),
            kind @ (Op::Aggregate | Op::StreamAggregate) => {
                let fold = node(c, n.edge("function")?)?;
                let group = node(c, fold.edge("semigroup")?)?;
                let args = group.edges("typeArgs")?;
                let (_, rules) = args.split_at(args.len() / 2);
                ensure!(
                    rules.len() * 2 == args.len(),
                    "native aggregate semigroup arity"
                );
                let combine = rules
                    .iter()
                    .map(|id| {
                        Ok(match crate::text(node(c, *id)?, "name")? {
                            "MinSemigroup" => 0,
                            "MaxSemigroup" => 1,
                            "ConcatSemigroup" => 2,
                            "DefaultSemigroup" => 3,
                            name => bail!("unsupported native semigroup {name}"),
                        })
                    })
                    .collect::<Result<_>>()?;
                Operation::Aggregate(Aggregate {
                    incremental: kind == Op::Aggregate,
                    zero: kernel(fold.edge("zero")?)?,
                    step: kernel(fold.edge("increment")?)?,
                    finish: kernel(fold.edge("postProcess")?)?,
                    combine,
                })
            }
            Op::Sum => Operation::Sum,
            Op::AtomicSum => Operation::AtomicSum,
            Op::ChainAggregate => Operation::ChainAggregate {
                init: kernel(n.edge("init")?)?,
                update: kernel(n.edge("function")?)?,
            },
            Op::RowNumber | Op::IndexedTopK => {
                let fields = crate::order::fields(c, n.edge("function")?)?;
                let output = kernel(n.edge("outputProducer")?)?;
                if n.operator_kind() == Some(Op::IndexedTopK) {
                    ensure!(
                        crate::text(n, "numbering")? == "ROW_NUMBER",
                        "unsupported native TopK numbering"
                    );
                    let limit = crate::text(node(c, n.edge("limit")?)?, "value")?.parse()?;
                    Operation::TopKRowNumber {
                        fields,
                        output,
                        limit,
                    }
                } else {
                    Operation::RowNumber { fields, output }
                }
            }
            Op::Negate => Operation::Negate,
            Op::Distinct => Operation::Distinct,
            Op::StreamDistinct => Operation::StreamDistinct,
            Op::Differentiate => Operation::Differentiate,
            Op::Integrate => Operation::Integrate,
            Op::Constant | Op::IncrementalConstant => {
                let value = node(c, n.edge("function")?)?;
                let rows = value.edges("data")?;
                let Some(Field::Array(weights)) = value.field("weights") else {
                    bail!("missing native constant weights")
                };
                ensure!(
                    rows.len() == weights.len(),
                    "native constant row/weight lengths differ"
                );
                let rows = rows
                    .into_iter()
                    .zip(weights)
                    .map(|(row, w)| {
                        let Field::Data(w) = w else {
                            bail!("invalid constant weight")
                        };
                        Ok((
                            kernel(row)?,
                            w.as_i64()
                                .or_else(|| w.as_str()?.parse().ok())
                                .context("invalid constant weight")?,
                        ))
                    })
                    .collect::<Result<_>>()?;
                Operation::Constant {
                    incremental: n.operator_kind() == Some(Op::IncrementalConstant),
                    rows,
                }
            }
            _ => bail!("unsupported native operator {} {id:?}", n.class()),
        };
        slots.insert(id, operators.len());
        operators.push(Operator { inputs, operation });
    }
    let arities = kernels.iter().map(|k| k.parameters).collect();
    Ok((
        CircuitPlan {
            abi: ABI,
            functions,
            operators,
            arities,
            primitives: Vec::new(),
        },
        kernels,
    ))
}
