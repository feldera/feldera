use crate::expression::{Kernel, Primitive};
use crate::{
    functions::{self, Definition, Function},
    node,
};
use anyhow::{bail, ensure, Context, Result};
use feldera_sql_ir::{Circuit, ExpressionKind, Field, InnerKind, Node, NodeId, OperatorKind as Op};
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistent_id: Option<String>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Aggregate {
    pub(crate) incremental: bool,
    pub(crate) zero: u32,
    pub(crate) step: u32,
    pub(crate) finish: u32,
    pub(crate) combine: Vec<u8>,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum Extremum {
    Min,
    Max,
    MinSome1,
    ArgMinSome,
}
#[derive(Debug, Serialize, Deserialize)]
pub enum Operation {
    Recursive(crate::recursive::Recursion),
    Aggregate(Aggregate),
    Extremum {
        kind: Extremum,
        incremental: bool,
        post: Option<u32>,
    },
    LinearAggregate {
        map: u32,
        post: u32,
    },
    StarJoin(u32),
    Input(String),
    Output(String),
    Alias,
    Map(u32),
    MapIndex(u32),
    Filter(u32),
    FlatMap(u32),
    FilterMap(u32),
    Join(u32),
    BalancedJoin(u32),
    StreamJoin(u32),
    LeftJoin(u32),
    BalancedLeftJoin(u32),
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
        let balanced = n.data("balanced").and_then(|v| v.as_bool()) == Some(true);
        let operation = match n.operator_kind().context("expected a physical operator")? {
            Op::Nested => Operation::Recursive(crate::recursive::lower(c, n, &mut kernel)?),
            Op::SourceMultiset => Operation::Input(n.relation_name("tableName")?.into()),
            Op::Sink => Operation::Output(n.relation_name("viewName")?.into()),
            Op::View | Op::Noop => Operation::Alias,
            Op::Map | Op::Deindex => Operation::Map(function()?),
            Op::MapIndex => Operation::MapIndex(function()?),
            Op::FlatMap | Op::FlatMapIndex => {
                if returns_optional_row(c, n)? {
                    Operation::FilterMap(function()?)
                } else {
                    Operation::FlatMap(function()?)
                }
            }
            Op::Filter => Operation::Filter(function()?),
            Op::Join | Op::JoinIndex if balanced => Operation::BalancedJoin(function()?),
            Op::Join | Op::JoinIndex => Operation::Join(function()?),
            Op::StreamJoin | Op::StreamJoinIndex => Operation::StreamJoin(function()?),
            Op::StarJoin | Op::StarJoinIndex => Operation::StarJoin(function()?),
            Op::LeftJoin | Op::LeftJoinIndex if balanced => {
                Operation::BalancedLeftJoin(function()?)
            }
            Op::LeftJoin | Op::LeftJoinIndex => Operation::LeftJoin(function()?),
            Op::AggregateLinearPostprocess => {
                let map = n.edge("function")?;
                let body = node(c, map)?.edge("body")?;
                check_linear_weight(c, node(c, body)?.edge("type")?)?;
                Operation::LinearAggregate {
                    map: kernel(map)?,
                    post: kernel(n.edge("postProcess")?)?,
                }
            }
            kind @ (Op::Aggregate | Op::StreamAggregate) => lower_aggregate(
                c,
                node(c, n.edge("function")?)?,
                kind == Op::Aggregate,
                &mut kernel,
            )?,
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
        operators.push(Operator {
            inputs,
            operation,
            persistent_id: n.operator_hash(true)?.map(str::to_owned),
        });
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

/// A fused predicate returns an optional row. UNNEST returns an iterator of rows.
pub(super) fn returns_optional_row(c: &Circuit, op: &Node) -> Result<bool> {
    use feldera_sql_ir::TypeKind as T;
    let function = node(c, op.edge("function")?)?;
    let signature = node(c, function.edge("type")?)?;
    let result = node(c, signature.edge("resultType")?)?;
    match result.inner_kind() {
        Some(InnerKind::Type(T::Tuple | T::RawTuple))
            if result.data("mayBeNull").and_then(|v| v.as_bool()) == Some(true) =>
        {
            Ok(true)
        }
        Some(InnerKind::Type(T::Any | T::Vec | T::Array)) => Ok(false),
        _ => bail!("unsupported native flat-map result {}", result.class()),
    }
}

fn lower_aggregate(
    c: &Circuit,
    fold: &Node,
    incremental: bool,
    kernel: &mut impl FnMut(NodeId) -> Result<u32>,
) -> Result<Operation> {
    if matches!(
        fold.inner_kind(),
        Some(InnerKind::Expression(ExpressionKind::MinMax))
    ) {
        return Ok(Operation::Extremum {
            kind: match crate::text(fold, "aggregation")? {
                "Min" => Extremum::Min,
                "Max" => Extremum::Max,
                "MinSome1" => Extremum::MinSome1,
                "ArgMinSome" => Extremum::ArgMinSome,
                name => bail!("unsupported native extremum {name}"),
            },
            incremental,
            post: fold
                .field("postProcessing")
                .and_then(Field::node_id)
                .map(kernel)
                .transpose()?,
        });
    }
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
    Ok(Operation::Aggregate(Aggregate {
        incremental,
        zero: kernel(fold.edge("zero")?)?,
        step: kernel(fold.edge("increment")?)?,
        finish: kernel(fold.edge("postProcess")?)?,
        combine,
    }))
}

/// DBSP tests linear weights for additive zero. SQL nullability is encoded
/// separately by the aggregate's count fields before the map returns.
fn check_linear_weight(c: &Circuit, ty: NodeId) -> Result<()> {
    use feldera_sql_ir::TypeKind;
    let ty = node(c, ty)?;
    ensure!(
        ty.data("mayBeNull").and_then(|n| n.as_bool()) == Some(false),
        "native linear accumulator must be non-null"
    );
    match ty.inner_kind() {
        Some(InnerKind::Type(TypeKind::Tuple | TypeKind::RawTuple)) => {
            for field in ty.edges("tupFields")? {
                check_linear_weight(c, field)?;
            }
        }
        Some(InnerKind::Type(
            TypeKind::Integer | TypeKind::Decimal | TypeKind::Double | TypeKind::Weight,
        )) => (),
        _ => bail!("unsupported native linear accumulator {}", ty.class()),
    }
    Ok(())
}
