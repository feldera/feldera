//! Construct a DBSP circuit from a compiled native library.
mod aggregate;
mod linear;
mod order;
use crate::{expression::ArchivedValue, runtime::Program, Operation, Value};
use anyhow::{bail, Context, Result};
use dbsp::{
    circuit::{CircuitConfig, StepSize},
    operator::{ConstantGenerator, IncrementalConstantGenerator},
    typed_batch::SpineSnapshot,
    utils::Tup2,
    Circuit as _, DBSPHandle, OrdIndexedZSet, OrdZSet, OutputHandle, RootCircuit, Runtime, Stream,
    ZSetHandle,
};
use std::{collections::BTreeMap, sync::Arc};

impl size_of::SizeOf for Value {
    fn size_of_children(&self, ctx: &mut size_of::Context) {
        match self {
            Value::String(s) => s.size_of_children(ctx),
            Value::Row(fields) | Value::Array(fields) => fields.size_of_children(ctx),
            _ => (),
        }
    }
}

impl dbsp::dynamic::HashRepr for ArchivedValue {
    const FAITHFUL: bool = false;
    fn hash_repr<H: std::hash::Hasher>(&self, _: &mut H) {}
}

pub struct Ports {
    pub inputs: BTreeMap<String, ZSetHandle<Value>>,
    pub outputs: BTreeMap<String, OutputHandle<SpineSnapshot<OrdZSet<Value>>>>,
}

type Rows<C = RootCircuit> = Stream<C, OrdZSet<Value>>;

pub fn start(program: Arc<Program>, config: CircuitConfig) -> Result<(DBSPHandle, Ports)> {
    Ok(Runtime::init_circuit(
        config.with_step_size(StepSize::FullSteps),
        move |c| build(c, &program),
    )?)
}
fn evaluate(p: &Program, k: u32, args: &[Value]) -> Value {
    p.evaluate(k, args)
        .unwrap_or_else(|e| panic!("native kernel {k}: {e:#}"))
}
fn pair(row: &Value) -> (&Value, &Value) {
    if let Value::Row(fields) = row {
        if let [k, v] = fields.as_slice() {
            return (k, v);
        }
    }
    panic!("native indexed stream requires a key/value pair")
}
fn index_pair(r: &Value) -> (Value, Value) {
    let (key, value) = pair(r);
    (key.clone(), value.clone())
}
fn indexed(s: &Rows) -> Stream<RootCircuit, OrdIndexedZSet<Value, Value>> {
    s.map_index(index_pair)
}
fn build(c: &RootCircuit, program: &Arc<Program>) -> Result<Ports> {
    use Operation::*;
    let mut streams: Vec<Rows> = Vec::new();
    let mut ports = Ports {
        inputs: BTreeMap::new(),
        outputs: BTreeMap::new(),
    };
    for (i, op) in program.plan().operators.iter().enumerate() {
        let inputs = op
            .inputs
            .iter()
            .map(|&i| streams.get(i).context("native stream index out of range"))
            .collect::<Result<Vec<_>>>()?;
        let unary = || match inputs.as_slice() {
            [s] => Ok(*s),
            _ => bail!("operator {i} requires one stream"),
        };
        let p = program.clone();
        let s = match &op.operation {
            Input(name) => {
                let (s, h) = c.add_input_zset::<Value>();
                ports.inputs.insert(name.clone(), h);
                s
            }
            Output(name) => {
                let s = unary()?;
                ports
                    .outputs
                    .insert(name.clone(), s.accumulate_output_persistent(None));
                s.clone()
            }
            Alias => unary()?.clone(),
            Map(k) | MapIndex(k) => unary()?.map(project(p, *k)),
            Recursive(plan) => {
                use crate::recursive::Step;
                c.recursive(|child, feedback: Rows<dbsp::circuit::NestedCircuit>| {
                    let mut children: Vec<Rows<dbsp::circuit::NestedCircuit>> =
                        Vec::with_capacity(plan.steps.len());
                    for step in &plan.steps {
                        let stream = match step {
                            Step::Feedback => feedback.clone(),
                            Step::Delta(i) => inputs[*i].delta0(child),
                            Step::Alias(i) => children[*i].clone(),
                            Step::Map(i, k) => children[*i].map(project(p.clone(), *k)),
                            Step::Filter(i, k) => children[*i].filter(predicate(p.clone(), *k)),
                            Step::FilterMap(i, k) => {
                                children[*i].flat_map(optional_row(p.clone(), *k))
                            }
                            Step::FlatMap(i, k) => {
                                children[*i].flat_map(row_sequence(p.clone(), *k))
                            }
                            Step::Distinct(i) => children[*i].distinct(),
                            Step::Join(l, r, k) => children[*l].map_index(index_pair).join(
                                &children[*r].map_index(index_pair),
                                join_result(p.clone(), *k),
                            ),
                            Step::Sum(terms) => {
                                children[terms[0]].sum(terms[1..].iter().map(|&i| &children[i]))
                            }
                        };
                        children.push(stream);
                    }
                    Ok(children[plan.output].clone())
                })?
            }
            FlatMap(k) => unary()?.flat_map(row_sequence(p, *k)),
            FilterMap(k) => unary()?.flat_map(optional_row(p, *k)),
            Filter(k) => unary()?.filter(predicate(p, *k)),
            Join(k) | BalancedJoin(k) | StreamJoin(k) => {
                let [l, r] = inputs.as_slice() else {
                    bail!("native join requires two streams")
                };
                let (l, r) = (indexed(l), indexed(r));
                let join = join_result(p, *k);
                match op.operation {
                    BalancedJoin(_) => l.join_balanced(&r, join),
                    StreamJoin(_) => l.stream_join(&r, join),
                    _ => l.join(&r, join),
                }
            }
            LeftJoin(k) | BalancedLeftJoin(k) => {
                let [l, r] = inputs.as_slice() else {
                    bail!("native join requires two streams")
                };
                let k = *k;
                let l = indexed(l);
                let r = r.map_index(|row| {
                    let (k, v) = pair(row);
                    (k.clone(), Some(v.clone()))
                });
                let join = move |key: &Value, left: &Value, right: &Option<Value>| {
                    evaluate(
                        &p,
                        k,
                        &[key.clone(), left.clone(), right.clone().unwrap_or_default()],
                    )
                };
                if matches!(op.operation, BalancedLeftJoin(_)) {
                    l.left_join_balanced(&r, join)
                } else {
                    l.left_join(&r, join)
                }
            }
            Constant { incremental, rows } => {
                let rows = rows
                    .iter()
                    .map(|&(k, w)| Ok(Tup2(p.evaluate(k, &[])?, w)))
                    .collect::<Result<_>>()?;
                let batch = OrdZSet::<Value>::from_keys((), rows);
                if *incremental {
                    c.add_source(IncrementalConstantGenerator::new(batch))
                } else {
                    c.add_source(ConstantGenerator::new(batch))
                }
            }
            Aggregate(a) => aggregate::aggregate(unary()?, p, a)?,
            Extremum {
                kind,
                incremental,
                post,
            } => aggregate::extremum(unary()?, p, *kind, *incremental, *post),
            LinearAggregate { map, post } => linear::aggregate(unary()?, p, *map, *post),
            StarJoin(k) => {
                let (first, rest) = inputs.split_first().context("star join requires inputs")?;
                let mut joined = first.map_index(|r| {
                    let (key, value) = pair(r);
                    (key.clone(), vec![value.clone()])
                });
                for branch in rest {
                    joined = joined.join_index(&indexed(branch), |key, values, value| {
                        let mut values = values.clone();
                        values.push(value.clone());
                        Some((key.clone(), values))
                    });
                }
                let k = *k;
                joined.map(move |(key, values)| {
                    let mut args = Vec::with_capacity(values.len() + 1);
                    args.push(key.clone());
                    args.extend_from_slice(values);
                    evaluate(&p, k, &args)
                })
            }
            AtomicSum => {
                let branches = inputs
                    .into_iter()
                    .map(|s| (s.clone(), true))
                    .collect::<Vec<_>>();
                c.accumulate_concat_zsets(&branches).shard()
            }
            ChainAggregate { init, update } => {
                let init = *init;
                let update = *update;
                let init_program = p.clone();
                indexed(unary()?)
                    .chain_aggregate_persistent(
                        None,
                        move |v, w| evaluate(&init_program, init, &[v.clone(), Value::Integer(w)]),
                        move |a, v, w| evaluate(&p, update, &[a, v.clone(), Value::Integer(w)]),
                    )
                    .map(|(k, v)| Value::Row(vec![k.clone(), v.clone()]))
            }
            RowNumber { fields, output } => {
                order::row_number(unary()?, fields.clone(), p, *output, None)
            }
            TopKRowNumber {
                fields,
                output,
                limit,
            } => order::row_number(unary()?, fields.clone(), p, *output, Some(*limit)),
            Sum => {
                let (first, others) = inputs
                    .split_first()
                    .context("sum requires at least one input")?;
                first.sum(others.iter().copied())
            }
            Negate => unary()?.neg(),
            Integrate => unary()?.integrate(),
            Differentiate => unary()?.differentiate(),
            Distinct => unary()?.distinct(),
            StreamDistinct => unary()?.stream_distinct(),
        };
        streams.push(s);
    }
    Ok(ports)
}

fn project(p: Arc<Program>, k: u32) -> impl Fn(&Value) -> Value + Clone {
    move |row| evaluate(&p, k, std::slice::from_ref(row))
}
fn row_sequence(p: Arc<Program>, k: u32) -> impl Fn(&Value) -> Vec<Value> {
    move |row| match evaluate(&p, k, std::slice::from_ref(row)) {
        Value::Array(items) => items,
        Value::Null => Vec::new(),
        _ => panic!("native flat-map kernel {k} returned a scalar"),
    }
}
fn optional_row(p: Arc<Program>, k: u32) -> impl Fn(&Value) -> Option<Value> {
    move |row| match evaluate(&p, k, std::slice::from_ref(row)) {
        row @ Value::Row(_) => Some(row),
        Value::Null => None,
        _ => panic!("native filter-map kernel {k} returned a scalar"),
    }
}
fn predicate(p: Arc<Program>, k: u32) -> impl Fn(&Value) -> bool + Clone {
    move |row| evaluate(&p, k, std::slice::from_ref(row)) == Value::Bool(true)
}
fn join_result(p: Arc<Program>, k: u32) -> impl Fn(&Value, &Value, &Value) -> Value + Clone {
    move |key, l, r| evaluate(&p, k, &[key.clone(), l.clone(), r.clone()])
}
