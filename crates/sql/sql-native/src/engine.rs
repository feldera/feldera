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
// Native rows store the key and value in one row. DBSP joins and aggregates
// materialize traces on the indexed adapters. Each consumer owns its adapters,
// including the two ports of a self-join.
fn index_id(consumer: Option<&str>, port: usize) -> Option<String> {
    consumer.map(|id| format!("{id}.native.index.{port}"))
}

fn indexed(
    stream: &Rows,
    consumer: Option<&str>,
    port: usize,
) -> Stream<RootCircuit, OrdIndexedZSet<Value, Value>> {
    stream
        .map_index(index_pair)
        .set_persistent_id(index_id(consumer, port).as_deref())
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
        let id = op.persistent_id.as_deref();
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
                    .insert(name.clone(), s.accumulate_output_persistent(id));
                s.clone()
            }
            Alias => unary()?.clone(),
            Map(k) | MapIndex(k) => unary()?.map(project(p, *k)),
            Recursive(plan) => {
                use crate::recursive::Step;
                let source_id = plan.stream_id(plan.output);
                let export =
                    c.recursive(|child, feedback: Rows<dbsp::circuit::NestedCircuit>| {
                        if let Some(decl) =
                            plan.steps.iter().position(|s| matches!(s, Step::Feedback))
                        {
                            feedback.set_persistent_id(plan.stream_id(decl));
                        } else if let Some(id) = source_id {
                            feedback.set_persistent_id(Some(&format!("{id}.delay")));
                        }
                        let mut children: Vec<Rows<dbsp::circuit::NestedCircuit>> =
                            Vec::with_capacity(plan.steps.len());
                        for (index, step) in plan.steps.iter().enumerate() {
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
                                Step::Join(l, r, k) => {
                                    let indexed = |input: usize, port| {
                                        children[input].map_index(index_pair).set_persistent_id(
                                            index_id(plan.stream_id(index), port).as_deref(),
                                        )
                                    };
                                    indexed(*l, 0).join(&indexed(*r, 1), join_result(p.clone(), *k))
                                }
                                Step::Sum(terms) => {
                                    children[terms[0]].sum(terms[1..].iter().map(|&i| &children[i]))
                                }
                            };
                            if !matches!(step, Step::Feedback | Step::Alias(_)) {
                                stream.set_persistent_id(plan.stream_id(index));
                            }
                            children.push(stream);
                        }
                        Ok(children[plan.output].clone())
                    })?;
                export.set_persistent_id(source_id.map(|id| format!("{id}.export")).as_deref())
            }
            FlatMap(k) => unary()?.flat_map(row_sequence(p, *k)),
            FilterMap(k) => unary()?.flat_map(optional_row(p, *k)),
            Filter(k) => unary()?.filter(predicate(p, *k)),
            Join(k) | BalancedJoin(k) | StreamJoin(k) => {
                let [l, r] = inputs.as_slice() else {
                    bail!("native join requires two streams")
                };
                let (l, r) = (indexed(l, id, 0), indexed(r, id, 1));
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
                let l = indexed(l, id, 0);
                let r = r
                    .map_index(|row| {
                        let (k, v) = pair(row);
                        (k.clone(), Some(v.clone()))
                    })
                    .set_persistent_id(index_id(id, 1).as_deref());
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
            Aggregate(a) => aggregate::aggregate(unary()?, p, a, id)?,
            Extremum {
                kind,
                incremental,
                post,
            } => aggregate::extremum(unary()?, p, *kind, *incremental, *post, id),
            LinearAggregate { map, post } => linear::aggregate(unary()?, p, *map, *post, id),
            StarJoin(k) => {
                let (first, rest) = inputs.split_first().context("star join requires inputs")?;
                let mut joined = first.map_index(|r| {
                    let (key, value) = pair(r);
                    (key.clone(), vec![value.clone()])
                });
                joined.set_persistent_id(index_id(id, 0).as_deref());
                for (offset, branch) in rest.iter().enumerate() {
                    let port = offset + 1;
                    joined = joined.join_index(&indexed(branch, id, port), |key, values, value| {
                        let mut values = values.clone();
                        values.push(value.clone());
                        Some((key.clone(), values))
                    });
                    joined.set_persistent_id(
                        id.map(|id| format!("{id}.native.join.{port}")).as_deref(),
                    );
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
                indexed(unary()?, id, 0)
                    .chain_aggregate_persistent(
                        id,
                        move |v, w| evaluate(&init_program, init, &[v.clone(), Value::Integer(w)]),
                        move |a, v, w| evaluate(&p, update, &[a, v.clone(), Value::Integer(w)]),
                    )
                    .map(|(k, v)| Value::Row(vec![k.clone(), v.clone()]))
            }
            RowNumber { fields, output } => {
                order::row_number(unary()?, fields.clone(), p, *output, None, id)
            }
            TopKRowNumber {
                fields,
                output,
                limit,
            } => order::row_number(unary()?, fields.clone(), p, *output, Some(*limit), id),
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
        // Output handles and aliases keep their producer's stream. A recursive
        // export already carries the ID derived from its inner result.
        if !matches!(op.operation, Output(_) | Alias | Recursive(_)) {
            s.set_persistent_id(id);
        }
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
