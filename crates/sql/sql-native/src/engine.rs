//! Construct a DBSP circuit from a compiled native library.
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

type Rows = Stream<RootCircuit, OrdZSet<Value>>;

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
fn indexed(s: &Rows) -> Stream<RootCircuit, OrdIndexedZSet<Value, Value>> {
    s.map_index(|r| {
        let (k, v) = pair(r);
        (k.clone(), v.clone())
    })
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
            Map(k) | MapIndex(k) => {
                let k = *k;
                unary()?.map(move |row| evaluate(&p, k, std::slice::from_ref(row)))
            }
            Filter(k) => {
                let k = *k;
                unary()?.filter(move |row| {
                    evaluate(&p, k, std::slice::from_ref(row)) == Value::Bool(true)
                })
            }
            Join(k) | StreamJoin(k) | LeftJoin(k) => {
                let [l, r] = inputs.as_slice() else {
                    bail!("native join requires two streams")
                };
                let k = *k;
                let l = indexed(l);
                if matches!(op.operation, LeftJoin(_)) {
                    let r = r.map_index(|row| {
                        let (k, v) = pair(row);
                        (k.clone(), Some(v.clone()))
                    });
                    l.left_join(&r, move |k0, a, b| {
                        evaluate(
                            &p,
                            k,
                            &[k0.clone(), a.clone(), b.clone().unwrap_or_default()],
                        )
                    })
                } else {
                    let r = indexed(r);
                    let f = move |key: &Value, l: &Value, r: &Value| {
                        evaluate(&p, k, &[key.clone(), l.clone(), r.clone()])
                    };
                    if matches!(op.operation, Join(_)) {
                        l.join(&r, f)
                    } else {
                        l.stream_join(&r, f)
                    }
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
            RowNumber { fields, output } => order::row_number(unary()?, fields.clone(), p, *output),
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
