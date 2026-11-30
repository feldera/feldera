//! Keep each top-level circuit builder small. A recursive component stays in one
//! builder because its feedback streams belong to the nested circuit's clock.
use super::{node, rust_type, stream, CircuitWriter};
use feldera_sql_ir::{Circuit, Error, OutputPort};
use std::{
    collections::{BTreeSet, HashMap},
    fmt::Write,
};

pub(super) const OPERATORS_PER_FUNCTION: usize = 256;

#[derive(Default)]
struct Boundary {
    reads: BTreeSet<OutputPort>,
    writes: BTreeSet<OutputPort>,
}

const MODULE: &str = r#"
mod circuit_chunks {
    use super::*;
    #[derive(Default)]
    pub(super) struct Slots(std::collections::HashMap<&'static str, Box<dyn std::any::Any>>);

    impl Slots {
        fn put<T: 'static>(&mut self, key: &'static str, value: T) {
            self.0.insert(key, Box::new(value));
        }
        fn get<T: Clone + 'static>(&self, key: &'static str) -> T {
            self.0[key].downcast_ref::<T>().expect(key).clone()
        }
        pub(super) fn take<T: 'static>(&mut self, key: &'static str) -> T {
            *self.0.remove(key).expect(key).downcast::<T>().ok().expect(key)
        }
    }
"#;

pub(super) fn stream_type(circuit: &Circuit, port: OutputPort) -> Result<String, Error> {
    let source = circuit.resolve_output(port)?;
    if source.number != 0 {
        return Err(Error::new("expected a single-output stream"));
    }
    let ty = node(circuit, source.operator)?.edge("outputType")?;
    Ok(format!("Stream<RootCircuit, {}>", rust_type(circuit, ty)?))
}

pub(super) fn emit(writer: &mut CircuitWriter<'_>) -> Result<String, Error> {
    let circuit = writer.circuit;
    let ops: Vec<_> = circuit.operators().collect();
    let mut boundaries: Vec<_> = (0..ops.len().div_ceil(OPERATORS_PER_FUNCTION))
        .map(|_| Boundary::default())
        .collect();
    let mut producers: HashMap<_, usize> = HashMap::new();
    let mut last_read = HashMap::new();
    for (index, &(id, op)) in ops.iter().enumerate() {
        let chunk = index / OPERATORS_PER_FUNCTION;
        for port in op.inputs() {
            let &source = producers
                .get(&port.operator)
                .ok_or_else(|| Error::new("stream must be built before its consumer"))?;
            if source != chunk {
                boundaries[chunk].reads.insert(port);
                boundaries[source].writes.insert(port);
                last_read.insert(port, chunk);
            }
        }
        producers.insert(id, chunk);
    }

    let mut helpers = MODULE.to_owned();
    let mut calls = String::from("        let mut slots = circuit_chunks::Slots::default();\n");
    for (index, (ops, boundary)) in ops
        .chunks(OPERATORS_PER_FUNCTION)
        .zip(boundaries)
        .enumerate()
    {
        writeln!(helpers, "    pub(super) fn build_{index}(circuit: &mut RootCircuit, slots: &mut Slots) -> anyhow::Result<()> {{").unwrap();
        for port in boundary.reads {
            let name = stream(circuit, port)?;
            let ty = stream_type(circuit, port)?;
            let method = if last_read[&port] == index {
                "take"
            } else {
                "get"
            };
            writeln!(
                helpers,
                "        let {name}: {ty} = slots.{method}(\"{name}\");"
            )
            .unwrap();
        }
        let inputs = writer.inputs.len();
        let outputs = writer.outputs.len();
        for &(id, _) in ops {
            writer.operator(id, "RootCircuit")?;
        }
        helpers.push_str(&writer.body);
        writer.body.clear();
        for port in boundary.writes {
            let name = stream(circuit, port)?;
            writeln!(helpers, "        slots.put(\"{name}\", {name});").unwrap();
        }
        for (_, name) in writer.inputs[inputs..]
            .iter_mut()
            .chain(&mut writer.outputs[outputs..])
        {
            writeln!(helpers, "        slots.put(\"{name}\", {name});").unwrap();
            *name = format!("slots.take(\"{name}\")");
        }
        helpers.push_str("        Ok(())\n    }\n");
        writeln!(
            calls,
            "        circuit_chunks::build_{index}(circuit, &mut slots)?;"
        )
        .unwrap();
    }
    writer.body = calls;
    helpers.push_str("}\n");
    Ok(helpers)
}
