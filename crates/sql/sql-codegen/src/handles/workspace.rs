//! Emit a catalog-mode Cargo workspace. Rustc compiles each distinct operator
//! factory once. The main crate records every call and its input slots in circuit order.
mod catalog;
mod packages;
use super::{chunks::stream_type, stream, CircuitWriter, IMPORTS};
use crate::{declarations::shared_types, udf};
use catalog::Relations;
use feldera_sql_ir::{Circuit, CircuitEditor, Field, NodeId, OperatorKind as Op, OutputPort};
use packages::{Packages, Result};
use std::{collections::HashMap, fmt::Write, fs, path::Path};

const GROUP_SIZE: usize = 32;
const HEADER: &str = "#![allow(non_snake_case, non_camel_case_types, unused_imports, unused_variables, unused_parens, unused_mut)]\n";
const STATE: &str = include_str!("workspace/state.rs.in");
const MAIN: &str = include_str!("workspace/main.rs.in");

pub fn compile(
    circuit: Circuit,
    next: u64,
    output: &Path,
    runtime: &Path,
    name: &str,
) -> Result<()> {
    compile_with_report(circuit, next, output, runtime, name, |_, _, _| Ok(()))
}

/// Give the profiler the exact physical graph used to generate the crates.
/// Publish the report and workspace together after both writers finish.
pub fn compile_with_report(
    circuit: Circuit,
    mut next: u64,
    output: &Path,
    runtime: &Path,
    name: &str,
    report: impl FnOnce(&Path, Circuit, Vec<feldera_sql_expr::SimplifyWarning>) -> Result<()>,
) -> Result<()> {
    if output.exists() {
        return Err(format!("workspace output {} already exists", output.display()).into());
    }
    let directory = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let staging = tempfile::tempdir_in(directory)?;
    let project = Packages::new(staging.path(), runtime, name)?;
    let (circuit, mut warnings) = feldera_sql_opt::optimize_classic_workspace(circuit, &mut next)?;
    let (circuit, initializers) =
        feldera_sql_opt::expand_metadata_casts_with_warnings(circuit, &mut next)?;
    warnings.extend(initializers);
    // Closure parameters are local to their operator. Canonical names let identical
    // bodies from separately bound views share one monomorphization.
    let circuit = feldera_sql_opt::share_projection_expressions(circuit, &mut next)?;
    let circuit = feldera_sql_opt::canonicalize_names(circuit, &mut next)?;
    let circuit = crate::statics::hoist_literals(circuit)?;
    let (circuit, facts) = crate::annotate_stream_ids(circuit, crate::HashProfile::Classic)?;
    let mut edit = CircuitEditor::new(circuit);
    let functions = udf::write_sql_functions(&mut edit, &mut next)?;
    let circuit = edit.finish()?;
    let decl = shared_types(&circuit)?;
    let mut globals = format!("{HEADER}{IMPORTS}");
    let mut tuples = Vec::new();
    for (width, definition) in decl.tuples {
        let name = format!("feldera_pipe_tuple{width}");
        let source = format!(
            "#![recursion_limit = \"{}\"]\n{definition}",
            128.max(width * 2)
        );
        project.write(&name, &source, &[])?;
        writeln!(globals, "pub use {name}::Tup{width};")?;
        tuples.push(name);
    }
    globals.push_str(&decl.source);
    globals.push_str("pub mod udf;\npub mod stubs;\npub use udf::*;\n");
    globals.push_str(&functions);
    globals.push_str(STATE);
    let dir = project.write(&project.globals, &globals, &tuples)?;
    fs::write(dir.join("stubs.rs"), udf::udf_stubs(&circuit)?)?;
    fs::write(dir.join("udf.rs"), "")?;
    build_graph(&project, &circuit, facts)?;
    let schema = circuit
        .root()
        .data("metadata")
        .ok_or("missing public schema")?;
    let file = fs::File::create(staging.path().join("schema.json"))?;
    serde_json::to_writer(file, schema)?;
    report(staging.path(), circuit, warnings)?;
    // Reserve the destination after the build succeeds, including for concurrent writers.
    fs::create_dir(output)?;
    fs::rename(staging.path(), output)?;
    Ok(())
}

fn build_graph(
    project: &Packages<'_>,
    circuit: &Circuit,
    facts: feldera_sql_opt::Multiplicities,
) -> Result<()> {
    let mut writer = CircuitWriter {
        circuit,
        locations: Some(Default::default()),
        facts,
        body: String::new(),
        inputs: Vec::new(),
        outputs: Vec::new(),
    };
    let relations = Relations::new(circuit)?;
    let mut wiring = Vec::new();
    let mut slots = HashMap::<OutputPort, u32>::new();
    let mut known = HashMap::<String, usize>::new();
    let mut groups = Vec::new();
    let mut group = Vec::new();
    for (id, op) in circuit.operators() {
        let ports: Vec<_> = op.inputs().collect();
        let kind = op.operator_kind().expect("circuit operator");
        let nested = kind == Op::Nested;
        let mut body = String::new();
        let mut args = Vec::new();
        for (i, &port) in ports.iter().enumerate() {
            let name = if nested {
                stream(circuit, port)?
            } else {
                format!("i{i}")
            };
            writeln!(
                body,
                "    let {name}: {} = state.stream(inputs[{i}]);",
                stream_type(circuit, port)?
            )?;
            args.push(name);
        }
        if kind == Op::Sink {
            let [input] = args.as_slice() else {
                return Err("expected one sink input".into());
            };
            body.push_str(&relations.register(circuit, op, input)?);
        } else {
            if nested {
                writer.nested(id)?;
            } else {
                writer.simple(id, 0, "RootCircuit", &args, Some("persistent_id"))?;
            }
            body.push_str(&writer.body);
            writer.body.clear();
            writer.inputs.clear();
            if kind == Op::SourceMultiset {
                body.push_str(&relations.register(circuit, op, "s0")?);
            }
        }
        let index = match known.get(&body) {
            Some(&index) => index,
            None => {
                let index = known.len();
                let mut factory = body.clone();
                match kind {
                    Op::Sink => (),
                    Op::Nested => {
                        for port in published(circuit, id)? {
                            writeln!(factory, "    state.push({});", stream(circuit, port)?)?;
                        }
                    }
                    _ => factory.push_str("    state.push(s0);\n"),
                }
                known.insert(body, index);
                group.push(factory);
                if group.len() == GROUP_SIZE {
                    groups.push(write_group(project, groups.len(), &group)?);
                    group.clear();
                }
                index
            }
        };
        for value in [index / GROUP_SIZE, index % GROUP_SIZE, ports.len()] {
            wiring.extend_from_slice(&u32::try_from(value)?.to_le_bytes());
        }
        for port in ports {
            let slot = slots
                .get(&port)
                .ok_or("operator input must precede its consumer")?;
            wiring.extend_from_slice(&slot.to_le_bytes());
        }
        // Stream IDs belong to invocations. Embedding them in factory source would
        // recompile identical code once for every distinct upstream graph.
        let hash = op.operator_hash(true)?.unwrap_or("").as_bytes();
        wiring.extend_from_slice(&u32::try_from(hash.len())?.to_le_bytes());
        wiring.extend_from_slice(hash);
        // Store SQL coordinates with the invocation so identical factories at
        // different places in the input still share one monomorphization.
        let sites = writer
            .locations
            .as_mut()
            .expect("workspace locations")
            .get_mut();
        wiring.extend_from_slice(&u32::try_from(sites.len())?.to_le_bytes());
        for (line, column) in sites.drain(..) {
            wiring.extend_from_slice(&u32::try_from(line)?.to_le_bytes());
            wiring.extend_from_slice(&u32::try_from(column)?.to_le_bytes());
        }
        for port in published(circuit, id)? {
            slots.insert(port, u32::try_from(slots.len())?);
        }
    }
    if !group.is_empty() {
        groups.push(write_group(project, groups.len(), &group)?);
    }
    let mut main = format!(
        "{HEADER}{IMPORTS}use {}::*;\nstatic GROUPS: &[&[Factory]] = &[\n",
        project.globals
    );
    for name in &groups {
        writeln!(main, "    {name}::FACTORIES,")?;
    }
    main.push_str("];\n");
    main.push_str(MAIN);
    groups.push(project.globals.clone());
    let src = project.write(&project.main, &main, &groups)?;
    fs::write(src.join("wiring.bin"), wiring)?;
    Ok(())
}

fn published(circuit: &Circuit, id: NodeId) -> Result<Vec<OutputPort>> {
    let op = circuit.node(id).expect("circuit member");
    Ok(match op.operator_kind() {
        Some(Op::Sink) => Vec::new(),
        Some(Op::Nested) => {
            let Some(Field::Array(ports)) = op.field("internalOutputs") else {
                return Err("missing published recursive outputs".into());
            };
            ports
                .iter()
                .enumerate()
                .filter(|(_, p)| OutputPort::from_field(p).is_some())
                .map(|(number, _)| OutputPort {
                    operator: id,
                    number,
                })
                .collect()
        }
        _ => vec![OutputPort {
            operator: id,
            number: 0,
        }],
    })
}

fn write_group(project: &Packages<'_>, index: usize, factories: &[String]) -> Result<String> {
    let name = format!("feldera_pipe_operators_{index}");
    let mut source = format!("{HEADER}{IMPORTS}use {}::*;\n", project.globals);
    let mut names = Vec::new();
    for (i, body) in factories.iter().enumerate() {
        let function = format!("build_{i}");
        writeln!(source,"fn {function}(circuit: &mut RootCircuit, state: &mut BuildState, inputs: &[u32], persistent_id: Option<&str>, locations: &'static [u8]) -> anyhow::Result<()> {{\n{body}    Ok(())\n}}")?;
        names.push(function);
    }
    writeln!(
        source,
        "pub static FACTORIES: &[Factory] = &[{}];",
        names.join(", ")
    )?;
    project.write(&name, &source, std::slice::from_ref(&project.globals))?;
    Ok(name)
}
