use crate::{diagnostics, write_json};
use feldera_sql_ir::Circuit;
use serde_json::{json, Value};
use std::{
    error::Error,
    fs::{self, File},
    io::{BufWriter, Write},
    path::Path,
};

/// Write each artifact before constructing the next one. A WORKER-size
/// circuit and its profiler graph each occupy several gigabytes as JSON trees.
pub(super) fn write(
    directory: &Path,
    graph: &Circuit,
    mut metadata: Value,
) -> Result<(), Box<dyn Error>> {
    let save = |name: &str, value: &Value| -> std::io::Result<()> {
        let mut writer = BufWriter::new(File::create_new(directory.join(name))?);
        write_json(&mut writer, value)?;
        writer.flush()
    };
    let mut writer = BufWriter::new(File::create_new(directory.join("circuit.json"))?);
    graph.write_gen2_json(&mut writer)?;
    writeln!(writer)?;
    writer.flush()?;
    save(
        "schema.json",
        graph
            .root()
            .data("metadata")
            .ok_or("missing public schema")?,
    )?;
    let plan = metadata["calcite_plan"].take();
    let lines = metadata["sources"]["lines"].take();
    drop(metadata);
    if !plan.is_object()
        || !lines
            .as_array()
            .is_some_and(|v| v.iter().all(Value::is_string))
    {
        return Err("Gen-2 dataflow requires a relational plan and source lines".into());
    }
    let mut writer = BufWriter::new(File::create_new(directory.join("dataflow.json"))?);
    writer.write_all(b"{\"calcite_plan\":")?;
    serde_json::to_writer(&mut writer, &plan)?;
    drop(plan);
    writer.write_all(b",\"sources\":")?;
    serde_json::to_writer(&mut writer, &lines)?;
    drop(lines);
    writer.write_all(b",\"mir\":")?;
    graph.write_mir_json(&mut writer)?;
    writer.write_all(b"}\n")?;
    Ok(writer.flush()?)
}

pub(super) fn compile(
    program: feldera_sql_lower::LoweredProgram,
    output: &Path,
) -> Result<(), Box<dyn Error>> {
    if output.exists() {
        return Err(format!("output directory {} already exists", output.display()).into());
    }
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let staging = tempfile::tempdir_in(parent)?;
    let (graph, mut metadata, policy) = program.into_emission_parts();
    let mut next = metadata["next_generated_name"]
        .as_u64()
        .ok_or("missing generated name counter")?;
    let weight = metadata["compiler_weight_variable"]["variable"]
        .as_str()
        .ok_or("missing weight variable")?;
    let (graph, warnings) = feldera_sql_opt::optimize_gen2(graph, &mut next, weight)?;
    let (graph, _) =
        feldera_sql_codegen::annotate_stream_ids(graph, feldera_sql_codegen::HashProfile::Gen2)?;
    let entries = metadata["diagnostics"]["messages"]
        .as_array_mut()
        .ok_or("missing diagnostics")?;
    let mut warnings = warnings
        .into_iter()
        .filter(|w| !policy.suppresses(w.kind))
        .peekable();
    if let Some(first) = warnings.peek().filter(|_| policy.promotes()) {
        return Err(format!("{}: {}", first.kind, first.message).into());
    }
    entries.extend(warnings.map(|w| {
        json!({"range": w.position, "warning": true,
                                                        "type": w.kind, "message": w.message})
    }));
    diagnostics::write(
        BufWriter::new(File::create_new(staging.path().join("diagnostics.json"))?),
        &metadata["diagnostics"]["messages"],
        &metadata["sources"]["lines"],
    )?;
    write(staging.path(), &graph, metadata)?;
    fs::create_dir(output)?;
    fs::rename(staging.path(), output)?;
    Ok(())
}
