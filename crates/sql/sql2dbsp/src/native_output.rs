//! Publish the native library, its public schema and the host's typed UDF bindings together.
use feldera_sql_ir::Circuit;
use std::{error::Error, fs, path::Path};

pub(super) fn bundle(circuit: Circuit, mut next: u64, output: &Path) -> Result<(), Box<dyn Error>> {
    if output.exists() {
        return Err(format!("output directory {} already exists", output.display()).into());
    }
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let staging = tempfile::tempdir_in(parent)?;
    let circuit = feldera_sql_opt::lower_classic_circuit(circuit, &mut next, true)?;
    fs::write(
        staging.path().join("udf_bindings.rs"),
        feldera_sql_codegen::native_udf_bindings(&circuit)?,
    )?;
    let schema = circuit
        .root()
        .data("metadata")
        .ok_or("missing public schema")?;
    serde_json::to_writer(
        fs::File::create_new(staging.path().join("schema.json"))?,
        schema,
    )?;
    let library = staging
        .path()
        .join(format!("circuit.{}", std::env::consts::DLL_EXTENSION));
    feldera_sql_native::compile(circuit, next, &library).map_err(|e| format!("{e:#}"))?;
    // Claim the destination before renaming. A concurrent publisher must keep its own files.
    fs::create_dir(output)?;
    fs::rename(staging.path(), output)?;
    Ok(())
}
