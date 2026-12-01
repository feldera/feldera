//! Publish the native library and its catalog artifacts together.
use feldera_sql_ir::{timing, Circuit};
use std::{error::Error, fs, path::Path};

pub(super) fn bundle(
    circuit: Circuit,
    mut next: u64,
    output: &Path,
    report: impl FnOnce(
        &Path,
        &Circuit,
        Vec<feldera_sql_expr::SimplifyWarning>,
    ) -> Result<(), Box<dyn Error>>,
) -> Result<(), Box<dyn Error>> {
    if output.exists() {
        return Err(format!("output directory {} already exists", output.display()).into());
    }
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let staging = tempfile::tempdir_in(parent)?;
    let optimize = timing::span("optimize");
    let feldera_sql_codegen::CatalogCircuit {
        circuit, warnings, ..
    } = feldera_sql_codegen::prepare_catalog_circuit(circuit, &mut next)?;
    let circuit = feldera_sql_opt::compact_names(circuit)?;
    drop(optimize);
    circuit.validate()?;

    let _output = timing::span("output");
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
    report(staging.path(), &circuit, warnings)?;
    let library = staging
        .path()
        .join(format!("circuit.{}", std::env::consts::DLL_EXTENSION));
    feldera_sql_native::compile(circuit, next, &library).map_err(|e| format!("{e:#}"))?;
    // Claim the destination before renaming. A concurrent publisher must keep its own files.
    fs::create_dir(output)?;
    fs::rename(staging.path(), output)?;
    Ok(())
}
