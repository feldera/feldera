//! Build as an example of Forge's udf-native crate. Both inputs are local build artifacts.
use circuit_ir::Program;
use std::{env, fs, path::PathBuf};
use udf_native::NativeUdfLibrary;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<PathBuf> = env::args_os().skip(1).map(PathBuf::from).collect();
    let [directory, library] = args.as_slice() else {
        return Err("expected a Gen-2 artifact directory and a compiled UDF library".into());
    };
    let udfs = NativeUdfLibrary::load(library)?;
    let circuit = fs::read_to_string(directory.join("circuit.json"))?;
    let dataflow = fs::read_to_string(directory.join("dataflow.json"))?;
    let program = Program::from_ir_json_with_udfs(&circuit, &dataflow, &udfs)?;
    println!("{} operators", program.len());
    Ok(())
}
