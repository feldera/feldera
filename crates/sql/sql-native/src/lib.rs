//! Ahead-of-time compilation of physical DBSP operators and their row kernels.
//! The shared object owns both the native functions and their circuit manifest.
mod builtin;
mod circuit;
#[cfg(feature = "dbsp-runtime")]
pub mod engine;
mod expression;
mod functions;
mod numeric;
mod object;
mod order;
mod recursive;
mod scalar;
pub use functions::{Function, Kind, Layout};
#[cfg(feature = "runtime")]
pub mod runtime;

use anyhow::{bail, Context, Result};
use feldera_sql_ir::{Circuit, Node, NodeId};
use std::{fs, path::Path, process::Command};

pub use circuit::{CircuitPlan, Extremum, Operation, Operator};
pub use expression::{Binary, Primitive, Value};

fn node(c: &Circuit, id: NodeId) -> Result<&Node> {
    c.node(id)
        .with_context(|| format!("missing circuit node {id:?}"))
}

fn text<'a>(n: &'a Node, key: &str) -> Result<&'a str> {
    n.data(key)
        .and_then(|v| v.as_str())
        .with_context(|| format!("{} requires {key}", n.class()))
}

/// Publish only after every reachable operator has been lowered and the object linked.
pub fn compile(circuit: Circuit, mut next: u64, library: &Path) -> Result<()> {
    let parent = library
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let dir = tempfile::tempdir_in(parent).context("create native linker directory")?;
    let mut edit = feldera_sql_ir::CircuitEditor::new(circuit);
    let definitions = functions::prepare(&mut edit, &mut next)?;
    let (plan, kernels) = circuit::lower(edit.circuit(), &definitions)?;
    drop(edit);
    let bytes = object::emit(plan, kernels)?;
    let object = dir.path().join("circuit.o");
    fs::write(&object, bytes)?;
    let output = dir.path().join("circuit.lib");
    let mut linker = Command::new("cc");
    if cfg!(target_os = "macos") {
        linker.args([
            "-dynamiclib",
            "-Wl,-install_name,@rpath/feldera_circuit.dylib",
        ]);
    } else if cfg!(target_os = "linux") {
        linker.args(["-shared", "-Wl,-z,defs,-z,noexecstack"]);
    } else {
        bail!("native circuit linking requires Linux or macOS");
    }
    let status = linker
        .arg(object)
        .arg("-o")
        .arg(&output)
        .output()
        .context("run host linker")?;
    if !status.status.success() {
        bail!(
            "native linker {}: {}",
            status.status,
            String::from_utf8_lossy(&status.stderr)
        );
    }
    fs::rename(output, library).context("publish native circuit library")
}
