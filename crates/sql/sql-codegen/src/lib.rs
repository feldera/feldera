//! Classic DBSP Rust code generation.
#![forbid(unsafe_code)]

mod declarations;
mod expression;
mod handles;
mod native_udf;
pub use handles::{
    rust_handles,
    workspace::{compile as compile_workspace, compile_with_report as compile_workspace_with_report},
};
pub use native_udf::native_udf_bindings;
mod persistent_ids;
mod statics;
pub use persistent_ids::{annotate_stream_ids, HashProfile};
mod table_ids;
pub use table_ids::annotate_table_ids;
mod types;
mod udf;

pub use udf::{sql_functions, udf_stubs};

use feldera_sql_ir::{Circuit, Error, Node, NodeId};

fn node(circuit: &Circuit, id: NodeId) -> Result<&Node, Error> {
    circuit
        .node(id)
        .ok_or_else(|| Error::new(format!("missing circuit node {id:?}")))
}

fn text<'a>(node: &'a Node, name: &str) -> Result<&'a str, Error> {
    node.data(name)
        .and_then(|v| v.as_str())
        .ok_or_else(|| Error::new(format!("{} requires a string in {name}", node.class())))
}

fn identifier(name: &str) -> Result<String, Error> {
    let mut chars = name.chars();
    if !chars
        .next()
        .is_some_and(|c| c == '_' || unicode_ident::is_xid_start(c))
        || !chars.all(unicode_ident::is_xid_continue)
        || matches!(name, "_" | "crate" | "self" | "Self" | "super")
    {
        return Err(Error::new(format!(
            "cannot emit {name:?} as a Rust identifier"
        )));
    }
    // Raw identifiers preserve the external symbol when SQL uses a Rust keyword.
    Ok(
        if matches!(
            name,
            "as" | "async"
                | "await"
                | "break"
                | "const"
                | "continue"
                | "dyn"
                | "else"
                | "enum"
                | "extern"
                | "false"
                | "fn"
                | "for"
                | "if"
                | "impl"
                | "in"
                | "let"
                | "loop"
                | "match"
                | "mod"
                | "move"
                | "mut"
                | "pub"
                | "ref"
                | "return"
                | "static"
                | "struct"
                | "trait"
                | "true"
                | "type"
                | "unsafe"
                | "use"
                | "where"
                | "while"
                | "abstract"
                | "become"
                | "box"
                | "do"
                | "final"
                | "gen"
                | "macro"
                | "override"
                | "priv"
                | "try"
                | "typeof"
                | "unsized"
                | "virtual"
                | "yield"
        ) {
            format!("r#{name}")
        } else {
            name.to_owned()
        },
    )
}

/// Emit a typed DBSP circuit from the front end's snapshot graph in memory.
pub fn compile_rust_handles(circuit: Circuit, next: u64) -> Result<String, Error> {
    compile_rust_handles_with_profile(circuit, next, false)
}

/// The incremental profile preserves the caller's configured transaction step size.
pub fn compile_rust_handles_with_profile(
    circuit: Circuit,
    mut next: u64,
    incremental: bool,
) -> Result<String, Error> {
    let (circuit, facts) = prepare_handles_circuit(circuit, &mut next)?;
    let mut editor = feldera_sql_ir::CircuitEditor::new(circuit);
    let declarations = udf::write_sql_functions(&mut editor, &mut next)?;
    handles::emit_handles(editor.circuit(), Some(&declarations), incremental, facts)
}

/// Optimize and name streams for a program exposed through typed handles.
pub fn prepare_handles_circuit(
    circuit: Circuit,
    next: &mut u64,
) -> Result<(Circuit, feldera_sql_opt::Multiplicities), Error> {
    let circuit = feldera_sql_opt::lower_for_rust_handles(circuit, next)?;
    prepare_classic_expressions(circuit, next)
}

pub struct CatalogCircuit {
    pub circuit: Circuit,
    pub multiplicities: feldera_sql_opt::Multiplicities,
    pub warnings: Vec<feldera_sql_expr::SimplifyWarning>,
}

/// Prepare the same physical streams and checkpoint identities for both catalog backends.
pub fn prepare_catalog_circuit(circuit: Circuit, next: &mut u64) -> Result<CatalogCircuit, Error> {
    let (circuit, mut warnings) = feldera_sql_opt::optimize_classic_workspace(circuit, next)?;
    let (circuit, initializers) =
        feldera_sql_opt::expand_metadata_casts_with_warnings(circuit, next)?;
    warnings.extend(initializers);
    let (circuit, multiplicities) = prepare_classic_expressions(circuit, next)?;
    Ok(CatalogCircuit {
        circuit,
        multiplicities,
        warnings,
    })
}

fn prepare_classic_expressions(
    circuit: Circuit,
    next: &mut u64,
) -> Result<(Circuit, feldera_sql_opt::Multiplicities), Error> {
    let circuit = feldera_sql_opt::share_projection_expressions(circuit, next)?;
    let circuit = feldera_sql_opt::canonicalize_names(circuit, next)?;
    let circuit = statics::hoist_literals(circuit)?;
    annotate_stream_ids(circuit, HashProfile::Classic)
}
