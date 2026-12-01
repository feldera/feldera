//! Forward external SQL functions to the implementation in the pipeline's udf module.
use crate::{identifier, node, text, types::rust_type};
use feldera_sql_ir::{Circuit, Error, Node};
use std::fmt::Write;

const HEADER: &str = include_str!("stubs-header.txt");

pub(super) fn external_functions(circuit: &Circuit) -> Result<Vec<&Node>, Error> {
    let mut functions = Vec::new();
    for id in circuit.root().edges("declarations")? {
        let item = node(circuit, node(circuit, id)?.edge("item")?)?;
        if item.class() != "DBSPFunctionItem" {
            continue;
        }
        let function = node(circuit, item.edge("function")?)?;
        if function.field("body").is_none() {
            functions.push(function);
        }
    }
    Ok(functions)
}

pub fn udf_stubs(circuit: &Circuit) -> Result<String, Error> {
    let mut out = HEADER.to_owned();
    for function in external_functions(circuit)? {
        let name = identifier(text(function, "name")?)?;
        let mut args = Vec::new();
        let mut params = Vec::new();
        for id in function.edges("parameters")? {
            let param = node(circuit, id)?;
            let name = identifier(text(param, "name")?)?;
            params.push(format!(
                "{name}: {}",
                rust_type(circuit, param.edge("type")?)?
            ));
            args.push(name);
        }
        let result = rust_type(circuit, function.edge("returnType")?)?;
        writeln!(out, "pub fn {name}({}) -> {result} {{", params.join(", ")).unwrap();
        let indent = if args.len() > 1 { "\n        " } else { "" };
        writeln!(
            out,
            "    udf::{name}({indent}{})\n}}\n",
            args.join(&format!(",{indent}"))
        )
        .unwrap();
    }
    Ok(out)
}

/// Emit the SQL-defined functions after lowering scalar casts to runtime calls.
/// External functions are supplied by the UDF module.
pub fn sql_functions(circuit: Circuit, mut next_name: u64) -> Result<String, Error> {
    let mut editor = feldera_sql_ir::CircuitEditor::new(circuit);
    let declarations = write_sql_functions(&mut editor, &mut next_name)?;
    Ok(format!(
        "use feldera_sqllib::*;\n#[allow(unused_imports)]\nuse std::cell::LazyCell;\n\n{declarations}"
    ))
}

pub(super) fn write_sql_functions(
    editor: &mut feldera_sql_ir::CircuitEditor,
    next_name: &mut u64,
) -> Result<String, Error> {
    let mut out = String::new();
    for decl in editor.circuit().root().edges("declarations")? {
        let item = editor.node(editor.node(decl)?.edge("item")?)?;
        if item.class() != "DBSPFunctionItem" {
            continue;
        }
        let function = editor.node(item.edge("function")?)?;
        let Some(body) = function.field("body").and_then(|f| f.node_id()) else {
            continue;
        };
        let name = identifier(text(function, "name")?)?;
        let params = function
            .edges("parameters")?
            .into_iter()
            .map(|id| crate::expression::parameter(editor.circuit(), id))
            .collect::<Result<Vec<_>, _>>()?;
        let result = rust_type(editor.circuit(), function.edge("returnType")?)?;
        let expression = editor.expression(body)?;
        let prepared = feldera_sql_expr::prepare_column_default(editor, expression, next_name)?;
        let body = crate::expression::Printer::new(editor.circuit())
            .expression(prepared.into())
            .map_err(|e| Error::new(format!("function {name}: {e}")))?;
        writeln!(
            out,
            "pub fn {name}({}) -> {result} {{\n    {body}\n}}\n",
            params.join(", ")
        )
        .unwrap();
    }
    Ok(out)
}
