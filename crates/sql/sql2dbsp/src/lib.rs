//! SQL compilation shared by the command-line and in-process drivers.
pub mod diagnostics;

use feldera_sql_rel_model::compilation_context::CompilerOptions;
use serde_json::{json, Value};
use std::error::Error;

/// Return an S2 checkpoint on success, or the SQL diagnostics from binding.
pub fn lower_sql(sql: &str, options: CompilerOptions) -> Result<Value, Box<dyn Error>> {
    let id = options
        .io
        .input_file
        .as_deref()
        .unwrap_or("<stdin>")
        .to_owned();
    let program = match feldera_sql_binder::bind_sql_with_options(options, id, sql) {
        Ok(program) => program,
        Err(error) => {
            return Ok(json!({
                "reason": error.to_string(),
                "messages": diagnostics::binding_messages(sql, &error)?,
            }));
        }
    };
    let io = &program.context.options.io;
    Ok(feldera_sql_lower::lower_program(
        &program,
        feldera_sql_lower::Input::Sql(io.input_file.as_deref()),
        &io.dump_producer_commit,
        &io.dump_runtime_abi,
    )?)
}
