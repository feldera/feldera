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

#[cfg(test)]
mod tests {
    use feldera_sql_rel_model::operators::{FunctionBody, OperatorObject};

    #[test]
    fn sql_function_capture_and_call_use_the_declared_parameter() {
        let sql = "CREATE FUNCTION twice(i BIGINT) RETURNS BIGINT AS (i +\r\n i);\n\
                   CREATE TABLE t(i BIGINT NOT NULL); CREATE VIEW v AS SELECT twice(i) AS n FROM t;";
        let program = feldera_sql_binder::bind_sql("function".into(), sql).unwrap();
        let (body, source) =
            program
                .expressions
                .operator_objects
                .iter()
                .find_map(|op| match op {
                    OperatorObject::Function {
                        body:
                            FunctionBody::ObjectSql {
                                root,
                                source:
                                    feldera_sql_rel_model::operators::FunctionSource::Captured {
                                        source,
                                    },
                                ..
                            },
                        ..
                    } => Some((root, source)),
                    _ => None,
                })
                .unwrap();
        assert!(program.table.type_table.sources[source.0 as usize]
            .text
            .contains("(i +\r\n i)"));
        assert!(matches!(
            program.expressions.expressions[body.0 as usize].kind,
            feldera_sql_rel_model::expression_objects::ObjectKind::Call { .. }
        ));
        let s2 = feldera_sql_lower::lower_program(
            &program,
            feldera_sql_lower::Input::Sql(None),
            "test-compiler",
            "test-runtime",
        )
        .unwrap();
        let declarations = s2["circuit"]["declarations"].as_array().unwrap();
        let f = declarations
            .iter()
            .find(|d| d["item"]["function"]["name"] == "twice")
            .unwrap();
        assert_eq!(f["item"]["function"]["parameters"][0]["name"], "i");
        assert_eq!(
            f["item"]["function"]["body"]["class"],
            "DBSPBinaryExpression"
        );
    }
}
