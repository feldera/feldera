//! SQL compilation shared by the command-line and in-process drivers.
pub mod diagnostics;

use feldera_sql_rel_model::compilation_context::CompilerOptions;
use serde_json::{Value, json};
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
    fn lower_filtered_array_as_a_lateral_collection() {
        let sql = "CREATE TABLE t(id INT, a BIGINT ARRAY);
            CREATE VIEW v AS SELECT t.id, u.n FROM t CROSS JOIN
            UNNEST(SORT_ARRAY(ARRAY_DISTINCT(ARRAY_COMPACT(ARRAY_FILTER(
                COALESCE(t.a, CAST(ARRAY() AS BIGINT ARRAY)), x -> x > 0))))) AS u(n);";
        let program = feldera_sql_binder::bind_sql("lateral".into(), sql).unwrap();
        let checkpoint = feldera_sql_lower::lower_program(
            &program,
            feldera_sql_lower::Input::Sql(None),
            "test",
            "test",
        )
        .unwrap();
        let circuit = &checkpoint["circuit"];
        feldera_sql_ir::Circuit::from_json(circuit.clone()).unwrap();
        let operators = circuit["allOperators"].as_array().unwrap();
        assert!(
            operators
                .iter()
                .any(|op| op["class"] == "DBSPFlatMapOperator")
        );
        assert!(operators.iter().any(|op| {
            op["provenance"]["relation"]["digest"]
                .as_str()
                .is_some_and(|d| d.contains("(x) -> >(x, 0)"))
        }));
    }

    #[test]
    fn projected_exists_groups_inner_keys_before_the_left_join() {
        use feldera_sql_rel_model::relation_properties::{JoinKind, Properties};
        let sql = "CREATE TABLE a(k INT); CREATE TABLE b(k INT, active BOOLEAN);
            CREATE VIEW v AS SELECT a.k, EXISTS (
                SELECT 1 FROM (SELECT * FROM b) AS r WHERE r.k = a.k AND r.active
            ) AS present FROM a;";
        let program = feldera_sql_binder::bind_sql("exists".into(), sql).unwrap();
        let joins: Vec<_> = program
            .properties
            .relations
            .iter()
            .enumerate()
            .filter(|(_, p)| {
                matches!(
                    p.fields,
                    Properties::Join {
                        join_kind: JoinKind::Left,
                        ..
                    }
                )
            })
            .collect();
        let [(join, _)] = joins.as_slice() else {
            panic!("expected one left join")
        };
        let right = program.producers.relations[*join].inputs[1];
        let keys = program.producers.relations[right as usize].inputs[0];
        assert!(
            matches!(&program.properties.relations[keys as usize].fields,
            Properties::Aggregate { group, calls, .. } if group == &[0] && calls.is_empty())
        );
        let checkpoint = feldera_sql_lower::lower_program(
            &program,
            feldera_sql_lower::Input::Sql(None),
            "test",
            "test",
        )
        .unwrap();
        feldera_sql_ir::Circuit::from_json(checkpoint["circuit"].clone()).unwrap();
    }

    #[test]
    fn array_aggregate_uses_an_owned_accumulator_and_returns_sql_arrays() {
        let sql = "CREATE TABLE samples(bucket INT, n BIGINT);
            CREATE VIEW v AS SELECT bucket, ARRAY_AGG(n) AS entries FROM samples GROUP BY bucket;";
        let program = feldera_sql_binder::bind_sql("arrays".into(), sql).unwrap();
        let s2 = feldera_sql_lower::lower_program(
            &program,
            feldera_sql_lower::Input::Sql(None),
            "t",
            "t",
        )
        .unwrap();
        let ops = s2["circuit"]["allOperators"].as_array().unwrap();
        let agg = ops
            .iter()
            .find(|op| op["class"] == "DBSPStreamAggregateOperator")
            .unwrap();
        let fold = &agg["aggregate"]["aggregates"][0];
        assert_eq!(fold["semigroup"]["name"], "ConcatSemigroup");
        assert_eq!(fold["emptySetResult"]["data"], serde_json::json!([]));
        assert_eq!(fold["increment"]["body"]["arguments"][0]["mut"], true);
        feldera_sql_ir::Circuit::from_json(s2["circuit"].clone()).unwrap();
    }

    #[test]
    fn computed_equality_keys_bind_in_their_own_input_scopes() {
        let sql = "CREATE TABLE l(id INT, a INT ARRAY); CREATE TABLE r(id INT, a INT ARRAY);
            CREATE VIEW v AS SELECT l.id, r.id AS rid FROM l LEFT JOIN r ON l.a[1]=r.a[2];
            CREATE VIEW w AS SELECT l.id, r.id IS NOT DISTINCT FROM NULL AS flag FROM l
                LEFT JOIN r ON ARRAY_FILTER(l.a, id -> id > 1)[1] = r.id;";
        for level in [0, 2] {
            let mut mode = feldera_sql_binder::Engine::Gen2.batch();
            mode.optimization_level = level;
            let program = mode.bind_sql("join".into(), sql).unwrap();
            let s2 = feldera_sql_lower::lower_program(
                &program,
                feldera_sql_lower::Input::Sql(None),
                "t",
                "t",
            )
            .unwrap();
            feldera_sql_ir::Circuit::from_json(s2["circuit"].clone()).unwrap();
        }
    }

    #[test]
    fn lower_nested_string_numeric_and_collection_calls() {
        let sql = "CREATE TABLE t(k INT, s VARCHAR, a INT ARRAY, b BIGINT ARRAY, ts TIMESTAMP);
            CREATE VIEW v AS SELECT
                SUBSTRING(CONCAT(s, '!', s) || REPEAT('0', GREATEST(k, CHAR_LENGTH(s))),
                          1, ROUND(ABS(k + 2), 1)) AS label,
                NULLIF(s, '') AS present,
                EXTRACT(EPOCH FROM TIMESTAMPADD(MILLISECOND,
                    -MOD(EXTRACT(MILLISECOND FROM ts), 1000), ts)) AS seconds,
                ARRAY_SLICE(ARRAY_CONCAT(a, b), 1, 2) AS prefix
            FROM t;";
        for level in [0, 2] {
            let mut mode = feldera_sql_binder::Engine::Gen2.batch();
            mode.optimization_level = level;
            let program = mode.bind_sql("nested".into(), sql).unwrap();
            let checkpoint = feldera_sql_lower::lower_program(
                &program,
                feldera_sql_lower::Input::Sql(None),
                "test",
                "test",
            )
            .unwrap();
            let circuit = &checkpoint["circuit"];
            feldera_sql_ir::Circuit::from_json(circuit.clone()).unwrap();
            let map = circuit["allOperators"]
                .as_array()
                .unwrap()
                .iter()
                .find(|op| {
                    op["class"] == "DBSPMapOperator"
                        && op["provenance"]["relation"]["sql"]
                            .as_str()
                            .is_some_and(|s| s.contains("ARRAY_CONCAT"))
                })
                .unwrap();
            assert_eq!(
                map["function"]["body"]["fields"].as_array().unwrap().len(),
                4
            );
            let sql = map["provenance"]["relation"]["sql"].as_str().unwrap();
            assert!(sql.contains("INTERVAL '0.001' MILLISECOND"));
        }
    }

    #[test]
    fn subscript_nullable_elements_of_a_lambda_parameter() {
        let sql = "CREATE TABLE t(a INT ARRAY ARRAY);
            CREATE VIEW v AS SELECT ARRAY_FILTER(a, xs -> xs[1] > 0) AS retained FROM t;";
        let program = feldera_sql_binder::bind_sql("lambda".into(), sql).unwrap();
        let s2 = feldera_sql_lower::lower_program(
            &program,
            feldera_sql_lower::Input::Sql(None),
            "t",
            "t",
        )
        .unwrap();
        feldera_sql_ir::Circuit::from_json(s2["circuit"].clone()).unwrap();
    }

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
        assert!(
            program.table.type_table.sources[source.0 as usize]
                .text
                .contains("(i +\r\n i)")
        );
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
