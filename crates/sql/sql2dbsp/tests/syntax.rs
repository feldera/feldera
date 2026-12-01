use std::{
    io::Write,
    process::{Command, Output, Stdio},
};

fn invoke(mode: &str, source: &str) -> Output {
    invoke_with_args(&[mode, "-"], source)
}

fn invoke_with_args(args: &[&str], source: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(source.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn a_join_filters_the_window_before_projecting_away_its_sort_key() {
    let sql = "CREATE TABLE orders(k INT, x BIGINT, y BIGINT);
        CREATE TABLE accepted(k INT);
        CREATE VIEW v AS SELECT s.k, s.x FROM
          (SELECT o.*, ROW_NUMBER() OVER(PARTITION BY o.k ORDER BY COALESCE(o.y, -1) DESC) AS rn
           FROM orders o) s JOIN accepted a ON a.k = s.k WHERE s.rn = 1;";
    let output = invoke("--emit-plan", sql);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let plan: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let relations = plan["v"]["rels"].as_array().unwrap();
    let window = &relations[2];
    let filter = &relations[3];
    let project = &relations[4];
    assert_eq!(window["relOp"], "LogicalWindow");
    assert_eq!(filter["relOp"], "LogicalFilter");
    assert_eq!(filter["inputs"][0], window["id"]);
    assert_eq!(project["inputs"][0], filter["id"]);
    assert_eq!(project["fields"], serde_json::json!(["k", "x", "y", "rn"]));
    assert_eq!(relations[6]["inputs"][0], project["id"]);
}

#[test]
fn emits_a_batch_circuit_with_sql_and_external_functions() {
    let sql = "CREATE FUNCTION bump(x INT) RETURNS INT AS x + 1;
               CREATE FUNCTION adjust(x INT) RETURNS INT;
               CREATE TABLE t(k INT NOT NULL, v INT);
               CREATE MATERIALIZED VIEW totals AS
                 SELECT k, SUM(bump(adjust(v))) AS total FROM t GROUP BY k;";
    let output = invoke("--emit-rust-handles", sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rust = String::from_utf8(output.stdout).unwrap();
    for required in [
        "pub fn circuit(",
        "with_step_size(StepSize::FullSteps)",
        "pub fn bump(",
        "pub mod udf;",
        ".aggregate_linear_postprocess_persistent(",
        ".accumulate_output_persistent(",
    ] {
        assert!(rust.contains(required), "missing {required}");
    }
    let stubs = invoke("--emit-udf-stubs", sql);
    assert!(stubs.status.success());
    let stubs = String::from_utf8(stubs.stdout).unwrap();
    assert!(stubs.contains("pub fn adjust("));
    assert!(!stubs.contains("pub fn bump("));
}

#[test]
fn interval_arithmetic_selects_unit_qualified_casts() {
    let output = invoke(
        "--emit-rust-handles",
        "CREATE TABLE t(ts TIMESTAMP, ts2 TIMESTAMP, x INT NOT NULL, f DOUBLE NOT NULL);
         CREATE VIEW v AS SELECT ts + INTERVAL '1' DAY * f AS d,
             ts + INTERVAL '1' YEAR * x AS y, TIMESTAMPDIFF(DAY, ts, ts2) AS diff FROM t;",
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rust = String::from_utf8(output.stdout).unwrap();
    for function in [
        "cast_to_ShortInterval_DAYS_ShortInterval",
        "cast_to_LongInterval_YEARS_LongInterval",
        "cast_to_i32N_ShortInterval_DAYSN",
    ] {
        assert!(rust.contains(function), "missing {function}");
    }
}

#[test]
fn recursive_edges_consume_deltas_inside_the_fixed_point() {
    let output = invoke("--emit-rust-handles",
        "CREATE TABLE edge(src INT NOT NULL, dst INT NOT NULL);
         DECLARE RECURSIVE VIEW reach(src INT NOT NULL, dst INT NOT NULL);
         CREATE MATERIALIZED VIEW reach AS SELECT src, dst FROM edge UNION
           SELECT reach.src, edge.dst FROM reach JOIN edge ON reach.dst = edge.src;");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let code = String::from_utf8(output.stdout).unwrap();
    let (_, body) = code.split_once("circuit.recursive(").unwrap();
    let (body, parent) = body.split_once("})?;").unwrap();
    assert!(body.contains(".join("));
    assert!(body.contains(".delta0(circuit)"));
    assert!(!body.contains(".integrate()"));
    // Stateful readers copy the feedback stream ID when the fixed point is constructed.
    let feedback = "4d0fc9b3bfea0ace3bf178d10f2abd6cac9408a3754e27d83bd4b4e99d947c88";
    assert!(body.find(feedback).unwrap() < body.find(".map_index(").unwrap());
    assert!(parent.contains("87709ab45ee042f1977dec27f569798210cb67f5fc2f3b6777ceec60c4aeeb47.export"));
}

#[test]
fn engine_selection_survives_detached_lowering() {
    let sql = "CREATE VIEW v AS SELECT 1 AS value;";
    let run = |args: &[&str], input: &str| {
        let output = invoke_with_args(args, input);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()
    };
    let default = run(&["--emit-s1", "-"], sql);
    for (engine, gen2) in [("gen2", true), ("classic", false)] {
        let bound = run(&["--engine", engine, "--emit-s1", "-"], sql);
        assert_eq!(bound["context"]["options"]["ioOptions"]["gen2"], gen2);
        if gen2 {
            assert_eq!(bound, default);
        }
        let input = bound.to_string();
        let resumed = run(&["--lower-s1", "build", "abi", "-"], &input);
        let direct = run(&["--engine", engine, "--emit-s2", "build", "abi", "-"], sql);
        assert_eq!(resumed, direct);
        assert_eq!(resumed["options"]["ioOptions"]["gen2"], gen2);
    }
    let bound = run(&["-i", "--engine", "classic", "--emit-s1", "-"], sql);
    assert_eq!(
        bound["context"]["options"]["languageOptions"]["incrementalize"],
        true
    );
    let resumed = run(&["--lower-s1", "build", "abi", "-"], &bound.to_string());
    let direct = run(
        &[
            "--engine",
            "classic",
            "-i",
            "--emit-s2",
            "build",
            "abi",
            "-",
        ],
        sql,
    );
    assert_eq!(resumed, direct);
    assert_eq!(direct["options"]["languageOptions"]["incrementalize"], true);
    assert_eq!(direct["circuit"]["incremental"], false);
    assert_eq!(
        invoke_with_args(&["-i", "--lower-s1", "build", "abi", "-"], "")
            .status
            .code(),
        Some(2)
    );
    let invalid = invoke_with_args(
        &["--engine", "classic", "--lower-s1", "build", "abi", "-"],
        "",
    );
    assert_eq!(invalid.status.code(), Some(2));
}

#[test]
fn lenient_keys_preserve_declarations_and_normalize_the_catalog() {
    let sql = "CREATE TABLE t(a DECIMAL(7,2) NULL, b REAL, PRIMARY KEY(b,a)); CREATE VIEW v AS SELECT * FROM t;";
    let run = |args: &[&str], input: &str| {
        let output = invoke_with_args(args, input);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()
    };

    let strict = run(&["--preview", "-"], sql);
    let messages = strict["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 3);
    assert_eq!(messages[0]["error_type"], "PRIMARY KEY cannot be nullable");
    assert_eq!(
        messages[0]["message"],
        "PRIMARY KEY column 'a' has type DECIMAL(7, 2), which is nullable"
    );
    assert_eq!(
        (
            messages[0]["start_column"].as_u64(),
            messages[0]["end_column"].as_u64()
        ),
        (Some(18), Some(29))
    );
    assert_eq!(messages[2]["message"], "aborting.");
    assert!(messages.iter().all(|m| m["warning"] == false));

    let preview = run(&["--lenient", "--preview", "-"], sql);
    let table = &preview["schema"]["inputs"][0];
    assert!(
        table["fields"]
            .as_array()
            .unwrap()
            .iter()
            .all(|f| f["columntype"]["nullable"] == false)
    );
    let warnings = preview["messages"].as_array().unwrap();
    assert_eq!(warnings.len(), 3);
    assert!(warnings.iter().all(|m| m["warning"] == true));
    assert_eq!(warnings[2]["error_type"], "Floating point equality");
    assert_eq!(warnings[2]["start_column"], 45);
    let bound = run(&["--lenient", "--emit-s1", "-"], sql);
    let direct = run(&["--lenient", "--emit-s2", "build", "abi", "-"], sql);
    assert_eq!(direct["options"]["languageOptions"]["lenient"], true);
    assert_eq!(
        run(&["--lower-s1", "build", "abi", "-"], &bound.to_string()),
        direct
    );
}

#[test]
fn lenient_mode_keeps_errors_for_invalid_defaults_keys_and_view_columns() {
    let cases = [
        (
            "CREATE TABLE t(a INT PRIMARY KEY DEFAULT NULL);",
            "Illegal value",
            1,
        ),
        (
            "CREATE TABLE t(a MAP<INT,VARCHAR> PRIMARY KEY);",
            "Illegal PRIMARY KEY type",
            1,
        ),
        ("CREATE VIEW v(a,a) AS SELECT 1,2;", "Duplicate column", 2),
    ];
    for (sql, class, index) in cases {
        let output = invoke_with_args(&["--lenient", "--preview", "-"], sql);
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["status"], "error", "{sql}");
        assert_eq!(result["messages"][index]["error_type"], class);
        assert_eq!(
            result["messages"][index]["warning"],
            class == "Duplicate column"
        );
    }
    let sql = r#"CREATE VIEW v("a", "A") AS SELECT 1,2;"#;
    let output = invoke_with_args(&["--lenient", "--schema", "-"], sql);
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let fields = &result["outputs"].as_array().unwrap().last().unwrap()["fields"];
    assert_eq!(fields[0]["name"], "a");
    assert_eq!(fields[0]["case_sensitive"], true);
    assert_eq!(fields[1]["name"], "A");
}

#[test]
fn pipeline_profile_retains_input_and_workspace_options_on_replay() {
    let sql = "CREATE TABLE spare(x INT); CREATE VIEW v AS SELECT 1;";
    let args = [
        "--engine",
        "classic",
        "--pipeline-profile",
        "--workspace",
        "pipeline",
        "/runtime folder",
        "--bind-submissions",
        "-",
    ];
    let request =
        serde_json::json!({"id": "test", "submissions": [{"sql": sql, "batch": 0, "many": true}]});
    let bound = invoke_with_args(&args, &request.to_string());
    assert!(
        bound.status.success(),
        "{}",
        String::from_utf8_lossy(&bound.stderr)
    );
    let s2 = invoke_with_args(
        &["--lower-s1", "build", "abi", "-"],
        std::str::from_utf8(&bound.stdout).unwrap(),
    );
    assert!(
        s2.status.success(),
        "{}",
        String::from_utf8_lossy(&s2.stderr)
    );
    let s2: serde_json::Value = serde_json::from_slice(&s2.stdout).unwrap();
    let options = &s2["options"];
    for flag in [
        "incrementalize",
        "generateInputForEveryTable",
        "ignoreOrderBy",
    ] {
        assert_eq!(options["languageOptions"][flag], true);
    }
    assert_eq!(options["ioOptions"]["multiCrates"], true);
    assert_eq!(options["ioOptions"]["emitJsonErrors"], true);
    assert_eq!(options["ioOptions"]["runtimePath"], "/runtime folder");
    assert_eq!(
        invoke_with_args(
            &[
                "--engine",
                "gen2",
                "--workspace",
                "pipeline",
                "/runtime",
                "--emit-s1",
                "-"
            ],
            ""
        )
        .status
        .code(),
        Some(2)
    );
}

#[test]
fn checks_full_submissions_and_reports_the_original_error_line() {
    let valid = invoke("--check-syntax", "CREATE TABLE readings (sensor INT, temp INT);\nCREATE VIEW hot AS SELECT sensor FROM readings WHERE temp > 20;");
    assert!(
        valid.status.success(),
        "{}",
        String::from_utf8_lossy(&valid.stderr)
    );
    let invalid = invoke(
        "--check-syntax",
        "CREATE TABLE readings (sensor INT);\nSELECT (",
    );
    assert_eq!(invalid.status.code(), Some(1));
    let error = String::from_utf8(invalid.stderr).unwrap();
    assert!(
        error.contains("<stdin>") && error.contains("Line: 2"),
        "{error}"
    );
}

#[test]
fn preview_locates_incompatible_array_element_types() {
    let source = "CREATE TABLE t(a SMALLINT ARRAY, b INT ARRAY);\nCREATE VIEW v AS SELECT ((ARRAYS_OVERLAP(\n  a,b))) FROM t;";
    let output = invoke("--preview", source);
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["status"], "error");
    let message = &result["messages"][0];
    assert_eq!(message["error_type"], "Compilation error");
    assert_eq!(message["start_line_number"], 2);
    assert_eq!(message["start_column"], 25);
    assert_eq!(message["end_line_number"], 3);
    assert_eq!(message["end_column"], 8);
}

#[test]
fn advisory_preview_distinguishes_sql_errors_from_unsupported_programs() {
    let preview = |sql| {
        let output = invoke("--preview", sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["advisory"], true);
        result
    };
    let valid = preview("CREATE MATERIALIZED VIEW v AS SELECT 3 AS x;");
    assert_eq!(valid["status"], "bound");
    assert_eq!(valid["schema"]["outputs"][1]["materialized"], true);
    let decimals = preview("CREATE TABLE t(\n  n NUMERIC, m NUMBER, d DECIMAL(8,2));");
    assert_eq!(decimals["status"], "bound");
    let warnings = decimals["messages"].as_array().unwrap();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0]["warning"], true);
    assert_eq!(
        warnings[0]["error_type"],
        "DECIMAL precision and scale unspecified"
    );
    assert_eq!(warnings[0]["start_line_number"], 2);
    assert_eq!(warnings[0]["start_column"], 5);
    assert!(warnings[0]["snippet"].as_str().unwrap().contains("^^^^^^^"));
    for (sql, class) in [
        ("CREATE TABLE t(x INT(10))", "Error parsing SQL"),
        ("CREATE TABLE sqrt(x INT);", "Reserved name"),
    ] {
        let error = preview(sql);
        assert_eq!(error["status"], "error");
        assert_eq!(error["messages"][0]["error_type"], class);
        assert!(error["messages"][0]["snippet"]
            .as_str()
            .unwrap()
            .contains('^'));
    }
    let unsupported = preview("CREATE VIEW v AS SELECT * FROM a JOIN b ON a.x = b.x;");
    assert_eq!(unsupported["status"], "unsupported");
    assert!(unsupported["reason"].is_string());
    assert_eq!(unsupported["messages"], serde_json::json!([]));
}

#[test]
fn join_predicate_pushdown_respects_the_optimization_level() {
    use serde_json::Value;

    let sql = "CREATE TABLE l(k INT, x INT); CREATE TABLE r(k INT, y INT);
               CREATE VIEW v AS SELECT l.x, r.y FROM l JOIN r
               ON l.k = r.k AND r.y > 0 WHERE l.x > 0;";
    for level in ["0", "1", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s1", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let program: Value = serde_json::from_slice(&output.stdout).unwrap();
        let relations = program["producers"]["relations"].as_array().unwrap();
        let node = |id: &Value| &relations[id.as_u64().unwrap() as usize];
        let project = relations
            .iter()
            .find(|r| r["form"] == "LogicalProject")
            .unwrap();
        let input = node(&project["inputs"][0]);
        let join = if level == "2" {
            input
        } else {
            assert_eq!(input["form"], "LogicalFilter");
            node(&input["inputs"][0])
        };
        assert_eq!(join["form"], "LogicalJoin");
        for id in join["inputs"].as_array().unwrap() {
            let expected = if level == "2" {
                "LogicalFilter"
            } else {
                "LogicalTableScan"
            };
            assert_eq!(node(id)["form"], expected);
        }
    }
}

#[test]
fn projected_join_predicate_keeps_its_input_alias_scope() {
    let sql = "CREATE TABLE l(k INT, x INT NOT NULL); CREATE TABLE r(k INT NOT NULL, y INT);
               CREATE VIEW v AS SELECT r.y, l.x FROM l LEFT JOIN r ON r.y IS NULL WHERE r.k=3;";
    let output = invoke_with_args(&["--emit-s2", "test", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let operators = checkpoint["circuit"]["allOperators"].as_array().unwrap();
    let origins: Vec<_> = operators
        .iter()
        .map(|op| &op["provenance"]["relation"])
        .collect();
    let filter = origins
        .iter()
        .find(|rel| {
            rel["digest"]
                .as_str()
                .is_some_and(|s| s.starts_with("LogicalFilter.(input=LogicalProject"))
        })
        .unwrap();
    let join = origins
        .iter()
        .find(|rel| {
            rel["digest"]
                .as_str()
                .is_some_and(|s| s.starts_with("LogicalJoin."))
        })
        .unwrap();
    assert!(filter["sql"]
        .as_str()
        .unwrap()
        .contains(") AS `t1`\nWHERE `k` = 3"));
    assert!(join["sql"]
        .as_str()
        .unwrap()
        .contains(") AS `t2`\nWHERE `k` = 3) AS `t3`"));
}

#[test]
fn impossible_outer_join_uses_the_nullable_input_only_when_projected() {
    let tables = "CREATE TABLE l(b BOOLEAN, n INT); CREATE TABLE r(b BOOLEAN, n INT);";
    for (column, expected_join) in [("l.b", false), ("r.b", true)] {
        let sql = format!(
            "{tables} CREATE VIEW v AS SELECT {column} FROM l LEFT JOIN r ON l.b AND l.b IS NULL;"
        );
        let output = invoke("--emit-s1", &sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let relations = program["producers"]["relations"].as_array().unwrap();
        for form in ["LogicalJoin", "LogicalValues"] {
            assert_eq!(
                relations.iter().any(|r| r["form"] == form),
                expected_join,
                "{sql}"
            );
        }
    }
}

#[test]
fn derived_projection_pruning_preserves_shared_defaults_and_later_views() {
    let sql = "CREATE TABLE t(k INT DEFAULT 7, x INT NOT NULL);
               CREATE VIEW v AS WITH c AS (SELECT x+1 AS extra,k FROM t) SELECT k FROM c;
               CREATE TABLE u(n INT DEFAULT 7);
               CREATE VIEW w AS SELECT COUNT(*) AS n FROM (SELECT x,k FROM t) AS c;";
    for level in ["0", "1", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s1", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let relations = program["producers"]["relations"].as_array().unwrap();
        let aggregate = relations
            .iter()
            .find(|r| r["form"] == "LogicalAggregate")
            .unwrap();
        assert_eq!(
            relations[aggregate["inputs"][0].as_u64().unwrap() as usize]["form"],
            "LogicalTableScan"
        );
        let defaults: Vec<_> = program["catalog"]["schemas"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|schema| matches!(schema["name"]["name"].as_str(), Some("t" | "u")))
            .map(|schema| {
                let site = schema["values"].as_u64().unwrap() as usize;
                let root = program["expressions"]["value_uses"][site]["roots"][0]
                    .as_u64()
                    .unwrap() as usize;
                assert_eq!(
                    program["expressions"]["expressions"][root]["kind"]["literal"]["value"]
                        ["value"],
                    "7"
                );
                root
            })
            .collect();
        assert_eq!(defaults.len(), 2);
        assert_eq!(defaults[0], defaults[1]);
    }
}

#[test]
fn chained_projection_aliases_follow_the_surviving_filter_columns() {
    for (field, keeps_aliases) in [("a", true), ("b", false)] {
        let sql = format!(
            "CREATE TABLE t(k INT, x INT NOT NULL);
             CREATE VIEW v AS WITH c AS (SELECT k,x FROM t WHERE k=2),
                                   d AS (SELECT x AS a,k AS b FROM c)
                              SELECT {field} FROM d;"
        );
        for level in ["0", "1", "2"] {
            let output = invoke_with_args(&["-O", level, "--emit-s1", "-"], &sql);
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            let relations = program["properties"]["relations"].as_array().unwrap();
            let project = relations
                .iter()
                .find(|r| r["fields"]["kind"] == "project")
                .unwrap();
            let aliases: Vec<_> = project["metadata"]["hints"]
                .as_array()
                .unwrap()
                .iter()
                .map(|hint| hint["list"][0].as_str().unwrap())
                .collect();
            if level == "2" && !keeps_aliases {
                assert!(aliases.is_empty());
            } else {
                assert_eq!(aliases, ["c", "d"]);
            }
        }
    }
}

#[test]
fn filtered_aggregate_folds_the_composed_comparison_at_level_two() {
    let sql = "CREATE TABLE t(k INT, x INT NOT NULL);
               CREATE VIEW v AS SELECT MAX(a) FILTER (WHERE b>1) AS n
               FROM (SELECT x AS a,k+2 AS b FROM t WHERE k=2) c;";
    for level in ["0", "1", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s1", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let relations = program["properties"]["relations"].as_array().unwrap();
        let project = relations
            .iter()
            .position(|r| r["fields"]["kind"] == "project")
            .unwrap();
        let graph = &program["expressions"];
        let filter = graph["relation_uses"][project]["roots"][1]
            .as_u64()
            .unwrap() as usize;
        let kind = &graph["expressions"][filter]["kind"];
        if level == "2" {
            assert_eq!(kind["literal"]["value"]["value"], true);
            assert_eq!(
                relations[project]["metadata"]["hints"],
                serde_json::json!([])
            );
        } else {
            assert_eq!(kind["kind"], "call");
        }
    }
}

#[test]
fn composing_without_folding_preserves_the_derived_alias() {
    for (outer, keeps_alias) in [("a+b", true), ("a/0", true), ("a+1", false)] {
        let sql = format!(
            "CREATE TABLE t(k INT);
            CREATE VIEW v AS SELECT {outer} AS n FROM (SELECT 1 AS a,k AS b FROM t) c;"
        );
        let output = invoke_with_args(&["-O", "2", "--emit-s1", "-"], &sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let project = program["properties"]["relations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["fields"]["kind"] == "project")
            .unwrap();
        let aliases = project["metadata"]["hints"].as_array().unwrap();
        assert_eq!(
            aliases.first().and_then(|h| h["list"][0].as_str()),
            keeps_alias.then_some("c")
        );
    }
}

#[test]
fn division_by_zero_defers_sibling_folds_across_merged_projections() {
    let sql = "CREATE TABLE t(k INT);
               CREATE VIEW v AS SELECT 1+1 AS n, a/0 AS m
               FROM (SELECT a+1 AS a FROM (SELECT 1 AS a FROM t) d) c;";
    let output = invoke_with_args(&["-O", "2", "--emit-s1", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let project = program["properties"]["relations"]
        .as_array()
        .unwrap()
        .iter()
        .position(|r| r["fields"]["kind"] == "project")
        .unwrap();
    let graph = &program["expressions"];
    let roots = graph["relation_uses"][project]["roots"].as_array().unwrap();
    let call = |id: &serde_json::Value| {
        let kind = &graph["expressions"][id.as_u64().unwrap() as usize]["kind"];
        let op = &graph["operators"][kind["operator"].as_u64().unwrap() as usize];
        let name = &graph["operator_objects"][op["object"].as_u64().unwrap() as usize]["key"];
        (name, &kind["arguments"])
    };
    assert_eq!(call(&roots[0]).0, "SqlStdOperatorTable.CHECKED_PLUS");
    let (divide, operands) = call(&roots[1]);
    assert_eq!(divide, "SqlStdOperatorTable.CHECKED_DIVIDE");
    assert_eq!(call(&operands[0]).0, "SqlStdOperatorTable.CHECKED_PLUS");
}

#[test]
fn count_over_a_values_cte_preserves_duplicate_rows() {
    let sql = "CREATE VIEW v AS WITH c AS (SELECT * FROM (VALUES (1,2),(1,4),(2,4)) t(k,x))
               SELECT COUNT(*) AS n FROM c;";
    for level in ["0", "1", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s1", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let values = program["properties"]["relations"]
            .as_array()
            .unwrap()
            .iter()
            .position(|r| r["fields"]["kind"] == "values")
            .unwrap();
        assert_eq!(
            program["properties"]["relations"][values]["fields"]["tuples"],
            3
        );
        let graph = &program["expressions"];
        let roots = graph["relation_uses"][values]["roots"].as_array().unwrap();
        assert_eq!(roots.len(), 3);
        for root in roots {
            assert_eq!(
                graph["expressions"][root.as_u64().unwrap() as usize]["kind"]["literal"]["value"]
                    ["value"],
                "0"
            );
        }
    }
}

#[test]
fn between_in_a_join_shares_its_value_operand() {
    let sql = "CREATE TABLE a(lo TIMESTAMP, hi TIMESTAMP); CREATE TABLE b(t TIMESTAMP);                CREATE VIEW v AS SELECT b.t FROM a, b WHERE b.t BETWEEN a.lo AND a.hi;";
    let result = invoke("--emit-s1", sql);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let program: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let graph = &program["expressions"];
    let calls = graph["expressions"].as_array().unwrap();
    let join = program["producers"]["relations"]
        .as_array()
        .unwrap()
        .iter()
        .position(|r| r["form"] == "LogicalJoin")
        .unwrap();
    let root = graph["relation_uses"][join]["roots"][0].as_u64().unwrap() as usize;
    let bounds = calls[root]["kind"]["arguments"].as_array().unwrap();
    assert_eq!(bounds.len(), 2);
    let arguments = |bound: &serde_json::Value| {
        calls[bound.as_u64().unwrap() as usize]["kind"]["arguments"]
            .as_array()
            .unwrap()
    };
    let low = arguments(&bounds[0]);
    let high = arguments(&bounds[1]);
    assert_eq!(low[0], high[0]);
    assert_ne!(low[1], high[1]);
}

#[test]
fn join_diagnostics_point_to_the_condition_or_ambiguous_column() {
    let tables = "CREATE TABLE l(k ROW(i INT)); CREATE TABLE r(k ROW(i INT));";
    for (query, class, token, count) in [
        (
            "SELECT * FROM l JOIN r ON l.k = r.k",
            "Unsupported comparison",
            "l.k = r.k",
            2,
        ),
        (
            "SELECT ((k)) FROM l CROSS JOIN r",
            "Compilation error",
            "((k))",
            1,
        ),
        (
            "SELECT * FROM l a CROSS JOIN r a",
            "Compilation error",
            "r a",
            1,
        ),
    ] {
        let sql = format!("{tables}\nCREATE VIEW v AS {query};");
        let output = invoke("--preview", &sql);
        let preview: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(preview["status"], "error", "{query}");
        let messages = preview["messages"].as_array().unwrap();
        assert_eq!(messages.len(), count, "{query}");
        let message = &messages[0];
        assert_eq!(message["error_type"], class);
        assert_eq!(message["start_line_number"], 2);
        let column = sql.lines().nth(1).unwrap().find(token).unwrap() + 1;
        assert_eq!(message["start_column"], column);
        assert_eq!(message["end_column"], column + token.len() - 1);
    }
}

#[test]
fn preview_preserves_public_column_names_and_primary_key_order() {
    let sql = "CREATE TABLE t(a INT NOT NULL, PRIMARY KEY (b, a), b INT NOT NULL);
               CREATE LOCAL VIEW swapped(left_col, right_col) AS SELECT b, a FROM t;
               CREATE VIEW result AS SELECT right_col FROM swapped;";
    let output = invoke("--preview", sql);
    let preview: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(preview["status"], "bound");
    let table = &preview["schema"]["inputs"][0];
    assert_eq!(table["primary_key"], serde_json::json!(["a", "b"]));
    let public = &preview["schema"]["outputs"][1];
    assert_eq!(public["fields"][0]["name"], "right_col");
    for invalid in [
        "CREATE TABLE t(a INT, PRIMARY KEY (a));",
        "CREATE TABLE t(a INT NOT NULL, PRIMARY KEY (missing));",
        "CREATE TABLE t(a INT NOT NULL PRIMARY KEY, PRIMARY KEY (a));",
        "CREATE TABLE t(a INT NOT NULL, PRIMARY KEY (a, a));",
        "CREATE VIEW v(a, b) AS SELECT 1;",
        "CREATE TABLE t(x INT, y INT); CREATE VIEW v(a, a) AS SELECT x, y FROM t;",
    ] {
        assert!(!invoke("--schema", invalid).status.success(), "{invalid}");
    }
}

#[test]
fn insert_array_retains_its_element_values_and_source_range() {
    let sql = "CREATE TABLE t(v BIGINT ARRAY);\nINSERT INTO t VALUES (ARRAY [5, -2, 5]);";
    let output = invoke("--emit-s1", sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let graph = &program["expressions"];
    let expressions = graph["expressions"].as_array().unwrap();
    let array = expressions
        .iter()
        .find(|e| e["kind"]["kind"] == "call")
        .unwrap();
    let operator = array["kind"]["operator"].as_u64().unwrap() as usize;
    let object = graph["operators"][operator]["object"].as_u64().unwrap() as usize;
    assert_eq!(
        graph["operator_objects"][object]["key"],
        "SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR"
    );
    let position = &array["position"]["position"];
    assert_eq!(position["line"], 2);
    assert_eq!(position["column"], 23);
    assert_eq!(position["end_column"], 38);
    let values: Vec<_> = array["kind"]["arguments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| {
            expressions[arg.as_u64().unwrap() as usize]["kind"]["literal"]["value"]["value"]
                .as_str()
                .unwrap()
        })
        .collect();
    assert_eq!(values, ["5", "-2", "5"]);
    assert!(!invoke(
        "--emit-s1",
        "CREATE TABLE t(v INT); INSERT INTO t VALUES (ARRAY[1]);"
    )
    .status
    .success());
}

#[test]
fn supplementary_literals_share_the_operator_but_keep_their_positions() {
    use serde_json::Value;
    let sql = "CREATE VIEW v AS SELECT 'é' AS a, '😀' AS b, ('🐕') AS c;";
    let output = invoke("--emit-s1", sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let bound: Value = serde_json::from_slice(&output.stdout).unwrap();
    let graph = &bound["expressions"];
    let objects = graph["operator_objects"].as_array().unwrap();
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0]["key"], "non-bmp-literal");
    let calls: Vec<_> = graph["expressions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["kind"]["kind"] == "call")
        .collect();
    assert_eq!(calls.len(), 2);
    for (call, spelling) in calls.iter().zip(["'😀'", "('🐕')"]) {
        let offset = sql[..sql.find(spelling).unwrap()].encode_utf16().count();
        let position = &call["position"]["position"];
        assert_eq!(position["column"], offset + 1);
        assert_eq!(
            position["end_column"],
            offset + spelling.encode_utf16().count()
        );
    }
}

#[test]
fn insert_values_keep_submission_ranges_and_destination_order() {
    use serde_json::{json, Value};
    let request = json!({"id":"insert", "submissions":[
        {"sql":"CREATE TABLE t(a INT, b BOOLEAN NOT NULL)", "many":false, "batch":0},
        {"sql":"-- load rows\nINSERT INTO t(B,A) VALUES (TRUE, NULL), (FALSE, 9)", "many":false, "batch":0},
        {"sql":"CREATE VIEW v AS SELECT * FROM t", "many":false, "batch":0}
    ]});
    let result = invoke("--bind-submissions", &request.to_string());
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let bound: Value = serde_json::from_slice(&result.stdout).unwrap();
    let insert = &bound["statements"][4];
    assert_eq!(insert["source"]["position"]["line"], 3);
    assert_eq!(insert["columns"][0]["name"]["name"], "b");
    assert_eq!(insert["columns"][1]["position"]["column"], 17);
    let id = insert["relation"].as_u64().unwrap() as usize;
    assert_eq!(bound["properties"]["relations"][id]["fields"]["tuples"], 2);
    let roots = &bound["expressions"]["relation_uses"][id]["roots"];
    let literals: Vec<_> = roots
        .as_array()
        .unwrap()
        .iter()
        .map(|id| {
            &bound["expressions"]["expressions"][id.as_u64().unwrap() as usize]["kind"]["literal"]
                ["value"]
        })
        .collect();
    assert_eq!(
        json!(literals),
        json!([
            {"kind":"boolean","value":true}, {"kind":"null"}, {"kind":"boolean","value":false},
            {"kind":"integer","value":"9"}
        ])
    );
    for invalid in [
        "INSERT INTO missing VALUES (1, TRUE)",
        "INSERT INTO t(a,a) VALUES (1, 2)",
        "INSERT INTO t VALUES (1, NULL)",
        "INSERT INTO t VALUES (1, TRUE), (4)",
        "INSERT INTO t VALUES (1, TRUE) LIMIT 0",
    ] {
        let sql = format!("CREATE TABLE t(a INT, b BOOLEAN NOT NULL); {invalid}");
        assert!(!invoke("--schema", &sql).status.success(), "{sql}");
    }
    for assignment in [
        "INSERT INTO t VALUES (2147483648, FALSE)",
        "INSERT INTO t(b,a) VALUES (7, NULL)",
    ] {
        let sql = format!("CREATE TABLE t(a INT, b BOOLEAN NOT NULL); {assignment}");
        assert!(invoke("--schema", &sql).status.success(), "{sql}");
    }
}

#[test]
fn refuses_the_wrong_stage_version_and_engine_before_emission() {
    let checkpoint = serde_json::json!({
        "schema_version":4, "stage":"S3-subset", "options":{"ioOptions":{"gen2":true}},
        "sources":{"lines":[]}, "calcite_plan":{}, "diagnostics":{"messages":[]},
        "circuit":{"class":"DBSPCircuit","id":0,"metadata":{"inputs":[],"outputs":[]},
                   "declarations":[],"allOperators":[]}
    });
    let run = |checkpoint: &serde_json::Value| invoke("--s3-to-artifacts", &checkpoint.to_string());
    let result = run(&checkpoint);
    assert!(result.status.success());
    let output: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(output["diagnostics"], serde_json::json!([]));
    assert_eq!(output["schema"], checkpoint["circuit"]["metadata"]);
    assert_eq!(output["dataflow"]["mir"], serde_json::json!({}));
    let mut classic = checkpoint.clone();
    classic["options"]["ioOptions"]["gen2"] = false.into();
    let result = run(&classic);
    assert!(result.status.success());
    let artifacts: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(artifacts["checkpoint"], classic);
    assert!(artifacts.get("circuit").is_none());
    assert!(!invoke("--s3-to-gen2", &classic.to_string())
        .status
        .success());
    for (path, value) in [
        ("/stage", "S2-subset".into()),
        ("/schema_version", 3.into()),
        ("/options/ioOptions/gen2", "false".into()),
        ("/sources/lines", 1.into()),
    ] {
        let mut invalid = checkpoint.clone();
        *invalid.pointer_mut(path).unwrap() = value;
        let output = run(&invalid);
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
    }
}

#[test]
fn deep_checkpoint_artifacts_preserve_definitions_and_exact_literals() {
    // Node headers can arrive after their children. The last literal's type
    // refers back to a definition outside the nested subtree.
    let literal = r#"{"id":2,"value":12345678901234567890.000001,"type":{"node":1},"class":"DBSPDecimalLiteral"}"#;
    let mut expression = literal.to_owned();
    for id in 3..173 {
        expression =
            format!(r#"{{"source":{expression},"class":"DBSPCloneExpression","id":{id}}}"#);
    }
    let graph = format!(
        r#"{{"class":"DBSPCircuit","id":0,"allOperators":[],"declarations":[],"metadata":{{"inputs":[],"outputs":[]}},"ty":{{"class":"DBSPTypeDecimal","id":1}},"expression":{expression}}}"#
    );
    let checkpoint = |graph: &str, gen2: bool| {
        format!(
            r#"{{"schema_version":4,"stage":"S3-subset","options":{{"ioOptions":{{"gen2":{gen2}}}}},"sources":{{"lines":[]}},"calcite_plan":{{}},"diagnostics":{{"messages":[]}},"circuit":{graph}}}"#
        )
    };
    for gen2 in [false, true] {
        let result = invoke("--s3-to-artifacts", &checkpoint(&graph, gen2));
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let artifacts = feldera_sql_ir::parse_circuit_json(&result.stdout).unwrap();
        let circuit = if gen2 {
            &artifacts["circuit"]
        } else {
            &artifacts["checkpoint"]["circuit"]
        };
        let mut node = &circuit["expression"];
        for id in (3..173).rev() {
            assert_eq!(node["id"], id);
            node = &node["source"];
        }
        assert_eq!(node["value"].to_string(), "12345678901234567890.000001");
        assert_eq!(node["type"]["node"], 1);
    }
    let mut plan = serde_json::json!({"input": "column"});
    for _ in 0..150 {
        plan = serde_json::json!({"args": [plan]});
    }
    let deep_plan = checkpoint(&graph, false)
        .replace(r#""calcite_plan":{}"#, &format!(r#""calcite_plan":{plan}"#));
    let result = invoke("--s3-to-artifacts", &deep_plan);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let artifacts = feldera_sql_ir::parse_circuit_json(&result.stdout).unwrap();
    assert_eq!(artifacts["checkpoint"]["calcite_plan"], plan);
    assert_eq!(artifacts["dataflow"]["calcite_plan"], plan);
    let duplicate = graph.replace(r#""value":"#, r#""value":0,"value":"#);
    for mode in ["--s3-to-artifacts", "--s3-to-diagnostics"] {
        let result = invoke(mode, &checkpoint(&duplicate, true));
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("duplicate"));
    }
    let missing_type = graph.replace(r#"{"node":1}"#, r#"{"node":999}"#);
    let result = invoke("--s3-to-artifacts", &checkpoint(&missing_type, false));
    assert!(String::from_utf8_lossy(&result.stderr).contains("undefined node"));
}

#[test]
fn binding_submissions_preserves_the_api_source_and_batch_boundary() {
    use serde_json::{json, Value};

    let mut request = json!({"id":"separate-calls", "submissions":[
        {"sql":"CREATE TABLE readings (v INT)\n", "many":false, "batch":0},
        {"sql":"CREATE VIEW result AS SELECT v FROM readings; CREATE VIEW fixed AS SELECT 5 AS x",
         "many":true, "batch":0}
    ]});
    let run = |request: &Value| invoke("--bind-submissions", &request.to_string());
    let output = run(&request);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let bound: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(bound["id"], "separate-calls");
    assert_eq!(bound["context"]["sources"]["program"],
        "CREATE TABLE readings (v INT)\n\nCREATE VIEW result AS SELECT v FROM readings; CREATE VIEW fixed AS SELECT 5 AS x\n");
    assert_eq!(bound["statements"][4]["source"]["position"]["line"], 2);
    request["submissions"][1]["batch"] = 1.into();
    let output = run(&request);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("one compilation batch"));
}

#[test]
fn mixed_line_endings_preserve_literal_bytes_and_submission_positions() {
    for newline in ["\r", "\n", "\r\n"] {
        let value = format!("a{newline}b");
        let first = format!("CREATE TABLE t(s VARCHAR DEFAULT '{value}');");
        let second = "CREATE VIEW v AS SELECT s FROM t;";
        let request = serde_json::json!({"id": "line-break", "submissions": [
            {"sql": first, "many": true, "batch": 0},
            {"sql": second, "many": true, "batch": 0}
        ]});
        let bound = invoke("--bind-submissions", &request.to_string());
        assert!(
            bound.status.success(),
            "{}",
            String::from_utf8_lossy(&bound.stderr)
        );
        let program: serde_json::Value = serde_json::from_slice(&bound.stdout).unwrap();
        assert_eq!(
            program["context"]["sources"]["program"],
            format!("{first}\n{second}\n")
        );
        assert_eq!(program["statements"][4]["source"]["position"]["line"], 3);
        let literal = &program["expressions"]["expressions"][0]["kind"]["literal"]["value"];
        assert_eq!(literal["value"], value);
    }
}

#[test]
fn typeof_null_returns_a_required_string_and_unknown_is_a_nullable_boolean_default() {
    let result = invoke(
        "--emit-s1",
        "CREATE TABLE t(b BOOLEAN DEFAULT UNKNOWN); CREATE VIEW v AS SELECT TYPEOF(NULL) AS s;",
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let program: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let literals: Vec<_> = program["expressions"]["expressions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| &e["kind"]["literal"])
        .collect();
    let types = &program["table"]["type_table"]["types"];
    let default = types
        .get(literals[0]["ty"].as_u64().unwrap() as usize)
        .unwrap();
    assert_eq!(default["kind"]["kind"], "boolean");
    assert_eq!(default["nullable"], true);
    assert_eq!(literals[0]["value"]["kind"], "null");
    let text = types
        .get(literals[1]["ty"].as_u64().unwrap() as usize)
        .unwrap();
    assert_eq!(text["nullable"], false);
    assert_eq!(
        literals[1]["value"],
        serde_json::json!({"kind":"character", "value":"NULL"})
    );
}

#[test]
fn json_argument_casts_preserve_time_precision_and_project_wide_folding() {
    let select = "CREATE TABLE t(k INT); CREATE VIEW v AS SELECT
        TRY_PARSE_JSON(DATE '2020-02-29'), TRY_PARSE_JSON(TIME '01:02:03.000'),
        TRY_PARSE_JSON(TIME '01:02:03.120'), k FROM t;";
    let nested = "CREATE TABLE t(k INT); CREATE VIEW v AS SELECT
        VARIANT_MERGE(TRY_PARSE_JSON(4), TRY_PARSE_JSON(TRUE)), ELEMENT(ARRAY[1,2]), k FROM t;";
    let project = |sql, level| {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        checkpoint["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|op| op["function"]["body"]["fields"].as_array())
            .find(|fields| fields.len() >= 3)
            .unwrap()
            .clone()
    };
    for level in ["0", "2"] {
        let fields = project(select, level);
        let date = &fields[0]["arguments"][0];
        if level == "0" {
            assert_eq!(date["class"], "DBSPCastExpression");
            assert_eq!(date["position"]["start_column"], 24);
        } else {
            assert_eq!(date["value"], "2020-02-29");
        }
        assert_eq!(fields[1]["arguments"][0]["value"], "01:02:03.000");
        let fractional = &fields[2]["arguments"][0];
        assert_eq!(fractional["class"], "DBSPCastExpression");
        assert_eq!(fractional["source"]["value"], "01:02:03.12");

        let fields = project(nested, level);
        for parse in fields[0]["arguments"].as_array().unwrap() {
            assert_eq!(parse["arguments"][0]["class"], "DBSPCastExpression");
        }
        assert_eq!(
            fields[1]["function"]["path"]["components"][0]["identifier"],
            "element__"
        );
    }
}

#[test]
fn typeof_null_in_defaults_and_values_uses_the_validated_string() {
    let sql = "CREATE TABLE t(s VARCHAR NOT NULL DEFAULT TYPEOF((NULL)));
               CREATE VIEW w AS SELECT s FROM t;
               CREATE VIEW v AS SELECT x FROM (VALUES (TYPEOF(NULL)), ('z')) t(x);";
    for level in ["0", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s1", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let table = program["catalog"]["schemas"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"]["name"] == "t")
            .unwrap();
        let graph = &program["expressions"];
        let default_site = table["values"].as_u64().unwrap() as usize;
        let default = graph["value_uses"][default_site]["roots"][0]
            .as_u64()
            .unwrap() as usize;
        let literal = &graph["expressions"][default];
        assert_eq!(literal["kind"]["literal"]["value"]["value"], "NULL");
        let values = program["properties"]["relations"]
            .as_array()
            .unwrap()
            .iter()
            .position(|r| r["fields"]["kind"] == "values")
            .unwrap();
        let roots = graph["relation_uses"][values]["roots"].as_array().unwrap();
        assert_eq!(roots.len(), 2);
        for (root, expected) in roots.iter().zip(["NULL", "z"]) {
            let expr = &graph["expressions"][root.as_u64().unwrap() as usize];
            assert_eq!(expr["kind"]["literal"]["value"]["value"], expected);
            assert_eq!(expr["ty"], literal["ty"]);
        }
    }
}

#[test]
fn projected_floats_preserve_precision_and_signed_zero() {
    let sql = "CREATE VIEW v AS SELECT '1.0000000596046448'::float4 AS f,
               CAST('-0' AS DOUBLE) AS z, 'NaN'::float8 AS n,
               POWER(-2,-1075) AS underflow, POWER(-2,-1073) AS subnormal;";
    let output = invoke_with_args(&["-O", "2", "--emit-s1", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let graph = &program["expressions"];
    let view = program["statements"].as_array().unwrap().last().unwrap();
    let relation = view["root"]["relation"].as_u64().unwrap() as usize;
    let roots = graph["relation_uses"][relation]["roots"]
        .as_array()
        .unwrap();
    let bits: Vec<_> = roots
        .iter()
        .map(|root| {
            graph["expressions"][root.as_u64().unwrap() as usize]["kind"]["literal"]["value"]
                ["bits"]
                .as_u64()
                .unwrap()
        })
        .collect();
    assert_eq!(
        bits,
        [
            u64::from(1f32.to_bits() + 1),
            (-0f64).to_bits(),
            f64::NAN.to_bits(),
            (-0f64).to_bits(),
            (-0f64).to_bits() | 2,
        ]
    );
}

#[test]
fn approximate_math_preserves_runtime_overloads_and_sibling_folding() {
    for (call, runtime, sibling) in [
        ("POWER('2'::float8, 3)", "power_d_i32", "DBSPI32Literal"),
        ("SQRT(NULL::double)", "sqrt_dN", "DBSPI32Literal"),
        ("SQRT(4)", "sqrt_d", "DBSPBinaryExpression"),
        ("EXP('bad'::double)", "exp_d", "DBSPBinaryExpression"),
    ] {
        let sql = format!("CREATE VIEW v AS SELECT {call} AS x, 1+2 AS y;");
        let output = invoke_with_args(&["-O", "2", "--emit-s2", "build", "abi", "-"], &sql);
        assert!(
            output.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let fields = program["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|op| op["function"]["body"]["fields"].as_array())
            .unwrap();
        assert_eq!(
            fields[0]["function"]["path"]["components"][0]["identifier"], runtime,
            "{sql}"
        );
        assert_eq!(fields[1]["class"], sibling, "{sql}");
    }
}

#[test]
fn safe_numeric_calls_keep_nullable_results_with_required_inputs() {
    let sql = "CREATE TABLE t(x DECIMAL(3,2) NOT NULL, y DECIMAL(3,2) NOT NULL, f REAL);
               CREATE VIEW v AS SELECT DIV_NULL(x, y) AS q, FINITE_OR_NULL(f) AS n FROM t;";
    let output = invoke_with_args(&["--emit-s2", "test", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let fields = checkpoint["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|op| op["function"]["body"]["fields"].as_array())
        .unwrap();
    assert_eq!(fields[0]["opcode"], "DIV_NULL");
    assert_eq!(fields[0]["type"]["mayBeNull"], true);
    assert_eq!(fields[0]["type"]["precision"], 9);
    assert_eq!(fields[0]["type"]["scale"], 6);
    assert_eq!(
        fields[1]["function"]["path"]["components"][0]["identifier"],
        "finite_or_null_fN"
    );
}

#[test]
fn div_null_coerces_text_before_inferring_decimal_precision() {
    let sql = "CREATE VIEW v AS SELECT DIV_NULL('4', NULL) AS n;";
    let output = invoke_with_args(&["--emit-s2", "test", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let view = checkpoint["circuit"]["metadata"]["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|output| output["name"] == "v")
        .expect("schema for view v");
    let field = &view["fields"][0]["columntype"];
    assert_eq!(field["type"], "DECIMAL");
    assert_eq!(field["precision"], 38);
    assert_eq!(field["scale"], 6);
    assert_eq!(field["nullable"], true);

    let output = invoke(
        "--preview",
        "CREATE VIEW v AS SELECT DIV_NULL(TRUE, 1) AS n;",
    );
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["status"], "error");
    assert_eq!(result["messages"][0]["error_type"], "Compilation error");
    assert_eq!(result["messages"][0]["start_column"], 25);
}

#[test]
fn map_folding_keeps_the_first_key_order_and_last_value() {
    let sql = "CREATE VIEW v AS SELECT MAP[2,ARRAY[1],1,ARRAY[2],2,ARRAY[3]] AS x;";
    for level in ["0", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "build", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let map = doc["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|op| op["function"]["body"]["fields"].get(0))
            .unwrap();
        assert_eq!(map["class"], "DBSPMapExpression");
        let keys: Vec<_> = map["keys"]
            .as_array()
            .unwrap()
            .iter()
            .map(|key| key["value"].as_str().unwrap())
            .collect();
        let values: Vec<_> = map["values"]
            .as_array()
            .unwrap()
            .iter()
            .map(|array| array["data"][0]["value"].as_str().unwrap())
            .collect();
        let warnings = doc["diagnostics"]["messages"].as_array().unwrap();
        if level == "0" {
            assert_eq!(keys, ["2", "1", "2"]);
            assert_eq!(values, ["1", "2", "3"]);
            assert_eq!(warnings.len(), 1);
            assert_eq!(
                warnings[0]["message"],
                "MAP constructor contains two identical keys: 2"
            );
            assert_eq!(
                warnings[0]["range"]["start_column"],
                sql.find("MAP[").unwrap() + 1
            );
            assert_eq!(
                warnings[0]["range"]["end_column"],
                sql.rfind(']').unwrap() + 1
            );
        } else {
            assert_eq!(keys, ["2", "1"]);
            assert_eq!(values, ["3", "2"]);
            assert!(warnings.is_empty());
        }
    }
}

#[test]
fn duplicate_interval_key_warning_preserves_fraction() {
    let sql = "CREATE VIEW v AS SELECT MAP[
        INTERVAL '-0.25' SECOND, 1, INTERVAL '-0.25' SECOND, 2,
        INTERVAL '-1.75' SECOND, 3, INTERVAL '-1.75' SECOND, 4] AS m;";
    let output = invoke_with_args(&["-O", "0", "--emit-s2", "build", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let warnings: Vec<_> = doc["diagnostics"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["type"] == "Duplicate MAP key")
        .map(|m| m["message"].as_str().unwrap())
        .collect();
    assert_eq!(
        warnings,
        [
            "MAP constructor contains two identical keys: INTERVAL -0.250000 SECONDS",
            "MAP constructor contains two identical keys: INTERVAL -1.750000 SECONDS",
        ]
    );
}

#[test]
fn cardinality_counts_distinct_map_keys_and_preserves_sql_null() {
    let sql = "CREATE VIEW v AS SELECT CARDINALITY(MAP[1,10,1,20,2,NULL]) AS n,
               CARDINALITY(CAST(NULL AS MAP<INT, INT>)) AS missing;";
    let output = invoke_with_args(&["-O", "2", "--emit-s2", "build", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let fields = doc["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|op| op["function"]["data"][0]["fields"].as_array())
        .unwrap();
    assert_eq!(fields[0]["value"], "2");
    assert_eq!(fields[1]["class"], "DBSPI32Literal");
    assert!(fields[1].get("value").is_none());
}

#[test]
fn map_membership_folds_present_missing_and_null_keys() {
    let sql = "CREATE VIEW v AS SELECT MAP_CONTAINS_KEY(MAP[1,4,2,5],2),
               MAP_CONTAINS_KEY(MAP[1,4],2), MAP_CONTAINS_KEY(NULL,1),
               MAP_CONTAINS_KEY(NULL,NULL);";
    let output = invoke_with_args(&["-O", "2", "--emit-s2", "build", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let fields = doc["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|op| op["function"]["data"][0]["fields"].as_array())
        .unwrap();
    assert_eq!(fields.len(), 4);
    for (field, expected) in fields.iter().zip([Some(true), Some(false), None, None]) {
        assert_eq!(field["class"], "DBSPBoolLiteral");
        assert_eq!(field.get("value").map(|v| v.as_bool().unwrap()), expected);
    }
}

#[test]
fn map_membership_coerces_map_keys_and_reports_null_lookups() {
    let sql = "CREATE TABLE t(m MAP<INTEGER, VARCHAR>, k BIGINT);
               CREATE VIEW v AS SELECT MAP_CONTAINS_KEY(m,k) AS member,
               MAP_CONTAINS_KEY(m,NULL) AS missing FROM t;";
    let output = invoke_with_args(&["-O", "0", "--emit-s2", "build", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let fields = doc["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|op| op["function"]["body"]["fields"].as_array())
        .unwrap();
    assert_eq!(
        fields[0]["function"]["path"]["components"][0]["identifier"],
        "map_contains_keyNN"
    );
    let map = &fields[0]["arguments"][0];
    assert_eq!(map["class"], "DBSPCastExpression");
    assert_eq!(map["type"]["typeArgs"][0]["width"], 64);
    assert_eq!(fields[1]["class"], "DBSPBoolLiteral");
    assert!(fields[1].get("value").is_none());
    let warning = &doc["diagnostics"]["messages"][0];
    assert_eq!(warning["type"], "unnecessary function call");
    assert_eq!(
        warning["message"],
        "MAP_CONTAINS_KEY(`m`, NULL)#3: always returns NULL"
    );
}

#[test]
fn a_derived_nullable_predicate_lowers_after_pushdown() {
    let sql = "CREATE TABLE t(k INT NOT NULL, observed TIMESTAMP);
               CREATE VIEW current_rows AS SELECT k FROM
               (SELECT k, observed >= NOW() AS keep FROM t) d WHERE keep;";
    let output = invoke_with_args(
        &["--engine", "gen2", "--pipeline-profile", "--emit-s2", "build", "abi", "-"],
        sql,
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(doc["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .any(|op| op["class"] == "DBSPFilterOperator"));
}

#[test]
fn a_filter_reports_the_array_compact_warning_at_its_operand() {
    let sql = "CREATE TABLE t(id BIGINT NOT NULL, k INT NOT NULL);\nCREATE VIEW v AS SELECT id FROM t WHERE CARDINALITY(ARRAY_COMPACT(ARRAY[k,k])) > 0;";
    let output = invoke_with_args(&["--emit-s2", "build", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let warnings = doc["diagnostics"]["messages"].as_array().unwrap();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0]["type"], "unnecessary function call");
    assert_eq!(
        warnings[0]["message"],
        "ARRAY_COMPACT(ARRAY[`k`, `k`])#2: no null elements in the array"
    );
    assert_eq!(warnings[0]["range"]["start_line_number"], 2);
}

#[test]
fn failed_map_lookup_operand_preserves_a_siblings_runtime_expression() {
    let sql = "CREATE TABLE t(k INT);
               CREATE VIEW v AS SELECT MAP_CONTAINS_KEY(MAP[1,1/0],k), 1+2 FROM t;";
    let output = invoke_with_args(&["-O", "2", "--emit-s2", "build", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let fields = doc["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|op| op["function"]["body"]["fields"].as_array())
        .unwrap();
    assert_eq!(fields[0]["class"], "DBSPApplyExpression");
    assert_eq!(fields[1]["opcode"], "ADD");
}

#[test]
fn map_lookup_binds_a_computed_key_alongside_a_constant_projection() {
    let sql = "CREATE TABLE t(k INT, m MAP<INT,INT>);
               CREATE VIEW v AS SELECT MAP_CONTAINS_KEY(m,k+1), POWER(3,2) FROM t;";
    let output = invoke_with_args(&["-O", "2", "--emit-s2", "build", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let fields = doc["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|op| op["function"]["body"]["fields"].as_array())
        .unwrap();
    let key = &fields[0]["arguments"][1];
    assert_eq!(key["opcode"], "ADD");
    assert_eq!(key["left"]["fieldNo"], 0);
    assert_eq!(fields[1]["value"], 9f64.to_bits());
}

#[test]
fn collection_errors_identify_the_call_and_operand_type() {
    for (call, message) in [
        (
            "ARRAY_REMOVE(ARRAY[1], TRUE)",
            "INTEGER is not comparable to BOOLEAN",
        ),
        (
            "ARRAY_REMOVE(ARRAY[1])",
            "Invalid number of arguments to function 'array_remove'. Was expecting 2 arguments",
        ),
        (
            "MAP_CONTAINS_KEY()",
            "Invalid number of arguments to function 'MAP_CONTAINS_KEY'. Was expecting 2 arguments",
        ),
        (
            "MAP_CONTAINS_KEY(MAP[1,1],'test')",
            "INTEGER is not comparable to CHAR(4)",
        ),
        (
            "MAP_CONTAINS_KEY(1,2)",
            "Cannot apply 'MAP_CONTAINS_KEY' to arguments of type 'MAP_CONTAINS_KEY(<INTEGER>, <INTEGER>)'. Supported form(s): 'MAP_CONTAINS_KEY(<EQUIVALENT_TYPE>, <EQUIVALENT_TYPE>)'",
        ),
        (
            "CARDINALITY()",
            "Invalid number of arguments to function 'CARDINALITY'. Was expecting 1 arguments",
        ),
        (
            "ARRAY_SIZE(MAP[1,ARRAY[2]])",
            "Cannot apply 'ARRAY_SIZE' to arguments of type 'ARRAY_SIZE(<MAP<INTEGER, INTEGER ARRAY>>)'. Supported form(s): 'ARRAY_SIZE(<ARRAY>)'",
        ),
    ] {
        let sql = format!("CREATE VIEW v AS SELECT {call} AS n;");
        let output = invoke("--preview", &sql);
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(doc["status"], "error");
        let error = &doc["messages"][0];
        assert_eq!(error["error_type"], "Compilation error");
        assert_eq!(error["message"], message);
        assert_eq!(error["start_column"], sql.find(call).unwrap() + 1);
        assert_eq!(error["end_column"], sql.find(call).unwrap() + call.len());
    }
}

#[test]
fn a_failing_map_value_preserves_sibling_arithmetic() {
    let sql = "CREATE VIEW v AS SELECT CARDINALITY(MAP[1,1/0]) AS n, 1+2 AS s;";
    let output = invoke_with_args(&["-O", "2", "--emit-s2", "build", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let fields = doc["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|op| op["function"]["body"]["fields"].as_array())
        .unwrap();
    assert_eq!(fields[0]["class"], "DBSPApplyExpression");
    assert_eq!(fields[1]["class"], "DBSPBinaryExpression");
}

#[test]
fn map_validation_reports_the_constructor_and_invalid_key_types() {
    for (expr, expected, located) in [
        ("MAP[]", "Map requires at least 2 arguments", true),
        ("MAP[1]", "Map requires an even number of arguments", true),
        ("MAP[NULL,2]", "MAP key type cannot be NULL", false),
        ("MAP[MAP[1,2],3]", "MAP key type cannot be MAP", false),
    ] {
        let sql = format!("CREATE VIEW v AS SELECT {expr} AS x;");
        let output = invoke("--preview", &sql);
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(doc["status"], "error", "{sql}");
        let error = &doc["messages"][0];
        assert_eq!(error["error_type"], "Compilation error");
        assert_eq!(error["message"], expected);
        if located {
            assert_eq!(error["start_column"], sql.find(expr).unwrap() + 1);
            assert_eq!(error["end_column"], sql.find(expr).unwrap() + expr.len());
        } else {
            assert_eq!(error["start_line_number"], 0);
        }
    }
}

#[test]
fn standalone_unnest_expands_array_elements_and_map_entries() {
    let map = r#"JSON_EACH_BIGINT(PARSE_JSON('{"a":2}'))"#;
    for level in ["0", "2"] {
        for (collection, alias, fields) in [
            ("CAST(NULL AS INT ARRAY)", " AS t(x)", vec![("INT32", true)]),
            ("SEQUENCE(1,3)", "", vec![("INT32", false)]),
            (
                "ARRAY[1,NULL,1]",
                " WITH ORDINALITY AS t(value, ord)",
                vec![("INT32", true), ("INT32", false)],
            ),
            (
                map,
                r#" AS "Table"("Key", v)"#,
                vec![("STRING", false), ("INT64", true)],
            ),
        ] {
            let sql = format!("CREATE VIEW v AS SELECT * FROM UNNEST({collection}){alias};");
            let output = invoke_with_args(&["-O", level, "--emit-s2", "build", "abi", "-"], &sql);
            assert!(
                output.status.success(),
                "{sql}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            let flatmap = doc["circuit"]["allOperators"]
                .as_array()
                .unwrap()
                .iter()
                .find(|op| op["class"] == "DBSPFlatMapOperator")
                .unwrap();
            let components = flatmap["outputType"]["elementType"]["tupFields"]
                .as_array()
                .unwrap();
            assert_eq!(components.len(), fields.len());
            assert_eq!(flatmap["function"]["shuffle"]["inputLength"], fields.len());
            if alias.contains("WITH ORDINALITY") {
                let index = &flatmap["function"]["ordinalityIndexType"];
                assert_eq!(index["code"], "INT32");
                assert_eq!(index["mayBeNull"], false);
                assert_eq!(
                    doc["calcite_plan"]["v"]["rels"].as_array().unwrap().last().unwrap()["withOrdinality"],
                    true
                );
            } else {
                assert!(flatmap["function"].get("ordinalityIndexType").is_none());
            }
            for (component, (code, nullable)) in components.iter().zip(fields) {
                assert_eq!(component["code"], code, "{sql}");
                assert_eq!(component["mayBeNull"], nullable, "{sql}");
            }
        }
    }
    for input in [
        "UNNEST(ARRAY[1], ARRAY[2])",
        "UNNEST(JSON_EACH_BIGINT(NULL)) WITH ORDINALITY",
        "UNNEST(ARRAY[1]) AS t(a,b)",
        "UNNEST(1)",
        "UNNEST(JSON_EACH_BIGINT(NULL)) AS t(x,x)",
    ] {
        let output = invoke_with_args(
            &["--emit-s2", "build", "abi", "-"],
            &format!("CREATE VIEW v AS SELECT * FROM {input};"),
        );
        assert!(!output.status.success(), "{input}");
    }
}

#[test]
fn unnest_preserves_array_delimiters_and_coerces_null_at_the_selected_level() {
    let sql = r#"CREATE VIEW v AS SELECT * FROM UNNEST(ARRAY[ARRAY[1,NULL]]) AS t("El");"#;
    for level in ["0", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s1", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let source = &doc["statements"].as_array().unwrap().last().unwrap()["source"];
        assert_eq!(
            source["diagnostic_text"],
            "CREATE VIEW v AS\nSELECT t.El\nFROM UNNEST((ARRAY[(ARRAY[CAST(1 AS INTEGER), CAST(NULL AS INTEGER)])])) AS t (\"El\")"
        );
        let expressions = doc["expressions"]["expressions"].as_array().unwrap();
        let null = expressions
            .iter()
            .find(|e| e["kind"]["literal"]["value"]["kind"] == "null")
            .unwrap();
        let null_type = &doc["table"]["type_table"]["types"][null["ty"].as_u64().unwrap() as usize];
        assert_eq!(
            null_type["kind"]["kind"],
            if level == "0" { "null" } else { "integer" }
        );
        let mut spans = Vec::new();
        for call in expressions.iter().filter(|e| e["kind"]["kind"] == "call") {
            let pos = &call["position"];
            if level == "2" {
                assert_eq!(pos["kind"], "absent");
            } else {
                spans.push((
                    pos["position"]["column"].as_u64().unwrap(),
                    pos["position"]["end_column"].as_u64().unwrap(),
                ));
            }
        }
        if level == "0" {
            spans.sort_unstable();
            assert_eq!(spans, [(39, 58), (45, 57)]);
        }
    }
}

#[test]
fn json_object_functions_preserve_collection_types_and_variant_overloads() {
    for (mode, variant) in [("on", "FV"), ("off", "V")] {
        let sql = format!(
            "SET feldera_flat_variant = '{mode}';
             CREATE TABLE t(v VARIANT, n VARIANT NOT NULL);
             CREATE VIEW w AS SELECT JSON_KEYS(v), JSON_OBJECT_KEYS(n),
                 JSON_EACH_BIGINT(v), JSON_EACH_STRING(n), JSON_EACH_BOOLEAN(v),
                 JSON_EACH_DATE(n), JSON_EACH_TIME(v), JSON_EACH_TIMESTAMP(n),
                 JSON_KEYS(NULL), JSON_EACH_DATE(NULL) FROM t;"
        );
        let result = invoke_with_args(&["--emit-s2", "test", "abi", "-"], &sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let fields = doc["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|op| op["function"]["body"]["fields"].as_array())
            .unwrap();
        let calls = [
            ("json_keys", None),
            ("json_object_keys", None),
            ("json_each_bigint", Some("INT64")),
            ("json_each_string", Some("STRING")),
            ("json_each_boolean", Some("BOOL")),
            ("json_each_date", Some("DATE")),
            ("json_each_time", Some("TIME")),
            ("json_each_timestamp", Some("TIMESTAMP")),
        ];
        assert_eq!(fields.len(), calls.len() + 2);
        for (i, (name, value_type)) in calls.into_iter().enumerate() {
            let nullable = i % 2 == 0;
            let field = &fields[i];
            let suffix = if nullable { "N" } else { "" };
            assert_eq!(
                field["function"]["path"]["components"][0]["identifier"],
                format!("{name}_{variant}{suffix}")
            );
            assert_eq!(field["type"]["mayBeNull"], nullable);
            let components = field["type"]["typeArgs"].as_array().unwrap();
            assert_eq!(components[0]["code"], "STRING");
            assert_eq!(components[0]["mayBeNull"], false);
            if let Some(value_type) = value_type {
                assert_eq!(field["type"]["code"], "MAP");
                assert_eq!(components[1]["code"], value_type);
                assert_eq!(components[1]["mayBeNull"], true);
            } else {
                assert_eq!(field["type"]["code"], "ARRAY");
            }
        }
        assert_eq!(fields[8]["class"], "DBSPArrayExpression");
        assert_eq!(fields[9]["class"], "DBSPMapExpression");
    }
}

#[test]
fn typeof_distinguishes_untyped_null_from_nullable_and_required_variants() {
    fn function_name(expression: &serde_json::Value) -> &str {
        expression["function"]["path"]["components"][0]["identifier"]
            .as_str()
            .unwrap()
    }
    for (mode, nullable, required, constructor) in [
        ("on", "typeof_fvN", "typeof_fv_", "variantnull_fv"),
        ("off", "typeofN", "typeof_", "variantnull"),
    ] {
        let sql = format!(
            "SET feldera_flat_variant = '{mode}';
             CREATE TABLE t(v VARIANT);
             CREATE VIEW w AS SELECT TYPEOF(NULL) AS a, TYPEOF(v) AS b,
                                     TYPEOF(VARIANTNULL()) AS c FROM t;"
        );
        let output = invoke_with_args(&["--emit-s2", "test", "abi", "-"], &sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let map = doc["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|operator| operator["class"] == "DBSPMapOperator")
            .unwrap();
        let fields = &map["function"]["body"]["fields"];
        assert_eq!(fields[0]["value"], "NULL");
        assert_eq!(function_name(&fields[1]), nullable);
        assert_eq!(function_name(&fields[2]), required);
        assert_eq!(function_name(&fields[2]["arguments"][0]), constructor);
    }
}

#[test]
fn variant_extraction_is_nullable_for_sql_null_json_null_and_failed_conversions() {
    let sql = "CREATE VIEW w AS SELECT CAST((CAST('bad' AS VARIANT)) AS INT) AS bad,
                  CAST((VARIANTNULL()) AS INT) AS json_null,
                  CAST(CAST(NULL AS VARIANT) AS INT) AS sql_null;";
    for level in ["0", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let map = doc["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        let fields = map["function"]["body"]["fields"].as_array().unwrap();
        assert_eq!(fields.len(), 3);
        for field in &fields[..2] {
            assert_eq!(field["safe"], "SqlSafe");
            assert_eq!(field["type"]["mayBeNull"], true);
            assert_eq!(field["source"]["class"], "DBSPCloneExpression");
        }
        assert_eq!(fields[2]["class"], "DBSPI32Literal");
        assert_eq!(fields[2]["type"]["mayBeNull"], true);
        assert!(fields[2].get("value").is_none());
    }
}

#[test]
fn array_reads_use_one_based_indices_and_borrow_the_input() {
    let sql = "CREATE TABLE t(a VARCHAR ARRAY, i INT);
               CREATE VIEW v AS SELECT a[i], ARRAY[4,5][1], ARRAY[4,5][0] FROM t;";
    for level in ["0", "2"] {
        let result = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let fields = doc["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|operator| operator["function"]["body"]["fields"].as_array())
            .unwrap();
        assert_eq!(fields[0]["class"], "DBSPCloneExpression");
        let read = &fields[0]["expression"];
        assert_eq!(read["opcode"], "SQL_INDEX");
        assert_eq!(read["left"]["class"], "DBSPFieldExpression");
        if level == "2" {
            assert_eq!(fields[1]["source"]["value"], "4");
            assert_eq!(fields[2]["class"], "DBSPI32Literal");
            assert!(fields[2].get("value").is_none());
        } else {
            assert_eq!(fields[1]["opcode"], "SQL_INDEX");
            assert_eq!(fields[2]["opcode"], "SQL_INDEX");
        }
    }
}

#[test]
fn array_subscript_preserves_errors_in_unselected_elements() {
    let sql = "CREATE VIEW v AS SELECT ARRAY[1 / 0, 2][2], 2 + 3;";
    let output = invoke_with_args(&["-O", "2", "--emit-s2", "test", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let fields = doc["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|op| op["function"]["body"]["fields"].as_array())
        .unwrap();
    assert_eq!(fields[0]["opcode"], "SQL_INDEX");
    assert_eq!(fields[0]["left"]["data"][0]["opcode"], "DIV");
    assert_eq!(fields[1]["opcode"], "ADD");
}

#[test]
fn array_reductions_preserve_nullable_results_and_element_cardinality_errors() {
    fn projection(sql: &str) -> Vec<serde_json::Value> {
        let output = invoke_with_args(&["-O", "2", "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        doc["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|op| op["function"]["body"]["fields"].as_array())
            .unwrap()
            .clone()
    }

    let fields = projection(
        "CREATE VIEW v AS SELECT ARRAY_MIN(ARRAY[NULL,4,-2]),
        ARRAY_MAX(ARRAY[1.2,2.10]), ELEMENT(ARRAY[7]), ARRAY_MIN(ARRAY[NULL]);",
    );
    for (field, value) in fields.iter().zip(["-2", "2.10", "7"]) {
        assert_eq!(field["source"]["value"], value);
        assert_eq!(field["type"]["mayBeNull"], true);
    }
    assert_eq!(fields[3]["class"], "DBSPNullLiteral");

    let fields = projection("CREATE VIEW v AS SELECT ELEMENT(ARRAY_REVERSE(ARRAY[1,2])), 2+3;");
    fn name(call: &serde_json::Value) -> &serde_json::Value {
        &call["function"]["path"]["components"][0]["identifier"]
    }
    assert_eq!(name(&fields[0]), "element__");
    assert_eq!(name(&fields[0]["arguments"][0]), "array_reverse_");
    assert_eq!(fields[1]["opcode"], "ADD");
}

#[test]
fn searched_case_preserves_unknown_in_projection_and_skips_it_in_when() {
    let sql = "CREATE TABLE t(k INT, b BOOLEAN);
        CREATE VIEW v AS SELECT CASE WHEN k=k THEN 1 WHEN b THEN 2 END AS arm,
        k=k AS eq, CASE WHEN b THEN TRUE ELSE FALSE END AS flag,
        CASE WHEN b THEN NULL END AS empty FROM t;";
    for level in ["0", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let fields = checkpoint["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|op| {
                op["function"]["body"]["fields"]
                    .as_array()
                    .filter(|fields| fields.len() == 4)
            })
            .unwrap();
        assert_eq!(fields[0]["class"], "DBSPIfExpression");
        assert_eq!(fields[0]["negative"]["condition"]["opcode"], "WRAP_BOOL");
        assert_eq!(fields[3]["class"], "DBSPNullLiteral");
        if level == "0" {
            assert_eq!(fields[1]["opcode"], "EQ");
            assert_eq!(fields[2]["class"], "DBSPIfExpression");
        } else {
            assert_eq!(fields[1]["opcode"], "OR");
            assert_eq!(fields[2]["opcode"], "IS_TRUE");
        }
    }
}

#[test]
fn only_reachable_case_arms_can_defer_sibling_constant_folding() {
    for from in ["", "FROM t"] {
        for (condition, selects_integer) in [("2 > 1", true), ("UNKNOWN", false)] {
            let sql = format!(
                "CREATE TABLE t(k INT);
                 CREATE VIEW v AS SELECT CASE WHEN {condition} THEN CAST('12' AS INT)
                    ELSE 1/0 END AS result, 2+3 AS sibling {from};"
            );
            let output = invoke_with_args(&["-O", "2", "--emit-s1", "-"], &sql);
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            let graph = &program["expressions"];
            let roots = graph["relation_uses"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|relation| relation["roots"].as_array())
                .find(|roots| roots.len() == 2)
                .unwrap();
            for (root, (number, operator)) in roots.iter().zip([
                ("12", "SqlStdOperatorTable.CHECKED_DIVIDE"),
                ("5", "SqlStdOperatorTable.CHECKED_PLUS"),
            ]) {
                let kind = &graph["expressions"][root.as_u64().unwrap() as usize]["kind"];
                if selects_integer {
                    assert_eq!(kind["literal"]["value"]["value"], number);
                } else {
                    let call = &graph["operators"][kind["operator"].as_u64().unwrap() as usize];
                    assert_eq!(
                        graph["operator_objects"][call["object"].as_u64().unwrap() as usize]["key"],
                        operator
                    );
                }
            }
        }
    }
}

#[test]
fn array_membership_preserves_comparison_width_and_nullable_keys() {
    let sql = "CREATE TABLE t(i INT NOT NULL, k SMALLINT); CREATE VIEW v AS
        SELECT ARRAY_POSITION(ARRAY[i,NULL], k) AS p, ARRAY_CONTAINS(ARRAY[i,k], i) AS b FROM t;";
    for level in ["0", "2"] {
        let result = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
        let doc: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let fields = doc["circuit"]["allOperators"].as_array().unwrap().iter()
            .filter_map(|op| op["function"]["body"]["fields"].as_array())
            .find(|fields| fields.len() == 2 && fields[0]["class"] == "DBSPCastExpression")
            .unwrap();
        let position = &fields[0]["source"];
        assert_eq!(fields[0]["type"]["mayBeNull"], true);
        assert_eq!(position["type"]["mayBeNull"], false);
        assert_eq!(position["function"]["path"]["components"][0]["identifier"], "array_position_");
        assert_eq!(position["arguments"][1]["class"], "DBSPCastExpression");
        assert_eq!(fields[1]["function"]["path"]["components"][0]["identifier"], "array_contains_");
        assert_eq!(fields[1]["arguments"][1]["class"], "DBSPSomeExpression");
    }
}

#[test]
fn array_search_widens_decimals_to_a_fresh_double_type() {
    let sql = "CREATE VIEW v AS SELECT ARRAY_CONTAINS(ARRAY[1.0,2.0],1e0) AS found;";
    let result = invoke_with_args(&["--emit-s2", "test", "abi", "-"], sql);
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    let doc: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let args = doc["circuit"]["allOperators"].as_array().unwrap().iter()
        .find_map(|op| op["function"]["body"]["fields"][0]["arguments"].as_array()).unwrap();
    let common = &args[0]["type"]["typeArgs"][0];
    assert_eq!(common["class"], "DBSPTypeDouble");
    assert!(common.get("singleton").is_none());
    assert_eq!(args[1]["type"]["singleton"], true);
}

#[test]
fn array_remove_uses_the_arrays_element_type_and_key_nullability() {
    let sql = "CREATE VIEW v AS SELECT ARRAY_REMOVE(ARRAY[1,2,2], CAST(2 AS SMALLINT)) AS a,
        ARRAY_REMOVE(ARRAY[1,NULL], NULL) AS b, ARRAY_REMOVE(ARRAY[NULL,NULL], 2) AS c,
        ARRAY_REMOVE(ARRAY[NULL],CAST(NULL AS DATE)) AS d, CAST(NULL AS DATE) AS k;";
    for level in ["0", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let fields = doc["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|op| {
                op["function"]["body"]["fields"]
                    .as_array()
                    .filter(|f| f.len() == 5)
            })
            .unwrap();
        assert_eq!(
            fields[0]["function"]["path"]["components"][0]["identifier"],
            "array_remove___"
        );
        assert_eq!(fields[0]["arguments"][1]["class"], "DBSPCastExpression");
        assert_eq!(
            fields[1]["function"]["path"]["components"][0]["identifier"],
            "array_remove_NN"
        );
        assert_eq!(fields[2]["class"], "DBSPArrayExpression");
        assert_eq!(fields[2]["data"].as_array().unwrap().len(), 2);
        assert_eq!(fields[3]["arguments"][1]["class"], "DBSPNullLiteral");
        assert_eq!(fields[4]["type"]["class"], "DBSPTypeDate");
    }
}

#[test]
fn flatten_keeps_null_inner_arrays_distinct_from_null_elements() {
    let sql = "CREATE VIEW v AS SELECT ARRAY_FLATTEN(ARRAY[ARRAY[1],NULL]) AS a,
                   ARRAY_FLATTEN(ARRAY[ARRAY[1],ARRAY[2,NULL]]) AS b,
                   ARRAY_FLATTEN(NULL) AS c;";
    for level in ["0", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let fields = checkpoint["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|op| {
                op["function"]["body"]["fields"]
                    .as_array()
                    .filter(|f| f.len() == 3)
            })
            .unwrap();
        for (call, (name, nullable, element_nullable)) in fields.iter().zip([
            ("array_flatten_N", true, false),
            ("array_flatten__", false, true),
        ]) {
            assert_eq!(
                call["function"]["path"]["components"][0]["identifier"],
                name
            );
            assert_eq!(call["type"]["mayBeNull"], nullable);
            assert_eq!(call["type"]["typeArgs"][0]["mayBeNull"], element_nullable);
        }
        assert_eq!(fields[2]["class"], "DBSPArrayExpression");
        assert!(fields[2].get("data").is_none());
        let warnings = checkpoint["diagnostics"]["messages"].as_array().unwrap();
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["type"], "unnecessary function call");
    }
}

#[test]
fn a_nullable_integer_array_cast_prevents_sibling_constant_folding() {
    for (input, expected) in [
        ("1,NULL", "DBSPBinaryExpression"),
        ("1,2", "DBSPI32Literal"),
    ] {
        let sql = format!(
            "CREATE VIEW v AS SELECT ARRAY_FLATTEN(ARRAY[ARRAY[{input}],ARRAY[CAST(3 AS BIGINT)]]) AS a, 2+3 AS b;"
        );
        let output = invoke_with_args(&["-O", "2", "--emit-s2", "test", "abi", "-"], &sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let fields = checkpoint["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|op| {
                op["function"]["body"]["fields"]
                    .as_array()
                    .filter(|f| f.len() == 2)
            })
            .unwrap();
        assert_eq!(fields[1]["class"], expected);
    }
}

#[test]
fn sequence_coerces_bounds_and_derives_its_array_nullability() {
    let sql = "CREATE TABLE t(lo SMALLINT, hi BIGINT NOT NULL);
               CREATE VIEW v AS SELECT SEQUENCE(lo, hi), SEQUENCE('4', NULL),
                   SEQUENCE(-2, 1) FROM t;";
    let result = invoke_with_args(&["--emit-s2", "test", "abi", "-"], sql);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let fields = checkpoint["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|op| {
            op["function"]["body"]["fields"]
                .as_array()
                .filter(|f| f.len() == 3)
        })
        .unwrap();
    for (call, expected) in fields
        .iter()
        .zip(["sequenceN_", "sequence_N", "sequence__"])
    {
        assert_eq!(
            call["function"]["path"]["components"][0]["identifier"],
            expected
        );
        assert_eq!(call["type"]["mayBeNull"], expected.contains('N'));
    }
    for bound in fields[0]["arguments"].as_array().unwrap() {
        assert_eq!(bound["class"], "DBSPCastExpression");
        assert_eq!(bound["type"]["width"], 32);
    }
}

#[test]
fn binary_decoders_preserve_utf8_nullability_and_gunzip_input_width() {
    let sql = "CREATE TABLE t(bytes BINARY(8) NOT NULL, label VARCHAR);
               CREATE VIEW v AS SELECT BIN2UTF8(bytes) AS decoded,
                   GUNZIP(bytes) AS inflated, BIN2UTF8(label) AS encoded FROM t;";
    let output = invoke_with_args(&["--emit-s2", "test", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let circuit: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let fields = circuit["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|op| {
            op["function"]["body"]["fields"]
                .as_array()
                .filter(|f| f.len() == 3)
        })
        .unwrap();
    for (call, (name, nullable)) in
        fields
            .iter()
            .zip([("bin2utf8_", true), ("gunzip_", false), ("bin2utf8N", true)])
    {
        assert_eq!(
            call["function"]["path"]["components"][0]["identifier"],
            name
        );
        assert_eq!(call["type"]["mayBeNull"], nullable);
    }
    for call in &fields[1..] {
        let arg = &call["arguments"][0];
        assert_eq!(arg["class"], "DBSPCastExpression");
        assert_eq!(arg["type"]["fixed"], false);
        assert_eq!(arg["type"]["precision"], -1);
    }
}

#[test]
fn sort_array_preserves_shared_literals_and_null_ordering() {
    let sql = "CREATE VIEW v AS SELECT SORT_ARRAY(ARRAY[2,NULL,-1]),
               SORT_ARRAY(ARRAY[2,NULL,-1],FALSE), ARRAY[2,NULL,-1];";
    for level in ["0", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let circuit: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let fields = circuit["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|op| op["function"]["body"]["fields"].as_array())
            .unwrap();
        assert_eq!(fields.len(), 3);
        let array_values = |field: &serde_json::Value| -> Vec<Option<i32>> {
            field["data"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| {
                    item["source"]["value"]
                        .as_str()
                        .map(|text| text.parse().unwrap())
                })
                .collect()
        };
        assert_eq!(array_values(&fields[2]), [Some(2), None, Some(-1)]);
        if level == "2" {
            assert_eq!(array_values(&fields[0]), [None, Some(-1), Some(2)]);
            assert_eq!(array_values(&fields[1]), [Some(2), Some(-1), None]);
        } else {
            for (call, ascending) in fields.iter().zip([true, false]) {
                assert_eq!(
                    call["function"]["path"]["components"][0]["identifier"],
                    "sort_array"
                );
                assert_eq!(call["arguments"][1]["value"], ascending);
            }
        }
    }
}

#[test]
fn array_reduction_reports_the_argument_that_failed_validation() {
    for (expr, bad_sql) in [
        ("ELEMENT(NULL)", None),
        ("ARRAY_MIN(NULL)", Some("ARRAY_MIN(NULL)")),
        ("ARRAY_MAX((ARRAY[]))", Some("(ARRAY[])")),
        (
            "ELEMENT(((CAST(ARRAY() AS UUID ARRAY))))",
            Some("((CAST(ARRAY() AS UUID ARRAY)))"),
        ),
    ] {
        let sql = format!("CREATE VIEW v AS SELECT {expr} AS x;");
        let output = invoke_with_args(&["--preview", "-"], &sql);
        let preview: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        if let Some(bad_sql) = bad_sql {
            let start = sql.find(bad_sql).unwrap();
            assert_eq!(preview["status"], "error");
            let error = &preview["messages"][0];
            assert_eq!(error["error_type"], "Compilation error");
            assert_eq!(error["start_column"], start + 1);
            assert_eq!(error["end_column"], start + bad_sql.len());
        } else {
            assert_eq!(preview["status"], "bound");
        }
    }
}

#[test]
fn decimal_projection_truncates_toward_zero_and_preserves_siblings_on_overflow() {
    for (literal, fits) in [("-1.29", true), ("-100", false)] {
        let sql = format!("CREATE VIEW v AS SELECT {literal}::DECIMAL(2,1), 2+3;");
        let output = invoke_with_args(&["-O", "2", "--emit-s1", "-"], &sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let relation = doc["statements"].as_array().unwrap().last().unwrap()["root"]["relation"]
            .as_u64()
            .unwrap() as usize;
        let graph = &doc["expressions"];
        let roots = graph["relation_uses"][relation]["roots"]
            .as_array()
            .unwrap();
        let kind = |ordinal: usize| {
            &graph["expressions"][roots[ordinal].as_u64().unwrap() as usize]["kind"]
        };
        if fits {
            assert_eq!(
                kind(0)["literal"]["value"]["value"],
                serde_json::json!({"coefficient":"-12","scale":1})
            );
            assert_eq!(kind(1)["literal"]["value"]["value"], "5");
        } else {
            for (ordinal, key) in [
                "SqlStdOperatorTable.CAST",
                "SqlStdOperatorTable.CHECKED_PLUS",
            ]
            .iter()
            .enumerate()
            {
                let signature = kind(ordinal)["operator"].as_u64().unwrap() as usize;
                let operator = graph["operators"][signature]["object"].as_u64().unwrap() as usize;
                assert_eq!(graph["operator_objects"][operator]["key"], *key);
            }
        }
    }
}

#[test]
fn safe_cast_to_required_variant_is_rejected_unless_the_cast_folds_away() {
    let sql = "CREATE VIEW w AS SELECT SAFE_CAST((PARSE_JSON('1')) AS VARIANT) AS v;";
    for (level, status) in [("0", "error"), ("1", "error"), ("2", "bound")] {
        let output = invoke_with_args(&["-O", level, "--preview", "-"], sql);
        let preview: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(preview["status"], status);
        if status == "error" {
            let diagnostic = &preview["messages"][0];
            assert_eq!(diagnostic["error_type"], "Compilation error");
            assert_eq!(diagnostic["start_column"], 25);
            assert_eq!(diagnostic["end_column"], 63);
        }
    }
}

#[test]
fn null_predicates_preserve_sql_null_and_variant_null_through_lowering() {
    let sql = "CREATE VIEW w AS SELECT
        NULL IS NULL AS untyped,
        TRY_PARSE_JSON(NULL) IS NOT NULL AS parsed,
        VARIANTNULL() IS NULL AS json_null,
        TRY_PARSE_JSON('null') IS NULL AS dynamic;";
    for level in ["0", "1", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let map = doc["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        let values = map["function"]["body"]["fields"].as_array().unwrap();
        assert_eq!(values[0]["value"], true);
        assert_eq!(values[1]["opcode"], "NOT");
        assert_eq!(values[1]["source"]["value"], true);
        assert_eq!(values[2]["value"], false);
        assert_eq!(values[3]["class"], "DBSPIsNullExpression");
        assert_eq!(values[3]["expression"]["class"], "DBSPApplyExpression");
    }
}

#[test]
fn projected_column_null_predicates_keep_nullable_inputs_and_fold_required_columns() {
    let sql = "CREATE TABLE t(x INT NOT NULL, y INT);
               CREATE VIEW w AS SELECT x IS NULL AS a, y IS NOT NULL AS b,
                                       (y IS NULL) IS NULL AS c FROM t;";
    for level in ["0", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let ops = doc["circuit"]["allOperators"].as_array().unwrap();
        let map = ops
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        let fields = &map["function"]["body"]["fields"];
        assert_eq!(fields[0]["value"], false);
        assert_eq!(fields[1]["opcode"], "NOT");
        assert_eq!(fields[1]["source"]["class"], "DBSPIsNullExpression");
        assert_eq!(fields[2]["value"], false);
        if level == "0" {
            assert!(
                map["provenance"]["relation"]["sql"]
                    .as_str()
                    .unwrap()
                    .contains("(`y` IS NULL) IS NULL")
            );
        }
    }
}

#[test]
fn null_predicate_sees_the_expression_substituted_for_a_derived_column() {
    let sql = "CREATE TABLE t(i INT);
               CREATE VIEW w AS SELECT a IS NULL AS b, 1 + 2 AS c
               FROM (SELECT 1 / 0 AS a FROM t) AS d;";
    let output = invoke_with_args(&["-O", "2", "--emit-s2", "test", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let ops = doc["circuit"]["allOperators"].as_array().unwrap();
    let map = ops
        .iter()
        .find(|op| op["class"] == "DBSPMapOperator")
        .unwrap();
    let digest = map["provenance"]["relation"]["digest"].as_str().unwrap();
    assert!(digest.contains("IS NULL(/(1, 0)), +(1, 2)"), "{digest}");
}

#[test]
fn null_predicate_on_values_folds_each_tuple_and_preserves_duplicates() {
    let sql = "CREATE VIEW w AS SELECT a IS NULL AS b FROM
               (SELECT * FROM (VALUES (NULL), (1), (1)) AS s(a)) AS d;";
    let output = invoke_with_args(&["-O", "2", "--emit-s1", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let relation = doc["statements"].as_array().unwrap().last().unwrap()["root"]["relation"]
        .as_u64()
        .unwrap() as usize;
    let graph = &doc["expressions"];
    let values = graph["relation_uses"][relation]["roots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| {
            graph["expressions"][id.as_u64().unwrap() as usize]["kind"]["literal"]["value"]["value"]
                .as_bool()
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [true, false, false]);
}

#[test]
fn values_substitution_preserves_sibling_arithmetic_on_division_by_zero() {
    for (rows, expected) in [
        ("(0), (0)", "+(2, 2), /(1, 0)"),
        ("(0), (1)", "4, /(1, $0)"),
    ] {
        let sql = format!("CREATE LOCAL VIEW w AS SELECT 2+2, 1/a FROM (VALUES {rows}) AS s(a);");
        let result = invoke_with_args(&["-O", "2", "--emit-s2", "test", "abi", "-"], &sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let ops = doc["circuit"]["allOperators"].as_array().unwrap();
        let map = ops
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        let digest = map["provenance"]["relation"]["digest"].as_str().unwrap();
        assert!(digest.contains(expected), "{digest}");
    }
}

#[test]
fn null_typed_values_column_uses_a_null_literal_and_decimal_arithmetic() {
    let result = invoke_with_args(
        &["-O", "0", "--emit-s2", "test", "abi", "-"],
        "CREATE LOCAL VIEW v AS SELECT a, a IS NOT NULL, a+1 FROM (VALUES (NULL)) AS s(a);",
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let ops = doc["circuit"]["allOperators"].as_array().unwrap();
    let map = ops
        .iter()
        .find(|op| op["class"] == "DBSPMapOperator")
        .unwrap();
    let fields = &map["function"]["body"]["fields"];
    assert_eq!(fields[0]["class"], "DBSPNullLiteral");
    assert_eq!(fields[1]["opcode"], "NOT");
    assert_eq!(fields[1]["source"]["value"], true);
    assert_eq!(fields[2]["type"]["precision"], 38);
    assert_eq!(fields[2]["type"]["scale"], 19);
}

#[test]
fn quoted_column_references_preserve_case_and_diagnostic_spelling() {
    let sql = r#"CREATE LOCAL VIEW v AS SELECT "A" IS NULL, "S"."a""x" FROM (VALUES (NULL, 1)) AS "S"("A", "a""x");"#;
    let output = invoke("--emit-s1", sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let source = &doc["statements"].as_array().unwrap().last().unwrap()["source"];
    assert!(
        source["diagnostic_text"]
            .as_str()
            .unwrap()
            .contains(r#"SELECT (S."A" IS NULL), "S"."a""x""#)
    );
    assert!(
        source["statement_text"]
            .as_str()
            .unwrap()
            .contains(r#"SELECT `S`.`A` IS NULL, `S`.`a"x`"#)
    );
    for invalid in [
        sql.replace(r#""A" IS"#, "a IS"),
        sql.replace(r#""S"."a""x""#, r#"s."a""x""#),
    ] {
        assert!(!invoke("--emit-s1", &invalid).status.success());
    }
}

#[test]
fn quoted_table_columns_resolve_by_name_and_preserve_catalog_spelling() {
    let sql = r#"CREATE TABLE t("k" INT NOT NULL, "K" INT, PRIMARY KEY (k));
                 INSERT INTO t("K", k) VALUES (2, 1);
                 CREATE VIEW v AS SELECT "K", k FROM t WHERE k > 0;"#;
    let output = invoke_with_args(&["--emit-s2", "test", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let metadata = &doc["circuit"]["metadata"];
    let fields = |kind: &str, name: &str| {
        let table = metadata[kind].as_array().unwrap().iter()
            .find(|table| table["name"] == name).unwrap();
        table["fields"].as_array().unwrap().iter().map(|field| {
            (field["name"].as_str().unwrap(), field["case_sensitive"].as_bool().unwrap())
        }).collect::<Vec<_>>()
    };
    assert_eq!(fields("inputs", "t"), [("k", true), ("K", true)]);
    assert_eq!(fields("outputs", "v"), [("K", true), ("k", false)]);
}

#[test]
fn variant_function_errors_point_to_the_call() {
    for (sql, expected) in [
        ("CREATE VIEW w AS SELECT TYPEOF(1);", "VARIANT"),
        ("CREATE VIEW w AS SELECT JSON_KEYS(1);", "VARIANT"),
        ("CREATE VIEW w AS SELECT JSON_OBJECT_KEYS();", "1 argument"),
        ("CREATE TABLE t(x BOOLEAN);\nCREATE VIEW w AS SELECT JSON_EACH_DATE(x) FROM t;", "VARIANT"),
        (
            "CREATE TABLE t(x BOOLEAN);\nCREATE VIEW w AS SELECT TYPEOF(x) FROM t;",
            "VARIANT",
        ),
        ("CREATE VIEW w AS SELECT TYPEOF();", "TYPEOF"),
        ("CREATE VIEW w AS SELECT VARIANTNULL(1);", "VARIANTNULL"),
    ] {
        let output = invoke("--preview", sql);
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["status"], "error");
        let error = &report["messages"][0];
        assert_eq!(error["error_type"], "Compilation error");
        assert_eq!(error["start_line_number"], sql.lines().count());
        assert_eq!(error["start_column"], 25);
        assert!(error["message"].as_str().unwrap().contains(expected));
    }
}

#[test]
fn speculative_folding_reports_each_decimal_type_once() {
    for from in ["", " FROM t"] {
        let sql = format!(
            "CREATE TABLE t(k INT); CREATE VIEW v AS SELECT
            POWER(CAST(1 AS DECIMAL),CAST(2 AS DECIMAL)) AS n, SQRT(4) AS s{from};"
        );
        let output = invoke("--preview", &sql);
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let warnings: Vec<_> = doc["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["error_type"] == "DECIMAL precision and scale unspecified")
            .map(|m| m["start_column"].as_u64().unwrap())
            .collect();
        let positions: Vec<_> = sql
            .lines()
            .last()
            .unwrap()
            .match_indices("DECIMAL")
            .map(|(index, _)| index as u64 + 1)
            .collect();
        assert_eq!(warnings, positions, "{sql}");
    }
}

#[test]
fn exists_checks_cardinality_after_binding_its_correlated_names() {
    for (predicate, expected) in [
        ("EXISTS (SELECT t.k)", "LogicalTableScan"),
        ("NOT EXISTS (VALUES (1), (2))", "LogicalValues"),
        ("EXISTS (SELECT s.b FROM s WHERE FALSE)", "LogicalValues"),
        (
            "EXISTS (SELECT COUNT(*) FROM s WHERE s.b=t.k)",
            "LogicalTableScan",
        ),
        (
            "NOT EXISTS (SELECT COUNT(*) FROM s WHERE FALSE)",
            "LogicalValues",
        ),
    ] {
        let sql = format!(
            "CREATE TABLE t(k INT); CREATE TABLE s(b INT);
            CREATE VIEW v AS SELECT k FROM t WHERE {predicate};"
        );
        for level in ["0", "2"] {
            let output = invoke_with_args(&["-O", level, "--emit-s1", "-"], &sql);
            assert!(
                output.status.success(),
                "{sql}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            let view = doc["statements"].as_array().unwrap().last().unwrap();
            let root = view["root"]["relation"].as_u64().unwrap() as usize;
            assert_eq!(
                doc["producers"]["relations"][root]["form"], expected,
                "{sql}"
            );
        }
    }
}

#[test]
fn exists_join_preserves_outer_rows_and_shares_identical_table_scans() {
    for level in ["0", "2"] {
        for (predicate, aggregates, scans) in [
            ("EXISTS (SELECT 1 FROM s)", 1, 2),
            ("NOT EXISTS (SELECT 1 FROM s)", 0, 2),
            ("EXISTS (SELECT DISTINCT b FROM s)", 2, 2),
            ("EXISTS (SELECT DISTINCT b FROM s WHERE b=1)", 1, 2),
            ("EXISTS (SELECT 1 FROM t WHERE i IS NULL)", 1, 1),
            ("EXISTS (SELECT 1 FROM t AS other_t)", 1, 2),
            ("EXISTS (SELECT t.i FROM s WHERE b=t.i)", 1, 2),
            ("NOT EXISTS (SELECT t.i FROM s WHERE t.i=b)", 1, 2),
        ] {
            let sql = format!(
                "CREATE TABLE t(i INT); CREATE TABLE s(b INT); CREATE VIEW v AS SELECT i FROM t WHERE {predicate};"
            );
            let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], &sql);
            assert!(
                output.status.success(),
                "{sql}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            let relations = checkpoint["calcite_plan"]["v"]["rels"].as_array().unwrap();
            let count = |kind| relations.iter().filter(|rel| rel["relOp"] == kind).count();
            assert_eq!(count("LogicalTableScan"), scans, "{sql}");
            assert_eq!(count("LogicalAggregate"), aggregates, "{sql}");
            assert_eq!(count("LogicalJoin"), 1, "{sql}");
        }
    }
}

#[test]
fn correlated_exists_groups_by_every_outer_key() {
    for level in ["0", "2"] {
        for negation in ["", "NOT "] {
            let sql = format!(
                "CREATE TABLE t(a INT, b INT); CREATE TABLE s(x INT, y INT); \
                 CREATE VIEW v AS SELECT a FROM t WHERE {negation}EXISTS \
                 (SELECT 1 FROM s WHERE y=t.b AND x=t.a AND x>0);"
            );
            let result = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], &sql);
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
            let relations = checkpoint["calcite_plan"]["v"]["rels"].as_array().unwrap();
            let aggregate = relations
                .iter()
                .find(|r| r["relOp"] == "LogicalAggregate")
                .unwrap();
            assert_eq!(aggregate["group"], serde_json::json!([0, 1]));
        }
    }
}

#[test]
fn correlated_exists_intersects_bounds_and_rejects_null_keys() {
    for (sql_type, null_policy, equality) in [
        ("INTEGER", "; NULL AS FALSE", "IS NOT DISTINCT FROM"),
        ("SMALLINT", "", "="),
    ] {
        let sql = format!(
            "CREATE TABLE t(k {sql_type}); CREATE TABLE s(b {sql_type}); \
             CREATE VIEW v AS SELECT k FROM t WHERE EXISTS \
             (SELECT 1 FROM s WHERE b=k AND b>0 AND b<10 AND b>2);"
        );
        let output = invoke_with_args(&["-O", "2", "--emit-s2", "test", "abi", "-"], &sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let operators = checkpoint["circuit"]["allOperators"].as_array().unwrap();
        let digests: Vec<_> = operators
            .iter()
            .filter_map(|op| op["provenance"]["relation"]["digest"].as_str())
            .collect();
        let range = format!("Sarg[(2..10){null_policy}]");
        assert!(digests.iter().any(|d| d.contains(&range)), "{digests:?}");
        let condition = format!("condition={equality}($0, $1)");
        assert!(
            digests.iter().any(|d| d.contains(&condition)),
            "{digests:?}"
        );
    }
}

#[test]
fn inequality_exists_reuses_the_domain_and_scopes_nested_join_aliases() {
    for level in ["0", "2"] {
        for negation in ["", "NOT "] {
            // Identifier names collide with generated aliases. Only the aliases
            // change when a nested join moves into the right side of a LEFT JOIN.
            let sql = format!(
                "CREATE TABLE t(t1 INT, t2 INT); CREATE TABLE s(t1 INT, t2 INT); \
                 CREATE VIEW v AS SELECT t1 FROM t WHERE {negation}EXISTS \
                 (SELECT 1 FROM s WHERE s.t1 <> t.t1);"
            );
            let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], &sql);
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            let relations = checkpoint["calcite_plan"]["v"]["rels"].as_array().unwrap();
            assert_eq!(
                relations
                    .iter()
                    .filter(|r| r["relOp"] == "LogicalAggregate")
                    .count(),
                2
            );
            let joins: Vec<_> = relations
                .iter()
                .filter(|r| r["relOp"] == "LogicalJoin")
                .collect();
            assert_eq!(joins.len(), 2);
            let operators = checkpoint["circuit"]["allOperators"].as_array().unwrap();
            let join_sql: Vec<_> = operators
                .iter()
                .filter_map(|op| op["provenance"]["relation"]["sql"].as_str())
                .filter(|sql| sql.starts_with("SELECT *\n") && sql.contains(" JOIN "))
                .collect();
            if negation.is_empty() {
                let domain = relations
                    .iter()
                    .find(|r| r["id"] == joins[0]["inputs"][0])
                    .unwrap();
                assert_eq!(domain["inputs"][0], joins[1]["inputs"][1]);
                assert!(
                    join_sql
                        .iter()
                        .any(|sql| sql.contains("`t2`.`t1` <> `t1`.`t1`"))
                );
            } else {
                assert!(
                    join_sql
                        .iter()
                        .any(|sql| sql.contains("LEFT JOIN")
                            && sql.contains("`t3`.`t1` <> `t2`.`t1`"))
                );
            }
        }
    }
}

#[test]
fn correlated_exists_pushes_the_outer_expression_and_keeps_the_join_key() {
    let sql = "CREATE TABLE t(a INT, k INT, unused INT); CREATE TABLE s(b INT);
               CREATE VIEW v AS SELECT a+1 FROM t WHERE EXISTS (SELECT t.k FROM s WHERE b=t.k);";
    for level in ["0", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let relations = checkpoint["calcite_plan"]["v"]["rels"].as_array().unwrap();
        let join = relations
            .iter()
            .find(|r| r["relOp"] == "LogicalJoin")
            .unwrap();
        let input = relations
            .iter()
            .find(|r| r["id"] == join["inputs"][0])
            .unwrap();
        assert_eq!(input["fields"], serde_json::json!(["k", "EXPR$0"]));
        let operators = checkpoint["circuit"]["allOperators"].as_array().unwrap();
        assert!(operators
            .iter()
            .filter_map(|op| op["provenance"]["relation"]["sql"].as_str())
            .any(|sql| sql.contains("INNER JOIN") && sql.contains("`a` + 1 AS `EXPR$0`")));
    }
}

#[test]
fn overflowing_smallint_cast_defers_the_whole_projection() {
    for (input, expected) in [("-(32768)", "literal"), ("-32769", "call")] {
        let sql = format!("CREATE VIEW v AS SELECT CAST({input} AS SMALLINT) AS n, 1+2 AS s;");
        let output = invoke_with_args(&["-O", "2", "--emit-s1", "-"], &sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let view = doc["statements"].as_array().unwrap().last().unwrap();
        let relation = view["root"]["relation"].as_u64().unwrap() as usize;
        let graph = &doc["expressions"];
        let roots = graph["relation_uses"][relation]["roots"]
            .as_array()
            .unwrap();
        for root in roots {
            let expr = &graph["expressions"][root.as_u64().unwrap() as usize];
            assert_eq!(expr["kind"]["kind"], expected, "{sql}");
        }
    }
}

#[test]
fn signed_literals_keep_their_width_and_source_range_in_arithmetic() {
    let expression = "(+2 * -2) + -9223372036854775808";
    let sql = format!("CREATE VIEW v AS SELECT {expression} AS x;");
    let output = invoke_with_args(&["-O", "0", "--emit-s2", "test", "abi", "-"], &sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let s2: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let map = s2["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["class"] == "DBSPMapOperator")
        .unwrap();
    let sum = &map["function"]["body"]["fields"][0];
    assert_eq!(
        sum["position"]["start_column"],
        sql.find(expression).unwrap() + 1
    );
    assert_eq!(sum["right"]["value"], i64::MIN.to_string());
}

#[test]
fn absolute_value_keeps_checked_arithmetic_in_its_projection() {
    let sql = "CREATE VIEW v AS SELECT ABS(ABS(3/0)) AS a, 2+3 AS b;";
    let output = invoke_with_args(&["-O", "2", "--emit-s2", "test", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let s2: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let map = s2["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["class"] == "DBSPMapOperator")
        .unwrap();
    let fields = &map["function"]["body"]["fields"];
    assert_eq!(fields[0]["class"], "DBSPApplyExpression");
    assert_eq!(fields[1]["class"], "DBSPBinaryExpression");
}

#[test]
fn control_characters_in_strings_survive_binding_and_temporal_coercion() {
    let value = "a\0\u{b}\u{1f}\u{7f}b";
    let sql = format!(
        "CREATE VIEW v AS SELECT '{value}' AS s, FORMAT_DATE('%Y', '\0\u{b}2024-01-01\u{1f}') AS d;"
    );
    let output = invoke_with_args(&["-O", "2", "--emit-s2", "test", "abi", "-"], &sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let s2: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let map = s2["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["class"] == "DBSPMapOperator")
        .unwrap();
    let fields = &map["function"]["body"]["fields"];
    assert_eq!(fields[0]["value"], value);
    assert_eq!(fields[1]["arguments"][1]["value"], 19723);
}

#[test]
fn format_calls_keep_runtime_casts_and_fold_datetimes_at_their_own_stage() {
    for (pattern, source) in [("p", "FROM t"), ("'%Y'", "")] {
        for (level, sibling, dates_fold) in [
            ("0", "2024-02-00", false),
            ("2", "2024-02-00", true),
            ("2", "bad", false),
        ] {
            let sql = format!(
                "CREATE TABLE t(p VARCHAR); CREATE VIEW v AS SELECT
                 FORMAT_DATE({pattern}, '2024-01-01'), FORMAT_DATE({pattern}, '{sibling}'),
                 FORMAT_TIME({pattern}, ' 12:00:02.300 '),
                 FORMAT_TIMESTAMP({pattern}, 'bad') {source};"
            );
            let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], &sql);
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let s2: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            let projection = s2["circuit"]["allOperators"]
                .as_array()
                .unwrap()
                .iter()
                .find(|op| op["class"] == "DBSPMapOperator")
                .unwrap();
            let fields = &projection["function"]["body"]["fields"];
            let input = |index: usize| &fields[index]["arguments"][1];
            if dates_fold {
                assert_eq!(input(0)["value"], 19723);
                assert_eq!(input(1)["value"], 19753);
            } else {
                assert_eq!(input(0)["class"], "DBSPCastExpression");
                assert_eq!(input(1)["class"], "DBSPCastExpression");
            }
            assert_eq!(input(2)["value"], "12:00:02.3");
            assert_eq!(input(3)["class"], "DBSPCastExpression");
        }
    }
}

#[test]
fn constant_folding_respects_the_sql_optimization_level() {
    let sql = "CREATE VIEW v AS SELECT 1 + 2 AS x;";
    for level in ["0", "1", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s1", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let s1: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let options = &s1["context"]["options"]["languageOptions"];
        assert_eq!(options["optimizationLevel"], level.parse::<i32>().unwrap());
        let relations = s1["properties"]["relations"].as_array().unwrap();
        let project = relations.iter().any(|r| r["fields"]["kind"] == "project");
        let operators = s1["expressions"]["operator_objects"].as_array().unwrap();
        let plus = operators
            .iter()
            .any(|op| op["key"] == "SqlStdOperatorTable.CHECKED_PLUS");
        assert_eq!(project, level != "2");
        assert_eq!(plus, level != "2");
        let direct = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        let replay = invoke_with_args(&["--lower-s1", "test", "abi", "-"], &s1.to_string());
        assert!(direct.status.success() && replay.status.success());
        assert_eq!(direct.stdout, replay.stdout);
    }
    assert_eq!(
        invoke_with_args(&["-O", "3", "--emit-s1", "-"], "")
            .status
            .code(),
        Some(2)
    );
}

#[test]
fn constant_remainders_preserve_divisor_width_and_batch_errors() {
    let result = invoke(
        "--emit-s1",
        "CREATE LOCAL VIEW v AS SELECT MOD((-8)::BIGINT, 3::SMALLINT), (-9223372036854775808)::BIGINT % (-1)::BIGINT;",
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let graph = &doc["expressions"];
    let root = doc["statements"].as_array().unwrap().last().unwrap()["root"]["relation"]
        .as_u64()
        .unwrap() as usize;
    let ids = graph["relation_uses"][root]["roots"].as_array().unwrap();
    let expr = |index: usize| &graph["expressions"][ids[index].as_u64().unwrap() as usize];
    assert_eq!(expr(0)["kind"]["literal"]["value"]["value"], "-2");
    assert_eq!(expr(1)["kind"]["literal"]["value"]["value"], "0");
    assert_eq!(
        doc["table"]["type_table"]["types"][expr(0)["ty"].as_u64().unwrap() as usize]["kind"]
            ["width"],
        "i16"
    );

    let result = invoke(
        "--emit-s1",
        "CREATE VIEW v AS SELECT '-32768'::SMALLINT % 0::SMALLINT;",
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let doc: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let graph = &doc["expressions"];
    let operator = |expr: &serde_json::Value| {
        let operator = expr["kind"]["operator"].as_u64()? as usize;
        let object = graph["operators"][operator]["object"].as_u64()? as usize;
        graph["operator_objects"][object]["key"].as_str()
    };
    let modulo = graph["expressions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|expr| operator(expr) == Some("SqlStdOperatorTable.MOD"))
        .unwrap();
    let left = modulo["kind"]["arguments"][0].as_u64().unwrap() as usize;
    assert_eq!(
        operator(&graph["expressions"][left]),
        Some("SqlStdOperatorTable.CAST")
    );

    for divisor in ["0", "NULL"] {
        let sql = format!("CREATE LOCAL VIEW v AS SELECT 1+2, 8 % {divisor};");
        let result = invoke("--emit-s1", &sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let calls = &doc["expressions"]["operator_objects"];
        for op in [
            "SqlStdOperatorTable.MOD",
            "SqlStdOperatorTable.CHECKED_PLUS",
        ] {
            assert!(
                calls
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|call| call["key"] == op),
                "{calls}"
            );
        }
    }
}

#[test]
fn unreduced_rounding_preserves_decimal_type_nullability_and_source_ranges() {
    let sql = "CREATE VIEW v AS SELECT ROUND(15.50,1) AS d, ROUND(7, CAST(NULL AS INT)) AS i, ROUND(-15.5::DOUBLE) AS x;";
    for level in ["0", "1"] {
        let result = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let messages = checkpoint["diagnostics"]["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["type"], "Useless operation");
        assert_eq!(messages[0]["range"]["start_column"], 46);

        let map = checkpoint["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        let fields = &map["function"]["body"]["fields"];
        let decimal = &fields[0];
        assert_eq!(
            decimal["function"]["path"]["components"][0]["identifier"],
            "round_SqlDecimal_i32"
        );
        assert_eq!(decimal["type"]["precision"], 4);
        assert_eq!(decimal["type"]["scale"], 2);
        assert_eq!(fields[1]["class"], "DBSPCastExpression");
        assert_eq!(fields[1]["source"]["value"], "7");
        let negate = &fields[2]["arguments"][0];
        assert_eq!(negate["opcode"], "NEG");
        assert_eq!(negate["position"]["start_column"], 85);
        assert_eq!(negate["position"]["end_column"], 98);
        assert_eq!(negate["source"]["position"], negate["position"]);
    }
}

#[test]
fn slice_folding_preserves_sibling_reductions_and_index_widths() {
    for (input, sibling) in [
        ("'abc'", "DBSPBinaryExpression"),
        ("'😀abc'", "DBSPI32Literal"),
    ] {
        let sql = format!("CREATE VIEW v AS SELECT SUBSTRING({input} FROM 1 FOR -2), 1+2;");
        let result = invoke_with_args(&["-O", "2", "--emit-s2", "test", "abi", "-"], &sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let map = checkpoint["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        let fields = &map["function"]["body"]["fields"];
        assert_eq!(
            fields[0]["function"]["path"]["components"][0]["identifier"],
            "substring3___"
        );
        assert_eq!(fields[1]["class"], sibling);
    }
    let sql =
        "CREATE VIEW v AS SELECT SUBSTRING('abc', 9223372036854775807), LEFT('abc', 2::SMALLINT);";
    let result = invoke_with_args(&["-O", "2", "--emit-s1", "-"], sql);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let bound: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let strings: Vec<_> = bound["expressions"]["expressions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["kind"]["literal"]["value"]["value"].as_str())
        .collect();
    assert_eq!(strings, ["", "ab"]);
}

#[test]
fn substr_converts_negative_indices_and_nullable_bounds_to_searched_case() {
    let fields = |level: &str, query: &str| {
        let sql = format!("CREATE VIEW v AS SELECT {query};");
        let result = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], &sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let map = checkpoint["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        map["function"]["body"]["fields"].clone()
    };

    let binary = fields("0", "SUBSTR(X'0123', NULL::SMALLINT, 2::BIGINT) AS s");
    assert_eq!(binary[0]["condition"]["opcode"], "WRAP_BOOL");
    assert_eq!(
        binary[0]["negative"]["function"]["path"]["components"][0]["identifier"],
        "binary_substring3_N_"
    );

    let negative = fields("0", "SUBSTR('abc', -1) AS s");
    assert_eq!(negative[0]["arguments"][1]["negative"]["condition"]["opcode"], "LT");
    assert_eq!(negative[0]["arguments"][1]["negative"]["positive"]["opcode"], "ADD");

    let wrapped = fields("2", "SUBSTR('😀abc', 1::BIGINT) AS s");
    assert_eq!(
        wrapped[0]["function"]["path"]["components"][0]["identifier"],
        "substring2__"
    );

    // Checking the three-argument bound overflows INTEGER. The executor
    // preserves the call and also leaves the sibling addition for runtime.
    let overflow = fields("2", "SUBSTR('abc', 2147483647, 2) AS s, 1+2 AS n");
    assert_eq!(overflow[0]["condition"]["opcode"], "LT");
    assert_eq!(overflow[1]["opcode"], "ADD");
}

#[test]
fn boolean_projections_preserve_nullable_types_and_reduce_repeated_terms() {
    let sql = "CREATE TABLE t(a BOOLEAN, b BOOLEAN NOT NULL, c BOOLEAN, d BOOLEAN);
               CREATE VIEW v AS SELECT a AND c AND d AND a AS balanced,
                   b OR a AS nullable, b IS FALSE AS required, a AND (a OR b) AS absorbed FROM t;";
    for level in ["0", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let map = checkpoint["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        let fields = &map["function"]["body"]["fields"];
        assert_eq!(fields[0]["left"]["opcode"], "AND");
        assert_eq!(fields[1]["type"]["mayBeNull"], true);
        assert_eq!(fields[1]["type"]["position"]["start_column"], 0);
        assert_eq!(fields[2]["type"], fields[2]["source"]["type"]);
        if level == "0" {
            assert_eq!(fields[0]["right"]["opcode"], "AND");
            assert_eq!(fields[2]["opcode"], "IS_FALSE");
            assert_eq!(fields[3]["right"]["opcode"], "OR");
        } else {
            assert_eq!(fields[0]["right"]["fieldNo"], 3);
            assert_eq!(fields[2]["opcode"], "NOT");
            assert_eq!(fields[3]["fieldNo"], 0);
        }
    }
}

#[test]
fn disjoint_integer_bounds_preserve_nulls_and_endpoint_order() {
    let sql = "CREATE TABLE t(i INT); CREATE VIEW v AS
               SELECT (i >= 5) OR (0 > i) AS outside FROM t;";
    for level in ["0", "2"] {
        let result = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let map = checkpoint["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        let expression = &map["function"]["body"]["fields"][0];
        assert_eq!(expression["type"]["mayBeNull"], true);
        assert_eq!(expression["opcode"], "OR");
        if level == "0" {
            assert_eq!(expression["left"]["opcode"], "GTE");
            assert_eq!(expression["right"]["left"]["value"], "0");
        } else {
            assert_eq!(expression["left"]["opcode"], "LT");
            assert_eq!(expression["left"]["right"]["value"], "0");
            assert_eq!(expression["right"]["opcode"], "GTE");
            assert_eq!(expression["right"]["right"]["value"], "5");
        }
    }
}

#[test]
fn filter_comparison_spans_follow_the_infix_expression_list() {
    let prefix = "CREATE TABLE t(i BIGINT); CREATE VIEW v AS SELECT i FROM t WHERE ";
    for (predicate, op, expected_root, expected_right) in [
        ("((i > 1 AND i < 4))", "AND", "i > 1 AND i < 4", "i < 4"),
        (
            "i < 0 OR i > 5::BIGINT",
            "OR",
            "WHERE i < 0 OR i > 5::BIGINT",
            "WHERE i < 0 OR i > 5::BIGINT",
        ),
        (
            "(i < 0 OR (i > 5::BIGINT))",
            "OR",
            "(i < 0 OR (i > 5::BIGINT))",
            "(i > 5::BIGINT)",
        ),
    ] {
        let sql = format!("{prefix}{predicate};");
        let result = invoke_with_args(&["-O", "0", "--emit-s2", "test", "abi", "-"], &sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let filter = checkpoint["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["class"] == "DBSPFilterOperator")
            .unwrap();
        let condition = &filter["function"]["body"]["source"];
        assert_eq!(condition["opcode"], op);
        for (expr, expected) in [
            (condition, expected_root),
            (&condition["right"], expected_right),
        ] {
            let start = expr["position"]["start_column"].as_u64().unwrap() as usize - 1;
            let end = expr["position"]["end_column"].as_u64().unwrap() as usize;
            assert_eq!(&sql[start..end], expected);
        }
    }
}

#[test]
fn retained_patterns_distinguish_untyped_nulls_and_keep_escape_arguments() {
    let sql = "CREATE VIEW v AS SELECT NULL LIKE '%' AS input_null, 'a' LIKE NULL AS pattern_null,
               'abc' NOT ILIKE 'a#%' ESCAPE '#' AS escaped, '😀' LIKE '😀' AS supplementary;";
    let result = invoke_with_args(&["-O", "0", "--emit-s2", "test", "abi", "-"], sql);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let map = checkpoint["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["class"] == "DBSPMapOperator")
        .unwrap();
    let fields = &map["function"]["body"]["fields"];
    assert_eq!(
        fields[0]["function"]["path"]["components"][0]["identifier"],
        "like2N_"
    );
    assert_eq!(
        fields[0]["arguments"][0]["source"]["class"],
        "DBSPNullLiteral"
    );
    assert_eq!(fields[1]["class"], "DBSPBoolLiteral");
    assert_eq!(fields[1]["type"]["mayBeNull"], true);
    assert_eq!(fields[2]["opcode"], "NOT");
    assert_eq!(
        fields[2]["source"]["function"]["path"]["components"][0]["identifier"],
        "ilike3___"
    );
    assert_eq!(fields[2]["source"]["arguments"][2]["value"], "#");
    assert_eq!(fields[3]["arguments"][0]["value"], "😀");
    assert!(
        map["provenance"]["relation"]["sql"]
            .as_str()
            .unwrap()
            .contains("(_UTF-8'😀') LIKE (_UTF-8'😀')")
    );
}

#[test]
fn column_patterns_keep_sql_spelling_and_normalize_only_unescaped_wildcards() {
    let sql = "CREATE TABLE t(s VARCHAR, e VARCHAR); CREATE VIEW v AS \
               SELECT s LIKE '#_%__%%' ESCAPE '#' AS b, s NOT LIKE '%%' ESCAPE e AS n \
               FROM t WHERE s LIKE '%';";
    let result = invoke("--emit-s1", sql);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let program: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let expressions = program["expressions"]["expressions"].as_array().unwrap();
    let values: Vec<_> = expressions
        .iter()
        .filter_map(|e| e["kind"]["literal"]["value"]["value"].as_str())
        .collect();
    assert!(values.contains(&"#___%"));
    let operators: Vec<_> = program["expressions"]["operator_objects"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|op| op["key"].as_str())
        .collect();
    for op in ["LIKE", "IS_NOT_NULL", "IS_NULL", "AND"] {
        assert!(
            operators.contains(&format!("SqlStdOperatorTable.{op}").as_str()),
            "{operators:?}"
        );
    }
    let statement = &program["statements"].as_array().unwrap().last().unwrap()["source"];
    assert!(statement["statement_text"]
        .as_str()
        .unwrap()
        .contains("'#_%__%%'"));
}

#[test]
fn binary_slice_uses_nullable_column_indices_and_preserves_cast_origin() {
    let sql = "CREATE TABLE t(b VARBINARY NOT NULL, i SMALLINT, j BIGINT NOT NULL); CREATE VIEW v AS SELECT SUBSTRING(b FROM i FOR j) AS s FROM t;";
    for level in ["0", "2"] {
        let result = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let map = checkpoint["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        let slice = &map["function"]["body"]["fields"][0];
        assert_eq!(
            slice["function"]["path"]["components"][0]["identifier"],
            "binary_substring3_N_"
        );
        for (index, nullable) in [(1, true), (2, false)] {
            let cast = &slice["arguments"][index];
            assert_eq!(cast["class"], "DBSPCastExpression");
            assert_eq!(cast["position"], slice["position"]);
            assert_eq!(cast["type"]["width"], 32);
            assert_eq!(cast["type"]["mayBeNull"], nullable);
            assert_eq!(cast["type"]["sourceEmpty"], false);
        }
    }
}

#[test]
fn slice_index_fixed_by_filter_folds_and_keeps_the_output_nullable() {
    let sql =
        "CREATE TABLE t(i SMALLINT); CREATE VIEW v AS SELECT LEFT('ab',i) AS s FROM t WHERE i = 1;";
    let result = invoke_with_args(&["-O", "2", "--emit-s2", "test", "abi", "-"], sql);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let map = checkpoint["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["class"] == "DBSPMapOperator")
        .unwrap();
    let cast = &map["function"]["body"]["fields"][0]["expression"];
    assert_eq!(cast["class"], "DBSPCastExpression");
    assert_eq!(cast["type"]["mayBeNull"], true);
    assert_eq!(cast["source"]["type"]["mayBeNull"], false);
    assert_eq!(cast["source"]["value"], "a");
}

#[test]
fn retained_math_calls_keep_pi_names_overloads_and_strict_nulls() {
    let sql = "CREATE VIEW v AS SELECT pi, LOG(2, PI) AS l, SINH('1'::DOUBLE) AS s, LN(ROUND(NULL, NULL)) AS n;";
    let result = invoke_with_args(&["-O", "1", "--emit-s2", "test", "abi", "-"], sql);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let map = checkpoint["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["class"] == "DBSPMapOperator")
        .unwrap();
    let fields = &map["function"]["body"]["fields"];
    let function = |field: &serde_json::Value| {
        field["function"]["path"]["components"][0]["identifier"].as_str().unwrap().to_owned()
    };
    assert_eq!(checkpoint["calcite_plan"]["v"]["rels"][1]["fields"][0], "pi");
    assert_eq!(function(&fields[0]), "pi");
    assert_eq!(function(&fields[1]), "log_d_d");
    assert_eq!(fields[1]["arguments"][0]["class"], "DBSPCastExpression");
    assert_eq!(function(&fields[2]), "sinh_d");
    assert_eq!(fields[3]["class"], "DBSPDoubleLiteral");
    assert!(fields[3].get("value").is_none());
}

#[test]
fn null_casts_warn_at_the_token_that_omits_decimal_precision() {
    let sql = "CREATE VIEW v AS SELECT ROUND((NULL)::DECIMAL) AS v,\n    CAST(NULL AS /* type */ NUMERIC) AS n;";
    for level in ["0", "2"] {
        let result = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
        let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let messages = checkpoint["diagnostics"]["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 2);
        for (message, (line, start, end)) in messages.iter().zip([(1, 39, 45), (2, 29, 35)]) {
            assert_eq!(message["type"], "DECIMAL precision and scale unspecified");
            assert_eq!(message["range"]["start_line_number"], line);
            assert_eq!(message["range"]["start_column"], start);
            assert_eq!(message["range"]["end_column"], end);
        }
    }
}

#[test]
fn binary_all_set_retains_both_projected_scans_of_a_table() {
    for (sql_operator, relation_form) in [
        ("UNION ALL", "LogicalUnion"),
        ("INTERSECT ALL", "LogicalIntersect"),
        ("EXCEPT ALL", "LogicalMinus"),
    ] {
        let sql = format!(
            "CREATE TABLE t(a INT, b INT); CREATE LOCAL VIEW v AS SELECT a FROM t {sql_operator} SELECT a FROM t;"
        );
        let result = invoke("--emit-s1", &sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let relations = doc["producers"]["relations"].as_array().unwrap();
        let set = relations
            .iter()
            .find(|r| r["form"] == relation_form)
            .unwrap();
        let inputs = set["inputs"].as_array().unwrap();
        assert_eq!(inputs.len(), 2);
        let scans = inputs
            .iter()
            .map(|input| {
                let project = &relations[input.as_u64().unwrap() as usize];
                assert_eq!(project["form"], "LogicalProject");
                project["inputs"][0].as_u64().unwrap() as usize
            })
            .collect::<Vec<_>>();
        assert_ne!(scans[0], scans[1]);
        for scan in scans {
            assert_eq!(relations[scan]["form"], "LogicalTableScan");
        }
    }
}

#[test]
fn repeated_set_inputs_preserve_bag_multiplicity_and_column_names() {
    let sql = "CREATE TABLE t(a INT, b INT);
        CREATE LOCAL VIEW empty_result AS SELECT a AS x,b FROM t EXCEPT SELECT a AS y,b FROM t;
        CREATE VIEW v AS SELECT a+1 FROM t EXCEPT ALL SELECT a+1 FROM t EXCEPT ALL SELECT a+1 FROM t;";
    for level in ["0", "1", "2"] {
        let result = invoke_with_args(&["-O", level, "--emit-s1", "-"], sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let bound: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let statements = bound["statements"].as_array().unwrap();
        let relations = bound["producers"]["relations"].as_array().unwrap();
        let node = |id: &serde_json::Value| &relations[id.as_u64().unwrap() as usize];
        let empty = node(&statements[statements.len() - 2]["root"]["relation"]);
        assert_eq!(empty["form"], "LogicalValues");
        let row = &bound["table"]["type_table"]["types"][empty["row"].as_u64().unwrap() as usize];
        assert_eq!(row["kind"]["fields"][0]["name"]["name"], "x");
        let minus = node(&statements.last().unwrap()["root"]["relation"]);
        assert_eq!(minus["form"], "LogicalMinus");
        let left = &minus["inputs"][0];
        let union = node(&minus["inputs"][1]);
        assert_eq!(union["form"], "LogicalUnion");
        assert_eq!(union["inputs"], serde_json::json!([left, left]));
        let lowered = invoke_with_args(&["--lower-s1", "test", "abi", "-"], &bound.to_string());
        assert!(
            lowered.status.success(),
            "{}",
            String::from_utf8_lossy(&lowered.stderr)
        );
        let s2: serde_json::Value = serde_json::from_slice(&lowered.stdout).unwrap();
        let ops = s2["circuit"]["allOperators"].as_array().unwrap();
        let negate = ops
            .iter()
            .find(|op| op["class"] == "DBSPNegateOperator")
            .unwrap();
        let text = negate["provenance"]["relation"]["sql"].as_str().unwrap();
        assert_eq!(text.matches("AS `EXPR$0`").count(), 2, "{text}");
    }
}

#[test]
fn except_all_chain_preserves_multiplicity_and_shared_inputs() {
    let a = "SELECT a FROM (VALUES (1,2), (1,3)) AS t(a,b)";
    let b = "SELECT b FROM (VALUES (1,2), (1,3)) AS t(a,b)";
    let sql = format!("CREATE VIEW v AS {a} EXCEPT ALL {b} EXCEPT ALL {a};");
    for level in ["0", "1", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s1", "-"], &sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let bound: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let rels = bound["producers"]["relations"].as_array().unwrap();
        let difference = rels.iter().find(|r| r["form"] == "LogicalMinus").unwrap();
        let inputs = difference["inputs"].as_array().unwrap();
        assert_eq!(inputs.len(), 2);
        let union_index = inputs[1].as_u64().unwrap() as usize;
        let union = &rels[union_index];
        assert_eq!(union["form"], "LogicalUnion");
        assert_eq!(
            bound["properties"]["relations"][union_index]["fields"]["all"],
            true
        );
        assert_eq!(union["inputs"][1], inputs[0]);
        let left = &rels[inputs[0].as_u64().unwrap() as usize];
        let right = &rels[union["inputs"][0].as_u64().unwrap() as usize];
        if level == "2" {
            assert_eq!(left["form"], "LogicalValues");
        } else {
            assert_eq!(left["form"], "LogicalProject");
            assert_eq!(left["inputs"], right["inputs"]);
        }
        let lowered = invoke_with_args(&["--lower-s1", "test", "abi", "-"], &bound.to_string());
        assert!(
            lowered.status.success(),
            "{}",
            String::from_utf8_lossy(&lowered.stderr)
        );
    }
}

#[test]
fn positional_union_warns_once_for_permuted_columns() {
    let sql = "CREATE TABLE t(a INT NOT NULL, b BIGINT); \
               CREATE TABLE u(b INT NOT NULL, a BIGINT); \
               CREATE TABLE w(b INT NOT NULL, a BIGINT); \
               CREATE VIEW v AS SELECT * FROM t UNION ALL SELECT * FROM u UNION ALL SELECT * FROM w;";
    let output = invoke_with_args(&["--emit-s2", "test", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let checkpoint: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let warnings: Vec<_> = checkpoint["diagnostics"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|w| w["type"] == "Fields reordered")
        .collect();
    assert_eq!(warnings.len(), 3);
    assert!(warnings.iter().all(|w| w["warning"] == true));
    assert_eq!(warnings[0]["continuation"], false);
    assert_eq!(warnings[1]["continuation"], true);
    assert_eq!(warnings[2]["continuation"], true);
    assert_eq!(
        warnings[1]["message"],
        "First type: (a INTEGER NOT NULL, b BIGINT)"
    );
    assert_eq!(
        warnings[2]["message"],
        "Mismatched type: (b INTEGER NOT NULL, a BIGINT)"
    );
}

fn calls_named<'a>(
    s1: &'a serde_json::Value,
    name: &'a str,
) -> impl Iterator<Item = &'a serde_json::Value> {
    let graph = &s1["expressions"];
    graph["expressions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(move |expr| {
            let Some(op) = expr["kind"]["operator"].as_u64() else {
                return false;
            };
            let object = graph["operators"][op as usize]["object"].as_u64().unwrap();
            graph["operator_objects"][object as usize]["key"] == name
        })
}

#[test]
fn negated_comparisons_keep_the_reference_operator_and_source_range() {
    let sql = "CREATE TABLE t(x INT NOT NULL, y INT); CREATE VIEW v AS SELECT \
               NOT(x > y) AS a, NOT NOT(x < y) AS b, \
               NOT(x IS DISTINCT FROM y) AS c, CASE WHEN x >= 1 THEN FALSE ELSE TRUE END AS d FROM t;";
    for level in ["0", "1", "2"] {
        let output = invoke_with_args(&["-O", level, "--emit-s1", "-"], sql);
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let program = serde_json::from_slice(&output.stdout).unwrap();
        if level != "2" {
            assert_eq!(calls_named(&program, "SqlStdOperatorTable.NOT").count(), 4);
            assert_eq!(calls_named(&program, "SqlStdOperatorTable.CASE").count(), 1);
            continue;
        }
        assert_eq!(calls_named(&program, "SqlStdOperatorTable.NOT").count(), 0);
        for (operator, spans) in [
            ("SqlStdOperatorTable.LESS_THAN_OR_EQUAL", &["NOT(x > y)"][..]),
            ("SqlStdOperatorTable.LESS_THAN", &["(x < y)", "x >= 1"]),
            ("SqlStdOperatorTable.IS_NOT_DISTINCT_FROM", &["NOT(x IS DISTINCT FROM y)"][..]),
        ] {
            let actual: Vec<_> = calls_named(&program, operator)
                .map(|call| {
                    let position = &call["position"]["position"];
                    let start = position["column"].as_u64().unwrap() as usize - 1;
                    let end = position["end_column"].as_u64().unwrap() as usize;
                    &sql[start..end]
                })
                .collect();
            assert_eq!(actual, spans, "{operator}");
        }
    }
}

#[test]
fn time_casts_and_null_arithmetic_with_relational_folding_disabled() {
    let sql = "CREATE VIEW v AS SELECT INTERVAL '1' HOUR + '12:34:56'::TIME AS a, \
               CAST(' 12:34:56.10 ' AS TIME(2)) AS b, \
               CAST(NULL AS TIME) - INTERVAL '1' MINUTE AS c;";
    let bound = invoke_with_args(&["-O", "1", "--emit-s1", "-"], sql);
    assert!(
        bound.status.success(),
        "{}",
        String::from_utf8_lossy(&bound.stderr)
    );
    let s1: serde_json::Value = serde_json::from_slice(&bound.stdout).unwrap();
    let expressions = s1["expressions"]["expressions"].as_array().unwrap();
    let cast = calls_named(&s1, "SqlStdOperatorTable.CAST").next().unwrap();
    assert_eq!(
        cast["position"]["position"]["column"],
        sql.find("SELECT").unwrap() + 1
    );
    assert!(expressions.iter().any(|e| e["kind"]["literal"]["value"]
        ["nanoseconds_since_midnight"]
        == 45_296_100_000_000_u64));
    assert_eq!(
        calls_named(&s1, "SqlStdOperatorTable.MINUS_DATE").count(),
        1
    );
    let lowered = invoke_with_args(&["--lower-s1", "test", "abi", "-"], &s1.to_string());
    assert!(
        lowered.status.success(),
        "{}",
        String::from_utf8_lossy(&lowered.stderr)
    );
    let s2: serde_json::Value = serde_json::from_slice(&lowered.stdout).unwrap();
    let fields = &s2["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["class"] == "DBSPMapOperator")
        .unwrap()["function"]["body"]["fields"];
    assert_eq!(fields[0]["class"], "DBSPTimeAddSub");
    assert_eq!(fields[2]["class"], "DBSPTimeLiteral");
    assert!(fields[2].get("value").is_none());
}

#[test]
fn table_projections_retain_unreduced_casts_and_lower_null_arithmetic() {
    let sql = "CREATE TABLE t(id INT); CREATE VIEW v AS SELECT \
               id + '2'::BIGINT AS a, CAST(id AS INT) AS b, id * NULL AS c FROM t;";
    for level in ["0", "1", "2"] {
        let bound = invoke_with_args(&["-O", level, "--emit-s1", "-"], sql);
        assert!(
            bound.status.success(),
            "{}",
            String::from_utf8_lossy(&bound.stderr)
        );
        let s1: serde_json::Value = serde_json::from_slice(&bound.stdout).unwrap();
        let casts = calls_named(&s1, "SqlStdOperatorTable.CAST").count();
        assert_eq!(casts, if level == "2" { 0 } else { 2 });
        let output = invoke_with_args(&["--lower-s1", "test", "abi", "-"], &s1.to_string());
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let s2: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let project = s2["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        let null = &project["function"]["body"]["fields"][2];
        assert_eq!(null["class"], "DBSPI32Literal");
        assert!(null.get("value").is_none());
    }
}

#[test]
fn unreduced_filter_keeps_casts_in_the_circuit_and_uses_calcite_sql_in_provenance() {
    for (predicate, expected_sql) in [
        ("a <= '3'::INT", "`a` <= _UTF-8'3'"),
        ("'3'::INT <= a", "_UTF-8'3' <= `a`"),
        (
            "a <= '3'::BIGINT",
            "CAST(`a` AS BIGINT) <= CAST(_UTF-8'3' AS BIGINT)",
        ),
    ] {
        let sql =
            format!("CREATE TABLE t(a INT); CREATE VIEW v AS SELECT a FROM t WHERE {predicate};");
        let result = invoke_with_args(&["-O", "1", "--emit-s2", "test", "abi", "-"], &sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let s2: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let filter = s2["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["class"] == "DBSPFilterOperator")
            .unwrap();
        let sql = filter["provenance"]["relation"]["sql"].as_str().unwrap();
        assert_eq!(
            sql.lines().last(),
            Some(format!("WHERE {expected_sql}").as_str())
        );
        assert!(filter["function"]["body"]
            .to_string()
            .contains("DBSPCastExpression"));
    }
}

#[test]
fn unreduced_empty_input_needs_no_duplicate_elimination() {
    for select in [
        "SELECT DISTINCT a FROM t WHERE FALSE",
        "SELECT 1 FROM t WHERE FALSE GROUP BY a",
    ] {
        let sql = format!("CREATE TABLE t(a INT); CREATE VIEW v AS {select};");
        let result = invoke_with_args(&["-O", "1", "--emit-s1", "-"], &sql);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let s1: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let kinds: Vec<_> = s1["properties"]["relations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|rel| rel["fields"]["kind"].as_str().unwrap())
            .collect();
        assert!(kinds.contains(&"filter"));
        assert!(!kinds.contains(&"aggregate"));
    }
}

#[test]
fn lower_submissions_preserves_runtime_options_and_streaming_sources() {
    use serde_json::{json, Value};

    let mut request = json!({"id":"runtime", "submissions":[
        {"sql":"CREATE TABLE t(k INT, v BIGINT)", "many":false, "batch":0},
        {"sql":"INSERT INTO t VALUES (1, 2); CREATE VIEW x AS SELECT v FROM t", "many":true, "batch":0}
    ]});
    let bound = invoke_with_args(
        &["--engine", "classic", "--bind-submissions", "-"],
        &request.to_string(),
    );
    let bound: Value = serde_json::from_slice(&bound.stdout).unwrap();
    request["options"] = bound["context"]["options"].clone();
    for (testing, streaming) in [(true, false), (false, true)] {
        let options = &mut request["options"];
        options["languageOptions"]["streaming"] = streaming.into();
        for option in ["testing", "emitHandles", "trimInputs"] {
            options["ioOptions"][option] = testing.into();
        }
        let run = invoke_with_args(
            &["--lower-submissions", "build", "abi", "-"],
            &request.to_string(),
        );
        assert!(
            run.status.success(),
            "{}",
            String::from_utf8_lossy(&run.stderr)
        );
        let s2: Value = serde_json::from_slice(&run.stdout).unwrap();
        assert_eq!(s2["sources"], bound["context"]["sources"]);
        for option in ["testing", "emitHandles", "trimInputs"] {
            assert_eq!(s2["options"]["ioOptions"][option], testing);
        }
        let messages = s2["diagnostics"]["messages"].as_array().unwrap();
        assert_eq!(
            messages.iter().any(|m| m["type"] == "Statement ignored"),
            !testing
        );
        let sources: Vec<_> = s2["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|op| op["class"] == "DBSPSourceMultisetOperator")
            .collect();
        assert_eq!(sources.len(), 3);
        for op in sources {
            assert_eq!(
                op["metadata"]["changes"],
                if streaming {
                    "AppendOnly"
                } else {
                    "Unrestricted"
                }
            );
        }
    }
}

#[test]
fn worker_publishes_resource_limits_without_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let checkpoint = dir.path().join("input.json");
    let attempt = dir.path().join("attempt");
    let diagnostic = serde_json::json!({
        "range": feldera_sql_source::SourceRange::default(),
        "type": "Optimizer resource limit", "message": "Optimizer input exceeds the limit", "warning": false
    });
    let input = serde_json::json!({
        "schema_version":4, "stage":"S3-subset", "producer_commit":"test", "runtime_abi":"test",
        "options":{"ioOptions":{"gen2":true}}, "sources":{"lines":[]}, "calcite_plan":{},
        "diagnostics":{"messages":[diagnostic]},
        "circuit":{"class":"DBSPCircuit","id":0,"metadata":{"inputs":[],"outputs":[]},
                   "declarations":[],"allOperators":[]}
    });
    std::fs::write(&checkpoint, input.to_string()).unwrap();
    let status = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .args(["--s3-worker", "test", "test"])
        .arg(checkpoint)
        .arg(&attempt)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(1));
    let result = attempt.join("result");
    let record: serde_json::Value =
        serde_json::from_slice(&std::fs::read(result.join("result.json")).unwrap()).unwrap();
    assert_eq!(record["status"], "resource_limit", "{record}");
    assert!(record["reason"]
        .as_str()
        .unwrap()
        .contains("Optimizer input exceeds the limit"));
    assert_eq!(std::fs::read_dir(result).unwrap().count(), 1);
}

#[test]
fn insert_warning_precedes_later_view_errors_and_obeys_batch_settings() {
    let prefix = "CREATE TABLE t(x INT);\nINSERT INTO t VALUES(1);\n";
    let bad_view = "CREATE VIEW v AS SELECT INTERVAL '1' YEAR;";
    for (setting, expected) in [
        ("", Some(true)),
        ("SET FELDERA_WARNINGS_ARE_ERRORS = TRUE;", Some(false)),
        ("SET FELDERA_IGNORE_WARNING_STATEMENT_IGNORED = TRUE;", None),
    ] {
        let response = invoke("--preview", &format!("{prefix}{bad_view}{setting}"));
        let result: serde_json::Value = serde_json::from_slice(&response.stdout).unwrap();
        assert_eq!(result["status"], "error");
        let mut messages = result["messages"].as_array().unwrap().iter();
        if let Some(severity) = expected {
            let first = messages.next().unwrap();
            assert_eq!(first["error_type"], "Statement ignored");
            assert_eq!(first["warning"], severity);
            assert_eq!(first["start_line_number"], 2);
        }
        assert_eq!(
            messages.next().unwrap()["error_type"],
            "Unsupported column type"
        );
        assert_eq!(messages.next().unwrap()["error_type"], "Compilation error");
        assert!(messages.next().is_none());
    }
}

#[test]
fn interval_products_keep_their_units_and_numeric_width_in_the_circuit() {
    let sql = "CREATE LOCAL VIEW v AS SELECT INTERVAL -3 DAY AS d, INTERVAL 1.25 SECOND AS s;";
    for level in ["0", "1"] {
        let output = invoke_with_args(&["-O", level, "--emit-s2", "test", "abi", "-"], sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let map = doc["circuit"]["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["class"] == "DBSPMapOperator")
            .unwrap();
        let fields = &map["function"]["body"]["fields"];
        assert_eq!(fields[0]["type"]["units"], "DAYS");
        let product = &fields[0]["source"];
        assert_eq!(product["opcode"], "MUL_INTERVAL");
        assert_eq!(product["type"]["units"], "SECONDS");
        assert_eq!(product["left"]["value"], "86400000000");
        assert_eq!(product["right"]["type"]["width"], 64);
        assert_eq!(product["right"]["source"]["opcode"], "NEG");
        assert_eq!(fields[1]["opcode"], "MUL_INTERVAL");
        assert_eq!(fields[1]["left"]["value"], "1000000");
        assert_eq!(fields[1]["right"]["value"], "1.25");
    }
}

#[test]
fn derived_interval_rows_share_their_singleton_input_before_constant_folding() {
    let rows = "(INTERVAL 1 DAY),(INTERVAL 2 DAY),(INTERVAL 1 DAY)";
    for (query, expected_singletons) in [
        (format!("VALUES {rows}"), 3),
        (format!("SELECT * FROM (VALUES {rows})"), 1),
    ] {
        let sql = format!("CREATE LOCAL VIEW v(x) AS {query};");
        let output = invoke_with_args(&["-O", "0", "--emit-s1", "-"], &sql);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let program: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let relations = &program["producers"]["relations"];
        let union = relations
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["inputs"].as_array().unwrap().len() == 3)
            .unwrap();
        let inputs: std::collections::HashSet<_> = union["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| {
                relations[id.as_u64().unwrap() as usize]["inputs"][0]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(inputs.len(), expected_singletons, "{query}");
    }
}

#[test]
fn public_view_reports_each_interval_column() {
    let sql = "CREATE VIEW v(a,b) AS SELECT INTERVAL '1' DAY, INTERVAL '2' MONTH;";
    let response = invoke("--preview", sql);
    assert!(response.status.success());
    let result: serde_json::Value = serde_json::from_slice(&response.stdout).unwrap();
    assert_eq!(result["status"], "error");
    let messages = result["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 3);
    for (message, (name, unit)) in messages.iter().zip([("a", "DAY"), ("b", "MONTH")]) {
        assert_eq!(message["error_type"], "Unsupported column type");
        assert_eq!(message["warning"], false);
        assert_eq!(message["start_line_number"], 1);
        assert_eq!(message["start_column"], 13);
        assert_eq!(message["message"], format!("Column '{name}' of view 'v' has type 'INTERVAL {unit} NOT NULL' which is currently not allowed in a view."));
    }
    assert_eq!(messages[2]["error_type"], "Compilation error");
    assert_eq!(messages[2]["message"], "Stopping compilation due to errors");
}

#[test]
fn character_set_mismatches_have_located_validation_errors() {
    for (expression, start, end) in [
        ("E'abc' RLIKE 'a'", 25, 40),
        ("E'abc' LIKE 'a%'", 25, 40),
        ("E'abc' = 'abc'", 25, 38),
        ("CAST(E'abc' AS VARCHAR(2))", 25, 50),
        ("E'x'::CHAR(1)", 18, 37),
    ] {
        let sql = format!("CREATE VIEW v AS SELECT {expression};");
        let result: serde_json::Value =
            serde_json::from_slice(&invoke("--preview", &sql).stdout).unwrap();
        assert_eq!(result["status"], "error", "{sql}");
        let messages = result["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1, "{sql}");
        let message = &messages[0];
        assert_eq!(message["error_type"], "Compilation error");
        assert_eq!(message["start_column"], start);
        assert_eq!(message["end_column"], end);
        assert!(message["snippet"].as_str().unwrap().contains(expression));
    }
}

#[test]
fn group_by_errors_point_to_the_invalid_key_or_select_expression() {
    for (query, start, end, message) in [
        (
            "SUM(x) AS v, k AS v FROM t GROUP BY v",
            61,
            61,
            "Column 'v' is ambiguous",
        ),
        (
            "SUM(x) FROM t GROUP BY 1",
            25,
            30,
            "Aggregate expression is illegal in GROUP BY clause",
        ),
        (
            "k,COUNT(*) FROM t GROUP BY 3",
            52,
            52,
            "Ordinal out of range",
        ),
        (
            "(t.k),COUNT(*) FROM t GROUP BY x",
            25,
            29,
            "Expression 't.k' is not being grouped",
        ),
        (
            "k + CAST(NULL AS INT), COUNT(*) FROM t GROUP BY x",
            25,
            25,
            "Expression 'k' is not being grouped",
        ),
    ] {
        let sql = format!("CREATE TABLE t(k INT,x INT);\nCREATE VIEW v AS SELECT {query};");
        let result: serde_json::Value =
            serde_json::from_slice(&invoke("--preview", &sql).stdout).unwrap();
        assert_eq!(result["status"], "error", "{sql}");
        let diagnostics = result["messages"].as_array().unwrap();
        assert_eq!(diagnostics.len(), 1, "{sql}");
        let error = &diagnostics[0];
        assert_eq!(error["error_type"], "Compilation error");
        assert_eq!(error["message"], message);
        assert_eq!(error["start_line_number"], 2);
        assert_eq!(error["end_line_number"], 2);
        assert_eq!(error["start_column"], start);
        assert_eq!(error["end_column"], end);
    }
    let sql = "CREATE TABLE t(k INT,x INT); CREATE VIEW v AS SELECT k, SUM(x) OVER (PARTITION BY k) FROM t;";
    let window: serde_json::Value =
        serde_json::from_slice(&invoke("--preview", sql).stdout).unwrap();
    assert_ne!(window["status"], "error", "{window}");
}

#[test]
fn malformed_unicode_identifiers_have_a_located_syntax_error() {
    for sql in [
        r#"CREATE VIEW v AS SELECT 1 AS U&"\D800";"#,
        r#"CREATE TABLE t(U&"\DC00" INT, "?" VARCHAR); CREATE VIEW v AS SELECT "?" FROM t;"#,
        r#"CREATE TYPE x AS (U&"\D800" INT);"#,
        r#"CREATE VIEW v AS SELECT /*+ H(U&"\D800") */ 1;"#,
    ] {
        assert!(!invoke("--check-syntax", sql).status.success(), "{sql}");
        let result: serde_json::Value =
            serde_json::from_slice(&invoke("--preview", sql).stdout).unwrap();
        assert_eq!(result["status"], "error", "{sql}");
        let message = &result["messages"][0];
        assert_eq!(message["error_type"], "Error parsing SQL");
        let unit = if sql.contains(r"\DC00") {
            "DC00"
        } else {
            "D800"
        };
        assert_eq!(
            message["message"],
            format!("Illegal identifier literal 'U+{unit}': unpaired UTF-16 surrogate")
        );
        let start = sql.find("U&").unwrap();
        let end = start + sql[start + 3..].find('"').unwrap() + 4;
        assert_eq!(message["start_column"], start + 1, "{sql}");
        assert_eq!(message["end_column"], end, "{sql}");
    }
}

#[test]
fn unpaired_utf16_parses_and_has_a_located_validation_error() {
    for (sql, line, start, end, unit) in [
        (r"CREATE VIEW v AS SELECT E'\uD800';", 1, 25, 33, "D800"),
        (
            r"CREATE TABLE t(s VARCHAR DEFAULT E'a\uDC00');",
            1,
            34,
            43,
            "DC00",
        ),
        (
            "CREATE TABLE t(x VARCHAR);\nINSERT INTO t VALUES (U&'a!DFFF' UESCAPE '!');",
            2,
            23,
            32,
            "DFFF",
        ),
        ("CREATE VIEW v AS SELECT U&'a'\n'\\DC01';", 2, 1, 7, "DC01"),
    ] {
        assert!(invoke("--check-syntax", sql).status.success(), "{sql}");
        let result: serde_json::Value =
            serde_json::from_slice(&invoke("--preview", sql).stdout).unwrap();
        assert_eq!(result["status"], "error", "{sql}");
        let message = &result["messages"][0];
        assert_eq!(message["error_type"], "Invalid string literal");
        assert_eq!(
            message["message"],
            format!("String literal contains the unpaired surrogate U+{unit}")
        );
        assert_eq!(message["start_line_number"], line);
        assert_eq!(message["start_column"], start);
        assert_eq!(message["end_column"], end);
    }
}

#[test]
fn nested_null_connector_field_warns_at_its_key() {
    let sql = r#"CREATE TABLE t(x INT) WITH ('connectors' = '[{
  "name":"c","transport":{"name":"nats_input","config":{"connection_config":{
    "server_url": null}}}}]');"#;
    let response = invoke("--preview", sql);
    assert!(response.status.success());
    let result: serde_json::Value = serde_json::from_slice(&response.stdout).unwrap();
    assert_eq!(result["status"], "bound");
    let messages = result["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    let message = &messages[0];
    assert_eq!(message["warning"], true);
    assert_eq!(message["error_type"], "Invalid configuration");
    assert_eq!(message["message"], r#"field "server_url" cannot be null"#);
    assert_eq!(message["start_line_number"], 3);
    assert_eq!(message["start_column"], 5);
}

#[test]
fn warning_promotion_preserves_validation_order() {
    fn messages(sql: &str) -> Vec<serde_json::Value> {
        let response = invoke("--preview", sql);
        let result: serde_json::Value = serde_json::from_slice(&response.stdout).unwrap();
        assert_eq!(result["status"], "error");
        result["messages"].as_array().unwrap().clone()
    }
    let connectors =
        r#" WITH ('connectors' = '[{"transport":{"name":"postgres_input","config":{}}}]')"#;
    let sql = format!("CREATE TABLE t(x INT){connectors}; CREATE TABLE u(x INT){connectors}; SET FELDERA_WARNINGS_ARE_ERRORS = TRUE;");
    let result = messages(&sql);
    assert_eq!(result.len(), 3);
    assert_eq!(result[0]["error_type"], "Unnamed connector");
    assert_eq!(result[1]["error_type"], "Invalid configuration");
    assert_eq!(result[2]["message"], "aborting.");
    assert!(result.iter().all(|message| message["warning"] == false));

    let result = messages("CREATE TABLE t(x DECIMAL); SET FELDERA_WARNINGS_ARE_ERRORS = TRUE;");
    assert_eq!(result.len(), 1);
    assert_eq!(
        result[0]["error_type"],
        "DECIMAL precision and scale unspecified"
    );
}

#[test]
fn comparison_warnings_follow_the_view_and_survive_constant_reduction() {
    let sql = "CREATE TABLE t(a DOUBLE, b DOUBLE NOT NULL);
CREATE VIEW v AS SELECT b <> b AS p FROM t;
CREATE VIEW w AS SELECT DISTINCT a, a=b AS q FROM t;";
    for level in ["0", "2"] {
        let out = invoke_with_args(&["-O", level, "--emit-s1", "-"], sql);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let s1: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let warnings = s1["diagnostics"]["before"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|b| b["messages"].as_array().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(warnings.len(), 3);
        for (warning, (prefix, line)) in
            warnings
                .iter()
                .zip([("'<>'", 2), ("'DISTINCT'", 3), ("'='", 3)])
        {
            assert!(warning["message"].as_str().unwrap().starts_with(prefix));
            assert_eq!(warning["range"]["start"]["line"], line);
            assert_eq!(warning["context"]["start"]["line"], line);
        }
    }
}

#[test]
fn comparison_coercions_preserve_ordered_strings_and_temporal_source_ranges() {
    let sql = "CREATE TABLE t(s VARCHAR, dt TIME(3)); CREATE VIEW v AS SELECT
'abc' < s AS ordered, 'abc' = s AS equal, TIME '01:02:03.123' < dt AS earlier FROM t;";
    let out = invoke_with_args(&["-O", "0", "--emit-s1", "-"], sql);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let s1: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let graph = &s1["expressions"];
    let projections = graph["relation_uses"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|r| r["roots"].as_array().filter(|v| v.len() == 3))
        .unwrap();
    let expression = |id: &serde_json::Value| &graph["expressions"][id.as_u64().unwrap() as usize];
    for (root, fixed) in projections.iter().zip([true, false]) {
        let arg = expression(&expression(root)["kind"]["arguments"][0]);
        assert_eq!(
            s1["table"]["type_table"]["types"][arg["ty"].as_u64().unwrap() as usize]["kind"]["fixed"],
            fixed
        );
    }
    let temporal = expression(&projections[2]);
    assert_eq!(
        temporal["position"]["position"]["column"],
        sql.lines().nth(1).unwrap().find("TIME").unwrap() + 1
    );
}

#[test]
fn ordering_arrays_of_records_reports_the_source_comparison() {
    let sql = "CREATE TABLE t(a ROW(x INT) ARRAY, b ROW(x INT) ARRAY);\nCREATE VIEW v AS SELECT a < b AS p FROM t;";
    let preview = invoke("--preview", sql);
    let result: serde_json::Value = serde_json::from_slice(&preview.stdout).unwrap();
    let first = &result["messages"][0];
    assert_eq!(first["error_type"], "Unsupported comparison");
    assert_eq!(first["start_line_number"], 2);
    assert_eq!(first["start_column"], 25);
    assert_eq!(first["end_column"], 29);
    assert!(
        first["message"]
            .as_str()
            .unwrap()
            .contains("contain ROW values")
    );
}

#[test]
fn invalid_row_comparisons_keep_all_warnings_before_plan_errors() {
    let sql = "CREATE TABLE t(a ROW(x DOUBLE), b ROW(x DOUBLE));\nCREATE VIEW v AS SELECT a=b AS p, a<>b AS q FROM t;";
    let preview = invoke("--preview", sql);
    let result: serde_json::Value = serde_json::from_slice(&preview.stdout).unwrap();
    let actual: Vec<_> = result["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["error_type"].as_str().unwrap(),
                m["start_column"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        actual,
        [
            ("Floating point equality", 25),
            ("Floating point equality", 35),
            ("Unsupported comparison", 25),
            ("Unsupported comparison", 35),
            ("Compilation error", 0)
        ]
    );
}

#[test]
fn nullable_scalar_calls_preserve_the_value_shared_with_nullif() {
    let sql = "CREATE TABLE t(n BIGINT, m INT);
        CREATE VIEW v AS SELECT COALESCE(n, m, 0) AS a, NULLIF(n, m) AS b FROM t;";
    let output = invoke_with_args(&["--emit-s2", "test", "abi", "-"], sql);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let graph: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let map = graph["circuit"]["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["class"] == "DBSPMapOperator")
        .unwrap();
    let fields = &map["function"]["body"]["fields"];
    assert_eq!(fields[0]["class"], "DBSPUnwrapExpression");
    assert_eq!(fields[0]["expression"]["right"]["opcode"], "COALESCE");
    let condition = &fields[1]["condition"];
    assert_eq!(condition["opcode"], "WRAP_BOOL");
    assert_eq!(condition["source"]["opcode"], "EQ");
    assert_eq!(
        fields[1]["negative"]["node"],
        condition["source"]["left"]["id"]
    );
}

#[test]
fn row_number_lowers_partition_order_and_rank_into_the_circuit() {
    let sql = "CREATE TABLE t(account INT, updated BIGINT, seen BIGINT);
        CREATE VIEW v AS SELECT t.*, ROW_NUMBER() OVER
        (PARTITION BY account ORDER BY COALESCE(updated, seen) DESC NULLS LAST) AS rn FROM t;";
    let result = invoke_with_args(&["--emit-s2", "test", "abi", "-"], sql);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let operators = checkpoint["circuit"]["allOperators"].as_array().unwrap();
    let i = operators
        .iter()
        .position(|op| op["class"] == "DBSPRowNumberOperator")
        .unwrap();
    assert_eq!(operators[i - 2]["class"], "DBSPMapIndexOperator");
    assert_eq!(operators[i - 1]["class"], "DBSPDifferentiateOperator");
    assert_eq!(operators[i + 1]["class"], "DBSPIntegrateOperator");
    assert_eq!(operators[i + 2]["class"], "DBSPDeindexOperator");
    let comparator = &operators[i]["function"];
    assert_eq!(comparator["fieldNo"], 3);
    assert_eq!(comparator["ascending"], false);
    assert_eq!(comparator["nullsFirst"], false);
    let index = &operators[i - 2]["function"]["body"]["fields"][0]["fields"];
    assert_eq!(index[0]["fieldNo"], 0);
}

#[test]
fn lateral_unnest_reads_its_collection_and_retains_the_left_row() {
    let sql = "CREATE TABLE t(k INT, items BIGINT ARRAY);
        CREATE VIEW v AS SELECT t.k,e.item FROM t CROSS JOIN UNNEST(t.items) e(item);";
    let result = invoke_with_args(&["--emit-s2", "test", "abi", "-"], sql);
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    let checkpoint: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    let operators = checkpoint["circuit"]["allOperators"].as_array().unwrap();
    let op = operators.iter().find(|op| op["class"] == "DBSPFlatMapOperator").unwrap();
    let flatmap=&op["function"];
    assert_eq!(flatmap["passthroughIndexes"],serde_json::json!([0,1]));
    assert_eq!(flatmap["collectionExpression"]["body"]["fieldNo"],1);
    assert_eq!(flatmap["shuffle"]["inputLength"],3);
    let fields = &op["outputType"]["elementType"]["originalStruct"]["fields"];
    assert_eq!(fields[2]["name"]["name"],"items_0");
    let projected = operators.iter().find(|op|op["class"]=="DBSPMapOperator").unwrap();
    let sql=projected["provenance"]["relation"]["sql"].as_str().unwrap();
    assert!(sql.starts_with("SELECT `$cor1`.`k`, `t10`.`items` AS `item`"));
}
