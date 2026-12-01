use serde_json::Value;
use std::{fs, path::Path, process::Command};

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

#[test]
fn parallel_rebuilds_preserve_complete_gen2_output() {
    use std::fmt::Write;

    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("views.sql");
    let mut program = String::from("CREATE TABLE t(k INT, x INT, y INT);\n");
    for i in 0..64 {
        writeln!(
            program,
            "CREATE VIEW v{i} AS SELECT k, SUM(y) AS s FROM t WHERE x > {i} GROUP BY k;"
        )
        .unwrap();
    }
    fs::write(&sql, program).unwrap();

    let compile = |threads: &str| {
        let dir = temp.path().join(threads);
        let output = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .env("SQL2DBSP_THREADS", threads)
            .arg("--emit-gen2")
            .arg(&dir)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let mut files = std::collections::BTreeMap::new();
        for file in fs::read_dir(dir).unwrap() {
            let file = file.unwrap();
            files.insert(file.file_name(), fs::read(file.path()).unwrap());
        }
        (output.stdout, output.stderr, files)
    };

    let (stdout, stderr, serial) = compile("1");
    let (parallel_stdout, parallel_stderr, parallel) = compile("4");
    assert_eq!(stdout, parallel_stdout);
    assert_eq!(stderr, parallel_stderr);
    assert!(serial.keys().eq(parallel.keys()));
    for (name, bytes) in serial {
        assert!(bytes == parallel[&name], "different output in {name:?}");
    }
}

#[test]
fn filtered_aggregate_join_key_keeps_the_reference_origin_sequence() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("query.sql");
    fs::write(
        &sql,
        "CREATE TABLE a(k INT, flag BOOLEAN);
         CREATE TABLE b(k INT);
         CREATE VIEW v AS SELECT b.k FROM b JOIN
         (SELECT k FROM a GROUP BY k HAVING NOT BOOL_OR(flag)) g ON b.k = g.k;",
    )
    .unwrap();
    let dir = temp.path().join("gen2");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&dir)
        .arg(sql)
        .output()
        .unwrap();
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    let report = read_json(&dir.join("dataflow.json"));
    let index = &report["mir"]["s5"];
    assert_eq!(index["operation"], "flat_map_index");
    // Direct Java folds the join's non-null key test into HAVING before
    // applying the aggregate projection that supplies the index.
    assert_eq!(index["calcite"], serde_json::json!({
        "seq": [{"final": 4}, {"partial": 6}, {"partial": 3}]
    }));
}

#[test]
fn narrowing_two_joins_keeps_each_changed_index_at_its_reader() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("joins.sql");
    fs::write(
        &sql,
        "CREATE TABLE a(k INT, x INT, y INT);
         CREATE TABLE b(k INT, x INT, y INT);
         CREATE LOCAL VIEW j1 AS SELECT a.k, a.x, b.y FROM a JOIN b ON a.k=b.k;
         CREATE LOCAL VIEW j2 AS SELECT a.y, b.k, b.x FROM a JOIN b ON a.y=b.x;
         CREATE VIEW v1 AS SELECT x FROM j1;
         CREATE VIEW v2 AS SELECT y FROM j2;",
    )
    .unwrap();
    let dir = temp.path().join("gen2");
    let output = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&dir)
        .arg(sql)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));

    let report = read_json(&dir.join("dataflow.json"));
    let mir = &report["mir"];
    // The reference compiler retains the first pair of indexes on a and
    // constructs the two narrowed indexes on b at their respective joins.
    for (join, left, right, sink, view) in [
        ("s6", "s3", "s5", "s7", "v1"),
        ("s9", "s4", "s8", "s10", "v2"),
    ] {
        assert_eq!(mir[join]["operation"], "join_balanced");
        assert_eq!(mir[join]["inputs"], serde_json::json!([
            {"node": left, "output": 0}, {"node": right, "output": 0}
        ]));
        assert_eq!(mir[left]["inputs"][0]["node"], "s0");
        assert_eq!(mir[right]["inputs"][0]["node"], "s2");
        assert_eq!(mir[sink]["inputs"][0]["node"], join);
        assert_eq!(mir[sink]["view"], view);
    }
}

#[test]
fn pruned_groups_keep_their_stream_ids_at_the_consuming_view() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("groups.sql");
    fs::write(
        &sql,
        "CREATE TABLE a(k INT, x INT, y INT);
        CREATE TABLE b(k INT, x INT, y INT);
        CREATE LOCAL VIEW g1 AS SELECT k, COUNT(*) AS n, MAX(x) AS m FROM a GROUP BY k;
        CREATE LOCAL VIEW g2 AS SELECT k, COUNT(*) AS n, MAX(y) AS m FROM b GROUP BY k;
        CREATE VIEW v1 AS SELECT m FROM g1;
        CREATE VIEW v2 AS SELECT m FROM g2;",
    )
    .unwrap();
    let output = temp.path().join("gen2");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&output)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let graph = read_json(&output.join("dataflow.json"));
    let mir = &graph["mir"];
    // Direct Java retains just the extremum and emits each branch at its reader.
    assert_eq!(mir.as_object().unwrap().len(), 12);
    for (stream, id) in [
        (
            "s3",
            "d54f02a74b2a1e996840b6adde7eb7799ec2c20125551fa4a6d717eb27a8a78c",
        ),
        (
            "s7",
            "7356822ea27cbc8b6328aa840d2e708fe15f23bd5d6377e3d6c8691d8bd2e09c",
        ),
    ] {
        assert_eq!(mir[stream]["operation"], "aggregate");
        assert_eq!(mir[stream]["persistent_id"], id);
    }
    assert_eq!(mir["s5"]["view"], "v1");
    assert_eq!(mir["s9"]["view"], "v2");
}

#[test]
fn conditional_extrema_share_their_predicate_and_keep_separate_aggregate_inputs() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("extrema.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(k INT, a INT, b INT, p BOOLEAN, q BOOLEAN, ok BOOLEAN NOT NULL);
        CREATE VIEW v AS SELECT k, MIN(CASE WHEN p THEN a END) AS lo,
        MAX(CASE WHEN p THEN b END) AS hi, BOOL_OR(q) AS seen FROM t GROUP BY k;",
    )
    .unwrap();
    let output = temp.path().join("gen2");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&output)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let graph = read_json(&output.join("circuit.json"));
    let operators = graph["allOperators"].as_array().unwrap();
    assert_eq!(
        operators[2]["function"]["body"]["class"],
        "DBSPLetExpression"
    );
    let dataflow = read_json(&output.join("dataflow.json"));
    let mir = &dataflow["mir"];
    // Direct Java's indexed extrema branch and its narrower BOOL_OR sibling.
    for (stream, hash) in [
        (
            "s2",
            "0210c0077f4b763ea261c021f1eb92833c541e0625aa7c25a0439111d701041d",
        ),
        (
            "s4",
            "f80d9ab5aa16ff35daefdeb32ed761445e84cf03404df790395c8bd48bfe3670",
        ),
    ] {
        assert_eq!(mir[stream]["inputs"][0]["node"], "s1");
        assert_eq!(mir[stream]["persistent_id"], hash);
    }
}

#[test]
fn having_reports_the_complete_aggregate_call_at_each_use() {
    for predicate in [
        "NOT BOOL_OR(active)",
        "NOT BOOL_OR(active AND (k > 0))",
        "NOT BOOL_OR(active) FILTER (WHERE k > 0)",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let sql = temp.path().join("having.sql");
        let view = format!("CREATE VIEW v AS SELECT k FROM t GROUP BY k HAVING {predicate}");
        fs::write(
            &sql,
            format!("CREATE TABLE t(k INT, active BOOLEAN);\n{view};"),
        )
        .unwrap();
        let dir = temp.path().join("gen2");
        let output = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-gen2")
            .arg(&dir)
            .arg(sql)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let graph = read_json(&dir.join("dataflow.json"));
        let filter = graph["mir"]
            .as_object()
            .unwrap()
            .values()
            .find(|node| node["operation"] == "flat_map")
            .unwrap();
        assert_eq!(
            filter["positions"],
            serde_json::json!([{
                "start_line_number": 2, "start_column": view.find(predicate).unwrap() + 1,
                "end_line_number": 2, "end_column": view.len()
            }])
        );
    }
}

#[test]
fn grouped_residual_join_keeps_the_generated_projection_site_and_width() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("grouped.sql");
    fs::write(
        &sql,
        "CREATE TABLE sales(id BIGINT, group_id BIGINT, opened TIMESTAMP, closed TIMESTAMP);
        CREATE TABLE offers(sale BIGINT, price BIGINT, placed TIMESTAMP);
        CREATE VIEW revenue AS SELECT group_id, AVG(best) AS mean_price FROM (
            SELECT s.id, s.group_id, MAX(o.price) AS best FROM sales s JOIN offers o
            ON s.id = o.sale AND o.placed BETWEEN s.opened AND s.closed GROUP BY s.id, s.group_id
        ) GROUP BY group_id;",
    )
    .unwrap();
    let dir = temp.path().join("gen2");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&dir)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let graph = read_json(&dir.join("circuit.json"));
    let dataflow = read_json(&dir.join("dataflow.json"));
    // The join predicate has a SQL location. The index generated for its grouped
    // result has none. Direct Java retains the width on the next aggregate's index.
    assert_eq!(dataflow["mir"]["s5"]["operation"], "map_index");
    assert_eq!(dataflow["mir"]["s5"]["positions"], serde_json::json!([]));
    assert_eq!(
        graph["allOperators"][7]["annotations"][0],
        serde_json::json!({"class":"IsProjection","outputSize":3})
    );
}

#[test]
fn recursive_component_and_its_consumer_match_deployed_stream_ids() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("reach.sql");
    fs::write(
        &sql,
        "CREATE TABLE edge(src INT NOT NULL, dst INT NOT NULL);
        DECLARE RECURSIVE VIEW reach(src INT NOT NULL, dst INT NOT NULL);
        CREATE MATERIALIZED VIEW reach AS SELECT src, dst FROM edge UNION
        SELECT reach.src, edge.dst FROM reach JOIN edge ON reach.dst = edge.src;",
    )
    .unwrap();
    let output = temp.path().join("gen2");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&output)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let graph = read_json(&output.join("circuit.json"));
    let operators = graph["allOperators"].as_array().unwrap();
    let component = operators
        .iter()
        .find(|op| op["class"] == "DBSPNestedOperator")
        .unwrap();
    let sink = operators
        .iter()
        .find(|op| op["viewName"]["name"] == "reach")
        .unwrap();
    // Java's local component digest includes every child's name, local ID and final global ID.
    // Its global digest includes the first round of feedback and the recursive state version.
    for (operator, expected) in [
        (
            component,
            [
                "54049d30e014942dc15331bf8418e8f7a5010d7424c78ec1009007cf68e6caf1",
                "eefcf05ac8c4b5c54de80357c624b573957d7c0d92a189109ac33fc2f03631f5",
            ],
        ),
        (
            sink,
            [
                "b98d6fb5c0fb0b5176c042c14ae25d21c249dac48c9b441fe15b07a7b24d2226",
                "e2ee2e8ecadc74094fd5661d1b54df8275f17db310caa5b002e17a3e8e52d8b0",
            ],
        ),
    ] {
        let hashes: Vec<_> = operator["annotations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|a| a["class"] == "OperatorHash")
            .map(|a| (a["global"].as_bool().unwrap(), a["hash"].as_str().unwrap()))
            .collect();
        assert_eq!(hashes, [(true, expected[0]), (false, expected[1])]);
    }
}

#[test]
fn shared_filters_fuse_into_indexes_only_when_the_predicate_can_be_repeated() {
    let temp = tempfile::tempdir().unwrap();
    for (label, predicate) in [("boolean", "allowed"), ("division", "10 / a > 0")] {
        let sql = temp.path().join(format!("{label}.sql"));
        fs::write(
            &sql,
            format!(
                "CREATE TABLE t(k INT NOT NULL, a INT, b INT, allowed BOOLEAN, unused INT);
             CREATE LOCAL VIEW f AS SELECT * FROM t WHERE {predicate};
             CREATE VIEW va AS SELECT k, MAX(a) AS m FROM f GROUP BY k;
             CREATE VIEW vb AS SELECT k, MIN(b) AS m FROM f GROUP BY k;"
            ),
        )
        .unwrap();
        let output = temp.path().join(label);
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-gen2")
            .arg(&output)
            .arg(sql)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let flow = read_json(&output.join("dataflow.json"));
        let ops = flow["mir"].as_object().unwrap();
        let count = |kind: &str| ops.values().filter(|op| op["operation"] == kind).count();
        if label == "boolean" {
            // Direct Java emits the same two checkpoint IDs for the fused indexes.
            assert_eq!(count("filter"), 0);
            let ids: Vec<_> = ops
                .values()
                .filter(|op| op["operation"] == "flat_map_index")
                .map(|op| op["persistent_id"].as_str().unwrap())
                .collect();
            assert_eq!(
                ids,
                [
                    "76c23c7667c92265e530b655576e011533f77307d31349f66c9d9bed92bfee0b",
                    "d51af90f15079e2bf8742dc522d2422565d6110e37068bf0922e7e00e9e4f7a0"
                ]
            );
        } else {
            assert_eq!(count("filter"), 1);
            assert_eq!(count("map_index"), 2);
        }
    }
}

#[test]
fn independent_filters_share_a_narrow_source_and_preserve_their_reference_origins() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("fanout.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(k INT NOT NULL, a INT, b INT, allowed BOOLEAN, unused INT);
        CREATE VIEW va AS SELECT k, MAX(a) AS m FROM t WHERE allowed GROUP BY k;
        CREATE VIEW vb AS SELECT k, MIN(b) AS m FROM t WHERE allowed GROUP BY k;",
    )
    .unwrap();
    let runtime = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    for mode in ["--emit-gen2", "--emit-rust-workspace"] {
        let output = temp.path().join(mode);
        let mut command = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"));
        command.arg(mode);
        if mode == "--emit-rust-workspace" {
            command.arg("pipeline").arg(&runtime);
        }
        let result = command.arg(&output).arg(&sql).output().unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let report = read_json(&output.join("dataflow.json"));
        let mir = &report["mir"];
        let shared = &mir["s1"];
        assert_eq!(shared["operation"], "map");
        assert_eq!(shared["inputs"][0]["node"], "s0");
        assert_eq!(
            shared["persistent_id"],
            "23c2eed38f90e105b1d63e16c9d5230026821bbe53a1ab4d4f967187a9113f48"
        );
        for (stream, origins) in [
            (
                "s2",
                serde_json::json!([{"final":2},{"final":3},{"partial":4}]),
            ),
            (
                "s6",
                serde_json::json!([{"final":2},{"final":6},{"final":7},{"partial":8}]),
            ),
        ] {
            let index = &mir[stream];
            assert_eq!(index["operation"], "flat_map_index");
            assert_eq!(index["inputs"][0]["node"], "s1");
            assert_eq!(index["calcite"]["seq"], origins);
        }
    }
}

#[test]
fn grouped_counts_share_state_after_their_unused_input_columns_are_removed() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("counts.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(k INT, x INT, y INT);
        CREATE LOCAL VIEW ta AS SELECT k,x FROM t;
        CREATE LOCAL VIEW tb AS SELECT k,y FROM t;
        CREATE VIEW va AS SELECT k, COUNT(*) AS n FROM ta GROUP BY k;
        CREATE VIEW vb AS SELECT k, COUNT(*) AS n FROM tb GROUP BY k;",
    )
    .unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .args(["-i", "--emit-rust-handles"])
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let circuit = String::from_utf8(result.stdout).unwrap();
    assert_eq!(circuit.matches(".map_index(").count(), 1);
    assert_eq!(
        circuit
            .matches(".aggregate_linear_postprocess_persistent(")
            .count(),
        1
    );
    // Both public views and the system error view still have independent handles.
    assert_eq!(circuit.matches(".accumulate_output_persistent(").count(), 3);
}

#[test]
fn classic_workspace_preserves_deployed_stream_ids() {
    fn word(bytes: &mut &[u8]) -> usize {
        let (word, rest) = bytes.split_first_chunk::<4>().unwrap();
        *bytes = rest;
        u32::from_le_bytes(*word) as usize
    }
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("query.sql");
    // Each final ID depends on every upstream stream. Compare the IDs carried
    // into the runtime by the generated workspace with the direct Java graph.
    for (case, query, expected) in [
        (
            "fused-index",
            "CREATE TABLE events(k INT, v INT) WITH ('append_only'='true');\n\
             CREATE TABLE other(k INT, v INT);\n\
             CREATE LOCAL VIEW filtered AS SELECT k FROM events WHERE v > 1;\n\
             CREATE VIEW j AS SELECT f.k, COUNT(o.v) AS n FROM filtered f JOIN other o ON f.k=o.k GROUP BY f.k;",
            "f7092e19be91573a2582295bc3c9ddd9165f525284affe1451d65fdb805bed8b",
        ),
        (
            "aggregate",
            "CREATE TABLE t(k INT, v INT); CREATE VIEW vv AS SELECT k, ARRAY_AGG(v) AS a FROM t GROUP BY k;",
            "48925cd87834b7cb62dff0f541d8998daf915c2d1f8e6ae96801fefa57a27b3f",
        ),
        (
            "array",
            "CREATE TABLE t(a INT ARRAY); CREATE VIEW v AS SELECT a[2] AS x FROM t;",
            "116460602511c9d24d67d822dab02da8d59a2532decc91cb7410343121be5991",
        ),
        (
            "subscript",
            "CREATE TABLE t(a INT ARRAY NOT NULL, i INT NOT NULL); CREATE VIEW v AS SELECT a[i] AS x FROM t;",
            "829be53b3b8baf71ef8ac14f1d336d640ab08bf098079c30bc8604d054692443",
        ),
    ] {
        fs::write(&sql, query).unwrap();
        let project = temp.path().join(case);
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .args(["--emit-rust-workspace", "sql_pipeline"])
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.."))
            .arg(&project)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
        let bytes = fs::read(project.join("crates/feldera_pipe_sql_pipeline_main/src/wiring.bin")).unwrap();
        let mut wire = bytes.as_slice();
        let mut ids = Vec::new();
        while !wire.is_empty() {
            wire = &wire[8..]; // factory group and index
            let inputs = word(&mut wire);
            wire = &wire[4 * inputs..];
            let size = word(&mut wire);
            let (id, rest) = wire.split_at(size);
            assert_eq!(id.len(), 64, "{case}");
            ids.push(std::str::from_utf8(id).unwrap());
            wire = rest;
            let sites = word(&mut wire);
            wire = &wire[8 * sites..];
        }
        assert!(ids.contains(&expected), "{case}: {ids:?}");
        let dataflow = read_json(&project.join("dataflow.json"));
        assert_eq!(dataflow["sources"], serde_json::json!(query.lines().collect::<Vec<_>>()));
        let mir = dataflow["mir"].as_object().unwrap();
        assert_eq!(mir.len(), ids.len());
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(mir[&format!("s{i}")]["persistent_id"], *id, "{case}");
        }
    }
}

#[test]
fn native_bundle_publishes_the_library_schema_and_typed_udf_calls_together() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("external.sql");
    fs::write(&sql, "CREATE FUNCTION f(x BIGINT NOT NULL) RETURNS INT NOT NULL; CREATE TABLE t(i BIGINT NOT NULL); CREATE VIEW v AS SELECT f(i) AS n FROM t;").unwrap();
    let bundle = temp.path().join("bundle");
    let compile = || {
        Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-native-bundle")
            .arg(&bundle)
            .arg(&sql)
            .output()
            .unwrap()
    };
    let result = compile();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let library = bundle.join(format!("circuit.{}", std::env::consts::DLL_EXTENSION));
    assert!(library.metadata().unwrap().len() > 0);
    assert!(read_json(&bundle.join("schema.json"))["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .any(|view| view["name"] == "v"));
    let bindings = fs::read_to_string(bundle.join("udf_bindings.rs")).unwrap();
    assert!(bindings.contains("crate::udf::f(<i64 as UdfValue>::decode(arg0)?)"));
    let workspace = temp.path().join("rust");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .args(["--emit-rust-workspace", "sql_pipeline"])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.."))
        .arg(&workspace)
        .arg(&sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    for name in ["schema.json", "dataflow.json", "diagnostics.json"] {
        assert_eq!(
            read_json(&bundle.join(name)),
            read_json(&workspace.join(name)),
            "{name}"
        );
    }
    assert!(!compile().status.success());
    assert_eq!(
        fs::read_to_string(bundle.join("udf_bindings.rs")).unwrap(),
        bindings
    );
}

#[test]
fn standalone_backends_reject_nondeterministic_sql_functions() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("clock.sql");
    fs::write(
        &sql,
        "CREATE FUNCTION f(n BIGINT) RETURNS TIMESTAMP AS NOW();
CREATE TABLE t(i BIGINT); CREATE VIEW v AS SELECT f(i) AS ts FROM t;",
    )
    .unwrap();
    for mode in ["--emit-gen2", "--emit-native-bundle"] {
        let output = temp.path().join(mode);
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .args([mode])
            .arg(&output)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(!output.exists());
        let errors: Value = serde_json::from_slice(&result.stderr).unwrap();
        assert_eq!(errors[0]["error_type"], "Non-deterministic UDF");
        assert_eq!(errors[0]["start_line_number"], 1);
        assert_eq!(errors[0]["start_column"], 17);
        assert_eq!(errors[0]["end_column"], 17);
        assert_eq!(errors[0]["warning"], false);
    }
}

#[test]
fn gen2_indexes_cast_errors_within_their_operator() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("casts.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(a VARCHAR NOT NULL, b VARCHAR NOT NULL);\n\
                     CREATE VIEW v AS SELECT CAST(a AS INT) AS a, CAST(b AS INT) AS b FROM t;",
    )
    .unwrap();
    let artifacts = temp.path().join("artifacts");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&artifacts)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let graph = read_json(&artifacts.join("circuit.json"));
    let map = graph["allOperators"]
        .as_array()
        .unwrap()
        .iter()
        .find(|op| op["class"] == "DBSPMapOperator")
        .unwrap();
    let fields = map["function"]["body"]["fields"].as_array().unwrap();
    assert_eq!(fields.len(), 2);
    for (index, field) in fields.iter().enumerate() {
        assert_eq!(field["runtimeBehavior"], "PanicWithSource");
        assert_eq!(field["hasSourcePosition"], true);
        assert_eq!(field["index"], index);
        assert_eq!(field["position"]["start_line_number"], 2);
    }
}

#[test]
fn gen2_reports_the_table_clock_and_its_consumers() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("clock.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT i, NOW() AS ts FROM t;",
    )
    .unwrap();
    let artifacts = temp.path().join("artifacts");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&artifacts)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report = read_json(&artifacts.join("dataflow.json"));
    let operators = report["mir"].as_object().unwrap();
    assert!(operators.values().any(|op| op["table"] == "now"));
    assert!(operators.values().any(|op| op["view"] == "v"));
    let clock_index = operators.values().find(|op| {
        op["operation"] == "map_index" && op["inputs"][0]["node"] == "s0"
    }).unwrap();
    assert!(clock_index["calcite"].is_null());
    let join = operators.values().find(|op| op["operation"] == "join_balanced").unwrap();
    assert_eq!(join["positions"], serde_json::json!([{
        "start_line_number": 1, "start_column": 51, "end_line_number": 1, "end_column": 55
    }]));
    let diagnostics = read_json(&artifacts.join("diagnostics.json"));
    let warning = &diagnostics[0];
    assert_eq!(warning["error_type"], "Inefficient pattern");
    assert_eq!(
        (
            warning["start_column"].as_u64(),
            warning["end_column"].as_u64()
        ),
        (Some(51), Some(55))
    );
}

#[test]
fn gen2_uses_a_single_window_for_compatible_clock_bounds() {
    use feldera_sql_ir::{Circuit, OperatorKind};
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("window.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(i TIMESTAMP); CREATE VIEW v AS SELECT * FROM t WHERE i > NOW() - INTERVAL '10' SECOND AND i < NOW();",
    )
    .unwrap();
    let artifacts = temp.path().join("artifacts");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&artifacts)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report = read_json(&artifacts.join("dataflow.json"));
    let operators = report["mir"].as_object().unwrap();
    let windows: Vec<_> = operators
        .values()
        .filter(|op| op["operation"] == "window")
        .collect();
    let [window] = windows[..] else {
        panic!("expected one window")
    };
    assert_eq!(
        window["persistent_id"],
        "0304422ba608af69ccfeb5639a1482bb924bc96dd17513be68cf63c5990d7661"
    );
    let bounds = &operators[window["inputs"][1]["node"].as_str().unwrap()];
    assert_eq!(bounds["operation"], "apply");
    assert_eq!(bounds["positions"], window["positions"]);
    assert_eq!(
        window["positions"],
        serde_json::json!([{
            "start_line_number": 1, "start_column": 73, "end_line_number": 1, "end_column": 100
        }])
    );
    assert_eq!(
        read_json(&artifacts.join("diagnostics.json")),
        serde_json::json!([])
    );

    // The index rejects a NULL timestamp before unwrapping it. Its closure
    // returns the type of the local binding introduced by that rewrite.
    let circuit = Circuit::from_json(read_json(&artifacts.join("circuit.json"))).unwrap();
    let index = circuit
        .operators()
        .map(|(_, op)| op)
        .find(|op| op.operator_kind() == Some(OperatorKind::FlatMapIndex))
        .unwrap();
    let child =
        |node: &feldera_sql_ir::Node, field| circuit.node(node.edge(field).unwrap()).unwrap();
    let signature = child(child(index, "function"), "type");
    let key = |tuple: &feldera_sql_ir::Node| tuple.edges("tupFields").unwrap()[0];
    let returned_key = key(child(signature, "resultType"));
    let block = child(child(index, "function"), "body");
    let local = child(child(block, "lastExpression"), "expression");
    assert_eq!(returned_key, key(child(local, "type")));
    assert_ne!(
        returned_key,
        child(index, "outputType").edge("keyType").unwrap()
    );
}

#[test]
fn constant_view_keeps_its_checkpoint_id_and_reports_the_view_definition() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("constant.sql");
    fs::write(&sql, "CREATE VIEW v AS SELECT 7 AS n;").unwrap();
    let artifacts = temp.path().join("artifacts");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&artifacts)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report = read_json(&artifacts.join("dataflow.json"));
    assert_eq!(
        report["mir"]["s0"]["persistent_id"],
        "2c4060f0eadb8c85618b71e4adf8563fdee4e8c78ef984c9aa0a2d1165aac169"
    );
    let messages = read_json(&artifacts.join("diagnostics.json"));
    assert_eq!(messages.as_array().unwrap().len(), 1);
    assert_eq!(messages[0]["error_type"], "View is constant");
    assert_eq!(
        messages[0]["message"],
        "View 'v' does not depend on any input data"
    );
    assert_eq!(messages[0]["start_column"], 1);
    assert_eq!(messages[0]["end_column"], 30);
}

#[test]
fn gen2_prunes_unused_columns_on_both_sides_of_union_all() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("union.sql");
    let query = "CREATE TABLE a(id BIGINT NOT NULL, vals BIGINT ARRAY, label VARCHAR);
         CREATE TABLE b(id BIGINT NOT NULL, vals BIGINT ARRAY, label VARCHAR);
         CREATE LOCAL VIEW combined AS
         SELECT id, CASE WHEN CARDINALITY(vals) = 0 THEN NULL ELSE vals END AS vals, COALESCE(label, '') AS label FROM a
         UNION ALL
         SELECT id, CASE WHEN CARDINALITY(vals) = 0 THEN NULL ELSE vals END AS vals, COALESCE(label, '') AS label FROM b;
         CREATE VIEW result AS SELECT id FROM combined;";
    for (label, extra_reader, unused, sum_ids) in [
        (
            "one",
            "",
            [false, true, true],
            &["bbba777a67979dbe068314c27863e467ac13fb6b589c2b9565bdd60e24a99440"][..],
        ),
        (
            "shared",
            "CREATE VIEW other_view AS SELECT vals FROM combined;",
            [false, false, true],
            &[
                "fb86fc4ac0f814bf1c94988bf7c2f7a03e3830f6fe053850be8186e18c0a2c55",
                "da227eec3ea626dc6298f8ebd3901357d1bc6c3262bc6847635b856a38186867",
            ][..],
        ),
    ] {
        fs::write(&sql, format!("{query}{extra_reader}")).unwrap();
        let artifacts = temp.path().join(label);
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-gen2")
            .arg(&artifacts)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let schema = read_json(&artifacts.join("schema.json"));
        for table in schema["inputs"].as_array().unwrap() {
            let flags: Vec<_> = table["fields"]
                .as_array()
                .unwrap()
                .iter()
                .map(|field| field["unused"].as_bool().unwrap())
                .collect();
            assert_eq!(flags, unused);
        }
        // Direct Java emits one bag sum per distinct output projection.
        let report = read_json(&artifacts.join("dataflow.json"));
        let mir = report["mir"].as_object().unwrap();
        let ids: Vec<_> = (0..mir.len())
            .map(|index| &mir[&format!("s{index}")])
            .filter(|op| op["operation"] == "sum")
            .map(|op| op["persistent_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, sum_ids);
    }
}

#[test]
fn computed_union_reader_keeps_the_reference_sum_layout() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("union.sql");
    for (name, expression, reference_sum_id) in [
        (
            "first",
            "items[1]",
            "e443cffd9c1631a14d11bf0627833e06b7ea3d3fa8a76875ad3ab13d46feec71",
        ),
        (
            "concat",
            "ARRAY_CONCAT(items, ARRAY[1])",
            "e443cffd9c1631a14d11bf0627833e06b7ea3d3fa8a76875ad3ab13d46feec71",
        ),
        (
            "constant",
            "ARRAY_FILTER(ARRAY[ARRAY[5,6]], x -> CARDINALITY(x)>0)[1]",
            "d7e1e52bbed82cbf540d534c7c3099b8b9de73393aca655f1f7d466c04a7f8db",
        ),
        (
            "dynamic",
            "items[CAST(spare AS INT)]",
            "e24166ead417f5c81477aa9d24d4ee91e5690afe9f2efc9329bc7cc88f8e4896",
        ),
    ] {
        fs::write(
            &sql,
            format!(
                "CREATE TABLE a(id INT NOT NULL, items INT ARRAY, spare BIGINT);
             CREATE TABLE b(id INT NOT NULL, items INT ARRAY, spare BIGINT);
             CREATE LOCAL VIEW combined AS SELECT * FROM a UNION ALL SELECT * FROM b;
             CREATE VIEW v AS SELECT id, {expression} AS n FROM combined;"
            ),
        )
        .unwrap();
        let dir = temp.path().join(name);
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-gen2")
            .arg(&dir)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        let graph = read_json(&dir.join("dataflow.json"));
        let ops = graph["mir"].as_object().unwrap();
        let sink = ops.values().find(|op| op["view"] == "v").unwrap();
        let map = &ops[sink["inputs"][0]["node"].as_str().unwrap()];
        assert_eq!(map["operation"], "map");
        let sum = &ops[map["inputs"][0]["node"].as_str().unwrap()];
        assert_eq!(sum["operation"], "sum");
        assert_eq!(sum["persistent_id"], reference_sum_id, "{name}");
    }
}

#[test]
fn membership_filters_null_keys_before_allocating_the_distinct_trace() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("membership.sql");
    fs::write(
        &sql,
        "CREATE TABLE a(k INT, x INT); CREATE TABLE b(k INT);
         CREATE VIEW v AS SELECT x FROM a WHERE k IN (SELECT k FROM b);",
    )
    .unwrap();
    let artifacts = temp.path().join("gen2");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&artifacts)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report = read_json(&artifacts.join("dataflow.json"));
    let ops = report["mir"].as_object().unwrap();
    let distinct = ops.values().find(|op| op["operation"] == "distinct").unwrap();
    let filter = &ops[distinct["inputs"][0]["node"].as_str().unwrap()];
    assert_eq!(filter["operation"], "filter");
    let source = &ops[filter["inputs"][0]["node"].as_str().unwrap()];
    assert_eq!(source["table"], "b");
}

#[test]
fn filtered_arrays_move_into_a_join_only_when_the_predicate_cannot_fail() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("arrays.sql");
    let constants = (1..=100)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    for (name, predicate, can_move) in [
        (
            "constant_array",
            "ARRAY_CONTAINS(allowed_values(), x)",
            true,
        ),
        ("bounded_cast", "CAST(MOD(x, 64) AS INT) * 4 > 0", true),
        ("rounded", "(x - MOD(MOD(x, 8) + 8, 8)) / 8 > 0", true),
        ("underflow", "(x - MOD(MOD(x, 3) + 3, 3)) / 3 > 0", false),
        ("narrow_cast", "CAST(x AS SMALLINT) > 0", false),
        ("overflow", "x + 1 > 0", false),
        ("zero_divisor", "100 / x > 0", false),
    ] {
        fs::write(&sql, format!(
            "CREATE FUNCTION allowed_values() RETURNS BIGINT ARRAY AS
                 CASE WHEN TRUE THEN CAST(ARRAY[{constants}, NULL] AS BIGINT ARRAY) ELSE CAST(NULL AS BIGINT ARRAY) END;
             CREATE TABLE measurements(k INT NOT NULL, samples BIGINT ARRAY, spare INT);
             CREATE TABLE keys(k INT NOT NULL);
             CREATE LOCAL VIEW matched AS SELECT m.* FROM measurements m JOIN keys ON m.k = keys.k;
             CREATE VIEW result AS SELECT k, ARRAY_FILTER(COALESCE(samples, CAST(ARRAY() AS BIGINT ARRAY)),
                 x -> {predicate}) AS samples FROM matched;"
        )).unwrap();
        let dir = temp.path().join(name);
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-gen2")
            .arg(&dir)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        let dataflow = read_json(&dir.join("dataflow.json"));
        let ops = dataflow["mir"].as_object().unwrap();
        let sink = ops.values().find(|op| op["view"] == "result").unwrap();
        let reader = &ops[sink["inputs"][0]["node"].as_str().unwrap()];
        assert_eq!(
            reader["operation"],
            if can_move { "join_balanced" } else { "map" },
            "{name}"
        );
        if can_move {
            let schema = read_json(&dir.join("schema.json"));
            let table = schema["inputs"]
                .as_array()
                .unwrap()
                .iter()
                .find(|t| t["name"] == "measurements")
                .unwrap();
            assert_eq!(table["fields"][2]["unused"], true, "{name}");
        }
    }
}

#[test]
fn widening_array_element_nullability_prunes_both_joins() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("arrays.sql");
    fs::write(
        &sql,
        "CREATE TABLE ledger(k INT, unused_value INT);
         CREATE TABLE keys(k INT);
         CREATE TABLE amounts(n INT);
         CREATE LOCAL VIEW matched AS
             SELECT ledger.* FROM ledger JOIN keys ON ledger.k = keys.k;
         CREATE LOCAL VIEW joined AS
             SELECT m.*, a.items FROM matched m LEFT JOIN
                 (SELECT ARRAY_COMPACT(ARRAY_AGG(n)) AS items FROM amounts) a ON TRUE;
         CREATE VIEW result AS SELECT k, COALESCE(items, CAST(NULL AS INT ARRAY)) AS items
             FROM joined;",
    )
    .unwrap();
    for mode in ["--emit-gen2", "--emit-native-bundle"] {
        let dir = temp.path().join(mode);
        let output = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg(mode)
            .arg(&dir)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let schema = read_json(&dir.join("schema.json"));
        let ledger = schema["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|table| table["name"] == "ledger")
            .unwrap();
        assert_eq!(ledger["fields"][0]["unused"], false);
        assert_eq!(ledger["fields"][1]["unused"], true);
        let graph = read_json(&dir.join("dataflow.json"));
        let ops = graph["mir"].as_object().unwrap();
        let sink = ops.values().find(|op| op["view"] == "result").unwrap();
        let reader = &ops[sink["inputs"][0]["node"].as_str().unwrap()];
        assert_eq!(reader["operation"], "left_join_balanced");
    }
}

#[test]
fn a_left_join_with_an_empty_right_side_does_not_read_its_probe_key() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("empty.sql");
    fs::write(
        &sql,
        "CREATE TABLE items(id BIGINT, probe BIGINT, spare BIGINT);
         CREATE LOCAL VIEW probes AS SELECT id, NULLIF(probe, 0) AS probe FROM items;
         CREATE LOCAL VIEW absent_rows AS SELECT CAST(NULL AS BIGINT) AS id,
             CAST(NULL AS BOOLEAN) AS flag FROM (VALUES (1)) AS one(v) WHERE FALSE;
         CREATE VIEW result AS SELECT p.id, CASE WHEN a.id IS NULL THEN FALSE ELSE a.flag END AS found
             FROM probes p LEFT JOIN absent_rows a ON p.probe = a.id;",
    )
    .unwrap();
    for mode in ["--emit-gen2", "--emit-native-bundle"] {
        let dir = temp.path().join(mode);
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg(mode)
            .arg(&dir)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        let schema = read_json(&dir.join("schema.json"));
        let fields = schema["inputs"][0]["fields"].as_array().unwrap();
        let usage: Vec<_> = fields
            .iter()
            .map(|field| {
                (
                    field["name"].as_str().unwrap(),
                    field["unused"].as_bool().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            usage,
            [("id", false), ("probe", true), ("spare", true)],
            "{mode}"
        );
    }
}

#[test]
fn shrinking_a_join_index_revisits_other_readers_of_the_shared_join() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("shared.sql");
    for (case, left, right, unused_extra) in [
        (
            "inner",
            "JOIN alpha a ON m.k=a.k",
            "JOIN beta b ON m.k=b.k",
            true,
        ),
        (
            "outer",
            "LEFT JOIN alpha a ON m.extra=a.k",
            "LEFT JOIN beta b ON m.k=b.k",
            false,
        ),
    ] {
        fs::write(&sql, format!(
            "CREATE TABLE events(k INT, val INT, extra INT, discarded INT);
             CREATE TABLE keys(k INT, filter_value INT);
             CREATE TABLE alpha(k INT, payload INT);
             CREATE TABLE beta(k INT, payload INT);
             CREATE LOCAL VIEW matched AS SELECT e.*, keys.filter_value FROM events e JOIN keys ON e.k=keys.k;
             CREATE LOCAL VIEW l AS SELECT m.* FROM matched m {left};
             CREATE LOCAL VIEW r AS SELECT m.* FROM matched m {right};
             CREATE VIEW first_view AS SELECT k FROM l WHERE val IS NOT NULL;
             CREATE VIEW second_view AS SELECT val FROM r;"
        )).unwrap();
        for mode in ["--emit-gen2", "--emit-native-bundle"] {
            let dir = temp.path().join(format!("{case}-{mode}"));
            let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
                .arg(mode)
                .arg(&dir)
                .arg(&sql)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{mode}: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            let schema = read_json(&dir.join("schema.json"));
            let fields = schema["inputs"][0]["fields"].as_array().unwrap();
            let unused: Vec<_> = fields
                .iter()
                .map(|f| f["unused"].as_bool().unwrap())
                .collect();
            assert_eq!(unused, [false, false, unused_extra, true], "{case} {mode}");
            assert_eq!(
                schema["inputs"][1]["fields"][1]["unused"], true,
                "{case} {mode}"
            );
        }
    }
}

#[test]
fn projected_left_join_stores_only_the_columns_needed_for_its_padded_result() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("outer.sql");
    fs::write(
        &sql,
        "CREATE TABLE l(k INT, a INT, b INT);
         CREATE TABLE r(k INT, x INT, y INT);
         CREATE LOCAL VIEW joined AS SELECT l.k,l.a,l.b,r.x,r.y FROM l LEFT JOIN r ON l.k=r.k;
         CREATE VIEW v AS SELECT a,y FROM joined;",
    )
    .unwrap();
    for (mode, name) in [("--emit-gen2", "gen2"), ("--emit-native-bundle", "native")] {
        let dir = temp.path().join(name);
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg(mode)
            .arg(&dir)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
        let report = read_json(&dir.join("dataflow.json"));
        let ops = report["mir"].as_object().unwrap();
        let sink = ops.values().find(|op| op["view"] == "v").unwrap();
        let producer = &ops[sink["inputs"][0]["node"].as_str().unwrap()];
        assert_eq!(producer["operation"], "left_join_balanced");
        // The Java join's ID includes both indexes and its nullable right-hand row.
        assert_eq!(
            producer["persistent_id"],
            "8d3b48db9d7af80ce5b303c8047dd70c2aaa767238c983b146fb70f8172d978f"
        );
    }
}

#[test]
fn join_indexes_carry_the_key_and_only_the_values_needed_by_the_next_join() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("chained.sql");
    fs::write(
        &sql,
        "CREATE TABLE l(k INT NOT NULL, a INT, extra VARCHAR);
         CREATE TABLE r(k INT NOT NULL, stamp TIMESTAMP);
         CREATE TABLE active(k INT NOT NULL, marker INT);
         CREATE LOCAL VIEW recent AS SELECT l.*, r.stamp FROM l LEFT JOIN r ON l.k=r.k;
         CREATE VIEW matched AS SELECT stamp, marker FROM recent JOIN active ON recent.k=active.k;",
    )
    .unwrap();
    let output = temp.path().join("gen2");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&output)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let graph = read_json(&output.join("dataflow.json"));
    let mir = graph["mir"].as_object().unwrap();
    let reader = mir
        .values()
        .find(|op| op["operation"] == "join_balanced")
        .unwrap();
    let index = &mir[reader["inputs"][0]["node"].as_str().unwrap()];
    assert_eq!(index["operation"], "left_join_index_balanced");
    assert_eq!(
        index["persistent_id"],
        "365625b10422caf7989d302db313ce82a8b8eeb81997c03f30596dd8fdb0b5c5"
    );
    assert_eq!(
        reader["persistent_id"],
        "e2f36387ca60a2f03b1cda965ea739512efba5a0b646efe7acaf133ce08ad71e"
    );
}

#[test]
fn comparison_readers_preserve_the_shared_join_layout() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("compare.sql");
    fs::write(
        &sql,
        "CREATE TABLE inputs(k INT NOT NULL, a BIGINT, b BIGINT, spare INT);
         CREATE TABLE keys(k INT NOT NULL);
         CREATE LOCAL VIEW joined AS SELECT inputs.* FROM inputs JOIN keys ON inputs.k=keys.k;
         CREATE VIEW comparisons AS SELECT a < b AS lt, a <= b AS le, a > b AS gt,
             a >= b AS ge, a IS DISTINCT FROM b AS different FROM joined;
         CREATE VIEW single_column AS SELECT b FROM joined;",
    )
    .unwrap();
    let dir = temp.path().join("gen2");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&dir)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let schema = read_json(&dir.join("schema.json"));
    let unused: Vec<_> = schema["inputs"][0]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|field| field["unused"] == true)
        .map(|field| field["name"].as_str().unwrap())
        .collect();
    assert_eq!(unused, ["spare"]);
    let report = read_json(&dir.join("dataflow.json"));
    let join = report["mir"]
        .as_object()
        .unwrap()
        .values()
        .find(|op| op["operation"] == "join_balanced")
        .unwrap();
    assert_eq!(
        join["persistent_id"],
        "bd64348032644a9ebe12e03276716c66eaf4e34fcb3074556e1cf213ce63f31a"
    );
}

#[test]
fn shared_join_indexes_retain_fields_used_by_either_branch() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("shared-join.sql");
    fs::write(&sql, "CREATE TABLE t(k INT, a INT, b INT, c INT);
        CREATE TABLE u(k INT);
        CREATE LOCAL VIEW j AS SELECT t.* FROM t JOIN u ON t.k=u.k;
        CREATE VIEW v AS SELECT a AS d FROM j WHERE b>0 UNION ALL SELECT b AS d FROM j;").unwrap();
    let artifacts = temp.path().join("gen2");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2").arg(&artifacts).arg(sql).output().unwrap();
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    let schema = read_json(&artifacts.join("schema.json"));
    let unused: Vec<_> = schema["inputs"][0]["fields"].as_array().unwrap()
        .iter().filter(|f| f["unused"] == true).map(|f| f["name"].as_str().unwrap()).collect();
    assert_eq!(unused, ["c"]);
    let report = read_json(&artifacts.join("dataflow.json"));
    let join = report["mir"].as_object().unwrap().values()
        .find(|op| op["operation"] == "join_balanced").unwrap();
    // Direct Java preserves both branch values in this join's state layout.
    assert_eq!(join["persistent_id"], "5e287ec3820ce89412930bf2c6e24617085e63241b6acdac8cb2eaea62968b30");
}

#[test]
fn native_and_gen2_prune_columns_below_filtered_joins_and_unions() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("filters.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(k INT, a INT, b INT);
         CREATE TABLE u(k INT, a INT, b INT);
         CREATE TABLE l(k INT, x INT);
         CREATE TABLE r(k INT, y INT, z INT);
         CREATE TABLE history(id BIGINT, rev INT, score INT, stock INT, payload VARCHAR, archived BOOLEAN);
         CREATE TABLE enabled(id BIGINT);
         CREATE LOCAL VIEW combined AS SELECT * FROM t UNION ALL SELECT * FROM u;
         CREATE LOCAL VIEW joined AS SELECT l.*, r.y FROM l JOIN r ON l.k=r.k;
         CREATE VIEW v AS SELECT k FROM combined WHERE a > 0;
         CREATE VIEW w AS SELECT k FROM joined WHERE y > 0;
         CREATE LOCAL VIEW latest AS SELECT * FROM
           (SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY rev DESC) AS rn FROM history)
           WHERE rn = 1;
         CREATE LOCAL VIEW active AS SELECT id, MIN(score) AS lo, MAX(stock) AS hi
           FROM history GROUP BY id HAVING NOT BOOL_OR(archived);
         CREATE LOCAL VIEW snapshot AS SELECT latest.id, latest.payload, active.lo, active.hi
           FROM latest JOIN active ON latest.id = active.id;
         CREATE VIEW current_items AS SELECT payload FROM snapshot WHERE id IN (SELECT id FROM enabled);
         CREATE TABLE items(k INT, x INT, y INT, discarded INT);
         CREATE LOCAL VIEW selected_items AS SELECT items.* FROM items JOIN l ON items.k = l.k;
         CREATE VIEW matching_x AS SELECT i.x FROM selected_items i JOIN t ON i.k = t.k;
         CREATE VIEW matching_y AS SELECT i.y FROM selected_items i JOIN u ON i.k = u.k;
         CREATE TABLE events(k BIGINT, ver BIGINT, stamp BIGINT, flag BOOLEAN, val INT, junk INT);
         CREATE TABLE watched(k BIGINT);
         CREATE LOCAL VIEW summaries AS SELECT r.k,r.ver,r.stamp,r.flag,r.val,r.junk,g.first_stamp
           FROM (SELECT events.*, ROW_NUMBER() OVER (PARTITION BY k ORDER BY stamp DESC,ver DESC) AS n
                 FROM events WHERE ver IS NOT NULL AND stamp IS NOT NULL) r
           JOIN (SELECT k, MIN(stamp) AS first_stamp FROM events
                 WHERE ver IS NOT NULL AND stamp IS NOT NULL GROUP BY k HAVING NOT BOOL_OR(flag)) g
           ON r.k=g.k WHERE r.n=1;
         CREATE VIEW watched_events AS SELECT w.k,s.val,s.first_stamp
           FROM watched w LEFT JOIN summaries s ON w.k=s.k;",
    )
    .unwrap();
    for mode in ["--emit-native-bundle", "--emit-gen2"] {
        let artifacts = temp.path().join(mode);
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg(mode)
            .arg(&artifacts)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let schema = read_json(&artifacts.join("schema.json"));
        let unused: Vec<_> = schema["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|table| {
                table["fields"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|field| field["unused"] == true)
                    .map(|field| {
                        (
                            table["name"].as_str().unwrap(),
                            field["name"].as_str().unwrap(),
                        )
                    })
            })
            .collect();
        assert_eq!(
            unused,
            [
                ("t", "b"),
                ("u", "b"),
                ("l", "x"),
                ("r", "z"),
                ("history", "score"),
                ("history", "stock"),
                ("items", "discarded"),
                ("events", "junk"),
            ],
            "{mode}"
        );
    }
}

#[test]
fn aggregate_projections_keep_filter_dependencies_and_empty_group_values() {
    // With only the key in the output, the aggregate still tracks the existence
    // of each group. A filter on MIN keeps its own accumulator and its input.
    for (tail, kind, expected_id, unused) in [
        (
            "WHERE lo > 0",
            "aggregate",
            "e00309847635df2f3af0b624acf6be70485d26a2a305d1c934b2c3634a8ff6f2",
            [false, false, true],
        ),
        (
            "",
            "aggregate_linear_postprocess",
            "f453c9e734df6a9bc78d782d112e971d3c8137a8f3a728ac3db0395683482b95",
            [false, true, true],
        ),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let sql = temp.path().join("groups.sql");
        fs::write(
            &sql,
            format!(
                "CREATE TABLE t(k INT NOT NULL, x INT, y INT);
             CREATE LOCAL VIEW stats AS SELECT k, MIN(x) AS lo, MAX(y) AS hi FROM t GROUP BY k;
             CREATE VIEW v AS SELECT k FROM stats {tail};"
            ),
        )
        .unwrap();
        let output = temp.path().join("out");
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-gen2")
            .arg(&output)
            .arg(sql)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let schema = read_json(&output.join("schema.json"));
        let columns: Vec<_> = schema["inputs"][0]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|field| field["unused"].as_bool().unwrap())
            .collect();
        assert_eq!(columns, unused);
        let report = read_json(&output.join("dataflow.json"));
        let aggs: Vec<_> = report["mir"]
            .as_object()
            .unwrap()
            .values()
            .filter(|op| op["operation"].as_str().unwrap().starts_with("aggregate"))
            .collect();
        assert_eq!(aggs.len(), 1);
        assert_eq!(aggs[0]["operation"], kind);
        assert_eq!(aggs[0]["persistent_id"], expected_id);
        if kind == "aggregate" {
            use feldera_sql_ir::{Circuit, OperatorKind};
            let graph = Circuit::from_json(read_json(&output.join("circuit.json"))).unwrap();
            let aggregate = graph
                .operators()
                .map(|(_, op)| op)
                .find(|op| op.operator_kind() == Some(OperatorKind::Aggregate))
                .unwrap();
            let index = graph
                .node(aggregate.inputs().next().unwrap().operator)
                .unwrap();
            assert_eq!(index.operator_kind(), Some(OperatorKind::MapIndex));
            let node = |id| graph.node(id).unwrap();
            let key = node(index.edge("outputType").unwrap())
                .edge("keyType")
                .unwrap();
            let result = node(aggregate.edge("outputType").unwrap());
            let function = node(aggregate.edge("function").unwrap());
            let signature = node(function.edge("type").unwrap());
            assert_eq!(result.edge("keyType").unwrap(), key);
            assert_eq!(signature.edges("parameterTypes").unwrap(), [key]);
        }
    }
}

#[test]
fn projected_groups_drop_unused_timestamp_arithmetic_but_keep_the_having_input() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("group.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(k INT, x BIGINT, d BOOLEAN);
        CREATE LOCAL VIEW g AS SELECT k, TIMESTAMPADD(MILLISECOND, MIN(x),
        TIMESTAMP '1970-01-01 00:00:00') AS ts FROM t GROUP BY k HAVING NOT BOOL_OR(d);
        CREATE VIEW v AS SELECT k FROM g WHERE k IS NOT NULL;",
    )
    .unwrap();
    let output = temp.path().join("artifacts");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&output)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let schema = read_json(&output.join("schema.json"));
    let table = schema["inputs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "t")
        .unwrap();
    let used: Vec<_> = table["fields"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|column| column["unused"] == false)
        .map(|column| column["name"].as_str().unwrap())
        .collect();
    assert_eq!(used, ["k", "d"]);
    let flow = read_json(&output.join("dataflow.json"));
    assert_eq!(
        flow["mir"]
            .as_object()
            .unwrap()
            .values()
            .filter(|op| op["operation"] == "aggregate")
            .count(),
        1
    );
}

#[test]
fn gen2_groups_extrema_on_projected_rows_and_restores_the_result_column_order() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("extrema.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(k INTEGER NOT NULL, unused BIGINT, x BIGINT);\n\
         CREATE VIEW v AS SELECT k, COUNT(*) AS n, MIN(x) AS lo, MAX(x) AS hi FROM t GROUP BY k;\n",
    )
    .unwrap();
    let output = temp.path().join("output");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&output)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report = read_json(&output.join("dataflow.json"));
    let mir = &report["mir"];
    // Direct Java hashes cover the narrowed index, the join closure that
    // restores SELECT order, and the public output that consumes that join.
    assert_eq!(mir.as_object().unwrap().len(), 9);
    assert_eq!(mir["s5"]["operation"], "inner_star_join");
    for (name, expected) in [
        (
            "s1",
            "743b3676346237651c1adc793268c131ea9fe4381d3f5be9475e5a7f5a8cf490",
        ),
        (
            "s5",
            "c5ac61fb150b5c82ba87fc029f8c8fecd0e0bed753b740d7e718759c6556b361",
        ),
        (
            "s6",
            "37d612535171f59589f3da02559a09dec9b3a7e7089e1aaff5ec1a20cbe44a04",
        ),
    ] {
        assert_eq!(mir[name]["persistent_id"], expected);
    }
}

#[test]
fn avoiding_star_joins_expands_grouped_extrema_into_binary_joins() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("groups.sql");
    fs::write(
        &sql,
        "SET FELDERA_AVOID_STAR_JOINS = ON;
         CREATE TABLE a(k INT NOT NULL, v BIGINT);
         CREATE VIEW v AS SELECT k, COUNT(*) AS n, MIN(v) AS lo, MAX(v) AS hi FROM a GROUP BY k;",
    )
    .unwrap();
    let out = temp.path().join("gen2");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&out)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let flow = read_json(&out.join("dataflow.json"));
    let mir = &flow["mir"];
    assert_eq!(mir["s5"]["operation"], "join_index_balanced");
    assert_eq!(mir["s6"]["operation"], "join_balanced");
    assert_eq!(
        mir["s7"]["persistent_id"],
        "e6c14028c02456be535f42cfdae233495557f5f7b06141a12716b403bbf484f1"
    );
    let graph = read_json(&out.join("circuit.json"));
    let index = &graph["allOperators"][1];
    assert_eq!(index["class"], "DBSPMapIndexOperator");
    assert!(!index["annotations"]
        .as_array()
        .unwrap()
        .iter()
        .any(|a| a["class"] == "IsProjection"));
}

#[test]
fn repeated_timestamp_arguments_match_the_deployed_map_id() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("format.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(ts TIMESTAMP NOT NULL);\n\
         CREATE VIEW v AS SELECT ts, FORMAT_TIMESTAMP('%Y', ts) AS yr, FORMAT_TIMESTAMP('%m', ts) AS mon FROM t;\n",
    )
    .unwrap();
    let output = temp.path().join("output");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&output)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report = read_json(&output.join("dataflow.json"));
    let map = report["mir"]
        .as_object()
        .unwrap()
        .values()
        .find(|op| op["operation"] == "map")
        .unwrap();
    // Recorded with direct Java --gen2 -i --alltables.
    assert_eq!(
        map["persistent_id"],
        "5287fab6913d8aa6cd94721daee4647fe95fdf6071d78c94dd7d6e52be92f6c1"
    );
    assert_eq!(map["positions"], serde_json::json!([]));
}

#[test]
fn pipeline_artifacts_expose_unused_tables_and_omit_internal_sources() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("input.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(a INT DEFAULT 8); CREATE TABLE unused(b INT);
         CREATE VIEW v AS SELECT a, COUNT(*) AS n FROM t GROUP BY a;",
    )
    .unwrap();
    let runtime = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .unwrap();
    for mode in ["--emit-rust-workspace", "--emit-gen2"] {
        let output = temp.path().join(mode);
        let mut command = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"));
        command.arg(mode);
        if mode == "--emit-rust-workspace" {
            command.arg("pipeline").arg(runtime);
        }
        let result = command.arg(&output).arg(&sql).output().unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let schema = read_json(&output.join("schema.json"));
        let inputs: Vec<_> = schema["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["name"].as_str().unwrap())
            .collect();
        assert_eq!(inputs, ["t", "unused"]);
        if mode == "--emit-gen2" {
            let circuit = read_json(&output.join("circuit.json"));
            let operators = circuit["allOperators"].as_array().unwrap();
            assert!(operators
                .iter()
                .any(|op| op["class"] == "DBSPAggregateLinearPostprocessOperator"));
            let report = read_json(&output.join("dataflow.json"));
            assert_eq!(report["mir"].as_object().unwrap().len(), operators.len());
        }
        assert!(
            !command.output().unwrap().status.success(),
            "output must be a fresh directory"
        );
        assert_eq!(schema, read_json(&output.join("schema.json")));
    }
}

#[test]
fn standalone_schemas_preserve_keys_predicates_and_aggregate_reads() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("input.sql");
    fs::write(
        &sql,
        r#"CREATE TABLE "Input" ("I" INT NOT NULL PRIMARY KEY, b INT, c INT)
                         WITH ('skip_unused_columns' = 'true');
        CREATE TABLE u(a INT, b INT, c INT);
        CREATE TABLE y(a INT, b INT, c INT);
        CREATE TABLE z(a INT);
        CREATE TABLE l(k INT NOT NULL, a INT, extra_l INT);
        CREATE TABLE r(k INT, b INT, extra_r INT);
        CREATE VIEW j AS SELECT l.a, r.b FROM l JOIN r ON l.k = r.k;
        CREATE VIEW v AS SELECT b FROM "Input";
        CREATE VIEW m AS SELECT a FROM u WHERE b > 1;
        CREATE VIEW n AS SELECT b FROM u;
        CREATE VIEW p AS SELECT COUNT(*) AS c FROM y;"#,
    )
    .unwrap();
    for mode in ["--emit-rust-workspace", "--emit-gen2"] {
        let output = temp.path().join(mode);
        let mut command = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"));
        command.arg(mode);
        if mode == "--emit-rust-workspace" {
            command.arg("pipeline").arg(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .ancestors()
                    .nth(3)
                    .unwrap(),
            );
        }
        let result = command.arg(&output).arg(&sql).output().unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let schema = read_json(&output.join("schema.json"));
        let unused: Vec<_> = schema["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|table| {
                let columns: Vec<_> = table["fields"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|f| f["unused"] == true)
                    .map(|f| f["name"].as_str().unwrap())
                    .collect();
                (table["name"].as_str().unwrap(), columns)
            })
            .collect();
        assert_eq!(
            unused,
            [
                ("Input", vec!["c"]),
                ("u", vec!["c"]),
                ("y", vec!["a", "b", "c"]),
                ("z", vec![]),
                ("l", vec!["extra_l"]),
                ("r", vec!["extra_r"]),
            ],
            "{mode}"
        );
        if mode == "--emit-gen2" {
            let circuit = read_json(&output.join("circuit.json"));
            let source = circuit["allOperators"]
                .as_array()
                .unwrap()
                .iter()
                .find(|op| op["class"] == "DBSPSourceMapOperator")
                .unwrap();
            let columns = source["metadata"]["columnMetadata"].as_array().unwrap();
            assert_eq!(
                columns
                    .iter()
                    .map(|f| f["unused"].as_bool())
                    .collect::<Vec<_>>(),
                [Some(false), Some(false), Some(true)]
            );
        }
    }
}

#[test]
fn optimizer_warnings_preserve_distinct_occurrences_of_the_same_expression() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("division.sql");
    let query = "CREATE VIEW v AS SELECT ARRAY_COMPACT(ARRAY[1]) AS c, 1/0 AS first_failure, 2/0 AS second_failure FROM t;";
    fs::write(&path, format!("CREATE TABLE t(id INTEGER);\n{query}")).unwrap();
    let artifacts = temp.path().join("output");
    let run = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&artifacts)
        .arg(path)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let diagnostics = read_json(&artifacts.join("diagnostics.json"));
    let positions: Vec<_> = diagnostics
        .as_array()
        .unwrap()
        .iter()
        .filter(|d| d["error_type"] == "Division by zero")
        .map(|d| d["start_column"].as_u64().unwrap() as usize)
        .collect();
    assert_eq!(
        positions,
        [
            query.find("1/0").unwrap() + 1,
            query.find("2/0").unwrap() + 1
        ]
    );
}

#[test]
fn empty_array_materialization_preserves_sibling_calls_in_the_projection() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("array.sql");
    let array = "CAST(ARRAY() AS BIGINT ARRAY)";
    let compact = format!("ARRAY_COMPACT(COALESCE(ARRAY[12345678901], {array}))");
    let nullable = "CASE WHEN id IS NULL THEN NULL ELSE ARRAY[id] END";
    let fallback = format!("ARRAY_COMPACT(COALESCE({nullable}, {array}))");
    for (index, (fields, warns)) in [
        (format!("{compact} AS xs, {array} AS ys"), true),
        (format!("{compact} AS xs, {fallback} AS ys"), true),
        (format!("ARRAY_EXCEPT({compact}, {fallback}) AS xs"), true),
        (
            format!("ARRAY_EXCEPT({compact}, COALESCE(ARRAY[id], {array})) AS xs"),
            false,
        ),
        (
            format!("{compact} AS xs, COALESCE({nullable}, ARRAY[2]) AS ys"),
            false,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        fs::write(
            &sql,
            format!("CREATE TABLE t(id BIGINT);\nCREATE VIEW v AS SELECT {fields} FROM t;"),
        )
        .unwrap();
        let artifacts = temp.path().join(index.to_string());
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-gen2")
            .arg(&artifacts)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let diagnostics = read_json(&artifacts.join("diagnostics.json"));
        let messages: Vec<_> = diagnostics
            .as_array()
            .unwrap()
            .iter()
            .filter(|d| d["error_type"] == "unnecessary function call")
            .map(|d| d["message"].as_str().unwrap())
            .collect();
        let expected = "ARRAY_COMPACT(ARRAY[12345678901])#2: no null elements in the array";
        assert_eq!(
            messages,
            if warns { vec![expected] } else { vec![] },
            "{fields}"
        );
    }
}

#[test]
fn ranking_reuses_a_computed_clock_key_and_its_sql_position() {
    let temp = tempfile::tempdir().unwrap();
    let key = "CASE WHEN ts <= NOW() THEN ts ELSE CAST(NULL AS TIMESTAMP) END";
    let table = "CREATE TABLE t(k INT, ts TIMESTAMP, d INT);";
    let cases = [
        (
            format!(
                "SELECT k, {key} AS measured, ROW_NUMBER() OVER (PARTITION BY k ORDER BY {key} DESC,d) AS n FROM t"
            ),
            false,
        ),
        (
            format!(
                "SELECT k, measured, ROW_NUMBER() OVER (PARTITION BY k ORDER BY {key} DESC,d) AS n FROM (SELECT k,d,ts,{key} AS measured FROM t) sub"
            ),
            true,
        ),
    ];
    for (i, (ranked, derived)) in cases.into_iter().enumerate() {
        let sql = format!("{table}\nCREATE VIEW v AS SELECT * FROM ({ranked}) q WHERE n=1;");
        let path = temp.path().join("rank.sql");
        fs::write(&path, &sql).unwrap();
        let artifacts = temp.path().join(i.to_string());
        let output = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-gen2")
            .arg(&artifacts)
            .arg(path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let diagnostics = read_json(&artifacts.join("diagnostics.json"));
        let [warning] = diagnostics.as_array().unwrap().as_slice() else {
            panic!("expected one clock warning: {diagnostics}");
        };
        let line = sql.lines().nth(1).unwrap();
        let offset = if derived {
            line.rfind("NOW()")
        } else {
            line.find("NOW()")
        }
        .unwrap();
        assert_eq!(warning["error_type"], "Inefficient pattern");
        assert_eq!(warning["start_column"], offset + 1);
        let report = read_json(&artifacts.join("dataflow.json"));
        let operations = report["mir"].as_object().unwrap();
        for name in ["topK", "join_index_balanced"] {
            assert_eq!(
                operations
                    .values()
                    .filter(|op| op["operation"] == name)
                    .count(),
                1
            );
        }
    }
}

#[test]
fn ranking_keeps_sort_columns_in_the_index_and_only_emits_requested_values() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("rank.sql");
    fs::write(
        &sql,
        "CREATE TABLE t(k INT NOT NULL, junk INT NOT NULL, score BIGINT NOT NULL, tag VARCHAR NOT NULL);
         CREATE VIEW v AS SELECT tag FROM (SELECT k, score, tag,
         ROW_NUMBER() OVER (PARTITION BY k ORDER BY score DESC) AS rn FROM t) WHERE rn <= 2;",
    )
    .unwrap();
    let artifacts = temp.path().join("artifacts");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&artifacts)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let circuit = read_json(&artifacts.join("circuit.json"));
    let ops = circuit["allOperators"].as_array().unwrap();
    let op = |kind: &str| ops.iter().find(|op| op["class"] == kind).unwrap();
    let index = &op("DBSPMapIndexOperator")["function"]["body"]["fields"];
    let columns = |row: &Value| {
        row["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|field| field["fieldNo"].as_u64().unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(columns(&index[0]), [0]);
    assert_eq!(columns(&index[1]), [2, 3]);
    let top = op("DBSPIndexedTopKOperator");
    assert_eq!(top["function"]["fieldNo"], 0);
    assert_eq!(top["equalityComparator"]["comparator"]["fieldNo"], 0);
    assert_eq!(columns(&top["outputProducer"]["body"]), [1]);
}

#[test]
fn scalar_projection_stream_ids_match_the_reference() {
    // Each ID comes from the map closure in the direct incremental Java circuit.
    let cases = [
        (
            "CREATE TABLE samples(k INT NOT NULL);
             CREATE VIEW projected AS SELECT k, DATE '1969-05-07' AS d, TIME '23:45:07.123' AS t,
             CAST(NULL AS DATE) AS nd, CAST(NULL AS TIME) AS nt FROM samples;",
            "ac3d0ac53b7a14eb47df350d0f4c269736025cfa0426a57b3015462f25798a73",
        ),
        (
            "CREATE TABLE t(a VARCHAR, b VARCHAR, i INT, j INT); CREATE VIEW v AS SELECT a || b AS value_str, -i AS minus_i, GREATEST(i,j) AS best FROM t;",
            "0102f7449a8773a82f7c2c6bbe53ddbc5484759dba8be44990d9f1a4e6b0e914",
        ),
        (
            "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT i, CAST(1.5 AS REAL) AS f, CAST(-1.25 AS DOUBLE) AS d FROM t;",
            "216ea76ac9b9fdf6e5736736d385695b7b9020e693f2fe6885d2bbd87a4e33dc",
        ),
        (
            "CREATE TABLE t(d DOUBLE); CREATE VIEW v AS SELECT d, CAST('NaN' AS DOUBLE) AS n, CAST('-Infinity' AS REAL) AS m FROM t;",
            "f0b35d92c04b668e12ad773643980dd97b45ff398414f81fbdbc145d66e91d2f",
        ),
        (
            "CREATE TABLE t(d DATE); CREATE VIEW v AS SELECT d + INTERVAL '12' MONTH AS x FROM t;",
            "f53225695e90d25baec1142caf0396221c611987949f1ab071901a7f93422ff0",
        ),
        (
            "CREATE TABLE t(i INT, d DATE); CREATE VIEW v AS SELECT d + INTERVAL '6' MONTH / i AS x FROM t;",
            "a61050016e04064d06a234394129658a3173f341de76589b6ced86aa1ba3a6e0",
        ),
        (
            "CREATE TABLE t(i INT, ts TIMESTAMP); CREATE VIEW v AS SELECT ts + INTERVAL '1' DAY / i AS x FROM t;",
            "666482c69282297254f5ffcd517a5ea3e4d8d4197bc89e32e309dba1a88e29ee",
        ),
        (
            "CREATE TABLE t(a INT, b INT NOT NULL); CREATE VIEW v AS SELECT a IS DISTINCT FROM b AS x FROM t;",
            "dcc920de6be0d4796e6c25e2d7b39b9dbc4aff756931f3d3bed35e62269dd522",
        ),
        (
            "CREATE TABLE t(a INT ARRAY); CREATE VIEW v AS SELECT CAST(a AS BIGINT ARRAY) AS x FROM t;",
            "b83889307439a5ac48ae62fc066049ef9fe6e64208a6226b7e02cbeefe265748",
        ),
        (
            "CREATE TABLE t(b BOOLEAN); CREATE VIEW v AS SELECT NOT b AS n FROM t;",
            "e53202266a266a809d1a2c3d352672f4012ef55e833c343a0421bedbf0dbe29d",
        ),
        (
            "CREATE FUNCTION f(n BIGINT) RETURNS TIMESTAMP(3) AS (TIMESTAMPADD(MILLISECOND,n,TIMESTAMP '1970-01-01 00:00:00')); CREATE TABLE t(i BIGINT); CREATE VIEW v AS SELECT f(i) AS ts FROM t;",
            "ccd7d0f96c4c915e758a9a85dccbe8fe02255e96d7a9fce67bfc132a4e0c78c7",
        ),
        (
            "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT i, CAST(0 AS DECIMAL(4,2)) AS z, -12.300 AS d, 1000.00 AS k, 0.0000001 AS e FROM t;",
            "a32cd57c084569097df9c4c67f60c0ac0720a0e81c2dab063beabcdfdcff258f",
        ),
        (
            "CREATE TABLE t(s VARCHAR, i BIGINT NOT NULL, v DECIMAL(7,3), d DATE);
             CREATE VIEW vv AS SELECT CAST(s AS INTEGER) AS c1, CAST(i AS VARCHAR(9)) AS c2,
             CAST(v AS DECIMAL(4,2)) AS c3, CAST(d AS VARCHAR) AS c4 FROM t;",
            "696ed57f0224ab352f1a6559768007f41e77fa2df49e2f088bacbabd8f40efcd",
        ),
        (
            "CREATE TABLE t(a INT, b INT, p BOOLEAN);
             CREATE VIEW vv AS SELECT ARRAY[a,b] AS items,
             CASE WHEN p THEN ARRAY[a] ELSE CAST(NULL AS INT ARRAY) END AS u,
             COALESCE(a,b) AS first_value_col FROM t;",
            "23f0bd154105ef4ae1b8571786c1671c527a3e17272d7088f04509b5098bce58",
        ),
        (
            "CREATE TABLE t(id BIGINT NOT NULL, vals BIGINT ARRAY, label VARCHAR);
             CREATE VIEW vv AS SELECT id, CASE WHEN CARDINALITY(vals)=0 THEN NULL ELSE vals END AS vals,
             COALESCE(label,'') AS label FROM t;",
            "a10e971f0f0af97dfc9dbd40d1bfeec1103c6d41d259ea6005315e167b3c35bf",
        ),
    ];
    for (query, expected) in cases {
        let temp = tempfile::tempdir().unwrap();
        let sql = temp.path().join("query.sql");
        fs::write(&sql, query).unwrap();
        let dir = temp.path().join("out");
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-gen2")
            .arg(&dir)
            .arg(sql)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let report = read_json(&dir.join("dataflow.json"));
        let map = report["mir"]
            .as_object()
            .unwrap()
            .values()
            .find(|op| op["operation"] == "map")
            .unwrap();
        assert_eq!(map["persistent_id"], expected, "{query}");
    }
}

#[test]
fn input_stream_ids_match_the_reference_storage_layouts() {
    // Direct Java --gen2 -i --alltables produces these Merkle roots.
    let cases = [
        (
            "CREATE TABLE t(k INT NOT NULL PRIMARY KEY)",
            "source_map",
            "214986c7ef7af40fb7ea76ab30c1f5d52c3358f622429e7a4b0a4648d5110dc3",
        ),
        (
            "CREATE TABLE t(j VARIANT)",
            "source_multiset",
            "d93caa6b69ea27463df1b46ab3d14d44f9c0892fe76faa44f998391262dd1de9",
        ),
        (
            "SET feldera_flat_variant = 'off'; CREATE TABLE t(j VARIANT)",
            "source_multiset",
            "6a0cece132c0efb4d36302eb2888d34b88224e412852ad690ce41fb4ce14a523",
        ),
        (
            "CREATE TABLE t(a VARCHAR DEFAULT 'ab')",
            "source_multiset",
            "ba0e7d5fd11676c4696491e2699bf335336802af0a48f184c6053f82b69a6269",
        ),
    ];
    for (ddl, operation, hash) in cases {
        let temp = tempfile::tempdir().unwrap();
        let sql = temp.path().join("tables.sql");
        fs::write(&sql, format!("{ddl}; CREATE VIEW v AS SELECT * FROM t;")).unwrap();
        let artifacts = temp.path().join("artifacts");
        let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-gen2")
            .arg(&artifacts)
            .arg(&sql)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let report = read_json(&artifacts.join("dataflow.json"));
        let table = report["mir"]
            .as_object()
            .unwrap()
            .values()
            .find(|op| op["table"] == "t")
            .unwrap();
        assert_eq!(table["operation"], operation, "{ddl}");
        assert_eq!(table["persistent_id"], hash, "{ddl}");
    }
}

#[test]
fn filter_and_nullable_join_key_ids_match_the_reference() {
    // Direct Java --gen2 -i --alltables --ignoreOrder. The modulo filter
    // inserts a located integer cast. The join filters out null keys before
    // unwrapping them, then combines the key predicate with the SQL filter.
    for (query, operation, id, origin) in [
        (
            "CREATE TABLE t(k BIGINT, value BIGINT, unused VARCHAR);\n\
             CREATE VIEW v AS SELECT value, k FROM t WHERE MOD(k, 123) = 0;",
            "flat_map",
            "04ac2905e096f1eb58e2275fd8aa508299d4c666c903c79eecfa3885db5a0a14",
            serde_json::json!({"final":2}),
        ),
        (
            "CREATE TABLE l(k BIGINT, v BIGINT, flag INT);\n\
             CREATE TABLE r(k BIGINT, v VARCHAR);\n\
             CREATE VIEW v AS SELECT l.v AS left_v, r.v AS right_v FROM l JOIN r ON l.k=r.k WHERE l.flag=10;",
            "join_balanced",
            "9a3a51ccfba66e5a293c0bd413ce72989db1527d848c0be2b0e976e4590222e2",
            serde_json::json!({"partial":4}),
        ),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let sql = temp.path().join("query.sql");
        fs::write(&sql, query).unwrap();
        let dir = temp.path().join("out");
        let output = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
            .arg("--emit-gen2").arg(&dir).arg(sql).output().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let dataflow = read_json(&dir.join("dataflow.json"));
        let op = dataflow["mir"].as_object().unwrap().values()
            .find(|op| op["operation"] == operation).unwrap();
        assert_eq!(op["persistent_id"], id);
        assert_eq!(op["calcite"], origin);
    }
}

#[test]
fn bounded_rank_streams_match_deployed_ids_and_profiler_positions() {
    let temp = tempfile::tempdir().unwrap();
    let sql = temp.path().join("rank.sql");
    fs::write(&sql, "CREATE TABLE t (k INT NOT NULL, val INT NOT NULL);\nCREATE VIEW v AS SELECT k,val,rn FROM (SELECT k,val,ROW_NUMBER() OVER (PARTITION BY k ORDER BY val DESC) AS rn FROM t) WHERE rn <= 2;").unwrap();
    let artifacts = temp.path().join("output");
    let result = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"))
        .arg("--emit-gen2")
        .arg(&artifacts)
        .arg(sql)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let graph = read_json(&artifacts.join("circuit.json"));
    let mir = read_json(&artifacts.join("dataflow.json"));
    // Direct Java --gen2 -i --alltables in circuit order, global then local.
    let expected = [
        (
            "dcbda8ed0fa610f7837fea1152354680bbd4331377f436b7e3d15817113b0952",
            "dcbda8ed0fa610f7837fea1152354680bbd4331377f436b7e3d15817113b0952",
        ),
        (
            "22427766cb07a4baa49d3be1faa1d4392680a71b8ad4770a468c05624ccc09bb",
            "a13ba9aeac797f1c5c6860a90bcf2f566af5bd72281df92d4ec70f6f4a0d46e7",
        ),
        (
            "472d7cc1fc0c3d3ce9957a6912f28d19c92b4697209a0357fcbc1685e4eb93e1",
            "6dabbceddafd4012632b59b2d40c2647f95e3f91b78232a16fa7fe378f0c1006",
        ),
        (
            "5376e350ac6369aee892da79f9a17278815f366a039c0912b4936e1f03edd1a2",
            "60db92b2782c6eb7760fb82483e5887545d1f2d0c8cfdd226aacb592f3c2fb21",
        ),
        (
            "c41cd870c1363367d466ccb745697672512e46b985a6d035a6603e5fa3fa8dd3",
            "41d2a9391b6241438d720428f63b898bf53fec45a753027baae160b02a9f0259",
        ),
        (
            "f11bcf8ec65979e96fa2b731905e9ce3c0652db849b907c7887295c8241eb2a6",
            "f5c6c28b29c29b608adcc0d89fba3c0383cdb04a5bf302c33e71a7817e3c169e",
        ),
        (
            "8d02155cd59637e1c3401e68b855657027157ade3844193964c667c3d0c0d694",
            "81f3885cb97c9b3af8c06e4faf6b79a8510ebca10384f8e9db33e31c2d29f3b5",
        ),
    ];
    let operators = graph["allOperators"].as_array().unwrap();
    assert_eq!(operators.len(), expected.len());
    for (i, (op, (global, local))) in operators.iter().zip(expected).enumerate() {
        let hashes: Vec<_> = op["annotations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|a| a["class"] == "OperatorHash")
            .map(|a| (a["global"].as_bool().unwrap(), a["hash"].as_str().unwrap()))
            .collect();
        assert_eq!(hashes, [(true, global), (false, local)]);
        assert_eq!(mir["mir"][format!("s{i}")]["persistent_id"], global);
    }
    assert_eq!(
        mir["mir"]["s1"]["positions"],
        serde_json::json!([{
            "start_line_number": 2, "start_column": 53, "end_line_number": 2, "end_column": 64
        }])
    );
}

#[test]
fn pipeline_compilers_report_streaming_state_at_its_sql_origin() {
    let temp = tempfile::tempdir().unwrap();
    let query = "CREATE TABLE events(k INT, v INT) WITH ('append_only'='true');
CREATE TABLE other(k INT, v INT);
CREATE LOCAL VIEW filtered AS SELECT k FROM events WHERE v > 1;
CREATE VIEW j AS SELECT f.k, COUNT(o.v) AS n FROM filtered f JOIN other o ON f.k=o.k GROUP BY f.k;";
    let sql = temp.path().join("input.sql");
    for (label, source) in [
        ("streaming", query.to_owned()),
        (
            "suppressed",
            format!("SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON;\n{query}"),
        ),
        ("batch", query.replace(" WITH ('append_only'='true')", "")),
    ] {
        fs::write(&sql, source).unwrap();
        for mode in ["--emit-gen2", "--emit-rust-workspace"] {
            let out = temp.path().join(format!("{label}-{mode}"));
            let mut command = Command::new(env!("CARGO_BIN_EXE_sql2dbsp"));
            command.arg(mode);
            if mode == "--emit-rust-workspace" {
                command.arg("pipeline").arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.."));
            }
            let result = command.arg(&out).arg(&sql).output().unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            let messages = read_json(&out.join("diagnostics.json"));
            let messages = messages.as_array().unwrap();
            if label == "streaming" {
                assert_eq!(messages.len(), 3);
                for (message, (start, end, text)) in messages.iter().zip([
                    (78, 84, "The state of a JOIN in the code implementing view 'j' may grow without bound"),
                    (0, 0, "Silence these warnings with SET FELDERA_IGNORE_WARNING_UNBOUNDED_STATE = ON\nSee https://docs.feldera.com/sql/streaming#unbounded-state-warnings"),
                    (30, 39, "The state of an aggregate in the code implementing view 'j' may grow without bound"),
                ]) {
                    assert_eq!(message["error_type"], "Unbounded state");
                    assert_eq!(message["start_line_number"], if start == 0 { 0 } else { 4 });
                    assert_eq!(message["start_column"], start);
                    assert_eq!(message["end_column"], end);
                    assert_eq!(message["message"], text);
                }
            } else {
                assert!(messages.is_empty(), "{messages:?}");
            }
        }
    }
}
