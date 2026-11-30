use serde_json::Value;
use std::{fs, path::Path, process::Command};

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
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
    assert!(!compile().status.success());
    assert_eq!(
        fs::read_to_string(bundle.join("udf_bindings.rs")).unwrap(),
        bindings
    );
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
        CREATE TABLE r(k INT NOT NULL, b INT, extra_r INT);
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
