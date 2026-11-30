use serde_json::Value;
use std::{fs, path::Path, process::Command};

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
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
