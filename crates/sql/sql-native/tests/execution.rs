use anyhow::Result;
use feldera_sql_binder::Engine;
use feldera_sql_native::{compile, runtime::Program, Operation, Value};
use std::sync::Arc;

const QUERY: &str = "
    CREATE TABLE t (k BIGINT NOT NULL, v BIGINT, flag BOOLEAN);
    CREATE VIEW v AS SELECT DISTINCT k + CAST(1 AS BIGINT) AS n, v
    FROM t WHERE flag AND k > 0;
";

fn build(sql: &str) -> Result<Arc<Program>> {
    let p = Engine::Classic.batch().bind_sql("test".into(), sql)?;
    let (c, mut next) = feldera_sql_lower::lower_to_circuit(
        &p,
        feldera_sql_lower::Input::Sql(None),
        "test",
        "test",
    )?
    .into_circuit();
    let c = feldera_sql_opt::lower_for_rust_handles(c, &mut next)?;
    let dir = tempfile::tempdir()?;
    let library = dir.path().join("program.lib");
    compile(c, next, &library)?;
    // SAFETY: compile completed successfully in our private directory on this host.
    Ok(Arc::new(unsafe { Program::load(&library) }?))
}

#[test]
fn machine_code_checks_sql_overflow_and_nulls() -> Result<()> {
    let p = build(QUERY)?;
    let kernel = p
        .plan()
        .operators
        .iter()
        .find_map(|op| match op.operation {
            Operation::Map(k) => Some(k),
            _ => None,
        })
        .unwrap();
    let input = |k| Value::Row(vec![Value::Integer(k), Value::Null, Value::Bool(true)]);
    assert_eq!(
        p.evaluate(kernel, &[input(41)])?,
        Value::Row(vec![Value::Integer(42), Value::Null])
    );
    assert!(p.evaluate(kernel, &[input(i64::MAX)]).is_err());
    Ok(())
}

#[cfg(feature = "dbsp-runtime")]
#[test]
fn distinct_maintains_weights_across_native_transactions() -> Result<()> {
    use dbsp::typed_batch::IndexedZSetReader;
    let (mut circuit, ports) = feldera_sql_native::engine::start(build(QUERY)?, 1usize.into())?;
    let table = &ports.inputs["t"];
    let view = &ports.outputs["v"];
    let row = Value::Row(vec![Value::Integer(4), Value::Null, Value::Bool(true)]);
    let result = Value::Row(vec![Value::Integer(5), Value::Null]);
    let read = || {
        view.take_from_worker(0)
            .unwrap()
            .consolidate()
            .iter()
            .map(|(v, (), w)| (v, w))
            .collect::<Vec<_>>()
    };
    table.push(row.clone(), 2);
    table.push(
        Value::Row(vec![Value::Integer(7), Value::Integer(10), Value::Null]),
        1,
    );
    circuit.transaction()?;
    assert_eq!(read(), [(result.clone(), 1)]);
    table.push(row.clone(), -1);
    circuit.transaction()?;
    assert!(read().is_empty());
    table.push(row, -1);
    circuit.transaction()?;
    assert_eq!(read(), [(result, -1)]);
    Ok(())
}
