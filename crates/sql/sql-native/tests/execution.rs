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

#[cfg(feature = "dbsp-runtime")]
#[test]
fn aggregate_updates_and_retracts_a_group() -> Result<()> {
    use dbsp::typed_batch::IndexedZSetReader;
    let p=build("CREATE TABLE t(k INT NOT NULL,v BIGINT);
        CREATE VIEW v AS SELECT k,MIN(v) AS low,MAX(v) AS high,ARRAY_AGG(v) AS items FROM t GROUP BY k;")?;
    let (mut circuit, ports) = feldera_sql_native::engine::start(p, 1usize.into())?;
    let input = &ports.inputs["t"];
    let output = &ports.outputs["v"];
    let row = |v| Value::Row(vec![Value::Integer(1), Value::Integer(v)]);
    let expected = |low, high, values: Vec<i64>| {
        Value::Row(vec![
            Value::Integer(1),
            Value::Integer(low),
            Value::Integer(high),
            Value::Array(values.into_iter().map(Value::Integer).collect()),
        ])
    };
    input.push(row(2), 2);
    input.push(row(5), 1);
    circuit.transaction()?;
    let before = expected(2, 5, vec![2, 2, 5]);
    let read = || {
        output
            .take_from_worker(0)
            .unwrap()
            .consolidate()
            .iter()
            .map(|(v, (), w)| (v, w))
            .collect::<Vec<_>>()
    };
    assert_eq!(read(), [(before.clone(), 1)]);
    input.push(row(2), -2);
    circuit.transaction()?;
    assert_eq!(read(), [(before, -1), (expected(5, 5, vec![5]), 1)]);
    Ok(())
}

#[test]
fn external_calls_propagate_nullable_results_and_errors() -> Result<()> {
    let p = build(
        "CREATE FUNCTION ext(x BIGINT) RETURNS BIGINT;
        CREATE FUNCTION successor(x BIGINT) RETURNS BIGINT AS x + CAST(1 AS BIGINT);
        CREATE TABLE t(x BIGINT); CREATE VIEW v AS SELECT ext(successor(x)) AS y FROM t;",
    )?;
    let mut p = Arc::try_unwrap(p).ok().unwrap();
    p.bind_external("ext", |args| match args {
        [Value::Integer(0)] => anyhow::bail!("out of domain"),
        [v] => Ok(v.clone()),
        _ => unreachable!(),
    })?;
    let kernel = p
        .plan()
        .operators
        .iter()
        .find_map(|op| match op.operation {
            Operation::Map(k) => Some(k),
            _ => None,
        })
        .unwrap();
    let row = |v| Value::Row(vec![v]);
    assert_eq!(
        p.evaluate(kernel, &[row(Value::Integer(1))])?,
        row(Value::Integer(2))
    );
    assert_eq!(p.evaluate(kernel, &[row(Value::Null)])?, row(Value::Null));
    assert!(p.evaluate(kernel, &[row(Value::Integer(-1))]).is_err());
    Ok(())
}

#[cfg(feature = "dbsp-runtime")]
#[test]
fn recursive_join_reaches_fixpoint_and_retracts_paths() -> Result<()> {
    use dbsp::typed_batch::IndexedZSetReader;
    let p = build(
        "CREATE TABLE edge(src INT, dst INT);
        DECLARE RECURSIVE VIEW paths(src INT, dst INT);
        CREATE VIEW paths AS SELECT src,dst FROM edge UNION
            SELECT p.src,e.dst FROM paths p JOIN edge e ON p.dst=e.src;",
    )?;
    let (mut circuit, ports) = feldera_sql_native::engine::start(p, 1usize.into())?;
    let pair = |a, b| Value::Row(vec![Value::Integer(a), Value::Integer(b)]);
    let read = || {
        ports.outputs["paths"]
            .take_from_worker(0)
            .unwrap()
            .consolidate()
            .iter()
            .map(|(v, (), w)| (v, w))
            .collect::<Vec<_>>()
    };
    ports.inputs["edge"].push(pair(1, 2), 1);
    ports.inputs["edge"].push(pair(2, 3), 1);
    circuit.transaction()?;
    assert_eq!(read(), [(pair(1, 2), 1), (pair(1, 3), 1), (pair(2, 3), 1)]);
    ports.inputs["edge"].push(pair(2, 3), -1);
    circuit.transaction()?;
    assert_eq!(read(), [(pair(1, 3), -1), (pair(2, 3), -1)]);
    Ok(())
}

#[test]
fn native_kernels_retain_decimal_precision_and_nullable_array_elements() -> Result<()> {
    let p=build("CREATE TABLE t (amount DECIMAL(38,2) NOT NULL, label VARCHAR NOT NULL, xs INT ARRAY NOT NULL);
        CREATE VIEW v AS SELECT amount - CAST(0.01 AS DECIMAL(38,2)) AS delta,
        CAST(label AS DECIMAL(4,2)) AS parsed, ARRAY_FILTER(xs, x -> x > 2) AS above FROM t;")?;
    let k = p
        .plan()
        .operators
        .iter()
        .find_map(|op| match op.operation {
            Operation::Map(k) => Some(k),
            _ => None,
        })
        .unwrap();
    let large = 10000000000000000000000000000000000001i128;
    let row = Value::Row(vec![
        Value::Decimal(large),
        Value::String("1.255".into()),
        Value::Array(vec![Value::Null, Value::Integer(1), Value::Integer(3)]),
    ]);
    assert_eq!(
        p.evaluate(k, &[row])?,
        Value::Row(vec![
            Value::Decimal(large - 1),
            Value::Decimal(126),
            Value::Array(vec![Value::Integer(3)])
        ])
    );
    Ok(())
}
