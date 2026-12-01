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
    let (c, _) = feldera_sql_codegen::prepare_handles_circuit(c, &mut next)?;
    let dir = tempfile::tempdir()?;
    let library = dir.path().join("program.lib");
    compile(c, next, &library)?;
    // SAFETY: compile completed successfully in our private directory on this host.
    Ok(Arc::new(unsafe { Program::load(&library) }?))
}

#[test]
fn machine_code_checks_sql_overflow_and_nulls() -> Result<()> {
    let p = build(QUERY)?;
    assert!(p
        .plan()
        .operators
        .iter()
        .all(|op| op.persistent_id.is_some()));
    let kernel = p
        .plan()
        .operators
        .iter()
        .find_map(|op| match op.operation {
            Operation::FilterMap(k) => Some(k),
            _ => None,
        })
        .unwrap();
    let input = |k, flag| Value::Row(vec![Value::Integer(k), Value::Null, flag]);
    assert_eq!(
        p.evaluate(kernel, &[input(41, Value::Bool(true))])?,
        Value::Row(vec![Value::Integer(42), Value::Null])
    );
    assert_eq!(
        p.evaluate(kernel, &[input(i64::MAX, Value::Null)])?,
        Value::Null
    );
    assert!(p
        .evaluate(kernel, &[input(i64::MAX, Value::Bool(true))])
        .is_err());
    Ok(())
}

#[test]
fn sql_function_bodies_share_values_within_their_parameter_scope() -> Result<()> {
    let program = build(
        "CREATE FUNCTION sample_values() RETURNS INTEGER ARRAY AS ARRAY[3, CAST(NULL AS INTEGER), 5];
         CREATE FUNCTION shared_value(x BIGINT, enabled BOOLEAN) RETURNS BIGINT AS
           CASE WHEN enabled THEN (x + 1) * (x + 1) ELSE 42 END;
         CREATE FUNCTION imported(x BIGINT) RETURNS BIGINT;
         CREATE TABLE t(k BIGINT); CREATE VIEW v AS SELECT k FROM t;",
    )?;
    assert!(program.plan().functions["imported"].kernel.is_none());
    assert_eq!(
        program.call("sample_values", &[])?,
        Value::Array(vec![Value::Integer(3), Value::Null, Value::Integer(5)])
    );
    assert!(program
        .plan()
        .primitives
        .iter()
        .any(|p| matches!(p, feldera_sql_native::Primitive::Defer { .. })));
    for (argument, enabled, expected) in [
        (Value::Integer(4), true, Value::Integer(25)),
        (Value::Null, true, Value::Null),
        (Value::Integer(i64::MAX), false, Value::Integer(42)),
    ] {
        assert_eq!(
            program.call("shared_value", &[argument, Value::Bool(enabled)])?,
            expected
        );
    }
    Ok(())
}

#[test]
fn shared_scalar_is_forced_only_on_the_taken_branch() -> Result<()> {
    let program = build(
        "CREATE TABLE t(k BIGINT, enabled BOOLEAN NOT NULL);
         CREATE VIEW v AS SELECT
           CASE WHEN enabled THEN k + 1 ELSE 0 END AS a,
           CASE WHEN enabled THEN (k + 1) * 2 ELSE 42 END AS b FROM t;",
    )?;
    assert!(program
        .plan()
        .primitives
        .iter()
        .any(|p| matches!(p, feldera_sql_native::Primitive::Defer { .. })));
    let map = program
        .plan()
        .operators
        .iter()
        .find_map(|op| match op.operation {
            Operation::Map(kernel) => Some(kernel),
            _ => None,
        })
        .expect("projection kernel");
    let row = |value, enabled| Value::Row(vec![value, Value::Bool(enabled)]);
    for (input, expected) in [
        (
            row(Value::Integer(i64::MAX), false),
            vec![Value::Integer(0), Value::Integer(42)],
        ),
        (
            row(Value::Integer(7), true),
            vec![Value::Integer(8), Value::Integer(16)],
        ),
        (row(Value::Null, true), vec![Value::Null, Value::Null]),
    ] {
        assert_eq!(program.evaluate(map, &[input])?, Value::Row(expected));
    }
    assert!(program
        .evaluate(map, &[row(Value::Integer(i64::MAX), true)])
        .is_err());
    Ok(())
}

#[test]
fn native_cast_errors_identify_the_failing_sql_expression() -> Result<()> {
    let program = build(
        "CREATE TABLE t(a VARCHAR NOT NULL, b VARCHAR NOT NULL);\n\
         CREATE VIEW v AS SELECT CAST(a AS INT) AS a, CAST(b AS INT) AS b FROM t;",
    )?;
    let kernel = program
        .plan()
        .operators
        .iter()
        .find_map(|op| match op.operation {
            Operation::Map(k) => Some(k),
            _ => None,
        })
        .unwrap();
    let row = |a: &str, b: &str| Value::Row(vec![Value::String(a.into()), Value::String(b.into())]);
    assert_eq!(
        program.evaluate(kernel, &[row(" 1 ", "-2")])?,
        Value::Row(vec![Value::Integer(1), Value::Integer(-2)])
    );
    let reason = feldera_sqllib::cast_to_i32_s("bad".into()).unwrap_err();
    for (input, column) in [(row("bad", "2"), 25), (row("1", "bad"), 46)] {
        let error = program.evaluate(kernel, &[input]).unwrap_err();
        assert_eq!(
            format!("{error:#}"),
            format!("line 2 column {column}: {reason}")
        );
    }
    Ok(())
}

#[cfg(feature = "dbsp-runtime")]
#[test]
fn named_native_join_and_aggregate_restore_after_recompilation() -> Result<()> {
    use dbsp::circuit::{CircuitConfig, CircuitStorageConfig, Mode, StorageConfig};
    use dbsp::typed_batch::IndexedZSetReader;
    use feldera_sql_native::engine;

    let source = "CREATE TABLE t(k INT, v INT);
                  CREATE TABLE groups_in(k INT);
                  CREATE VIEW totals AS SELECT t.k, SUM(t.v) AS total
                  FROM t JOIN groups_in g ON t.k = g.k GROUP BY t.k;";
    let storage = tempfile::tempdir()?;
    let config = |checkpoint| -> Result<_> {
        let storage = CircuitStorageConfig::for_config(
            StorageConfig {
                path: storage.path().to_string_lossy().into_owned(),
                cache: Default::default(),
            },
            Default::default(),
        )?
        .with_init_checkpoint(checkpoint);
        Ok(CircuitConfig::with_workers(1)
            .with_mode(Mode::Persistent)
            .with_storage(Some(storage)))
    };
    let compile_program = || -> Result<_> {
        let program = Engine::Classic.batch().bind_sql("restore".into(), source)?;
        let (circuit, mut next) = feldera_sql_lower::lower_to_circuit(
            &program,
            feldera_sql_lower::Input::Sql(None),
            "test",
            "test",
        )?
        .into_circuit();
        let catalog = feldera_sql_codegen::prepare_catalog_circuit(circuit, &mut next)?;
        let dir = tempfile::tempdir()?;
        let library = dir.path().join("totals.lib");
        compile(catalog.circuit, next, &library)?;
        // SAFETY: this test just compiled the library in its private directory.
        let program = unsafe { Program::load(&library) }?;
        assert!(program
            .plan()
            .operators
            .iter()
            .all(|op| op.persistent_id.is_some()));
        Ok(Arc::new(program))
    };
    let row = |n| Value::Row(vec![Value::Integer(1), Value::Integer(n)]);
    let (mut handle, ports) = engine::start(compile_program()?, config(None)?)?;
    ports.inputs["groups_in"].push(Value::Row(vec![Value::Integer(1)]), 1);
    ports.inputs["t"].push(row(3), 1);
    handle.transaction()?;
    let checkpoint = handle.checkpoint().run()?;
    handle.kill().unwrap();
    drop(ports);

    let (mut handle, ports) = engine::start(compile_program()?, config(Some(checkpoint.uuid))?)?;
    ports.inputs["t"].push(row(4), 1);
    handle.transaction()?;
    let updates = ports.outputs["totals"]
        .take_from_worker(0)
        .unwrap()
        .consolidate();
    assert_eq!(
        updates.iter().collect::<Vec<_>>(),
        [(row(3), (), -1), (row(7), (), 1)]
    );
    handle.kill().unwrap();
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

#[cfg(feature = "dbsp-runtime")]
#[test]
fn a_join_can_supply_the_index_for_the_next_join() -> Result<()> {
    use dbsp::typed_batch::IndexedZSetReader;
    let program = build(
        "CREATE TABLE a(k INT NOT NULL, av BIGINT NOT NULL);
         CREATE TABLE b(k INT NOT NULL, bv BIGINT NOT NULL);
         CREATE TABLE c(k INT NOT NULL, cv BIGINT NOT NULL);
         CREATE VIEW v AS SELECT a.k, av, bv, cv FROM a JOIN b ON a.k=b.k JOIN c ON a.k=c.k;",
    )?;
    let operators = &program.plan().operators;
    assert!(operators
        .iter()
        .any(|op| matches!(op.operation, Operation::BalancedJoin(_))
            && op
                .inputs
                .iter()
                .any(|&i| matches!(operators[i].operation, Operation::BalancedJoin(_)))));
    let (mut circuit, ports) = feldera_sql_native::engine::start(program, 2usize.into())?;
    let row = |value| Value::Row(vec![Value::Integer(1), Value::Integer(value)]);
    let expected = Value::Row([1, 2, 3, 5].map(Value::Integer).to_vec());
    let output = || {
        ports.outputs["v"]
            .concat()
            .consolidate()
            .iter()
            .map(|(value, (), weight)| (value, weight))
            .collect::<Vec<_>>()
    };
    ports.inputs["b"].push(row(3), 2);
    ports.inputs["a"].push(row(2), 1);
    circuit.transaction()?;
    assert!(output().is_empty());
    ports.inputs["c"].push(row(5), 1);
    circuit.transaction()?;
    assert_eq!(output(), [(expected.clone(), 2)]);
    ports.inputs["b"].push(row(3), -1);
    circuit.transaction()?;
    assert_eq!(output(), [(expected, -1)]);
    Ok(())
}

#[cfg(feature = "dbsp-runtime")]
#[test]
fn linear_sum_and_nullable_extrema_retract_independently() -> Result<()> {
    use dbsp::typed_batch::IndexedZSetReader;
    let program = build(
        "CREATE TABLE t(k INT NOT NULL, v BIGINT);
         CREATE VIEW v AS SELECT k, MIN(v) AS lo, MAX(v) AS hi, SUM(v) AS total,
         COUNT(*) AS n, COUNT(v) AS present FROM t GROUP BY k;",
    )?;
    assert!(program
        .plan()
        .operators
        .iter()
        .any(|op| matches!(op.operation, Operation::LinearAggregate { .. })));
    let (mut circuit, ports) = feldera_sql_native::engine::start(program, 2usize.into())?;
    let input = &ports.inputs["t"];
    let row = |v| Value::Row(vec![Value::Integer(1), v]);
    let expected = |lo, hi, total, n, present| {
        Value::Row(vec![
            Value::Integer(1),
            lo,
            hi,
            total,
            Value::Integer(n),
            Value::Integer(present),
        ])
    };
    let output = || {
        ports.outputs["v"]
            .concat()
            .consolidate()
            .iter()
            .map(|(v, (), w)| (v, w))
            .collect::<Vec<_>>()
    };
    let nulls = expected(Value::Null, Value::Null, Value::Null, 1, 0);
    let balanced = expected(
        Value::Integer(-3),
        Value::Integer(3),
        Value::Integer(0),
        3,
        2,
    );
    input.push(row(Value::Null), 1);
    circuit.transaction()?;
    assert_eq!(output(), [(nulls.clone(), 1)]);
    for v in [-3, 3] {
        input.push(row(Value::Integer(v)), 1);
    }
    circuit.transaction()?;
    let mut changes = vec![(balanced.clone(), 1), (nulls.clone(), -1)];
    changes.sort();
    assert_eq!(output(), changes);
    for v in [-3, 3] {
        input.push(row(Value::Integer(v)), -1);
    }
    circuit.transaction()?;
    let mut changes = vec![(balanced, -1), (nulls.clone(), 1)];
    changes.sort();
    assert_eq!(output(), changes);
    input.push(row(Value::Null), -1);
    circuit.transaction()?;
    assert_eq!(output(), [(nulls, -1)]);
    // The weighted contribution exceeds BIGINT before the final sum fits.
    input.push(row(Value::Integer(i64::MAX)), 2);
    input.push(row(Value::Integer(i64::MIN)), 1);
    circuit.transaction()?;
    assert_eq!(
        output(),
        [(
            expected(
                Value::Integer(i64::MIN),
                Value::Integer(i64::MAX),
                Value::Integer(i64::MAX - 1),
                3,
                3
            ),
            1
        )]
    );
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

#[cfg(feature = "dbsp-runtime")]
#[test]
fn bounded_row_number_promotes_the_next_row_on_retraction() -> Result<()> {
    use dbsp::typed_batch::IndexedZSetReader;
    let program = build(
        "CREATE TABLE t(val INT NOT NULL, k INT NOT NULL);
         CREATE VIEW v AS SELECT k, val, rn FROM
           (SELECT k, val, ROW_NUMBER() OVER (PARTITION BY k ORDER BY val DESC) AS rn FROM t)
           WHERE 2 >= rn;",
    )?;
    assert!(program
        .plan()
        .operators
        .iter()
        .any(|op| matches!(op.operation, Operation::TopKRowNumber { limit: 2, .. })));
    let (mut circuit, ports) = feldera_sql_native::engine::start(program, 1usize.into())?;
    let input = &ports.inputs["t"];
    let record = |fields: &[i64]| Value::Row(fields.iter().copied().map(Value::Integer).collect());
    let read = || {
        ports.outputs["v"]
            .take_from_worker(0)
            .unwrap()
            .consolidate()
            .iter()
            .map(|(row, (), weight)| (row, weight))
            .collect::<Vec<_>>()
    };
    for row in [[10, 1], [20, 1], [30, 1], [7, 2]] {
        input.push(record(&row), 1);
    }
    circuit.transaction()?;
    assert_eq!(
        read(),
        [
            (record(&[1, 20, 2]), 1),
            (record(&[1, 30, 1]), 1),
            (record(&[2, 7, 1]), 1)
        ]
    );
    input.push(record(&[30, 1]), -1);
    circuit.transaction()?;
    assert_eq!(
        read(),
        [
            (record(&[1, 10, 2]), 1),
            (record(&[1, 20, 1]), 1),
            (record(&[1, 20, 2]), -1),
            (record(&[1, 30, 1]), -1)
        ]
    );
    Ok(())
}

#[test]
fn a_rank_bound_applies_only_to_its_own_reader() -> Result<()> {
    let program = build(
        "CREATE TABLE t(k INT NOT NULL, x INT NOT NULL);
         CREATE LOCAL VIEW ranks AS SELECT k, ROW_NUMBER() OVER (ORDER BY x) AS rn FROM t;
         CREATE VIEW first_row AS SELECT k FROM ranks WHERE rn = 1;
         CREATE VIEW later_rows AS SELECT k FROM ranks WHERE rn > 1;",
    )?;
    assert!(program
        .plan()
        .operators
        .iter()
        .any(|op| matches!(op.operation, Operation::RowNumber { .. })));
    assert!(!program
        .plan()
        .operators
        .iter()
        .any(|op| matches!(op.operation, Operation::TopKRowNumber { .. })));
    Ok(())
}
