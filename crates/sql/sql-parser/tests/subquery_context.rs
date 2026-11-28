use feldera_sql_parser::{emit_statements, parse};

#[test]
fn scalar_subqueries_follow_the_grammar_of_each_operand() {
    for (operand, allowed) in [
        ("(SELECT 1) + x", false),
        ("x + (SELECT 1)", true),
        ("COALESCE((SELECT 1), x)", true),
        ("EXISTS(SELECT 1)", false),
        ("f(EXISTS(SELECT 1))", true),
        ("(SELECT 1)::INT", false),
        ("CAST((SELECT 1) AS INT)", true),
        ("ROW(x, (SELECT 1))", false),
        ("ROW(x, f((SELECT 1)))", true),
        ("MAP[(SELECT 1), x]", false),
        ("MAP[x + (SELECT 1), x]", true),
        ("MULTISET[(SELECT 1)]", false),
        ("MULTISET[COALESCE((SELECT 1), x)]", true),
        ("MULTISET(SELECT /*+ h */ 1)", true),
        ("MULTISET(SELECT 1 UNION SELECT 2)", false),
        ("MULTISET((SELECT 1 UNION SELECT 2))", true),
        ("MULTISET()", false),
        ("MULTISET[]", false),
    ] {
        for sql in [
            format!("CREATE FUNCTION f(x INT) RETURNS INT AS {operand}"),
            format!("LATENESS t.x {operand}"),
            format!("CREATE TABLE t(x INT LATENESS {operand})"),
            format!("SELECT * FROM t FOR SYSTEM_TIME AS OF {operand}"),
        ] {
            let result = parse(&sql);
            assert_eq!(result.is_ok(), allowed, "{sql}: {result:?}");
            if let Ok(nodes) = result {
                let formatted = emit_statements(&nodes).unwrap();
                assert_eq!(formatted[0].contains("/*+ h */"), sql.contains("/*+ h */"));
                assert_eq!(
                    emit_statements(&parse(&formatted[0]).unwrap()).unwrap(),
                    formatted
                );
            }
        }
    }
}

#[test]
fn implicit_table_calls_keep_calcite_lookahead() {
    for (arg, allowed) in [
        ("CASE WHEN x THEN 1 END", false),
        ("1, CASE WHEN x THEN 1 END", true),
        ("CASE x WHEN 1 THEN 2 END", true),
        ("(CASE WHEN x THEN 1 END)", true),
        ("EXISTS(SELECT 1)", true),
        ("MULTISET(SELECT 1)", true),
    ] {
        assert_eq!(
            parse(&format!("SELECT * FROM f({arg})")).is_ok(),
            allowed,
            "{arg}"
        );
    }
}

#[test]
fn a_with_list_inherits_its_enclosing_query_context() {
    for (template, accepts_scalar) in [
        ("{}", true),
        ("SELECT ({})", true),
        ("VALUES ({})", true),
        ("SELECT * FROM ({}) AS q", true),
        ("SELECT f({})", true),
        ("SELECT x IN ({})", true),
        ("CREATE VIEW v AS {}", false),
        ("INSERT INTO t {}", false),
        ("EXPLAIN PLAN FOR {}", false),
        ("WITH c AS ({}) SELECT * FROM c", false),
        ("SELECT 1 UNION ({})", false),
    ] {
        for body in ["1 + 2", "(1, 2)", "f(x)", "x.y", "1 ORDER BY 1"] {
            let sql = template.replace("{}", &format!("WITH t AS (SELECT 1) {body}"));
            assert_eq!(parse(&sql).is_ok(), accepts_scalar, "{sql}");
        }
        for body in ["(TABLE t)", "((SELECT 1)) UNION SELECT 2", "FROM t"] {
            let sql = template.replace("{}", &format!("WITH t AS (SELECT 1) {body}"));
            let formatted = emit_statements(&parse(&sql).unwrap()).unwrap();
            assert_eq!(
                emit_statements(&parse(&formatted[0]).unwrap()).unwrap(),
                formatted,
                "{sql}"
            );
        }
    }
    for (sql, column) in [
        ("WITH x AS (SELECT 1) FROM y SELECT * FROM x", 29),
        (
            "WITH RECURSIVE x(n) AS (SELECT 1) SEARCH DEPTH FIRST BY n SET ord SELECT * FROM x",
            42,
        ),
        ("CREATE VIEW v AS WITH x AS (SELECT 1) f(a)", 42),
        (
            "CREATE VIEW v AS WITH x AS (SELECT 1) (SELECT 1) IN (2)",
            48,
        ),
    ] {
        let diagnostic = feldera_sql_parser::syntax_diagnostic(sql).unwrap().unwrap();
        assert_eq!(diagnostic.span.unwrap().start.column, column, "{sql}");
    }
}

#[test]
fn standalone_from_is_a_query_primary() {
    for sql in [
        "FROM a, b JOIN c ON b.k = c.k",
        "WITH x AS (FROM a) FROM x",
        "(FROM a) UNION SELECT 1",
        "SELECT ((FROM a) UNION SELECT 1)",
        "SELECT f((FROM a) UNION SELECT 1)",
        "VALUES ((FROM a) UNION SELECT 1)",
        "CREATE VIEW v AS FROM t",
    ] {
        let formatted = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(
            emit_statements(&parse(&formatted[0]).unwrap()).unwrap(),
            formatted,
            "{sql}"
        );
    }
    for sql in [
        "FROM t SELECT *",
        "FROM t WHERE x",
        "FROM t LIMIT 1",
        "FROM t ORDER BY x",
        "FROM t UNION SELECT 1",
        "SELECT 1 UNION FROM t",
        "FROM (t)",
        "WITH c AS (SELECT 1) WITH d AS (SELECT 2) FROM d",
        "WITH c AS (SELECT 1) 1 UNION SELECT 2",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}
