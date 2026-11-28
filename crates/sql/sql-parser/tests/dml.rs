use feldera_sql_parser::{emit_statements, parse, syntax_diagnostic};

#[test]
fn dml_keeps_target_hints_extensions_and_aliases() {
    for sql in [
        "INSERT INTO t(a,b) (WITH q AS (SELECT 1) SELECT * FROM q)",
        "INSERT INTO s.t /*+ target */ EXTEND (x INT NOT NULL) (a,x) SELECT * FROM u",
        "INSERT INTO t (x, a.b INT) VALUES (1, 2)",
        "UPDATE t EXTEND (x INT ARRAY) AS z SET x = ARRAY[1], y = (SELECT 2)",
        "DELETE FROM t /*+ target */ RETURNING WHERE x = 1",
        "MERGE INTO t s USING u /*+ src */ AS v ON s.x=v.x WHEN MATCHED THEN UPDATE SET x=2 WHEN NOT MATCHED THEN INSERT(x) (VALUES(DEFAULT))",
    ] {
        let formatted = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(emit_statements(&parse(&formatted[0]).unwrap()).unwrap(), formatted, "{sql}");
        for hint in ["target", "src"] {
            if sql.contains(&format!("/*+ {hint} */")) {
                assert!(formatted[0].contains(&format!("/*+ {hint} */")), "{}", formatted[0]);
            }
        }
    }
}

#[test]
fn dml_rejects_unsupported_clauses_at_their_source_token() {
    let cases = [
        ("INSERT OR REPLACE INTO t VALUES(1)", "OR"),
        ("INSERT INTO t BY NAME SELECT 1", "BY"),
        ("INSERT INTO t (a INT, b) VALUES(1)", ")"),
        ("INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING", "ON"),
        ("UPDATE t SET x=1 FROM s", "FROM"),
        ("UPDATE t SET x=1 RETURNING x", "RETURNING"),
        ("DELETE t FROM t", "DELETE"),
        ("DELETE FROM t RETURNING x", "x"),
        ("DELETE FROM t USING s", "USING"),
        (
            "MERGE INTO t USING s ON TRUE WHEN MATCHED AND TRUE THEN UPDATE SET x=1",
            "AND",
        ),
        (
            "MERGE INTO t USING s ON TRUE WHEN MATCHED THEN DELETE",
            "DELETE",
        ),
        (
            "MERGE INTO t USING s ON TRUE WHEN NOT MATCHED THEN INSERT VALUES(1),(2)",
            ",",
        ),
        ("VALUES 1, DEFAULT", ","),
        ("VALUES ROW(1,)", ","),
        ("VALUES ROW 1", "ROW"),
    ];
    for (sql, token) in cases {
        let diagnostic = syntax_diagnostic(sql).unwrap().unwrap();
        let span = diagnostic.span.unwrap();
        let actual = &sql[(span.start.column as usize - 1)..(span.end.column as usize - 1)];
        assert_eq!(actual, token, "{sql}");
    }
}
