use feldera_sql_parser::{emit_statements, parse};

#[test]
fn cycle_marks_belong_to_their_cte() {
    let sql = "WITH RECURSIVE x AS (SELECT 1) CYCLE a, b SET mark TO 1 + 1 DEFAULT 0 USING path, y AS (SELECT 2) CYCLE c SET m USING p SELECT * FROM x";
    assert_eq!(emit_statements(&parse(sql).unwrap()).unwrap(), [sql]);
    for clause in [
        "a.b SET m USING p",
        "a SET m TO 1 USING p",
        "a SET m TO (SELECT 1) DEFAULT 0 USING p",
    ] {
        assert!(
            parse(&format!(
                "WITH x AS (SELECT 1) CYCLE {clause} SELECT * FROM x"
            ))
            .is_err(),
            "{clause}"
        );
    }
}

#[test]
fn natural_joins_keep_their_explicit_conditions() {
    for join in [
        "NATURAL LEFT ASOF JOIN b MATCH_CONDITION (a.t >= b.t) ON a.k = b.k",
        "NATURAL CROSS JOIN b USING(k, v)",
        "NATURAL LEFT JOIN b ON a.k = b.k",
        "CROSS JOIN b USING(k)",
    ] {
        let sql = format!("SELECT * FROM a {join}");
        let emitted = emit_statements(&parse(&sql).unwrap()).unwrap();
        assert_eq!(emitted, [sql]);
        assert_eq!(
            emit_statements(&parse(&emitted[0]).unwrap()).unwrap(),
            emitted
        );
    }
    for join in [
        "JOIN b USING(b.x)",
        "NATURAL JOIN b USING(SELECT)",
        "CROSS JOIN b USING(k) AS c",
    ] {
        assert!(parse(&format!("SELECT * FROM a {join}")).is_err(), "{join}");
    }
}

#[test]
fn preserves_between_symmetry_and_grouping_set_deduplication() {
    for clause in [
        "WHERE x NOT BETWEEN SYMMETRIC 4 AND 2",
        "WHERE x BETWEEN ASYMMETRIC 4 AND 2",
        "GROUP BY DISTINCT CUBE (x), ROLLUP (x)",
    ] {
        let sql = format!("SELECT x FROM t {clause}");
        let rendered = emit_statements(&parse(&sql).unwrap()).unwrap();
        let expected = clause
            .split_whitespace()
            .find(|word| matches!(*word, "SYMMETRIC" | "ASYMMETRIC" | "DISTINCT"))
            .unwrap();
        assert!(rendered[0].contains(expected));
        assert_eq!(
            emit_statements(&parse(&rendered[0]).unwrap()).unwrap(),
            rendered
        );
    }
}

#[test]
fn pagination_preserves_clause_and_parameter_order() {
    for sql in [
        "SELECT 1 LIMIT 2, 7",
        "SELECT 1 LIMIT ?, ALL OFFSET 3",
        "SELECT 1 OFFSET ? ROWS LIMIT ?, ?",
        "SELECT 1 FETCH FIRST (? + 1) ROWS ONLY",
        "SELECT 1 LIMIT DECIMAL '01.0', DECIMAL '-2'",
        "SELECT 1 OFFSET 1 + 2 FETCH FIRST DECIMAL '３' ROWS ONLY",
    ] {
        let rendered = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(rendered, [sql]);
    }
    for sql in [
        "SELECT 1 LIMIT x, 1",
        "SELECT 1 LIMIT ALL, 3",
        "SELECT 1 LIMIT 3, -2",
        "SELECT 1 LIMIT 1, x + 3",
        "SELECT 1 LIMIT 1+2",
        "SELECT 1 LIMIT DECIMAL '1'",
        "SELECT 1 LIMIT ALL FETCH FIRST 1 ROW ONLY",
        "SELECT 1 FETCH FIRST ROW ONLY",
        "SELECT 1 FETCH 1 ROW ONLY",
        "SELECT 1 FETCH FIRST 1 ROWS",
        "SELECT 1 FETCH FIRST DECIMAL '1e' ROW ONLY",
        "SELECT 1 OFFSET (SELECT 1)",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn unicode_escape_applies_to_all_fragments_and_roundtrips_supplementary_characters() {
    for (source, expected) in [
        (r"SELECT U&'d!0061t!0061' UESCAPE '!'", "SELECT U&'data'"),
        (
            r"SELECT U&'!D83D!DC0D' UESCAPE '!'",
            r"SELECT U&'\D83D\DC0D'",
        ),
        (
            "SELECT U&'one'\n'!!two' UESCAPE '!'",
            "SELECT U&'one'\n'!two'",
        ),
        (r"SELECT U&'x\y' UESCAPE '!'", r"SELECT U&'x\\y'"),
        (r"SELECT U&'!D83D' UESCAPE '!'", r"SELECT U&'\D83D'"),
    ] {
        let formatted = emit_statements(&parse(source).unwrap()).unwrap();
        assert_eq!(formatted, [expected]);
        assert_eq!(
            emit_statements(&parse(expected).unwrap()).unwrap(),
            formatted
        );
    }
    assert!(parse("SELECT U&'x!' UESCAPE '!'").is_err());
}

#[test]
fn map_query_and_inline_foreign_key_preserve_their_syntax() {
    let sql = "CREATE TABLE bids (a INT FOREIGN KEY REFERENCES auctions(id));\nCREATE VIEW v AS SELECT MAP(SELECT a, a FROM bids)";
    let emitted = emit_statements(&parse(sql).unwrap()).unwrap();
    assert!(emitted[0].contains("FOREIGN KEY REFERENCES auctions (id)"));
    assert!(emitted[1].contains("MAP(SELECT a, a FROM bids)"));
    assert_eq!(
        emit_statements(&parse(&emitted.join(";")).unwrap()).unwrap(),
        emitted
    );
    for invalid in [
        "CREATE TABLE t(a INT FOREIGN KEY REFERENCES db.s(id))",
        "CREATE TABLE t(a INT FOREIGN KEY REFERENCES s(a, b))",
        "SELECT MAP(SELECT FROM)",
    ] {
        assert!(parse(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn retains_named_rows_grouped_unpivot_and_nested_grouping_sets() {
    for sql in [
        "SELECT ROW(x AS a, ROW(y AS b) AS c) FROM t",
        "SELECT ROW(t.* EXCLUDE (x)) FROM t",
        "SELECT t.* EXCEPT (t.a, t.b) FROM t",
        "SELECT * FROM t UNPIVOT INCLUDE NULLS ((m, n) FOR (x, y) IN ((a, b) AS ('x', 2), (c, d) AS ('y', 3)))",
        "SELECT COUNT(*) FROM t GROUP BY GROUPING SETS ((a, b), GROUPING SETS ((a), (b)))",
        "SELECT * FROM t EXCEPT (SELECT * FROM u)",
    ] {
        let emitted = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(emit_statements(&parse(&emitted[0]).unwrap()).unwrap(), emitted, "{sql}");
    }
    for sql in [
        "SELECT ROW()",
        "SELECT ROW(x alias) FROM t",
        "SELECT * FROM t UNPIVOT ((m,) FOR (x) IN ((a)))",
        "SELECT * FROM t UNPIVOT ((m) FOR () IN ((a)))",
        "SELECT * FROM t UNPIVOT ((m) FOR (x) IN (()))",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn table_aliases_and_system_time_snapshots_have_distinct_boundaries() {
    for sql in [
        "SELECT * FROM t FOR",
        "SELECT * FROM t SORT",
        "SELECT * FROM t FOR SYSTEM_TIME AS OF x AS old",
        "SELECT * FROM t CROSS JOIN UNNEST(t.a) WITH ORDINALITY u",
    ] {
        let formatted = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(
            emit_statements(&parse(&formatted[0]).unwrap()).unwrap(),
            formatted
        );
    }

    for (sql, token) in [
        ("SELECT * FROM (SELECT * FROM t FOR UPDATE) q", "UPDATE"),
        ("SELECT * FROM t AS u FOR UPDATE", "FOR"),
        ("SELECT * FROM t SORT BY x", "BY"),
        ("SELECT * FROM t u SORT BY x", "SORT"),
        ("SELECT * FROM t FOR SYSTEM_TIME AS foo", "foo"),
        ("SELECT * FROM t WITH ORDINALITY", "WITH"),
        ("SELECT * FROM t AS u WITH (NOLOCK)", "WITH"),
        ("SELECT * FROM t QUALIFY TRUE WINDOW w AS ()", "WINDOW"),
    ] {
        let error = feldera_sql_parser::syntax_diagnostic(sql).unwrap().unwrap();
        let span = error.span.unwrap();
        let start = usize::try_from(span.start.column - 1).unwrap();
        let end = usize::try_from(span.end.column - 1).unwrap();
        assert_eq!(&sql[start..end], token, "{sql}");
    }
}

#[test]
fn named_and_repeatable_samples_leave_query_suffixes_for_the_query() {
    for (original, formatted) in [
        (
            "SUBSTITUTE (_utf8'Bob''s' ' sample')",
            "SUBSTITUTE ('Bob''s sample')",
        ),
        (
            "SYSTEM (DECIMAL '2.50') REPEATABLE (-7)",
            "SYSTEM (DECIMAL '2.50') REPEATABLE (-7)",
        ),
        (
            "BERNOULLI (1E1) REPEATABLE (+3)",
            "BERNOULLI (1E1) REPEATABLE (3)",
        ),
    ] {
        let query = |sample| format!("SELECT * FROM t AS u TABLESAMPLE {sample} OFFSET 2 ROWS");
        assert_eq!(
            emit_statements(&parse(&query(original)).unwrap()).unwrap(),
            [query(formatted)]
        );
    }
    for (clause, offending) in [
        ("(10 ROWS)", "TABLESAMPLE"),
        ("SYSTEM (10) REPEATABLE (-2147483648)", "2147483648"),
        ("SYSTEM (1 + 2)", "+"),
        ("SUBSTITUTE ('a') REPEATABLE (1)", "REPEATABLE"),
        ("SUBSTITUTE (X'ab' 'cd')", "X'ab'"),
        ("SUBSTITUTE (X'')", "X''"),
    ] {
        let sql = format!("SELECT * FROM t TABLESAMPLE {clause}");
        let error = feldera_sql_parser::syntax_diagnostic(&sql)
            .unwrap()
            .unwrap();
        let span = error.span.unwrap();
        assert_eq!(
            span.start.column as usize,
            sql.find(offending).unwrap() + 1,
            "{sql}"
        );
    }
}

#[test]
fn projection_modifiers_preserve_compound_names_and_measure_aliases() {
    for (sql, expected) in [
        ("SELECT * exclude FROM t", "SELECT * AS exclude FROM t"),
        ("SELECT x replace FROM t", "SELECT x AS replace FROM t"),
        (
            "SELECT ((t.*)) EXCEPT (a, t.b) AS MEASURE m FROM t",
            "SELECT t.* EXCLUDE (a, t.b) AS MEASURE m FROM t",
        ),
        (
            "SELECT * REPLACE (x+1 AS t.x, y AS t.*) 'renamed' FROM t",
            "SELECT * REPLACE (x + 1 AS t.x, y AS t.*) AS 'renamed' FROM t",
        ),
        (
            "SELECT x AS MEASURE 'm' FROM t",
            "SELECT x AS MEASURE 'm' FROM t",
        ),
        (
            "SELECT * FROM a EXCEPT SELECT * FROM b",
            "SELECT * FROM a EXCEPT SELECT * FROM b",
        ),
    ] {
        let actual = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(actual, [expected], "{sql}");
        assert_eq!(emit_statements(&parse(expected).unwrap()).unwrap(), actual);
    }
    for sql in [
        "SELECT x EXCLUDE (a) FROM t",
        "SELECT * EXCLUDE a FROM t",
        "SELECT * EXCLUDE (a) REPLACE (1 AS b) FROM t",
        "SELECT * REPLACE (1 b) FROM t",
        "SELECT * REPLACE (1 AS b,) FROM t",
        "SELECT * AS MEASURE FROM t",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn pivot_distinguishes_row_fields_from_value_aliases() {
    for sql in [
        "SELECT * FROM t PIVOT(SPECIFIC s.f(x) AS n FOR (a, b) IN ())",
        "SELECT * FROM t PIVOT(sum(x) FOR a IN ((1 AS field_name) AS label, ROW(ROW(2)), ROW(*)))",
        "SELECT * FROM t PIVOT(sum(x) FOR a IN ((DEFAULT), ((SELECT 1) AS n)))",
    ] {
        let emitted = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(emitted, [sql]);
        assert_eq!(emit_statements(&parse(&emitted[0]).unwrap()).unwrap(), emitted);
    }
    for (sql, column) in [
        ("SELECT * FROM t PIVOT(sum(x) FOR y IN (ANY))", 40),
        ("SELECT * FROM t PIVOT(sum(x) FOR y IN (SELECT 1))", 40),
        ("SELECT * FROM t PIVOT(sum(x) FOR y IN () DEFAULT ON NULL (0))", 42),
        ("SELECT * FROM f /*+ h */ (1)", 26),
    ] {
        let diagnostic = feldera_sql_parser::syntax_diagnostic(sql).unwrap().unwrap();
        assert_eq!(diagnostic.span.unwrap().start.column, column, "{sql}");
    }
}

#[test]
fn relation_lookahead_locates_the_failed_production() {
    for (sql, column) in [
        ("SELECT * FROM a LEFT ASOF JOIN qualify", 17),
        ("SELECT * FROM a NATURAL LEFT ASOF JOIN qualify", 40),
        ("SELECT * FROM a JOIN ({sql})", 17),
        ("SELECT * FROM ({sql}) AS q", 15),
        ("SELECT * FROM (({sql})) AS q", 16),
        ("SELECT * FROM (t)", 16),
        ("SELECT * FROM qualify", 10),
        ("SELECT * FROM schema_name.*", 26),
        ("SELECT * FROM (SELECT GROUPING SETS ((x)) FROM t) AS q", 23),
    ] {
        let diagnostic = feldera_sql_parser::syntax_diagnostic(sql).unwrap().unwrap();
        assert_eq!(diagnostic.span.unwrap().start.column, column, "{sql}");
    }
    for sql in [
        "SELECT GROUPING(x) FROM t GROUP BY GROUPING SETS ((x), ())",
        "SELECT * FROM (TABLE t) AS q",
        "SELECT * FROM (a LEFT JOIN b ON a.k = b.k) AS q",
        "SELECT * FROM a ASOF JOIN \"QUALIFY\" MATCH_CONDITION (a.t >= \"QUALIFY\".t) ON TRUE",
    ] {
        let formatted = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(
            emit_statements(&parse(&formatted[0]).unwrap()).unwrap(),
            formatted
        );
    }
}
