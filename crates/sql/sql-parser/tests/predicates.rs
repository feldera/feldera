use feldera_sql_parser::{emit_statements, parse};

#[test]
fn period_predicates_bind_at_comparison_precedence_and_can_name_columns() {
    use feldera_sql_parser::FelderaDialect;
    use sqlparser_064::{
        ast::{BinaryOperator, Expr},
        parser::Parser,
    };
    for operator in [
        BinaryOperator::PeriodContains,
        BinaryOperator::PeriodEquals,
        BinaryOperator::Overlaps,
        BinaryOperator::Precedes,
        BinaryOperator::Succeeds,
        BinaryOperator::ImmediatelyPrecedes,
        BinaryOperator::ImmediatelySucceeds,
    ] {
        let sql = format!("a + b {operator} c AND d");
        let mut parser = Parser::new(&FelderaDialect).try_with_sql(&sql).unwrap();
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            ..
        } = parser.parse_expr().unwrap()
        else {
            panic!("expected AND in {sql}");
        };
        assert!(
            matches!(*left, Expr::BinaryOp { ref op, left, .. } if *op == operator
            && matches!(*left, Expr::BinaryOp { op: BinaryOperator::Plus, .. }))
        );
    }
    let sql = "SELECT (DATE '2020-06-21', DATE '2020-06-22') CONTAINS TIME '12:00:00' AS res";
    let formatted = emit_statements(&parse(sql).unwrap()).unwrap();
    assert_eq!(
        emit_statements(&parse(&formatted[0]).unwrap()).unwrap(),
        formatted
    );
    assert_eq!(
        emit_statements(&parse("SELECT 1 contains FROM t").unwrap()).unwrap(),
        ["SELECT 1 AS contains FROM t"]
    );
    for sql in ["SELECT a CONTAINS +", "SELECT a IMMEDIATELY SUCCEEDS"] {
        let error = feldera_sql_parser::syntax_diagnostic(sql).unwrap().unwrap();
        assert_eq!(error.span.unwrap().start.column, 10, "{sql}");
    }
}

#[test]
fn exists_preserves_scalar_operands_and_negated_subqueries() {
    use feldera_sql_parser::FelderaDialect;
    use sqlparser_064::{
        ast::{BinaryOperator, Expr, UnaryOperator},
        parser::Parser,
    };
    let mut parser = Parser::new(&FelderaDialect)
        .try_with_sql("EXISTS 1 + 2")
        .unwrap();
    assert!(
        matches!(parser.parse_expr().unwrap(), Expr::UnaryOp { op: UnaryOperator::Exists, expr }
        if matches!(*expr, Expr::BinaryOp { op: BinaryOperator::Plus, .. }))
    );
    let mut parser = Parser::new(&FelderaDialect)
        .try_with_sql("NOT EXISTS (SELECT 1)")
        .unwrap();
    assert!(matches!(
        parser.parse_expr().unwrap(),
        Expr::Exists { negated: true, .. }
    ));
    assert!(parse("SELECT DATE E'x'").is_err());
}

#[test]
fn rlike_distinguishes_an_escape_operand_from_an_alias() {
    for (sql, expected) in [
        (
            "SELECT x NOT RLIKE p ESCAPE f(y) FROM t",
            "SELECT x NOT RLIKE p ESCAPE f(y) FROM t",
        ),
        (
            "SELECT x RLIKE p ESCAPE FROM t",
            "SELECT x RLIKE p AS ESCAPE FROM t",
        ),
    ] {
        assert_eq!(emit_statements(&parse(sql).unwrap()).unwrap(), [expected]);
    }
}

#[test]
fn unique_binds_addition_before_testing_the_result_for_null() {
    use feldera_sql_parser::FelderaDialect;
    use sqlparser_064::{
        ast::{BinaryOperator, Expr, Spanned},
        parser::Parser,
    };
    let sql = "UNIQUE x + y IS NULL";
    let mut parser = Parser::new(&FelderaDialect).try_with_sql(sql).unwrap();
    let Expr::IsNull(predicate) = parser.parse_expr().unwrap() else {
        panic!("expected IS NULL applied to UNIQUE");
    };
    assert_eq!(predicate.span().start.column, 1);
    assert_eq!(predicate.span().end.column, 13);
    assert!(matches!(*predicate, Expr::Unique { expr, .. }
        if matches!(*expr, Expr::BinaryOp { op: BinaryOperator::Plus, .. })));
    for sql in [
        "SELECT f(UNIQUE x)",
        "SELECT UNIQUE (SELECT x FROM t)",
        "SELECT UNIQUE t.* FROM t",
    ] {
        assert_eq!(emit_statements(&parse(sql).unwrap()).unwrap(), [sql]);
    }
    assert!(parse("SELECT UNIQUE FROM t").is_err());
}

#[test]
fn translate_distinguishes_positional_arguments_from_a_character_set() {
    for sql in [
        "SELECT TRANSLATE(a)",
        "SELECT TRANSLATE(a, b, c, d)",
        "SELECT TRANSLATE((SELECT x FROM t) USING \"UTF8\")",
        "SELECT TRANSLATE(t.* USING utf8) FROM t",
    ] {
        assert_eq!(emit_statements(&parse(sql).unwrap()).unwrap(), [sql]);
    }
    for args in [
        "",
        "* USING cs",
        "a USING t.cs",
        "a USING 'utf8'",
        "a USING cs, b",
        "a USING NULL",
        "DISTINCT a",
    ] {
        assert!(
            parse(&format!("SELECT TRANSLATE({args})")).is_err(),
            "{args}"
        );
    }
}

#[test]
fn convert_distinguishes_type_first_and_character_set_calls() {
    for sql in [
        "SELECT CONVERT(x, src, dst)",
        "SELECT CONVERT(x + 1 USING \"utf8\")",
        "SELECT CONVERT(DECIMAL(4,2), x, NULL)",
        "SELECT CONVERT(TIMESTAMP, (SELECT y FROM t), 1.2)",
        "SELECT CONVERT(TIME WITH TIME ZONE '12:34:56' USING y)",
    ] {
        let formatted = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(emit_statements(&parse(&formatted[0]).unwrap()).unwrap(), formatted);
    }
    for (sql, column) in [
        ("SELECT CONVERT(INT, x, 1)", 22),
        ("SELECT CONVERT(x, y.z)", 20),
        ("SELECT CONVERT(f(x), y)", 16),
        ("SELECT CONVERT(DECIMAL(4,2), x, y)", 31),
    ] {
        let error = feldera_sql_parser::syntax_diagnostic(sql).unwrap().unwrap();
        assert_eq!(error.span.unwrap().start.column, column, "{sql}");
    }
}

#[test]
fn interval_constructors_retain_compound_operands_and_validate_precision() {
    for sql in [
        "SELECT INTERVAL t.x DAY FROM t",
        "SELECT INTERVAL t.* DAY FROM t",
        "SELECT INTERVAL -(a + b) HOUR FROM t",
        "SELECT INTERVAL '23' DAY TO SECOND(2)",
    ] {
        let formatted = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(emit_statements(&parse(&formatted[0]).unwrap()).unwrap(), formatted);
    }
    for sql in [
        "SELECT INTERVAL a DAY TO HOUR FROM t",
        "SELECT INTERVAL (SELECT x FROM t) DAY",
        "SELECT INTERVAL 1 DAY(2147483648)",
        "SELECT INTERVAL '' SECOND(2, 1)",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn json_object_preserves_name_value_pairs_and_the_null_policy() {
    let sql = "SELECT JSON_OBJECT('k':x, y, z FORMAT JSON ENCODING UTF16, KEY f(a) VALUE (v + 1) ABSENT ON NULL)";
    let emitted = emit_statements(&parse(sql).unwrap()).unwrap();
    assert_eq!(emitted, ["SELECT JSON_OBJECT(KEY 'k' VALUE x, KEY y VALUE z FORMAT JSON ENCODING UTF16, KEY f(a) VALUE (v + 1) ABSENT ON NULL)"]);
    assert_eq!(
        emit_statements(&parse(&emitted[0]).unwrap()).unwrap(),
        emitted
    );
    for args in [
        "",
        "NULL ON NULL",
        "NULL:x",
        "k:f((SELECT x FROM t))",
        "(f(x)):t.*",
        "a:b, f(x):y",
    ] {
        assert!(
            parse(&format!("SELECT JSON_OBJECT({args})")).is_ok(),
            "{args}"
        );
    }
    for args in [
        "KEY k:x",
        "f(a):v",
        "k:(SELECT x FROM t)",
        "k:v,",
        "k:v WITH UNIQUE KEYS",
        "k:v FORMAT JSON ENCODING UTF9",
    ] {
        assert!(
            parse(&format!("SELECT JSON_OBJECT({args})")).is_err(),
            "{args}"
        );
    }
}

#[test]
fn slash_comments_preserve_the_next_line_and_leave_quoted_slashes_alone() {
    let input = "// First comment\nSELECT 'https://example/x'; // don't consume the next statement\nSELECT 6 / 3;";
    let sql = emit_statements(&parse(input).unwrap()).unwrap();
    assert_eq!(sql, ["SELECT 'https://example/x'", "SELECT 6 / 3"]);
}

#[test]
fn null_is_the_pattern_operand_of_rlike() {
    for sql in ["SELECT 'a' RLIKE NULL", "SELECT NULL NOT RLIKE NULL"] {
        assert_eq!(emit_statements(&parse(sql).unwrap()).unwrap(), [sql]);
    }
    assert!(parse("SELECT 'a' RLIKE NULL NULL").is_err());
}

#[test]
fn keeps_datetime_difference_qualifiers_through_nested_expressions() {
    use feldera_sql_parser::Statement;
    use sqlparser_064::ast::{DateTimeField, Expr, SelectItem, SetExpr, Statement as Ast};
    let sql = "SELECT ((a-b)) DAYS(4) TO SECOND(2) AS delta FROM t";
    let statements = parse(sql).unwrap();
    let [Statement::Upstream(node)] = statements.as_slice() else {
        panic!()
    };
    let Ast::Query(query) = node.as_ref() else {
        panic!()
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!()
    };
    let SelectItem::ExprWithAlias {
        expr: Expr::QualifiedDateTimeDifference { interval, span },
        ..
    } = &select.projection[0]
    else {
        panic!("qualifier lost")
    };
    assert_eq!(span.start.column, 8);
    assert_eq!(interval.leading_field, Some(DateTimeField::Day));
    assert_eq!(interval.leading_precision, Some(4));
    assert_eq!(interval.last_field, Some(DateTimeField::Second));
    assert_eq!(interval.fractional_seconds_precision, Some(2));
    let emitted = emit_statements(&statements).unwrap();
    assert_eq!(
        emit_statements(&parse(&emitted[0]).unwrap()).unwrap(),
        emitted
    );

    for expr in [
        "(a+b) MONTH",
        "(x) YEAR",
        "(a-b) DAY TO MONTH",
        "(a-b) MINUTE TO DAY",
        "(a-b) SECOND(2147483648)",
        "(a-b) YEAR(1,2)",
    ] {
        assert!(parse(&format!("SELECT {expr} FROM t")).is_err(), "{expr}");
    }
}

#[test]
fn multiset_predicates_preserve_the_operand_and_negation() {
    use sqlparser_064::ast::{Expr, MultisetPredicate, SelectItem, SetExpr, Statement};

    for (suffix, expected, negated) in [
        ("IS EMPTY", MultisetPredicate::Empty, false),
        ("IS NOT EMPTY", MultisetPredicate::Empty, true),
        ("IS A SET", MultisetPredicate::ASet, false),
        ("IS NOT A SET", MultisetPredicate::ASet, true),
    ] {
        let sql = format!("SELECT MULTISET[1, 2] {suffix} AND true");
        let statements = parse(&sql).unwrap();
        assert_eq!(emit_statements(&statements).unwrap(), [sql]);
        let feldera_sql_parser::Statement::Upstream(statement) = &statements[0] else {
            panic!("expected an ordinary SQL statement");
        };
        let Statement::Query(query) = statement.as_ref() else {
            panic!("expected a query")
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT")
        };
        let SelectItem::UnnamedExpr(Expr::BinaryOp { left, .. }) = &select.projection[0] else {
            panic!("expected a conjunction");
        };
        assert!(
            matches!(left.as_ref(), Expr::IsMultiset { expr, predicate, negated: n, .. }
            if *predicate == expected && *n == negated && matches!(expr.as_ref(), Expr::MultisetValue { .. }))
        );
    }
}

#[test]
fn implicit_aliases_end_the_predicate_in_select_lists() {
    use feldera_sql_parser::syntax_diagnostic;

    for (sql, expected) in [
        ("SELECT x REGEXP FROM t", "SELECT x AS REGEXP FROM t"),
        ("SELECT x IS FROM t", "SELECT x AS IS FROM t"),
        (
            "SELECT x IS JSON WITHOUT FROM t",
            "SELECT x IS JSON AS WITHOUT FROM t",
        ),
        (
            "SELECT (x IS NOT EMPTY AS field), ROW(DEFAULT) FROM t",
            "SELECT (x IS NOT EMPTY AS field), ROW(DEFAULT) FROM t",
        ),
    ] {
        assert_eq!(emit_statements(&parse(sql).unwrap()).unwrap(), [expected]);
    }
    for (sql, token) in [
        ("SELECT x AT TIME ZONE 'UTC' FROM t", "TIME"),
        ("SELECT x IS NOT NFC NORMALIZED", "NOT"),
        ("SELECT x IS NOT A bag", "A"),
        ("SELECT x NOT LIKE ANY (1, 2)", "ANY"),
        ("SELECT * FROM t WHERE x REGEXP y", "REGEXP"),
        (
            "SELECT * FROM t WHERE x IS JSON WITHOUT UNIQUE KEYS",
            "WITHOUT",
        ),
        ("SELECT (x AS SELECT)", "AS"),
    ] {
        let start = sql.find(token).unwrap();
        let span = syntax_diagnostic(sql).unwrap().unwrap().span.unwrap();
        assert_eq!(
            (span.start.column, span.end.column),
            (start as u64 + 1, (start + token.len()) as u64 + 1),
            "{sql}"
        );
    }
}

#[test]
fn lambdas_are_direct_call_arguments_with_untyped_parameters() {
    for sql in [
        "SELECT f(() -> 1)",
        "SELECT f(fn_arg => (x, y) -> g(x, z -> z + y))",
        "SELECT f(x -> 1 + (SELECT 2))",
    ] {
        let formatted = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(
            emit_statements(&parse(&formatted[0]).unwrap()).unwrap(),
            formatted
        );
    }
    for sql in [
        "SELECT x -> x",
        "SELECT f((x -> x))",
        "SELECT f(x INT -> x)",
        "SELECT f(x -> (SELECT 1))",
        "SELECT f(x ->> y)",
    ] {
        assert!(parse(sql).is_err(), "{sql}");
    }
}

#[test]
fn words_that_introduce_foreign_operators_can_be_names() {
    for (source, expected) in [
        ("SELECT x COLLATE FROM t", "SELECT x AS COLLATE FROM t"),
        ("SELECT x OPERATOR FROM t", "SELECT x AS OPERATOR FROM t"),
        (
            "SELECT sum(x) OVER (GROUPS) FROM t",
            "SELECT sum(x) OVER (GROUPS) FROM t",
        ),
    ] {
        assert_eq!(
            emit_statements(&parse(source).unwrap()).unwrap(),
            [expected]
        );
    }
}

#[test]
fn standalone_scalars_report_the_expression_span_and_pagination_makes_a_query() {
    use feldera_sql_parser::{Statement, syntax_diagnostic};
    use sqlparser_064::{
        ast::{SelectItem, SetExpr, Statement as SqlStatement},
        tokenizer::{Location, Span},
    };

    for (sql, line, start, end) in [
        ("'abc' LIKE 'abc' TRUE", 1, 1, 17),
        ("SELECT 1;\n x.y AS z", 2, 2, 5),
        ("(a) LIMIT ALL", 1, 1, 4),
        ("DECIMAL '1.2'", 1, 9, 14),
        ("f(x[, y])", 1, 4, 5),
        ("VALUES ([1,2])", 1, 8, 9),
        ("MERGE INTO {  target}", 1, 12, 16),
    ] {
        let error = syntax_diagnostic(sql).unwrap().unwrap();
        assert_eq!(
            error.span,
            Some(Span::new(
                Location::new(line, start),
                Location::new(line, end)
            )),
            "{sql}"
        );
    }
    for sql in [
        "a LIMIT 1",
        "a LIMIT ALL OFFSET 2",
        "(SELECT 1) UNION SELECT 2",
    ] {
        let formatted = emit_statements(&parse(sql).unwrap()).unwrap();
        assert_eq!(
            emit_statements(&parse(&formatted[0]).unwrap()).unwrap(),
            formatted
        );
    }
    let statements = parse("SELECT REAL 'reading'").unwrap();
    let [Statement::Upstream(node)] = statements.as_slice() else {
        panic!("expected a query")
    };
    let SqlStatement::Query(query) = node.as_ref() else {
        panic!("expected a query")
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected a select")
    };
    assert!(matches!(select.projection.as_slice(),
        [SelectItem::ExprWithAlias { expr: sqlparser_064::ast::Expr::Identifier(name), alias }]
            if name.value == "REAL" && alias.value == "reading"));
}

#[test]
fn subscript_operators_take_exactly_one_parenthesized_operand() {
    for op in ["OFFSET", "ORDINAL", "SAFE_OFFSET", "SAFE_ORDINAL"] {
        for index in [format!("{op}(n + 1)"), format!("\"{op}\"(1) + 1")] {
            assert!(
                feldera_sql_parser::parse(&format!("SELECT a[{index}] FROM t")).is_ok(),
                "{index}"
            );
        }
        for index in [
            op.to_owned(),
            format!("{op}()"),
            format!("{op}(1, 2)"),
            format!("{op}(1) + 1"),
        ] {
            assert!(
                feldera_sql_parser::parse(&format!("SELECT a[{index}] FROM t")).is_err(),
                "{index}"
            );
        }
    }
}
