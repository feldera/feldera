//! Relational syntax supplied through the small vendored parser hooks.

use sqlparser_064::{
    ast::{
        CycleClause, CycleMarkValues, FunctionArg, FunctionArgExpr, FunctionArgOperator, Join,
        JoinConstraint, JoinOperator,
    },
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::{Span, Token},
};
use std::ops::ControlFlow;

/// Calcite chooses a table production with two tokens of lookahead. Inside
/// JoinTable, the join type shares its four-token lookahead with the operand.
fn starts_relation(parser: &Parser, offset: usize, available: usize) -> bool {
    if available == 0 {
        return true;
    }
    let token = &parser.peek_nth_token_ref(offset).token;
    let next = &parser.peek_nth_token_ref(offset + 1).token;
    match token {
        Token::Word(word) if matches!(word.keyword, Keyword::TABLE | Keyword::UNNEST) => {
            available == 1 || *next == Token::LParen
        }
        Token::Word(word) if word.keyword == Keyword::LATERAL => {
            available == 1
                || *next == Token::LParen
                || super::reserved::starts_identifier(next)
                || matches!(next, Token::Word(w) if matches!(w.keyword, Keyword::TABLE | Keyword::UNNEST))
        }
        Token::LParen => {
            available == 1
                || matches!(next, Token::Word(w) if matches!(w.keyword,
                    Keyword::SELECT | Keyword::FROM | Keyword::TABLE | Keyword::WITH | Keyword::VALUES))
                || starts_relation(parser, offset + 1, available - 1)
        }
        _ => super::reserved::starts_identifier(token),
    }
}

pub(super) fn validate_start(parser: &Parser) -> Result<(), ParserError> {
    if starts_relation(parser, 0, 2) {
        return Ok(());
    }
    let previous = parser.get_current_token();
    let starts_from_clause =
        matches!(&previous.token, Token::Word(w) if w.keyword == Keyword::FROM);
    let token = if starts_from_clause && !starts_relation(parser, 0, 1) {
        previous
    } else {
        parser.peek_token_ref()
    };
    parser.expected_ref("a table reference or a parenthesized query or join", token)
}

fn join_operand_offset(parser: &Parser) -> Option<usize> {
    for offset in 0..4 {
        match &parser.peek_nth_token_ref(offset).token {
            Token::Word(w) if w.keyword == Keyword::JOIN => return Some(offset + 1),
            Token::Word(w)
                if matches!(
                    w.keyword,
                    Keyword::NATURAL
                        | Keyword::INNER
                        | Keyword::LEFT
                        | Keyword::RIGHT
                        | Keyword::FULL
                        | Keyword::CROSS
                        | Keyword::ASOF
                        | Keyword::OUTER
                ) => {}
            _ => break,
        }
    }
    None
}

pub(super) fn join(parser: &mut Parser) -> Option<Result<Join, ParserError>> {
    if join_operand_offset(parser)
        .is_some_and(|offset| !starts_relation(parser, offset, 4 - offset))
    {
        return Some(parser.expected_ref("a join with a table reference", parser.peek_token_ref()));
    }
    let first = parser.peek_token_ref().span;
    let natural = parser.parse_keyword(Keyword::NATURAL);
    if natural && parser.parse_keywords(&[Keyword::CROSS, Keyword::JOIN]) {
        return Some(parser.parse_table_factor().and_then(|relation| {
            Ok(Join {
                relation,
                global: false,
                join_operator: JoinOperator::CrossJoin(join_constraint(parser, true)?),
            })
        }));
    }
    // Only ASOF and LEFT ASOF introduce an ASOF join. A failed join-type
    // lookahead leaves the parser at the beginning of the join.
    let keyword = |n| match &parser.peek_nth_token_ref(n).token {
        Token::Word(w) => w.keyword,
        _ => Keyword::NoKeyword,
    };
    if (matches!(
        keyword(0),
        Keyword::RIGHT | Keyword::FULL | Keyword::INNER | Keyword::CROSS | Keyword::OUTER
    ) && keyword(1) == Keyword::ASOF)
        || (matches!(keyword(0), Keyword::LEFT | Keyword::RIGHT | Keyword::FULL)
            && keyword(1) == Keyword::OUTER
            && keyword(2) == Keyword::ASOF)
    {
        return Some(Err(super::diagnostic::located(
            "invalid ASOF join type",
            first,
        )));
    }
    let left = parser.parse_keywords(&[Keyword::LEFT, Keyword::ASOF]);
    if !left && !parser.parse_keyword(Keyword::ASOF) {
        if natural {
            parser.prev_token(); // ordinary NATURAL join uses the upstream join grammar
        }
        return None;
    }
    Some(asof(parser, natural, left))
}

fn asof(parser: &mut Parser, natural: bool, left: bool) -> Result<Join, ParserError> {
    parser.expect_keyword_is(Keyword::JOIN)?;
    let relation = parser.parse_table_factor()?;
    let match_condition = match_predicate(parser)?;
    let on = on_predicate(parser, match_condition.is_some())?;
    let Some(mut match_condition) = match_condition else {
        return Err(super::diagnostic::located(
            "ASOF JOIN missing MATCH_CONDITION",
            parser.get_current_token().span,
        ));
    };
    // The ASOF printer supplies parentheses around the whole match condition.
    while let sqlparser_064::ast::Expr::Nested(inner) = match_condition {
        match_condition = *inner;
    }
    let constraint = if natural {
        JoinConstraint::NaturalOn(on)
    } else {
        JoinConstraint::On(on)
    };
    let join_operator = if left {
        JoinOperator::LeftAsOf {
            match_condition,
            constraint,
        }
    } else {
        JoinOperator::AsOf {
            match_condition,
            constraint,
        }
    };
    Ok(Join {
        relation,
        global: false,
        join_operator,
    })
}

fn match_predicate(parser: &mut Parser) -> Result<Option<sqlparser_064::ast::Expr>, ParserError> {
    parser
        .parse_keyword(Keyword::MATCH_CONDITION)
        .then(|| parser.parse_expr())
        .transpose()
}

fn on_predicate(
    parser: &mut Parser,
    after_match: bool,
) -> Result<sqlparser_064::ast::Expr, ParserError> {
    parser.expect_keyword_is(Keyword::ON)?;
    if !after_match
        && (matches!(parser.peek_token_ref().token, Token::EOF | Token::SemiColon)
            || parser.peek_keyword(Keyword::WHERE))
    {
        return Err(super::diagnostic::located(
            "expected a join condition after ON",
            parser.get_current_token().span,
        ));
    }
    parser.parse_expr()
}

pub(super) fn join_constraint(
    parser: &mut Parser,
    natural: bool,
) -> Result<JoinConstraint, ParserError> {
    let match_condition = match_predicate(parser)?;
    if match_condition.is_some() || parser.peek_keyword(Keyword::ON) {
        let on = on_predicate(parser, match_condition.is_some())?;
        if match_condition.is_some() {
            return Err(super::diagnostic::located(
                "MATCH_CONDITION only allowed with ASOF JOIN",
                parser.get_current_token().span,
            ));
        }
        Ok(if natural {
            JoinConstraint::NaturalOn(on)
        } else {
            JoinConstraint::On(on)
        })
    } else if parser.parse_keyword(Keyword::USING) {
        let columns = parser
            .parse_parenthesized(|p| p.parse_comma_separated(crate::statements::identifier))?;
        let names = columns.into_iter().map(Into::into).collect();
        Ok(if natural {
            JoinConstraint::NaturalUsing(names)
        } else {
            JoinConstraint::Using(names)
        })
    } else if natural {
        Ok(JoinConstraint::Natural)
    } else {
        Ok(JoinConstraint::None)
    }
}

pub(super) fn cte_cycle(parser: &mut Parser) -> Result<Option<Box<CycleClause>>, ParserError> {
    use crate::statements::identifier;
    if !parser.parse_keyword(Keyword::CYCLE) {
        return Ok(None);
    }
    let columns = parser.parse_comma_separated(identifier)?;
    parser.expect_keyword_is(Keyword::SET)?;
    let mark = identifier(parser)?;
    let values = if parser.parse_keyword(Keyword::TO) {
        let marked = parser.parse_expr()?;
        super::reject::validate_non_query(&marked, Some(parser))?;
        parser.expect_keyword_is(Keyword::DEFAULT)?;
        let default = parser.parse_expr()?;
        super::reject::validate_non_query(&default, Some(parser))?;
        Some(CycleMarkValues { marked, default })
    } else {
        None
    };
    parser.expect_keyword_is(Keyword::USING)?;
    let path = identifier(parser)?;
    Ok(Some(Box::new(CycleClause {
        columns,
        mark,
        values,
        path,
    })))
}

pub(super) fn function_argument(parser: &mut Parser) -> Option<Result<FunctionArg, ParserError>> {
    if parser.get_current_token().token == Token::Comma
        && matches!(parser.peek_token_ref().token, Token::RParen | Token::EOF)
    {
        return Some(Err(super::diagnostic::located(
            "expected a function argument after comma",
            parser.get_current_token().span,
        )));
    }
    let named = matches!(parser.peek_token().token, Token::Word(_))
        && parser.peek_nth_token(1).token == Token::RArrow;
    match super::lambda::argument(parser, named) {
        Ok(None) => {}
        result => return result.transpose(),
    }
    let offset = if named { 2 } else { 0 };
    let first = parser.peek_nth_token_ref(offset);
    if matches!(first.token, Token::Plus | Token::Minus)
        && matches!(
            parser.peek_nth_token_ref(offset + 1).token,
            Token::Comma | Token::RParen
        )
    {
        return Some(Err(super::diagnostic::located(
            "expected an operand after the sign",
            first.span,
        )));
    }
    if !matches!(parser.peek_nth_token(offset).token, Token::Word(word)
        if matches!(word.keyword, Keyword::TABLE | Keyword::DEFAULT) && word.quote_style.is_none())
    {
        return None;
    }
    Some(table_or_default_argument(parser, named))
}

fn table_or_default_argument(parser: &mut Parser, named: bool) -> Result<FunctionArg, ParserError> {
    let argument_name = if named {
        let name = parser.parse_identifier()?;
        if let ControlFlow::Break(error) = super::reserved::identifier(&name) {
            return Err(error);
        }
        parser.expect_token(&Token::RArrow)?;
        Some(name)
    } else {
        None
    };
    let token = parser.next_token();
    let arg = if matches!(token.token, Token::Word(w) if w.keyword == Keyword::DEFAULT) {
        FunctionArgExpr::Expr(sqlparser_064::ast::Expr::DefaultValue(token.span))
    } else {
        if !crate::reserved::starts_identifier(&parser.peek_token_ref().token) {
            return Err(super::diagnostic::located(
                "expected a relation name after TABLE",
                token.span,
            ));
        }
        let name = super::statements::compound_name(parser)?;
        let span = Span::new(
            token.span.start,
            parser.token_at(parser.index() - 1).span.end,
        );
        FunctionArgExpr::Table { name, span }
    };
    Ok(match argument_name {
        Some(name) => FunctionArg::Named {
            name,
            arg,
            operator: FunctionArgOperator::RightArrow,
        },
        None => FunctionArg::Unnamed(arg),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser_064::ast::{Expr, FunctionArguments, SelectItem, SetExpr, Statement};

    #[test]
    fn left_asof_is_distinct_from_inner_and_keeps_both_conditions() {
        for (prefix, left) in [("LEFT ASOF", true), ("ASOF", false)] {
            let sql =
                format!("SELECT * FROM a {prefix} JOIN b MATCH_CONDITION a.t >= b.t ON a.x = b.x");
            let statements = Parser::parse_sql(&super::super::FelderaDialect, &sql).unwrap();
            let Statement::Query(query) = &statements[0] else {
                panic!("expected query")
            };
            let SetExpr::Select(select) = query.body.as_ref() else {
                panic!("expected select")
            };
            let operator = &select.from[0].joins[0].join_operator;
            assert_eq!(matches!(operator, JoinOperator::LeftAsOf { .. }), left);
            let (JoinOperator::AsOf {
                match_condition,
                constraint,
                ..
            }
            | JoinOperator::LeftAsOf {
                match_condition,
                constraint,
                ..
            }) = operator
            else {
                panic!("expected asof")
            };
            assert_eq!(match_condition.to_string(), "a.t >= b.t");
            assert!(
                matches!(constraint, JoinConstraint::On(expr) if expr.to_string() == "a.x = b.x")
            );
            assert!(super::super::parse(&sql).is_ok());
        }
    }

    #[test]
    fn join_condition_errors_preserve_the_offending_token() {
        for (clause, token) in [
            ("ASOF JOIN b ON t.k = b.key", "key"),
            ("LEFT ASOF JOIN b ON (TRUE)", ")"),
            ("JOIN b MATCH_CONDITION (t.ts > b.ts) ON TRUE", "TRUE"),
            (
                "NATURAL CROSS JOIN b MATCH_CONDITION TRUE ON a.x = b.last_key",
                "last_key",
            ),
            ("JOIN b MATCH_CONDITION (x >= ) ON TRUE", ">="),
            ("LEFT OUTER ASOF JOIN b", "LEFT"),
            ("RIGHT ASOF JOIN b", "RIGHT"),
            ("JOIN b ON", "ON"),
        ] {
            let sql = format!("SELECT * FROM t {clause}");
            let diagnostic = crate::syntax_diagnostic(&sql).unwrap().unwrap();
            let span = diagnostic.span.unwrap();
            assert_eq!(
                &sql[span.start.column as usize - 1..span.end.column as usize - 1],
                token,
                "{sql}"
            );
        }
    }

    #[test]
    fn table_arguments_are_relations_with_quoted_names_and_spans() {
        let statements = Parser::parse_sql(
            &super::super::FelderaDialect,
            "SELECT f(input => TABLE s.\"T\", TABLE t, 1)",
        )
        .unwrap();
        let Statement::Query(query) = &statements[0] else {
            panic!("expected query")
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected select")
        };
        let SelectItem::UnnamedExpr(Expr::Function(function)) = &select.projection[0] else {
            panic!("expected function")
        };
        let FunctionArguments::List(args) = &function.args else {
            panic!("expected arguments")
        };
        let FunctionArg::Named {
            name,
            arg: FunctionArgExpr::Table { name: table, span },
            ..
        } = &args.args[0]
        else {
            panic!("expected named TABLE argument")
        };
        assert_eq!(name.value, "input");
        assert_eq!(table.to_string(), "s.\"T\"");
        assert_eq!(span.start.column, 19);
        assert_eq!(span.end.column, 30);
        assert!(matches!(
            args.args[1],
            FunctionArg::Unnamed(FunctionArgExpr::Table { .. })
        ));
        assert!(matches!(
            args.args[2],
            FunctionArg::Unnamed(FunctionArgExpr::Expr(_))
        ));
    }

    #[test]
    fn invalid_asof_and_table_argument_forms_are_rejected() {
        for sql in [
            "SELECT * FROM a LEFT ASOF JOIN b ON TRUE",
            "SELECT * FROM a LEFT ASOF JOIN b MATCH_CONDITION TRUE",
            "SELECT * FROM a ASOF JOIN b MATCH_CONDITION TRUE USING(x)",
            "SELECT * FROM a LEFT OUTER ASOF JOIN b MATCH_CONDITION TRUE ON TRUE",
            "SELECT f(TABLE)",
            "SELECT f(TABLE (SELECT 1))",
            "SELECT f(TABLE qualify)",
            "SELECT f(TABLE t + 1)",
            "SELECT TABLE t",
            "SELECT f(qualify => TABLE t)",
        ] {
            assert!(!super::super::parse(sql).is_ok(), "{sql}");
        }
    }
}
