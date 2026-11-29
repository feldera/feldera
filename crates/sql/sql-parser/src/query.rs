//! Query and scalar contexts in Calcite’s ordered query-or-expression grammar.

use sqlparser_064::{
    ast::{DataType, Expr, Query, SetExpr},
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::{Span, Token},
};

/// SqlStmt first parses an ordered query or expression, then checks that its
/// result is a query. A pagination clause wraps even a scalar in a query.
pub(super) fn expression_statement(parser: &mut Parser) -> Result<Box<Query>, ParserError> {
    let first = parser.peek_token_ref().span;
    if matches!(parser.peek_token_ref().token, Token::Plus | Token::Minus)
        && !super::grammar::starts_value_expression(&parser.peek_nth_token_ref(1).token)
    {
        return Err(super::diagnostic::located(
            "expected an operand after the sign",
            first,
        ));
    }
    let row_start = parser
        .peek_keyword(Keyword::ROW)
        .then(|| parser.peek_nth_token_ref(1).span.start);
    let expr = parser.parse_expr()?;
    let start = match &expr {
        Expr::RowConstructor { .. } => row_start.unwrap_or(first.start),
        // The numeric literal production assigns the position of the quoted
        // coefficient to DECIMAL '...'.
        Expr::TypedString(literal) if matches!(literal.data_type, DataType::Decimal(_)) => {
            literal.value.span.start
        }
        _ => first.start,
    };
    let span = Span::new(start, parser.get_current_token().span.end);
    let quoted_array = match &expr {
        Expr::Array(array) => array.quoted_spans.as_deref().map(|s| s.braces),
        _ => None,
    };
    let invalid_statement = || {
        let message = "Invalid SQL statement: query or other statement expected";
        match quoted_array {
            Some(braces) => super::diagnostic::decoded(message, braces),
            None => super::diagnostic::located(message, span),
        }
    };
    let body = classify(expr);
    if matches!(body, SetExpr::Scalar(_)) {
        if parser
            .parse_set_operator(&parser.peek_token_ref().token)
            .is_some()
        {
            return parser.expected_ref(
                "a query as the left operand of a set operation",
                parser.get_current_token(),
            );
        }
        if parser.peek_keyword(Keyword::ORDER) {
            if matches!(&parser.peek_nth_token_ref(1).token, Token::Word(w) if w.keyword == Keyword::BY)
            {
                return Err(super::diagnostic::located(
                    "ORDER BY unexpected",
                    parser.peek_token_ref().span,
                ));
            }
            return Err(invalid_statement());
        }
    }
    let query = parser.parse_set_query(body, true)?;
    if matches!(query.body.as_ref(), SetExpr::Scalar(_))
        && query.limit_clause.is_none()
        && query.fetch.is_none()
    {
        return Err(invalid_statement());
    }
    Ok(query)
}

pub(super) fn with_body(
    parser: &mut Parser,
    scalar_allowed: bool,
) -> Option<Result<SetExpr, ParserError>> {
    if parser
        .peek_one_of_keywords(&[
            Keyword::SELECT,
            Keyword::VALUES,
            Keyword::TABLE,
            Keyword::FROM,
        ])
        .is_some()
    {
        return None;
    }
    if parser.peek_keyword(Keyword::WITH) {
        return Some(parser.expected_ref(
            "a query or expression after the WITH list",
            parser.peek_token_ref(),
        ));
    }
    if !scalar_allowed {
        let mut index = parser.index();
        loop {
            match &parser.token_at(index).token {
                Token::LParen | Token::Whitespace(_) => index += 1,
                Token::Word(w)
                    if matches!(
                        w.keyword,
                        Keyword::SELECT
                            | Keyword::WITH
                            | Keyword::VALUES
                            | Keyword::TABLE
                            | Keyword::FROM
                    ) =>
                {
                    return Some(parenthesized_query(parser));
                }
                _ => break,
            }
        }
        while parser.consume_token(&Token::LParen) {}
        let first = parser.peek_token_ref();
        if matches!(first.token, Token::Plus | Token::Minus) || parser.peek_keyword(Keyword::NOT) {
            return Some(parser.expected_ref("a query after WITH", first));
        }
        return Some(reject_scalar(parser));
    }
    Some(scalar_body(parser))
}

fn parenthesized_query(parser: &mut Parser) -> Result<SetExpr, ParserError> {
    let SetExpr::Query(query) = parser.parse_query_primary()? else {
        unreachable!("a parenthesized query primary")
    };
    let expr = parser.parse_compound_expr(Expr::Subquery(query), Vec::new())?;
    if let Some(token) = super::predicates::query_only_error(parser) {
        return parser.expected_ref("a query without a scalar predicate", token);
    }
    Ok(classify(expr))
}

// Calcite checks the query-only context after the first primary. A qualified
// name is one primary, while a subscript or field applied to a call follows it.
fn reject_scalar(parser: &mut Parser) -> Result<SetExpr, ParserError> {
    if super::reserved::starts_identifier(&parser.peek_token_ref().token)
        && parser.peek_nth_token_ref(1).token == Token::Period
    {
        let name = super::statements::compound_name(parser)?;
        if parser.peek_token_ref().token == Token::LParen {
            parser.parse_function(name)?;
        }
    } else {
        parser.parse_prefix()?;
    }
    parser.expected_ref("a query after WITH", parser.get_current_token())
}

/// Redundant parentheses around a subquery do not turn it into a scalar
/// operand for UNION. Preserve the grouping of ordinary scalar expressions.
fn classify(expr: Expr) -> SetExpr {
    match expr {
        Expr::Subquery(query) => SetExpr::Query(query),
        Expr::Nested(inner) => match classify(*inner) {
            SetExpr::Scalar(expr) => SetExpr::Scalar(Box::new(Expr::Nested(expr))),
            query => query,
        },
        other => SetExpr::Scalar(Box::new(other)),
    }
}

fn scalar_body(parser: &mut Parser) -> Result<SetExpr, ParserError> {
    let body = classify(parser.parse_expr()?);
    if matches!(body, SetExpr::Scalar(_))
        && parser
            .parse_set_operator(&parser.peek_token_ref().token)
            .is_some()
    {
        return parser.expected_ref(
            "a query as the left operand of a set operation",
            parser.get_current_token(),
        );
    }
    Ok(body)
}

/// Query-or-expression fields allow a parenthesized query to start a set
/// operation. An ordinary SELECT item leaves the operator to its outer query.
pub(super) fn set_operand(
    parser: &mut Parser,
    expr: Expr,
    include_suffix: bool,
) -> Result<Expr, ParserError> {
    if parser
        .parse_set_operator(&parser.peek_token_ref().token)
        .is_none()
    {
        return Ok(expr);
    }
    let left = classify(expr);
    if matches!(left, SetExpr::Scalar(_)) {
        return parser.expected_ref(
            "a query as the left operand of a set operation",
            parser.get_current_token(),
        );
    }
    parser
        .parse_set_query(left, include_suffix)
        .map(Expr::Subquery)
}
