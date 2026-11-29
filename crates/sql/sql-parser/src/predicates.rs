//! Calcite uses two tokens of lookahead to distinguish postfix predicates
//! from the implicit name of the preceding SELECT item.

use sqlparser_064::{
    ast::{BinaryOperator, Expr, MultisetPredicate, UnaryOperator},
    dialect::{Dialect, Precedence},
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::{Token, TokenWithSpan},
};

fn is_a(token: &Token) -> bool {
    matches!(token, Token::Word(word) if word.quote_style.is_none() && word.value.eq_ignore_ascii_case("a"))
}

fn keyword(token: &TokenWithSpan) -> Keyword {
    match &token.token {
        Token::Word(word) => word.keyword,
        _ => Keyword::NoKeyword,
    }
}

/// These operator names can also be unquoted identifiers or projection aliases.
pub(super) fn period_operator(parser: &Parser) -> Option<(BinaryOperator, usize)> {
    let first = parser.peek_token_ref();
    let op = match keyword(first) {
        Keyword::CONTAINS => BinaryOperator::PeriodContains,
        Keyword::EQUALS => BinaryOperator::PeriodEquals,
        Keyword::OVERLAPS => BinaryOperator::Overlaps,
        Keyword::PRECEDES => BinaryOperator::Precedes,
        Keyword::SUCCEEDS => BinaryOperator::Succeeds,
        _ if matches!(&first.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("IMMEDIATELY")) =>
        {
            let op = match keyword(parser.peek_nth_token_ref(1)) {
                Keyword::PRECEDES => BinaryOperator::ImmediatelyPrecedes,
                Keyword::SUCCEEDS => BinaryOperator::ImmediatelySucceeds,
                _ => return None,
            };
            return Some((op, 2));
        }
        _ => return None,
    };
    Some((op, 1))
}

/// Calcite looks ahead three tokens from the operator. A two-word operator
/// needs only the start of an operand. A one-word operator can also see the
/// token after a prefix sign, opening parenthesis or typed-literal keyword.
pub(super) fn period_has_operand(parser: &Parser, width: usize) -> Result<bool, ParserError> {
    if let Some(error) = super::diagnostic::backslash(parser, width) {
        return Err(error);
    }
    let first = parser.peek_nth_token_ref(width);
    let missing_operand =
        || super::diagnostic::located("expected a period operand", parser.peek_token_ref().span);
    if !super::grammar::starts_value_expression(&first.token) {
        // Only a single word can name the preceding projection.
        return if width == 1 {
            Ok(false)
        } else {
            Err(missing_operand())
        };
    }
    if width == 2 {
        return Ok(true);
    }
    let next = parser.peek_nth_token_ref(width + 1);
    let starts_value = super::grammar::starts_value_expression(&next.token);
    let present = match &first.token {
        Token::LParen => {
            starts_value
                || matches!(
                    keyword(next),
                    Keyword::SELECT
                        | Keyword::FROM
                        | Keyword::TABLE
                        | Keyword::WITH
                        | Keyword::VALUES
                        | Keyword::VALUE
                )
        }
        Token::Plus | Token::Minus => starts_value,
        Token::Word(_) => match keyword(first) {
            Keyword::NOT | Keyword::UNIQUE | Keyword::EXISTS | Keyword::INTERVAL => starts_value,
            kw => super::temporal_types::starts_literal_or_call(kw, &next.token).unwrap_or(true),
        },
        _ => true,
    };
    if present {
        Ok(true)
    } else {
        Err(missing_operand())
    }
}

pub(super) fn exists_or_unique(parser: &mut Parser, keyword: Keyword) -> Result<Expr, ParserError> {
    let start = parser.next_token().span;
    // Both Calcite prefix operators include addition in their operand.
    let precedence = super::FelderaDialect.prec_value(Precedence::PlusMinus) - 1;
    let operand = parser.parse_subexpr(precedence)?;
    if keyword == Keyword::UNIQUE {
        return Ok(Expr::Unique {
            expr: Box::new(operand),
            span: start.union(&parser.get_current_token().span),
        });
    }
    Ok(match operand {
        Expr::Subquery(subquery) => Expr::Exists {
            subquery,
            negated: false,
        },
        expr => Expr::UnaryOp {
            op: UnaryOperator::Exists,
            expr: Box::new(expr),
        },
    })
}

pub(super) fn prefix_not(parser: &mut Parser) -> Result<Expr, ParserError> {
    if super::grammar::starts_value_expression(&parser.peek_nth_token_ref(1).token) {
        parser.advance_token();
        if parser.peek_keyword(Keyword::EXISTS) {
            let expr =
                parser.parse_subexpr(super::FelderaDialect.prec_value(Precedence::UnaryNot))?;
            return Ok(match expr {
                Expr::Exists {
                    subquery,
                    negated: false,
                } => Expr::Exists {
                    subquery,
                    negated: true,
                },
                expr => Expr::UnaryOp {
                    op: UnaryOperator::Not,
                    expr: Box::new(expr),
                },
            });
        }
        return parser.parse_not();
    }

    // JavaCC's projection and argument lookahead fails at NOT. In a
    // required expression, the parser consumes NOT and expects an operand.
    let previous = (0..=parser.get_current_index())
        .rev()
        .map(|index| parser.token_at(index))
        .find(|token| !matches!(token.token, Token::Whitespace(_)));
    if previous.is_some_and(|token| {
        matches!(token.token, Token::LParen | Token::Comma)
            || matches!(
                keyword(token),
                Keyword::SELECT | Keyword::ALL | Keyword::DISTINCT
            )
    }) {
        return Err(super::diagnostic::located(
            "expected an operand of NOT",
            parser.peek_token_ref().span,
        ));
    }
    parser.advance_token();
    parser.expected_ref("an operand of NOT", parser.peek_token_ref())
}

pub(super) fn ends_expression(parser: &Parser) -> bool {
    // Calcite's lookahead leaves incomplete operators to the enclosing grammar.
    match parser.peek_token_ref().token {
        Token::Arrow | Token::DoubleEq | Token::Pipe | Token::ExclamationMark => return true,
        Token::LBracket => return !super::collections::starts_subscript(parser),
        Token::Mul | Token::Plus | Token::Minus | Token::Div => return !super::grammar::starts_operand(parser, 1),
        Token::Eq | Token::Neq | Token::Gt | Token::GtEq | Token::Lt | Token::LtEq => {
            let quantified = keyword(parser.peek_nth_token_ref(1)) == Keyword::ANY
                && parser.peek_nth_token_ref(2).token == Token::LParen;
            return !quantified && !super::grammar::starts_operand(parser, 1);
        }
        _ => {}
    }
    let first = keyword(parser.peek_token_ref());
    let next = parser.peek_nth_token_ref(1);
    match first {
        Keyword::AND | Keyword::OR => !super::grammar::starts_operand(parser, 1),
        Keyword::BETWEEN => matches!(next.token, Token::EOF | Token::SemiColon | Token::RParen | Token::Comma),
        Keyword::AT | Keyword::REGEXP | Keyword::COLLATE | Keyword::OPERATOR => true,
        Keyword::NOT => keyword(next) == Keyword::REGEXP,
        Keyword::IS => {
            !matches!(
                keyword(next),
                Keyword::NOT
                    | Keyword::NULL
                    | Keyword::TRUE
                    | Keyword::FALSE
                    | Keyword::UNKNOWN
                    | Keyword::EMPTY
                    | Keyword::JSON
                    | Keyword::DISTINCT
            ) && !is_a(&next.token)
        }
        Keyword::LIKE | Keyword::ILIKE | Keyword::RLIKE => {
            matches!(
                next.token,
                Token::EOF | Token::SemiColon | Token::Comma | Token::RParen
            ) || matches!(keyword(next), Keyword::ANY | Keyword::FROM)
        }
        _ => false,
    }
}

/// Expression2 checks the query-only context before a pattern, range or
/// quantified comparison. IS DISTINCT FROM checks after reading its operator.
pub(super) fn query_only_error<'a>(parser: &'a Parser) -> Option<&'a TokenWithSpan> {
    let first = parser.peek_token_ref();
    let next = parser.peek_nth_token_ref(1);
    let predicate = match keyword(first) {
        Keyword::IS => {
            let offset = 1 + usize::from(keyword(next) == Keyword::NOT);
            if keyword(parser.peek_nth_token_ref(offset)) == Keyword::DISTINCT
                && keyword(parser.peek_nth_token_ref(offset + 1)) == Keyword::FROM
            {
                return Some(parser.peek_nth_token_ref(offset + 1));
            }
            !ends_expression(parser)
        }
        Keyword::NOT => matches!(
            keyword(next),
            Keyword::IN
                | Keyword::BETWEEN
                | Keyword::LIKE
                | Keyword::ILIKE
                | Keyword::RLIKE
                | Keyword::SIMILAR
        ),
        Keyword::IN => next.token == Token::LParen,
        Keyword::BETWEEN | Keyword::LIKE | Keyword::ILIKE | Keyword::RLIKE => {
            super::grammar::starts_value_expression(&next.token)
                || matches!(keyword(next), Keyword::SYMMETRIC | Keyword::ASYMMETRIC)
        }
        Keyword::SIMILAR => keyword(next) == Keyword::TO,
        _ => {
            matches!(
                first.token,
                Token::Eq | Token::Neq | Token::Gt | Token::GtEq | Token::Lt | Token::LtEq
            ) && matches!(keyword(next), Keyword::ANY | Keyword::SOME | Keyword::ALL)
        }
    };
    predicate.then(|| parser.get_current_token())
}

pub(super) fn after_is(
    parser: &mut Parser,
    expr: Expr,
    precedence: u8,
) -> Result<Expr, ParserError> {
    let start = parser.get_current_token().span;
    let first = parser.peek_token_ref().span;
    let negated = parser.parse_keyword(Keyword::NOT);
    let next = parser.peek_token_ref();
    let predicate = if is_a(&next.token) {
        let article = parser.next_token();
        if !parser.parse_keyword(Keyword::SET) {
            return Err(super::diagnostic::located(
                "expected A SET after IS",
                article.span,
            ));
        }
        MultisetPredicate::ASet
    } else if parser.parse_keyword(Keyword::EMPTY) {
        MultisetPredicate::Empty
    } else if parser.parse_keyword(Keyword::JSON) {
        return parser.parse_is_json_predicate(expr, negated, false);
    } else {
        if parser.peek_keyword(Keyword::DISTINCT)
            && keyword(parser.peek_nth_token_ref(1)) != Keyword::FROM
        {
            if !negated {
                return Err(super::diagnostic::located(
                    "expected IS DISTINCT FROM",
                    start,
                ));
            }
            parser.next_token();
            return parser.expected_ref("FROM after IS NOT DISTINCT", parser.peek_token_ref());
        }
        if !matches!(
            keyword(parser.peek_token_ref()),
            Keyword::DISTINCT | Keyword::NULL | Keyword::TRUE | Keyword::FALSE | Keyword::UNKNOWN
        ) {
            return Err(super::diagnostic::located(
                "expected a predicate after IS",
                first,
            ));
        }
        if negated {
            parser.prev_token();
        }
        return parser.parse_is_predicate(expr, precedence);
    };
    let span = start.union(&parser.get_current_token().span);
    Ok(Expr::IsMultiset {
        expr: Box::new(expr),
        predicate,
        negated,
        span,
    })
}
