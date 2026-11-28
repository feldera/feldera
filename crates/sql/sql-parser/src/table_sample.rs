//! Calcite table sampling. OFFSET following a sample belongs to the query.

use crate::{diagnostic::located, expression_policy::known_charset};
use sqlparser_064::{
    ast::{
        Expr, TableSample, TableSampleMethod, TableSampleModifier, TableSampleQuantity,
        TableSampleSeed, TableSampleSeedModifier, Value,
    },
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::Token,
};

pub(super) fn parse(
    parser: &mut Parser,
    modifier: TableSampleModifier,
) -> Result<Box<TableSample>, ParserError> {
    let start = parser.get_current_token().span;
    let method = match &parser.peek_token_ref().token {
        Token::Word(w) if w.keyword == Keyword::SYSTEM => TableSampleMethod::System,
        Token::Word(w) if w.keyword == Keyword::BERNOULLI => TableSampleMethod::Bernoulli,
        Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("SUBSTITUTE") => {
            TableSampleMethod::Substitute
        }
        _ => {
            return Err(located(
                "expected TABLESAMPLE SYSTEM, BERNOULLI or SUBSTITUTE",
                start,
            ));
        }
    };
    if modifier != TableSampleModifier::TableSample {
        return Err(located("expected TABLESAMPLE", start));
    }
    let method_span = parser.next_token().span;
    if !parser.consume_token(&Token::LParen) {
        return Err(located(
            "expected a parenthesized sample argument",
            method_span,
        ));
    }
    let value = match method {
        TableSampleMethod::Substitute => name(parser)?,
        _ => percentage(parser)?,
    };
    parser.expect_token(&Token::RParen)?;
    let seed =
        if method != TableSampleMethod::Substitute && parser.parse_keyword(Keyword::REPEATABLE) {
            Some(seed(parser)?)
        } else {
            None
        };
    Ok(Box::new(TableSample {
        modifier,
        name: Some(method),
        quantity: Some(TableSampleQuantity {
            parenthesized: true,
            value,
            unit: None,
        }),
        seed,
        bucket: None,
        offset: None,
    }))
}

fn percentage(parser: &mut Parser) -> Result<Expr, ParserError> {
    if parser.peek_keyword(Keyword::DECIMAL)
        && matches!(
            parser.peek_nth_token_ref(1).token,
            Token::SingleQuotedString(_)
        )
    {
        parser.parse_prefix()
    } else if matches!(parser.peek_token_ref().token, Token::Number(_, false)) {
        Ok(Expr::Value(parser.parse_value()?))
    } else {
        parser.expected_ref("an unsigned numeric literal", parser.peek_token_ref())
    }
}

fn name(parser: &mut Parser) -> Result<Expr, ParserError> {
    let first = parser.peek_token_ref().clone();
    if let Token::Word(prefix) = &first.token {
        let string = parser.peek_nth_token_ref(1);
        if prefix.quote_style.is_some()
            || !prefix.value.starts_with('_')
            || first.span.end != string.span.start
            || !matches!(string.token, Token::SingleQuotedString(_))
        {
            return parser.expected_ref("a sample name string", &first);
        }
        if !known_charset(&prefix.value) {
            return Err(located(
                "unknown character set in sample name",
                first.span.union(&string.span),
            ));
        }
        parser.next_token();
    }
    let token = parser.peek_token_ref();
    let mut text = match &token.token {
        Token::EscapedStringLiteral(_) | Token::IllFormedStringLiteral(_) => {
            return Ok(Expr::Value(parser.parse_value()?));
        }
        Token::SingleQuotedString(s)
        | Token::UnicodeStringLiteral(s)
        | Token::NationalStringLiteral(s) => s.clone(),
        _ => return parser.expected_ref("a sample name string", token),
    };
    parser.next_token();
    while let Token::SingleQuotedString(fragment) = &parser.peek_token_ref().token {
        text.push_str(fragment);
        parser.next_token();
    }
    let span = first.span.union(&parser.get_current_token().span);
    Ok(Expr::Value(Value::SingleQuotedString(text).with_span(span)))
}

fn seed(parser: &mut Parser) -> Result<TableSampleSeed, ParserError> {
    if !parser.consume_token(&Token::LParen) {
        return Err(located(
            "expected REPEATABLE (seed)",
            parser.get_current_token().span,
        ));
    }
    let first = parser.peek_token_ref().clone();
    let negative = parser.consume_token(&Token::Minus);
    if !negative {
        let _ = parser.consume_token(&Token::Plus);
    }
    let number = parser.peek_token_ref();
    let Token::Number(digits, false) = &number.token else {
        return parser.expected_ref("an integer seed", &first);
    };
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return parser.expected_ref("an integer seed", &first);
    }
    // Calcite parses the unsigned magnitude as a Java int before applying the sign.
    let magnitude: i32 = digits
        .parse()
        .map_err(|_| located("sample seed exceeds INTEGER range", number.span))?;
    let value = if negative { -magnitude } else { magnitude };
    let span = first.span.union(&number.span);
    parser.next_token();
    parser.expect_token(&Token::RParen)?;
    Ok(TableSampleSeed {
        modifier: TableSampleSeedModifier::Repeatable,
        value: Value::Number(value.to_string(), false).with_span(span),
    })
}
