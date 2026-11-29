//! INTERVAL takes a string with a unit range, or an expression with one unit.

use super::datetime_difference::{precision, trailing_unit, unit};
use sqlparser_064::{
    ast::{DateTimeField, Expr, Interval, UnaryOperator},
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::Token,
};

pub(super) fn parse(parser: &mut Parser) -> Result<Expr, ParserError> {
    let keyword = parser.next_token().span;
    let sign = if parser.consume_token(&Token::Minus) {
        Some(UnaryOperator::Minus)
    } else {
        parser
            .consume_token(&Token::Plus)
            .then_some(UnaryOperator::Plus)
    };
    let [first, next] = parser.peek_tokens_ref();
    let string = matches!(first.token, Token::SingleQuotedString(_));
    let empty = matches!(&first.token, Token::SingleQuotedString(s) if s.is_empty());
    let identifier = super::reserved::starts_identifier(&first.token);
    let parenthesized = first.token == Token::LParen;
    if !string && !identifier && !parenthesized && !matches!(first.token, Token::Number(..)) {
        if sign.is_some() {
            return parser.expected("an interval value after the sign", first.clone());
        }
        return Err(super::diagnostic::located(
            "expected an interval value",
            keyword,
        ));
    }
    // JavaCC looks ahead two tokens before choosing the value production.
    if !(parenthesized && super::grammar::starts_operand(parser, 1)
        || identifier && next.token == Token::Period
        || unit(&next.token).is_some())
    {
        return parser.expected("an interval value followed by a unit", first.clone());
    }
    let value = if identifier {
        let mut parts = super::statements::compound_identifiers(parser)?;
        if parts.len() == 1 {
            Expr::Identifier(parts.pop().expect("one identifier"))
        } else {
            Expr::CompoundIdentifier(parts)
        }
    } else if parenthesized {
        Expr::Nested(Box::new(parser.parse_parenthesized(Parser::parse_expr)?))
    } else {
        Expr::Value(parser.parse_value()?)
    };
    let value = match sign {
        Some(op) => Expr::UnaryOp {
            op,
            expr: Box::new(value),
        },
        None => value,
    };
    let interval = qualified_value(parser, value, string)?;
    if empty {
        return Err(super::diagnostic::invalid_literal(
            "INTERVAL requires a nonempty literal",
            keyword.union(&parser.get_current_token().span),
        ));
    }
    Ok(Expr::Interval(interval))
}

fn follows_with_precision(parser: &Parser, delimiter: Token) -> bool {
    parser.peek_token_ref().token == delimiter
        && matches!(&parser.peek_nth_token_ref(1).token, Token::Number(n, _) if n.bytes().all(|b| b.is_ascii_digit()))
}

fn qualified_value(
    parser: &mut Parser,
    value: Expr,
    allow_range: bool,
) -> Result<Interval, ParserError> {
    use DateTimeField::Second;
    let token = parser.next_token();
    let Some(leading) = unit(&token.token) else {
        return parser.expected("an interval unit", token);
    };
    let mut leading_precision = None;
    let mut fractional_seconds_precision = None;
    if follows_with_precision(parser, Token::LParen) {
        parser.next_token();
        leading_precision = Some(precision(parser)?);
        if leading == Second && follows_with_precision(parser, Token::Comma) {
            parser.next_token();
            fractional_seconds_precision = Some(precision(parser)?);
        }
        parser.expect_token(&Token::RParen)?;
    }
    let last_field = if allow_range && parser.peek_keyword(Keyword::TO) {
        trailing_unit(&leading, &parser.peek_nth_token_ref(1).token)
    } else {
        None
    };
    if let Some(last) = &last_field {
        parser.next_token();
        parser.next_token();
        if *last == Second && follows_with_precision(parser, Token::LParen) {
            parser.next_token();
            fractional_seconds_precision = Some(precision(parser)?);
            parser.expect_token(&Token::RParen)?;
        }
    }
    Ok(Interval {
        value: Box::new(value),
        leading_field: Some(leading),
        leading_precision,
        fractional_seconds_precision,
        last_field,
    })
}
