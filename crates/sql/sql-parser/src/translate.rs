//! Calcite's character-set conversions and type-first MSSQL conversion.

use sqlparser_064::{
    ast::{
        Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments,
        Ident,
    },
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::Token,
};

pub(super) fn parse(parser: &mut Parser) -> Result<Expr, ParserError> {
    let name = parser.parse_identifier()?;
    parser.expect_token(&Token::LParen)?;
    let first = parser.parse_expr()?;
    if parser.parse_keyword(Keyword::USING) {
        if !matches!(parser.peek_token_ref().token, Token::Word(_)) {
            return parser.expected("character set name", parser.peek_token());
        }
        let charset = super::statements::identifier(parser)?;
        parser.expect_token(&Token::RParen)?;
        return Ok(Expr::TranslateUsing {
            expr: Box::new(first),
            charset,
            span: name.span.union(&parser.get_current_token().span),
        });
    }

    let mut args = vec![first];
    while parser.consume_token(&Token::Comma) {
        args.push(parser.parse_expr()?);
    }
    parser.expect_token(&Token::RParen)?;
    Ok(positional(name, args))
}

fn positional(name: Ident, args: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: name.into(),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)))
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_distinct: vec![],
        within_group: vec![],
    })
}

pub(super) fn convert(parser: &mut Parser) -> Result<Expr, ParserError> {
    let name = parser.parse_identifier()?;
    parser.expect_token(&Token::LParen)?;
    if type_first(parser)? {
        return typed_conversion(parser);
    }
    let first = parser.parse_expr()?;
    if !super::reserved::starts_identifier(&parser.peek_nth_token_ref(1).token) {
        return parser.expected(
            "USING or comma followed by a character set name",
            parser.peek_token(),
        );
    }
    if parser.parse_keyword(Keyword::USING) {
        let charset = super::statements::identifier(parser)?;
        parser.expect_token(&Token::RParen)?;
        return Ok(Expr::Convert {
            is_try: false,
            expr: Box::new(first),
            data_type: None,
            charset: Some(charset.into()),
            target_before_value: false,
            styles: vec![],
        });
    }
    parser.expect_token(&Token::Comma)?;
    let mut args = vec![
        first,
        Expr::Identifier(super::statements::identifier(parser)?),
    ];
    if parser.peek_token_ref().token == Token::Comma
        && super::reserved::starts_identifier(&parser.peek_nth_token_ref(1).token)
    {
        parser.next_token();
        args.push(Expr::Identifier(super::statements::identifier(parser)?));
    }
    parser.expect_token(&Token::RParen)?;
    Ok(positional(name, args))
}

fn typed_conversion(parser: &mut Parser) -> Result<Expr, ParserError> {
    let data_type = parser.parse_data_type()?;
    parser.expect_token(&Token::Comma)?;
    let expr = Box::new(parser.parse_expr()?);
    let mut styles = Vec::new();
    if parser.peek_token_ref().token == Token::Comma
        && (matches!(parser.peek_nth_token_ref(1).token, Token::Number(..))
            || matches!(&parser.peek_nth_token_ref(1).token, Token::Word(word) if word.keyword == Keyword::NULL))
    {
        parser.next_token();
        styles.push(Expr::Value(parser.parse_value()?));
    }
    parser.expect_token(&Token::RParen)?;
    Ok(Expr::Convert {
        is_try: false,
        expr,
        data_type: Some(data_type),
        charset: None,
        target_before_value: true,
        styles,
    })
}

/// BuiltinFunctionCall uses two tokens to select the first operand. A bare
/// identifier followed by a comma starts the character-set conversion even
/// when the identifier is a non-reserved type name such as INT.
fn type_first(parser: &mut Parser) -> Result<bool, ParserError> {
    use Keyword::*;
    let [first, next] = parser.peek_tokens_ref();
    let keyword = |token: &Token| match token {
        Token::Word(word) => word.keyword,
        _ => NoKeyword,
    };
    let head = keyword(&first.token);
    let tail = keyword(&next.token);
    if head == DEFAULT || (head == CASE && tail == WHEN) {
        return parser.expected("a conversion expression or type", parser.peek_token());
    }
    let temporal = matches!(head, DATE | TIME | TIMESTAMP | DATETIME);
    if matches!(
        first.token,
        Token::LParen | Token::Plus | Token::Minus | Token::LBrace
    ) || matches!(head, INTERVAL | CASE | NOT | EXISTS | UNIQUE)
        || (temporal && (next.token == Token::LParen || tail == WITH))
        || matches!(&first.token, Token::Word(w) if super::grammar::dedicated_call(w) && next.token == Token::LParen)
    {
        return Ok(false);
    }
    if next.token == Token::LParen {
        if matches!(
            head,
            DECIMAL | DEC | NUMERIC | ANY | CHAR | CHARACTER | VARCHAR | BINARY | VARBINARY
        ) {
            return Ok(true);
        }
        return parser.expected("a conversion expression or type", parser.peek_token());
    }
    if temporal
        && tail == WITHOUT
        && !matches!(&parser.peek_nth_token_ref(2).token, Token::Word(w) if w.keyword == TIME)
    {
        return parser.expected("WITHOUT TIME ZONE", next.clone());
    }
    if super::type_policy::starts_type(&first.token)
        && (matches!(
            tail,
            ARRAY | MULTISET | UNSIGNED | VARYING | PRECISION | WITHOUT
        ) || (next.token == Token::Comma && !super::reserved::starts_identifier(&first.token)))
    {
        return Ok(true);
    }
    if (next.token == Token::Comma || tail == USING) && !(temporal || head == UUID) {
        return Ok(false);
    }
    if matches!(next.token, Token::SingleQuotedString(_))
        && (temporal
            || matches!(head, UUID | DECIMAL)
            || matches!(
                first.token,
                Token::SingleQuotedString(_) | Token::UnicodeStringLiteral(_)
            )
            || matches!(&first.token, Token::Word(w) if w.value.starts_with('_') && first.span.end == next.span.start))
    {
        return Ok(false);
    }
    parser.next_token();
    let continued = parser.get_next_precedence();
    parser.prev_token();
    if continued? > 0 {
        Ok(false)
    } else {
        parser.expected("a conversion expression or type", parser.peek_token())
    }
}
