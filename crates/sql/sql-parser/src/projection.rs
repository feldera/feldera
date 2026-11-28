//! SELECT expressions, wildcard modifiers, and projection aliases.

use super::{diagnostic, grammar, reserved, statements};
use sqlparser_064::{
    ast::{
        ExcludeSelectItem, Expr, Ident, ReplaceSelectElement, ReplaceSelectItem, SelectItem,
        SelectItemQualifiedWildcardKind, WildcardAdditionalOptions,
    },
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::Token,
};

pub(super) fn parse(parser: &mut Parser) -> Result<SelectItem, ParserError> {
    let mut expr = parser.parse_wildcard_expr()?;
    // Parentheses do not change the qualified identifier that EXCLUDE or REPLACE expands.
    let mut inner = &expr;
    while let Expr::Nested(value) = inner {
        inner = value;
    }
    if matches!(inner, Expr::QualifiedWildcard(..)) {
        while let Expr::Nested(value) = expr {
            expr = *value;
        }
    }
    let mut options = WildcardAdditionalOptions::default();
    let open = parser.peek_nth_token_ref(1);
    if open.token == Token::LParen {
        let start = open.span;
        if parser
            .parse_one_of_keywords(&[Keyword::EXCLUDE, Keyword::EXCEPT])
            .is_some()
        {
            let columns = list(parser, statements::compound_name, |p| {
                reserved::starts_identifier(&p.peek_nth_token_ref(1).token)
            })?;
            options.opt_exclude = Some(ExcludeSelectItem::Multiple(columns));
        } else if parser.parse_keyword(Keyword::REPLACE) {
            options.opt_replace = Some(ReplaceSelectItem {
                items: list(parser, replacement, |p| grammar::starts_operand(p, 1))?,
            });
        }
        if (options.opt_exclude.is_some() || options.opt_replace.is_some())
            && !matches!(expr, Expr::Wildcard(_) | Expr::QualifiedWildcard(..))
        {
            return Err(diagnostic::located(
                "projection modifiers require a wildcard",
                start.union(&parser.get_current_token().span),
            ));
        }
    }

    let explicit = parser.parse_keyword(Keyword::AS);
    let measure = explicit && parser.parse_keyword(Keyword::MEASURE);
    let mut alias = alias(parser, explicit, measure)?;
    let measure_name = if measure { alias.take() } else { None };
    let item = match expr {
        Expr::Wildcard(star) => {
            options.wildcard_token = star;
            options.opt_alias = alias;
            SelectItem::Wildcard(options)
        }
        Expr::QualifiedWildcard(name, star) => {
            options.wildcard_token = star;
            options.opt_alias = alias;
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                options,
            )
        }
        expr => match alias {
            Some(alias) => SelectItem::ExprWithAlias { expr, alias },
            None => SelectItem::UnnamedExpr(expr),
        },
    };
    Ok(match measure_name {
        Some(alias) => SelectItem::Measure {
            item: Box::new(item),
            alias,
        },
        None => item,
    })
}

fn alias(parser: &mut Parser, explicit: bool, measure: bool) -> Result<Option<Ident>, ParserError> {
    let token = parser.peek_token_ref();
    match &token.token {
        Token::SingleQuotedString(text) => {
            let name = Ident::with_quote_and_span('\'', token.span, text.clone());
            parser.next_token();
            Ok(Some(name))
        }
        word if reserved::starts_identifier(word) => statements::identifier(parser).map(Some),
        _ if measure => parser.expected_ref("a measure name", token),
        _ if explicit => Err(diagnostic::located(
            "expected an alias after AS",
            parser.get_current_token().span,
        )),
        _ => Ok(None),
    }
}

fn list<T>(
    parser: &mut Parser,
    item: impl Fn(&mut Parser) -> Result<T, ParserError>,
    starts_next: impl Fn(&Parser) -> bool,
) -> Result<Vec<T>, ParserError> {
    parser.expect_token(&Token::LParen)?;
    let mut items = vec![item(parser)?];
    while parser.peek_token_ref().token == Token::Comma && starts_next(parser) {
        parser.next_token();
        items.push(item(parser)?);
    }
    parser.expect_token(&Token::RParen)?;
    Ok(items)
}

fn replacement(parser: &mut Parser) -> Result<Box<ReplaceSelectElement>, ParserError> {
    if !grammar::starts_value_expression(&parser.peek_token_ref().token) {
        return parser.expected_ref("a replacement expression", parser.peek_token_ref());
    }
    let expr = parser.parse_expr()?;
    parser.expect_keyword_is(Keyword::AS)?;
    Ok(Box::new(ReplaceSelectElement {
        expr,
        column_name: statements::compound_name(parser)?,
        as_keyword: true,
    }))
}
