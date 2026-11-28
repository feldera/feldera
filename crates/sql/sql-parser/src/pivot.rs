//! PIVOT aggregates, input axes, and the static list of row constructors.
use super::{diagnostic, grammar, reserved, statements, values};
use sqlparser_064::{
    ast::{Expr, ExprWithAlias, PivotValueSource, TableFactor},
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::Token,
};

pub(super) fn parse(parser: &mut Parser, table: TableFactor) -> Result<TableFactor, ParserError> {
    parser.expect_token(&Token::LParen)?;
    let aggregate_functions = parser.parse_comma_separated(aggregate)?;
    parser.expect_keyword_is(Keyword::FOR)?;
    let axis = |p: &mut Parser| statements::identifier(p).map(Expr::Identifier);
    let value_column = if parser.consume_token(&Token::LParen) {
        if !reserved::starts_identifier(&parser.peek_token_ref().token) {
            return Err(diagnostic::located(
                "expected a pivot axis",
                parser.get_current_token().span,
            ));
        }
        let mut axes = vec![axis(parser)?];
        while parser.peek_token_ref().token == Token::Comma
            && reserved::starts_identifier(&parser.peek_nth_token_ref(1).token)
        {
            parser.next_token();
            axes.push(axis(parser)?);
        }
        parser.expect_token(&Token::RParen)?;
        axes
    } else {
        vec![axis(parser)?]
    };
    parser.expect_keyword_is(Keyword::IN)?;
    parser.expect_token(&Token::LParen)?;
    let mut rows = Vec::new();
    if grammar::starts_operand(parser, 0) {
        rows.push(row(parser)?);
        while parser.peek_token_ref().token == Token::Comma && grammar::starts_operand(parser, 1) {
            parser.next_token();
            rows.push(row(parser)?);
        }
    }
    parser.expect_token(&Token::RParen)?;
    parser.expect_token(&Token::RParen)?;
    Ok(TableFactor::Pivot {
        table: Box::new(table),
        aggregate_functions,
        value_column,
        value_source: PivotValueSource::List(rows),
        default_on_null: None,
        alias: parser.maybe_parse_table_alias()?,
    })
}

fn aggregate(parser: &mut Parser) -> Result<ExprWithAlias, ParserError> {
    let specific = parser
        .parse_keyword(Keyword::SPECIFIC)
        .then(|| parser.get_current_token().span);
    let name = if parser
        .peek_one_of_keywords(&[
            Keyword::GROUPING,
            Keyword::LEFT,
            Keyword::RIGHT,
            Keyword::SOME,
        ])
        .is_some()
    {
        parser.parse_identifier()?.into()
    } else {
        statements::compound_name(parser)?
    };
    let call = parser.parse_function(name)?;
    let expr = match specific {
        Some(start) => Expr::SpecificFunction {
            call: Box::new(call),
            span: start.union(&parser.get_current_token().span),
        },
        None => call,
    };
    let alias =
        if parser.peek_keyword(Keyword::FOR) || parser.peek_token_ref().token == Token::Comma {
            None
        } else {
            let _ = parser.parse_keyword(Keyword::AS);
            Some(statements::identifier(parser)?)
        };
    Ok(ExprWithAlias { expr, alias })
}

fn row(parser: &mut Parser) -> Result<ExprWithAlias, ParserError> {
    let start = parser.peek_token_ref().span;
    let parenthesized = parser.peek_token_ref().token == Token::LParen;
    let mut explicit = false;
    let fields = values::row(parser, &mut explicit)?.content;
    let expr = if explicit {
        let fields = fields
            .into_iter()
            .map(|expr| match expr {
                Expr::Named { expr, name } => ExprWithAlias {
                    expr: *expr,
                    alias: Some(name),
                },
                expr => ExprWithAlias { expr, alias: None },
            })
            .collect();
        Expr::RowConstructor {
            fields,
            span: start.union(&parser.get_current_token().span),
        }
    } else if parenthesized {
        Expr::Tuple(fields)
    } else {
        fields
            .into_iter()
            .next()
            .expect("a bare pivot value has one field")
    };
    let alias = if parser.parse_keyword(Keyword::AS) {
        if !reserved::starts_identifier(&parser.peek_token_ref().token) {
            return Err(diagnostic::located(
                "expected a pivot value alias",
                parser.get_current_token().span,
            ));
        }
        Some(statements::identifier(parser)?)
    } else if reserved::starts_identifier(&parser.peek_token_ref().token) {
        Some(statements::identifier(parser)?)
    } else {
        None
    };
    Ok(ExprWithAlias { expr, alias })
}
