//! Calcite admits lambda expressions as direct routine arguments.

use sqlparser_064::{
    ast::{
        Expr, FunctionArg, FunctionArgExpr, FunctionArgOperator, LambdaFunction,
        LambdaFunctionParameter, LambdaSyntax, OneOrManyWithParens,
    },
    parser::{Parser, ParserError},
    tokenizer::Token,
};

pub(super) fn argument(
    parser: &mut Parser,
    named: bool,
) -> Result<Option<FunctionArg>, ParserError> {
    let offset = if named { 2 } else { 0 };
    if parser.peek_nth_token_ref(offset).token != Token::LParen
        && parser.peek_nth_token_ref(offset + 1).token != Token::Arrow
    {
        return Ok(None);
    }

    let signature = parser.maybe_parse(|p| {
        let name = if named {
            let name = super::statements::identifier(p)?;
            p.expect_token(&Token::RArrow)?;
            Some(name)
        } else {
            None
        };
        let params = if p.consume_token(&Token::LParen) {
            let mut params = Vec::new();
            if !p.consume_token(&Token::RParen) {
                params = p.parse_comma_separated(parameter)?;
                p.expect_token(&Token::RParen)?;
            }
            OneOrManyWithParens::Many(params)
        } else {
            OneOrManyWithParens::One(parameter(p)?)
        };
        p.expect_token(&Token::Arrow)?;
        Ok((name, params))
    })?;
    let Some((name, params)) = signature else {
        return Ok(None);
    };
    let body = parser.parse_expr()?;
    super::reject::validate_non_query(&body, Some(parser))?;
    let arg = FunctionArgExpr::Expr(Expr::Lambda(LambdaFunction {
        params,
        body: Box::new(body),
        syntax: LambdaSyntax::Arrow,
    }));
    Ok(Some(match name {
        Some(name) => FunctionArg::Named {
            name,
            arg,
            operator: FunctionArgOperator::RightArrow,
        },
        None => FunctionArg::Unnamed(arg),
    }))
}

fn parameter(parser: &mut Parser) -> Result<LambdaFunctionParameter, ParserError> {
    Ok(LambdaFunctionParameter {
        name: super::statements::identifier(parser)?,
        data_type: None,
    })
}
