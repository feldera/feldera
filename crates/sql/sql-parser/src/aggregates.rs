//! Function operands, set-semantics tables, and the dedicated aggregate grammars.

use sqlparser_064::{
    ast::{
        Expr, FunctionArg, FunctionArgExpr, FunctionArgOperator, FunctionArgumentClause,
        FunctionArgumentList, ObjectNamePart, UnaryOperator,
    },
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::Token,
};

pub(super) fn arguments(
    parser: &mut Parser,
    name: &[ObjectNamePart],
) -> Result<FunctionArgumentList, ParserError> {
    let builtin = match name {
        [ObjectNamePart::Identifier(name)] if name.quote_style.is_none() => name,
        _ => return ordinary(parser),
    };
    match builtin.value.to_ascii_uppercase().as_str() {
        "ARRAY_AGG" | "ARRAY_CONCAT_AGG" | "STRING_AGG" | "GROUP_CONCAT" => {
            string_aggregate(parser)
        }
        "PERCENTILE_CONT" | "PERCENTILE_DISC" => percentile(parser),
        _ => ordinary(parser),
    }
}

fn ordinary(parser: &mut Parser) -> Result<FunctionArgumentList, ParserError> {
    let mut args = Vec::new();
    let mut duplicate_treatment = None;
    if parser.consume_token(&Token::Mul) {
        args.push(FunctionArg::Unnamed(FunctionArgExpr::Wildcard));
    } else if parser.peek_token_ref().token != Token::RParen {
        duplicate_treatment = parser.parse_duplicate_treatment()?;
        args.push(operand(parser, true)?);
        while parser.consume_token(&Token::Comma) {
            args.push(operand(parser, false)?);
        }
    }
    parser.expect_token(&Token::RParen)?;
    Ok(FunctionArgumentList {
        duplicate_treatment,
        args,
        clauses: vec![],
    })
}

// Only AddArg0 (the first operand of an ordinary call) admits a bare query.
// Later operands and special aggregates use AddArg and need parentheses around it.
fn operand(parser: &mut Parser, first_ordinary: bool) -> Result<FunctionArg, ParserError> {
    let name = if super::reserved::starts_identifier(&parser.peek_token_ref().token)
        && parser.peek_nth_token_ref(1).token == Token::RArrow
    {
        let name = parser.parse_identifier()?;
        parser.expect_token(&Token::RArrow)?;
        Some(name)
    } else {
        None
    };
    let start = parser.peek_token_ref().span;
    let bare_query = parser
        .peek_one_of_keywords(&[
            Keyword::SELECT,
            Keyword::VALUES,
            Keyword::WITH,
            Keyword::FROM,
        ])
        .is_some();
    let table = parser.peek_keyword(Keyword::TABLE);
    let previous = parser.get_current_token();
    let next = parser.peek_token_ref();
    if matches!(next.token, Token::Mul | Token::RParen | Token::EOF)
        || (!first_ordinary && bare_query)
        || parser.peek_keyword(Keyword::DISTINCT)
    {
        let span = if previous.token == Token::Comma {
            previous.span
        } else {
            next.span
        };
        return Err(super::diagnostic::located(
            "expected a function operand",
            span,
        ));
    }
    let input = if bare_query {
        FunctionArgExpr::Query(parser.parse_unordered_query()?)
    } else {
        let FunctionArg::Unnamed(value) = parser.parse_function_args()? else {
            return Err(super::diagnostic::located(
                "unexpected nested argument name",
                start,
            ));
        };
        match value {
            FunctionArgExpr::Expr(expr) if first_ordinary => {
                FunctionArgExpr::Expr(super::query::set_operand(parser, expr, false)?)
            }
            arg => arg,
        }
    };
    // DEFAULT and lambda operands have their own production without table clauses.
    let input = if matches!(
        &input,
        FunctionArgExpr::Expr(Expr::DefaultValue(_) | Expr::Lambda(_))
    ) {
        input
    } else {
        let partition_by = if parser.parse_keywords(&[Keyword::PARTITION, Keyword::BY]) {
            key_list(parser, super::statements::identifier)?
        } else {
            vec![]
        };
        let order_by = if (first_ordinary || table || !partition_by.is_empty())
            && parser.parse_keywords(&[Keyword::ORDER, Keyword::BY])
        {
            key_list(parser, |p| p.parse_order_by_expr())?
        } else {
            vec![]
        };
        if partition_by.is_empty() && order_by.is_empty() {
            input
        } else {
            FunctionArgExpr::SetSemantics {
                input: Box::new(input),
                partition_by,
                order_by,
                span: start.union(&parser.get_current_token().span),
            }
        }
    };
    Ok(match name {
        Some(name) => FunctionArg::Named {
            name,
            arg: input,
            operator: FunctionArgOperator::RightArrow,
        },
        None => FunctionArg::Unnamed(input),
    })
}

fn key_list<T>(
    parser: &mut Parser,
    key: impl FnMut(&mut Parser) -> Result<T, ParserError>,
) -> Result<Vec<T>, ParserError> {
    let mut key = key;
    if !parser.consume_token(&Token::LParen) {
        return Ok(vec![key(parser)?]);
    }
    let keys = parser.parse_comma_separated(|parser| {
        if parser.peek_token_ref().token == Token::RParen {
            return Err(super::diagnostic::located(
                "expected a key",
                parser.get_current_token().span,
            ));
        }
        key(parser)
    })?;
    parser.expect_token(&Token::RParen)?;
    Ok(keys)
}

fn string_aggregate(parser: &mut Parser) -> Result<FunctionArgumentList, ParserError> {
    let duplicate_treatment = parser.parse_duplicate_treatment()?;
    let args = parser.parse_comma_separated(|p| operand(p, false))?;
    let mut clauses = Vec::new();
    if let Some(treatment) = parser.parse_null_treatment()? {
        clauses.push(FunctionArgumentClause::IgnoreOrRespectNulls(treatment));
    }
    if parser.parse_keywords(&[Keyword::ORDER, Keyword::BY]) {
        let order = parser.parse_comma_separated(|p| {
            if p.get_current_token().token == Token::Comma
                && p.peek_token_ref().token == Token::RParen
            {
                return Err(super::diagnostic::located(
                    "expected another ordering expression",
                    p.get_current_token().span,
                ));
            }
            p.parse_order_by_expr()
        })?;
        clauses.push(FunctionArgumentClause::OrderBy(order));
    }
    if parser.parse_keyword(Keyword::SEPARATOR) {
        let separator = parser.get_current_token().span;
        let token = parser.peek_token_ref();
        let prefixed = matches!(&token.token, Token::Word(w) if w.quote_style.is_none() && w.value.starts_with('_'))
            && matches!(
                parser.peek_nth_token_ref(1).token,
                Token::SingleQuotedString(_)
            )
            && token.span.end == parser.peek_nth_token_ref(1).span.start;
        if !prefixed
            && !matches!(
                token.token,
                Token::SingleQuotedString(_)
                    | Token::NationalStringLiteral(_)
                    | Token::EscapedStringLiteral(_)
                    | Token::IllFormedStringLiteral(_)
                    | Token::UnicodeStringLiteral(_)
                    | Token::HexStringLiteral(_)
            )
        {
            return Err(super::diagnostic::located(
                "expected a string literal after SEPARATOR",
                separator,
            ));
        }
        clauses.push(FunctionArgumentClause::Separator(parser.parse_prefix()?));
    }
    parser.expect_token(&Token::RParen)?;
    Ok(FunctionArgumentList {
        duplicate_treatment,
        args,
        clauses,
    })
}

fn percentile(parser: &mut Parser) -> Result<FunctionArgumentList, ParserError> {
    let mut args = vec![operand(parser, false)?];
    let mut clauses = Vec::new();
    if parser.consume_token(&Token::Comma) {
        let fraction = fraction(parser)?;
        args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(fraction)));
        if let Some(treatment) = parser.parse_null_treatment()? {
            clauses.push(FunctionArgumentClause::IgnoreOrRespectNulls(treatment));
        }
    }
    parser.expect_token(&Token::RParen)?;
    Ok(FunctionArgumentList {
        duplicate_treatment: None,
        args,
        clauses,
    })
}

fn fraction(parser: &mut Parser) -> Result<Expr, ParserError> {
    let sign = match parser.peek_token_ref().token {
        Token::Plus => Some(UnaryOperator::Plus),
        Token::Minus => Some(UnaryOperator::Minus),
        _ => None,
    };
    if sign.is_some() {
        parser.next_token();
    }
    let value = if matches!(parser.peek_token_ref().token, Token::Number(_, false)) {
        Expr::Value(parser.parse_value()?)
    } else if parser.peek_keyword(Keyword::DECIMAL)
        && matches!(
            parser.peek_nth_token_ref(1).token,
            Token::SingleQuotedString(_)
        )
    {
        parser.parse_prefix()?
    } else {
        return Err(super::diagnostic::located(
            "expected a numeric percentile literal",
            parser.get_current_token().span,
        ));
    };
    Ok(match sign {
        Some(op) => Expr::UnaryOp {
            op,
            expr: Box::new(value),
        },
        None => value,
    })
}
