//! Function and aggregate declarations share Calcite’s attribute-list grammar.

use crate::{Attribute, create_type, statements::identifier};
use sqlparser_064::{
    ast::{
        CreateFunction, CreateFunctionBody, DataType, Expr, Function, FunctionArg, FunctionArgExpr,
        FunctionArgumentList, FunctionArguments, FunctionReturnType, Ident, ObjectName,
        OperateFunctionArg, Statement, Visit, Visitor,
    },
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::Token,
};
use std::{fmt, ops::ControlFlow};

pub(super) fn positional(name: Ident, args: Vec<Expr>) -> Expr {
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

pub(super) fn parse(parser: &mut Parser) -> Option<Result<Statement, ParserError>> {
    let starts_with = |keywords: &[Keyword]| {
        keywords.iter().enumerate().all(|(index, keyword)| {
            matches!(&parser.peek_nth_token(index).token, Token::Word(word)
            if word.quote_style.is_none() && word.keyword == *keyword)
        })
    };
    if !starts_with(&[Keyword::CREATE, Keyword::FUNCTION])
        && !starts_with(&[
            Keyword::CREATE,
            Keyword::OR,
            Keyword::REPLACE,
            Keyword::FUNCTION,
        ])
    {
        return None;
    }
    Some(declaration(parser))
}

/// A routine name, parameters and result as declared in SQL.
#[derive(Debug)]
pub struct RoutineSignature {
    pub if_not_exists: bool,
    pub name: Ident,
    pub parameters: Vec<Attribute>,
    pub return_type: DataType,
    pub return_nullable: Option<bool>,
}

#[derive(Debug)]
pub struct CreateAggregate {
    pub or_replace: bool,
    pub linear: bool,
    pub signature: RoutineSignature,
}

impl CreateAggregate {
    pub(super) fn parse(parser: &mut Parser, linear: bool) -> Result<Self, ParserError> {
        parser.expect_keyword(Keyword::CREATE)?;
        let or_replace = parser.parse_keywords(&[Keyword::OR, Keyword::REPLACE]);
        if linear {
            parser.next_token();
        }
        parser.expect_keyword(Keyword::AGGREGATE)?;
        Ok(Self {
            or_replace,
            linear,
            signature: signature(parser)?,
        })
    }
}

impl Visit for CreateAggregate {
    fn visit<V: Visitor>(&self, visitor: &mut V) -> ControlFlow<V::Break> {
        self.signature.name.visit(visitor)?;
        for parameter in &self.signature.parameters {
            parameter.name.visit(visitor)?;
            parameter.data_type.visit(visitor)?;
            parameter.default.visit(visitor)?;
        }
        self.signature.return_type.visit(visitor)
    }
}

impl fmt::Display for CreateAggregate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CREATE ")?;
        if self.or_replace {
            f.write_str("OR REPLACE ")?;
        }
        if self.linear {
            f.write_str("LINEAR ")?;
        }
        f.write_str("AGGREGATE ")?;
        let signature = &self.signature;
        if signature.if_not_exists {
            f.write_str("IF NOT EXISTS ")?;
        }
        write!(f, "{}(", signature.name)?;
        for (index, parameter) in signature.parameters.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{parameter}")?;
        }
        write!(f, ") RETURNS {}", signature.return_type)?;
        match signature.return_nullable {
            Some(true) => f.write_str(" NULL"),
            Some(false) => f.write_str(" NOT NULL"),
            None => Ok(()),
        }
    }
}

fn signature(parser: &mut Parser) -> Result<RoutineSignature, ParserError> {
    let if_not_exists = parser.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
    let name = identifier(parser)?;
    parser.expect_token(&Token::LParen)?;
    // AttributeDefList looks ahead two tokens. At the start it needs a
    // name and a type. Between parameters it needs a comma and a name.
    let mut parameters = Vec::new();
    if super::reserved::starts_identifier(&parser.peek_token_ref().token)
        && super::type_policy::starts_type(&parser.peek_nth_token_ref(1).token)
    {
        parameters.push(create_type::attribute(parser)?);
        while parser.peek_token_ref().token == Token::Comma
            && super::reserved::starts_identifier(&parser.peek_nth_token_ref(1).token)
        {
            parser.next_token();
            parameters.push(create_type::attribute(parser)?);
        }
    }
    parser.expect_token(&Token::RParen)?;
    parser.expect_keyword(Keyword::RETURNS)?;
    let return_type = parser.parse_data_type()?;
    let return_nullable = create_type::nullability(parser);
    Ok(RoutineSignature {
        if_not_exists,
        name,
        parameters,
        return_type,
        return_nullable,
    })
}

// Upstream function arguments and results encode nullability in their type.
fn function_type(data_type: DataType, nullable: Option<bool>) -> DataType {
    if nullable == Some(false) {
        data_type
    } else {
        DataType::Nullable(Box::new(data_type))
    }
}

fn declaration(parser: &mut Parser) -> Result<Statement, ParserError> {
    parser.expect_keyword(Keyword::CREATE)?;
    let or_replace = parser.parse_keywords(&[Keyword::OR, Keyword::REPLACE]);
    parser.expect_keyword(Keyword::FUNCTION)?;
    let signature = signature(parser)?;
    let args = signature
        .parameters
        .into_iter()
        .map(|p| OperateFunctionArg {
            mode: None,
            name: Some(p.name),
            data_type: function_type(p.data_type, p.nullable),
            default_expr: p.default,
        })
        .collect();
    let return_type = function_type(signature.return_type, signature.return_nullable);
    let function_body = if parser.parse_keyword(Keyword::AS) {
        let body = parser.parse_expr()?;
        super::reject::validate_non_query(&body, Some(parser))?;
        Some(CreateFunctionBody::AsBeforeOptions {
            body,
            link_symbol: None,
        })
    } else {
        None
    };
    Ok(Statement::CreateFunction(CreateFunction {
        or_alter: false,
        or_replace,
        temporary: false,
        if_not_exists: signature.if_not_exists,
        name: ObjectName::from(vec![signature.name]),
        args: Some(args),
        return_type: Some(FunctionReturnType::DataType(return_type)),
        function_body,
        behavior: None,
        called_on_null: None,
        parallel: None,
        security: None,
        set_params: Vec::new(),
        using: None,
        language: None,
        determinism_specifier: None,
        options: None,
        remote_connection: None,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FelderaDialect;

    #[test]
    fn function_declarations_preserve_types_defaults_and_expression_bodies() {
        let statements = Parser::parse_sql(&FelderaDialect,
            "CREATE OR REPLACE FUNCTION IF NOT EXISTS f(x INT NOT NULL, y VARCHAR NULL DEFAULT 'a') RETURNS INT NOT NULL AS x + CHAR_LENGTH(y)").unwrap();
        let Statement::CreateFunction(function) = &statements[0] else {
            panic!("expected function");
        };
        assert!(function.or_replace && function.if_not_exists);
        let args = function.args.as_ref().unwrap();
        assert!(!matches!(args[0].data_type, DataType::Nullable(_)));
        assert!(matches!(args[1].data_type, DataType::Nullable(_)));
        assert_eq!(args[1].default_expr.as_ref().unwrap().to_string(), "'a'");
        let Some(CreateFunctionBody::AsBeforeOptions { body, .. }) = &function.function_body else {
            panic!("expected expression body");
        };
        assert_eq!(body.to_string(), "x + CHAR_LENGTH(y)");
    }

    #[test]
    fn aggregate_declarations_retain_their_attributes_and_modifiers() {
        let sql = r#"CREATE OR REPLACE LINEAR AGGREGATE IF NOT EXISTS "total"(x INT NOT NULL, y INT NULL DEFAULT 1) RETURNS BIGINT NOT NULL"#;
        let nodes = crate::parse(sql).unwrap();
        let [crate::Statement::CreateAggregate(decl)] = nodes.as_slice() else {
            panic!("expected aggregate declaration")
        };
        assert!(decl.linear && decl.or_replace && decl.signature.if_not_exists);
        assert_eq!(decl.signature.name.quote_style, Some('"'));
        assert_eq!(decl.signature.parameters[0].nullable, Some(false));
        assert_eq!(decl.signature.parameters[1].nullable, Some(true));
        assert_eq!(decl.signature.return_nullable, Some(false));
        assert_eq!(crate::emit_statements(&nodes).unwrap(), [sql]);
        for sql in [
            "CREATE AGGREGATE f() RETURNS INT",
            "CREATE LINEAR AGGREGATE i128_sum(value BINARY(16)) RETURNS BINARY(16)",
            "CREATE AGGREGATE f(x INT DEFAULT (SELECT 1)) RETURNS INT ARRAY",
        ] {
            assert!(crate::parse(sql).is_ok(), "{sql}");
        }
        for sql in [
            "CREATE AGGREGATE f() RETURNS INT AS 1",
            "CREATE LINEAR FUNCTION f() RETURNS INT",
            "CREATE AGGREGATE f(INT) RETURNS INT",
            "CREATE AGGREGATE f(x INT,) RETURNS INT",
            "CREATE AGGREGATE f() RETURNS INT NOT",
        ] {
            assert!(crate::parse(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn function_declaration_requires_feldera_parameter_and_body_syntax() {
        for sql in [
            "CREATE FUNCTION f(x INT) RETURNS INT AS x + 1",
            "CREATE FUNCTION f() RETURNS INT",
            "CREATE FUNCTION \"qualify\"(\"select\" INT) RETURNS INT AS \"select\"",
        ] {
            assert!(super::super::parse(sql).is_ok(), "{sql}");
        }
        for sql in [
            "CREATE FUNCTION f(INT) RETURNS INT",
            "CREATE FUNCTION f(x INT) AS x",
            "CREATE FUNCTION f(x INT,) RETURNS INT",
            "CREATE FUNCTION schema.f(x INT) RETURNS INT",
            "CREATE FUNCTION f(qualify INT) RETURNS INT",
            "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE SQL",
            "CREATE FUNCTION f(x INT) RETURNS INT AS (SELECT 1)",
        ] {
            assert!(!super::super::parse(sql).is_ok(), "{sql}");
        }
    }
}
