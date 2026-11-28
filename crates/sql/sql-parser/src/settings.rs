//! SET and RESET with an optional ALTER SESSION or ALTER SYSTEM prefix.

use sqlparser_064::{
    ast::{Expr, ObjectName, Reset, ResetStatement, Set, Statement, UnaryOperator, Value},
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::Token,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingScope {
    Session,
    System,
}

impl std::fmt::Display for SettingScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Session => "SESSION",
            Self::System => "SYSTEM",
        })
    }
}

pub(super) fn after_alter(parser: &mut Parser) -> Result<super::Statement, ParserError> {
    let scope = if parser.parse_keyword(Keyword::SESSION) {
        SettingScope::Session
    } else if parser.parse_keyword(Keyword::SYSTEM) {
        SettingScope::System
    } else {
        return Err(super::diagnostic::located(
            "expected ALTER SESSION or ALTER SYSTEM",
            parser.get_current_token().span,
        ));
    };
    let Some(statement) = parse(parser) else {
        return parser.expected_ref("SET or RESET", parser.peek_token_ref());
    };
    Ok(super::Statement::ScopedSetting {
        scope,
        statement: Box::new(statement?),
    })
}

pub(super) fn parse(parser: &mut Parser) -> Option<Result<Statement, ParserError>> {
    if parser.parse_keyword(Keyword::SET) {
        Some(assignment(parser))
    } else if parser.parse_keyword(Keyword::RESET) {
        Some(reset(parser))
    } else {
        None
    }
}

fn option_name(parser: &mut Parser) -> Result<ObjectName, ParserError> {
    if !super::reserved::starts_identifier(&parser.peek_token_ref().token) {
        return Err(super::diagnostic::located(
            "expected an option name",
            parser.get_current_token().span,
        ));
    }
    super::statements::compound_name(parser)
}

fn reset(parser: &mut Parser) -> Result<Statement, ParserError> {
    let reset = if parser.peek_keyword(Keyword::ALL)
        && parser.peek_nth_token_ref(1).token != Token::Period
    {
        parser.next_token();
        Reset::ALL
    } else {
        Reset::ConfigurationParameter(option_name(parser)?)
    };
    Ok(Statement::Reset(ResetStatement { reset }))
}

fn assignment(parser: &mut Parser) -> Result<Statement, ParserError> {
    let variable = option_name(parser)?;
    parser.expect_token(&Token::Eq)?;
    let value_start = parser.peek_token().span.start;
    // A simple identifier ends before a dot, and a literal ends before an
    // infix operator. NOT is a simple identifier in this production.
    let value = if parser.peek_keyword(Keyword::NOT)
        || (parser.peek_nth_token_ref(1).token == Token::Period
            && super::reserved::starts_identifier(&parser.peek_token_ref().token))
    {
        Expr::Identifier(super::statements::identifier(parser)?)
    } else {
        parser.parse_prefix()?
    };
    let literal_or_name = match &value {
        Expr::Value(_) | Expr::Identifier(_) | Expr::Interval(_) | Expr::TypedString(_) => true,
        Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => {
            matches!(expr.as_ref(), Expr::Value(value) if matches!(value.value, Value::Number(..)))
        }
        _ => false,
    };
    if !literal_or_name {
        return Err(super::diagnostic::at(
            "SET requires one literal or simple identifier",
            value_start,
        ));
    }
    Ok(Statement::Set(Set::SingleAssignment {
        scope: None,
        hivevar: false,
        variable,
        values: vec![value],
    }))
}

#[cfg(test)]
mod tests {
    use super::super::parse;

    #[test]
    fn option_names_and_scopes_survive_formatting() {
        for sql in [
            "SET x.* = 1",
            "RESET ALL.x",
            "ALTER SESSION SET a.b = ON",
            "ALTER SYSTEM RESET \"all\"",
            "ALTER SYSTEM SET x = false",
            "ALTER SESSION RESET ALL",
        ] {
            assert_eq!(parse(sql).unwrap()[0].to_string(), sql);
        }
    }

    #[test]
    fn settings_do_not_admit_transaction_controls_or_expressions() {
        for sql in [
            "SET x = ON",
            "SET x = OFF",
            "SET x = NOT",
            "SET x = true",
            "SET x = -1",
            "SET x = 'text'",
            "SET a.b = 2",
            "RESET x",
            "RESET ALL",
        ] {
            assert!(parse(sql).is_ok(), "{sql}");
        }
        for sql in [
            "SET TRANSACTION READ ONLY",
            "SET ROLE r",
            "SET TIME ZONE 'UTC'",
            "SET x TO 1",
            "SET x = 1 + 2",
            "SET x = NOT TRUE",
            "SET x = a.b",
            "SET x = (1)",
            "SET x = 1, 2",
            "RESET SESSION AUTHORIZATION",
            "ALTER SESSION SET x.ON = 1",
        ] {
            assert!(!parse(sql).is_ok(), "{sql}");
        }
    }
}
