//! Calcite parses the text in `ARRAY '{...}'` with its BigQuery string lexer
//! and its literal-only array grammar. The enclosing SQL retains its own dialect.

use crate::{diagnostic, FelderaDialect};
use sqlparser_064::{
    ast::{Array, DataType, Expr, QuotedArraySpans, UnaryOperator, Value},
    dialect::Dialect,
    keywords::Keyword,
    parser::{Parser, ParserError},
    tokenizer::{Location, Span, Token, TokenWithSpan, Tokenizer, Whitespace},
};

#[derive(Debug)]
struct ArrayLexer;

impl Dialect for ArrayLexer {
    fn is_identifier_start(&self, ch: char) -> bool {
        // JavaCC skips only ASCII SQL whitespace in this lexical state.
        FelderaDialect.is_identifier_start(ch) || (ch.is_whitespace() && !ch.is_ascii())
    }
    fn is_identifier_part(&self, ch: char) -> bool {
        FelderaDialect.is_identifier_part(ch)
    }
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '`'
    }
    fn supports_string_literal_backslash_escape(&self) -> bool {
        true
    }
    fn supports_slash_line_comments(&self) -> bool {
        true
    }
    fn uses_calcite_numeric_tokens(&self) -> bool {
        true
    }
}

pub(super) fn parse(parser: &mut Parser) -> Result<Expr, ParserError> {
    let start = parser.next_token().span;
    let literal = parser.next_token();
    let Token::SingleQuotedString(text) = literal.token else {
        return parser.expected("quoted array literal", literal);
    };
    let invalid =
        || diagnostic::located(format!("Illegal array expression '{text}'"), literal.span);
    let mut tokens = array_tokens(&text).ok_or_else(invalid)?;
    virtual_positions(&text, &mut tokens).ok_or_else(invalid)?;
    let first = tokens
        .iter()
        .find(|t| !matches!(t.token, Token::Whitespace(_)))
        .ok_or_else(invalid)?;
    let braces = first
        .span
        .union(&tokens.last().expect("array terminator").span);
    let mut inner = Parser::new(&FelderaDialect).with_tokens_with_locations(tokens);
    let (mut array, operands) = array(&mut inner, 50).map_err(|error| match error {
        ParserError::RecursionLimitExceeded
        | ParserError::Located {
            utf16_columns: true,
            ..
        } => error,
        ParserError::Located {
            diagnostic_class: Some(_),
            message,
            span,
            ..
        } => diagnostic::decoded(message, span),
        _ => invalid(),
    })?;
    array.quoted_spans = Some(Box::new(QuotedArraySpans {
        source: start.union(&literal.span),
        braces,
        operands,
    }));
    Ok(Expr::Array(array))
}

fn array_tokens(text: &str) -> Option<Vec<TokenWithSpan>> {
    let mut tokens = Vec::new();
    // parseArray consumes the first complete array. A trailing lexer error is
    // observable only if it occurs before that array's closing brace.
    let _ = Tokenizer::new(&ArrayLexer, text)
        .with_unescape(false)
        .tokenize_with_location_into_buf(&mut tokens);
    let mut depth = 0usize;
    for (i, token) in tokens.iter().enumerate() {
        match token.token {
            Token::LBrace => depth += 1,
            Token::RBrace => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    tokens.truncate(i + 1);
                    break;
                }
            }
            _ => (),
        }
    }
    for token in &mut tokens {
        match &token.token {
            Token::SingleQuotedString(raw) | Token::DoubleQuotedString(raw) => {
                let quote = if matches!(token.token, Token::SingleQuotedString(_)) {
                    '\''
                } else {
                    '"'
                };
                token.token = Token::SingleQuotedString(string_value(raw, quote)?);
            }
            Token::Whitespace(Whitespace::MultiLineComment(comment))
                if comment.starts_with('+') =>
            {
                return None;
            }
            _ => (),
        }
    }
    Some(tokens)
}

/// Backslash escapes the delimiter. Other backslash sequences retain both
/// characters. Two adjacent strings do not form one literal in this grammar.
fn string_value(raw: &str, quote: char) -> Option<String> {
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch == quote {
            return None;
        }
        if ch == '\\' {
            chars.next()?;
        }
    }
    Some(raw.replace(&format!("\\{quote}"), &quote.to_string()))
}

/// The array parser in Calcite starts a fresh JavaCC stream with the default
/// tab width. Its positions are independent of the containing SQL submission.
fn virtual_positions(text: &str, tokens: &mut [TokenWithSpan]) -> Option<()> {
    let mut chars = text.chars();
    let mut source = Location::new(1, 1);
    let mut decoded = source;
    let mut after_cr = false;
    let mut advance = |end| {
        while source < end {
            let ch = chars.next().expect("token location inside its input");
            source = if ch == '\n' {
                Location::new(source.line + 1, 1)
            } else {
                Location::new(source.line, source.column + 1)
            };
            match ch {
                '\r' => decoded = Location::new(decoded.line + 1, 1),
                '\n' if !after_cr => decoded = Location::new(decoded.line + 1, 1),
                '\n' => (),
                '\t' => decoded.column += 8 - (decoded.column - 1) % 8,
                _ => decoded.column += ch.len_utf16() as u64,
            }
            after_cr = ch == '\r';
        }
        (decoded, chars.as_str())
    };
    for token in tokens {
        let (start, rest) = advance(token.span.start);
        // JavaCC recognizes {d, {t and {fn before a plain brace, including
        // when literal ASCII spaces intervene. Tabs and form feeds break the prefix.
        if token.token == Token::LBrace
            && diagnostic::jdbc_prefix(rest[1..].trim_start_matches(' ')).is_some()
        {
            return None;
        }
        token.span = Span::new(start, advance(token.span.end).0);
    }
    Some(())
}

fn array(parser: &mut Parser, remaining_depth: usize) -> Result<(Array, Span), ParserError> {
    let child_depth = remaining_depth
        .checked_sub(1)
        .ok_or(ParserError::RecursionLimitExceeded)?;
    parser.expect_token(&Token::LBrace)?;
    let mut elements = Vec::new();
    let mut operands = Span::empty();
    if !parser.consume_token(&Token::RBrace) {
        let nested = parser.peek_token_ref().token == Token::LBrace;
        loop {
            // Calcite drops a leading plus when it constructs a numeric literal.
            let start = if parser.peek_token_ref().token == Token::Plus {
                parser.peek_nth_token_ref(1).span
            } else {
                parser.peek_token_ref().span
            };
            elements.push(if nested {
                Expr::Array(array(parser, child_depth)?.0)
            } else {
                scalar(parser)?
            });
            operands = operands
                .union(&start)
                .union(&parser.get_current_token().span);
            if !parser.consume_token(&Token::Comma) {
                break;
            }
        }
        parser.expect_token(&Token::RBrace)?;
    }
    Ok((
        Array {
            elem: elements,
            named: true,
            empty_closing_bracket: None,
            quoted_spans: None,
        },
        operands,
    ))
}

fn scalar(parser: &mut Parser) -> Result<Expr, ParserError> {
    let minus = parser.consume_token(&Token::Minus);
    let signed = minus || parser.consume_token(&Token::Plus);
    let token = parser.peek_token_ref();
    let numeric =
        matches!(token.token, Token::Number(_, false)) || parser.peek_keyword(Keyword::DECIMAL);
    if signed && !numeric {
        return parser.expected_ref("numeric array literal after a sign", token);
    }
    let value = match &token.token {
        Token::HexStringLiteral(text) => {
            let digits = crate::attributes::binary_digits(text);
            if !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(diagnostic::decoded(
                    "Binary literal string must contain only characters '0' - '9', 'A' - 'F'",
                    token.span,
                ));
            }
            let value = Value::HexStringLiteral(digits.into()).with_span(token.span);
            parser.advance_token();
            Expr::Value(value)
        }
        Token::Number(_, false) | Token::SingleQuotedString(_) => {
            Expr::Value(parser.parse_value()?)
        }
        Token::Word(w) if matches!(w.keyword, Keyword::NULL | Keyword::FALSE | Keyword::TRUE) => {
            Expr::Value(parser.parse_value()?)
        }
        Token::Word(w) if w.keyword == Keyword::UNKNOWN => parser.parse_prefix()?,
        Token::Word(w) if w.keyword == Keyword::INTERVAL => {
            let signed = matches!(
                parser.peek_nth_token_ref(1).token,
                Token::Plus | Token::Minus
            );
            if !matches!(
                parser.peek_nth_token_ref(1 + usize::from(signed)).token,
                Token::SingleQuotedString(_)
            ) {
                return parser.expected_ref("quoted interval literal", token);
            }
            crate::interval::parse(parser)?
        }
        Token::Word(w)
            if matches!(
                w.keyword,
                Keyword::DATE
                    | Keyword::DATETIME
                    | Keyword::TIME
                    | Keyword::TIMESTAMP
                    | Keyword::UUID
                    | Keyword::DECIMAL
            ) =>
        {
            if !FelderaDialect.starts_typed_literal(parser)
                && !matches!(&parser.peek_nth_token_ref(1).token, Token::Word(w) if w.keyword == Keyword::WITH)
            {
                return parser.expected_ref("quoted typed literal", token);
            }
            let expr = parser.parse_prefix()?;
            let Expr::TypedString(typed) = &expr else {
                return parser.expected_ref("typed array literal", parser.get_current_token());
            };
            if let (DataType::Decimal(_), Value::SingleQuotedString(text)) =
                (&typed.data_type, &typed.value.value)
            {
                if crate::plain_decimal(text).is_none() {
                    return Err(diagnostic::decoded(
                        format!("Literal '{text}' can not be parsed to type 'DECIMAL'"),
                        typed.value.span,
                    ));
                }
            }
            expr
        }
        _ => return parser.expected_ref("array literal element", token),
    };
    Ok(if minus {
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: Box::new(value),
        }
    } else {
        value
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser_064::ast::{SelectItem, SetExpr, Statement, Value};

    #[test]
    fn quoted_arrays_keep_nested_values_and_distinguish_names_from_unknown() {
        let sql = r#"SELECT ARRAY '{{"x\"y",NULL},{UNKNOWN,FALSE}}', t.unknown, "unknown", UNKNOWN FROM t"#;
        let statements = crate::parse(sql).unwrap();
        let crate::Statement::Upstream(stmt) = &statements[0] else {
            panic!("statement")
        };
        let Statement::Query(query) = stmt.as_ref() else {
            panic!("query")
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("select")
        };
        let SelectItem::UnnamedExpr(Expr::Array(array)) = &select.projection[0] else {
            panic!("outer array")
        };
        let [Expr::Array(strings), Expr::Array(bools)] = array.elem.as_slice() else {
            panic!("nested arrays")
        };
        assert!(
            matches!(&strings.elem[0], Expr::Value(v) if v.value == Value::SingleQuotedString("x\"y".into()))
        );
        assert!(matches!(&bools.elem[0], Expr::Value(v) if v.value == Value::Unknown));
        assert!(matches!(
            &select.projection[1],
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(_))
        ));
        assert!(matches!(
            &select.projection[2],
            SelectItem::UnnamedExpr(Expr::Identifier(_))
        ));
        assert!(
            matches!(&select.projection[3], SelectItem::UnnamedExpr(Expr::Value(v)) if v.value == Value::Unknown)
        );
    }

    #[test]
    fn quoted_arrays_use_the_literal_grammar_and_stop_after_the_closing_brace() {
        for (sql, want) in [
            ("SELECT ARRAY '{1,-2,+3}'", "SELECT ARRAY[1, -2, 3]"),
            ("SELECT ARRAY '{} /*'", "SELECT ARRAY[]"),
            ("SELECT ARRAY '{\tTRUE}'", "SELECT ARRAY[true]"),
            ("SELECT ARRAY '{\x0cTRUE}'", "SELECT ARRAY[true]"),
            ("SELECT ARRAY '{// ignored\n2}'", "SELECT ARRAY[2]"),
        ] {
            assert_eq!(
                crate::emit_statements(&crate::parse(sql).unwrap()).unwrap(),
                [want]
            );
        }
        for text in [
            "{true}", "{1,{2}}", "{{2},1}", "{1+2}", "{f()}", "{1,}", "{1", "{'x''y'}",
        ] {
            let sql = format!("SELECT ARRAY '{}'", text.replace('\'', "''"));
            let error = crate::syntax_diagnostic(&sql).unwrap().unwrap();
            assert_eq!(error.span.unwrap().start, Location::new(1, 14), "{sql}");
        }
    }
}
