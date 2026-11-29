//! Decode Unicode identifiers and literal fragments after reading their escape clause.
//!
//! Token adjacency distinguishes `U&"name"` from a bitwise expression. Keep
//! original source spans; decoded character counts cannot reconstruct them.

use super::FelderaDialect;
use sqlparser_064::{
    ast::{IllFormedUtf16, Utf16LiteralStyle},
    dialect::Dialect,
    keywords::Keyword,
    parser::ParserError,
    tokenizer::{Location, Token, TokenWithSpan, Tokenizer},
};

pub(super) fn tokens(sql: &str) -> Result<Vec<TokenWithSpan>, ParserError> {
    decode_tokens(&raw_tokens(sql, &FelderaDialect)?, |_| {})
}

pub(super) fn raw_tokens(
    sql: &str,
    dialect: &dyn Dialect,
) -> Result<Vec<TokenWithSpan>, ParserError> {
    Ok(super::string_literals::join_charset_prefixes(
        Tokenizer::new(dialect, sql)
            .with_raw_unicode_literals()
            .tokenize_with_location()?,
    ))
}

/// Decode after placing the tokens in the containing submission or hint.
pub(super) fn decode_tokens(
    tokens: &[TokenWithSpan],
    mut record_unicode_name: impl FnMut(Location),
) -> Result<Vec<TokenWithSpan>, ParserError> {
    let mut result = Vec::with_capacity(tokens.len());
    let mut index = 0;
    while index < tokens.len() {
        if matches!(tokens[index].token, Token::UnicodeStringLiteral(_)) {
            index = unicode_literal(tokens, index, &mut result)?;
            continue;
        }
        let Some(name) = unicode_name(&tokens[index..]) else {
            result.push(tokens[index].clone());
            index += 1;
            continue;
        };
        let (escape, end) = escape_clause(tokens, index + 3)?;
        let mut token = tokens[index].clone();
        token.span.end = tokens[end - 1].span.end;
        token.token = match decode(name, escape) {
            Ok(decoded) => Token::make_word(&decoded, Some('"')),
            Err(EscapeError::Unpaired(units)) => {
                let error = char::decode_utf16(units)
                    .find_map(Result::err)
                    .expect("invalid UTF-16");
                return Err(super::diagnostic::located(
                    format!(
                        "Illegal identifier literal 'U+{:04X}': unpaired UTF-16 surrogate",
                        error.unpaired_surrogate()
                    ),
                    token.span,
                ));
            }
            Err(EscapeError::Malformed(message)) => {
                return Err(super::diagnostic::located(message, token.span));
            }
        };
        record_unicode_name(token.span.start);
        result.push(token);
        index = end;
    }
    Ok(result)
}

fn escape_clause(tokens: &[TokenWithSpan], end: usize) -> Result<(char, usize), ParserError> {
    let suffix = skip_whitespace(tokens, end);
    if !matches!(tokens.get(suffix).map(|t| &t.token), Some(Token::Word(w)) if w.keyword == Keyword::UESCAPE)
    {
        return Ok(('\\', end));
    }
    let index = skip_whitespace(tokens, suffix + 1);
    let Some(TokenWithSpan {
        token: Token::SingleQuotedString(text),
        span,
    }) = tokens.get(index)
    else {
        return Err(super::diagnostic::at(
            "UESCAPE requires a single-character string",
            tokens[suffix].span.start,
        ));
    };
    let mut units = text.encode_utf16();
    let single = units.next().filter(|_| units.next().is_none());
    let Some(ch) = single.and_then(|unit| char::from_u32(u32::from(unit))) else {
        return Err(super::diagnostic::located(
            format!("UESCAPE '{text}' must be exactly one character"),
            *span,
        ));
    };
    if !valid_escape(ch) {
        return Err(super::diagnostic::located(
            format!(
                "UESCAPE '{text}' may not be hex digit, whitespace, plus sign, or double quote"
            ),
            *span,
        ));
    }
    Ok((ch, index + 1))
}

fn unicode_literal(
    tokens: &[TokenWithSpan],
    start: usize,
    result: &mut Vec<TokenWithSpan>,
) -> Result<usize, ParserError> {
    let mut end = start + 1;
    loop {
        let next = skip_whitespace(tokens, end);
        if !matches!(
            tokens.get(next).map(|t| &t.token),
            Some(Token::SingleQuotedString(_))
        ) {
            break;
        }
        end = next + 1;
    }
    let (escape, next) = escape_clause(tokens, end)?;
    for raw in &tokens[start..end] {
        let mut token = raw.clone();
        if let Token::UnicodeStringLiteral(text) | Token::SingleQuotedString(text) =
            &mut token.token
        {
            match decode(text, escape) {
                Ok(decoded) => *text = decoded,
                Err(EscapeError::Unpaired(units)) => {
                    let style = if matches!(raw.token, Token::UnicodeStringLiteral(_)) {
                        Utf16LiteralStyle::Unicode
                    } else {
                        Utf16LiteralStyle::Continuation
                    };
                    token.token = Token::IllFormedStringLiteral(IllFormedUtf16 { units, style });
                }
                Err(EscapeError::Malformed(message)) => {
                    return Err(super::diagnostic::located(message, raw.span));
                }
            }
        }
        result.push(token);
    }
    if next > end {
        let last = result.last_mut().expect("at least the first fragment");
        // The compiler locates an invalid literal at the quoted text, excluding UESCAPE.
        if !matches!(last.token, Token::IllFormedStringLiteral(_)) {
            last.span.end = tokens[next - 1].span.end;
        }
    }
    Ok(next)
}

fn unicode_name(tokens: &[TokenWithSpan]) -> Option<&str> {
    let [prefix, ampersand, quoted, ..] = tokens else {
        return None;
    };
    match (&prefix.token, &ampersand.token, &quoted.token) {
        (Token::Word(prefix_word), Token::Ampersand, Token::Word(name))
            if prefix_word.quote_style.is_none()
                && prefix_word.value.eq_ignore_ascii_case("u")
                && name.quote_style == Some('"')
                && prefix.span.end == ampersand.span.start
                && ampersand.span.end == quoted.span.start =>
        {
            Some(&name.value)
        }
        _ => None,
    }
}

fn skip_whitespace(tokens: &[TokenWithSpan], mut index: usize) -> usize {
    while matches!(
        tokens.get(index).map(|t| &t.token),
        Some(Token::Whitespace(_))
    ) {
        index += 1;
    }
    index
}

fn valid_escape(ch: char) -> bool {
    ch.len_utf16() == 1
        && feldera_sql_source::java_decimal_digit(ch).is_none()
        && !feldera_sql_source::java_whitespace(ch)
        && !matches!(ch, 'a'..='f' | 'A'..='F' | '+' | '"')
}

/// Integer.parseInt accepts decimal digits and both widths of Latin hex letters.
fn hex_digit(ch: char) -> Option<u32> {
    match ch {
        'a'..='f' | 'A'..='F' => ch.to_digit(16),
        'Ａ'..='Ｆ' => Some(10 + (ch as u32 - 'Ａ' as u32)),
        'ａ'..='ｆ' => Some(10 + (ch as u32 - 'ａ' as u32)),
        _ => feldera_sql_source::java_decimal_digit(ch),
    }
}

#[derive(Debug)]
enum EscapeError {
    Malformed(&'static str),
    Unpaired(Vec<u16>),
}

impl From<&'static str> for EscapeError {
    fn from(message: &'static str) -> Self {
        Self::Malformed(message)
    }
}

fn decode(text: &str, escape: char) -> Result<String, EscapeError> {
    // Calcite uses zero as the sentinel for a literal without escape processing.
    if escape == '\0' {
        return Ok(text.to_owned());
    }
    let mut units = Vec::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(ch) = chars.next() {
        if ch != escape {
            units.extend_from_slice(ch.encode_utf16(&mut [0; 2]));
            continue;
        }
        let first = chars.next().ok_or("incomplete Unicode escape")?;
        if first == escape {
            units.push(escape as u16);
            continue;
        }
        // Calcite reads one UTF-16 code unit with Integer.parseInt on a
        // four-character field. A sign occupies the first character.
        let signed = matches!(first, '+' | '-');
        let mut value = if signed {
            0
        } else {
            hex_digit(first).ok_or("invalid Unicode escape")? as i32
        };
        for _ in 0..3 {
            let digit = chars
                .next()
                .and_then(hex_digit)
                .ok_or("Unicode escape requires four hexadecimal digits")?;
            value = value * 16 + digit as i32;
        }
        if signed && first == '-' {
            value = -value;
        }
        units.push(value as u16);
    }
    String::from_utf16(&units).map_err(|_| EscapeError::Unpaired(units))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser_064::{
        ast::{Expr, SelectItem, SetExpr, Statement},
        parser::Parser,
    };

    fn parse(sql: &str) -> Vec<Statement> {
        Parser::new(&FelderaDialect)
            .with_tokens_with_locations(tokens(sql).unwrap())
            .parse_statements()
            .unwrap()
    }

    #[test]
    fn identifiers_decode_in_expression_table_and_column_contexts() {
        let statements = parse(r#"CREATE TABLE U&"t\0062" (U&"x!0061" UESCAPE '!' INT)"#);
        let Statement::CreateTable(table) = &statements[0] else {
            panic!("expected table")
        };
        assert_eq!(table.name.to_string(), "\"tb\"");
        assert_eq!(table.columns[0].name.value, "xa");
        let statements = parse(r#"SELECT t.U&"d\0061t" FROM t"#);
        let Statement::Query(query) = &statements[0] else {
            panic!("expected query")
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected select")
        };
        let SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) = &select.projection[0] else {
            panic!("identifier became a bitwise expression")
        };
        assert_eq!(parts[1].value, "dat");
        assert_eq!(parts[1].span.start.column, 10);
        assert_eq!(parts[1].span.end.column, 21);
    }

    #[test]
    fn unpaired_identifier_reports_the_first_invalid_code_unit() {
        let sql = r#"SELECT 1 AS U&"!D83D!DE00!DC01!D800" UESCAPE '!'"#;
        let error = crate::syntax_diagnostic(sql).unwrap().unwrap();
        assert!(error.message.contains("U+DC01"));
        let span = error.span.unwrap();
        assert_eq!(span.start, Location::new(1, 13));
        assert_eq!(span.end.column as usize, sql.len() + 1);
    }

    #[test]
    fn identifier_length_uses_decoded_utf16_in_expressions_calls_and_hints() {
        let name = format!(r#"U&"{}\D83D\DE00""#, "😀".repeat(63));
        for sql in [
            format!("SELECT {name}"),
            format!("SELECT {name}()"),
            format!("SELECT /*+ H({name}) */ 1"),
        ] {
            assert!(crate::parse(&sql).is_ok(), "{sql}");
            let overlong = sql.replace(r"\D83D", r"a\D83D");
            let diagnostic = crate::syntax_diagnostic(&overlong).unwrap().unwrap();
            let span = diagnostic.span.unwrap();
            assert_eq!(span.start.column as usize, overlong.find("U&").unwrap() + 1);
            assert!(diagnostic.message.contains("128 characters"));
        }
    }

    #[test]
    fn escapes_are_strict_and_surrogate_pairs_are_preserved() {
        assert_eq!(decode(r"\D83D\DE00", '\\').unwrap(), "😀");
        assert_eq!(decode(r"x\\y", '\\').unwrap(), r"x\y");
        assert_eq!(decode(r"\0000", '\\').unwrap(), "\0");
        assert_eq!(decode(r"\+01F600", '\\').unwrap(), "\u{1f}600");
        assert_eq!(decode(r"\-001", '\\').unwrap(), "\u{ffff}");
        for text in [r"\D800", r"\DE00", r"\12", r"\zzzz", r"\+0x1"] {
            assert!(decode(text, '\\').is_err(), "{text}");
        }
        for suffix in ["UESCAPE ''", "UESCAPE 'ab'", "UESCAPE '+'", "UESCAPE 'A'"] {
            assert!(tokens(&format!(r#"SELECT U&"x" {suffix}"#)).is_err());
        }
    }

    #[test]
    fn unicode_escape_characters_and_hex_digits_follow_java_char_rules() {
        assert_eq!(decode("x§٠０٤Ｆ§§", '§').unwrap(), "xO§");
        assert_eq!(decode("x\0００４Ｆ", '\0').unwrap(), "x\0００４Ｆ");
        for allowed in ['å', 'Ａ', '§', '\u{00a0}', '\u{0085}'] {
            assert!(valid_escape(allowed), "{allowed:?}");
        }
        for rejected in ['٣', '４', '😀', '\u{001c}', '\u{2003}'] {
            assert!(!valid_escape(rejected), "{rejected:?}");
        }
    }

    #[test]
    fn malformed_escape_underlines_its_identifier_or_literal_fragment() {
        for (sql, start, end) in [
            (r#"SELECT U&"x!00G1" UESCAPE '!'"#, 8, 30),
            ("SELECT U&'hello'\n  'bad!00G2' UESCAPE '!'", 3, 13),
        ] {
            let span = crate::syntax_diagnostic(sql)
                .unwrap()
                .unwrap()
                .span
                .unwrap();
            assert_eq!((span.start.column, span.end.column), (start, end), "{sql}");
        }
    }

    #[test]
    fn whitespace_and_comments_prevent_prefix_reinterpretation() {
        for sql in [r#"SELECT U & "d\0061t""#, r#"SELECT U/* gap */&"d\0061t""#] {
            let input = Tokenizer::new(&FelderaDialect, sql)
                .tokenize_with_location()
                .unwrap();
            assert_eq!(tokens(sql).unwrap(), input);
        }
    }
}
