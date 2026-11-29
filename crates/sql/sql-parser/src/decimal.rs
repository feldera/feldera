//! Exact spelling of Calcite DECIMAL string literals.
use feldera_sql_source::ascii_decimal_characters;

/// Parse a quoted decimal's contents and return the plain spelling used to
/// derive its SQL type. The parser's 10,000-digit bound precedes expansion of
/// scientific notation. The binder checks the narrower SQL type range.
pub fn plain_decimal(text: &str) -> Option<String> {
    let text = text.trim_matches(' ');
    let ascii = ascii_decimal_characters(text)?;
    let (mantissa, exponent) = match ascii.split_once(['e', 'E']) {
        Some((mantissa, power)) => (mantissa, power.parse::<i32>().ok()?),
        None => (ascii.as_ref(), 0),
    };
    let unsigned = mantissa.strip_prefix(['-', '+']).unwrap_or(mantissa);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if whole.is_empty() && fraction.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let coefficient = format!("{whole}{fraction}");
    let significant = coefficient.trim_start_matches('0');
    let digits = if significant.is_empty() {
        "0"
    } else {
        significant
    };
    let scale = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
    if digits.len().checked_add(scale.unsigned_abs() as usize)? > 10_000 {
        return None;
    }
    let mut plain = String::new();
    if mantissa.starts_with('-') && digits != "0" {
        plain.push('-');
    }
    if scale <= 0 {
        plain.push_str(digits);
        if digits != "0" {
            plain.extend(std::iter::repeat_n('0', scale.unsigned_abs() as usize));
        }
    } else if (scale as usize) < digits.len() {
        let (whole, fraction) = digits.split_at(digits.len() - scale as usize);
        plain.push_str(whole);
        plain.push('.');
        plain.push_str(fraction);
    } else {
        plain.push_str("0.");
        plain.extend(std::iter::repeat_n('0', scale as usize - digits.len()));
        plain.push_str(digits);
    }
    Some(plain)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoted_decimals_preserve_scale_and_check_expanded_size() {
        for (text, expected) in [
            (" +００۱.٢٠e+１ ", "12.0"),
            ("-0.00", "0.00"),
            ("-0e10", "0"),
            ("-.005", "-0.005"),
            ("0.4e1", "4"),
        ] {
            assert_eq!(plain_decimal(text).as_deref(), Some(expected), "{text}");
        }
        assert_eq!(plain_decimal("9e9999").unwrap().len(), 10_000);
        for text in ["9e10000", "3e2147483648", ".", " + ", "1.0.0", "𝟜", "1_2"] {
            assert!(plain_decimal(text).is_none(), "{text}");
        }
    }
}

#[cfg(test)]
mod token_tests {
    use crate::{emit_statements, parse, source_tokens};
    use sqlparser_064::tokenizer::Token;

    #[test]
    fn numbers_win_ties_with_digit_leading_identifiers() {
        for (sql, expected) in [
            ("1e2", vec![Token::Number("1e2".into(), false)]),
            ("1e2x", vec![Token::make_word("1e2x", None)]),
            ("0xAF", vec![Token::make_word("0xAF", None)]),
            ("0L", vec![Token::make_word("0L", None)]),
            ("1e+", vec![Token::make_word("1e", None), Token::Plus]),
            (
                "1e-2x",
                vec![
                    Token::Number("1e-2".into(), false),
                    Token::make_word("x", None),
                ],
            ),
            (
                ".1x",
                vec![
                    Token::Number(".1".into(), false),
                    Token::make_word("x", None),
                ],
            ),
        ] {
            let actual: Vec<_> = source_tokens(sql)
                .unwrap()
                .into_iter()
                .map(|t| t.token)
                .collect();
            assert_eq!(actual, expected, "{sql}");
        }
    }

    #[test]
    fn dollars_in_names_and_collations_follow_longest_token_rules() {
        for sql in [
            "SELECT $1, $$, $$name$$, a$b FROM $events",
            "SELECT eventtime BETWEEN $__timefrom() AND $__timeto() FROM spans",
            "SELECT t. $name, t. a$b FROM t",
            "CREATE TABLE $x($y INT)",
            "SELECT /*+ $hint */ 1",
        ] {
            let formatted = emit_statements(&parse(sql).unwrap()).unwrap();
            assert_eq!(
                emit_statements(&parse(&formatted[0]).unwrap()).unwrap(),
                formatted
            );
        }
        for sql in [
            "SELECT $",
            "SELECT t.$name",
            "SELECT a-b$en_US",
            "CREATE TABLE ?(x INT)",
        ] {
            assert!(parse(sql).is_err(), "{sql}");
        }
        for (sql, expected) in [
            ("t.$en1", "t.$en"),
            ("t.x$12$en", "t.x$12$en"),
            ("UTF-8$en_US$primary", "UTF-8$en_US$primary"),
            ("a.b:c-d$e$f2", "a.b:c-d$e$f2"),
        ] {
            assert_eq!(
                source_tokens(sql).unwrap()[0].token,
                Token::CollationName(expected.to_owned())
            );
        }
        assert_eq!(source_tokens("...").unwrap()[0].token, Token::DoublePeriod);
    }

    #[test]
    fn formatting_preserves_digit_leading_parts_of_qualified_names() {
        for sql in [
            "SELECT a. 001abc FROM t",
            "SELECT * FROM a. 1e2x",
            "CREATE TABLE a. 1L (x INT)",
        ] {
            let formatted = emit_statements(&parse(sql).unwrap()).unwrap();
            assert_eq!(
                emit_statements(&parse(&formatted[0]).unwrap()).unwrap(),
                formatted
            );
        }
        for sql in ["SELECT a.001abc", "SELECT a.1e+3", "SELECT * FROM a.1L"] {
            assert!(parse(sql).is_err(), "{sql}");
        }
    }
}
