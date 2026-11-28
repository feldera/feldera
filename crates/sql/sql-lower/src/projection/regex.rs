//! Compile-time warnings for literal regex arguments, following Java's RustRegexChecker.

use crate::source_table::expression_range;
use feldera_sql_rel_model::{
    expression_objects::{ObjectKind, ObjectPosition},
    expressions::ExprId,
    literals::LiteralValue,
    program::Program,
    types::TypeKind,
};
use serde_json::{Value, json};

pub(super) fn check_pattern(
    program: &Program,
    id: ExprId,
    call: &ObjectPosition,
    context: &Value,
    messages: &mut Vec<Value>,
) {
    let pattern = &program.expressions.expressions[id.0 as usize];
    let literal = match &pattern.kind {
        ObjectKind::Literal { literal } => literal,
        _ => match program.non_bmp_literal_input(id) {
            Some((_, literal)) => literal,
            None => return,
        },
    };
    let (kind, message, position) = match &literal.value {
        LiteralValue::Character { value } => {
            let Some(problem) = unsupported_construct(value) else {
                return;
            };
            (
                "Unsupported regular expression feature",
                format!("Pattern '{value}' contains {problem}"),
                call,
            )
        }
        LiteralValue::Null {}
            if matches!(
                program.table.type_table.types[pattern.ty.0 as usize].kind,
                TypeKind::Null {}
            ) =>
        {
            let position = match &pattern.position {
                ObjectPosition::Absent {} => call,
                position => position,
            };
            ("Suspicious argument", "Regular expression argument expression should have type CHAR, but it has type NULL".to_owned(), position)
        }
        _ => return,
    };
    messages.push(json!({
        "warning": true, "continuation": false, "type": kind, "message": message,
        "context": context, "range": expression_range(position)
    }));
}

const UNCLOSED_GROUP: &str = "an unclosed group";

/// The reference warns on a subset of invalid patterns. It skips verbose
/// mode, whose whitespace and comment rules would change the scan.
fn unsupported_construct(pattern: &str) -> Option<String> {
    if pattern.match_indices("(?").any(|(i, _)| {
        pattern[i + 2..]
            .bytes()
            .take_while(|b| b.is_ascii_alphabetic() || *b == b'-')
            .any(|b| b == b'x')
    }) {
        return None;
    }
    let mut rest = pattern;
    let mut groups = 0;
    let mut classes = 0;
    let mut at_start = true;
    while let Some(ch) = rest.chars().next() {
        rest = &rest[ch.len_utf8()..];
        match ch {
            '\\' => {
                let Some(escaped) = rest.chars().next() else {
                    return Some("a trailing backslash".into());
                };
                rest = &rest[escaped.len_utf8()..];
                if escaped.is_ascii_digit() {
                    return Some(format!("the backreference or octal escape '\\{escaped}'"));
                }
                if !escaped.is_ascii()
                    || escaped.is_ascii_alphabetic() && !"aftnrvxuUpPdDsSwWAzbB".contains(escaped)
                {
                    return Some(format!("the escape sequence '\\{escaped}'"));
                }
                if let Some(braced) = rest.strip_prefix('{') {
                    let boundary = escaped == 'b'
                        && braced.starts_with(|c: char| c.is_ascii_alphabetic() || c == '-');
                    if boundary || "xuUpP".contains(escaped) {
                        rest = braced.split_once('}')?.1;
                    }
                }
                at_start = false;
            }
            '[' => {
                classes += 1;
                rest = rest.strip_prefix('^').unwrap_or(rest);
                rest = rest.strip_prefix(']').unwrap_or(rest);
                at_start = false;
            }
            ']' if classes > 0 => classes -= 1,
            _ if classes > 0 => {}
            '(' => {
                if let Some(after) = rest.strip_prefix('?') {
                    match group_opener(after) {
                        Ok((remaining, opens)) => {
                            rest = remaining;
                            groups += usize::from(opens);
                        }
                        Err(reason) => return Some(reason),
                    }
                } else {
                    groups += 1;
                }
                at_start = true;
            }
            ')' => {
                if groups == 0 {
                    return Some("an unmatched ')'".into());
                }
                groups -= 1;
                at_start = false;
            }
            '|' => at_start = true,
            '*' | '+' | '?' | '{' if at_start => {
                return Some(format!("the quantifier '{ch}' with nothing to repeat"));
            }
            '{' => match counted_repetition(rest) {
                Ok(remaining) => rest = remaining,
                Err(reason) => return Some(reason),
            },
            _ => at_start = false,
        }
    }
    if classes > 0 {
        Some("an unclosed character class".into())
    } else {
        (groups > 0).then(|| UNCLOSED_GROUP.into())
    }
}

/// Return the suffix following a group opener and whether it has a body.
/// A flag-only group consumes its closing parenthesis here.
fn group_opener(after: &str) -> Result<(&str, bool), String> {
    for (prefix, kind) in [
        ("<=", "look-behind"),
        ("<!", "look-behind"),
        ("=", "look-ahead"),
        ("!", "look-ahead"),
        (">", "atomic group"),
        ("#", "comment group"),
        ("|", "branch reset group"),
        ("(", "conditional group"),
    ] {
        if after.starts_with(prefix) {
            return Err(format!("the {kind} '(?{prefix}'"));
        }
    }
    if after.starts_with('<') || after.starts_with("P<") {
        return after
            .split_once('>')
            .map(|(_, rest)| (rest, true))
            .ok_or_else(|| UNCLOSED_GROUP.into());
    }
    if let Some(suffix) = after.strip_prefix('P') {
        let next = suffix.chars().next().ok_or(UNCLOSED_GROUP)?;
        return Err(format!("the group syntax '(?P{next}'"));
    }
    let remaining = after.trim_start_matches(|c: char| "imsUuxR-".contains(c));
    let terminator = remaining.chars().next().ok_or(UNCLOSED_GROUP)?;
    match terminator {
        ':' | ')' => Ok((&remaining[1..], terminator == ':')),
        _ => Err(format!(
            "the group syntax '(?{}'",
            &after[..after.len() - remaining.len() + terminator.len_utf8()]
        )),
    }
}

fn counted_repetition(after: &str) -> Result<&str, String> {
    let malformed = |text: &str| format!("the malformed counted repetition '{{{text}'");
    let Some((bounds, remaining)) = after.split_once('}') else {
        return Err(malformed(after));
    };
    let bad_bounds = || malformed(&after[..=bounds.len()]);
    // Java also trims the four ASCII information separators.
    let trim = |c: char| c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c);
    let parse = |text: &str| {
        let digits = text.trim_matches(trim);
        digits
            .bytes()
            .all(|c| c.is_ascii_digit())
            .then(|| digits.parse::<u32>().ok())
            .flatten()
    };
    let (lower, upper) = bounds.split_once(',').unwrap_or((bounds, ""));
    let lower = parse(lower).ok_or_else(bad_bounds)?;
    if !upper.trim_matches(trim).is_empty() && lower > parse(upper).ok_or_else(bad_bounds)? {
        return Err(format!(
            "the counted repetition '{{{bounds}}}', whose minimum exceeds its maximum"
        ));
    }
    Ok(remaining)
}
