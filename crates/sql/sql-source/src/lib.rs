//! Compiler source coordinates are one-based inclusive UTF-16 offsets.

#![forbid(unsafe_code)]

mod decimal;
#[cfg(feature = "decimal-casts")]
pub mod decimal_cast;
pub mod numeric_text;
pub mod temporal_text;
pub use decimal::{ascii_decimal_characters, java_decimal_digit};

use serde::{Deserialize, Serialize};
use std::fmt::Write;

/// Strict and reserved identifiers in the Rust editions used by generated pipelines.
pub fn is_rust_reserved(name: &str) -> bool {
    matches!(
        name,
        "_" | "as"
            | "break"
            | "const"
            | "continue"
            | "crate"
            | "else"
            | "enum"
            | "extern"
            | "false"
            | "fn"
            | "for"
            | "if"
            | "impl"
            | "in"
            | "let"
            | "loop"
            | "match"
            | "mod"
            | "move"
            | "mut"
            | "pub"
            | "ref"
            | "return"
            | "self"
            | "Self"
            | "static"
            | "struct"
            | "super"
            | "trait"
            | "true"
            | "type"
            | "unsafe"
            | "use"
            | "where"
            | "while"
            | "async"
            | "await"
            | "dyn"
            | "abstract"
            | "become"
            | "box"
            | "do"
            | "final"
            | "macro"
            | "override"
            | "priv"
            | "typeof"
            | "unsized"
            | "virtual"
            | "yield"
            | "try"
            | "gen"
    )
}

/// Source lines used by the SQL parser. Keep an empty final line for EOF anchors.
pub fn source_lines(text: &str) -> impl Iterator<Item = &str> {
    let mut rest = Some(text);
    std::iter::from_fn(move || {
        let text = rest.take()?;
        let Some(end) = text.find(['\r', '\n']) else {
            return Some(text);
        };
        let separator = if text[end..].starts_with("\r\n") {
            2
        } else {
            1
        };
        rest = Some(&text[end + separator..]);
        Some(&text[..end])
    })
}

/// Parser character columns and the original lines used for diagnostic snippets.
pub struct SourceIndex<'a> {
    lines: Vec<&'a str>,
    columns: Vec<LineColumns>,
}

struct LineColumns {
    characters: usize,
    supplementary: Vec<usize>,
}

impl<'a> SourceIndex<'a> {
    pub fn new(text: &'a str) -> Self {
        Self::from_lines(source_lines(text))
    }

    pub fn from_lines(lines: impl Iterator<Item = &'a str>) -> Self {
        let (lines, columns) = lines
            .map(|text| {
                let mut characters = text.len();
                let mut supplementary = Vec::new();
                if !text.is_ascii() {
                    characters = 0;
                    for c in text.chars() {
                        if c.len_utf16() == 2 {
                            supplementary.push(characters);
                        }
                        characters += 1;
                    }
                }
                (
                    text,
                    LineColumns {
                        characters,
                        supplementary,
                    },
                )
            })
            .unzip();
        Self { lines, columns }
    }

    pub fn lines(&self) -> &[&'a str] {
        &self.lines
    }

    fn line(&self, number: u64) -> Option<&LineColumns> {
        self.columns
            .get(usize::try_from(number.checked_sub(1)?).ok()?)
    }

    fn offset(&self, (number, column): (u64, u64)) -> Option<(i32, i32)> {
        let line = self.line(number)?;
        let chars = usize::try_from(column.checked_sub(1)?).ok()?;
        if chars > line.characters {
            return None;
        }
        let units = chars + line.supplementary.partition_point(|&index| index < chars);
        Some((i32::try_from(number).ok()?, i32::try_from(units).ok()?))
    }
}

/// Matches Character.isWhitespace on the Java compiler's UTF-16 input.
pub fn java_whitespace(c: char) -> bool {
    matches!(c, '\t'..='\r' | '\u{1c}'..='\u{20}' | '\u{1680}' |
            '\u{2000}'..='\u{2006}' | '\u{2008}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{205f}' | '\u{3000}')
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, Eq, Ord, PartialEq, PartialOrd)]
pub struct SourceRange {
    pub start_line_number: i32,
    pub start_column: i32,
    pub end_line_number: i32,
    pub end_column: i32,
}

impl SourceRange {
    pub fn is_valid(self) -> bool {
        self.start_line_number > 0
            && self.start_column > 0
            && self.end_line_number > 0
            && self.end_column > 0
    }

    /// Convert one-based UTF-16 columns with an exclusive end, as supplied by
    /// Calcite's parser for a decoded literal.
    pub fn from_utf16_span(start: (u64, u64), end: (u64, u64)) -> Option<Self> {
        let range = Self {
            start_line_number: start.0.try_into().ok()?,
            start_column: start.1.try_into().ok()?,
            end_line_number: end.0.try_into().ok()?,
            end_column: end.1.checked_sub(1)?.try_into().ok()?,
        };
        (range.is_valid() && start < end).then_some(range)
    }

    /// Convert a parser span with one-based character columns and an exclusive end.
    pub fn from_character_span(
        lines: &SourceIndex,
        start: (u64, u64),
        end: (u64, u64),
    ) -> Option<Self> {
        let (start_line_number, start_offset) = lines.offset(start)?;
        // An exclusive end at the start of a later line includes the previous
        // newline. The compiler represents it one UTF-16 unit past that line.
        let (end_line_number, end_offset) = if end.0 > start.0 && end.1 == 1 {
            let line = end.0.checked_sub(1)?;
            let columns = lines.line(line)?;
            (
                i32::try_from(line).ok()?,
                i32::try_from(columns.characters + columns.supplementary.len())
                    .ok()?
                    .checked_add(1)?,
            )
        } else {
            lines.offset(end)?
        };
        if (end_line_number, end_offset) < (start_line_number, start_offset) {
            return None;
        }
        let start_column = start_offset.checked_add(1)?;
        let end_column = if start == end {
            start_column
        } else {
            end_offset
        };
        Some(Self {
            start_line_number,
            start_column,
            end_line_number,
            end_column,
        })
    }

    /// Decorate the named source lines using the compiler's public snippet format.
    pub fn snippet(self, lines: &[&str]) -> Result<String, &'static str> {
        self.render_snippet(lines, None)
    }

    /// A decoded SQL literal uses its own line and column coordinates. Its
    /// underline can extend past the corresponding line of the outer SQL.
    pub fn decoded_literal_snippet(self, lines: &[&str]) -> Result<String, &'static str> {
        // Each input byte advances at most one eight-column tab stop.
        let max_column = lines
            .iter()
            .map(|line| line.len())
            .max()
            .unwrap_or(0)
            .saturating_mul(8)
            .saturating_add(1);
        self.render_snippet(lines, Some(max_column))
    }

    fn render_snippet(
        self,
        lines: &[&str],
        max_column: Option<usize>,
    ) -> Result<String, &'static str> {
        let mut text = String::new();
        if !self.is_valid() {
            return Ok(text);
        }
        let first = self.start_line_number as usize - 1;
        let last = self.end_line_number as usize - 1;
        if first == last && first >= lines.len() {
            return Ok(text);
        }
        if first >= lines.len() || last < first || last > lines.len() {
            return Err("invalid line range in checkpoint diagnostic");
        }
        let append_line = |output: &mut String, index: usize| {
            writeln!(output, "{:5}|{}", index + 1, lines[index]).expect("string write");
        };
        if first == last {
            let column = self.start_column as usize - 1;
            let end = self.end_column as usize;
            // Calcite columns are UTF-16 code units, inclusive, with one extra
            // position at end-of-line. Check the range before allocating padding.
            if end <= column
                || end > max_column.unwrap_or_else(|| lines[first].encode_utf16().count() + 1)
            {
                return Err("invalid column range in checkpoint diagnostic");
            }
            if first > 0 && first + 1 == lines.len() {
                append_line(&mut text, first - 1);
            }
            append_line(&mut text, first);
            text.extend(std::iter::repeat_n(' ', column + 6));
            text.extend(std::iter::repeat_n('^', end - column));
            text.push('\n');
            if first + 1 < lines.len() {
                append_line(&mut text, first + 1);
            }
        } else {
            let last = last.min(lines.len() - 1);
            if last - first < 5 {
                for index in first..=last {
                    append_line(&mut text, index);
                }
            } else {
                append_line(&mut text, first);
                append_line(&mut text, first + 1);
                text.push_str("      ...\n");
                append_line(&mut text, last);
            }
        }
        Ok(text)
    }
}

#[cfg(test)]
mod tests {
    use super::{SourceIndex, SourceRange};

    #[test]
    fn converts_supplementary_characters_to_inclusive_utf16_columns() {
        let lines = ["🌱abc"];
        let index = SourceIndex::from_lines(lines.iter().copied());
        let range = SourceRange::from_character_span(&index, (1, 2), (1, 4)).unwrap();
        assert_eq!((range.start_column, range.end_column), (3, 4));
        assert_eq!(range.snippet(&lines).unwrap(), "    1|🌱abc\n        ^^\n");
        assert!(SourceRange::from_character_span(&index, (1, 7), (1, 8)).is_none());
    }

    #[test]
    fn span_ending_at_next_line_includes_the_newline() {
        let lines = ["🌱", "abc"];
        for lines in [&lines[..], &lines[..1]] {
            let index = SourceIndex::from_lines(lines.iter().copied());
            let range = SourceRange::from_character_span(&index, (1, 1), (2, 1)).unwrap();
            assert_eq!((range.end_line_number, range.end_column), (1, 3));
            assert!(range.snippet(lines).unwrap().contains("^^^"));
        }
    }

    #[test]
    fn indexed_ranges_across_mixed_line_endings() {
        let lines = SourceIndex::new("a🌱é\r\n中𐐷z\r\n\rx\n");
        let range = |start, end| {
            SourceRange::from_character_span(&lines, start, end).map(|r| {
                (
                    r.start_line_number,
                    r.start_column,
                    r.end_line_number,
                    r.end_column,
                )
            })
        };
        assert_eq!(range((1, 3), (2, 3)), Some((1, 4, 2, 3)));
        assert_eq!(range((2, 2), (3, 1)), Some((2, 2, 2, 5)));
        assert_eq!(range((3, 1), (4, 1)), Some((3, 1, 3, 1)));
        assert_eq!(range((5, 1), (5, 1)), Some((5, 1, 5, 1)));
        assert_eq!(range((2, 5), (3, 1)), None);
        assert_eq!(range((2, 1), (1, 2)), None);
    }

    #[test]
    fn long_multiline_snippets_show_the_first_two_and_last_lines() {
        let lines = ["a", "b", "c", "d", "e", "f", "g"];
        let index = SourceIndex::from_lines(lines.iter().copied());
        let range = SourceRange::from_character_span(&index, (1, 1), (7, 2)).unwrap();
        assert_eq!(
            range.snippet(&lines).unwrap(),
            "    1|a\n    2|b\n      ...\n    7|g\n"
        );
    }
}
