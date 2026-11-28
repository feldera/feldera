//! Digit conversion for SQL literals and connector fields parsed as Java numbers.

use std::borrow::Cow;

/// Keep ASCII syntax and convert the decimal digits accepted by Java's UTF-16
/// numeric parsers. Callers validate punctuation, signs, and the numeric range.
pub fn ascii_decimal_characters(text: &str) -> Option<Cow<'_, str>> {
    if text.is_ascii() {
        Some(Cow::Borrowed(text))
    } else {
        text.chars()
            .map(decimal_character)
            .collect::<Option<String>>()
            .map(Cow::Owned)
    }
}

fn decimal_character(c: char) -> Option<char> {
    if c.is_ascii() {
        return Some(c);
    }
    char::from_digit(java_decimal_digit(c)?, 10)
}

/// Decimal value of one UTF-16 code unit under Java's Character.digit(char, 10).
pub fn java_decimal_digit(c: char) -> Option<u32> {
    if c.is_ascii() {
        return c.to_digit(10);
    }
    // Each non-ASCII decimal block in the reference JDK starts at one of these zeroes.
    const ZEROES: &[u16] = &[
        0x0660, 0x06f0, 0x07c0, 0x0966, 0x09e6, 0x0a66, 0x0ae6, 0x0b66, 0x0be6, 0x0c66, 0x0ce6,
        0x0d66, 0x0de6, 0x0e50, 0x0ed0, 0x0f20, 0x1040, 0x1090, 0x17e0, 0x1810, 0x1946, 0x19d0,
        0x1a80, 0x1a90, 0x1b50, 0x1bb0, 0x1c40, 0x1c50, 0xa620, 0xa8d0, 0xa900, 0xa9d0, 0xa9f0,
        0xaa50, 0xabf0, 0xff10,
    ];
    let unit = u16::try_from(u32::from(c)).ok()?;
    let index = ZEROES
        .partition_point(|zero| *zero <= unit)
        .checked_sub(1)?;
    let digit = u32::from(unit - ZEROES[index]);
    (digit < 10).then_some(digit)
}
