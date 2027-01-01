// Warn about missing docs, but not for item declared with `#[cfg(test)]`.
#![cfg_attr(not(test), warn(missing_docs))]

//! Decimal arithmetic.
//!
//! This crate primarily provides the [Fixed] type for decimal arithmetic with
//! precision and scale supplied as type parameters.  It also provides
//! [DynamicDecimal], which has 38 digits of precision and a dynamic scale.  The
//! latter is mainly provided for serialization and does not include much in the
//! way of arithmetic.
//!
//! # Features
//!
//! The following `cargo` features are provided:
//!
//! * `serde`: Implements [serde] traits for serializing and deserializing
//!   [Fixed] and [DynamicDecimal].
//!
//! * `rkyv`: Implements [rkyv] traits for serializing and deserializing [Fixed]
//!   and [DynamicDecimal].
//!
//! * `validation` (depends on `rkyv`): Implements [rkyv] traits for validation.
//!
//! * `size_of`: Implements [size_of] traits for measuring data sizes.
//!
//! * `dbsp` (depends on `serde`, `rkyv`, and `size_of`): Implements [DBSP]
//!   traits for [Fixed] and [DynamicDecimal].
//!
//! [rkyv]: https://rkyv.org/
//! [serde]: https://serde.rs/
//! [size_of]: https://docs.rs/size-of/latest/size_of/
//! [DBSP]: https://docs.rs/dbsp/latest/dbsp/

use std::{cmp::Ordering, io::Write, num::IntErrorKind};

use smallvec::{Array, SmallVec};

use crate::u256::I256;

#[cfg(feature = "dbsp")]
mod dbsp_impl;

#[cfg(feature = "serde")]
mod serde_impl;
mod u256;

#[cfg(feature = "rkyv")]
mod rkyv_impl;

mod dynamic;
pub use dynamic::DynamicDecimal;
pub use dynamic::UniformDecimal;

mod fixed;
pub use fixed::Fixed;

/// A maximum-precision `Fixed` with no decimal places.
pub type FixedInteger = Fixed<38, 0>;

fn debug_decimal(value: i128, s: usize, f: &mut std::fmt::Formatter) -> std::fmt::Result {
    let mut buf = SmallVec::<[u8; 64]>::new();
    write!(&mut buf, "{:01$}", value.unsigned_abs(), s + 1).unwrap();
    let d = buf.len() - s;
    while buf.len() > d && buf.ends_with(b"0") {
        buf.pop();
    }
    // SAFETY: `buf` contains only ASCII characters.
    let s = unsafe { str::from_utf8_unchecked(&buf) };
    let (integer, fraction) = s.split_at(d);
    let sign = if value < 0 { "-" } else { "" };
    write!(f, "{sign}{integer}")?;
    if !fraction.is_empty() {
        write!(f, ".{fraction}")?;
    }
    Ok(())
}

fn display_decimal(value: i128, s: usize, f: &mut std::fmt::Formatter) -> std::fmt::Result {
    let mut buf = SmallVec::<[u8; 64]>::new();
    write!(&mut buf, "{:01$}", value.abs(), s + 1).unwrap();
    debug_assert!(buf.len() > s);
    let decimals = if let Some(precision) = f.precision() {
        match precision.cmp(&s) {
            Ordering::Less => {
                let new_len = buf.len() - (s - precision);
                let mut discard = buf[new_len..].iter();
                enum Rounding {
                    Up,
                    Down,
                    Even,
                }
                impl Rounding {
                    fn round<A>(&self, s: &mut SmallVec<A>)
                    where
                        A: Array<Item = u8>,
                    {
                        let round_up = match self {
                            Rounding::Down => false,
                            Rounding::Up => true,
                            Rounding::Even => s.last().unwrap() % 2 == 1,
                        };
                        if round_up {
                            let mut nines = 0;
                            let c = loop {
                                match s.pop() {
                                    Some(b'9') => nines += 1,
                                    Some(c) => break c,
                                    None => break b'0',
                                }
                            };
                            s.push(c + 1);
                            for _ in 0..nines {
                                s.push(b'0');
                            }
                        }
                    }
                }
                let rounding = match discard.next().unwrap() {
                    b'0'..=b'4' => Rounding::Down,
                    b'5' => loop {
                        match discard.next() {
                            Some(b'0') => (),
                            Some(_) => break Rounding::Up,
                            None => break Rounding::Even,
                        }
                    },
                    b'6'..=b'9' => Rounding::Up,
                    _ => unreachable!(),
                };
                buf.truncate(new_len);
                rounding.round(&mut buf);
            }
            Ordering::Equal => (),
            Ordering::Greater => {
                for _ in s..precision {
                    buf.push(b'0');
                }
            }
        }
        precision
    } else {
        let mut decimals = s;
        while decimals > 0 && buf.ends_with(b"0") {
            buf.pop();
            decimals -= 1;
        }
        decimals
    };
    if decimals > 0 {
        buf.insert(buf.len() - decimals, b'.');
    }

    // SAFETY: `buf` contains only ASCII characters.
    f.pad_integral(value >= 0, "", unsafe { str::from_utf8_unchecked(&buf) })
}

/// The digits that [parse_decimal] dropped because they did not fit in `i128`,
/// relative to one unit in the last digit that it kept.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Dropped {
    /// No digits dropped, or all of them were zero.
    Zero,

    /// More than zero and less than 1/2.
    BelowHalf,

    /// Exactly 1/2.
    Half,

    /// More than 1/2.
    AboveHalf,
}

impl Dropped {
    /// Returns the new state after dropping digit `c`.
    fn push(this: Option<Self>, c: char) -> Self {
        match (this, c) {
            (None, '0') => Self::Zero,
            (None, '1'..='4') => Self::BelowHalf,
            (None, '5') => Self::Half,
            (None, _) => Self::AboveHalf,
            (Some(Self::Zero), '1'..='9') => Self::BelowHalf,
            (Some(Self::Half), '1'..='9') => Self::AboveHalf,
            (Some(this), _) => this,
        }
    }
}

/// Parses decimal string `s` into `(sig,exp,dropped)`, representing `sig *
/// 10**exp`, plus the digits that did not fit in `sig`.
///
/// The caller must round with `dropped` once, at the final scale.  Rounding
/// `sig` here and then again at the final scale would round twice.
///
/// Adds `scale` to the returned exponent, which is just a convenience.
fn parse_decimal(s: &str, scale: i32) -> Result<(i128, i32, Dropped), ParseDecimalError> {
    // Accumulate digits into `value`.  Adjust `exponent` such that the
    // parsed value is `value / 10**exponent`.
    let mut value = 0;
    let mut exponent = scale;

    let mut saw_dot = false;
    let mut saw_digit = false;

    let mut sign = None;
    enum Sign {
        Positive,
        Negative,
    }

    let mut dropped = None;

    let mut iter = s.chars();
    while let Some(c) = iter.next() {
        match c {
            '-' | '+' if sign.is_some() => return Err(ParseDecimalError::SyntaxError),
            '-' => {
                sign = Some(Sign::Negative);
            }
            '+' => {
                sign = Some(Sign::Positive);
            }
            '0'..='9' => {
                saw_digit = true;
                if value < i128::MAX / 10 {
                    value = value * 10 + (c as u8 - b'0') as i128;
                    if saw_dot {
                        exponent -= 1;
                    }
                } else {
                    dropped = Some(Dropped::push(dropped, c));
                    if !saw_dot {
                        exponent = exponent
                            .checked_add(1)
                            .ok_or(ParseDecimalError::OutOfRange)?;
                    }
                }
            }
            '.' => {
                if saw_dot {
                    return Err(ParseDecimalError::SyntaxError);
                }
                saw_dot = true;
            }
            'e' | 'E' => {
                if !saw_digit {
                    return Err(ParseDecimalError::SyntaxError);
                }
                let e: i32 = match iter.as_str().parse() {
                    Ok(e) => e,
                    Err(error) => {
                        return match error.kind() {
                            IntErrorKind::Zero => unreachable!(),
                            IntErrorKind::PosOverflow => {
                                if value != 0 {
                                    Err(ParseDecimalError::OutOfRange)
                                } else {
                                    Ok((0, 0, Dropped::Zero))
                                }
                            }
                            IntErrorKind::NegOverflow => Ok((0, 0, Dropped::Zero)),
                            _ => Err(ParseDecimalError::SyntaxError),
                        };
                    }
                };
                exponent = match exponent.checked_add(e) {
                    Some(exponent) => exponent,
                    None => {
                        if e > 0 && value != 0 {
                            return Err(ParseDecimalError::OutOfRange);
                        } else {
                            return Ok((0, 0, Dropped::Zero));
                        }
                    }
                };
                break;
            }
            _ => return Err(ParseDecimalError::SyntaxError),
        }
    }

    if !saw_digit {
        return Err(ParseDecimalError::SyntaxError);
    }
    let value = match sign {
        Some(Sign::Negative) => -value,
        _ => value,
    };
    Ok((value, exponent, dropped.unwrap_or(Dropped::Zero)))
}

/// Error that can be returned when parsing [Fixed] or [DynamicDecimal].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ParseDecimalError {
    /// Invalid syntax.
    SyntaxError,

    /// Out of valid range.
    ///
    /// Underflow is rounded to zero, so this error is only returned when the
    /// absolute value exceeds the type's range.
    OutOfRange,
}

impl std::fmt::Display for ParseDecimalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> Result<(), std::fmt::Error> {
        let message = match self {
            ParseDecimalError::OutOfRange => "Value out of range",
            ParseDecimalError::SyntaxError => "Syntax error in numeric value",
        };
        f.write_str(message)
    }
}

/// Error returned for operations that would produce an out-of-range result.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct OutOfRange;

impl std::fmt::Display for OutOfRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> Result<(), std::fmt::Error> {
        std::fmt::Display::fmt(&"Value out of range", f)
    }
}

/// Returns `10**exponent`, or `None` if `exponent > 38` (because the result
/// would be greater than `i128::MAX`).
const fn checked_pow10(exponent: u32) -> Option<i128> {
    10i128.checked_pow(exponent)
}

/// Returns `10**exponent`.
///
/// # Panic
///
/// Panics if `exponent > 38` (because the result would be greater than
/// `i128::MAX`).
pub const fn pow10(exponent: usize) -> i128 {
    10i128.checked_pow(exponent as u32).unwrap()
}

/// How to round values halfway between two integer.
#[derive(Copy, Clone, PartialEq, Eq)]
enum Halfway {
    /// Round away from zero.
    AwayFromZero,

    /// Round to even.
    Even,
}

fn round_inner(value: i128, scale: i32, n: i32, halfway: Halfway) -> Option<i128> {
    let position = scale.saturating_sub(n);
    if position <= 0 {
        Some(value)
    } else if position > 38 || value.abs() < 5 * pow10(position as usize - 1) {
        // `|value| <= i128::MAX < 5 * 10**38`, so `value` rounds to 0 at any
        // position over 38.
        Some(0)
    } else {
        let divisor = pow10(position as usize);
        let quotient = value / divisor;
        let remainder = value % divisor;
        let round_away_from_zero = match remainder.abs().cmp(&(divisor / 2)) {
            Ordering::Less => false,
            Ordering::Equal => match halfway {
                Halfway::AwayFromZero => true,
                Halfway::Even => (quotient % 2) != 0,
            },
            Ordering::Greater => true,
        };
        let rounded_quotient = if round_away_from_zero {
            quotient + value.signum()
        } else {
            quotient
        };
        // println!("quotient={quotient}, divisor={divisor}, remainder={remainder}, raz={round_away_from_zero}, rounded_quotient={rounded_quotient}");
        divisor.checked_mul(rounded_quotient)
    }
}

/// Returns `floor(x / y)`.  This is copied out of `i128::div_floor` in the
/// standard library, which is not yet stable.
const fn div_floor(x: i128, y: i128) -> i128 {
    let d = x / y;
    let r = x % y;

    // If the remainder is non-zero, we need to subtract one if the
    // signs of lhs and rhs differ, as this means we rounded upwards
    // instead of downwards. We do this branchlessly by creating a mask
    // which is all-ones iff the signs differ, and 0 otherwise. Then by
    // adding this mask (which corresponds to the signed value -1), we
    // get our correction.
    let correction = (x ^ y) >> (i128::BITS - 1);
    if r != 0 { d + correction } else { d }
}

/// Returns `ceil(x / y)`.  This is copied out of `i128::div_ceil` in the
/// standard library, which is not yet stable.
const fn div_ceil(x: i128, y: i128) -> i128 {
    let d = x / y;
    let r = x % y;

    // When remainder is non-zero we have a.div_ceil(b) == 1 + a.div_floor(b),
    // so we can re-use the algorithm from div_floor, just adding 1.
    let correction = 1 + ((x ^ y) >> (i128::BITS - 1));
    if r != 0 { d + correction } else { d }
}

/// Returns `(value * 10**shift) % divisor`, with the sign of `value`.
///
/// # Panic
///
/// Panics if `divisor` is zero or `shift > 38`.
fn scaled_rem(value: i128, shift: usize, divisor: i128) -> i128 {
    let factor = pow10(shift);
    let value = value % divisor;
    match value.checked_mul(factor) {
        Some(product) => product % divisor,
        None => {
            let product = I256::from_product(value, factor);
            // `|value| < |divisor|`, so the quotient is less than `factor`
            let quotient = product.narrowing_div(divisor).unwrap();
            let remainder = product + I256::from_product(-quotient, divisor);
            remainder.narrowing_div(1).unwrap()
        }
    }
}

/// Returns `value * 10**shift / divisor`, rounded toward zero, or `None` if it
/// is out of range for `i128`.
///
/// # Panic
///
/// Panics if `divisor` is zero or `shift > 76`.
fn scaled_div(value: i128, shift: usize, divisor: i128) -> Option<i128> {
    // Only powers of 10 up to 38 fit in `i128`, so a larger shift needs two
    // divisions.
    let first = shift.min(38);
    let quotient = I256::from_product(value, pow10(first)).narrowing_div(divisor)?;
    if shift == first {
        return Some(quotient);
    }
    let factor = pow10(shift - first);
    let remainder = scaled_rem(value, first, divisor);
    // `|remainder| < |divisor|`, so the second quotient is less than `factor`
    let fraction = I256::from_product(remainder, factor).narrowing_div(divisor)?;
    quotient.checked_mul(factor)?.checked_add(fraction)
}

/// Returns the `f64` closest to `value / 10**scale`.
fn decimal_to_f64(value: i128, scale: u32) -> f64 {
    // Integers up to `2**53` and powers of 10 up to `10**22` are exact in `f64`,
    // so only the division rounds.
    if value.unsigned_abs() <= 1 << 53 && scale <= 22 {
        return value as f64 / pow10(scale as usize) as f64;
    }
    let mut buf = SmallVec::<[u8; 64]>::new();
    write!(&mut buf, "{value}e-{scale}").unwrap();
    str::from_utf8(&buf).unwrap().parse().unwrap()
}

/// Returns `value * 10**exponent`, rounding to even if `exponent` is negative,
/// or `None` if the result would be out of range for `i128`.
fn i128_mul_pow10_round_even(value: i128, exponent: i32) -> Option<i128> {
    i128_mul_pow10_round_even_dropped(value, exponent, Dropped::Zero)
}

/// Like [i128_mul_pow10_round_even], but `value` is followed by the digits
/// that `dropped` describes, as returned by [parse_decimal].
fn i128_mul_pow10_round_even_dropped(value: i128, exponent: i32, dropped: Dropped) -> Option<i128> {
    if value == 0 {
        // The power of 10 may be out of range
        return Some(0);
    }
    Some(match exponent.cmp(&0) {
        Ordering::Less => {
            // Divide by a negative exponent.
            if let Some(divisor) = checked_pow10(exponent.unsigned_abs()) {
                // Round toward even.
                //
                // For negative `x` and positive `y`, `x / y` rounds toward 0
                // and `x % y` is zero or negative.
                debug_assert!(divisor >= 2);
                let quotient = value / divisor;
                let remainder = value % divisor;
                // `dropped` is less than one unit of `remainder`, so it only
                // matters to break a tie.
                let round_away_from_zero = match remainder.abs().cmp(&(divisor / 2)) {
                    Ordering::Less => false,
                    Ordering::Equal => dropped != Dropped::Zero || (quotient % 2) != 0,
                    Ordering::Greater => true,
                };
                if round_away_from_zero {
                    quotient + value.signum()
                } else {
                    quotient
                }
            } else {
                // `10**-exponent` is greater than `i128::MAX`.  The result
                // must be zero.
                0
            }
        }
        Ordering::Equal => {
            // Round to even with the dropped digits.  This cannot overflow,
            // because `parse_decimal` keeps `value.abs() <= i128::MAX - 8`.
            let round_away_from_zero = match dropped {
                Dropped::Zero | Dropped::BelowHalf => false,
                Dropped::Half => (value % 2) != 0,
                Dropped::AboveHalf => true,
            };
            if round_away_from_zero {
                value + value.signum()
            } else {
                value
            }
        }
        Ordering::Greater => {
            // Multiply by a positive exponent.  If `parse_decimal` dropped
            // digits, then `value.abs() >= i128::MAX / 10`, so the result
            // overflows or exceeds 38 digits anyway and `dropped` cannot matter.
            value.checked_mul(checked_pow10(exponent.cast_unsigned())?)?
        }
    })
}

/// This is a doc-test to check that trying to instantiate the value 1 for a
/// type that can't represent it properly fails, with an error like "all values
/// of Fixed::<S,P>::one() for S >= P have magnitude less than one"
///
/// ```compile_fail
/// use feldera_fxp::Fixed;
///
/// let _ = Fixed::<5,5>::ONE;
/// ```
fn _invalid_constant_test() {}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use crate::{DynamicDecimal, Fixed, ParseDecimalError};
    use std::fmt::Write;

    #[test]
    fn to_f64() {
        // Validated on Postgres
        for (text, expected) in [
            ("0", 0.0),
            ("0.545", 0.545),
            ("123456789.12", 123456789.12),
            ("-1234567.891", -1234567.891),
            ("12345678901.234567891", 12345678901.234568),
            ("-98765432109.876543211", -98765432109.87654),
            ("99999999999999999999.99", 1e20),
            // 2**53 + 1.5
            ("9007199254740993.5", 9007199254740994.0),
        ] {
            let fixed: Fixed<38, 18> = text.parse().unwrap();
            assert_eq!(f64::from(fixed), expected);
            let dynamic: DynamicDecimal = text.parse().unwrap();
            assert_eq!(f64::from(dynamic), expected);
        }

        // The values and scales around the limits of the exact division
        for value in [1, 7, (1 << 53) - 1, 1 << 53, (1 << 53) + 1, i128::MAX / 7] {
            for scale in [0, 1, 21, 22, 23, 38] {
                let expected: f64 = format!("{value}e-{scale}").parse().unwrap();
                assert_eq!(f64::from(DynamicDecimal::new(value, scale)), expected);
                assert_eq!(f64::from(DynamicDecimal::new(-value, scale)), -expected);
            }
        }
    }

    #[test]
    fn from_str() {
        for (s, expect) in [
            ("0", Ok(0.0)),
            ("0.", Ok(0.0)),
            (".0", Ok(0.0)),
            ("-0", Ok(-0.0)),
            ("+0", Ok(-0.0)),
            ("--0", Err(ParseDecimalError::SyntaxError)),
            ("-+0", Err(ParseDecimalError::SyntaxError)),
            ("0x", Err(ParseDecimalError::SyntaxError)),
            ("0e5x", Err(ParseDecimalError::SyntaxError)),
            ("1.23", Ok(1.23)),
            ("-1.23", Ok(-1.23)),
            ("+1.23", Ok(1.23)),
            ("99999999", Ok(9999_9999.0)),
            ("999999999", Err(ParseDecimalError::OutOfRange)),
            ("999999999E-1", Ok(9999_9999.9)),
            ("9999999999e-1", Err(ParseDecimalError::OutOfRange)),
            ("9999999999E-2", Ok(9999_9999.99)),
            ("99999999999e-2", Err(ParseDecimalError::OutOfRange)),
            // This fails to parse because `99999999.999` rounds up to
            // `100000000000`, which is out of range.
            ("99999999999e-3", Err(ParseDecimalError::OutOfRange)),
            // But with a `1` at the end rounds down, so it stays in range.
            ("99999999991e-3", Ok(9999_9999.99)),
            // This value overflows the range of `i128` as an integer, so it
            // triggers the case where we stop accepting digits and simply
            // adjust the exponent instead.
            (
                "111111111111111111111111111111111111111111e-34",
                Ok(1111_1111.11),
            ),
            // This value overflows the range of `i128` in the fraction, so it
            // triggers the case where we stop accepting digits and simply
            // adjust the exponent instead.
            (
                "1.23456788901234567890123456789012345678890123456",
                Ok(1.23),
            ),
            // This value positively overflows the exponent.
            ("1e999999999999999", Err(ParseDecimalError::OutOfRange)),
            // This value positively overflows the exponent but the value is 0.
            ("0e999999999999999", Ok(0.0)),
            // The value is 0 but the power of 10 does not fit in `i128`.
            ("0e39", Ok(0.0)),
            ("-0.0e2147483647", Ok(0.0)),
            // This value negatively overflows the exponent.
            ("1e-999999999999999", Ok(0.0)),
            // This value overflows the range of `i128` as an integer, which
            // starts adjusting the exponent, and then it overflows the exponent
            // with `e`.
            (
                "111111111111111111111111111111111111111111e2147483644",
                Err(ParseDecimalError::OutOfRange),
            ),
            // This value adjusts the exponent downward, and then it negatively
            // overflows the exponent with `e`.
            (
                ".1111111111111111111111111111111111111111e-2147483648",
                Ok(0.0),
            ),
            ("123e5", Ok(12_300_000.0)),
            ("123E4", Ok(1_230_000.0)),
            ("123e3", Ok(123_000.0)),
            ("123e2", Ok(12_300.0)),
            ("123e1", Ok(1_230.0)),
            ("123e0", Ok(123.0)),
            ("123e-1", Ok(12.3)),
            ("123e-2", Ok(1.23)),
            (".123", Ok(0.12)),
            (".124", Ok(0.12)),
            (".125", Ok(0.12)),
            (".126", Ok(0.13)),
            (".133", Ok(0.13)),
            (".134", Ok(0.13)),
            (".135", Ok(0.14)),
            (".136", Ok(0.14)),
        ] {
            println!("{s}: {:?}", s.parse::<F>());
            assert_eq!(s.parse::<F>(), expect.map(f));
        }

        // Rounding past 38 digits of precision.
        //
        // These numbers have 38 digits before the decimal point.
        fn p(s: &str) -> String {
            s.parse::<Fixed<38, 0>>().unwrap().to_string()
        }
        assert_eq!(
            p("20000000000000000000000000000000000000.4"),
            "20000000000000000000000000000000000000"
        );
        assert_eq!(
            p("20000000000000000000000000000000000000.5"),
            "20000000000000000000000000000000000000"
        );
        assert_eq!(
            p("20000000000000000000000000000000000000.50000000000000000000000000000000000000"),
            "20000000000000000000000000000000000000"
        );
        assert_eq!(
            p("20000000000000000000000000000000000000.500000000000000000000000000000000000001"),
            "20000000000000000000000000000000000001"
        );
        assert_eq!(
            p("20000000000000000000000000000000000000.6"),
            "20000000000000000000000000000000000001"
        );
        assert_eq!(
            p("19999999999999999999999999999999999999.4"),
            "19999999999999999999999999999999999999"
        );
        assert_eq!(
            p("19999999999999999999999999999999999999.5"),
            "20000000000000000000000000000000000000"
        );
        assert_eq!(
            p("19999999999999999999999999999999999999.500000000000"),
            "20000000000000000000000000000000000000"
        );
        assert_eq!(
            p("19999999999999999999999999999999999999.5000000000001"),
            "20000000000000000000000000000000000000"
        );
        assert_eq!(
            p("19999999999999999999999999999999999999.6"),
            "20000000000000000000000000000000000000"
        );

        // Additional cases from issue 8550.
        assert_eq!(
            "0.234567890123456789012345678901234567896"
                .parse::<Fixed<38, 38>>()
                .unwrap()
                .to_string(),
            "0.2345678901234567890123456789012345679"
        );
        assert_eq!(
            p("99999999999999999999999999999999999999.4"),
            "99999999999999999999999999999999999999"
        );
        assert_eq!(
            "99999999999999999999999999999999999999.5".parse::<Fixed<38, 0>>(),
            Err(ParseDecimalError::OutOfRange)
        );
        assert_eq!(
            "99999999999999999999999999999999999999.6".parse::<Fixed<38, 0>>(),
            Err(ParseDecimalError::OutOfRange)
        );

        // Round only once, at the final scale, even when digits do not fit
        // in `i128`.  Each of these has more than 39 significant digits.
        fn q(s: &str) -> String {
            s.parse::<Fixed<10, 0>>().unwrap().to_string()
        }
        let nines = "9".repeat(45);
        let zeros = "0".repeat(45);
        // Rounding the kept digits up to 1.5 first, then to even, gives 2.
        assert_eq!(q(&format!("1.4{nines}")), "1");
        assert_eq!(q(&format!("-1.4{nines}")), "-1");
        // A non-zero dropped digit breaks a tie at the final scale.
        assert_eq!(q(&format!("2.5{zeros}1")), "3");
        assert_eq!(q(&format!("-2.5{zeros}1")), "-3");
        assert_eq!(q(&format!("0.5{zeros}1")), "1");
        // Dropped zeros do not break a tie.
        assert_eq!(q(&format!("2.5{zeros}")), "2");
    }

    #[test]
    fn debug() {
        fn test<const P: usize, const S: usize>(fixed: Fixed<P, S>, expect: &str) {
            assert_eq!(format!("{fixed:?}"), expect);
            let dynamic = DynamicDecimal::from(fixed);
            assert_eq!(format!("{dynamic:?}"), expect);
        }
        test(Fixed::<20, 7>::try_from(0).unwrap(), "0");
        test(Fixed::<20, 7>::try_from(5).unwrap(), "5");
        test(Fixed::<20, 7>::try_from(-5).unwrap(), "-5");
        test(Fixed::<20, 7>::try_from(10).unwrap(), "10");
        test(Fixed::<20, 7>::try_from(0.0001).unwrap(), "0.0001");
        test(Fixed::<20, 7>::try_from(-0.0001).unwrap(), "-0.0001");
        test(Fixed::<20, 7>::try_from(1.0001).unwrap(), "1.0001");
        test(Fixed::<20, 7>::try_from(-1.0001).unwrap(), "-1.0001");
        test(Fixed::<20, 7>::try_from(1.682501).unwrap(), "1.682501");
        test(Fixed::<20, 4>::try_from(1.6825).unwrap(), "1.6825");
        test(Fixed::<20, 6>::try_from(1.995670).unwrap(), "1.99567");
        test(Fixed::<20, 6>::try_from(0.995670).unwrap(), "0.99567");
        test(Fixed::<6, 6>::try_from(0.995670).unwrap(), "0.99567");

        test(Fixed::<20, 7>::try_from(-1.682501).unwrap(), "-1.682501");
        test(Fixed::<20, 4>::try_from(-1.6825).unwrap(), "-1.6825");
        test(Fixed::<20, 6>::try_from(-1.995670).unwrap(), "-1.99567");
        test(Fixed::<20, 6>::try_from(-0.995670).unwrap(), "-0.99567");
    }

    #[test]
    fn display() {
        fn test<const P: usize, const S: usize>(fixed: Fixed<P, S>, expect: &str) {
            let mut s = String::new();
            write!(&mut s, "{fixed}").unwrap();
            for precision in 0..=S + 1 {
                write!(&mut s, " {fixed:.0$}", precision).unwrap();
            }
            assert_eq!(s, expect);

            let dynamic = DynamicDecimal::from(fixed);
            let mut s = String::new();
            write!(&mut s, "{dynamic}").unwrap();
            for precision in 0..=S + 1 {
                write!(&mut s, " {dynamic:.0$}", precision).unwrap();
            }
            assert_eq!(s, expect);
        }

        test(
            Fixed::<20, 7>::try_from(0.0001).unwrap(),
            "0.0001 0 0.0 0.00 0.000 0.0001 0.00010 0.000100 0.0001000 0.00010000",
        );
        test(
            Fixed::<20, 7>::try_from(-0.0001).unwrap(),
            "-0.0001 -0 -0.0 -0.00 -0.000 -0.0001 -0.00010 -0.000100 -0.0001000 -0.00010000",
        );
        test(
            Fixed::<20, 7>::try_from(1.0001).unwrap(),
            "1.0001 1 1.0 1.00 1.000 1.0001 1.00010 1.000100 1.0001000 1.00010000",
        );
        test(
            Fixed::<20, 7>::try_from(-1.0001).unwrap(),
            "-1.0001 -1 -1.0 -1.00 -1.000 -1.0001 -1.00010 -1.000100 -1.0001000 -1.00010000",
        );
        test(
            Fixed::<20, 7>::try_from(1.682501).unwrap(),
            "1.682501 2 1.7 1.68 1.683 1.6825 1.68250 1.682501 1.6825010 1.68250100",
        );
        test(
            Fixed::<20, 4>::try_from(1.6825).unwrap(),
            "1.6825 2 1.7 1.68 1.682 1.6825 1.68250",
        );
        test(
            Fixed::<20, 6>::try_from(1.995670).unwrap(),
            "1.99567 2 2.0 2.00 1.996 1.9957 1.99567 1.995670 1.9956700",
        );
        test(
            Fixed::<20, 6>::try_from(0.995670).unwrap(),
            "0.99567 1 1.0 1.00 0.996 0.9957 0.99567 0.995670 0.9956700",
        );
        test(
            Fixed::<6, 6>::try_from(0.995670).unwrap(),
            "0.99567 1 1.0 1.00 0.996 0.9957 0.99567 0.995670 0.9956700",
        );

        test(
            Fixed::<20, 7>::try_from(-1.682501).unwrap(),
            "-1.682501 -2 -1.7 -1.68 -1.683 -1.6825 -1.68250 -1.682501 -1.6825010 -1.68250100",
        );
        test(
            Fixed::<20, 4>::try_from(-1.6825).unwrap(),
            "-1.6825 -2 -1.7 -1.68 -1.682 -1.6825 -1.68250",
        );
        test(
            Fixed::<20, 6>::try_from(-1.995670).unwrap(),
            "-1.99567 -2 -2.0 -2.00 -1.996 -1.9957 -1.99567 -1.995670 -1.9956700",
        );
        test(
            Fixed::<20, 6>::try_from(-0.995670).unwrap(),
            "-0.99567 -1 -1.0 -1.00 -0.996 -0.9957 -0.99567 -0.995670 -0.9956700",
        );
    }

    type F = Fixed<10, 2>;
    fn f(n: f64) -> F {
        Fixed::try_from(n).unwrap()
    }
}
