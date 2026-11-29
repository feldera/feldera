//! Decimal conversions shared by SQL assignment validation and literal folding.

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Rounding {
    /// Java uses half-even rounding for character inputs.
    HalfEven,
    /// Conversions from an existing exact number discard excess fractional digits.
    Truncate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecimalError {
    InvalidNumber,
    OutOfRange,
}

impl DecimalError {
    pub fn string_diagnostic(
        self,
        original: &str,
        precision: u64,
        scale: u64,
    ) -> (&'static str, String) {
        match self {
            Self::InvalidNumber => (
                "Not a number",
                format!(" String '{original}' cannot be interpreted as a DECIMAL"),
            ),
            Self::OutOfRange => (
                "Invalid DECIMAL",
                format!(
                    "cannot represent '{original}' as DECIMAL({precision}, {scale}): precision of DECIMAL type too small to represent value"
                ),
            ),
        }
    }
}

// A BigInteger power of ten has at most floor(log10(2^Integer.MAX_VALUE)) trailing zeros.
const MAX_BIG_INTEGER_POWER: i64 = 646_456_992;

fn fits_big_integer(digits: &str, zeros: i64) -> bool {
    let power = digits.len() as i64 - 1 + zeros;
    if power != MAX_BIG_INTEGER_POWER {
        return power < MAX_BIG_INTEGER_POWER;
    }
    // Round the exclusive limit up to the coefficient's precision before comparing.
    let context = bigdecimal::Context::new(
        (digits.len() as u64).try_into().unwrap(),
        bigdecimal::RoundingMode::Up,
    );
    let limit = bigdecimal::BigDecimal::from(2).powi_with_context(i64::from(i32::MAX), &context);
    let coefficient = bigdecimal::BigDecimal::new(digits.parse().unwrap(), -zeros);
    coefficient < limit
}

// BigDecimal needs an i32 input scale and, for nonzero values, a BigInteger for each rescale operand.
fn decimal_parts(s: &str, scale: u64) -> Option<(String, i64)> {
    let s = s.strip_prefix(['+', '-']).unwrap_or(s);
    let (mantissa, exponent) = match s.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().ok()?),
        None => (s, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all = format!("{whole}{fraction}");
    if all.is_empty() || !all.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let digits = all.trim_start_matches('0');
    let input_scale = i64::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
    let input_scale = i32::try_from(input_scale).ok()?;
    let places = i64::from(i32::try_from(scale).ok()?) - i64::from(input_scale);
    if !digits.is_empty()
        && (places < -MAX_BIG_INTEGER_POWER || !fits_big_integer(digits, places.max(0)))
    {
        return None;
    }
    Some((all, places))
}

/// Convert an ASCII numeric spelling to the fixed-precision BigDecimal used by the compiler.
pub fn cast(
    text: &str,
    precision: u64,
    scale: u64,
    rounding: Rounding,
) -> Result<String, DecimalError> {
    if precision == 0 || precision > 38 || scale > precision {
        return Err(DecimalError::OutOfRange);
    }
    let (all, places) = decimal_parts(text, scale).ok_or(DecimalError::InvalidNumber)?;
    let digits = all.trim_start_matches('0');
    let magnitude = if digits.is_empty() {
        0
    } else if places >= 0 {
        if digits.len() as u64 + places as u64 > precision {
            return Err(DecimalError::OutOfRange);
        }
        digits
            .parse::<u128>()
            .map_err(|_| DecimalError::OutOfRange)?
            * 10u128.pow(places as u32)
    } else {
        let cut = digits.len() as i64 + places;
        if cut > precision as i64 {
            return Err(DecimalError::OutOfRange);
        }
        if cut < 0 {
            0
        } else {
            let (kept, discarded) = digits.split_at(cut as usize);
            let value = if kept.is_empty() {
                0
            } else {
                kept.parse::<u128>().map_err(|_| DecimalError::OutOfRange)?
            };
            let (first, rest) = discarded
                .as_bytes()
                .split_first()
                .expect("negative rescale discards digits");
            let up = *first > b'5'
                || (*first == b'5' && (value % 2 == 1 || rest.iter().any(|&b| b != b'0')));
            value + u128::from(rounding == Rounding::HalfEven && up)
        }
    };
    let digits = magnitude.to_string();
    if digits.len() as u64 > precision {
        return Err(DecimalError::OutOfRange);
    }
    let coefficient = if text.starts_with('-') && magnitude != 0 {
        format!("-{digits}")
    } else {
        digits
    };
    Ok(crate::numeric_text::decimal_text(
        &coefficient,
        scale as i64,
    ))
}
