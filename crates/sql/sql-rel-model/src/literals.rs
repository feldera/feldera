//! Typed literal payloads for the draft relational boundary.
//!
//! Precision belongs to the referenced SQL type. Payloads retain exact bits,
//! decimal coefficients, collection ordering and nested type identities. These
//! definitions still need projection tests against Calcite before S1 adoption.

mod ordering;
pub use ordering::compare_scalars;

use crate::{TypeId, source::Origin};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Format a decimal token as Calcite prints an approximate SQL literal. Its
/// SQL spelling preserves the input scale, independently of its binary value.
pub fn scientific_notation(text: &str) -> Option<String> {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().ok()?),
        None => (text, 0),
    };
    let unsigned = mantissa.strip_prefix(['+', '-']).unwrap_or(mantissa);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let mut digits = whole.bytes().chain(fraction.bytes());
    if whole.is_empty() && fraction.is_empty() || !digits.clone().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let scale = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
    let Some(leading_zeroes) = digits.position(|b| b != b'0') else {
        return Some("0E0".into());
    };
    let power = i64::from(exponent) + i64::try_from(whole.len()).ok()?
        - i64::try_from(leading_zeroes).ok()?
        - 1;
    // The SQL writer displays at most twenty significant digits, without rounding.
    let mut shown: String = whole
        .bytes()
        .chain(fraction.bytes())
        .skip(leading_zeroes)
        .take(20)
        .map(char::from)
        .collect();
    if scale == 0 {
        shown.truncate(shown.trim_end_matches('0').len());
    }
    if shown.len() > 1 {
        shown.insert(1, '.');
    }
    if mantissa.starts_with('-') {
        shown.insert(0, '-');
    }
    Some(format!("{shown}E{power}"))
}

/// Calcite DATE literals use four unsigned year digits and the proleptic
/// Gregorian calendar. Its DATE range starts at 0001-01-01.
pub fn date_from_text(text: &str) -> Option<i32> {
    let [year, month, day] = feldera_sql_source::temporal_text::date_fields(text)?;
    if year == 0 {
        return None;
    }
    chrono::NaiveDate::from_ymd_opt(year, month as u32, day as u32).map(|date| date.to_epoch_days())
}

/// Render a local SQL TIME with its declared fractional precision.
pub fn time_to_text(nanos: u64, precision: u32) -> Option<String> {
    if precision > 9 || nanos >= 86_400_000_000_000 {
        return None;
    }
    let seconds = nanos / 1_000_000_000;
    let mut sql = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if precision == 0 {
        return Some(sql);
    }
    let fraction = format!("{:09}", nanos % 1_000_000_000);
    sql.push('.');
    sql.push_str(&fraction[..precision as usize]);
    Some(sql)
}

pub fn date_to_text(days: i32) -> Option<String> {
    use chrono::Datelike;
    let date = chrono::NaiveDate::from_epoch_days(days)?;
    (1..=9999).contains(&date.year()).then(|| date.to_string())
}

/// SQL accepts braces and optional hyphens between groups of four UUID digits.
pub fn uuid_from_text(text: &str) -> Option<[u8; 16]> {
    let body = text
        .strip_prefix('{')
        .map_or(Some(text), |s| s.strip_suffix('}'))?;
    let mut digits = 0;
    let mut value = 0u128;
    for part in body.split('-') {
        if part.is_empty() || !part.len().is_multiple_of(4) || part.len() > 32 - digits {
            return None;
        }
        for ch in part.chars() {
            value = (value << 4) | u128::from(ch.to_digit(16)?);
        }
        digits += part.len();
    }
    (digits == 32).then(|| value.to_be_bytes())
}

pub fn uuid_to_text(bytes: [u8; 16]) -> String {
    let hex = format!("{:032x}", u128::from_be_bytes(bytes));
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Literal {
    pub ty: TypeId,
    pub origin: Origin,
    pub value: LiteralValue,
}

/// Integer text is a signed base-ten coefficient, without exponent notation.
/// Scale is explicit and may be negative; decoding never routes through f64.
#[derive(Clone, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExactDecimal {
    pub coefficient: String,
    pub scale: i32,
}

/// SQL operations select the rounding direction when discarding fractional digits.
#[derive(Clone, Copy)]
pub enum DecimalRounding {
    HalfUp,
    Truncate,
    Floor,
    Ceiling,
}

impl DecimalRounding {
    fn divide(self, coefficient: i128, factor: i128) -> i128 {
        let quotient = coefficient / factor;
        let remainder = coefficient % factor;
        match self {
            Self::HalfUp if remainder.abs() >= factor / 2 => quotient + coefficient.signum(),
            Self::Floor if remainder < 0 => quotient - 1,
            Self::Ceiling if remainder > 0 => quotient + 1,
            _ => quotient,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LiteralValue {
    Null {},
    Boolean {
        value: bool,
    },
    Integer {
        value: String,
    },
    Decimal {
        value: ExactDecimal,
    },
    Float32 {
        bits: u32,
    },
    Float64 {
        bits: u64,
    },
    Character {
        value: String,
    },
    Binary {
        value: Vec<u8>,
    },
    Date {
        epoch_days: i32,
    },
    Time {
        nanoseconds_since_midnight: u64,
    },
    /// Local calendar fields; no implicit timezone conversion occurs here.
    Timestamp {
        epoch_days: i32,
        nanoseconds_since_midnight: u64,
    },
    /// The instant and timezone presentation remain distinct.
    TimestampWithZone {
        epoch_seconds: i64,
        nanoseconds: u32,
        zone: String,
    },
    /// Preserve a local calendar value and its zone label before resolving DST
    /// gaps or overlaps. This differs from an already resolved instant.
    LocalTimestampWithZone {
        epoch_days: i32,
        nanoseconds_since_midnight: u64,
        zone: String,
    },
    /// Calcite stores year/month intervals as months and day/time intervals
    /// as milliseconds. Preserve its exact decimal payload without rounding.
    Interval {
        value: ExactDecimal,
        unit: IntervalStorageUnit,
    },
    /// JTS Point subset used by current Java lowering. Ordinates are raw IEEE
    /// bits in coordinate-sequence order; empty points have no ordinates.
    GeometryPoint {
        srid: i32,
        dimension: u8,
        measures: u8,
        ordinates: Vec<u64>,
    },
    Uuid {
        bytes: [u8; 16],
    },
    Array {
        elements: Vec<Literal>,
    },
    /// Rows retain each field's own type, including typed NULLs.
    Row {
        fields: Vec<Literal>,
    },
    /// Preserve entry ordering and duplicates until the adapter proves its
    /// map semantics; deserialization must not collapse keys into a HashMap.
    Map {
        entries: Vec<MapEntry>,
    },
    Multiset {
        entries: Vec<MultisetEntry>,
    },
    Symbol {
        domain: String,
        name: String,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IntervalStorageUnit {
    Months,
    Milliseconds,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MapEntry {
    pub key: Literal,
    pub value: Literal,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MultisetEntry {
    pub value: Literal,
    pub multiplicity: String,
}

impl ExactDecimal {
    /// Validate the coefficient spelling, preserving leading zeros and scale.
    pub fn has_valid_coefficient(&self) -> bool {
        valid_integer(&self.coefficient)
    }

    /// Convert between fixed scales in the compiler's 38-digit decimal range.
    pub fn at_sql_scale(&self, scale: u32, rounding: DecimalRounding) -> Option<Self> {
        if !(0..=38).contains(&self.scale) || scale > 38 {
            return None;
        }
        let n: i128 = self.coefficient.parse().ok()?;
        let change = scale as i32 - self.scale;
        let factor = 10_i128.pow(change.unsigned_abs());
        let result = if change >= 0 {
            n.checked_mul(factor)?
        } else {
            rounding.divide(n, factor)
        };
        Some(Self {
            coefficient: result.to_string(),
            scale: scale as i32,
        })
    }

    /// Round at a SQL digit position, retaining the operand's declared scale.
    /// A negative position discards digits to the left of the decimal point.
    pub fn rounded_coefficient(&self, digits: i32, rounding: DecimalRounding) -> Option<i128> {
        if !(0..=38).contains(&self.scale) {
            return None;
        }
        let n: i128 = self.coefficient.parse().ok()?;
        let discarded = i64::from(self.scale) - i64::from(digits);
        let result = match discarded {
            ..=0 => n,
            1..=38 => {
                let factor = 10_i128.pow(discarded as u32);
                rounding.divide(n, factor).checked_mul(factor)?
            }
            _ if matches!(rounding, DecimalRounding::Floor) && n < 0
                || matches!(rounding, DecimalRounding::Ceiling) && n > 0 =>
            {
                return None;
            }
            _ => 0,
        };
        Some(result)
    }

    /// The SQL writer keeps fractional zeros. Java's BigDecimal uses
    /// scientific notation for the same value when its exponent is below -6.
    pub fn sql_and_digest(&self) -> Option<(String, String)> {
        let scale = usize::try_from(self.scale).ok().filter(|&s| s <= 38)?;
        let coefficient: i128 = self.coefficient.parse().ok()?;
        let sign = if coefficient < 0 { "-" } else { "" };
        let digits = coefficient.unsigned_abs().to_string();
        let exponent = digits.len() as i32 - self.scale - 1;
        let plain = if scale == 0 {
            format!("{sign}{digits}")
        } else if digits.len() > scale {
            let (whole, fraction) = digits.split_at(digits.len() - scale);
            format!("{sign}{whole}.{fraction}")
        } else {
            format!("{sign}0.{digits:0>scale$}")
        };
        let digest = if exponent < -6 {
            let (first, rest) = digits.split_at(1);
            let point = if rest.is_empty() { "" } else { "." };
            format!("{sign}{first}{point}{rest}E{exponent}")
        } else {
            plain.clone()
        };
        Some((plain, digest))
    }
}

impl LiteralValue {
    pub fn contains_supplementary_character(&self) -> bool {
        matches!(self, Self::Character { value } if value.chars().any(|c| c.len_utf16() == 2))
    }

    /// Feldera's NON_BMP_LITERAL call prevents Calcite from padding a CHAR
    /// literal to its UTF-16 length. The VARCHAR result inherits its collation.
    pub fn non_bmp_result_type(
        &self,
        source: &crate::types::SqlType,
    ) -> Option<crate::types::SqlType> {
        use crate::types::{Precision, SqlType, TypeKind};
        let Self::Character { value } = self else {
            return None;
        };
        let TypeKind::Character {
            fixed: true,
            length: Precision::Specified(width),
            metadata,
        } = &source.kind
        else {
            return None;
        };
        if source.nullable
            || !self.contains_supplementary_character()
            || value.encode_utf16().count() != *width as usize
        {
            return None;
        }
        Some(SqlType {
            kind: TypeKind::Character {
                fixed: false,
                length: Precision::Unspecified,
                metadata: metadata.clone(),
            },
            nullable: false,
            origin: Origin::Absent {},
        })
    }

    pub fn as_exact_decimal(&self) -> Option<ExactDecimal> {
        match self {
            Self::Integer { value } => Some(ExactDecimal {
                coefficient: value.clone(),
                scale: 0,
            }),
            Self::Decimal { value } => Some(value.clone()),
            _ => None,
        }
    }
}

pub(crate) fn valid_integer(value: &str) -> bool {
    let digits = value
        .strip_prefix('-')
        .or_else(|| value.strip_prefix('+'))
        .unwrap_or(value);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn literal(value: LiteralValue) -> Literal {
        Literal {
            ty: TypeId(0),
            origin: Origin::Absent {},
            value,
        }
    }

    #[test]
    fn roundtrip_preserves_float_payloads_signed_zero_and_exact_decimal_scale() {
        for value in [
            LiteralValue::Float32 { bits: 0x8000_0000 },
            LiteralValue::Float32 { bits: 0x7fc0_0042 },
            LiteralValue::Float64 {
                bits: 0x8000_0000_0000_0000,
            },
            LiteralValue::Float64 {
                bits: 0x7ff8_0000_0000_0042,
            },
            LiteralValue::Integer {
                value: "18446744073709551615".into(),
            },
            LiteralValue::Decimal {
                value: ExactDecimal {
                    coefficient: "1234567890123456789012345678901234567890".into(),
                    scale: -9,
                },
            },
        ] {
            let value = literal(value);
            let decoded: Literal =
                serde_json::from_str(&serde_json::to_string(&value).unwrap()).unwrap();
            assert_eq!(decoded, value);
        }
    }

    #[test]
    fn maps_keep_duplicate_entries_and_nested_null_type_identity() {
        let mut null = literal(LiteralValue::Null {});
        null.ty = TypeId(3);
        let entry = MapEntry {
            key: literal(LiteralValue::Integer { value: "1".into() }),
            value: null,
        };
        let value = literal(LiteralValue::Map {
            entries: vec![entry.clone(), entry],
        });
        let encoded = serde_json::to_string(&value).unwrap();
        let decoded: Literal = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, value);
        let LiteralValue::Map { entries } = decoded.value else {
            panic!()
        };
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].value.ty, TypeId(3));
    }

    #[test]
    fn wire_format_refuses_unknown_fields_even_on_null() {
        for input in [
            r#"{"kind":"null","value":0}"#,
            r#"{"kind":"decimal","value":{"coefficient":"1","scale":0,"precision":1}}"#,
            r#"{"kind":"float64","bits":-1}"#,
            r#"{"kind":"float64","bits":1.5}"#,
            r#"{"kind":"geometry","value":"opaque"}"#,
        ] {
            assert!(
                serde_json::from_str::<LiteralValue>(input).is_err(),
                "{input}"
            );
        }
    }

    #[test]
    fn coefficients_are_decimal_digits_without_exponents_or_empty_signs() {
        for value in ["0", "-0", "+0", "001", "-123456789012345678901234567890"] {
            assert!(valid_integer(value), "{value}");
        }
        for value in ["", "-", "+", "1e3", "1.0", " 1", "١", "--1"] {
            assert!(!valid_integer(value), "{value}");
        }
    }
}
