//! Parse connector durations and byte sizes in their smallest units.

use serde_json::Value;

const MAX_NANOS: u128 = (u64::MAX as u128) * 1_000_000_000 + 999_999_999;

#[derive(Copy, Clone)]
pub(crate) enum Quantity {
    Duration { bare_nanos: u64 },
    Size,
    Expiry,
}

impl Quantity {
    pub fn parse(self, value: &Value) -> Option<u128> {
        match value {
            Value::String(s) => match self {
                Self::Duration { .. } | Self::Expiry => nanos(s),
                Self::Size => bytes(s),
            },
            Value::Object(parts) if matches!(self, Self::Expiry) => {
                if parts.is_empty()
                    || parts
                        .keys()
                        .any(|key| !matches!(key.as_str(), "secs" | "nanos"))
                {
                    return None;
                }
                let count = |key| parts.get(key).map_or(Some(0), Value::as_u64);
                let seconds = count("secs")?;
                let nanos = u32::try_from(count("nanos")?).ok()?;
                Some(u128::from(seconds) * 1_000_000_000 + u128::from(nanos))
            }
            Value::Number(number) => {
                let count = number.as_u64().or_else(|| {
                    let text = number.to_string();
                    if !text.contains(['.', 'e', 'E']) {
                        return None;
                    }
                    let n = number.as_f64()?;
                    ((0.0..(u64::MAX as f64)).contains(&n) && n.fract() == 0.0).then_some(n as u64)
                })?;
                Some(
                    u128::from(count)
                        * match self {
                            Self::Duration { bare_nanos } => u128::from(bare_nanos),
                            Self::Size => 1,
                            Self::Expiry => return None,
                        },
                )
            }
            _ => None,
        }
    }
}

fn bytes(text: &str) -> Option<u128> {
    let text = text.strip_prefix('+').unwrap_or(text);
    let end = text
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(end);
    let multiplier = match unit.strip_suffix('B').unwrap_or(unit) {
        "" => 1,
        "k" | "K" => 1000,
        "M" => 1000u128.pow(2),
        "G" => 1000u128.pow(3),
        "T" => 1000u128.pow(4),
        "P" => 1000u128.pow(5),
        "E" => 1000u128.pow(6),
        "Ki" => 1 << 10,
        "Mi" => 1 << 20,
        "Gi" => 1 << 30,
        "Ti" => 1 << 40,
        "Pi" => 1 << 50,
        "Ei" => 1 << 60,
        _ => return None,
    };
    term(number, multiplier).filter(|n| *n <= u128::from(u64::MAX))
}

fn nanos(text: &str) -> Option<u128> {
    let mut rest = text.strip_prefix('+').unwrap_or(text);
    if rest == "0" {
        return Some(0);
    }
    if rest.is_empty() {
        return None;
    }
    let mut total = 0u128;
    while !rest.is_empty() {
        let unit_start = rest
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(rest.len());
        let (number, tail) = rest.split_at(unit_start);
        let unit_end = tail
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(tail.len());
        let (unit, tail) = tail.split_at(unit_end);
        let multiplier: u128 = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            "d" => 86_400_000_000_000,
            _ => return None,
        };
        let term = term(number, multiplier)?;
        total = total.checked_add(term)?;
        if total > MAX_NANOS {
            return None;
        }
        rest = tail;
    }
    Some(total)
}

fn term(number: &str, multiplier: u128) -> Option<u128> {
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    if whole.is_empty() && fraction.is_empty() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let whole = if whole.is_empty() {
        0
    } else {
        whole.parse::<u128>().ok()?
    };
    let mut term = whole.checked_mul(multiplier)?;
    if !fraction.is_empty() {
        let kept = &fraction[..fraction.len().min(18)];
        let numerator: u128 = kept.parse().ok()?;
        let denominator = 10u128.pow(kept.len() as u32);
        term = term.checked_add((numerator * multiplier + denominator / 2) / denominator)?;
    }
    Some(term)
}

#[cfg(test)]
mod tests {
    use super::{bytes, nanos};

    #[test]
    fn byte_sizes_round_after_scaling_and_reject_overflow() {
        assert_eq!(bytes("1.5KB"), Some(1500));
        assert_eq!(bytes("+.5KiB"), Some(512));
        assert_eq!(bytes("18446744073709551615.49B"), Some(u64::MAX.into()));
        assert_eq!(bytes("18446744073709551615.5B"), None);
        assert_eq!(bytes("1Mi2Ki"), None);
    }

    #[test]
    fn rounds_terms_and_checks_full_duration_range() {
        assert_eq!(nanos("0.5ns0.5ns"), Some(2));
        assert_eq!(
            nanos("18446744073709551615s999999999ns"),
            Some(super::MAX_NANOS)
        );
        assert_eq!(nanos("18446744073709551616s"), None);
        assert_eq!(nanos("1s0"), None);
        assert_eq!(nanos("1.2.3s"), None);
    }
}
