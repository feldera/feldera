//! Fixed-point arithmetic with SQL precision and scale chosen at compilation time.
use crate::{Binary, Kind, Value};
use anyhow::{bail, ensure, Context, Result};
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct DecimalType {
    pub precision: u8,
    pub scale: u8,
}
impl DecimalType {
    pub fn from_kind(kind: &Kind) -> Result<Self> {
        let Kind::Decimal { precision, scale } = *kind else {
            bail!("decimal type required")
        };
        ensure!(
            precision > 0 && precision <= 38 && scale <= precision,
            "invalid decimal type"
        );
        Ok(Self { precision, scale })
    }
    fn constrain(self, n: BigInt) -> Result<Value> {
        let raw = n.to_i128().context("decimal overflow")?;
        ensure!(
            raw.unsigned_abs() < 10u128.pow(self.precision.into()),
            "DECIMAL({}, {}) overflow",
            self.precision,
            self.scale
        );
        Ok(Value::Decimal(raw))
    }
    pub fn convert(self, raw: i128, scale: u8) -> Result<Value> {
        self.constrain(rescale(raw.into(), scale, self.scale))
    }
    pub fn parse(self, text: &str) -> Result<Value> {
        let raw =
            feldera_fxp::parse_fixed_coefficient(text.trim_matches(|c: char| c <= ' '), self.scale)
                .map_err(|e| anyhow::anyhow!("invalid decimal: {e}"))?;
        self.constrain(raw.into())
    }
    pub fn calculate(self, op: Binary, l: i128, ls: u8, r: i128, rs: u8) -> Result<Value> {
        let (number, scale) = match op {
            Binary::Multiply => (BigInt::from(l) * BigInt::from(r), ls + rs),
            Binary::Add | Binary::Subtract => {
                let scale = ls.max(rs);
                let l = rescale(l.into(), ls, scale);
                let r = rescale(r.into(), rs, scale);
                (if op == Binary::Add { l + r } else { l - r }, scale)
            }
            _ => bail!("unsupported fixed-point operation {op:?}"),
        };
        self.constrain(rescale(number, scale, self.scale))
    }
    #[cfg(feature = "runtime")]
    pub fn round(self, raw: i128, digits: i32, truncate: bool) -> Result<Value> {
        let shift = i64::from(self.scale) - i64::from(digits);
        if shift <= 0 {
            return Ok(Value::Decimal(raw));
        }
        if shift > 38 {
            return Ok(Value::Decimal(0));
        }
        let divisor = 10i128.pow(shift as u32);
        let adjust = if !truncate && (raw % divisor).unsigned_abs() >= (divisor / 2) as u128 {
            raw.signum()
        } else {
            0
        };
        self.constrain(BigInt::from(raw / divisor + adjust) * divisor)
    }
}
fn rescale(n: BigInt, from: u8, to: u8) -> BigInt {
    let factor = BigInt::from(10).pow(u32::from(from.abs_diff(to)));
    if to < from {
        n / factor
    } else {
        n * factor
    }
}

// Store canonical IEEE doubles as sortable integers. DBSP and SQL agree on
// the ordering of signed zero and NaNs, including when a row is archived.
pub(crate) fn double(value: f64) -> Value {
    let value = if value.is_nan() {
        f64::NAN
    } else if value == 0.0 {
        0.0
    } else {
        value
    };
    let bits = value.to_bits();
    Value::Double(if bits >> 63 == 1 {
        !bits
    } else {
        bits ^ (1 << 63)
    })
}
#[cfg(feature = "runtime")]
pub(crate) fn as_float(sortable: u64) -> f64 {
    f64::from_bits(if sortable >> 63 == 1 {
        sortable ^ (1 << 63)
    } else {
        !sortable
    })
}
