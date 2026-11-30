//! Scalar SQL runtime calls used by generated row kernels. The compiler resolves
//! overloads once. Their implementations live in the host process.
use crate::{numeric::DecimalType, Kind};
use anyhow::Result;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub enum Scalar {
    CharLength,
    Substring,
    SplitPart,
    Repeat,
    MakeRegex,
    RegexMatch,
    RegexReplace,
    FormatTimestamp,
    Day,
    Month,
    Year,
    Epoch,
    Millisecond,
    TruncDay,
    TruncSecond,
    TruncYear,
    SignDouble,
    AbsDouble,
    FloorDouble,
    RoundDouble,
    AbsDecimal,
    RoundDecimal(DecimalType),
    TruncDecimal(DecimalType),
    Concat,
    AddMonths,
    MultiplyIntervalDouble,
    DivideInterval,
}
impl Scalar {
    pub fn named(name: &str, result: impl FnOnce() -> Result<Kind>) -> Result<Option<Self>> {
        use Scalar::*;
        Ok(Some(match name {
            "char_lengthN" | "char_length_" => CharLength,
            "substring3N_N" | "substring3___" => Substring,
            "split_partN__" | "split_part___" => SplitPart,
            "repeat_N" | "repeat__" => Repeat,
            "make_regex_" => MakeRegex,
            "rlike__" => RegexMatch,
            "regexp_replace3___" => RegexReplace,
            "format_timestamp_N" | "format_timestamp__" => FormatTimestamp,
            "extract_day_TimestampN" | "extract_day_Timestamp" => Day,
            "extract_month_TimestampN" | "extract_month_Timestamp" => Month,
            "extract_year_TimestampN" | "extract_year_Timestamp" => Year,
            "extract_epoch_TimestampN" | "extract_epoch_Timestamp" => Epoch,
            "extract_millisecond_TimestampN" | "extract_millisecond_Timestamp" => Millisecond,
            "timestamp_trunc_day_Timestamp" | "timestamp_trunc_day_TimestampN" => TruncDay,
            "timestamp_trunc_second_Timestamp" | "timestamp_trunc_second_TimestampN" => TruncSecond,
            "timestamp_trunc_year_Timestamp" | "timestamp_trunc_year_TimestampN" => TruncYear,
            "sign_dN" | "sign_d" => SignDouble,
            "abs_d" | "abs_dN" => AbsDouble,
            "floor_dN" | "floor_d" => FloorDouble,
            "round_dN_i32" | "round_d_i32" => RoundDouble,
            "abs_SqlDecimalN" | "abs_SqlDecimal" => AbsDecimal,
            "round_SqlDecimalN_i32" | "round_SqlDecimal_i32" => {
                RoundDecimal(DecimalType::from_kind(&result()?)?)
            }
            "trunc_SqlDecimal_i32" | "trunc_SqlDecimalN_i32" => {
                TruncDecimal(DecimalType::from_kind(&result()?)?)
            }
            _ => return Ok(None),
        }))
    }
}

#[cfg(feature = "runtime")]
mod runtime {
    use super::*;
    use crate::{
        numeric::{as_float, double},
        Layout, Value,
    };
    use anyhow::{bail, ensure, Context};
    use feldera_sqllib as sql;
    impl Value {
        fn int(&self) -> Result<i64> {
            if let Self::Integer(n) = self {
                Ok(*n)
            } else {
                bail!("expected integer")
            }
        }
        fn i32(&self) -> Result<i32> {
            Ok(self.int()?.try_into()?)
        }
        fn text(&self) -> Result<sql::SqlString> {
            if let Self::String(s) = self {
                Ok(s.as_str().into())
            } else {
                bail!("expected string")
            }
        }
        fn timestamp(&self) -> Result<sql::Timestamp> {
            Ok(sql::Timestamp::from_microseconds(self.int()?))
        }
        fn interval(&self) -> Result<sql::ShortInterval> {
            Ok(sql::ShortInterval::from_microseconds(self.int()?))
        }
        fn float(&self) -> Result<sql::F64> {
            if let Self::Double(d) = self {
                Ok(sql::F64::new(as_float(*d)))
            } else {
                bail!("expected double")
            }
        }
        fn decimal(&self) -> Result<i128> {
            if let Self::Decimal(d) = self {
                Ok(*d)
            } else {
                bail!("expected decimal")
            }
        }
    }
    impl Scalar {
        pub(crate) fn apply(self, args: &[&Value]) -> Result<Value> {
            use Scalar::*;
            if args.contains(&&Value::Null) {
                return Ok(Value::Null);
            }
            Ok(match (self, args) {
                (CharLength, [s]) => Value::Integer(sql::char_length_(s.text()?).into()),
                (Substring, [s, i, n]) => {
                    Value::String(sql::substring3___(s.text()?, i.i32()?, n.i32()?).to_string())
                }
                (SplitPart, [s, sep, n]) => {
                    Value::String(sql::split_part___(s.text()?, sep.text()?, n.i32()?).to_string())
                }
                (Repeat, [s, n]) => Value::String(sql::repeat__(s.text()?, n.i32()?).to_string()),
                // The serializable representation of ParsedRegex is its source pattern.
                (MakeRegex, [s]) => Value::String(s.text()?.to_string()),
                (RegexMatch, [s, p]) => {
                    Value::Bool(sql::rlike__(s.text()?, sql::make_regex_(p.text()?)))
                }
                (RegexReplace, [s, p, r]) => Value::String(
                    sql::regexp_replace3___(s.text()?, sql::make_regex_(p.text()?), r.text()?)
                        .to_string(),
                ),
                (FormatTimestamp, [f, t]) => {
                    Value::String(sql::format_timestamp__(f.text()?, t.timestamp()?).to_string())
                }
                (Day, [t]) => Value::Integer(sql::extract_day_Timestamp(t.timestamp()?)),
                (Month, [t]) => Value::Integer(sql::extract_month_Timestamp(t.timestamp()?)),
                (Year, [t]) => Value::Integer(sql::extract_year_Timestamp(t.timestamp()?)),
                (Epoch, [t]) => Value::Integer(sql::extract_epoch_Timestamp(t.timestamp()?)),
                (Millisecond, [t]) => {
                    Value::Integer(sql::extract_millisecond_Timestamp(t.timestamp()?))
                }
                (TruncDay, [t]) => Value::Integer(
                    sql::timestamp_trunc_day_Timestamp(t.timestamp()?).microseconds(),
                ),
                (TruncSecond, [t]) => Value::Integer(
                    sql::timestamp_trunc_second_Timestamp(t.timestamp()?).microseconds(),
                ),
                (TruncYear, [t]) => Value::Integer(
                    sql::timestamp_trunc_year_Timestamp(t.timestamp()?).microseconds(),
                ),
                (SignDouble, [d]) => double(sql::sign_d(d.float()?).into_inner()),
                (AbsDouble, [d]) => double(sql::abs_d(d.float()?).into_inner()),
                (FloorDouble, [d]) => double(sql::floor_d(d.float()?).into_inner()),
                (RoundDouble, [d, n]) => {
                    double(sql::round_d_i32(d.float()?, n.i32()?).into_inner())
                }
                (AbsDecimal, [d]) => {
                    Value::Decimal(d.decimal()?.checked_abs().context("decimal overflow")?)
                }
                (RoundDecimal(t) | TruncDecimal(t), [d, n]) => {
                    t.round(d.decimal()?, n.i32()?, matches!(self, TruncDecimal(_)))?
                }
                (Concat, [a, b]) => {
                    Value::String(sql::concat_s_s(a.text()?, b.text()?).to_string())
                }
                (AddMonths, [t, m]) => Value::Integer(
                    sql::plus_Timestamp_Timestamp_LongInterval__(
                        t.timestamp()?,
                        sql::LongInterval::from_months(m.i32()?),
                    )
                    .microseconds(),
                ),
                (MultiplyIntervalDouble, [t, d]) => Value::Integer(
                    sql::times_ShortInterval_d(t.interval()?, d.float()?).microseconds(),
                ),
                (DivideInterval, [t, d]) => Value::Integer(
                    sql::div_ShortInterval_i64(t.interval()?, d.int()?).microseconds(),
                ),
                _ => bail!("invalid arguments to {self:?}"),
            })
        }
    }

    pub(crate) fn cast(v: &Value, from: &Kind, to: &Layout) -> Result<Value> {
        if *v == Value::Null {
            ensure!(to.nullable, "NULL cast to required SQL type");
            return Ok(Value::Null);
        }
        let decimal = |scale| Ok::<_, anyhow::Error>(sql::DynamicDecimal::new(v.decimal()?, scale));
        Ok(match &to.kind {
            Kind::Integer(width) => {
                let n = match from {
                    Kind::Integer(_) => v.signed()?,
                    Kind::String { .. } => {
                        let text = v.text()?;
                        match width {
                            8 => sql::cast_to_i8_s(text)?.into(),
                            16 => sql::cast_to_i16_s(text)?.into(),
                            32 => sql::cast_to_i32_s(text)?.into(),
                            64 => sql::cast_to_i64_s(text)?.into(),
                            128 => sql::cast_to_i128_s(text)?,
                            _ => bail!("unsupported integer width {width}"),
                        }
                    }
                    Kind::Decimal { scale, .. } => decimal(*scale)?.trunc().significand(),
                    Kind::Double if *width == 128 => sql::cast_to_i128_d(v.float()?)?,
                    Kind::Double => i128::from(sql::cast_to_i64_d(v.float()?)?),
                    Kind::ShortInterval(unit) if unit == "DAYS" => v.interval()?.days().into(),
                    _ => bail!("invalid integer cast from {from:?}"),
                };
                Value::from_signed(n, *width)?
            }
            Kind::Double => double(match from {
                Kind::Integer(_) => v.signed()? as f64,
                Kind::Decimal { scale, .. } => decimal(*scale)?.to_string().parse()?,
                Kind::Double => v.float()?.into_inner(),
                _ => bail!("invalid double cast from {from:?}"),
            }),
            Kind::Decimal { .. } => {
                let t = DecimalType::from_kind(&to.kind)?;
                match from {
                    Kind::Integer(_) => t.convert(v.signed()?, 0)?,
                    Kind::Decimal { scale, .. } => t.convert(v.decimal()?, *scale)?,
                    Kind::String { .. } => t.parse(v.text()?.str())?,
                    _ => bail!("invalid decimal cast from {from:?}"),
                }
            }
            Kind::String { length, fixed } => {
                let s = match from {
                    Kind::String { .. } => v.text()?,
                    Kind::Integer(_) => v.signed()?.to_string().as_str().into(),
                    Kind::Decimal { scale, .. } => decimal(*scale)?.to_string().as_str().into(),
                    _ => bail!("invalid string cast from {from:?}"),
                };
                Value::String(sql::cast_to_s_s(s, (*length).try_into()?, *fixed)?.to_string())
            }
            Kind::Date if matches!(from, Kind::Timestamp) => {
                Value::Integer(sql::cast_to_Date_Timestamp(v.timestamp()?)?.days().into())
            }
            Kind::LongInterval(unit) if matches!(from, Kind::LongInterval(_)) => {
                let months = sql::LongInterval::from_months(v.i32()?);
                Value::Integer(
                    match unit.as_str() {
                        "YEARS" => sql::cast_to_LongInterval_YEARS_LongInterval(months)?.months(),
                        "MONTHS" => months.months(),
                        _ => bail!("unsupported interval unit {unit}"),
                    }
                    .into(),
                )
            }
            Kind::ShortInterval(unit)
                if unit == "DAYS" && matches!(from, Kind::ShortInterval(_)) =>
            {
                Value::Integer(
                    sql::cast_to_ShortInterval_DAYS_ShortInterval(v.interval()?)?.microseconds(),
                )
            }
            _ if from == &to.kind => v.clone(),
            _ => bail!("invalid cast from {from:?} to {:?}", to.kind),
        })
    }
}
#[cfg(feature = "runtime")]
pub(crate) use runtime::cast;

pub(crate) fn validate_cast(from: &Kind, to: &Kind) -> Result<()> {
    use Kind::*;
    let supported = match (from, to) {
        (Integer(_) | Double | Decimal { .. }, Integer(_) | Double)
        | (String { .. }, Integer(_))
        | (Integer(_) | String { .. } | Decimal { .. }, Decimal { .. } | String { .. })
        | (Timestamp, Date) => true,
        (LongInterval(_), LongInterval(u)) => matches!(u.as_str(), "MONTHS" | "YEARS"),
        (ShortInterval(_), ShortInterval(u)) | (ShortInterval(u), Integer(_)) => u == "DAYS",
        _ => from == to,
    };
    anyhow::ensure!(supported, "unsupported native cast from {from:?} to {to:?}");
    Ok(())
}
