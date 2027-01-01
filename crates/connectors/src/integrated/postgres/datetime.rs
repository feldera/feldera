//! Decodes the dates and times of a Postgres row.

use feldera_datetime::{Date, DateTime, Time};
use postgres::types::{FromSql, Type};
use std::error::Error;
use std::fmt::Display;

const MICROS_PER_DAY: i64 = 86_400_000_000;
/// The days from 1970-01-01 to 2000-01-01, the epoch of Postgres.
const POSTGRES_EPOCH_DAYS: i64 = 10_957;

/// A Postgres `DATE`, `TIME` or `TIMESTAMP`.
///
/// The jiff types that the driver decodes end at the year 9999, and the ones of Postgres do
/// not.
pub(super) struct PgValue<T>(pub(super) T);

impl<T: Display> PgValue<T> {
    pub(super) fn texts(values: Vec<Self>) -> Vec<String> {
        values.iter().map(|value| value.0.to_string()).collect()
    }
}

type DecodeResult<T> = Result<PgValue<T>, Box<dyn Error + Sync + Send>>;

/// `value`, or an error for one that is not on the calendar, such as `infinity`.
fn decoded<T>(value: Option<T>) -> DecodeResult<T> {
    value
        .map(PgValue)
        .ok_or_else(|| "value too large to decode".into())
}

impl FromSql<'_> for PgValue<Date> {
    fn from_sql(_: &Type, raw: &[u8]) -> DecodeResult<Date> {
        let days = i64::from(i32::from_be_bytes(raw.try_into()?));
        decoded(Date::from_epoch_days(days + POSTGRES_EPOCH_DAYS))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::DATE
    }
}

impl FromSql<'_> for PgValue<Time> {
    fn from_sql(_: &Type, raw: &[u8]) -> DecodeResult<Time> {
        // Postgres also has the time 24:00:00, which is read as 00:00:00.
        let micros = i64::from_be_bytes(raw.try_into()?).rem_euclid(MICROS_PER_DAY);
        decoded(Time::from_second_of_day(
            (micros / 1_000_000) as u32,
            (micros % 1_000_000) as u32 * 1_000,
        ))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIME
    }
}

impl FromSql<'_> for PgValue<DateTime> {
    fn from_sql(_: &Type, raw: &[u8]) -> DecodeResult<DateTime> {
        let micros = i64::from_be_bytes(raw.try_into()?);
        decoded(
            micros
                .checked_add(POSTGRES_EPOCH_DAYS * MICROS_PER_DAY)
                .and_then(DateTime::from_epoch_micros),
        )
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIMESTAMP
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;

    /// Values at and past the end of the SQL range decode, and `infinity` is an error.
    #[test]
    fn values_past_the_year_9999_decode() {
        let datetime = |micros: i64| {
            PgValue::<DateTime>::from_sql(&Type::TIMESTAMP, &micros.to_be_bytes())
                .map(|value| value.0.to_rfc3339())
                .ok()
        };
        assert_eq!(datetime(0).unwrap(), "2000-01-01T00:00:00+00:00");
        assert_eq!(datetime(-1).unwrap(), "1999-12-31T23:59:59.999999+00:00");
        assert_eq!(
            datetime(252_455_615_999_999_999).unwrap(),
            "9999-12-31T23:59:59.999999+00:00"
        );
        assert_eq!(
            datetime(252_455_616_000_000_000).unwrap(),
            "+10000-01-01T00:00:00+00:00"
        );
        assert_eq!(datetime(i64::MAX), None);

        let date = |days: i32| {
            PgValue::<Date>::from_sql(&Type::DATE, &days.to_be_bytes())
                .map(|value| value.0.to_string())
                .ok()
        };
        assert_eq!(date(0).unwrap(), "2000-01-01");
        assert_eq!(date(2_921_939).unwrap(), "9999-12-31");
        assert_eq!(date(i32::MAX), None);

        let time = |micros: i64| {
            PgValue::<Time>::from_sql(&Type::TIME, &micros.to_be_bytes())
                .map(|value| value.0.to_string())
                .ok()
        };
        assert_eq!(time(MICROS_PER_DAY - 1).unwrap(), "23:59:59.999999");
        assert_eq!(time(MICROS_PER_DAY).unwrap(), "00:00:00");
    }
}
