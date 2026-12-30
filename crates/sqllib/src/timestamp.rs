//! Support for SQL Timestamp and Date data types.

use crate::error::{SqlResult, SqlRuntimeError};
use crate::{
    DynamicDecimal, F64, FromInteger, SqlDecimal, SqlString, ToInteger,
    array::Array,
    casts::*,
    interval::{LongInterval, ShortInterval},
    rfc3339::parse_timestamp_from_rfc3339,
};
use core::fmt::Formatter;
use dbsp::{algebra::HasZero, num_entries_scalar};
use feldera_datetime::{self as datetime, LocalOffset, Offset, OffsetDateTime, ParseErrorKind};
use feldera_macros::{IsNone, OrdRepr};
use feldera_types::serde_with_context::{
    DateFormat, DeserializeWithContext, SerializeWithContext, SqlSerdeConfig, TimeFormat,
    TimestampFormat,
};
use regex::Regex;
use serde::{Deserialize, Deserializer, Serializer, de::Error as _, ser::Error as _};
use size_of::SizeOf;
use std::{
    borrow::Cow,
    fmt::{self, Debug},
    ops::{Add, Deref, RangeInclusive, Sub},
};

use crate::{
    operators::{eq, gt, gte, lt, lte, neq},
    some_existing_operator, some_function1, some_function2, some_nullable_function2,
    some_nullable_function3, some_operator, some_polymorphic_function1, some_polymorphic_function2,
    some_polymorphic_function3, some_polymorphic_null_function3,
};

/////////////////////////////////////////////////////////////////////////////////////////////

/// Represents a date and a time without timezone information.
#[derive(
    Default,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    SizeOf,
    rkyv::Archive,
    rkyv::Serialize,
    serde::Serialize,
    IsNone,
    OrdRepr,
)]
#[archive_attr(derive(Clone, Ord, Eq, PartialEq, PartialOrd))]
#[archive(compare(PartialEq, PartialOrd))]
#[serde(transparent)]
pub struct Timestamp {
    // since unix epoch
    microseconds: i64,
}

#[doc(hidden)]
impl<D> ::rkyv::Deserialize<Timestamp, D> for ArchivedTimestamp
where
    D: ::rkyv::Fallible + ::core::any::Any,
{
    fn deserialize(&self, deserializer: &mut D) -> Result<Timestamp, D::Error> {
        let value: i64 = self.microseconds.deserialize(deserializer)?;
        Ok(Timestamp::from_microseconds(value))
    }
}

#[doc(hidden)]
impl ToInteger<i64> for Timestamp {
    #[doc(hidden)]
    fn to_integer(&self) -> i64 {
        self.microseconds
    }
}

#[doc(hidden)]
impl FromInteger<i64> for Timestamp {
    #[doc(hidden)]
    fn from_integer(value: &i64) -> Self {
        Timestamp {
            microseconds: *value,
        }
    }
}

#[doc(hidden)]
impl From<TimestampTz> for Timestamp {
    fn from(value: TimestampTz) -> Self {
        Timestamp {
            microseconds: value.microseconds,
        }
    }
}

impl Debug for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match datetime::DateTime::from_epoch_micros(self.microseconds) {
            Some(datetime) => write!(f, "{}", datetime.format("%F %T%.f")),
            None => write!(f, "timestamp value '{}' out of range", self.microseconds),
        }
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Some(dt) = datetime::DateTime::from_epoch_micros(self.microseconds) else {
            return Debug::fmt(self, f);
        };
        let month = dt.month();
        let day = dt.day();
        let year = dt.year();
        let hr = dt.hour();
        let min = dt.minute();
        let sec = dt.second();
        let micro = dt.nanosecond() / 1000;
        if micro == 0 {
            write!(
                f,
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                year, month, day, hr, min, sec
            )
        } else {
            write!(
                f,
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}",
                year, month, day, hr, min, sec, micro
            )
        }
    }
}

/// Reads microseconds since the epoch from an integer, or from a string in a
/// `strftime` format. The result is not checked against the timestamp range.
struct MicrosOrStringVisitor(&'static str);

impl serde::de::Visitor<'_> for MicrosOrStringVisitor {
    type Value = i64;

    fn expecting(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(
            formatter,
            "microseconds since 1970-01-01 or a timestamp string in the format '{}'",
            self.0
        )
    }

    fn visit_i64<E: serde::de::Error>(self, micros: i64) -> Result<i64, E> {
        Ok(micros)
    }

    fn visit_u64<E: serde::de::Error>(self, micros: u64) -> Result<i64, E> {
        i64::try_from(micros).map_err(|_| {
            E::custom(format!(
                "{micros} microseconds since 1970-01-01 is not a valid timestamp"
            ))
        })
    }

    fn visit_str<E: serde::de::Error>(self, timestamp_str: &str) -> Result<i64, E> {
        let format = self.0;
        let timestamp = datetime::DateTime::parse(timestamp_str.trim(), format).map_err(|e| {
            E::custom(format!(
                "invalid timestamp string '{timestamp_str}': {e} (expected format: '{format}')"
            ))
        })?;
        Ok(timestamp.without_leap_second().epoch_micros())
    }
}

impl SerializeWithContext<SqlSerdeConfig> for Timestamp {
    fn serialize_with_context<S>(
        &self,
        serializer: S,
        context: &SqlSerdeConfig,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match context.timestamp_format {
            TimestampFormat::Default => {
                let datetime = datetime::DateTime::from_epoch_micros(self.microseconds)
                    .ok_or_else(|| {
                        S::Error::custom(format!(
                            "timestamp value '{}' out of range",
                            self.microseconds()
                        ))
                    })?;

                serializer.serialize_str(&datetime.format("%F %T%.f").to_string())
            }
            TimestampFormat::Rfc3339 => {
                let datetime = datetime::DateTime::from_epoch_micros(self.microseconds)
                    .ok_or_else(|| {
                        S::Error::custom(format!(
                            "timestamp value '{}' out of range",
                            self.microseconds()
                        ))
                    })?;

                serializer.serialize_str(&datetime.to_rfc3339())
            }
            TimestampFormat::String(format_string) => {
                let datetime = datetime::DateTime::from_epoch_micros(self.microseconds)
                    .ok_or_else(|| {
                        S::Error::custom(format!(
                            "timestamp value '{}' out of range",
                            self.microseconds()
                        ))
                    })?;

                serializer.serialize_str(&datetime.format_utc(format_string).to_string())
            }
            TimestampFormat::MillisSinceEpoch => serializer.serialize_i64(self.milliseconds()),
            TimestampFormat::MicrosSinceEpoch | TimestampFormat::MicrosSinceEpochOrString(_) => {
                serializer.serialize_i64(self.microseconds)
            }
        }
    }
}

/// The text of an error for a TIMESTAMP outside the legal range.
pub(crate) const TIMESTAMP_RANGE: &str =
    "outside the range 0001-01-01 00:00:00 to 9999-12-31 23:59:59.999999";
/// The text of an error for a DATE outside the legal range.
pub(crate) const DATE_RANGE: &str = "outside the range 0001-01-01 to 9999-12-31";
/// The text of an error for a TIME outside the legal range.
const TIME_RANGE: &str = "outside the range 00:00:00 to 23:59:59.999999999";

/// The deserialization error for a `type_name` `value` that is `range`.
fn decoded_out_of_range<E: serde::de::Error>(
    type_name: &str,
    value: fmt::Arguments<'_>,
    range: &str,
) -> E {
    E::custom(format!("{type_name} {value} is {range}"))
}

impl<'de, AUX> DeserializeWithContext<'de, SqlSerdeConfig, AUX> for Timestamp {
    fn deserialize_with_context<D>(
        deserializer: D,
        config: &'de SqlSerdeConfig,
    ) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match config.timestamp_format {
            TimestampFormat::Default | TimestampFormat::Rfc3339 => {
                let timestamp_str: Cow<'de, str> = Deserialize::deserialize(deserializer)?;

                let timestamp =
                    parse_timestamp_from_rfc3339(timestamp_str.trim()).map_err(|e| {
                        D::Error::custom(format!(
                            "invalid RFC3339 timestamp string '{timestamp_str}': {e}"
                        ))
                    })?;

                Self::legal_from_microseconds(timestamp.utc().without_leap_second().epoch_micros())
                    .ok_or_else(|| {
                        decoded_out_of_range(
                            "timestamp",
                            format_args!("'{timestamp_str}'"),
                            TIMESTAMP_RANGE,
                        )
                    })
            }
            TimestampFormat::String(format) => {
                // `timestamp_str: &'de` doesn't work for JSON, which escapes strings
                // and can only deserialize into an owned string.
                let timestamp_str: Cow<'de, str> = Deserialize::deserialize(deserializer)?;

                let timestamp = datetime::DateTime::parse(timestamp_str.trim(), format)
                    .map_err(|e| {
                        D::Error::custom(format!("invalid timestamp string '{timestamp_str}': {e} (expected format: '{format}')"))
                    })?;

                Self::legal_from_microseconds(timestamp.without_leap_second().epoch_micros())
                    .ok_or_else(|| {
                        decoded_out_of_range(
                            "timestamp",
                            format_args!("'{timestamp_str}'"),
                            TIMESTAMP_RANGE,
                        )
                    })
            }
            TimestampFormat::MillisSinceEpoch => {
                let millis: i64 = Deserialize::deserialize(deserializer)?;
                Self::legal_from_milliseconds(millis).ok_or_else(|| {
                    decoded_out_of_range(
                        "timestamp",
                        format_args!("{millis} milliseconds since 1970-01-01"),
                        TIMESTAMP_RANGE,
                    )
                })
            }
            TimestampFormat::MicrosSinceEpoch | TimestampFormat::MicrosSinceEpochOrString(_) => {
                let micros: i64 = match config.timestamp_format {
                    TimestampFormat::MicrosSinceEpochOrString(format) => {
                        deserializer.deserialize_any(MicrosOrStringVisitor(format))?
                    }
                    _ => Deserialize::deserialize(deserializer)?,
                };
                Self::legal_from_microseconds(micros).ok_or_else(|| {
                    decoded_out_of_range(
                        "timestamp",
                        format_args!("{micros} microseconds since 1970-01-01"),
                        TIMESTAMP_RANGE,
                    )
                })
            }
        }
    }
}

/// Deserialize timestamp from the `YYYY-MM-DD HH:MM:SS.fff` format.
/// For a flexible deserialization framework use deserialize_with_context.
impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        // `timestamp_str: &'de` doesn't work for JSON, which escapes strings
        // and can only deserialize into an owned string.
        let timestamp_str: Cow<'de, str> = Deserialize::deserialize(deserializer)?;

        let timestamp =
            datetime::DateTime::parse(timestamp_str.trim(), "%F %T%.f").map_err(|e| {
                D::Error::custom(format!(
                    "invalid timestamp string '{timestamp_str}': {e} (expected format: '%F %T%.f')"
                ))
            })?;

        Self::legal_from_microseconds(timestamp.without_leap_second().epoch_micros()).ok_or_else(
            || {
                decoded_out_of_range(
                    "timestamp",
                    format_args!("'{timestamp_str}'"),
                    TIMESTAMP_RANGE,
                )
            },
        )
    }
}

impl Timestamp {
    /// Create a new [Timestamp] from a number of milliseconds since the
    /// Unix epoch (January 1, 1970)
    pub const fn from_milliseconds(milliseconds: i64) -> Self {
        Self {
            microseconds: milliseconds * 1000,
        }
    }

    /// Create a new [Timestamp] from a number of microseconds since the
    /// Unix epoch (January 1, 1970)
    pub const fn from_microseconds(microseconds: i64) -> Self {
        Self { microseconds }
    }

    /// Return the number of millliseconds elapsed since the Unix
    /// epoch (January 1st, 1970), rounded down
    pub fn milliseconds(&self) -> i64 {
        self.microseconds.div_euclid(1000)
    }

    /// Return the number of microseconds elapsed since the Unix
    /// epoch (January 1st, 1970)
    pub fn microseconds(&self) -> i64 {
        self.microseconds
    }

    /// The date and time of this [Timestamp]. Panics for a value that no calendar date has.
    pub fn to_civil(&self) -> datetime::DateTime {
        datetime::DateTime::from_epoch_micros(self.microseconds)
            .unwrap_or_else(|| panic!("Could not convert {:?} to DateTime", self))
    }

    /// The [Timestamp] at `datetime`, rounded to the microsecond.
    pub fn from_civil(datetime: datetime::DateTime) -> Self {
        let micros = i64::from((datetime.nanosecond() + 500) / 1000);
        Self {
            microseconds: datetime.epoch_seconds() * 1_000_000 + micros,
        }
    }

    /// Convert a [Timestamp] to a [jiff::civil::DateTime]. Panics for a value outside the years
    /// -9999 to 9999.
    pub fn to_jiff(&self) -> jiff::civil::DateTime {
        self.to_civil()
            .try_into()
            .unwrap_or_else(|e| panic!("Could not convert {self:?} to DateTime: {e}"))
    }

    /// Create a [Timestamp] from a [jiff::civil::DateTime], rounded to the microsecond.
    pub fn from_jiff(datetime: jiff::civil::DateTime) -> Self {
        Self::from_civil(datetime.into())
    }

    /// Create a [Timestamp] from a [Date].  The result represents the
    /// midnight of the start of the date.
    pub fn from_date(date: Date) -> Self {
        Timestamp::from_civil(date.to_civil().midnight())
    }

    /// Get the [Date] part of a [Timestamp]
    pub fn get_date(&self) -> Date {
        let dt = datetime::DateTime::from_epoch_micros(self.microseconds)
            .unwrap_or_else(|| panic!("{self} TIMESTAMP out of range"));
        Date::from_civil(dt.date())
    }

    /// The [Timestamp] `microseconds` after the Unix epoch, or `None` if it
    /// is outside the range 0001-01-01 00:00:00 to 9999-12-31 23:59:59.999999.
    pub fn legal_from_microseconds(microseconds: i64) -> Option<Self> {
        let dt = datetime::DateTime::from_epoch_micros(microseconds)?;
        (1..=9999)
            .contains(&dt.year())
            .then_some(Self { microseconds })
    }

    /// The [Timestamp] `milliseconds` after the Unix epoch, or `None` if it
    /// is outside the legal range.
    pub fn legal_from_milliseconds(milliseconds: i64) -> Option<Self> {
        Self::legal_from_microseconds(milliseconds.checked_mul(1000)?)
    }

    /// The first legal [Timestamp], 0001-01-01 00:00:00.
    pub const FIRST_LEGAL: Self = Self {
        microseconds: -62_135_596_800_000_000,
    };

    /// The last legal [Timestamp], 9999-12-31 23:59:59.999999.
    pub const LAST_LEGAL: Self = Self {
        microseconds: 253_402_300_799_999_999,
    };

    /// The [Timestamp] `microseconds` after the Unix epoch, clamped to the
    /// range 0001-01-01 00:00:00 to 9999-12-31 23:59:59.999999.
    pub fn clamped_from_microseconds(microseconds: i64) -> Self {
        let microseconds = microseconds.clamp(
            Self::FIRST_LEGAL.microseconds,
            Self::LAST_LEGAL.microseconds,
        );
        Self { microseconds }
    }

    /// The [Timestamp] for `dt`, or `None` if it is outside the legal range.
    /// The range check follows the rounding of `dt` to microseconds.
    pub fn legal_from_civil(dt: datetime::DateTime) -> Option<Self> {
        Self::legal_from_microseconds(Self::from_civil(dt).microseconds)
    }
}

/////////////////////////////////////////////////////////////////////////////////////////////

/// Represents an instant, represented as a Timestamp in UTC timezone
#[derive(
    Default,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    SizeOf,
    rkyv::Archive,
    rkyv::Serialize,
    serde::Serialize,
    IsNone,
    OrdRepr,
)]
#[archive_attr(derive(Clone, Ord, Eq, PartialEq, PartialOrd))]
#[archive(compare(PartialEq, PartialOrd))]
#[serde(transparent)]
pub struct TimestampTz {
    // since unix epoch
    microseconds: i64,
}

#[doc(hidden)]
impl From<Timestamp> for TimestampTz {
    fn from(value: Timestamp) -> Self {
        TimestampTz {
            microseconds: value.microseconds,
        }
    }
}

#[doc(hidden)]
impl<D> ::rkyv::Deserialize<TimestampTz, D> for ArchivedTimestampTz
where
    D: ::rkyv::Fallible + ::core::any::Any,
{
    fn deserialize(&self, deserializer: &mut D) -> Result<TimestampTz, D::Error> {
        let value: i64 = self.microseconds.deserialize(deserializer)?;
        Ok(TimestampTz::from_microseconds(value))
    }
}

#[doc(hidden)]
impl ToInteger<i64> for TimestampTz {
    #[doc(hidden)]
    fn to_integer(&self) -> i64 {
        self.microseconds
    }
}

#[doc(hidden)]
impl FromInteger<i64> for TimestampTz {
    #[doc(hidden)]
    fn from_integer(value: &i64) -> Self {
        TimestampTz {
            microseconds: *value,
        }
    }
}

impl Debug for TimestampTz {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match datetime::DateTime::from_epoch_micros(self.microseconds) {
            Some(datetime) => write!(f, "{}", datetime.format_utc("%F %T%.f%:z")),
            None => write!(
                f,
                "timestamp with time zone value '{}' out of range",
                self.microseconds
            ),
        }
    }
}

impl fmt::Display for TimestampTz {
    // The format is chosen so that CAST(CAST(ts AS VARCHAR) AS TIMESTAMP WITH TIME ZONE) = ts
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Some(dt) = datetime::DateTime::from_epoch_micros(self.microseconds) else {
            return Debug::fmt(self, f);
        };
        let month = dt.month();
        let day = dt.day();
        let year = dt.year();
        let hr = dt.hour();
        let min = dt.minute();
        let sec = dt.second();
        let micro = dt.nanosecond() / 1000;
        if micro == 0 {
            write!(
                f,
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02} +00:00",
                year, month, day, hr, min, sec
            )
        } else {
            write!(
                f,
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06} +00:00",
                year, month, day, hr, min, sec, micro
            )
        }
    }
}

impl SerializeWithContext<SqlSerdeConfig> for TimestampTz {
    fn serialize_with_context<S>(
        &self,
        serializer: S,
        context: &SqlSerdeConfig,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let datetime = || {
            datetime::DateTime::from_epoch_micros(self.microseconds).ok_or_else(|| {
                S::Error::custom(format!(
                    "timestamp with time zone value '{}' out of range",
                    self.microseconds
                ))
            })
        };
        match context.timestamp_tz_format {
            TimestampFormat::Default => {
                serializer.serialize_str(&datetime()?.format_utc("%F %T%.f%:z").to_string())
            }
            TimestampFormat::Rfc3339 => serializer.serialize_str(&datetime()?.to_rfc3339()),
            TimestampFormat::String(format_string) => {
                serializer.serialize_str(&datetime()?.format_utc(format_string).to_string())
            }
            TimestampFormat::MillisSinceEpoch => serializer.serialize_i64(self.milliseconds()),
            TimestampFormat::MicrosSinceEpoch | TimestampFormat::MicrosSinceEpochOrString(_) => {
                serializer.serialize_i64(self.microseconds)
            }
        }
    }
}

impl<'de, AUX> DeserializeWithContext<'de, SqlSerdeConfig, AUX> for TimestampTz {
    fn deserialize_with_context<D>(
        deserializer: D,
        config: &'de SqlSerdeConfig,
    ) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match config.timestamp_tz_format {
            TimestampFormat::Default | TimestampFormat::Rfc3339 => {
                let timestamp_str: Cow<'de, str> = Deserialize::deserialize(deserializer)?;

                let dateTime =
                    OffsetDateTime::parse_rfc3339(timestamp_str.trim()).map_err(|e| {
                        D::Error::custom(format!(
                            "invalid RFC3339 timestamp with timezone string '{timestamp_str}': {e}"
                        ))
                    })?;

                Self::legal_from_microseconds(dateTime.utc().without_leap_second().epoch_micros())
                    .ok_or_else(|| {
                        decoded_out_of_range(
                            "timestamp with time zone",
                            format_args!("'{timestamp_str}'"),
                            TIMESTAMP_RANGE,
                        )
                    })
            }
            TimestampFormat::String(format) => {
                // `timestamp_str: &'de` doesn't work for JSON, which escapes strings
                // and can only deserialize into an owned string.
                let timestamp_str: Cow<'de, str> = Deserialize::deserialize(deserializer)?;
                let timestamp = datetime::DateTime::parse(timestamp_str.trim(), format)
                    .map_err(|e| {
                        D::Error::custom(format!("invalid timestamp string '{timestamp_str}': {e} (expected format: '{format}')"))
                    })?;

                Self::legal_from_microseconds(timestamp.without_leap_second().epoch_micros())
                    .ok_or_else(|| {
                        decoded_out_of_range(
                            "timestamp with time zone",
                            format_args!("'{timestamp_str}'"),
                            TIMESTAMP_RANGE,
                        )
                    })
            }
            TimestampFormat::MillisSinceEpoch => {
                let millis: i64 = Deserialize::deserialize(deserializer)?;
                millis
                    .checked_mul(1000)
                    .and_then(Self::legal_from_microseconds)
                    .ok_or_else(|| {
                        decoded_out_of_range(
                            "timestamp with time zone",
                            format_args!("{millis} milliseconds since 1970-01-01"),
                            TIMESTAMP_RANGE,
                        )
                    })
            }
            TimestampFormat::MicrosSinceEpoch | TimestampFormat::MicrosSinceEpochOrString(_) => {
                let micros: i64 = match config.timestamp_tz_format {
                    TimestampFormat::MicrosSinceEpochOrString(format) => {
                        deserializer.deserialize_any(MicrosOrStringVisitor(format))?
                    }
                    _ => Deserialize::deserialize(deserializer)?,
                };
                Self::legal_from_microseconds(micros).ok_or_else(|| {
                    decoded_out_of_range(
                        "timestamp with time zone",
                        format_args!("{micros} microseconds since 1970-01-01"),
                        TIMESTAMP_RANGE,
                    )
                })
            }
        }
    }
}

/// Deserialize timestamp from the `YYYY-MM-DD HH:MM:SS.fff offset` format.
/// For a flexible deserialization framework use deserialize_with_context.
impl<'de> Deserialize<'de> for TimestampTz {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        // `timestamp_str: &'de` doesn't work for JSON, which escapes strings
        // and can only deserialize into an owned string.
        let timestamp_str: Cow<'de, str> = Deserialize::deserialize(deserializer)?;

        let datetime =
            OffsetDateTime::parse(timestamp_str.trim(), "%F %T%.f%:z").map_err(|e| {
                D::Error::custom(format!(
                    "invalid timestamp with time zone string '{timestamp_str}': {e} (expected format: '%F %T%.f%:z')"
                ))
            })?;

        Self::legal_from_microseconds(datetime.utc().without_leap_second().epoch_micros())
            .ok_or_else(|| {
                decoded_out_of_range(
                    "timestamp with time zone",
                    format_args!("'{timestamp_str}'"),
                    TIMESTAMP_RANGE,
                )
            })
    }
}

impl TimestampTz {
    /// Create a new [TimestampTz] from a number of milliseconds since the
    /// Unix epoch (January 1, 1970)
    pub const fn from_milliseconds(milliseconds: i64) -> Self {
        Self {
            microseconds: milliseconds * 1000,
        }
    }

    /// Create a new [TimestampTz] from a number of microseconds since the
    /// Unix epoch (January 1, 1970)
    pub const fn from_microseconds(microseconds: i64) -> Self {
        Self { microseconds }
    }

    /// Return the number of millliseconds elapsed since the Unix
    /// epoch (January 1st, 1970), rounded down
    pub fn milliseconds(&self) -> i64 {
        self.microseconds.div_euclid(1000)
    }

    /// Return the number of microseconds elapsed since the Unix
    /// epoch (January 1st, 1970)
    pub fn microseconds(&self) -> i64 {
        self.microseconds
    }

    /// The date and time of this [TimestampTz] in UTC. Panics for a value that no calendar
    /// date has.
    pub fn to_civil(&self) -> datetime::DateTime {
        datetime::DateTime::from_epoch_micros(self.microseconds)
            .unwrap_or_else(|| panic!("Could not convert {:?} to DateTime", self))
    }

    /// Convert a [TimestampTz] to a [jiff::Timestamp], or `None` if jiff does not have it: a
    /// [jiff::Timestamp] ends at 9999-12-30 22:00:00 UTC.
    pub fn to_jiff(&self) -> Option<jiff::Timestamp> {
        jiff::Timestamp::from_microsecond(self.microseconds).ok()
    }

    /// Create a [TimestampTz] from a [jiff::Timestamp], rounded down to the microsecond.
    pub fn from_jiff(timestamp: jiff::Timestamp) -> Self {
        Self {
            microseconds: datetime::DateTime::from(timestamp).epoch_micros(),
        }
    }

    /// Convert a [Timestamp] to a [TimestampTz]
    pub fn from_timestamp(ts: Timestamp) -> Self {
        TimestampTz::from_microseconds(ts.microseconds)
    }

    /// The [TimestampTz] `microseconds` after the Unix epoch, or `None` if
    /// it is outside the range 0001-01-01 00:00:00 to 9999-12-31 23:59:59.999999 UTC.
    pub fn legal_from_microseconds(microseconds: i64) -> Option<Self> {
        Timestamp::legal_from_microseconds(microseconds).map(|_| Self { microseconds })
    }

    /// The [TimestampTz] `microseconds` after the Unix epoch, clamped to the
    /// range 0001-01-01 00:00:00 to 9999-12-31 23:59:59.999999 UTC.
    pub fn clamped_from_microseconds(microseconds: i64) -> Self {
        Self::from_timestamp(Timestamp::clamped_from_microseconds(microseconds))
    }
}

/// Parse a timestamp of the form %Y-%m-%d %H:%M:%S %z, where %z
/// is a IANA or offset timezone separated by a space.
#[doc(hidden)]
pub fn parse_timestamp_tz(st: &str) -> SqlResult<TimestampTz> {
    fn has_exactly_two_spaces(s: &str) -> bool {
        let mut count = 0;

        for b in s.bytes() {
            if b == b' ' {
                count += 1;
                if count > 2 {
                    return false;
                }
            }
        }

        count == 2
    }

    if !has_exactly_two_spaces(st) {
        return Err(SqlRuntimeError::with_summary(
            "Failed to parse [value withheld] as a TIMESTAMP WITH TIME ZONE: Expected format is '%Y-%m-%d %H:%M:%S%.f tz' (Timezone must be separated by a space)",
            format!(
                "Failed to parse '{st}' as a TIMESTAMP WITH TIME ZONE: Expected format is '%Y-%m-%d %H:%M:%S%.f tz' (Timezone must be separated by a space)"
            ),
        ));
    }
    let (ts, tz) = st.rsplit_once(' ').unwrap();

    // This does not produce errors; errors are produced later when calling local_to_utc
    let zone = Zone::parse(tz);
    let dt = datetime::DateTime::parse(ts, "%Y-%m-%d %H:%M:%S%.f").map_err(|e| {
        SqlRuntimeError::with_summary(
    "Failed to parse [value withheld] as a TIMESTAMP WITH TIME ZONE; Error while parsing TIMESTAMP component",
    format!(
            "Failed to parse '{st}' as a TIMESTAMP WITH TIME ZONE; Error while parsing TIMESTAMP component: {}",
            e
        ),
)
    })?;

    let result = zone.local_to_utc(dt.without_leap_second())?;
    TimestampTz::legal_from_microseconds(result.epoch_micros()).ok_or_else(|| {
        SqlRuntimeError::with_summary(
    format!("Failed to parse [value withheld] as a TIMESTAMP WITH TIME ZONE: the result is {TIMESTAMP_RANGE}"),
    format!(
            "Failed to parse '{st}' as a TIMESTAMP WITH TIME ZONE: the result is {TIMESTAMP_RANGE}"
        ),
)
    })
}

#[doc(hidden)]
#[derive(Debug, Clone)]
pub enum Zone {
    Iana(datetime::Zone),
    Offset(Offset),
    // Timezone string
    Invalid(String),
}

impl Zone {
    #[doc(hidden)]
    /// Parse either an IANA timezone or a numeric offset like "+09:00".
    fn parse(s: &str) -> Self {
        // Try IANA zone first
        if let Some(tz) = datetime::Zone::get(s) {
            return Zone::Iana(tz);
        }

        // Try numeric offset: +HH, +HH:MM, +HH:MM:SS
        if let Some(offset) = Self::parse_fixed_offset(s) {
            return Zone::Offset(offset);
        }

        // The time zone can come from a column.
        tracing::warn!(
            "failed to parse a time zone; the time zone is in the log at the debug level"
        );
        tracing::debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "failed to parse timezone '{}'",
            feldera_types::error::debug_detail(s)
        );
        Zone::Invalid(s.to_string())
    }

    #[doc(hidden)]
    /// Convert a string like +08:00 to an [Offset].
    // Apparently there is no library function to do this, since the format is not standard
    fn parse_fixed_offset(s: &str) -> Option<Offset> {
        static RE: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| {
            Regex::new(r"^([+-])([0-9]{2})(?::([0-9]{2})(?::([0-9]{2}))?)?$").unwrap()
        });

        let caps = RE.captures(s)?;
        let sign = if &caps[1] == "+" { 1 } else { -1 };

        let h: i32 = caps[2].parse().ok()?;
        let m: i32 = caps
            .get(3)
            .and_then(|m| m.as_str().parse().ok())
            .unwrap_or(0);
        let sec: i32 = caps
            .get(4)
            .and_then(|s| s.as_str().parse().ok())
            .unwrap_or(0);

        if h > 23 || m > 59 || sec > 59 {
            return None;
        }

        let total = sign * (h * 3600 + m * 60 + sec);
        Offset::from_seconds(total)
    }

    /// Interpret a local date and time in this zone as an instant in UTC.
    fn local_to_utc(&self, ts: datetime::DateTime) -> SqlResult<datetime::DateTime> {
        let offset_seconds = match self {
            Zone::Iana(tz) => match tz.local_offset(ts) {
                LocalOffset::Single(offset_seconds) => Some(offset_seconds),
                LocalOffset::Twice { .. } | LocalOffset::Never { .. } => None,
            },
            Zone::Offset(offset) => Some(offset.seconds()),
            Zone::Invalid(tz) => return Err(Self::invalid(tz)),
        };
        offset_seconds
            .and_then(|offset_seconds| ts.checked_add_seconds(-i64::from(offset_seconds)))
            .ok_or_else(|| self.unrepresentable(ts))
    }

    /// Convert a date and time in UTC into this zone.
    #[doc(hidden)]
    fn to_local(&self, utc: datetime::DateTime) -> SqlResult<datetime::DateTime> {
        let offset_seconds = match self {
            Zone::Iana(tz) => tz.offset_at(utc),
            Zone::Offset(offset) => offset.seconds(),
            Zone::Invalid(tz) => return Err(Self::invalid(tz)),
        };
        utc.checked_add_seconds(i64::from(offset_seconds))
            .ok_or_else(|| self.unrepresentable(utc))
    }

    fn unrepresentable(&self, ts: datetime::DateTime) -> Box<SqlRuntimeError> {
        SqlRuntimeError::with_summary(
            "Cannot represent timestamp [value withheld] in timezone [value withheld]",
            format!("Cannot represent timestamp {} in timezone {:?}", ts, self),
        )
    }

    fn invalid(tz: &str) -> Box<SqlRuntimeError> {
        SqlRuntimeError::with_summary(
            "Cannot parse timezone [value withheld]",
            format!("Cannot parse timezone {tz}"),
        )
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;

    /// The zones follow the rules of 2026, and a zone keeps its summer time after 2099.
    #[test]
    fn zones_follow_the_current_rules() {
        let convert = |zone: &str, utc: &str| {
            let utc = cast_to_Timestamp_s(SqlString::from_ref(utc)).unwrap();
            convert_timezone___(Zone::parse("UTC"), Zone::parse(zone), utc)
                .unwrap()
                .to_string()
        };
        for (zone, utc, local) in [
            (
                "America/Vancouver",
                "2026-12-26 12:00:00",
                "2026-12-26 05:00:00",
            ),
            (
                "America/Edmonton",
                "2026-12-26 12:00:00",
                "2026-12-26 06:00:00",
            ),
            (
                "America/Winnipeg",
                "2026-12-26 12:00:00",
                "2026-12-26 07:00:00",
            ),
            (
                "Africa/Casablanca",
                "2026-12-26 12:00:00",
                "2026-12-26 12:00:00",
            ),
            (
                "America/New_York",
                "2100-07-01 12:00:00",
                "2100-07-01 08:00:00",
            ),
        ] {
            assert_eq!(convert(zone, utc), local, "{zone}");
        }
        assert_eq!(
            parse_timestamp_tz("2026-12-15 00:00:00 America/Vancouver").unwrap(),
            parse_timestamp_tz("2026-12-15 07:00:00 UTC").unwrap()
        );
    }

    /// A time zone from a column stays out of the log lines at `info` and above.
    #[test]
    fn invalid_time_zone_is_logged_at_debug_only() {
        let events = crate::string::tests::capture_events(|| {
            assert!(matches!(Zone::parse("Secret/Zone42"), Zone::Invalid(_)));
        });
        let info_and_above: Vec<_> = events
            .iter()
            .filter(|(level, _)| *level <= tracing::Level::INFO)
            .collect();
        assert_eq!(info_and_above.len(), 1, "{events:?}");
        assert!(
            info_and_above
                .iter()
                .all(|(_, text)| !text.contains("Secret")),
            "{events:?}"
        );
        assert!(
            events
                .iter()
                .any(|(level, message)| *level == tracing::Level::DEBUG
                    && message.contains("Secret")),
            "{events:?}"
        );
    }

    #[test]
    fn test_parse_tstz() {
        // Check that the parsing from string accepts the same formats
        // accepted by the SQL compiler for literals.
        assert_eq!(
            parse_timestamp_tz("2020-01-01 10:10:10 UTC").unwrap(),
            TimestampTz::from_jiff("2020-01-01T10:10:10Z".parse().unwrap())
        );

        assert_eq!(
            parse_timestamp_tz("2020-01-01 10:10:10 America/New_York").unwrap(),
            TimestampTz::from_jiff("2020-01-01T15:10:10Z".parse().unwrap())
        );

        assert_eq!(
            parse_timestamp_tz("2020-01-01 10:10:10 +00:00").unwrap(),
            TimestampTz::from_jiff("2020-01-01T10:10:10Z".parse().unwrap())
        );

        let err = parse_timestamp_tz("2020-01-01T10:10:10+00:00").unwrap_err();
        assert_eq!(
            err.to_string(),
            "Failed to parse '2020-01-01T10:10:10+00:00' as a TIMESTAMP WITH TIME ZONE: Expected format is '%Y-%m-%d %H:%M:%S%.f tz' (Timezone must be separated by a space)"
        );

        let err = parse_timestamp_tz("2020-01-01 10:10 +00:00").unwrap_err();
        assert_eq!(
            err.to_string(),
            "Failed to parse '2020-01-01 10:10 +00:00' as a TIMESTAMP WITH TIME ZONE; Error while parsing TIMESTAMP component: premature end of input"
        );
    }

    #[test]
    fn test_valid_hours_only() {
        assert_eq!(
            Zone::parse_fixed_offset("+09"),
            Some(Offset::from_seconds(9 * 3600).unwrap())
        );
        assert_eq!(
            Zone::parse_fixed_offset("-05"),
            Some(Offset::from_seconds(-5 * 3600).unwrap())
        );
    }

    #[test]
    fn test_valid_hours_minutes() {
        assert_eq!(
            Zone::parse_fixed_offset("+09:30"),
            Some(Offset::from_seconds(9 * 3600 + 30 * 60).unwrap())
        );
        assert_eq!(
            Zone::parse_fixed_offset("-02:45"),
            Some(Offset::from_seconds(-(2 * 3600 + 45 * 60)).unwrap())
        );
    }

    #[test]
    fn test_valid_hours_minutes_seconds() {
        assert_eq!(
            Zone::parse_fixed_offset("+09:00:30"),
            Some(Offset::from_seconds(9 * 3600 + 30).unwrap())
        );
        assert_eq!(
            Zone::parse_fixed_offset("-01:02:03"),
            Some(Offset::from_seconds(-(3600 + 2 * 60 + 3)).unwrap())
        );
    }

    #[test]
    fn test_zero_offset() {
        assert_eq!(
            Zone::parse_fixed_offset("+00"),
            Some(Offset::from_seconds(0).unwrap())
        );
        assert_eq!(
            Zone::parse_fixed_offset("-00:00"),
            Some(Offset::from_seconds(0).unwrap())
        );
    }

    #[test]
    fn test_invalid_missing_sign() {
        assert_eq!(Zone::parse_fixed_offset("09"), None);
        assert_eq!(Zone::parse_fixed_offset("09:00"), None);
    }

    #[test]
    fn test_invalid_bad_format() {
        assert_eq!(Zone::parse_fixed_offset("+9"), None);
        assert_eq!(Zone::parse_fixed_offset("+0900"), None);
        assert_eq!(Zone::parse_fixed_offset("+09:"), None);
        assert_eq!(Zone::parse_fixed_offset("+:"), None);
        assert_eq!(Zone::parse_fixed_offset("+09:0"), None);
        assert_eq!(Zone::parse_fixed_offset("+09:00:0"), None);
        assert_eq!(Zone::parse_fixed_offset("++09:00"), None);
    }

    #[test]
    fn test_invalid_out_of_range() {
        assert_eq!(Zone::parse_fixed_offset("+24"), None);
        assert_eq!(Zone::parse_fixed_offset("+23:60"), None);
        assert_eq!(Zone::parse_fixed_offset("+10:00:60"), None);
        assert_eq!(Zone::parse_fixed_offset("-25:00"), None);
    }

    #[test]
    fn test_valid_edge_boundaries() {
        assert_eq!(
            Zone::parse_fixed_offset("+23:59:59"),
            Some(Offset::from_seconds(23 * 3600 + 59 * 60 + 59).unwrap())
        );
        assert_eq!(
            Zone::parse_fixed_offset("-23:59:59"),
            Some(Offset::from_seconds(-(23 * 3600 + 59 * 60 + 59)).unwrap())
        );
    }
}

#[doc(hidden)]
pub fn parse_timezone_(tz: SqlString) -> Zone {
    Zone::parse(tz.str())
}

some_function1!(parse_timezone, SqlString, Zone);

#[doc(hidden)]
pub fn convert_timezone___(src_tz: Zone, dst_tz: Zone, ts: Timestamp) -> Option<Timestamp> {
    let naive = ts.to_civil();
    let utc = src_tz.local_to_utc(naive).ok()?;
    let result = dst_tz.to_local(utc).ok()?;
    Timestamp::legal_from_civil(result)
}

some_nullable_function3!(convert_timezone, Zone, Zone, Timestamp, Timestamp);

#[doc(hidden)]
pub fn now() -> Timestamp {
    TimestampTz::from_jiff(jiff::Timestamp::now()).into()
}

#[doc(hidden)]
pub fn make_timestampNN(date: Option<Date>, time: Option<Time>) -> Option<Timestamp> {
    // Only one variant of this function is needed
    let date = date?;
    let time = time?;
    let dt = date.to_civil().at(time.to_civil());
    Some(Timestamp::from_civil(dt))
}

#[doc(hidden)]
pub fn plus_Timestamp_Timestamp_ShortInterval__(
    left: Timestamp,
    right: ShortInterval,
) -> Timestamp {
    left.microseconds
        .checked_add(right.microseconds())
        .and_then(Timestamp::legal_from_microseconds)
        .unwrap_or_else(|| panic!("Cannot add interval '{right:?}' to timestamp '{left}'"))
}

some_function2!(
    plus_Timestamp_Timestamp_ShortInterval,
    Timestamp,
    ShortInterval,
    Timestamp
);

#[doc(hidden)]
pub fn plus_TimestampTz_TimestampTz_ShortInterval__(
    left: TimestampTz,
    right: ShortInterval,
) -> TimestampTz {
    left.microseconds
        .checked_add(right.microseconds())
        .and_then(TimestampTz::legal_from_microseconds)
        .unwrap_or_else(|| panic!("Cannot add interval '{right:?}' to timestamp '{left}'"))
}

some_function2!(
    plus_TimestampTz_TimestampTz_ShortInterval,
    TimestampTz,
    ShortInterval,
    TimestampTz
);

#[doc(hidden)]
pub fn plus_Timestamp_Timestamp_LongInterval__(left: Timestamp, right: LongInterval) -> Timestamp {
    left.to_civil()
        .checked_add_months(i64::from(right.months()))
        .and_then(Timestamp::legal_from_civil)
        .unwrap_or_else(|| panic!("Cannot add interval '{right:?}' to timestamp '{left}'"))
}

some_function2!(
    plus_Timestamp_Timestamp_LongInterval,
    Timestamp,
    LongInterval,
    Timestamp
);

#[doc(hidden)]
pub fn plus_TimestampTz_TimestampTz_LongInterval__(
    left: TimestampTz,
    right: LongInterval,
) -> TimestampTz {
    let result = plus_Timestamp_Timestamp_LongInterval__(left.into(), right);
    result.into()
}

some_function2!(
    plus_TimestampTz_TimestampTz_LongInterval,
    TimestampTz,
    LongInterval,
    TimestampTz
);

#[doc(hidden)]
pub fn minus_Timestamp_Timestamp_LongInterval__(left: Timestamp, right: LongInterval) -> Timestamp {
    left.to_civil()
        .checked_add_months(-i64::from(right.months()))
        .and_then(Timestamp::legal_from_civil)
        .unwrap_or_else(|| panic!("Cannot subtract interval '{right:?}' from timestamp '{left}'"))
}

some_function2!(
    minus_Timestamp_Timestamp_LongInterval,
    Timestamp,
    LongInterval,
    Timestamp
);

#[doc(hidden)]
pub fn minus_TimestampTz_TimestampTz_LongInterval__(
    left: TimestampTz,
    right: LongInterval,
) -> TimestampTz {
    let result = minus_Timestamp_Timestamp_LongInterval__(left.into(), right);
    result.into()
}

some_function2!(
    minus_TimestampTz_TimestampTz_LongInterval,
    TimestampTz,
    LongInterval,
    TimestampTz
);

#[doc(hidden)]
pub fn plus_Timestamp_Date_ShortInterval__(left: Date, right: ShortInterval) -> Timestamp {
    plus_Timestamp_Timestamp_ShortInterval__(cast_to_Timestamp_Date(left).unwrap(), right)
}

some_function2!(
    plus_Timestamp_Date_ShortInterval,
    Date,
    ShortInterval,
    Timestamp
);

#[doc(hidden)]
pub fn minus_ShortInterval_Timestamp_Timestamp__(
    left: Timestamp,
    right: Timestamp,
) -> ShortInterval {
    ShortInterval::from_microseconds(left.microseconds - right.microseconds)
}

some_function2!(
    minus_ShortInterval_Timestamp_Timestamp,
    Timestamp,
    Timestamp,
    ShortInterval
);

#[doc(hidden)]
pub fn minus_ShortInterval_TimestampTz_TimestampTz__(
    left: TimestampTz,
    right: TimestampTz,
) -> ShortInterval {
    ShortInterval::from_microseconds(left.microseconds - right.microseconds)
}

some_function2!(
    minus_ShortInterval_TimestampTz_TimestampTz,
    TimestampTz,
    TimestampTz,
    ShortInterval
);

#[doc(hidden)]
pub fn minus_ShortInterval_Time_Time__(left: Time, right: Time) -> ShortInterval {
    ShortInterval::from_microseconds(
        (left.nanoseconds() as i64 - right.nanoseconds() as i64) / 1000,
    )
}

some_function2!(minus_ShortInterval_Time_Time, Time, Time, ShortInterval);

#[doc(hidden)]
pub fn minus_Timestamp_Timestamp_ShortInterval__(
    left: Timestamp,
    right: ShortInterval,
) -> Timestamp {
    left.microseconds()
        .checked_sub(right.microseconds())
        .and_then(Timestamp::legal_from_microseconds)
        .unwrap_or_else(|| panic!("Cannot subtract interval '{right:?}' from timestamp '{left}'"))
}

some_function2!(
    minus_Timestamp_Timestamp_ShortInterval,
    Timestamp,
    ShortInterval,
    Timestamp
);

#[doc(hidden)]
pub fn minus_TimestampTz_TimestampTz_ShortInterval__(
    left: TimestampTz,
    right: ShortInterval,
) -> TimestampTz {
    left.microseconds()
        .checked_sub(right.microseconds())
        .and_then(TimestampTz::legal_from_microseconds)
        .unwrap_or_else(|| panic!("Cannot subtract interval '{right:?}' from timestamp '{left}'"))
}

some_function2!(
    minus_TimestampTz_TimestampTz_ShortInterval,
    TimestampTz,
    ShortInterval,
    TimestampTz
);

#[doc(hidden)]
pub fn minus_Timestamp_Date_ShortInterval__(left: Date, right: ShortInterval) -> Timestamp {
    minus_Timestamp_Timestamp_ShortInterval__(cast_to_Timestamp_Date(left).unwrap(), right)
}

some_function2!(
    minus_Timestamp_Date_ShortInterval,
    Date,
    ShortInterval,
    Timestamp
);

#[doc(hidden)]
pub fn plus_Date_Date_ShortInterval__(left: Date, right: ShortInterval) -> Date {
    let days = right.microseconds() / (86400i64 * 1000 * 1000);
    Date::legal_from_days(left.days() as i64 + days).unwrap_or_else(|| {
        panic!(
            "Cannot add interval '{:?}' to date '{:?}'",
            right,
            left.to_civil()
        )
    })
}

some_function2!(plus_Date_Date_ShortInterval, Date, ShortInterval, Date);

#[doc(hidden)]
pub fn minus_Date_Date_ShortInterval__(left: Date, right: ShortInterval) -> Date {
    let days = right.microseconds() / (86400i64 * 1000 * 1000);
    Date::legal_from_days(left.days() as i64 - days).unwrap_or_else(|| {
        panic!(
            "Cannot subtract interval '{:?}' from date '{:?}'",
            right,
            left.to_civil()
        )
    })
}

some_function2!(minus_Date_Date_ShortInterval, Date, ShortInterval, Date);

#[doc(hidden)]
pub fn plus_Date_Date_LongInterval__(left: Date, right: LongInterval) -> Date {
    let date = left.to_civil();
    date.checked_add_months(i64::from(right.months()))
        .and_then(Date::legal_from_civil)
        .unwrap_or_else(|| panic!("Cannot add interval '{:?}' to date '{:?}'", right, date))
}

some_function2!(plus_Date_Date_LongInterval, Date, LongInterval, Date);

#[doc(hidden)]
pub fn minus_Date_Date_LongInterval__(left: Date, right: LongInterval) -> Date {
    let date = left.to_civil();
    date.checked_add_months(-i64::from(right.months()))
        .and_then(Date::legal_from_civil)
        .unwrap_or_else(|| {
            panic!(
                "Cannot subtract interval '{:?}' from date '{:?}'",
                right, date
            )
        })
}

some_function2!(minus_Date_Date_LongInterval, Date, LongInterval, Date);

// Saturating forms of the TIMESTAMP and DATE arithmetic.  A result after 9999-12-31 is the
// last legal value, and a result before 0001-01-01 the first one.

#[doc(hidden)]
pub fn plus_saturating_Timestamp_Timestamp_ShortInterval__(
    left: Timestamp,
    right: ShortInterval,
) -> Timestamp {
    Timestamp::clamped_from_microseconds(left.microseconds().saturating_add(right.microseconds()))
}

#[doc(hidden)]
pub fn minus_saturating_Timestamp_Timestamp_ShortInterval__(
    left: Timestamp,
    right: ShortInterval,
) -> Timestamp {
    Timestamp::clamped_from_microseconds(left.microseconds().saturating_sub(right.microseconds()))
}

#[doc(hidden)]
pub fn plus_saturating_TimestampTz_TimestampTz_ShortInterval__(
    left: TimestampTz,
    right: ShortInterval,
) -> TimestampTz {
    TimestampTz::clamped_from_microseconds(left.microseconds().saturating_add(right.microseconds()))
}

#[doc(hidden)]
pub fn minus_saturating_TimestampTz_TimestampTz_ShortInterval__(
    left: TimestampTz,
    right: ShortInterval,
) -> TimestampTz {
    TimestampTz::clamped_from_microseconds(left.microseconds().saturating_sub(right.microseconds()))
}

#[doc(hidden)]
pub fn plus_saturating_Timestamp_Date_ShortInterval__(
    left: Date,
    right: ShortInterval,
) -> Timestamp {
    plus_saturating_Timestamp_Timestamp_ShortInterval__(left.to_timestamp(), right)
}

#[doc(hidden)]
pub fn minus_saturating_Timestamp_Date_ShortInterval__(
    left: Date,
    right: ShortInterval,
) -> Timestamp {
    minus_saturating_Timestamp_Timestamp_ShortInterval__(left.to_timestamp(), right)
}

/// `left` moved by `months`, or the legal [Timestamp] closest to the result when the result is
/// outside the legal range, which is in the direction of the move.
fn timestamp_plus_months_saturating(left: Timestamp, months: i64) -> Timestamp {
    let bound = if months < 0 {
        Timestamp::FIRST_LEGAL
    } else {
        Timestamp::LAST_LEGAL
    };
    left.to_civil()
        .checked_add_months(months)
        .and_then(Timestamp::legal_from_civil)
        .unwrap_or(bound)
}

#[doc(hidden)]
pub fn plus_saturating_Timestamp_Timestamp_LongInterval__(
    left: Timestamp,
    right: LongInterval,
) -> Timestamp {
    timestamp_plus_months_saturating(left, right.months() as i64)
}

#[doc(hidden)]
pub fn minus_saturating_Timestamp_Timestamp_LongInterval__(
    left: Timestamp,
    right: LongInterval,
) -> Timestamp {
    timestamp_plus_months_saturating(left, -(right.months() as i64))
}

#[doc(hidden)]
pub fn plus_saturating_TimestampTz_TimestampTz_LongInterval__(
    left: TimestampTz,
    right: LongInterval,
) -> TimestampTz {
    timestamp_plus_months_saturating(left.into(), right.months() as i64).into()
}

#[doc(hidden)]
pub fn minus_saturating_TimestampTz_TimestampTz_LongInterval__(
    left: TimestampTz,
    right: LongInterval,
) -> TimestampTz {
    timestamp_plus_months_saturating(left.into(), -(right.months() as i64)).into()
}

#[doc(hidden)]
pub fn plus_saturating_Date_Date_ShortInterval__(left: Date, right: ShortInterval) -> Date {
    let days = right.microseconds() / (86400i64 * 1000 * 1000);
    Date::clamped_from_days(left.days() as i64 + days)
}

#[doc(hidden)]
pub fn minus_saturating_Date_Date_ShortInterval__(left: Date, right: ShortInterval) -> Date {
    let days = right.microseconds() / (86400i64 * 1000 * 1000);
    Date::clamped_from_days(left.days() as i64 - days)
}

/// `left` moved by `months`, or the legal [Date] closest to the result when the result is
/// outside the legal range, which is in the direction of the move.
fn date_plus_months_saturating(left: Date, months: i64) -> Date {
    let bound = if months < 0 {
        Date::FIRST_LEGAL
    } else {
        Date::LAST_LEGAL
    };
    left.to_civil()
        .checked_add_months(months)
        .and_then(Date::legal_from_civil)
        .unwrap_or(bound)
}

#[doc(hidden)]
pub fn plus_saturating_Date_Date_LongInterval__(left: Date, right: LongInterval) -> Date {
    date_plus_months_saturating(left, right.months() as i64)
}

#[doc(hidden)]
pub fn minus_saturating_Date_Date_LongInterval__(left: Date, right: LongInterval) -> Date {
    date_plus_months_saturating(left, -(right.months() as i64))
}

#[doc(hidden)]
pub fn minus_LongInterval_Timestamp_Timestamp__(left: Timestamp, right: Timestamp) -> LongInterval {
    let swap = left < right;
    let ldate;
    let rdate;
    if swap {
        rdate = left.to_civil();
        ldate = right.to_civil();
    } else {
        ldate = left.to_civil();
        rdate = right.to_civil();
    }
    let ly = ldate.year();
    let lm = ldate.month() as i32;
    let ld = ldate.day() as i32;
    let lt = ldate.time();

    let ry = rdate.year();
    let mut rm = rdate.month() as i32;
    let rd = rdate.day() as i32;
    let rt = rdate.time();
    if (ld < rd) || ((ld == rd) && lt < rt) {
        // the full month is not yet elapsed
        rm += 1;
    }
    let months = (ly - ry) * 12 + lm - rm;
    LongInterval::from_months(if swap { -months } else { months })
}

some_function2!(
    minus_LongInterval_Timestamp_Timestamp,
    Timestamp,
    Timestamp,
    LongInterval
);

#[doc(hidden)]
pub fn minus_LongInterval_TimestampTz_TimestampTz__(
    left: TimestampTz,
    right: TimestampTz,
) -> LongInterval {
    minus_LongInterval_Timestamp_Timestamp__(left.into(), right.into())
}

some_function2!(
    minus_LongInterval_TimestampTz_TimestampTz,
    TimestampTz,
    TimestampTz,
    LongInterval
);

#[doc(hidden)]
pub fn extract_year_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    date.year().into()
}

#[doc(hidden)]
pub fn extract_year_TimestampTz(value: TimestampTz) -> i64 {
    extract_year_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_month_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    date.month().into()
}

#[doc(hidden)]
pub fn extract_month_TimestampTz(value: TimestampTz) -> i64 {
    extract_month_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_day_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    date.day().into()
}

#[doc(hidden)]
pub fn extract_day_TimestampTz(value: TimestampTz) -> i64 {
    extract_day_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_quarter_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    date.quarter().into()
}

#[doc(hidden)]
pub fn extract_quarter_TimestampTz(value: TimestampTz) -> i64 {
    extract_quarter_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_decade_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    (date.year() / 10).into()
}

#[doc(hidden)]
pub fn extract_decade_TimestampTz(value: TimestampTz) -> i64 {
    extract_decade_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_century_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    ((date.year() + 99) / 100).into()
}

#[doc(hidden)]
pub fn extract_century_TimestampTz(value: TimestampTz) -> i64 {
    extract_century_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_millennium_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    ((date.year() + 999) / 1000).into()
}

#[doc(hidden)]
pub fn extract_millennium_TimestampTz(value: TimestampTz) -> i64 {
    extract_millennium_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_isoyear_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    date.iso_week().year.into()
}

#[doc(hidden)]
pub fn extract_isoyear_TimestampTz(value: TimestampTz) -> i64 {
    extract_isoyear_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_week_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    date.iso_week().week.into()
}

#[doc(hidden)]
pub fn extract_week_TimestampTz(value: TimestampTz) -> i64 {
    extract_week_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_dow_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    (date.weekday().to_sunday_zero_offset() as i64) + Date::first_day_of_week()
}

#[doc(hidden)]
pub fn extract_dow_TimestampTz(value: TimestampTz) -> i64 {
    extract_dow_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_isodow_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    (date.weekday().to_monday_zero_offset() as i64) + 1
}

#[doc(hidden)]
pub fn extract_isodow_TimestampTz(value: TimestampTz) -> i64 {
    extract_isodow_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_doy_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil().date();
    date.ordinal().into()
}

#[doc(hidden)]
pub fn extract_doy_TimestampTz(value: TimestampTz) -> i64 {
    extract_doy_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_epoch_Timestamp(t: Timestamp) -> i64 {
    t.microseconds() / 1_000_000
}

#[doc(hidden)]
pub fn extract_epoch_TimestampTz(t: TimestampTz) -> i64 {
    extract_epoch_Timestamp(t.into())
}

#[doc(hidden)]
pub fn extract_millisecond_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil();
    (date.second() * 1000 + date.nanosecond() / 1_000_000).into()
}

#[doc(hidden)]
pub fn extract_millisecond_TimestampTz(value: TimestampTz) -> i64 {
    extract_millisecond_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_microsecond_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil();
    (date.second() * 1_000_000 + date.nanosecond() / 1_000).into()
}

#[doc(hidden)]
pub fn extract_microsecond_TimestampTz(value: TimestampTz) -> i64 {
    extract_microsecond_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_nanosecond_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil();
    (date.second() as i64) * 1_000_000_000i64 + date.nanosecond() as i64
}

#[doc(hidden)]
pub fn extract_nanosecond_TimestampTz(value: TimestampTz) -> i64 {
    extract_nanosecond_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_second_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil();
    date.second().into()
}

#[doc(hidden)]
pub fn extract_second_TimestampTz(value: TimestampTz) -> i64 {
    extract_second_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_minute_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil();
    date.minute().into()
}

#[doc(hidden)]
pub fn extract_minute_TimestampTz(value: TimestampTz) -> i64 {
    extract_minute_Timestamp(value.into())
}

#[doc(hidden)]
pub fn extract_hour_Timestamp(value: Timestamp) -> i64 {
    let date = value.to_civil();
    date.hour().into()
}

#[doc(hidden)]
pub fn extract_hour_TimestampTz(value: TimestampTz) -> i64 {
    extract_hour_Timestamp(value.into())
}

some_polymorphic_function1!(extract_year, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_month, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_day, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_quarter, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_decade, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_century, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_millennium, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_isoyear, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_week, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_dow, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_isodow, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_doy, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_epoch, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_millisecond, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_microsecond, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_nanosecond, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_second, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_minute, Timestamp, Timestamp, i64);
some_polymorphic_function1!(extract_hour, Timestamp, Timestamp, i64);

some_polymorphic_function1!(extract_year, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_month, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_day, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_quarter, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_decade, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_century, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_millennium, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_isoyear, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_week, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_dow, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_isodow, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_doy, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_epoch, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_millisecond, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_microsecond, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_nanosecond, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_second, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_minute, TimestampTz, TimestampTz, i64);
some_polymorphic_function1!(extract_hour, TimestampTz, TimestampTz, i64);

some_operator!(lt, Timestamp, Timestamp, bool);
some_operator!(gt, Timestamp, Timestamp, bool);
some_operator!(eq, Timestamp, Timestamp, bool);
some_operator!(neq, Timestamp, Timestamp, bool);
some_operator!(gte, Timestamp, Timestamp, bool);
some_operator!(lte, Timestamp, Timestamp, bool);

some_operator!(lt, TimestampTz, TimestampTz, bool);
some_operator!(gt, TimestampTz, TimestampTz, bool);
some_operator!(eq, TimestampTz, TimestampTz, bool);
some_operator!(neq, TimestampTz, TimestampTz, bool);
some_operator!(gte, TimestampTz, TimestampTz, bool);
some_operator!(lte, TimestampTz, TimestampTz, bool);

/// The timestamp `rounded`, the result of rounding `value` to a `unit`;
/// panics if the result is outside the legal range.
fn legal_timestamp_rounding(value: Timestamp, unit: &str, rounded: Timestamp) -> Timestamp {
    Timestamp::legal_from_microseconds(rounded.microseconds()).unwrap_or_else(|| {
        panic!("Rounding timestamp '{value}' to a {unit} produces a timestamp {TIMESTAMP_RANGE}")
    })
}

/// Defines the rounding `$name` of a [Timestamp] to a `$unit` from `[<$name _Timestamp_rounded>]`,
/// whose result may be outside the legal range.  `[<$name _Timestamp>]` panics for such a
/// result, and `[<$name _Timestamp_saturating>]` returns the closest legal timestamp.
macro_rules! timestamp_rounding {
    ($name: ident, $unit: literal) => {
        ::paste::paste! {
            #[doc(hidden)]
            pub fn [<$name _Timestamp>](value: Timestamp) -> Timestamp {
                legal_timestamp_rounding(value, $unit, [<$name _Timestamp_rounded>](value))
            }

            #[doc(hidden)]
            pub fn [<$name _Timestamp_saturating>](value: Timestamp) -> Timestamp {
                let rounded = [<$name _Timestamp_rounded>](value);
                Timestamp::clamped_from_microseconds(rounded.microseconds())
            }

            #[doc(hidden)]
            pub fn [<$name _TimestampTz_saturating>](value: TimestampTz) -> TimestampTz {
                [<$name _Timestamp_saturating>](value.into()).into()
            }
        }
    };
}

fn floor_millennium_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    let naive = datetime::Date::new((ts.year() / 1000) * 1000, 1, 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

timestamp_rounding!(floor_millennium, "millennium");

some_polymorphic_function1!(floor_millennium, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_millennium_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_millennium_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_millennium, TimestampTz, TimestampTz, TimestampTz);

fn floor_century_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    let naive = datetime::Date::new((ts.year() / 100) * 100, 1, 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

timestamp_rounding!(floor_century, "century");

some_polymorphic_function1!(floor_century, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_century_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_century_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_century, TimestampTz, TimestampTz, TimestampTz);

fn floor_decade_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    let naive = datetime::Date::new((ts.year() / 10) * 10, 1, 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

timestamp_rounding!(floor_decade, "decade");

some_polymorphic_function1!(floor_decade, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_decade_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_decade_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_decade, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn floor_year_Timestamp(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    let naive = datetime::Date::new(ts.year(), 1, 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

some_polymorphic_function1!(floor_year, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_year_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_year_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_year, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn floor_quarter_Timestamp(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    let naive = datetime::Date::new(ts.year(), (((ts.month() - 1) / 3) * 3) + 1, 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

some_polymorphic_function1!(floor_quarter, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_quarter_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_quarter_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_quarter, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn floor_month_Timestamp(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    let naive = datetime::Date::new(ts.year(), ts.month(), 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

some_polymorphic_function1!(floor_month, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_month_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_month_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_month, TimestampTz, TimestampTz, TimestampTz);

fn floor_week_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let wd = extract_dow_Timestamp(value) - Date::first_day_of_week();
    let notimeTs = floor_day_Timestamp(value);
    let interval = ShortInterval::from_seconds(wd * 86400);
    Timestamp::from_microseconds(notimeTs.microseconds() - interval.microseconds())
}

timestamp_rounding!(floor_week, "week");

some_polymorphic_function1!(floor_week, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_week_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_week_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_week, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn floor_day_Timestamp(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    let naive = datetime::Date::new(ts.year(), ts.month(), ts.day()).unwrap();
    Timestamp::from_civil(naive.midnight())
}

some_polymorphic_function1!(floor_day, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_day_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_day_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_day, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn floor_hour_Timestamp(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    let naive = datetime::Date::new(ts.year(), ts.month(), ts.day())
        .unwrap()
        .at(datetime::Time::new(ts.hour(), 0, 0, 0).unwrap());
    Timestamp::from_civil(naive)
}

some_polymorphic_function1!(floor_hour, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_hour_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_hour_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_hour, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn floor_minute_Timestamp(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    let naive = datetime::Date::new(ts.year(), ts.month(), ts.day())
        .unwrap()
        .at(datetime::Time::new(ts.hour(), ts.minute(), 0, 0).unwrap());
    Timestamp::from_civil(naive)
}

some_polymorphic_function1!(floor_minute, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_minute_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_minute_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_minute, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn floor_second_Timestamp(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    let naive = datetime::Date::new(ts.year(), ts.month(), ts.day())
        .unwrap()
        .at(datetime::Time::new(ts.hour(), ts.minute(), ts.second(), 0).unwrap());
    Timestamp::from_civil(naive)
}

some_polymorphic_function1!(floor_second, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_second_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_second_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_second, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn floor_millisecond_Timestamp(value: Timestamp) -> Timestamp {
    let floor = if value.microseconds < 0 {
        let md = -value.microseconds % 1000;
        if md == 0 {
            -((-value.microseconds) / 1000)
        } else {
            -((-value.microseconds) / 1000) - 1
        }
    } else {
        value.microseconds / 1000
    };
    Timestamp::from_milliseconds(floor)
}

some_polymorphic_function1!(floor_millisecond, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_millisecond_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_millisecond_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_millisecond, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn floor_microsecond_Timestamp(value: Timestamp) -> Timestamp {
    // we currently don't store more than microseconds, so this is a no-op
    value
}

some_polymorphic_function1!(floor_microsecond, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_microsecond_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_microsecond_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_microsecond, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn floor_nanosecond_Timestamp(value: Timestamp) -> Timestamp {
    // we currently don't store more than milliseconds, so this is a no-op
    value
}

some_polymorphic_function1!(floor_nanosecond, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn floor_nanosecond_TimestampTz(value: TimestampTz) -> TimestampTz {
    floor_nanosecond_Timestamp(value.into()).into()
}

some_polymorphic_function1!(floor_nanosecond, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
fn is_midnight(value: datetime::DateTime) -> bool {
    value.time() == datetime::Time::MIDNIGHT
}

fn ceil_millennium_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    if ts.year() % 1000 == 0 && ts.month() == 1 && ts.day() == 1 && is_midnight(ts) {
        return value;
    }
    let naive = datetime::Date::new((ts.year() / 1000 + 1) * 1000, 1, 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

timestamp_rounding!(ceil_millennium, "millennium");

some_polymorphic_function1!(ceil_millennium, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_millennium_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_millennium_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_millennium, TimestampTz, TimestampTz, TimestampTz);

fn ceil_century_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    if ts.year() % 100 == 0 && ts.month() == 1 && ts.day() == 1 && is_midnight(ts) {
        return value;
    }
    let naive = datetime::Date::new((ts.year() / 100 + 1) * 100, 1, 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

timestamp_rounding!(ceil_century, "century");

some_polymorphic_function1!(ceil_century, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_century_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_century_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_century, TimestampTz, TimestampTz, TimestampTz);

fn ceil_decade_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    if ts.year() % 10 == 0 && ts.month() == 1 && ts.day() == 1 && is_midnight(ts) {
        return value;
    }
    let naive = datetime::Date::new((ts.year() / 10 + 1) * 10, 1, 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

timestamp_rounding!(ceil_decade, "decade");

some_polymorphic_function1!(ceil_decade, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_decade_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_decade_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_decade, TimestampTz, TimestampTz, TimestampTz);

fn ceil_year_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    if ts.month() == 1 && ts.day() == 1 && is_midnight(ts) {
        return value;
    }
    let naive = datetime::Date::new(ts.year() + 1, 1, 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

timestamp_rounding!(ceil_year, "year");

some_polymorphic_function1!(ceil_year, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_year_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_year_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_year, TimestampTz, TimestampTz, TimestampTz);

fn ceil_quarter_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    if (ts.month() - 1).is_multiple_of(3) && ts.day() == 1 && is_midnight(ts) {
        return value;
    }
    let next_quarter_month = match ts.month() {
        1..=3 => 4,
        4..=6 => 7,
        7..=9 => 10,
        10..=12 => 1,
        _ => unreachable!(),
    };
    let year = if next_quarter_month == 1 {
        ts.year() + 1
    } else {
        ts.year()
    };
    let naive = datetime::Date::new(year, next_quarter_month, 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

timestamp_rounding!(ceil_quarter, "quarter");

some_polymorphic_function1!(ceil_quarter, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_quarter_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_quarter_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_quarter, TimestampTz, TimestampTz, TimestampTz);

fn ceil_month_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    if ts.day() == 1 && is_midnight(ts) {
        return value;
    }
    let month = if ts.month() == 12 { 1 } else { ts.month() + 1 };
    let year = if month == 1 { ts.year() + 1 } else { ts.year() };
    let naive = datetime::Date::new(year, month, 1).unwrap();
    Timestamp::from_civil(naive.midnight())
}

timestamp_rounding!(ceil_month, "month");

some_polymorphic_function1!(ceil_month, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_month_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_month_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_month, TimestampTz, TimestampTz, TimestampTz);

fn ceil_week_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let wd = extract_dow_Timestamp(value) - Date::first_day_of_week();
    let ts = value.to_civil();
    if wd == 0 && is_midnight(ts) {
        return value;
    }
    let notimeTs = floor_day_Timestamp(value);
    let interval = ShortInterval::from_seconds((7 - wd) * 86400);
    Timestamp::from_microseconds(notimeTs.microseconds() + interval.microseconds())
}

timestamp_rounding!(ceil_week, "week");

some_polymorphic_function1!(ceil_week, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_week_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_week_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_week, TimestampTz, TimestampTz, TimestampTz);

fn ceil_day_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    if is_midnight(ts) {
        return value;
    }
    let notimeTs = floor_day_Timestamp(value);
    let day = ShortInterval::from_seconds(86400);
    Timestamp::from_microseconds(notimeTs.microseconds() + day.microseconds())
}

timestamp_rounding!(ceil_day, "day");

some_polymorphic_function1!(ceil_day, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_day_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_day_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_day, TimestampTz, TimestampTz, TimestampTz);

fn ceil_hour_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    if ts.minute() == 0 && ts.second() == 0 && ts.nanosecond() == 0 {
        return value;
    }
    let floored = floor_hour_Timestamp(value);
    let hour = ShortInterval::from_seconds(3600);
    Timestamp::from_microseconds(floored.microseconds() + hour.microseconds())
}

timestamp_rounding!(ceil_hour, "hour");

some_polymorphic_function1!(ceil_hour, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_hour_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_hour_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_hour, TimestampTz, TimestampTz, TimestampTz);

fn ceil_minute_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    if ts.second() == 0 && ts.nanosecond() == 0 {
        return value;
    }
    let floored = floor_minute_Timestamp(value);
    let minute = ShortInterval::from_seconds(60);
    Timestamp::from_microseconds(floored.microseconds() + minute.microseconds())
}

timestamp_rounding!(ceil_minute, "minute");

some_polymorphic_function1!(ceil_minute, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_minute_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_minute_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_minute, TimestampTz, TimestampTz, TimestampTz);

fn ceil_second_Timestamp_rounded(value: Timestamp) -> Timestamp {
    let ts = value.to_civil();
    if ts.nanosecond() == 0 {
        return value;
    }
    let floored = floor_second_Timestamp(value);
    let second = ShortInterval::from_seconds(1);
    Timestamp::from_microseconds(floored.microseconds() + second.microseconds())
}

timestamp_rounding!(ceil_second, "second");

some_polymorphic_function1!(ceil_second, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_second_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_second_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_second, TimestampTz, TimestampTz, TimestampTz);

fn ceil_millisecond_Timestamp_rounded(value: Timestamp) -> Timestamp {
    // Euclidean division also rounds up timestamps before 1970
    let partial = value.microseconds.rem_euclid(1000) != 0;
    let millis = value.microseconds.div_euclid(1000) + i64::from(partial);
    Timestamp::from_milliseconds(millis)
}

timestamp_rounding!(ceil_millisecond, "millisecond");

some_polymorphic_function1!(ceil_millisecond, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_millisecond_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_millisecond_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_millisecond, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn ceil_microsecond_Timestamp(value: Timestamp) -> Timestamp {
    // We currently do not store more than milliseconds, so this is a no-op
    value
}

some_polymorphic_function1!(ceil_microsecond, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_microsecond_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_microsecond_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_microsecond, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn ceil_nanosecond_Timestamp(value: Timestamp) -> Timestamp {
    // We currently do not store more than milliseconds, so this is a no-op
    value
}

some_polymorphic_function1!(ceil_nanosecond, Timestamp, Timestamp, Timestamp);

#[doc(hidden)]
pub fn ceil_nanosecond_TimestampTz(value: TimestampTz) -> TimestampTz {
    ceil_nanosecond_Timestamp(value.into()).into()
}

some_polymorphic_function1!(ceil_nanosecond, TimestampTz, TimestampTz, TimestampTz);

/// The start of the TUMBLE window of size `i_us` microseconds and offset `t_us` microseconds
/// that contains `ts`.  The start may be outside the legal range.
fn tumble_start(ts: Timestamp, i_us: i64, t_us: i64) -> Timestamp {
    let shifted = ts.microseconds() as i128 - t_us as i128;
    let start = shifted - shifted.rem_euclid(i_us as i128) + t_us as i128;
    Timestamp::from_microseconds(start.clamp(i64::MIN as i128, i64::MAX as i128) as i64)
}

#[doc(hidden)]
pub fn tumble_Timestamp_ShortInterval(ts: Timestamp, i: ShortInterval) -> Timestamp {
    let start = tumble_start(ts, i.microseconds(), 0);
    legal_timestamp_rounding(ts, "TUMBLE window", start)
}

/// Saturating form of `tumble_Timestamp_ShortInterval`.
#[doc(hidden)]
pub fn tumble_Timestamp_ShortInterval_saturating(ts: Timestamp, i: ShortInterval) -> Timestamp {
    let start = tumble_start(ts, i.microseconds(), 0);
    Timestamp::clamped_from_microseconds(start.microseconds())
}

some_polymorphic_function2!(
    tumble,
    Timestamp,
    Timestamp,
    ShortInterval,
    ShortInterval,
    Timestamp
);

#[doc(hidden)]
pub fn tumble_TimestampTz_ShortInterval(ts: TimestampTz, i: ShortInterval) -> TimestampTz {
    tumble_Timestamp_ShortInterval(ts.into(), i).into()
}

/// Saturating form of `tumble_TimestampTz_ShortInterval`.
#[doc(hidden)]
pub fn tumble_TimestampTz_ShortInterval_saturating(
    ts: TimestampTz,
    i: ShortInterval,
) -> TimestampTz {
    tumble_Timestamp_ShortInterval_saturating(ts.into(), i).into()
}

some_polymorphic_function2!(
    tumble,
    TimestampTz,
    TimestampTz,
    ShortInterval,
    ShortInterval,
    TimestampTz
);

#[doc(hidden)]
pub fn tumble_Timestamp_ShortInterval_Time(ts: Timestamp, i: ShortInterval, t: Time) -> Timestamp {
    let t_us = (t.nanoseconds() / 1000) as i64;
    let start = tumble_start(ts, i.microseconds(), t_us);
    legal_timestamp_rounding(ts, "TUMBLE window", start)
}

/// Saturating form of `tumble_Timestamp_ShortInterval_Time`.
#[doc(hidden)]
pub fn tumble_Timestamp_ShortInterval_Time_saturating(
    ts: Timestamp,
    i: ShortInterval,
    t: Time,
) -> Timestamp {
    let t_us = (t.nanoseconds() / 1000) as i64;
    let start = tumble_start(ts, i.microseconds(), t_us);
    Timestamp::clamped_from_microseconds(start.microseconds())
}

some_polymorphic_function3!(
    tumble,
    Timestamp,
    Timestamp,
    ShortInterval,
    ShortInterval,
    Time,
    Time,
    Timestamp
);

#[doc(hidden)]
pub fn tumble_TimestampTz_ShortInterval_Time(
    ts: TimestampTz,
    i: ShortInterval,
    t: Time,
) -> TimestampTz {
    tumble_Timestamp_ShortInterval_Time(ts.into(), i, t).into()
}

/// Saturating form of `tumble_TimestampTz_ShortInterval_Time`.
#[doc(hidden)]
pub fn tumble_TimestampTz_ShortInterval_Time_saturating(
    ts: TimestampTz,
    i: ShortInterval,
    t: Time,
) -> TimestampTz {
    tumble_Timestamp_ShortInterval_Time_saturating(ts.into(), i, t).into()
}

some_polymorphic_function3!(
    tumble,
    TimestampTz,
    TimestampTz,
    ShortInterval,
    ShortInterval,
    Time,
    Time,
    TimestampTz
);

#[doc(hidden)]
pub fn tumble_Timestamp_ShortInterval_ShortInterval(
    ts: Timestamp,
    i: ShortInterval,
    t: ShortInterval,
) -> Timestamp {
    let start = tumble_start(ts, i.microseconds(), t.microseconds());
    legal_timestamp_rounding(ts, "TUMBLE window", start)
}

/// Saturating form of `tumble_Timestamp_ShortInterval_ShortInterval`.
#[doc(hidden)]
pub fn tumble_Timestamp_ShortInterval_ShortInterval_saturating(
    ts: Timestamp,
    i: ShortInterval,
    t: ShortInterval,
) -> Timestamp {
    let start = tumble_start(ts, i.microseconds(), t.microseconds());
    Timestamp::clamped_from_microseconds(start.microseconds())
}

some_polymorphic_function3!(
    tumble,
    Timestamp,
    Timestamp,
    ShortInterval,
    ShortInterval,
    ShortInterval,
    ShortInterval,
    Timestamp
);

#[doc(hidden)]
pub fn tumble_TimestampTz_ShortInterval_ShortInterval(
    ts: TimestampTz,
    i: ShortInterval,
    t: ShortInterval,
) -> TimestampTz {
    tumble_Timestamp_ShortInterval_ShortInterval(ts.into(), i, t).into()
}

/// Saturating form of `tumble_TimestampTz_ShortInterval_ShortInterval`.
#[doc(hidden)]
pub fn tumble_TimestampTz_ShortInterval_ShortInterval_saturating(
    ts: TimestampTz,
    i: ShortInterval,
    t: ShortInterval,
) -> TimestampTz {
    tumble_Timestamp_ShortInterval_ShortInterval_saturating(ts.into(), i, t).into()
}

some_polymorphic_function3!(
    tumble,
    TimestampTz,
    TimestampTz,
    ShortInterval,
    ShortInterval,
    ShortInterval,
    ShortInterval,
    TimestampTz
);

// Start of the first hop window that ends after ts, in microseconds.
// The windows start at all the multiples of `period` from `start`.
fn hop_first_window(
    ts: Timestamp,
    period: ShortInterval,
    size: ShortInterval,
    start: ShortInterval,
) -> i64 {
    let ts_us = ts.microseconds();
    let size_us = size.microseconds();
    let period_us = period.microseconds();
    let start_us = start.microseconds();
    // A window that starts at or before ts - size ends at or before ts
    let before = ts_us - size_us;
    before - (before - start_us).rem_euclid(period_us) + period_us
}

// Helper function used by the monotonicity analysis for hop table functions.
// The result is a lower bound for garbage collection, which may be below the
// legal range of Timestamps, so it is not checked.
#[doc(hidden)]
pub fn hop_first_window_timestamp<T>(
    ts: T,
    period: ShortInterval,
    size: ShortInterval,
    start: ShortInterval,
) -> T
where
    T: Into<Timestamp> + From<Timestamp>,
{
    Timestamp::from_microseconds(hop_first_window(ts.into(), period, size, start)).into()
}

#[doc(hidden)]
pub fn hop_windows_Timestamp_ShortInterval_ShortInterval_ShortInterval(
    ts: Timestamp,
    period: ShortInterval,
    size: ShortInterval,
    start: ShortInterval,
) -> Array<Timestamp> {
    let mut result = Vec::<Timestamp>::new();
    let mut window = hop_first_window(ts, period, size, start);
    // No window contains ts when it is in a gap between windows; then the first window starts after ts
    while window <= ts.microseconds() {
        let start = Timestamp::from_microseconds(window);
        result.push(legal_timestamp_rounding(ts, "HOP window", start));
        window += period.microseconds();
    }
    result.into()
}

#[doc(hidden)]
pub fn hop_windows_TimestampTz_ShortInterval_ShortInterval_ShortInterval(
    ts: TimestampTz,
    period: ShortInterval,
    size: ShortInterval,
    start: ShortInterval,
) -> Array<TimestampTz> {
    hop_windows_Timestamp_ShortInterval_ShortInterval_ShortInterval(ts.into(), period, size, start)
        .deref()
        .iter()
        .map(|t: &Timestamp| (*t).into())
        .collect::<Vec<TimestampTz>>()
        .into()
}

#[doc(hidden)]
pub fn hop_windows_TimestampN_ShortInterval_ShortInterval_ShortInterval(
    ts: Option<Timestamp>,
    period: ShortInterval,
    size: ShortInterval,
    start: ShortInterval,
) -> Array<Timestamp> {
    match ts {
        None => Vec::new().into(),
        Some(ts) => {
            hop_windows_Timestamp_ShortInterval_ShortInterval_ShortInterval(ts, period, size, start)
        }
    }
}

#[doc(hidden)]
pub fn hop_windows_TimestampTzN_ShortInterval_ShortInterval_ShortInterval(
    ts: Option<TimestampTz>,
    period: ShortInterval,
    size: ShortInterval,
    start: ShortInterval,
) -> Array<TimestampTz> {
    match ts {
        None => Vec::new().into(),
        Some(ts) => hop_windows_TimestampTz_ShortInterval_ShortInterval_ShortInterval(
            ts, period, size, start,
        ),
    }
}

#[doc(hidden)]
pub fn parse_timestamp__(format: SqlString, st: SqlString) -> Option<Timestamp> {
    let nt = datetime::DateTime::parse(st.str(), format.str());
    match nt {
        Ok(nt) => Timestamp::legal_from_civil(nt.without_leap_second()),
        Err(e) => match e.kind() {
            ParseErrorKind::BadFormat | ParseErrorKind::NotEnough | ParseErrorKind::Impossible => {
                panic!(
                    "Invalid format in PARSE_TIMESTAMP: '{}'\n{}",
                    format.str(),
                    e
                )
            }
            _ => None,
        },
    }
}

some_nullable_function2!(parse_timestamp, SqlString, SqlString, Timestamp);

/////////////////////////////////////////////////////////////////////////////////////////////
// Date

/// A representation of a Date in the Gregorian calendar.
/// The range of legal dates is 0001-01-01 to 9999-12-31.
#[derive(
    Default,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    SizeOf,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
    serde::Serialize,
    IsNone,
    OrdRepr,
)]
#[archive_attr(derive(Clone, Ord, Eq, PartialEq, PartialOrd))]
#[archive(compare(PartialEq, PartialOrd))]
#[serde(transparent)]
pub struct Date {
    // since unix epoch
    days: i32,
}

/// The day numbers of the legal dates, 0001-01-01 to 9999-12-31.
static LEGAL_DAYS: RangeInclusive<i64> =
    Date::FIRST_LEGAL.days as i64..=Date::LAST_LEGAL.days as i64;

impl Date {
    /// Create a [Date] from a number of days since the Unix epoch
    /// (January 1st, 1970).
    pub const fn from_days(days: i32) -> Self {
        Self { days }
    }

    /// Create a [Date] from a number of days since the Unix epoch, or
    /// `None` if the date is outside the legal range.
    pub fn legal_from_days(days: i64) -> Option<Self> {
        LEGAL_DAYS
            .contains(&days)
            .then(|| Self::from_days(days as i32))
    }

    /// The [Date] of a calendar date, or `None` if the date is outside the years 1 to 9999.
    pub fn legal_from_civil(date: datetime::Date) -> Option<Self> {
        (1..=9999)
            .contains(&date.year())
            .then(|| Self::from_civil(date))
    }

    /// The first legal [Date], 0001-01-01.
    pub const FIRST_LEGAL: Self =
        Self::from_days(datetime::Date::new(1, 1, 1).unwrap().epoch_days());

    /// The last legal [Date], 9999-12-31.
    pub const LAST_LEGAL: Self =
        Self::from_days(datetime::Date::new(9999, 12, 31).unwrap().epoch_days());

    /// The [Date] `days` after the Unix epoch, clamped to the range 0001-01-01 to 9999-12-31.
    pub fn clamped_from_days(days: i64) -> Self {
        let first = Self::FIRST_LEGAL.days as i64;
        let last = Self::LAST_LEGAL.days as i64;
        Self::from_days(days.clamp(first, last) as i32)
    }

    /// The [Date] of a calendar date.
    pub fn from_civil(date: datetime::Date) -> Self {
        Self {
            days: date.epoch_days(),
        }
    }

    /// The number of days in this [Date] since the Unix epoch
    /// (January 1, 1970).  The result will be negative for dates
    /// before 1970.
    pub fn days(&self) -> i32 {
        self.days
    }

    /// Convert a [Date] to a [Timestamp].  The time in the
    /// [Timestamp] is midnight at the start of the date.
    pub fn to_timestamp(&self) -> Timestamp {
        Timestamp::from_milliseconds((self.days as i64) * 86400 * 1000)
    }

    /// The calendar date of this [Date]. Panics for a value that no calendar date has.
    pub fn to_civil(&self) -> datetime::Date {
        datetime::Date::from_epoch_days(i64::from(self.days))
            .unwrap_or_else(|| panic!("Could not convert {self:?} to Date"))
    }

    /// Convert a [Date] to a [jiff::civil::Date]. Panics for a value outside the years -9999
    /// to 9999.
    pub fn to_jiff(&self) -> jiff::civil::Date {
        self.to_civil()
            .try_into()
            .unwrap_or_else(|e| panic!("Could not convert {self:?} to Date: {e}"))
    }

    /// Create a [Date] from a [jiff::civil::Date].
    pub fn from_jiff(date: jiff::civil::Date) -> Self {
        Self::from_civil(date.into())
    }

    #[doc(hidden)]
    pub fn first_day_of_week() -> i64 {
        // This should depend on the SQL dialect, but the calcite
        // optimizer seems to imply this for all dialects.
        1
    }
}

impl fmt::Debug for Date {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match datetime::Date::from_epoch_days(i64::from(self.days)) {
            Some(date) => write!(f, "{date}"),
            None => write!(f, "date value '{}' out of range", self.days),
        }
    }
}

impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Some(dt) = datetime::Date::from_epoch_days(i64::from(self.days)) else {
            return Debug::fmt(self, f);
        };
        let month = dt.month();
        let day = dt.day();
        let year = dt.year();
        write!(f, "{:04}-{:02}-{:02}", year, month, day)
    }
}

#[doc(hidden)]
impl ToInteger<i32> for Date {
    #[doc(hidden)]
    fn to_integer(&self) -> i32 {
        self.days()
    }
}

#[doc(hidden)]
impl FromInteger<i32> for Date {
    #[doc(hidden)]
    fn from_integer(value: &i32) -> Self {
        Self { days: *value }
    }
}

impl SerializeWithContext<SqlSerdeConfig> for Date {
    fn serialize_with_context<S>(
        &self,
        serializer: S,
        context: &SqlSerdeConfig,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match context.date_format {
            DateFormat::String(format_string) => {
                let date =
                    datetime::Date::from_epoch_days(i64::from(self.days)).ok_or_else(|| {
                        S::Error::custom(format!("date value '{}' out of range", self.days))
                    })?;

                serializer.serialize_str(&date.midnight().format_utc(format_string).to_string())
            }
            DateFormat::DaysSinceEpoch => serializer.serialize_i32(self.days),
        }
    }
}

impl<'de, AUX> DeserializeWithContext<'de, SqlSerdeConfig, AUX> for Date {
    fn deserialize_with_context<D>(
        deserializer: D,
        config: &'de SqlSerdeConfig,
    ) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match config.date_format {
            DateFormat::String(format) => {
                let str: Cow<'de, str> = Deserialize::deserialize(deserializer)?;

                let date = datetime::Date::parse(str.trim(), format).map_err(|e| {
                    D::Error::custom(format!(
                        "invalid date string '{str}': {e} (expected format: '{format}')"
                    ))
                })?;
                Self::legal_from_civil(date).ok_or_else(|| {
                    decoded_out_of_range("date", format_args!("'{str}'"), DATE_RANGE)
                })
            }
            DateFormat::DaysSinceEpoch => {
                let days = i32::deserialize(deserializer)?;
                Self::legal_from_days(days as i64).ok_or_else(|| {
                    decoded_out_of_range(
                        "date",
                        format_args!("{days} days since 1970-01-01"),
                        DATE_RANGE,
                    )
                })
            }
        }
    }
}

/// Deserialize date from the `YYYY-MM-DD` format.
impl<'de> Deserialize<'de> for Date {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let str: Cow<'de, str> = Deserialize::deserialize(deserializer)?;
        let date = datetime::Date::parse(str.trim(), "%Y-%m-%d").map_err(|e| {
            D::Error::custom(format!(
                "invalid date string '{str}': {e} (expected format: '%Y-%m-%d')"
            ))
        })?;
        Self::legal_from_civil(date)
            .ok_or_else(|| decoded_out_of_range("date", format_args!("'{str}'"), DATE_RANGE))
    }
}

some_operator!(lt, Date, Date, bool);
some_operator!(gt, Date, Date, bool);
some_operator!(eq, Date, Date, bool);
some_operator!(neq, Date, Date, bool);
some_operator!(gte, Date, Date, bool);
some_operator!(lte, Date, Date, bool);

/// The date `rounded`, the result of rounding `date` to a `unit`; panics
/// if the result is outside the legal range.
fn legal_rounding(date: datetime::Date, unit: &str, rounded: datetime::Date) -> Date {
    Date::legal_from_civil(rounded).unwrap_or_else(|| {
        panic!(
            "Rounding date '{date}' to a {unit} produces a date outside the range 0001-01-01 to 9999-12-31"
        )
    })
}

/// `rounded` if it is a legal date, otherwise the closest legal date.
fn clamped_rounding(rounded: datetime::Date) -> Date {
    let bound = if rounded.year() < 1 {
        Date::FIRST_LEGAL
    } else {
        Date::LAST_LEGAL
    };
    Date::legal_from_civil(rounded).unwrap_or(bound)
}

/// Defines the rounding `$name` of a [Date] to a `$unit` from `[<$name _Date_rounded>]`, whose
/// result may be outside the legal range.  `[<$name _Date>]` panics for such a result, and
/// `[<$name _Date_saturating>]` returns the closest legal date.
macro_rules! date_rounding {
    ($name: ident, $unit: literal) => {
        ::paste::paste! {
            #[doc(hidden)]
            pub fn [<$name _Date>](value: Date) -> Date {
                legal_rounding(value.to_civil(), $unit, [<$name _Date_rounded>](value))
            }

            #[doc(hidden)]
            pub fn [<$name _Date_saturating>](value: Date) -> Date {
                clamped_rounding([<$name _Date_rounded>](value))
            }
        }
    };
}

fn floor_millennium_Date_rounded(value: Date) -> datetime::Date {
    let d = value.to_civil();
    datetime::Date::new((d.year() / 1000) * 1000, 1, 1).unwrap()
}

date_rounding!(floor_millennium, "millennium");

some_polymorphic_function1!(floor_millennium, Date, Date, Date);

#[doc(hidden)]
pub fn make_date___(year: i32, month: i32, day: i32) -> Option<Date> {
    if !(1..=9999).contains(&year) {
        return None;
    }
    if month < 1 || day < 1 {
        return None;
    }
    let naive = datetime::Date::new(year, month as u32, day as u32)?;
    Some(Date::from_civil(naive))
}

some_nullable_function3!(make_date, i32, i32, i32, Date);

fn floor_century_Date_rounded(value: Date) -> datetime::Date {
    let d = value.to_civil();
    datetime::Date::new((d.year() / 100) * 100, 1, 1).unwrap()
}

date_rounding!(floor_century, "century");

some_polymorphic_function1!(floor_century, Date, Date, Date);

fn floor_decade_Date_rounded(value: Date) -> datetime::Date {
    let d = value.to_civil();
    datetime::Date::new((d.year() / 10) * 10, 1, 1).unwrap()
}

date_rounding!(floor_decade, "decade");

some_polymorphic_function1!(floor_decade, Date, Date, Date);

#[doc(hidden)]
pub fn floor_year_Date(value: Date) -> Date {
    let d = value.to_civil();
    let naive = datetime::Date::new(d.year(), 1, 1).unwrap();
    Date::from_civil(naive)
}

some_polymorphic_function1!(floor_year, Date, Date, Date);

#[doc(hidden)]
pub fn floor_quarter_Date(value: Date) -> Date {
    let d = value.to_civil();
    let naive = datetime::Date::new(d.year(), ((d.month() - 1) / 3) * 3 + 1, 1).unwrap();
    Date::from_civil(naive)
}

some_polymorphic_function1!(floor_quarter, Date, Date, Date);

#[doc(hidden)]
pub fn floor_month_Date(value: Date) -> Date {
    let d = value.to_civil();
    let naive = datetime::Date::new(d.year(), d.month(), 1).unwrap();
    Date::from_civil(naive)
}

some_polymorphic_function1!(floor_month, Date, Date, Date);

#[doc(hidden)]
pub fn floor_week_Date(value: Date) -> Date {
    let wd = extract_dow_Date(value) - Date::first_day_of_week();
    let interval = ShortInterval::from_seconds(wd * 86400);
    minus_Date_Date_ShortInterval__(value, interval)
}

some_polymorphic_function1!(floor_week, Date, Date, Date);

/// Saturating form of `floor_week_Date`.
#[doc(hidden)]
pub fn floor_week_Date_saturating(value: Date) -> Date {
    let wd = extract_dow_Date(value) - Date::first_day_of_week();
    let interval = ShortInterval::from_seconds(wd * 86400);
    minus_saturating_Date_Date_ShortInterval__(value, interval)
}

#[doc(hidden)]
pub fn floor_day_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(floor_day, Date, Date, Date);

#[doc(hidden)]
pub fn floor_hour_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(floor_hour, Date, Date, Date);

#[doc(hidden)]
pub fn floor_minute_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(floor_minute, Date, Date, Date);

#[doc(hidden)]
pub fn floor_second_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(floor_second, Date, Date, Date);

#[doc(hidden)]
pub fn floor_millisecond_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(floor_millisecond, Date, Date, Date);

#[doc(hidden)]
pub fn floor_microsecond_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(floor_microsecond, Date, Date, Date);

#[doc(hidden)]
pub fn floor_nanosecond_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(floor_nanosecond, Date, Date, Date);

fn ceil_millennium_Date_rounded(value: Date) -> datetime::Date {
    let d = value.to_civil();
    if d.year() % 1000 == 0 && d.month() == 1 && d.day() == 1 {
        return d;
    }
    datetime::Date::new((d.year() / 1000 + 1) * 1000, 1, 1).unwrap()
}

date_rounding!(ceil_millennium, "millennium");

some_polymorphic_function1!(ceil_millennium, Date, Date, Date);

fn ceil_century_Date_rounded(value: Date) -> datetime::Date {
    let d = value.to_civil();
    if d.year() % 100 == 0 && d.month() == 1 && d.day() == 1 {
        return d;
    }
    datetime::Date::new((d.year() / 100 + 1) * 100, 1, 1).unwrap()
}

date_rounding!(ceil_century, "century");

some_polymorphic_function1!(ceil_century, Date, Date, Date);

fn ceil_decade_Date_rounded(value: Date) -> datetime::Date {
    let d = value.to_civil();
    if d.year() % 10 == 0 && d.month() == 1 && d.day() == 1 {
        return d;
    }
    datetime::Date::new((d.year() / 10 + 1) * 10, 1, 1).unwrap()
}

date_rounding!(ceil_decade, "decade");

some_polymorphic_function1!(ceil_decade, Date, Date, Date);

fn ceil_year_Date_rounded(value: Date) -> datetime::Date {
    let d = value.to_civil();
    if d.month() == 1 && d.day() == 1 {
        return d;
    }
    datetime::Date::new(d.year() + 1, 1, 1).unwrap()
}

date_rounding!(ceil_year, "year");

some_polymorphic_function1!(ceil_year, Date, Date, Date);

fn ceil_quarter_Date_rounded(value: Date) -> datetime::Date {
    let d = value.to_civil();
    if (d.month() - 1).is_multiple_of(3) && d.day() == 1 {
        return d;
    }
    let next_quarter_month = match d.month() {
        1..=3 => 4,
        4..=6 => 7,
        7..=9 => 10,
        10..=12 => 1,
        _ => unreachable!(),
    };
    let year = if next_quarter_month == 1 {
        d.year() + 1
    } else {
        d.year()
    };
    datetime::Date::new(year, next_quarter_month, 1).unwrap()
}

date_rounding!(ceil_quarter, "quarter");

some_polymorphic_function1!(ceil_quarter, Date, Date, Date);

fn ceil_month_Date_rounded(value: Date) -> datetime::Date {
    let d = value.to_civil();
    if d.day() == 1 {
        return d;
    }
    let next_month = if d.month() == 12 { 1 } else { d.month() + 1 };
    let next_year = if next_month == 1 {
        d.year() + 1
    } else {
        d.year()
    };
    datetime::Date::new(next_year, next_month, 1).unwrap()
}

date_rounding!(ceil_month, "month");

some_polymorphic_function1!(ceil_month, Date, Date, Date);

#[doc(hidden)]
pub fn ceil_week_Date(value: Date) -> Date {
    let wd = extract_dow_Date(value) - Date::first_day_of_week();
    if wd == 0 {
        return value;
    }
    let interval = ShortInterval::from_seconds((7 - wd) * 86400);
    plus_Date_Date_ShortInterval__(value, interval)
}

some_polymorphic_function1!(ceil_week, Date, Date, Date);

/// Saturating form of `ceil_week_Date`.
#[doc(hidden)]
pub fn ceil_week_Date_saturating(value: Date) -> Date {
    let wd = extract_dow_Date(value) - Date::first_day_of_week();
    if wd == 0 {
        return value;
    }
    let interval = ShortInterval::from_seconds((7 - wd) * 86400);
    plus_saturating_Date_Date_ShortInterval__(value, interval)
}

#[doc(hidden)]
pub fn ceil_day_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(ceil_day, Date, Date, Date);

#[doc(hidden)]
pub fn ceil_hour_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(ceil_hour, Date, Date, Date);

#[doc(hidden)]
pub fn ceil_minute_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(ceil_minute, Date, Date, Date);

#[doc(hidden)]
pub fn ceil_second_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(ceil_second, Date, Date, Date);

#[doc(hidden)]
pub fn ceil_millisecond_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(ceil_millisecond, Date, Date, Date);

#[doc(hidden)]
pub fn ceil_microsecond_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(ceil_microsecond, Date, Date, Date);

#[doc(hidden)]
pub fn ceil_nanosecond_Date(value: Date) -> Date {
    value
}

some_polymorphic_function1!(ceil_nanosecond, Date, Date, Date);

// right - left
#[doc(hidden)]
pub fn minus_LongInterval_Date_Date__(left: Date, right: Date) -> LongInterval {
    // Logic adapted from https://github.com/mysql/mysql-server/blob/ea1efa9822d81044b726aab20c857d5e1b7e046a/sql/item_timefunc.cc
    let ld = left.to_civil();
    let rd = right.to_civil();

    let (beg, end, neg) = if ld > rd { (rd, ld, 1) } else { (ld, rd, -1) };

    let month_end = end.month() as i32;
    let month_beg = beg.month() as i32;
    let day_end = end.day();
    let day_beg = beg.day();

    // compute years
    let mut years = end.year() - beg.year();
    let adjust = month_end < month_beg || (month_end == month_beg && day_end < day_beg);
    if adjust {
        years -= 1;
    }

    // compute months
    let mut months = 12 * years;
    if adjust {
        months += 12 - (month_beg - month_end);
    } else {
        months += month_end - month_beg;
    }

    if day_end < day_beg {
        months -= 1;
    }

    LongInterval::from_months(months * neg)
}

some_function2!(minus_LongInterval_Date_Date, Date, Date, LongInterval);

#[doc(hidden)]
pub fn minus_ShortInterval_Date_Date__(left: Date, right: Date) -> ShortInterval {
    let ld = left.days() as i64;
    let rd = right.days() as i64;
    ShortInterval::from_seconds((ld - rd) * 86400)
}

some_function2!(minus_ShortInterval_Date_Date, Date, Date, ShortInterval);

#[doc(hidden)]
pub fn extract_year_Date(value: Date) -> i64 {
    let date = value.to_civil();
    date.year().into()
}

#[doc(hidden)]
pub fn extract_month_Date(value: Date) -> i64 {
    let date = value.to_civil();
    date.month().into()
}

#[doc(hidden)]
pub fn extract_day_Date(value: Date) -> i64 {
    let date = value.to_civil();
    date.day().into()
}

#[doc(hidden)]
pub fn extract_quarter_Date(value: Date) -> i64 {
    let date = value.to_civil();
    date.quarter().into()
}

#[doc(hidden)]
pub fn extract_decade_Date(value: Date) -> i64 {
    let date = value.to_civil();
    (date.year() / 10).into()
}

#[doc(hidden)]
pub fn extract_century_Date(value: Date) -> i64 {
    let date = value.to_civil();
    ((date.year() + 99) / 100).into()
}

#[doc(hidden)]
pub fn extract_millennium_Date(value: Date) -> i64 {
    let date = value.to_civil();
    ((date.year() + 999) / 1000).into()
}

#[doc(hidden)]
pub fn extract_isoyear_Date(value: Date) -> i64 {
    let date = value.to_civil();
    date.iso_week().year.into()
}

#[doc(hidden)]
pub fn extract_week_Date(value: Date) -> i64 {
    let date = value.to_civil();
    date.iso_week().week.into()
}

#[doc(hidden)]
pub fn extract_dow_Date(value: Date) -> i64 {
    let date = value.to_civil();
    (date.weekday().to_sunday_zero_offset() as i64) + Date::first_day_of_week()
}

#[doc(hidden)]
pub fn extract_isodow_Date(value: Date) -> i64 {
    let date = value.to_civil();
    (date.weekday().to_monday_zero_offset() as i64) + 1
}

#[doc(hidden)]
pub fn extract_doy_Date(value: Date) -> i64 {
    let date = value.to_civil();
    date.ordinal().into()
}

#[doc(hidden)]
pub fn extract_epoch_Date(value: Date) -> i64 {
    (value.days() as i64) * 86400
}

#[doc(hidden)]
pub fn extract_second_Date(_value: Date) -> i64 {
    0
}

#[doc(hidden)]
pub fn extract_minute_Date(_value: Date) -> i64 {
    0
}

#[doc(hidden)]
pub fn extract_hour_Date(_value: Date) -> i64 {
    0
}

#[doc(hidden)]
pub fn extract_millisecond_Date(_value: Date) -> i64 {
    0
}

#[doc(hidden)]
pub fn extract_microsecond_Date(_value: Date) -> i64 {
    0
}

#[doc(hidden)]
pub fn extract_nanosecond_Date(_value: Date) -> i64 {
    0
}

some_polymorphic_function1!(extract_year, Date, Date, i64);
some_polymorphic_function1!(extract_month, Date, Date, i64);
some_polymorphic_function1!(extract_day, Date, Date, i64);
some_polymorphic_function1!(extract_quarter, Date, Date, i64);
some_polymorphic_function1!(extract_decade, Date, Date, i64);
some_polymorphic_function1!(extract_century, Date, Date, i64);
some_polymorphic_function1!(extract_millennium, Date, Date, i64);
some_polymorphic_function1!(extract_isoyear, Date, Date, i64);
some_polymorphic_function1!(extract_week, Date, Date, i64);
some_polymorphic_function1!(extract_dow, Date, Date, i64);
some_polymorphic_function1!(extract_isodow, Date, Date, i64);
some_polymorphic_function1!(extract_doy, Date, Date, i64);
some_polymorphic_function1!(extract_epoch, Date, Date, i64);
some_polymorphic_function1!(extract_millisecond, Date, Date, i64);
some_polymorphic_function1!(extract_microsecond, Date, Date, i64);
some_polymorphic_function1!(extract_nanosecond, Date, Date, i64);
some_polymorphic_function1!(extract_second, Date, Date, i64);
some_polymorphic_function1!(extract_minute, Date, Date, i64);
some_polymorphic_function1!(extract_hour, Date, Date, i64);

#[doc(hidden)]
pub fn datediff_hour_Date_Date(left: Date, right: Date) -> i32 {
    (right.days() - left.days()) * 24
}

some_polymorphic_function2!(datediff_hour, Date, Date, Date, Date, i32);

#[doc(hidden)]
pub fn datediff_day_Date_Date(left: Date, right: Date) -> i32 {
    right.days() - left.days()
}

some_polymorphic_function2!(datediff_day, Date, Date, Date, Date, i32);

#[doc(hidden)]
pub fn datediff_week_Date_Date(left: Date, right: Date) -> i32 {
    (right.days() - left.days()) / 7
}

some_polymorphic_function2!(datediff_week, Date, Date, Date, Date, i32);

#[doc(hidden)]
pub fn datediff_month_Date_Date(left: Date, right: Date) -> i32 {
    let interval = minus_LongInterval_Date_Date__(right, left);
    interval.months()
}

some_polymorphic_function2!(datediff_month, Date, Date, Date, Date, i32);

#[doc(hidden)]
pub fn datediff_quarter_Date_Date(left: Date, right: Date) -> i32 {
    // Elapsed months divided by 3, truncated toward zero, like TIMESTAMPDIFF(QUARTER)
    datediff_month_Date_Date(left, right) / 3
}

some_polymorphic_function2!(datediff_quarter, Date, Date, Date, Date, i32);

#[doc(hidden)]
pub fn datediff_year_Date_Date(left: Date, right: Date) -> i32 {
    let interval = minus_LongInterval_Date_Date__(right, left);
    interval.years()
}

some_polymorphic_function2!(datediff_year, Date, Date, Date, Date, i32);

#[doc(hidden)]
pub fn format_date__(format: SqlString, date: Date) -> SqlString {
    // A date prints as its midnight in UTC, so the specifiers of a time and a zone work.
    let midnight = date.to_civil().midnight();
    SqlString::from(midnight.format_utc(format.str()).to_string())
}

some_function2!(format_date, SqlString, Date, SqlString);

#[doc(hidden)]
pub fn format_time__(format: SqlString, date: Time) -> SqlString {
    SqlString::from(date.to_civil().format(format.str()).to_string())
}

some_function2!(format_time, SqlString, Time, SqlString);

#[doc(hidden)]
pub fn format_timestamp__(format: SqlString, date: Timestamp) -> SqlString {
    SqlString::from(date.to_civil().format(format.str()).to_string())
}

some_function2!(format_timestamp, SqlString, Timestamp, SqlString);

#[doc(hidden)]
pub fn format_timestamp_tz__(format: SqlString, date: TimestampTz) -> SqlString {
    SqlString::from(date.to_civil().format_utc(format.str()).to_string())
}

some_function2!(format_timestamp_tz, SqlString, TimestampTz, SqlString);

#[doc(hidden)]
pub fn parse_date__(format: SqlString, st: SqlString) -> Option<Date> {
    let nd = datetime::Date::parse(st.str(), format.str());
    match nd {
        Ok(nd) => Date::legal_from_civil(nd),
        Err(e) => match e.kind() {
            ParseErrorKind::BadFormat | ParseErrorKind::NotEnough | ParseErrorKind::Impossible => {
                panic!("Invalid format in PARSE_DATE: {}\n{}", format.str(), e)
            }
            _ => None,
        },
    }
}

pub fn parse_dateN_(format: Option<SqlString>, st: SqlString) -> Option<Date> {
    let format = format?;
    parse_date__(format, st)
}

pub fn parse_date_N(format: SqlString, st: Option<SqlString>) -> Option<Date> {
    let st = st?;
    parse_date__(format, st)
}

pub fn parse_dateNN(format: Option<SqlString>, st: Option<SqlString>) -> Option<Date> {
    let st = st?;
    let format = format?;
    parse_date__(format, st)
}

#[doc(hidden)]
pub fn date_trunc_millennium_Timestamp(timestamp: Timestamp) -> Timestamp {
    let dt = timestamp.get_date();
    let dt = date_trunc_millennium_Date(dt);
    Timestamp::from_date(dt)
}

#[doc(hidden)]
pub fn date_trunc_millennium_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_millennium_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn date_trunc_century_Timestamp(timestamp: Timestamp) -> Timestamp {
    let dt = timestamp.get_date();
    let dt = date_trunc_century_Date(dt);
    Timestamp::from_date(dt)
}

#[doc(hidden)]
pub fn date_trunc_century_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_century_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn date_trunc_decade_Timestamp(timestamp: Timestamp) -> Timestamp {
    let dt = timestamp.get_date();
    let dt = date_trunc_decade_Date(dt);
    Timestamp::from_date(dt)
}

#[doc(hidden)]
pub fn date_trunc_decade_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_decade_Timestamp(timestamp.into()).into()
}

/// Saturating form of `date_trunc_decade_Timestamp`.
#[doc(hidden)]
pub fn date_trunc_decade_Timestamp_saturating(timestamp: Timestamp) -> Timestamp {
    Timestamp::from_date(date_trunc_decade_Date_saturating(timestamp.get_date()))
}

/// Saturating form of `date_trunc_decade_TimestampTz`.
#[doc(hidden)]
pub fn date_trunc_decade_TimestampTz_saturating(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_decade_Timestamp_saturating(timestamp.into()).into()
}

#[doc(hidden)]
pub fn date_trunc_year_Timestamp(timestamp: Timestamp) -> Timestamp {
    let dt = timestamp.get_date();
    let dt = date_trunc_year_Date(dt);
    Timestamp::from_date(dt)
}

#[doc(hidden)]
pub fn date_trunc_year_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_year_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn date_trunc_quarter_Timestamp(timestamp: Timestamp) -> Timestamp {
    let dt = timestamp.get_date();
    let dt = date_trunc_quarter_Date(dt);
    Timestamp::from_date(dt)
}

#[doc(hidden)]
pub fn date_trunc_quarter_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_quarter_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn date_trunc_month_Timestamp(timestamp: Timestamp) -> Timestamp {
    let dt = timestamp.get_date();
    let dt = date_trunc_month_Date(dt);
    Timestamp::from_date(dt)
}

#[doc(hidden)]
pub fn date_trunc_month_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_month_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn date_trunc_week_Timestamp(timestamp: Timestamp) -> Timestamp {
    let dt = timestamp.get_date();
    let dt = date_trunc_week_Date(dt);
    Timestamp::from_date(dt)
}

#[doc(hidden)]
pub fn date_trunc_week_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_week_Timestamp(timestamp.into()).into()
}

/// Saturating form of `date_trunc_week_Timestamp`.
#[doc(hidden)]
pub fn date_trunc_week_Timestamp_saturating(timestamp: Timestamp) -> Timestamp {
    Timestamp::from_date(date_trunc_week_Date_saturating(timestamp.get_date()))
}

/// Saturating form of `date_trunc_week_TimestampTz`.
#[doc(hidden)]
pub fn date_trunc_week_TimestampTz_saturating(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_week_Timestamp_saturating(timestamp.into()).into()
}

#[doc(hidden)]
pub fn date_trunc_day_Timestamp(timestamp: Timestamp) -> Timestamp {
    let dt = timestamp.get_date();
    let dt = date_trunc_day_Date(dt);
    Timestamp::from_date(dt)
}

#[doc(hidden)]
pub fn date_trunc_day_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_day_Timestamp(timestamp.into()).into()
}

some_polymorphic_function1!(date_trunc_millennium, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(date_trunc_century, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(date_trunc_decade, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(date_trunc_year, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(date_trunc_quarter, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(date_trunc_month, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(date_trunc_week, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(date_trunc_day, Timestamp, Timestamp, Timestamp);

some_polymorphic_function1!(date_trunc_millennium, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(date_trunc_century, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(date_trunc_decade, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(date_trunc_year, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(date_trunc_quarter, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(date_trunc_month, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(date_trunc_week, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(date_trunc_day, TimestampTz, TimestampTz, TimestampTz);

#[doc(hidden)]
pub fn timestamp_trunc_millennium_Timestamp(timestamp: Timestamp) -> Timestamp {
    date_trunc_millennium_Timestamp(timestamp)
}

#[doc(hidden)]
pub fn timestamp_trunc_century_Timestamp(timestamp: Timestamp) -> Timestamp {
    date_trunc_century_Timestamp(timestamp)
}

#[doc(hidden)]
pub fn timestamp_trunc_decade_Timestamp(timestamp: Timestamp) -> Timestamp {
    date_trunc_decade_Timestamp(timestamp)
}

#[doc(hidden)]
pub fn timestamp_trunc_year_Timestamp(timestamp: Timestamp) -> Timestamp {
    date_trunc_year_Timestamp(timestamp)
}

#[doc(hidden)]
pub fn timestamp_trunc_quarter_Timestamp(timestamp: Timestamp) -> Timestamp {
    date_trunc_quarter_Timestamp(timestamp)
}

#[doc(hidden)]
pub fn timestamp_trunc_month_Timestamp(timestamp: Timestamp) -> Timestamp {
    date_trunc_month_Timestamp(timestamp)
}

#[doc(hidden)]
pub fn timestamp_trunc_week_Timestamp(timestamp: Timestamp) -> Timestamp {
    date_trunc_week_Timestamp(timestamp)
}

#[doc(hidden)]
pub fn timestamp_trunc_day_Timestamp(timestamp: Timestamp) -> Timestamp {
    date_trunc_day_Timestamp(timestamp)
}

#[doc(hidden)]
pub fn timestamp_trunc_millennium_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_millennium_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn timestamp_trunc_century_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_century_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn timestamp_trunc_decade_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_decade_Timestamp(timestamp.into()).into()
}

/// Saturating form of `timestamp_trunc_decade_Timestamp`.
#[doc(hidden)]
pub fn timestamp_trunc_decade_Timestamp_saturating(timestamp: Timestamp) -> Timestamp {
    date_trunc_decade_Timestamp_saturating(timestamp)
}

/// Saturating form of `timestamp_trunc_decade_TimestampTz`.
#[doc(hidden)]
pub fn timestamp_trunc_decade_TimestampTz_saturating(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_decade_Timestamp_saturating(timestamp.into()).into()
}

#[doc(hidden)]
pub fn timestamp_trunc_year_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_year_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn timestamp_trunc_quarter_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_quarter_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn timestamp_trunc_month_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_month_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn timestamp_trunc_week_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_week_Timestamp(timestamp.into()).into()
}

/// Saturating form of `timestamp_trunc_week_Timestamp`.
#[doc(hidden)]
pub fn timestamp_trunc_week_Timestamp_saturating(timestamp: Timestamp) -> Timestamp {
    date_trunc_week_Timestamp_saturating(timestamp)
}

/// Saturating form of `timestamp_trunc_week_TimestampTz`.
#[doc(hidden)]
pub fn timestamp_trunc_week_TimestampTz_saturating(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_week_Timestamp_saturating(timestamp.into()).into()
}

#[doc(hidden)]
pub fn timestamp_trunc_day_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    date_trunc_day_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn timestamp_trunc_hour_Timestamp(timestamp: Timestamp) -> Timestamp {
    let dt = timestamp.to_civil();
    let nd = datetime::Date::new(dt.year(), dt.month(), dt.day())
        .unwrap()
        .at(datetime::Time::new(dt.hour(), 0, 0, 0).unwrap());
    Timestamp::from_civil(nd)
}

#[doc(hidden)]
pub fn timestamp_trunc_minute_Timestamp(timestamp: Timestamp) -> Timestamp {
    let dt = timestamp.to_civil();
    let nd = datetime::Date::new(dt.year(), dt.month(), dt.day())
        .unwrap()
        .at(datetime::Time::new(dt.hour(), dt.minute(), 0, 0).unwrap());
    Timestamp::from_civil(nd)
}

#[doc(hidden)]
pub fn timestamp_trunc_second_Timestamp(timestamp: Timestamp) -> Timestamp {
    let dt = timestamp.to_civil();
    let nd = datetime::Date::new(dt.year(), dt.month(), dt.day())
        .unwrap()
        .at(datetime::Time::new(dt.hour(), dt.minute(), dt.second(), 0).unwrap());
    Timestamp::from_civil(nd)
}

#[doc(hidden)]
pub fn timestamp_trunc_hour_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    timestamp_trunc_hour_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn timestamp_trunc_minute_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    timestamp_trunc_minute_Timestamp(timestamp.into()).into()
}

#[doc(hidden)]
pub fn timestamp_trunc_second_TimestampTz(timestamp: TimestampTz) -> TimestampTz {
    timestamp_trunc_second_Timestamp(timestamp.into()).into()
}

some_polymorphic_function1!(timestamp_trunc_millennium, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(timestamp_trunc_century, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(timestamp_trunc_decade, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(timestamp_trunc_year, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(timestamp_trunc_quarter, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(timestamp_trunc_month, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(timestamp_trunc_week, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(timestamp_trunc_day, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(timestamp_trunc_hour, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(timestamp_trunc_minute, Timestamp, Timestamp, Timestamp);
some_polymorphic_function1!(timestamp_trunc_second, Timestamp, Timestamp, Timestamp);

some_polymorphic_function1!(
    timestamp_trunc_millennium,
    TimestampTz,
    TimestampTz,
    TimestampTz
);
some_polymorphic_function1!(
    timestamp_trunc_century,
    TimestampTz,
    TimestampTz,
    TimestampTz
);
some_polymorphic_function1!(
    timestamp_trunc_decade,
    TimestampTz,
    TimestampTz,
    TimestampTz
);
some_polymorphic_function1!(timestamp_trunc_year, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(
    timestamp_trunc_quarter,
    TimestampTz,
    TimestampTz,
    TimestampTz
);
some_polymorphic_function1!(timestamp_trunc_month, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(timestamp_trunc_week, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(timestamp_trunc_day, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(timestamp_trunc_hour, TimestampTz, TimestampTz, TimestampTz);
some_polymorphic_function1!(
    timestamp_trunc_minute,
    TimestampTz,
    TimestampTz,
    TimestampTz
);
some_polymorphic_function1!(
    timestamp_trunc_second,
    TimestampTz,
    TimestampTz,
    TimestampTz
);

#[doc(hidden)]
pub fn date_trunc_millennium_Date(date: Date) -> Date {
    let m = extract_millennium_Date(date) - 1;
    let rounded = datetime::Date::new((m as i32) * 1000 + 1, 1, 1).unwrap();
    Date::from_civil(rounded)
}

#[doc(hidden)]
pub fn date_trunc_century_Date(date: Date) -> Date {
    let c = extract_century_Date(date) - 1;
    let rounded = datetime::Date::new((c as i32) * 100 + 1, 1, 1).unwrap();
    Date::from_civil(rounded)
}

fn date_trunc_decade_Date_rounded(date: Date) -> datetime::Date {
    let date = date.to_civil();
    datetime::Date::new((date.year() / 10) * 10, 1, 1).unwrap()
}

date_rounding!(date_trunc_decade, "decade");

#[doc(hidden)]
pub fn date_trunc_year_Date(date: Date) -> Date {
    let date = date.to_civil();
    let rounded = datetime::Date::new(date.year(), 1, 1).unwrap();
    Date::from_civil(rounded)
}

#[doc(hidden)]
pub fn date_trunc_quarter_Date(date: Date) -> Date {
    let date = date.to_civil();
    let month = match date.month() {
        1..=3 => 1,
        4..=6 => 4,
        7..=9 => 7,
        10..=12 => 10,
        _ => unreachable!(),
    };
    let rounded = datetime::Date::new(date.year(), month, 1).unwrap();
    Date::from_civil(rounded)
}

#[doc(hidden)]
pub fn date_trunc_month_Date(date: Date) -> Date {
    let date = date.to_civil();
    let rounded = datetime::Date::new(date.year(), date.month(), 1).unwrap();
    Date::from_civil(rounded)
}

fn date_trunc_week_Date_rounded(date: Date) -> datetime::Date {
    let naive = date.to_civil();
    let weekday = naive.weekday().to_sunday_zero_offset();
    naive
        .checked_add_days(-i64::from(weekday))
        .expect("the week of a date starts in range")
}

date_rounding!(date_trunc_week, "week");

#[doc(hidden)]
pub fn date_trunc_day_Date(date: Date) -> Date {
    date
}

some_polymorphic_function1!(date_trunc_millennium, Date, Date, Date);
some_polymorphic_function1!(date_trunc_century, Date, Date, Date);
some_polymorphic_function1!(date_trunc_decade, Date, Date, Date);
some_polymorphic_function1!(date_trunc_year, Date, Date, Date);
some_polymorphic_function1!(date_trunc_quarter, Date, Date, Date);
some_polymorphic_function1!(date_trunc_month, Date, Date, Date);
some_polymorphic_function1!(date_trunc_week, Date, Date, Date);
some_polymorphic_function1!(date_trunc_day, Date, Date, Date);

/////////////////////////////////////////////////////////////////////////////////////////////
// Time

/// A time within a day, with nanoseconds precision, without timezone
/// information.  The legal range of time values is 00:00:00 to
/// 23:59:59.999999999.  Times are always positive.
#[derive(
    Debug,
    Default,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    SizeOf,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
    serde::Serialize,
    IsNone,
    OrdRepr,
)]
#[archive_attr(derive(Clone, Ord, Eq, PartialEq, PartialOrd))]
#[archive(compare(PartialEq, PartialOrd))]
#[serde(transparent)]
pub struct Time {
    nanoseconds: u64,
}

impl fmt::Display for Time {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if *self >= Time::ONE_DAY {
            return write!(f, "time value '{}' out of range", self.nanoseconds);
        }
        let dt = self.to_civil();
        let hr = dt.hour();
        let min = dt.minute();
        let sec = dt.second();
        let nanos = dt.nanosecond();
        if nanos != 0 {
            write!(f, "{:02}:{:02}:{:02}.{:09}", hr, min, sec, nanos)
        } else {
            write!(f, "{:02}:{:02}:{:02}", hr, min, sec)
        }
    }
}

#[doc(hidden)]
impl ToInteger<u64> for Time {
    fn to_integer(&self) -> u64 {
        self.nanoseconds
    }
}

#[doc(hidden)]
impl ToInteger<i64> for Time {
    fn to_integer(&self) -> i64 {
        self.nanoseconds as i64
    }
}

impl FromInteger<u64> for Time {
    /// Create a [Time] from a number of nanoseconds since midnight.
    fn from_integer(value: &u64) -> Self {
        Self {
            nanoseconds: *value,
        }
    }
}

impl FromInteger<i64> for Time {
    /// Create a [Time] from a positive number of nanoseconds since
    /// midnight.
    fn from_integer(value: &i64) -> Self {
        Self {
            nanoseconds: *value as u64,
        }
    }
}

#[doc(hidden)]
const BILLION: u64 = 1_000_000_000;

impl Time {
    /// Create a [Time] from a number of nanoseconds since midnight.
    pub const fn from_nanoseconds(nanoseconds: u64) -> Self {
        Self { nanoseconds }
    }

    /// Create a [Time] from a number of nanoseconds since midnight, or
    /// `None` if it is outside the range 00:00:00 to 23:59:59.999999999.
    pub fn legal_from_nanoseconds(nanoseconds: u64) -> Option<Self> {
        (nanoseconds < Self::ONE_DAY.nanoseconds).then_some(Self { nanoseconds })
    }

    #[doc(hidden)]
    pub fn nanoseconds(&self) -> u64 {
        self.nanoseconds
    }

    /// The [Time] of a time of day.  A leap second becomes the last nanosecond
    /// of the second before it.
    pub fn from_civil(time: datetime::Time) -> Self {
        let nanosecond = time.nanosecond().min(BILLION as u32 - 1);
        Self {
            nanoseconds: (time.second_of_day() as u64) * BILLION + (nanosecond as u64),
        }
    }

    /// The time of day of this [Time]. Panics for a day or more.
    pub fn to_civil(&self) -> datetime::Time {
        u32::try_from(self.nanoseconds / BILLION)
            .ok()
            .and_then(|seconds| {
                datetime::Time::from_second_of_day(seconds, (self.nanoseconds % BILLION) as u32)
            })
            .unwrap_or_else(|| panic!("Could not convert {self} to Time"))
    }

    /// Convert a [Time] to a [jiff::civil::Time]. Panics for a day or more.
    pub fn to_jiff(&self) -> jiff::civil::Time {
        self.to_civil()
            .try_into()
            .expect("a SQL time is not a leap second")
    }

    /// Create a [Time] from a [jiff::civil::Time].
    pub fn from_jiff(time: jiff::civil::Time) -> Self {
        Self::from_civil(time.into())
    }

    /// Time that represents the duration of a day
    pub const ONE_DAY: Time = Time {
        nanoseconds: 86_400_000_000_000, // Total nanoseconds in a day
    };
}

impl Add<ShortInterval> for Time {
    type Output = Self;

    #[doc(hidden)]
    fn add(self, rhs: ShortInterval) -> Self::Output {
        let nanos_in_day = Time::ONE_DAY.nanoseconds() as i64;

        let time = self.nanoseconds() as i64 + nanos_in_day;
        // The interval modulo 24 hours, which fits in an i64 in nanoseconds
        let int = (rhs.microseconds() % (nanos_in_day / 1_000)) * 1_000;

        let rem = (time + int) % nanos_in_day;

        Time::from_nanoseconds(rem.unsigned_abs())
    }
}

impl Sub<ShortInterval> for Time {
    type Output = Self;

    #[doc(hidden)]
    fn sub(self, rhs: ShortInterval) -> Self::Output {
        // The interval modulo 24 hours, which can be negated
        let micros_in_day = Time::ONE_DAY.nanoseconds() as i64 / 1_000;
        self + (ShortInterval::from_microseconds(-(rhs.microseconds() % micros_in_day)))
    }
}

impl SerializeWithContext<SqlSerdeConfig> for Time {
    fn serialize_with_context<S>(
        &self,
        serializer: S,
        context: &SqlSerdeConfig,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match context.time_format {
            TimeFormat::String(format_string) => {
                if *self >= Self::ONE_DAY {
                    return Err(S::Error::custom(format!(
                        "time value '{}' out of range",
                        self.nanoseconds
                    )));
                }
                let time = self.to_civil();
                serializer.serialize_str(&time.format(format_string).to_string())
            }
            TimeFormat::Nanos => serializer.serialize_u64(self.nanoseconds),
            TimeFormat::NanosSigned => serializer.serialize_i64(self.nanoseconds as i64),
            TimeFormat::Micros => serializer.serialize_u64(self.nanoseconds / 1_000),
            TimeFormat::MicrosSigned => serializer.serialize_i64((self.nanoseconds / 1_000) as i64),
            TimeFormat::Millis => serializer.serialize_u64(self.nanoseconds / 1_000_000),
        }
    }
}

impl<'de, AUX> DeserializeWithContext<'de, SqlSerdeConfig, AUX> for Time {
    fn deserialize_with_context<D>(
        deserializer: D,
        config: &'de SqlSerdeConfig,
    ) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match config.time_format {
            TimeFormat::String(format) => {
                let str: Cow<'de, str> = Deserialize::deserialize(deserializer)?;
                let time = datetime::Time::parse(str.trim(), format).map_err(|e| {
                    D::Error::custom(format!(
                        "invalid time string '{str}': {e} (expected format: '{format}')"
                    ))
                })?;
                Ok(Self::from_civil(time))
            }
            TimeFormat::Nanos => {
                let nanos = u64::deserialize(deserializer)?;
                Self::legal_from_nanoseconds(nanos).ok_or_else(|| {
                    decoded_out_of_range(
                        "time",
                        format_args!("{nanos} nanoseconds since midnight"),
                        TIME_RANGE,
                    )
                })
            }
            TimeFormat::NanosSigned => {
                let nanos = i64::deserialize(deserializer)?;
                u64::try_from(nanos)
                    .ok()
                    .and_then(Self::legal_from_nanoseconds)
                    .ok_or_else(|| {
                        decoded_out_of_range(
                            "time",
                            format_args!("{nanos} nanoseconds since midnight"),
                            TIME_RANGE,
                        )
                    })
            }
            TimeFormat::Micros => {
                let micros = u64::deserialize(deserializer)?;
                micros
                    .checked_mul(1_000)
                    .and_then(Self::legal_from_nanoseconds)
                    .ok_or_else(|| {
                        decoded_out_of_range(
                            "time",
                            format_args!("{micros} microseconds since midnight"),
                            TIME_RANGE,
                        )
                    })
            }
            TimeFormat::MicrosSigned => {
                let micros = i64::deserialize(deserializer)?;
                u64::try_from(micros)
                    .ok()
                    .and_then(|micros| micros.checked_mul(1_000))
                    .and_then(Self::legal_from_nanoseconds)
                    .ok_or_else(|| {
                        decoded_out_of_range(
                            "time",
                            format_args!("{micros} microseconds since midnight"),
                            TIME_RANGE,
                        )
                    })
            }
            TimeFormat::Millis => {
                let millis = u64::deserialize(deserializer)?;
                millis
                    .checked_mul(1_000_000)
                    .and_then(Self::legal_from_nanoseconds)
                    .ok_or_else(|| {
                        decoded_out_of_range(
                            "time",
                            format_args!("{millis} milliseconds since midnight"),
                            TIME_RANGE,
                        )
                    })
            }
        }
    }
}

impl<'de> Deserialize<'de> for Time {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let str: &'de str = Deserialize::deserialize(deserializer)?;
        let time = datetime::Time::parse(str.trim(), "%H:%M:%S%.f").map_err(|e| {
            D::Error::custom(format!(
                "invalid time string '{str}': {e} (expected format: '%H:%M:%S%.f')"
            ))
        })?;
        Ok(Self::from_civil(time))
    }
}

some_operator!(lt, Time, Time, bool);
some_operator!(gt, Time, Time, bool);
some_operator!(eq, Time, Time, bool);
some_operator!(neq, Time, Time, bool);
some_operator!(gte, Time, Time, bool);
some_operator!(lte, Time, Time, bool);

#[doc(hidden)]
pub fn make_time_hms_i32_i32_i32(hour: i32, minute: i32, second: i32) -> Option<Time> {
    if hour < 0 || minute < 0 || second < 0 {
        return None;
    }
    let result = datetime::Time::new(hour as u32, minute as u32, second as u32, 0)?;
    Some(Time::from_civil(result))
}

some_polymorphic_null_function3!(make_time_hms, i32, i32, i32, i32, i32, i32, Time);

#[doc(hidden)]
pub fn make_time_hms_i32_i32_d(hour: i32, minute: i32, second: F64) -> Option<Time> {
    let second = second.into_inner();
    if !(0..=23).contains(&hour) {
        return None;
    }
    if !(0..=59).contains(&minute) {
        return None;
    }
    if !(0.0..60.0).contains(&second) {
        return None;
    }

    // Seconds just below 60 can round up to the next minute, but not to the next day
    let seconds = (second * BILLION as f64).round() as u64;
    let minutes = (hour as u64 * 60 + minute as u64) * 60 * BILLION;
    let last = Time::ONE_DAY.nanoseconds - 1;
    Some(Time::from_nanoseconds((minutes + seconds).min(last)))
}

some_polymorphic_null_function3!(make_time_hms, i32, i32, i32, i32, d, F64, Time);

#[doc(hidden)]
pub fn make_time_hms_i32_i32_SqlDecimal<const P: usize, const S: usize>(
    hour: i32,
    minute: i32,
    second: SqlDecimal<P, S>,
) -> Option<Time> {
    if !(0..=23).contains(&hour) {
        return None;
    }
    if !(0..=59).contains(&minute) {
        return None;
    }
    if second < SqlDecimal::<P, S>::zero() {
        return None;
    }

    // Split seconds into integer + fractional nanoseconds
    let sec_int: u32 = second.trunc().try_into().ok()?;
    let nanos: DynamicDecimal = (second - second.trunc()).into();
    let bil = DynamicDecimal::new(1_000_000_000, 0);
    let nanos = nanos * bil;
    let nanos: u32 = nanos.try_into().ok()?;

    let result = datetime::Time::new(hour as u32, minute as u32, sec_int, nanos)?;
    Some(Time::from_civil(result))
}

some_polymorphic_null_function3!(make_time_hms [const P: usize, const S: usize], i32, i32, i32, i32, SqlDecimal, SqlDecimal<P, S>, Time);

#[doc(hidden)]
pub fn floor_millennium_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(floor_millennium, Time, Time, Time);

#[doc(hidden)]
pub fn floor_century_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(floor_century, Time, Time, Time);

#[doc(hidden)]
pub fn floor_decade_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(floor_decade, Time, Time, Time);

#[doc(hidden)]
pub fn floor_year_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(floor_year, Time, Time, Time);

#[doc(hidden)]
pub fn floor_quarter_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(floor_quarter, Time, Time, Time);

#[doc(hidden)]
pub fn floor_month_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(floor_month, Time, Time, Time);

#[doc(hidden)]
pub fn floor_week_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(floor_week, Time, Time, Time);

#[doc(hidden)]
pub fn floor_day_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(floor_day, Time, Time, Time);

#[doc(hidden)]
pub fn floor_hour_Time(value: Time) -> Time {
    time_trunc_hour_Time(value)
}

some_polymorphic_function1!(floor_hour, Time, Time, Time);

#[doc(hidden)]
pub fn floor_minute_Time(value: Time) -> Time {
    time_trunc_minute_Time(value)
}

some_polymorphic_function1!(floor_minute, Time, Time, Time);

#[doc(hidden)]
pub fn floor_second_Time(value: Time) -> Time {
    time_trunc_second_Time(value)
}

some_polymorphic_function1!(floor_second, Time, Time, Time);

#[doc(hidden)]
pub fn floor_millisecond_Time(value: Time) -> Time {
    time_trunc_millisecond_Time(value)
}

some_polymorphic_function1!(floor_millisecond, Time, Time, Time);

#[doc(hidden)]
pub fn floor_microsecond_Time(value: Time) -> Time {
    time_trunc_microsecond_Time(value)
}

some_polymorphic_function1!(floor_microsecond, Time, Time, Time);

#[doc(hidden)]
pub fn floor_nanosecond_Time(value: Time) -> Time {
    time_trunc_nanosecond_Time(value)
}

some_polymorphic_function1!(floor_nanosecond, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_millennium_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(ceil_millennium, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_century_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(ceil_century, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_decade_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(ceil_decade, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_year_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(ceil_year, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_quarter_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(ceil_quarter, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_month_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(ceil_month, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_week_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(ceil_week, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_day_Time(value: Time) -> Time {
    // This makes no sense, but this is the result from Calcite
    value
}

some_polymorphic_function1!(ceil_day, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_hour_Time(value: Time) -> Time {
    let t = value.to_civil();
    if t.minute() == 0 && t.second() == 0 && t.nanosecond() == 0 {
        return value;
    }
    let result = datetime::Time::new((t.hour() + 1) % 24, 0, 0, 0).unwrap();
    Time::from_civil(result)
}

some_polymorphic_function1!(ceil_hour, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_minute_Time(value: Time) -> Time {
    let t = value.to_civil();
    if t.second() == 0 && t.nanosecond() == 0 {
        return value;
    }
    let min = (t.minute() + 1) % 60;
    let hour = if min == 0 {
        (t.hour() + 1) % 24
    } else {
        t.hour()
    };
    let result = datetime::Time::new(hour, min, 0, 0).unwrap();
    Time::from_civil(result)
}

some_polymorphic_function1!(ceil_minute, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_second_Time(value: Time) -> Time {
    let t = value.to_civil();
    if t.nanosecond() == 0 {
        return value;
    }
    let sec = (t.second() + 1) % 60;
    let min = if sec == 0 {
        (t.minute() + 1) % 60
    } else {
        t.minute()
    };
    let hour = if sec == 0 && min == 0 {
        (t.hour() + 1) % 24
    } else {
        t.hour()
    };
    let result = datetime::Time::new(hour, min, sec, 0).unwrap();
    Time::from_civil(result)
}

fn make_time(h: u32, m: u32, s: u32, n: u32) -> Time {
    let mut hour = h;
    let mut minute = m;
    let mut second = s;
    let mut nanos = n;
    if nanos >= 1_000_000_000 {
        nanos = 0;
        second += 1;
        if second >= 60 {
            second = 0;
            minute += 1;
            if minute >= 60 {
                minute = 0;
                hour += 1;
                if hour >= 24 {
                    hour = 0;
                }
            }
        }
    }

    let t = datetime::Time::new(hour, minute, second, nanos).unwrap();
    Time::from_civil(t)
}

some_polymorphic_function1!(ceil_second, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_millisecond_Time(value: Time) -> Time {
    let t = value.to_civil();
    let nanos = t.nanosecond();
    let millis = nanos / 1_000_000;
    let remainder = nanos % 1_000_000;
    let ceil_millis = if remainder > 0 { millis + 1 } else { millis };

    let nanos = ceil_millis * 1_000_000;
    make_time(t.hour(), t.minute(), t.second(), nanos)
}

some_polymorphic_function1!(ceil_millisecond, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_microsecond_Time(value: Time) -> Time {
    let t = value.to_civil();
    let nanos = t.nanosecond();
    let micros = nanos / 1_000;
    let remainder = nanos % 1_000;
    let ceil_micros = if remainder > 0 { micros + 1 } else { micros };

    let nanos = ceil_micros * 1_000;
    make_time(t.hour(), t.minute(), t.second(), nanos)
}

some_polymorphic_function1!(ceil_microsecond, Time, Time, Time);

#[doc(hidden)]
pub fn ceil_nanosecond_Time(value: Time) -> Time {
    value
}

some_polymorphic_function1!(ceil_nanosecond, Time, Time, Time);

#[doc(hidden)]
pub fn extract_millisecond_Time(value: Time) -> i64 {
    let time = value.to_civil();
    (time.second() * 1000 + time.nanosecond() / 1_000_000).into()
}

#[doc(hidden)]
pub fn extract_microsecond_Time(value: Time) -> i64 {
    let time = value.to_civil();
    time.second() as i64 * 1_000_000i64 + (time.nanosecond() as i64 / 1000)
}

#[doc(hidden)]
pub fn extract_nanosecond_Time(value: Time) -> i64 {
    let time = value.to_civil();
    (time.second() as i64) * 1_000_000_000i64 + time.nanosecond() as i64
}

#[doc(hidden)]
pub fn extract_second_Time(value: Time) -> i64 {
    let time = value.to_civil();
    time.second().into()
}

#[doc(hidden)]
pub fn extract_minute_Time(value: Time) -> i64 {
    let time = value.to_civil();
    time.minute().into()
}

#[doc(hidden)]
pub fn extract_hour_Time(value: Time) -> i64 {
    let time = value.to_civil();
    time.hour().into()
}

some_polymorphic_function1!(extract_millisecond, Time, Time, i64);
some_polymorphic_function1!(extract_microsecond, Time, Time, i64);
some_polymorphic_function1!(extract_nanosecond, Time, Time, i64);
some_polymorphic_function1!(extract_second, Time, Time, i64);
some_polymorphic_function1!(extract_minute, Time, Time, i64);
some_polymorphic_function1!(extract_hour, Time, Time, i64);

#[doc(hidden)]
pub fn parse_time__(format: SqlString, st: SqlString) -> Option<Time> {
    let nt = datetime::Time::parse(st.str(), format.str());
    match nt {
        Ok(nt) => Some(Time::from_civil(nt)),
        Err(e) => match e.kind() {
            ParseErrorKind::BadFormat | ParseErrorKind::NotEnough | ParseErrorKind::Impossible => {
                panic!("Invalid format in PARSE_TIME: {}\n{}", format.str(), e)
            }
            _ => None,
        },
    }
}

pub fn parse_timeN_(format: Option<SqlString>, st: SqlString) -> Option<Time> {
    let format = format?;
    parse_time__(format, st)
}

pub fn parse_time_N(format: SqlString, st: Option<SqlString>) -> Option<Time> {
    let st = st?;
    parse_time__(format, st)
}

pub fn parse_timeNN(format: Option<SqlString>, st: Option<SqlString>) -> Option<Time> {
    let st = st?;
    let format = format?;
    parse_time__(format, st)
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use feldera_datetime as datetime;
    use std::sync::LazyLock;

    use super::{Date, Time, Timestamp, TimestampTz};
    use crate::{LongInterval, ShortInterval, SqlString};
    use feldera_types::format::json::JsonFlavor;
    use feldera_types::serde_with_context::{
        DateFormat, DeserializeWithContext, SerializeWithContext, SqlSerdeConfig, TimeFormat,
        TimestampFormat,
    };
    use feldera_types::{deserialize_table_record, serialize_table_record};
    use serde::Deserialize;
    use serde::de::IntoDeserializer;
    use serde::de::value::{BorrowedStrDeserializer, Error as ValueError};
    use std::fmt::Debug;

    #[derive(Debug, Eq, PartialEq, serde::Serialize)]
    #[allow(non_snake_case)]
    struct TestStruct {
        date: Date,
        time: Time,
        timestamp: Timestamp,
        timestampTz: TimestampTz,
    }

    deserialize_table_record!(TestStruct["TestStruct", 4] {
        (date, "date", false, Date, |_| None),
        (time, "time", false, Time, |_| None),
        (timestamp, "timestamp", false, Timestamp, |_| None),
        (timestampTz, "timestampTz", false, TimestampTz, |_| None)
    });
    serialize_table_record!(TestStruct[4] {
        date["date"]: Date,
        time["time"]: Time,
        timestamp["timestamp"]:  Timestamp,
        timestampTz["timestampTz"]:  TimestampTz
    });

    static DEFAULT_CONFIG: LazyLock<SqlSerdeConfig> = LazyLock::new(SqlSerdeConfig::default);
    static DEBEZIUM_CONFIG: LazyLock<SqlSerdeConfig> =
        LazyLock::new(|| SqlSerdeConfig::from(JsonFlavor::DebeziumMySql));
    static SNOWFLAKE_CONFIG: LazyLock<SqlSerdeConfig> =
        LazyLock::new(|| SqlSerdeConfig::from(JsonFlavor::Snowflake));

    fn deserialize_with_default_config<'de, T>(json: &'de str) -> Result<T, serde_json::Error>
    where
        T: DeserializeWithContext<'de, SqlSerdeConfig, ()>,
    {
        T::deserialize_with_context(
            &mut serde_json::Deserializer::from_str(json),
            &DEFAULT_CONFIG,
        )
    }

    fn deserialize_with_debezium_config<'de, T>(json: &'de str) -> Result<T, serde_json::Error>
    where
        T: DeserializeWithContext<'de, SqlSerdeConfig, ()>,
    {
        T::deserialize_with_context(
            &mut serde_json::Deserializer::from_str(json),
            &DEBEZIUM_CONFIG,
        )
    }

    fn serialize_with_default_config<T>(val: &T) -> Result<String, serde_json::Error>
    where
        T: SerializeWithContext<SqlSerdeConfig>,
    {
        let mut data = Vec::new();
        val.serialize_with_context(&mut serde_json::Serializer::new(&mut data), &DEFAULT_CONFIG)
            .unwrap();
        Ok(String::from_utf8(data).unwrap())
    }

    fn serialize_with_snowflake_config<T>(val: &T) -> Result<String, serde_json::Error>
    where
        T: SerializeWithContext<SqlSerdeConfig>,
    {
        let mut data = Vec::new();
        val.serialize_with_context(
            &mut serde_json::Serializer::new(&mut data),
            &SNOWFLAKE_CONFIG,
        )
        .unwrap();
        Ok(String::from_utf8(data).unwrap())
    }

    #[test]
    fn debezium() {
        assert_eq!(
            deserialize_with_debezium_config::<TestStruct>(
                r#"{"date": 16816, "time": 10800000000, "timestamp": "2018-06-20T13:37:03Z", "timestampTz": "2018-06-20T13:37:03Z" }"#
            )
            .unwrap(),
            TestStruct {
                date: Date::from_days(16816),
                time: Time::from_nanoseconds(10800000000000),
                timestamp: Timestamp::from_milliseconds(1529501823000),
                timestampTz: TimestampTz::from_milliseconds(1529501823000),
            }
        );
    }

    /// Debezium MySQL emits `io.debezium.time.ZonedTimestamp` values with
    /// fractional seconds when the column has sub-second precision.
    /// The fraction must be preserved, not silently dropped.
    #[test]
    fn debezium_fractional_seconds() {
        assert_eq!(
            deserialize_with_debezium_config::<TestStruct>(
                r#"{"date": 16816, "time": 10800000000, "timestamp": "2018-06-20T13:37:03.123456Z", "timestampTz": "2018-06-20T13:37:03.123456Z" }"#
            )
            .unwrap(),
            TestStruct {
                date: Date::from_days(16816),
                time: Time::from_nanoseconds(10800000000000),
                timestamp: Timestamp::from_microseconds(1529501823123456),
                timestampTz: TimestampTz::from_microseconds(1529501823123456),
            }
        );
    }

    #[test]
    fn snowflake_json() {
        assert_eq!(
            serialize_with_snowflake_config(&TestStruct {
                date: Date::from_days(19628),
                time: Time::from_nanoseconds(84075123000000),
                timestamp: Timestamp::from_milliseconds(1529501823000),
                timestampTz: TimestampTz::from_milliseconds(1529501823000),
            })
            .unwrap(),
            r#"{"date":"2023-09-28","time":"23:21:15.123","timestamp":"2018-06-20T13:37:03+00:00","timestampTz":"2018-06-20T13:37:03+00:00"}"#
        );
    }

    #[test]
    fn default_json() {
        assert_eq!(
            deserialize_with_default_config::<TestStruct>(
                r#"{"date": "2023-09-28", "time": "23:21:15.123", "timestamp": "2018-06-20 13:37:03", "timestampTz": "2018-06-20 13:37:03+00:00"}"#
            )
            .unwrap(),
            TestStruct {
                date: Date::from_days(19628),
                time: Time::from_nanoseconds(84075123000000),
                timestamp: Timestamp::from_milliseconds(1529501823000),
                timestampTz: TimestampTz::from_milliseconds(1529501823000),
            }
        );

        assert_eq!(
            serialize_with_default_config(&TestStruct {
                date: Date::from_days(19628),
                time: Time::from_nanoseconds(84075123000000),
                timestamp: Timestamp::from_milliseconds(1529501823000),
                timestampTz: TimestampTz::from_milliseconds(1529501823000),
            })
            .unwrap(),
            r#"{"date":"2023-09-28","time":"23:21:15.123","timestamp":"2018-06-20 13:37:03","timestampTz":"2018-06-20 13:37:03+00:00"}"#
        );
    }

    #[test]
    fn legal_dates() {
        let first = datetime::Date::new(1, 1, 1).unwrap();
        let last = datetime::Date::new(9999, 12, 31).unwrap();
        let first_days = Date::from_civil(first).days() as i64;
        let last_days = Date::from_civil(last).days() as i64;
        assert_eq!(Date::legal_from_days(first_days).unwrap().to_civil(), first);
        assert_eq!(Date::legal_from_days(last_days).unwrap().to_civil(), last);
        assert!(Date::legal_from_days(first_days - 1).is_none());
        assert!(Date::legal_from_days(last_days + 1).is_none());
        assert!(Date::legal_from_days(i64::MAX).is_none());
        assert!(Date::legal_from_civil(last.checked_add_days(1).unwrap()).is_none());
    }

    #[test]
    #[should_panic(expected = "Cannot add interval")]
    fn date_plus_days_out_of_range() {
        use super::{ShortInterval, plus_Date_Date_ShortInterval__};

        let last = Date::from_civil(datetime::Date::new(9999, 12, 31).unwrap());
        plus_Date_Date_ShortInterval__(last, ShortInterval::from_seconds(86400));
    }

    #[test]
    #[should_panic(expected = "Cannot subtract interval")]
    fn date_minus_months_out_of_range() {
        use super::{LongInterval, minus_Date_Date_LongInterval__};

        let first = Date::from_civil(datetime::Date::new(1, 1, 1).unwrap());
        minus_Date_Date_LongInterval__(first, LongInterval::from_months(1));
    }

    fn date(year: i32, month: u32, day: u32) -> Date {
        Date::from_civil(datetime::Date::new(year, month, day).unwrap())
    }

    #[test]
    fn rounding_to_legal_dates() {
        use super::{ceil_month_Date, floor_decade_Date};

        assert_eq!(ceil_month_Date(date(9999, 11, 2)), date(9999, 12, 1));
        assert_eq!(floor_decade_Date(date(10, 5, 5)), date(10, 1, 1));
    }

    #[test]
    #[should_panic(expected = "Rounding date '9999-12-02' to a month")]
    fn ceil_out_of_range() {
        super::ceil_month_Date(date(9999, 12, 2));
    }

    #[test]
    #[should_panic(expected = "Rounding date '0005-05-05' to a decade")]
    fn floor_out_of_range() {
        super::floor_decade_Date(date(5, 5, 5));
    }

    /// Whether `f` panics.
    fn panics(f: impl FnOnce() + std::panic::UnwindSafe) -> bool {
        std::panic::catch_unwind(f).is_err()
    }

    #[test]
    fn date_rounding_at_the_edges() {
        use super::*;

        // 0001-01-01 is a Monday, and weeks start on Sunday
        assert!(panics(|| _ = date_trunc_week_Date(date(1, 1, 1))));
        assert!(panics(|| _ = date_trunc_decade_Date(date(5, 1, 1))));
        assert!(panics(|| _ = floor_millennium_Date(date(500, 6, 1))));
        assert!(panics(|| _ = floor_century_Date(date(50, 6, 1))));
        assert!(panics(|| _ = ceil_quarter_Date(date(9999, 11, 2))));
        assert!(panics(|| _ = ceil_year_Date(date(9999, 6, 1))));
        assert!(panics(|| _ = ceil_millennium_Date(date(9999, 6, 1))));
        assert_eq!(date_trunc_week_Date(date(1, 1, 7)), date(1, 1, 7));
        assert_eq!(floor_millennium_Date(date(1500, 6, 1)), date(1000, 1, 1));
        assert_eq!(ceil_quarter_Date(date(9999, 8, 2)), date(9999, 10, 1));
    }

    #[test]
    #[should_panic(expected = "Cannot add interval")]
    fn date_plus_most_negative_months() {
        super::plus_Date_Date_LongInterval__(date(2000, 1, 1), LongInterval::from_months(i32::MIN));
    }

    fn timestamp(text: &str) -> Timestamp {
        let dt = datetime::DateTime::parse(text, "%Y-%m-%d %H:%M:%S%.f").unwrap();
        Timestamp::from_civil(dt)
    }

    #[test]
    fn legal_timestamps() {
        let first = timestamp("0001-01-01 00:00:00");
        let last = timestamp("9999-12-31 23:59:59.999999");
        assert_eq!(
            Timestamp::legal_from_microseconds(first.microseconds()),
            Some(first)
        );
        assert_eq!(
            Timestamp::legal_from_microseconds(last.microseconds()),
            Some(last)
        );
        assert!(Timestamp::legal_from_microseconds(first.microseconds() - 1).is_none());
        assert!(Timestamp::legal_from_microseconds(last.microseconds() + 1).is_none());
        assert!(Timestamp::legal_from_microseconds(i64::MIN).is_none());
        assert!(Timestamp::legal_from_milliseconds(i64::MAX).is_none());
        // Rounding to microseconds carries this value into the year 10000
        let carried =
            datetime::DateTime::parse("9999-12-31 23:59:59.9999995", "%Y-%m-%d %H:%M:%S%.f")
                .unwrap();
        assert!(Timestamp::legal_from_civil(carried).is_none());
        assert!(TimestampTz::legal_from_microseconds(last.microseconds() + 1).is_none());
    }

    #[test]
    #[should_panic(expected = "Cannot add interval")]
    fn timestamp_plus_seconds_out_of_range() {
        let last = timestamp("9999-12-31 23:59:59");
        super::plus_Timestamp_Timestamp_ShortInterval__(last, ShortInterval::from_seconds(1));
    }

    #[test]
    #[should_panic(expected = "Cannot subtract interval")]
    fn timestamp_minus_months_out_of_range() {
        let first = timestamp("0001-01-15 00:00:00");
        super::minus_Timestamp_Timestamp_LongInterval__(first, LongInterval::from_months(1));
    }

    #[test]
    #[should_panic(expected = "Cannot add interval")]
    fn timestamp_plus_most_negative_months() {
        let ts = timestamp("2000-01-01 00:00:00");
        super::plus_Timestamp_Timestamp_LongInterval__(ts, LongInterval::from_months(i32::MIN));
    }

    #[test]
    #[should_panic(expected = "Rounding timestamp '9999-12-31 23:59:59.500000' to a second")]
    fn timestamp_ceil_out_of_range() {
        super::ceil_second_Timestamp(timestamp("9999-12-31 23:59:59.5"));
    }

    #[test]
    fn format_beyond_calendar() {
        let ts = Timestamp::from_microseconds(i64::MAX);
        let ts_text = "timestamp value '9223372036854775807' out of range";
        assert_eq!(format!("{ts:?}"), ts_text);
        assert_eq!(ts.to_string(), ts_text);
        let tstz = TimestampTz::from_microseconds(i64::MIN);
        let tstz_text = "timestamp with time zone value '-9223372036854775808' out of range";
        assert_eq!(format!("{tstz:?}"), tstz_text);
        assert_eq!(tstz.to_string(), tstz_text);
        let date = Date::from_days(i32::MAX);
        let date_text = "date value '2147483647' out of range";
        assert_eq!(format!("{date:?}"), date_text);
        assert_eq!(date.to_string(), date_text);
        assert_eq!(
            Time::ONE_DAY.to_string(),
            "time value '86400000000000' out of range"
        );
    }

    #[test]
    #[should_panic(
        expected = "Could not convert timestamp value '9223372036854775807' out of range to DateTime"
    )]
    fn to_civil_beyond_calendar() {
        Timestamp::from_microseconds(i64::MAX).to_civil();
    }

    /// The error from serializing `value` with the default configuration.
    fn serialize_error<T: SerializeWithContext<SqlSerdeConfig>>(value: T) -> String {
        let mut data = Vec::new();
        value
            .serialize_with_context(&mut serde_json::Serializer::new(&mut data), &DEFAULT_CONFIG)
            .unwrap_err()
            .to_string()
    }

    #[test]
    fn serialize_beyond_range() {
        assert_eq!(
            serialize_error(Timestamp::from_microseconds(i64::MAX)),
            "timestamp value '9223372036854775807' out of range"
        );
        assert_eq!(
            serialize_error(TimestampTz::from_microseconds(i64::MAX)),
            "timestamp with time zone value '9223372036854775807' out of range"
        );
        assert_eq!(
            serialize_error(Date::from_days(i32::MAX)),
            "date value '2147483647' out of range"
        );
        assert_eq!(
            serialize_error(Time::ONE_DAY),
            "time value '86400000000000' out of range"
        );
    }

    #[test]
    #[should_panic(
        expected = "Could not convert time value '4294967301000000000' out of range to Time"
    )]
    fn to_time_beyond_u32_seconds() {
        // 2^32 + 5 seconds
        Time::from_nanoseconds(4_294_967_301_000_000_000).to_civil();
    }

    /// The error from decoding `value` as a `T` with `config`.
    fn decode_error<'de, T: DeserializeWithContext<'de, SqlSerdeConfig, ()> + Debug>(
        value: impl IntoDeserializer<'de, ValueError>,
        config: &'de SqlSerdeConfig,
    ) -> String {
        T::deserialize_with_context(value.into_deserializer(), config)
            .unwrap_err()
            .to_string()
    }

    /// The value decoded from `value` as a `T` with `config`.
    fn decode<'de, T: DeserializeWithContext<'de, SqlSerdeConfig, ()>>(
        value: impl IntoDeserializer<'de, ValueError>,
        config: &'de SqlSerdeConfig,
    ) -> T {
        T::deserialize_with_context(value.into_deserializer(), config).unwrap()
    }

    /// The error from decoding `text` as a `T` without a configuration.
    fn plain_decode_error<'de, T: Deserialize<'de> + Debug>(text: &'de str) -> String {
        T::deserialize(BorrowedStrDeserializer::<ValueError>::new(text))
            .unwrap_err()
            .to_string()
    }

    #[test]
    fn decode_micros_or_string() {
        let config = SqlSerdeConfig::default()
            .with_timestamp_format(TimestampFormat::MicrosSinceEpochOrString(
                "%Y-%m-%dT%H:%M:%S%.f%Z",
            ))
            .with_timestamp_tz_format(TimestampFormat::MicrosSinceEpochOrString("%F %T"));
        let micros = 1_704_103_200_000_000;

        assert_eq!(
            decode::<Timestamp>(micros, &config),
            Timestamp::from_microseconds(micros)
        );
        assert_eq!(
            decode::<Timestamp>("2024-01-01T10:00:00Z", &config),
            Timestamp::from_microseconds(micros)
        );
        assert_eq!(
            decode::<TimestampTz>(micros, &config),
            TimestampTz::from_microseconds(micros)
        );
        assert_eq!(
            decode::<TimestampTz>("2024-01-01 10:00:00", &config),
            TimestampTz::from_microseconds(micros)
        );
        assert!(
            decode_error::<Timestamp>("2024-01-01 10:00:00", &config)
                .starts_with("invalid timestamp string '2024-01-01 10:00:00'")
        );
        assert!(decode_error::<Timestamp>(i64::MAX, &config).contains("outside the range"));
    }

    #[test]
    fn decode_timestamp_range() {
        let range = "outside the range 0001-01-01 00:00:00 to 9999-12-31 23:59:59.999999";
        let config = SqlSerdeConfig::default();
        let format = config
            .clone()
            .with_timestamp_format(TimestampFormat::String("%F %T"));
        let millis = config
            .clone()
            .with_timestamp_format(TimestampFormat::MillisSinceEpoch);
        let micros = config
            .clone()
            .with_timestamp_format(TimestampFormat::MicrosSinceEpoch);
        assert_eq!(
            decode_error::<Timestamp>("0000-12-31 23:59:59", &config),
            format!("timestamp '0000-12-31 23:59:59' is {range}")
        );
        assert_eq!(
            decode_error::<Timestamp>("+10000-01-01 00:00:00", &format),
            format!("timestamp '+10000-01-01 00:00:00' is {range}")
        );
        assert_eq!(
            decode_error::<Timestamp>(i64::MAX, &millis),
            format!("timestamp 9223372036854775807 milliseconds since 1970-01-01 is {range}")
        );
        assert_eq!(
            decode_error::<Timestamp>(253402300800000000i64, &micros),
            format!("timestamp 253402300800000000 microseconds since 1970-01-01 is {range}")
        );
        assert_eq!(
            plain_decode_error::<Timestamp>("+10000-01-01 00:00:00"),
            format!("timestamp '+10000-01-01 00:00:00' is {range}")
        );
        // The limits are legal
        let first = timestamp("0001-01-01 00:00:00");
        let last = timestamp("9999-12-31 23:59:59.999999");
        assert_eq!(
            decode::<Timestamp>("9999-12-31 23:59:59.999999", &config),
            last
        );
        assert_eq!(decode::<Timestamp>("0001-01-01 00:00:00", &format), first);
        assert_eq!(
            decode::<Timestamp>(253402300799999i64, &millis),
            timestamp("9999-12-31 23:59:59.999")
        );
        assert_eq!(decode::<Timestamp>(253402300799999999i64, &micros), last);
    }

    #[test]
    fn decode_timestamp_tz_range() {
        let range = "outside the range 0001-01-01 00:00:00 to 9999-12-31 23:59:59.999999";
        let config = SqlSerdeConfig::default();
        let format = config
            .clone()
            .with_timestamp_tz_format(TimestampFormat::String("%F %T"));
        let millis = config
            .clone()
            .with_timestamp_tz_format(TimestampFormat::MillisSinceEpoch);
        let micros = config
            .clone()
            .with_timestamp_tz_format(TimestampFormat::MicrosSinceEpoch);
        // The year 10000 in UTC
        assert_eq!(
            decode_error::<TimestampTz>("9999-12-31T23:00:00-05:00", &config),
            format!("timestamp with time zone '9999-12-31T23:00:00-05:00' is {range}")
        );
        assert_eq!(
            decode_error::<TimestampTz>("0000-12-31 23:59:59", &format),
            format!("timestamp with time zone '0000-12-31 23:59:59' is {range}")
        );
        assert_eq!(
            decode_error::<TimestampTz>(i64::MIN, &millis),
            format!(
                "timestamp with time zone -9223372036854775808 milliseconds since 1970-01-01 is {range}"
            )
        );
        assert_eq!(
            decode_error::<TimestampTz>(-62135596800000001i64, &micros),
            format!(
                "timestamp with time zone -62135596800000001 microseconds since 1970-01-01 is {range}"
            )
        );
        assert_eq!(
            plain_decode_error::<TimestampTz>("9999-12-31 23:00:00-05:00"),
            format!("timestamp with time zone '9999-12-31 23:00:00-05:00' is {range}")
        );
        // The limits are legal
        let first = TimestampTz::from_microseconds(-62135596800000000);
        let last = TimestampTz::from_microseconds(253402300799999999);
        assert_eq!(
            decode::<TimestampTz>("9999-12-31T18:59:59.999999-05:00", &config),
            last
        );
        assert_eq!(decode::<TimestampTz>("0001-01-01 00:00:00", &format), first);
        assert_eq!(decode::<TimestampTz>(-62135596800000i64, &millis), first);
        assert_eq!(decode::<TimestampTz>(-62135596800000000i64, &micros), first);
    }

    #[test]
    fn decode_date_range() {
        let range = "outside the range 0001-01-01 to 9999-12-31";
        let config = SqlSerdeConfig::default();
        let days = config.clone().with_date_format(DateFormat::DaysSinceEpoch);
        assert_eq!(
            decode_error::<Date>("0000-12-31", &config),
            format!("date '0000-12-31' is {range}")
        );
        // 10000-01-01
        assert_eq!(
            decode_error::<Date>(2932897, &days),
            format!("date 2932897 days since 1970-01-01 is {range}")
        );
        assert_eq!(
            plain_decode_error::<Date>("+10000-01-01"),
            format!("date '+10000-01-01' is {range}")
        );
        // The limits are legal: 0001-01-01 and 9999-12-31
        assert_eq!(
            decode::<Date>("0001-01-01", &config),
            Date::from_days(-719162)
        );
        assert_eq!(decode::<Date>(2932896, &days), Date::from_days(2932896));
    }

    #[test]
    fn leap_seconds() {
        // A leap second is the last instant of the second before it
        let config = SqlSerdeConfig::default();
        let last_of_day = Time::from_nanoseconds(86_399_999_999_999);
        let last_of_year = timestamp("2024-12-31 23:59:59.999999");
        assert_eq!(
            decode::<Time>("12:30:60", &config),
            decode::<Time>("12:30:59.999999999", &config)
        );
        assert_eq!(decode::<Time>("23:59:60", &config), last_of_day);
        assert_eq!(
            decode::<Timestamp>("2024-12-31 23:59:60", &config),
            last_of_year
        );
        assert_eq!(
            decode::<TimestampTz>("2024-12-31T23:59:60+00:00", &config),
            TimestampTz::from(last_of_year)
        );
        assert_eq!(
            super::parse_time__(
                SqlString::from_ref("%H:%M:%S"),
                SqlString::from_ref("23:59:60")
            ),
            Some(last_of_day)
        );
        assert_eq!(
            super::parse_timestamp__(
                SqlString::from_ref("%Y-%m-%d %H:%M:%S"),
                SqlString::from_ref("2024-12-31 23:59:60")
            ),
            Some(last_of_year)
        );
    }

    #[test]
    fn decode_time_range() {
        let range = "outside the range 00:00:00 to 23:59:59.999999999";
        let config = SqlSerdeConfig::default();
        let nanos = config.clone().with_time_format(TimeFormat::Nanos);
        let signed = config.clone().with_time_format(TimeFormat::NanosSigned);
        let micros = config.clone().with_time_format(TimeFormat::Micros);
        let micros_signed = config.clone().with_time_format(TimeFormat::MicrosSigned);
        let millis = config.clone().with_time_format(TimeFormat::Millis);
        assert_eq!(
            decode_error::<Time>(86400000000000u64, &nanos),
            format!("time 86400000000000 nanoseconds since midnight is {range}")
        );
        assert_eq!(
            decode_error::<Time>(-1i64, &signed),
            format!("time -1 nanoseconds since midnight is {range}")
        );
        assert_eq!(
            decode_error::<Time>(u64::MAX, &micros),
            format!("time 18446744073709551615 microseconds since midnight is {range}")
        );
        assert_eq!(
            decode_error::<Time>(86400000u64, &millis),
            format!("time 86400000 milliseconds since midnight is {range}")
        );
        for out_of_range in [-1i64, 86400000000, i64::MAX] {
            assert_eq!(
                decode_error::<Time>(out_of_range, &micros_signed),
                format!("time {out_of_range} microseconds since midnight is {range}")
            );
        }
        // The limits are legal
        let last = Time::from_nanoseconds(86399999999999);
        assert_eq!(decode::<Time>("23:59:59.999999999", &config), last);
        assert_eq!(decode::<Time>(86399999999999u64, &nanos), last);
        assert_eq!(decode::<Time>(86399999999999i64, &signed), last);
        assert_eq!(
            decode::<Time>(86399999999u64, &micros),
            Time::from_nanoseconds(86399999999000)
        );
        assert_eq!(
            decode::<Time>(86399999999i64, &micros_signed),
            Time::from_nanoseconds(86399999999000)
        );
        assert_eq!(
            decode::<Time>(86399999u64, &millis),
            Time::from_nanoseconds(86399999000000)
        );
    }

    #[test]
    fn millisecond_rounding_before_1970() {
        use super::{ceil_millisecond_Timestamp, floor_millisecond_Timestamp};

        let exact = Timestamp::from_microseconds(-2000);
        let partial = Timestamp::from_microseconds(-1500);
        assert_eq!(ceil_millisecond_Timestamp(exact), exact);
        assert_eq!(
            ceil_millisecond_Timestamp(partial),
            Timestamp::from_microseconds(-1000)
        );
        assert_eq!(floor_millisecond_Timestamp(partial), exact);
        assert_eq!(partial.milliseconds(), -2);
        assert_eq!(TimestampTz::from_microseconds(-1500).milliseconds(), -2);
    }

    #[test]
    fn window_starts_at_the_edges() {
        use super::{
            hop_windows_Timestamp_ShortInterval_ShortInterval_ShortInterval as hop,
            tumble_Timestamp_ShortInterval as tumble,
        };

        // Windows are aligned to 1970-01-01, a Thursday; 0001-01-01 is a Monday
        let week = ShortInterval::from_seconds(7 * 86400);
        assert!(panics(|| _ = tumble(timestamp("0001-01-01 12:00:00"), week)));
        assert_eq!(
            tumble(timestamp("0001-01-05 12:00:00"), week),
            timestamp("0001-01-04 00:00:00")
        );
        let hour = ShortInterval::from_seconds(3600);
        let two_days = ShortInterval::from_seconds(2 * 86400);
        let zero = ShortInterval::from_seconds(0);
        assert!(panics(
            || _ = hop(timestamp("0001-01-01 12:00:00"), hour, two_days, zero)
        ));
        assert_eq!(
            hop(timestamp("0001-01-10 12:00:00"), hour, two_days, zero).len(),
            48
        );
    }

    #[test]
    fn hop_windows_contain_the_timestamp() {
        use super::{
            hop_first_window_timestamp as first_window,
            hop_windows_Timestamp_ShortInterval_ShortInterval_ShortInterval as hop,
        };

        let timestamp = Timestamp::from_microseconds;
        let interval = ShortInterval::from_microseconds;
        for (period, size, start) in [(2, 5, 0), (2, 5, 1), (5, 7, -8), (2, 4, 0), (5, 2, 0)] {
            let (p, s, o) = (interval(period), interval(size), interval(start));
            let windows = |ts| -> Vec<i64> {
                let starts = hop(timestamp(ts), p, s, o);
                starts.iter().map(|w| w.microseconds()).collect()
            };
            for ts in -20..20 {
                let expected: Vec<i64> = (-20..20)
                    .map(|k| start + k * period)
                    .filter(|w| *w <= ts && ts < w + size)
                    .collect();
                assert_eq!(windows(ts), expected);

                // Garbage collection keeps the windows of ts and of later timestamps
                let bound = first_window(timestamp(ts), p, s, o).microseconds();
                assert!((ts..20).flat_map(windows).all(|w| bound <= w));
            }
        }
    }

    #[test]
    fn timestamp_rounding_at_the_edges() {
        use super::*;

        assert!(panics(
            || _ = floor_millennium_Timestamp(timestamp("0500-06-01 00:00:00"))
        ));
        assert!(panics(
            || _ = floor_century_Timestamp(timestamp("0050-06-01 00:00:00"))
        ));
        assert!(panics(
            || _ = floor_decade_Timestamp(timestamp("0005-06-01 00:00:00"))
        ));
        // 0001-01-01 is a Monday, and weeks start on Sunday
        assert!(panics(
            || _ = floor_week_Timestamp(timestamp("0001-01-01 12:00:00"))
        ));
        let late = timestamp("9999-12-15 12:00:00");
        assert!(panics(|| _ = ceil_millennium_Timestamp(late)));
        assert!(panics(|| _ = ceil_century_Timestamp(late)));
        assert!(panics(|| _ = ceil_decade_Timestamp(late)));
        assert!(panics(|| _ = ceil_year_Timestamp(late)));
        assert!(panics(|| _ = ceil_quarter_Timestamp(late)));
        assert!(panics(|| _ = ceil_month_Timestamp(late)));
        assert!(panics(
            || _ = ceil_week_Timestamp(timestamp("9999-12-31 12:00:00"))
        ));
        assert!(panics(
            || _ = ceil_day_Timestamp(timestamp("9999-12-31 12:00:00"))
        ));
        assert!(panics(
            || _ = ceil_hour_Timestamp(timestamp("9999-12-31 23:30:00"))
        ));
        assert!(panics(
            || _ = ceil_minute_Timestamp(timestamp("9999-12-31 23:59:30"))
        ));
        assert!(panics(|| _ = ceil_millisecond_Timestamp(timestamp(
            "9999-12-31 23:59:59.9995"
        ))));
        assert!(panics(|| _ = ceil_year_TimestampTz(late.into())));
        assert_eq!(
            floor_millennium_Timestamp(timestamp("1500-06-01 00:00:00")),
            timestamp("1000-01-01 00:00:00")
        );
        assert_eq!(
            ceil_hour_Timestamp(timestamp("9999-12-31 22:30:00")),
            timestamp("9999-12-31 23:00:00")
        );
    }

    #[test]
    fn parse_date_out_of_range() {
        let format = SqlString::from_ref("%Y-%m-%d");
        assert!(super::parse_date__(format.clone(), SqlString::from_ref("0000-01-01")).is_none());
        assert!(super::parse_date__(format, SqlString::from_ref("0001-01-01")).is_some());
    }

    #[test]
    fn parse_timestamp_out_of_range() {
        let format = SqlString::from_ref("%Y-%m-%d %H:%M:%S");
        let parsed = super::parse_timestamp__(format, SqlString::from_ref("0000-12-31 23:59:59"));
        assert!(parsed.is_none());
    }

    /// TIME plus or minus an interval whose length in nanoseconds does not fit in an `i64`.
    #[test]
    fn time_plus_large_interval() {
        let ten = Time::from_nanoseconds(36_000_000_000_000);
        let days = ShortInterval::from_microseconds(200_000 * 86_400_000_000);
        assert_eq!(ten + days, ten);
        assert_eq!(ten - days, ten);
        // i64::MIN microseconds is -106751991 days and 4:00:54.775808
        let min = ShortInterval::from_microseconds(i64::MIN);
        assert_eq!(
            Time::from_nanoseconds(0) - min,
            Time::from_nanoseconds(14_454_775_808_000)
        );
    }
}

num_entries_scalar! {
    Timestamp,
    Date,
    Time,
    TimestampTz,
}

#[doc(hidden)]
pub fn time_trunc_hour_Time(time: Time) -> Time {
    let t = time.to_civil();
    let n = datetime::Time::new(t.hour(), 0, 0, 0).unwrap();
    Time::from_civil(n)
}

#[doc(hidden)]
pub fn time_trunc_minute_Time(time: Time) -> Time {
    let t = time.to_civil();
    let n = datetime::Time::new(t.hour(), t.minute(), 0, 0).unwrap();
    Time::from_civil(n)
}

#[doc(hidden)]
pub fn time_trunc_second_Time(time: Time) -> Time {
    let t = time.to_civil();
    let n = datetime::Time::new(t.hour(), t.minute(), t.second(), 0).unwrap();
    Time::from_civil(n)
}

#[doc(hidden)]
pub fn time_trunc_millisecond_Time(time: Time) -> Time {
    let t = time.to_civil();
    let n = datetime::Time::new(
        t.hour(),
        t.minute(),
        t.second(),
        (t.nanosecond() / 1_000_000) * 1_000_000,
    )
    .unwrap();
    Time::from_civil(n)
}

#[doc(hidden)]
pub fn time_trunc_microsecond_Time(time: Time) -> Time {
    let t = time.to_civil();
    let n = datetime::Time::new(
        t.hour(),
        t.minute(),
        t.second(),
        (t.nanosecond() / 1_000) * 1_000,
    )
    .unwrap();
    Time::from_civil(n)
}

#[doc(hidden)]
pub fn time_trunc_nanosecond_Time(time: Time) -> Time {
    time
}

some_polymorphic_function1!(time_trunc_hour, Time, Time, Time);
some_polymorphic_function1!(time_trunc_minute, Time, Time, Time);
some_polymorphic_function1!(time_trunc_second, Time, Time, Time);
some_polymorphic_function1!(time_trunc_millisecond, Time, Time, Time);
some_polymorphic_function1!(time_trunc_microsecond, Time, Time, Time);
some_polymorphic_function1!(time_trunc_nanosecond, Time, Time, Time);

#[doc(hidden)]
#[inline(always)]
pub fn plus_Time_Time_ShortInterval__(left: Time, right: ShortInterval) -> Time {
    left + right
}

some_function2!(plus_Time_Time_ShortInterval, Time, ShortInterval, Time);

#[doc(hidden)]
#[inline(always)]
pub fn minus_Time_Time_ShortInterval__(left: Time, right: ShortInterval) -> Time {
    left - right
}

some_function2!(minus_Time_Time_ShortInterval, Time, ShortInterval, Time);

/// Saturating form of `minus_Time_Time_ShortInterval__`: a result before 00:00:00 is 00:00:00,
/// and a result after the last nanosecond of the day is that nanosecond.
#[doc(hidden)]
pub fn minus_saturating_Time_Time_ShortInterval__(left: Time, right: ShortInterval) -> Time {
    const LAST_NANOSECOND: i128 = 86_400_000_000_000 - 1;
    let nanoseconds = left.nanoseconds() as i128 - right.microseconds() as i128 * 1000;
    Time::from_nanoseconds(nanoseconds.clamp(0, LAST_NANOSECOND) as u64)
}

#[doc(hidden)]
#[inline(always)]
pub fn plus_Time_Time_LongInterval__(left: Time, _: LongInterval) -> Time {
    left
}

some_function2!(plus_Time_Time_LongInterval, Time, LongInterval, Time);

#[doc(hidden)]
#[inline(always)]
pub fn minus_Time_Time_LongInterval__(left: Time, _: LongInterval) -> Time {
    left
}

some_function2!(minus_Time_Time_LongInterval, Time, LongInterval, Time);

// Hashing the archived form the way the decoded one hashes; see
// `crate::hash_repr`.
crate::hash_repr::hash_repr_struct! {
    Date => ArchivedDate { days: i32 },
    Time => ArchivedTime { nanoseconds: u64 },
    Timestamp => ArchivedTimestamp { microseconds: i64 },
    TimestampTz => ArchivedTimestampTz { microseconds: i64 },
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod saturating_test {
    use super::*;
    use feldera_datetime as datetime;

    fn timestamp(year: i32, month: u32, day: u32) -> Timestamp {
        Timestamp::from_civil(datetime::Date::new(year, month, day).unwrap().midnight())
    }

    fn date(year: i32, month: u32, day: u32) -> Date {
        Date::from_civil(datetime::Date::new(year, month, day).unwrap())
    }

    #[test]
    fn saturating_arithmetic() {
        let first = Timestamp::FIRST_LEGAL;
        let last = Timestamp::LAST_LEGAL;
        let micro = ShortInterval::from_microseconds(1);
        let month = LongInterval::from_months(1);
        let most_months = LongInterval::from_months(i32::MIN);
        assert_eq!(
            plus_saturating_Timestamp_Timestamp_ShortInterval__(last, micro),
            last
        );
        assert_eq!(
            minus_saturating_Timestamp_Timestamp_ShortInterval__(first, micro),
            first
        );
        let max = ShortInterval::from_microseconds(i64::MAX);
        assert_eq!(
            plus_saturating_Timestamp_Timestamp_ShortInterval__(last, max),
            last
        );
        assert_eq!(
            plus_saturating_Timestamp_Timestamp_LongInterval__(last, month),
            last
        );
        assert_eq!(
            minus_saturating_Timestamp_Timestamp_LongInterval__(first, month),
            first
        );
        // Subtracting the most negative interval moves forward
        assert_eq!(
            minus_saturating_Timestamp_Timestamp_LongInterval__(first, most_months),
            last
        );
        assert_eq!(
            plus_saturating_Timestamp_Timestamp_LongInterval__(timestamp(2000, 1, 31), month),
            timestamp(2000, 2, 29)
        );
        let day = ShortInterval::from_seconds(86400);
        assert_eq!(
            plus_saturating_Date_Date_ShortInterval__(Date::LAST_LEGAL, day),
            Date::LAST_LEGAL
        );
        assert_eq!(
            minus_saturating_Date_Date_ShortInterval__(Date::FIRST_LEGAL, day),
            Date::FIRST_LEGAL
        );
        assert_eq!(
            minus_saturating_Date_Date_LongInterval__(Date::FIRST_LEGAL, month),
            Date::FIRST_LEGAL
        );
        assert_eq!(
            plus_saturating_Date_Date_LongInterval__(Date::LAST_LEGAL, month),
            Date::LAST_LEGAL
        );
        assert_eq!(
            plus_saturating_TimestampTz_TimestampTz_ShortInterval__(last.into(), micro),
            TimestampTz::from(last)
        );
    }

    #[test]
    fn saturating_rounding() {
        let first = Timestamp::FIRST_LEGAL;
        let last = Timestamp::LAST_LEGAL;
        // The decade of the year 9 starts in the year 0
        assert_eq!(floor_decade_Timestamp_saturating(timestamp(9, 6, 1)), first);
        assert_eq!(
            floor_decade_Timestamp_saturating(timestamp(15, 6, 1)),
            timestamp(10, 1, 1)
        );
        assert_eq!(
            ceil_millennium_Timestamp_saturating(timestamp(9500, 6, 1)),
            last
        );
        assert_eq!(
            ceil_day_Timestamp_saturating(timestamp(9999, 12, 31)),
            timestamp(9999, 12, 31)
        );
        assert_eq!(
            floor_decade_TimestampTz_saturating(timestamp(9, 6, 1).into()),
            TimestampTz::from(first)
        );
        assert_eq!(
            floor_millennium_Date_saturating(date(500, 1, 1)),
            Date::FIRST_LEGAL
        );
        assert_eq!(
            ceil_month_Date_saturating(date(9999, 12, 15)),
            Date::LAST_LEGAL
        );
        assert_eq!(
            ceil_month_Date_saturating(date(2024, 1, 15)),
            date(2024, 2, 1)
        );
        // 0001-01-01 is a Monday; its week starts in the year 0
        assert_eq!(
            date_trunc_week_Date_saturating(Date::FIRST_LEGAL),
            Date::FIRST_LEGAL
        );
        assert_eq!(date_trunc_week_Timestamp_saturating(first), first);
        assert_eq!(
            timestamp_trunc_decade_Timestamp_saturating(timestamp(5, 1, 1)),
            first
        );
    }

    #[test]
    fn saturating_time_subtraction() {
        let half_past = Time::from_nanoseconds(30 * 60 * 1_000_000_000);
        let hour = ShortInterval::from_seconds(3600);
        assert_eq!(
            minus_saturating_Time_Time_ShortInterval__(half_past, hour),
            Time::from_nanoseconds(0)
        );
        assert_eq!(
            minus_saturating_Time_Time_ShortInterval__(half_past, ShortInterval::from_seconds(60)),
            Time::from_nanoseconds(29 * 60 * 1_000_000_000)
        );
        assert_eq!(
            minus_saturating_Time_Time_ShortInterval__(
                half_past,
                ShortInterval::from_seconds(-86400)
            ),
            Time::from_nanoseconds(86_400_000_000_000 - 1)
        );
    }

    #[test]
    fn saturating_tumble() {
        let first = Timestamp::FIRST_LEGAL;
        let week = ShortInterval::from_seconds(7 * 86400);
        // The week of 0001-01-01 counted from the Unix epoch starts in the year 0
        assert_eq!(
            tumble_Timestamp_ShortInterval_saturating(first, week),
            first
        );
        let day = ShortInterval::from_seconds(86400);
        let noon =
            Timestamp::from_microseconds(timestamp(2024, 3, 1).microseconds() + 43_200_000_000);
        assert_eq!(
            tumble_Timestamp_ShortInterval_saturating(noon, day),
            timestamp(2024, 3, 1)
        );
        // An offset that overflows i64 in the shifted timestamp
        let offset = ShortInterval::from_microseconds(i64::MAX);
        assert_eq!(
            tumble_Timestamp_ShortInterval_ShortInterval_saturating(first, day, offset),
            first
        );
    }
}
