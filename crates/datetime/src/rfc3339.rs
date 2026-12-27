//! The RFC 3339 text of an instant, and the `serde` forms of a [`jiff::Timestamp`].
//!
//! REST clients, checkpoints and the database of the pipeline manager hold these texts. A
//! fraction has 3, 6 or 9 digits, because Python before 3.11 reads no other number of digits.
//!
//! Use this module as `#[serde(with = "feldera_datetime::rfc3339")]`, and [`option`],
//! [`epoch_seconds`] and [`epoch_millis`] in the same way. jiff's own `serde` feature stays
//! off, so a field without one of them does not compile.

use std::fmt;
use std::marker::PhantomData;

use jiff::Timestamp;
use serde::de::{Error as _, Visitor};
use serde::{Deserialize, Deserializer, Serializer};

use crate::civil::{DateTime, OffsetDateTime, write_digits, write_fraction};
use crate::format::write_offset_minutes;

/// How many digits a second has after its point. Digits that do not fit are cut off.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fraction {
    None,
    Millis,
    Micros,
    /// The fewest of 0, 3, 6 and 9 digits that hold the fraction.
    Auto,
}

impl DateTime {
    /// This date and time in UTC as RFC 3339 text with the offset `+00:00`.
    pub fn to_rfc3339(self) -> String {
        let mut text = self.rfc3339_without_offset(Fraction::Auto);
        text.push_str("+00:00");
        text
    }

    /// This date and time in UTC as RFC 3339 text with a `Z`.
    pub fn to_rfc3339_z(self, fraction: Fraction) -> String {
        let mut text = self.rfc3339_without_offset(fraction);
        text.push('Z');
        text
    }

    fn rfc3339_without_offset(self, fraction: Fraction) -> String {
        let mut text = String::with_capacity("YYYY-MM-DDTHH:MM:SS.fffffffff+HH:MM".len());
        self.write_rfc3339(&mut text, fraction)
            .expect("a String takes any text");
        text
    }

    fn write_rfc3339(self, text: &mut String, fraction: Fraction) -> fmt::Result {
        self.date().write_to(text)?;
        text.push('T');
        self.time().write_whole_second_to(text)?;
        let nanosecond = self.time().nanosecond() % 1_000_000_000;
        match fraction {
            Fraction::None => Ok(()),
            Fraction::Millis => {
                text.push('.');
                write_digits::<3>(text, nanosecond / 1_000_000)
            }
            Fraction::Micros => {
                text.push('.');
                write_digits::<6>(text, nanosecond / 1_000)
            }
            Fraction::Auto => write_fraction(text, nanosecond),
        }
    }
}

impl OffsetDateTime {
    /// The local date and time as RFC 3339 text with its offset.
    pub fn to_rfc3339(self) -> String {
        let mut text = self.local().rfc3339_without_offset(Fraction::Auto);
        write_offset_minutes(&mut text, self.offset(), true).expect("a String takes any text");
        text
    }
}

/// Serialize a [`Timestamp`], or a [`DateTime`] in UTC, as RFC 3339 text with a `Z`.
pub fn serialize<T, S>(instant: &T, serializer: S) -> Result<S::Ok, S::Error>
where
    T: Copy + Into<DateTime>,
    S: Serializer,
{
    serializer.serialize_str(&(*instant).into().to_rfc3339_z(Fraction::Auto))
}

struct Rfc3339Visitor<T>(PhantomData<T>);

impl<T: TryFrom<DateTime, Error: fmt::Display>> Visitor<'_> for Rfc3339Visitor<T> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an RFC 3339 formatted date and time string")
    }

    fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<T, E> {
        let instant = OffsetDateTime::parse_relaxed(text).map_err(E::custom)?;
        instant.utc().try_into().map_err(E::custom)
    }
}

/// Deserialize a [`Timestamp`], or a [`DateTime`] in UTC, from text that
/// [`OffsetDateTime::parse_relaxed`] reads.
pub fn deserialize<'de, T, D>(deserializer: D) -> Result<T, D::Error>
where
    T: TryFrom<DateTime, Error: fmt::Display>,
    D: Deserializer<'de>,
{
    deserializer.deserialize_str(Rfc3339Visitor(PhantomData))
}

/// The RFC 3339 text of this date and time in UTC.
impl serde::Serialize for DateTime {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serialize(self, serializer)
    }
}

impl<'de> Deserialize<'de> for DateTime {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize(deserializer)
    }
}

/// As [`serialize`], with six digits in every fraction.
pub fn serialize_micros<S: Serializer>(
    timestamp: &Timestamp,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&DateTime::from(*timestamp).to_rfc3339_z(Fraction::Micros))
}

/// The RFC 3339 form of an `Option`. A field that can be missing also needs
/// `#[serde(default)]`.
pub mod option {
    use super::*;

    pub fn serialize<T, S>(instant: &Option<T>, serializer: S) -> Result<S::Ok, S::Error>
    where
        T: Copy + Into<DateTime>,
        S: Serializer,
    {
        match instant {
            Some(instant) => super::serialize(instant, serializer),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, T, D>(deserializer: D) -> Result<Option<T>, D::Error>
    where
        T: TryFrom<DateTime, Error: fmt::Display>,
        D: Deserializer<'de>,
    {
        struct Rfc3339<T>(T);

        impl<'de, T> Deserialize<'de> for Rfc3339<T>
        where
            T: TryFrom<DateTime, Error: fmt::Display>,
        {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                super::deserialize(deserializer).map(Self)
            }
        }

        Ok(Option::<Rfc3339<T>>::deserialize(deserializer)?.map(|Rfc3339(instant)| instant))
    }
}

/// The number of whole seconds since 1970-01-01 00:00:00 UTC, rounded down.
pub mod epoch_seconds {
    use super::*;

    pub fn serialize<S: Serializer>(
        timestamp: &Timestamp,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_i64(DateTime::from(*timestamp).epoch_seconds())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Timestamp, D::Error> {
        Timestamp::from_second(i64::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

/// The number of whole milliseconds since 1970-01-01 00:00:00 UTC, rounded down.
pub mod epoch_millis {
    use super::*;

    pub fn serialize<S: Serializer>(
        timestamp: &Timestamp,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_i64(DateTime::from(*timestamp).epoch_millis())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Timestamp, D::Error> {
        Timestamp::from_millisecond(i64::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}
