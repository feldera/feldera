//! Conversions from and to `chrono`, so that user-defined functions written against chrono
//! keep compiling. chrono is unmaintained (RUSTSEC-2026-0543); the rest of this crate uses it
//! only where `parquet_variant` takes and returns its types.

use crate::{Date, Time, Timestamp, TimestampTz};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Timelike, Utc};

impl Timestamp {
    /// Convert a [Timestamp] to a chrono [DateTime] in the [Utc] timezone.
    #[deprecated(note = "chrono is unmaintained; use `to_jiff`")]
    pub fn to_dateTime(&self) -> DateTime<Utc> {
        DateTime::from_timestamp_micros(self.microseconds())
            .unwrap_or_else(|| panic!("Could not convert {:?} to DateTime", self))
    }

    /// Convert a [Timestamp] to a chrono [NaiveDateTime].
    #[deprecated(note = "chrono is unmaintained; use `to_jiff`")]
    pub fn to_naiveDateTime(&self) -> NaiveDateTime {
        DateTime::from_timestamp_micros(self.microseconds())
            .unwrap_or_else(|| panic!("Could not convert {:?} to NaiveDateTime", self))
            .naive_utc()
    }

    /// Create a [Timestamp] from a chrono [DateTime] in the [Utc] timezone.
    #[deprecated(note = "chrono is unmaintained; use `from_jiff`")]
    pub fn from_dateTime(date: DateTime<Utc>) -> Self {
        Self::from_microseconds(date.timestamp_micros())
    }

    /// Create a [Timestamp] from a chrono [NaiveDateTime], rounded to the microsecond.
    #[deprecated(note = "chrono is unmaintained; use `from_jiff`")]
    pub fn from_naiveDateTime(dt: NaiveDateTime) -> Self {
        let utc = dt.and_utc();
        let micros = i64::from((utc.timestamp_subsec_nanos() + 500) / 1000);
        Self::from_microseconds(utc.timestamp() * 1_000_000 + micros)
    }

    /// Create a [Timestamp] from a chrono [NaiveDate].  The result represents the midnight of
    /// the start of the date.
    #[deprecated(note = "chrono is unmaintained; use `Timestamp::from_date`")]
    pub fn from_naiveDate(date: NaiveDate) -> Self {
        Self::from_date(Date::from_days(date.to_epoch_days()))
    }

    /// The [Timestamp] for `dt`, or `None` if it is outside the legal range. The range check
    /// follows the rounding of `dt` to microseconds.
    #[deprecated(note = "chrono is unmaintained; use `from_jiff` and `legal_from_microseconds`")]
    pub fn legal_from_naiveDateTime(dt: NaiveDateTime) -> Option<Self> {
        #[allow(deprecated)]
        Self::legal_from_microseconds(Self::from_naiveDateTime(dt).microseconds())
    }
}

impl TimestampTz {
    /// Convert a [TimestampTz] to a chrono [DateTime] in the [Utc] timezone.
    #[deprecated(note = "chrono is unmaintained; use `to_jiff`")]
    pub fn to_dateTime(&self) -> DateTime<Utc> {
        DateTime::from_timestamp_micros(self.microseconds())
            .unwrap_or_else(|| panic!("Could not convert {:?} to DateTime", self))
    }

    /// Create a [TimestampTz] from a chrono [DateTime] in the [Utc] timezone.
    #[deprecated(note = "chrono is unmaintained; use `from_jiff`")]
    pub fn from_dateTime(date: DateTime<Utc>) -> Self {
        Self::from_microseconds(date.timestamp_micros())
    }

    /// Convert a [TimestampTz] to a chrono [NaiveDateTime].
    #[deprecated(note = "chrono is unmaintained; use `to_jiff`")]
    pub fn to_naiveDateTime(&self) -> NaiveDateTime {
        DateTime::from_timestamp_micros(self.microseconds())
            .unwrap_or_else(|| panic!("Could not convert {:?} to NaiveDateTime", self))
            .naive_utc()
    }
}

impl Date {
    /// Create a [Date] from a chrono [NaiveDate], or `None` if the date is outside the years
    /// 1 to 9999.
    #[deprecated(note = "chrono is unmaintained; use `from_jiff` and `legal_from_days`")]
    pub fn legal_from_date(date: NaiveDate) -> Option<Self> {
        Self::legal_from_days(i64::from(date.to_epoch_days()))
    }

    /// Create a [Date] from a chrono [NaiveDate].
    #[deprecated(note = "chrono is unmaintained; use `from_jiff`")]
    pub fn from_date(date: NaiveDate) -> Self {
        Self::from_days(date.to_epoch_days())
    }

    /// Convert a [Date] to a chrono [DateTime] in the [Utc] timezone, representing the midnight
    /// at the start of the date.
    #[deprecated(note = "chrono is unmaintained; use `to_jiff`")]
    pub fn to_dateTime(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(i64::from(self.days()) * 86_400, 0).unwrap()
    }

    /// Convert a [Date] to a chrono [NaiveDate].
    #[deprecated(note = "chrono is unmaintained; use `to_jiff`")]
    pub fn to_date(&self) -> NaiveDate {
        NaiveDate::from_epoch_days(self.days()).unwrap()
    }
}

impl Time {
    /// Create a [Time] from a chrono [NaiveTime].  A leap second becomes the last nanosecond of
    /// the second before it.
    #[deprecated(note = "chrono is unmaintained; use `from_jiff`")]
    pub fn from_time(time: NaiveTime) -> Self {
        let seconds = u64::from(time.num_seconds_from_midnight());
        let nanosecond = u64::from(time.nanosecond().min(999_999_999));
        Self::from_nanoseconds(seconds * 1_000_000_000 + nanosecond)
    }

    /// Convert a [Time] to a chrono [NaiveTime].
    #[deprecated(note = "chrono is unmaintained; use `to_jiff`")]
    pub fn to_time(&self) -> NaiveTime {
        u32::try_from(self.nanoseconds() / 1_000_000_000)
            .ok()
            .and_then(|seconds| {
                let nanosecond = (self.nanoseconds() % 1_000_000_000) as u32;
                NaiveTime::from_num_seconds_from_midnight_opt(seconds, nanosecond)
            })
            .unwrap_or_else(|| panic!("Could not convert {self} to NaiveTime"))
    }
}
