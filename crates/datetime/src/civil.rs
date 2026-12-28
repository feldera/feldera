//! Dates and times of the proleptic Gregorian calendar, without a time zone.
//!
//! The conversions between dates and days are the `days_from_civil` and `civil_from_days` of
//! Howard Hinnant, <https://howardhinnant.github.io/date_algorithms.html>. The range and the
//! results are those of chrono 0.4.

use std::fmt::{self, Write};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jiff::civil::Weekday;

const SECONDS_PER_DAY: i64 = 86_400;
const NANOS_PER_SECOND: u32 = 1_000_000_000;

/// A day in the years -262143 to 262142.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date {
    // The order of the fields gives the order of the dates.
    year: i32,
    month: u8,
    day: u8,
}

/// The year and the number of an ISO 8601 week.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IsoWeek {
    pub year: i32,
    pub week: u32,
}

const fn is_leap_year(year: i32) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn days_in_year(year: i32) -> u32 {
    if is_leap_year(year) { 366 } else { 365 }
}

const fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        2 if is_leap_year(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

impl Date {
    /// The first day this type holds.
    pub const MIN: Self = Self {
        year: -262_143,
        month: 1,
        day: 1,
    };
    /// The last day this type holds.
    pub const MAX: Self = Self {
        year: 262_142,
        month: 12,
        day: 31,
    };
    /// 1970-01-01.
    pub const UNIX_EPOCH: Self = Self {
        year: 1970,
        month: 1,
        day: 1,
    };

    /// The date `year`-`month`-`day`, or `None` if the calendar does not have it.
    pub const fn new(year: i32, month: u32, day: u32) -> Option<Self> {
        let is_date = Self::MIN.year <= year
            && year <= Self::MAX.year
            && 1 <= month
            && month <= 12
            && 1 <= day
            && day <= days_in_month(year, month);
        if !is_date {
            return None;
        }
        Some(Self {
            year,
            month: month as u8,
            day: day as u8,
        })
    }

    /// The `ordinal`-th day of `year`, where 1 is January 1.
    pub fn from_ordinal(year: i32, ordinal: u32) -> Option<Self> {
        if !(1..=days_in_year(year)).contains(&ordinal) {
            return None;
        }
        let january_1 = Self::new(year, 1, 1)?;
        Self::from_epoch_days(i64::from(january_1.epoch_days()) + i64::from(ordinal) - 1)
    }

    /// The `weekday` of the ISO 8601 week `week` of the ISO year `year`.
    pub fn from_iso_week(year: i32, week: u32, weekday: Weekday) -> Option<Self> {
        if !(Self::MIN.year - 1..=Self::MAX.year + 1).contains(&year) {
            return None;
        }
        let week_1_monday = iso_week_1_monday(year);
        let weeks_in_year = (iso_week_1_monday(year + 1) - week_1_monday) / 7;
        if week == 0 || i64::from(week) > weeks_in_year {
            return None;
        }
        let days = (i64::from(week) - 1) * 7 + i64::from(weekday.to_monday_zero_offset());
        Self::from_epoch_days(week_1_monday + days)
    }

    /// The date `epoch_days` days after 1970-01-01, or `None` if this type does not hold it.
    pub fn from_epoch_days(epoch_days: i64) -> Option<Self> {
        if !(MIN_EPOCH_DAYS..=MAX_EPOCH_DAYS).contains(&epoch_days) {
            return None;
        }
        // Count from 0000-03-01, so that the leap day is the last day of a year. The calendar
        // repeats every 146,097 days, the days of 400 years.
        let days = epoch_days + 719_468;
        let era = days.div_euclid(146_097);
        let day_of_era = days.rem_euclid(146_097);
        let year_of_era =
            (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
        let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
        let month_from_march = (5 * day_of_year + 2) / 153;
        let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
        let month = if month_from_march < 10 {
            month_from_march + 3
        } else {
            month_from_march - 9
        };
        let year = era * 400 + year_of_era + i64::from(month <= 2);
        Some(Self {
            year: year as i32,
            month: month as u8,
            day: day as u8,
        })
    }

    /// The number of days since 1970-01-01, negative for an earlier date.
    pub const fn epoch_days(self) -> i32 {
        days_from_civil(self.year, self.month as u32, self.day as u32) as i32
    }

    pub fn year(self) -> i32 {
        self.year
    }

    /// The month, 1 to 12.
    pub fn month(self) -> u32 {
        u32::from(self.month)
    }

    /// The day of the month, 1 to 31.
    pub fn day(self) -> u32 {
        u32::from(self.day)
    }

    /// The quarter, 1 to 4.
    pub fn quarter(self) -> u32 {
        (self.month() - 1) / 3 + 1
    }

    /// The day of the year, where 1 is January 1.
    pub fn ordinal(self) -> u32 {
        const DAYS_BEFORE_MONTH: [u32; 12] =
            [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
        let leap_day = u32::from(self.month > 2 && is_leap_year(self.year));
        DAYS_BEFORE_MONTH[usize::from(self.month) - 1] + leap_day + self.day()
    }

    pub fn weekday(self) -> Weekday {
        // 1970-01-01 is a Thursday.
        let from_monday = (i64::from(self.epoch_days()) + 3).rem_euclid(7);
        Weekday::from_monday_zero_offset(from_monday as i8).expect("a remainder of 7 is a weekday")
    }

    /// The ISO 8601 week of this date. Its year can differ from [`Self::year`] at the turn of
    /// a year.
    pub fn iso_week(self) -> IsoWeek {
        // A week belongs to the year of its Thursday.
        let days_after_monday = i64::from(self.weekday().to_monday_zero_offset());
        let ordinal_of_thursday = i64::from(self.ordinal()) + 3 - days_after_monday;
        let days_in_this_year = i64::from(days_in_year(self.year));
        let (year, ordinal_of_thursday) = if ordinal_of_thursday < 1 {
            let days_in_last_year = i64::from(days_in_year(self.year - 1));
            (self.year - 1, ordinal_of_thursday + days_in_last_year)
        } else if ordinal_of_thursday > days_in_this_year {
            (self.year + 1, ordinal_of_thursday - days_in_this_year)
        } else {
            (self.year, ordinal_of_thursday)
        };
        IsoWeek {
            year,
            week: ((ordinal_of_thursday - 1) / 7 + 1) as u32,
        }
    }

    /// The number of weeks that began in this year up to this date, for weeks that start on
    /// `first_weekday`. The days before the first such weekday are in week 0.
    pub fn week_of_year(self, first_weekday: Weekday) -> u32 {
        let days_into_week = self.weekday().since(first_weekday) as u32;
        (self.ordinal() + 6 - days_into_week) / 7
    }

    /// This date `months` months later. A day that the target month does not have becomes the
    /// last day of the month.
    pub fn checked_add_months(self, months: i64) -> Option<Self> {
        let months_from_year_0 =
            (i64::from(self.year) * 12 + i64::from(self.month) - 1).checked_add(months)?;
        let year = i32::try_from(months_from_year_0.div_euclid(12)).ok()?;
        let month = months_from_year_0.rem_euclid(12) as u32 + 1;
        Self::new(year, month, self.day().min(days_in_month(year, month)))
    }

    /// This date `days` days later.
    pub fn checked_add_days(self, days: i64) -> Option<Self> {
        Self::from_epoch_days(i64::from(self.epoch_days()).checked_add(days)?)
    }

    pub fn at(self, time: Time) -> DateTime {
        DateTime { date: self, time }
    }

    pub fn midnight(self) -> DateTime {
        self.at(Time::MIDNIGHT)
    }
}

const MIN_EPOCH_DAYS: i64 = days_from_civil(Date::MIN.year, 1, 1);
const MAX_EPOCH_DAYS: i64 = days_from_civil(Date::MAX.year, 12, 31);

/// The number of days from 1970-01-01 to a date.
const fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    // See `Date::from_epoch_days`: the year starts on March 1.
    let year = year as i64 - (month <= 2) as i64;
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let month_from_march = (month as i64 + 9) % 12;
    let day_of_year = (153 * month_from_march + 2) / 5 + day as i64 - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The Monday of the first ISO 8601 week of `year`, in days since 1970-01-01. It is the week
/// of January 4.
fn iso_week_1_monday(year: i32) -> i64 {
    let january_4 = days_from_civil(year, 1, 4);
    january_4 - (january_4 + 3).rem_euclid(7)
}

/// `YYYY-MM-DD`, with a sign and at least five digits for a year outside 0 to 9999.
impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_to(f)
    }
}

impl fmt::Debug for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl From<jiff::civil::Date> for Date {
    fn from(date: jiff::civil::Date) -> Self {
        Self {
            year: i32::from(date.year()),
            month: date.month() as u8,
            day: date.day() as u8,
        }
    }
}

/// Fails for a year outside -9999 to 9999.
impl TryFrom<Date> for jiff::civil::Date {
    type Error = jiff::Error;

    fn try_from(date: Date) -> Result<Self, Self::Error> {
        let year =
            i16::try_from(date.year).unwrap_or(if date.year < 0 { i16::MIN } else { i16::MAX });
        jiff::civil::Date::new(year, date.month as i8, date.day as i8)
    }
}

/// A time of day. A leap second is the second 59 with a nanosecond of 1,000,000,000 or more.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Time {
    second_of_day: u32,
    nanosecond: u32,
}

impl Time {
    pub const MIDNIGHT: Self = Self {
        second_of_day: 0,
        nanosecond: 0,
    };

    /// The time `hour`:`minute`:`second`, or `None` if a field is out of range. The
    /// `nanosecond` of a leap second is 1,000,000,000 to 1,999,999,999, with 59 as `second`.
    pub fn new(hour: u32, minute: u32, second: u32, nanosecond: u32) -> Option<Self> {
        if hour >= 24 || minute >= 60 || second >= 60 {
            return None;
        }
        Self::from_second_of_day(hour * 3600 + minute * 60 + second, nanosecond)
    }

    /// The time `second_of_day` seconds after midnight; see [`Self::new`] for `nanosecond`.
    pub fn from_second_of_day(second_of_day: u32, nanosecond: u32) -> Option<Self> {
        let is_time = i64::from(second_of_day) < SECONDS_PER_DAY
            && (nanosecond < NANOS_PER_SECOND
                || (nanosecond < 2 * NANOS_PER_SECOND && second_of_day % 60 == 59));
        is_time.then_some(Self {
            second_of_day,
            nanosecond,
        })
    }

    /// The hour, 0 to 23.
    pub fn hour(self) -> u32 {
        self.second_of_day / 3600
    }

    pub fn minute(self) -> u32 {
        self.second_of_day / 60 % 60
    }

    /// The second, 0 to 59, also for a leap second.
    pub fn second(self) -> u32 {
        self.second_of_day % 60
    }

    pub fn second_of_day(self) -> u32 {
        self.second_of_day
    }

    /// The nanosecond, which is 1,000,000,000 or more for a leap second.
    pub fn nanosecond(self) -> u32 {
        self.nanosecond
    }

    pub fn is_leap_second(self) -> bool {
        self.nanosecond >= NANOS_PER_SECOND
    }

    /// The hour on a 12-hour clock, 1 to 12.
    pub(crate) fn hour12(self) -> u32 {
        match self.hour() % 12 {
            0 => 12,
            hour => hour,
        }
    }

    pub(crate) fn is_pm(self) -> bool {
        self.hour() >= 12
    }
}

/// `HH:MM:SS`, with 3, 6 or 9 digits for a fraction that is not zero. A leap second has the
/// second 60.
impl fmt::Display for Time {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_whole_second_to(f)?;
        write_fraction(f, self.nanosecond % NANOS_PER_SECOND)
    }
}

impl fmt::Debug for Time {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Write the last `N` decimal digits of `number`. The texts of dates and times are built from
/// such digits, and `write!` takes several times as long for them.
pub(crate) fn write_digits<const N: usize>(
    out: &mut (impl Write + ?Sized),
    mut number: u32,
) -> fmt::Result {
    let mut digits = [b'0'; N];
    for digit in digits.iter_mut().rev() {
        *digit += (number % 10) as u8;
        number /= 10;
    }
    out.write_str(std::str::from_utf8(&digits).expect("digits are ASCII"))
}

/// Write `.` and 3, 6 or 9 digits, the fewest that hold `nanosecond`; nothing for zero.
pub(crate) fn write_fraction(out: &mut (impl Write + ?Sized), nanosecond: u32) -> fmt::Result {
    if nanosecond == 0 {
        return Ok(());
    }
    out.write_char('.')?;
    if nanosecond.is_multiple_of(1_000_000) {
        write_digits::<3>(out, nanosecond / 1_000_000)
    } else if nanosecond.is_multiple_of(1_000) {
        write_digits::<6>(out, nanosecond / 1_000)
    } else {
        write_digits::<9>(out, nanosecond)
    }
}

impl Date {
    /// Write this date as [`fmt::Display`] does.
    pub(crate) fn write_to(self, out: &mut (impl Write + ?Sized)) -> fmt::Result {
        if (0..=9999).contains(&self.year) {
            write_digits::<4>(out, self.year as u32)?;
        } else {
            write!(out, "{:+05}", self.year)?;
        }
        out.write_char('-')?;
        write_digits::<2>(out, self.month())?;
        out.write_char('-')?;
        write_digits::<2>(out, self.day())
    }
}

impl Time {
    /// Write `HH:MM:SS`, with 60 as the second of a leap second.
    pub(crate) fn write_whole_second_to(self, out: &mut (impl Write + ?Sized)) -> fmt::Result {
        write_digits::<2>(out, self.hour())?;
        out.write_char(':')?;
        write_digits::<2>(out, self.minute())?;
        out.write_char(':')?;
        write_digits::<2>(out, self.second() + u32::from(self.is_leap_second()))
    }
}

/// A date and a time of day, without a time zone.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateTime {
    date: Date,
    time: Time,
}

impl DateTime {
    pub const UNIX_EPOCH: Self = Self {
        date: Date::UNIX_EPOCH,
        time: Time::MIDNIGHT,
    };

    /// The date and time `epoch_seconds` seconds and `nanosecond` nanoseconds after 1970-01-01
    /// 00:00:00, or `None` if this type does not hold it.
    pub fn from_epoch_seconds(epoch_seconds: i64, nanosecond: u32) -> Option<Self> {
        let date = Date::from_epoch_days(epoch_seconds.div_euclid(SECONDS_PER_DAY))?;
        let second_of_day = epoch_seconds.rem_euclid(SECONDS_PER_DAY) as u32;
        Some(date.at(Time::from_second_of_day(second_of_day, nanosecond)?))
    }

    /// The date and time `epoch_millis` milliseconds after 1970-01-01 00:00:00.
    pub fn from_epoch_millis(epoch_millis: i64) -> Option<Self> {
        let nanosecond = epoch_millis.rem_euclid(1_000) as u32 * 1_000_000;
        Self::from_epoch_seconds(epoch_millis.div_euclid(1_000), nanosecond)
    }

    /// The date and time `epoch_micros` microseconds after 1970-01-01 00:00:00.
    pub fn from_epoch_micros(epoch_micros: i64) -> Option<Self> {
        let nanosecond = epoch_micros.rem_euclid(1_000_000) as u32 * 1_000;
        Self::from_epoch_seconds(epoch_micros.div_euclid(1_000_000), nanosecond)
    }

    /// The number of whole seconds since 1970-01-01 00:00:00, rounded down.
    pub fn epoch_seconds(self) -> i64 {
        i64::from(self.date.epoch_days()) * SECONDS_PER_DAY + i64::from(self.time.second_of_day)
    }

    /// The number of whole milliseconds since 1970-01-01 00:00:00, rounded down. A leap second
    /// counts as the first second after it.
    pub fn epoch_millis(self) -> i64 {
        self.epoch_seconds() * 1_000 + i64::from(self.time.nanosecond / 1_000_000)
    }

    /// The number of whole microseconds since 1970-01-01 00:00:00, rounded down. A leap second
    /// counts as the first second after it.
    pub fn epoch_micros(self) -> i64 {
        self.epoch_seconds() * 1_000_000 + i64::from(self.time.nanosecond / 1_000)
    }

    /// The number of nanoseconds since 1970-01-01 00:00:00, or `None` outside the years 1677 to
    /// 2262, which 64 bits hold.
    pub fn epoch_nanos(self) -> Option<i64> {
        let nanos = i128::from(self.epoch_seconds()) * i128::from(NANOS_PER_SECOND)
            + i128::from(self.time.nanosecond);
        i64::try_from(nanos).ok()
    }

    pub fn date(self) -> Date {
        self.date
    }

    pub fn time(self) -> Time {
        self.time
    }

    pub fn year(self) -> i32 {
        self.date.year()
    }

    pub fn month(self) -> u32 {
        self.date.month()
    }

    pub fn day(self) -> u32 {
        self.date.day()
    }

    pub fn hour(self) -> u32 {
        self.time.hour()
    }

    pub fn minute(self) -> u32 {
        self.time.minute()
    }

    /// See [`Time::second`].
    pub fn second(self) -> u32 {
        self.time.second()
    }

    /// See [`Time::nanosecond`].
    pub fn nanosecond(self) -> u32 {
        self.time.nanosecond()
    }

    /// This date and time without its fraction of a second.
    pub(crate) fn with_whole_second(self) -> Self {
        self.date.at(Time {
            nanosecond: 0,
            ..self.time
        })
    }

    /// This date and time as SQL reads it: a leap second is the last microsecond of the second
    /// before it.
    pub fn without_leap_second(self) -> Self {
        if !self.time.is_leap_second() {
            return self;
        }
        let nanosecond = 999_999_000;
        self.date.at(Time {
            nanosecond,
            ..self.time
        })
    }

    /// See [`Date::checked_add_months`]. The time of day stays.
    pub fn checked_add_months(self, months: i64) -> Option<Self> {
        Some(self.date.checked_add_months(months)?.at(self.time))
    }

    /// This date and time `seconds` seconds later. A leap second stays one, whatever its new
    /// second is.
    pub fn checked_add_seconds(self, seconds: i64) -> Option<Self> {
        let second_of_day = i64::from(self.time.second_of_day).checked_add(seconds)?;
        let date = match second_of_day.div_euclid(SECONDS_PER_DAY) {
            0 => self.date,
            days => self.date.checked_add_days(days)?,
        };
        Some(date.at(Time {
            second_of_day: second_of_day.rem_euclid(SECONDS_PER_DAY) as u32,
            nanosecond: self.time.nanosecond,
        }))
    }
}

/// `YYYY-MM-DD HH:MM:SS`, as [`Date`] and [`Time`] print.
impl fmt::Display for DateTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.date, self.time)
    }
}

/// `YYYY-MM-DDTHH:MM:SS`, as [`Date`] and [`Time`] print.
impl fmt::Debug for DateTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}T{}", self.date, self.time)
    }
}

impl From<jiff::civil::Time> for Time {
    fn from(time: jiff::civil::Time) -> Self {
        let (hour, minute) = (time.hour() as u32, time.minute() as u32);
        Self {
            second_of_day: hour * 3600 + minute * 60 + time.second() as u32,
            nanosecond: time.subsec_nanosecond() as u32,
        }
    }
}

impl From<jiff::civil::DateTime> for DateTime {
    fn from(datetime: jiff::civil::DateTime) -> Self {
        Date::from(datetime.date()).at(datetime.time().into())
    }
}

/// Fails for a year outside -9999 to 9999, and for a leap second.
impl TryFrom<DateTime> for jiff::civil::DateTime {
    type Error = jiff::Error;

    fn try_from(datetime: DateTime) -> Result<Self, Self::Error> {
        Ok(jiff::civil::Date::try_from(datetime.date)?.to_datetime(datetime.time.try_into()?))
    }
}

/// Fails for a leap second.
impl TryFrom<Time> for jiff::civil::Time {
    type Error = jiff::Error;

    fn try_from(time: Time) -> Result<Self, Self::Error> {
        jiff::civil::Time::new(
            time.hour() as i8,
            time.minute() as i8,
            time.second() as i8,
            time.nanosecond as i32,
        )
    }
}

/// The date and time of an instant in UTC.
impl From<jiff::Timestamp> for DateTime {
    fn from(timestamp: jiff::Timestamp) -> Self {
        let nanos = timestamp.as_nanosecond();
        let nanos_per_second = i128::from(NANOS_PER_SECOND);
        Self::from_epoch_seconds(
            nanos.div_euclid(nanos_per_second) as i64,
            nanos.rem_euclid(nanos_per_second) as u32,
        )
        .expect("the years of a jiff timestamp are in range")
    }
}

/// The instant at which it is this date and time in UTC. Fails outside the range of
/// [`jiff::Timestamp`]. A leap second becomes the first second after it.
impl TryFrom<DateTime> for jiff::Timestamp {
    type Error = jiff::Error;

    fn try_from(utc: DateTime) -> Result<Self, Self::Error> {
        let epoch_nanos = i128::from(utc.epoch_seconds()) * i128::from(NANOS_PER_SECOND)
            + i128::from(utc.time.nanosecond);
        jiff::Timestamp::from_nanosecond(epoch_nanos)
    }
}

/// The instant at which it is this date and time in UTC.
impl From<DateTime> for SystemTime {
    fn from(utc: DateTime) -> Self {
        let whole_seconds = Duration::from_secs(utc.epoch_seconds().unsigned_abs());
        let second = if utc.epoch_seconds() < 0 {
            UNIX_EPOCH - whole_seconds
        } else {
            UNIX_EPOCH + whole_seconds
        };
        second + Duration::from_nanos(utc.time.nanosecond.into())
    }
}

/// A fixed offset from UTC of less than a day.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Offset {
    seconds: i32,
}

impl Offset {
    /// The offset `seconds` seconds east of UTC, or `None` for a day or more.
    pub fn from_seconds(seconds: i32) -> Option<Self> {
        (i64::from(seconds).abs() < SECONDS_PER_DAY).then_some(Self { seconds })
    }

    /// The offset in seconds east of UTC.
    pub fn seconds(self) -> i32 {
        self.seconds
    }
}

/// `+HH:MM`, and `+HH:MM:SS` for an offset that is not a whole minute.
impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sign = if self.seconds < 0 { '-' } else { '+' };
        let seconds = self.seconds.abs();
        write!(f, "{sign}{:02}:{:02}", seconds / 3600, seconds / 60 % 60)?;
        if seconds % 60 != 0 {
            write!(f, ":{:02}", seconds % 60)?;
        }
        Ok(())
    }
}

impl fmt::Debug for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// An instant with the offset from UTC that its text had.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OffsetDateTime {
    utc: DateTime,
    offset: Offset,
}

impl OffsetDateTime {
    /// The instant at which clocks with `offset` show `local`, or `None` if [`DateTime`] does
    /// not hold it.
    pub fn from_local(local: DateTime, offset: Offset) -> Option<Self> {
        Some(Self {
            utc: local.checked_add_seconds(-i64::from(offset.seconds))?,
            offset,
        })
    }

    /// The current instant, with the offset of the time zone of this host.
    pub fn now_on_this_host() -> Self {
        let now = jiff::ZonedDateTime::now();
        Self {
            utc: now.timestamp().into(),
            offset: Offset {
                seconds: now.offset().seconds(),
            },
        }
    }

    /// The date and time in UTC.
    pub fn utc(self) -> DateTime {
        self.utc
    }

    /// The date and time on clocks with [`Self::offset`].
    pub fn local(self) -> DateTime {
        self.utc
            .checked_add_seconds(self.offset.seconds.into())
            .expect("the local time that gave this instant is in range")
    }

    pub fn offset(self) -> Offset {
        self.offset
    }
}
