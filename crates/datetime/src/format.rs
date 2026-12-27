//! The `strftime` format language of Feldera SQL.
//!
//! SQL programs and connector configurations hold format strings, so what a specifier prints
//! and accepts is part of the product. The specifiers, their padding and the order in which
//! errors surface are those of chrono 0.4, from which this module and `parse.rs` are adapted
//! (MIT or Apache-2.0, Copyright (c) 2014 Kang Seonghoon and contributors).

use std::fmt::{self, Write};

use crate::civil::{Date, DateTime, Offset, OffsetDateTime, Time, write_digits, write_fraction};
use jiff::civil::Weekday;

/// How a number shorter than its width is filled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Pad {
    None,
    Zero,
    Space,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Numeric {
    Year,
    YearDiv100,
    YearMod100,
    IsoYear,
    IsoYearMod100,
    Quarter,
    Month,
    Day,
    WeekFromSunday,
    WeekFromMonday,
    IsoWeek,
    DaysFromSunday,
    WeekdayFromMonday,
    Ordinal,
    Hour,
    Hour12,
    Minute,
    Second,
    Nanosecond,
    EpochSeconds,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fixed {
    ShortMonthName,
    LongMonthName,
    ShortWeekdayName,
    LongWeekdayName,
    LowerAmPm,
    UpperAmPm,
    /// `.` and 3, 6 or 9 digits, or nothing for zero.
    Fraction,
    /// `.` and this many digits.
    FractionDigits(u8),
    /// This many digits, without the `.`.
    FractionDigitsNoDot(u8),
    ZoneName,
    /// `+0930`
    Offset,
    /// `+09:30`
    OffsetColon,
    /// `+09:30:00`
    OffsetDoubleColon,
    /// `+09`
    OffsetTripleColon,
    /// An offset whose minutes can be missing. It parses, but does not print.
    OffsetPermissive,
    Rfc3339,
}

/// One part of a format string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Item<'a> {
    Literal(&'a str),
    /// White space. It prints as it is, and matches any white space or none.
    Space(&'a str),
    Numeric(Numeric, Pad),
    Fixed(Fixed),
    /// Not a specifier.
    Error,
}

/// Splits a format string into its [`Item`]s, one at a time: an unknown specifier must only
/// count once the items in front of it have matched.
#[derive(Clone, Debug)]
pub(crate) struct Items<'a> {
    remainder: &'a str,
    /// The rest of a specifier that stands for several items.
    queue: &'static [Item<'static>],
}

const fn zero(numeric: Numeric) -> Item<'static> {
    Item::Numeric(numeric, Pad::Zero)
}

const fn space(numeric: Numeric) -> Item<'static> {
    Item::Numeric(numeric, Pad::Space)
}

const fn bare(numeric: Numeric) -> Item<'static> {
    Item::Numeric(numeric, Pad::None)
}

const YEAR_MONTH_DAY: &[Item<'static>] = &[
    zero(Numeric::Year),
    Item::Literal("-"),
    zero(Numeric::Month),
    Item::Literal("-"),
    zero(Numeric::Day),
];
const MONTH_DAY_YEAR: &[Item<'static>] = &[
    zero(Numeric::Month),
    Item::Literal("/"),
    zero(Numeric::Day),
    Item::Literal("/"),
    zero(Numeric::YearMod100),
];
const DAY_NAME_YEAR: &[Item<'static>] = &[
    space(Numeric::Day),
    Item::Literal("-"),
    Item::Fixed(Fixed::ShortMonthName),
    Item::Literal("-"),
    zero(Numeric::Year),
];
const HOUR_MINUTE: &[Item<'static>] = &[
    zero(Numeric::Hour),
    Item::Literal(":"),
    zero(Numeric::Minute),
];
const HOUR_MINUTE_SECOND: &[Item<'static>] = &[
    zero(Numeric::Hour),
    Item::Literal(":"),
    zero(Numeric::Minute),
    Item::Literal(":"),
    zero(Numeric::Second),
];
const HOUR12_MINUTE_SECOND: &[Item<'static>] = &[
    zero(Numeric::Hour12),
    Item::Literal(":"),
    zero(Numeric::Minute),
    Item::Literal(":"),
    zero(Numeric::Second),
    Item::Space(" "),
    Item::Fixed(Fixed::UpperAmPm),
];
const CTIME: &[Item<'static>] = &[
    Item::Fixed(Fixed::ShortWeekdayName),
    Item::Space(" "),
    Item::Fixed(Fixed::ShortMonthName),
    Item::Space(" "),
    space(Numeric::Day),
    Item::Space(" "),
    zero(Numeric::Hour),
    Item::Literal(":"),
    zero(Numeric::Minute),
    Item::Literal(":"),
    zero(Numeric::Second),
    Item::Space(" "),
    zero(Numeric::Year),
];

impl<'a> Items<'a> {
    pub(crate) fn new(format: &'a str) -> Self {
        Self {
            remainder: format,
            queue: &[],
        }
    }

    /// Take the next character of the format string.
    fn next_char(&mut self) -> Option<char> {
        let next = self.remainder.chars().next()?;
        self.remainder = &self.remainder[next.len_utf8()..];
        Some(next)
    }

    /// Take the text up to the first character for which `ends` is true.
    fn take_until(&mut self, ends: impl Fn(char) -> bool) -> &'a str {
        let end = self.remainder.find(ends).unwrap_or(self.remainder.len());
        let (taken, remainder) = self.remainder.split_at(end);
        self.remainder = remainder;
        taken
    }

    /// Return the first of `items` and queue the others.
    fn sequence(&mut self, items: &'static [Item<'static>]) -> Item<'a> {
        self.queue = &items[1..];
        items[0]
    }

    /// The specifier after a `%`; `None` if the format string ends inside it.
    fn specifier(&mut self) -> Option<Item<'a>> {
        let first = self.next_char()?;
        let pad = match first {
            '-' => Some(Pad::None),
            '0' => Some(Pad::Zero),
            '_' => Some(Pad::Space),
            _ => None,
        };
        if let Some(pad) = pad {
            let letter = self.next_char()?;
            return match self.unpadded_specifier(letter)? {
                Item::Numeric(numeric, _) if self.queue.is_empty() => {
                    Some(Item::Numeric(numeric, pad))
                }
                _ => Some(Item::Error),
            };
        }
        if first == '#' {
            return match self.next_char()? {
                'z' => Some(Item::Fixed(Fixed::OffsetPermissive)),
                _ => Some(Item::Error),
            };
        }
        self.unpadded_specifier(first)
    }

    fn unpadded_specifier(&mut self, letter: char) -> Option<Item<'a>> {
        Some(match letter {
            'A' => Item::Fixed(Fixed::LongWeekdayName),
            'B' => Item::Fixed(Fixed::LongMonthName),
            'C' => zero(Numeric::YearDiv100),
            'D' | 'x' => self.sequence(MONTH_DAY_YEAR),
            'F' => self.sequence(YEAR_MONTH_DAY),
            'G' => zero(Numeric::IsoYear),
            'H' => zero(Numeric::Hour),
            'I' => zero(Numeric::Hour12),
            'M' => zero(Numeric::Minute),
            'P' => Item::Fixed(Fixed::LowerAmPm),
            'R' => self.sequence(HOUR_MINUTE),
            'S' => zero(Numeric::Second),
            'T' | 'X' => self.sequence(HOUR_MINUTE_SECOND),
            'U' => zero(Numeric::WeekFromSunday),
            'V' => zero(Numeric::IsoWeek),
            'W' => zero(Numeric::WeekFromMonday),
            'Y' => zero(Numeric::Year),
            'Z' => Item::Fixed(Fixed::ZoneName),
            'a' => Item::Fixed(Fixed::ShortWeekdayName),
            'b' | 'h' => Item::Fixed(Fixed::ShortMonthName),
            'c' => self.sequence(CTIME),
            'd' => zero(Numeric::Day),
            'e' => space(Numeric::Day),
            'f' => zero(Numeric::Nanosecond),
            'g' => zero(Numeric::IsoYearMod100),
            'j' => zero(Numeric::Ordinal),
            'k' => space(Numeric::Hour),
            'l' => space(Numeric::Hour12),
            'm' => zero(Numeric::Month),
            'n' => Item::Space("\n"),
            'p' => Item::Fixed(Fixed::UpperAmPm),
            'q' => bare(Numeric::Quarter),
            'r' => self.sequence(HOUR12_MINUTE_SECOND),
            's' => bare(Numeric::EpochSeconds),
            't' => Item::Space("\t"),
            'u' => bare(Numeric::WeekdayFromMonday),
            'v' => self.sequence(DAY_NAME_YEAR),
            'w' => bare(Numeric::DaysFromSunday),
            'y' => zero(Numeric::YearMod100),
            'z' => Item::Fixed(Fixed::Offset),
            '+' => Item::Fixed(Fixed::Rfc3339),
            ':' => self.offset_with_colons(),
            '.' => match self.next_char()? {
                'f' => Item::Fixed(Fixed::Fraction),
                digits => self.fraction(digits, Fixed::FractionDigits)?,
            },
            digits @ ('3' | '6' | '9') => self.fraction(digits, Fixed::FractionDigitsNoDot)?,
            '%' => Item::Literal("%"),
            _ => Item::Error,
        })
    }

    /// The `:z`, `::z` or `:::z` of an offset, without its first colon.
    fn offset_with_colons(&mut self) -> Item<'a> {
        for (rest, offset) in [
            ("::z", Fixed::OffsetTripleColon),
            (":z", Fixed::OffsetDoubleColon),
            ("z", Fixed::OffsetColon),
        ] {
            if let Some(remainder) = self.remainder.strip_prefix(rest) {
                self.remainder = remainder;
                return Item::Fixed(offset);
            }
        }
        Item::Error
    }

    /// The `f` after the number of digits of a fraction.
    fn fraction(&mut self, digits: char, fixed: fn(u8) -> Fixed) -> Option<Item<'a>> {
        let digits = match digits {
            '3' => 3,
            '6' => 6,
            '9' => 9,
            _ => return Some(Item::Error),
        };
        Some(match self.next_char()? {
            'f' => Item::Fixed(fixed(digits)),
            _ => Item::Error,
        })
    }
}

impl<'a> Iterator for Items<'a> {
    type Item = Item<'a>;

    fn next(&mut self) -> Option<Item<'a>> {
        if let Some((item, queue)) = self.queue.split_first() {
            self.queue = queue;
            return Some(*item);
        }
        let first = self.remainder.chars().next()?;
        Some(if first == '%' {
            self.remainder = &self.remainder[1..];
            self.specifier().unwrap_or(Item::Error)
        } else if first.is_whitespace() {
            Item::Space(self.take_until(|c| !c.is_whitespace()))
        } else {
            Item::Literal(self.take_until(|c| c.is_whitespace() || c == '%'))
        })
    }
}

/// Whether every specifier of `format` is known.
pub fn is_valid(format: &str) -> bool {
    !Items::new(format).any(|item| item == Item::Error)
}

/// What `%Z` prints.
#[derive(Clone, Copy, Debug)]
enum ZoneName {
    Utc,
    Offset,
}

/// A value and the format string that prints it.
///
/// [`fmt::Display`] fails for an unknown specifier, and for one that the value has no field
/// for, such as `%H` for a [`Date`]. `to_string` panics on that failure, `write!` returns it.
#[derive(Clone, Copy, Debug)]
pub struct Formatted<'a> {
    format: &'a str,
    date: Option<Date>,
    time: Option<Time>,
    offset: Option<(Offset, ZoneName)>,
}

impl Date {
    /// Print this date in the `strftime` format `format`.
    pub fn format(self, format: &str) -> Formatted<'_> {
        Formatted {
            format,
            date: Some(self),
            time: None,
            offset: None,
        }
    }
}

impl Time {
    /// Print this time in the `strftime` format `format`.
    pub fn format(self, format: &str) -> Formatted<'_> {
        Formatted {
            format,
            date: None,
            time: Some(self),
            offset: None,
        }
    }
}

impl DateTime {
    /// Print this date and time in the `strftime` format `format`. It has no time zone, so
    /// the specifiers of a zone fail.
    pub fn format(self, format: &str) -> Formatted<'_> {
        Formatted {
            format,
            date: Some(self.date()),
            time: Some(self.time()),
            offset: None,
        }
    }

    /// Print this date and time in the `strftime` format `format`, as a time in UTC.
    pub fn format_utc(self, format: &str) -> Formatted<'_> {
        let utc = Offset::from_seconds(0).expect("zero is less than a day");
        Formatted {
            offset: Some((utc, ZoneName::Utc)),
            ..self.format(format)
        }
    }
}

impl OffsetDateTime {
    /// Print the local date and time in the `strftime` format `format`.
    pub fn format(self, format: &str) -> Formatted<'_> {
        Formatted {
            offset: Some((self.offset(), ZoneName::Offset)),
            ..self.local().format(format)
        }
    }
}

const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

fn month_name(date: Date) -> &'static str {
    MONTHS[date.month() as usize - 1]
}

fn weekday_name(date: Date) -> &'static str {
    match date.weekday() {
        Weekday::Monday => "Monday",
        Weekday::Tuesday => "Tuesday",
        Weekday::Wednesday => "Wednesday",
        Weekday::Thursday => "Thursday",
        Weekday::Friday => "Friday",
        Weekday::Saturday => "Saturday",
        Weekday::Sunday => "Sunday",
    }
}

fn write_padded(out: &mut String, value: i64, width: usize, pad: Pad) -> fmt::Result {
    match pad {
        Pad::Zero if width == 2 && (0..=99).contains(&value) => {
            write_digits::<2>(out, value as u32)
        }
        Pad::Zero if width == 4 && (0..=9999).contains(&value) => {
            write_digits::<4>(out, value as u32)
        }
        Pad::None => write!(out, "{value}"),
        Pad::Zero => write!(out, "{value:0width$}"),
        Pad::Space => write!(out, "{value:width$}"),
    }
}

/// A year outside 0 to 9999 gets a sign.
fn write_year(out: &mut String, year: i32, pad: Pad) -> fmt::Result {
    if (0..=9999).contains(&year) {
        return write_padded(out, i64::from(year), 4, pad);
    }
    match pad {
        Pad::None => write!(out, "{year:+}"),
        Pad::Zero => write!(out, "{year:+05}"),
        Pad::Space => write!(out, "{year:+5}"),
    }
}

/// Write an offset, rounded to the minute, as `+HH:MM` or `+HHMM`.
pub(crate) fn write_offset_minutes(
    out: &mut (impl Write + ?Sized),
    offset: Offset,
    has_colon: bool,
) -> fmt::Result {
    let sign = if offset.seconds() < 0 { '-' } else { '+' };
    let minutes = (offset.seconds().abs() + 30) / 60;
    let colon = if has_colon { ":" } else { "" };
    out.write_char(sign)?;
    write_digits::<2>(out, (minutes / 60) as u32)?;
    out.write_str(colon)?;
    write_digits::<2>(out, (minutes % 60) as u32)
}

impl Formatted<'_> {
    fn write_item(&self, out: &mut String, item: Item) -> fmt::Result {
        match item {
            Item::Literal(text) | Item::Space(text) => out.write_str(text),
            Item::Numeric(numeric, pad) => self.write_numeric(out, numeric, pad),
            Item::Fixed(fixed) => self.write_fixed(out, fixed),
            Item::Error => Err(fmt::Error),
        }
    }

    fn write_numeric(&self, out: &mut String, numeric: Numeric, pad: Pad) -> fmt::Result {
        let date = self.date.ok_or(fmt::Error);
        let time = self.time.ok_or(fmt::Error);
        let (value, width) = match numeric {
            Numeric::Year => return write_year(out, date?.year(), pad),
            Numeric::IsoYear => return write_year(out, date?.iso_week().year, pad),
            Numeric::YearDiv100 => (i64::from(date?.year().div_euclid(100)), 2),
            Numeric::YearMod100 => (i64::from(date?.year().rem_euclid(100)), 2),
            Numeric::IsoYearMod100 => (i64::from(date?.iso_week().year.rem_euclid(100)), 2),
            Numeric::Quarter => (i64::from(date?.quarter()), 1),
            Numeric::Month => (i64::from(date?.month()), 2),
            Numeric::Day => (i64::from(date?.day()), 2),
            Numeric::WeekFromSunday => (i64::from(date?.week_of_year(Weekday::Sunday)), 2),
            Numeric::WeekFromMonday => (i64::from(date?.week_of_year(Weekday::Monday)), 2),
            Numeric::IsoWeek => (i64::from(date?.iso_week().week), 2),
            Numeric::DaysFromSunday => (i64::from(date?.weekday().to_sunday_zero_offset()), 1),
            Numeric::WeekdayFromMonday => (i64::from(date?.weekday().to_monday_one_offset()), 1),
            Numeric::Ordinal => (i64::from(date?.ordinal()), 3),
            Numeric::Hour => (i64::from(time?.hour()), 2),
            Numeric::Hour12 => (i64::from(time?.hour12()), 2),
            Numeric::Minute => (i64::from(time?.minute()), 2),
            Numeric::Second => {
                let time = time?;
                (
                    i64::from(time.second()) + i64::from(time.is_leap_second()),
                    2,
                )
            }
            Numeric::Nanosecond => (i64::from(time?.nanosecond() % 1_000_000_000), 9),
            Numeric::EpochSeconds => {
                let offset_seconds = self.offset.map_or(0, |(offset, _)| offset.seconds());
                let local_seconds = date?.at(time?).epoch_seconds();
                (local_seconds - i64::from(offset_seconds), 9)
            }
        };
        write_padded(out, value, width, pad)
    }

    fn write_fixed(&self, out: &mut String, fixed: Fixed) -> fmt::Result {
        let date = self.date.ok_or(fmt::Error);
        let time = self.time.ok_or(fmt::Error);
        let offset = self.offset.ok_or(fmt::Error);
        match fixed {
            Fixed::ShortMonthName => out.write_str(&month_name(date?)[..3]),
            Fixed::LongMonthName => out.write_str(month_name(date?)),
            Fixed::ShortWeekdayName => out.write_str(&weekday_name(date?)[..3]),
            Fixed::LongWeekdayName => out.write_str(weekday_name(date?)),
            Fixed::LowerAmPm => out.write_str(if time?.is_pm() { "pm" } else { "am" }),
            Fixed::UpperAmPm => out.write_str(if time?.is_pm() { "PM" } else { "AM" }),
            Fixed::Fraction => write_fraction(out, time?.nanosecond() % 1_000_000_000),
            Fixed::FractionDigits(digits) => {
                out.push('.');
                write_fraction_digits(out, time?, digits)
            }
            Fixed::FractionDigitsNoDot(digits) => write_fraction_digits(out, time?, digits),
            Fixed::ZoneName => match offset? {
                (_, ZoneName::Utc) => out.write_str("UTC"),
                (offset, ZoneName::Offset) => write!(out, "{offset}"),
            },
            Fixed::Offset => write_offset_minutes(out, offset?.0, false),
            Fixed::OffsetColon => write_offset_minutes(out, offset?.0, true),
            Fixed::OffsetDoubleColon | Fixed::OffsetTripleColon => {
                let seconds = offset?.0.seconds();
                let sign = if seconds < 0 { '-' } else { '+' };
                let seconds = seconds.abs();
                write!(out, "{sign}{:02}", seconds / 3600)?;
                if fixed == Fixed::OffsetTripleColon {
                    return Ok(());
                }
                write!(out, ":{:02}:{:02}", seconds / 60 % 60, seconds % 60)
            }
            Fixed::OffsetPermissive => Err(fmt::Error),
            Fixed::Rfc3339 => {
                write!(out, "{:?}", date?.at(time?))?;
                write_offset_minutes(out, offset?.0, true)
            }
        }
    }
}

fn write_fraction_digits(out: &mut String, time: Time, digits: u8) -> fmt::Result {
    let nanosecond = time.nanosecond() % 1_000_000_000;
    match digits {
        3 => write_digits::<3>(out, nanosecond / 1_000_000),
        6 => write_digits::<6>(out, nanosecond / 1_000),
        _ => write_digits::<9>(out, nanosecond),
    }
}

impl fmt::Display for Formatted<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut text = String::new();
        for item in Items::new(self.format) {
            self.write_item(&mut text, item)?;
        }
        f.pad(&text)
    }
}
