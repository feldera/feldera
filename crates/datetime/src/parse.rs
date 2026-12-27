//! Reads dates and times in the format language of [`crate::format`]. Adapted from chrono
//! 0.4, as that module is.

use jiff::civil::Weekday;
use thiserror::Error;

use crate::civil::{Date, DateTime, Offset, OffsetDateTime, Time};
use crate::format::{Fixed, Item, Items, Numeric, Pad};

/// Why a text is not a value in a format.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum ParseErrorKind {
    /// A field is outside its range, such as the month 13 or February 30.
    #[error("input is out of range")]
    OutOfRange,
    /// Two fields contradict each other, such as a date and its weekday.
    #[error("no possible date and time matching input")]
    Impossible,
    /// The format has too few fields for the value.
    #[error("input is not enough for unique date and time")]
    NotEnough,
    #[error("input contains invalid characters")]
    Invalid,
    #[error("premature end of input")]
    TooShort,
    #[error("trailing input")]
    TooLong,
    #[error("bad or unsupported format string")]
    BadFormat,
}

/// The error for a text that is not a value in a format.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
#[error("{0}")]
pub struct ParseError(ParseErrorKind);

impl ParseError {
    pub fn kind(self) -> ParseErrorKind {
        self.0
    }
}

type Result<T> = std::result::Result<T, ParseError>;

const OUT_OF_RANGE: ParseError = ParseError(ParseErrorKind::OutOfRange);
const IMPOSSIBLE: ParseError = ParseError(ParseErrorKind::Impossible);
const NOT_ENOUGH: ParseError = ParseError(ParseErrorKind::NotEnough);
const INVALID: ParseError = ParseError(ParseErrorKind::Invalid);
const TOO_SHORT: ParseError = ParseError(ParseErrorKind::TooShort);
const TOO_LONG: ParseError = ParseError(ParseErrorKind::TooLong);
const BAD_FORMAT: ParseError = ParseError(ParseErrorKind::BadFormat);

impl Date {
    /// Read `text` in the `strftime` format `format`.
    pub fn parse(text: &str, format: &str) -> Result<Self> {
        Fields::parse(text, format)?.date()
    }
}

impl Time {
    /// Read `text` in the `strftime` format `format`.
    pub fn parse(text: &str, format: &str) -> Result<Self> {
        Fields::parse(text, format)?.time()
    }
}

impl DateTime {
    /// Read `text` in the `strftime` format `format`. An offset in the text is checked, and
    /// then ignored.
    pub fn parse(text: &str, format: &str) -> Result<Self> {
        Fields::parse(text, format)?.datetime(0)
    }
}

impl std::str::FromStr for Offset {
    type Err = ParseError;

    /// Read `+HH:MM`, also with other white space or no colon between the hours and the
    /// minutes. Text after the minutes is ignored.
    fn from_str(text: &str) -> Result<Self> {
        let (_, offset) = scan_offset(text, colons_or_space_len, OffsetSyntax::Numeric)?;
        Self::from_seconds(offset).ok_or(OUT_OF_RANGE)
    }
}

impl OffsetDateTime {
    /// Read `text` in the `strftime` format `format`, which must have an offset or `%s`.
    pub fn parse(text: &str, format: &str) -> Result<Self> {
        Fields::parse(text, format)?.offset_datetime()
    }

    /// Read an RFC 3339 date and time. A space can stand for the `T`.
    pub fn parse_rfc3339(text: &str) -> Result<Self> {
        let bytes = text.as_bytes();
        if bytes.len() < 19 {
            return Err(TOO_SHORT);
        }
        let two_digits = |index: usize| match (bytes[index], bytes[index + 1]) {
            (tens @ b'0'..=b'9', ones @ b'0'..=b'9') => {
                Ok(u32::from(tens - b'0') * 10 + u32::from(ones - b'0'))
            }
            _ => Err(INVALID),
        };
        let separator = |index: usize, allowed: &[u8]| {
            allowed.contains(&bytes[index]).then_some(()).ok_or(INVALID)
        };
        let year = two_digits(0)? * 100 + two_digits(2)?;
        separator(4, b"-")?;
        let month = two_digits(5)?;
        separator(7, b"-")?;
        let day = two_digits(8)?;
        let date = Date::new(year as i32, month, day).ok_or(OUT_OF_RANGE)?;
        separator(10, b"tT ")?;
        let hour = two_digits(11)?;
        separator(13, b":")?;
        let minute = two_digits(14)?;
        separator(16, b":")?;
        let (second, leap_nanos) = match two_digits(17)? {
            60 => (59, 1_000_000_000),
            second => (second, 0),
        };
        let (rest, nanosecond) = match text[19..].strip_prefix('.') {
            Some(fraction) => scan_fraction(fraction)?,
            None => (&text[19..], 0),
        };
        let time = Time::new(hour, minute, second, leap_nanos + nanosecond).ok_or(OUT_OF_RANGE)?;
        let colon = |rest: &str| match rest.as_bytes().first() {
            Some(b':') => Ok(1),
            Some(_) => Err(INVALID),
            None => Err(TOO_SHORT),
        };
        let (rest, offset_seconds) = scan_offset(rest, colon, OffsetSyntax::Zulu)?;
        if !rest.is_empty() {
            return Err(TOO_LONG);
        }
        let offset = Offset::from_seconds(offset_seconds).ok_or(OUT_OF_RANGE)?;
        Self::from_local(date.at(time), offset).ok_or(OUT_OF_RANGE)
    }

    /// Read a date, a time and an offset in a relaxed form of RFC 3339: white space can stand
    /// between the parts, and the offset can be `UTC`.
    pub fn parse_relaxed(text: &str) -> Result<Self> {
        let mut fields = Fields::default();
        let rest = fields.scan_relaxed_rfc3339(text)?;
        if !rest.trim_start().is_empty() {
            return Err(TOO_LONG);
        }
        fields.offset_datetime()
    }
}

/// Read a number of `min_digits` to `max_digits` digits at the start of `text`.
fn scan_number(text: &str, min_digits: usize, max_digits: usize) -> Result<(&str, i64)> {
    let bytes = text.as_bytes();
    if bytes.len() < min_digits {
        return Err(TOO_SHORT);
    }
    let mut number = Some(0i64);
    let mut digits = 0;
    for byte in bytes.iter().take(max_digits) {
        if !byte.is_ascii_digit() {
            break;
        }
        number =
            number.and_then(|number| number.checked_mul(10)?.checked_add(i64::from(byte - b'0')));
        digits += 1;
    }
    if digits < min_digits {
        return Err(INVALID);
    }
    Ok((&text[digits..], number.ok_or(OUT_OF_RANGE)?))
}

/// Read the digits of a fraction of a second as nanoseconds. The digits after the ninth are
/// dropped.
fn scan_fraction(text: &str) -> Result<(&str, u32)> {
    let (rest, number) = scan_number(text, 1, 9)?;
    let digits = (text.len() - rest.len()) as u32;
    let rest = rest.trim_start_matches(|c: char| c.is_ascii_digit());
    Ok((rest, number as u32 * 10u32.pow(9 - digits)))
}

/// Read a fraction of exactly `digits` digits as nanoseconds.
fn scan_fraction_digits(text: &str, digits: u8) -> Result<(&str, i64)> {
    let (rest, number) = scan_number(text, usize::from(digits), usize::from(digits))?;
    Ok((rest, number * 10i64.pow(9 - u32::from(digits))))
}

/// Read one of `names` by its first three letters, in any case, and with `is_long` also the
/// other letters if they are there. Returns the index of the name.
fn scan_name<'a>(text: &'a str, names: &[&str], is_long: bool) -> Result<(&'a str, usize)> {
    if text.len() < 3 {
        return Err(TOO_SHORT);
    }
    let bytes = text.as_bytes();
    let index = names
        .iter()
        .position(|name| bytes[..3].eq_ignore_ascii_case(&name.as_bytes()[..3]))
        .ok_or(INVALID)?;
    let suffix = &names[index].as_bytes()[3..];
    let has_suffix = is_long
        && bytes.len() >= 3 + suffix.len()
        && bytes[3..3 + suffix.len()].eq_ignore_ascii_case(suffix);
    Ok((
        &text[if has_suffix { 3 + suffix.len() } else { 3 }..],
        index,
    ))
}

const MONTHS: [&str; 12] = [
    "january",
    "february",
    "march",
    "april",
    "may",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
];
const WEEKDAYS: [&str; 7] = [
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
];

fn scan_month(text: &str, is_long: bool) -> Result<(&str, i64)> {
    let (rest, index) = scan_name(text, &MONTHS, is_long)?;
    Ok((rest, index as i64 + 1))
}

fn scan_weekday(text: &str, is_long: bool) -> Result<(&str, Weekday)> {
    let (rest, index) = scan_name(text, &WEEKDAYS, is_long)?;
    Ok((rest, weekday_from_monday(index as i64 + 1)?))
}

/// The weekday with the number `number`, where Monday is 1.
fn weekday_from_monday(number: i64) -> Result<Weekday> {
    let number = i8::try_from(number).map_err(|_| OUT_OF_RANGE)?;
    Weekday::from_monday_one_offset(number).map_err(|_| OUT_OF_RANGE)
}

/// Which offsets [`scan_offset`] accepts besides `+HH:MM`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum OffsetSyntax {
    Numeric,
    /// Also `Z`.
    Zulu,
    /// Also `Z`, and the minutes can be missing.
    Permissive,
}

/// Read an offset from UTC in seconds. `separator_len` returns the length of what separates
/// the hours from the minutes at the start of its argument.
fn scan_offset(
    text: &str,
    separator_len: impl Fn(&str) -> Result<usize>,
    syntax: OffsetSyntax,
) -> Result<(&str, i32)> {
    if syntax != OffsetSyntax::Numeric
        && let Some(rest) = text.strip_prefix(['Z', 'z'])
    {
        return Ok((rest, 0));
    }
    let sign = text.chars().next().ok_or(TOO_SHORT)?;
    let is_negative = match sign {
        '+' => false,
        // ISO 8601 also has the minus sign U+2212.
        '-' | '\u{2212}' => true,
        _ => return Err(INVALID),
    };
    let text = &text[sign.len_utf8()..];
    let two_digits = |text: &str| match text.as_bytes() {
        [tens @ b'0'..=b'9', ones @ b'0'..=b'9', ..] => {
            Ok(i32::from(tens - b'0') * 10 + i32::from(ones - b'0'))
        }
        [_, _, ..] => Err(INVALID),
        _ => Err(TOO_SHORT),
    };
    let hours = two_digits(text)?;
    let text = &text[2..];
    let text = &text[separator_len(text)?..];
    let (rest, minutes) = match two_digits(text) {
        Ok(minutes) if minutes >= 60 => return Err(OUT_OF_RANGE),
        Ok(minutes) => (&text[2..], minutes),
        Err(TOO_SHORT) if syntax == OffsetSyntax::Permissive && text.is_empty() => (text, 0),
        Err(error) => return Err(error),
    };
    let seconds = hours * 3600 + minutes * 60;
    Ok((rest, if is_negative { -seconds } else { seconds }))
}

/// The length of the colons and the white space at the start of `text`.
fn colons_or_space_len(text: &str) -> Result<usize> {
    Ok(text.len()
        - text
            .trim_start_matches(|c: char| c == ':' || c.is_whitespace())
            .len())
}

/// The fields that a text gave.
#[derive(Clone, Debug, Default)]
struct Fields {
    year: Option<i64>,
    year_div_100: Option<i64>,
    year_mod_100: Option<i64>,
    iso_year: Option<i64>,
    iso_year_mod_100: Option<i64>,
    quarter: Option<i64>,
    month: Option<i64>,
    week_from_sunday: Option<i64>,
    week_from_monday: Option<i64>,
    iso_week: Option<i64>,
    weekday: Option<Weekday>,
    ordinal: Option<i64>,
    day: Option<i64>,
    is_pm: Option<bool>,
    /// The hour on a 12-hour clock, 0 to 11.
    hour_mod_12: Option<i64>,
    minute: Option<i64>,
    second: Option<i64>,
    nanosecond: Option<i64>,
    epoch_seconds: Option<i64>,
    offset_seconds: Option<i32>,
}

/// Set a field, which must not already have another value.
fn set<T: PartialEq>(field: &mut Option<T>, value: T) -> Result<()> {
    if field.as_ref().is_some_and(|present| *present != value) {
        return Err(IMPOSSIBLE);
    }
    *field = Some(value);
    Ok(())
}

/// Set a field to a number, which must be in `range`.
fn set_in(field: &mut Option<i64>, value: i64, range: std::ops::RangeInclusive<i64>) -> Result<()> {
    if !range.contains(&value) {
        return Err(OUT_OF_RANGE);
    }
    set(field, value)
}

const YEARS: std::ops::RangeInclusive<i64> = i32::MIN as i64..=i32::MAX as i64;

/// The year of a text that gave the full `year`, its first digits `div_100`, its last two
/// digits `mod_100`, or some of them. Two digits alone are a year from 1970 to 2069.
fn resolve_year(
    year: Option<i64>,
    div_100: Option<i64>,
    mod_100: Option<i64>,
) -> Result<Option<i64>> {
    match (year, div_100, mod_100) {
        (year, None, None) => Ok(year),
        (Some(year), div_100, mod_100) => {
            let is_consistent = year >= 0
                && div_100.is_none_or(|div_100| div_100 == year / 100)
                && mod_100.is_none_or(|mod_100| mod_100 == year % 100);
            is_consistent.then_some(Some(year)).ok_or(IMPOSSIBLE)
        }
        (None, Some(div_100), Some(mod_100)) => Ok(Some(div_100 * 100 + mod_100)),
        (None, None, Some(mod_100)) => Ok(Some(mod_100 + if mod_100 < 70 { 2000 } else { 1900 })),
        (None, Some(_), None) => Err(NOT_ENOUGH),
    }
}

/// Whether the fields of a year agree with `year`.
fn is_year(year: i32, full: Option<i64>, div_100: Option<i64>, mod_100: Option<i64>) -> bool {
    let year = i64::from(year);
    full.is_none_or(|full| full == year)
        && div_100.is_none_or(|div_100| year >= 0 && div_100 == year / 100)
        && mod_100.is_none_or(|mod_100| year >= 0 && mod_100 == year % 100)
}

/// The `weekday` in week `week` of `year`, where week 1 starts on the first `first_weekday`.
fn date_in_week(year: i32, week: i64, weekday: Weekday, first_weekday: Weekday) -> Result<Date> {
    let january_1 = Date::from_ordinal(year, 1).ok_or(OUT_OF_RANGE)?;
    let week_1_ordinal = 1 + i64::from(first_weekday.since(january_1.weekday()));
    let ordinal = week_1_ordinal + (week - 1) * 7 + i64::from(weekday.since(first_weekday));
    u32::try_from(ordinal)
        .ok()
        .and_then(|ordinal| Date::from_ordinal(year, ordinal))
        .ok_or(IMPOSSIBLE)
}

impl Fields {
    fn parse(text: &str, format: &str) -> Result<Self> {
        let mut fields = Self::default();
        let rest = fields.scan_items(text, Items::new(format))?;
        if !rest.is_empty() {
            return Err(TOO_LONG);
        }
        Ok(fields)
    }

    /// Read the `items` from the start of `text` and return the rest.
    fn scan_items<'t, 'f>(
        &mut self,
        mut text: &'t str,
        items: impl Iterator<Item = Item<'f>>,
    ) -> Result<&'t str> {
        for item in items {
            text = match item {
                Item::Literal(literal) if text.len() < literal.len() => return Err(TOO_SHORT),
                Item::Literal(literal) => text.strip_prefix(literal).ok_or(INVALID)?,
                Item::Space(_) => text.trim_start(),
                Item::Numeric(numeric, _) => self.scan_numeric(text.trim_start(), numeric)?,
                Item::Fixed(fixed) => self.scan_fixed(text, fixed)?,
                Item::Error => return Err(BAD_FORMAT),
            };
        }
        Ok(text)
    }

    fn scan_numeric<'t>(&mut self, text: &'t str, numeric: Numeric) -> Result<&'t str> {
        let (rest, value) = match numeric {
            // A year with a sign can have any number of digits.
            Numeric::Year | Numeric::IsoYear if text.starts_with('-') => {
                let (rest, value) = scan_number(&text[1..], 1, usize::MAX)?;
                (rest, -value)
            }
            Numeric::Year | Numeric::IsoYear if text.starts_with('+') => {
                scan_number(&text[1..], 1, usize::MAX)?
            }
            Numeric::Year | Numeric::IsoYear => scan_number(text, 1, 4)?,
            Numeric::Quarter | Numeric::DaysFromSunday | Numeric::WeekdayFromMonday => {
                scan_number(text, 1, 1)?
            }
            Numeric::Ordinal => scan_number(text, 1, 3)?,
            Numeric::Nanosecond => scan_number(text, 1, 9)?,
            Numeric::EpochSeconds => scan_number(text, 1, usize::MAX)?,
            _ => scan_number(text, 1, 2)?,
        };
        self.set_numeric(numeric, value)?;
        Ok(rest)
    }

    fn set_numeric(&mut self, numeric: Numeric, value: i64) -> Result<()> {
        match numeric {
            Numeric::Year => set_in(&mut self.year, value, YEARS),
            Numeric::YearDiv100 => set_in(&mut self.year_div_100, value, 0..=99),
            Numeric::YearMod100 => set_in(&mut self.year_mod_100, value, 0..=99),
            Numeric::IsoYear => set_in(&mut self.iso_year, value, YEARS),
            Numeric::IsoYearMod100 => set_in(&mut self.iso_year_mod_100, value, 0..=99),
            Numeric::Quarter => set_in(&mut self.quarter, value, 1..=4),
            Numeric::Month => set_in(&mut self.month, value, 1..=12),
            Numeric::Day => set_in(&mut self.day, value, 1..=31),
            Numeric::WeekFromSunday => set_in(&mut self.week_from_sunday, value, 0..=53),
            Numeric::WeekFromMonday => set_in(&mut self.week_from_monday, value, 0..=53),
            Numeric::IsoWeek => set_in(&mut self.iso_week, value, 1..=53),
            Numeric::DaysFromSunday if value == 0 => set(&mut self.weekday, Weekday::Sunday),
            Numeric::DaysFromSunday if value == 7 => Err(OUT_OF_RANGE),
            Numeric::DaysFromSunday | Numeric::WeekdayFromMonday => {
                set(&mut self.weekday, weekday_from_monday(value)?)
            }
            Numeric::Ordinal => set_in(&mut self.ordinal, value, 1..=366),
            Numeric::Hour if (0..24).contains(&value) => {
                set(&mut self.is_pm, value >= 12)?;
                set(&mut self.hour_mod_12, value % 12)
            }
            Numeric::Hour12 if (1..=12).contains(&value) => set(&mut self.hour_mod_12, value % 12),
            Numeric::Hour | Numeric::Hour12 => Err(OUT_OF_RANGE),
            Numeric::Minute => set_in(&mut self.minute, value, 0..=59),
            Numeric::Second => set_in(&mut self.second, value, 0..=60),
            Numeric::Nanosecond => set_in(&mut self.nanosecond, value, 0..=999_999_999),
            Numeric::EpochSeconds => set(&mut self.epoch_seconds, value),
        }
    }

    fn scan_fixed<'t>(&mut self, text: &'t str, fixed: Fixed) -> Result<&'t str> {
        match fixed {
            Fixed::ShortMonthName | Fixed::LongMonthName => {
                let (rest, month) = scan_month(text, fixed == Fixed::LongMonthName)?;
                set(&mut self.month, month)?;
                Ok(rest)
            }
            Fixed::ShortWeekdayName | Fixed::LongWeekdayName => {
                let (rest, weekday) = scan_weekday(text, fixed == Fixed::LongWeekdayName)?;
                set(&mut self.weekday, weekday)?;
                Ok(rest)
            }
            Fixed::LowerAmPm | Fixed::UpperAmPm => {
                let is_pm = match text.as_bytes() {
                    [b'a' | b'A', b'm' | b'M', ..] => false,
                    [b'p' | b'P', b'm' | b'M', ..] => true,
                    [_, _, ..] => return Err(INVALID),
                    _ => return Err(TOO_SHORT),
                };
                set(&mut self.is_pm, is_pm)?;
                Ok(&text[2..])
            }
            Fixed::Fraction | Fixed::FractionDigits(_) => {
                let Some(fraction) = text.strip_prefix('.') else {
                    return Ok(text);
                };
                let (rest, nanosecond) = match fixed {
                    Fixed::FractionDigits(digits) => scan_fraction_digits(fraction, digits)?,
                    _ => scan_fraction(fraction).map(|(rest, nanos)| (rest, nanos.into()))?,
                };
                set(&mut self.nanosecond, nanosecond)?;
                Ok(rest)
            }
            Fixed::FractionDigitsNoDot(digits) => {
                let (rest, nanosecond) = scan_fraction_digits(text, digits)?;
                set(&mut self.nanosecond, nanosecond)?;
                Ok(rest)
            }
            // The name of a zone does not say its offset, so it is not checked.
            Fixed::ZoneName => Ok(text.trim_start_matches(|c: char| !c.is_whitespace())),
            Fixed::Offset
            | Fixed::OffsetColon
            | Fixed::OffsetDoubleColon
            | Fixed::OffsetTripleColon => self.scan_offset(text, OffsetSyntax::Numeric),
            Fixed::OffsetPermissive => self.scan_offset(text, OffsetSyntax::Permissive),
            Fixed::Rfc3339 => self.scan_relaxed_rfc3339(text),
        }
    }

    fn scan_offset<'t>(&mut self, text: &'t str, syntax: OffsetSyntax) -> Result<&'t str> {
        let (rest, seconds) = scan_offset(text.trim_start(), colons_or_space_len, syntax)?;
        set(&mut self.offset_seconds, seconds)?;
        Ok(rest)
    }

    fn scan_relaxed_rfc3339<'t>(&mut self, text: &'t str) -> Result<&'t str> {
        const DATE_ITEMS: [Item<'static>; 7] = [
            Item::Numeric(Numeric::Year, Pad::Zero),
            Item::Space(""),
            Item::Literal("-"),
            Item::Numeric(Numeric::Month, Pad::Zero),
            Item::Space(""),
            Item::Literal("-"),
            Item::Numeric(Numeric::Day, Pad::Zero),
        ];
        const TIME_ITEMS: [Item<'static>; 9] = [
            Item::Numeric(Numeric::Hour, Pad::Zero),
            Item::Space(""),
            Item::Literal(":"),
            Item::Numeric(Numeric::Minute, Pad::Zero),
            Item::Space(""),
            Item::Literal(":"),
            Item::Numeric(Numeric::Second, Pad::Zero),
            Item::Fixed(Fixed::Fraction),
            Item::Space(""),
        ];
        let text = self.scan_items(text, DATE_ITEMS.into_iter())?;
        let text = match text.as_bytes().first() {
            Some(b't' | b'T' | b' ') => &text[1..],
            Some(_) => return Err(INVALID),
            None => return Err(TOO_SHORT),
        };
        let text = self.scan_items(text, TIME_ITEMS.into_iter())?;
        if text.len() >= 3 && text.as_bytes()[..3].eq_ignore_ascii_case(b"utc") {
            set(&mut self.offset_seconds, 0)?;
            return Ok(&text[3..]);
        }
        self.scan_offset(text, OffsetSyntax::Zulu)
    }

    /// The date of the fields. The first of these groups that is there gives the date, and
    /// every other field must agree with it: year, month and day; year and day of the year;
    /// year, week and weekday; ISO year, ISO week and weekday.
    fn date(&self) -> Result<Date> {
        let year = resolve_year(self.year, self.year_div_100, self.year_mod_100)?;
        let iso_year = resolve_year(self.iso_year, None, self.iso_year_mod_100)?;
        let in_range = |year: i64| i32::try_from(year).map_err(|_| OUT_OF_RANGE);

        let date = if let (Some(year), Some(month), Some(day)) = (year, self.month, self.day) {
            Date::new(in_range(year)?, month as u32, day as u32).ok_or(OUT_OF_RANGE)?
        } else if let (Some(year), Some(ordinal)) = (year, self.ordinal) {
            Date::from_ordinal(in_range(year)?, ordinal as u32).ok_or(OUT_OF_RANGE)?
        } else if let (Some(year), Some(week), Some(weekday)) =
            (year, self.week_from_sunday, self.weekday)
        {
            date_in_week(in_range(year)?, week, weekday, Weekday::Sunday)?
        } else if let (Some(year), Some(week), Some(weekday)) =
            (year, self.week_from_monday, self.weekday)
        {
            date_in_week(in_range(year)?, week, weekday, Weekday::Monday)?
        } else if let (Some(year), Some(week), Some(weekday)) =
            (iso_year, self.iso_week, self.weekday)
        {
            Date::from_iso_week(in_range(year)?, week as u32, weekday).ok_or(OUT_OF_RANGE)?
        } else {
            return Err(NOT_ENOUGH);
        };
        if self.agrees_with(date) {
            Ok(date)
        } else {
            Err(IMPOSSIBLE)
        }
    }

    /// Whether every field that the text gave is the one of `date`.
    fn agrees_with(&self, date: Date) -> bool {
        // Computes the value of a field only if the text gave the field.
        fn is(field: Option<i64>, value: impl FnOnce() -> u32) -> bool {
            field.is_none_or(|field| field == i64::from(value()))
        }
        let has_iso_year = self.iso_year.is_some() || self.iso_year_mod_100.is_some();
        is_year(date.year(), self.year, self.year_div_100, self.year_mod_100)
            && is(self.month, || date.month())
            && is(self.day, || date.day())
            && is(self.quarter, || date.quarter())
            && is(self.ordinal, || date.ordinal())
            && is(self.week_from_sunday, || date.week_of_year(Weekday::Sunday))
            && is(self.week_from_monday, || date.week_of_year(Weekday::Monday))
            && is(self.iso_week, || date.iso_week().week)
            && (!has_iso_year
                || is_year(
                    date.iso_week().year,
                    self.iso_year,
                    None,
                    self.iso_year_mod_100,
                ))
            && self.weekday.is_none_or(|weekday| weekday == date.weekday())
    }

    fn time(&self) -> Result<Time> {
        let is_pm = self.is_pm.ok_or(NOT_ENOUGH)?;
        let hour = self.hour_mod_12.ok_or(NOT_ENOUGH)? + if is_pm { 12 } else { 0 };
        let minute = self.minute.ok_or(NOT_ENOUGH)?;
        if self.nanosecond.is_some() && self.second.is_none() {
            return Err(NOT_ENOUGH);
        }
        let (second, leap_nanos) = match self.second.unwrap_or(0) {
            60 => (59, 1_000_000_000),
            second => (second, 0),
        };
        let nanosecond = leap_nanos + self.nanosecond.unwrap_or(0);
        Time::new(hour as u32, minute as u32, second as u32, nanosecond as u32).ok_or(OUT_OF_RANGE)
    }

    /// The local date and time of the fields, `offset_seconds` seconds east of UTC. `%s` can
    /// give the fields that are missing.
    fn datetime(&self, offset_seconds: i32) -> Result<DateTime> {
        let (date, time) = (self.date(), self.time());
        if let (Ok(date), Ok(time)) = (date, time) {
            let datetime = date.at(time);
            let epoch_seconds = datetime.epoch_seconds() - i64::from(offset_seconds);
            let is_consistent = self.epoch_seconds.is_none_or(|given| {
                given == epoch_seconds || (time.is_leap_second() && given == epoch_seconds + 1)
            });
            return is_consistent.then_some(datetime).ok_or(IMPOSSIBLE);
        }
        let Some(epoch_seconds) = self.epoch_seconds else {
            return Err(date.err().or(time.err()).unwrap_or(NOT_ENOUGH));
        };
        for error in [OUT_OF_RANGE, IMPOSSIBLE] {
            if date == Err(error) || time == Err(error) {
                return Err(error);
            }
        }
        self.with_epoch_seconds(epoch_seconds, offset_seconds)
    }

    /// The local date and time of `epoch_seconds`, with which every field must agree.
    fn with_epoch_seconds(&self, epoch_seconds: i64, offset_seconds: i32) -> Result<DateTime> {
        let local_seconds = epoch_seconds
            .checked_add(i64::from(offset_seconds))
            .ok_or(OUT_OF_RANGE)?;
        let mut local = DateTime::from_epoch_seconds(local_seconds, 0).ok_or(OUT_OF_RANGE)?;
        if self.second == Some(60) {
            // The leap second has the number of the second before it or after it.
            match local.time().second() {
                59 => {}
                0 => local = local.checked_add_seconds(-1).ok_or(OUT_OF_RANGE)?,
                _ => return Err(IMPOSSIBLE),
            }
        }
        let mut fields = self.clone();
        if self.second != Some(60) {
            set(&mut fields.second, local.time().second().into())?;
        }
        set(&mut fields.year, local.date().year().into())?;
        set(&mut fields.ordinal, local.date().ordinal().into())?;
        fields.set_numeric(Numeric::Hour, local.time().hour().into())?;
        set(&mut fields.minute, local.time().minute().into())?;
        Ok(fields.date()?.at(fields.time()?))
    }

    fn offset_datetime(&self) -> Result<OffsetDateTime> {
        let offset_seconds = match (self.offset_seconds, self.epoch_seconds) {
            (Some(offset_seconds), _) => offset_seconds,
            (None, Some(_)) => 0,
            (None, None) => return Err(NOT_ENOUGH),
        };
        let local = self.datetime(offset_seconds)?;
        let offset = Offset::from_seconds(offset_seconds).ok_or(OUT_OF_RANGE)?;
        OffsetDateTime::from_local(local, offset).ok_or(IMPOSSIBLE)
    }
}
