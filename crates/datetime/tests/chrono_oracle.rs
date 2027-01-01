//! Compares the calendar, the format language and the RFC 3339 texts with chrono, whose
//! behavior SQL programs and clients rely on.
//!
//! Each run draws new cases. For a long run, set their number per test:
//! `PROPTEST_CASES=1000000 cargo test --release -p feldera-datetime --test chrono_oracle`
#![deny(clippy::disallowed_methods)]

use std::fmt::Write;

use chrono::{Datelike, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Timelike, Utc};
use feldera_datetime::rfc3339::Fraction;
use feldera_datetime::{Date, DateTime, Offset, OffsetDateTime, Time};
use proptest::prelude::*;
use proptest::sample::{Index, select};
use proptest::test_runner::FileFailurePersistence;

const SPECIFIERS: &[&str] = &[
    "%Y", "%C", "%y", "%q", "%m", "%b", "%B", "%h", "%d", "%e", "%a", "%A", "%w", "%u", "%U", "%W",
    "%G", "%g", "%V", "%j", "%D", "%x", "%F", "%v", "%H", "%k", "%I", "%l", "%P", "%p", "%M", "%S",
    "%f", "%.f", "%.3f", "%.6f", "%.9f", "%3f", "%6f", "%9f", "%R", "%T", "%X", "%r", "%Z", "%z",
    "%:z", "%::z", "%:::z", "%#z", "%c", "%+", "%s", "%t", "%n", "%%",
];

/// Format strings that are not specifiers, and others with a padding.
const ODD_FORMATS: &[&str] = &[
    "%",
    "%-",
    "%_",
    "%0",
    "%.",
    "%:",
    "%::",
    "%:::",
    "%#",
    "%3",
    "%.3",
    "%E",
    "%i",
    "%L",
    "%N",
    "%Q",
    "%J",
    "%1f",
    "%.1f",
    "%10Y",
    "%^a",
    "%#a",
    "%:y",
    "%.3x",
    "%3x",
    "%-%",
    "%-D",
    "%_T",
    "%0B",
    "%-.f",
    "%-:z",
    "é%Yé",
    " %Y ",
    "\u{a0}%m\u{2003}%d",
    "yyyy-MM-dd",
    "",
    "%é",
    "%-é",
];

/// The common formats of SQL programs and connectors.
const FULL_FORMATS: &[&str] = &[
    "%Y-%m-%d",
    "%H:%M:%S%.f",
    "%F %T%.f",
    "%F %T%.f%:z",
    "%Y-%m-%dT%H:%M:%S%.fZ",
    "%Y-%m-%d %H:%M:%S.%f",
    "%d/%m/%y %I:%M %p",
    "%A, %B %e %Y %r",
    "%a %b %d %Y %H:%M:%S %Z",
    "%Y-%j %T",
    "%G-W%V-%u %R",
    "%Y %U %w %T",
    "%Y %W %a %T",
    "%s",
    "%s%.f %z",
    "%C%y%m%d %k:%M",
    "%+",
    "%c",
    "%v %X",
    "%D %R%#z",
    "%Y %q %m %d",
    "%F %a %j %T %s %::z",
];

/// Parts that together give every field of a date, a time and an offset, so that the text parses.
const DATE_FORMATS: &[&str] = &[
    "%Y-%m-%d",
    "%D",
    "%x",
    "%v",
    "%d.%m.%y",
    "%C%y%m%d",
    "%B %e, %Y",
    "%y %j",
    "%G-W%V-%u",
    "%g-W%V-%a",
    "%Y %U %w",
    "%Y %W %A",
    "%q %F",
];
const TIME_FORMATS: &[&str] = &[
    "%T%.f",
    "%T",
    "%R",
    "%r",
    "%I:%M %p",
    "%l:%M:%S.%f %P",
    "%k:%M:%S%.3f",
    "%H%M%S%6f",
    "%T%.f %s",
];
const OFFSET_FORMATS: &[&str] = &["", "%z", " %:z", "%#z", " %z"];

/// The specifiers of 2015-06-30 23:59:59 UTC, the second before a leap second. The first text of
/// each is right, and the others conflict with it or are out of range.
const FIELDS: &[(&str, &[&str])] = &[
    ("%Y", &["2015", "2016", "-5", "+262143", "+99999999999"]),
    ("%C", &["20", "19"]),
    ("%y", &["15", "70", "95"]),
    ("%G", &["2015", "2014", "-5"]),
    ("%g", &["15", "14", "95"]),
    ("%q", &["2", "3", "5"]),
    ("%m", &["06", "02", "13"]),
    ("%d", &["30", "31", "32"]),
    ("%j", &["181", "366", "000"]),
    ("%U", &["26", "00", "53", "54"]),
    ("%W", &["26", "00", "53"]),
    ("%V", &["27", "53", "00"]),
    ("%a", &["Tue", "Sun"]),
    ("%H", &["23", "00", "24"]),
    ("%I", &["11", "12", "13"]),
    ("%p", &["PM", "AM"]),
    ("%M", &["59", "00", "60"]),
    ("%S", &["59", "60", "00", "61"]),
    ("%f", &["5", "999999999"]),
    (
        "%s",
        &[
            "1435708799",
            "1435708800",
            "1435708798",
            "9223372036854775807",
        ],
    ),
    ("%z", &["+0000", "-0930", "+9900", "+0060"]),
];

fn our_date(date: NaiveDate) -> Date {
    Date::new(date.year(), date.month(), date.day()).unwrap()
}

fn our_time(time: NaiveTime) -> Time {
    Time::from_second_of_day(time.num_seconds_from_midnight(), time.nanosecond()).unwrap()
}

fn our_datetime(datetime: NaiveDateTime) -> DateTime {
    our_date(datetime.date()).at(our_time(datetime.time()))
}

fn our_offset(offset: FixedOffset) -> Offset {
    Offset::from_seconds(offset.local_minus_utc()).unwrap()
}

/// The default places the regressions next to a `lib.rs`, which an integration test does not have.
fn config() -> ProptestConfig {
    ProptestConfig {
        failure_persistence: Some(Box::new(FileFailurePersistence::WithSource(
            "proptest-regressions",
        ))),
        ..ProptestConfig::default()
    }
}

fn dates() -> impl Strategy<Value = NaiveDate> {
    let year = prop_oneof![
        6 => 1..=9_999,
        1 => 1_965..=2_075,
        // Two digits are a year from 1970 to 2069.
        1 => select(vec![1_969, 1_970, 2_069, 2_070]),
        1 => 9_997..=10_003,
        1 => -3..=3,
        1 => -262_143..=262_142,
        1 => select(vec![-262_143, 262_142]),
    ];
    // The turns of a year are the hard days of the weeks.
    let ordinal = prop_oneof![2 => 1..=366u32, 1 => 1..=8u32, 1 => 355..=366u32];
    (year, ordinal).prop_map(|(year, ordinal)| {
        NaiveDate::from_yo_opt(year, ordinal)
            .unwrap_or_else(|| NaiveDate::from_yo_opt(year, 365).unwrap())
    })
}

fn times() -> impl Strategy<Value = NaiveTime> {
    let second = prop_oneof![2 => 0..86_400u32, 1 => Just(0), 1 => Just(86_399)];
    let nanosecond = prop_oneof![
        2 => 0..1_000_000_000u32,
        1 => Just(0),
        1 => (0..1_000u32).prop_map(|millis| millis * 1_000_000),
        1 => (0..1_000_000u32).prop_map(|micros| micros * 1_000),
        1 => Just(999_999_999),
    ];
    (second, nanosecond, prop::bool::weighted(0.3)).prop_map(|(second, nanosecond, is_leap)| {
        let leap = if is_leap && second % 60 == 59 {
            1_000_000_000
        } else {
            0
        };
        NaiveTime::from_num_seconds_from_midnight_opt(second, nanosecond + leap).unwrap()
    })
}

fn datetimes() -> impl Strategy<Value = NaiveDateTime> {
    (dates(), times()).prop_map(|(date, time)| date.and_time(time))
}

fn offsets() -> impl Strategy<Value = FixedOffset> {
    prop_oneof![
        2 => (-14 * 60..=14 * 60).prop_map(|minutes| minutes * 60),
        1 => -86_399..=86_399,
        1 => Just(0),
    ]
    .prop_map(|seconds| FixedOffset::east_opt(seconds).unwrap())
}

/// Known formats, complete ones, and sequences of specifiers, almost specifiers and other
/// characters.
fn formats() -> impl Strategy<Value = String> {
    let specifier = select(SPECIFIERS);
    let item = prop_oneof![
        4 => specifier.clone().prop_map(str::to_string),
        1 => (select(vec!["-", "_", "0"]), specifier)
            .prop_map(|(padding, specifier)| format!("%{padding}{}", &specifier[1..])),
        1 => "%[-_0-9.:#^EO]{0,3}[a-zA-Z%+é]?",
        3 => select(vec![" ", "-", ":", "/", "\t", ".", "T"]).prop_map(str::to_string),
        1 => "[ -~é\u{a0}\u{2003}\n]{1,3}",
    ];
    let complete = (
        select(DATE_FORMATS),
        select(TIME_FORMATS),
        select(OFFSET_FORMATS),
    )
        .prop_map(|(date, time, offset)| format!("{date} {time}{offset}"));
    prop_oneof![
        1 => select(FULL_FORMATS).prop_map(str::to_string),
        4 => complete,
        1 => select(ODD_FORMATS).prop_map(str::to_string),
        4 => prop::collection::vec(item, 0..=8).prop_map(|items| items.concat()),
    ]
}

/// A small change of a text: drop, repeat, replace or insert a character, or cut the text off.
#[derive(Clone, Debug)]
struct Edit {
    kind: u8,
    position: Index,
    character: char,
}

/// One or two edits.
fn edits() -> impl Strategy<Value = Vec<Edit>> {
    let common = "0123567 9-+:.TZzaJM/".chars().collect::<Vec<_>>();
    let character = prop_oneof![
        8 => select(common),
        1 => select(vec!['\u{a0}', '\u{2212}', 'é', '\n']),
        1 => any::<char>(),
    ];
    let edit = (0..5u8, any::<Index>(), character).prop_map(|(kind, position, character)| Edit {
        kind,
        position,
        character,
    });
    prop::collection::vec(edit, 1..=2)
}

/// A text and its format: a part of a date and time, and some more [`FIELDS`]. Half of the texts
/// are right, so that some of them parse.
fn fields_and_format() -> impl Strategy<Value = (String, String)> {
    let part = select(vec![
        "",
        "%Y %m %d",
        "%Y %j",
        "%G %V %a",
        "%H %M",
        "%H %M %S",
        "%Y %m %d %H %M %S",
    ]);
    (part, prop::sample::subsequence(FIELDS, 1..=4)).prop_flat_map(|(part, others)| {
        FIELDS
            .iter()
            .filter(|field| part.contains(field.0) || others.contains(field))
            .map(|&(specifier, texts)| {
                (prop_oneof![Just(texts[0]), select(texts)], Just(specifier))
            })
            .collect::<Vec<_>>()
            .prop_map(|fields| {
                let (texts, specifiers): (Vec<_>, Vec<_>) = fields.into_iter().unzip();
                (texts.join(" "), specifiers.join(" "))
            })
    })
}

fn edited(text: &str, edits: &[Edit]) -> String {
    let mut chars = text.chars().collect::<Vec<_>>();
    for edit in edits {
        let index = edit.position.index(chars.len() + 1);
        match edit.kind {
            0 if index < chars.len() => drop(chars.remove(index)),
            1 if index < chars.len() => chars.insert(index, chars[index]),
            2 if index < chars.len() => chars[index] = edit.character,
            3 => chars.insert(index, edit.character),
            _ => chars.truncate(index),
        }
    }
    chars.into_iter().collect()
}

/// The text of `value`, padded to `width`, or `None` if it fails to print.
fn text(value: impl std::fmt::Display, width: usize) -> Option<String> {
    let mut text = String::new();
    write!(text, "{value:>width$}").ok().map(|()| text)
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn calendar_matches_chrono(date in dates(), months in -200_000..=200_000i32) {
        let ours = our_date(date);
        prop_assert_eq!(ours.epoch_days(), date.to_epoch_days());
        prop_assert_eq!(Date::from_epoch_days(date.to_epoch_days().into()), Some(ours));
        prop_assert_eq!(ours.ordinal(), date.ordinal());
        prop_assert_eq!(ours.quarter(), date.quarter());
        prop_assert_eq!(Date::from_ordinal(date.year(), date.ordinal()), Some(ours));
        prop_assert_eq!(
            ours.weekday().to_monday_one_offset() as u32,
            date.weekday().number_from_monday()
        );
        let iso = date.iso_week();
        prop_assert_eq!((ours.iso_week().year, ours.iso_week().week), (iso.year(), iso.week()));
        prop_assert_eq!(Date::from_iso_week(iso.year(), iso.week(), ours.weekday()), Some(ours));
        prop_assert_eq!(ours.to_string(), date.to_string());
        prop_assert_eq!(format!("{ours:?}"), format!("{date:?}"));

        let shift = chrono::Months::new(months.unsigned_abs());
        let shifted = if months < 0 {
            date.checked_sub_months(shift)
        } else {
            date.checked_add_months(shift)
        };
        prop_assert_eq!(ours.checked_add_months(months.into()), shifted.map(our_date));
    }

    #[test]
    fn instants_match_chrono(datetime in datetimes(), offset in offsets()) {
        let (utc, ours) = (datetime.and_utc(), our_datetime(datetime));
        prop_assert_eq!(ours.epoch_seconds(), utc.timestamp());
        prop_assert_eq!(std::time::SystemTime::from(ours), std::time::SystemTime::from(utc));
        prop_assert_eq!(ours.epoch_millis(), utc.timestamp_millis());
        prop_assert_eq!(ours.epoch_micros(), utc.timestamp_micros());
        prop_assert_eq!(ours.epoch_nanos(), utc.timestamp_nanos_opt());
        prop_assert_eq!(ours.to_string(), datetime.to_string());
        prop_assert_eq!(format!("{ours:?}"), format!("{datetime:?}"));

        prop_assert_eq!(ours.to_rfc3339(), utc.to_rfc3339());
        for (ours_fraction, fraction) in [
            (Fraction::None, chrono::SecondsFormat::Secs),
            (Fraction::Millis, chrono::SecondsFormat::Millis),
            (Fraction::Micros, chrono::SecondsFormat::Micros),
            (Fraction::Auto, chrono::SecondsFormat::AutoSi),
        ] {
            prop_assert_eq!(ours.to_rfc3339_z(ours_fraction), utc.to_rfc3339_opts(fraction, true));
        }
        let local = datetime.and_local_timezone(offset).single();
        let ours = OffsetDateTime::from_local(ours, our_offset(offset));
        // The offset can move a leap second to any second of a minute.
        prop_assert_eq!(
            ours.map(|t| (t.utc().epoch_seconds(), t.utc().time().nanosecond())),
            local.map(|t| (t.timestamp(), t.timestamp_subsec_nanos()))
        );
        prop_assert_eq!(ours.map(|t| t.to_rfc3339()), local.map(|t| t.to_rfc3339()));
    }

    #[test]
    fn epochs_match_chrono(
        epoch in prop_oneof![any::<i64>(), -9_000_000_000_000..=9_000_000_000_000i64],
        datetime in datetimes(),
    ) {
        let utc = datetime.and_utc();
        for micros in [epoch, utc.timestamp_micros()] {
            prop_assert_eq!(
                DateTime::from_epoch_micros(micros),
                chrono::DateTime::from_timestamp_micros(micros).map(|t| our_datetime(t.naive_utc()))
            );
        }
        for millis in [epoch, utc.timestamp_millis()] {
            prop_assert_eq!(
                DateTime::from_epoch_millis(millis),
                chrono::DateTime::from_timestamp_millis(millis).map(|t| our_datetime(t.naive_utc()))
            );
        }
        for seconds in [epoch, utc.timestamp()] {
            let nanosecond = datetime.nanosecond() % 1_000_000_000;
            prop_assert_eq!(
                DateTime::from_epoch_seconds(seconds, nanosecond),
                chrono::DateTime::from_timestamp(seconds, nanosecond)
                    .map(|t| our_datetime(t.naive_utc()))
            );
        }
    }

    #[test]
    fn formats_match_chrono(
        datetime in datetimes(),
        offset in offsets(),
        format in formats(),
        width in 0..40usize,
    ) {
        let has_error = chrono::format::StrftimeItems::new(&format)
            .any(|item| item == chrono::format::Item::Error);
        prop_assert_eq!(feldera_datetime::format::is_valid(&format), !has_error);
        for format in SPECIFIERS.iter().copied().chain([format.as_str()]) {
            // chrono prints characters that are not digits for the century of such a year.
            let datetime = if format.contains('C') && !(0..=9999).contains(&datetime.year()) {
                NaiveDate::from_yo_opt(2024, datetime.ordinal()).unwrap().and_time(datetime.time())
            } else {
                datetime
            };
            let (date, time) = (datetime.date(), datetime.time());
            let ours = our_datetime(datetime);
            prop_assert_eq!(
                text(ours.date().format(format), width),
                text(date.format(format), width),
                "{}", format
            );
            prop_assert_eq!(
                text(ours.time().format(format), 0),
                text(time.format(format), 0),
                "{}", format
            );
            prop_assert_eq!(
                text(ours.format(format), 0),
                text(datetime.format(format), 0),
                "{}", format
            );
            prop_assert_eq!(
                text(ours.format_utc(format), 0),
                text(datetime.and_utc().format(format), 0),
                "{}", format
            );
            if let Some(local) = datetime.and_local_timezone(offset).single() {
                let ours = OffsetDateTime::from_local(ours, our_offset(offset)).unwrap();
                prop_assert_eq!(
                    text(ours.format(format), 0),
                    text(local.format(format), 0),
                    "{}", format
                );
            }
        }
    }

    #[test]
    fn parses_match_chrono(
        datetime in datetimes(),
        offset in offsets(),
        format in formats(),
        edits in edits(),
    ) {
        let printed = match datetime.and_local_timezone(offset).single() {
            Some(local) => text(local.format(&format), 0),
            None => text(datetime.format(&format), 0),
        };
        let printed = printed.unwrap_or_else(|| "2024-02-29 23:59:60".to_string());
        parses_like_chrono(&printed, &format)?;
        parses_like_chrono(&edited(&printed, &edits), &format)?;
    }

    #[test]
    fn offsets_match_chrono(
        offset in offsets(),
        edits in edits(),
        digits in "[-+\u{2212}]?[0-2][0-9][ :]?[0-6][0-9]([ :]?[0-6][0-9])?",
    ) {
        let printed = offset.to_string();
        prop_assert_eq!(our_offset(offset).to_string(), printed.clone());
        for value in [edited(&printed, &edits), printed, digits] {
            prop_assert_eq!(
                outcome(value.parse::<Offset>()),
                outcome(value.parse::<FixedOffset>()).map(our_offset),
                "{:?}", value
            );
        }
    }

    #[test]
    fn rfc3339_texts_match_chrono(
        datetime in datetimes(),
        offset in offsets(),
        edits in edits(),
    ) {
        if let Some(local) = datetime.and_local_timezone(offset).single() {
            for printed in [local.to_rfc3339(), local.with_timezone(&Utc).to_string()] {
                rfc3339_like_chrono(&printed)?;
                rfc3339_like_chrono(&edited(&printed, &edits))?;
            }
        }
    }

    /// The JSON of an instant is the same, and so is the instant of a JSON.
    #[test]
    fn serde_forms_match_chrono(
        nanos in -2_000_000_000_000_000_000..4_000_000_000_000_000_000i64,
        unit in select(vec![1, 1_000, 1_000_000, 1_000_000_000]),
    ) {
        let nanos = nanos - nanos.rem_euclid(unit);
        let instant = chrono::DateTime::from_timestamp_nanos(nanos);
        let theirs = Chrono {
            text: instant,
            some: Some(instant),
            none: None,
            seconds: instant,
            millis: instant,
        };
        let timestamp = jiff::Timestamp::from_nanosecond(nanos.into()).unwrap();
        let ours = Ours {
            text: timestamp,
            some: Some(timestamp),
            none: None,
            seconds: timestamp,
            millis: timestamp,
        };
        let json = serde_json::to_string(&theirs).unwrap();
        prop_assert_eq!(serde_json::to_string(&ours).unwrap(), json.clone());
        let read: Ours = serde_json::from_str(&json).unwrap();
        prop_assert_eq!(serde_json::to_string(&read).unwrap(), json);
    }
}

proptest! {
    // A case is cheap, and only some of them have two fields that conflict.
    #![proptest_config(ProptestConfig { cases: config().cases * 8, ..config() })]

    /// Fields that agree, conflict, are missing or are out of range.
    #[test]
    fn fields_match_chrono((text, format) in fields_and_format()) {
        parses_like_chrono(&text, &format)?;
    }
}

#[test]
fn dates_that_do_not_exist() {
    assert_eq!(our_date(NaiveDate::MIN), Date::MIN);
    assert_eq!(our_date(NaiveDate::MAX), Date::MAX);
    for year in [
        -262_144, -1, 0, 1900, 2000, 2023, 2024, 2020, 2026, 262_142, 262_143,
    ] {
        for month in 0..=13 {
            for day in 0..=32 {
                let expected = NaiveDate::from_ymd_opt(year, month, day).map(our_date);
                assert_eq!(Date::new(year, month, day), expected);
            }
        }
        for ordinal in [0, 1, 365, 366, 367] {
            let expected = NaiveDate::from_yo_opt(year, ordinal).map(our_date);
            assert_eq!(Date::from_ordinal(year, ordinal), expected);
        }
        for week in [0, 1, 52, 53, 54] {
            for number in 0..7u8 {
                let weekday = chrono::Weekday::try_from(number).unwrap();
                let ours = jiff::civil::Weekday::from_monday_zero_offset(number as i8).unwrap();
                let expected = NaiveDate::from_isoywd_opt(year, week, weekday).map(our_date);
                assert_eq!(
                    Date::from_iso_week(year, week, ours),
                    expected,
                    "{year} {week}"
                );
            }
        }
    }
    for epoch_micros in [
        i64::MIN,
        i64::MAX,
        -8_334_601_228_800_000_000,
        8_210_266_876_799_999_999,
    ] {
        for near in [-1, 0, 1] {
            let epoch_micros = epoch_micros.saturating_add(near);
            assert_eq!(
                DateTime::from_epoch_micros(epoch_micros),
                chrono::DateTime::from_timestamp_micros(epoch_micros)
                    .map(|datetime| our_datetime(datetime.naive_utc())),
                "{epoch_micros}"
            );
        }
    }
}

/// A chrono parse error as the text that both libraries print for it, which has one text per
/// kind.
fn outcome<T, E: std::fmt::Display>(result: Result<T, E>) -> Result<T, String> {
    result.map_err(|error| error.to_string())
}

fn parses_like_chrono(text: &str, format: &str) -> Result<(), TestCaseError> {
    prop_assert_eq!(
        outcome(Date::parse(text, format)),
        outcome(NaiveDate::parse_from_str(text, format).map(our_date)),
        "{:?}",
        text
    );
    prop_assert_eq!(
        outcome(Time::parse(text, format)),
        outcome(NaiveTime::parse_from_str(text, format).map(our_time)),
        "{:?}",
        text
    );
    prop_assert_eq!(
        outcome(DateTime::parse(text, format)),
        outcome(NaiveDateTime::parse_from_str(text, format).map(our_datetime)),
        "{:?}",
        text
    );
    prop_assert_eq!(
        outcome(OffsetDateTime::parse(text, format)).map(our_fields),
        outcome(chrono::DateTime::parse_from_str(text, format)).map(fields),
        "{:?}",
        text
    );
    Ok(())
}

fn rfc3339_like_chrono(text: &str) -> Result<(), TestCaseError> {
    prop_assert_eq!(
        outcome(OffsetDateTime::parse_rfc3339(text)).map(our_fields),
        outcome(chrono::DateTime::parse_from_rfc3339(text)).map(fields),
        "{:?}",
        text
    );
    prop_assert_eq!(
        outcome(OffsetDateTime::parse_relaxed(text)).map(our_fields),
        outcome(text.parse::<chrono::DateTime<FixedOffset>>()).map(fields),
        "{:?}",
        text
    );
    Ok(())
}

/// The seconds and nanoseconds of the instant, and the seconds of the offset. A leap second can be
/// at any second of a minute.
fn fields(datetime: chrono::DateTime<FixedOffset>) -> (i64, u32, i32) {
    (
        datetime.timestamp(),
        datetime.timestamp_subsec_nanos(),
        datetime.offset().local_minus_utc(),
    )
}

fn our_fields(datetime: OffsetDateTime) -> (i64, u32, i32) {
    (
        datetime.utc().epoch_seconds(),
        datetime.utc().time().nanosecond(),
        datetime.offset().seconds(),
    )
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
struct Ours {
    #[serde(with = "feldera_datetime::rfc3339")]
    text: jiff::Timestamp,
    #[serde(with = "feldera_datetime::rfc3339::option")]
    some: Option<jiff::Timestamp>,
    #[serde(default, with = "feldera_datetime::rfc3339::option")]
    none: Option<jiff::Timestamp>,
    #[serde(with = "feldera_datetime::rfc3339::epoch_seconds")]
    seconds: jiff::Timestamp,
    #[serde(with = "feldera_datetime::rfc3339::epoch_millis")]
    millis: jiff::Timestamp,
}

#[derive(serde::Serialize, serde::Deserialize, Debug)]
struct Chrono {
    text: chrono::DateTime<Utc>,
    some: Option<chrono::DateTime<Utc>>,
    none: Option<chrono::DateTime<Utc>>,
    #[serde(with = "chrono::serde::ts_seconds")]
    seconds: chrono::DateTime<Utc>,
    #[serde(with = "chrono::serde::ts_milliseconds")]
    millis: chrono::DateTime<Utc>,
}

/// `%s` can count a leap second as the second before it or after it.
#[test]
fn leap_seconds_with_an_epoch_match_chrono() -> Result<(), TestCaseError> {
    for epoch_seconds in 1_435_708_798..=1_435_708_801 {
        parses_like_chrono(&format!("2015-06-30 23:59:60 {epoch_seconds}"), "%F %T %s")?;
        parses_like_chrono(&format!("60 {epoch_seconds}"), "%S %s")?;
    }
    Ok(())
}

/// The year -5 is not a year 95 of any century.
#[test]
fn two_digits_of_a_year_before_0_match_chrono() -> Result<(), TestCaseError> {
    parses_like_chrono("-5 27 Tue 95", "%G %V %a %y")?;
    parses_like_chrono("-5 06 30 95", "%Y %m %d %g")
}

#[test]
fn serde_errors_match_chrono() {
    for json in [r#"{"text": "2024-01-01"}"#, r#"{"text": 5}"#, "{}"] {
        assert_eq!(
            serde_json::from_str::<Ours>(json).unwrap_err().to_string(),
            serde_json::from_str::<Chrono>(json)
                .unwrap_err()
                .to_string()
        );
    }
}
