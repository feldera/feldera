//! Calcite spelling and field arithmetic for casts from character strings.

/// Calcite's wire spellings use fixed-width, unsigned ASCII fields.
fn fields(text: &str, separator: char, first_width: usize) -> Option<[i32; 3]> {
    fn digits(text: &str, width: usize) -> Option<i32> {
        if text.len() != width || !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        text.parse().ok()
    }
    let (first, rest) = text.split_once(separator)?;
    let (second, third) = rest.split_once(separator)?;
    Some([
        digits(first, first_width)?,
        digits(second, 2)?,
        digits(third, 2)?,
    ])
}

/// The date part of a Calcite literal is four unsigned year digits and two each for month and day.
pub fn date_fields(text: &str) -> Option<[i32; 3]> {
    fields(text, '-', 4)
}

fn time_fields(text: &str) -> Option<([i32; 3], &str)> {
    let (whole, fraction) = if let Some((whole, fraction)) = text.split_once('.') {
        if fraction.is_empty() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        (whole, fraction)
    } else {
        (text, "")
    };
    Some((fields(whole, ':', 2)?, fraction))
}

/// Calcite's TimestampString checks only the spelling. Avatica's ymdToUnixDate
/// uses Gregorian day-number arithmetic even for out-of-range fields. In
/// particular, February 30 can carry into March. Division truncates toward zero.
fn timestamp_epoch_days([year, month, day]: [i32; 3]) -> i64 {
    let jan_feb = (14 - month) / 12;
    let y = year + 4800 - jan_feb;
    let m = month + 12 * jan_feb - 3;
    let julian_day = day + (153 * m + 2) / 5 + 365 * y + y / 4 - y / 100 + y / 400 - 32045;
    i64::from(julian_day - 2_440_588)
}

/// Canonical TIME literal, with trailing fractional zeroes removed.
pub fn time_literal(text: &str) -> Option<&str> {
    let ([hour, minute, second], fraction) = time_fields(text)?;
    if hour >= 24 || minute >= 60 || second >= 60 {
        return None;
    }
    let fraction = fraction.trim_end_matches('0');
    let end = if fraction.is_empty() {
        8
    } else {
        9 + fraction.len()
    };
    Some(&text[..end])
}

/// Calcite's microsecond timestamp. Finer fractions are rounded by the runtime.
pub fn timestamp_micros(text: &str) -> Option<i64> {
    let (date, time) = text.split_once(' ')?;
    let days = timestamp_epoch_days(date_fields(date)?);
    let ([hour, minute, second], fraction) = time_fields(time)?;
    if fraction.len() > 6 {
        return None;
    }
    let seconds = days * 86_400 + i64::from(hour * 3600 + minute * 60 + second);
    let micros = fraction
        .bytes()
        .fold(0, |n, digit| n * 10 + i64::from(digit - b'0'));
    let value = seconds * 1_000_000 + micros * 10i64.pow(6 - fraction.len() as u32);
    Some(value)
}

/// Simplify defers these casts even when the prefix is malformed. Non-ASCII
/// inputs are diagnostics because the Java compiler checks its ASCII view.
pub fn timestamp_needs_runtime(text: &str) -> bool {
    text.is_ascii()
        && text.rsplit_once('.').is_some_and(|(_, fraction)| {
            fraction.len() > 6 && fraction.bytes().all(|b| b.is_ascii_digit())
        })
}
