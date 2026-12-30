//! The time zones of the IANA database.

use std::collections::HashMap;
use std::fmt;
use std::sync::{LazyLock, OnceLock};

use jiff::Timestamp;
use jiff::tz::{AmbiguousOffset, TimeZone, TimeZoneDatabase};

use crate::civil::DateTime;

/// The zones of the database in the binary, each read at its first use and kept forever. The
/// zones of the host are not used: a pipeline must compute the same result on every host, and
/// again when it replays its input after a failure.
static ZONES: LazyLock<HashMap<String, OnceLock<TimeZone>>> = LazyLock::new(|| {
    TimeZoneDatabase::bundled()
        .available()
        .map(|name| name.to_string())
        // The entry for a host whose zone nobody has set.
        .filter(|name| name != "Factory")
        .map(|name| (name, OnceLock::new()))
        .collect()
});

/// A time zone of the IANA database.
///
/// It is a reference and not a [`TimeZone`], whose clones share one counter: threads that
/// convert rows in the same zone would wait for each other.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Zone(&'static TimeZone);

/// The offsets from UTC, in seconds east, with which a zone shows a local date and time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalOffset {
    Single(i32),
    /// The clocks went back over this local time, so it occurs twice.
    Twice {
        earlier: i32,
        later: i32,
    },
    /// The clocks went forward over this local time, so it does not occur.
    Never {
        before: i32,
        after: i32,
    },
}

impl Zone {
    /// The zone `name`, such as `America/New_York`, or `None` if the database does not have
    /// it. The case of the letters counts.
    pub fn get(name: &str) -> Option<Self> {
        let (name, zone) = ZONES.get_key_value(name)?;
        Some(Self(zone.get_or_init(|| {
            TimeZoneDatabase::bundled()
                .get(name)
                .expect("the database has each name that it lists")
        })))
    }

    pub fn name(self) -> &'static str {
        self.0
            .iana_name()
            .expect("a zone of the database has a name")
    }

    /// The offset from UTC at `utc`, in seconds east.
    pub fn offset_at(self, utc: DateTime) -> i32 {
        // jiff has no instants in the first and last hours of its years. No zone changes its
        // offset there.
        let epoch_seconds = utc
            .epoch_seconds()
            .clamp(Timestamp::MIN.as_second(), Timestamp::MAX.as_second());
        let instant = Timestamp::from_second(epoch_seconds).expect("the seconds are in range");
        self.0.to_offset(instant).seconds()
    }

    /// The offsets from UTC with which this zone shows `local`.
    pub fn local_offset(self, local: DateTime) -> LocalOffset {
        let whole_second = jiff::civil::DateTime::try_from(local.with_whole_second()).unwrap_or(
            if local < DateTime::UNIX_EPOCH {
                jiff::civil::DateTime::MIN
            } else {
                jiff::civil::DateTime::MAX
            },
        );
        match self.0.to_ambiguous_timestamp(whole_second).offset() {
            AmbiguousOffset::Unambiguous { offset } => LocalOffset::Single(offset.seconds()),
            AmbiguousOffset::Fold { before, after } => LocalOffset::Twice {
                earlier: before.seconds(),
                later: after.seconds(),
            },
            AmbiguousOffset::Gap { before, after } => LocalOffset::Never {
                before: before.seconds(),
                after: after.seconds(),
            },
        }
    }
}

impl fmt::Debug for Zone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;

    fn datetime(text: &str) -> DateTime {
        DateTime::parse(text, "%F %T%.f").unwrap()
    }

    fn zone(name: &str) -> Zone {
        Zone::get(name).unwrap_or_else(|| panic!("no zone {name}"))
    }

    const HOUR: i32 = 3600;

    #[test]
    fn a_name_must_match_exactly() {
        for name in [
            "UTC",
            "GMT0",
            "EST",
            "America/New_York",
            "US/Pacific",
            "Etc/GMT+5",
        ] {
            assert_eq!(zone(name).name(), name);
            assert_eq!(format!("{:?}", zone(name)), name);
        }
        for name in [
            "utc",
            "america/new_york",
            "",
            "Z",
            "Factory",
            "Etc/Unknown",
            "+05:00",
            "UTC ",
        ] {
            assert!(Zone::get(name).is_none(), "{name:?}");
        }
    }

    /// The zones whose rules changed in 2026, and the years after the last table of a zone.
    #[test]
    fn offsets_follow_the_current_rules() {
        for (name, utc, hours) in [
            ("America/Vancouver", "2026-06-15 12:00:00", -7),
            ("America/Vancouver", "2026-12-26 12:00:00", -7),
            ("America/Edmonton", "2026-12-26 12:00:00", -6),
            ("America/Winnipeg", "2026-12-26 12:00:00", -5),
            ("Africa/Casablanca", "2026-12-26 12:00:00", 0),
            ("America/New_York", "2099-07-01 12:00:00", -4),
            ("America/New_York", "2100-07-01 12:00:00", -4),
            ("America/New_York", "9999-07-01 12:00:00", -4),
            ("America/New_York", "9999-12-31 23:59:59.999999", -5),
            ("Asia/Tokyo", "9999-12-31 23:59:59.999999", 9),
        ] {
            assert_eq!(
                zone(name).offset_at(datetime(utc)),
                hours * HOUR,
                "{name} {utc}"
            );
        }
    }

    #[test]
    fn a_local_time_can_occur_twice_or_never() {
        let new_york = zone("America/New_York");
        let (summer, winter) = (-4 * HOUR, -5 * HOUR);
        let never = LocalOffset::Never {
            before: winter,
            after: summer,
        };
        let twice = LocalOffset::Twice {
            earlier: summer,
            later: winter,
        };
        for (local, expected) in [
            ("2024-03-10 01:59:59.999999", LocalOffset::Single(winter)),
            ("2024-03-10 02:00:00", never),
            ("2024-03-10 02:59:59.999999", never),
            ("2024-03-10 03:00:00", LocalOffset::Single(summer)),
            ("2024-11-03 00:59:59.999999", LocalOffset::Single(summer)),
            ("2024-11-03 01:00:00", twice),
            ("2024-11-03 01:59:59.999999", twice),
            ("2024-11-03 02:00:00", LocalOffset::Single(winter)),
            (
                "0001-01-01 00:00:00",
                LocalOffset::Single(-(4 * HOUR + 56 * 60 + 2)),
            ),
            ("9999-12-31 23:59:59.999999", LocalOffset::Single(winter)),
        ] {
            assert_eq!(new_york.local_offset(datetime(local)), expected, "{local}");
        }
    }
}
