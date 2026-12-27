//! Dates, times, time zones and the format language of Feldera SQL.
//!
//! [`jiff`] holds the instants of the platform and the time zone rules. SQL needs three
//! things that jiff does not give, and this crate adds them:
//!
//! | Module | What | Why not jiff |
//! |---|---|---|
//! | [`civil`] | dates and times in the years -262143 to 262142 | jiff ends at the year 9999, and a `jiff::Timestamp` 26 hours before the last SQL timestamp |
//! | [`format`](mod@format) | the `strftime` language of `FORMAT_DATE`, `PARSE_DATE` and the connector formats | jiff reads and prints `%f`, `%c`, `%x`, `%r`, `%y`, leap seconds and others in another way |
//! | [`rfc3339`] | the text and the `serde` forms of an instant | jiff prints `.12Z`, and clients of the API get `.120Z` |
//! | [`zone`] | the IANA zones, by their exact names | jiff ignores the case of a name, and can read the zones of the host |

pub mod civil;
pub mod format;
mod parse;
pub mod rfc3339;
pub mod zone;

pub use civil::{Date, DateTime, Offset, OffsetDateTime, Time};
pub use parse::{ParseError, ParseErrorKind};
pub use zone::{LocalOffset, Zone};
