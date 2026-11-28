//! Valid EXTRACT fields for the local datetimes and intervals in a bound program.

use crate::types::{IntervalUnit, TimeZone, TypeKind};

/// The operand selects the runtime overload. The unit/operand combinations
/// follow SqlExtractFunction.validateCall in the pinned Calcite.
pub fn extract_operand(field: &str, kind: &TypeKind) -> Option<&'static str> {
    use IntervalUnit::*;
    let suffix = match kind {
        TypeKind::Date {} => "Date",
        TypeKind::Timestamp {
            zone: TimeZone::None,
            ..
        } => "Timestamp",
        TypeKind::Time {
            zone: TimeZone::None,
            ..
        } => "Time",
        TypeKind::Interval {
            start: Year | Month | Quarter,
            ..
        } => "LongInterval",
        TypeKind::Interval { .. } => "ShortInterval",
        _ => return None,
    };
    let valid = match field {
        "YEAR" | "MONTH" | "ISOYEAR" | "QUARTER" | "DECADE" | "CENTURY" | "MILLENNIUM" => {
            matches!(suffix, "Date" | "Timestamp" | "LongInterval")
        }
        "WEEK" | "DOW" | "ISODOW" | "DOY" => matches!(suffix, "Date" | "Timestamp"),
        "EPOCH" => suffix != "Time",
        "DAY" => {
            matches!(suffix, "Date" | "Timestamp" | "LongInterval")
                || matches!(
                    kind,
                    TypeKind::Interval {
                        start: Day | Week,
                        ..
                    }
                )
        }
        "HOUR" | "MINUTE" | "SECOND" | "MILLISECOND" | "MICROSECOND" | "NANOSECOND" => true,
        _ => false,
    };
    valid.then_some(suffix)
}
