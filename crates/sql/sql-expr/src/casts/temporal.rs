//! Fold string casts using the same calendar and spelling rules as Java's Simplify.
use chrono::NaiveDate;
use feldera_sql_ir::{ExpressionKind as Expr, Field, TypeKind as Ty};

pub(super) fn fold(text: &str, kind: Ty) -> Option<(Expr, Field)> {
    match kind {
        Ty::Date => {
            let [year, month, day] = feldera_sql_source::temporal_text::date_fields(text)?;
            // Chrono accepts year zero, which Calcite's DateString rejects.
            if year == 0 {
                return None;
            }
            let date = NaiveDate::from_ymd_opt(year, month as u32, day as u32)?;
            Some((Expr::DateLiteral, Field::Data(date.to_epoch_days().into())))
        }
        Ty::Time => feldera_sql_source::temporal_text::time_literal(text)
            .map(|value| (Expr::TimeLiteral, Field::Data(value.into()))),
        Ty::Timestamp => feldera_sql_source::temporal_text::timestamp_micros(text).map(|value| {
            (
                Expr::TimestampLiteral,
                Field::Data(value.to_string().into()),
            )
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_use_calcite_field_arithmetic() {
        for (text, micros) in [
            ("2020-02-30 00:00:00", 1_583_020_800_000_000_i64),
            ("1969-12-31 24:00:00.000001", 1),
            ("1970-01-00 23:59:60", 0),
            ("1969-12-31 23:59:59.125", -875_000),
        ] {
            assert_eq!(
                fold(text, Ty::Timestamp),
                Some((
                    Expr::TimestampLiteral,
                    Field::Data(micros.to_string().into())
                )),
                "{text}"
            );
        }
    }

    #[test]
    fn temporal_types_enforce_their_own_spelling_and_ranges() {
        for (text, ty) in [
            ("-001-01-01", Ty::Date),
            ("0000-01-01", Ty::Date),
            ("-0001-01-01", Ty::Date),
            ("+10000-01-01", Ty::Date),
            ("+020-01-01", Ty::Date),
            ("2020-02-30", Ty::Date),
            ("24:00:00", Ty::Time),
            ("23:59:60", Ty::Time),
            ("1970-01-01 00:00:00.1234567", Ty::Timestamp),
            ("1970-01-01  0:00:00", Ty::Timestamp),
            ("1970-01-01 00:00:00.", Ty::Timestamp),
        ] {
            assert!(fold(text, ty).is_none(), "{text}");
        }
        for (text, days) in [("0001-01-01", -719_162), ("9999-12-31", 2_932_896)] {
            assert_eq!(
                fold(text, Ty::Date),
                Some((Expr::DateLiteral, Field::Data(days.into()))),
                "{text}"
            );
        }
    }
}
