//! The CSV record layer: a CSV record read into a type that the SQL compiler generates.

pub mod deserializer;

pub use deserializer::{byte_record_deserializer, string_record_deserializer};

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{byte_record_deserializer, string_record_deserializer};
    use feldera_types::deserialize_table_record;
    use feldera_types::serde_with_context::{DeserializeWithContext, SqlSerdeConfig};

    use feldera_sqllib::{SqlDecimal, SqlString, SqlVariant};
    use std::{collections::BTreeMap, sync::Arc};

    #[derive(Debug, Eq, PartialEq)]
    #[allow(non_snake_case)]
    struct CaseSensitive {
        fIeLd1: bool,
        field2: String,
        field3: Option<u8>,
    }

    deserialize_table_record!(CaseSensitive["CaseSensitive", 3] {
    (fIeLd1, "fIeLd1", true, bool, |_| None),
    (field2, "field2", true, String, |_| None),
    (field3, "field3", false, Option<u8>, |_| Some(None))
    });

    #[test]
    fn csv() {
        let data = r#"true,"foo",5
true,bar,buzz"#;
        let rdr = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(data.as_bytes());
        let mut records = rdr.into_records();
        assert_eq!(
            CaseSensitive::deserialize_with_context(
                &mut string_record_deserializer(&records.next().unwrap().unwrap(), None),
                &SqlSerdeConfig::default()
            )
            .unwrap(),
            CaseSensitive {
                fIeLd1: true,
                field2: "foo".to_string(),
                field3: Some(5)
            }
        );
        assert_eq!(
            CaseSensitive::deserialize_with_context(
                &mut string_record_deserializer(&records.next().unwrap().unwrap(), None),
                &SqlSerdeConfig::default()
            )
            .map_err(|e| e.to_string()),
            Err(
                r#"{"field":"field3","description":"field 2: invalid digit found in string"}"#
                    .to_string()
            )
        );
    }

    /// The DECIMAL `significand * 10^-S`.
    fn decimal<const S: usize>(significand: i128) -> SqlVariant {
        SqlVariant::from(SqlDecimal::<38, S>::new(significand, S as i32).unwrap())
    }

    #[derive(Debug, Eq, PartialEq)]
    struct VariantRow {
        object: SqlVariant,
        positive: SqlVariant,
        negative: SqlVariant,
        float: SqlVariant,
        integral_float: SqlVariant,
        huge: SqlVariant,
        huge_negative: SqlVariant,
        boolean: SqlVariant,
        null: SqlVariant,
    }

    deserialize_table_record!(VariantRow["VariantRow", SqlVariant, 9] {
    (object, "object", true, SqlVariant, |_| None),
    (positive, "positive", true, SqlVariant, |_| None),
    (negative, "negative", true, SqlVariant, |_| None),
    (float, "float", true, SqlVariant, |_| None),
    (integral_float, "integral_float", true, SqlVariant, |_| None),
    (huge, "huge", true, SqlVariant, |_| None),
    (huge_negative, "huge_negative", true, SqlVariant, |_| None),
    (boolean, "boolean", true, SqlVariant, |_| None),
    (null, "null", true, SqlVariant, |_| None)
    });

    /// The `csv` crate infers a field's type rather than always reporting text,
    /// so a bare `123` or `true` reaches the VARIANT deserializer as a number
    /// or a boolean. Each must land on the value that parsing the same text as
    /// JSON produces.
    #[test]
    fn csv_variant() {
        let data =
            r#""{""a"": 1}",123,-4,1.5,1.0,20000000000000000000,-20000000000000000000,true,null"#;
        let rdr = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(data.as_bytes());
        let mut records = rdr.into_records();

        assert_eq!(
            VariantRow::deserialize_with_context(
                &mut string_record_deserializer(&records.next().unwrap().unwrap(), None),
                &SqlSerdeConfig::default()
            )
            .unwrap(),
            VariantRow {
                object: SqlVariant::from(Arc::new(BTreeMap::from([(
                    SqlVariant::from(SqlString::from_ref("a")),
                    SqlVariant::from(1u64),
                )]))),
                positive: SqlVariant::from(123u64),
                negative: SqlVariant::from(-4i64),
                // `serde_json` with `arbitrary_precision` reports a fractional
                // number through its private token, so a CSV float has always
                // arrived as a decimal. That holds for a float whose value is
                // integral too, which is only true while the visitor renders
                // it with `Debug`.
                float: decimal::<1>(15),
                integral_float: decimal::<0>(1),
                // Outside `u64`/`i64`, which the csv crate reports as a 128-bit
                // integer rather than as text.
                huge: decimal::<0>(20_000_000_000_000_000_000),
                huge_negative: decimal::<0>(-20_000_000_000_000_000_000),
                boolean: SqlVariant::from(true),
                null: SqlVariant::variant_null(),
            }
        );
    }

    #[derive(Debug, Eq, PartialEq)]
    struct PreciseRow {
        decimal: SqlDecimal<38, 10>,
        variant: SqlVariant,
    }

    deserialize_table_record!(PreciseRow["PreciseRow", SqlVariant, 2] {
    (decimal, "decimal", true, SqlDecimal<38, 10>, |_| None),
    (variant, "variant", true, SqlVariant, |_| None)
    });

    /// A fractional number with more significant digits than an `f64` holds
    /// keeps all its digits in DECIMAL and VARIANT columns, in each form that
    /// the DECIMAL parser accepts.
    #[test]
    fn csv_precise_numbers() {
        let cases = [
            (
                "1234567890123456789.5",
                decimal::<1>(12_345_678_901_234_567_895),
            ),
            (
                "+1234567890123456789.5",
                decimal::<1>(12_345_678_901_234_567_895),
            ),
            (
                "-01234567890123456789.5",
                decimal::<1>(-12_345_678_901_234_567_895),
            ),
            (
                "1234567890123456789.",
                decimal::<0>(1_234_567_890_123_456_789),
            ),
            (
                "-.12345678901234567891",
                decimal::<20>(-12_345_678_901_234_567_891),
            ),
            (
                "+1.2345678901234567895e18",
                decimal::<1>(12_345_678_901_234_567_895),
            ),
        ];
        let config = SqlSerdeConfig::default();

        for (text, variant) in cases {
            let record = csv::StringRecord::from(vec![text, text]);
            let expected = PreciseRow {
                decimal: text.parse().unwrap(),
                variant,
            };
            assert_eq!(
                PreciseRow::deserialize_with_context(
                    &mut string_record_deserializer(&record, None),
                    &config
                )
                .unwrap(),
                expected,
                "{text}"
            );
            assert_eq!(
                PreciseRow::deserialize_with_context(
                    &mut byte_record_deserializer(record.as_byte_record(), None),
                    &config
                )
                .unwrap(),
                expected,
                "{text}"
            );
        }
    }
}
