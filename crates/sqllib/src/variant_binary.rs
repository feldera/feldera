//! `VARIANT` in the Parquet variant binary encoding.
//!
//! Delta Lake and Iceberg store a `VARIANT` column as a pair of binary buffers,
//! `metadata` and `value`, holding the encoding defined by the Parquet variant
//! specification. Table formats surface that pair as a two-field struct, so a
//! connector reading one hands the record deserializer a map rather than the
//! JSON string [`VariantFormat::JsonString`] historically expected.
//!
//! Reading and writing are not symmetric.
//! [`deserialize_variant`](crate::variant_binary::deserialize_variant) is handed the data, so it
//! tells a JSON string from a binary variant and decodes either;
//! one column can be a JSON string and the next a binary variant.
//! [`serialize_variant`](crate::variant_binary::serialize_variant) is handed a value, which knows
//! nothing of the column it will land in, so the encoding is chosen for it by
//! [`VariantFormat::ParquetVariant`].
//!
//! [`VariantFormat::JsonString`]: feldera_types::serde_with_context::serde_config::VariantFormat::JsonString
//! [`VariantFormat::ParquetVariant`]: feldera_types::serde_with_context::serde_config::VariantFormat::ParquetVariant

use crate::{
    Date, Timestamp, TimestampTz,
    flat_variant::FlatVariant,
    timestamp::{DATE_RANGE, TIMESTAMP_RANGE},
};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use parquet_variant::Variant as ParquetVariant;
use serde::de::{Deserializer, Error as _, MapAccess, Visitor};
use serde::ser::{Error as _, SerializeStruct, Serializer};
use std::fmt;

/// Field names of the Parquet variant's two binary buffers.
const METADATA_FIELD: &str = "metadata";
const VALUE_FIELD: &str = "value";

/// The extra field a shredded variant carries. We only read unshredded
/// variants, so its presence is worth naming in the error.
const SHREDDED_FIELD: &str = "typed_value";

/// serde_json's private token for arbitrary-precision numbers, which the JSON
/// deserializer presents as a single-entry map.
const JSON_NUMBER_TOKEN: &str = "$serde_json::private::Number";

/// Maximum nesting depth of a `VARIANT` value.
///
/// Matches `serde_json`'s recursion limit, which bounded the JSON path this
/// encoding sits beside.
pub(crate) const MAX_VARIANT_DEPTH: usize = 128;

pub(crate) fn variant_too_deep() -> String {
    format!("VARIANT value is nested more than {MAX_VARIANT_DEPTH} levels deep")
}

/// Read `width` little-endian bytes at `at`.
fn packed_int(bytes: &[u8], at: usize, width: usize) -> Option<usize> {
    let raw = bytes.get(at..at.checked_add(width)?)?;
    Some(raw.iter().enumerate().fold(0usize, |value, (i, byte)| {
        value | (*byte as usize) << (8 * i)
    }))
}

/// Reject a value nested deeper than [`MAX_VARIANT_DEPTH`].
///
/// `parquet_variant` validates a value by recursing once per level with no
/// cap, so a deeply nested value overflows the stack and aborts the process
/// before any error can be returned: 1000 nested arrays fit in 6 KB. This
/// walks the encoding iteratively first, so every recursive walk that follows,
/// upstream's included, is bounded.
///
/// Structure the walk cannot read is left alone rather than reported: decoding
/// it is what produces the real error.
fn check_variant_depth(value: &[u8]) -> Result<(), String> {
    // Basic type, the low two bits of a value's header byte.
    const OBJECT: u8 = 2;
    const ARRAY: u8 = 3;

    let mut pending = vec![(0usize, value.len(), 1usize)];
    while let Some((start, len, depth)) = pending.pop() {
        if depth > MAX_VARIANT_DEPTH {
            return Err(variant_too_deep());
        }
        let Some(bytes) = value.get(start..start.saturating_add(len)) else {
            continue;
        };
        let Some(&header) = bytes.first() else {
            continue;
        };
        let basic = header & 0x03;
        if basic != OBJECT && basic != ARRAY {
            continue;
        }

        // Both containers end with an offset table and a data area; they
        // differ in the header bits and in the field ids an object carries
        // between the two.
        let value_header = header >> 2;
        let offset_size = (value_header & 0x03) as usize + 1;
        let (is_large, field_ids_size) = if basic == ARRAY {
            (value_header & 0x04 != 0, 0)
        } else {
            (
                value_header & 0x10 != 0,
                ((value_header >> 2) & 0x03) as usize + 1,
            )
        };
        let count_size = if is_large { 4 } else { 1 };

        let Some(count) = packed_int(bytes, 1, count_size) else {
            continue;
        };
        // A count larger than the buffer cannot be real; leave it to decoding.
        if count > bytes.len() {
            continue;
        }
        let Some(first_offset) = 1usize
            .checked_add(count_size)
            .and_then(|at| at.checked_add(count.checked_mul(field_ids_size)?))
        else {
            continue;
        };
        let Some(data) = count
            .checked_add(1)
            .and_then(|slots| slots.checked_mul(offset_size))
            .and_then(|table| first_offset.checked_add(table))
        else {
            continue;
        };

        for i in 0..count {
            let (Some(from), Some(to)) = (
                packed_int(bytes, first_offset + i * offset_size, offset_size),
                packed_int(bytes, first_offset + (i + 1) * offset_size, offset_size),
            ) else {
                continue;
            };
            if to < from {
                continue;
            }
            pending.push((start + data + from, to - from, depth + 1));
        }
    }
    Ok(())
}

/// Decode the two buffers, rejecting a value too deeply nested to walk.
fn parse_variant<'a>(
    metadata: &'a [u8],
    value: &'a [u8],
) -> Result<ParquetVariant<'a, 'a>, String> {
    check_variant_depth(value)?;
    ParquetVariant::try_new(metadata, value).map_err(|e| e.to_string())
}

/// Parse JSON text, the encoding `VariantFormat::JsonString` names.
fn from_json(text: &str) -> Result<FlatVariant, String> {
    serde_json::from_str(text).map_err(|e| e.to_string())
}

/// Decode the Parquet variant binary encoding.
pub(crate) fn from_binary(metadata: &[u8], value: &[u8]) -> Result<FlatVariant, String> {
    crate::flat_variant::flat_variant_from_parquet(parse_variant(metadata, value)?)
}

/// Deserialize a `VARIANT` written either as JSON text or as a Parquet binary
/// variant.
///
/// Self-describing formats such as CSV report a bare `123` or `true` as a
/// number or a boolean rather than as text; those go back through the JSON
/// parser so that a value reads the same whichever way the format hands it
/// over.
pub(crate) fn deserialize_variant<'de, D>(deserializer: D) -> Result<FlatVariant, D::Error>
where
    D: Deserializer<'de>,
{
    deserializer.deserialize_any(VariantVisitor)
}

struct VariantVisitor;

impl VariantVisitor {
    fn parse_json<E: serde::de::Error>(text: &str) -> Result<FlatVariant, E> {
        from_json(text).map_err(|e| {
            E::custom(format!(
                "error deserializing VARIANT type from a JSON string: {e}"
            ))
        })
    }
}

impl<'de> Visitor<'de> for VariantVisitor {
    type Value = FlatVariant;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(
            formatter,
            "a JSON string or a Parquet variant (a struct with '{METADATA_FIELD}' and '{VALUE_FIELD}' binary fields)"
        )
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<FlatVariant, E> {
        Self::parse_json(value)
    }

    fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<FlatVariant, E> {
        Self::parse_json(if value { "true" } else { "false" })
    }

    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<FlatVariant, E> {
        Self::parse_json(&value.to_string())
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<FlatVariant, E> {
        Self::parse_json(&value.to_string())
    }

    fn visit_i128<E: serde::de::Error>(self, value: i128) -> Result<FlatVariant, E> {
        Self::parse_json(&value.to_string())
    }

    fn visit_u128<E: serde::de::Error>(self, value: u128) -> Result<FlatVariant, E> {
        Self::parse_json(&value.to_string())
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<FlatVariant, E> {
        // `Display` renders 1.0 as "1", which JSON then reads as an integer,
        // and renders 1e300 in full; `Debug` keeps both the point and the
        // exponent, so the value reads back as the number it was.
        Self::parse_json(&format!("{value:?}"))
    }

    fn visit_map<A>(self, mut map: A) -> Result<FlatVariant, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut metadata: Option<Bytes> = None;
        let mut value: Option<Bytes> = None;

        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                METADATA_FIELD => metadata = Some(map.next_value()?),
                VALUE_FIELD => value = Some(map.next_value()?),
                // A JSON deserializer configured for arbitrary precision hands
                // over a number as this one-entry map.
                JSON_NUMBER_TOKEN if metadata.is_none() && value.is_none() => {
                    let number: String = map.next_value()?;
                    return Self::parse_json(&number);
                }
                SHREDDED_FIELD => {
                    return Err(A::Error::custom(
                        "shredded Parquet variants are not supported: the VARIANT column has a \
                         'typed_value' field. Rewrite the column as an unshredded variant, or \
                         store it as a JSON string",
                    ));
                }
                other => {
                    return Err(A::Error::custom(format!(
                        "expected a VARIANT encoded as a JSON string or as a Parquet variant, \
                         found a struct with an unexpected field '{other}'. A Parquet variant \
                         is a struct of '{METADATA_FIELD}' and '{VALUE_FIELD}' binary fields"
                    )));
                }
            }
        }

        let metadata = metadata.ok_or_else(|| {
            A::Error::custom(format!(
                "Parquet variant is missing its '{METADATA_FIELD}' field"
            ))
        })?;
        let value = value.ok_or_else(|| {
            A::Error::custom(format!(
                "Parquet variant is missing its '{VALUE_FIELD}' field"
            ))
        })?;

        from_binary(&metadata.0, &value.0)
            .map_err(|e| A::Error::custom(format!("error deserializing Parquet variant: {e}")))
    }
}

/// One of the variant's binary buffers, in either direction.
///
/// Arrow deserializers hand out a binary column as borrowed bytes; the copy on
/// the way in is the buffer itself, which the decoder then reads without
/// copying again. On the way out it carries an encoded buffer to
/// `serialize_bytes`, which is how a binary Arrow column wants it.
struct Bytes(Vec<u8>);

impl serde::Serialize for Bytes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for Bytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BytesVisitor;

        impl<'de> Visitor<'de> for BytesVisitor {
            type Value = Bytes;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                write!(formatter, "a byte array")
            }

            fn visit_bytes<E: serde::de::Error>(self, value: &[u8]) -> Result<Bytes, E> {
                Ok(Bytes(value.to_vec()))
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Bytes, A::Error> {
                let mut bytes = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(byte) = seq.next_element::<u8>()? {
                    bytes.push(byte);
                }
                Ok(Bytes(bytes))
            }
        }

        deserializer.deserialize_bytes(BytesVisitor)
    }
}

/// The Parquet variant decimal that holds `significand` at `scale`, in the
/// narrowest width that fits. A width can take `significand`'s type and still
/// refuse its digits or its scale, so a refusal moves on to the next width.
pub(crate) fn parquet_decimal(
    significand: i128,
    scale: u8,
) -> Result<ParquetVariant<'static, 'static>, String> {
    use parquet_variant::{VariantDecimal4, VariantDecimal8, VariantDecimal16};
    if let Ok(narrow) = i32::try_from(significand)
        && let Ok(decimal) = VariantDecimal4::try_new(narrow, scale)
    {
        return Ok(ParquetVariant::Decimal4(decimal));
    }
    if let Ok(narrow) = i64::try_from(significand)
        && let Ok(decimal) = VariantDecimal8::try_new(narrow, scale)
    {
        return Ok(ParquetVariant::Decimal8(decimal));
    }
    VariantDecimal16::try_new(significand, scale)
        .map(ParquetVariant::Decimal16)
        .map_err(|e| format!("cannot encode a variant decimal: {e}"))
}

/// The encoding has no unsigned types, so a `u64` becomes an `Int64` when it
/// fits and a decimal when it does not.
pub(crate) fn parquet_u64(value: u64) -> Result<ParquetVariant<'static, 'static>, String> {
    match i64::try_from(value) {
        Ok(value) => Ok(ParquetVariant::Int64(value)),
        Err(_) => parquet_decimal(value as i128, 0),
    }
}

/// The error a type with no Parquet variant counterpart produces.
pub(crate) fn unencodable_variant(type_string: &str) -> String {
    format!(
        "a VARIANT holding {type_string} cannot be encoded as a Parquet variant, which has no such type"
    )
}

/// The error two map keys rendering to one object field name produce.
pub(crate) fn duplicate_variant_key(key: &str, error: impl std::fmt::Display) -> String {
    format!(
        "cannot encode a VARIANT map: two keys name the same variant object field \
         '{key}' ({error}); a variant object's field names are strings, so an \
         integer key and the string of its digits collide"
    )
}

/// The error a map key that cannot name an object field produces.
pub(crate) fn unencodable_variant_key(type_string: &str) -> String {
    format!(
        "a VARIANT map keyed by {type_string} cannot be encoded: a variant object's field names are strings"
    )
}

/// Serialize the two buffers as the struct a table format stores them in.
pub(crate) fn serialize_variant_buffers<S: Serializer>(
    metadata: Vec<u8>,
    value: Vec<u8>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut variant = serializer.serialize_struct("Variant", 2)?;
    variant.serialize_field(METADATA_FIELD, &Bytes(metadata))?;
    variant.serialize_field(VALUE_FIELD, &Bytes(value))?;
    variant.end()
}

/// Serialize a `VARIANT` as a Parquet variant: a struct of the two binary
/// buffers, which is how Delta Lake and Iceberg store the type.
///
/// The reverse of [`deserialize_variant`]'s map branch. Deserialization can
/// choose its decoder from the data it is handed; serialization cannot, so the
/// encoding is a [`VariantFormat`] the caller picks.
///
/// [`VariantFormat`]: feldera_types::serde_with_context::serde_config::VariantFormat
pub(crate) fn serialize_variant<S>(value: &FlatVariant, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let (metadata, value) = crate::flat_variant::flat_variant_to_parquet(value).map_err(|e| {
        S::Error::custom(format!(
            "error serializing VARIANT to a Parquet variant: {e}"
        ))
    })?;
    serialize_variant_buffers(metadata, value, serializer)
}

/// The [Date] for a Parquet variant date, or an error if it is outside
/// the legal range.
pub(crate) fn legal_date(date: NaiveDate) -> Result<Date, String> {
    Date::legal_from_days(i64::from(date.to_epoch_days()))
        .ok_or_else(|| format!("date '{date}' is {DATE_RANGE}"))
}

/// The [Timestamp] for a Parquet variant timestamp, or an error if it is
/// outside the legal range.
pub(crate) fn legal_timestamp(timestamp: NaiveDateTime) -> Result<Timestamp, String> {
    Timestamp::legal_from_microseconds(timestamp.and_utc().timestamp_micros())
        .ok_or_else(|| format!("timestamp '{timestamp}' is {TIMESTAMP_RANGE}"))
}

/// The [TimestampTz] for a Parquet variant timestamp with time zone, or an
/// error if it is outside the legal range.
pub(crate) fn legal_timestamp_tz(timestamp: DateTime<Utc>) -> Result<TimestampTz, String> {
    TimestampTz::legal_from_microseconds(timestamp.timestamp_micros())
        .ok_or_else(|| format!("timestamp with time zone '{timestamp}' is {TIMESTAMP_RANGE}"))
}

#[cfg(test)]
#[expect(deprecated, reason = "parquet_variant has chrono types")]
mod test {
    use super::*;
    use crate::flat_variant::casts::decimal_payload;
    use crate::flat_variant::{TAG_DECIMAL, build_document_infallible, flat_variant_to_parquet};
    use crate::{Array, ByteArray, F32, F64, Map, SqlString, Time, Uuid};
    use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
    use feldera_types::serde_with_context::{DeserializeWithContext, SqlSerdeConfig};
    use parquet_variant::{VariantBuilder, VariantDecimal4, VariantDecimal8, VariantDecimal16};
    use std::collections::BTreeMap;

    /// Encode one value with the Parquet variant builder.
    fn encode(build: impl FnOnce(&mut VariantBuilder)) -> (Vec<u8>, Vec<u8>) {
        let mut builder = VariantBuilder::new();
        build(&mut builder);
        builder.finish()
    }

    fn decode(metadata: &[u8], value: &[u8]) -> FlatVariant {
        from_binary(metadata, value).unwrap()
    }

    fn scalar(value: ParquetVariant<'static, 'static>) -> FlatVariant {
        let (metadata, encoded) = encode(|b| b.append_value(value));
        decode(&metadata, &encoded)
    }

    fn string(s: &str) -> FlatVariant {
        FlatVariant::from(SqlString::from_ref(s))
    }

    /// A DECIMAL value with the given significand and scale, stored as is.
    fn decimal(significand: i128, scale: u8) -> FlatVariant {
        build_document_infallible(|w| w.scalar(TAG_DECIMAL, &decimal_payload(significand, scale)))
    }

    fn array(elements: Vec<FlatVariant>) -> FlatVariant {
        FlatVariant::from(Array::from(elements))
    }

    fn map<const N: usize>(entries: [(FlatVariant, FlatVariant); N]) -> FlatVariant {
        FlatVariant::from(Map::from(BTreeMap::from(entries)))
    }

    #[test]
    fn scalars_keep_their_types() {
        assert_eq!(scalar(ParquetVariant::Null), FlatVariant::variant_null());
        assert_eq!(scalar(ParquetVariant::BooleanTrue), FlatVariant::from(true));
        assert_eq!(
            scalar(ParquetVariant::BooleanFalse),
            FlatVariant::from(false)
        );
        assert_eq!(scalar(ParquetVariant::Int8(-5)), FlatVariant::from(-5i8));
        assert_eq!(
            scalar(ParquetVariant::Int16(-300)),
            FlatVariant::from(-300i16)
        );
        assert_eq!(
            scalar(ParquetVariant::Int32(70_000)),
            FlatVariant::from(70_000i32)
        );
        assert_eq!(
            scalar(ParquetVariant::Int64(9_000_000_000)),
            FlatVariant::from(9_000_000_000i64)
        );
        assert_eq!(
            scalar(ParquetVariant::Float(1.5f32)),
            FlatVariant::from(F32::new(1.5))
        );
        assert_eq!(
            scalar(ParquetVariant::Double(1.25f64)),
            FlatVariant::from(F64::new(1.25))
        );
        assert_eq!(scalar(ParquetVariant::String("hello")), string("hello"));
        assert_eq!(
            scalar(ParquetVariant::Binary(&[1, 2, 3])),
            FlatVariant::from(ByteArray::new(&[1, 2, 3]))
        );
        assert_eq!(
            scalar(ParquetVariant::Uuid(uuid::Uuid::from_bytes([7u8; 16]))),
            FlatVariant::from(Uuid::from_bytes([7u8; 16]))
        );
    }

    #[test]
    fn decimals_keep_their_scale() {
        assert_eq!(
            scalar(ParquetVariant::Decimal4(
                VariantDecimal4::try_new(12_345i32, 2u8).unwrap()
            )),
            decimal(12_345, 2)
        );
        assert_eq!(
            scalar(ParquetVariant::Decimal8(
                VariantDecimal8::try_new(-12_345_678_901i64, 4u8).unwrap()
            )),
            decimal(-12_345_678_901, 4)
        );
        assert_eq!(
            scalar(ParquetVariant::Decimal16(
                VariantDecimal16::try_new(123_456_789_012_345_678i128, 9u8).unwrap()
            )),
            decimal(123_456_789_012_345_678, 9)
        );
    }

    /// A decimal encodes in the narrowest width that holds both its digits and its scale,
    /// and fails only past 38 of either.
    #[test]
    fn decimals_encode_in_the_narrowest_width_that_holds_them() {
        let cases = [
            (
                (999_999_999, 9),
                Some(ParquetVariant::Decimal4(
                    VariantDecimal4::try_new(999_999_999, 9).unwrap(),
                )),
            ),
            // Fits an `i32`, but ten digits are too many for four bytes.
            (
                (1_500_000_000, 0),
                Some(ParquetVariant::Decimal8(
                    VariantDecimal8::try_new(1_500_000_000, 0).unwrap(),
                )),
            ),
            // Fits an `i32`, but a scale of 10 is too large for four bytes.
            (
                (1, 10),
                Some(ParquetVariant::Decimal8(
                    VariantDecimal8::try_new(1, 10).unwrap(),
                )),
            ),
            (
                (-5_000_000_000_000_000_000, 0),
                Some(ParquetVariant::Decimal16(
                    VariantDecimal16::try_new(-5_000_000_000_000_000_000, 0).unwrap(),
                )),
            ),
            (
                (1, 19),
                Some(ParquetVariant::Decimal16(
                    VariantDecimal16::try_new(1, 19).unwrap(),
                )),
            ),
            ((10i128.pow(38), 0), None),
            ((1, 39), None),
        ];
        for ((significand, scale), expected) in cases {
            let value = decimal(significand, scale);
            let encoded = flat_variant_to_parquet(&value).ok();
            let decoded = encoded
                .as_ref()
                .map(|(metadata, value)| ParquetVariant::try_new(metadata, value).unwrap());
            assert_eq!(decoded, expected, "{value:?}");
        }
    }

    #[test]
    fn dates_and_times_keep_their_types() {
        let date = NaiveDate::from_ymd_opt(2026, 9, 1).unwrap();
        assert_eq!(
            scalar(ParquetVariant::Date(date)),
            FlatVariant::from(Date::from_date(date))
        );

        let time = NaiveTime::from_hms_micro_opt(13, 45, 6, 123_456).unwrap();
        assert_eq!(
            scalar(ParquetVariant::Time(time)),
            FlatVariant::from(Time::from_time(time))
        );

        let naive: NaiveDateTime = date.and_hms_micro_opt(13, 45, 6, 123_456).unwrap();
        assert_eq!(
            scalar(ParquetVariant::TimestampNtzMicros(naive)),
            FlatVariant::from(Timestamp::from_microseconds(
                naive.and_utc().timestamp_micros()
            ))
        );
        assert_eq!(
            scalar(ParquetVariant::TimestampMicros(naive.and_utc())),
            FlatVariant::from(TimestampTz::from_microseconds(
                naive.and_utc().timestamp_micros()
            ))
        );
    }

    /// A nanosecond timestamp is the one lossy conversion: `Timestamp` holds
    /// microseconds.
    #[test]
    fn nanosecond_timestamps_truncate_to_microseconds() {
        let naive = NaiveDate::from_ymd_opt(2026, 9, 1)
            .unwrap()
            .and_hms_nano_opt(13, 45, 6, 123_456_789)
            .unwrap();
        assert_eq!(
            scalar(ParquetVariant::TimestampNtzNanos(naive)),
            FlatVariant::from(Timestamp::from_microseconds(
                naive.and_utc().timestamp_micros()
            ))
        );
        assert_eq!(
            scalar(ParquetVariant::TimestampNanos(naive.and_utc())),
            FlatVariant::from(TimestampTz::from_microseconds(
                naive.and_utc().timestamp_micros()
            ))
        );
    }

    /// The decoder rejects dates and timestamps outside the legal range.
    #[test]
    fn out_of_range_dates_and_timestamps_are_rejected() {
        let year_10000 = NaiveDate::from_ymd_opt(10000, 1, 1).unwrap();
        let year_0 = NaiveDate::from_ymd_opt(0, 12, 31)
            .unwrap()
            .and_hms_opt(23, 59, 59)
            .unwrap();
        let cases = [
            (
                ParquetVariant::Date(year_10000),
                "date '+10000-01-01' is outside the range 0001-01-01 to 9999-12-31",
            ),
            (
                ParquetVariant::TimestampNtzMicros(year_10000.and_hms_opt(0, 0, 0).unwrap()),
                "timestamp '+10000-01-01 00:00:00' is outside the range \
                 0001-01-01 00:00:00 to 9999-12-31 23:59:59.999999",
            ),
            (
                ParquetVariant::TimestampMicros(year_0.and_utc()),
                "timestamp with time zone '0000-12-31 23:59:59 UTC' is outside the range \
                 0001-01-01 00:00:00 to 9999-12-31 23:59:59.999999",
            ),
        ];
        for (value, message) in cases {
            let (metadata, encoded) = encode(|b| b.append_value(value));
            assert_eq!(from_binary(&metadata, &encoded).unwrap_err(), message);
        }
        let last = NaiveDate::from_ymd_opt(9999, 12, 31).unwrap();
        assert_eq!(
            scalar(ParquetVariant::Date(last)),
            FlatVariant::from(Date::from_date(last))
        );
    }

    #[test]
    fn objects_and_lists_nest() {
        let (metadata, value) = encode(|b| {
            let mut object = b.new_object();
            object.insert("i", 42i64);
            object.insert("s", "hello");
            {
                let mut list = object.new_list("l");
                list.append_value(1i64);
                {
                    let mut inner = list.new_object();
                    inner.insert("deep", true);
                    inner.finish();
                }
                list.finish();
            }
            object.finish();
        });

        assert_eq!(
            decode(&metadata, &value),
            map([
                (string("i"), FlatVariant::from(42i64)),
                (string("s"), string("hello")),
                (
                    string("l"),
                    array(vec![
                        FlatVariant::from(1i64),
                        map([(string("deep"), FlatVariant::from(true))]),
                    ])
                ),
            ])
        );
    }

    #[test]
    fn empty_containers_decode() {
        let (metadata, value) = encode(|b| {
            b.new_object().finish();
        });
        assert_eq!(decode(&metadata, &value), map([]));

        let (metadata, value) = encode(|b| {
            b.new_list().finish();
        });
        assert_eq!(decode(&metadata, &value), array(Vec::new()));
    }

    #[test]
    fn malformed_buffers_are_rejected() {
        let (metadata, value) = encode(|b| b.append_value(42i64));

        assert!(from_binary(&[], &value).is_err());
        assert!(from_binary(&metadata, &[]).is_err());
        assert!(from_binary(&metadata, &[0xff, 0xff, 0xff]).is_err());
        // An object's field ids do not resolve against an empty dictionary.
        let (_, object) = encode(|b| {
            let mut object = b.new_object();
            object.insert("a", 1i64);
            object.finish();
        });
        let (empty_metadata, _) = encode(|b| b.append_value(1i64));
        assert!(from_binary(&empty_metadata, &object).is_err());
    }

    /// Every value the mapping covers, for tests that need a broad sample.
    fn sample_variants() -> Vec<FlatVariant> {
        let date = NaiveDate::from_ymd_opt(2026, 9, 1).unwrap();
        let naive = date.and_hms_micro_opt(13, 45, 6, 123_456).unwrap();

        vec![
            FlatVariant::variant_null(),
            FlatVariant::from(true),
            FlatVariant::from(false),
            FlatVariant::from(-5i8),
            FlatVariant::from(-300i16),
            FlatVariant::from(70_000i32),
            FlatVariant::from(9_000_000_000i64),
            FlatVariant::from(F32::new(1.5)),
            FlatVariant::from(F64::new(1.25)),
            decimal(12_345, 2),
            decimal(-12_345_678_901, 4),
            decimal(170_141_183_460_469_231_731_687_303_715_884_105_i128, 9),
            string("hello"),
            FlatVariant::from(ByteArray::new(&[1, 2, 3])),
            FlatVariant::from(Uuid::from_bytes([7u8; 16])),
            FlatVariant::from(Date::from_date(date)),
            FlatVariant::from(Time::from_time(
                NaiveTime::from_hms_micro_opt(13, 45, 6, 123_456).unwrap(),
            )),
            FlatVariant::from(Timestamp::from_microseconds(
                naive.and_utc().timestamp_micros(),
            )),
            FlatVariant::from(TimestampTz::from_microseconds(
                naive.and_utc().timestamp_micros(),
            )),
            array(vec![FlatVariant::from(1i64), FlatVariant::variant_null()]),
            map([
                (string("a"), FlatVariant::from(1i64)),
                (string("b"), map([(string("c"), FlatVariant::from(true))])),
            ]),
            map([]),
            array(Vec::new()),
        ]
    }

    /// Encoding and decoding are inverses for every type the Parquet variant
    /// encoding holds.
    #[test]
    fn values_round_trip_through_the_binary_encoding() {
        for value in sample_variants() {
            let (metadata, encoded) = flat_variant_to_parquet(&value).unwrap();
            assert_eq!(
                from_binary(&metadata, &encoded).unwrap(),
                value,
                "round trip changed {value:?}"
            );
        }
    }

    /// The encoding has no unsigned types and no separate SQL NULL, so those
    /// values land on the documented substitutes rather than round-tripping.
    #[test]
    fn values_without_a_counterpart_are_widened() {
        let widened = |value: FlatVariant| {
            let (metadata, encoded) = flat_variant_to_parquet(&value).unwrap();
            from_binary(&metadata, &encoded).unwrap()
        };

        assert_eq!(widened(FlatVariant::from(200u8)), FlatVariant::from(200i16));
        assert_eq!(
            widened(FlatVariant::from(60_000u16)),
            FlatVariant::from(60_000i32)
        );
        assert_eq!(
            widened(FlatVariant::from(4_000_000_000u32)),
            FlatVariant::from(4_000_000_000i64)
        );
        assert_eq!(widened(FlatVariant::from(7u64)), FlatVariant::from(7i64));
        assert_eq!(
            widened(FlatVariant::from(u64::MAX)),
            decimal(u64::MAX as i128, 0)
        );
        // SQL NULL and the variant null share one encoding.
        assert_eq!(
            widened(FlatVariant::sql_null()),
            FlatVariant::variant_null()
        );
    }

    /// Types the encoding cannot express are rejected, not reshaped.
    #[test]
    fn values_with_no_encoding_are_rejected() {
        for value in [
            FlatVariant::from(crate::ShortInterval::from_microseconds(1)),
            FlatVariant::from(crate::LongInterval::from_months(1)),
            FlatVariant::from(crate::GeoPoint::new(1.0, 2.0)),
        ] {
            let error = flat_variant_to_parquet(&value).unwrap_err();
            assert!(
                error.contains("cannot be encoded as a Parquet variant"),
                "unexpected error for {value:?}: {error}"
            );
        }

        // A key JSON also refuses.
        let error =
            flat_variant_to_parquet(&map([(FlatVariant::from(true), FlatVariant::from(2i64))]))
                .unwrap_err();
        assert!(error.contains("field names are strings"), "{error}");
    }

    /// An integer map key renders as its digits, the way the JSON encoding
    /// renders it, so flipping a connector to the binary encoding does not
    /// start rejecting values it used to write.
    #[test]
    fn integer_map_keys_render_like_json() {
        let value = map([
            (FlatVariant::from(1i64), string("a")),
            (FlatVariant::from(-2i32), string("b")),
        ]);

        let (metadata, encoded) = flat_variant_to_parquet(&value).unwrap();
        assert_eq!(
            from_binary(&metadata, &encoded).unwrap(),
            map([(string("1"), string("a")), (string("-2"), string("b"))])
        );
        // Which is what the JSON encoding does with the same value.
        assert_eq!(value.to_json_string().unwrap(), r#"{"-2":"b","1":"a"}"#);
    }

    /// Wrap `child` in a one-element variant array.
    fn wrap_array(child: &[u8]) -> Vec<u8> {
        let data_size = child.len();
        let offset_size: usize = match data_size {
            0..=0xFF => 1,
            0x100..=0xFFFF => 2,
            0x1_0000..=0xFF_FFFF => 3,
            _ => 4,
        };
        let mut out = vec![(((offset_size - 1) as u8) << 2) | 3, 1u8];
        out.extend_from_slice(&0u32.to_le_bytes()[..offset_size]);
        out.extend_from_slice(&(data_size as u32).to_le_bytes()[..offset_size]);
        out.extend_from_slice(child);
        out
    }

    /// `depth` nested single-element arrays around a variant null.
    fn nested_arrays(depth: usize) -> (Vec<u8>, Vec<u8>) {
        // Empty dictionary: version 1, unsorted, 1-byte offsets, no entries.
        let metadata = vec![0x01, 0x00, 0x00];
        let mut value = vec![0x00];
        for _ in 0..depth {
            value = wrap_array(&value);
        }
        (metadata, value)
    }

    /// Nesting within the limit decodes.
    #[test]
    fn nesting_within_the_limit_decodes() {
        let (metadata, value) = nested_arrays(MAX_VARIANT_DEPTH - 1);
        assert!(from_binary(&metadata, &value).is_ok());
    }

    /// Nesting past the limit is an error, not a crash.
    ///
    /// `parquet_variant` validates by recursing once per level with no cap, so
    /// without the check 1000 levels - under 6 KB of input - overflowed the
    /// stack and aborted the process, which no error handler can catch.
    #[test]
    fn nesting_past_the_limit_is_rejected() {
        for depth in [MAX_VARIANT_DEPTH + 1, 1000] {
            let (metadata, value) = nested_arrays(depth);
            assert!(
                value.len() < 6_000,
                "{depth} levels is {} bytes",
                value.len()
            );
            let error = from_binary(&metadata, &value).unwrap_err();
            assert!(error.contains("nested more than"), "{error}");
        }
    }

    /// The encoder is bounded too, so a value built in memory cannot take
    /// the process down on the way out.
    #[test]
    fn encoding_past_the_limit_is_rejected() {
        let mut value = FlatVariant::variant_null();
        for _ in 0..MAX_VARIANT_DEPTH + 1 {
            value = array(vec![value]);
        }

        let error = flat_variant_to_parquet(&value).unwrap_err();
        assert!(error.contains("nested more than"), "{error}");
    }

    /// A variant object's field names are strings, so an integer key and the
    /// string of its digits name the same field. The builder is otherwise
    /// last-write-wins, which drops one entry with no error.
    #[test]
    fn colliding_map_keys_are_rejected() {
        let value = map([
            (FlatVariant::from(1i64), string("int")),
            (string("1"), string("string")),
        ]);

        let error = flat_variant_to_parquet(&value).unwrap_err();
        assert!(error.contains("two keys name the same"), "{error}");
    }

    /// Distinct keys still encode.
    #[test]
    fn distinct_map_keys_encode() {
        let value = map([
            (FlatVariant::from(1i64), string("int")),
            (string("2"), string("string")),
        ]);
        assert!(flat_variant_to_parquet(&value).is_ok());
    }

    /// Feed the visitor one map, the way an Arrow struct column reaches it.
    fn deserialize_struct(fields: &[(&str, &[u8])]) -> Result<FlatVariant, String> {
        use serde::de::value::{Error, MapDeserializer};

        let entries = fields
            .iter()
            .map(|(name, bytes)| (*name, serde_bytes_value(bytes)));
        let deserializer = MapDeserializer::<_, Error>::new(entries);
        deserialize_variant(deserializer).map_err(|e| e.to_string())
    }

    /// A byte string that survives `MapDeserializer`.
    fn serde_bytes_value(
        bytes: &[u8],
    ) -> serde::de::value::SeqDeserializer<
        std::iter::Copied<std::slice::Iter<'_, u8>>,
        serde::de::value::Error,
    > {
        serde::de::value::SeqDeserializer::new(bytes.iter().copied())
    }

    /// The two branches a real third-party table is most likely to hit.
    #[test]
    fn shredded_and_unknown_fields_are_named() {
        let (metadata, value) = encode(|b| b.append_value(42i64));

        let error = deserialize_struct(&[
            ("metadata", &metadata),
            ("value", &value),
            ("typed_value", &[0u8]),
        ])
        .unwrap_err();
        assert!(error.contains("shredded"), "{error}");
        assert!(error.contains("unshredded variant"), "{error}");

        let error =
            deserialize_struct(&[("metadata", &metadata), ("surprise", &value)]).unwrap_err();
        assert!(error.contains("unexpected field 'surprise'"), "{error}");
        assert!(error.contains("binary fields"), "{error}");

        // A well-formed pair still decodes through the same path.
        assert_eq!(
            deserialize_struct(&[("metadata", &metadata), ("value", &value)]).unwrap(),
            FlatVariant::from(42i64)
        );

        // And a missing buffer is named.
        let error = deserialize_struct(&[("metadata", &metadata)]).unwrap_err();
        assert!(error.contains("missing its 'value' field"), "{error}");
    }

    /// Parse `json` the way a connector reads a `VARIANT` column.
    fn parse_column(json: &str) -> Result<FlatVariant, String> {
        let mut de = serde_json::Deserializer::from_str(json);
        <FlatVariant as DeserializeWithContext<SqlSerdeConfig, FlatVariant>>::deserialize_with_context(
            &mut de,
            &SqlSerdeConfig::default(),
        )
        .map_err(|e| e.to_string())
    }

    /// A JSON deserializer reaches the same visitor, and a `VARIANT` column
    /// written as a JSON string must still parse exactly as before.
    #[test]
    fn json_strings_still_parse() {
        assert_eq!(
            parse_column(r#""{\"a\": 1}""#).unwrap(),
            map([(string("a"), FlatVariant::from(1u64))])
        );
        assert_eq!(parse_column(r#""true""#).unwrap(), FlatVariant::from(true));
        assert_eq!(
            parse_column(r#""null""#).unwrap(),
            FlatVariant::variant_null()
        );

        // A JSON value that is not a string is still rejected; only the
        // wording of the error changed.
        let error = parse_column(r#"{"a": 1}"#).unwrap_err();
        assert!(error.contains("unexpected field 'a'"), "{error}");
        assert!(parse_column("[1]").is_err());
    }

    /// serde_json with `arbitrary_precision` reports a number outside `u64` as
    /// a one-entry map with a private key, which must not be mistaken for a
    /// Parquet variant.
    #[test]
    fn arbitrary_precision_numbers_are_not_parquet_variants() {
        let expected = decimal(20_000_000_000_000_000_000i128, 0);
        // Inside a JSON string, which is what `JsonString` names.
        assert_eq!(parse_column(r#""20000000000000000000""#).unwrap(), expected);
        // As a bare JSON number, which the visitor accepts for the same reason
        // it accepts a bare `123`.
        assert_eq!(parse_column("20000000000000000000").unwrap(), expected);
    }
}

/// Round trips a large volume of JSON through the binary encoding.
///
/// The other tests pin a fixed handful of values. Real JSON is where the
/// shapes that break an encoder live: documents past the 1-, 2- and 4-byte
/// offset widths, objects past 255 fields, keys that sort differently as text
/// than as bytes, numbers at the edge of every width.
///
/// The property is the user-visible one: what goes into a `VARIANT` comes back
/// out. It is checked on the JSON rendering rather than on `FlatVariant` equality,
/// because the encoding has no unsigned types, so a JSON `1` legitimately
/// returns as `BigInt` rather than the `UBigInt` it parsed as.
#[cfg(test)]
mod json_round_trip {
    use super::*;
    use proptest::prelude::*;
    use serde_json::Value;

    /// `json` -> `FlatVariant` -> binary -> `FlatVariant` -> `json`. Returns the
    /// two renderings for comparison.
    fn round_trip(json: &str) -> Result<(String, String), String> {
        let variant = from_json(json)?;
        let before = variant.to_json_string().map_err(|e| e.to_string())?;

        let (metadata, value) = crate::flat_variant::flat_variant_to_parquet(&variant)?;
        let after = from_binary(&metadata, &value)?
            .to_json_string()
            .map_err(|e| e.to_string())?;

        Ok((before, after))
    }

    fn assert_round_trips(json: &str) {
        match round_trip(json) {
            Ok((before, after)) => {
                assert_eq!(before, after, "FlatVariant changed:\n{json}");
            }
            Err(e) => panic!("round trip failed: {e}\n{json}"),
        }
    }

    /// Arbitrary JSON, nested.
    fn json_value() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::Bool),
            any::<i64>().prop_map(|v| Value::Number(v.into())),
            any::<u64>().prop_map(|v| Value::Number(v.into())),
            (-1.0e12f64..1.0e12).prop_map(|v| serde_json::Number::from_f64(v)
                .map(Value::Number)
                .unwrap_or(Value::Null)),
            "[^\\p{Cc}]{0,24}".prop_map(Value::String),
        ];
        leaf.prop_recursive(5, 512, 8, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..8).prop_map(Value::Array),
                prop::collection::btree_map("[^\\p{Cc}]{1,16}", inner, 0..8)
                    .prop_map(|m| Value::Object(m.into_iter().collect())),
            ]
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn generated_json_round_trips(value in json_value()) {
            assert_round_trips(&serde_json::to_string(&value).unwrap());
        }
    }

    /// Round trip a real corpus of newline-delimited JSON.
    ///
    /// Generated JSON explores shapes; a corpus explores what people actually
    /// write. Point `FELDERA_VARIANT_CORPUS` at a file or a directory of
    /// `.json`, `.jsonl` or `.json.gz` files, such as a JSONBench bluesky
    /// dump (`s3://clickhouse-public-datasets/bluesky`, which
    /// `python/tests/workloads/test_jsonbench.py` caches under
    /// `/mnt/data/jsonbench`) or a gharchive hour. `FELDERA_VARIANT_CORPUS_LINES`
    /// caps the number of records.
    ///
    /// Unset, the test does nothing: the data is far too large to check in,
    /// and CI should not depend on a download.
    ///
    /// Run against two gharchive hours either side of GitHub's schema
    /// changes (`2015-01-01-15` and `2024-06-01-12`): 251,253 records,
    /// 570 MiB of JSON, no mismatch.
    #[test]
    fn corpus_json_round_trips() {
        use std::io::BufRead;

        let Ok(path) = std::env::var("FELDERA_VARIANT_CORPUS") else {
            eprintln!(
                "set FELDERA_VARIANT_CORPUS to a file or directory of newline-delimited JSON \
                 to run this"
            );
            return;
        };
        let limit: usize = std::env::var("FELDERA_VARIANT_CORPUS_LINES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(usize::MAX);

        let path = std::path::Path::new(&path);
        let mut files: Vec<std::path::PathBuf> = if path.is_dir() {
            std::fs::read_dir(path)
                .unwrap()
                .filter_map(|entry| Some(entry.ok()?.path()))
                .filter(|p| {
                    let name = p.to_string_lossy();
                    name.ends_with(".json") || name.ends_with(".jsonl") || name.ends_with(".gz")
                })
                .collect()
        } else {
            vec![path.to_path_buf()]
        };
        files.sort();
        assert!(
            !files.is_empty(),
            "no corpus files under {}",
            path.display()
        );

        let started = std::time::Instant::now();
        let (mut records, mut bytes, mut rendered) = (0usize, 0usize, 0usize);

        for file in &files {
            let handle = std::fs::File::open(file).unwrap();
            let reader: Box<dyn std::io::Read> = if file.to_string_lossy().ends_with(".gz") {
                Box::new(flate2::read::MultiGzDecoder::new(handle))
            } else {
                Box::new(handle)
            };

            for (line_number, line) in std::io::BufReader::new(reader).lines().enumerate() {
                if records >= limit {
                    break;
                }
                let line = line.unwrap();
                if line.trim().is_empty() {
                    continue;
                }

                match round_trip(&line) {
                    Ok((before, after)) => {
                        assert_eq!(
                            before,
                            after,
                            "FlatVariant changed at {}:{}",
                            file.display(),
                            line_number + 1
                        );
                        rendered += before.len();
                    }
                    Err(e) => panic!(
                        "round trip failed at {}:{}: {e}\n{}",
                        file.display(),
                        line_number + 1,
                        &line[..line.len().min(400)]
                    ),
                }
                records += 1;
                bytes += line.len();
            }
        }

        let elapsed = started.elapsed();
        eprintln!(
            "{records} records from {} file(s): {:.1} MiB in, {:.1} MiB re-rendered, \
             {:.1}s ({:.1} MiB/s)",
            files.len(),
            bytes as f64 / (1 << 20) as f64,
            rendered as f64 / (1 << 20) as f64,
            elapsed.as_secs_f64(),
            bytes as f64 / (1 << 20) as f64 / elapsed.as_secs_f64().max(f64::EPSILON),
        );
        assert!(records > 0, "corpus produced no records");
    }

    /// Documents that cross the encoding's width boundaries, which a small
    /// generated value never reaches: the offset table widens at 256 and
    /// 65536 bytes, and an object or array past 255 entries switches to a
    /// 4-byte count.
    #[test]
    fn wide_documents_round_trip() {
        for count in [1, 255, 256, 300, 4096] {
            let array: Vec<Value> = (0..count).map(|i| Value::from(i as i64)).collect();
            assert_round_trips(&serde_json::to_string(&Value::Array(array)).unwrap());

            let object: serde_json::Map<String, Value> = (0..count)
                .map(|i| (format!("field_{i:06}"), Value::from(i as i64)))
                .collect();
            assert_round_trips(&serde_json::to_string(&Value::Object(object)).unwrap());
        }

        // Past 64 KB, which widens the offsets again.
        let big = Value::Array(
            (0..2000)
                .map(|i| Value::String(format!("{i:0>40}")))
                .collect(),
        );
        assert_round_trips(&serde_json::to_string(&big).unwrap());
    }
}
