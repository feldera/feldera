//! FlatVariant: a flat-buffer implementation of the SQL VARIANT type.
//!
//! One contiguous byte buffer holds an entire VARIANT document; sub-values
//! are ranges into the shared buffer. Compared to a recursive enum over
//! `Arc<BTreeMap>`/`Arc<Vec>`, building a value from
//! JSON is a linear buffer write, rkyv serialization is one bulk write,
//! deserialization is one allocation plus a memcpy, drop is a single
//! dealloc, and, because the encoding is canonical (map keys are stored
//! sorted), equality is a memcmp except through float payloads.
//!
//! This is the default representation of the SQL VARIANT type.
//!
//! # Encoding
//!
//! Every encoded value is `[tag: u8][body]` and is self-contained: a
//! sub-slice covering one value is itself a valid encoded value. The tag
//! order is the type rank, so the type-rank part of Ord is a byte compare.
//!
//! Scalar bodies are fixed-width little-endian; String/Binary bodies are raw
//! bytes (length implied by the value extent). Containers:
//!
//! ```text
//! Array:  [count: u32][end_i: u32 x count][children's encodings, concatenated]
//! Map:    [count: u32][key_end_i: u32 x count][val_end_i: u32 x count]
//!         [keys' encodings, concatenated][values' encodings, concatenated]
//! ```
//!
//! `end_i` is the cumulative END of element i relative to the start of its
//! payload area: element i occupies `[end_{i-1}, end_i)` with `end_{-1} = 0`,
//! giving O(1) element access and O(log n) map lookup. Map keys are complete
//! encoded values (a value of any type can be a key) stored sorted ascending,
//! which makes the encoding canonical: byte equality implies value equality.
//! The reverse holds except through float payloads (negative zero and NaN
//! compare equal across different bit patterns), so `Eq` uses a memcmp fast
//! path with a structural fallback and `Hash` delegates float payloads to
//! the `F32`/`F64` wrappers.

#[doc(hidden)]
pub mod casts;
pub mod functions;

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use casts::type_string;
use dbsp::algebra::{F32, F64};
use feldera_fxp::DynamicDecimal;
use feldera_macros::IsNone;
use feldera_types::format::json::to_json_string;
use feldera_types::serde_with_context::serde_config::VariantFormat;
use feldera_types::serde_with_context::{
    DeserializeWithContext, SerializeWithContext, SqlSerdeConfig,
};
use rkyv::ser::{ScratchSpace, Serializer as RkyvSerializer};
use rkyv::vec::{ArchivedVec, VecResolver};
use serde::de::{self, DeserializeSeed, IntoDeserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use size_of::SizeOf;
use std::borrow::Cow;

use crate::variant_binary::{legal_date, legal_timestamp, legal_timestamp_tz};
use crate::{
    ByteArray, Date, LongInterval, ShortInterval, SqlString, Time, Timestamp, TimestampTz, Uuid,
};

// The numeric tag order defines the type rank used by Ord and the sorted
// map-key order. Reordering or renumbering tags changes the persisted
// encoding.
pub(crate) const TAG_SQL_NULL: u8 = 0;
pub(crate) const TAG_VARIANT_NULL: u8 = 1;
pub(crate) const TAG_BOOLEAN: u8 = 2;
pub(crate) const TAG_TINYINT: u8 = 3;
pub(crate) const TAG_SMALLINT: u8 = 4;
pub(crate) const TAG_INT: u8 = 5;
pub(crate) const TAG_BIGINT: u8 = 6;
pub(crate) const TAG_UTINYINT: u8 = 7;
pub(crate) const TAG_USMALLINT: u8 = 8;
pub(crate) const TAG_UINT: u8 = 9;
pub(crate) const TAG_UBIGINT: u8 = 10;
pub(crate) const TAG_REAL: u8 = 11;
pub(crate) const TAG_DOUBLE: u8 = 12;
pub(crate) const TAG_DECIMAL: u8 = 13;
pub(crate) const TAG_STRING: u8 = 14;
pub(crate) const TAG_DATE: u8 = 15;
pub(crate) const TAG_TIME: u8 = 16;
pub(crate) const TAG_TIMESTAMP: u8 = 17;
pub(crate) const TAG_SHORT_INTERVAL: u8 = 18;
pub(crate) const TAG_LONG_INTERVAL: u8 = 19;
pub(crate) const TAG_BINARY: u8 = 20;
pub(crate) const TAG_GEO_POINT: u8 = 21;
pub(crate) const TAG_UUID: u8 = 22;
pub(crate) const TAG_ARRAY: u8 = 23;
pub(crate) const TAG_MAP: u8 = 24;
pub(crate) const TAG_TIMESTAMP_TZ: u8 = 25;

// The type

/// The Rust type of a SQL `VARIANT` value.
pub type SqlVariant = FlatVariant;

/// A SQL VARIANT value stored as one flat, canonically encoded byte buffer.
///
/// Cloning bumps a refcount; sub-value access (`index_from_one`,
/// `index_string`)
/// returns views into the shared buffer without copying the subtree.
///
/// # Examples
///
/// Values are built from JSON or from native values via `From`:
///
/// ```
/// use feldera_sqllib::FlatVariant;
///
/// let doc: FlatVariant = serde_json::from_str(r#"{"user": {"id": 5}}"#).unwrap();
/// assert_eq!(doc.index_string("user").index_string("id"), FlatVariant::from(5u64));
/// assert_eq!(doc.to_json_string().unwrap(), r#"{"user":{"id":5}}"#);
/// ```
#[derive(Clone, IsNone)]
pub struct FlatVariant {
    buf: Arc<[u8]>,
    start: u32,
    len: u32,
}

impl FlatVariant {
    /// Wrap a complete encoded document.
    ///
    /// The bytes must be a valid encoding (produced by this module); no
    /// validation is performed beyond non-emptiness.
    pub(crate) fn from_bytes(bytes: &[u8]) -> Self {
        assert!(!bytes.is_empty(), "encoded value cannot be empty");
        FlatVariant {
            buf: Arc::from(bytes),
            start: 0,
            len: bytes.len().try_into().expect("no more than 4 GB of data"),
        }
    }

    #[inline]
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.buf[self.start as usize..(self.start + self.len) as usize]
    }

    /// A sub-value sharing this value's buffer; `range` is relative to
    /// `self.as_bytes()`.
    fn subvalue(&self, range: Range<usize>) -> FlatVariant {
        debug_assert!(range.start < self.len as usize);
        debug_assert!(range.end <= self.len as usize);
        debug_assert!(range.end > range.start);
        FlatVariant {
            buf: self.buf.clone(),
            start: self.start + range.start as u32,
            len: (range.end - range.start) as u32,
        }
    }

    /// Returns `true` if `self` and `other` are the same value, not only equal ones: one is a
    /// clone of the other.
    ///
    /// # Examples
    ///
    /// ```
    /// use feldera_sqllib::FlatVariant;
    ///
    /// let value: FlatVariant = serde_json::from_str("[1, 2]").unwrap();
    /// assert!(value.ptr_eq(&value.clone()));
    /// assert!(!value.ptr_eq(&serde_json::from_str("[1, 2]").unwrap()));
    /// ```
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.buf, &other.buf) && self.start == other.start && self.len == other.len
    }

    /// The SQL NULL value.
    ///
    /// # Examples
    ///
    /// ```
    /// use feldera_sqllib::FlatVariant;
    ///
    /// assert_eq!(FlatVariant::sql_null(), FlatVariant::default());
    /// assert_eq!(FlatVariant::sql_null().to_json_string().unwrap(), "null");
    /// ```
    pub fn sql_null() -> FlatVariant {
        static NULL: OnceLock<Arc<[u8]>> = OnceLock::new();
        let buf = NULL.get_or_init(|| Arc::from([TAG_SQL_NULL])).clone();
        FlatVariant {
            buf,
            start: 0,
            len: 1,
        }
    }

    /// The JSON null value.
    ///
    /// # Examples
    ///
    /// A JSON null is a value of its own, distinct from the SQL NULL:
    ///
    /// ```
    /// use feldera_sqllib::FlatVariant;
    ///
    /// let null: FlatVariant = serde_json::from_str("null").unwrap();
    /// assert_eq!(null, FlatVariant::variant_null());
    /// assert_ne!(null, FlatVariant::sql_null());
    /// ```
    pub fn variant_null() -> FlatVariant {
        static NULL: OnceLock<Arc<[u8]>> = OnceLock::new();
        let buf = NULL.get_or_init(|| Arc::from([TAG_VARIANT_NULL])).clone();
        FlatVariant {
            buf,
            start: 0,
            len: 1,
        }
    }

    /// The SQL value of an array element or a map value: `None` for a SQL NULL.
    pub(crate) fn sql_value(self) -> Option<FlatVariant> {
        (self.as_bytes()[0] != TAG_SQL_NULL).then_some(self)
    }

    /// Map lookup by string key; missing key or non-map yields SqlNull.
    /// The result shares the buffer instead of cloning the subtree.
    ///
    /// # Examples
    ///
    /// ```
    /// use feldera_sqllib::FlatVariant;
    ///
    /// let doc: FlatVariant = serde_json::from_str(r#"{"a": 1}"#).unwrap();
    /// assert_eq!(doc.index_string("a"), FlatVariant::from(1u64));
    /// assert_eq!(doc.index_string("missing"), FlatVariant::sql_null());
    /// ```
    pub fn index_string<I: AsRef<str>>(&self, index: I) -> FlatVariant {
        let bytes = self.as_bytes();
        if bytes[0] != TAG_MAP {
            return FlatVariant::sql_null();
        }
        let key = index.as_ref();
        match self.find_key_by(|encoded| cmp_with_string_key(encoded, key)) {
            Some(i) => self.subvalue(Container::new(bytes).map_value(i)),
            None => FlatVariant::sql_null(),
        }
    }

    /// VARIANT indexing: 1-based array access with numeric key coercion,
    /// map lookup by exact key, None otherwise.
    ///
    /// # Examples
    ///
    /// ```
    /// use feldera_sqllib::FlatVariant;
    ///
    /// let arr: FlatVariant = serde_json::from_str("[10, 20, 30]").unwrap();
    /// // SQL array indexes start at 1.
    /// assert_eq!(arr.index_from_one(&FlatVariant::from(1i32)), Some(FlatVariant::from(10u64)));
    /// assert_eq!(arr.index_from_one(&FlatVariant::from(9i32)), None);
    /// ```
    pub fn index_from_one(&self, index: &FlatVariant) -> Option<FlatVariant> {
        let bytes = self.as_bytes();
        match bytes[0] {
            TAG_ARRAY => {
                let i = index.as_isize()?;
                let c = Container::new(bytes);
                // SQL uses 1-based indexing.
                let i = usize::try_from(i - 1).ok()?;
                (i < c.count).then(|| self.subvalue(c.element(i)))
            }
            TAG_MAP => self
                .find_key(index.as_bytes())
                .map(|i| self.subvalue(Container::new(bytes).map_value(i))),
            _ => None,
        }
    }

    /// Binary search the sorted key area of a map for an encoded key.
    fn find_key(&self, probe: &[u8]) -> Option<usize> {
        self.find_key_by(|encoded| cmp_values(encoded, probe))
    }

    /// Binary search the sorted key area of a map with `cmp`, which compares
    /// an encoded key against the probe.
    fn find_key_by(&self, cmp: impl Fn(&[u8]) -> Ordering) -> Option<usize> {
        let bytes = self.as_bytes();
        let c = Container::new(bytes);
        let mut lo = 0usize;
        let mut hi = c.count;
        while lo < hi {
            let mid = lo.midpoint(hi);
            match cmp(&bytes[c.element(mid)]) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    /// Integer value of a numeric scalar, for 1-based array indexing.
    fn as_isize(&self) -> Option<isize> {
        let b = self.as_bytes();
        let p = &b[1..];
        Some(match b[0] {
            TAG_TINYINT => (p[0] as i8) as isize,
            TAG_SMALLINT => i16::from_le_bytes(payload_array(p)) as isize,
            TAG_INT => i32::from_le_bytes(payload_array(p)) as isize,
            TAG_BIGINT => i64::from_le_bytes(payload_array(p)) as isize,
            TAG_UTINYINT => p[0] as isize,
            TAG_USMALLINT => u16::from_le_bytes(payload_array(p)) as isize,
            TAG_UINT => u32::from_le_bytes(payload_array(p)) as isize,
            TAG_UBIGINT => isize::try_from(u64::from_le_bytes(payload_array(p))).ok()?,
            _ => return None,
        })
    }

    /// The canonical JSON text of this value.
    ///
    /// # Examples
    ///
    /// ```
    /// use feldera_sqllib::FlatVariant;
    ///
    /// let doc: FlatVariant = serde_json::from_str(r#"{ "b" : 1, "a" : [true] }"#).unwrap();
    /// assert_eq!(doc.to_json_string().unwrap(), r#"{"a":[true],"b":1}"#);
    /// ```
    pub fn to_json_string(&self) -> Result<String, Box<dyn std::error::Error>> {
        Ok(to_json_string(self)?)
    }
}

impl Default for FlatVariant {
    fn default() -> Self {
        FlatVariant::sql_null()
    }
}

impl PartialEq for FlatVariant {
    fn eq(&self, other: &Self) -> bool {
        eq_values(self.as_bytes(), other.as_bytes())
    }
}

impl Eq for FlatVariant {}

impl Ord for FlatVariant {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_values(self.as_bytes(), other.as_bytes())
    }
}

impl PartialOrd for FlatVariant {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Hash for FlatVariant {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_value(self.as_bytes(), state);
    }
}

impl fmt::Debug for FlatVariant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("FlatVariant").field(&Decoded(self)).finish()
    }
}

/// One encoded value, rendered as its tag and payload.
///
/// A wrapper rather than a plain function so that containers nest through
/// `debug_list`/`debug_map`, which is what gives `{:#?}` its indentation.
struct Decoded<'a>(&'a FlatVariant);

impl fmt::Debug for Decoded<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use crate::flat_variant::casts::FVRef;

        let value = self.0;
        let bytes = value.as_bytes();
        match crate::flat_variant::casts::view(bytes) {
            FVRef::SqlNull => f.write_str("SqlNull"),
            FVRef::VariantNull => f.write_str("VariantNull"),
            FVRef::Boolean(x) => f.debug_tuple("Boolean").field(&x).finish(),
            FVRef::TinyInt(x) => f.debug_tuple("TinyInt").field(&x).finish(),
            FVRef::SmallInt(x) => f.debug_tuple("SmallInt").field(&x).finish(),
            FVRef::Int(x) => f.debug_tuple("Int").field(&x).finish(),
            FVRef::BigInt(x) => f.debug_tuple("BigInt").field(&x).finish(),
            FVRef::UTinyInt(x) => f.debug_tuple("UTinyInt").field(&x).finish(),
            FVRef::USmallInt(x) => f.debug_tuple("USmallInt").field(&x).finish(),
            FVRef::UInt(x) => f.debug_tuple("UInt").field(&x).finish(),
            FVRef::UBigInt(x) => f.debug_tuple("UBigInt").field(&x).finish(),
            FVRef::Real(x) => f.debug_tuple("Real").field(&x).finish(),
            FVRef::Double(x) => f.debug_tuple("Double").field(&x).finish(),
            FVRef::Decimal(significand, scale) => f
                .debug_tuple("Decimal")
                .field(&DynamicDecimal::new(significand, scale))
                .finish(),
            FVRef::String(x) => f.debug_tuple("String").field(&x).finish(),
            FVRef::Date(x) => f.debug_tuple("Date").field(&x).finish(),
            FVRef::Time(x) => f.debug_tuple("Time").field(&x).finish(),
            FVRef::Timestamp(x) => f.debug_tuple("Timestamp").field(&x).finish(),
            FVRef::TimestampTz(x) => f.debug_tuple("TimestampTz").field(&x).finish(),
            FVRef::ShortInterval(x) => f.debug_tuple("ShortInterval").field(&x).finish(),
            FVRef::LongInterval(x) => f.debug_tuple("LongInterval").field(&x).finish(),
            FVRef::Binary(x) => f.debug_tuple("Binary").field(&x).finish(),
            FVRef::GeoPoint(x) => f.debug_tuple("GeoPoint").field(&x).finish(),
            FVRef::Uuid(x) => f.debug_tuple("Uuid").field(&x).finish(),
            FVRef::Array => {
                let c = Container::new(bytes);
                let mut list = f.debug_list();
                for i in 0..c.count {
                    list.entry(&Decoded(&value.subvalue(c.element(i))));
                }
                list.finish()
            }
            FVRef::Map => {
                let c = Container::new(bytes);
                let mut map = f.debug_map();
                for i in 0..c.count {
                    map.entry(
                        &Decoded(&value.subvalue(c.element(i))),
                        &Decoded(&value.subvalue(c.map_value(i))),
                    );
                }
                map.finish()
            }
        }
    }
}

impl SizeOf for FlatVariant {
    fn size_of_children(&self, context: &mut size_of::Context) {
        // The Arc impl deduplicates by pointer, so sub-values sharing one
        // document buffer count it once per context.
        self.buf.size_of_children(context);
    }
}

// Container access

/// Read access to one encoded array or map: the child count, the range of
/// each element or key, and the range of each map value, all resolved
/// through the end-offset tables in O(1) per child.
pub(crate) struct Container<'a> {
    body: &'a [u8],
    pub(crate) count: usize,
    is_map: bool,
}

#[inline]
fn read_u32(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(payload_array(&bytes[at..at + 4]))
}

impl<'a> Container<'a> {
    /// `value` is one complete encoded value with an Array or Map tag.
    pub(crate) fn new(value: &'a [u8]) -> Self {
        let is_map = match value[0] {
            TAG_ARRAY => false,
            TAG_MAP => true,
            tag => panic!("not a container tag: {tag}"),
        };
        let body = &value[1..];
        let count = read_u32(body, 0) as usize;
        Container {
            body,
            count,
            is_map,
        }
    }

    /// Offset-table entry `i` of table 0 (elements or keys) or 1 (map values).
    #[inline]
    fn end(&self, table: usize, i: usize) -> usize {
        read_u32(self.body, 4 + (table * self.count + i) * 4) as usize
    }

    #[inline]
    fn payload_base(&self) -> usize {
        4 + (if self.is_map { 2 } else { 1 }) * self.count * 4
    }

    /// Range of element `i` (array) or key `i` (map), relative to the start
    /// of the complete value (including its tag byte).
    pub(crate) fn element(&self, i: usize) -> Range<usize> {
        debug_assert!(i < self.count);
        let base = self.payload_base();
        let start = if i == 0 { 0 } else { self.end(0, i - 1) };
        // +1 converts from body-relative to value-relative.
        1 + base + start..1 + base + self.end(0, i)
    }

    /// Range of map value `i`, relative to the start of the complete value.
    pub(crate) fn map_value(&self, i: usize) -> Range<usize> {
        debug_assert!(self.is_map && i < self.count);
        let keys_total = if self.count == 0 {
            0
        } else {
            self.end(0, self.count - 1)
        };
        let base = self.payload_base() + keys_total;
        let start = if i == 0 { 0 } else { self.end(1, i - 1) };
        1 + base + start..1 + base + self.end(1, i)
    }
}

// Comparison and hashing over encoded bytes

#[inline]
fn f32_at(b: &[u8], at: usize) -> F32 {
    F32::new(f32::from_le_bytes(payload_array(&b[at..at + 4])))
}

#[inline]
fn f64_at(b: &[u8], at: usize) -> F64 {
    F64::new(f64::from_le_bytes(payload_array(&b[at..at + 8])))
}

/// `cmp_values` against a string key without materializing the key's
/// encoding: tag rank first, then payload bytes (str Ord is bytewise).
fn cmp_with_string_key(encoded: &[u8], key: &str) -> Ordering {
    match encoded[0].cmp(&TAG_STRING) {
        Ordering::Equal => encoded[1..].cmp(key.as_bytes()),
        rank => rank,
    }
}

/// Total order over two complete encoded values: tag rank first, then
/// payload. This is the storage order backing Ord, sorted map keys, and
/// map lookup, not SQL comparison semantics: decimals order
/// lexicographically by (significand, scale) rather than numerically, and
/// floats use the F32/F64 total order.
pub(crate) fn cmp_values(a: &[u8], b: &[u8]) -> Ordering {
    let (ta, tb) = (a[0], b[0]);
    if ta != tb {
        return ta.cmp(&tb);
    }
    let (pa, pb) = (&a[1..], &b[1..]);
    match ta {
        TAG_SQL_NULL | TAG_VARIANT_NULL => Ordering::Equal,
        TAG_TINYINT => (pa[0] as i8).cmp(&(pb[0] as i8)),
        TAG_SMALLINT => {
            i16::from_le_bytes(payload_array(pa)).cmp(&i16::from_le_bytes(payload_array(pb)))
        }
        TAG_INT | TAG_DATE | TAG_LONG_INTERVAL => {
            i32::from_le_bytes(payload_array(pa)).cmp(&i32::from_le_bytes(payload_array(pb)))
        }
        TAG_BIGINT | TAG_TIMESTAMP | TAG_SHORT_INTERVAL | TAG_TIMESTAMP_TZ => {
            i64::from_le_bytes(payload_array(pa)).cmp(&i64::from_le_bytes(payload_array(pb)))
        }
        TAG_BOOLEAN | TAG_UTINYINT => pa[0].cmp(&pb[0]),
        TAG_USMALLINT => {
            u16::from_le_bytes(payload_array(pa)).cmp(&u16::from_le_bytes(payload_array(pb)))
        }
        TAG_UINT => {
            u32::from_le_bytes(payload_array(pa)).cmp(&u32::from_le_bytes(payload_array(pb)))
        }
        TAG_UBIGINT | TAG_TIME => {
            u64::from_le_bytes(payload_array(pa)).cmp(&u64::from_le_bytes(payload_array(pb)))
        }
        TAG_REAL => f32_at(pa, 0).cmp(&f32_at(pb, 0)),
        TAG_DOUBLE => f64_at(pa, 0).cmp(&f64_at(pb, 0)),
        TAG_GEO_POINT => (f64_at(pa, 0), f64_at(pa, 8)).cmp(&(f64_at(pb, 0), f64_at(pb, 8))),
        TAG_DECIMAL => {
            let da = i128::from_le_bytes(payload_array(&pa[..16]));
            let db = i128::from_le_bytes(payload_array(&pb[..16]));
            (da, pa[16]).cmp(&(db, pb[16]))
        }
        // str Ord and SmallVec<u8> Ord are both bytewise; Uuid stores
        // big-endian bytes whose slice order equals uuid::Uuid Ord.
        TAG_STRING | TAG_BINARY | TAG_UUID => pa.cmp(pb),
        TAG_ARRAY => {
            let (ca, cb) = (Container::new(a), Container::new(b));
            for i in 0..ca.count.min(cb.count) {
                let ord = cmp_values(&a[ca.element(i)], &b[cb.element(i)]);
                if ord.is_ne() {
                    return ord;
                }
            }
            ca.count.cmp(&cb.count)
        }
        TAG_MAP => {
            // BTreeMap Ord: lexicographic over (key, value) pairs in
            // ascending key order, then length. Keys are stored sorted.
            let (ca, cb) = (Container::new(a), Container::new(b));
            for i in 0..ca.count.min(cb.count) {
                let ord = cmp_values(&a[ca.element(i)], &b[cb.element(i)]);
                if ord.is_ne() {
                    return ord;
                }
                let ord = cmp_values(&a[ca.map_value(i)], &b[cb.map_value(i)]);
                if ord.is_ne() {
                    return ord;
                }
            }
            ca.count.cmp(&cb.count)
        }
        tag => unreachable!("invalid tag {tag}"),
    }
}

/// Equality of two complete encoded values.
fn eq_values(a: &[u8], b: &[u8]) -> bool {
    // The encoding is canonical, so equal bytes mean equal values. The
    // reverse fails only through float payloads (negative zero and NaN
    // compare equal across different bit patterns), hence the structural
    // fallback.
    a == b || cmp_values(a, b).is_eq()
}

/// Hash one encoded value, consistent with `cmp_values` equality: float
/// payloads delegate to the F32/F64 Hash impls (which normalize exactly as
/// their Eq does); every other payload is equal iff its bytes are.
fn hash_value<H: Hasher>(value: &[u8], state: &mut H) {
    let tag = value[0];
    state.write_u8(tag);
    let payload = &value[1..];
    match tag {
        TAG_REAL => f32_at(payload, 0).hash(state),
        TAG_DOUBLE => f64_at(payload, 0).hash(state),
        TAG_GEO_POINT => {
            f64_at(payload, 0).hash(state);
            f64_at(payload, 8).hash(state);
        }
        TAG_ARRAY => {
            let c = Container::new(value);
            state.write_usize(c.count);
            for i in 0..c.count {
                hash_value(&value[c.element(i)], state);
            }
        }
        TAG_MAP => {
            let c = Container::new(value);
            state.write_usize(c.count);
            for i in 0..c.count {
                hash_value(&value[c.element(i)], state);
                hash_value(&value[c.map_value(i)], state);
            }
        }
        _ => state.write(payload),
    }
}

// Writer

/// Appends encoded values to a scratch buffer.
///
/// A container whose child count is known upfront is encoded in place:
/// the header is reserved first and the end-offset tables are backpatched
/// as the children land directly behind it (`array_in_place`,
/// `begin_map_in_place`). When the count is unknown (serde without a size
/// hint) or the entries need sorting, children are encoded first anywhere
/// in the scratch and the container is assembled after them with
/// `extend_from_within`, copying bytes O(depth) times.
///
/// Public because it appears in `EncodeFV::encode`; not part of the
/// supported API.
#[doc(hidden)]
pub struct Writer {
    pub(crate) out: Vec<u8>,
}

/// Checked conversion for every count and end offset written into a
/// container's u32 tables; a wrap here would silently corrupt the encoding.
#[inline]
fn encoded_u32(value: usize) -> u32 {
    value.try_into().expect("no more than 4 GB of data")
}

/// Fixed-width payload accessor: the tag determines the payload width, so
/// the conversion cannot fail on a well-formed encoding.
#[inline]
pub(crate) fn payload_array<const N: usize>(payload: &[u8]) -> [u8; N] {
    payload.try_into().expect("payload width matches the tag")
}

/// A reserved, zero-filled end-offset table inside a [`Writer`], backpatched
/// one child at a time.
pub(crate) struct EndTable {
    /// Byte position of the table in the writer.
    table: usize,
    /// Byte position where this table's payload area starts; for a map's
    /// value table this is only known after the keys, so it is set late.
    payload_start: usize,
    /// Index of the next child to record.
    next: usize,
}

impl EndTable {
    /// Record that the next child's encoding ends at the writer's current
    /// position.
    pub(crate) fn record_end(&mut self, w: &mut Writer) {
        debug_assert!(
            self.payload_start <= w.out.len(),
            "value table used before begin_map_values"
        );
        let end = encoded_u32(w.out.len() - self.payload_start);
        let slot = self.table + 4 * self.next;
        w.out[slot..slot + 4].copy_from_slice(&end.to_le_bytes());
        self.next += 1;
    }
}

impl Writer {
    #[inline]
    pub(crate) fn scalar(&mut self, tag: u8, payload: &[u8]) -> Range<usize> {
        let start = self.out.len();
        self.out.push(tag);
        self.out.extend_from_slice(payload);
        start..self.out.len()
    }

    /// Append a complete, already encoded value verbatim.
    #[inline]
    pub(crate) fn raw(&mut self, value: &[u8]) -> Range<usize> {
        let start = self.out.len();
        self.out.extend_from_slice(value);
        start..self.out.len()
    }

    /// Reserve a zero-filled end-offset table for `count` children.
    fn reserve_table(&mut self, count: usize) -> usize {
        let table = self.out.len();
        self.out.resize(table + 4 * count, 0);
        table
    }

    /// Encode an array of `count` children in place: `encode_child(w, i)`
    /// appends the i-th child, and the end-offset table is backpatched as
    /// the children land behind the header, with no copying.
    pub(crate) fn array_in_place(
        &mut self,
        count: usize,
        mut encode_child: impl FnMut(&mut Writer, usize),
    ) -> Range<usize> {
        let start = self.out.len();
        self.out.push(TAG_ARRAY);
        self.out
            .extend_from_slice(&encoded_u32(count).to_le_bytes());
        let table = self.reserve_table(count);
        let mut ends = EndTable {
            table,
            payload_start: self.out.len(),
            next: 0,
        };
        for i in 0..count {
            encode_child(self, i);
            ends.record_end(self);
        }
        start..self.out.len()
    }

    /// Encode a map of `count` entries in place. The caller encodes all keys
    /// first, then all values, calling `record_end` after each; keys must
    /// arrive sorted ascending by encoded key with no duplicates (the map
    /// layout stores the key and value areas separately). Returns the two
    /// end tables and the container's start.
    pub(crate) fn begin_map_in_place(&mut self, count: usize) -> (usize, EndTable, EndTable) {
        let start = self.out.len();
        self.out.push(TAG_MAP);
        self.out
            .extend_from_slice(&encoded_u32(count).to_le_bytes());
        let key_table = self.reserve_table(count);
        let val_table = self.reserve_table(count);
        let payload_start = self.out.len();
        (
            start,
            EndTable {
                table: key_table,
                payload_start,
                next: 0,
            },
            EndTable {
                table: val_table,
                // The value area starts after the keys; fixed up by
                // `begin_map_values`.
                payload_start: usize::MAX,
                next: 0,
            },
        )
    }

    /// Mark the end of the key area of an in-place map: values encoded from
    /// here on are recorded relative to the current position.
    pub(crate) fn begin_map_values(&mut self, val_ends: &mut EndTable) {
        val_ends.payload_start = self.out.len();
    }

    /// Assemble an array from child value ranges within this writer.
    pub(crate) fn array(&mut self, children: &[Range<usize>]) -> Range<usize> {
        let start = self.out.len();
        self.out.push(TAG_ARRAY);
        self.out
            .extend_from_slice(&encoded_u32(children.len()).to_le_bytes());
        let mut end = 0usize;
        for r in children {
            end += r.len();
            self.out.extend_from_slice(&encoded_u32(end).to_le_bytes());
        }
        for r in children {
            self.out.extend_from_within(r.clone());
        }
        start..self.out.len()
    }

    /// Assemble a map from (key, value) ranges within this writer. Entries
    /// must be sorted ascending by encoded key with no duplicates.
    pub(crate) fn map(&mut self, entries: &[(Range<usize>, Range<usize>)]) -> Range<usize> {
        let start = self.out.len();
        self.out.push(TAG_MAP);
        self.out
            .extend_from_slice(&encoded_u32(entries.len()).to_le_bytes());
        let mut end = 0usize;
        for (k, _) in entries {
            end += k.len();
            self.out.extend_from_slice(&encoded_u32(end).to_le_bytes());
        }
        let mut end = 0usize;
        for (_, v) in entries {
            end += v.len();
            self.out.extend_from_slice(&encoded_u32(end).to_le_bytes());
        }
        for (k, _) in entries {
            self.out.extend_from_within(k.clone());
        }
        for (_, v) in entries {
            self.out.extend_from_within(v.clone());
        }
        start..self.out.len()
    }
}

/// Sort map entries by encoded key and drop duplicate keys, keeping the last
/// occurrence (BTreeMap insert semantics: a later insert overwrites).
pub(crate) fn sort_map_entries(out: &[u8], entries: &mut Vec<(Range<usize>, Range<usize>)>) {
    entries.sort_by(|a, b| cmp_values(&out[a.0.clone()], &out[b.0.clone()]));
    let mut w = 0;
    for i in 0..entries.len() {
        let last_of_run = i + 1 == entries.len()
            || cmp_values(&out[entries[i].0.clone()], &out[entries[i + 1].0.clone()]).is_ne();
        if last_of_run {
            entries.swap(w, i);
            w += 1;
        }
    }
    entries.truncate(w);
}

// Conversion from the Parquet variant binary encoding

/// Encode a decoded Parquet variant into the writer; returns the value's
/// range.
///
/// A nanosecond timestamp is the one lossy step: `TAG_TIMESTAMP` holds
/// microseconds.
#[expect(deprecated, reason = "parquet_variant has chrono types")]
fn encode_parquet_variant(
    w: &mut Writer,
    v: parquet_variant::Variant<'_, '_>,
    depth: usize,
) -> Result<Range<usize>, String> {
    use parquet_variant::Variant as PqVariant;

    if depth > crate::variant_binary::MAX_VARIANT_DEPTH {
        return Err(crate::variant_binary::variant_too_deep());
    }

    Ok(match v {
        PqVariant::Null => w.scalar(TAG_VARIANT_NULL, &[]),
        PqVariant::BooleanTrue => w.scalar(TAG_BOOLEAN, &[1u8]),
        PqVariant::BooleanFalse => w.scalar(TAG_BOOLEAN, &[0u8]),
        PqVariant::Int8(x) => w.scalar(TAG_TINYINT, &x.to_le_bytes()),
        PqVariant::Int16(x) => w.scalar(TAG_SMALLINT, &x.to_le_bytes()),
        PqVariant::Int32(x) => w.scalar(TAG_INT, &x.to_le_bytes()),
        PqVariant::Int64(x) => w.scalar(TAG_BIGINT, &x.to_le_bytes()),
        PqVariant::Float(x) => w.scalar(TAG_REAL, &F32::new(x).into_inner().to_le_bytes()),
        PqVariant::Double(x) => w.scalar(TAG_DOUBLE, &F64::new(x).into_inner().to_le_bytes()),
        PqVariant::Decimal4(x) => w.scalar(
            TAG_DECIMAL,
            &casts::decimal_payload(x.integer() as i128, x.scale()),
        ),
        PqVariant::Decimal8(x) => w.scalar(
            TAG_DECIMAL,
            &casts::decimal_payload(x.integer() as i128, x.scale()),
        ),
        PqVariant::Decimal16(x) => {
            w.scalar(TAG_DECIMAL, &casts::decimal_payload(x.integer(), x.scale()))
        }
        PqVariant::String(x) => w.scalar(TAG_STRING, x.as_bytes()),
        PqVariant::ShortString(x) => w.scalar(TAG_STRING, x.as_str().as_bytes()),
        PqVariant::Binary(x) => w.scalar(TAG_BINARY, x),
        PqVariant::Uuid(x) => w.scalar(TAG_UUID, &x.as_bytes()[..]),
        PqVariant::Date(x) => w.scalar(TAG_DATE, &legal_date(x)?.days().to_le_bytes()),
        PqVariant::Time(x) => w.scalar(TAG_TIME, &Time::from_time(x).nanoseconds().to_le_bytes()),
        PqVariant::TimestampNtzMicros(x) | PqVariant::TimestampNtzNanos(x) => w.scalar(
            TAG_TIMESTAMP,
            &legal_timestamp(x)?.microseconds().to_le_bytes(),
        ),
        PqVariant::TimestampMicros(x) | PqVariant::TimestampNanos(x) => w.scalar(
            TAG_TIMESTAMP_TZ,
            &legal_timestamp_tz(x)?.microseconds().to_le_bytes(),
        ),
        PqVariant::List(list) => {
            let elements: Vec<_> = list
                .iter_try()
                .collect::<Result<_, _>>()
                .map_err(|e| e.to_string())?;
            let mut children = Vec::with_capacity(elements.len());
            for element in elements {
                children.push(encode_parquet_variant(w, element, depth + 1)?);
            }
            w.array(&children)
        }
        PqVariant::Object(object) => {
            let fields: Vec<_> = object
                .iter_try()
                .collect::<Result<_, _>>()
                .map_err(|e| e.to_string())?;
            let mut entries = Vec::with_capacity(fields.len());
            for (name, value) in fields {
                let key = w.scalar(TAG_STRING, name.as_bytes());
                let value = encode_parquet_variant(w, value, depth + 1)?;
                entries.push((key, value));
            }
            // A Parquet object's field order follows its metadata dictionary,
            // which the encoding does not require to be sorted.
            sort_map_entries(&w.out, &mut entries);
            w.map(&entries)
        }
    })
}

/// Append the encoded value at `bytes` to a builder that takes an unnamed
/// value: the top-level builder or a list.
fn append_flat_variant<B: parquet_variant::VariantBuilderExt>(
    builder: &mut B,
    bytes: &[u8],
    depth: usize,
) -> Result<(), String> {
    if depth > crate::variant_binary::MAX_VARIANT_DEPTH {
        return Err(crate::variant_binary::variant_too_deep());
    }
    match bytes[0] {
        TAG_ARRAY => {
            let container = Container::new(bytes);
            let mut list = builder
                .try_new_list()
                .map_err(|e| format!("cannot start a variant list: {e}"))?;
            for i in 0..container.count {
                append_flat_variant(&mut list, &bytes[container.element(i)], depth + 1)?;
            }
            list.finish();
        }
        TAG_MAP => {
            let container = Container::new(bytes);
            let mut object = builder
                .try_new_object()
                .map_err(|e| format!("cannot start a variant object: {e}"))?;
            for i in 0..container.count {
                insert_flat_variant(
                    &mut object,
                    &bytes[container.element(i)],
                    &bytes[container.map_value(i)],
                    depth + 1,
                )?;
            }
            object.finish();
        }
        _ => builder.append_value(flat_scalar_to_parquet(bytes)?),
    }
    Ok(())
}

/// Insert one field into a variant object. Objects need the key alongside the
/// value, so they cannot share [`append_flat_variant`]'s builder trait.
fn insert_flat_variant<S: parquet_variant::BuilderSpecificState>(
    object: &mut parquet_variant::ObjectBuilder<'_, S>,
    key: &[u8],
    value: &[u8],
    depth: usize,
) -> Result<(), String> {
    if depth > crate::variant_binary::MAX_VARIANT_DEPTH {
        return Err(crate::variant_binary::variant_too_deep());
    }
    let key = flat_variant_object_key(key)?;
    let key = key.as_ref();

    match value[0] {
        TAG_ARRAY => {
            let container = Container::new(value);
            let mut list = object
                .try_new_list(key)
                .map_err(|e| format!("cannot start a variant list: {e}"))?;
            for i in 0..container.count {
                append_flat_variant(&mut list, &value[container.element(i)], depth + 1)?;
            }
            list.finish();
        }
        TAG_MAP => {
            let container = Container::new(value);
            let mut nested = object
                .try_new_object(key)
                .map_err(|e| format!("cannot start a variant object: {e}"))?;
            for i in 0..container.count {
                insert_flat_variant(
                    &mut nested,
                    &value[container.element(i)],
                    &value[container.map_value(i)],
                    depth + 1,
                )?;
            }
            nested.finish();
        }
        _ => object
            .try_insert(key, flat_scalar_to_parquet(value)?)
            .map_err(|e| crate::variant_binary::duplicate_variant_key(key, e))?,
    }
    Ok(())
}

/// Render an encoded map key as a Parquet variant object field name.
///
/// Variant objects are keyed by string. JSON is too, and the JSON encoding
/// renders an integer key as its digits, so this does the same rather than
/// rejecting a value the other encoding accepts. Keys that JSON also refuses
/// are refused here.
pub(crate) fn flat_variant_object_key(key: &[u8]) -> Result<Cow<'_, str>, String> {
    let p = &key[1..];
    Ok(match key[0] {
        TAG_STRING => Cow::Borrowed(std::str::from_utf8(p).expect("encoded string must be UTF-8")),
        TAG_TINYINT => Cow::Owned((p[0] as i8).to_string()),
        TAG_SMALLINT => Cow::Owned(i16::from_le_bytes(payload_array(p)).to_string()),
        TAG_INT => Cow::Owned(i32::from_le_bytes(payload_array(p)).to_string()),
        TAG_BIGINT => Cow::Owned(i64::from_le_bytes(payload_array(p)).to_string()),
        TAG_UTINYINT => Cow::Owned(p[0].to_string()),
        TAG_USMALLINT => Cow::Owned(u16::from_le_bytes(payload_array(p)).to_string()),
        TAG_UINT => Cow::Owned(u32::from_le_bytes(payload_array(p)).to_string()),
        TAG_UBIGINT => Cow::Owned(u64::from_le_bytes(payload_array(p)).to_string()),
        _ => {
            return Err(crate::variant_binary::unencodable_variant_key(type_string(
                key,
            )));
        }
    })
}

/// Map one encoded scalar onto the Parquet variant type that holds it; the
/// tag-driven twin of `variant_binary::to_parquet_scalar`.
#[expect(deprecated, reason = "parquet_variant has chrono types")]
fn flat_scalar_to_parquet(bytes: &[u8]) -> Result<parquet_variant::Variant<'_, '_>, String> {
    use crate::variant_binary::{parquet_decimal, parquet_u64, unencodable_variant};
    use parquet_variant::Variant as PqVariant;

    let p = &bytes[1..];
    Ok(match bytes[0] {
        // The encoding draws no distinction between the two nulls.
        TAG_SQL_NULL | TAG_VARIANT_NULL => PqVariant::Null,
        TAG_BOOLEAN => {
            if p[0] != 0 {
                PqVariant::BooleanTrue
            } else {
                PqVariant::BooleanFalse
            }
        }
        TAG_TINYINT => PqVariant::Int8(p[0] as i8),
        TAG_SMALLINT => PqVariant::Int16(i16::from_le_bytes(payload_array(p))),
        TAG_INT => PqVariant::Int32(i32::from_le_bytes(payload_array(p))),
        TAG_BIGINT => PqVariant::Int64(i64::from_le_bytes(payload_array(p))),
        // The encoding has no unsigned types; each widens to the smallest
        // signed type that holds it.
        TAG_UTINYINT => PqVariant::Int16(p[0] as i16),
        TAG_USMALLINT => PqVariant::Int32(u16::from_le_bytes(payload_array(p)) as i32),
        TAG_UINT => PqVariant::Int64(u32::from_le_bytes(payload_array(p)) as i64),
        TAG_UBIGINT => parquet_u64(u64::from_le_bytes(payload_array(p)))?,
        TAG_REAL => PqVariant::Float(f32::from_le_bytes(payload_array(p))),
        TAG_DOUBLE => PqVariant::Double(f64::from_le_bytes(payload_array(p))),
        TAG_DECIMAL => parquet_decimal(i128::from_le_bytes(payload_array(&p[..16])), p[16])?,
        TAG_STRING => {
            PqVariant::String(std::str::from_utf8(p).expect("encoded string must be UTF-8"))
        }
        TAG_BINARY => PqVariant::Binary(p),
        TAG_UUID => PqVariant::Uuid(uuid::Uuid::from_bytes(payload_array(p))),
        TAG_DATE => {
            PqVariant::Date(Date::from_days(i32::from_le_bytes(payload_array(p))).to_date())
        }
        TAG_TIME => {
            PqVariant::Time(Time::from_nanoseconds(u64::from_le_bytes(payload_array(p))).to_time())
        }
        TAG_TIMESTAMP => PqVariant::TimestampNtzMicros(
            Timestamp::from_microseconds(i64::from_le_bytes(payload_array(p)))
                .to_dateTime()
                .naive_utc(),
        ),
        TAG_TIMESTAMP_TZ => PqVariant::TimestampMicros(
            TimestampTz::from_microseconds(i64::from_le_bytes(payload_array(p))).to_dateTime(),
        ),
        _ => return Err(unencodable_variant(type_string(bytes))),
    })
}

/// Encode a `FlatVariant` into the Parquet variant binary encoding, walking
/// the flat buffer with no intermediate enum tree.
pub(crate) fn flat_variant_to_parquet(value: &FlatVariant) -> Result<(Vec<u8>, Vec<u8>), String> {
    // See `to_variant_binary`: without this a colliding key drops an entry.
    let mut builder = parquet_variant::VariantBuilder::new().with_validate_unique_fields(true);
    append_flat_variant(&mut builder, value.as_bytes(), 1)?;
    Ok(builder.finish())
}

/// Decode the Parquet variant binary encoding straight into a `FlatVariant`,
/// with no intermediate enum tree.
pub(crate) fn flat_variant_from_parquet(
    v: parquet_variant::Variant<'_, '_>,
) -> Result<FlatVariant, String> {
    build_document(|w| encode_parquet_variant(w, v, 1))
}

/// Run `enc` against a per-thread scratch writer and copy the returned
/// range into a right-sized document. Document construction (serde,
/// casts) funnels through here to reuse the scratch buffer.
/// A reentrant call takes a fresh buffer and only misses the reuse.
pub(crate) fn build_document<E>(
    enc: impl FnOnce(&mut Writer) -> Result<Range<usize>, E>,
) -> Result<FlatVariant, E> {
    thread_local! {
        static SCRATCH: std::cell::RefCell<Vec<u8>> =
            std::cell::RefCell::new(Vec::with_capacity(4096));
    }
    // Don't let one huge document pin its buffer in the thread-local
    // forever; oversized scratches shrink back to this cap.
    const SCRATCH_RETAIN_BYTES: usize = 2 << 20;
    SCRATCH.with(|scratch| {
        let mut w = Writer {
            out: std::mem::take(&mut *scratch.borrow_mut()),
        };
        w.out.clear();
        let result = enc(&mut w);
        let out = result.map(|range| FlatVariant::from_bytes(&w.out[range]));
        if w.out.capacity() > SCRATCH_RETAIN_BYTES {
            w.out.clear();
            w.out.shrink_to(SCRATCH_RETAIN_BYTES);
        }
        *scratch.borrow_mut() = w.out;
        out
    })
}

/// [`build_document`] for encoders that cannot fail.
pub(crate) fn build_document_infallible(
    enc: impl FnOnce(&mut Writer) -> Range<usize>,
) -> FlatVariant {
    match build_document::<std::convert::Infallible>(|w| Ok(enc(w))) {
        Ok(document) => document,
    }
}

/// Constructors used by generated code for VARIANT literals and casts.
macro_rules! fv_from {
    ($($t:ty),* $(,)?) => {$(
        impl From<$t> for FlatVariant {
            fn from(value: $t) -> Self {
                crate::flat_variant::casts::encode_document(&value)
            }
        }
        impl From<Option<$t>> for FlatVariant {
            fn from(value: Option<$t>) -> Self {
                crate::flat_variant::casts::encode_document(&value)
            }
        }
    )*};
}

fv_from!(
    bool,
    i8,
    i16,
    i32,
    i64,
    u8,
    u16,
    u32,
    u64,
    F32,
    F64,
    SqlString,
    Date,
    Time,
    Timestamp,
    TimestampTz,
    ShortInterval,
    LongInterval,
    crate::GeoPoint,
    ByteArray,
    Uuid,
);

impl<const P: usize, const S: usize> From<crate::SqlDecimal<P, S>> for FlatVariant {
    fn from(value: crate::SqlDecimal<P, S>) -> Self {
        crate::flat_variant::casts::encode_document(&value)
    }
}

impl<const P: usize, const S: usize> From<Option<crate::SqlDecimal<P, S>>> for FlatVariant {
    fn from(value: Option<crate::SqlDecimal<P, S>>) -> Self {
        crate::flat_variant::casts::encode_document(&value)
    }
}

impl<T: crate::flat_variant::casts::EncodeFV> From<crate::Array<T>> for FlatVariant {
    fn from(value: crate::Array<T>) -> Self {
        crate::flat_variant::casts::encode_document(&value)
    }
}

impl<T: crate::flat_variant::casts::EncodeFV> From<Option<crate::Array<T>>> for FlatVariant {
    fn from(value: Option<crate::Array<T>>) -> Self {
        crate::flat_variant::casts::encode_document(&value)
    }
}

impl<K: crate::flat_variant::casts::EncodeFV, V: crate::flat_variant::casts::EncodeFV>
    From<crate::Map<K, V>> for FlatVariant
{
    fn from(value: crate::Map<K, V>) -> Self {
        crate::flat_variant::casts::encode_document(&value)
    }
}

impl<K: crate::flat_variant::casts::EncodeFV, V: crate::flat_variant::casts::EncodeFV>
    From<Option<crate::Map<K, V>>> for FlatVariant
{
    fn from(value: Option<crate::Map<K, V>>) -> Self {
        crate::flat_variant::casts::encode_document(&value)
    }
}

// rkyv: the archived form is the encoding itself

/// Archived form of [`FlatVariant`]: the encoded bytes, verbatim.
pub struct ArchivedFlatVariant {
    bytes: ArchivedVec<u8>,
}

impl ArchivedFlatVariant {
    #[inline]
    pub(crate) fn as_bytes(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

impl rkyv::Archive for FlatVariant {
    type Archived = ArchivedFlatVariant;
    type Resolver = VecResolver;

    unsafe fn resolve(&self, pos: usize, resolver: Self::Resolver, out: *mut Self::Archived) {
        let (fp, fo) = rkyv::out_field!(out.bytes);
        // SAFETY: `fo` points into `out`, which the caller guarantees is
        // valid for writes at the archived position, and the resolver was
        // produced by serializing exactly `self.as_bytes()`.
        unsafe { ArchivedVec::resolve_from_slice(self.as_bytes(), pos + fp, resolver, fo) };
    }
}

impl<S: ScratchSpace + RkyvSerializer + ?Sized> rkyv::Serialize<S> for FlatVariant {
    fn serialize(&self, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        // SAFETY: a byte is trivially copyable, has no padding, and archives as
        // itself, so the copy is exactly the encoding. The safe
        // `serialize_from_slice` resolves a slice element by element, one
        // `write` call per byte, which measured 60x slower on a 16 KiB document
        // (`benches/flat_variant_serialize.rs`).
        unsafe { ArchivedVec::serialize_copy_from_slice(self.as_bytes(), serializer) }
    }
}

impl<D: rkyv::Fallible + ?Sized> rkyv::Deserialize<FlatVariant, D> for ArchivedFlatVariant {
    fn deserialize(&self, _deserializer: &mut D) -> Result<FlatVariant, D::Error> {
        Ok(FlatVariant::from_bytes(self.as_bytes()))
    }
}

impl PartialEq for ArchivedFlatVariant {
    fn eq(&self, other: &Self) -> bool {
        eq_values(self.as_bytes(), other.as_bytes())
    }
}

impl Eq for ArchivedFlatVariant {}

impl Ord for ArchivedFlatVariant {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_values(self.as_bytes(), other.as_bytes())
    }
}

impl PartialOrd for ArchivedFlatVariant {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Both forms order by the encoding, so the archived bytes compare with the
/// value's bytes directly.
impl dbsp::dynamic::OrdRepr<FlatVariant> for ArchivedFlatVariant {
    fn ord_cmp(&self, other: &FlatVariant) -> Ordering {
        cmp_values(self.as_bytes(), other.as_bytes())
    }
}

impl Hash for ArchivedFlatVariant {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_value(self.as_bytes(), state);
    }
}

// serde: JSON -> FlatVariant without an intermediate tree

/// serde visitor that appends one complete encoded value to the writer,
/// yielding its range. Handles serde_json's arbitrary-precision numbers,
/// which arrive as a single-entry map with a private marker key.
struct BuildValue<'w> {
    w: &'w mut Writer,
}

impl<'de> DeserializeSeed<'de> for BuildValue<'_> {
    type Value = Range<usize>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for BuildValue<'_> {
    type Value = Range<usize>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("any valid JSON value")
    }

    #[inline]
    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
        Ok(self.w.scalar(TAG_BOOLEAN, &[value as u8]))
    }

    #[inline]
    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
        Ok(self.w.scalar(TAG_BIGINT, &value.to_le_bytes()))
    }

    #[inline]
    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
        Ok(self.w.scalar(TAG_UBIGINT, &value.to_le_bytes()))
    }

    #[inline]
    fn visit_i128<E>(self, value: i128) -> Result<Self::Value, E> {
        Ok(self
            .w
            .scalar(TAG_DECIMAL, &casts::decimal_payload(value, 0)))
    }

    #[inline]
    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E> {
        Ok(self
            .w
            .scalar(TAG_DOUBLE, &F64::new(value).into_inner().to_le_bytes()))
    }

    #[inline]
    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
        Ok(self.w.scalar(TAG_STRING, value.as_bytes()))
    }

    #[inline]
    fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
        Ok(self.w.scalar(TAG_STRING, value.as_bytes()))
    }

    #[inline]
    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(self.w.scalar(TAG_VARIANT_NULL, &[]))
    }

    #[inline]
    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(self.w.scalar(TAG_VARIANT_NULL, &[]))
    }

    #[inline]
    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(self)
    }

    fn visit_seq<V>(self, mut seq: V) -> Result<Self::Value, V::Error>
    where
        V: SeqAccess<'de>,
    {
        let mut children = Vec::new();
        while let Some(range) = seq.next_element_seed(BuildValue { w: self.w })? {
            children.push(range);
        }
        Ok(self.w.array(&children))
    }

    fn visit_map<V>(self, mut map: V) -> Result<Self::Value, V::Error>
    where
        V: MapAccess<'de>,
    {
        let first_entry = match map.next_key_seed(KeyClassifier)? {
            None => return Ok(self.w.map(&[])),
            Some(KeyClass::Map(first_key)) => {
                let key_range = self.w.scalar(TAG_STRING, first_key.as_bytes());
                let val_range = map.next_value_seed(BuildValue { w: self.w })?;
                (key_range, val_range)
            }
            Some(KeyClass::Number) => {
                match map.next_value_seed(NumberTokenValue(BuildValue { w: self.w }))? {
                    TokenValue::Number(text) => {
                        let number = DynamicDecimal::deserialize(
                            IntoDeserializer::<V::Error>::into_deserializer(text),
                        )?;
                        return Ok(self.w.scalar(
                            TAG_DECIMAL,
                            &casts::decimal_payload(number.significand(), number.exponent()),
                        ));
                    }
                    TokenValue::Entry(val_range) => {
                        let key_range = self.w.scalar(TAG_STRING, DECIMAL_KEY_TOKEN.as_bytes());
                        (key_range, val_range)
                    }
                }
            }
        };

        let mut entries = vec![first_entry];
        while let Some(key) = map.next_key::<String>()? {
            let key_range = self.w.scalar(TAG_STRING, key.as_bytes());
            let val_range = map.next_value_seed(BuildValue { w: self.w })?;
            entries.push((key_range, val_range));
        }
        sort_map_entries(&self.w.out, &mut entries);
        Ok(self.w.map(&entries))
    }
}

/// serde_json's private token for arbitrary-precision numbers.
const DECIMAL_KEY_TOKEN: &str = "$serde_json::private::Number";

struct KeyClassifier;

enum KeyClass {
    Map(String),
    Number,
}

impl<'de> DeserializeSeed<'de> for KeyClassifier {
    type Value = KeyClass;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for KeyClassifier {
    type Value = KeyClass;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a string key")
    }

    fn visit_str<E>(self, s: &str) -> Result<Self::Value, E> {
        match s {
            DECIMAL_KEY_TOKEN => Ok(KeyClass::Number),
            _ => Ok(KeyClass::Map(s.to_owned())),
        }
    }

    fn visit_string<E>(self, s: String) -> Result<Self::Value, E> {
        match s.as_str() {
            DECIMAL_KEY_TOKEN => Ok(KeyClass::Number),
            _ => Ok(KeyClass::Map(s)),
        }
    }
}

/// Reads the value of a map entry whose key is [`DECIMAL_KEY_TOKEN`].
///
/// serde_json with `arbitrary_precision` hands over a JSON number as a map with
/// this one entry, and delivers the number's text with `visit_string`. serde_json
/// delivers the strings of JSON text with `visit_str` or `visit_borrowed_str`.
/// Every other value belongs to a JSON object that uses the token as an ordinary
/// key, and the wrapped visitor builds it.
struct NumberTokenValue<V>(V);

/// The value that [`NumberTokenValue`] reads.
enum TokenValue<T> {
    /// The text of a JSON number.
    Number(String),
    /// The value of an object entry, built by the wrapped visitor.
    Entry(T),
}

impl<'de, V: Visitor<'de>> DeserializeSeed<'de> for NumberTokenValue<V> {
    type Value = TokenValue<V::Value>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_any(self)
    }
}

macro_rules! forward_to_entry {
    ($($method:ident: $type:ty),* $(,)?) => {
        $(
            fn $method<E: de::Error>(self, value: $type) -> Result<Self::Value, E> {
                self.0.$method(value).map(TokenValue::Entry)
            }
        )*
    };
}

impl<'de, V: Visitor<'de>> Visitor<'de> for NumberTokenValue<V> {
    type Value = TokenValue<V::Value>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        self.0.expecting(formatter)
    }

    fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
        Ok(TokenValue::Number(value))
    }

    forward_to_entry! {
        visit_bool: bool,
        visit_i8: i8,
        visit_i16: i16,
        visit_i32: i32,
        visit_i64: i64,
        visit_i128: i128,
        visit_u8: u8,
        visit_u16: u16,
        visit_u32: u32,
        visit_u64: u64,
        visit_u128: u128,
        visit_f32: f32,
        visit_f64: f64,
        visit_char: char,
        visit_str: &str,
        visit_borrowed_str: &'de str,
        visit_bytes: &[u8],
        visit_borrowed_bytes: &'de [u8],
        visit_byte_buf: Vec<u8>,
    }

    fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
        self.0.visit_none().map(TokenValue::Entry)
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        self.0.visit_unit().map(TokenValue::Entry)
    }

    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        self.0.visit_some(deserializer).map(TokenValue::Entry)
    }

    fn visit_newtype_struct<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        self.0
            .visit_newtype_struct(deserializer)
            .map(TokenValue::Entry)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        self.0.visit_seq(seq).map(TokenValue::Entry)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        self.0.visit_map(map).map(TokenValue::Entry)
    }

    fn visit_enum<A: de::EnumAccess<'de>>(self, data: A) -> Result<Self::Value, A::Error> {
        self.0.visit_enum(data).map(TokenValue::Entry)
    }
}

impl<'de> Deserialize<'de> for FlatVariant {
    fn deserialize<D>(deserializer: D) -> Result<FlatVariant, D::Error>
    where
        D: Deserializer<'de>,
    {
        build_document(|w| BuildValue { w }.deserialize(deserializer))
    }
}

impl<'de, AUX> DeserializeWithContext<'de, SqlSerdeConfig, AUX> for FlatVariant {
    fn deserialize_with_context<D>(
        deserializer: D,
        context: &'de SqlSerdeConfig,
    ) -> Result<FlatVariant, D::Error>
    where
        D: Deserializer<'de>,
    {
        match context.variant_format {
            VariantFormat::Json => FlatVariant::deserialize(deserializer),
            VariantFormat::JsonString | VariantFormat::ParquetVariant => {
                crate::variant_binary::deserialize_variant(deserializer)
            }
        }
    }
}

// serde: FlatVariant -> JSON, byte-identical to Variant's output

fn json_config() -> SqlSerdeConfig {
    SqlSerdeConfig::default().with_variant_format(VariantFormat::Json)
}

/// Serializes the encoded value at `bytes` through the sqllib scalar
/// serializers. `config` selects the scalar sub-formats (decimal, binary,
/// timestamp, ...) and is threaded into every nested scalar; output
/// connectors with non-default sub-formats depend on this.
struct Enc<'a> {
    bytes: &'a [u8],
    config: &'a SqlSerdeConfig,
}

impl<'a> Enc<'a> {
    fn child(&self, bytes: &'a [u8]) -> Enc<'a> {
        Enc {
            bytes,
            config: self.config,
        }
    }
}

impl Serialize for Enc<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let bytes = self.bytes;
        let p = &bytes[1..];
        match bytes[0] {
            TAG_SQL_NULL | TAG_VARIANT_NULL => serializer.serialize_none(),
            TAG_BOOLEAN => serializer.serialize_bool(p[0] != 0),
            TAG_TINYINT => serializer.serialize_i8(p[0] as i8),
            TAG_SMALLINT => serializer.serialize_i16(i16::from_le_bytes(payload_array(p))),
            TAG_INT => serializer.serialize_i32(i32::from_le_bytes(payload_array(p))),
            TAG_BIGINT => serializer.serialize_i64(i64::from_le_bytes(payload_array(p))),
            TAG_UTINYINT => serializer.serialize_u8(p[0]),
            TAG_USMALLINT => serializer.serialize_u16(u16::from_le_bytes(payload_array(p))),
            TAG_UINT => serializer.serialize_u32(u32::from_le_bytes(payload_array(p))),
            TAG_UBIGINT => serializer.serialize_u64(u64::from_le_bytes(payload_array(p))),
            TAG_REAL => serializer.serialize_f32(f32::from_le_bytes(payload_array(p))),
            TAG_DOUBLE => serializer.serialize_f64(f64::from_le_bytes(payload_array(p))),
            TAG_DECIMAL => DynamicDecimal::new(i128::from_le_bytes(payload_array(&p[..16])), p[16])
                .serialize_with_context(serializer, self.config),
            TAG_STRING => serializer.serialize_str(std::str::from_utf8(p).expect("encoded UTF-8")),
            TAG_DATE => Date::from_days(i32::from_le_bytes(payload_array(p)))
                .serialize_with_context(serializer, self.config),
            TAG_TIME => Time::from_nanoseconds(u64::from_le_bytes(payload_array(p)))
                .serialize_with_context(serializer, self.config),
            TAG_TIMESTAMP => Timestamp::from_microseconds(i64::from_le_bytes(payload_array(p)))
                .serialize_with_context(serializer, self.config),
            TAG_TIMESTAMP_TZ => {
                TimestampTz::from_microseconds(i64::from_le_bytes(payload_array(p)))
                    .serialize_with_context(serializer, self.config)
            }
            TAG_SHORT_INTERVAL => {
                ShortInterval::from_microseconds(i64::from_le_bytes(payload_array(p)))
                    .serialize_with_context(serializer, self.config)
            }
            TAG_LONG_INTERVAL => LongInterval::from_months(i32::from_le_bytes(payload_array(p)))
                .serialize_with_context(serializer, self.config),
            // ByteArray honors the config's binary format.
            TAG_BINARY => ByteArray::new(p).serialize_with_context(serializer, self.config),
            TAG_GEO_POINT => crate::GeoPoint::new(
                f64::from_le_bytes(payload_array(&p[..8])),
                f64::from_le_bytes(payload_array(&p[8..])),
            )
            .serialize_with_context(serializer, self.config),
            TAG_UUID => {
                Uuid::from_bytes(payload_array(p)).serialize_with_context(serializer, self.config)
            }
            TAG_ARRAY => {
                let c = Container::new(bytes);
                let mut seq = serializer.serialize_seq(Some(c.count))?;
                for i in 0..c.count {
                    seq.serialize_element(&self.child(&bytes[c.element(i)]))?;
                }
                seq.end()
            }
            TAG_MAP => {
                let c = Container::new(bytes);
                let mut map = serializer.serialize_map(Some(c.count))?;
                for i in 0..c.count {
                    map.serialize_entry(
                        &self.child(&bytes[c.element(i)]),
                        &self.child(&bytes[c.map_value(i)]),
                    )?;
                }
                map.end()
            }
            tag => unreachable!("invalid tag {tag}"),
        }
    }
}

impl Serialize for FlatVariant {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let config = json_config();
        Enc {
            bytes: self.as_bytes(),
            config: &config,
        }
        .serialize(serializer)
    }
}

impl SerializeWithContext<SqlSerdeConfig> for FlatVariant {
    fn serialize_with_context<S>(
        &self,
        serializer: S,
        context: &SqlSerdeConfig,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match context.variant_format {
            VariantFormat::JsonString => {
                serializer.serialize_str(&self.to_json_string().map_err(|e| {
                    serde::ser::Error::custom(format!(
                        "error serializing VARIANT to JSON string: {e}"
                    ))
                })?)
            }
            VariantFormat::ParquetVariant => {
                crate::variant_binary::serialize_variant(self, serializer)
            }
            VariantFormat::Json => Enc {
                bytes: self.as_bytes(),
                config: context,
            }
            .serialize(serializer),
        }
    }
}

// Both forms hash the same bytes through the same function, just as both
// compare through the same one, so the archived hash is the decoded hash by
// construction rather than by coincidence.  See `crate::hash_repr`.
impl crate::__HashRepr for FlatVariant {
    const FAITHFUL: bool = true;

    #[inline]
    fn hash_repr<H: ::std::hash::Hasher>(&self, state: &mut H) {
        ::std::hash::Hash::hash(self, state)
    }
}

impl crate::__HashRepr for ArchivedFlatVariant {
    const FAITHFUL: bool = true;

    #[inline]
    fn hash_repr<H: ::std::hash::Hasher>(&self, state: &mut H) {
        ::std::hash::Hash::hash(self, state)
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::Map;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    /// Every tag renders under its own name, and containers render their
    /// elements rather than their raw bytes.
    #[test]
    fn debug_renders_every_tag() {
        let scalars: Vec<FlatVariant> = vec![
            FlatVariant::sql_null(),
            FlatVariant::variant_null(),
            FlatVariant::from(true),
            FlatVariant::from(1i8),
            FlatVariant::from(2i16),
            FlatVariant::from(3i32),
            FlatVariant::from(4i64),
            FlatVariant::from(5u8),
            FlatVariant::from(6u16),
            FlatVariant::from(7u32),
            FlatVariant::from(8u64),
            FlatVariant::from(F32::new(1.5)),
            FlatVariant::from(F64::new(2.5)),
            FlatVariant::from(
                crate::SqlDecimal::<10, 2>::try_from(DynamicDecimal::new(1234, 2)).unwrap(),
            ),
            FlatVariant::from(SqlString::from_ref("s")),
            FlatVariant::from(Date::from_days(3)),
            FlatVariant::from(Time::from_nanoseconds(4)),
            FlatVariant::from(Timestamp::from_microseconds(5)),
            FlatVariant::from(TimestampTz::from_microseconds(6)),
            FlatVariant::from(ShortInterval::from_microseconds(7)),
            FlatVariant::from(LongInterval::from_months(8)),
            FlatVariant::from(ByteArray::new(&[0xab])),
            FlatVariant::from(crate::GeoPoint::new(1.0, 2.0)),
            FlatVariant::from(Uuid::from_bytes([0; 16])),
        ];
        let rendered = format!("{:?}", FlatVariant::from(Arc::new(scalars)));
        for name in [
            "SqlNull",
            "VariantNull",
            "Boolean(true)",
            "TinyInt(1)",
            "SmallInt(2)",
            "Int(3)",
            "BigInt(4)",
            "UTinyInt(5)",
            "USmallInt(6)",
            "UInt(7)",
            "UBigInt(8)",
            "Real(1.5)",
            "Double(2.5)",
            "Decimal(12.34)",
            "String(\"s\")",
            "Date(",
            "Time(",
            "Timestamp(",
            "TimestampTz(",
            "ShortInterval(",
            "LongInterval(",
            "Binary([171])",
            "GeoPoint(",
            "Uuid(",
        ] {
            assert!(rendered.contains(name), "{name} missing from {rendered}");
        }

        let map: Map<FlatVariant, FlatVariant> = Arc::new(BTreeMap::from([(
            FlatVariant::from(SqlString::from_ref("k")),
            FlatVariant::from(Arc::new(vec![FlatVariant::from(9i32)])),
        )]));
        assert_eq!(
            format!("{:?}", FlatVariant::from(map)),
            "FlatVariant({String(\"k\"): [Int(9)]})"
        );
    }

    /// A DECIMAL value with the given significand and scale, stored as is.
    fn decimal(significand: i128, scale: u8) -> FlatVariant {
        build_document_infallible(|w| {
            w.scalar(TAG_DECIMAL, &casts::decimal_payload(significand, scale))
        })
    }

    fn scalar() -> impl Strategy<Value = FlatVariant> {
        prop_oneof![
            Just(FlatVariant::sql_null()),
            Just(FlatVariant::variant_null()),
            any::<bool>().prop_map(FlatVariant::from),
            any::<i8>().prop_map(FlatVariant::from),
            any::<i16>().prop_map(FlatVariant::from),
            any::<i32>().prop_map(FlatVariant::from),
            any::<i64>().prop_map(FlatVariant::from),
            any::<u8>().prop_map(FlatVariant::from),
            any::<u16>().prop_map(FlatVariant::from),
            any::<u32>().prop_map(FlatVariant::from),
            any::<u64>().prop_map(FlatVariant::from),
            any::<f32>().prop_map(|f| FlatVariant::from(F32::from(f))),
            any::<f64>().prop_map(|f| FlatVariant::from(F64::from(f))),
            // DynamicDecimal panics on unrepresentable (significand, scale)
            // pairs; stay within its domain.
            (
                -1_000_000_000_000_000_000_000_000_000i128
                    ..1_000_000_000_000_000_000_000_000_000i128,
                0u8..30
            )
                .prop_map(|(significand, scale)| decimal(significand, scale)),
            ".{0,24}".prop_map(|s| FlatVariant::from(SqlString::from(s))),
            // Ranges renderable by chrono; string casts format these.
            (-100_000i32..100_000).prop_map(|d| FlatVariant::from(Date::from_days(d))),
            (0u64..86_400_000_000_000).prop_map(|n| FlatVariant::from(Time::from_nanoseconds(n))),
            (-4_000_000_000_000_000i64..4_000_000_000_000_000)
                .prop_map(|us| FlatVariant::from(Timestamp::from_microseconds(us))),
            (-4_000_000_000_000_000i64..4_000_000_000_000_000)
                .prop_map(|us| FlatVariant::from(TimestampTz::from_microseconds(us))),
            (-1_000_000_000_000_000i64..1_000_000_000_000_000)
                .prop_map(|us| FlatVariant::from(ShortInterval::from_microseconds(us))),
            (-1_000_000i32..1_000_000)
                .prop_map(|m| FlatVariant::from(LongInterval::from_months(m))),
            proptest::collection::vec(any::<u8>(), 0..40)
                .prop_map(|b| FlatVariant::from(ByteArray::new(&b))),
            any::<[u8; 16]>().prop_map(|b| FlatVariant::from(Uuid::from_bytes(b))),
            (any::<f64>(), any::<f64>())
                .prop_map(|(a, b)| FlatVariant::from(crate::GeoPoint::new(a, b))),
        ]
    }

    fn variant() -> impl Strategy<Value = FlatVariant> {
        scalar().prop_recursive(3, 64, 8, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..8).prop_map(|items| {
                    let array: crate::Array<FlatVariant> = items.into();
                    FlatVariant::from(array)
                }),
                proptest::collection::vec((inner.clone(), inner), 0..8).prop_map(|pairs| {
                    let map: Map<FlatVariant, FlatVariant> =
                        pairs.into_iter().collect::<BTreeMap<_, _>>().into();
                    FlatVariant::from(map)
                }),
            ]
        })
    }

    fn hash_of<T: Hash>(value: &T) -> u64 {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        value.hash(&mut h);
        h.finish()
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(500))]

        #[test]
        fn hash_consistent(a in variant(), b in variant()) {
            if a == b {
                prop_assert_eq!(hash_of(&a), hash_of(&b));
            }
        }

        #[test]
        fn rkyv_roundtrip(a in variant()) {
            use rkyv::Deserialize as _;
            use rkyv::ser::Serializer as _;
            let mut serializer =
                rkyv::ser::serializers::AllocSerializer::<1024>::default();
            serializer.serialize_value(&a).unwrap();
            let bytes = serializer.into_serializer().into_inner();
            // SAFETY: bytes come from serializing FlatVariant just above.
            let archived = unsafe { rkyv::archived_root::<FlatVariant>(&bytes) };
            let mut deserializer = rkyv::de::deserializers::SharedDeserializeMap::new();
            let back: FlatVariant = archived.deserialize(&mut deserializer).unwrap();
            prop_assert_eq!(back, a);
        }
    }

    /// The archived form is the encoding verbatim. `Serialize` copies the
    /// document in bulk through an unsafe rkyv entry point, so pin the bytes
    /// themselves rather than only the value a round trip recovers: a copy that
    /// drops or shifts bytes can still deserialize equal when the bytes it
    /// mangles happen to match rkyv's alignment padding.
    #[test]
    fn rkyv_archives_the_encoding_verbatim() {
        let document: FlatVariant =
            serde_json::from_str(r#"{"a":{"b":[1,2.5,"three",null,true]},"z":"tail"}"#).unwrap();
        let bytes = dbsp::storage::file::to_bytes(&document).unwrap();
        // SAFETY: the bytes come from serializing `document` just above.
        let archived = unsafe { rkyv::archived_root::<FlatVariant>(&bytes) };
        assert_eq!(archived.as_bytes(), document.as_bytes());
    }

    /// The MAP cast keeps a JSON null member as a variant-null value
    /// (MapTests#mapValuesVariant regression).
    #[test]
    fn map_cast_null_member() {
        let v: FlatVariant = serde_json::from_str(r#"{"a":"1","d":null}"#).unwrap();
        let m =
            crate::flat_variant::casts::cast_to_mapN_FVN::<SqlString, Option<FlatVariant>>(Some(v))
                .unwrap()
                .unwrap();
        assert_eq!(
            m.get(&SqlString::from_ref("a")),
            Some(&Some(FlatVariant::from(SqlString::from_ref("1"))))
        );
        assert_eq!(
            m.get(&SqlString::from_ref("d")),
            Some(&Some(FlatVariant::variant_null()))
        );
    }

    /// Negative zero equals zero, and NaNs with different payloads are equal.
    #[test]
    fn float_edge_semantics() {
        let cases = [
            (
                FlatVariant::from(F64::new(0.0)),
                FlatVariant::from(F64::new(-0.0)),
            ),
            (
                FlatVariant::from(F64::new(f64::NAN)),
                FlatVariant::from(F64::new(f64::from_bits(0x7ff8_0000_0000_0001))),
            ),
            (
                FlatVariant::from(F32::new(0.0)),
                FlatVariant::from(F32::new(-0.0)),
            ),
            (
                FlatVariant::from(F32::new(f32::NAN)),
                FlatVariant::from(F32::new(f32::from_bits(0x7fc0_0001))),
            ),
        ];
        for (a, b) in cases {
            assert_eq!(a, b);
            assert_eq!(a.cmp(&b), Ordering::Equal);
            assert_eq!(hash_of(&a), hash_of(&b), "hash differs for {a:?}");
        }
    }

    #[test]
    #[should_panic(expected = "PARSE_JSON: invalid JSON 'nul'")]
    fn parse_json_fails_on_invalid_input() {
        use crate::flat_variant::functions as f2;
        f2::parse_json_fv_s(SqlString::from_ref("nul"));
    }

    #[test]
    fn decimal_to_number_keeps_fraction() {
        use crate::flat_variant::casts::{DecodeFV, cast_to_dN_FV, cast_to_fN_FV};
        use crate::{
            F32, F64, SqlDecimal, cast_to_d_SqlDecimal, cast_to_f_SqlDecimal,
            cast_to_i8_SqlDecimal, cast_to_u8_SqlDecimal,
        };

        // Conversions to integers round toward zero
        for (significand, scale, real, integer) in [(15, 1, 1.5, 1), (-275, 2, -2.75, -2)] {
            let fv = decimal(significand, scale);
            assert_eq!(F64::decode(fv.as_bytes()).unwrap(), F64::from(real));
            assert_eq!(F32::decode(fv.as_bytes()).unwrap(), F32::from(real as f32));
            assert_eq!(i32::decode(fv.as_bytes()).unwrap(), integer);
        }

        // The REAL and DOUBLE values of a DECIMAL with the given scale
        fn typed<const S: usize>(significand: i128) -> (F32, F64) {
            let decimal = SqlDecimal::<38, S>::new(significand, S as i32).unwrap();
            let real = cast_to_f_SqlDecimal(decimal).unwrap();
            let double = cast_to_d_SqlDecimal(decimal).unwrap();
            (real, double)
        }

        // A VARIANT holding a DECIMAL converts to the same value as the DECIMAL itself
        for (significand, scale, (real, double)) in [
            (79450944636602, 17, typed::<17>(79450944636602)),
            (1, 38, typed::<38>(1)),
        ] {
            let fv = decimal(significand, scale);
            assert_eq!(cast_to_fN_FV(fv.clone()).unwrap(), Some(real));
            assert_eq!(F32::decode(fv.as_bytes()).unwrap(), real);
            assert_eq!(cast_to_dN_FV(fv.clone()).unwrap(), Some(double));
            assert_eq!(F64::decode(fv.as_bytes()).unwrap(), double);
        }

        let too_large_decimal = SqlDecimal::<38, 1>::new(3005, 1).unwrap();
        assert!(cast_to_i8_SqlDecimal(too_large_decimal).is_err());
        assert!(i8::decode(decimal(3005, 1).as_bytes()).is_err());

        let negative_decimal = SqlDecimal::<38, 1>::new(-5, 1).unwrap();
        assert_eq!(cast_to_u8_SqlDecimal(negative_decimal).unwrap(), 0);
        assert_eq!(u8::decode(decimal(-5, 1).as_bytes()).unwrap(), 0);
    }

    #[test]
    fn float_payloads_are_canonical() {
        use parquet_variant::Variant as PqVariant;
        use serde::de::IntoDeserializer;

        // -0.0 and a NaN with the sign bit set are stored as 0.0 and NAN
        let negative_nan = f64::from_bits(f64::NAN.to_bits() | (1 << 63));
        let negative_nan32 = f32::from_bits(f32::NAN.to_bits() | (1 << 31));
        let double = |x: f64| FlatVariant::from(F64::new(x));
        let real = |x: f32| FlatVariant::from(F32::new(x));
        let deserialize = |x: f64| {
            let deserializer = IntoDeserializer::<serde::de::value::Error>::into_deserializer(x);
            FlatVariant::deserialize(deserializer).unwrap()
        };
        let from_parquet = |v: PqVariant<'_, '_>| flat_variant_from_parquet(v).unwrap();
        for (input, canonical) in [(-0.0, 0.0), (negative_nan, f64::NAN)] {
            let expected = double(canonical);
            assert_eq!(deserialize(input).as_bytes(), expected.as_bytes());
            assert_eq!(
                from_parquet(PqVariant::Double(input)).as_bytes(),
                expected.as_bytes()
            );
        }
        for (input, canonical) in [(-0.0, 0.0), (negative_nan32, f32::NAN)] {
            assert_eq!(
                from_parquet(PqVariant::Float(input)).as_bytes(),
                real(canonical).as_bytes()
            );
        }
    }
}
