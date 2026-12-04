//! SQL String operations.
//!

// SqlString is implemented based on the ArcStr crate.
// The module contains various string operations.

#![allow(non_snake_case)]
#[allow(deprecated)]
use crate::Variant;
use crate::variant::LegacyVariant;
use crate::{
    array::Array, some_function1, some_function2, some_function3, some_function4,
    some_polymorphic_function1, some_polymorphic_function2, some_polymorphic_null_function1,
};

use arcstr::ArcStr;
use core::fmt::Error;
use feldera_macros::IsNone;
use feldera_types::{deserialize_without_context, serialize_without_context};
use itertools::Itertools;
use like::{Escape, Like};
use md5::{Digest, Md5};
use regex::Regex;
use rkyv::{
    DeserializeUnsized, Fallible, SerializeUnsized,
    string::{ArchivedString, StringResolver},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use size_of::{Context, SizeOf};
use std::{
    cmp::max,
    fmt::{Debug, Display, Formatter},
    hash::{Hash, Hasher},
    sync::Arc,
};
use tracing::warn;
use xxhash_rust::xxh64::xxh64;

#[cfg(feature = "small-string")]
mod repr;
#[cfg(not(feature = "small-string"))]
#[path = "string/repr_arc.rs"]
mod repr;

use repr::Repr;

/// An immutable string.
///
/// A long string is reference counted. With the `small-string` feature, a
/// short string is stored inline. The `repr` module says why.
#[derive(Clone, IsNone)]
pub struct SqlString(Repr);

/// String representation used by the Feldera SQL runtime
impl SqlString {
    pub fn new() -> Self {
        Self::default()
    }

    /// Constructs a `SqlString` that contains a copy of `value`.
    ///
    /// Allocates only if `value` is too long to be stored inline.
    pub fn from_ref(value: &str) -> Self {
        SqlString(Repr::from_str(value))
    }

    /// Constructs a `SqlString` that contains `value`.
    ///
    /// If `candidate` is the same as `value`, then reuses it instead of
    /// allocating a new string and copying into it.
    pub fn maybe_reuse(value: &str, candidate: &SqlString) -> Self {
        match candidate.0.as_heap() {
            Some(heap) if value.as_ptr() == heap.as_ptr() && value.len() == heap.len() => {
                candidate.clone()
            }
            _ => Self::from_ref(value),
        }
    }

    /// Constructs a `SqlString` that contains all of `strings` concatenated.
    ///
    /// This is more efficient than concatenating into a `String` and then
    /// converting it to a `SqlString` because it does not allocate the
    /// intermediate `String`.
    pub fn from_concat(strings: &[&str]) -> Self {
        Self::from_concat_iterator(strings.iter().copied())
    }

    /// Constructs a `SqlString` that contains the concatenation of the strings
    /// produced by the iterator.
    ///
    /// The iterator gets iterated twice and must produce the same total length
    /// (normally, the same strings) each time.
    pub fn from_concat_iterator<'a, I>(strings: I) -> Self
    where
        I: IntoIterator<Item = &'a str>,
        I::IntoIter: Clone,
    {
        Self(Repr::concat(strings.into_iter()))
    }

    pub fn str(&self) -> &str {
        self.0.as_str()
    }

    pub fn len(&self) -> usize {
        self.str().len()
    }

    pub fn is_empty(&self) -> bool {
        self.str().is_empty()
    }

    /// Returns true if the string is stored inline, without a heap allocation
    /// or a reference count.
    pub fn is_inline(&self) -> bool {
        self.0.as_heap().is_none()
    }

    /// Returns the reference counted string, or `None` if the string is
    /// stored inline.
    pub fn as_arcstr(&self) -> Option<&ArcStr> {
        self.0.as_heap()
    }
}

impl Default for SqlString {
    fn default() -> Self {
        Self(Repr::empty())
    }
}

// Equality, order, and hash are those of the text, as they were when
// `SqlString` was a wrapper of `ArcStr`. `__HashRepr` and `OrdRepr` below
// depend on this.

impl PartialEq for SqlString {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.str() == other.str()
    }
}

impl Eq for SqlString {}

impl PartialOrd for SqlString {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SqlString {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.str().cmp(other.str())
    }
}

impl Hash for SqlString {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.str().hash(state)
    }
}

impl Debug for SqlString {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SqlString").field(&self.str()).finish()
    }
}

impl Serialize for SqlString {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.str())
    }
}

impl<'de> Deserialize<'de> for SqlString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct StrVisitor;

        impl serde::de::Visitor<'_> for StrVisitor {
            type Value = SqlString;

            fn expecting(&self, f: &mut Formatter) -> std::fmt::Result {
                f.write_str("a string")
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<SqlString, E> {
                Ok(SqlString::from_ref(v))
            }

            fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<SqlString, E> {
                std::str::from_utf8(v)
                    .map(SqlString::from_ref)
                    .map_err(|_| E::invalid_value(serde::de::Unexpected::Bytes(v), &self))
            }
        }

        deserializer.deserialize_str(StrVisitor)
    }
}

serialize_without_context!(SqlString);
deserialize_without_context!(SqlString);

impl Display for SqlString {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        Display::fmt(self.str(), f)
    }
}

impl From<ArcStr> for SqlString {
    fn from(value: ArcStr) -> Self {
        SqlString(Repr::from_arcstr(value))
    }
}

impl From<String> for SqlString {
    fn from(value: String) -> Self {
        SqlString::from_ref(&value)
    }
}

impl From<char> for SqlString {
    fn from(value: char) -> Self {
        SqlString::from_ref(value.encode_utf8(&mut [0; 4]))
    }
}

impl From<&str> for SqlString {
    fn from(value: &str) -> Self {
        SqlString::from_ref(value)
    }
}

impl AsRef<str> for SqlString {
    fn as_ref(&self) -> &str {
        self.str()
    }
}

impl SizeOf for SqlString {
    fn size_of_children(&self, context: &mut Context) {
        if let Some(heap) = self.0.as_heap() {
            heap.size_of_children(context);
        }
    }
}

impl rkyv::Archive for SqlString {
    type Archived = ArchivedString;
    type Resolver = StringResolver;

    #[inline]
    unsafe fn resolve(&self, pos: usize, resolver: Self::Resolver, out: *mut Self::Archived) {
        unsafe {
            ArchivedString::resolve_from_str(self.str(), pos, resolver, out);
        }
    }
}

impl<S: Fallible + ?Sized> rkyv::Serialize<S> for SqlString
where
    str: SerializeUnsized<S>,
{
    #[inline]
    fn serialize(&self, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        ArchivedString::serialize_from_str(self.str(), serializer)
    }
}

impl<D: Fallible + ?Sized> rkyv::Deserialize<SqlString, D> for ArchivedString
where
    str: DeserializeUnsized<str, D>,
{
    #[inline]
    fn deserialize(&self, _: &mut D) -> Result<SqlString, D::Error> {
        Ok(SqlString::from_ref(self.as_str()))
    }
}

/// `SqlString` orders as its text does, so the archived form compares its
/// bytes with the text directly.
impl dbsp::dynamic::OrdRepr<SqlString> for ArchivedString {
    #[inline]
    fn ord_cmp(&self, other: &SqlString) -> std::cmp::Ordering {
        self.as_str().cmp(other.str())
    }
}

#[doc(hidden)]
pub fn concat_s_s(left: SqlString, right: SqlString) -> SqlString {
    SqlString::from_concat(&[left.str(), right.str()])
}

some_polymorphic_function2!(concat, s, SqlString, s, SqlString, SqlString);

#[doc(hidden)]
fn substring3_impl(s: &str, left: i32, count: i32) -> &str {
    if count <= 0 {
        ""
    } else {
        // indexes in SQL start at 1
        let (start_char, char_count) = if left < 1 {
            // count applies from the start, even if start is negative
            (0_usize, max(count + left - 1, 0) as usize)
        } else {
            ((left - 1) as usize, count as usize)
        };

        let start_byte = byte_index(s, start_char);
        let end_byte = byte_index(&s[start_byte..], char_count) + start_byte;
        &s[start_byte..end_byte]
    }
}

/// Three-argument SUBSTRING in SQL.
///
/// (Calcite desugars SUBSTR into SUBSTRING.)
#[doc(hidden)]
pub fn substring3___(value: SqlString, left: i32, count: i32) -> SqlString {
    SqlString::maybe_reuse(substring3_impl(value.str(), left, count), &value)
}

some_function3!(substring3, SqlString, i32, i32, SqlString);

/// Returns the bytewise index in `s` corresponding to characterwise index
/// `char_index`.  If `char_index` is beyond the end of `s`, returns `s.len()`.
pub(crate) fn byte_index(s: &str, char_index: usize) -> usize {
    if char_index < s.len() {
        for (char_count, (byte_index, _)) in s.char_indices().enumerate() {
            if char_index == char_count {
                return byte_index;
            }
        }
    }
    s.len()
}

/// Returns the bytewise index in `s` corresponding to characterwise index
/// `char_index`, where character indexes count backward from the end of the
/// string, such that zero designates the last character in `s`.  If
/// `char_index` is greater than or equal to the number of characters in `s`,
/// returns `0`.
pub(crate) fn byte_index_rev(s: &str, char_index: usize) -> usize {
    if char_index < s.len() {
        for (char_count, (byte_index, _)) in s.char_indices().rev().enumerate() {
            if char_index == char_count {
                return byte_index;
            }
        }
    }
    0
}

fn substring2_impl(s: &str, left: i32) -> &str {
    // character indexes in SQL start at 1
    let char_index = left.max(1) - 1;
    let byte_index = byte_index(s, char_index as usize);
    &s[byte_index..]
}

/// Two-argument SUBSTRING in SQL.
///
/// (Calcite desugars SUBSTR into SUBSTRING.)
#[doc(hidden)]
pub fn substring2__(value: SqlString, left: i32) -> SqlString {
    let s = value.str();

    // character indexes in SQL start at 1
    let char_index = left.max(1) - 1;
    let byte_index = byte_index(s, char_index as usize);
    SqlString::maybe_reuse(&s[byte_index..], &value)
}

some_function2!(substring2, SqlString, i32, SqlString);

#[doc(hidden)]
pub fn trim_both_s_s(remove: SqlString, value: SqlString) -> SqlString {
    SqlString::maybe_reuse(
        value.str().trim_matches(|c| remove.str().contains(c)),
        &value,
    )
}

some_polymorphic_function2!(trim_both, s, SqlString, s, SqlString, SqlString);

#[doc(hidden)]
pub fn trim_leading_s_s(remove: SqlString, value: SqlString) -> SqlString {
    SqlString::maybe_reuse(
        value.str().trim_start_matches(|c| remove.str().contains(c)),
        &value,
    )
}

some_polymorphic_function2!(trim_leading, s, SqlString, s, SqlString, SqlString);

#[doc(hidden)]
pub fn trim_trailing_s_s(remove: SqlString, value: SqlString) -> SqlString {
    SqlString::maybe_reuse(
        value.str().trim_end_matches(|c| remove.str().contains(c)),
        &value,
    )
}

some_polymorphic_function2!(trim_trailing, s, SqlString, s, SqlString, SqlString);

#[doc(hidden)]
pub fn like2__(value: SqlString, pattern: SqlString) -> bool {
    Like::<false>::like(value.str(), pattern.str()).unwrap()
}

some_function2!(like2, SqlString, SqlString, bool);

#[doc(hidden)]
pub fn rlike__(value: SqlString, re: ParsedRegex) -> bool {
    match re {
        ParsedRegex::Invalid(r, e) => {
            panic!("Invalid regular expression in RLIKE '{}': {}", r, e);
        }
        ParsedRegex::Regex(re) => re.is_match(value.str()),
    }
}

some_function2!(rlike, SqlString, ParsedRegex, bool);

#[doc(hidden)]
pub fn like3___(value: SqlString, pattern: SqlString, escape: SqlString) -> bool {
    let escaped = pattern.str().escape(escape.str()).unwrap();
    Like::<true>::like(value.str(), &escaped).unwrap()
}

some_function3!(like3, SqlString, SqlString, SqlString, bool);

#[doc(hidden)]
pub fn ilike2__(value: SqlString, pattern: SqlString) -> bool {
    // Convert both the value and the pattern to lowercase for case-insensitive comparison
    Like::<false>::like(
        value.str().to_lowercase().as_str(),
        pattern.str().to_lowercase().as_str(),
    )
    .unwrap()
}

some_function2!(ilike2, SqlString, SqlString, bool);

#[doc(hidden)]
pub fn position__(needle: SqlString, haystack: SqlString) -> i32 {
    let s = haystack.str();
    let pos = s.find(needle.str());
    match pos {
        None => 0,
        Some(i) => (s[..i].chars().count() + 1) as i32,
    }
}

some_function2!(position, SqlString, SqlString, i32);

#[doc(hidden)]
pub fn starts_with__(value: SqlString, prefix: SqlString) -> bool {
    value.str().starts_with(prefix.str())
}

some_function2!(starts_with, SqlString, SqlString, bool);

#[doc(hidden)]
pub fn ends_with__(value: SqlString, suffix: SqlString) -> bool {
    value.str().ends_with(suffix.str())
}

some_function2!(ends_with, SqlString, SqlString, bool);

#[doc(hidden)]
pub fn char_length_(value: SqlString) -> i32 {
    value.str().chars().count() as i32
}

some_function1!(char_length, SqlString, i32);

#[doc(hidden)]
pub fn char_length_ref(value: &str) -> i32 {
    value.chars().count() as i32
}

#[doc(hidden)]
pub fn ascii_(value: SqlString) -> i32 {
    if value.str().is_empty() {
        0
    } else {
        value.str().chars().next().unwrap() as u32 as i32
    }
}

some_function1!(ascii, SqlString, i32);

#[doc(hidden)]
pub fn chr_(code: i32) -> SqlString {
    if code < 0 {
        SqlString::default()
    } else {
        let c = char::from_u32(code as u32);
        match c {
            None => SqlString::default(),
            Some(v) => SqlString::from(v),
        }
    }
}

some_function1!(chr, i32, SqlString);

#[doc(hidden)]
pub fn repeat__(value: SqlString, count: i32) -> SqlString {
    if count <= 0 {
        SqlString::default()
    } else {
        SqlString::from_concat_iterator(std::iter::repeat_n(value.str(), count as usize))
    }
}

some_function2!(repeat, SqlString, i32, SqlString);

#[doc(hidden)]
pub fn overlay3___(source: SqlString, replacement: SqlString, position: i32) -> SqlString {
    let len = char_length_ref(replacement.str());
    overlay4____(source, replacement, position, len)
}

some_function3!(overlay3, SqlString, SqlString, i32, SqlString);

#[doc(hidden)]
pub fn overlay4____(
    source: SqlString,
    replacement: SqlString,
    position: i32,
    remove: i32,
) -> SqlString {
    let mut remove = remove;
    if remove < 0 {
        remove = 0;
    }
    if position <= 0 {
        source
    } else if position > char_length_ref(source.str()) {
        concat_s_s(source, replacement)
    } else {
        let start = substring3_impl(source.str(), 1, position - 1);
        let middle = replacement.str();
        let end = substring2_impl(source.str(), position + remove);
        SqlString::from_concat(&[start, middle, end])
    }
}

some_function4!(overlay4, SqlString, SqlString, i32, i32, SqlString);

#[doc(hidden)]
pub fn lower_(source: SqlString) -> SqlString {
    SqlString::from(source.str().to_lowercase())
}

some_function1!(lower, SqlString, SqlString);

#[doc(hidden)]
pub fn upper_(source: SqlString) -> SqlString {
    SqlString::from(source.str().to_uppercase())
}

some_function1!(upper, SqlString, SqlString);

#[doc(hidden)]
pub fn initcap_(source: SqlString) -> SqlString {
    let mut result = String::with_capacity(source.str().len());
    let mut capitalize_next = true;
    for c in source.str().chars() {
        if c.is_alphanumeric() {
            if capitalize_next {
                for r in c.to_uppercase() {
                    result.push(r);
                }
                capitalize_next = false;
            } else {
                for r in c.to_lowercase() {
                    result.push(r);
                }
                capitalize_next = false;
            }
        } else {
            capitalize_next = true;
            result.push(c);
        }
    }
    SqlString::from(result)
}

some_function1!(initcap, SqlString, SqlString);

#[doc(hidden)]
pub fn initcap_spaces_(source: SqlString) -> SqlString {
    let mut result = String::with_capacity(source.str().len());
    let mut capitalize_next = true;
    for c in source.str().chars() {
        if !c.is_whitespace() {
            if capitalize_next {
                for r in c.to_uppercase() {
                    result.push(r);
                }
                capitalize_next = false;
            } else {
                for r in c.to_lowercase() {
                    result.push(r);
                }
                capitalize_next = false;
            }
        } else {
            capitalize_next = true;
            result.push(c);
        }
    }
    SqlString::from(result)
}

some_function1!(initcap_spaces, SqlString, SqlString);

#[doc(hidden)]
pub fn replace___(haystack: SqlString, needle: SqlString, replacement: SqlString) -> SqlString {
    // An empty needle leaves the haystack unchanged
    if needle.str().is_empty() {
        return haystack;
    }
    SqlString::from(haystack.str().replace(needle.str(), replacement.str()))
}

some_function3!(replace, SqlString, SqlString, SqlString, SqlString);

#[doc(hidden)]
pub fn left_s_i32(value: SqlString, n_chars: i32) -> SqlString {
    if n_chars <= 0 {
        return SqlString::new();
    }

    let str = value.str();
    let n_bytes = byte_index(str, n_chars as usize);
    if n_bytes < str.len() {
        SqlString::from_ref(&str[..n_bytes])
    } else {
        value
    }
}

some_polymorphic_function2!(left, s, SqlString, i32, i32, SqlString);

#[doc(hidden)]
pub fn right_s_i32(value: SqlString, n_chars: i32) -> SqlString {
    if n_chars <= 0 {
        return SqlString::new();
    }
    let str = value.str();
    let byte_index = byte_index_rev(str, (n_chars - 1) as usize);
    if byte_index == 0 {
        value
    } else {
        SqlString::from_ref(&str[byte_index..])
    }
}

some_polymorphic_function2!(right, s, SqlString, i32, i32, SqlString);

/// `value` truncated to its first `length` characters, or padded to `length` characters with
/// copies of `fill`, on the left if `left` is true.  An empty `fill` adds no padding.
fn pad(value: SqlString, length: i32, fill: SqlString, left: bool) -> SqlString {
    if length <= 0 {
        return SqlString::new();
    }
    let chars = char_length_ref(value.str());
    if chars >= length {
        return left_s_i32(value, length);
    }
    if fill.str().is_empty() {
        return value;
    }
    let padding: String = fill
        .str()
        .chars()
        .cycle()
        .take((length - chars) as usize)
        .collect();
    let parts = if left {
        [padding.as_str(), value.str()]
    } else {
        [value.str(), padding.as_str()]
    };
    SqlString::from_concat_iterator(parts)
}

#[doc(hidden)]
pub fn lpad___(value: SqlString, length: i32, fill: SqlString) -> SqlString {
    pad(value, length, fill, true)
}

some_function3!(lpad, SqlString, i32, SqlString, SqlString);

#[doc(hidden)]
pub fn rpad___(value: SqlString, length: i32, fill: SqlString) -> SqlString {
    pad(value, length, fill, false)
}

some_function3!(rpad, SqlString, i32, SqlString, SqlString);

#[doc(hidden)]
pub fn split2__(source: SqlString, separators: SqlString) -> Array<SqlString> {
    if separators.str().is_empty() {
        return Arc::new(vec![source]);
    }
    if source.str().is_empty() {
        return Arc::new(vec![]);
    }
    source
        .str()
        .split(separators.str())
        .map(SqlString::from)
        .collect::<Vec<SqlString>>()
        .into()
}

some_function2!(split2, SqlString, SqlString, Array<SqlString>);

#[doc(hidden)]
pub fn split1_(source: SqlString) -> Array<SqlString> {
    split2__(source, SqlString::from_ref(","))
}

some_function1!(split1, SqlString, Array<SqlString>);

#[doc(hidden)]
pub fn reverse_(s: SqlString) -> SqlString {
    let r: String = s.str().chars().rev().collect();
    SqlString::from(r)
}

some_function1!(reverse, SqlString, SqlString);

#[doc(hidden)]
pub fn split_part___(s: SqlString, delimiter: SqlString, n: i32) -> SqlString {
    let parts: Array<SqlString> = split2__(s, delimiter);
    let part_count = parts.len() as i32;

    // Handle negative indices
    let n = if n < 0 { part_count + n + 1 } else { n };

    if n <= 0 || n > part_count {
        return SqlString::new();
    }

    parts[(n - 1) as usize].clone()
}

some_function3!(split_part, SqlString, SqlString, i32, SqlString);

#[doc(hidden)]
pub fn array_to_string2_vec__(value: Array<SqlString>, separator: SqlString) -> SqlString {
    SqlString::from_concat_iterator(Itertools::intersperse(
        value.iter().map(|s| s.str()),
        separator.str(),
    ))
}

some_function2!(array_to_string2_vec, Array<SqlString>, SqlString, SqlString);

#[doc(hidden)]
pub fn array_to_string2Nvec__(value: Array<Option<SqlString>>, separator: SqlString) -> SqlString {
    SqlString::from_concat_iterator(Itertools::intersperse(
        value.iter().flatten().map(|s| s.str()),
        separator.str(),
    ))
}

some_function2!(
    array_to_string2Nvec,
    Array<Option<SqlString>>,
    SqlString,
    SqlString
);

#[doc(hidden)]
pub fn array_to_string3_vec___(
    value: Array<SqlString>,
    separator: SqlString,
    _null_value: SqlString,
) -> SqlString {
    array_to_string2_vec__(value, separator)
}

some_function3!(
    array_to_string3_vec,
    Array<SqlString>,
    SqlString,
    SqlString,
    SqlString
);

#[doc(hidden)]
pub fn array_to_string3Nvec___(
    value: Array<Option<SqlString>>,
    separator: SqlString,
    null_value: SqlString,
) -> SqlString {
    SqlString::from_concat_iterator(Itertools::intersperse(
        value
            .iter()
            .map(|s| s.as_ref().unwrap_or(&null_value).str()),
        separator.str(),
    ))
}

some_function3!(
    array_to_string3Nvec,
    Array<Option<SqlString>>,
    SqlString,
    SqlString,
    SqlString
);

/// Panics on invalid JSON.
#[doc(hidden)]
#[allow(deprecated)]
pub fn parse_json_s(value: SqlString) -> Variant {
    serde_json::from_str::<Variant>(value.str()).unwrap_or_else(|e| {
        panic!(
            "PARSE_JSON: invalid JSON '{}': {e}; use TRY_PARSE_JSON to return NULL for invalid input",
            value.str()
        )
    })
}

#[doc(hidden)]
#[allow(deprecated)]
pub fn parse_json_nullN(_value: Option<()>) -> Option<Variant> {
    None
}

some_polymorphic_function1!(parse_json, s, SqlString, LegacyVariant);

/// Returns None on invalid JSON.
#[doc(hidden)]
#[allow(deprecated)]
pub fn try_parse_json_s(value: SqlString) -> Option<Variant> {
    serde_json::from_str::<Variant>(value.str()).ok()
}

#[doc(hidden)]
#[allow(deprecated)]
pub fn try_parse_json_nullN(_value: Option<()>) -> Option<Variant> {
    None
}

some_polymorphic_null_function1!(try_parse_json, s, SqlString, LegacyVariant);

#[doc(hidden)]
#[allow(deprecated)]
pub fn to_json_V(value: Variant) -> Option<SqlString> {
    match value.to_json_string() {
        Ok(s) => Some(SqlString::from(s)),
        _ => None,
    }
}

some_polymorphic_null_function1!(to_json, V, LegacyVariant, SqlString);

#[doc(hidden)]
pub fn to_json_nullN(_value: Option<()>) -> Option<SqlString> {
    None
}

#[doc(hidden)]
#[derive(Debug, Clone)]
pub enum ParsedRegex {
    Regex(Regex),
    // The expression and the error produced while parsing
    Invalid(SqlString, String),
}

#[doc(hidden)]
pub fn make_regex_(re: SqlString) -> ParsedRegex {
    match Regex::new(re.str()) {
        Ok(r) => ParsedRegex::Regex(r),
        Err(e) => {
            warn!(
                "failed to parse '{}' as a regular expression: {}",
                re,
                e.to_string()
            );
            ParsedRegex::Invalid(re, e.to_string())
        }
    }
}

some_function1!(make_regex, SqlString, ParsedRegex);

#[doc(hidden)]
pub fn regexp_replace3___(str: SqlString, re: ParsedRegex, repl: SqlString) -> SqlString {
    match re {
        ParsedRegex::Invalid(r, e) => {
            panic!("Invalid regular expression in REPLACE '{}': {}", r, e);
        }
        ParsedRegex::Regex(re) => {
            SqlString::maybe_reuse(re.replace_all(str.str(), repl.str()).as_ref(), &str)
        }
    }
}

some_function3!(
    regexp_replace3,
    SqlString,
    ParsedRegex,
    SqlString,
    SqlString
);

#[doc(hidden)]
pub fn regexp_replace2__(str: SqlString, re: ParsedRegex) -> SqlString {
    regexp_replace3___(str, re, SqlString::new())
}

some_function2!(regexp_replace2, SqlString, ParsedRegex, SqlString);

#[doc(hidden)]
pub fn concat_ws___(sep: SqlString, left: SqlString, right: SqlString) -> SqlString {
    SqlString::from_concat(&[left.str(), sep.str(), right.str()])
}

#[doc(hidden)]
pub fn concat_wsN__(
    sep: Option<SqlString>,
    left: SqlString,
    right: SqlString,
) -> Option<SqlString> {
    let sep = sep?;
    Some(concat_ws___(sep, left, right))
}

#[doc(hidden)]
pub fn concat_ws_N_(sep: SqlString, left: Option<SqlString>, right: SqlString) -> SqlString {
    match left {
        None => right,
        Some(left) => concat_ws___(sep, left, right),
    }
}

#[doc(hidden)]
pub fn concat_ws_NN(
    sep: SqlString,
    left: Option<SqlString>,
    right: Option<SqlString>,
) -> SqlString {
    match (left, right) {
        (None, None) => SqlString::new(),
        (None, Some(right)) => right,
        (Some(left), None) => left,
        (Some(left), Some(right)) => concat_ws___(sep, left, right),
    }
}

#[doc(hidden)]
pub fn concat_wsNN_(
    sep: Option<SqlString>,
    left: Option<SqlString>,
    right: SqlString,
) -> Option<SqlString> {
    let sep = sep?;
    Some(concat_ws_N_(sep, left, right))
}

#[doc(hidden)]
pub fn concat_ws__N(sep: SqlString, left: SqlString, right: Option<SqlString>) -> SqlString {
    match right {
        None => left,
        Some(right) => concat_ws___(sep, left, right),
    }
}

#[doc(hidden)]
pub fn concat_wsN_N(
    sep: Option<SqlString>,
    left: SqlString,
    right: Option<SqlString>,
) -> Option<SqlString> {
    let sep = sep?;
    Some(concat_ws__N(sep, left, right))
}

#[doc(hidden)]
pub fn concat_wsNNN(
    sep: Option<SqlString>,
    left: Option<SqlString>,
    right: Option<SqlString>,
) -> Option<SqlString> {
    let sep = sep?;
    Some(concat_ws_NN(sep, left, right))
}

#[doc(hidden)]
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::{
        SqlString, array_to_string2_vec__, array_to_string2Nvec__, array_to_string3Nvec___,
        byte_index, byte_index_rev, left_s_i32, right_s_i32, substring2__, substring3___,
    };

    use dbsp::storage::file::to_bytes;
    use rkyv::from_bytes;
    use size_of::SizeOf;

    #[test]
    fn rkyv_serialize_deserialize_sqlstring() {
        let s = SqlString::from_ref("abc1✅");
        let archived = to_bytes(&s).unwrap();
        let deserialized: SqlString = from_bytes(&archived).unwrap();
        assert_eq!(s.str(), deserialized.str());
    }

    #[test]
    fn sizeof_sqlstring() {
        let s = SqlString::from_ref("abcdefghijklmnopqrstuvwxyz");
        let total_size = SizeOf::size_of(&s);

        // The exact size may depend on the architecture's pointer size.
        dbg!(&total_size);
        assert!(total_size.total_bytes() > 26);
        assert!(total_size.shared_bytes() >= 26);
    }

    #[test]
    fn test_byte_index() {
        for (s, byte_offsets) in [
            // ASCII letters plus 2-byte e with acute accent.
            ("abcdéfg", vec![0, 1, 2, 3, 4, 6, 7, 8]),
            // Japanese katakana, 3 bytes each.
            ("アイウエオ", vec![0, 3, 6, 9, 12, 15]),
        ] {
            for (char_offset, byte_offset) in byte_offsets.iter().copied().enumerate() {
                assert_eq!(byte_index(s, char_offset), byte_offset);
                assert_eq!(
                    left_s_i32(SqlString::from_ref(s), char_offset as i32),
                    SqlString::from_ref(&s[..byte_offset])
                );
                assert_eq!(
                    substring2__(SqlString::from_ref(s), (char_offset + 1) as i32),
                    SqlString::from_ref(&s[byte_offset..])
                );
                for (char_count, end_byte_offset) in
                    byte_offsets[char_offset..].iter().copied().enumerate()
                {
                    assert_eq!(
                        substring3___(
                            SqlString::from_ref(s),
                            (char_offset + 1) as i32,
                            char_count as i32
                        ),
                        SqlString::from_ref(&s[byte_offset..end_byte_offset])
                    );
                }
            }
            for (char_offset, byte_offset) in byte_offsets.iter().copied().rev().skip(1).enumerate()
            {
                assert_eq!(byte_index_rev(s, char_offset), byte_offset);
                assert_eq!(
                    right_s_i32(SqlString::from_ref(s), (char_offset + 1) as i32),
                    SqlString::from_ref(&s[byte_offset..])
                )
            }
            assert_eq!(left_s_i32(SqlString::from_ref(s), 0), SqlString::new());
            assert_eq!(right_s_i32(SqlString::from_ref(s), 0), SqlString::new());
        }
    }

    #[test]
    fn empty() {
        assert_eq!(
            SqlString::from_concat(&["", "", "", ""]),
            SqlString::from("")
        );
    }

    #[test]
    fn concat() {
        assert_eq!(
            SqlString::from_concat(&["a", "xyzzy", "✨", "", "c", "plop"]),
            SqlString::from("axyzzy✨cplop")
        );
    }

    #[test]
    fn array_to_string_vec() {
        assert_eq!(
            array_to_string2_vec__(
                Arc::new(vec![
                    SqlString::from("xyzzy"),
                    SqlString::from("quux"),
                    SqlString::from("カキクケコ"),
                    SqlString::from("foo"),
                ]),
                SqlString::from("_"),
            ),
            SqlString::from("xyzzy_quux_カキクケコ_foo")
        );
        assert_eq!(
            array_to_string2Nvec__(
                Arc::new(vec![
                    None,
                    Some(SqlString::from("xyzzy")),
                    Some(SqlString::from("quux")),
                    None,
                    Some(SqlString::from("foo")),
                    None,
                ]),
                SqlString::from("_"),
            ),
            SqlString::from("xyzzy_quux_foo")
        );
        assert_eq!(
            array_to_string3Nvec___(
                Arc::new(vec![
                    None,
                    Some(SqlString::from("Tokyo(東京)")),
                    Some(SqlString::from("quux")),
                    None,
                    Some(SqlString::from("foo")),
                    None,
                ]),
                SqlString::from("_"),
                SqlString::from("#"),
            ),
            SqlString::from("#_Tokyo(東京)_quux_#_foo_#")
        );
    }
}

#[doc(hidden)]
pub fn md5_s(source: SqlString) -> SqlString {
    let mut hasher = Md5::new();
    hasher.update(source.str());
    let result = hasher.finalize();
    SqlString::from(format!("{:x}", result))
}

some_polymorphic_function1!(md5, s, SqlString, SqlString);

#[doc(hidden)]
pub fn xxhash_s_i64(source: SqlString, seed: i64) -> i64 {
    let hash = xxh64(source.str().as_bytes(), seed as u64);
    hash as i64
}

some_polymorphic_function2!(xxhash, s, SqlString, i64, i64, i64);

#[cfg(test)]
mod test {
    #[cfg(feature = "small-string")]
    use super::repr::INLINE_CAP;
    /// The samples are around this length with and without the feature.
    #[cfg(not(feature = "small-string"))]
    const INLINE_CAP: usize = 15;

    /// Returns true if a string of `len` bytes is stored inline.
    fn inline(len: usize) -> bool {
        cfg!(feature = "small-string") && len <= INLINE_CAP
    }
    use crate::SqlString;
    use arcstr::ArcStr;
    use rkyv::{option::ArchivedOption, string::ArchivedString};
    use std::hash::{BuildHasher, RandomState};

    /// Strings around the inline limit, with multi-byte characters at the
    /// limit.
    fn samples() -> Vec<String> {
        let mut v: Vec<String> = (0..=INLINE_CAP + 8).map(|n| "x".repeat(n)).collect();
        // A different byte at each position.
        let digits = "0123456789abcdefghijklmnopqrstuvwxyz";
        v.extend((0..=INLINE_CAP + 8).map(|n| digits[..n].to_string()));
        v.extend(
            [
                "",
                "a",
                "\u{e9}",
                "Customer#000000001",
                "STANDARD POLISHED BRASS",
            ]
            .map(String::from),
        );
        // A 2-byte character that ends at the limit - 1, the limit, and the
        // limit + 1.
        for n in [INLINE_CAP - 3, INLINE_CAP - 2, INLINE_CAP - 1] {
            v.push(format!("{}\u{e9}", "y".repeat(n)));
        }
        // 4-byte characters.
        for n in 1..=INLINE_CAP / 4 + 1 {
            v.push("\u{1F600}".repeat(n));
        }
        v
    }

    #[test]
    fn sql_string_size() {
        let size = if cfg!(feature = "small-string") {
            INLINE_CAP + 1
        } else {
            std::mem::size_of::<usize>()
        };
        assert_eq!(std::mem::size_of::<SqlString>(), size);
        // This is the same, the None is optimized away
        assert_eq!(
            std::mem::size_of::<SqlString>(),
            std::mem::size_of::<Option<SqlString>>()
        );

        // This None isn't optimized away here, ideally it would be
        assert!(
            std::mem::size_of::<ArchivedString>()
                < std::mem::size_of::<ArchivedOption<ArchivedString>>()
        )
    }

    #[test]
    fn inline_limit() {
        for s in samples() {
            let mid = (0..=s.len() / 2)
                .rev()
                .find(|&i| s.is_char_boundary(i))
                .unwrap();
            let from_ref = SqlString::from_ref(&s);
            assert_eq!(from_ref.str(), s);
            assert_eq!(from_ref.len(), s.len());
            assert_eq!(from_ref.is_empty(), s.is_empty());
            assert_eq!(from_ref.is_inline(), inline(s.len()), "{s:?}");

            // All the constructors give the same text and representation.
            for other in [
                SqlString::from(s.clone()),
                SqlString::from(ArcStr::from(s.as_str())),
                SqlString::from_concat(&[&s]),
                SqlString::from_concat(&[&s[..mid], "", &s[mid..]]),
                SqlString::from_concat_iterator(s.split_inclusive('x')),
                from_ref.clone(),
            ] {
                assert_eq!(other.str(), s);
                assert_eq!(other.is_inline(), from_ref.is_inline());
            }
        }
        assert_eq!(SqlString::new().is_inline(), inline(0));
        assert_eq!(SqlString::new(), SqlString::from_ref(""));
        assert_eq!(SqlString::from('\u{1F600}').is_inline(), inline(4));
    }

    #[test]
    fn clone_shares_heap_string() {
        let long = SqlString::from_ref(&"z".repeat(40));
        let copy = long.clone();
        assert!(std::ptr::eq(
            long.as_arcstr().unwrap().as_ptr(),
            copy.as_arcstr().unwrap().as_ptr()
        ));
        assert_eq!(ArcStr::strong_count(long.as_arcstr().unwrap()), Some(2));
        drop(copy);
        assert_eq!(ArcStr::strong_count(long.as_arcstr().unwrap()), Some(1));
    }

    #[test]
    fn maybe_reuse() {
        let long = SqlString::from_ref(&"z".repeat(40));
        let same = SqlString::maybe_reuse(long.str(), &long);
        assert_eq!(ArcStr::strong_count(long.as_arcstr().unwrap()), Some(2));
        assert_eq!(same, long);

        let suffix = SqlString::maybe_reuse(&long.str()[1..], &long);
        assert_eq!(suffix.str(), &long.str()[1..]);
        let short = SqlString::maybe_reuse(&long.str()[..5], &long);
        assert_eq!(short.is_inline(), inline(5));
        assert_eq!(short.str(), "zzzzz");

        let inline = SqlString::from_ref("abc");
        assert_eq!(SqlString::maybe_reuse(inline.str(), &inline), inline);
    }

    /// Order, equality, and hash are those of the text, so they do not depend
    /// on how each side is stored.
    #[test]
    fn text_semantics() {
        let hasher = RandomState::new();
        let samples = samples();
        for a in &samples {
            let sa = SqlString::from_ref(a);
            assert_eq!(hasher.hash_one(&sa), hasher.hash_one(a.as_str()));
            assert_eq!(
                hasher.hash_one(&sa),
                hasher.hash_one(ArcStr::from(a.as_str()))
            );
            for b in &samples {
                let sb = SqlString::from_ref(b);
                assert_eq!(sa.cmp(&sb), a.cmp(b), "{a:?} {b:?}");
                assert_eq!(sa == sb, a == b);
            }
        }
    }

    #[test]
    fn debug_and_display() {
        for s in ["abc", &"q".repeat(30)] {
            let v = SqlString::from_ref(s);
            assert_eq!(format!("{v:?}"), format!("SqlString({s:?})"));
            assert_eq!(format!("{v}"), s);
            assert_eq!(format!("{v:>35}"), format!("{s:>35}"));
        }
    }

    #[test]
    fn serde_round_trip() {
        for s in samples() {
            let v = SqlString::from_ref(&s);
            let json = serde_json::to_string(&v).unwrap();
            assert_eq!(json, serde_json::to_string(&s).unwrap());
            let back: SqlString = serde_json::from_str(&json).unwrap();
            assert_eq!(back, v);
            assert_eq!(back.is_inline(), v.is_inline());

            // An escaped string comes to the visitor as an owned string.
            let escaped = format!("\"\\u0041{}\"", s);
            let back: SqlString = serde_json::from_str(&escaped).unwrap();
            assert_eq!(back.str(), format!("A{s}"));
        }
    }

    #[test]
    fn rkyv_round_trip() {
        for s in samples() {
            let v = SqlString::from_ref(&s);
            let bytes = dbsp::storage::file::to_bytes(&v).unwrap();
            // The archived form is the same as the form of a `String`.
            assert_eq!(
                bytes.as_slice(),
                dbsp::storage::file::to_bytes(&s).unwrap().as_slice()
            );
            let back: SqlString = dbsp::trace::unaligned_deserialize(&bytes);
            assert_eq!(back, v);
            assert_eq!(back.is_inline(), v.is_inline());
        }
    }
}

/// A `SqlString` archives to `ArchivedString`, whose hash already matches the
/// decoded one, so only the decoded side needs saying.
impl crate::__HashRepr for SqlString {
    const FAITHFUL: bool = true;

    #[inline]
    fn hash_repr<H: ::std::hash::Hasher>(&self, state: &mut H) {
        ::std::hash::Hash::hash(self, state)
    }
}
