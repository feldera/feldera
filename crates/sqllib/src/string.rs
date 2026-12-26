//! SQL String operations.
//!

// SqlString is implemented based on the ArcStr crate.
// The module contains various string operations.

#![allow(non_snake_case)]
use crate::{
    array::Array, some_function1, some_function2, some_function3, some_function4,
    some_polymorphic_function1, some_polymorphic_function2,
};

use arcstr::ArcStr;
use core::fmt::Error;
use feldera_macros::IsNone;
use feldera_types::error::debug_detail;
use feldera_types::panic_summary::panic_with_summary;
use feldera_types::{deserialize_without_context, serialize_without_context};
use itertools::Itertools;
use like::Escape;
use md5::{Digest, Md5};
use regex::Regex;
use rkyv::{
    DeserializeUnsized, Fallible, SerializeUnsized,
    string::{ArchivedString, StringResolver},
};
use serde::{Deserialize, Serialize};
use size_of::{Context, SizeOf};
use std::{
    cmp::max,
    fmt::{Display, Formatter},
    mem::{MaybeUninit, transmute},
    sync::Arc,
};
use tracing::{debug, warn};
use xxhash_rust::xxh64::xxh64;

type StringRef = ArcStr;

/// An immutable reference counted string.
#[derive(
    Clone, Default, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize, IsNone,
)]
#[serde(transparent)]
pub struct SqlString(StringRef);

/// String representation used by the Feldera SQL runtime
impl SqlString {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_ref(value: &str) -> Self {
        SqlString(StringRef::from(value))
    }

    /// Constructs a `SqlString` that contains `value`.
    ///
    /// If `candidate` is the same as `value`, then reuses it instead of
    /// allocating a new string and copying into it.
    pub fn maybe_reuse(value: &str, candidate: &SqlString) -> Self {
        if value.as_ptr() == candidate.str().as_ptr() && value.len() == candidate.len() {
            candidate.clone()
        } else {
            SqlString(StringRef::from(value))
        }
    }

    /// Constructs a `SqlString` that contains all of `strings` concatenated.
    ///
    /// This is more efficient than concatenating into a `String` and then
    /// converting it to a `SqlString` because `ArcStr::from` always allocates
    /// and copies.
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
        fn copy_bytes_uninit(dst: &mut [MaybeUninit<u8>], src: &[u8]) {
            // SAFETY: &[T] and &[MaybeUninit<T>] have the same layout.
            let src: &[MaybeUninit<u8>] = unsafe { transmute(src) };
            dst.copy_from_slice(src);
        }

        let strings = strings.into_iter();
        let len = strings.clone().map(|s| s.len()).sum::<usize>();
        if len > 0 {
            Self(unsafe {
                ArcStr::init_with_unchecked(len, |buf| {
                    let mut offset = 0;
                    for s in strings {
                        let end = offset + s.len();
                        copy_bytes_uninit(&mut buf[offset..end], s.as_bytes());
                        offset = end;
                    }
                    debug_assert_eq!(offset, len);
                })
            })
        } else {
            // `ArcStr::init_with_unchecked()` panics for zero-length output
            // (see https://github.com/thomcc/arcstr/issues/67).
            Self(ArcStr::new())
        }
    }

    pub fn str(&self) -> &str {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

serialize_without_context!(SqlString);
deserialize_without_context!(SqlString);

impl Display for SqlString {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        self.str().fmt(f)
    }
}

impl From<ArcStr> for SqlString {
    fn from(value: ArcStr) -> Self {
        SqlString(value)
    }
}

impl From<String> for SqlString {
    fn from(value: String) -> Self {
        SqlString(StringRef::from(value))
    }
}

impl From<char> for SqlString {
    fn from(value: char) -> Self {
        // This avoids allocating and destroying a `String`.
        SqlString(StringRef::from(value.encode_utf8(&mut [0; 4])))
    }
}

impl From<&str> for SqlString {
    fn from(value: &str) -> Self {
        SqlString::from_ref(value)
    }
}

impl AsRef<ArcStr> for SqlString {
    fn as_ref(&self) -> &ArcStr {
        &self.0
    }
}

impl SizeOf for SqlString {
    fn size_of_children(&self, context: &mut Context) {
        self.0.size_of_children(context);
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

/// True if `value` matches the `LIKE` pattern `pattern`.  If `ESCAPED`, a backslash turns the
/// next character of the pattern into a literal, as in the result of `escape_pattern`.
fn like_matches<const ESCAPED: bool>(value: &str, pattern: &str) -> bool {
    let (value, pattern) = (value.as_bytes(), pattern.as_bytes());
    // The offset of the character that follows the one at offset `v` of `value`
    let next_char = |v: usize| {
        let is_continuation = |byte: &&u8| (**byte & 0xC0) == 0x80;
        v + 1 + value[v + 1..].iter().take_while(is_continuation).count()
    };
    // The offset of the literal byte for the pattern element at `p`
    let literal = |p: usize| {
        if ESCAPED && pattern[p] == b'\\' {
            p + 1
        } else {
            p
        }
    };
    // The first offset in `value`, starting at `v`, where the pattern element at `p` can match
    let find = |v: usize, p: usize| match pattern[p] {
        b'%' | b'_' => v,
        _ => {
            let byte = pattern[literal(p)];
            let distance = value[v..].iter().position(|b| *b == byte);
            distance.map_or(value.len(), |distance| v + distance)
        }
    };

    let (mut v, mut p) = (0, 0);
    // The offsets after the last '%'.  The '%'s before the last one never have to match more.
    let mut after_percent = None;
    while v < value.len() {
        match pattern.get(p) {
            Some(b'%') => {
                p += 1;
                if p == pattern.len() {
                    return true;
                }
                v = find(v, p);
                after_percent = Some((v, p));
            }
            Some(b'_') => (v, p) = (next_char(v), p + 1),
            Some(_) if pattern[literal(p)] == value[v] => (v, p) = (v + 1, literal(p) + 1),
            _ => {
                let Some((percent_v, percent_p)) = after_percent else {
                    return false;
                };
                // The last '%' matches more characters
                p = percent_p;
                v = find(next_char(percent_v), p);
                after_percent = Some((v, p));
            }
        }
    }
    // The rest of the pattern must match the empty string
    pattern[p..].iter().all(|byte| *byte == b'%')
}

#[doc(hidden)]
pub fn like2__(value: SqlString, pattern: SqlString) -> bool {
    like_matches::<false>(value.str(), pattern.str())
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

/// Convert the `pattern` of `operator` (`LIKE` or `ILIKE`) to use a backslash as the
/// escape character.  Panics if the pattern or the escape string is invalid.
fn escape_pattern(operator: &str, pattern: &SqlString, escape: &SqlString) -> String {
    let (pattern, escape) = (pattern.str(), escape.str());
    pattern.escape(escape).unwrap_or_else(|e| {
        panic_with_summary(
            format!("Invalid pattern in {operator} '{pattern}' ESCAPE '{escape}': {e}"),
            format!("Invalid pattern in {operator} [value withheld] ESCAPE [value withheld]: {e}"),
        )
    })
}

#[doc(hidden)]
pub fn like3___(value: SqlString, pattern: SqlString, escape: SqlString) -> bool {
    let escaped = escape_pattern("LIKE", &pattern, &escape);
    like_matches::<true>(value.str(), &escaped)
}

some_function3!(like3, SqlString, SqlString, SqlString, bool);

#[doc(hidden)]
pub fn ilike2__(value: SqlString, pattern: SqlString) -> bool {
    // Convert both the value and the pattern to lowercase for case-insensitive comparison
    like_matches::<false>(&value.str().to_lowercase(), &pattern.str().to_lowercase())
}

some_function2!(ilike2, SqlString, SqlString, bool);

#[doc(hidden)]
pub fn ilike3___(value: SqlString, pattern: SqlString, escape: SqlString) -> bool {
    // The escape character is case-sensitive, so convert to lowercase after escaping
    let escaped = escape_pattern("ILIKE", &pattern, &escape);
    like_matches::<true>(&value.str().to_lowercase(), &escaped.to_lowercase())
}

some_function3!(ilike3, SqlString, SqlString, SqlString, bool);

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
        SqlString(ArcStr::repeat(value.str(), count as usize))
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
        let end = substring2_impl(source.str(), position.saturating_add(remove));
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
    split2__(source, SqlString(arcstr::literal!(",")))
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
            // The expression can come from a column, and the error quotes it.
            let kind = match &e {
                regex::Error::CompiledTooBig(_) => "it is too big when compiled",
                _ => "it is not valid",
            };
            warn!(
                "failed to parse a regular expression: {kind}; the expression is in the log at the debug level"
            );
            debug!(
                "{}",
                debug_detail(&format!(
                    "failed to parse '{}' as a regular expression: {e}",
                    re.str()
                ))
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
pub(crate) mod tests {
    use std::sync::Arc;

    /// The events that this thread logs while `f` runs, as their level and the
    /// text of all their fields (the message and any other field).
    pub(crate) fn capture_events(f: impl FnOnce()) -> Vec<(tracing::Level, String)> {
        use std::sync::Mutex;
        use tracing::field::{Field, Visit};
        use tracing::span::{Attributes, Id, Record};

        struct Message(String);
        impl Visit for Message {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                if !self.0.is_empty() {
                    self.0.push(' ');
                }
                if field.name() == "message" {
                    self.0.push_str(&format!("{value:?}"));
                } else {
                    self.0.push_str(&format!("{}={value:?}", field.name()));
                }
            }
        }

        type Events = Arc<Mutex<Vec<(tracing::Level, String)>>>;
        struct Capture(Events);
        impl tracing::Subscriber for Capture {
            fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _: &Attributes<'_>) -> Id {
                Id::from_u64(1)
            }
            fn record(&self, _: &Id, _: &Record<'_>) {}
            fn record_follows_from(&self, _: &Id, _: &Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                let mut message = Message(String::new());
                event.record(&mut message);
                self.0
                    .lock()
                    .unwrap()
                    .push((*event.metadata().level(), message.0));
            }
            fn enter(&self, _: &Id) {}
            fn exit(&self, _: &Id) {}
        }

        let events = Events::default();
        // `tracing` keeps a global maximum level and a cache of which events each subscriber
        // wants; tests on other threads can leave `debug` off. A subscriber that lives for
        // the whole test binary, and a cache rebuild, keep the events of this capture.
        static KEEP: std::sync::LazyLock<tracing::Dispatch> =
            std::sync::LazyLock::new(|| tracing::Dispatch::new(Capture(Default::default())));
        std::sync::LazyLock::force(&KEEP);
        tracing::subscriber::with_default(Capture(events.clone()), || {
            tracing::callsite::rebuild_interest_cache();
            f()
        });
        events.lock().unwrap().clone()
    }

    /// A regular expression from a column stays out of the log lines at
    /// `info` and above.
    #[test]
    fn invalid_regex_is_logged_at_debug_only() {
        let events = capture_events(|| {
            let parsed = crate::string::make_regex_(SqlString::from_ref("secret[42"));
            assert!(matches!(parsed, crate::string::ParsedRegex::Invalid(..)));
        });
        let info_and_above: Vec<_> = events
            .iter()
            .filter(|(level, _)| *level <= tracing::Level::INFO)
            .collect();
        assert_eq!(info_and_above.len(), 1, "{events:?}");
        assert!(
            info_and_above
                .iter()
                .all(|(_, text)| !text.contains("secret")),
            "{events:?}"
        );
        assert!(
            events
                .iter()
                .any(|(level, message)| *level == tracing::Level::DEBUG
                    && message.contains("secret")),
            "{events:?}"
        );
    }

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
    use crate::SqlString;
    use crate::string::{ilike3___, like_matches, like3___};
    use feldera_types::panic_summary::catch_with_summary;
    use like::Like;
    use rkyv::{option::ArchivedOption, string::ArchivedString};

    /// The panic for an invalid escape quotes the pattern in its message, and not in its summary.
    #[test]
    fn invalid_escape_panics_with_a_summary() {
        const NO_CHARACTER: &str = "missing or illegal character following the escape character";
        const TOO_LONG: &str = "escape must be one character";
        type Like3 = fn(SqlString, SqlString, SqlString) -> bool;
        let cases: [(&str, Like3, &str, &str, &str); 4] = [
            ("LIKE", like3___, "secret#", "#", NO_CHARACTER),
            ("LIKE", like3___, "secret", "##", TOO_LONG),
            ("ILIKE", ilike3___, "secret#", "#", NO_CHARACTER),
            ("ILIKE", ilike3___, "secret", "##", TOO_LONG),
        ];
        for (operator, like, pattern, escape, reason) in cases {
            let (payload, summary) = catch_with_summary(|| {
                like(
                    SqlString::from_ref("a"),
                    SqlString::from_ref(pattern),
                    SqlString::from_ref(escape),
                )
            })
            .unwrap_err();
            assert_eq!(
                payload.downcast_ref::<String>().unwrap(),
                &format!("Invalid pattern in {operator} '{pattern}' ESCAPE '{escape}': {reason}")
            );
            assert_eq!(
                summary.unwrap(),
                format!(
                    "Invalid pattern in {operator} [value withheld] ESCAPE [value withheld]: {reason}"
                )
            );
        }
    }

    /// All the strings with at most `length` elements of `alphabet`
    fn strings(alphabet: &[&str], length: usize) -> Vec<String> {
        let mut result = vec![String::new()];
        let mut start = 0;
        for _ in 0..length {
            let end = result.len();
            for i in start..end {
                for element in alphabet {
                    result.push(format!("{}{element}", result[i]));
                }
            }
            start = end;
        }
        result
    }

    /// Validated on the crate `like`, a translation of the Postgres implementation
    #[test]
    fn like_agrees_with_the_like_crate() {
        // 'é' and 'è' differ only in their second byte
        let values = strings(&["a", "é", "è", "%", "\\"], 4);
        for pattern in strings(&["a", "é", "%", "_", "\\"], 4) {
            for value in &values {
                let expected = Like::<false>::like(value.as_str(), &pattern).unwrap();
                let actual = like_matches::<false>(value, &pattern);
                assert_eq!(actual, expected, "'{value}' LIKE '{pattern}'");
            }
        }
        for pattern in strings(&["a", "é", "%", "_", "\\%", "\\\\"], 4) {
            for value in &values {
                let expected = Like::<true>::like(value.as_str(), &pattern).unwrap();
                let actual = like_matches::<true>(value, &pattern);
                assert_eq!(actual, expected, "'{value}' LIKE '{pattern}' ESCAPE '\\'");
            }
        }
    }

    #[test]
    fn sql_string_size() {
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
