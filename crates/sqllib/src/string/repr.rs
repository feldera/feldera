//! In-memory representation of [`SqlString`](super::SqlString).
//!
//! A string of [`INLINE_CAP`] bytes or less is kept inline. Clone and drop of
//! an inline string copy bytes and do not touch shared memory. A longer string
//! is a reference counted [`ArcStr`].
//!
//! The representation is for memory only. The rkyv and serde forms are the
//! text, so this module does not change the storage or wire formats.

use arcstr::ArcStr;
use std::mem::{MaybeUninit, size_of};

/// Maximum length in bytes of an inline string.
///
/// 15 makes `SqlString` 16 bytes. 23 (24 bytes) keeps more strings inline,
/// but costs 8 more bytes for each string that rows share, such as the
/// columns that a join copies from one row into many output rows.
pub(super) const INLINE_CAP: usize = 15;

/// Length of an inline string.
///
/// An enum and not a `u8`, so that the compiler can put the `Repr::Heap`
/// discriminant and the `Option::None` discriminant into the unused values.
/// This keeps `Repr` and `Option<Repr>` at `INLINE_CAP + 1` bytes.
#[derive(Clone, Copy)]
#[repr(u8)]
#[allow(dead_code)] // The variants are made with `transmute`.
enum InlineLen {
    L0 = 0,
    L1,
    L2,
    L3,
    L4,
    L5,
    L6,
    L7,
    L8,
    L9,
    L10,
    L11,
    L12,
    L13,
    L14,
    L15,
    L16,
    L17,
    L18,
    L19,
    L20,
    L21,
    L22,
    L23,
}

const _: () = assert!(INLINE_CAP <= InlineLen::L23 as usize);

/// A string of `INLINE_CAP` bytes or less.
///
/// Invariant: `buf[..len]` is valid UTF-8.
#[derive(Clone, Copy)]
#[repr(C)]
pub(super) struct Inline {
    len: InlineLen,
    buf: [u8; INLINE_CAP],
}

impl Inline {
    /// Returns `s` as an inline string, or `None` if `s` is too long.
    #[inline]
    pub(super) fn new(s: &str) -> Option<Self> {
        if s.len() > INLINE_CAP {
            return None;
        }
        let mut buf = [0u8; INLINE_CAP];
        buf[..s.len()].copy_from_slice(s.as_bytes());
        // SAFETY: `s.len() <= INLINE_CAP`, and `InlineLen` has a variant for
        // each value in `0..=INLINE_CAP`.
        let len = unsafe { std::mem::transmute::<u8, InlineLen>(s.len() as u8) };
        Some(Self { len, buf })
    }

    /// Returns the concatenation of `strings`, which has length `len`, as an
    /// inline string. `len` must be `INLINE_CAP` or less.
    ///
    /// # Panics
    ///
    /// If the total length of `strings` is not `len`.
    #[inline]
    pub(super) fn concat<'a>(len: usize, strings: impl Iterator<Item = &'a str>) -> Self {
        assert!(len <= INLINE_CAP);
        let mut buf = [0u8; INLINE_CAP];
        let mut offset = 0;
        for s in strings {
            let end = offset + s.len();
            buf[offset..end].copy_from_slice(s.as_bytes());
            offset = end;
        }
        assert_eq!(offset, len);
        // SAFETY: see `new`. `buf[..len]` is a concatenation of `&str`, so
        // it is valid UTF-8.
        let len = unsafe { std::mem::transmute::<u8, InlineLen>(len as u8) };
        Self { len, buf }
    }

    #[inline]
    pub(super) fn as_str(&self) -> &str {
        // SAFETY: the type invariant.
        unsafe { std::str::from_utf8_unchecked(self.buf.get_unchecked(..self.len as usize)) }
    }
}

/// See the module documentation.
#[derive(Clone)]
pub(super) enum Repr {
    Inline(Inline),
    Heap(ArcStr),
}

// The niches of `InlineLen` keep both types at the size of `Inline`.
const _: () = assert!(size_of::<Repr>() == INLINE_CAP + 1);
const _: () = assert!(size_of::<Option<Repr>>() == size_of::<Repr>());

impl Repr {
    #[inline]
    pub(super) fn empty() -> Self {
        Self::Inline(Inline {
            len: InlineLen::L0,
            buf: [0; INLINE_CAP],
        })
    }

    /// Copies `s`. Allocates only if `s` is longer than `INLINE_CAP`.
    #[inline]
    pub(super) fn from_str(s: &str) -> Self {
        match Inline::new(s) {
            Some(inline) => Self::Inline(inline),
            None => Self::Heap(ArcStr::from(s)),
        }
    }

    /// Keeps `s` if it is long, and copies it inline if it is short.
    #[inline]
    pub(super) fn from_arcstr(s: ArcStr) -> Self {
        match Inline::new(&s) {
            Some(inline) => Self::Inline(inline),
            None => Self::Heap(s),
        }
    }

    /// Returns the concatenation of the strings that `strings` produces.
    ///
    /// The iterator gets iterated twice and must produce the same total length
    /// each time.
    pub(super) fn concat<'a, I>(strings: I) -> Self
    where
        I: Iterator<Item = &'a str> + Clone,
    {
        fn copy_bytes_uninit(dst: &mut [MaybeUninit<u8>], src: &[u8]) {
            // SAFETY: &[T] and &[MaybeUninit<T>] have the same layout.
            let src: &[MaybeUninit<u8>] = unsafe { std::mem::transmute(src) };
            dst.copy_from_slice(src);
        }

        let len = strings.clone().map(|s| s.len()).sum::<usize>();
        if len <= INLINE_CAP {
            Self::Inline(Inline::concat(len, strings))
        } else {
            // SAFETY: the closure initializes all `len` bytes with the
            // concatenation of `&str`, which is valid UTF-8.
            Self::Heap(unsafe {
                ArcStr::init_with_unchecked(len, |buf| {
                    let mut offset = 0;
                    for s in strings {
                        let end = offset + s.len();
                        copy_bytes_uninit(&mut buf[offset..end], s.as_bytes());
                        offset = end;
                    }
                    assert_eq!(offset, len);
                })
            })
        }
    }

    #[inline]
    pub(super) fn as_str(&self) -> &str {
        match self {
            Self::Inline(inline) => inline.as_str(),
            Self::Heap(heap) => heap.as_str(),
        }
    }

    /// Returns the heap string, or `None` if the string is inline.
    #[inline]
    pub(super) fn as_heap(&self) -> Option<&ArcStr> {
        match self {
            Self::Inline(_) => None,
            Self::Heap(heap) => Some(heap),
        }
    }
}
