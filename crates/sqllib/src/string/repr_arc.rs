//! In-memory representation of [`SqlString`](super::SqlString) without the
//! `small-string` feature: each string is a reference counted [`ArcStr`].
//!
//! The API is the same as that of `repr.rs`.

use arcstr::ArcStr;
use std::mem::{MaybeUninit, size_of};

#[derive(Clone)]
#[repr(transparent)]
pub(super) struct Repr(ArcStr);

const _: () = assert!(size_of::<Repr>() == size_of::<usize>());
const _: () = assert!(size_of::<Option<Repr>>() == size_of::<Repr>());

impl Repr {
    #[inline]
    pub(super) fn empty() -> Self {
        Self(ArcStr::new())
    }

    #[inline]
    pub(super) fn from_str(s: &str) -> Self {
        Self(ArcStr::from(s))
    }

    #[inline]
    pub(super) fn from_arcstr(s: ArcStr) -> Self {
        Self(s)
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
        if len == 0 {
            // `ArcStr::init_with_unchecked` panics for a length of 0.
            return Self::empty();
        }
        // SAFETY: the closure initializes all `len` bytes with the
        // concatenation of `&str`, which is valid UTF-8.
        Self(unsafe {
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

    #[inline]
    pub(super) fn as_str(&self) -> &str {
        self.0.as_str()
    }

    /// Returns the reference counted string. It is never `None`.
    #[inline]
    pub(super) fn as_heap(&self) -> Option<&ArcStr> {
        Some(&self.0)
    }
}
