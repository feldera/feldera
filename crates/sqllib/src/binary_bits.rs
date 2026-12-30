//! Accumulator for BIT_AND, BIT_OR, and BIT_XOR of binary values.
//!
//! These functions need values of the same length.  A rolling aggregate also
//! combines rows that are never in the same frame, so the accumulator records
//! different lengths, and only the final result reports them as an error.

use crate::{ByteArray, Weight};
use dbsp::algebra::Semigroup;
use feldera_macros::{IsNone, OrdRepr};
use size_of::SizeOf;

/// The bitwise combination of a multiset of binary values.
#[doc(hidden)]
#[derive(
    Default,
    Clone,
    Debug,
    Eq,
    Ord,
    PartialEq,
    PartialOrd,
    Hash,
    SizeOf,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
    IsNone,
    OrdRepr,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub enum BinaryBits {
    /// No values.
    #[default]
    Empty,
    /// The combination of values with the same length.
    Same(ByteArray),
    /// Values with different lengths.
    Mixed { shortest: u64, longest: u64 },
}

impl BinaryBits {
    /// The lengths of the shortest and of the longest value; None when there are no values.
    fn lengths(&self) -> Option<(u64, u64)> {
        match self {
            Self::Empty => None,
            Self::Same(bytes) => Some((bytes.length() as u64, bytes.length() as u64)),
            Self::Mixed { shortest, longest } => Some((*shortest, *longest)),
        }
    }

    /// The combination of two multisets with the operation `op`.
    fn merge(&self, other: &Self, op: fn(&ByteArray, &ByteArray) -> ByteArray) -> Self {
        let (Some(left), Some(right)) = (self.lengths(), other.lengths()) else {
            return if *self == Self::Empty { other } else { self }.clone();
        };
        match (self, other) {
            (Self::Same(x), Self::Same(y)) if left == right => Self::Same(op(x, y)),
            _ => Self::Mixed {
                shortest: left.0.min(right.0),
                longest: left.1.max(right.1),
            },
        }
    }

    /// The bitwise AND after adding `value`.
    pub fn and(&self, value: ByteArray) -> Self {
        self.merge(&Self::Same(value), ByteArray::and)
    }

    /// The bitwise OR after adding `value`.
    pub fn or(&self, value: ByteArray) -> Self {
        self.merge(&Self::Same(value), ByteArray::or)
    }

    /// The bitwise XOR after adding `weight` copies of `value`.
    pub fn xor(&self, value: ByteArray, weight: Weight) -> Self {
        let value = if weight % 2 == 0 {
            ByteArray::zero(value.length())
        } else {
            value
        };
        self.merge(&Self::Same(value), ByteArray::xor)
    }

    /// The combination of all values; None when there are no values.
    /// Panics when the values have different lengths.
    pub fn result(self) -> Option<ByteArray> {
        match self {
            Self::Empty => None,
            Self::Same(bytes) => Some(bytes),
            Self::Mixed { shortest, longest } => panic!(
                "Cannot operate on BINARY objects of different sizes {shortest} and {longest}"
            ),
        }
    }
}

/// Declares a semigroup of [`BinaryBits`] for one bitwise operation.
macro_rules! binary_bits_semigroup {
    ($name: ident, $op: ident) => {
        #[derive(Clone)]
        #[doc(hidden)]
        pub struct $name;

        #[doc(hidden)]
        impl Semigroup<BinaryBits> for $name {
            #[doc(hidden)]
            fn combine(left: &BinaryBits, right: &BinaryBits) -> BinaryBits {
                left.merge(right, ByteArray::$op)
            }
        }
    };
}

binary_bits_semigroup!(BinaryAndSemigroup, and);
binary_bits_semigroup!(BinaryOrSemigroup, or);
binary_bits_semigroup!(BinaryXorSemigroup, xor);

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use super::*;

    fn same(bytes: &[u8]) -> BinaryBits {
        BinaryBits::Same(ByteArray::new(bytes))
    }

    /// `combine` is associative, and Empty is its identity, also for different lengths
    #[test]
    fn combine_is_associative() {
        let values = [
            BinaryBits::Empty,
            same(&[]),
            same(&[0b0110]),
            same(&[0b0011]),
            same(&[1, 2]),
            same(&[1, 2, 3]),
            BinaryBits::Mixed {
                shortest: 1,
                longest: 2,
            },
        ];
        for combine in [
            BinaryAndSemigroup::combine,
            BinaryOrSemigroup::combine,
            BinaryXorSemigroup::combine,
        ] {
            for x in &values {
                assert_eq!(combine(&BinaryBits::Empty, x), *x);
                assert_eq!(combine(x, &BinaryBits::Empty), *x);
                for y in &values {
                    for z in &values {
                        assert_eq!(
                            combine(&combine(x, y), z),
                            combine(x, &combine(y, z)),
                            "{x:?} {y:?} {z:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    #[should_panic(expected = "different sizes 1 and 3")]
    fn mixed_result_panics() {
        BinaryBits::default()
            .and(ByteArray::new(&[1, 2]))
            .and(ByteArray::new(&[1, 2, 3]))
            .and(ByteArray::new(&[1]))
            .result();
    }
}
