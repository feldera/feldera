//! Accumulators for the variance and covariance of floating-point values.
//!
//! The sum of the squares minus the square of the sum loses all significant
//! digits when the values are large and their deviations small; these
//! accumulators keep the sum of the squared deviations from the mean instead.
//! The folds use the Youngs-Cramer update, and the merges use the pairwise
//! algorithm of Chan, Golub, and LeVeque.  The difference of two means is
//! computed from the sums, without rounding the means, so it is exact for
//! integer values with sums below 2^53.

use dbsp::ZWeight;
use dbsp::algebra::{F64, Semigroup};
use feldera_macros::{IsNone, OrdRepr};
use size_of::SizeOf;

/// The deviation of `value` from the mean of copies of `value`: 0, or NaN for an infinity or NaN.
fn deviation_from_self(value: F64) -> f64 {
    if value.into_inner().is_finite() {
        0.0
    } else {
        f64::NAN
    }
}

/// Count, sum, and sum of squared deviations from the mean of a multiset of values.
#[doc(hidden)]
#[derive(
    Default,
    Clone,
    Copy,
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
#[archive_attr(derive(Clone, Ord, Eq, PartialEq, PartialOrd))]
#[archive(compare(PartialEq, PartialOrd))]
pub struct Moments {
    count: ZWeight,
    sum: F64,
    /// Sum of the squared deviations from the mean.
    m2: F64,
}

impl Moments {
    /// Moments after adding `weight` copies of `value`.
    pub fn add(&self, value: F64, weight: ZWeight) -> Self {
        self.merge(&Self {
            count: weight,
            sum: F64::new(value.into_inner() * weight as f64),
            m2: F64::new(deviation_from_self(value)),
        })
    }

    /// Moments of the union of two multisets.
    pub fn merge(&self, other: &Self) -> Self {
        if other.count == 0 {
            return *self;
        }
        if self.count == 0 {
            return *other;
        }
        let count = self.count + other.count;
        if count == 0 {
            return Self::default();
        }
        let self_count = self.count as f64;
        let other_count = other.count as f64;
        // self_count * other_count * (mean of self - mean of other)
        let scaled_delta =
            self.sum.into_inner() * other_count - other.sum.into_inner() * self_count;
        let delta = scaled_delta / (self_count * other_count);
        Self {
            count,
            sum: F64::new(self.sum.into_inner() + other.sum.into_inner()),
            m2: F64::new(
                self.m2.into_inner()
                    + other.m2.into_inner()
                    + delta * (scaled_delta / count as f64),
            ),
        }
    }

    /// The population variance, or with `sample` the sample variance;
    /// None when there are too few values.
    pub fn variance(&self, sample: bool) -> Option<F64> {
        let min_count = if sample { 1 } else { 0 };
        if self.count <= min_count {
            return None;
        }
        Some(F64::new(
            self.m2.into_inner() / (self.count - min_count) as f64,
        ))
    }
}

/// Semigroup of [`Moments`].
#[derive(Clone)]
#[doc(hidden)]
pub struct MomentsSemigroup;

#[doc(hidden)]
impl Semigroup<Moments> for MomentsSemigroup {
    #[doc(hidden)]
    fn combine(left: &Moments, right: &Moments) -> Moments {
        left.merge(right)
    }
}

/// Count, sum of a, sum of b, and co-moment of a multiset of pairs (a, b).
#[doc(hidden)]
#[derive(
    Default,
    Clone,
    Copy,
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
#[archive_attr(derive(Clone, Ord, Eq, PartialEq, PartialOrd))]
#[archive(compare(PartialEq, PartialOrd))]
pub struct CoMoments {
    count: ZWeight,
    sum_a: F64,
    sum_b: F64,
    /// Sum of (a - mean of a) * (b - mean of b).
    co_moment: F64,
}

impl CoMoments {
    /// Co-moments after adding `weight` copies of the pair (`a`, `b`).
    pub fn add(&self, a: F64, b: F64, weight: ZWeight) -> Self {
        let w = weight as f64;
        self.merge(&Self {
            count: weight,
            sum_a: F64::new(a.into_inner() * w),
            sum_b: F64::new(b.into_inner() * w),
            co_moment: F64::new(deviation_from_self(a) * deviation_from_self(b)),
        })
    }

    /// Co-moments of the union of two multisets.
    pub fn merge(&self, other: &Self) -> Self {
        if other.count == 0 {
            return *self;
        }
        if self.count == 0 {
            return *other;
        }
        let count = self.count + other.count;
        if count == 0 {
            return Self::default();
        }
        let self_count = self.count as f64;
        let other_count = other.count as f64;
        // self_count * other_count * (mean of self - mean of other), for a and for b
        let scaled_delta_a =
            self.sum_a.into_inner() * other_count - other.sum_a.into_inner() * self_count;
        let scaled_delta_b =
            self.sum_b.into_inner() * other_count - other.sum_b.into_inner() * self_count;
        let delta_a = scaled_delta_a / (self_count * other_count);
        Self {
            count,
            sum_a: F64::new(self.sum_a.into_inner() + other.sum_a.into_inner()),
            sum_b: F64::new(self.sum_b.into_inner() + other.sum_b.into_inner()),
            co_moment: F64::new(
                self.co_moment.into_inner()
                    + other.co_moment.into_inner()
                    + delta_a * (scaled_delta_b / count as f64),
            ),
        }
    }

    /// The population covariance, or with `sample` the sample covariance;
    /// None when there are too few pairs.
    pub fn covariance(&self, sample: bool) -> Option<F64> {
        let min_count = if sample { 1 } else { 0 };
        if self.count <= min_count {
            return None;
        }
        Some(F64::new(
            self.co_moment.into_inner() / (self.count - min_count) as f64,
        ))
    }

    /// The co-moment; None when there are no pairs.
    pub fn sum_of_products(&self) -> Option<F64> {
        if self.count == 0 {
            return None;
        }
        Some(self.co_moment)
    }
}

/// Semigroup of [`CoMoments`].
#[derive(Clone)]
#[doc(hidden)]
pub struct CoMomentsSemigroup;

#[doc(hidden)]
impl Semigroup<CoMoments> for CoMomentsSemigroup {
    #[doc(hidden)]
    fn combine(left: &CoMoments, right: &CoMoments) -> CoMoments {
        left.merge(right)
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;

    #[test]
    fn moments_of_large_close_values() {
        // Population variance 576554, validated on Postgres
        let x = F64::new;
        let first = Moments::default()
            .add(x(1445191307978.0), 1)
            .add(x(1445191308963.0), 2);
        let second = Moments::default()
            .add(x(1445191309228.0), 1)
            .add(x(1445191310353.0), 1);
        for m in [first.merge(&second), second.merge(&first)] {
            assert_eq!(m.variance(false), Some(F64::new(576554.0)));
        }
    }
}
