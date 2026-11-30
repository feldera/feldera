//! The physical linear aggregate accumulates non-null numeric contributions.
//! Its map also counts rows when a zero sum must still produce a SQL group.
use super::{evaluate, indexed, Program, Rows};
use crate::{
    runtime::{add_fields, scale_fields},
    Value,
};
use dbsp::algebra::{AddAssignByRef, AddByRef, HasZero, MulByRef};
use std::sync::Arc;

#[derive(
    Clone,
    Default,
    Debug,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
    feldera_macros::OrdRepr,
    feldera_macros::IsNone,
    size_of::SizeOf,
)]
#[archive_attr(derive(Eq, Ord, PartialEq, PartialOrd))]
struct Weight(Value);

impl dbsp::dynamic::HashRepr for ArchivedWeight {
    const FAITHFUL: bool = false;
    fn hash_repr<H: std::hash::Hasher>(&self, _: &mut H) {}
}

impl Weight {
    fn new(value: Value) -> Self {
        fn zero(value: &Value) -> bool {
            match value {
                Value::Null => true,
                Value::Integer(v) => *v == 0,
                Value::WideInteger(v) => *v == 0,
                Value::Decimal(v) => *v == 0,
                Value::Double(v) => crate::numeric::as_float(*v) == 0.0,
                Value::Row(fields) => fields.iter().all(zero),
                _ => panic!("expected a numeric linear accumulator"),
            }
        }
        if zero(&value) {
            Self::zero()
        } else {
            Self(value)
        }
    }
}
impl HasZero for Weight {
    fn is_zero(&self) -> bool {
        self.0 == Value::Null
    }
    fn zero() -> Self {
        Self(Value::Null)
    }
}
impl AddByRef for Weight {
    fn add_by_ref(&self, rhs: &Self) -> Self {
        Self::new(add_fields(&self.0, &rhs.0).expect("linear aggregate sum"))
    }
}
impl AddAssignByRef for Weight {
    fn add_assign_by_ref(&mut self, rhs: &Self) {
        *self = self.add_by_ref(rhs);
    }
}
impl MulByRef<i64> for Weight {
    type Output = Self;
    fn mul_by_ref(&self, weight: &i64) -> Self {
        Self::new(scale_fields(&self.0, *weight).expect("linear aggregate weight"))
    }
}

pub(super) fn aggregate(
    input: &Rows,
    program: Arc<Program>,
    map: u32,
    post: u32,
    id: Option<&str>,
) -> Rows {
    let mapper = program.clone();
    indexed(input, id, 0)
        .aggregate_linear_postprocess_persistent(
            id,
            move |value| Weight::new(evaluate(&mapper, map, std::slice::from_ref(value))),
            move |sum: Weight| evaluate(&program, post, &[sum.0]),
        )
        .map(|(k, v)| Value::Row(vec![k.clone(), v.clone()]))
}
