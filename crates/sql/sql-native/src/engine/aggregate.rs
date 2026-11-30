use super::{evaluate, indexed, Program, Rows};
use crate::{circuit::Aggregate, Value};
use dbsp::{algebra::Semigroup, operator::Fold, utils::Tup2};
use std::sync::Arc;

// DBSP's Semigroup has a static combine method. Carry the per-field combination
// rules with the accumulator so distinct aggregates can share one native type.
type Accumulator = Tup2<Vec<u8>, Value>;

#[derive(Clone)]
struct CombineFields;
impl Semigroup<Accumulator> for CombineFields {
    fn combine(left: &Accumulator, right: &Accumulator) -> Accumulator {
        assert_eq!(
            left.0, right.0,
            "incompatible native aggregate accumulators"
        );
        let (Value::Row(l), Value::Row(r)) = (&left.1, &right.1) else {
            panic!("aggregate accumulator must be a row")
        };
        assert_eq!(left.0.len(), l.len());
        assert_eq!(l.len(), r.len());
        let fields = left
            .0
            .iter()
            .zip(l)
            .zip(r)
            .map(|((&rule, l), r)| match rule {
                0 => l.min(r).clone(),
                1 => l.max(r).clone(),
                2 => match (l, r) {
                    (Value::Null, v) | (v, Value::Null) => v.clone(),
                    (Value::Array(l), Value::Array(r)) => {
                        let mut values = l.clone();
                        values.extend_from_slice(r);
                        values.sort();
                        Value::Array(values)
                    }
                    _ => panic!("ARRAY_AGG requires an array accumulator"),
                },
                3 => crate::runtime::add_fields(l, r).expect("native additive accumulator"),
                _ => unreachable!("validated native semigroup"),
            })
            .collect();
        Tup2(left.0.clone(), Value::Row(fields))
    }
}

pub(super) fn aggregate(input: &Rows, p: Arc<Program>, plan: &Aggregate) -> anyhow::Result<Rows> {
    let initial = Tup2(plan.combine.clone(), p.evaluate(plan.zero, &[])?);
    let step = plan.step;
    let finish = plan.finish;
    let update = p.clone();
    let fold = Fold::<_, _, CombineFields, _, _>::with_output(
        initial,
        move |acc: &mut Accumulator, value: &Value, weight: i64| {
            acc.1 = evaluate(
                &update,
                step,
                &[
                    std::mem::take(&mut acc.1),
                    value.clone(),
                    Value::Integer(weight),
                ],
            );
        },
        move |acc: Accumulator| evaluate(&p, finish, &[acc.1]),
    );
    let input = indexed(input);
    let output = if plan.incremental {
        input.aggregate(fold)
    } else {
        input.stream_aggregate(fold)
    };
    Ok(output.map(|(k, v)| Value::Row(vec![k.clone(), v.clone()])))
}
