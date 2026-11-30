use super::{evaluate, index_id, indexed, Program, Rows};
use crate::{circuit::Aggregate, Value};
use dbsp::{algebra::Semigroup, operator::Fold, utils::Tup2};
use std::sync::Arc;

/// Seat the dynamic row in the exact DBSP accumulator used by each extremum.
/// In particular, NULL sorts below other values but MIN skips it unless all
/// rows in the group are NULL.
pub(super) fn extremum(
    input: &Rows,
    program: Arc<Program>,
    kind: crate::circuit::Extremum,
    incremental: bool,
    post: Option<u32>,
    id: Option<&str>,
) -> Rows {
    use crate::circuit::Extremum;
    use dbsp::{
        operator::dynamic::aggregate::{ArgMinSome, Max, Min, MinSome1},
        utils::Tup1,
    };
    macro_rules! aggregate {
        ($input:expr, $factory:expr) => {{
            let input = $input;
            if incremental {
                input.aggregate_persistent(id, $factory)
            } else {
                input.stream_aggregate($factory)
            }
        }};
    }
    let finish = move |key: &Value, value: Value| {
        let output = match post {
            Some(k) => evaluate(&program, k, &[value]),
            None => value,
        };
        Value::Row(vec![key.clone(), output])
    };
    let some = |v: &Value| {
        if *v == Value::Null {
            None
        } else {
            Some(v.clone())
        }
    };
    match kind {
        Extremum::Min => {
            aggregate!(indexed(input, id, 0), Min).map(move |(k, v)| finish(k, v.clone()))
        }
        Extremum::Max => {
            aggregate!(indexed(input, id, 0), Max).map(move |(k, v)| finish(k, v.clone()))
        }
        Extremum::MinSome1 => {
            let typed = input.map_index(move |row| {
                let (key, value) = super::pair(row);
                (key.clone(), Tup1(some(single_field(value))))
            });
            typed.set_persistent_id(index_id(id, 0).as_deref());
            aggregate!(typed, MinSome1)
                .map(move |(k, v)| finish(k, Value::Row(vec![v.0.clone().unwrap_or_default()])))
        }
        Extremum::ArgMinSome => {
            let typed = input.map_index(move |row| {
                let (key, value) = super::pair(row);
                let (compared, returned) = super::pair(single_field(value));
                (key.clone(), Tup1((some(compared), returned.clone())))
            });
            typed.set_persistent_id(index_id(id, 0).as_deref());
            aggregate!(typed, ArgMinSome)
                .map(move |(k, v)| finish(k, Value::Row(vec![v.0.clone()])))
        }
    }
}

fn single_field(row: &Value) -> &Value {
    if let Value::Row(fields) = row {
        if let [field] = fields.as_slice() {
            return field;
        }
    }
    panic!("expected one field in an indexed extremum input")
}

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
                        Value::Array(feldera_sqllib::ConcatSemigroup::combine(l, r))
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

pub(super) fn aggregate(
    input: &Rows,
    p: Arc<Program>,
    plan: &Aggregate,
    id: Option<&str>,
) -> anyhow::Result<Rows> {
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
    let input = indexed(input, id, 0);
    let output = if plan.incremental {
        input.aggregate_persistent(id, fold)
    } else {
        input.stream_aggregate(fold)
    };
    Ok(output.map(|(k, v)| Value::Row(vec![k.clone(), v.clone()])))
}
