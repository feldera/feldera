use super::{evaluate, index_id, pair, Program, Rows};
use crate::{order::SortField, Value};
use dbsp::{
    operator::CmpFunc,
    utils::{Tup2, Tup3},
};
use std::{cmp::Ordering, sync::Arc};

type KeyPart = Tup3<bool, bool, Value>;
type RankedRow = Tup2<Vec<KeyPart>, Value>;

struct SqlOrder;

impl CmpFunc<RankedRow> for SqlOrder {
    fn cmp(l: &RankedRow, r: &RankedRow) -> Ordering {
        for (a, b) in l.0.iter().zip(&r.0) {
            // Direction is part of the value to keep this a total order even
            // when distinct circuits use the same monomorphized comparator.
            let flags = (a.0, a.1).cmp(&(b.0, b.1));
            if flags != Ordering::Equal {
                return flags;
            }
            let cmp = match (&a.2, &b.2) {
                (Value::Null, Value::Null) => Ordering::Equal,
                (Value::Null, _) if a.1 => Ordering::Less,
                (_, Value::Null) if a.1 => Ordering::Greater,
                (Value::Null, _) => Ordering::Greater,
                (_, Value::Null) => Ordering::Less,
                (l, r) if a.0 => l.cmp(r),
                (l, r) => r.cmp(l),
            };
            if cmp != Ordering::Equal {
                return cmp;
            }
        }
        l.0.len().cmp(&r.0.len()).then_with(|| l.1.cmp(&r.1))
    }
}

pub(super) fn row_number(
    input: &Rows,
    fields: Vec<SortField>,
    p: Arc<Program>,
    output: u32,
    limit: Option<usize>,
    id: Option<&str>,
) -> Rows {
    let indexed = input.map_index(move |r| {
        let (group, v) = pair(r);
        let Value::Row(row) = v else {
            panic!("ROW_NUMBER requires a row")
        };
        let sort_key = fields
            .iter()
            .map(|f| Tup3(f.ascending, f.nulls_first, row[f.field as usize].clone()))
            .collect();
        (group.clone(), Tup2(sort_key, v.clone()))
    });
    indexed.set_persistent_id(index_id(id, 0).as_deref());
    let produce =
        move |rank, row: &RankedRow| evaluate(&p, output, &[Value::Integer(rank), row.1.clone()]);
    let ranked = match limit {
        Some(k) => {
            indexed.topk_row_number_custom_order_persistent::<SqlOrder, _, _>(id, k, produce)
        }
        None => indexed.row_number_custom_order_persistent::<SqlOrder, _, _>(id, produce),
    };
    ranked.map(|(k, v)| Value::Row(vec![k.clone(), v.clone()]))
}
