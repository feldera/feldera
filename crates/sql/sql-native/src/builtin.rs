//! Schema-independent collection operations on native values.
use crate::Value;
use anyhow::{bail, ensure, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub enum Builtin {
    Index,
    Enumerate,
    Length,
    Contains,
    Compact,
    Distinct,
    Sort,
    Except,
    Intersect,
    Concat,
    Overlap,
    Slice,
    Flatten,
}
impl Builtin {
    pub fn named(name: &str) -> Option<Self> {
        use Builtin::*;
        Some(match name {
            "cardinalityVec" | "cardinalityVecN" => Length,
            "array_contains_" | "array_containsN" => Contains,
            "array_compact_" | "array_compactN" => Compact,
            "array_distinct" | "array_distinctN" => Distinct,
            "sort_array" | "sort_arrayN" => Sort,
            "array_except__" | "array_exceptN_" | "array_except_N" | "array_exceptNN" => Except,
            "array_intersect__" | "array_intersect_N" | "array_intersectN_"
            | "array_intersectNN" => Intersect,
            "array_concat__" | "array_concat_N" | "array_concatN_" | "array_concatNN" => Concat,
            "arrays_overlap__" | "arrays_overlap_N" | "arrays_overlapN_" | "arrays_overlapNN" => {
                Overlap
            }
            "array_slice___" | "array_sliceN__" | "array_slice_N_" | "array_slice__N"
            | "array_sliceNN_" | "array_sliceN_N" | "array_slice_NN" | "array_sliceNNN" => Slice,
            "array_flatten__" | "array_flattenN_" | "array_flatten_N" | "array_flattenNN" => {
                Flatten
            }
            _ => return None,
        })
    }
    pub fn apply(self, args: &[&Value]) -> Result<Value> {
        use Builtin::*;
        let Some((&first, rest)) = args.split_first() else {
            bail!("array operation requires an argument")
        };
        if first == &Value::Null {
            return Ok(Value::Null);
        }
        let Value::Array(a) = first else {
            bail!("expected an array for {self:?}")
        };
        if self != Contains && rest.contains(&&Value::Null) {
            return Ok(Value::Null);
        }
        match (self, rest) {
            (Index, [Value::Integer(i)]) => Ok(usize::try_from(*i)
                .ok()
                .and_then(|i| a.get(i))
                .cloned()
                .unwrap_or_default()),
            (Enumerate, []) => Ok(Value::Array(
                a.iter()
                    .enumerate()
                    .map(|(i, v)| Value::Row(vec![Value::Integer(i as i64), v.clone()]))
                    .collect(),
            )),
            (Length, []) => Ok(Value::Integer(i32::try_from(a.len())?.into())),
            (Contains, [v]) => Ok(Value::Bool(a.contains(v))),
            (Compact, []) => Ok(Value::Array(
                a.iter().filter(|v| **v != Value::Null).cloned().collect(),
            )),
            (Distinct, []) => {
                let mut seen = HashSet::new();
                Ok(Value::Array(
                    a.iter().filter(|v| seen.insert(*v)).cloned().collect(),
                ))
            }
            (Sort, [Value::Bool(asc)]) => {
                let mut copy = a.clone();
                if *asc {
                    copy.sort()
                } else {
                    copy.sort_by(|a, b| b.cmp(a))
                }
                Ok(Value::Array(copy))
            }
            (Except | Intersect, [Value::Array(b)]) => {
                let (a, b): (BTreeSet<_>, BTreeSet<_>) = (a.iter().collect(), b.iter().collect());
                Ok(Value::Array(
                    a.into_iter()
                        .filter(|v| b.contains(v) == (self == Intersect))
                        .cloned()
                        .collect(),
                ))
            }
            (Concat, [Value::Array(b)]) => Ok(Value::Array(a.iter().chain(b).cloned().collect())),
            (Overlap, [Value::Array(b)]) => {
                let set: HashSet<_> = a.iter().collect();
                Ok(Value::Bool(b.iter().any(|v| set.contains(v))))
            }
            (Slice, [Value::Integer(start), Value::Integer(len)]) => {
                ensure!(
                    *start != 0 && *len >= 0,
                    "invalid ARRAY_SLICE start or length"
                );
                let pos = if *start < 0 {
                    (a.len() as i64) + *start
                } else {
                    *start - 1
                };
                let slice = usize::try_from(pos)
                    .ok()
                    .and_then(|p| a.get(p..))
                    .unwrap_or_default();
                Ok(Value::Array(
                    slice.iter().take(usize::try_from(*len)?).cloned().collect(),
                ))
            }
            (Flatten, []) => {
                let mut out = Vec::new();
                for element in a {
                    match element {
                        Value::Array(values) => out.extend_from_slice(values),
                        Value::Null => return Ok(Value::Null),
                        _ => bail!("ARRAY_FLATTEN expects nested arrays"),
                    }
                }
                Ok(Value::Array(out))
            }
            _ => bail!("invalid arguments for native {self:?}"),
        }
    }
}
