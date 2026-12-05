//! Functions for manipulating maps

use crate::error::{SqlResult, SqlRuntimeError};
use crate::{Array, ConcatSemigroup, Semigroup, Weight, some_function1, some_function2};
use dbsp::utils::Tup2;
use std::collections::BTreeMap;
use std::sync::{Arc, Once};

pub type Map<K, V> = Arc<BTreeMap<K, V>>;

/// Convert a Rust BTreeMap to a SQL Map
pub fn to_map<K, V>(data: BTreeMap<K, V>) -> Map<K, V> {
    Arc::new(data)
}

#[doc(hidden)]
pub fn to_mapN<K, V>(data: Option<BTreeMap<K, V>>) -> Option<Map<K, V>> {
    data.map(|data| to_map(data))
}

/// Convert a SQL Map to a Rust BTreeMap
pub fn to_btree<K, V>(data: Map<K, V>) -> BTreeMap<K, V>
where
    K: Clone,
    V: Clone,
{
    Arc::unwrap_or_clone(data)
}

#[doc(hidden)]
fn insert_or_keep_largest<K, V>(map: &mut BTreeMap<K, V>, key: &K, value: &V)
where
    K: Ord + Clone,
    V: Ord + Clone,
{
    map.entry(key.clone())
        .and_modify(|e| {
            if value > e {
                *e = value.clone();
            }
        })
        .or_insert(value.clone());
}

#[doc(hidden)]
impl<K, V> Semigroup<BTreeMap<K, V>> for ConcatSemigroup<BTreeMap<K, V>>
where
    K: Clone + Ord,
    V: Clone + Ord,
{
    #[doc(hidden)]
    fn combine(left: &BTreeMap<K, V>, right: &BTreeMap<K, V>) -> BTreeMap<K, V> {
        let mut result: BTreeMap<K, V> = left.clone();
        for (k, v) in right {
            insert_or_keep_largest(&mut result, k, v);
        }
        result
    }
}

#[doc(hidden)]
impl<K, V> Semigroup<Option<BTreeMap<K, V>>> for ConcatSemigroup<Option<BTreeMap<K, V>>>
where
    K: Clone + Ord,
    V: Clone + Ord,
{
    #[doc(hidden)]
    fn combine(
        left: &Option<BTreeMap<K, V>>,
        right: &Option<BTreeMap<K, V>>,
    ) -> Option<BTreeMap<K, V>> {
        match (left, right) {
            (None, _) => right.clone(),
            (_, None) => left.clone(),
            (Some(left), Some(right)) => {
                Some(ConcatSemigroup::<BTreeMap<K, V>>::combine(left, right))
            }
        }
    }
}

// Convert a map to another map
#[doc(hidden)]
pub fn map_map__<K0, K1, V0, V1, F, G>(map: Map<K0, V0>, f: (F, G)) -> Map<K1, V1>
where
    K0: Ord + Clone,
    K1: Ord + Clone,
    F: Fn(&K0) -> K1,
    G: Fn(&V0) -> V1,
{
    let result: BTreeMap<K1, V1> = (*map)
        .iter()
        .map(move |(key, value)| (f.0(key), f.1(value)))
        .collect();
    result.into()
}

#[doc(hidden)]
pub fn map_mapN_<K0, K1, V0, V1, F, G>(map: Option<Map<K0, V0>>, f: (F, G)) -> Option<Map<K1, V1>>
where
    K0: Ord + Clone,
    K1: Ord + Clone,
    F: Fn(&K0) -> K1,
    G: Fn(&V0) -> V1,
{
    map.map(|map| map_map__(map, f))
}

#[doc(hidden)]
pub fn map_map_safe__<K0, K1, V0, V1, F, G>(
    map: Map<K0, V0>,
    f: (F, G),
) -> SqlResult<Option<Map<K1, V1>>>
where
    K0: Ord + Clone,
    K1: Ord + Clone,
    F: Fn(&K0) -> SqlResult<K1>,
    G: Fn(&V0) -> SqlResult<V1>,
{
    (*map)
        .iter()
        .map(move |(key, value)| (f.0(key), f.1(value)))
        .map(move |(a, b)| Ok((a?, b?)))
        .collect::<SqlResult<BTreeMap<K1, V1>>>()
        .map(|x| Some(x.into()))
}

#[doc(hidden)]
pub fn map_map_safeN_<K0, K1, V0, V1, F, G>(
    map: Option<Map<K0, V0>>,
    f: (F, G),
) -> SqlResult<Option<Map<K1, V1>>>
where
    K0: Ord + Clone,
    K1: Ord + Clone,
    F: Fn(&K0) -> SqlResult<K1>,
    G: Fn(&V0) -> SqlResult<V1>,
{
    match map {
        // Treat like an error; the result will be unwrapped to None anyway
        None => Err(SqlRuntimeError::from_strng("")),
        Some(map) => map_map_safe__(map, f),
    }
}

/// Return a MAP key; log an error the first time a key is NULL, because
/// NULL MAP keys are deprecated.
#[doc(hidden)]
pub fn check_map_keyN<K>(key: Option<K>) -> Option<K> {
    if key.is_none() {
        static LOGGED: Once = Once::new();
        LOGGED.call_once(|| {
            tracing::error!(
                "A MAP received a NULL key. NULL MAP keys are deprecated, and a future release \
                 will report a runtime error for them."
            )
        });
    }
    key
}

#[doc(hidden)]
pub fn map_agg<K, V>(accumulator: &mut BTreeMap<K, V>, value: Tup2<K, V>, weight: Weight)
where
    K: Clone + Ord,
    V: Clone + Ord,
{
    if weight < 0 {
        panic!("Negative weight {:?}", weight);
    }
    let k = value.0;
    let v = value.1;
    insert_or_keep_largest(accumulator, &k, &v);
}

#[doc(hidden)]
pub fn map_aggN<K, V>(accumulator: &mut Option<BTreeMap<K, V>>, value: Tup2<K, V>, weight: Weight)
where
    K: Clone + Ord,
    V: Clone + Ord,
{
    if let Some(accumulator) = accumulator.as_mut() {
        map_agg(accumulator, value, weight)
    }
}

/////////////////////////////////////////

// 8 versions of map_index, depending on
// nullability of map
// nullability of map value
// nullability of index

#[doc(hidden)]
pub fn map_index___<I, T>(value: &Map<I, T>, map_index: I) -> Option<T>
where
    I: Ord,
    T: Clone,
{
    value.get(&map_index).cloned()
}

#[doc(hidden)]
pub fn map_index__N<I, T>(value: &Map<I, T>, map_index: Option<I>) -> Option<T>
where
    I: Ord,
    T: Clone,
{
    let map_index = map_index?;
    map_index___(value, map_index)
}

#[doc(hidden)]
pub fn map_index_N_<I, T>(value: &Map<I, Option<T>>, map_index: I) -> Option<T>
where
    I: Ord,
    T: Clone,
{
    match value.get(&map_index) {
        None => None,
        Some(result) => result.clone(),
    }
}

#[doc(hidden)]
pub fn map_index_NN<I, T>(value: &Map<I, Option<T>>, map_index: Option<I>) -> Option<T>
where
    I: Ord,
    T: Clone,
{
    let map_index = map_index?;
    map_index_N_(value, map_index)
}

#[doc(hidden)]
pub fn map_indexN__<I, T>(value: &Option<Map<I, T>>, map_index: I) -> Option<T>
where
    I: Ord,
    T: Clone,
{
    match value {
        None => None,
        Some(value) => map_index___(value, map_index),
    }
}

#[doc(hidden)]
pub fn map_indexN_N<I, T>(value: &Option<Map<I, T>>, map_index: Option<I>) -> Option<T>
where
    I: Ord,
    T: Clone,
{
    let map_index = map_index?;
    match value {
        None => None,
        Some(value) => map_index___(value, map_index),
    }
}

#[doc(hidden)]
pub fn map_indexNN_<I, T>(value: &Option<Map<I, Option<T>>>, map_index: I) -> Option<T>
where
    I: Ord,
    T: Clone,
{
    match value {
        None => None,
        Some(value) => map_index_N_(value, map_index),
    }
}

#[doc(hidden)]
pub fn map_indexNNN<I, T>(value: &Option<Map<I, Option<T>>>, map_index: Option<I>) -> Option<T>
where
    I: Ord,
    T: Clone,
{
    let map_index = map_index?;
    match value {
        None => None,
        Some(value) => map_index_N_(value, map_index),
    }
}

#[doc(hidden)]
pub fn cardinalityMap<I, T>(value: Map<I, T>) -> i32 {
    value.len() as i32
}

#[doc(hidden)]
pub fn cardinalityMapN<I, T>(value: Option<Map<I, T>>) -> Option<i32> {
    value.map(|map| cardinalityMap(map))
}

#[doc(hidden)]
pub fn map_contains_key__<I, T>(value: Map<I, T>, key: I) -> bool
where
    I: Ord,
    T: Clone,
{
    value.contains_key(&key)
}

some_function2!(map_contains_key [I: Ord, T: Clone], Map<I, T>, I, bool);

#[doc(hidden)]
pub fn map_keys_<I, T>(value: Map<I, T>) -> Array<I>
where
    I: Ord + Clone,
{
    Arc::new(value.keys().cloned().collect())
}

#[doc(hidden)]
pub fn map_keysN<I, T>(value: Option<Map<I, T>>) -> Option<Array<I>>
where
    I: Ord + Clone,
{
    value.map(|value| map_keys_(value))
}

#[doc(hidden)]
pub fn map_values_<I, T>(value: Map<I, T>) -> Array<T>
where
    I: Ord + Clone,
    T: Clone,
{
    Arc::new(value.values().cloned().collect())
}

some_function1!(map_values [I: Ord + Clone, T: Clone], Map<I, T>, Array<T>);

#[doc(hidden)]
pub fn map_concat__<I, T>(left: Map<I, T>, right: Map<I, T>) -> Map<I, T>
where
    I: Ord + Clone,
    T: Clone,
{
    if right.is_empty() {
        return left;
    }
    if left.is_empty() {
        return right;
    }
    let mut out = BTreeMap::new();
    out.extend(left.iter().map(|(k, v)| (k.clone(), v.clone())));
    out.extend(right.iter().map(|(k, v)| (k.clone(), v.clone())));
    out.into()
}

some_function2!(map_concat [I: Ord + Clone, T: Clone], Map<I, T>, Map<I, T>, Map<I, T>);

#[cfg(test)]
mod tests {
    use super::check_map_keyN;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Level, Metadata, Subscriber};

    /// A subscriber that counts the error events
    struct ErrorCounter(Arc<AtomicUsize>);

    impl Subscriber for ErrorCounter {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, event: &Event<'_>) {
            if *event.metadata().level() == Level::ERROR {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    #[test]
    fn null_map_key_logs_once() {
        let errors = Arc::new(AtomicUsize::new(0));
        tracing::subscriber::with_default(ErrorCounter(errors.clone()), || {
            assert_eq!(check_map_keyN(Some(1)), Some(1));
            assert_eq!(errors.load(Ordering::Relaxed), 0);
            assert_eq!(check_map_keyN::<i32>(None), None);
            assert_eq!(check_map_keyN::<i32>(None), None);
        });
        assert_eq!(errors.load(Ordering::Relaxed), 1);
    }
}
