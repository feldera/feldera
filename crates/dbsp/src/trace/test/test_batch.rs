//! Reference implementation of batch and trace traits for use in testing.
//!
//! So far, only methods/traits used in tests have been implemented.
#![allow(clippy::type_complexity)]

use crate::circuit::operator_traits::OperatorCheckpoint;
use crate::storage::file::FilterStats;
use crate::trace::BatchLocation;
use crate::{
    DBData, DBWeight, DynZWeight, NumEntries, Timestamp,
    dynamic::{
        DataTrait, DowncastTrait, DynDataTyped, DynVec, DynWeightedPairs, Erase, Factory, Vector,
        WeightTrait, pair::DynPair,
    },
    trace::{
        Batch, BatchFactories, BatchReader, BatchReaderFactories, Batcher, Builder, Cursor, Filter,
        GroupFilter, Trace, TraceRole, WithSnapshot, cursor::Position,
    },
};
use dyn_clone::clone_box;
use rand::{Rng, SeedableRng, seq::IteratorRandom, thread_rng};
use rand_chacha::ChaChaRng;
use rkyv::{Archive, Archived, Deserialize, Fallible, Serialize, ser::Serializer};
use size_of::SizeOf;
use std::any::TypeId;
use std::sync::Arc;
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    fmt::{self, Debug},
    marker::PhantomData,
};

pub struct TestBatchFactories<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    phantom: PhantomData<fn(&K, &V, &T, &R)>,
}

impl<K, V, T, R> Default for TestBatchFactories<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V, T, R> TestBatchFactories<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    pub fn new() -> Self {
        Self {
            phantom: PhantomData,
        }
    }
}

impl<K, V, T, R> Clone for TestBatchFactories<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn clone(&self) -> Self {
        Self {
            phantom: PhantomData,
        }
    }
}

impl<K, V, T, R> BatchReaderFactories<K, V, T, R> for TestBatchFactories<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn new<KType, VType, RType>() -> Self
    where
        KType: DBData + Erase<K>,
        VType: DBData + Erase<V>,
        RType: DBWeight + Erase<R>,
    {
        Self::new()
    }

    fn key_factory(&self) -> &'static dyn Factory<K> {
        todo!()
    }

    fn keys_factory(&self) -> &'static dyn Factory<DynVec<K>> {
        todo!()
    }

    fn val_factory(&self) -> &'static dyn Factory<V> {
        todo!()
    }

    fn weight_factory(&self) -> &'static dyn Factory<R> {
        todo!()
    }
}

impl<K, V, T, R> BatchFactories<K, V, T, R> for TestBatchFactories<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    //type BatchItemFactory = BatchItemFactory<K, V, Pair<K, V>, R>;

    fn item_factory(&self) -> &'static dyn Factory<DynPair<K, V>> {
        todo!()
    }

    fn weighted_item_factory(&self) -> &'static dyn Factory<DynPair<DynPair<K, V>, R>> {
        todo!()
    }

    fn weighted_items_factory(&self) -> &'static dyn Factory<DynWeightedPairs<DynPair<K, V>, R>> {
        todo!()
    }

    fn weighted_vals_factory(&self) -> &'static dyn Factory<DynWeightedPairs<V, R>> {
        todo!()
    }

    fn time_diffs_factory(
        &self,
    ) -> Option<&'static dyn Factory<DynWeightedPairs<DynDataTyped<T>, R>>> {
        None
    }

    /*fn item_from(
        &self,
        _key: MutRef<'_, K>,
        _val: MutRef<'_, V>,
        _weight: MutRef<'_, R>,
        _item: MutRef<'_, Self::WeightedItem>,
    ) {
        todo!()
    }*/
}

pub fn typed_batch_to_tuples<B>(batch: &B) -> Vec<((B::Key, B::Val, B::Time), B::R)>
where
    B: crate::typed_batch::BatchReader,
{
    batch_to_tuples(batch.inner())
        .iter()
        .map(|((k, v, t), r)| {
            (
                (
                    k.downcast_checked::<B::Key>().clone(),
                    v.downcast_checked::<B::Val>().clone(),
                    t.clone(),
                ),
                r.downcast_checked::<B::R>().clone(),
            )
        })
        .collect::<Vec<_>>()
}

/// A key's tuples grouped by distinct value, in value order.
fn by_value<V: DataTrait + ?Sized, T, R: WeightTrait + ?Sized>(
    tuples: Vec<(Box<V>, T, Box<R>)>,
) -> Vec<(Box<V>, Vec<(T, Box<R>)>)> {
    let mut grouped: BTreeMap<Box<V>, Vec<(T, Box<R>)>> = BTreeMap::new();
    for (value, time, weight) in tuples {
        grouped.entry(value).or_default().push((time, weight));
    }
    grouped.into_iter().collect()
}

/// Which end of a group of values `retain_n_unsatisfying` retains.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Extreme {
    Largest,
    Smallest,
}

/// Models `GroupFilter::TopN` and `GroupFilter::BottomN`.
///
/// Retains, for each key, every value that satisfies `filter`, plus the `n` values
/// that do not satisfy it and that are largest (`Extreme::Largest`) or smallest
/// (`Extreme::Smallest`) within the key's group.  A group with fewer than `n`
/// values that fail the filter retains all of them.
fn retain_n_unsatisfying<
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    T,
    R: WeightTrait + ?Sized,
>(
    tuples: Vec<((Box<K>, Box<V>, T), Box<R>)>,
    filter: &Filter<V>,
    n: usize,
    extreme: Extreme,
) -> Vec<((Box<K>, Box<V>, T), Box<R>)> {
    let mut tuples_by_key: BTreeMap<Box<K>, Vec<(Box<V>, T, Box<R>)>> = BTreeMap::new();
    for ((k, v, t), w) in tuples.into_iter() {
        tuples_by_key.entry(k).or_default().push((v, t, w));
    }

    let mut result = Vec::new();
    for (k, group) in tuples_by_key.into_iter() {
        let group = by_value(group);

        // Walk the group from the end that `extreme` names, keeping every value
        // that satisfies the filter and the first `n` values that do not.
        let mut retain = vec![false; group.len()];
        let mut unsatisfying = 0;
        let indexes: Box<dyn Iterator<Item = usize>> = match extreme {
            Extreme::Largest => Box::new((0..group.len()).rev()),
            Extreme::Smallest => Box::new(0..group.len()),
        };
        for i in indexes {
            if (filter.filter_func())(group[i].0.as_ref()) {
                retain[i] = true;
            } else if unsatisfying < n {
                retain[i] = true;
                unsatisfying += 1;
            }
        }

        for ((value, times), retain) in group.into_iter().zip(retain) {
            if retain {
                for (time, weight) in times {
                    result.push(((clone_box(&*k), clone_box(&*value), time), weight));
                }
            }
        }
    }

    result
}

pub fn filter<K: DataTrait + ?Sized, V: DataTrait + ?Sized, T, R: WeightTrait + ?Sized>(
    mut tuples: Vec<((Box<K>, Box<V>, T), Box<R>)>,
    key_filter: &Option<Filter<K>>,
    value_filter: &Option<GroupFilter<V>>,
) -> Vec<((Box<K>, Box<V>, T), Box<R>)> {
    if let Some(filter) = key_filter {
        tuples.retain(|((k, _v, _t), _r)| (filter.filter_func())(k.as_ref()));
    }

    if let Some(filter) = value_filter {
        match filter {
            GroupFilter::Simple(filter) => {
                tuples.retain(|((_k, v, _t), _r)| (filter.filter_func())(v.as_ref()));
                return tuples;
            }
            GroupFilter::LastN(n, filter) => {
                let mut tuples_by_key = BTreeMap::new();
                for ((k, v, t), w) in tuples.into_iter() {
                    tuples_by_key
                        .entry(k)
                        .or_insert_with(Vec::new)
                        .push((v, t, w));
                }

                let mut result = Vec::new();

                for (k, tuples) in tuples_by_key.into_iter() {
                    let group = by_value(tuples);
                    let index = group
                        .iter()
                        .position(|(value, _times)| (filter.filter_func())(value.as_ref()))
                        .unwrap_or(group.len());
                    let first_index = index.saturating_sub(*n);
                    for (value, times) in group.into_iter().skip(first_index) {
                        for (time, weight) in times {
                            result.push(((clone_box(&*k), clone_box(&*value), time), weight));
                        }
                    }
                }

                return result;
            }
            GroupFilter::TopN(n, filter, _val_factory) => {
                return retain_n_unsatisfying(tuples, filter, *n, Extreme::Largest);
            }
            GroupFilter::BottomN(n, filter, _vals_factory) => {
                return retain_n_unsatisfying(tuples, filter, *n, Extreme::Smallest);
            }
        }
    }

    tuples
}

/// Convert any batch into a vector of tuples.
pub fn batch_to_tuples<B>(batch: &B) -> Vec<((Box<B::Key>, Box<B::Val>, B::Time), Box<B::R>)>
where
    B: BatchReader,
{
    let mut result = Vec::new();
    let mut cursor = batch.cursor();

    while cursor.key_valid() {
        while cursor.val_valid() {
            let key = clone_box(cursor.key());
            let val = clone_box(cursor.val());
            cursor.map_times(&mut |t, r| {
                result.push((
                    (clone_box(key.as_ref()), clone_box(val.as_ref()), t.clone()),
                    clone_box(r),
                ))
            });
            cursor.step_val();
        }
        cursor.step_key()
    }

    // Check that cursor iterates over keys, values, and times in order.
    //assert!(result.is_sorted_by(|(k1, _), (k2, _)| Some(k1.cmp(k2))));

    <TestBatch<B::Key, B::Val, B::Time, B::R>>::from_data(&result)
        .data
        .into_iter()
        .collect::<Vec<_>>()
}

/// Convert any batch into a vector of tuples.
pub fn batch_to_tuples_reverse_vals<B>(
    batch: &B,
) -> Vec<((Box<B::Key>, Box<B::Val>, B::Time), Box<B::R>)>
where
    B: BatchReader,
{
    let mut result = Vec::new();
    let mut cursor = batch.cursor();

    while cursor.key_valid() {
        cursor.fast_forward_vals();

        while cursor.val_valid() {
            let key = clone_box(cursor.key());
            let val = clone_box(cursor.val());
            cursor.map_times(&mut |t, r| {
                result.push((
                    (clone_box(key.as_ref()), clone_box(val.as_ref()), t.clone()),
                    clone_box(r),
                ))
            });

            cursor.step_val_reverse();
        }
        cursor.step_key()
    }

    <TestBatch<B::Key, B::Val, B::Time, B::R>>::from_data(&result)
        .data
        .into_iter()
        .collect::<Vec<_>>()
}

pub fn batch_to_tuples_reverse_keys<B>(
    batch: &B,
) -> Vec<((Box<B::Key>, Box<B::Val>, B::Time), Box<B::R>)>
where
    B: BatchReader,
{
    let mut result = Vec::new();
    let mut cursor = batch.cursor();

    cursor.fast_forward_keys();

    while cursor.key_valid() {
        while cursor.val_valid() {
            let key = clone_box(cursor.key());
            let val = clone_box(cursor.val());
            cursor.map_times(&mut |t, r| {
                result.push((
                    (clone_box(key.as_ref()), clone_box(val.as_ref()), t.clone()),
                    clone_box(r),
                ))
            });

            cursor.step_val();
        }
        cursor.step_key_reverse()
    }

    <TestBatch<B::Key, B::Val, B::Time, B::R>>::from_data(&result)
        .data
        .into_iter()
        .collect::<Vec<_>>()
}

pub fn batch_to_tuples_reverse_keys_vals<B>(
    batch: &B,
) -> Vec<((Box<B::Key>, Box<B::Val>, B::Time), Box<B::R>)>
where
    B: BatchReader,
{
    let mut result = Vec::new();
    let mut cursor = batch.cursor();

    cursor.fast_forward_keys();

    while cursor.key_valid() {
        cursor.fast_forward_vals();

        while cursor.val_valid() {
            let key = clone_box(cursor.key());
            let val = clone_box(cursor.val());
            cursor.map_times(&mut |t, r| {
                result.push((
                    (clone_box(key.as_ref()), clone_box(val.as_ref()), t.clone()),
                    clone_box(r),
                ))
            });

            cursor.step_val_reverse();
        }
        cursor.step_key_reverse()
    }

    <TestBatch<B::Key, B::Val, B::Time, B::R>>::from_data(&result)
        .data
        .into_iter()
        .collect::<Vec<_>>()
}

/// Panic unless the size bounds and emptiness of `batch` agree with its cursor.
///
/// [`BatchReader::key_count_upper_bound`] and [`BatchReader::len_upper_bound`]
/// may exceed the keys and the (key, value) pairs that a cursor over `batch`
/// yields, but never fall short of them, and [`BatchReader::is_empty`] is true
/// exactly when the cursor yields nothing.
///
/// # Arguments
///
/// * `batch` - the batch or trace to check.
pub fn assert_bounds_match_cursor<B>(batch: &B)
where
    B: BatchReader,
{
    let mut cursor = batch.cursor();
    let mut keys = 0;
    let mut pairs = 0;
    while cursor.key_valid() {
        keys += 1;
        while cursor.val_valid() {
            pairs += 1;
            cursor.step_val();
        }
        cursor.step_key();
    }
    assert!(
        batch.key_count_upper_bound() >= keys,
        "key_count_upper_bound() is {}, but the cursor yields {keys} keys",
        batch.key_count_upper_bound()
    );
    assert!(
        batch.len_upper_bound() >= pairs,
        "len_upper_bound() is {}, but the cursor yields {pairs} (key, value) pairs",
        batch.len_upper_bound()
    );
    assert_eq!(
        batch.is_empty(),
        keys == 0,
        "is_empty() disagrees with the cursor, which yields {keys} keys"
    );
}

/// Panic if `batch` reports fewer negative weights than its cursor yields.
///
/// [`Batch::negative_weight_count`] may exceed the negative weights that a
/// cursor over `batch` yields, but never fall short of them: a caller that sees
/// `Some(0)` may conclude that the batch holds no negative weight at all.  A
/// batch that reports `None` does not count them, and passes.
///
/// # Arguments
///
/// * `batch` - the batch to check.
pub fn assert_negative_weights_counted<B>(batch: &B)
where
    B: Batch<R = DynZWeight>,
{
    let Some(count) = batch.negative_weight_count() else {
        return;
    };
    let mut negative = 0u64;
    let mut cursor = batch.cursor();
    while cursor.key_valid() {
        while cursor.val_valid() {
            cursor.map_times(&mut |_time, weight| {
                if **weight < 0 {
                    negative += 1;
                }
            });
            cursor.step_val();
        }
        cursor.step_key();
    }
    assert!(
        count >= negative,
        "negative_weight_count() is {count}, but the cursor yields {negative} negative weights"
    );
}

/// Panics if `batch` reports a retraction count other than the one that its
/// cursor yields.
///
/// Recounts, from a cursor over `batch`, the (key, value) pairs with a
/// negative partial sum of weights in the cursor's time order, summed with
/// saturation as the count is, and expects [`Batch::retraction_count`] to
/// report them in the unit of [`BatchReader::len_upper_bound`]: their (time,
/// weight) tuples if the bound counts tuples, and the pairs themselves if it
/// counts pairs.
///
/// # Arguments
///
/// * `batch` - the batch to check.  Its `len_upper_bound` must be exact.
pub fn assert_retractions_counted<B>(batch: &B)
where
    B: Batch<R = DynZWeight>,
{
    let (mut tuples, mut pairs) = (0u64, 0u64);
    let (mut retracting_tuples, mut retracting_pairs) = (0u64, 0u64);
    let mut cursor = batch.cursor();
    while cursor.key_valid() {
        while cursor.val_valid() {
            let (mut partial_sum, mut min_partial_sum, mut pair_tuples) = (0i64, 0, 0u64);
            cursor.map_times(&mut |_time, weight| {
                partial_sum = partial_sum.saturating_add(**weight);
                min_partial_sum = min_partial_sum.min(partial_sum);
                pair_tuples += 1;
            });
            tuples += pair_tuples;
            pairs += 1;
            if min_partial_sum < 0 {
                retracting_tuples += pair_tuples;
                retracting_pairs += 1;
            }
            cursor.step_val();
        }
        cursor.step_key();
    }

    let len = batch.len_upper_bound() as u64;
    let expected = if len == tuples {
        retracting_tuples
    } else if len == pairs {
        retracting_pairs
    } else {
        panic!(
            "len_upper_bound() is {len}, but the cursor yields {pairs} pairs and {tuples} tuples"
        )
    };
    assert_eq!(
        batch.retraction_count(),
        expected,
        "retraction_count() disagrees with the cursor, which yields {retracting_pairs} retracting \
         pairs holding {retracting_tuples} tuples"
    );
}

/// Panic if `batch1` and `batch2` contain different tuples, or if either one's
/// size bounds or emptiness disagree with its cursor.
pub fn assert_batch_eq<B1, B2>(batch1: &B1, batch2: &B2)
where
    B1: BatchReader,
    B2: BatchReader<Time = B1::Time, Key = B1::Key, Val = B1::Val, R = B1::R>,
{
    let tuples1 = batch_to_tuples(batch1);
    assert_eq!(tuples1, batch_to_tuples_reverse_vals(batch1));
    assert_eq!(tuples1, batch_to_tuples_reverse_keys(batch1));
    assert_eq!(tuples1, batch_to_tuples_reverse_keys_vals(batch1));

    let tuples2 = batch_to_tuples(batch2);
    assert_eq!(tuples2, batch_to_tuples_reverse_vals(batch2));

    assert_eq!(tuples1, tuples2);

    assert_bounds_match_cursor(batch1);
    assert_bounds_match_cursor(batch2);
}

/// Panic if `batch1` and `batch2` contain different tuples.
pub fn assert_typed_batch_eq<B1, B2>(batch1: &B1, batch2: &B2)
where
    B1: crate::typed_batch::BatchReader,
    B2: crate::typed_batch::BatchReader<
            Time = B1::Time,
            Key = B1::Key,
            Val = B1::Val,
            R = B1::R,
            Inner = B1::Inner,
        >,
{
    assert_batch_eq(batch1.inner(), batch2.inner())
}

pub fn assert_trace_eq<T1, T2>(trace1: &T1, trace2: &T2)
where
    T1: Trace + WithSnapshot,
    T2: Trace<Key = T1::Key, Val = T1::Val, Time = T1::Time, R = T1::R>,
{
    let tuples1 = filter(
        batch_to_tuples(trace1),
        trace1.key_filter(),
        trace1.value_filter(),
    );
    assert_eq!(
        tuples1,
        filter(
            batch_to_tuples_reverse_vals(trace1),
            trace1.key_filter(),
            trace1.value_filter()
        )
    );
    assert_eq!(
        tuples1,
        filter(
            batch_to_tuples_reverse_keys(trace1),
            trace1.key_filter(),
            trace1.value_filter()
        )
    );
    assert_eq!(
        tuples1,
        filter(
            batch_to_tuples_reverse_keys_vals(trace1),
            trace1.key_filter(),
            trace1.value_filter()
        )
    );

    let tuples2 = filter(
        batch_to_tuples(trace2),
        trace2.key_filter(),
        trace2.value_filter(),
    );
    assert_eq!(
        tuples2,
        filter(
            batch_to_tuples_reverse_vals(trace2),
            trace2.key_filter(),
            trace2.value_filter()
        )
    );
    assert_eq!(tuples1, tuples2);

    // A spine merges in the background, which can change its batches between
    // reading its bounds and walking its cursor; a snapshot's batches stay put.
    assert_bounds_match_cursor(&trace1.ro_snapshot());
    assert_bounds_match_cursor(trace2);
}

pub fn assert_batch_cursors_eq<C, B>(mut cursor: C, ref_batch: &B, seed: u64)
where
    B: BatchReader,
    C: Cursor<B::Key, B::Val, B::Time, B::R>,
{
    // Extract all key/value pairs.
    let mut tuples = batch_to_tuples(ref_batch)
        .into_iter()
        .map(|((k, v, _t), _r)| (k, v))
        .collect::<Vec<_>>();

    tuples.dedup();

    // Randomly sample 1/3 of the pairs.
    let sample_len = tuples.len() / 3;
    let mut rng = ChaChaRng::seed_from_u64(seed);
    let mut sample = tuples.into_iter().choose_multiple(&mut rng, sample_len);
    sample.sort();
    sample.dedup();

    let mut sample_map = BTreeMap::<Box<B::Key>, Vec<Box<B::Val>>>::new();

    for (k, v) in sample.into_iter() {
        sample_map.entry(k).or_default().push(v);
    }

    for key in sample_map.keys() {
        cursor.seek_key(key.as_ref());
        assert!(cursor.key_valid());
        assert_eq!(cursor.key(), key.as_ref());

        for val in sample_map.get(key).unwrap().iter() {
            cursor.seek_val(val.as_ref());
            assert!(cursor.val_valid());
            assert_eq!(cursor.val(), val.as_ref());
        }

        cursor.fast_forward_vals();
        assert!(cursor.val_valid());

        for val in sample_map.get(key).unwrap().iter().rev() {
            cursor.seek_val_reverse(val.as_ref());
            assert!(cursor.val_valid());
            assert_eq!(cursor.val(), val.as_ref());
        }
    }

    cursor.fast_forward_keys();

    for key in sample_map.keys().rev() {
        cursor.seek_key_reverse(key.as_ref());
        assert!(cursor.key_valid());
        assert_eq!(cursor.key(), key.as_ref());

        for val in sample_map.get(key).unwrap().iter() {
            cursor.seek_val(val.as_ref());
            assert!(cursor.val_valid());
            assert_eq!(cursor.val(), val.as_ref());
        }

        cursor.fast_forward_vals();
        assert!(cursor.val_valid());

        for val in sample_map.get(key).unwrap().iter().rev() {
            cursor.seek_val_reverse(val.as_ref());
            assert!(cursor.val_valid());
            assert_eq!(cursor.val(), val.as_ref());
        }
    }
}

/// Inefficient but simple batch implementation as a B-tree map.
#[derive(SizeOf)]
pub struct TestBatch<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Ord,
{
    data: BTreeMap<(Box<K>, Box<V>, T), Box<R>>,
    lower_key_bound: Option<Box<K>>,
    #[size_of(skip)]
    key_filter: Option<Filter<K>>,
    #[size_of(skip)]
    value_filter: Option<GroupFilter<V>>,
    /// The compaction frontier last set with [`Trace::set_frontier`].
    /// Compaction is a no-op for `TestBatch`, but the value is stored so that
    /// [`Trace::frontier`] honors its round-trip contract.
    #[size_of(skip)]
    frontier: Option<T>,
}

unsafe impl<K, V, T, R> Send for TestBatch<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Ord,
{
}

impl<K, V, T, R> Debug for TestBatch<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let key_filter = if self.key_filter.is_none() {
            "not set".to_string()
        } else {
            "set".to_string()
        };

        let value_filter = if self.value_filter.is_none() {
            "not set".to_string()
        } else {
            "set".to_string()
        };

        f.debug_struct("TestBatch")
            .field("data", &self.data)
            .field("lower_key_bound", &self.lower_key_bound)
            .field("key_filter", &key_filter)
            .field("value_filter", &value_filter)
            .finish()
    }
}

impl<K, V, T, R> Clone for TestBatch<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    fn clone(&self) -> Self {
        Self {
            data: self
                .data
                .iter()
                .map(|((k, v, t), r)| {
                    (
                        (clone_box(k.as_ref()), clone_box(v.as_ref()), t.clone()),
                        clone_box(r.as_ref()),
                    )
                })
                .collect(),
            lower_key_bound: self.lower_key_bound.as_ref().map(|b| clone_box(b.as_ref())),
            key_filter: self.key_filter.as_ref().cloned(),
            value_filter: self.value_filter.as_ref().cloned(),
            frontier: self.frontier.clone(),
        }
    }
}

impl<K, V, T, R> Archive for TestBatch<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Ord,
{
    type Archived = ();
    type Resolver = ();

    unsafe fn resolve(&self, _pos: usize, _resolver: Self::Resolver, _out: *mut Self::Archived) {
        unimplemented!();
    }
}

impl<K, V, T, R, S: Serializer + ?Sized> Serialize<S> for TestBatch<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Ord,
{
    fn serialize(&self, _serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        unimplemented!();
    }
}

impl<K, V, T, R, D: Fallible> Deserialize<TestBatch<K, V, T, R>, D>
    for Archived<TestBatch<K, V, T, R>>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Ord,
{
    fn deserialize(&self, _deserializer: &mut D) -> Result<TestBatch<K, V, T, R>, D::Error> {
        unimplemented!();
    }
}

impl<K, V, T, R> NumEntries for TestBatch<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Ord,
{
    const CONST_NUM_ENTRIES: Option<usize> = None;

    fn num_entries_shallow(&self) -> usize {
        self.data.len()
    }

    fn num_entries_deep(&self) -> usize {
        self.data.len()
    }
}

impl<K, V, T, R> TestBatch<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    /// Create batch from sorted or unsorted tuples.
    pub fn from_typed_data<KType, VType, RType>(records: &[((KType, VType, T), RType)]) -> Self
    where
        KType: DBData + Erase<K>,
        VType: DBData + Erase<V>,
        RType: DBData + Erase<R>,
    {
        let mut data: BTreeMap<(Box<K>, Box<V>, T), Box<R>> = BTreeMap::new();

        for ((k, v, t), r) in records.iter() {
            match data.entry((
                Box::new(k.clone()).erase_box(),
                Box::new(v.clone()).erase_box(),
                t.clone(),
            )) {
                Entry::Occupied(mut oe) => oe.get_mut().as_mut().add_assign(r.erase()),
                Entry::Vacant(ve) => {
                    let _ = ve.insert(Box::new(r.clone()).erase_box());
                }
            }
        }

        data.retain(|_, r| !r.is_zero());

        Self {
            data,
            lower_key_bound: None,
            key_filter: None,
            value_filter: None,
            frontier: None,
        }
    }

    /// Create batch from sorted or unsorted tuples.
    pub fn from_data(records: &[((Box<K>, Box<V>, T), Box<R>)]) -> Self {
        let mut data: BTreeMap<(Box<K>, Box<V>, T), Box<R>> = BTreeMap::new();

        for ((k, v, t), r) in records.iter() {
            match data.entry((clone_box(k.as_ref()), clone_box(v.as_ref()), t.clone())) {
                Entry::Occupied(mut oe) => oe.get_mut().as_mut().add_assign(r),
                Entry::Vacant(ve) => {
                    let _ = ve.insert(clone_box(r.as_ref()));
                }
            }
        }

        data.retain(|_, r| !r.is_zero());

        Self {
            data,
            lower_key_bound: None,
            key_filter: None,
            value_filter: None,
            frontier: None,
        }
    }

    pub fn merge(
        source1: &Self,
        source2: &Self,
        key_filter: &Option<Filter<K>>,
        value_filter: &Option<GroupFilter<V>>,
    ) -> Self {
        let data = source1
            .data
            .iter()
            .chain(source2.data.iter())
            .map(|((k, v, t), r)| {
                (
                    (clone_box(k.as_ref()), clone_box(v.as_ref()), t.clone()),
                    clone_box(r.as_ref()),
                )
            })
            .collect::<Vec<_>>();

        let mut result = Self::from_data(&data);

        if let Some(key_filter) = key_filter {
            result.retain_keys(key_filter.clone());
        }
        if let Some(value_filter) = value_filter {
            result.retain_values(value_filter.clone());
        }
        result
    }
}

// pub struct TestBatchConsumer<K, V, T, R> {
//     _phantom: PhantomData<(K, V, T, R)>,
// }
// pub struct TestBatchValueConsumer<V, T, R> {
//     _phantom: PhantomData<(V, T, R)>,
// }

/*impl<'a, V, T, R> ValueConsumer<'a, V, R, T> for TestBatchValueConsumer<V, T, R>
where
    V: DBData,
    T: Timestamp,
    R: DBWeight,
{
    fn value_valid(&self) -> bool {
        todo!()
    }
    fn next_value(&mut self) -> (V, R, T) {
        todo!()
    }
    fn remaining_values(&self) -> usize {
        todo!()
    }
}

impl<K, V, T, R> Consumer<K, V, R, T> for TestBatchConsumer<K, V, T, R>
where
    K: DBData,
    V: DBData,
    T: Timestamp,
    R: DBWeight,
{
    type ValueConsumer<'a> = TestBatchValueConsumer<V, T, R>;

    fn key_valid(&self) -> bool {
        todo!()
    }
    fn peek_key(&self) -> &K {
        todo!()
    }
    fn next_key(&mut self) -> (K, Self::ValueConsumer<'_>) {
        todo!()
    }
    /// Advances the cursor to the specified value
    fn seek_key(&mut self, _key: &K)
    where
        K: Ord,
    {
        todo!()
    }
}*/

#[derive(SizeOf, Archive, Serialize, Deserialize)]
pub struct TestBatchBatcher<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Ord,
{
    time: T,
    result: TestBatch<K, V, T, R>,
}

impl<K, V, T, R> Batcher<TestBatch<K, V, T, R>> for TestBatchBatcher<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    fn new_batcher(factories: &TestBatchFactories<K, V, T, R>, time: T) -> Self {
        Self {
            time,
            result: TestBatch::new(
                factories,
                Arc::new(String::from("Test")),
                TraceRole::Integral,
            ),
        }
    }

    fn push_batch(&mut self, batch: &mut Box<DynWeightedPairs<DynPair<K, V>, R>>) {
        for pair in batch.dyn_iter() {
            let (kv, r) = pair.split();
            let (k, v) = kv.split();
            match self
                .result
                .data
                .entry((clone_box(k), clone_box(v), self.time.clone()))
            {
                Entry::Occupied(mut oe) => oe.get_mut().as_mut().add_assign(r),
                Entry::Vacant(ve) => {
                    let _ = ve.insert(clone_box(r));
                }
            }
        }
    }

    fn push_consolidated_batch(&mut self, batch: &mut Box<DynWeightedPairs<DynPair<K, V>, R>>) {
        self.push_batch(batch);
    }

    fn tuples(&self) -> usize {
        self.result.len_upper_bound()
    }

    fn seal(mut self) -> TestBatch<K, V, T, R> {
        self.result.data.retain(|_, r| !r.is_zero());
        self.result
    }
}

#[derive(SizeOf)]
pub struct TestBatchBuilder<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    result: TestBatch<K, V, T, R>,
    time_diffs: Vec<(T, Box<R>)>,
    vals: BTreeMap<Box<V>, Vec<(T, Box<R>)>>,
    num_keys: usize,
    num_tuples: usize,
}

impl<K, V, T, R> Builder<TestBatch<K, V, T, R>> for TestBatchBuilder<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    fn with_capacity_in_location(
        factories: &TestBatchFactories<K, V, T, R>,
        _key_capacity: usize,
        _value_capacity: usize,
        _location: Option<BatchLocation>,
    ) -> Self {
        Self {
            result: TestBatch::new(
                factories,
                Arc::new(String::from("Test")),
                TraceRole::Integral,
            ),
            time_diffs: Vec::new(),
            vals: BTreeMap::new(),
            num_keys: 0,
            num_tuples: 0,
        }
    }

    fn push_time_diff(&mut self, time: &T, weight: &R) {
        self.time_diffs.push((time.clone(), clone_box(weight)));
        self.num_tuples += 1;
    }

    fn push_val(&mut self, val: &V) {
        assert!(!self.time_diffs.is_empty());
        assert!(
            self.vals
                .insert(clone_box(val), std::mem::take(&mut self.time_diffs))
                .is_none()
        );
    }

    fn push_key(&mut self, key: &K) {
        assert!(self.time_diffs.is_empty());
        assert!(!self.vals.is_empty());
        self.num_keys += 1;
        for (val, time_diffs) in std::mem::take(&mut self.vals) {
            for (t, r) in time_diffs {
                match self
                    .result
                    .data
                    .entry((clone_box(key), clone_box(&*val), t.clone()))
                {
                    Entry::Occupied(mut oe) => oe.get_mut().as_mut().add_assign(&*r),
                    Entry::Vacant(ve) => {
                        let _ = ve.insert(clone_box(&*r));
                    }
                }
            }
        }
    }

    fn done(mut self) -> TestBatch<K, V, T, R> {
        self.result.data.retain(|_, r| !r.is_zero());
        self.result
    }

    fn num_keys(&self) -> usize {
        self.num_keys
    }

    fn num_tuples(&self) -> usize {
        self.num_tuples
    }
}

pub struct TestBatchCursor<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    // All tuples in the batch flattened into a vector.
    data: Vec<((Box<K>, Box<V>, T), Box<R>)>,
    // Index that the cursor currently points to.
    index: usize,
    // Set to true after calling `step_val` on the last
    // value for a key.
    val_valid: bool,
}

impl<K, V, T, R> Clone for TestBatchCursor<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    fn clone(&self) -> Self {
        Self {
            data: self
                .data
                .iter()
                .map(|((k, v, t), r)| {
                    (
                        (clone_box(k.as_ref()), clone_box(v.as_ref()), t.clone()),
                        clone_box(r.as_ref()),
                    )
                })
                .collect(),
            index: self.index,
            val_valid: self.val_valid,
        }
    }
}

impl<K, V, T, R> TestBatchCursor<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    fn new(batch: &TestBatch<K, V, T, R>) -> Self {
        Self {
            data: batch
                .data
                .iter()
                .map(|((k, v, t), r)| {
                    (
                        (clone_box(k.as_ref()), clone_box(v.as_ref()), t.clone()),
                        clone_box(r.as_ref()),
                    )
                })
                .collect::<Vec<_>>(),
            index: 0,
            val_valid: !batch.data.is_empty(),
        }
    }
}

impl<K, V, T, R> Cursor<K, V, T, R> for TestBatchCursor<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    fn value_count_upper_bound(&self) -> usize {
        if !self.key_valid() {
            return 0;
        }
        // The reference model holds one entry per key, value and time, so
        // counting the current key's entries bounds its values from above,
        // which is what the trait asks for.
        let current_key = clone_box(self.data[self.index].0.0.as_ref());
        self.data[self.index..]
            .iter()
            .take_while(|((key, _, _), _)| *key == current_key)
            .count()
    }

    // fn key_factory(&self) -> &'static Factory<K> {
    //     &K::VTABLE
    // }

    // fn val_factory(&self) -> &'static Factory<V> {
    //     &V::VTABLE
    // }

    fn weight_factory(&self) -> &'static dyn Factory<R> {
        todo!()
    }

    fn key_valid(&self) -> bool {
        self.index < self.data.len()
    }

    fn val_valid(&self) -> bool {
        self.key_valid() && self.val_valid
    }

    fn key(&self) -> &K {
        self.data[self.index].0.0.as_ref()
    }

    fn val(&self) -> &V {
        self.data[self.index].0.1.as_ref()
    }

    fn map_times(&mut self, logic: &mut dyn FnMut(&T, &R)) {
        let current_key = clone_box(self.data[self.index].0.0.as_ref());
        let current_val = clone_box(self.data[self.index].0.1.as_ref());

        let mut index = self.index;

        while index < self.data.len()
            && self.data[index].0.0 == current_key
            && self.data[index].0.1 == current_val
        {
            logic(&self.data[index].0.2, self.data[index].1.as_ref());
            index += 1;
        }
    }

    fn map_values(&mut self, logic: &mut dyn FnMut(&V, &R))
    where
        T: PartialEq<()>,
    {
        while self.val_valid() {
            let weight = clone_box(self.weight());
            let val = self.val();
            logic(val, weight.as_ref());
            self.step_val();
        }
    }

    fn map_times_through(&mut self, _upper: &T, _logic: &mut dyn FnMut(&T, &R)) {
        todo!()
    }

    fn weight(&mut self) -> &R
    where
        T: PartialEq<()>,
    {
        self.weight_checked()
    }

    fn weight_checked(&mut self) -> &R {
        if TypeId::of::<T>() == TypeId::of::<()>() {
            self.data[self.index].1.as_ref()
        } else {
            panic!("TestBatchCursor::weight_checked called on non-unit timestamp type");
        }
    }

    fn step_key(&mut self) {
        let current_key = clone_box(self.data[self.index].0.0.as_ref());

        while self.index < self.data.len() && self.data[self.index].0.0 == current_key {
            self.index += 1;
        }

        self.val_valid = true;
    }

    fn step_key_reverse(&mut self) {
        todo!()
    }

    fn seek_key(&mut self, key: &K) {
        while self.index < self.data.len() && self.data[self.index].0.0.as_ref() < key {
            self.index += 1;
        }
    }

    fn seek_key_exact(&mut self, key: &K, _hash: Option<u64>) -> bool {
        self.seek_key(key);
        self.key_valid() && self.key().eq(key)
    }

    fn seek_key_with(&mut self, _predicate: &dyn Fn(&K) -> bool) {
        todo!()
    }

    fn seek_key_with_reverse(&mut self, _predicate: &dyn Fn(&K) -> bool) {
        todo!()
    }

    fn seek_key_reverse(&mut self, _key: &K) {
        todo!()
    }

    fn step_val(&mut self) {
        let current_key = clone_box(self.data[self.index].0.0.as_ref());
        let current_val = clone_box(self.data[self.index].0.1.as_ref());

        while self.index < self.data.len() && self.data[self.index].0.1 == current_val {
            if self.index + 1 < self.data.len() && self.data[self.index + 1].0.0 == current_key {
                self.index += 1;
            } else {
                self.val_valid = false;
                return;
            }
        }
    }

    fn seek_val(&mut self, val: &V) {
        loop {
            if !self.val_valid() || self.val() >= val {
                break;
            }
            self.step_val();
        }
    }

    fn seek_val_with(&mut self, _predicate: &dyn Fn(&V) -> bool) {
        todo!()
    }

    fn rewind_keys(&mut self) {
        self.index = 0;
    }

    fn fast_forward_keys(&mut self) {
        todo!()
    }

    fn rewind_vals(&mut self) {
        todo!()
    }

    fn step_val_reverse(&mut self) {
        let current_key = clone_box(self.data[self.index].0.0.as_ref());
        let current_val = clone_box(self.data[self.index].0.1.as_ref());

        while self.data[self.index].0.1 == current_val {
            if self.index > 0 && self.data[self.index - 1].0.0 == current_key {
                self.index -= 1;
            } else {
                self.val_valid = false;
                return;
            }
        }

        let current_val = clone_box(self.data[self.index].0.1.as_ref());

        while self.index > 0
            && self.data[self.index - 1].0.0 == current_key
            && self.data[self.index - 1].0.1 == current_val
        {
            self.index -= 1;
        }
    }

    fn seek_val_reverse(&mut self, val: &V) {
        loop {
            if !self.val_valid() || self.val() >= val {
                break;
            }
            self.step_val_reverse();
        }
    }

    fn seek_val_with_reverse(&mut self, _predicate: &dyn Fn(&V) -> bool) {
        todo!()
    }

    fn fast_forward_vals(&mut self) {
        let current_key = clone_box(self.data[self.index].0.0.as_ref());

        while self.index + 1 < self.data.len() && self.data[self.index + 1].0.0 == current_key {
            self.index += 1;
        }

        let current_val = clone_box(self.data[self.index].0.1.as_ref());

        while self.index > 0
            && self.data[self.index - 1].0.0 == current_key
            && self.data[self.index - 1].0.1 == current_val
        {
            self.index -= 1;
        }

        self.val_valid = true;
    }

    fn position(&self) -> Option<Position> {
        None
    }
}

impl<K, V, T, R> BatchReader for TestBatch<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    fn is_empty(&self) -> bool {
        // `len_upper_bound` counts a (key, value) pair once per time for this batch
        // type, but it is zero exactly when the batch is empty: the batch stores no
        // zero weights.
        self.len_upper_bound() == 0
    }
    type Key = K;
    type Val = V;
    type Time = T;
    type R = R;
    type Factories = TestBatchFactories<K, V, T, R>;

    type Cursor<'s> = TestBatchCursor<K, V, T, R>;

    // type Consumer = TestBatchConsumer<K, V, T, R>;

    fn factories(&self) -> Self::Factories {
        TestBatchFactories {
            phantom: PhantomData,
        }
    }

    fn cursor(&self) -> Self::Cursor<'_> {
        TestBatchCursor::new(self)
    }

    /*fn consumer(self) -> Self::Consumer {
        todo!()
    }*/

    fn key_count_upper_bound(&self) -> usize {
        self.data
            .keys()
            .map(|(k, _, _)| clone_box(k.as_ref()))
            .collect::<BTreeSet<_>>()
            .len()
    }

    fn len_upper_bound(&self) -> usize {
        self.data.len()
    }

    fn approximate_byte_size(&self) -> usize {
        self.size_of().total_bytes()
    }

    fn membership_filter_stats(&self) -> FilterStats {
        FilterStats::default()
    }

    fn sample_keys<RG>(&self, _rng: &mut RG, _sample_size: usize, _sample: &mut DynVec<Self::Key>)
    where
        RG: Rng,
    {
        unimplemented!()
    }
}

impl<K, V, T, R> Batch for TestBatch<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    type Timed<T2: Timestamp> = TestBatch<K, V, T2, R>;
    type Batcher = TestBatchBatcher<K, V, T, R>;
    type Builder = TestBatchBuilder<K, V, T, R>;

    fn key_bounds(&self) -> Option<(&Self::Key, &Self::Key)> {
        let min = self.data.keys().next()?.0.as_ref();
        let max = self.data.keys().next_back()?.0.as_ref();
        Some((min, max))
    }

    fn negative_weight_count(&self) -> Option<u64> {
        None
    }

    fn retraction_count(&self) -> u64 {
        0
    }

    fn touched_window_count(&self) -> crate::storage::file::TouchedWindowCount {
        crate::storage::file::TouchedWindowCount::default()
    }
}

impl<K, V, T, R> Trace for TestBatch<K, V, T, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    T: Timestamp,
{
    type Batch = Self;

    fn new(_factories: &Self::Factories, _name: Arc<String>, _role: TraceRole) -> Self {
        Self {
            data: BTreeMap::new(),
            lower_key_bound: None,
            key_filter: None,
            value_filter: None,
            frontier: None,
        }
    }

    fn set_name(&mut self, _name: Arc<String>) {}

    fn fork(&self) -> Self {
        self.clone()
    }

    fn set_frontier(&mut self, frontier: &Self::Time) {
        // Compaction itself is a no-op for `TestBatch` (frontiers are an
        // optimization, applied lazily during merging), but the value is
        // stored so that `frontier` honors its round-trip contract.
        self.frontier = Some(frontier.clone());
    }

    fn frontier(&self) -> Self::Time {
        self.frontier.clone().unwrap_or_else(Self::Time::minimum)
    }

    fn exert(&mut self, _effort: &mut isize) {}

    fn consolidate(self) -> Option<Self::Batch> {
        if self.data.is_empty() {
            None
        } else {
            Some(self)
        }
    }

    async fn insert(&mut self, batch: impl Into<Arc<Self::Batch>>) {
        self.insert_without_blocking(batch);
    }

    fn insert_without_blocking(&mut self, batch: impl Into<Arc<Self::Batch>>) -> bool {
        self.data = Self::merge(
            self,
            batch.into().as_ref(),
            &self.key_filter,
            &self.value_filter,
        )
        .data;

        false
    }

    async fn backpressure_wait(&self) {}

    fn clear_dirty_flag(&mut self) {}

    fn dirty(&self) -> bool {
        todo!()
    }

    fn retain_keys(&mut self, filter: Filter<Self::Key>) {
        self.data
            .retain(|(k, _v, _t), _r| (filter.filter_func())(k.as_ref()));
        self.key_filter = Some(filter);
    }

    fn retain_values(&mut self, value_filter: GroupFilter<Self::Val>) {
        self.data = filter(
            std::mem::take(&mut self.data).into_iter().collect(),
            &self.key_filter,
            &Some(value_filter.clone()),
        )
        .into_iter()
        .collect();

        self.value_filter = Some(value_filter);
    }

    fn key_filter(&self) -> &Option<Filter<Self::Key>> {
        &self.key_filter
    }

    fn value_filter(&self) -> &Option<GroupFilter<Self::Val>> {
        &self.value_filter
    }

    fn save(&mut self, _pid: &str) -> Result<Box<dyn OperatorCheckpoint>, crate::Error> {
        todo!()
    }

    fn restore(
        &mut self,
        _base: &feldera_storage::StoragePath,
        _pid: &str,
    ) -> Result<(), crate::Error> {
        todo!()
    }

    fn initiate_compaction(&self) {}

    fn is_compaction_complete(&self) -> bool {
        true
    }
}

/// Test random sampling methods.
///
/// Assumes that `B` is a simple batch, not a trace (i.e., no duplicate keys).
pub fn test_batch_sampling<B>(batch: &B)
where
    B: BatchReader<Time = ()>,
    B::Key: DataTrait,
    B::Val: DataTrait,
    B::R: DataTrait,
{
    let mut sample = batch.factories().keys_factory().default_box();

    let mut all_keys = batch.factories().keys_factory().default_box();
    let mut cursor = batch.cursor();
    while cursor.key_valid() {
        all_keys.push_ref(cursor.key());
        cursor.step_key();
    }
    let all_keys_set: BTreeSet<_> = all_keys.dyn_iter().map(clone_box).collect();

    // Sample size 0 - return empty sample.
    batch.sample_keys(&mut thread_rng(), 0, sample.as_mut());
    assert!(sample.is_empty());
    sample.clear();

    // Sample size == key count bound - must return all keys in the batch.
    batch.sample_keys(
        &mut thread_rng(),
        batch.key_count_upper_bound(),
        sample.as_mut(),
    );
    assert_eq!(&sample, &all_keys);
    sample.clear();

    // Sample size > key count bound - must return all keys in the batch.
    batch.sample_keys(
        &mut thread_rng(),
        batch.key_count_upper_bound() << 1,
        sample.as_mut(),
    );
    assert_eq!(&sample, &all_keys);
    sample.clear();

    // Sample size < batch size - return the exact number of keys requested,
    // no duplicates, all returned keys must belong to the batch.
    let sample_size = batch.key_count_upper_bound() >> 1;
    batch.sample_keys(&mut thread_rng(), sample_size, sample.as_mut());
    if batch.key_count_upper_bound() == all_keys.len() {
        assert_eq!(sample.len(), sample_size);
    } else {
        // A batch that counts keys it does not hold can draw them and then
        // drop them, which leaves its sample short.
        assert!(sample.len() <= sample_size);
    }
    assert!(sample.is_sorted_by(&|k1, k2| k1.cmp(k2)));
    let sample_set = sample.dyn_iter().map(clone_box).collect::<BTreeSet<_>>();
    assert_eq!(sample_set.len(), sample.len());
    for key in sample.dyn_iter() {
        assert!(all_keys_set.contains(key));
    }
    sample.clear();
}

fn collect_keys<T>(trace: &T) -> Box<dyn Vector<T::Key>>
where
    T: Trace<Time = ()>,
{
    let mut keys = trace.factories().keys_factory().default_box();
    let batch = TestBatch::<T::Key, T::Val, T::Time, T::R>::from_data(&batch_to_tuples(trace));
    let mut cursor = batch.cursor();
    while cursor.key_valid() {
        keys.push_ref(cursor.key());
        cursor.step_key();
    }
    keys
}

fn retry_until_stable<T, F, R>(trace: &T, mut f: F) -> (Box<dyn Vector<T::Key>>, R)
where
    T: Trace<Time = ()>,
    F: FnMut() -> R,
{
    loop {
        let before = collect_keys(trace);
        let retval = f();
        let after = collect_keys(trace);
        if before == after {
            return (before, retval);
        }
    }
}

/// Test random sampling methods.
///
/// Similar to `test_batch_sampling`, but allows the sample
/// to contain fewer keys than requested (as keys in a trace
/// can get canceled out).
pub fn test_trace_sampling<T: Trace<Time = ()>>(trace: &T) {
    let mut sample = trace.factories().keys_factory().default_box();
    // Sample size 0 - return empty sample.
    trace.sample_keys(&mut thread_rng(), 0, sample.as_mut());
    assert!(sample.is_empty());
    sample.clear();

    // Sample size == key count bound - must return all keys in the trace.
    let (all_keys, sample) = retry_until_stable(trace, || {
        let mut sample = trace.factories().keys_factory().default_box();
        trace.sample_keys(
            &mut thread_rng(),
            trace.key_count_upper_bound(),
            sample.as_mut(),
        );
        sample
    });
    assert_eq!(&sample, &all_keys);

    // Sample size > key count bound - must return all keys in the trace.
    let (all_keys, sample) = retry_until_stable(trace, || {
        let mut sample = trace.factories().keys_factory().default_box();
        trace.sample_keys(
            &mut thread_rng(),
            trace.key_count_upper_bound() << 1,
            sample.as_mut(),
        );
        sample
    });
    assert_eq!(&sample, &all_keys);

    // Sample size < trace size - return at most the number of keys requested,
    // no duplicates, all returned keys must belong to the trace.
    let (all_keys, sample) = retry_until_stable(trace, || {
        let sample_size = trace.key_count_upper_bound() >> 1;
        let mut sample = trace.factories().keys_factory().default_box();
        trace.sample_keys(&mut thread_rng(), sample_size, sample.as_mut());
        assert!(sample.len() <= sample_size);
        assert!(sample.is_sorted_by(&|k1, k2| k1.cmp(k2)));
        sample
    });
    let sample_set = sample.dyn_iter().map(clone_box).collect::<BTreeSet<_>>();
    assert_eq!(sample_set.len(), sample.len());

    let all_keys_set = all_keys.dyn_iter().map(clone_box).collect::<BTreeSet<_>>();
    for key in sample.dyn_iter() {
        assert!(all_keys_set.contains(key));
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{Extreme, filter, retain_n_unsatisfying};
    use crate::dynamic::{DowncastTrait, DynData, Erase, WithFactory};
    use crate::trace::{Filter, GroupFilter};
    use crate::{DynZWeight, ZWeight};
    use dyn_clone::clone_box;

    type Tuples = Vec<((Box<DynData>, Box<DynData>, u32), Box<DynZWeight>)>;

    /// `(key, value, time, weight)` rows, boxed the way the model takes them.
    fn tuples(rows: &[(i32, i32, u32, ZWeight)]) -> Tuples {
        rows.iter()
            .map(|&(key, value, time, weight)| {
                (
                    (clone_box(key.erase()), clone_box(value.erase()), time),
                    clone_box(weight.erase()),
                )
            })
            .collect()
    }

    fn plain(tuples: &Tuples) -> Vec<(i32, i32, u32, ZWeight)> {
        tuples
            .iter()
            .map(|((key, value, time), weight)| {
                (
                    *unsafe { key.as_ref().downcast::<i32>() },
                    *unsafe { value.as_ref().downcast::<i32>() },
                    *time,
                    *unsafe { weight.as_ref().downcast::<ZWeight>() },
                )
            })
            .collect()
    }

    fn keeps_at_least_8() -> Filter<DynData> {
        Filter::new(Box::new(|v: &DynData| *unsafe { v.downcast::<i32>() } >= 8))
    }

    /// Each key keeps every value that satisfies the filter, plus the `n`
    /// failing values nearest the chosen end of that key's own group.
    #[test]
    fn retains_the_n_failing_values_nearest_each_end() {
        let rows = tuples(&[
            (1, 1, 0, 1),
            (1, 3, 0, 1),
            (1, 5, 0, 1),
            (1, 9, 0, 1),
            (2, 2, 0, 1),
            (2, 4, 0, 1),
        ]);

        let top = retain_n_unsatisfying(rows.clone(), &keeps_at_least_8(), 2, Extreme::Largest);
        assert_eq!(
            plain(&top),
            vec![
                (1, 3, 0, 1),
                (1, 5, 0, 1),
                (1, 9, 0, 1),
                (2, 2, 0, 1),
                (2, 4, 0, 1)
            ],
            "the two largest failing values of each key, plus everything >= 8"
        );

        let bottom = retain_n_unsatisfying(rows, &keeps_at_least_8(), 2, Extreme::Smallest);
        assert_eq!(
            plain(&bottom),
            vec![
                (1, 1, 0, 1),
                (1, 3, 0, 1),
                (1, 9, 0, 1),
                (2, 2, 0, 1),
                (2, 4, 0, 1)
            ],
            "the two smallest failing values of each key, plus everything >= 8"
        );
    }

    /// A value occurring at several times still counts once against `n`.
    #[test]
    fn a_value_at_several_times_counts_once() {
        // Value 5 occurs twice. Counting tuples would account for it twice and
        // drop value 3.
        let rows = tuples(&[(1, 3, 0, 1), (1, 5, 0, 1), (1, 5, 7, 1)]);

        let top = retain_n_unsatisfying(rows, &keeps_at_least_8(), 2, Extreme::Largest);
        assert_eq!(
            plain(&top),
            vec![(1, 3, 0, 1), (1, 5, 0, 1), (1, 5, 7, 1)],
            "values 3 and 5 are the two largest failing values"
        );
    }

    /// The same, through `filter`, which is what `TestBatch::retain_values` and
    /// `assert_trace_eq` call.
    #[test]
    fn filter_dispatches_top_and_bottom_n() {
        let rows = tuples(&[(1, 1, 0, 1), (1, 5, 0, 1), (1, 9, 0, 1)]);

        let top = filter(
            rows.clone(),
            &None,
            &Some(GroupFilter::TopN(
                1,
                keeps_at_least_8(),
                <DynData as WithFactory<i32>>::FACTORY,
            )),
        );
        assert_eq!(plain(&top), vec![(1, 5, 0, 1), (1, 9, 0, 1)]);

        let bottom = filter(
            rows,
            &None,
            &Some(GroupFilter::BottomN(
                1,
                keeps_at_least_8(),
                <DynData as WithFactory<i32>>::FACTORY,
            )),
        );
        assert_eq!(plain(&bottom), vec![(1, 1, 0, 1), (1, 9, 0, 1)]);
    }
}
