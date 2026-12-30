//! Key filters for exact seeks.
//!
//! These filters only answer "definitely not present" versus "might still be
//! present", so callers can reject cheap cases before doing the exact lookup.

use crate::{
    Runtime,
    dynamic::{DataTrait, DynVec},
    storage::{
        file::{
            BatchKeyFilter, FilterKind, FilterStats, LocalFilterCounts, TrackingFilterStats,
            TrackingRoaringBitmap, reader::FilteredKeys,
        },
        tracking_bloom_filter::{BloomFilterSnapshot, TrackingBloomFilter},
    },
    trace::filter::key_range::KeyRange,
};
use size_of::SizeOf;
use std::cell::OnceCell;
use std::sync::Arc;

/// A cheap, in-memory precheck used by `seek_key_exact`.
///
/// Each filter may only reject a key early. Returning `true` means "the key
/// might still be present", so the caller must continue with the next filter or
/// the exact lookup.
pub(crate) trait BatchFilter<K>: Send + Sync
where
    K: DataTrait + ?Sized,
{
    /// Returns `false` only when the key is definitely absent.
    ///
    /// Filters that need a hash compute it through `hash`, so a chain of
    /// filters pays that cost at most once.
    fn maybe_contains_key(&self, key: &K, hash: &mut Option<u64>) -> bool;

    /// Filter kind for observability.
    fn kind(&self) -> FilterKind;

    /// Statistics for this filter.
    fn stats(&self) -> FilterStats;

    /// The Bloom filter behind this filter, if it is one, so that a cursor can
    /// take a snapshot of it.
    fn as_bloom(&self) -> Option<&TrackingBloomFilter> {
        None
    }
}

/// Ordered key filters for exact-key probes against file-backed batches.
///
/// The key range is kept separately from the trait objects because batches
/// thread typed bounds through file-writer finalization and rebuild the range
/// when they create a new reader. All other filters are stored behind a trait
/// object so we can swap bloom for bitmap or another single post-range filter
/// without changing the batch structs again.
pub struct BatchFilters<K>
where
    K: DataTrait + ?Sized,
{
    range_filter: Arc<TrackedRangeFilter<K>>,
    membership_filter: Option<Arc<dyn BatchFilter<K>>>,
}

/// Runtime statistics for the range and membership filters inside
/// [`BatchFilters`].
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct BatchFilterStats {
    pub range_filter: FilterStats,
    pub membership_filter: FilterStats,
}

/// A range filter with statistics.
#[derive(SizeOf)]
struct TrackedRangeFilter<K>
where
    K: DataTrait + ?Sized,
{
    range: Option<KeyRange<K>>,
    #[size_of(skip)]
    tracking: TrackingFilterStats,
}

impl<K> TrackedRangeFilter<K>
where
    K: DataTrait + ?Sized,
{
    fn new(range: Option<KeyRange<K>>) -> Self {
        let size_byte = range
            .as_ref()
            .map(|range| range.size_of().total_bytes())
            .unwrap_or_default();
        Self {
            range,
            tracking: TrackingFilterStats::new(size_byte),
        }
    }

    fn stats(&self) -> FilterStats {
        self.tracking.stats()
    }
}

impl<K> BatchFilters<K>
where
    K: DataTrait + ?Sized,
{
    pub(crate) fn new(
        range_filter: Option<KeyRange<K>>,
        membership_filter: Option<Arc<dyn BatchFilter<K>>>,
    ) -> Self {
        Self {
            range_filter: Arc::new(TrackedRangeFilter::new(range_filter)),
            membership_filter,
        }
    }

    /// Rebuilds the filter chain from persisted key bounds and an optional
    /// membership filter.
    ///
    /// This is the public constructor for callers that read filter state back
    /// from disk and want the same range-then-membership behavior that trace
    /// batches use for `seek_key_exact`.
    pub fn from_parts(
        key_bounds: Option<(Box<K>, Box<K>)>,
        membership_filter: Option<BatchKeyFilter>,
    ) -> Self {
        Self::from_file(key_bounds.map(KeyRange::from), membership_filter)
    }

    /// Builds the current file-backed filter chain.
    ///
    /// The range check runs before the bloom filter so out-of-range keys never
    /// pay the hash or bloom lookup cost.
    pub(crate) fn from_file(
        key_range: Option<KeyRange<K>>,
        membership_filter: Option<BatchKeyFilter>,
    ) -> Self {
        Self::new(key_range, membership_filter.map(Self::share_file_filter))
    }

    /// Shares a filter read from or written to a file with the batch.
    ///
    /// The writer and the reader both hand over the filter here, after the
    /// file holds every module, so this is where eviction may start. The
    /// manager keeps a weak handle to the same allocation the batch shares, so
    /// it can trim the filter the batch actually probes.
    fn share_file_filter(filter: BatchKeyFilter) -> Arc<dyn BatchFilter<K>> {
        match filter {
            BatchKeyFilter::Bloom(bloom) => match Runtime::runtime() {
                Some(runtime) => runtime.bloom_filter_manager().enroll(bloom),
                None => Arc::new(bloom),
            },
            filter => Arc::from(filter),
        }
    }

    /// Returns cumulative statistics for the range and membership filters.
    pub fn stats(&self) -> BatchFilterStats {
        BatchFilterStats {
            range_filter: self.range_filter.stats(),
            membership_filter: self
                .membership_filter
                .as_ref()
                .map(|filter| filter.stats())
                .unwrap_or_default(),
        }
    }

    pub fn membership_filter_kind(&self) -> FilterKind {
        self.membership_filter
            .as_ref()
            .map(|filter| filter.kind())
            .unwrap_or(FilterKind::None)
    }

    /// Returns the cached key bounds, when available.
    pub fn key_bounds(&self) -> Option<(&K, &K)> {
        self.range_filter.range.as_ref().map(|range| range.bounds())
    }

    /// The filter chain for one cursor, taken at its first exact seek. See
    /// [`LazyCursorFilters`].
    pub(crate) fn for_cursor_lazily(&self) -> LazyCursorFilters<'_, K> {
        LazyCursorFilters {
            filters: self,
            cursor: OnceCell::new(),
        }
    }

    /// The filter chain for one cursor. See [`CursorFilters`].
    fn for_cursor(&self) -> CursorFilters<'_, K> {
        let membership = match &self.membership_filter {
            None => Membership::None,
            Some(filter) => match filter.as_bloom() {
                // A filter that is still building admits every key, so it is
                // left out of the chain.
                Some(bloom) => bloom.snapshot().map_or(Membership::None, Membership::Bloom),
                None => Membership::Other(filter.as_ref()),
            },
        };
        CursorFilters {
            range: self.range_filter.range.as_ref(),
            range_counts: LocalFilterCounts::new(&self.range_filter.tracking),
            membership,
        }
    }

    /// Returns `keys`, optionally narrowed to the indexes that pass the filter
    /// chain when that is cheap enough to be worthwhile.
    pub(crate) fn filtered_keys<'a>(&self, keys: &'a DynVec<K>) -> FilteredKeys<'a, K> {
        debug_assert!(keys.is_sorted_by(&|a, b| a.cmp(b)));
        let filters = self.for_cursor();

        let mut filter_pass_keys = Vec::with_capacity(keys.len().min(50));
        for (index, key) in keys.dyn_iter().enumerate() {
            if filters.maybe_contains_key(key, None) {
                filter_pass_keys.push(index);
                if filter_pass_keys.len() >= keys.len() / 300 {
                    return FilteredKeys::all(keys);
                }
            }
        }

        FilteredKeys::with_filter_pass_keys(keys, Some(filter_pass_keys))
    }

    /// Returns `false` only when `key` is definitely not present.
    ///
    /// Passing a cached `hash` avoids recomputing it when the caller already
    /// has one available.
    ///
    /// A cursor probes through `Self::for_cursor_lazily` instead, which
    /// prepares the chain once for many probes.
    pub fn maybe_contains_key(&self, key: &K, hash: Option<u64>) -> bool {
        self.for_cursor().maybe_contains_key(key, hash)
    }
}

/// [`CursorFilters`] taken at a cursor's first exact seek, so a cursor that
/// only scans never pays for them.
pub(crate) struct LazyCursorFilters<'a, K>
where
    K: DataTrait + ?Sized,
{
    filters: &'a BatchFilters<K>,
    cursor: OnceCell<CursorFilters<'a, K>>,
}

impl<K> LazyCursorFilters<'_, K>
where
    K: DataTrait + ?Sized,
{
    /// Returns `false` only when `key` is definitely not present. Same as
    /// [`BatchFilters::maybe_contains_key`].
    pub fn maybe_contains_key(&self, key: &K, hash: Option<u64>) -> bool {
        self.cursor
            .get_or_init(|| self.filters.for_cursor())
            .maybe_contains_key(key, hash)
    }
}

impl<K> Clone for LazyCursorFilters<'_, K>
where
    K: DataTrait + ?Sized,
{
    fn clone(&self) -> Self {
        Self {
            filters: self.filters,
            cursor: self.cursor.clone(),
        }
    }
}

impl<K> std::fmt::Debug for LazyCursorFilters<'_, K>
where
    K: DataTrait + ?Sized,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LazyCursorFilters").finish_non_exhaustive()
    }
}

/// [`BatchFilters`] as one cursor probes them.
///
/// It takes a snapshot of the Bloom filter when the cursor starts, and counts
/// hits and misses itself, so a probe needs no atomic operation. See
/// [`TrackingBloomFilter::snapshot`] and [`LocalFilterCounts`].
struct CursorFilters<'a, K>
where
    K: DataTrait + ?Sized,
{
    range: Option<&'a KeyRange<K>>,
    range_counts: LocalFilterCounts<'a>,
    membership: Membership<'a, K>,
}

enum Membership<'a, K>
where
    K: DataTrait + ?Sized,
{
    None,
    Bloom(BloomFilterSnapshot<'a>),
    Other(&'a dyn BatchFilter<K>),
}

impl<K> Clone for Membership<'_, K>
where
    K: DataTrait + ?Sized,
{
    fn clone(&self) -> Self {
        match self {
            Self::None => Self::None,
            Self::Bloom(bloom) => Self::Bloom(bloom.clone()),
            Self::Other(filter) => Self::Other(*filter),
        }
    }
}

impl<K> CursorFilters<'_, K>
where
    K: DataTrait + ?Sized,
{
    fn maybe_contains_key(&self, key: &K, mut hash: Option<u64>) -> bool {
        // The range filter runs first so later filters only see keys inside
        // the batch bounds. That matters for roaring-backed batches: once the
        // range check has accepted the key, min-offset conversion is known to
        // fit in `u32` because roaring filters are only built for batches
        // whose full key range fits in `u32`.
        let in_range = self.range.is_some_and(|range| range.contains(key));
        self.range_counts.record(in_range);
        if !in_range {
            return false;
        }
        match &self.membership {
            Membership::None => true,
            Membership::Bloom(bloom) => {
                bloom.contains_hash_with(|| *hash.get_or_insert_with(|| key.default_hash()))
            }
            Membership::Other(filter) => filter.maybe_contains_key(key, &mut hash),
        }
    }
}

impl<K> Clone for CursorFilters<'_, K>
where
    K: DataTrait + ?Sized,
{
    /// The clone starts its own counts, so no outcome is added twice.
    fn clone(&self) -> Self {
        Self {
            range: self.range,
            range_counts: self.range_counts.clone(),
            membership: self.membership.clone(),
        }
    }
}

impl<K> Clone for BatchFilters<K>
where
    K: DataTrait + ?Sized,
{
    fn clone(&self) -> Self {
        Self {
            range_filter: self.range_filter.clone(),
            membership_filter: self.membership_filter.clone(),
        }
    }
}

impl<K> SizeOf for BatchFilters<K>
where
    K: DataTrait + ?Sized,
{
    fn size_of_children(&self, context: &mut size_of::Context) {
        self.range_filter.size_of_with_context(context);
        context.add(
            self.membership_filter
                .as_ref()
                .map(|filter| filter.stats().size_byte)
                .unwrap_or_default(),
        );
    }
}

impl<K> BatchFilter<K> for TrackingBloomFilter
where
    K: DataTrait + ?Sized,
{
    fn maybe_contains_key(&self, key: &K, hash: &mut Option<u64>) -> bool {
        let hash = hash.get_or_insert_with(|| key.default_hash());
        self.contains_hash(*hash)
    }

    fn kind(&self) -> FilterKind {
        FilterKind::Bloom
    }

    fn stats(&self) -> FilterStats {
        TrackingBloomFilter::stats(self)
    }

    fn as_bloom(&self) -> Option<&TrackingBloomFilter> {
        Some(self)
    }
}

impl<K> BatchFilter<K> for TrackingRoaringBitmap
where
    K: DataTrait + ?Sized,
{
    fn maybe_contains_key(&self, key: &K, _hash: &mut Option<u64>) -> bool {
        self.maybe_contains_key(key)
    }

    fn kind(&self) -> FilterKind {
        FilterKind::Roaring
    }

    fn stats(&self) -> FilterStats {
        TrackingRoaringBitmap::stats(self)
    }
}

impl<K> From<BatchKeyFilter> for Arc<dyn BatchFilter<K>>
where
    K: DataTrait + ?Sized,
{
    fn from(filter: BatchKeyFilter) -> Self {
        match filter {
            BatchKeyFilter::Bloom(filter) => Arc::new(filter),
            BatchKeyFilter::RoaringU32(filter) => Arc::new(filter),
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::BatchFilters;
    use crate::{dynamic::DynData, storage::file::FilterStats, trace::filter::key_range::KeyRange};

    #[test]
    fn tracked_range_filter_stats() {
        let filters = BatchFilters::new(
            Some(KeyRange::from_refs(
                (&1i32) as &DynData,
                (&10i32) as &DynData,
            )),
            None,
        );

        assert!(filters.maybe_contains_key((&5i32) as &DynData, None));
        assert!(!filters.maybe_contains_key((&11i32) as &DynData, None));

        let stats = filters.stats().range_filter;
        assert!(stats.size_byte > 0);
        assert_eq!(
            stats,
            FilterStats {
                size_byte: stats.size_byte,
                hits: 1,
                misses: 1,
            }
        );
    }
}
