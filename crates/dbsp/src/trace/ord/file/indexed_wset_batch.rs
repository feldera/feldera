use crate::storage::file::format::{BatchMetadata, ValueStampFlag};
use crate::storage::file::{
    FilterKind, FilterStats, RuntimeVersion, TouchedWindowCount, TouchedWindowCounter,
    collect_roaring_metadata,
};
use crate::trace::AccessHint;
use crate::{
    DBData, DBWeight, NumEntries, Runtime,
    algebra::{AddAssignByRef, AddByRef, NegByRef},
    dynamic::{
        DataTrait, DynDataTyped, DynOpt, DynPair, DynUnit, DynVec, DynWeightedPairs, Erase,
        Factory, WeightTrait, WeightTraitTyped, WithFactory,
    },
    storage::{
        buffer_cache::CacheStats,
        file::{
            Factories as FileFactories, FilterPlan,
            reader::{
                BulkRows, CorruptionError, Cursor as FileCursor, Error as ReaderError, Reader,
            },
            writer::Writer2,
        },
    },
    trace::{
        Batch, BatchFactories, BatchLayout, BatchLocation, BatchReader, BatchReaderFactories,
        Builder, Cursor, FileValBatch, VecIndexedWSetFactories, WeightedItem,
        cursor::{CursorFactory, CursorFactoryWrapper, Pending, Position, PushCursor},
        filter::{BatchFilters, LazyCursorFilters},
        merge_batches_by_reference,
        ord::{file::UnwrapStorage, merge_batcher::MergeBatcher},
    },
};
use crate::{DynZWeight, ZWeight};
use feldera_storage::{FileReader, StoragePath};
use rand::{Rng, seq::index::sample};
use rkyv::{Archive, Archived, Deserialize, Fallible, Serialize, ser::Serializer};
use size_of::SizeOf;
use std::any::TypeId;
use std::{
    cell::OnceCell,
    fmt::{self, Debug},
    ops::{Neg, Range},
    sync::Arc,
};

pub struct FileIndexedWSetFactories<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    factories0: FileFactories<K, DynUnit>,
    factories1: FileFactories<V, R>,
    opt_key_factory: &'static dyn Factory<DynOpt<K>>,
    pub vec_indexed_wset_factory: VecIndexedWSetFactories<K, V, R>,

    /// [`ValueStampFlag::UPSERT_INDEX`] if `V` carries a trailing column that is
    /// not exposed by the readers, and [`ValueStampFlag::NO_STAMP`] otherwise.
    ///
    /// Files written with these factories record this flag, and files opened
    /// with them must record the same one.
    value_stamp: ValueStampFlag,
}

impl<K, V, R> Clone for FileIndexedWSetFactories<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn clone(&self) -> Self {
        Self {
            factories0: self.factories0.clone(),
            factories1: self.factories1.clone(),
            opt_key_factory: self.opt_key_factory,
            vec_indexed_wset_factory: self.vec_indexed_wset_factory.clone(),
            value_stamp: self.value_stamp,
        }
    }
}

impl<K, V, R> FileIndexedWSetFactories<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    /// Like [`BatchReaderFactories::new`], but for a `VType` that carries a
    /// trailing column that is not exposed by the readers.
    ///
    /// Files written through these factories record the stamp.
    pub fn stamped<KType, VType, RType>() -> Self
    where
        KType: DBData + Erase<K>,
        VType: DBData + Erase<V>,
        RType: DBWeight + Erase<R>,
    {
        Self {
            value_stamp: ValueStampFlag::UPSERT_INDEX,
            ..Self::new::<KType, VType, RType>()
        }
    }

    /// Returns the value stamp of the value type these factories describe.
    ///
    /// # Returns
    ///
    /// [`ValueStampFlag::UPSERT_INDEX`] for factories built by [`Self::stamped`], and
    /// [`ValueStampFlag::NO_STAMP`] otherwise.
    pub fn value_stamp(&self) -> ValueStampFlag {
        self.value_stamp
    }
}

impl<K, V, R> BatchReaderFactories<K, V, (), R> for FileIndexedWSetFactories<K, V, R>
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
        Self {
            factories0: FileFactories::new::<KType, ()>(),
            factories1: FileFactories::new::<VType, RType>(),
            opt_key_factory: WithFactory::<Option<KType>>::FACTORY,
            vec_indexed_wset_factory: VecIndexedWSetFactories::new::<KType, VType, RType>(),
            value_stamp: ValueStampFlag::NO_STAMP,
        }
    }

    fn key_factory(&self) -> &'static dyn Factory<K> {
        self.vec_indexed_wset_factory.key_factory()
    }

    fn keys_factory(&self) -> &'static dyn Factory<DynVec<K>> {
        self.vec_indexed_wset_factory.keys_factory()
    }

    fn val_factory(&self) -> &'static dyn Factory<V> {
        self.vec_indexed_wset_factory.val_factory()
    }

    fn weight_factory(&self) -> &'static dyn Factory<R> {
        self.vec_indexed_wset_factory.weight_factory()
    }
}

impl<K, V, R> BatchFactories<K, V, (), R> for FileIndexedWSetFactories<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn item_factory(&self) -> &'static dyn Factory<DynPair<K, V>> {
        self.vec_indexed_wset_factory.item_factory()
    }

    fn weighted_item_factory(&self) -> &'static dyn Factory<WeightedItem<K, V, R>> {
        self.vec_indexed_wset_factory.weighted_item_factory()
    }

    fn weighted_items_factory(&self) -> &'static dyn Factory<DynWeightedPairs<DynPair<K, V>, R>> {
        self.vec_indexed_wset_factory.weighted_items_factory()
    }

    fn weighted_vals_factory(&self) -> &'static dyn Factory<DynWeightedPairs<V, R>> {
        self.vec_indexed_wset_factory.weighted_vals_factory()
    }

    fn time_diffs_factory(
        &self,
    ) -> Option<&'static dyn Factory<DynWeightedPairs<DynDataTyped<()>, R>>> {
        None
    }
}

/// A batch of key-value weighted tuples without timing information.
///
/// Each tuple in `FileIndexedWSet<K, V, R>` has key type `K`, value type `V`,
/// weight type `R`, and time `()`.
#[derive(SizeOf)]
pub struct FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    #[size_of(skip)]
    factories: FileIndexedWSetFactories<K, V, R>,
    #[allow(clippy::type_complexity)]
    file: Arc<Reader<(&'static K, &'static DynUnit, (&'static V, &'static R, ()))>>,
    filters: BatchFilters<K>,
}

impl<K, V, R> FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn metadata(&self) -> &BatchMetadata {
        self.file.metadata()
    }
}

impl<K, V, R> Debug for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FileIndexedWSet {{ data: ")?;
        let mut cursor = self.cursor();
        let mut n_keys = 0;
        while cursor.key_valid() {
            if n_keys > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{:?}(", cursor.key())?;
            let mut n_values = 0;
            while cursor.val_valid() {
                if n_values > 0 {
                    write!(f, ", ")?;
                }
                let val = cursor.val();
                write!(f, "({val:?}")?;
                let diff = cursor.weight();
                write!(f, ", {diff:+?})")?;
                n_values += 1;
                cursor.step_val();
            }
            write!(f, ")")?;
            n_keys += 1;
            cursor.step_key();
        }
        write!(f, " }}")
    }
}

impl<K, V, R> Clone for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn clone(&self) -> Self {
        Self {
            factories: self.factories.clone(),
            file: self.file.clone(),
            filters: self.filters.clone(),
        }
    }
}

impl<K, V, R> FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn from_parts(
        factories: FileIndexedWSetFactories<K, V, R>,
        file: Arc<Reader<(&'static K, &'static DynUnit, (&'static V, &'static R, ()))>>,
        filters: BatchFilters<K>,
    ) -> Self {
        Self {
            factories,
            file,
            filters,
        }
    }
}

// This is `#[cfg(test)]` only because it would be surprisingly expensive in
// production.
#[cfg(test)]
impl<Other, K, V, R> PartialEq<Other> for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    Other: BatchReader<Key = K, Val = V, R = R, Time = ()>,
{
    fn eq(&self, other: &Other) -> bool {
        use crate::trace::eq_batch;
        eq_batch(self, other)
    }
}

#[cfg(test)]
impl<K, V, R> Eq for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
}

impl<K, V, R> NumEntries for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    const CONST_NUM_ENTRIES: Option<usize> = None;

    fn num_entries_shallow(&self) -> usize {
        self.file.rows().len() as usize
    }

    fn num_entries_deep(&self) -> usize {
        self.file.n_rows(1) as usize
    }
}

impl<K, V, R> NegByRef for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTraitTyped + ?Sized,
    R::Type: DBWeight + NegByRef + Erase<R>,
{
    #[inline]
    fn neg_by_ref(&self) -> Self {
        let mut writer = Writer2::new(
            &self.factories.factories0,
            &self.factories.factories1,
            Runtime::buffer_cache,
            &*Runtime::storage_backend().unwrap_storage(),
            Runtime::file_writer_parameters(),
            FilterPlan::<K>::decide_filter(None, self.key_count_upper_bound()),
        )
        .unwrap_storage();

        let mut cursor = self.cursor();
        while cursor.key_valid() {
            while cursor.val_valid() {
                let diff = cursor.weight().neg_by_ref();
                writer.write1((cursor.val(), diff.erase())).unwrap_storage();
                cursor.step_val();
            }
            writer.write0((cursor.key(), &())).unwrap_storage();
            cursor.step_key();
        }
        let stats = BatchMetadata {
            negative_weight_count: (self.len_upper_bound() as u64)
                .saturating_sub(self.metadata().negative_weight_count),
            touched_window_count: self.metadata().touched_window_count,
            value_stamp: self.metadata().value_stamp,
            runtime_version: Default::default(),
            retraction_count: 0,
        };
        let (file, filters) = writer.into_reader(stats).unwrap_storage();
        Self::from_parts(self.factories.clone(), Arc::new(file), filters)
    }
}

impl<K, V, R> Neg for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTraitTyped + ?Sized,
    R::Type: DBWeight + NegByRef + Erase<R>,
{
    type Output = Self;

    #[inline]
    fn neg(self) -> Self {
        self.neg_by_ref()
    }
}

impl<K, V, R> AddAssignByRef for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    #[inline]
    fn add_assign_by_ref(&mut self, rhs: &Self) {
        if !rhs.is_empty() {
            *self = merge_batches_by_reference(&self.factories, [self as &Self, rhs], &None, &None);
        }
    }
}

impl<K, V, R> AddByRef for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    #[inline]
    fn add_by_ref(&self, rhs: &Self) -> Self {
        merge_batches_by_reference(&self.factories, [self, rhs], &None, &None)
    }
}

impl<K, V, R> BatchReader for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn is_empty(&self) -> bool {
        // `len_upper_bound` is exact for this batch type: the file holds only the
        // (key, value) pairs that its cursor yields.
        self.len_upper_bound() == 0
    }
    type Factories = FileIndexedWSetFactories<K, V, R>;
    type Key = K;
    type Val = V;
    type Time = ();
    type R = R;
    type Cursor<'s>
        = FileIndexedWSetCursor<'s, K, V, R>
    where
        V: 's;

    fn factories(&self) -> Self::Factories {
        self.factories.clone()
    }

    fn push_cursor(
        &self,
    ) -> Box<dyn PushCursor<Self::Key, Self::Val, Self::Time, Self::R> + Send + '_> {
        Box::new(FileIndexedWSetPushCursor::new(self))
    }

    #[inline]
    fn cursor(&self) -> Self::Cursor<'_> {
        FileIndexedWSetCursor::new(self)
    }

    fn cursor_with_hint(&self, hint: AccessHint) -> Self::Cursor<'_> {
        FileIndexedWSetCursor::with_hint(self, hint)
    }

    #[inline]
    fn key_count_upper_bound(&self) -> usize {
        self.file.n_rows(0) as usize
    }

    #[inline]
    fn len_upper_bound(&self) -> usize {
        self.file.n_rows(1) as usize
    }

    fn approximate_byte_size(&self) -> usize {
        self.file.byte_size().unwrap_storage() as usize
    }

    fn membership_filter_stats(&self) -> FilterStats {
        self.filters.stats().membership_filter
    }

    fn membership_filter_kind(&self) -> FilterKind {
        self.filters.membership_filter_kind()
    }

    fn range_filter_stats(&self) -> FilterStats {
        self.filters.stats().range_filter
    }

    #[inline]
    fn location(&self) -> BatchLocation {
        BatchLocation::Storage
    }

    fn cache_stats(&self) -> CacheStats {
        self.file.cache_stats()
    }

    fn sample_keys<RG>(&self, rng: &mut RG, sample_size: usize, output: &mut DynVec<Self::Key>)
    where
        RG: Rng,
    {
        let size = self.key_count_upper_bound();
        let mut cursor = self.cursor();
        if sample_size >= size {
            output.reserve(size);

            while cursor.key_valid() {
                output.push_ref(cursor.key());
                cursor.step_key();
            }
        } else {
            output.reserve(sample_size);

            let mut indexes = sample(rng, size, sample_size).into_vec();
            indexes.sort_unstable();
            for index in indexes.into_iter() {
                cursor.move_key(|key_cursor| unsafe { key_cursor.move_to_row(index as u64) });
                output.push_ref(cursor.key());
            }
        }
    }

    async fn fetch<B>(
        &self,
        keys: &B,
    ) -> Option<Box<dyn CursorFactory<Self::Key, Self::Val, Self::Time, Self::R>>>
    where
        B: BatchReader<Key = Self::Key>,
    {
        let mut keys_vec;
        let keys = if let Some(keys) = keys.keys() {
            keys
        } else {
            keys_vec = self.factories.factories0.keys_factory.default_box();
            keys_vec.reserve(keys.len_upper_bound());
            let mut cursor = keys.cursor();
            while cursor.key_valid() {
                keys_vec.push_ref(cursor.key());
                cursor.step_key();
            }
            &*keys_vec
        };

        let filtered_keys = self.filters.filtered_keys(keys);
        let results = self
            .file
            .fetch_indexed_zset(filtered_keys)
            .unwrap_storage()
            .async_results(self.factories.vec_indexed_wset_factory.clone())
            .await
            .unwrap_storage();

        Some(Box::new(CursorFactoryWrapper(results)))
    }
}

impl<K, V, R> Batch for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    type Timed<T: crate::Timestamp> = FileValBatch<K, V, T, R>;
    type Batcher = MergeBatcher<Self>;
    type Builder = FileIndexedWSetBuilder<K, V, R>;

    fn runtime_version(&self) -> RuntimeVersion {
        self.file.metadata().runtime_version.clone()
    }

    fn file_reader(&self) -> Option<Arc<dyn FileReader>> {
        self.file.mark_for_checkpoint();
        Some(self.file.file_handle().clone())
    }

    fn from_path(factories: &Self::Factories, path: &StoragePath) -> Result<Self, ReaderError> {
        let any_factory0 = factories.factories0.any_factories();
        let any_factory1 = factories.factories1.any_factories();
        let (file, membership_filter) = Reader::open_with_filter(
            &[&any_factory0, &any_factory1],
            Runtime::buffer_cache,
            &*Runtime::storage_backend().unwrap_storage(),
            path,
        )?;

        // The file's layout must match what these factories expect.
        let found = file.metadata().value_stamp;
        if found != factories.value_stamp {
            return Err(CorruptionError::ValueStampMismatch {
                expected: factories.value_stamp.is_stamped(),
                found: found.is_stamped(),
            }
            .into());
        }

        let file = Arc::new(file);
        let key_range = file.key_range()?.map(Into::into);
        let filters = BatchFilters::from_file(key_range, membership_filter);
        Ok(Self::from_parts(factories.clone(), file, filters))
    }

    fn key_bounds(&self) -> Option<(&Self::Key, &Self::Key)> {
        self.filters.key_bounds()
    }

    fn negative_weight_count(&self) -> Option<u64> {
        Some(self.metadata().negative_weight_count)
    }

    fn retraction_count(&self) -> u64 {
        self.negative_weight_count().unwrap_or(0)
    }

    fn touched_window_count(&self) -> TouchedWindowCount {
        self.metadata().touched_window_count
    }
}

type KeyBulkRows<'s, K, V, R> = BulkRows<
    's,
    K,
    DynUnit,
    (&'static V, &'static R, ()),
    (&'static K, &'static DynUnit, (&'static V, &'static R, ())),
>;

type ValBulkRows<'s, K, V, R> =
    BulkRows<'s, V, R, (), (&'static K, &'static DynUnit, (&'static V, &'static R, ()))>;

/// A [PushCursor] for [FileIndexedWSet].
#[derive(Debug)]
pub struct FileIndexedWSetPushCursor<'s, K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    key_bulk_rows: KeyBulkRows<'s, K, V, R>,
    key: Box<K>,
    row_group: Range<u64>,

    val_bulk_rows: ValBulkRows<'s, K, V, R>,
    val: Box<V>,
    diff: Box<R>,
}

impl<'s, K, V, R> FileIndexedWSetPushCursor<'s, K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn new(indexed_wset: &'s FileIndexedWSet<K, V, R>) -> Self {
        let key_bulk_rows = indexed_wset.file.bulk_rows().unwrap_storage();

        let val_bulk_rows = key_bulk_rows.next_column().unwrap_storage();
        let mut this = Self {
            key_bulk_rows,
            key: indexed_wset.factories.key_factory().default_box(),
            row_group: Range::default(),
            val_bulk_rows,
            val: indexed_wset.factories.val_factory().default_box(),
            diff: indexed_wset.factories.weight_factory().default_box(),
        };
        this.fetch_key();
        this
    }

    fn fetch_key(&mut self) {
        if unsafe { self.key_bulk_rows.key(&mut self.key) }.is_some() {
            self.row_group = self.key_bulk_rows.row_group().unwrap_storage().unwrap();
            if self.val_bulk_rows.step_to(self.row_group.start)
                && unsafe { self.val_bulk_rows.item((&mut self.val, &mut self.diff)) }.is_none()
            {
                debug_assert!(!self.val_bulk_rows.is_readable());
            }
        }
    }

    fn assert_val_valid(&self) {
        debug_assert!(self.key_bulk_rows.is_readable());
        debug_assert!(self.val_bulk_rows.is_readable());
        debug_assert!(self.row_group.contains(&self.val_bulk_rows.row()));
    }
}

impl<'s, K, V, R> PushCursor<K, V, (), R> for FileIndexedWSetPushCursor<'s, K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn key(&self) -> Result<Option<&K>, Pending> {
        if self.key_bulk_rows.is_readable() {
            Ok(Some(self.key.as_ref()))
        } else if self.key_bulk_rows.at_eof() {
            Ok(None)
        } else {
            Err(Pending)
        }
    }

    fn val(&self) -> Result<Option<&V>, Pending> {
        debug_assert!(self.key_bulk_rows.is_readable());
        if self.val_bulk_rows.row() < self.row_group.start {
            Err(Pending)
        } else if self.val_bulk_rows.row() >= self.row_group.end {
            Ok(None)
        } else if self.val_bulk_rows.is_readable() {
            Ok(Some(self.val.as_ref()))
        } else {
            Err(Pending)
        }
    }

    fn map_times(&mut self, logic: &mut dyn FnMut(&(), &R)) {
        self.assert_val_valid();
        logic(&(), self.diff.as_ref());
    }

    fn weight(&mut self) -> &R {
        self.assert_val_valid();
        self.diff.as_ref()
    }

    fn step_key(&mut self) {
        self.key_bulk_rows.step();
        self.fetch_key();
    }

    fn step_val(&mut self) {
        self.assert_val_valid();
        self.val_bulk_rows.step();
        if self.row_group.contains(&self.val_bulk_rows.row())
            && unsafe { self.val_bulk_rows.item((&mut self.val, &mut self.diff)) }.is_none()
        {
            debug_assert!(!self.val_bulk_rows.is_readable());
        }
    }

    fn run(&mut self) {
        self.key_bulk_rows.work().unwrap_storage();
        self.val_bulk_rows.work().unwrap_storage();
        self.fetch_key();
    }
}

type KeyCursor<'s, K, V, R> = FileCursor<
    's,
    K,
    DynUnit,
    (&'static V, &'static R, ()),
    (&'static K, &'static DynUnit, (&'static V, &'static R, ())),
>;

type ValCursor<'s, K, V, R> =
    FileCursor<'s, V, R, (), (&'static K, &'static DynUnit, (&'static V, &'static R, ()))>;

/// A cursor for navigating a single layer.
#[derive(Debug, SizeOf)]
pub struct FileIndexedWSetCursor<'s, K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    wset: &'s FileIndexedWSet<K, V, R>,

    #[size_of(skip)]
    filters: LazyCursorFilters<'s, K>,

    key_cursor: KeyCursor<'s, K, V, R>,

    /// The value cursor for the current key, positioned only once something
    /// asks for a value.
    ///
    /// Positioning it reads the block the first value row lives in, and a
    /// sweep that never looks at a value would otherwise read the whole value
    /// column for nothing: measured over 50,000 keys, stepping them alone cost
    /// exactly as much as stepping them and reading every value.
    val_cursor: OnceCell<ValCursor<'s, K, V, R>>,

    /// Where the value cursor was last really positioned, if ever.
    ///
    /// Handed to `first_with_hint`, which returns without reading when the row
    /// it wants is inside the block the hint already holds.  Keeping it is what
    /// leaves a scan at one read per value block rather than one descent per
    /// key.
    val_hint: Option<ValCursor<'s, K, V, R>>,

    diff: Box<R>,
}

impl<K, V, R> Clone for FileIndexedWSetCursor<'_, K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn clone(&self) -> Self {
        Self {
            wset: self.wset,
            filters: self.filters.clone(),
            key_cursor: self.key_cursor.clone(),
            val_cursor: self.val_cursor.clone(),
            val_hint: self.val_hint.clone(),
            diff: self.weight_factory().default_box(),
        }
    }
}

impl<'s, K, V, R> FileIndexedWSetCursor<'s, K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    pub fn new(wset: &'s FileIndexedWSet<K, V, R>) -> Self {
        Self::with_hint(wset, AccessHint::Unknown)
    }

    /// A cursor told how it will be moved; see [`AccessHint`].  The value
    /// cursors it opens later inherit the hint.
    ///
    /// # Arguments
    ///
    /// * `wset` - the batch to walk.
    /// * `hint` - how the cursor will be moved; see [`AccessHint`].
    pub fn with_hint(wset: &'s FileIndexedWSet<K, V, R>, hint: AccessHint) -> Self {
        Self {
            wset,
            filters: wset.filters.for_cursor_lazily(),
            key_cursor: unsafe { wset.file.rows().with_hint(hint).first().unwrap_storage() },
            val_cursor: OnceCell::new(),
            val_hint: None,
            diff: wset.factories.weight_factory().default_box(),
        }
    }

    /// The value cursor for the current key, positioning it if nothing has yet.
    ///
    /// # Returns
    ///
    /// The value cursor, positioned on the current key's first value.
    fn vals(&self) -> &ValCursor<'s, K, V, R> {
        self.val_cursor.get_or_init(|| {
            let vals = self.key_cursor.next_column().unwrap_storage();
            unsafe {
                match &self.val_hint {
                    Some(hint) => vals.first_with_hint(hint),
                    None => vals.first(),
                }
            }
            .unwrap_storage()
        })
    }

    /// The mutable value cursor for the current key, positioning it if nothing has yet.
    ///
    /// # Returns
    ///
    /// The value cursor, positioned on the current key's first value.
    fn vals_mut(&mut self) -> &mut ValCursor<'s, K, V, R> {
        self.vals();
        self.val_cursor
            .get_mut()
            .expect("the value cursor was just positioned")
    }

    /// Moves the key cursor with `op`, leaving the value cursor to be opened
    /// again for whatever key it lands on.
    ///
    /// The value cursor the old key had is parked as a hint, so opening the new
    /// one starts from the block it already holds rather than descending the
    /// column afresh.
    ///
    /// # Arguments
    ///
    /// * `op` - moves the key cursor, and may fail if it has to read a block.
    fn move_key<F>(&mut self, op: F)
    where
        F: Fn(&mut KeyCursor<'s, K, V, R>) -> Result<(), ReaderError>,
    {
        op(&mut self.key_cursor).unwrap_storage();

        // The new key's values are left unpositioned.  Whatever the old key
        // reached becomes the hint, since it is the nearest position known and
        // the next key's values usually share its block.
        if let Some(vals) = self.val_cursor.take() {
            self.val_hint = Some(vals);
        }
    }

    fn move_val<F>(&mut self, op: F)
    where
        F: Fn(&mut ValCursor<'s, K, V, R>) -> Result<(), ReaderError>,
    {
        op(self.vals_mut()).unwrap_storage();
    }
}

impl<K, V, R> Cursor<K, V, (), R> for FileIndexedWSetCursor<'_, K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn value_count_upper_bound(&self) -> usize {
        // The row group recorded beside the key says how many value rows it
        // owns.  It lives in the key column's own block, which the cursor has
        // already read, so `next_column` does no I/O and the value column is
        // not touched at all.
        self.key_cursor.next_column().unwrap_storage().len() as usize
    }

    fn weight_factory(&self) -> &'static dyn Factory<R> {
        self.wset.factories.weight_factory()
    }

    fn key(&self) -> &K {
        self.key_cursor.key().unwrap()
    }

    fn val(&self) -> &V {
        debug_assert!(self.val_valid());
        self.vals().key().unwrap()
    }

    fn map_times(&mut self, logic: &mut dyn FnMut(&(), &R)) {
        if self.val_valid() {
            self.vals();
            let vals = self.val_cursor.get().unwrap();
            unsafe { vals.aux(&mut self.diff) };
            logic(&(), self.diff.as_ref())
        }
    }

    fn map_times_through(&mut self, _upper: &(), logic: &mut dyn FnMut(&(), &R)) {
        self.map_times(logic)
    }

    fn map_values(&mut self, logic: &mut dyn FnMut(&V, &R)) {
        while self.val_valid() {
            self.vals();
            let vals = self.val_cursor.get().unwrap();
            unsafe { vals.aux(&mut self.diff) };
            logic(vals.key().unwrap(), self.diff.as_ref());
            self.step_val();
        }
    }

    fn weight(&mut self) -> &R {
        debug_assert!(self.val_valid());
        self.vals();
        let vals = self.val_cursor.get().unwrap();
        unsafe { vals.aux(&mut self.diff) };
        self.diff.as_ref()
    }

    fn weight_checked(&mut self) -> &R {
        self.weight()
    }

    fn key_valid(&self) -> bool {
        self.key_cursor.has_value()
    }

    fn val_valid(&self) -> bool {
        match self.val_cursor.get() {
            Some(vals) => vals.has_value(),
            // Nothing has positioned it, so it sits at the current key's first
            // value.  Every key in a layer file has at least one value, so
            // there is a value exactly when there is a key.
            None => self.key_valid(),
        }
    }

    fn step_key(&mut self) {
        self.move_key(|key_cursor| unsafe { key_cursor.move_next() });
    }

    fn step_key_reverse(&mut self) {
        self.move_key(|key_cursor| unsafe { key_cursor.move_prev() });
    }

    fn seek_key(&mut self, key: &K) {
        self.move_key(|key_cursor| unsafe { key_cursor.advance_to_value_or_larger(key) });
    }

    fn seek_key_exact(&mut self, key: &K, hash: Option<u64>) -> bool {
        if !self.filters.maybe_contains_key(key, hash) {
            return false;
        }
        self.seek_key(key);
        self.key_valid() && self.key().eq(key)
    }

    fn seek_key_with(&mut self, predicate: &dyn Fn(&K) -> bool) {
        self.move_key(|key_cursor| unsafe { key_cursor.seek_forward_until(predicate) });
    }

    fn seek_key_with_reverse(&mut self, predicate: &dyn Fn(&K) -> bool) {
        self.move_key(|key_cursor| unsafe { key_cursor.seek_backward_until(predicate) });
    }

    fn seek_key_reverse(&mut self, key: &K) {
        self.move_key(|key_cursor| unsafe { key_cursor.rewind_to_value_or_smaller(key) });
    }

    fn step_val(&mut self) {
        self.move_val(|val_cursor| unsafe { val_cursor.move_next() });
    }

    fn seek_val(&mut self, val: &V) {
        self.move_val(|val_cursor| unsafe { val_cursor.advance_to_value_or_larger(val) });
    }

    fn seek_val_with(&mut self, predicate: &dyn Fn(&V) -> bool) {
        self.move_val(|val_cursor| unsafe { val_cursor.seek_forward_until(predicate) });
    }

    fn rewind_keys(&mut self) {
        self.move_key(|key_cursor| unsafe { key_cursor.move_first() });
    }

    fn fast_forward_keys(&mut self) {
        self.move_key(|key_cursor| unsafe { key_cursor.move_last() });
    }

    fn rewind_vals(&mut self) {
        self.move_val(|val_cursor| unsafe { val_cursor.move_first() });
    }

    fn step_val_reverse(&mut self) {
        self.move_val(|val_cursor| unsafe { val_cursor.move_prev() });
    }

    fn seek_val_reverse(&mut self, val: &V) {
        self.move_val(|val_cursor| unsafe { val_cursor.rewind_to_value_or_smaller(val) });
    }

    fn seek_val_with_reverse(&mut self, predicate: &dyn Fn(&V) -> bool) {
        self.move_val(|val_cursor| unsafe { val_cursor.seek_backward_until(predicate) });
    }

    fn fast_forward_vals(&mut self) {
        self.move_val(|val_cursor| unsafe { val_cursor.move_last() });
    }

    fn position(&self) -> Option<Position> {
        Some(Position {
            total: self.key_cursor.len(),
            offset: self.key_cursor.absolute_position(),
        })
    }
}

/// A builder for batches from ordered update tuples.
#[derive(SizeOf)]
pub struct FileIndexedWSetBuilder<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    #[size_of(skip)]
    factories: FileIndexedWSetFactories<K, V, R>,
    #[size_of(skip)]
    writer: Writer2<K, DynUnit, V, R>,
    weight: Box<R>,
    num_tuples: usize,
    #[size_of(skip)]
    stats: BatchMetadata,
    #[size_of(skip)]
    touched_window_counter: Option<TouchedWindowCounter>,
}

impl<K, V, R> FileIndexedWSetBuilder<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    fn update_stats(&mut self, weight: &R) {
        if TypeId::of::<R>() == TypeId::of::<DynZWeight>()
            && unsafe { *weight.downcast::<ZWeight>() } < 0
        {
            self.stats.negative_weight_count += 1;
        }
    }
}

impl<K, V, R> Builder<FileIndexedWSet<K, V, R>> for FileIndexedWSetBuilder<K, V, R>
where
    Self: SizeOf,
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    #[inline]
    fn with_capacity_in_location(
        factories: &FileIndexedWSetFactories<K, V, R>,
        key_capacity: usize,
        _value_capacity: usize,
        _location: Option<BatchLocation>,
    ) -> Self {
        Self {
            factories: factories.clone(),
            writer: Writer2::new(
                &factories.factories0,
                &factories.factories1,
                Runtime::buffer_cache,
                &*Runtime::storage_backend().unwrap_storage(),
                Runtime::file_writer_parameters(),
                FilterPlan::<K>::decide_filter(None, key_capacity),
            )
            .unwrap_storage(),
            weight: factories.weight_factory().default_box(),
            num_tuples: 0,
            stats: BatchMetadata {
                value_stamp: factories.value_stamp,
                ..BatchMetadata::default()
            },
            touched_window_counter: collect_roaring_metadata().then(TouchedWindowCounter::default),
        }
    }

    fn for_merge<'a, B, I>(
        factories: &FileIndexedWSetFactories<K, V, R>,
        batches: I,
        _location: Option<BatchLocation>,
        layout: BatchLayout,
    ) -> Self
    where
        B: Batch<Key = K, Val = V, Time = (), R = R>,
        I: IntoIterator<Item = &'a B> + Clone,
    {
        let key_capacity = batches
            .clone()
            .into_iter()
            .map(|b| b.key_count_upper_bound())
            .sum();
        let key_filter = if collect_roaring_metadata() {
            let filter_plan = FilterPlan::from_batches(batches);
            filter_plan.map_or_else(
                || FilterPlan::<K>::decide_filter(None, key_capacity),
                |filter_plan| FilterPlan::decide_filter(Some(&filter_plan), key_capacity),
            )
        } else {
            FilterPlan::<K>::decide_filter(None, key_capacity)
        };
        Self {
            factories: factories.clone(),
            writer: Writer2::new(
                &factories.factories0,
                &factories.factories1,
                Runtime::buffer_cache,
                &*Runtime::storage_backend().unwrap_storage(),
                Runtime::file_writer_parameters_for(layout),
                key_filter,
            )
            .unwrap_storage(),
            weight: factories.weight_factory().default_box(),
            num_tuples: 0,
            stats: BatchMetadata {
                value_stamp: factories.value_stamp,
                ..BatchMetadata::default()
            },
            touched_window_counter: collect_roaring_metadata().then(TouchedWindowCounter::default),
        }
    }

    fn done(mut self) -> FileIndexedWSet<K, V, R> {
        self.stats.touched_window_count = self
            .touched_window_counter
            .map(TouchedWindowCounter::finish)
            .unwrap_or_default();
        let (file, filters) = self.writer.into_reader(self.stats).unwrap_storage();
        let file = Arc::new(file);
        FileIndexedWSet::from_parts(self.factories, file, filters)
    }

    fn push_key(&mut self, key: &K) {
        if let Some(counter) = self.touched_window_counter.as_mut()
            && !counter.push_key(key)
        {
            self.touched_window_counter = None;
        }
        self.writer.write0((key, &())).unwrap_storage();
    }

    fn push_val(&mut self, val: &V) {
        self.writer.write1((val, &*self.weight)).unwrap_storage();
        self.num_tuples += 1;
    }

    fn push_time_diff(&mut self, _time: &(), weight: &R) {
        debug_assert!(!weight.is_zero());
        self.update_stats(weight);
        weight.clone_to(&mut self.weight);
    }

    fn push_val_diff(&mut self, val: &V, weight: &R) {
        debug_assert!(!weight.is_zero());
        self.update_stats(weight);
        self.writer.write1((val, weight)).unwrap_storage();
        self.num_tuples += 1;
    }

    fn num_keys(&self) -> usize {
        self.writer.n_rows() as usize
    }

    fn num_tuples(&self) -> usize {
        self.num_tuples
    }
}

impl<K, V, R> Archive for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    type Archived = ();
    type Resolver = ();

    unsafe fn resolve(&self, _pos: usize, _resolver: Self::Resolver, _out: *mut Self::Archived) {
        unimplemented!();
    }
}

impl<K, V, R, S> Serialize<S> for FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    S: Serializer + ?Sized,
{
    fn serialize(&self, _serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        unimplemented!();
    }
}

impl<K, V, R, D> Deserialize<FileIndexedWSet<K, V, R>, D> for Archived<FileIndexedWSet<K, V, R>>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
    D: Fallible,
{
    fn deserialize(&self, _deserializer: &mut D) -> Result<FileIndexedWSet<K, V, R>, D::Error> {
        unimplemented!();
    }
}

#[cfg(test)]
impl<K, V, R> FileIndexedWSet<K, V, R>
where
    K: DataTrait + ?Sized,
    V: DataTrait + ?Sized,
    R: WeightTrait + ?Sized,
{
    /// Where the file lives.
    ///
    /// # Returns
    ///
    /// The batch file's path on storage.
    pub(crate) fn path(&self) -> &feldera_storage::StoragePath {
        self.file.path()
    }
}
