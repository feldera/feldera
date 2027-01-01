use std::{
    io::Cursor,
    marker::PhantomData,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use crate::{
    DBWeight, Runtime,
    circuit::{CircuitConfig, CircuitStorageConfig},
    dynamic::{DataTrait, DowncastTrait, DynWeight, Factory, LeanVec, Vector, WithFactory},
    storage::{
        backend::{BlockLocation, StorageBackend},
        buffer_cache::BufferCache,
        file::{
            RuntimeVersion, TouchedWindowCount,
            format::{
                BLOOM_FILTER_BLOCK_MAGIC, BatchMetadata, BlockHeader, Compression,
                FILE_TRAILER_BLOCK_MAGIC, FILE_TRAILER_SIZE, FileTrailer, FileTrailerColumn,
                INCOMPATIBLE_FEATURE_MODULAR_FILTERS, INCOMPATIBLE_FEATURE_ROARING_FILTERS,
                MAX_RUNTIME_VERSION_LEN, MODULAR_BLOOM_FILTER_BLOCK_MAGIC, NodeType,
                ROARING_BITMAP_FILTER_BLOCK_MAGIC,
            },
            reader::{
                BulkRows, CorruptionError, Error as ReaderError, FilteredKeys, Reader,
                read_bloom_filter_module, read_metadata,
            },
        },
    },
    trace::{
        BatchReaderFactories, Builder, VecIndexedWSetFactories, VecWSetFactories,
        filter::BatchFilters,
        ord::vec::{indexed_wset_batch::VecIndexedWSetBuilder, wset_batch::VecWSetBuilder},
    },
    utils::{Tup1, test::init_test_logger},
};

use super::{
    BatchKeyFilter, Factories, FilterPlan,
    reader::{ColumnSpec, RowGroup},
    writer::{Parameters, Writer1, Writer2},
};

use crate::storage::file::FilterKind;
use crate::storage::file::format::{INCOMPATIBLE_FEATURE_HIDDEN_VALUE_COLUMN, ValueStampFlag};
use crate::storage::{backend::StorageError, buffer_cache::FBuf};
use crate::{
    DBData,
    dynamic::{DynData, Erase},
};
use binrw::{BinRead, BinWrite};
use crc32c::crc32c;
use feldera_storage::file::FileId;
use feldera_storage::{FileCommitter, FileReader, FileRw, StoragePath};
use feldera_types::config::{StorageConfig, StorageOptions};
use rand::{Rng, seq::SliceRandom, thread_rng};
use tempfile::tempdir;

feldera_macros::declare_tuple! {
    Tup65<
        T0, T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17, T18,
        T19, T20, T21, T22, T23, T24, T25, T26, T27, T28, T29, T30, T31, T32, T33, T34, T35,
        T36, T37, T38, T39, T40, T41, T42, T43, T44, T45, T46, T47, T48, T49, T50, T51, T52,
        T53, T54, T55, T56, T57, T58, T59, T60, T61, T62, T63, T64
    >
}

type OptString = Option<String>;
type Tup65OptString = Tup65<
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
    OptString,
>;

// Map bits to fields in MSB->LSB order so row indices remain lexicographically sorted.
fn bit_set(bits: u128, idx: usize) -> bool {
    debug_assert!(idx < 65);
    ((bits >> (64 - idx)) & 1) != 0
}

fn opt_str(bit: bool) -> Option<String> {
    if bit { Some("abc".to_string()) } else { None }
}

fn tup65_from_bits(bits: u128) -> Tup65OptString {
    Tup65(
        opt_str(bit_set(bits, 0)),
        opt_str(bit_set(bits, 1)),
        opt_str(bit_set(bits, 2)),
        opt_str(bit_set(bits, 3)),
        opt_str(bit_set(bits, 4)),
        opt_str(bit_set(bits, 5)),
        opt_str(bit_set(bits, 6)),
        opt_str(bit_set(bits, 7)),
        opt_str(bit_set(bits, 8)),
        opt_str(bit_set(bits, 9)),
        opt_str(bit_set(bits, 10)),
        opt_str(bit_set(bits, 11)),
        opt_str(bit_set(bits, 12)),
        opt_str(bit_set(bits, 13)),
        opt_str(bit_set(bits, 14)),
        opt_str(bit_set(bits, 15)),
        opt_str(bit_set(bits, 16)),
        opt_str(bit_set(bits, 17)),
        opt_str(bit_set(bits, 18)),
        opt_str(bit_set(bits, 19)),
        opt_str(bit_set(bits, 20)),
        opt_str(bit_set(bits, 21)),
        opt_str(bit_set(bits, 22)),
        opt_str(bit_set(bits, 23)),
        opt_str(bit_set(bits, 24)),
        opt_str(bit_set(bits, 25)),
        opt_str(bit_set(bits, 26)),
        opt_str(bit_set(bits, 27)),
        opt_str(bit_set(bits, 28)),
        opt_str(bit_set(bits, 29)),
        opt_str(bit_set(bits, 30)),
        opt_str(bit_set(bits, 31)),
        opt_str(bit_set(bits, 32)),
        opt_str(bit_set(bits, 33)),
        opt_str(bit_set(bits, 34)),
        opt_str(bit_set(bits, 35)),
        opt_str(bit_set(bits, 36)),
        opt_str(bit_set(bits, 37)),
        opt_str(bit_set(bits, 38)),
        opt_str(bit_set(bits, 39)),
        opt_str(bit_set(bits, 40)),
        opt_str(bit_set(bits, 41)),
        opt_str(bit_set(bits, 42)),
        opt_str(bit_set(bits, 43)),
        opt_str(bit_set(bits, 44)),
        opt_str(bit_set(bits, 45)),
        opt_str(bit_set(bits, 46)),
        opt_str(bit_set(bits, 47)),
        opt_str(bit_set(bits, 48)),
        opt_str(bit_set(bits, 49)),
        opt_str(bit_set(bits, 50)),
        opt_str(bit_set(bits, 51)),
        opt_str(bit_set(bits, 52)),
        opt_str(bit_set(bits, 53)),
        opt_str(bit_set(bits, 54)),
        opt_str(bit_set(bits, 55)),
        opt_str(bit_set(bits, 56)),
        opt_str(bit_set(bits, 57)),
        opt_str(bit_set(bits, 58)),
        opt_str(bit_set(bits, 59)),
        opt_str(bit_set(bits, 60)),
        opt_str(bit_set(bits, 61)),
        opt_str(bit_set(bits, 62)),
        opt_str(bit_set(bits, 63)),
        opt_str(bit_set(bits, 64)),
    )
}

fn test_buffer_cache() -> Option<Arc<BufferCache>> {
    thread_local! {
        static BUFFER_CACHE: Arc<BufferCache> = Arc::new(BufferCache::new(1024 * 1024));
    }
    Some(BUFFER_CACHE.with(|cache| cache.clone()))
}

fn with_roaring_enabled<F>(f: F)
where
    F: FnOnce() + Clone + Send + 'static,
{
    let mut config = CircuitConfig::default();
    config.dev_tweaks.enable_roaring = Some(true);
    let (handle, ()) = Runtime::init_circuit(config, move |_| {
        f();
        Ok(())
    })
    .unwrap();
    handle.kill().unwrap();
}

/// Runs `f` inside a circuit configured with `rate`, which is what both the
/// writer and the filter loader consult.
///
/// The rate goes through the storage options rather than the deprecated dev
/// tweak, so the tests drive the same path production does. The circuit's own
/// storage is unused: `f` reaches its batch files through its own backend.
fn with_false_positive_rate<F>(rate: f64, f: F)
where
    F: FnOnce() + Clone + Send + 'static,
{
    let tempdir = tempdir().unwrap();
    let config = CircuitConfig::default().with_storage(Some(
        CircuitStorageConfig::for_config(
            StorageConfig {
                path: tempdir.path().to_string_lossy().into_owned(),
                cache: Default::default(),
            },
            StorageOptions {
                bloom_false_positive_rate: Some(rate),
                ..StorageOptions::default()
            },
        )
        .unwrap(),
    ));
    let (handle, ()) = Runtime::init_circuit(config, move |_| {
        f();
        Ok(())
    })
    .unwrap();
    handle.kill().unwrap();
}

fn for_each_compression_type<F>(parameters: Parameters, f: F)
where
    F: Fn(Parameters),
{
    for compression in [
        None,
        Some(Compression::Snappy),
        Some(Compression::Lz4),
        Some(Compression::Zstd),
    ] {
        print!("\n# testing with compression={compression:?}\n\n");
        f(parameters.clone().with_compression(compression));
    }
}

trait TwoColumns {
    type K0: DBData;
    type A0: DBData;
    type K1: DBData;
    type A1: DBWeight;

    fn n0() -> usize;
    fn key0(row0: usize) -> Self::K0;
    fn near0(row0: usize) -> (Self::K0, Self::K0);
    fn aux0(row0: usize) -> Self::A0;

    fn n1(row0: usize) -> usize;
    fn key1(row0: usize, row1: usize) -> Self::K1;
    fn near1(row0: usize, row1: usize) -> (Self::K1, Self::K1);
    fn aux1(row0: usize, row1: usize) -> Self::A1;
}

struct Column0<T> {
    row: usize,
    _phantom: PhantomData<T>,
}

impl<T> Column0<T> {
    pub fn new() -> Self {
        Self {
            row: 0,
            _phantom: PhantomData,
        }
    }
}

impl<T> Iterator for Column0<T>
where
    T: TwoColumns,
{
    type Item = (T::K0, T::A0);

    fn next(&mut self) -> Option<Self::Item> {
        if self.row >= T::n0() {
            None
        } else {
            let retval = Some((T::key0(self.row), T::aux0(self.row)));
            self.row += 1;
            retval
        }
    }
}

struct Column1<T> {
    row0: usize,
    row1: usize,
    _phantom: PhantomData<T>,
}

impl<T> Column1<T>
where
    T: TwoColumns,
{
    fn new() -> Self {
        Self {
            row0: 0,
            row1: 0,
            _phantom: PhantomData,
        }
    }
}

impl<T> Iterator for Column1<T>
where
    T: TwoColumns,
{
    type Item = (T::K1, T::A1);

    fn next(&mut self) -> Option<Self::Item> {
        if self.row0 >= T::n0() {
            None
        } else {
            let retval = Some((T::key1(self.row0, self.row1), T::aux1(self.row0, self.row1)));
            self.row1 += 1;
            if self.row1 >= T::n1(self.row0) {
                self.row0 += 1;
                self.row1 = 0;
            }
            retval
        }
    }
}

fn test_find<K, A, N, T>(
    row_group: &RowGroup<DynData, DynData, N, T>,
    before: &K,
    key: &K,
    after: &K,
    mut aux: A,
) where
    K: DBData,
    A: DBData,
    T: ColumnSpec,
{
    let mut tmp_key = K::default();
    let mut tmp_aux = A::default();
    let (tmp_key, tmp_aux): (&mut DynData, &mut DynData) =
        (tmp_key.erase_mut(), tmp_aux.erase_mut());

    let mut key = key.clone();
    //let (key, aux): (&mut DynData, &mut DynData) = (key.erase_mut(),
    // aux.erase_mut());

    let mut cursor = unsafe { row_group.first().unwrap() };
    unsafe { cursor.advance_to_value_or_larger(key.erase()) }.unwrap();
    assert_eq!(
        unsafe { cursor.item((tmp_key, tmp_aux)) },
        Some((key.erase_mut(), aux.erase_mut()))
    );
    assert_eq!(cursor.key(), Some(key.erase()));

    let mut cursor = unsafe { row_group.first().unwrap() };
    unsafe { cursor.advance_to_value_or_larger(before.erase()) }.unwrap();
    assert_eq!(
        unsafe { cursor.item((tmp_key, tmp_aux)) },
        Some((key.erase_mut(), aux.erase_mut()))
    );
    assert_eq!(cursor.key(), Some(key.erase()));

    let mut cursor = unsafe { row_group.first().unwrap() };
    unsafe { cursor.seek_forward_until(|k| k >= key.erase()) }.unwrap();
    assert_eq!(
        unsafe { cursor.item((tmp_key, tmp_aux)) },
        Some((key.erase_mut(), aux.erase_mut()))
    );
    assert_eq!(cursor.key(), Some(key.erase()));

    let mut cursor = unsafe { row_group.first().unwrap() };
    unsafe { cursor.seek_forward_until(|k| k >= before.erase()) }.unwrap();
    assert_eq!(
        unsafe { cursor.item((tmp_key, tmp_aux)) },
        Some((key.erase_mut(), aux.erase_mut()))
    );
    assert_eq!(cursor.key(), Some(key.erase()));

    let mut cursor = unsafe { row_group.last().unwrap() };
    unsafe { cursor.rewind_to_value_or_smaller(key.erase()) }.unwrap();
    assert_eq!(
        unsafe { cursor.item((tmp_key, tmp_aux)) },
        Some((key.erase_mut(), aux.erase_mut()))
    );
    assert_eq!(cursor.key(), Some(key.erase()));

    let mut cursor = unsafe { row_group.last().unwrap() };
    unsafe { cursor.rewind_to_value_or_smaller(after.erase()) }.unwrap();
    assert_eq!(
        unsafe { cursor.item((tmp_key, tmp_aux)) },
        Some((key.erase_mut(), aux.erase_mut()))
    );
    assert_eq!(cursor.key(), Some(key.erase()));

    let mut cursor = unsafe { row_group.last().unwrap() };
    unsafe { cursor.seek_backward_until(|k| k <= key.erase()) }.unwrap();
    assert_eq!(
        unsafe { cursor.item((tmp_key, tmp_aux)) },
        Some((key.erase_mut(), aux.erase_mut()))
    );
    assert_eq!(cursor.key(), Some(key.erase()));

    let mut cursor = unsafe { row_group.last().unwrap() };
    unsafe { cursor.seek_backward_until(|k| k <= after.erase()) }.unwrap();
    assert_eq!(
        unsafe { cursor.item((tmp_key, tmp_aux)) },
        Some((key.erase_mut(), aux.erase_mut()))
    );
    assert_eq!(cursor.key(), Some(key.erase()));
}

/// Seeks one cursor again and again, rather than starting each seek from a
/// fresh cursor as [`test_find`] does.
///
/// A cursor that has already moved resumes its search from the path it holds:
/// it compares the row it is on, then the last row of its data block, and
/// only then climbs out through its index blocks and descends again.  A seek
/// from row 0 reaches those comparisons in one order and with one path; a
/// sequence of seeks walks a cursor whose path is partly consumed, which is
/// how a merge uses one.  The targets below are spaced so that consecutive
/// seeks land in the same data block, in the next one, and several blocks
/// further on.
///
/// A target the cursor has already passed must leave it where it is.  That is
/// the promise every one of these four makes, and the comparison against the
/// current row is what keeps it.
fn test_repeated_seeks<K, A, N, T>(
    rows: &RowGroup<DynData, DynData, N, T>,
    offset: u64,
    n: usize,
    expected: impl Fn(usize) -> (K, K, K, A),
) where
    K: DBData,
    A: DBData,
    T: ColumnSpec,
{
    if n == 0 {
        return;
    }
    let mut tmp_key = K::default();
    let mut tmp_aux = A::default();
    let (tmp_key, tmp_aux): (&mut DynData, &mut DynData) =
        (tmp_key.erase_mut(), tmp_aux.erase_mut());

    let targets: Vec<usize> = [
        0, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233, 377, 610, 987,
    ]
    .into_iter()
    .filter(|&row| row < n)
    .chain([n - 1])
    .collect();

    // Forward, by key and by predicate, each on a cursor of its own.
    for by_predicate in [false, true] {
        let mut cursor = unsafe { rows.first().unwrap() };
        let mut landed = 0;
        for &row in &targets {
            let (_before, mut key, _after, mut aux) = expected(row);
            if by_predicate {
                let target = key.clone();
                unsafe { cursor.seek_forward_until(|k| k >= target.erase()) }.unwrap();
            } else {
                unsafe { cursor.advance_to_value_or_larger(key.erase()) }.unwrap();
            }
            assert_eq!(cursor.absolute_position(), offset + row as u64);
            assert_eq!(
                unsafe { cursor.item((tmp_key, tmp_aux)) },
                Some((key.erase_mut(), aux.erase_mut()))
            );
            assert_eq!(cursor.key(), Some(key.erase()));

            // Seeking back to where it came from leaves it here.
            let (_before, mut behind, _after, _aux) = expected(landed);
            if by_predicate {
                let target = behind.clone();
                unsafe { cursor.seek_forward_until(|k| k >= target.erase()) }.unwrap();
            } else {
                unsafe { cursor.advance_to_value_or_larger(behind.erase_mut()) }.unwrap();
            }
            assert_eq!(cursor.absolute_position(), offset + row as u64);
            assert_eq!(cursor.key(), Some(key.erase()));
            landed = row;
        }
    }

    // Backward, the same way.
    for by_predicate in [false, true] {
        let mut cursor = unsafe { rows.last().unwrap() };
        let mut landed = n - 1;
        for &row in targets.iter().rev() {
            let (_before, mut key, _after, mut aux) = expected(row);
            if by_predicate {
                let target = key.clone();
                unsafe { cursor.seek_backward_until(|k| k <= target.erase()) }.unwrap();
            } else {
                unsafe { cursor.rewind_to_value_or_smaller(key.erase()) }.unwrap();
            }
            assert_eq!(cursor.absolute_position(), offset + row as u64);
            assert_eq!(
                unsafe { cursor.item((tmp_key, tmp_aux)) },
                Some((key.erase_mut(), aux.erase_mut()))
            );
            assert_eq!(cursor.key(), Some(key.erase()));

            // And a target ahead of it leaves it here.
            let (_before, mut ahead, _after, _aux) = expected(landed);
            if by_predicate {
                let target = ahead.clone();
                unsafe { cursor.seek_backward_until(|k| k <= target.erase()) }.unwrap();
            } else {
                unsafe { cursor.rewind_to_value_or_smaller(ahead.erase_mut()) }.unwrap();
            }
            assert_eq!(cursor.absolute_position(), offset + row as u64);
            assert_eq!(cursor.key(), Some(key.erase()));
            landed = row;
        }
    }
}

fn test_out_of_range<K, A, N, T>(
    row_group: &RowGroup<DynData, DynData, N, T>,
    before: &K,
    after: &K,
) where
    K: DBData,
    A: DBData,
    T: ColumnSpec,
{
    let mut tmp_key = K::default();
    let mut tmp_aux = A::default();
    let (tmp_key, tmp_aux): (&mut DynData, &mut DynData) =
        (tmp_key.erase_mut(), tmp_aux.erase_mut());

    let mut cursor = unsafe { row_group.first().unwrap() };
    unsafe { cursor.advance_to_value_or_larger(after.erase()) }.unwrap();
    assert_eq!(unsafe { cursor.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(cursor.key(), None);

    unsafe { cursor.move_first() }.unwrap();
    unsafe { cursor.seek_forward_until(|k| k >= after.erase()) }.unwrap();
    assert_eq!(unsafe { cursor.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(cursor.key(), None);

    let mut cursor = unsafe { row_group.last().unwrap() };
    unsafe { cursor.rewind_to_value_or_smaller(before.erase()) }.unwrap();
    assert_eq!(unsafe { cursor.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(cursor.key(), None);

    unsafe { cursor.move_last() }.unwrap();
    unsafe { cursor.seek_backward_until(|k| k <= before.erase()) }.unwrap();
    assert_eq!(unsafe { cursor.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(cursor.key(), None);
}

#[allow(clippy::len_zero)]
fn test_cursor_helper<K, A, N, T>(
    rows: &RowGroup<DynData, DynData, N, T>,
    offset: u64,
    n: usize,
    expected: impl Fn(usize) -> (K, K, K, A),
) where
    K: DBData,
    A: DBData,
    T: ColumnSpec,
{
    let mut tmp_key = K::default();
    let mut tmp_aux = A::default();
    let (tmp_key, tmp_aux): (&mut DynData, &mut DynData) =
        (tmp_key.erase_mut(), tmp_aux.erase_mut());

    assert_eq!(rows.len(), n as u64);

    assert_eq!(rows.len() == 0, rows.is_empty());
    assert_eq!(unsafe { rows.before() }.len(), n as u64);
    assert_eq!(
        unsafe { rows.after() }.len() == 0,
        unsafe { rows.after() }.is_empty()
    );

    if n > 0 {
        let first = unsafe { rows.first().unwrap() };
        let (_before, mut key, _after, mut aux) = expected(0);
        assert_eq!(
            unsafe { first.item((tmp_key, tmp_aux)) },
            Some((key.erase_mut(), aux.erase_mut()))
        );
        assert_eq!(first.key(), Some(key.erase()));

        let last = unsafe { rows.last().unwrap() };
        let (_before, mut key, _after, mut aux) = expected(n - 1);
        assert_eq!(
            unsafe { last.item((tmp_key, tmp_aux)) },
            Some((key.erase_mut(), aux.erase_mut()))
        );
        assert_eq!(last.key(), Some(key.erase()));
    }

    let mut forward = unsafe { rows.before() };
    assert_eq!(unsafe { forward.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(forward.key(), None);
    unsafe { forward.move_prev() }.unwrap();
    assert_eq!(unsafe { forward.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(forward.key(), None);
    unsafe { forward.move_next() }.unwrap();
    for row in 0..n {
        let (_before, mut key, _after, mut aux) = expected(row);
        assert_eq!(
            unsafe { forward.item((tmp_key, tmp_aux)) },
            Some((key.erase_mut(), aux.erase_mut()))
        );
        assert_eq!(forward.key(), Some(key.erase()));
        unsafe { forward.move_next() }.unwrap();
    }
    assert_eq!(unsafe { forward.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(forward.key(), None);
    unsafe { forward.move_next() }.unwrap();
    assert_eq!(unsafe { forward.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(forward.key(), None);

    let mut backward = unsafe { rows.after() };
    assert_eq!(unsafe { backward.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(backward.key(), None);
    unsafe { backward.move_next() }.unwrap();
    assert_eq!(unsafe { backward.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(backward.key(), None);
    unsafe { backward.move_prev() }.unwrap();
    for row in (0..n).rev() {
        let (_before, mut key, _after, mut aux) = expected(row);
        assert_eq!(
            unsafe { backward.item((tmp_key, tmp_aux)) },
            Some((key.erase_mut(), aux.erase_mut()))
        );
        assert_eq!(backward.key(), Some(key.erase()));
        unsafe { backward.move_prev() }.unwrap();
    }
    assert_eq!(unsafe { backward.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(backward.key(), None);
    unsafe { backward.move_prev() }.unwrap();
    assert_eq!(unsafe { backward.item((tmp_key, tmp_aux)) }, None);
    assert_eq!(backward.key(), None);

    for row in 0..n {
        let (before, key, after, aux) = expected(row);
        test_find(rows, &before, &key, &after, aux.clone());
    }

    test_repeated_seeks(rows, offset, n, &expected);

    let mut random = unsafe { rows.before() };
    let mut order: Vec<_> = (0..n + 10).collect();
    order.shuffle(&mut thread_rng());
    for row in order {
        unsafe { random.move_to_row(row as u64) }.unwrap();
        assert_eq!(random.absolute_position(), offset + row.min(n) as u64);
        assert_eq!(random.remaining_rows(), (n - row.min(n)) as u64);
        if row < n {
            let (_before, mut key, _after, mut aux) = expected(row);
            assert_eq!(
                unsafe { random.item((tmp_key, tmp_aux)) },
                Some((key.erase_mut(), aux.erase_mut()))
            );
            assert_eq!(random.key(), Some(key.erase()));
        } else {
            assert_eq!(unsafe { random.item((tmp_key, tmp_aux)) }, None);
            assert_eq!(random.key(), None);
        }
    }

    if n > 0 {
        let (before, _, _, _) = expected(0);
        let (_, _, after, _) = expected(n - 1);
        test_out_of_range::<K, A, N, T>(rows, &before, &after);
    }
}

fn test_cursor<K, A, N, T>(
    rows: &RowGroup<DynData, DynData, N, T>,
    n: usize,
    expected: impl Fn(usize) -> (K, K, K, A),
) where
    K: DBData,
    A: DBData,
    T: ColumnSpec,
{
    let offset = unsafe { rows.before().absolute_position() };
    test_cursor_helper(rows, offset, n, &expected);

    let start = thread_rng().gen_range(0..n);
    let end = thread_rng().gen_range(start..=n);
    let subset = rows.subset(start as u64..end as u64);
    test_cursor_helper(&subset, offset + start as u64, end - start, |index| {
        expected(index + start)
    })
}

fn test_bulk_rows<K, A, N, T>(
    mut bulk: BulkRows<DynData, DynData, N, T>,
    mut expected: impl Iterator<Item = (K, A)>,
) where
    K: DBData,
    A: DBData,
    T: ColumnSpec,
{
    let mut tmp_key = K::default();
    let mut tmp_aux = A::default();
    let (tmp_key, tmp_aux): (&mut DynData, &mut DynData) =
        (tmp_key.erase_mut(), tmp_aux.erase_mut());

    while !bulk.at_eof() {
        bulk.wait().unwrap();
        let (mut key, mut aux) = expected.next().unwrap();
        assert_eq!(
            unsafe { bulk.item((tmp_key, tmp_aux)) },
            Some((key.erase_mut(), aux.erase_mut()))
        );
        bulk.step();
    }
    assert!(expected.next().is_none());
}

fn test_multifetch_zset<K, A>(
    reader: &Reader<(&'static DynData, &'static DynWeight, ())>,
    n: usize,
    expected_fn: impl Fn(usize) -> (K, K, K, A),
) where
    K: DBData,
    A: DBWeight,
{
    let keys_factory: &dyn Factory<dyn Vector<DynData>> = WithFactory::<LeanVec<K>>::FACTORY;

    let vec_wset_factories = VecWSetFactories::new::<K, (), A>();
    let mut expected = VecWSetBuilder::new_builder(&vec_wset_factories);

    let mut keys = keys_factory.default_box();
    for i in 0..n {
        // `before` sorts between this key and the one before it, so it is in
        // the file's range and in the block a search would look in, and it is
        // not in the file.  Asking for it says that a key the file does not
        // hold is reported as missing rather than as its neighbour.
        let (before, key, _after, diff) = (expected_fn)(i);
        if rand::random() {
            keys.push_ref(&before);
        }
        if rand::random() {
            keys.push_ref(&key);
            expected.push_val_diff(().erase(), diff.erase());
            expected.push_key(key.erase());
        }
    }
    let expected = expected.done();

    let mut multifetch = reader.fetch_zset(FilteredKeys::all(&*keys)).unwrap();
    while !multifetch.is_done() {
        multifetch.wait().unwrap();
    }
    let output = multifetch.results(vec_wset_factories);
    assert_eq!(&output, &expected);
}

fn test_multifetch_two_columns<T>(
    reader: &Reader<(
        &'static DynData,
        &'static DynData,
        (&'static DynData, &'static DynWeight, ()),
    )>,
) where
    T: TwoColumns,
{
    let keys_factory: &dyn Factory<dyn Vector<DynData>> = WithFactory::<LeanVec<T::K0>>::FACTORY;

    let vec_indexed_wset_factories = VecIndexedWSetFactories::new::<T::K0, T::K1, T::A1>();
    let mut expected = VecIndexedWSetBuilder::new_builder(&vec_indexed_wset_factories);

    let mut keys = keys_factory.default_box();
    for i in 0..T::n0() {
        if rand::random() {
            keys.push_ref(&T::key0(i));

            for j in 0..T::n1(i) {
                let val = T::key1(i, j);
                let weight = T::aux1(i, j);
                expected.push_val_diff(val.erase(), weight.erase());
            }
            let key = T::key0(i);
            expected.push_key(key.erase());
        }
    }
    let expected = expected.done();

    let mut multifetch = reader
        .fetch_indexed_zset(FilteredKeys::all(&*keys))
        .unwrap();
    while !multifetch.is_done() {
        multifetch.wait().unwrap();
    }
    let output = multifetch.results(vec_indexed_wset_factories);
    assert_eq!(&output, &expected);
}

fn test_bloom<K, A>(
    filters: &BatchFilters<DynData>,
    n: usize,
    expected: impl Fn(usize) -> (K, K, K, A),
) where
    K: DBData + Erase<DynData>,
    A: DBData,
{
    let mut false_positives = 0;
    for row in 0..n {
        let (before, key, after, _aux) = expected(row);
        assert!(filters.maybe_contains_key(key.erase(), None));
        if filters.maybe_contains_key(before.erase(), None) {
            false_positives += 1;
        }
        if filters.maybe_contains_key(after.erase(), None) {
            false_positives += 1;
        }
    }
    if n >= 5 {
        // Note that, usually, `after` for row `i` is the same as `before`
        // for row `i + 1`, so the values in the data are not necessarily
        // *unique* values.
        assert!(
            false_positives < n,
            "Out of {} values not in the data, {} appeared in the Bloom filter ({:.1}% false positive rate)",
            2 * n,
            false_positives,
            false_positives as f64 / (2 * n) as f64
        );
    }
}

fn test_key_range<K, A, Aux, N>(
    reader: &Reader<(&'static DynData, &'static Aux, N)>,
    n: usize,
    expected: impl Fn(usize) -> (K, K, K, A),
) where
    K: DBData,
    A: DBData,
    Aux: DataTrait + ?Sized,
    N: ColumnSpec,
{
    let key_range = reader.key_range().unwrap();
    if n == 0 {
        assert!(key_range.is_none());
        return;
    }

    let Some((min, max)) = key_range else {
        panic!("expected non-empty key range");
    };
    let (_, expected_min, _, _) = expected(0);
    let (_, expected_max, _, _) = expected(n - 1);
    assert_eq!(min.downcast_checked::<K>(), &expected_min);
    assert_eq!(max.downcast_checked::<K>(), &expected_max);
}

fn filter_block_magic<K, A, N>(reader: &Reader<(&'static K, &'static A, N)>) -> Option<[u8; 4]>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
    (&'static K, &'static A, N): ColumnSpec,
{
    let file_size = reader.byte_size().unwrap() as usize;
    let trailer_block = reader
        .file_handle()
        .read_block(BlockLocation::new((file_size - 512) as u64, 512).unwrap())
        .unwrap();
    let trailer = FileTrailer::read_le(&mut Cursor::new(trailer_block.as_slice())).unwrap();
    let offset = if trailer.has_filter64() {
        trailer.filter_offset64
    } else {
        trailer.filter_offset
    };
    let size = if trailer.has_filter64() {
        trailer.filter_size64 as usize
    } else {
        trailer.filter_size as usize
    };
    if offset == 0 {
        return None;
    }

    let filter_block = reader
        .file_handle()
        .read_block(BlockLocation::new(offset, size).unwrap())
        .unwrap();
    let mut magic = [0u8; 4];
    magic.copy_from_slice(&filter_block[4..8]);
    Some(magic)
}

fn incompatible_features<K, A, N>(reader: &Reader<(&'static K, &'static A, N)>) -> u64
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
    (&'static K, &'static A, N): ColumnSpec,
{
    let file_size = reader.byte_size().unwrap() as usize;
    let trailer_block = reader
        .file_handle()
        .read_block(BlockLocation::new((file_size - 512) as u64, 512).unwrap())
        .unwrap();
    let trailer = FileTrailer::read_le(&mut Cursor::new(trailer_block.as_slice())).unwrap();
    trailer.incompatible_features
}

fn filter_plan_from_keys<K>(keys: &[K]) -> FilterPlan<DynData>
where
    K: DBData + Erase<DynData>,
{
    FilterPlan::from_bounds(keys.first().unwrap().erase(), keys.last().unwrap().erase())
}

fn test_two_columns<T>(parameters: Parameters)
where
    T: TwoColumns,
{
    let factories0 = Factories::<DynData, DynData>::new::<T::K0, T::A0>();
    let factories1 = Factories::<DynData, DynData>::new::<T::K1, T::A1>();

    let tempdir = tempdir().unwrap();
    let storage_backend = <dyn StorageBackend>::new(
        &StorageConfig {
            path: tempdir.path().to_string_lossy().to_string(),
            cache: Default::default(),
        },
        &StorageOptions::default(),
    )
    .unwrap();
    let mut layer_file = Writer2::new(
        &factories0,
        &factories1,
        test_buffer_cache,
        &*storage_backend,
        parameters,
        FilterPlan::<DynData>::decide_filter(None, T::n0()),
    )
    .unwrap();
    let n0 = T::n0();
    for row0 in 0..n0 {
        for row1 in 0..T::n1(row0) {
            layer_file
                .write1((&T::key1(row0, row1), &T::aux1(row0, row1)))
                .unwrap();
        }
        layer_file.write0((&T::key0(row0), &T::aux0(row0))).unwrap();
    }

    let (reader, filters) = layer_file.into_reader(BatchMetadata::default()).unwrap();
    reader.evict();
    let rows0 = reader.rows();
    let expected0 = |row0| {
        let key0 = T::key0(row0);
        let (before0, after0) = T::near0(row0);
        let aux0 = T::aux0(row0);
        (before0, key0, after0, aux0)
    };
    test_cursor(&rows0, n0, expected0);
    test_bloom(&filters, n0, expected0);
    test_key_range(&reader, n0, expected0);

    let expected1 = |row0, row1| {
        let key1 = T::key1(row0, row1);
        let (before1, after1) = T::near1(row0, row1);
        let aux1 = T::aux1(row0, row1);
        (before1, key1, after1, aux1)
    };
    for row0 in 0..n0 {
        let rows1 = rows0.nth(row0 as u64).unwrap().next_column().unwrap();
        let n1 = T::n1(row0);
        test_cursor(&rows1, n1, |row1| expected1(row0, row1));
    }
    test_bulk_rows(reader.bulk_rows().unwrap(), Column0::<T>::new());
    test_bulk_rows(
        reader.bulk_rows().unwrap().next_column().unwrap(),
        Column1::<T>::new(),
    );
}

fn test_two_columns_multifetch<T>(parameters: Parameters)
where
    T: TwoColumns,
{
    let factories0 = Factories::<DynData, DynData>::new::<T::K0, T::A0>();
    let factories1 = Factories::<DynData, DynWeight>::new::<T::K1, T::A1>();

    let tempdir = tempdir().unwrap();
    let storage_backend = <dyn StorageBackend>::new(
        &StorageConfig {
            path: tempdir.path().to_string_lossy().to_string(),
            cache: Default::default(),
        },
        &StorageOptions::default(),
    )
    .unwrap();
    let mut layer_file = Writer2::new(
        &factories0,
        &factories1,
        test_buffer_cache,
        &*storage_backend,
        parameters,
        FilterPlan::<DynData>::decide_filter(None, T::n0()),
    )
    .unwrap();
    let n0 = T::n0();
    for row0 in 0..n0 {
        for row1 in 0..T::n1(row0) {
            layer_file
                .write1((&T::key1(row0, row1), &T::aux1(row0, row1)))
                .unwrap();
        }
        layer_file.write0((&T::key0(row0), &T::aux0(row0))).unwrap();
    }

    let (reader, _filters) = layer_file.into_reader(BatchMetadata::default()).unwrap();
    reader.evict();
    test_multifetch_two_columns::<T>(&reader);
}

fn test_2_columns_helper(parameters: Parameters) {
    struct TwoInts;
    impl TwoColumns for TwoInts {
        type K0 = i32;
        type A0 = u64;
        type K1 = i32;
        type A1 = u64;

        fn n0() -> usize {
            500
        }
        fn key0(row0: usize) -> Self::K0 {
            row0 as i32 * 2
        }
        fn near0(row0: usize) -> (Self::K0, Self::K0) {
            let key0 = Self::key0(row0);
            (key0 - 1, key0 + 1)
        }
        fn aux0(_row0: usize) -> Self::A0 {
            0x1111
        }

        fn n1(_row0: usize) -> usize {
            7
        }
        fn key1(row0: usize, row1: usize) -> Self::K1 {
            (row0 + row1 * 2) as i32
        }
        fn near1(row0: usize, row1: usize) -> (Self::K1, Self::K1) {
            let key1 = Self::key1(row0, row1);
            (key1 - 1, key1 + 1)
        }
        fn aux1(_row0: usize, _row1: usize) -> Self::A1 {
            0x2222
        }
    }
    test_two_columns::<TwoInts>(parameters.clone());
    test_two_columns_multifetch::<TwoInts>(parameters);
}

#[test]
fn two_columns_uncompressed() {
    init_test_logger();
    test_2_columns_helper(Parameters::default().with_compression(None));
}

#[test]
fn two_columns_snappy() {
    init_test_logger();
    test_2_columns_helper(Parameters::default().with_compression(Some(Compression::Snappy)));
}

#[test]
fn two_columns_lz4() {
    init_test_logger();
    test_2_columns_helper(Parameters::default().with_compression(Some(Compression::Lz4)));
}

#[test]
fn two_columns_zstd() {
    init_test_logger();
    test_2_columns_helper(Parameters::default().with_compression(Some(Compression::Zstd)));
}

/// Zstd levels are a writer-side choice that must not change what reads back.
#[test]
fn two_columns_zstd_levels() {
    init_test_logger();
    for level in [1, 3, 9] {
        test_2_columns_helper(
            Parameters::default()
                .with_compression(Some(Compression::Zstd))
                .with_compression_level(Some(level)),
        );
    }
}

/// The level reaches us from user configuration, so an absurd one must still
/// produce a readable file.
///
/// Note this passes with or without the explicit clamp in `BlockWriter::new`,
/// because zstd also clamps the level itself. The clamp is kept so the
/// behaviour does not depend on that, but this test does not prove it is
/// there; it pins the observable property that any configured level works.
#[test]
fn two_columns_zstd_level_out_of_range() {
    init_test_logger();
    for level in [i32::MIN, -1000000, 1000000, i32::MAX] {
        test_2_columns_helper(
            Parameters::default()
                .with_compression(Some(Compression::Zstd))
                .with_compression_level(Some(level)),
        );
    }
}

#[test]
fn two_columns_max_branch_2_uncompressed() {
    init_test_logger();
    test_2_columns_helper(
        Parameters::default()
            .with_max_branch(2)
            .with_compression(None),
    );
}

#[test]
fn two_columns_max_branch_2_snappy() {
    init_test_logger();
    test_2_columns_helper(
        Parameters::default()
            .with_max_branch(2)
            .with_compression(Some(Compression::Snappy)),
    );
}

struct OneColumn<'a, T> {
    expected: &'a T,
    row: usize,
    n: usize,
}

impl<'a, T> OneColumn<'a, T> {
    pub fn new(expected: &'a T, n: usize) -> Self {
        Self {
            expected,
            row: 0,
            n,
        }
    }
}

impl<'a, T, K, A> Iterator for OneColumn<'a, T>
where
    T: Fn(usize) -> (K, K, K, A),
{
    type Item = (K, A);

    fn next(&mut self) -> Option<Self::Item> {
        if self.row >= self.n {
            None
        } else {
            let (_before, key, _after, aux) = (self.expected)(self.row);
            let retval = Some((key, aux));
            self.row += 1;
            retval
        }
    }
}

fn test_one_column<K, A>(n: usize, expected: impl Fn(usize) -> (K, K, K, A), parameters: Parameters)
where
    K: DBData,
    A: DBData,
{
    for reopen in [false, true] {
        let factories = Factories::<DynData, DynData>::new::<K, A>();
        let tempdir = tempdir().unwrap();
        let storage_backend = <dyn StorageBackend>::new(
            &StorageConfig {
                path: tempdir.path().to_string_lossy().to_string(),
                cache: Default::default(),
            },
            &StorageOptions::default(),
        )
        .unwrap();
        let mut writer = Writer1::new(
            &factories,
            test_buffer_cache,
            &*storage_backend,
            parameters.clone(),
            FilterPlan::<DynData>::decide_filter(None, n),
        )
        .unwrap();
        for row in 0..n {
            let (_before, key, _after, aux) = expected(row);
            writer.write0((&key, &aux)).unwrap();
        }

        let (reader, filters) = if reopen {
            println!("closing writer and reopening as reader");
            let path = writer.path().clone();
            let (_file_handle, _key_filter, _key_bounds) =
                writer.close(BatchMetadata::default()).unwrap();
            let (reader, membership_filter) = Reader::open_with_filter(
                &[&factories.any_factories()],
                test_buffer_cache,
                &*storage_backend,
                &path,
            )
            .unwrap();
            let key_range = reader.key_range().unwrap().map(Into::into);
            let filters = BatchFilters::from_file(key_range, membership_filter);
            (reader, filters)
        } else {
            println!("transforming writer into reader");
            let (reader, filters) = writer.into_reader(BatchMetadata::default()).unwrap();
            (reader, filters)
        };
        reader.evict();
        assert_eq!(reader.rows().len(), n as u64);
        test_cursor(&reader.rows(), n, &expected);
        test_bloom(&filters, n, &expected);
        test_key_range(&reader, n, &expected);
        test_bulk_rows(reader.bulk_rows().unwrap(), OneColumn::new(&expected, n));
    }
}

fn test_one_column_zset<K, A>(
    n: usize,
    expected: impl Fn(usize) -> (K, K, K, A),
    parameters: Parameters,
) where
    K: DBData,
    A: DBWeight,
{
    for reopen in [false, true] {
        let factories = Factories::<DynData, DynWeight>::new::<K, A>();
        let tempdir = tempdir().unwrap();
        let storage_backend = <dyn StorageBackend>::new(
            &StorageConfig {
                path: tempdir.path().to_string_lossy().to_string(),
                cache: Default::default(),
            },
            &StorageOptions::default(),
        )
        .unwrap();
        let mut writer = Writer1::new(
            &factories,
            test_buffer_cache,
            &*storage_backend,
            parameters.clone(),
            FilterPlan::<DynData>::decide_filter(None, n),
        )
        .unwrap();
        for row in 0..n {
            let (_before, key, _after, aux) = expected(row);
            writer.write0((&key, &aux)).unwrap();
        }

        let reader = if reopen {
            println!("closing writer and reopening as reader");
            let path = writer.path().clone();
            let (_file_handle, _key_filter, _key_bounds) =
                writer.close(BatchMetadata::default()).unwrap();
            Reader::open(
                &[&factories.any_factories()],
                test_buffer_cache,
                &*storage_backend,
                &path,
            )
            .unwrap()
        } else {
            println!("transforming writer into reader");
            let (reader, _filters) = writer.into_reader(BatchMetadata::default()).unwrap();
            reader
        };
        reader.evict();
        assert_eq!(reader.rows().len(), n as u64);
        test_key_range(&reader, n, &expected);
        test_multifetch_zset(&reader, n, &expected);
    }
}

#[test]
fn one_column_key_range() {
    init_test_logger();

    for reopen in [false, true] {
        for (label, keys) in [
            ("negative", [-30_i64, -20, -10]),
            ("positive", [10_i64, 20, 30]),
            ("mixed", [-30_i64, 0, 20]),
        ] {
            let factories = Factories::<DynData, DynData>::new::<i64, ()>();
            let tempdir = tempdir().unwrap();
            let storage_backend = <dyn StorageBackend>::new(
                &StorageConfig {
                    path: tempdir.path().to_string_lossy().to_string(),
                    cache: Default::default(),
                },
                &StorageOptions::default(),
            )
            .unwrap();
            let mut writer = Writer1::new(
                &factories,
                test_buffer_cache,
                &*storage_backend,
                Parameters::default(),
                FilterPlan::<DynData>::decide_filter(None, keys.len()),
            )
            .unwrap();
            for key in keys {
                writer.write0((&key, &())).unwrap();
            }

            let reader = if reopen {
                let path = writer.path().clone();
                let (_file_handle, _key_filter, _key_bounds) =
                    writer.close(BatchMetadata::default()).unwrap();
                Reader::open(
                    &[&factories.any_factories()],
                    test_buffer_cache,
                    &*storage_backend,
                    &path,
                )
                .unwrap()
            } else {
                let (reader, _filters) = writer.into_reader(BatchMetadata::default()).unwrap();
                reader
            };

            let Some((min, max)) = reader.key_range().unwrap() else {
                panic!("expected non-empty key range for {label}");
            };
            assert_eq!(*min.downcast_checked::<i64>(), keys[0], "{label}");
            assert_eq!(
                *max.downcast_checked::<i64>(),
                keys[keys.len() - 1],
                "{label}"
            );
        }
    }
}

#[test]
fn persists_touched_window_count_in_metadata() {
    let factories = Factories::<DynData, DynData>::new::<u32, ()>();
    let tempdir = tempdir().unwrap();
    let storage_backend = <dyn StorageBackend>::new(
        &StorageConfig {
            path: tempdir.path().to_string_lossy().to_string(),
            cache: Default::default(),
        },
        &StorageOptions::default(),
    )
    .unwrap();
    let mut writer = Writer1::new(
        &factories,
        test_buffer_cache,
        &*storage_backend,
        Parameters::default(),
        FilterPlan::<DynData>::decide_filter(None, 6),
    )
    .unwrap();

    for key in [0u32, 1, 1 << 16, (1 << 16) + 1, 3 << 16, (3 << 16) + 1] {
        writer.write0((&key, &())).unwrap();
    }

    let metadata = BatchMetadata {
        touched_window_count: TouchedWindowCount::new(3),
        ..BatchMetadata::default()
    };
    let (reader, _filters) = writer.into_reader(metadata).unwrap();
    assert_eq!(
        reader.metadata().touched_window_count,
        TouchedWindowCount::new(3)
    );
}

#[test]
fn bloom_filter_roundtrip_and_block_kind() {
    init_test_logger();

    for reopen in [false, true] {
        let factories = Factories::<DynData, DynData>::new::<i64, ()>();
        let tempdir = tempdir().unwrap();
        let storage_backend = <dyn StorageBackend>::new(
            &StorageConfig {
                path: tempdir.path().to_string_lossy().to_string(),
                cache: Default::default(),
            },
            &StorageOptions::default(),
        )
        .unwrap();

        let mut writer = Writer1::new(
            &factories,
            test_buffer_cache,
            &*storage_backend,
            Parameters::default(),
            FilterPlan::<DynData>::decide_filter(None, 3),
        )
        .unwrap();
        for key in [1i64, 3, 7] {
            writer.write0((&key, &())).unwrap();
        }

        let (reader, filters) = if reopen {
            let path = writer.path().clone();
            let (_file_handle, _key_filter, _key_bounds) =
                writer.close(BatchMetadata::default()).unwrap();
            let (reader, membership_filter) = Reader::open_with_filter(
                &[&factories.any_factories()],
                test_buffer_cache,
                &*storage_backend,
                &path,
            )
            .unwrap();
            let key_range = reader.key_range().unwrap().map(Into::into);
            let filters = BatchFilters::from_file(key_range, membership_filter);
            (reader, filters)
        } else {
            writer.into_reader(BatchMetadata::default()).unwrap()
        };

        for key in [1i64, 3, 7] {
            assert!(filters.maybe_contains_key(key.erase(), None));
        }
        assert_eq!(
            filter_block_magic(&reader),
            Some(MODULAR_BLOOM_FILTER_BLOCK_MAGIC)
        );
        // A file carrying more than one module is deliberately unreadable by
        // binaries that predate them, so they fail loudly rather than mis-parse.
        assert_eq!(
            incompatible_features(&reader),
            INCOMPATIBLE_FEATURE_MODULAR_FILTERS
        );
    }
}

#[test]
fn roaring_u32_filter_roundtrip_exact_and_block_kind() {
    init_test_logger();

    with_roaring_enabled(|| {
        for reopen in [false, true] {
            let factories = Factories::<DynData, DynData>::new::<u32, ()>();
            let tempdir = tempdir().unwrap();
            let storage_backend = <dyn StorageBackend>::new(
                &StorageConfig {
                    path: tempdir.path().to_string_lossy().to_string(),
                    cache: Default::default(),
                },
                &StorageOptions::default(),
            )
            .unwrap();

            let filter_plan = filter_plan_from_keys(&[1u32, 3, 7]);
            let mut writer = Writer1::new(
                &factories,
                test_buffer_cache,
                &*storage_backend,
                Parameters::default(),
                FilterPlan::decide_filter(Some(&filter_plan), 3),
            )
            .unwrap();
            for key in [1u32, 3, 7] {
                writer.write0((&key, &())).unwrap();
            }

            let (reader, filters) = if reopen {
                let path = writer.path().clone();
                let (_file_handle, _key_filter, _key_bounds) =
                    writer.close(BatchMetadata::default()).unwrap();
                let (reader, membership_filter) = Reader::open_with_filter(
                    &[&factories.any_factories()],
                    test_buffer_cache,
                    &*storage_backend,
                    &path,
                )
                .unwrap();
                let key_range = reader.key_range().unwrap().map(Into::into);
                let filters = BatchFilters::from_file(key_range, membership_filter);
                (reader, filters)
            } else {
                writer.into_reader(BatchMetadata::default()).unwrap()
            };

            for key in [1u32, 3, 7] {
                assert!(filters.maybe_contains_key(key.erase(), None));
            }
            for key in [0u32, 2, 9] {
                assert!(!filters.maybe_contains_key(key.erase(), None));
            }
            assert_eq!(
                filter_block_magic(&reader),
                Some(ROARING_BITMAP_FILTER_BLOCK_MAGIC)
            );
            assert_ne!(incompatible_features(&reader), 0);
        }
    });
}

#[test]
fn roaring_tup1_i32_filter_roundtrip_exact_and_block_kind() {
    init_test_logger();

    with_roaring_enabled(|| {
        for reopen in [false, true] {
            let factories = Factories::<DynData, DynData>::new::<Tup1<i32>, ()>();
            let tempdir = tempdir().unwrap();
            let storage_backend = <dyn StorageBackend>::new(
                &StorageConfig {
                    path: tempdir.path().to_string_lossy().to_string(),
                    cache: Default::default(),
                },
                &StorageOptions::default(),
            )
            .unwrap();

            let filter_plan = filter_plan_from_keys(&[Tup1(-7i32), Tup1(1), Tup1(3)]);
            let mut writer = Writer1::new(
                &factories,
                test_buffer_cache,
                &*storage_backend,
                Parameters::default(),
                FilterPlan::decide_filter(Some(&filter_plan), 3),
            )
            .unwrap();
            for key in [Tup1(-7i32), Tup1(1), Tup1(3)] {
                writer.write0((&key, &())).unwrap();
            }

            let (reader, filters) = if reopen {
                let path = writer.path().clone();
                let (_file_handle, _key_filter, _key_bounds) =
                    writer.close(BatchMetadata::default()).unwrap();
                let (reader, membership_filter) = Reader::open_with_filter(
                    &[&factories.any_factories()],
                    test_buffer_cache,
                    &*storage_backend,
                    &path,
                )
                .unwrap();
                let key_range = reader.key_range().unwrap().map(Into::into);
                let filters = BatchFilters::from_file(key_range, membership_filter);
                (reader, filters)
            } else {
                writer.into_reader(BatchMetadata::default()).unwrap()
            };

            for key in [Tup1(-7i32), Tup1(1), Tup1(3)] {
                assert!(filters.maybe_contains_key(key.erase(), None));
            }
            for key in [Tup1(-8i32), Tup1(0), Tup1(9)] {
                assert!(!filters.maybe_contains_key(key.erase(), None));
            }
            assert_eq!(
                filter_block_magic(&reader),
                Some(ROARING_BITMAP_FILTER_BLOCK_MAGIC)
            );
            assert_ne!(incompatible_features(&reader), 0);
        }
    });
}

#[test]
fn writer_without_filter_plan_uses_bloom_filter() {
    init_test_logger();

    with_roaring_enabled(|| {
        let factories = Factories::<DynData, DynData>::new::<u32, ()>();
        let tempdir = tempdir().unwrap();
        let storage_backend = <dyn StorageBackend>::new(
            &StorageConfig {
                path: tempdir.path().to_string_lossy().to_string(),
                cache: Default::default(),
            },
            &StorageOptions::default(),
        )
        .unwrap();

        let mut writer = Writer1::new(
            &factories,
            test_buffer_cache,
            &*storage_backend,
            Parameters::default(),
            FilterPlan::<DynData>::decide_filter(None, 2),
        )
        .unwrap();
        for key in [5u32, 8] {
            writer.write0((&key, &())).unwrap();
        }

        let (reader, _filters) = writer.into_reader(BatchMetadata::default()).unwrap();
        assert_eq!(
            filter_block_magic(&reader),
            Some(MODULAR_BLOOM_FILTER_BLOCK_MAGIC)
        );
    });
}

#[test]
fn roaring_i64_filter_roundtrip_uses_batch_min_offset() {
    init_test_logger();

    with_roaring_enabled(|| {
        for reopen in [false, true] {
            let factories = Factories::<DynData, DynData>::new::<i64, ()>();
            let tempdir = tempdir().unwrap();
            let storage_backend = <dyn StorageBackend>::new(
                &StorageConfig {
                    path: tempdir.path().to_string_lossy().to_string(),
                    cache: Default::default(),
                },
                &StorageOptions::default(),
            )
            .unwrap();

            let min = (i64::from(u32::MAX) * 4) + 10;
            let keys = [min, min + 3, min + 7];
            let filter_plan = filter_plan_from_keys(&keys);
            let mut writer = Writer1::new(
                &factories,
                test_buffer_cache,
                &*storage_backend,
                Parameters::default(),
                FilterPlan::decide_filter(Some(&filter_plan), keys.len()),
            )
            .unwrap();
            for key in keys {
                writer.write0((&key, &())).unwrap();
            }

            let (reader, filters) = if reopen {
                let path = writer.path().clone();
                let (_file_handle, _key_filter, _key_bounds) =
                    writer.close(BatchMetadata::default()).unwrap();
                let (reader, membership_filter) = Reader::open_with_filter(
                    &[&factories.any_factories()],
                    test_buffer_cache,
                    &*storage_backend,
                    &path,
                )
                .unwrap();
                let key_range = reader.key_range().unwrap().map(Into::into);
                let filters = BatchFilters::from_file(key_range, membership_filter);
                (reader, filters)
            } else {
                writer.into_reader(BatchMetadata::default()).unwrap()
            };

            for key in keys {
                assert!(filters.maybe_contains_key((&key) as &DynData, None));
            }
            for key in [min - 1, min + 4, min + 9] {
                assert!(!filters.maybe_contains_key((&key) as &DynData, None));
            }
            assert_eq!(
                filter_block_magic(&reader),
                Some(ROARING_BITMAP_FILTER_BLOCK_MAGIC)
            );
        }
    });
}

#[test]
fn roaring_u64_filter_roundtrip_uses_batch_min_offset() {
    init_test_logger();

    with_roaring_enabled(|| {
        let factories = Factories::<DynData, DynData>::new::<u64, ()>();
        let tempdir = tempdir().unwrap();
        let storage_backend = <dyn StorageBackend>::new(
            &StorageConfig {
                path: tempdir.path().to_string_lossy().to_string(),
                cache: Default::default(),
            },
            &StorageOptions::default(),
        )
        .unwrap();

        let base = (u64::from(u32::MAX) << 8) + 11;
        let keys = [base, base + 2, base + 9];
        let filter_plan = filter_plan_from_keys(&keys);
        let mut writer = Writer1::new(
            &factories,
            test_buffer_cache,
            &*storage_backend,
            Parameters::default(),
            FilterPlan::decide_filter(Some(&filter_plan), keys.len()),
        )
        .unwrap();
        for key in keys {
            writer.write0((&key, &())).unwrap();
        }

        let (reader, filters) = writer.into_reader(BatchMetadata::default()).unwrap();
        for key in keys {
            assert!(filters.maybe_contains_key((&key) as &DynData, None));
        }
        for key in [base - 1, base + 3, base + 20] {
            assert!(!filters.maybe_contains_key((&key) as &DynData, None));
        }
        assert_eq!(
            filter_block_magic(&reader),
            Some(ROARING_BITMAP_FILTER_BLOCK_MAGIC)
        );
    });
}

/// A roaring filter planned around a key smaller than the file's first key
/// answers the same straight from the writer and after the file is reopened.
///
/// A merge plans its filter around the smallest key of its inputs, and that
/// key can cancel out of the merged file. The keys here sit at odd offsets from
/// the planned minimum, so a reader that took the first key for the filter's
/// base would probe only clear bits.
#[test]
fn roaring_filter_planned_below_the_first_key_survives_reopen() {
    init_test_logger();

    with_roaring_enabled(|| {
        for reopen in [false, true] {
            let factories = Factories::<DynData, DynData>::new::<i64, ()>();
            let tempdir = tempdir().unwrap();
            let storage_backend = <dyn StorageBackend>::new(
                &StorageConfig {
                    path: tempdir.path().to_string_lossy().to_string(),
                    cache: Default::default(),
                },
                &StorageOptions::default(),
            )
            .unwrap();

            let planned_min = -1_000i64;
            let keys: Vec<i64> = (0..64).map(|i| planned_min + 1 + 2 * i).collect();
            let filter_plan =
                FilterPlan::from_bounds((&planned_min) as &DynData, keys.last().unwrap());
            let mut writer = Writer1::new(
                &factories,
                test_buffer_cache,
                &*storage_backend,
                Parameters::default(),
                FilterPlan::decide_filter(Some(&filter_plan), keys.len()),
            )
            .unwrap();
            for key in &keys {
                writer.write0((key, &())).unwrap();
            }

            let (reader, filters) = if reopen {
                let path = writer.path().clone();
                let (_file_handle, _key_filter, _key_bounds) =
                    writer.close(BatchMetadata::default()).unwrap();
                let (reader, membership_filter) = Reader::open_with_filter(
                    &[&factories.any_factories()],
                    test_buffer_cache,
                    &*storage_backend,
                    &path,
                )
                .unwrap();
                let key_range = reader.key_range().unwrap().map(Into::into);
                let filters = BatchFilters::from_file(key_range, membership_filter);
                (reader, filters)
            } else {
                writer.into_reader(BatchMetadata::default()).unwrap()
            };

            for key in &keys {
                assert!(
                    filters.maybe_contains_key(key as &DynData, None),
                    "reopen={reopen}: key {key} not found"
                );
            }
            for key in keys.iter().map(|key| key + 1).take(keys.len() - 1) {
                assert!(
                    !filters.maybe_contains_key((&key) as &DynData, None),
                    "reopen={reopen}: absent key {key} found"
                );
            }
            assert_eq!(
                filter_block_magic(&reader),
                Some(ROARING_BITMAP_FILTER_BLOCK_MAGIC)
            );
        }
    });
}

/// A writer that receives no rows writes no filter, whichever filter it was
/// created with.
///
/// A merge picks its output's filter before it knows whether any key survives,
/// so a writer can hold a filter and receive no rows. The finished file must
/// then be byte for byte the file that a writer without a filter produces,
/// which every binary that reads this format version can read. Both the
/// writer's own reader and a reader that reopens the file must report no
/// filter.
#[test]
fn empty_file_gets_no_filter() {
    init_test_logger();

    let tempdir = tempdir().unwrap();
    let storage_backend = backend_at(&tempdir.path().to_string_lossy());
    let factories = Factories::<DynData, DynData>::new::<u32, ()>();
    let write_empty_file = |key_filter| {
        let writer = Writer1::new(
            &factories,
            test_buffer_cache,
            &*storage_backend,
            Parameters::default(),
            key_filter,
        )
        .unwrap();
        let path = writer.path().clone();
        let (reader, filters) = writer.into_reader(BatchMetadata::default()).unwrap();
        let contents = storage_backend.read(&path).unwrap().as_slice().to_vec();
        (reader, filters, contents)
    };

    let (_, _, unfiltered_contents) = write_empty_file(None);
    for (label, key_filter) in [
        ("Bloom", BatchKeyFilter::new_bloom(100, 1e-4)),
        (
            "roaring",
            Some(BatchKeyFilter::new_roaring_u32((&0u32) as &DynData)),
        ),
    ] {
        assert!(key_filter.is_some(), "{label}: the writer needs a filter");
        let (reader, filters, contents) = write_empty_file(key_filter);
        assert_eq!(
            filters.membership_filter_kind(),
            FilterKind::None,
            "{label}: the writer kept its filter"
        );
        assert!(
            contents == unfiltered_contents,
            "{label}: the file differs from one written without a filter"
        );

        let (_reopened, membership_filter): (Reader<(&'static DynData, &'static DynData, ())>, _) =
            Reader::open_with_filter(
                &[&factories.any_factories()],
                test_buffer_cache,
                &*storage_backend,
                reader.path(),
            )
            .unwrap();
        assert!(
            membership_filter.is_none(),
            "{label}: the reopened file has a filter"
        );
    }
}

#[test]
fn i64_keys_fallback_to_bloom_when_span_exceeds_u32() {
    init_test_logger();

    with_roaring_enabled(|| {
        let factories = Factories::<DynData, DynData>::new::<i64, ()>();
        let tempdir = tempdir().unwrap();
        let storage_backend = <dyn StorageBackend>::new(
            &StorageConfig {
                path: tempdir.path().to_string_lossy().to_string(),
                cache: Default::default(),
            },
            &StorageOptions::default(),
        )
        .unwrap();

        let max = i64::from(u32::MAX) + 1;
        let filter_plan = FilterPlan::from_bounds((&0i64) as &DynData, (&max) as &DynData);
        let mut writer = Writer1::new(
            &factories,
            test_buffer_cache,
            &*storage_backend,
            Parameters::default(),
            FilterPlan::decide_filter(Some(&filter_plan), 2),
        )
        .unwrap();
        for key in [0i64, max] {
            writer.write0((&key, &())).unwrap();
        }

        let (reader, _filters) = writer.into_reader(BatchMetadata::default()).unwrap();
        assert_eq!(
            filter_block_magic(&reader),
            Some(MODULAR_BLOOM_FILTER_BLOCK_MAGIC)
        );
    });
}

fn test_i64_helper(parameters: Parameters) {
    init_test_logger();
    test_one_column(
        1000,
        |row| (row as u64 * 2, row as u64 * 2 + 1, row as u64 * 2 + 2, ()),
        parameters,
    );
}

#[test]
fn test_i64() {
    for_each_compression_type(Parameters::default(), test_i64_helper);
}

#[test]
fn test_i64_max_branch_32() {
    for_each_compression_type(Parameters::default().with_max_branch(32), test_i64_helper);
}

#[test]
fn test_i64_max_branch_3_uncompressed() {
    test_i64_helper(
        Parameters::default()
            .with_max_branch(3)
            .with_compression(None),
    );
}

#[test]
fn test_i64_max_branch_3_snappy() {
    test_i64_helper(
        Parameters::default()
            .with_max_branch(3)
            .with_compression(Some(Compression::Snappy)),
    );
}

#[test]
fn test_i64_max_branch_2_uncompressed() {
    test_i64_helper(
        Parameters::default()
            .with_max_branch(2)
            .with_compression(None),
    );
}

#[test]
fn test_i64_max_branch_2_snappy() {
    test_i64_helper(
        Parameters::default()
            .with_max_branch(2)
            .with_compression(Some(Compression::Snappy)),
    );
}

#[test]
fn test_string() {
    fn f(x: usize) -> String {
        format!("{x:09}")
    }

    init_test_logger();
    for_each_compression_type(Parameters::default(), |parameters| {
        test_one_column(
            1000,
            |row| (f(row * 2), f(row * 2 + 1), f(row * 2 + 2), ()),
            parameters,
        )
    });
}

#[test]
fn test_tuple() {
    init_test_logger();
    for_each_compression_type(Parameters::default(), |parameters| {
        let expected = |row| {
            (
                (row as u64, 0),
                (row as u64, 1),
                (row as u64, 2),
                row as u64 + 1,
            )
        };
        test_one_column(1000, &expected, parameters.clone());
        test_one_column_zset(1000, &expected, parameters);
    });
}

#[test]
fn test_tup65_option_string() {
    init_test_logger();
    for_each_compression_type(Parameters::default(), |parameters| {
        test_one_column(
            1_000usize,
            |row| {
                let bits = row as u128 * 2 + 1;
                let before = tup65_from_bits(bits - 1);
                let key = tup65_from_bits(bits);
                let after = tup65_from_bits(bits + 1);
                (before, key, after, ())
            },
            parameters,
        );
    });
}

#[test]
fn test_big_values() {
    fn v(row: usize) -> Vec<i64> {
        (0..row as i64).collect()
    }
    init_test_logger();
    for_each_compression_type(Parameters::default(), |parameters| {
        test_one_column(
            500,
            |row| (v(row * 2), v(row * 2 + 1), v(row * 2 + 2), ()),
            parameters,
        )
    });
}

/// Builds a storage backend rooted at `dir`.
fn backend_at(dir: &str) -> Arc<dyn StorageBackend> {
    <dyn StorageBackend>::new(
        &StorageConfig {
            path: dir.to_string(),
            cache: Default::default(),
        },
        &StorageOptions::default(),
    )
    .unwrap()
}

/// Writes `keys` into a batch file under `dir`.
///
/// # Arguments
///
/// - `dir`: directory to write the batch into.
/// - `keys`: keys to write, in order.
///
/// # Returns
///
/// The path of the finished file, which the tests reopen through a fresh
/// backend.
fn write_u32_batch(dir: &str, keys: &[u32]) -> StoragePath {
    let factories = Factories::<DynData, DynData>::new::<u32, ()>();
    let storage_backend = backend_at(dir);
    let mut writer = Writer1::new(
        &factories,
        test_buffer_cache,
        &*storage_backend,
        Parameters::default(),
        FilterPlan::<DynData>::decide_filter(None, keys.len()),
    )
    .unwrap();
    for key in keys {
        writer.write0((key, &())).unwrap();
    }
    let tmp_path = writer.path().clone();
    // The handle must outlive the copy: dropping it removes the file.
    let (_file_handle, _filter, _bounds) = writer.close(BatchMetadata::default()).unwrap();

    // The writer picks its own file name, which a later backend instance has
    // no way to learn, so the batch is renamed to something the tests can ask
    // for by name.
    let stable_path = StoragePath::from("batch.feldera".to_string());
    let content = storage_backend.read(&tmp_path).unwrap();
    storage_backend
        .write(&stable_path, (*content).clone())
        .unwrap();
    storage_backend.delete(&tmp_path).unwrap();
    stable_path
}

/// Opens a batch file written by [`write_u32_batch`].
///
/// # Arguments
///
/// - `dir`: directory holding the batch.
/// - `path`: the batch's path, as returned by [`write_u32_batch`].
///
/// # Returns
///
/// - the batch's filter chain;
/// - the magic of the filter block on disk, or `None` when it has no filter;
/// - the file's incompatible feature bits.
fn open_u32_batch(dir: &str, path: &StoragePath) -> (BatchFilters<DynData>, Option<[u8; 4]>, u64) {
    let factories = Factories::<DynData, DynData>::new::<u32, ()>();
    let storage_backend = backend_at(dir);
    let (reader, membership_filter): (Reader<(&'static DynData, &'static DynData, ())>, _) =
        Reader::open_with_filter(
            &[&factories.any_factories()],
            test_buffer_cache,
            &*storage_backend,
            path,
        )
        .unwrap();
    let magic = filter_block_magic(&reader);
    let features = incompatible_features(&reader);
    let key_range = reader.key_range().unwrap().map(Into::into);
    (
        BatchFilters::from_file(key_range, membership_filter),
        magic,
        features,
    )
}

/// The configured rate selects the module count, and a one-module filter is
/// written in the original encoding so older binaries can still read the file.
#[test]
fn rate_selects_the_module_count_and_the_block_encoding() {
    init_test_logger();

    for (rate, expected_magic) in [
        (1e-4, Some(MODULAR_BLOOM_FILTER_BLOCK_MAGIC)),
        (1e-3, Some(MODULAR_BLOOM_FILTER_BLOCK_MAGIC)),
        (1e-2, Some(MODULAR_BLOOM_FILTER_BLOCK_MAGIC)),
        (1e-1, Some(BLOOM_FILTER_BLOCK_MAGIC)),
        (1.0, None),
    ] {
        let tempdir = tempdir().unwrap();
        let dir = tempdir.path().to_string_lossy().to_string();
        let keys: Vec<u32> = (0..2_000u32).map(|k| k * 2).collect();

        with_false_positive_rate(rate, move || {
            let path = write_u32_batch(&dir, &keys);
            let (filters, magic, features) = open_u32_batch(&dir, &path);
            assert_eq!(magic, expected_magic, "rate {rate:e} wrote the wrong block");

            for key in &keys {
                assert!(
                    filters.maybe_contains_key(key as &DynData, None),
                    "rate {rate:e}: filter rejected stored key {key}"
                );
            }

            // Only a multi-module file is closed to older binaries. A file with
            // one module, or none, stays readable by them.
            let expected_features = if rate < 0.05 {
                INCOMPATIBLE_FEATURE_MODULAR_FILTERS
            } else {
                0
            };
            assert_eq!(
                features, expected_features,
                "rate {rate:e} set the wrong incompatible features"
            );

            let kind = filters.membership_filter_kind();
            if expected_magic.is_none() {
                assert_eq!(
                    kind,
                    FilterKind::None,
                    "rate {rate:e} should write no filter"
                );
            } else {
                assert_eq!(kind, FilterKind::Bloom, "rate {rate:e} should write Bloom");
            }
        });
    }
}

/// Lowering the rate sheds modules when the file is loaded, without rewriting
/// it and without ever losing a key.
#[test]
fn lowering_the_rate_evicts_modules_on_load() {
    init_test_logger();

    let tempdir = tempdir().unwrap();
    let dir = tempdir.path().to_string_lossy().to_string();
    let keys: Vec<u32> = (0..4_000u32).map(|k| k * 2).collect();
    let path = Arc::new(Mutex::new(None));

    // Write at the most accurate rate, so the file holds four modules.
    {
        let (dir, keys, path) = (dir.clone(), keys.clone(), path.clone());
        with_false_positive_rate(1e-4, move || {
            *path.lock().unwrap() = Some(write_u32_batch(&dir, &keys));
        });
    }
    let path = path.lock().unwrap().clone().unwrap();

    // Reload it under progressively coarser rates. Each one keeps fewer bytes
    // resident, and none of them may lose a key.
    let mut previous_bytes = usize::MAX;
    for rate in [1e-4, 1e-3, 1e-2, 1e-1] {
        let (dir, keys, path) = (dir.clone(), keys.clone(), path.clone());
        let bytes = Arc::new(Mutex::new(0));
        {
            let bytes = bytes.clone();
            with_false_positive_rate(rate, move || {
                let (filters, magic, _features) = open_u32_batch(&dir, &path);
                assert_eq!(
                    magic,
                    Some(MODULAR_BLOOM_FILTER_BLOCK_MAGIC),
                    "the file on disk is unchanged by loading it"
                );
                assert_eq!(filters.membership_filter_kind(), FilterKind::Bloom);
                for key in &keys {
                    assert!(
                        filters.maybe_contains_key(key as &DynData, None),
                        "rate {rate:e}: eviction lost key {key}"
                    );
                }
                *bytes.lock().unwrap() = filters.stats().membership_filter.size_byte;
            });
        }
        let bytes = *bytes.lock().unwrap();
        assert!(
            bytes < previous_bytes,
            "rate {rate:e} kept {bytes} bytes resident, no less than the {previous_bytes} before it"
        );
        previous_bytes = bytes;
    }
}

/// A rate of one drops the filter entirely at load time, even for a file that
/// was written with modules.
#[test]
fn a_rate_of_one_drops_an_existing_filter_on_load() {
    init_test_logger();

    let tempdir = tempdir().unwrap();
    let dir = tempdir.path().to_string_lossy().to_string();
    let keys: Vec<u32> = (0..1_000u32).collect();
    let path = Arc::new(Mutex::new(None));

    {
        let (dir, keys, path) = (dir.clone(), keys.clone(), path.clone());
        with_false_positive_rate(1e-4, move || {
            *path.lock().unwrap() = Some(write_u32_batch(&dir, &keys));
        });
    }
    let path = path.lock().unwrap().clone().unwrap();

    with_false_positive_rate(1.0, move || {
        let (filters, _magic, _features) = open_u32_batch(&dir, &path);
        assert_eq!(filters.membership_filter_kind(), FilterKind::None);
        assert_eq!(filters.stats().membership_filter.size_byte, 0);
        // Without a membership filter every in-range key must still be accepted.
        for key in &keys {
            assert!(filters.maybe_contains_key(key as &DynData, None));
        }
    });
}

/// A [`FileReader`] that tallies the bytes the reads it forwards ask for.
#[derive(Debug)]
struct CountingFileReader {
    inner: Arc<dyn FileReader>,
    bytes: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
}

impl FileRw for CountingFileReader {
    fn file_id(&self) -> FileId {
        self.inner.file_id()
    }

    fn path(&self) -> &StoragePath {
        self.inner.path()
    }
}

impl FileCommitter for CountingFileReader {
    fn commit(&self) -> Result<(), StorageError> {
        self.inner.commit()
    }
}

impl FileReader for CountingFileReader {
    fn mark_for_checkpoint(&self) {
        self.inner.mark_for_checkpoint();
    }

    fn read_block(&self, location: BlockLocation) -> Result<Arc<FBuf>, StorageError> {
        self.bytes.fetch_add(location.size, Ordering::Relaxed);
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.inner.read_block(location)
    }

    fn get_size(&self) -> Result<u64, StorageError> {
        self.inner.get_size()
    }
}

/// A [`FileReader`] whose asynchronous reads finish only when the test releases
/// them.
#[derive(derive_more::Debug)]
struct HeldFileReader {
    inner: Arc<dyn FileReader>,

    /// The blocks and the callback of each read.
    #[debug(skip)]
    #[allow(clippy::type_complexity)]
    held: Mutex<
        Vec<(
            Vec<BlockLocation>,
            Box<dyn FnOnce(Vec<Result<Arc<FBuf>, StorageError>>) + Send>,
        )>,
    >,
}

impl HeldFileReader {
    fn new(inner: Arc<dyn FileReader>) -> Self {
        Self {
            inner,
            held: Mutex::default(),
        }
    }

    /// Finishes the reads asked for so far.
    fn release(&self) {
        let held = std::mem::take(&mut *self.held.lock().unwrap());
        for (blocks, callback) in held {
            let results = blocks
                .into_iter()
                .map(|location| self.inner.read_block(location));
            callback(results.collect());
        }
    }
}

impl FileRw for HeldFileReader {
    fn file_id(&self) -> FileId {
        self.inner.file_id()
    }

    fn path(&self) -> &StoragePath {
        self.inner.path()
    }
}

impl FileCommitter for HeldFileReader {
    fn commit(&self) -> Result<(), StorageError> {
        self.inner.commit()
    }
}

impl FileReader for HeldFileReader {
    fn mark_for_checkpoint(&self) {
        self.inner.mark_for_checkpoint();
    }

    fn read_block(&self, location: BlockLocation) -> Result<Arc<FBuf>, StorageError> {
        self.inner.read_block(location)
    }

    fn read_async(
        &self,
        blocks: Vec<BlockLocation>,
        callback: Box<dyn FnOnce(Vec<Result<Arc<FBuf>, StorageError>>) + Send>,
    ) {
        self.held.lock().unwrap().push((blocks, callback));
    }

    fn get_size(&self) -> Result<u64, StorageError> {
        self.inner.get_size()
    }
}

/// `fetch` hands its block reads to the blocking pool, where no accumulator is
/// installed, and awaits them.  The worker's runtime parks with no system call
/// for the park hook to look at, so the wait has to name the read itself or it
/// lands in the breakdown's catch-all.
#[test]
fn a_fetch_waiting_for_a_block_read_declares_the_read() {
    use crate::profile::{ParkReason, current_park_reason};
    use std::{
        future::Future,
        task::{Context, Waker},
    };

    let factories = Factories::<DynData, DynWeight>::new::<u32, i64>();
    let dir = tempdir().unwrap();
    let mut writer = Writer1::new(
        &factories,
        test_buffer_cache,
        &*backend_at(&dir.path().to_string_lossy()),
        Parameters::default(),
        FilterPlan::<DynData>::decide_filter(None, 1),
    )
    .unwrap();
    writer.write0((1u32.erase(), 1i64.erase())).unwrap();
    let (handle, _filter, _bounds) = writer.close(BatchMetadata::default()).unwrap();

    let file = Arc::new(HeldFileReader::new(handle));
    let reader: Reader<(&'static DynData, &'static DynWeight, ())> = Reader::new(
        &[&factories.any_factories()],
        test_buffer_cache,
        file.clone(),
    )
    .unwrap();
    reader.evict();

    let keys_factory: &dyn Factory<dyn Vector<DynData>> = WithFactory::<LeanVec<u32>>::FACTORY;
    let mut keys = keys_factory.default_box();
    keys.push_ref(1u32.erase());
    let fetch = reader.fetch_zset(FilteredKeys::all(&*keys)).unwrap();
    let mut fetched = Box::pin(fetch.async_results(VecWSetFactories::new::<u32, (), i64>()));
    let mut context = Context::from_waker(Waker::noop());

    assert_eq!(current_park_reason(), ParkReason::Unattributed);
    assert!(fetched.as_mut().poll(&mut context).is_pending());
    assert_eq!(current_park_reason(), ParkReason::StorageRead);

    file.release();
    assert!(fetched.as_mut().poll(&mut context).is_ready());
    drop(fetched);
    assert_eq!(current_park_reason(), ParkReason::Unattributed);
}

/// Opens a batch file, counting what loading its membership filter reads.
///
/// The filter block is read on demand, so counting around that one call leaves
/// out the trailer and index reads and measures the filter alone.
///
/// # Arguments
///
/// - `dir`: directory holding the batch.
/// - `path`: the batch's path, as returned by [`write_u32_batch`].
///
/// # Returns
///
/// - the batch's filter chain;
/// - bytes the reads asked for, filter block only;
/// - number of reads issued.
fn open_u32_batch_counting(dir: &str, path: &StoragePath) -> (BatchFilters<DynData>, usize, usize) {
    let factories = Factories::<DynData, DynData>::new::<u32, ()>();
    let storage_backend = backend_at(dir);
    let bytes = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let counting = Arc::new(CountingFileReader {
        inner: storage_backend.open(path).unwrap(),
        bytes: bytes.clone(),
        calls: calls.clone(),
    });
    let reader: Reader<(&'static DynData, &'static DynData, ())> =
        Reader::new(&[&factories.any_factories()], test_buffer_cache, counting).unwrap();
    let key_range = reader.key_range().unwrap().map(Into::into);

    let before = (bytes.load(Ordering::Relaxed), calls.load(Ordering::Relaxed));
    let membership_filter = reader.membership_filter().unwrap();
    let filter_bytes = bytes.load(Ordering::Relaxed) - before.0;
    let filter_calls = calls.load(Ordering::Relaxed) - before.1;

    (
        BatchFilters::from_file(key_range, membership_filter),
        filter_bytes,
        filter_calls,
    )
}

/// A coarse rate reads only the modules it needs, not the whole filter block.
///
/// This is what the recorded per-module bit counts buy. Without them a reader
/// would have to read every module to learn what a prefix of them is worth, and
/// dropping modules would save memory but no I/O.
#[test]
fn a_coarse_rate_reads_only_the_modules_it_keeps() {
    init_test_logger();

    let tempdir = tempdir().unwrap();
    let dir = tempdir.path().to_string_lossy().to_string();
    // Enough keys that a module spans many sectors, so the saving cannot hide
    // in the rounding up to the 512-byte read granularity.
    let keys: Vec<u32> = (0..20_000u32).map(|k| k * 3).collect();
    let path = Arc::new(Mutex::new(None));

    {
        let (dir, keys, path) = (dir.clone(), keys.clone(), path.clone());
        with_false_positive_rate(1e-4, move || {
            *path.lock().unwrap() = Some(write_u32_batch(&dir, &keys));
        });
    }
    let path = path.lock().unwrap().clone().unwrap();

    // Coarse first: a shared cache could only make the later, finer open
    // cheaper, so it cannot manufacture the difference asserted below.
    let measure = |rate: f64| {
        let (dir, keys, path) = (dir.clone(), keys.clone(), path.clone());
        let result = Arc::new(Mutex::new((0usize, 0usize, 0usize)));
        {
            let result = result.clone();
            with_false_positive_rate(rate, move || {
                let (filters, bytes, calls) = open_u32_batch_counting(&dir, &path);
                for key in &keys {
                    assert!(
                        filters.maybe_contains_key(key as &DynData, None),
                        "rate {rate:e}: a prefix read lost key {key}"
                    );
                }
                *result.lock().unwrap() =
                    (bytes, filters.stats().membership_filter.size_byte, calls);
            });
        }
        *result.lock().unwrap()
    };

    let (coarse_read, coarse_resident, _coarse_calls) = measure(1e-1);
    let (fine_read, fine_resident, fine_calls) = measure(1e-4);

    // The finest rate cannot shed a module, so it must not pay to find that
    // out: one read of the block, as before any of this existed.
    assert_eq!(
        fine_calls, 1,
        "1e-4 read the filter block in {fine_calls} calls, not the one it needs"
    );

    assert!(
        coarse_resident < fine_resident,
        "1e-1 kept {coarse_resident} bytes resident, 1e-4 kept {fine_resident}"
    );
    assert!(
        coarse_read < fine_read,
        "1e-1 read {coarse_read} bytes of filter, no fewer than the {fine_read} that 1e-4 read"
    );

    // Reads are issued in 512-byte sectors, so a module dropped is a module not
    // read, give or take the sector the header shares with the first of them.
    let unread = fine_read - coarse_read;
    let evicted = fine_resident - coarse_resident;
    assert!(
        unread + 512 >= evicted,
        "evicting {evicted} bytes of modules only avoided reading {unread}"
    );
}

/// A filter written in the original encoding loads whole whatever the rate.
///
/// One module is written as `LFFB`, the encoding that predates modular filters,
/// and such a filter has no ladder to descend: the rate can drop it entirely or
/// leave it alone, and nothing in between. The modular path has its own tests
/// for shedding; this pins that the legacy path does not try to.
#[test]
fn a_legacy_filter_has_no_ladder_to_descend() {
    init_test_logger();

    let tempdir = tempdir().unwrap();
    let dir = tempdir.path().to_string_lossy().to_string();
    let keys: Vec<u32> = (0..4_000u32).map(|k| k * 2).collect();
    let path = Arc::new(Mutex::new(None));

    // 1e-1 is one module, so the writer uses the original encoding.
    {
        let (dir, keys, path) = (dir.clone(), keys.clone(), path.clone());
        with_false_positive_rate(1e-1, move || {
            *path.lock().unwrap() = Some(write_u32_batch(&dir, &keys));
        });
    }
    let path = path.lock().unwrap().clone().unwrap();

    // Loading it at any rate that wants a filter gives back all of it, whether
    // the rate is coarser or finer than the one it was written at.
    let mut sizes = Vec::new();
    for rate in [1e-1, 1e-2, 1e-4] {
        let (dir, keys, path) = (dir.clone(), keys.clone(), path.clone());
        let size = Arc::new(Mutex::new(0));
        {
            let size = size.clone();
            with_false_positive_rate(rate, move || {
                let (filters, magic, _features) = open_u32_batch(&dir, &path);
                assert_eq!(
                    magic,
                    Some(BLOOM_FILTER_BLOCK_MAGIC),
                    "rate {rate:e}: the file on disk is unchanged by loading it"
                );
                assert_eq!(filters.membership_filter_kind(), FilterKind::Bloom);
                for key in &keys {
                    assert!(
                        filters.maybe_contains_key(key as &DynData, None),
                        "rate {rate:e}: a legacy filter lost key {key}"
                    );
                }
                *size.lock().unwrap() = filters.stats().membership_filter.size_byte;
            });
        }
        sizes.push(*size.lock().unwrap());
    }
    assert!(sizes[0] > 0, "the legacy filter measured zero bytes");
    assert!(
        sizes.iter().all(|size| *size == sizes[0]),
        "a legacy filter changed size with the rate: {sizes:?}"
    );

    // A rate of one drops it outright, the one thing the rate can do to it.
    with_false_positive_rate(1.0, move || {
        let (filters, _magic, _features) = open_u32_batch(&dir, &path);
        assert_eq!(filters.membership_filter_kind(), FilterKind::None);
        assert_eq!(filters.stats().membership_filter.size_byte, 0);
        for key in &keys {
            assert!(filters.maybe_contains_key(key as &DynData, None));
        }
    });
}

/// A stamped value column survives a write/reopen cycle.
///
/// A successful reopen also proves the writer set
/// [`INCOMPATIBLE_FEATURE_HIDDEN_VALUE_COLUMN`]: the reader rejects a trailer
/// whose feature bit and stamp disagree, so a stamped file that opens at all
/// must carry the bit.
#[test]
fn value_stamp_roundtrip() {
    init_test_logger();

    for stamp in [ValueStampFlag::NO_STAMP, ValueStampFlag::UPSERT_INDEX] {
        let factories = Factories::<DynData, DynData>::new::<i64, ()>();
        let tempdir = tempdir().unwrap();
        let storage_backend = <dyn StorageBackend>::new(
            &StorageConfig {
                path: tempdir.path().to_string_lossy().to_string(),
                cache: Default::default(),
            },
            &StorageOptions::default(),
        )
        .unwrap();

        let mut writer = Writer1::new(
            &factories,
            test_buffer_cache,
            &*storage_backend,
            Parameters::default(),
            FilterPlan::<DynData>::decide_filter(None, 3),
        )
        .unwrap();
        for key in [1i64, 3, 7] {
            writer.write0((&key, &())).unwrap();
        }

        let path = writer.path().clone();
        // Hold the handle: the file is removed when the last one drops.
        let (_file_handle, _key_filter, _key_bounds) = writer
            .close(BatchMetadata {
                value_stamp: stamp,
                ..BatchMetadata::default()
            })
            .unwrap();

        let (reader, _membership_filter) =
            Reader::<(&'static DynData, &'static DynData, ())>::open_with_filter(
                &[&factories.any_factories()],
                test_buffer_cache,
                &*storage_backend,
                &path,
            )
            .unwrap();
        assert_eq!(reader.metadata().value_stamp, stamp);
        assert_eq!(
            reader.metadata().value_stamp.is_stamped(),
            stamp != ValueStampFlag::NO_STAMP
        );
    }
}

/// Negative control for the downgrade guarantee.
///
/// A binary that predates the stamp must REFUSE a stamped file rather than read
/// `Tup2<V, u32>` bytes as `V`.  It refuses because the stamp is advertised in
/// the incompatible bitmap and its bit is absent from that binary's known set,
/// which this reproduces.  Once every reader in the tree knows the bit, this
/// test is the only thing left holding the guarantee: moving the stamp to the
/// compatible bitmap, or folding it into the older mask, breaks it here.
#[test]
fn old_reader_refuses_stamped_file() {
    const KNOWN_BEFORE_STAMP: u64 =
        INCOMPATIBLE_FEATURE_ROARING_FILTERS | INCOMPATIBLE_FEATURE_MODULAR_FILTERS;

    assert_ne!(
        INCOMPATIBLE_FEATURE_HIDDEN_VALUE_COLUMN & !KNOWN_BEFORE_STAMP,
        0,
        "a reader predating the stamp must see the bit as unknown and refuse the file"
    );
}

/// Copies a layer file, changing its trailer on the way.
///
/// # Arguments
///
/// * `storage_backend` - where both files live.
/// * `path` - the file to copy.
/// * `copy` - where to write the copy.
/// * `patch` - the change to make to the copy's trailer.
fn copy_with_patched_trailer(
    storage_backend: &dyn StorageBackend,
    path: &StoragePath,
    copy: &StoragePath,
    patch: impl FnOnce(&mut FileTrailer),
) {
    let mut content = (*storage_backend.read(path).unwrap()).clone();
    let trailer_offset = content.len() - 512;
    let mut trailer = FileTrailer::read_le(&mut Cursor::new(&content[trailer_offset..])).unwrap();
    patch(&mut trailer);
    trailer
        .write_le(&mut Cursor::new(&mut content[trailer_offset..]))
        .unwrap();
    let checksum = crc32c(&content[trailer_offset + 4..]).to_le_bytes();
    content[trailer_offset..trailer_offset + 4].copy_from_slice(&checksum);
    storage_backend.write(copy, content).unwrap();
}

/// A trailer whose hidden-value-column feature bit and value stamp disagree is
/// corrupted, and reading it fails whichever way they disagree.
#[test]
fn inconsistent_value_stamp_is_corruption() {
    init_test_logger();

    let tempdir = tempdir().unwrap();
    let dir = tempdir.path().to_string_lossy().to_string();
    let path = write_u32_batch(&dir, &[1, 3, 7]);
    let storage_backend = backend_at(&dir);

    for (n, (bit, stamp)) in [
        (true, ValueStampFlag::UPSERT_INDEX),
        (true, ValueStampFlag::NO_STAMP),
        (false, ValueStampFlag::UPSERT_INDEX),
    ]
    .into_iter()
    .enumerate()
    {
        let copy = StoragePath::from(format!("patched{n}.feldera"));
        copy_with_patched_trailer(&*storage_backend, &path, &copy, |trailer| {
            if bit {
                trailer.incompatible_features |= INCOMPATIBLE_FEATURE_HIDDEN_VALUE_COLUMN;
            } else {
                trailer.incompatible_features &= !INCOMPATIBLE_FEATURE_HIDDEN_VALUE_COLUMN;
            }
            trailer.metadata.value_stamp = stamp;
        });

        let result = read_metadata(test_buffer_cache, &*storage_backend, &copy);
        if bit == stamp.is_stamped() {
            // A consistent trailer, rewritten the same way, still reads.
            assert_eq!(result.unwrap().value_stamp, stamp);
        } else {
            assert!(
                matches!(
                    result,
                    Err(ReaderError::Corruption(CorruptionError::InconsistentValueStamp {
                        bit: found_bit,
                        stamp: found_stamp,
                    })) if found_bit == bit && found_stamp == stamp.is_stamped()
                ),
                "bit {bit}, stamp {stamp:?}: expected an inconsistent stamp, got {result:?}"
            );
        }
    }
}

/// Read-ahead on a cursor that declared a sequential walk.
///
/// The counters these tests read are recorded per thread type, and a thread
/// outside a circuit has none, so each test runs on a worker.  A file is
/// written, then opened again under a new file id, which is what makes every
/// block a cache miss on the first visit.
mod read_ahead {
    use super::{BatchMetadata, HeldFileReader, Parameters, Reader, Writer1, Writer2};
    use crate::{
        Runtime,
        circuit::{
            CircuitConfig, CircuitStorageConfig, StorageCacheConfig, StorageConfig, StorageOptions,
        },
        dynamic::{DynData, Erase},
        storage::{
            buffer_cache::{CacheAccess, CacheStats},
            file::{Factories, FilterPlan},
        },
        trace::{cursor::AccessHint, test::run_in_circuit_with_storage_config},
    };
    use feldera_buffer_cache::ThreadType;
    use feldera_storage::{FileReader, StoragePath};
    use feldera_test::wait;
    use feldera_types::config::{FileBackendConfig, StorageBackendConfig};
    use feldera_types::size::ConfigSize;
    use std::{
        path::Path,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
    };
    use tempfile::tempdir;

    type Column = (&'static DynData, &'static DynData, ());
    type TwoColumns = (&'static DynData, &'static DynData, Column);

    pub(super) fn config(dir: &Path, read_ahead: Option<u64>) -> CircuitConfig {
        let mut config = CircuitConfig::with_workers(1).with_storage(Some(
            CircuitStorageConfig::for_config(
                StorageConfig {
                    path: dir.to_string_lossy().into_owned(),
                    cache: StorageCacheConfig::default(),
                },
                StorageOptions {
                    min_spill_size: Some(ConfigSize::ZERO),
                    backend: StorageBackendConfig::File(Box::new(FileBackendConfig {
                        async_threads: Some(true),
                        ioop_latency: None,
                        sync: None,
                        sync_mode: None,
                    })),
                    ..Default::default()
                },
            )
            .unwrap(),
        ));
        config.dev_tweaks.layer_file_read_ahead_blocks = read_ahead;
        config
    }

    pub(super) fn foreground(stats: &CacheStats, access: CacheAccess) -> u64 {
        stats.0[ThreadType::Foreground][access].count
    }

    /// A one-column file of `keys` ascending keys.  The handle keeps the file
    /// alive: the writer's file is deleted when its last handle drops.
    ///
    /// # Arguments
    ///
    /// * `keys` - how many keys to write.
    ///
    /// # Returns
    ///
    /// A handle on the written file, its path, and the factories that read it.
    fn write_keys(
        keys: u64,
    ) -> (
        Arc<dyn FileReader>,
        StoragePath,
        Factories<DynData, DynData>,
    ) {
        write_keys_with(keys, Parameters::default())
    }

    pub(super) fn write_keys_with(
        keys: u64,
        parameters: Parameters,
    ) -> (
        Arc<dyn FileReader>,
        StoragePath,
        Factories<DynData, DynData>,
    ) {
        let factories = Factories::<DynData, DynData>::new::<i64, ()>();
        let backend = Runtime::storage_backend().unwrap();
        let mut writer = Writer1::new(
            &factories,
            Runtime::buffer_cache,
            &*backend,
            parameters,
            FilterPlan::<DynData>::decide_filter(None, keys as usize),
        )
        .unwrap();
        for key in 0..keys as i64 {
            writer.write0((key.erase(), ().erase())).unwrap();
        }
        let path = writer.path().clone();
        let (handle, _filter, _bounds) = writer.close(BatchMetadata::default()).unwrap();
        (handle, path, factories)
    }

    pub(super) fn reopen(
        path: &StoragePath,
        factories: &Factories<DynData, DynData>,
    ) -> Reader<Column> {
        Reader::open(
            &[&factories.any_factories()],
            Runtime::buffer_cache,
            &*Runtime::storage_backend().unwrap(),
            path,
        )
        .unwrap()
        .with_endless_patience()
    }

    /// Walks every key with a cursor made under `hint` and returns how many it
    /// saw together with the file's cache statistics.
    ///
    /// # Arguments
    ///
    /// * `reader` - the file to walk.
    /// * `hint` - how to tell the cursor it will be moved.
    ///
    /// # Returns
    ///
    /// How many keys the walk saw, and the cache statistics it left.
    pub(super) fn walk(reader: &Reader<Column>, hint: AccessHint) -> (u64, CacheStats) {
        let rows = reader.rows().with_hint(hint);
        let mut cursor = unsafe { rows.first() }.unwrap();
        let mut seen = 0;
        while cursor.has_value() {
            seen += 1;
            unsafe { cursor.move_next() }.unwrap();
        }
        (seen, reader.cache_stats())
    }

    /// About a thousand keys fit a data block, so this is a few hundred
    /// blocks: enough for the read-ahead to matter and to outrun.
    const KEYS: u64 = 300_000;

    /// With the walk declared, all but the first data block (and the trailer
    /// and index block read to reach it) arrive through read-ahead.  Without
    /// the declaration every block is a synchronous miss and nothing is asked
    /// for ahead.
    #[test]
    fn a_declared_walk_reads_ahead_and_an_undeclared_one_does_not() {
        let dir = tempdir().unwrap();
        run_in_circuit_with_storage_config(config(dir.path(), None), || {
            let (_handle, path, factories) = write_keys(KEYS);

            let hinted = reopen(&path, &factories);
            let (seen, stats) = walk(&hinted, AccessHint::Sequential);
            assert_eq!(seen, KEYS);
            let misses = foreground(&stats, CacheAccess::Miss);
            let prefetches = foreground(&stats, CacheAccess::Prefetch);
            let served =
                foreground(&stats, CacheAccess::Hit) + foreground(&stats, CacheAccess::Wait);
            // The trailer on open, the root index block, and the first data
            // block: everything after that arrives through read-ahead.
            assert!(
                misses <= 3,
                "a declared walk read {misses} blocks synchronously"
            );
            assert!(
                prefetches >= 100,
                "a declared walk asked for only {prefetches} blocks ahead"
            );
            assert!(
                served <= prefetches,
                "{served} blocks were served from the cache but only {prefetches} were read ahead"
            );

            let plain = reopen(&path, &factories);
            let (seen, stats) = walk(&plain, AccessHint::Unknown);
            assert_eq!(seen, KEYS);
            assert_eq!(foreground(&stats, CacheAccess::Prefetch), 0);
            assert_eq!(foreground(&stats, CacheAccess::Wait), 0);
            assert!(foreground(&stats, CacheAccess::Miss) >= 100);
        });
    }

    /// A depth of zero switches the read-ahead off, whatever the hint.
    #[test]
    fn a_zero_depth_disables_read_ahead() {
        let dir = tempdir().unwrap();
        run_in_circuit_with_storage_config(config(dir.path(), Some(0)), || {
            let (_handle, path, factories) = write_keys(KEYS);
            let reader = reopen(&path, &factories);
            let (seen, stats) = walk(&reader, AccessHint::Sequential);
            assert_eq!(seen, KEYS);
            assert_eq!(foreground(&stats, CacheAccess::Prefetch), 0);
            assert!(foreground(&stats, CacheAccess::Miss) >= 100);
        });
    }

    /// The walk reaches a block before its read-ahead lands, because each
    /// read-ahead lands only once the walk waits.  It must wait for that read
    /// rather than issue its own: each block crosses the device once, so the
    /// blocks read ahead account for every block the cache served.
    #[test]
    fn a_walk_that_overtakes_its_read_ahead_waits_rather_than_reading_twice() {
        let dir = tempdir().unwrap();
        run_in_circuit_with_storage_config(config(dir.path(), None), || {
            // Opened again, the file has none of its blocks in the cache.
            let (_handle, path, factories) = write_keys(40_000);
            let file = Runtime::storage_backend().unwrap().open(&path).unwrap();
            let file = Arc::new(HeldFileReader::new(file));
            let reader: Reader<Column> = Reader::new(
                &[&factories.any_factories()],
                Runtime::buffer_cache,
                file.clone(),
            )
            .unwrap()
            .with_endless_patience();

            let is_waiting = reader.waits_for_read_ahead();
            let is_done = AtomicBool::new(false);
            let (seen, stats) = thread::scope(|scope| {
                scope.spawn(|| {
                    while !is_done.load(Ordering::Relaxed) {
                        wait("the reader to wait or to end", || {
                            is_waiting() || is_done.load(Ordering::Relaxed)
                        })
                        .unwrap();
                        file.release();
                    }
                });
                let walked = walk(&reader, AccessHint::Sequential);
                is_done.store(true, Ordering::Relaxed);
                walked
            });

            assert_eq!(seen, 40_000);
            let misses = foreground(&stats, CacheAccess::Miss);
            let prefetches = foreground(&stats, CacheAccess::Prefetch);
            let waits = foreground(&stats, CacheAccess::Wait);
            let served = foreground(&stats, CacheAccess::Hit) + waits;
            assert!(waits > 0, "the walk never caught up with its read-ahead");
            assert!(
                misses <= 3,
                "the walk read {misses} blocks itself instead of waiting"
            );
            assert_eq!(
                prefetches, served,
                "{prefetches} blocks read ahead but {served} served: a block crossed the device twice"
            );
        });
    }

    /// A cursor made from a declared row group's next column walks its values
    /// with the same read-ahead.
    #[test]
    fn the_value_column_inherits_the_declaration() {
        let dir = tempdir().unwrap();
        run_in_circuit_with_storage_config(config(dir.path(), None), || {
            const VALUES: i64 = 100_000;
            let factories0 = Factories::<DynData, DynData>::new::<i64, ()>();
            let factories1 = Factories::<DynData, DynData>::new::<i64, ()>();
            let backend = Runtime::storage_backend().unwrap();
            let mut writer = Writer2::new(
                &factories0,
                &factories1,
                Runtime::buffer_cache,
                &*backend,
                Parameters::default(),
                FilterPlan::<DynData>::decide_filter(None, 1),
            )
            .unwrap();
            for value in 0..VALUES {
                writer.write1((value.erase(), ().erase())).unwrap();
            }
            writer.write0((1i64.erase(), ().erase())).unwrap();
            let path = writer.path().clone();
            let (_handle, _filter, _bounds) = writer.close(BatchMetadata::default()).unwrap();

            let reader: Reader<TwoColumns> = Reader::open(
                &[&factories0.any_factories(), &factories1.any_factories()],
                Runtime::buffer_cache,
                &*backend,
                &path,
            )
            .unwrap()
            .with_endless_patience();
            let keys = reader.rows().with_hint(AccessHint::Sequential);
            let key = unsafe { keys.first() }.unwrap();
            let values = key.next_column().unwrap();
            let mut cursor = unsafe { values.first() }.unwrap();
            let mut seen = 0;
            while cursor.has_value() {
                seen += 1;
                unsafe { cursor.move_next() }.unwrap();
            }
            assert_eq!(seen, VALUES);
            let stats = reader.cache_stats();
            assert!(
                foreground(&stats, CacheAccess::Prefetch) >= 50,
                "the value column was not read ahead: {stats:?}"
            );
            assert!(foreground(&stats, CacheAccess::Miss) <= 4);
        });
    }
}

/// A data block size of its own for the key column.
mod key_block_size {
    use super::read_ahead::{config, foreground, reopen, walk, write_keys_with};
    use super::{BatchMetadata, Parameters, Reader, Writer2};
    use crate::{
        DynZWeight, Runtime, ZWeight,
        circuit::runtime::tests::wait_for_memory_pressure,
        dynamic::{DynData, DynUnit, Erase},
        storage::{
            buffer_cache::CacheAccess,
            file::{Factories, FilterPlan},
        },
        trace::{
            Batch, BatchLayout, BatchReader, BatchReaderFactories, Builder, FallbackIndexedWSet,
            FallbackIndexedWSetFactories, Spine, Trace, TraceRole, cursor::AccessHint,
            spine_async::MIN_LEVEL0_MERGE_BATCHES, test::run_in_circuit_with_storage_config,
        },
        utils::ProcessMemory,
    };
    use feldera_storage::StoragePath;
    use feldera_test::wait;
    use feldera_types::memory_pressure::MemoryPressure;
    use futures::executor::block_on;
    use std::sync::Arc;
    use tempfile::tempdir;

    type TwoColumns = (
        &'static DynData,
        &'static DynData,
        (&'static DynData, &'static DynData, ()),
    );

    /// Every block a cold, undeclared walk reads is a miss, so the misses
    /// count the key blocks: four times the block, about a quarter of them.
    #[test]
    fn a_larger_key_block_means_fewer_key_blocks() {
        let dir = tempdir().unwrap();
        run_in_circuit_with_storage_config(config(dir.path(), Some(0)), || {
            let key_blocks = |parameters: Parameters| {
                let (_handle, path, factories) = write_keys_with(300_000, parameters);
                let (seen, stats) = walk(&reopen(&path, &factories), AccessHint::Unknown);
                assert_eq!(seen, 300_000);
                foreground(&stats, CacheAccess::Miss)
            };
            let small = key_blocks(Parameters::default());
            let large = key_blocks(Parameters::default().with_min_key_data_block(32 * 1024));
            assert!(small >= 100, "{small} key blocks at 8 KiB");
            assert!(
                large * 3 <= small,
                "32 KiB key blocks gave {large} misses against {small} at 8 KiB"
            );
        });
    }

    /// The value column keeps its own size: a two-column file with one key
    /// and many values has as many value blocks whatever the key block.
    #[test]
    fn value_blocks_keep_their_size_when_key_blocks_grow() {
        let dir = tempdir().unwrap();
        run_in_circuit_with_storage_config(config(dir.path(), Some(0)), || {
            let value_blocks = |parameters: Parameters| {
                const VALUES: i64 = 100_000;
                let factories0 = Factories::<DynData, DynData>::new::<i64, ()>();
                let factories1 = Factories::<DynData, DynData>::new::<i64, ()>();
                let backend = Runtime::storage_backend().unwrap();
                let mut writer = Writer2::new(
                    &factories0,
                    &factories1,
                    Runtime::buffer_cache,
                    &*backend,
                    parameters,
                    FilterPlan::<DynData>::decide_filter(None, 1),
                )
                .unwrap();
                for value in 0..VALUES {
                    writer.write1((value.erase(), ().erase())).unwrap();
                }
                writer.write0((1i64.erase(), ().erase())).unwrap();
                let path = writer.path().clone();
                let (_handle, _filter, _bounds) = writer.close(BatchMetadata::default()).unwrap();
                let reader: Reader<TwoColumns> = Reader::open(
                    &[&factories0.any_factories(), &factories1.any_factories()],
                    Runtime::buffer_cache,
                    &*backend,
                    &path,
                )
                .unwrap();
                let key = unsafe { reader.rows().first() }.unwrap();
                let mut cursor = unsafe { key.next_column().unwrap().first() }.unwrap();
                let mut seen = 0;
                while cursor.has_value() {
                    seen += 1;
                    unsafe { cursor.move_next() }.unwrap();
                }
                assert_eq!(seen, VALUES);
                foreground(&reader.cache_stats(), CacheAccess::Miss)
            };
            let small = value_blocks(Parameters::default());
            let large = value_blocks(Parameters::default().with_min_key_data_block(32 * 1024));
            assert!(small >= 50, "{small} value blocks");
            assert!(
                small.abs_diff(large) <= 2,
                "value blocks changed with the key block: {small} against {large}"
            );
        });
    }

    type IndexedWSet = FallbackIndexedWSet<DynData, DynData, DynZWeight>;
    type IndexedWSetFactories = FallbackIndexedWSetFactories<DynData, DynData, DynZWeight>;
    type KeyValueColumns = (
        &'static DynData,
        &'static DynUnit,
        (&'static DynData, &'static DynZWeight, ()),
    );

    fn indexed_wset_factories() -> IndexedWSetFactories {
        <IndexedWSetFactories>::new::<i64, i64, ZWeight>()
    }

    /// An in-memory batch of `keys` keys starting at `first`, each with one value.
    ///
    /// # Arguments
    ///
    /// * `factories` - factories for the batch.
    /// * `first` - the first key.
    /// * `keys` - how many keys to write.
    ///
    /// # Returns
    ///
    /// The batch, held in memory.
    fn memory_batch(factories: &IndexedWSetFactories, first: i64, keys: i64) -> IndexedWSet {
        let mut builder =
            <IndexedWSet as Batch>::Builder::with_capacity(factories, keys as usize, keys as usize);
        for key in first..first + keys {
            builder.push_val_diff(0i64.erase(), 1i64.erase());
            builder.push_key(key.erase());
        }
        builder.done()
    }

    /// Key blocks per 100k keys of the file at `path`, from a cold walk over
    /// its key column: every block such a walk reads is a miss, less the
    /// trailer and the index blocks, which are a handful.
    ///
    /// # Arguments
    ///
    /// * `path` - the file to measure.
    ///
    /// # Returns
    ///
    /// Key blocks per 100k keys, which compares files of different sizes.
    fn key_blocks_per_100k(path: &StoragePath) -> u64 {
        let column0 = Factories::<DynData, DynUnit>::new::<i64, ()>();
        let column1 = Factories::<DynData, DynZWeight>::new::<i64, ZWeight>();
        let reader: Reader<KeyValueColumns> = Reader::open(
            &[&column0.any_factories(), &column1.any_factories()],
            Runtime::buffer_cache,
            &*Runtime::storage_backend().unwrap(),
            path,
        )
        .unwrap();
        let mut cursor = unsafe { reader.rows().first() }.unwrap();
        let mut rows = 0u64;
        while cursor.has_value() {
            rows += 1;
            unsafe { cursor.move_next() }.unwrap();
        }
        assert!(rows > 0, "an empty file at {path}");
        foreground(&reader.cache_stats(), CacheAccess::Miss) * 100_000 / rows
    }

    /// The batches a spine's merger writes take the spine's layout: 32 KiB
    /// key blocks hold about four times the keys of the default 8 KiB.
    #[test]
    fn a_spine_merges_in_its_layout() {
        let dir = tempdir().unwrap();
        run_in_circuit_with_storage_config(config(dir.path(), Some(0)), || {
            let small = merged_key_blocks_per_100k(BatchLayout::default());
            let large = merged_key_blocks_per_100k(BatchLayout {
                key_block_bytes: Some(32 * 1024),
            });
            assert!(
                small >= 80,
                "{small} key blocks per 100k keys in the default layout"
            );
            assert!(
                large * 3 <= small,
                "32 KiB key blocks gave {large} key blocks per 100k keys against {small}"
            );
        });
    }

    /// Fills a spine laid out as `layout` with more in-memory batches than a
    /// level-0 merge waits for, and measures the file the merger wrote.
    ///
    /// # Arguments
    ///
    /// * `layout` - the layout to give the spine.
    ///
    /// # Returns
    ///
    /// Key blocks per 100k keys of the merger's output.
    fn merged_key_blocks_per_100k(layout: BatchLayout) -> u64 {
        let factories = indexed_wset_factories();
        let mut spine = Spine::<IndexedWSet>::new(
            &factories,
            Arc::new("merged".to_string()),
            TraceRole::Integral,
        )
        .with_layout(layout);
        const KEYS: i64 = 30_000;
        for batch in 0..(MIN_LEVEL0_MERGE_BATCHES + 2) as i64 {
            block_on(spine.insert(memory_batch(&factories, batch * KEYS, KEYS)));
        }
        // A merge under a zero storage threshold writes a file; the inputs stay
        // in memory, so the largest file is the merge that landed.
        let mut key_blocks = None;
        wait("the merger to write a file", || {
            key_blocks = spine
                .get_batches()
                .into_iter()
                .filter(|batch| batch.file_path().is_some())
                .max_by_key(|batch| batch.len_upper_bound())
                .map(|merged| key_blocks_per_100k(merged.file_path().unwrap()));
            key_blocks.is_some()
        })
        .unwrap();
        key_blocks.unwrap()
    }

    /// A batch a spine spills as it is inserted, which it does from High
    /// memory pressure up, takes the spine's layout too.
    #[test]
    fn a_spine_spills_in_its_layout_under_pressure() {
        const GIB: u64 = 1 << 30;
        // 9.2 GiB against a 10 GiB ceiling reads as High: a spine spills what
        // it is handed, while a builder still builds in memory (that takes
        // Critical), so the file measured below is the spine's.
        let dir = tempdir().unwrap();
        let config = config(dir.path(), Some(0))
            .with_process_memory(&ProcessMemory::with_rss_bytes(GIB * 92 / 10))
            .with_max_rss_bytes(Some(10 * GIB));
        run_in_circuit_with_storage_config(config, || {
            wait_for_memory_pressure(&Runtime::runtime().unwrap(), MemoryPressure::High);
            let small = spilled_key_blocks_per_100k(BatchLayout::default());
            let large = spilled_key_blocks_per_100k(BatchLayout {
                key_block_bytes: Some(32 * 1024),
            });
            assert!(
                small >= 80,
                "{small} key blocks per 100k keys in the default layout"
            );
            assert!(
                large * 3 <= small,
                "32 KiB key blocks gave {large} key blocks per 100k keys against {small}"
            );
        });
    }

    /// Inserts one in-memory batch into a spine laid out as `layout` and
    /// measures the file the insert spilled it to.
    ///
    /// # Arguments
    ///
    /// * `layout` - the layout to give the spine.
    ///
    /// # Returns
    ///
    /// Key blocks per 100k keys of the spilled file.
    fn spilled_key_blocks_per_100k(layout: BatchLayout) -> u64 {
        let factories = indexed_wset_factories();
        let mut spine = Spine::<IndexedWSet>::new(
            &factories,
            Arc::new("spilled".to_string()),
            TraceRole::Integral,
        )
        .with_layout(layout);
        block_on(spine.insert(memory_batch(&factories, 0, 300_000)));
        let batches = spine.get_batches();
        let [batch] = batches.as_slice() else {
            panic!("{} batches after one insert", batches.len());
        };
        let path = batch
            .file_path()
            .expect("a batch inserted under High memory pressure is spilled to storage");
        key_blocks_per_100k(path)
    }
}

/// A trailer from before the runtime version field existed reads back as
/// unknown, and a long version is truncated on a character boundary.
///
/// `tests/runtime_version.rs` checks that the writer records the version, in a
/// process of its own, because setting it is process-wide.
#[test]
fn runtime_version_format() {
    // Zero padding, as in an old trailer, reads as an unknown version.
    let old = BatchMetadata::read_le(&mut Cursor::new([0u8; 64])).unwrap();
    assert_eq!(old, BatchMetadata::default());
    assert_eq!(old.runtime_version.get(), None);

    // "é" is 2 bytes, so an even cap would not test the boundary.
    assert_eq!(MAX_RUNTIME_VERSION_LEN % 2, 0);
    let long = format!("x{}", "é".repeat(MAX_RUNTIME_VERSION_LEN));
    let truncated = RuntimeVersion::new(&long);
    assert_eq!(truncated.get().unwrap().len(), MAX_RUNTIME_VERSION_LEN - 1);
}

/// The biggest trailer that the writers make fits in the block that the reader
/// reads.
#[test]
fn worst_case_trailer_fits() {
    let column = FileTrailerColumn {
        node_offset: u64::MAX,
        node_size: u32::MAX,
        node_type: NodeType::Index,
        n_rows: u64::MAX,
    };
    let trailer = FileTrailer {
        header: BlockHeader::new(&FILE_TRAILER_BLOCK_MAGIC),
        version: u32::MAX,
        compression: Some(Compression::Snappy),
        // `Writer2` writes the most columns.
        columns: vec![column; 2],
        filter_offset: u64::MAX,
        filter_size: u32::MAX,
        compatible_features: u64::MAX,
        incompatible_features: u64::MAX,
        filter_offset64: u64::MAX,
        filter_size64: u64::MAX,
        metadata: BatchMetadata {
            negative_weight_count: u64::MAX,
            touched_window_count: TouchedWindowCount::new(65_536),
            value_stamp: ValueStampFlag::UPSERT_INDEX,
            runtime_version: RuntimeVersion::new(&"x".repeat(MAX_RUNTIME_VERSION_LEN)),
            retraction_count: u64::MAX,
        },
    };
    let mut bytes = Cursor::new(Vec::new());
    trailer.write_le(&mut bytes).unwrap();
    let len = bytes.into_inner().len();
    println!("worst-case trailer: {len} of {FILE_TRAILER_SIZE} bytes");
    assert!(len <= FILE_TRAILER_SIZE);
}

/// Reading one Bloom filter module reads only the sectors that hold it, and
/// returns exactly its words, whether it starts or ends mid-sector, fills
/// the whole block, or starts at a block that is not first in the file.
#[test]
fn a_module_read_returns_its_words_across_sector_boundaries() {
    const BLOCK: usize = 2048;
    let dir = tempdir().unwrap();
    let backend = backend_at(dir.path().to_str().unwrap());
    let mut writer = backend.create().unwrap();
    let mut junk = FBuf::with_capacity(BLOCK);
    junk.resize(BLOCK, 0xff);
    writer.write_block(junk).unwrap();
    let bytes: Vec<u8> = (0..BLOCK).map(|i| (i * 7 + i / 256) as u8).collect();
    let mut block = FBuf::with_capacity(BLOCK);
    block.extend_from_slice(&bytes);
    writer.write_block(block).unwrap();
    let file = writer.complete().unwrap();
    let location = BlockLocation::new(BLOCK as u64, BLOCK).unwrap();

    let words = |start: usize, len: usize| -> Vec<u64> {
        bytes[start..start + len]
            .chunks(8)
            .map(|word| u64::from_le_bytes(word.try_into().unwrap()))
            .collect()
    };

    // 48-word modules after a 200-byte header: module 0 spans the boundary at
    // byte 512, and every module starts mid-sector.
    let (offset, module_words) = (200, 48);
    for index in 0..4 {
        let read =
            read_bloom_filter_module(file.as_ref(), location, offset, module_words, index).unwrap();
        assert_eq!(
            *read,
            *words(offset + index as usize * 384, 384),
            "module {index}"
        );
    }

    // A module that fills the block reads the whole block.
    let read = read_bloom_filter_module(file.as_ref(), location, 0, 256, 0).unwrap();
    assert_eq!(*read, *words(0, BLOCK));

    // A module that would end past the block is corrupt.
    assert!(matches!(
        read_bloom_filter_module(file.as_ref(), location, offset, module_words, 4),
        Err(ReaderError::Corruption(_))
    ));
}
